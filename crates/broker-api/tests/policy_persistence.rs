//! The gateway authentication and schema validation policies survive a
//! restart, and an unreadable policy file fails closed (PR #124 review,
//! finding 3). A "restart" is a new store that attaches the same file.

use broker_api::v5::gateways::GatewayAuthStore;
use broker_api::v5::schema_validation::{SchemaValidationStore, ValidationPayload};
use serde_json::json;

fn temp_file(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("indra-policy-{}-{}", std::process::id(), name));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir.join(format!("{name}.json"))
}

fn authn() -> serde_json::Value {
    json!({"mechanism": "password_based", "backend": "built_in_database"})
}

#[test]
fn gateway_authentication_survives_a_restart() {
    let path = temp_file("gateway_authn");
    let first = GatewayAuthStore::new();
    first
        .attach_file(path.clone())
        .expect("no file yet is fine");
    assert!(!first.is_authn_enabled("coap"));
    first.set_authn("coap", authn()).expect("saved");

    let restarted = GatewayAuthStore::new();
    restarted.attach_file(path).expect("load");
    assert!(
        restarted.is_authn_enabled("coap"),
        "the policy must survive a restart"
    );
}

#[test]
fn an_unreadable_gateway_policy_fails_closed() {
    let path = temp_file("gateway_broken");
    std::fs::write(&path, b"{ not json").expect("write");
    let store = GatewayAuthStore::new();
    assert!(store.attach_file(path).is_err());
    assert!(
        store.is_authn_enabled("coap"),
        "an unreadable policy must require authentication"
    );
}

#[test]
fn every_policy_change_moves_the_generation() {
    let store = GatewayAuthStore::new();
    let g0 = store.generation();
    store.set_authn("coap", authn()).expect("set");
    let g1 = store.generation();
    assert_ne!(g0, g1);
    assert!(store.delete_authn("coap").expect("delete"));
    assert_ne!(g1, store.generation());
}

fn validation(name: &str, action: &str) -> ValidationPayload {
    serde_json::from_value(json!({
        "name": name, "topics": ["t/#"], "strategy": "all_pass",
        "failure_action": action, "checks": [{"type": "sql", "sql": "select * where payload.x > 1"}]
    }))
    .expect("payload")
}

#[test]
fn schema_validations_survive_a_restart_in_order() {
    let path = temp_file("validations");
    let first = SchemaValidationStore::new();
    assert_eq!(first.attach_file(path.clone()).expect("attach"), 0);
    first.create(validation("v1", "drop")).expect("create v1");
    first
        .create(validation("v2", "disconnect"))
        .expect("create v2");
    first
        .reorder(&["v2".to_string(), "v1".to_string()])
        .expect("reorder");
    first.set_enabled("v1", false).expect("disable");
    first.save().expect("save");

    let restarted = SchemaValidationStore::new();
    assert_eq!(restarted.attach_file(path).expect("load"), 2);
    let list = restarted.list();
    assert_eq!(list[0]["name"], json!("v2"));
    assert_eq!(list[0]["failure_action"], json!("disconnect"));
    assert_eq!(list[1]["name"], json!("v1"));
    assert_eq!(list[1]["enable"], json!(false));
}

#[test]
fn an_unreadable_validation_file_is_an_error() {
    let path = temp_file("validations_broken");
    std::fs::write(&path, b"[{\"name\": 5}]").expect("write");
    let store = SchemaValidationStore::new();
    assert!(
        store.attach_file(path).is_err(),
        "the kernel must not start without its drop rules"
    );
}

#[test]
fn concurrent_gateway_updates_keep_every_policy() {
    let path = temp_file("gateway_concurrent");
    let store = std::sync::Arc::new(GatewayAuthStore::new());
    store.attach_file(path.clone()).expect("attach");
    let threads: Vec<_> = (0..12)
        .map(|n| {
            let store = store.clone();
            std::thread::spawn(move || {
                store
                    .set_authn(&format!("gateway-{n}"), authn())
                    .expect("save policy");
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("writer");
    }
    let restarted = GatewayAuthStore::new();
    restarted.attach_file(path).expect("load");
    for n in 0..12 {
        assert!(restarted.is_authn_enabled(&format!("gateway-{n}")));
    }
}

#[test]
fn concurrent_validation_updates_keep_every_rule() {
    let path = temp_file("validations_concurrent");
    let store = std::sync::Arc::new(SchemaValidationStore::new());
    store.attach_file(path.clone()).expect("attach");
    let threads: Vec<_> = (0..12)
        .map(|n| {
            let store = store.clone();
            std::thread::spawn(move || {
                store
                    .mutate_and_save(|store| store.create(validation(&format!("v{n}"), "drop")))
                    .expect("save validation");
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("writer");
    }
    let restarted = SchemaValidationStore::new();
    assert_eq!(restarted.attach_file(path).expect("load"), 12);
}

#[test]
fn failed_validation_save_restores_active_policy() {
    let path = temp_file("validations_save_failure");
    let store = SchemaValidationStore::new();
    store.attach_file(path.clone()).expect("attach");
    std::fs::create_dir(&path).expect("block policy file");
    assert!(store
        .mutate_and_save(|store| store.create(validation("would_be_lost", "drop")))
        .is_err());
    assert!(
        store.list().is_empty(),
        "a failed write must not activate the rule"
    );
}
