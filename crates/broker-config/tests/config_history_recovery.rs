//! Tests for configuration history lock recovery and conflicting path parents.

use broker_config::{CliOverrides, ConfigError, ConfigHistory, ConfigVersion, FullSnapshot};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

static ENV_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn config_history_recovers_poisoned_lock_on_seed_boot() {
    let history = ConfigHistory::new();
    history.poison_for_test();
    history.seed_boot(&FullSnapshot::default());
    assert_eq!(history.len(), 1);
    let version = history.get(0).expect("version 0 recorded");
    assert_eq!(version.id, 0);
    assert_eq!(version.actor, "boot");
}

#[test]
fn config_history_recovers_poisoned_lock_on_record() {
    let history = ConfigHistory::new();
    history.poison_for_test();
    let id = history.record(
        "operator",
        "update setting",
        &FullSnapshot::default(),
        &FullSnapshot::default(),
    );
    assert_eq!(id, 0);
    assert_eq!(history.len(), 1);
}

#[test]
fn config_history_recovers_poisoned_lock_on_list() {
    let history = ConfigHistory::new();
    history.seed_boot(&FullSnapshot::default());
    history.poison_for_test();
    let versions = history.list();
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].id, 0);
}

#[test]
fn config_history_recovers_poisoned_lock_on_get() {
    let history = ConfigHistory::new();
    history.seed_boot(&FullSnapshot::default());
    history.poison_for_test();
    let version = history.get(0);
    assert!(version.is_some());
    assert_eq!(version.expect("version found").id, 0);
}

#[test]
fn config_history_recovers_poisoned_lock_on_len() {
    let history = ConfigHistory::new();
    history.seed_boot(&FullSnapshot::default());
    history.poison_for_test();
    assert_eq!(history.len(), 1);
}

#[test]
fn config_history_recovers_poisoned_lock_on_replace() {
    let history = ConfigHistory::new();
    history.poison_for_test();
    let version = ConfigVersion {
        id: 42,
        timestamp_secs: 100,
        actor: "loader".to_string(),
        summary: "restored history".to_string(),
        changes: Vec::new(),
        snapshot: FullSnapshot::default(),
    };
    history.replace(vec![version]);
    assert_eq!(history.len(), 1);
    assert_eq!(history.get(42).expect("version 42 exists").id, 42);
}

#[test]
fn config_history_recovers_poisoned_lock_on_commit_record() {
    let history = ConfigHistory::new();
    history.poison_for_test();
    let version = ConfigVersion {
        id: 7,
        timestamp_secs: 200,
        actor: "cluster".to_string(),
        summary: "committed record".to_string(),
        changes: Vec::new(),
        snapshot: FullSnapshot::default(),
    };
    history.commit_record(version);
    assert_eq!(history.len(), 1);
    assert_eq!(history.get(7).expect("version 7 exists").id, 7);
}

#[test]
fn config_history_recovers_poisoned_lock_on_truncate_to() {
    let history = ConfigHistory::new();
    history.seed_boot(&FullSnapshot::default());
    history.poison_for_test();
    history.truncate_to(0);
    assert_eq!(history.len(), 0);
}

#[test]
fn load_layered_returns_invalid_on_conflicting_path_parents() {
    let _guard = ENV_LOCK.lock().expect("env lock");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let temp_dir = std::env::temp_dir().join(format!(
        "test_conflicting_path_{}_{}",
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&temp_dir).expect("create temp dir");
    std::fs::write(temp_dir.join("indra.toml"), "listeners = \"invalid\"\n")
        .expect("write indra.toml");

    std::env::set_var("INDRA_LISTENERS__TCP__BIND", "127.0.0.1:1883");
    let result = broker_config::load_layered(&temp_dir, &CliOverrides::default());
    std::env::remove_var("INDRA_LISTENERS__TCP__BIND");
    let _ = std::fs::remove_dir_all(&temp_dir);

    match result {
        Err(ConfigError::Invalid(message)) => {
            assert_eq!(
                message,
                "path parent 'listeners' in 'listeners.tcp.bind' is not a table"
            );
        }
        other => panic!("expected ConfigError::Invalid, got {other:?}"),
    }
}
