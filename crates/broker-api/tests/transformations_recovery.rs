//! Integration tests for transformation store lock recovery in broker-api.
//!
//! Verifies that poisoned locks recover when accessed through HTTP API routes
//! or store operations, preventing denial of service.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::v5::transformations::{TransformChainStore, TransformOperation, TransformRecord};
use broker_api::ApiState;
use serde_json::json;

#[derive(Clone, Debug)]
struct CapturedLog {
    level: tracing::Level,
    lock: Option<String>,
    message: String,
    raw: String,
}

struct TestLogVisitor {
    lock: Option<String>,
    message: String,
    raw: String,
}

impl tracing::field::Visit for TestLogVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = write!(self.raw, " {}={value:?}", field.name());
        let val_str = format!("{value:?}");
        if field.name() == "lock" {
            self.lock = Some(val_str.trim_matches('"').to_string());
        } else if field.name() == "message" {
            self.message = val_str.trim_matches('"').to_string();
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write;
        let _ = write!(self.raw, " {}={value}", field.name());
        if field.name() == "lock" {
            self.lock = Some(value.to_string());
        } else if field.name() == "message" {
            self.message = value.to_string();
        }
    }
}

struct TestSubscriber {
    logs: Mutex<Vec<CapturedLog>>,
}

impl TestSubscriber {
    fn new() -> Self {
        Self {
            logs: Mutex::new(Vec::new()),
        }
    }

    fn has_recovery_warn(&self, lock_name: &str) -> bool {
        let logs = self.logs.lock().expect("lock logs mutex");
        logs.iter().any(|entry| {
            entry.level == tracing::Level::WARN
                && entry.lock.as_deref() == Some(lock_name)
                && (entry.message == "auth lock was poisoned; recovering the guard"
                    || entry
                        .raw
                        .contains("auth lock was poisoned; recovering the guard"))
        })
    }
}

impl tracing::Subscriber for TestSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn register_callsite(
        &self,
        _meta: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = TestLogVisitor {
            lock: None,
            message: String::new(),
            raw: String::new(),
        };
        event.record(&mut visitor);
        let metadata = event.metadata();
        let entry = CapturedLog {
            level: *metadata.level(),
            lock: visitor.lock,
            message: visitor.message,
            raw: visitor.raw,
        };
        if let Ok(mut logs) = self.logs.lock() {
            logs.push(entry);
        }
    }

    fn enter(&self, _id: &tracing::span::Id) {}

    fn exit(&self, _id: &tracing::span::Id) {}
}

static TEST_SUBSCRIBER: OnceLock<Arc<TestSubscriber>> = OnceLock::new();

fn init_test_subscriber() -> Arc<TestSubscriber> {
    let sub = TEST_SUBSCRIBER.get_or_init(|| {
        let subscriber = Arc::new(TestSubscriber::new());
        let _ = tracing::subscriber::set_global_default(subscriber.clone());
        subscriber
    });
    tracing::callsite::rebuild_interest_cache();
    sub.clone()
}

async fn start_server() -> (String, String, ApiState, Arc<TestSubscriber>) {
    let subscriber = init_test_subscriber();
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    state.transformations.seed_from_registry(&state.config);

    let mut admin_new = NewApiKey::new("test-admin");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");

    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });

    (
        format!("http://127.0.0.1:{port}"),
        admin_secret,
        state,
        subscriber,
    )
}

fn sample_transformation(name: &str) -> serde_json::Value {
    json!({
        "name": name,
        "topics": ["sensors/#"],
        "failure_action": "drop",
        "enable": true,
        "operations": [{"key": "payload", "value": "${payload}-mod"}],
    })
}

fn sample_record(name: &str) -> TransformRecord {
    TransformRecord {
        name: name.to_string(),
        topics: vec!["sensors/#".to_string()],
        failure_action: "drop".to_string(),
        enable: true,
        operations: vec![TransformOperation {
            key: "payload".to_string(),
            value: "${payload}-mod".to_string(),
        }],
        params: json!({}),
    }
}

#[tokio::test]
async fn test_get_message_transformations_recovers_poisoned_lock() {
    let (base, admin_secret, state, subscriber) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let resp = client
        .get(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get message transformations");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("json transformation array");
    assert!(body.is_array(), "response must be transformation array");
    assert!(
        subscriber.has_recovery_warn("transform store lock"),
        "recovering transform lock must emit warning log"
    );
}

#[tokio::test]
async fn test_post_message_transformations_recovers_poisoned_lock() {
    let (base, admin_secret, state, subscriber) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let t1 = sample_transformation("post_t1");
    let resp = client
        .post(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .json(&t1)
        .send()
        .await
        .expect("send post message transformations");
    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    let created: serde_json::Value = resp.json().await.expect("json created record");
    assert_eq!(created["name"], json!("post_t1"));
    assert!(
        subscriber.has_recovery_warn("transform store lock"),
        "recovering transform lock must emit warning log"
    );
}

#[tokio::test]
async fn test_put_message_transformations_array_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let array_body = json!([
        sample_transformation("array_t1"),
        sample_transformation("array_t2")
    ]);
    let resp = client
        .put(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .json(&array_body)
        .send()
        .await
        .expect("send put message transformations array");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let array_resp: serde_json::Value = resp.json().await.expect("json replaced array");
    assert!(array_resp.is_array());
    assert_eq!(array_resp.as_array().map(|a| a.len()), Some(2));
}

#[tokio::test]
async fn test_put_message_transformations_object_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("obj_t1"))
        .expect("insert initial transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let mut update_body = sample_transformation("obj_t1");
    update_body["topics"] = json!(["sensors/updated/#"]);
    let resp = client
        .put(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .json(&update_body)
        .send()
        .await
        .expect("send put message transformations object");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let updated: serde_json::Value = resp.json().await.expect("json updated object");
    assert_eq!(updated["name"], json!("obj_t1"));
    assert_eq!(updated["topics"], json!(["sensors/updated/#"]));
}

#[tokio::test]
async fn test_get_single_transformation_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("single_t1"))
        .expect("insert transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let resp = client
        .get(format!(
            "{base}/api/v5/message_transformations/transformation/single_t1"
        ))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get transformation by name");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let record: serde_json::Value = resp.json().await.expect("json single record");
    assert_eq!(record["name"], json!("single_t1"));
}

#[tokio::test]
async fn test_reorder_validates_chain_names_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("reorder_a"))
        .expect("insert reorder_a");
    state
        .transformations
        .insert(sample_record("reorder_b"))
        .expect("insert reorder_b");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let reorder_body = json!({
        "order": ["reorder_b", "reorder_a"]
    });
    let resp = client
        .post(format!("{base}/api/v5/message_transformations/reorder"))
        .bearer_auth(&admin_secret)
        .json(&reorder_body)
        .send()
        .await
        .expect("send post reorder");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn test_reorder_stores_reordered_chain_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("store_a"))
        .expect("insert store_a");
    state
        .transformations
        .insert(sample_record("store_b"))
        .expect("insert store_b");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let reorder_body = json!({
        "order": ["store_b", "store_a"]
    });
    let resp = client
        .post(format!("{base}/api/v5/message_transformations/reorder"))
        .bearer_auth(&admin_secret)
        .json(&reorder_body)
        .send()
        .await
        .expect("send post reorder");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    let list_resp = client
        .get(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get message transformations");
    assert_eq!(list_resp.status(), reqwest::StatusCode::OK);
    let array: serde_json::Value = list_resp.json().await.expect("json list");
    let names: Vec<&str> = array
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|r| r["name"].as_str())
        .collect();
    assert_eq!(names, vec!["store_b", "store_a"]);
}

#[tokio::test]
async fn test_set_transformation_enabled_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("enable_t1"))
        .expect("insert transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let resp = client
        .post(format!(
            "{base}/api/v5/message_transformations/transformation/enable_t1/enable/false"
        ))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send post enable false");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    let entry = state
        .transformations
        .get("enable_t1")
        .expect("entry exists");
    assert!(!entry.enable, "enable flag must flip to false");
}

#[tokio::test]
async fn test_delete_transformation_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("delete_t1"))
        .expect("insert transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let resp = client
        .delete(format!(
            "{base}/api/v5/message_transformations/transformation/delete_t1"
        ))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send delete transformation");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    assert!(state.transformations.get("delete_t1").is_none());
}

#[tokio::test]
async fn test_steps_snapshot_recovers_poisoned_lock() {
    let (_, _, state, _) = start_server().await;

    state
        .transformations
        .insert(sample_record("steps_t1"))
        .expect("insert transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let steps = state.transformations.steps_snapshot();
    assert!(!steps.is_empty(), "steps_snapshot must return active steps");
}

#[tokio::test]
async fn test_seed_from_registry_populates_from_snapshot_recovers_poisoned_lock() {
    let (_, _, state, _) = start_server().await;

    let entry = broker_config::TransformationEntry {
        name: "seed_snap_1".to_string(),
        topics: vec!["sensors/#".to_string()],
        failure_action: "drop".to_string(),
        enable: true,
        operations: vec![],
        config: String::new(),
    };
    let conf = broker_config::TransformationsConf {
        transformations: vec![entry],
    };
    state
        .config
        .commit_transformations(conf)
        .expect("commit transformations");

    let store = Arc::new(TransformChainStore::new());
    let store_clone = Arc::clone(&store);
    let poison_result = tokio::task::spawn_blocking(move || {
        store_clone.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    store.seed_from_registry(&state.config);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.len(), 1, "seed must populate store from snapshot");
    assert_eq!(snapshot[0].name, "seed_snap_1");
}

#[tokio::test]
async fn test_seed_from_registry_attaches_registry_recovers_poisoned_lock() {
    let (_, _, state, _) = start_server().await;

    let store = Arc::new(TransformChainStore::new());
    let store_clone = Arc::clone(&store);
    let poison_result = tokio::task::spawn_blocking(move || {
        store_clone.poison_registry_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    store.seed_from_registry(&state.config);
    assert!(
        store.persist().is_ok(),
        "registry must be attached and persist successfully"
    );
}

#[tokio::test]
async fn test_from_registry_seeded_from_config_recovers_poisoned_lock() {
    let (_, _, state, _) = start_server().await;

    let entry = broker_config::TransformationEntry {
        name: "from_reg_1".to_string(),
        topics: vec!["sensors/#".to_string()],
        failure_action: "drop".to_string(),
        enable: true,
        operations: vec![],
        config: String::new(),
    };
    let conf = broker_config::TransformationsConf {
        transformations: vec![entry],
    };
    state
        .config
        .commit_transformations(conf)
        .expect("commit transformations");

    let store = TransformChainStore::from_registry(&state.config);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].name, "from_reg_1");
    assert!(store.persist().is_ok());
}

#[tokio::test]
async fn test_put_transformation_exports_chain_recovers_poisoned_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("export_t1"))
        .expect("insert transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let update_body = sample_transformation("export_t1");
    let resp = client
        .put(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .json(&update_body)
        .send()
        .await
        .expect("send put message transformations");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let conf = state.config.snapshot().transformations.clone();
    assert!(
        conf.transformations.iter().any(|t| t.name == "export_t1"),
        "persisted config must contain export_t1"
    );
}

#[tokio::test]
async fn test_put_transformation_persists_recovers_poisoned_registry_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("reg_t1"))
        .expect("insert transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_registry_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let update_body = sample_transformation("reg_t1");
    let resp = client
        .put(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .json(&update_body)
        .send()
        .await
        .expect("send put message transformations");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}

#[tokio::test]
async fn test_put_transformation_persists_recovers_poisoned_save_lock() {
    let (base, admin_secret, state, _) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .expect("client builds");

    state
        .transformations
        .insert(sample_record("save_t1"))
        .expect("insert transformation");

    let store = Arc::clone(&state.transformations);
    let poison_result = tokio::task::spawn_blocking(move || {
        store.poison_save_lock_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let update_body = sample_transformation("save_t1");
    let resp = client
        .put(format!("{base}/api/v5/message_transformations"))
        .bearer_auth(&admin_secret)
        .json(&update_body)
        .send()
        .await
        .expect("send put message transformations");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
}
