//! Integration tests for small lock store recovery in broker-api.
//!
//! Verifies that poisoned locks recover when accessed through HTTP API routes
//! or store operations, preventing denial of service.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use broker_protocol::{QoS, Topic, TopicFilter};
use bytes::Bytes;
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

async fn start_server() -> (String, String, ApiState) {
    let _ = init_test_subscriber();
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);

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

    (format!("http://127.0.0.1:{port}"), admin_secret, state)
}

#[tokio::test]
async fn startup_config_recovers_after_lock_poisoning() {
    let subscriber = init_test_subscriber();
    let (base, admin_secret, state) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    let startup_cfg = Arc::clone(&state.startup_config);
    let poison_result = tokio::task::spawn_blocking(move || {
        let _guard = startup_cfg.write();
        panic!("poison startup config lock");
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let resp = client
        .get(format!("{base}/api/v1/config/explain?key=node.id"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get config explain");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("json explanation");
    assert_eq!(body["key"], json!("node.id"));
    assert!(
        subscriber.has_recovery_warn("startup config lock"),
        "recovering startup config lock must emit warning log"
    );
}

#[tokio::test]
async fn collect_registry_recovers_after_lock_poisoning() {
    let subscriber = init_test_subscriber();
    let (base, admin_secret, state) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    // 1. Poison the registry lock and test POST /mcp subscribe_collect
    let collectors = Arc::clone(&state.collectors);
    let poison_result = tokio::task::spawn_blocking(move || {
        collectors.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let subscribe_req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": "subscribe_collect",
            "arguments": {
                "topic_filter": "mcp/test/#",
                "max_messages": 1,
                "timeout_seconds": 1,
                "qos": 0
            }
        }
    });

    let resp = client
        .post(format!("{base}/mcp"))
        .bearer_auth(&admin_secret)
        .json(&subscribe_req)
        .send()
        .await
        .expect("send post mcp subscribe_collect");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("json rpc result");
    assert!(body.get("result").is_some(), "response must contain result");

    // 2. Poison the registry lock and test feed and unregister
    let collectors = Arc::clone(&state.collectors);
    let poison_result = tokio::task::spawn_blocking(move || {
        collectors.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let filter = TopicFilter::new("mcp/active/#").expect("valid topic filter");
    let handle = state
        .collectors
        .register(filter, 0, "default")
        .expect("register collector");

    let topic = Topic::new("mcp/active/data").expect("valid topic");
    let payload = Bytes::from_static(b"feed message");
    state
        .collectors
        .feed("default", &topic, QoS::AtMostOnce, false, &payload);

    drop(handle);
    state.collectors.unregister(1);

    // 3. POST /mcp broker_status returns 200 OK with tool result
    let status_req = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "broker_status",
            "arguments": {}
        }
    });
    let resp = client
        .post(format!("{base}/mcp"))
        .bearer_auth(&admin_secret)
        .json(&status_req)
        .send()
        .await
        .expect("send post mcp broker_status");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("json rpc result");
    assert!(
        body["result"]["content"][0]["text"].as_str().is_some(),
        "broker_status must return status content"
    );

    assert!(
        subscriber.has_recovery_warn("registry lock"),
        "recovering registry lock must emit warning log"
    );
}

#[tokio::test]
async fn audit_log_recovers_after_lock_poisoning() {
    let subscriber = init_test_subscriber();
    let (base, admin_secret, state) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    let audit = Arc::clone(&state.audit);
    let poison_result = tokio::task::spawn_blocking(move || {
        audit.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    let resp = client
        .get(format!("{base}/api/v5/audit"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get audit");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("json audit page");
    assert!(body[0]["data"].is_array(), "data field must be an array");
    assert!(body[0]["meta"].is_object(), "meta field must be an object");
    assert!(
        subscriber.has_recovery_warn("audit log lock"),
        "recovering audit log lock must emit warning log"
    );
}

#[tokio::test]
async fn auto_subscribe_recovers_after_lock_poisoning() {
    let subscriber = init_test_subscriber();
    let (base, admin_secret, state) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    let auto_sub = Arc::clone(&state.auto_subscribe);
    let poison_result = tokio::task::spawn_blocking(move || {
        auto_sub.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    // 1. GET /api/v5/mqtt/auto_subscribe recovers lock
    let resp = client
        .get(format!("{base}/api/v5/mqtt/auto_subscribe"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get auto_subscribe");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let list: serde_json::Value = resp.json().await.expect("json auto_subscribe list");
    assert!(list.is_array(), "response must be array");

    // 2. PUT /api/v5/mqtt/auto_subscribe recovers lock
    let update = json!([
        {"topic": "devices/${clientid}/cmd", "qos": 1, "rh": 0, "rap": 0, "nl": 0}
    ]);
    let resp = client
        .put(format!("{base}/api/v5/mqtt/auto_subscribe"))
        .bearer_auth(&admin_secret)
        .json(&update)
        .send()
        .await
        .expect("send put auto_subscribe");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let updated: serde_json::Value = resp.json().await.expect("json updated list");
    assert_eq!(updated, update);

    assert!(
        subscriber.has_recovery_warn("auto-subscribe lock"),
        "recovering auto-subscribe lock must emit warning log"
    );
}

#[tokio::test]
async fn monitor_history_recovers_after_lock_poisoning() {
    let subscriber = init_test_subscriber();
    let (base, admin_secret, state) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    let monitor = Arc::clone(&state.monitor);
    let poison_result = tokio::task::spawn_blocking(move || {
        monitor.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    // 1. GET /api/v5/monitor recovers lock
    let resp = client
        .get(format!("{base}/api/v5/monitor"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get monitor");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let samples: serde_json::Value = resp.json().await.expect("json monitor samples");
    assert!(samples.is_array());

    // 2. DELETE /api/v5/monitor recovers lock and returns 204
    let resp = client
        .delete(format!("{base}/api/v5/monitor"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send delete monitor");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    // 3. GET /api/v5/monitor/nodes/{node} recovers lock
    let node = &state.node_id;
    let resp = client
        .get(format!("{base}/api/v5/monitor/nodes/{node}"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get monitor node");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let node_samples: serde_json::Value = resp.json().await.expect("json node samples");
    assert!(node_samples.is_array());

    // 4. Calling record on state.monitor after lock poisoning records live points
    let monitor = Arc::clone(&state.monitor);
    let _ = tokio::task::spawn_blocking(move || monitor.poison_for_test()).await;

    let sample = broker_api::v5::monitor::MonitorSample::from_live(
        1_700_000_000,
        broker_api::v5::monitor::LiveCounters::default(),
    );
    state.monitor.record(sample);
    assert_eq!(
        state.monitor.latest().map(|s| s.time_stamp),
        Some(1_700_000_000)
    );

    assert!(
        subscriber.has_recovery_warn("monitor store lock"),
        "recovering monitor store lock must emit warning log"
    );
}

#[tokio::test]
async fn retainer_config_recovers_after_lock_poisoning() {
    let subscriber = init_test_subscriber();
    let (base, admin_secret, state) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    let retainer = Arc::clone(&state.retainer_config);
    let poison_result = tokio::task::spawn_blocking(move || {
        retainer.poison_for_test();
    })
    .await;
    assert!(poison_result.is_err(), "the poison thread must panic");

    // 1. GET /api/v5/mqtt/retainer recovers lock
    let resp = client
        .get(format!("{base}/api/v5/mqtt/retainer"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send get retainer");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let config: serde_json::Value = resp.json().await.expect("json retainer config");
    assert_eq!(config["enable"], json!(true));

    // 2. PUT /api/v5/mqtt/retainer recovers lock
    let update = json!({
        "max_payload_size": "2MB",
        "backend": {"storage_type": "disc", "max_retained_messages": 10}
    });
    let resp = client
        .put(format!("{base}/api/v5/mqtt/retainer"))
        .bearer_auth(&admin_secret)
        .json(&update)
        .send()
        .await
        .expect("send put retainer");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let updated: serde_json::Value = resp.json().await.expect("json updated retainer config");
    assert_eq!(updated["max_payload_size"], json!("2MB"));

    // 3. Calling set_persist_hook and replace executes persistence hook through recovered lock
    let retainer = Arc::clone(&state.retainer_config);
    let _ = tokio::task::spawn_blocking(move || retainer.poison_persist_for_test()).await;

    let hook_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_called_clone = Arc::clone(&hook_called);
    state
        .retainer_config
        .set_persist_hook(Arc::new(move |_cfg| {
            hook_called_clone.store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        }));

    let retainer = Arc::clone(&state.retainer_config);
    let _ = tokio::task::spawn_blocking(move || retainer.poison_for_test()).await;

    let mut cfg = state.retainer_config.get();
    cfg.max_payload_size = (4 * 1024 * 1024).to_string();
    let res = state.retainer_config.replace(cfg);
    assert!(res.is_ok(), "replace must succeed through recovered lock");
    assert!(
        hook_called.load(std::sync::atomic::Ordering::Relaxed),
        "persist hook must be executed"
    );

    assert!(
        subscriber.has_recovery_warn("retainer config lock"),
        "recovering retainer config lock must emit warning log"
    );
}

#[test]
fn mfa_totp_code_generation_and_verification() {
    let secret = b"12345678901234567890";
    let code = broker_api::mfa_totp::totp_code(secret, 1);
    assert_eq!(code.len(), 6, "TOTP code must be 6 digits");
    assert!(
        code.chars().all(|c| c.is_ascii_digit()),
        "TOTP code must be all ascii digits"
    );

    let counter = broker_api::mfa_totp::totp_verify(secret, &code, 30);
    assert_eq!(counter, Some(1), "TOTP verification must match counter");
}
