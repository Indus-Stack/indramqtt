//! HTTP API integration tests for object-storage batching and RabbitMQ pooling.
//!
//! Exercises S3 and Azure Blob batching, linger flushes, deferred metrics, and
//! RabbitMQ channel pooling and `properties_template` through `/api/v1` and
//! `/api/v1` rules and `POST /api/v1/publish`.

#[cfg(feature = "rabbitmq")]
#[path = "../../broker-connectors/src/amqp_test_server.rs"]
mod amqp_test_server;

use std::path::PathBuf;
#[cfg(any(feature = "s3", feature = "azure_blob"))]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
#[cfg(any(feature = "s3", feature = "azure_blob", feature = "rabbitmq"))]
use std::time::Duration;
#[cfg(any(feature = "s3", feature = "azure_blob"))]
use std::time::Instant;
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(feature = "s3", feature = "azure_blob"))]
use axum::body::Bytes as AxumBytes;
#[cfg(any(feature = "s3", feature = "azure_blob"))]
use axum::extract::State;
#[cfg(any(feature = "s3", feature = "azure_blob"))]
use axum::http::{StatusCode as AxumStatus, Uri};
#[cfg(any(feature = "s3", feature = "azure_blob"))]
use axum::routing::put;
#[cfg(any(feature = "s3", feature = "azure_blob"))]
use axum::Router;
use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_auth::MemoryAuth;
use broker_config::ConfigRegistry;
use broker_observability::Metrics;
use broker_router::{ConnTable, Router as SubscriptionRouter};
use broker_rules::{BackpressurePolicy, RuleEngine};
use broker_session::SessionManager;
use brokerlink::BrokerFrame;
use reqwest::StatusCode;
use serde_json::{json, Value};
use tokio::net::TcpListener;

/// Poll interval for asynchronous object-storage PUTs and metrics settlement.
/// Reason: 20 ms keeps test runtime low without busy-spinning.
#[cfg(any(feature = "s3", feature = "azure_blob"))]
const POLL_INTERVAL_MS: u64 = 20;

/// Maximum wait for asynchronous object-storage flushes and metrics settlement.
/// Reason: 3 000 ms exceeds the 150 ms batch linger with headroom for CI load.
#[cfg(any(feature = "s3", feature = "azure_blob"))]
const POLL_DEADLINE_MS: u64 = 3_000;

/// Gap between message 1 and message 2 in the Azure Blob default linger check.
/// Reason: 150 ms exceeds the 100 ms sentinel linger mapped from `0 s` while
/// staying well below the 5 s default linger when `batch_size > 1`.
#[cfg(feature = "azure_blob")]
const AZURE_DEFAULT_LINGER_GAP_MS: u64 = 150;

/// Timeout for one concurrent RabbitMQ HTTP publish wave.
/// Reason: 5 s leaves headroom above two 120 ms confirm waves on loaded CI.
#[cfg(feature = "rabbitmq")]
const RMQ_CONCURRENT_TIMEOUT_SECS: u64 = 5;

/// Loopback AMQP confirm delay used to prove channel-pool concurrency bounds.
/// Reason: 120 ms holds publishes in flight long enough to saturate `pool_size`.
#[cfg(feature = "rabbitmq")]
const RMQ_ACK_DELAY_MS: u64 = 120;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "indramqtt-cx10-{label}-{}-{nanos}-{seq}",
        std::process::id()
    ))
}

async fn start_api() -> (String, ApiState, PathBuf) {
    let dir = unique_dir("api");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("load config registry"));
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let sessions = Arc::new(SessionManager::new());
    let sub_router = Arc::new(SubscriptionRouter::new());
    let metrics = Arc::new(Metrics::new());
    let auth = Arc::new(MemoryAuth::new());
    let conns = Arc::new(ConnTable::default());
    let (edge_tx, _edge_rx) = tokio::sync::mpsc::unbounded_channel::<BrokerFrame>();
    let state = ApiState::new(
        engine,
        sessions,
        sub_router,
        metrics,
        auth,
        conns,
        registry,
        "indra-node-cx10".to_string(),
        edge_tx,
    );
    let app = broker_api::router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind api listener");
    let port = listener.local_addr().expect("api addr").port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://127.0.0.1:{port}"), state, dir)
}

async fn allow_loopback_ssrf(client: &reqwest::Client, base: &str, token: &str) {
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(token)
        .json(&json!({"ssrf": {"enable": true, "allow_cidrs": ["127.0.0.1/32"]}}))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);
}

fn issue_admin_token(state: &ApiState) -> String {
    state
        .admin_users
        .create("cx10_admin", "AdminPass1!", AdminRole::Administrator, "")
        .expect("create admin");
    state.tokens.issue("cx10_admin", AdminRole::Administrator)
}

async fn start_api_client(allow_ssrf: bool) -> (String, PathBuf, reqwest::Client, String) {
    let (base, state, dir) = start_api().await;
    let client = reqwest::Client::new();
    let token = issue_admin_token(&state);
    if allow_ssrf {
        allow_loopback_ssrf(&client, &base, &token).await;
    }
    (base, dir, client, token)
}

async fn get_json(client: &reqwest::Client, url: String, token: &str) -> (StatusCode, Value) {
    let res = client
        .get(url)
        .bearer_auth(token)
        .send()
        .await
        .expect("get json");
    let status = res.status();
    let body: Value = res.json().await.expect("parse json response");
    (status, body)
}

#[cfg(any(feature = "s3", feature = "azure_blob", feature = "rabbitmq"))]
async fn post_json(
    client: &reqwest::Client,
    url: String,
    token: &str,
    body: &Value,
) -> reqwest::Response {
    client
        .post(url)
        .bearer_auth(token)
        .json(body)
        .send()
        .await
        .expect("post json")
}

#[cfg(any(feature = "s3", feature = "azure_blob"))]
async fn delete_path(client: &reqwest::Client, url: String, token: &str) {
    let res = client
        .delete(url)
        .bearer_auth(token)
        .send()
        .await
        .expect("delete request");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[cfg(any(feature = "s3", feature = "azure_blob", feature = "rabbitmq"))]
async fn create_v5_rule(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    id: &str,
    topic_filter: &str,
    action_name: &str,
) {
    let res = post_json(
        client,
        format!("{base}/api/v1/rules"),
        token,
        &json!({
            "id": id,
            "name": id,
            "sql": format!("SELECT * FROM \"{topic_filter}\""),
            "actions": [action_name]
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED, "create v5 rule {id}");
}

#[cfg(any(feature = "s3", feature = "azure_blob", feature = "rabbitmq"))]
async fn publish_v5(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    topic: &str,
    payload: &str,
    qos: u8,
) {
    let res = post_json(
        client,
        format!("{base}/api/v1/publish"),
        token,
        &json!({
            "topic": topic,
            "payload": payload,
            "qos": qos
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::ACCEPTED, "publish {topic}");
}

#[cfg(any(feature = "s3", feature = "azure_blob"))]
async fn publish_seq(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    topic: &str,
    count: usize,
    field: &str,
    qos: u8,
) {
    for i in 0..count {
        publish_v5(
            client,
            base,
            token,
            topic,
            &format!(r#"{{"{field}":{i}}}"#),
            qos,
        )
        .await;
    }
}

#[cfg(feature = "rabbitmq")]
async fn publish_concurrent_v5(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    topic: &'static str,
    range: std::ops::Range<usize>,
    qos: u8,
    timeout_msg: &'static str,
) {
    let mut handles = Vec::new();
    for i in range {
        let client = client.clone();
        let base = base.to_string();
        let token = token.to_string();
        handles.push(tokio::spawn(async move {
            publish_v5(
                &client,
                &base,
                &token,
                topic,
                &format!(r#"{{"i":{i}}}"#),
                qos,
            )
            .await;
        }));
    }
    tokio::time::timeout(Duration::from_secs(RMQ_CONCURRENT_TIMEOUT_SECS), async {
        for h in handles {
            h.await.expect("join concurrent publish");
        }
    })
    .await
    .expect(timeout_msg);
}

#[cfg(any(feature = "s3", feature = "azure_blob"))]
type PutLog = Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>;

#[cfg(any(feature = "s3", feature = "azure_blob"))]
#[derive(Clone, Default)]
struct RecordedPuts {
    puts: PutLog,
    fail_puts: Arc<AtomicBool>,
    failed_attempts: Arc<AtomicU64>,
}

#[cfg(any(feature = "s3", feature = "azure_blob"))]
async fn start_object_put_server(azure_mode: bool) -> (String, RecordedPuts) {
    let state = RecordedPuts::default();
    let app = Router::new()
        .fallback(put(
            move |State(rec): State<RecordedPuts>, uri: Uri, body: AxumBytes| async move {
                let path = uri.to_string();
                if azure_mode && uri.query().unwrap_or("").contains("restype=container") {
                    return (AxumStatus::CREATED, "");
                }
                if rec.fail_puts.load(Ordering::SeqCst) {
                    rec.failed_attempts.fetch_add(1, Ordering::SeqCst);
                    return (AxumStatus::INTERNAL_SERVER_ERROR, "forced flush failure");
                }
                rec.puts
                    .lock()
                    .expect("puts lock")
                    .push((path, body.to_vec()));
                (AxumStatus::CREATED, "")
            },
        ))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind object listener");
    let port = listener.local_addr().expect("object addr").port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://127.0.0.1:{port}"), state)
}

#[cfg(any(feature = "s3", feature = "azure_blob"))]
async fn poll_recorded_puts(recorded: &RecordedPuts, want: usize) -> Vec<(String, Vec<u8>)> {
    let deadline = Instant::now() + Duration::from_millis(POLL_DEADLINE_MS);
    loop {
        let puts = recorded.puts.lock().expect("puts lock").clone();
        if puts.len() >= want {
            return puts;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {want} PUTs, saw {}",
            puts.len()
        );
        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
}

#[cfg(any(feature = "s3", feature = "azure_blob"))]
async fn poll_metric_eq(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    key: &str,
    want: u64,
) -> Value {
    let deadline = Instant::now() + Duration::from_millis(POLL_DEADLINE_MS);
    loop {
        let (status, body) = get_json(client, url.to_string(), token).await;
        assert_eq!(status, StatusCode::OK, "GET {url}: {body}");
        if body["metrics"][key].as_u64() == Some(want) {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {url} metrics[{key}] == {want}, last={body}"
        );
        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
}

#[tokio::test]
async fn mn31_rabbitmq_post_schema_exposes_pool_size_http() {
    let (base, _dir, client, token) = start_api_client(false).await;
    let (status, raw_body) = get_json(
        &client,
        format!("{base}/api/v1/schemas/rabbitmq.post"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{raw_body}");
    let schema_text = raw_body
        .as_str()
        .expect("schema response body must be a JSON string");
    let schema: Value =
        serde_json::from_str(schema_text).expect("schema body string must parse as JSON");

    let pool_size = &schema["properties"]["pool_size"];
    assert_eq!(pool_size["type"], json!("integer"));
    assert_eq!(pool_size["default"], json!(8));
    assert_eq!(pool_size["minimum"], json!(1));
    assert_eq!(pool_size["maximum"], json!(64));
    assert_eq!(
        schema["required"],
        json!(["name", "server", "username", "password"])
    );
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn cx10_s3_batching_and_linger_via_http_api() {
    let (base, _dir, client, token) = start_api_client(true).await;

    let (s3_url, recorded) = start_object_put_server(false).await;
    let res = post_json(
        &client,
        format!("{base}/api/v1/connectors"),
        &token,
        &json!({
            "type": "s3", "name": "s3_conn", "url": s3_url,
            "region": "us-east-1", "access_key_id": "", "secret_access_key": ""
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);

    // 1. batch_size: 10 defers success while buffered and packs 10 records into 1 PUT.
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "s3", "name": "s3_batch10", "connector": "s3_conn",
            "parameters": { "bucket": "telemetry-bucket", "key": "logs/${seq}.ndjson" },
            "resource_opts": { "batch_size": 10 }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "s3_batch10_rule",
        "sensors/s3_b10",
        "s3_batch10",
    )
    .await;

    publish_seq(&client, &base, &token, "sensors/s3_b10", 9, "i", 1).await;
    assert_eq!(recorded.puts.lock().expect("puts lock").len(), 0);
    let (status, act_mid) = get_json(
        &client,
        format!("{base}/api/v1/actions/s3_batch10/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(act_mid["metrics"]["matched"], json!(9));
    assert_eq!(act_mid["metrics"]["success"], json!(0));
    assert_eq!(act_mid["metrics"]["failed"], json!(0));
    let (status, rule_mid) = get_json(
        &client,
        format!("{base}/api/v1/rules/s3_batch10_rule/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rule_mid["metrics"]["actions.total"], json!(9));
    assert_eq!(rule_mid["metrics"]["actions.success"], json!(0));
    assert_eq!(rule_mid["metrics"]["actions.failed"], json!(0));

    publish_v5(&client, &base, &token, "sensors/s3_b10", r#"{"i":9}"#, 1).await;
    let puts = recorded.puts.lock().expect("puts lock").clone();
    assert_eq!(puts.len(), 1, "batch_size 10 must issue exactly 1 HTTP PUT");
    assert_eq!(String::from_utf8_lossy(&puts[0].1).lines().count(), 10);
    let (status, act_done) = get_json(
        &client,
        format!("{base}/api/v1/actions/s3_batch10/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(act_done["metrics"]["matched"], json!(10));
    assert_eq!(act_done["metrics"]["success"], json!(10));
    assert_eq!(act_done["metrics"]["failed"], json!(0));
    let (status, rule_done) = get_json(
        &client,
        format!("{base}/api/v1/rules/s3_batch10_rule/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rule_done["metrics"]["actions.total"], json!(10));
    assert_eq!(rule_done["metrics"]["actions.success"], json!(10));
    assert_eq!(rule_done["metrics"]["actions.failed"], json!(0));
    recorded.puts.lock().expect("puts lock").clear();

    // 2. Omitted batch_size defaults to 1 (1 HTTP PUT per message).
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "s3", "name": "s3_default", "connector": "s3_conn",
            "parameters": { "bucket": "telemetry-bucket", "key": "default/${seq}.ndjson" }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "s3_default_rule",
        "sensors/s3_def",
        "s3_default",
    )
    .await;
    publish_seq(&client, &base, &token, "sensors/s3_def", 3, "d", 0).await;
    assert_eq!(recorded.puts.lock().expect("puts lock").len(), 3);
    recorded.puts.lock().expect("puts lock").clear();

    // 3. batch_time > 0 flushes a partial batch after linger and settles success metrics.
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "s3", "name": "s3_linger", "connector": "s3_conn",
            "parameters": { "bucket": "telemetry-bucket", "key": "linger/${seq}.ndjson" },
            "resource_opts": { "batch_size": 10, "batch_time": "150ms" }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "s3_linger_rule",
        "sensors/s3_lin",
        "s3_linger",
    )
    .await;
    publish_seq(&client, &base, &token, "sensors/s3_lin", 3, "l", 0).await;
    let puts = poll_recorded_puts(&recorded, 1).await;
    assert_eq!(puts.len(), 1, "linger must flush partial batch in 1 PUT");
    assert_eq!(String::from_utf8_lossy(&puts[0].1).lines().count(), 3);
    let act_lin = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/actions/s3_linger/metrics"),
        &token,
        "success",
        3,
    )
    .await;
    assert_eq!(act_lin["metrics"]["failed"], json!(0));
    let rule_lin = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/rules/s3_linger_rule/metrics"),
        &token,
        "actions.success",
        3,
    )
    .await;
    assert_eq!(rule_lin["metrics"]["actions.failed"], json!(0));
    recorded.puts.lock().expect("puts lock").clear();

    // 4. Deleting referencing rule then action triggers stop flush via HTTP.
    publish_seq(&client, &base, &token, "sensors/s3_b10", 4, "s", 0).await;
    assert_eq!(recorded.puts.lock().expect("puts lock").len(), 0);
    let (status, act_buf) = get_json(
        &client,
        format!("{base}/api/v1/actions/s3_batch10/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(act_buf["metrics"]["success"], json!(10));
    delete_path(
        &client,
        format!("{base}/api/v1/rules/s3_batch10_rule"),
        &token,
    )
    .await;
    delete_path(&client, format!("{base}/api/v1/actions/s3_batch10"), &token).await;
    let puts = recorded.puts.lock().expect("puts lock").clone();
    assert_eq!(puts.len(), 1);
    assert_eq!(String::from_utf8_lossy(&puts[0].1).lines().count(), 4);
    recorded.puts.lock().expect("puts lock").clear();

    // 5. Periodic flush failure (HTTP 500) settles failed on action and rule metrics.
    recorded.fail_puts.store(true, Ordering::SeqCst);
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "s3", "name": "s3_fail", "connector": "s3_conn",
            "parameters": { "bucket": "telemetry-bucket", "key": "fail/${seq}.ndjson" },
            "resource_opts": { "batch_size": 10, "batch_time": "150ms" }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "s3_fail_rule",
        "sensors/s3_fail",
        "s3_fail",
    )
    .await;
    publish_seq(&client, &base, &token, "sensors/s3_fail", 3, "f", 0).await;
    let act_fail = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/actions/s3_fail/metrics"),
        &token,
        "failed",
        3,
    )
    .await;
    assert_eq!(act_fail["metrics"]["success"], json!(0));
    assert_eq!(act_fail["metrics"]["matched"], json!(3));
    let rule_fail = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/rules/s3_fail_rule/metrics"),
        &token,
        "actions.failed",
        3,
    )
    .await;
    assert_eq!(rule_fail["metrics"]["actions.success"], json!(0));
    assert_eq!(rule_fail["metrics"]["actions.total"], json!(3));
    assert!(recorded.puts.lock().expect("puts lock").is_empty());
    assert!(recorded.failed_attempts.load(Ordering::SeqCst) >= 1);
}

#[cfg(feature = "azure_blob")]
#[tokio::test]
async fn cx10_azure_blob_batching_and_linger_via_http_api() {
    let (base, _dir, client, token) = start_api_client(true).await;

    let (az_url, recorded) = start_object_put_server(true).await;
    let res = post_json(
        &client,
        format!("{base}/api/v1/connectors"),
        &token,
        &json!({
            "type": "azure_blob", "name": "az_conn", "endpoint": az_url,
            "account_name": "devstoreaccount1",
            "account_key": "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);

    // 1. batch_size: 10 defers success while buffered and packs 10 records into 1 PUT.
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "azure_blob", "name": "az_batch10", "connector": "az_conn",
            "parameters": { "container": "telemetry", "blob": "logs/${batch_id}.ndjson" },
            "resource_opts": { "batch_size": 10 }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "az_batch10_rule",
        "sensors/az_b10",
        "az_batch10",
    )
    .await;

    publish_seq(&client, &base, &token, "sensors/az_b10", 9, "i", 1).await;
    assert_eq!(recorded.puts.lock().expect("puts lock").len(), 0);
    let (status, act_mid) = get_json(
        &client,
        format!("{base}/api/v1/actions/az_batch10/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(act_mid["metrics"]["matched"], json!(9));
    assert_eq!(act_mid["metrics"]["success"], json!(0));
    assert_eq!(act_mid["metrics"]["failed"], json!(0));
    let (status, rule_mid) = get_json(
        &client,
        format!("{base}/api/v1/rules/az_batch10_rule/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rule_mid["metrics"]["actions.total"], json!(9));
    assert_eq!(rule_mid["metrics"]["actions.success"], json!(0));
    assert_eq!(rule_mid["metrics"]["actions.failed"], json!(0));

    publish_v5(&client, &base, &token, "sensors/az_b10", r#"{"i":9}"#, 1).await;
    let puts = recorded.puts.lock().expect("puts lock").clone();
    assert_eq!(puts.len(), 1, "batch_size 10 must issue 1 blob PUT");
    assert_eq!(String::from_utf8_lossy(&puts[0].1).lines().count(), 10);
    let (status, act_done) = get_json(
        &client,
        format!("{base}/api/v1/actions/az_batch10/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(act_done["metrics"]["matched"], json!(10));
    assert_eq!(act_done["metrics"]["success"], json!(10));
    assert_eq!(act_done["metrics"]["failed"], json!(0));
    let (status, rule_done) = get_json(
        &client,
        format!("{base}/api/v1/rules/az_batch10_rule/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rule_done["metrics"]["actions.total"], json!(10));
    assert_eq!(rule_done["metrics"]["actions.success"], json!(10));
    assert_eq!(rule_done["metrics"]["actions.failed"], json!(0));
    recorded.puts.lock().expect("puts lock").clear();

    // 2. Omitted batch_size defaults to 1.
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "azure_blob", "name": "az_default", "connector": "az_conn",
            "parameters": { "container": "telemetry", "blob": "default/${batch_id}.ndjson" }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "az_default_rule",
        "sensors/az_def",
        "az_default",
    )
    .await;
    publish_seq(&client, &base, &token, "sensors/az_def", 3, "d", 0).await;
    assert_eq!(recorded.puts.lock().expect("puts lock").len(), 3);
    recorded.puts.lock().expect("puts lock").clear();

    // 3. batch_time > 0 flushes a partial batch after linger and settles success metrics.
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "azure_blob", "name": "az_linger", "connector": "az_conn",
            "parameters": { "container": "telemetry", "blob": "linger/${batch_id}.ndjson" },
            "resource_opts": { "batch_size": 10, "batch_time": "150ms" }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "az_linger_rule",
        "sensors/az_lin",
        "az_linger",
    )
    .await;
    publish_seq(&client, &base, &token, "sensors/az_lin", 3, "l", 0).await;
    let puts = poll_recorded_puts(&recorded, 1).await;
    assert_eq!(
        puts.len(),
        1,
        "linger must flush partial batch in 1 blob PUT"
    );
    assert_eq!(String::from_utf8_lossy(&puts[0].1).lines().count(), 3);
    let act_lin = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/actions/az_linger/metrics"),
        &token,
        "success",
        3,
    )
    .await;
    assert_eq!(act_lin["metrics"]["failed"], json!(0));
    let rule_lin = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/rules/az_linger_rule/metrics"),
        &token,
        "actions.success",
        3,
    )
    .await;
    assert_eq!(rule_lin["metrics"]["actions.failed"], json!(0));
    recorded.puts.lock().expect("puts lock").clear();

    // 4. Deleting referencing rule then action triggers stop flush via HTTP.
    publish_seq(&client, &base, &token, "sensors/az_b10", 4, "s", 0).await;
    assert_eq!(recorded.puts.lock().expect("puts lock").len(), 0);
    let (status, act_buf) = get_json(
        &client,
        format!("{base}/api/v1/actions/az_batch10/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(act_buf["metrics"]["success"], json!(10));
    delete_path(
        &client,
        format!("{base}/api/v1/rules/az_batch10_rule"),
        &token,
    )
    .await;
    delete_path(&client, format!("{base}/api/v1/actions/az_batch10"), &token).await;
    let puts = recorded.puts.lock().expect("puts lock").clone();
    assert_eq!(puts.len(), 1);
    assert_eq!(String::from_utf8_lossy(&puts[0].1).lines().count(), 4);
    recorded.puts.lock().expect("puts lock").clear();

    // 5. Omitted batch_time with batch_size = 3 uses 5 s linger (no early 100 ms flush).
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "azure_blob", "name": "az_default_linger", "connector": "az_conn",
            "parameters": { "container": "telemetry", "blob": "dlin/${batch_id}.ndjson" },
            "resource_opts": { "batch_size": 3 }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "az_default_linger_rule",
        "sensors/az_dlin",
        "az_default_linger",
    )
    .await;
    publish_v5(&client, &base, &token, "sensors/az_dlin", r#"{"k":1}"#, 0).await;
    assert_eq!(recorded.puts.lock().expect("puts lock").len(), 0);
    tokio::time::sleep(Duration::from_millis(AZURE_DEFAULT_LINGER_GAP_MS)).await;
    publish_v5(&client, &base, &token, "sensors/az_dlin", r#"{"k":2}"#, 0).await;
    assert_eq!(
        recorded.puts.lock().expect("puts lock").len(),
        0,
        "5 s default linger must not flush 2 lines early at 150 ms"
    );
    publish_v5(&client, &base, &token, "sensors/az_dlin", r#"{"k":3}"#, 0).await;
    let puts = recorded.puts.lock().expect("puts lock").clone();
    assert_eq!(
        puts.len(),
        1,
        "batch_size 3 with omitted batch_time must pack 3 lines into 1 blob PUT"
    );
    assert_eq!(String::from_utf8_lossy(&puts[0].1).lines().count(), 3);
    let (status, act_dl) = get_json(
        &client,
        format!("{base}/api/v1/actions/az_default_linger/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(act_dl["metrics"]["success"], json!(3));
    assert_eq!(act_dl["metrics"]["failed"], json!(0));
    let (status, rule_dl) = get_json(
        &client,
        format!("{base}/api/v1/rules/az_default_linger_rule/metrics"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rule_dl["metrics"]["actions.success"], json!(3));
    assert_eq!(rule_dl["metrics"]["actions.failed"], json!(0));
    recorded.puts.lock().expect("puts lock").clear();

    // 6. Periodic flush failure (HTTP 500) settles failed on action and rule metrics.
    recorded.fail_puts.store(true, Ordering::SeqCst);
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "azure_blob", "name": "az_fail", "connector": "az_conn",
            "parameters": { "container": "telemetry", "blob": "fail/${batch_id}.ndjson" },
            "resource_opts": { "batch_size": 10, "batch_time": "150ms" }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "az_fail_rule",
        "sensors/az_fail",
        "az_fail",
    )
    .await;
    publish_seq(&client, &base, &token, "sensors/az_fail", 3, "f", 0).await;
    let act_fail = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/actions/az_fail/metrics"),
        &token,
        "failed",
        3,
    )
    .await;
    assert_eq!(act_fail["metrics"]["success"], json!(0));
    assert_eq!(act_fail["metrics"]["matched"], json!(3));
    let rule_fail = poll_metric_eq(
        &client,
        &format!("{base}/api/v1/rules/az_fail_rule/metrics"),
        &token,
        "actions.failed",
        3,
    )
    .await;
    assert_eq!(rule_fail["metrics"]["actions.success"], json!(0));
    assert_eq!(rule_fail["metrics"]["actions.total"], json!(3));
    assert!(recorded.puts.lock().expect("puts lock").is_empty());
    assert!(recorded.failed_attempts.load(Ordering::SeqCst) >= 1);
}

#[cfg(feature = "rabbitmq")]
fn sample_rmq_properties() -> Value {
    json!([
        {"key": "content_type", "value": "application/json"},
        {"key": "content_encoding", "value": "utf-8"},
        {"key": "correlation_id", "value": "corr-${topic}"},
        {"key": "reply_to", "value": "reply.q"},
        {"key": "message_id", "value": "id-${payload}"},
        {"key": "expiration", "value": "60000"},
        {"key": "app_id", "value": "indramqtt"},
        {"key": "kind", "value": "telemetry"},
        {"key": "user_id", "value": "guest"}
    ])
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn cx10_rabbitmq_pool_size_and_properties_template_api() {
    let (base, _dir, client, token) = start_api_client(true).await;

    for bad_pool in [0_u64, 65_u64] {
        let res = post_json(
            &client,
            format!("{base}/api/v1/connectors"),
            &token,
            &json!({
                "type": "rabbitmq", "name": format!("rmq_bad_{bad_pool}"),
                "servers": "127.0.0.1:5672", "username": "guest", "password": "guest",
                "pool_size": bad_pool
            }),
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    let res = post_json(
        &client,
        format!("{base}/api/v1/connectors"),
        &token,
        &json!({
            "type": "rabbitmq", "name": "rmq_pool16",
            "servers": "127.0.0.1:5672", "username": "guest", "password": "guest",
            "pool_size": 16
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: Value = res.json().await.expect("connector json");
    assert_eq!(body["pool_size"], 16);

    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "rabbitmq", "name": "rmq_bad_props", "connector": "rmq_pool16",
            "parameters": {
                "routing_key": "sensor.${topic}",
                "properties_template": [{"key": "invalid_prop", "value": "x"}]
            }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let expected_props = sample_rmq_properties();
    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "rabbitmq", "name": "rmq_props_ok", "connector": "rmq_pool16",
            "parameters": {
                "exchange": "telemetry", "routing_key": "sensor.${topic}",
                "properties_template": expected_props
            }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);

    let (status, action) = get_json(
        &client,
        format!("{base}/api/v1/actions/rmq_props_ok"),
        &token,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(action["parameters"]["properties_template"], expected_props);
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn cx10_rabbitmq_sink_renders_properties_template_and_validates_pool_size() {
    use amqp_test_server::{start_loopback_amqp, LoopbackAmqpOptions};
    use broker_connectors::rabbitmq::LapinRabbitTransport;

    assert!(
        LapinRabbitTransport::with_pool_size("amqp://guest:guest@127.0.0.1:5672/%2f", 0).is_err()
    );
    assert!(
        LapinRabbitTransport::with_pool_size("amqp://guest:guest@127.0.0.1:5672/%2f", 65).is_err()
    );
    let t = LapinRabbitTransport::with_pool_size("amqp://guest:guest@127.0.0.1:5672/%2f", 16)
        .expect("valid pool_size 16");
    assert_eq!(t.pool_size(), 16);

    // Exercise the full production entry path: POST /api/v1/connectors,
    // POST /api/v1/actions, POST /api/v1/rules, and POST /api/v1/publish.
    let (amqp_port, _amqp_url, amqp_state) =
        start_loopback_amqp(LoopbackAmqpOptions::default()).await;
    let (base, _dir, client, token) = start_api_client(true).await;

    let res = post_json(
        &client,
        format!("{base}/api/v1/connectors"),
        &token,
        &json!({
            "type": "rabbitmq", "name": "rmq_pool16",
            "servers": format!("127.0.0.1:{amqp_port}"),
            "username": "guest", "password": "guest", "pool_size": 16
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "rabbitmq", "name": "rmq_render_ok", "connector": "rmq_pool16",
            "parameters": {
                "exchange": "telemetry", "routing_key": "sensor.${topic}",
                "properties_template": sample_rmq_properties()
            }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "rmq_render_rule",
        "devices/alpha",
        "rmq_render_ok",
    )
    .await;

    publish_v5(&client, &base, &token, "devices/alpha", r#"{"v":42}"#, 1).await;

    let records = amqp_state.records.lock().expect("records lock").clone();
    assert_eq!(records.len(), 1);
    let rec = &records[0];
    assert_eq!(rec.exchange, "telemetry");
    assert_eq!(rec.routing_key, "sensor.devices.alpha");
    assert_eq!(rec.body, br#"{"v":42}"#);
    assert_eq!(rec.content_type.as_deref(), Some("application/json"));
    assert_eq!(rec.content_encoding.as_deref(), Some("utf-8"));
    assert_eq!(rec.correlation_id.as_deref(), Some("corr-devices/alpha"));
    assert_eq!(rec.reply_to.as_deref(), Some("reply.q"));
    assert_eq!(rec.message_id.as_deref(), Some(r#"id-{"v":42}"#));
    assert_eq!(rec.expiration.as_deref(), Some("60000"));
    assert_eq!(rec.app_id.as_deref(), Some("indramqtt"));
    assert_eq!(rec.kind.as_deref(), Some("telemetry"));
    assert_eq!(rec.user_id.as_deref(), Some("guest"));
    assert_eq!(amqp_state.protocol_violations.load(Ordering::SeqCst), 0);
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn cx10_rabbitmq_concurrent_publishes_across_channels() {
    use amqp_test_server::{start_loopback_amqp, LoopbackAmqpOptions};

    let (amqp_port, _amqp_url, amqp_state) = start_loopback_amqp(LoopbackAmqpOptions {
        barrier_count: 4,
        ack_delay: Duration::from_millis(RMQ_ACK_DELAY_MS),
        ..Default::default()
    })
    .await;
    let (base, _dir, client, token) = start_api_client(true).await;

    let res = post_json(
        &client,
        format!("{base}/api/v1/connectors"),
        &token,
        &json!({
            "type": "rabbitmq", "name": "rmq_pool4",
            "servers": format!("127.0.0.1:{amqp_port}"),
            "username": "guest", "password": "guest", "pool_size": 4
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    // Creating the connector runs one authenticated AMQP probe connection.
    let probe_connections = amqp_state.connections.load(Ordering::SeqCst);
    assert_eq!(probe_connections, 1);

    let res = post_json(
        &client,
        format!("{base}/api/v1/actions"),
        &token,
        &json!({
            "type": "rabbitmq", "name": "rmq_concurrent", "connector": "rmq_pool4",
            "parameters": { "exchange": "telemetry", "routing_key": "sensor.${topic}" }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);
    create_v5_rule(
        &client,
        &base,
        &token,
        "rmq_concurrent_rule",
        "devices/alpha",
        "rmq_concurrent",
    )
    .await;

    // Round 1: 4 concurrent publishes satisfy the 4-way confirm barrier across 4 channels.
    publish_concurrent_v5(
        &client,
        &base,
        &token,
        "devices/alpha",
        0..4,
        0,
        "4 concurrent publishes must not serialize",
    )
    .await;
    assert_eq!(amqp_state.peak_in_flight.load(Ordering::SeqCst), 4);
    assert_eq!(
        amqp_state.opened_channels.lock().expect("channels").len(),
        4
    );
    // Still exactly 1 pooled publish connection after the 1 initial probe connection.
    assert_eq!(
        amqp_state.connections.load(Ordering::SeqCst),
        probe_connections + 1
    );

    // Round 2: 8 concurrent publishes against the ack delay prove the pool_size 4 cap.
    // Default pool_size 8 raises peak_in_flight above 4 and fails this check.
    publish_concurrent_v5(
        &client,
        &base,
        &token,
        "devices/alpha",
        4..12,
        0,
        "round 2 publishes must complete on pooled channels",
    )
    .await;
    assert_eq!(amqp_state.publishes.load(Ordering::SeqCst), 12);
    assert_eq!(amqp_state.peak_in_flight.load(Ordering::SeqCst), 4);
    assert_eq!(
        amqp_state.opened_channels.lock().expect("channels").len(),
        4
    );
    assert_eq!(
        amqp_state.connections.load(Ordering::SeqCst),
        probe_connections + 1
    );
    assert_eq!(amqp_state.protocol_violations.load(Ordering::SeqCst), 0);
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn cx10_rabbitmq_v1_connector_applies_pool_size() {
    use amqp_test_server::{start_loopback_amqp, LoopbackAmqpOptions};

    let (_amqp_port, amqp_url, amqp_state) = start_loopback_amqp(LoopbackAmqpOptions {
        barrier_count: 3,
        ack_delay: Duration::from_millis(RMQ_ACK_DELAY_MS),
        ..Default::default()
    })
    .await;
    let (base, _dir, client, token) = start_api_client(false).await;

    for bad_pool in [0_u64, 65_u64] {
        let res = post_json(
            &client,
            format!("{base}/api/v1/direct/connectors"),
            &token,
            &json!({
                "id": format!("v1_rmq_bad_{bad_pool}"), "kind": "rabbitmq",
                "config": {
                    "endpoint": amqp_url, "exchange": "telemetry",
                    "routing_key_template": "v1.${topic}", "delivery_mode": 2,
                    "pool_size": bad_pool
                }
            }),
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    for (idx, bad_key) in ["", " content_type ", "unsupported_prop"]
        .iter()
        .enumerate()
    {
        let res = post_json(
            &client,
            format!("{base}/api/v1/direct/connectors"),
            &token,
            &json!({
                "id": format!("v1_rmq_bad_prop_{idx}"), "kind": "rabbitmq",
                "config": {
                    "endpoint": amqp_url, "exchange": "telemetry",
                    "routing_key_template": "v1.${topic}", "delivery_mode": 2,
                    "properties_template": [[bad_key, "x"]]
                }
            }),
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    let res = post_json(
        &client,
        format!("{base}/api/v1/direct/connectors"),
        &token,
        &json!({
            "id": "v1_rmq_pool3", "kind": "rabbitmq",
            "config": {
                "endpoint": amqp_url, "exchange": "telemetry",
                "routing_key_template": "v1.${topic}", "delivery_mode": 2,
                "pool_size": 3,
                "properties_template": [["correlation_id", "v1-${topic}"], ["type", "v1_evt"]]
            }
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = post_json(
        &client,
        format!("{base}/api/v1/direct/rules"),
        &token,
        &json!({
            "name": "v1_rmq_pool3_rule",
            "topic_filter": "devices/v1",
            "actions": [{"type": "forwardconnector", "connector_id": "v1_rmq_pool3"}]
        }),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CREATED);

    publish_concurrent_v5(
        &client,
        &base,
        &token,
        "devices/v1",
        0..6,
        1,
        "v1 pool_size 3 must run 3 concurrent channels",
    )
    .await;

    // Default pool_size 8 lets all 6 tasks publish concurrently during the ack delay.
    assert_eq!(amqp_state.publishes.load(Ordering::SeqCst), 6);
    assert_eq!(amqp_state.peak_in_flight.load(Ordering::SeqCst), 3);
    assert_eq!(
        amqp_state.opened_channels.lock().expect("channels").len(),
        3
    );
    assert_eq!(amqp_state.connections.load(Ordering::SeqCst), 1);
    assert_eq!(amqp_state.protocol_violations.load(Ordering::SeqCst), 0);
    let records = amqp_state.records.lock().expect("records lock");
    assert_eq!(records[0].correlation_id.as_deref(), Some("v1-devices/v1"));
    assert_eq!(records[0].kind.as_deref(), Some("v1_evt"));
}
