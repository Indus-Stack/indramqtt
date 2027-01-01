//! Operator HTTP API tests for CX-09 silent-failure and misconfiguration guards.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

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

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "indramqtt-cx09-{label}-{}-{nanos}-{seq}",
        std::process::id()
    ))
}

async fn start_api_with_dir(dir: &std::path::Path) -> (String, ApiState) {
    let registry = Arc::new(ConfigRegistry::load(dir).expect("load config registry"));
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
        "indra-node-cx09".to_string(),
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
    (format!("http://127.0.0.1:{port}"), state)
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
        .create("cx09_admin", "AdminPass1!", AdminRole::Administrator, "")
        .expect("create admin");
    state.tokens.issue("cx09_admin", AdminRole::Administrator)
}

#[tokio::test]
async fn cx09_fallback_actions_rejected_on_post_and_put() {
    let dir = unique_dir("fallback-actions");
    let (base, state) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({ "type": "console", "name": "con-fb" }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(res.status(), StatusCode::CREATED);

    // Non-empty fallback_actions on POST -> 400 BAD_REQUEST.
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "console",
            "name": "act-fb-bad",
            "connector": "con-fb",
            "fallback_actions": [{"kind": "republish", "args": {"topic": "fb"}}]
        }))
        .send()
        .await
        .expect("post non-empty fallback");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // Non-array fallback_actions on POST -> 400 BAD_REQUEST.
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "console",
            "name": "act-fb-str",
            "connector": "con-fb",
            "fallback_actions": "republish"
        }))
        .send()
        .await
        .expect("post non-array fallback");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // Empty array fallback_actions on POST -> 201 CREATED.
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "console",
            "name": "act-fb-ok",
            "connector": "con-fb",
            "fallback_actions": []
        }))
        .send()
        .await
        .expect("post empty fallback");
    assert_eq!(res.status(), StatusCode::CREATED);

    // Non-empty fallback_actions on PUT -> 400 BAD_REQUEST.
    let res = client
        .put(format!("{base}/api/v1/actions/act-fb-ok"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "console",
            "name": "act-fb-ok",
            "connector": "con-fb",
            "fallback_actions": ["other"]
        }))
        .send()
        .await
        .expect("put non-empty fallback");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // Omitted fallback_actions on PUT -> 200 OK.
    let res = client
        .put(format!("{base}/api/v1/actions/act-fb-ok"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "console",
            "name": "act-fb-ok",
            "connector": "con-fb"
        }))
        .send()
        .await
        .expect("put omitted fallback");
    assert_eq!(res.status(), StatusCode::OK);
}

#[cfg(feature = "dynamodb")]
#[tokio::test]
async fn cx09_dynamodb_key_types_accept_n_and_reject_invalid_or_conflicting() {
    let dir = unique_dir("dynamodb-keys");
    let (base, state) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();
    allow_loopback_ssrf(&client, &base, &token).await;

    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "dynamodb",
            "name": "ddb-con",
            "url": "http://127.0.0.1:8000",
            "region": "us-east-1",
            "aws_access_key_id": "AKID",
            "aws_secret_access_key": "secret"
        }))
        .send()
        .await
        .expect("create ddb connector");
    assert_eq!(res.status(), StatusCode::CREATED);

    // Valid range_key_type: "N" -> 201.
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "dynamodb",
            "name": "ddb-n-ok",
            "connector": "ddb-con",
            "parameters": {
                "table": "events",
                "hash_key": "id",
                "range_key": "ts",
                "range_key_type": "N"
            }
        }))
        .send()
        .await
        .expect("post ddb N");
    assert_eq!(res.status(), StatusCode::CREATED);
    let ddb_action = state
        .actions
        .get("ddb-n-ok")
        .expect("stored ddb-n-ok action");
    let ddb_connector = state
        .connectors
        .get("ddb-con")
        .expect("stored ddb-con connector");
    let ddb_sink = broker_api::v5::action_sinks::build_dynamodb_sink(&ddb_action, &ddb_connector)
        .expect("build dynamodb sink");
    assert_eq!(ddb_sink.config().partition_key.key_type, "S");
    assert_eq!(
        ddb_sink
            .config()
            .sort_key
            .as_ref()
            .expect("sort_key")
            .key_type,
        "N"
    );

    // Valid hash_key_type: "B" -> 201 and builds sink with partition_key.key_type == "B".
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "dynamodb",
            "name": "ddb-b-ok",
            "connector": "ddb-con",
            "parameters": {
                "table": "events",
                "hash_key": "id",
                "hash_key_type": "B",
                "range_key": "ts",
                "range_key_type": "N"
            }
        }))
        .send()
        .await
        .expect("post ddb B");
    assert_eq!(res.status(), StatusCode::CREATED);
    let ddb_b_action = state
        .actions
        .get("ddb-b-ok")
        .expect("stored ddb-b-ok action");
    let ddb_b_sink =
        broker_api::v5::action_sinks::build_dynamodb_sink(&ddb_b_action, &ddb_connector)
            .expect("build dynamodb B sink");
    assert_eq!(ddb_b_sink.config().partition_key.key_type, "B");
    assert_eq!(
        ddb_b_sink
            .config()
            .sort_key
            .as_ref()
            .expect("sort_key")
            .key_type,
        "N"
    );

    // Invalid key type "X" -> 400.
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "dynamodb",
            "name": "ddb-x-bad",
            "connector": "ddb-con",
            "parameters": {
                "table": "events",
                "hash_key": "id",
                "range_key": "ts",
                "range_key_type": "X"
            }
        }))
        .send()
        .await
        .expect("post ddb X");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // Conflicting aliases -> 400.
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "dynamodb",
            "name": "ddb-conflict",
            "connector": "ddb-con",
            "parameters": {
                "table": "events",
                "hash_key": "id",
                "range_key": "ts",
                "range_key_type": "N",
                "sort_key_type": "S"
            }
        }))
        .send()
        .await
        .expect("post ddb conflict");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");
}

#[tokio::test]
async fn cx09_disk_log_retention_and_unsupported_fields() {
    let dir = unique_dir("disk-log");
    let (base, state) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    for (name, retention, expect_status) in [
        ("dl-7d", json!("7d"), StatusCode::CREATED),
        ("dl-30m", json!("30m"), StatusCode::CREATED),
        ("dl-inf", json!("infinity"), StatusCode::CREATED),
        ("dl-bogus", json!("bogus"), StatusCode::BAD_REQUEST),
        ("dl-0d", json!("0d"), StatusCode::BAD_REQUEST),
    ] {
        let con_name = format!("con-{name}");
        let res = client
            .post(format!("{base}/api/v1/connectors"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "disk_log",
                "name": con_name,
                "filepath": format!("logs/{name}.log"),
                "max_file_size": "1MB",
                "max_file_number": 5,
                "rotation": { "retention_period": retention }
            }))
            .send()
            .await
            .expect("create disk_log connector");
        assert_eq!(res.status(), StatusCode::CREATED);

        let res = client
            .post(format!("{base}/api/v1/actions"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "disk_log",
                "name": format!("act-{name}"),
                "connector": con_name
            }))
            .send()
            .await
            .expect("create disk_log action");
        assert_eq!(res.status(), expect_status, "case {name}");
        if expect_status == StatusCode::BAD_REQUEST {
            let body: Value = res.json().await.expect("json");
            assert_eq!(body["code"], "BAD_REQUEST");
        } else {
            let dl_action = state
                .actions
                .get(&format!("act-{name}"))
                .expect("stored disk_log action");
            let dl_connector = state
                .connectors
                .get(&con_name)
                .expect("stored disk_log connector");
            let dl_sink = broker_api::v5::action_sinks::build_disk_log_sink_for_dir(
                &dl_action,
                &dl_connector,
                &dir,
            )
            .expect("build disk_log sink");
            let expected_ms = match name {
                "dl-7d" => Some(7 * 86_400_000),
                "dl-30m" => Some(30 * 60_000),
                "dl-inf" => None,
                _ => unreachable!("unexpected created case {name}"),
            };
            assert_eq!(
                dl_sink.config().max_retention_ms,
                expected_ms,
                "case {name}"
            );
            assert_eq!(
                dl_sink.config().retention_ms(),
                expected_ms.map(|ms| ms as i64),
                "case {name}"
            );
        }
    }

    // Unsupported parameters.template -> 400 BAD_REQUEST.
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "disk_log",
            "name": "act-dl-tpl",
            "connector": "con-dl-7d",
            "parameters": { "template": "${payload}" }
        }))
        .send()
        .await
        .expect("create disk_log action with template");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // Unsupported parameters.template on PUT -> 400 BAD_REQUEST.
    let res = client
        .put(format!("{base}/api/v1/actions/act-dl-7d"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "disk_log",
            "name": "act-dl-7d",
            "connector": "con-dl-7d",
            "parameters": { "template": "${payload}" }
        }))
        .send()
        .await
        .expect("update disk_log action with template");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // Non-UTC rotation.timezone -> 400 BAD_REQUEST.
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "disk_log",
            "name": "con-dl-tz",
            "filepath": "logs/tz.log",
            "max_file_size": "1MB",
            "max_file_number": 5,
            "rotation": { "timezone": "America/New_York" }
        }))
        .send()
        .await
        .expect("create disk_log connector tz");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "disk_log",
            "name": "act-dl-tz",
            "connector": "con-dl-tz"
        }))
        .send()
        .await
        .expect("create disk_log action tz");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");
}

#[tokio::test]
async fn cx09_timestream_seconds_and_influxdb_rejection() {
    let dir = unique_dir("timestream");
    let (base, state) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    // precision: "s" accepted -> 201.
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "timestream",
            "name": "ts-sec",
            "database": "db",
            "table": "tbl",
            "region": "us-east-1",
            "access_key_id": "AKID",
            "secret_access_key": "secret",
            "precision": "s",
            "measures": { "temp": "DOUBLE" }
        }))
        .send()
        .await
        .expect("create timestream seconds");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "timestream",
            "name": "act-ts-sec",
            "connector": "ts-sec",
            "parameters": { "precision": "s" }
        }))
        .send()
        .await
        .expect("create timestream action seconds");
    assert_eq!(res.status(), StatusCode::CREATED);
    let ts_action = state
        .actions
        .get("act-ts-sec")
        .expect("stored timestream action");
    let ts_connector = state
        .connectors
        .get("ts-sec")
        .expect("stored timestream connector");
    let ts_sink = broker_api::v5::action_sinks::build_timestream_sink(
        &ts_action,
        &ts_connector,
        &broker_config::SsrfConf::default(),
    )
    .expect("build timestream sink");
    assert_eq!(
        ts_sink.config().time_unit,
        broker_connectors_enterprise::timestream::TimestreamTimeUnit::Seconds
    );

    // aws_timestream with bucket/write_syntax -> 400 recommending influxdb.
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "aws_timestream",
            "name": "ts-influx",
            "bucket": "metrics",
            "write_syntax": "temp value=${payload.temp}"
        }))
        .send()
        .await
        .expect("create aws_timestream influxdb");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");
    let msg = body["message"].as_str().unwrap_or("");
    assert!(msg.contains("influxdb"), "expected influxdb hint in {msg}");
}

#[tokio::test]
async fn cx09_pgsql_rejects_unimplemented_fields() {
    let dir = unique_dir("pgsql");
    let (base, state) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();
    allow_loopback_ssrf(&client, &base, &token).await;

    for (con_name, extra_key, extra_val) in [
        ("pg-app", "application_name", json!("my-app")),
        ("pg-prep", "disable_prepared_statements", json!(true)),
    ] {
        let mut con_body = json!({
            "type": "pgsql",
            "name": con_name,
            "server": "127.0.0.1:5432",
            "database": "postgres",
            "username": "postgres",
            "password": "secret"
        });
        con_body
            .as_object_mut()
            .expect("object")
            .insert(extra_key.to_string(), extra_val);
        let res = client
            .post(format!("{base}/api/v1/connectors"))
            .bearer_auth(&token)
            .json(&con_body)
            .send()
            .await
            .expect("create pgsql connector");
        assert_eq!(res.status(), StatusCode::CREATED);

        let res = client
            .post(format!("{base}/api/v1/actions"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "pgsql",
                "name": format!("act-{con_name}"),
                "connector": con_name,
                "parameters": {
                    "sql": "INSERT INTO t (topic, qos, payload) VALUES (${topic}, ${qos}, ${payload})"
                }
            }))
            .send()
            .await
            .expect("create pgsql action");
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "case {con_name}");
        let body: Value = res.json().await.expect("json");
        assert_eq!(body["code"], "BAD_REQUEST");
    }
}
