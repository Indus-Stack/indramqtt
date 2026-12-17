//! Rust equivalent tests for TR-087 (TDengine connector and rule action behaviours).

use std::sync::Arc;
use std::time::Duration;

use axum::{
    extract::{Path, State},
    http::{header::AUTHORIZATION, HeaderMap, StatusCode as AxumStatusCode},
    routing::post,
    Router,
};
use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use parking_lot::Mutex;
use reqwest::StatusCode;
use serde_json::json;

/// Expected Basic auth header for default credentials `root:taosdata`.
const EXPECTED_BASIC_AUTH: &str = "Basic cm9vdDp0YW9zZGF0YQ==";

/// Start the management API on a loopback socket.
async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    let mut re_cfg = state.rule_engine_config.get();
    re_cfg.ssrf.allow_cidrs.push("127.0.0.1/32".to_string());
    state
        .rule_engine_config
        .replace(re_cfg)
        .expect("allow loopback ssrf in test server");
    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), state)
}

/// Captured `(database, sql_body)` pairs received by the loopback TDengine endpoint.
type CapturedSql = Arc<Mutex<Vec<(String, String)>>>;

/// Start a loopback TDengine REST SQL receiver that verifies Basic auth and captures SQL statements.
async fn start_tdengine_receiver() -> (String, CapturedSql) {
    let captured: CapturedSql = Arc::new(Mutex::new(Vec::new()));

    async fn handle_rest_sql(
        State(state): State<CapturedSql>,
        Path(database): Path<String>,
        headers: HeaderMap,
        body: String,
    ) -> (AxumStatusCode, &'static str) {
        let auth = headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok());
        if auth != Some(EXPECTED_BASIC_AUTH) {
            return (
                AxumStatusCode::UNAUTHORIZED,
                "{\"code\":401,\"desc\":\"unauthorized\"}",
            );
        }
        state.lock().push((database, body));
        (AxumStatusCode::OK, "{\"code\":0,\"rows\":1}")
    }

    let app = Router::new()
        .route("/rest/sql/:database", post(handle_rest_sql))
        .with_state(Arc::clone(&captured));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tdengine receiver");
    let port = listener.local_addr().expect("receiver addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve receiver");
    });
    (format!("http://127.0.0.1:{port}"), captured)
}

/// Mint an administrator API key for test requests.
fn mint_admin_key(state: &ApiState) -> String {
    let mut admin_new = NewApiKey::new("test-admin-key");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");
    admin_secret
}

/// Build an HTTP client with a 10-second request timeout.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("build client")
}

/// Parameters for creating a TDengine connector, action, and rule.
struct TdenginePipelineSpec<'a> {
    tdengine_url: &'a str,
    prefix: &'a str,
    subtable: &'a str,
    topic: &'a str,
    batch_size: Option<u64>,
    batch_time_ms: Option<u64>,
}

/// Create a TDengine connector, action, and rule through the v5 API.
async fn setup_tdengine_pipeline(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    spec: &TdenginePipelineSpec<'_>,
) -> (String, String) {
    let conn_name = format!("{}-conn", spec.prefix);
    let act_name = format!("{}-act", spec.prefix);
    let rule_id = format!("{}-rule", spec.prefix);

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(token)
        .json(&json!({
            "type": "tdengine",
            "name": conn_name,
            "server": spec.tdengine_url,
            "database": "power",
            "username": "root",
            "password": "taosdata",
            "stable": "meters",
            "subtable": spec.subtable,
            "tags": {"location": "${payload.location}"},
            "metrics": {"temp": "${payload.temp}"}
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let mut act_body = json!({
        "type": "tdengine",
        "name": act_name,
        "connector": conn_name,
        "parameters": {
            "stable": "meters",
            "subtable": spec.subtable,
            "tags": {"location": "${payload.location}"},
            "metrics": {"temp": "${payload.temp}"}
        }
    });
    if let (Some(batch_size), Some(batch_time)) = (spec.batch_size, spec.batch_time_ms) {
        act_body["resource_opts"] = json!({
            "batch_size": batch_size,
            "batch_time": format!("{batch_time}ms")
        });
    }

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(token)
        .json(&act_body)
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(token)
        .json(&json!({
            "id": rule_id,
            "sql": format!("SELECT * FROM \"{}\"", spec.topic),
            "actions": [format!("tdengine:{act_name}")],
            "enable": true
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    (conn_name, act_name)
}

/// Poll action metrics until `field` reaches `want` within a 5-second bound.
async fn wait_for_action_metric(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    action_id: &str,
    field: &str,
    want: u64,
) -> serde_json::Value {
    for _ in 0..100 {
        let res = client
            .get(format!("{base_url}/api/v5/actions/{action_id}/metrics"))
            .bearer_auth(token)
            .send()
            .await
            .expect("get action metrics");
        assert_eq!(res.status(), StatusCode::OK);
        let body: serde_json::Value = res.json().await.expect("parse metrics json");
        if body["metrics"][field].as_u64().unwrap_or(0) >= want {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("action {action_id} metric {field} did not reach {want} within 5s");
}

/// Poll captured TDengine SQL statements until `want` arrive within a 5-second bound.
async fn wait_for_sql(captured: &CapturedSql, want: usize) -> Vec<(String, String)> {
    for _ in 0..100 {
        {
            let guard = captured.lock();
            if guard.len() >= want {
                return guard.clone();
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("tdengine receiver did not capture {want} statements within 5s");
}

#[tokio::test]
async fn tr_087_tdengine_rule_action() {
    let (td_url, captured) = start_tdengine_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (_conn, act_name) = setup_tdengine_pipeline(
        &client,
        &base_url,
        &token,
        &TdenginePipelineSpec {
            tdengine_url: &td_url,
            prefix: "tr087-rule",
            subtable: "sub_static",
            topic: "tr087/rule",
            batch_size: None,
            batch_time_ms: None,
        },
    )
    .await;

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr087/rule",
            "payload": "{\"location\":\"lab\",\"temp\":23.5}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 1).await;
    assert_eq!(metrics["metrics"]["matched"], json!(1));
    assert_eq!(metrics["metrics"]["success"], json!(1));

    let statements = wait_for_sql(&captured, 1).await;
    assert_eq!(statements.len(), 1);
    assert_eq!(statements[0].0, "power");
    assert!(statements[0]
        .1
        .starts_with("INSERT INTO sub_static USING meters TAGS ('lab') VALUES ("));
    assert!(statements[0].1.ends_with(", 23.5);"));
}

#[tokio::test]
async fn tr_087_tdengine_start_stop() {
    let (td_url, captured) = start_tdengine_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (conn_name, act_name) = setup_tdengine_pipeline(
        &client,
        &base_url,
        &token,
        &TdenginePipelineSpec {
            tdengine_url: &td_url,
            prefix: "tr087-ss",
            subtable: "sub_ss",
            topic: "tr087/ss",
            batch_size: None,
            batch_time_ms: None,
        },
    )
    .await;

    let pub1 = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr087/ss",
            "payload": "{\"location\":\"s1\",\"temp\":10}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish first");
    assert_eq!(pub1.status(), StatusCode::ACCEPTED);
    wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 1).await;
    assert_eq!(wait_for_sql(&captured, 1).await.len(), 1);

    let stop_res = client
        .post(format!("{base_url}/api/v5/connectors/{conn_name}/stop"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("stop connector");
    assert_eq!(stop_res.status(), StatusCode::NO_CONTENT);

    let get_stopped = client
        .get(format!("{base_url}/api/v5/connectors/{conn_name}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get stopped connector");
    assert_eq!(get_stopped.status(), StatusCode::OK);
    let stopped_body: serde_json::Value = get_stopped.json().await.expect("parse stopped body");
    assert_eq!(stopped_body["enable"], json!(false));

    let pub_stopped = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr087/ss",
            "payload": "{\"location\":\"s2\",\"temp\":20}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish while stopped");
    assert_eq!(pub_stopped.status(), StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(captured.lock().len(), 1);

    let start_res = client
        .post(format!("{base_url}/api/v5/connectors/{conn_name}/start"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("start connector");
    assert_eq!(start_res.status(), StatusCode::NO_CONTENT);

    let get_started = client
        .get(format!("{base_url}/api/v5/connectors/{conn_name}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get started connector");
    assert_eq!(get_started.status(), StatusCode::OK);
    let started_body: serde_json::Value = get_started.json().await.expect("parse started body");
    assert_eq!(started_body["enable"], json!(true));

    let pub2 = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr087/ss",
            "payload": "{\"location\":\"s3\",\"temp\":30}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish after start");
    assert_eq!(pub2.status(), StatusCode::ACCEPTED);
    wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 2).await;
    assert_eq!(wait_for_sql(&captured, 2).await.len(), 2);
}

#[tokio::test]
async fn tr_087_tdengine_batch_insert() {
    let (td_url, captured) = start_tdengine_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (_conn, act_name) = setup_tdengine_pipeline(
        &client,
        &base_url,
        &token,
        &TdenginePipelineSpec {
            tdengine_url: &td_url,
            prefix: "tr087-batch",
            subtable: "sub_batch",
            topic: "tr087/batch",
            batch_size: Some(5),
            batch_time_ms: Some(10_000),
        },
    )
    .await;

    for idx in 1..=4 {
        let pub_res = client
            .post(format!("{base_url}/api/v5/publish"))
            .bearer_auth(&token)
            .json(&json!({
                "topic": "tr087/batch",
                "payload": format!("{{\"location\":\"b{idx}\",\"temp\":{idx}}}"),
                "qos": 1
            }))
            .send()
            .await
            .expect("publish batch item");
        assert_eq!(pub_res.status(), StatusCode::ACCEPTED);
    }

    let mid_metrics =
        wait_for_action_metric(&client, &base_url, &token, &act_name, "matched", 4).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(captured.lock().len(), 0);
    assert_eq!(mid_metrics["metrics"]["success"], json!(0));

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr087/batch",
            "payload": "{\"location\":\"b5\",\"temp\":5}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish final batch item");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 5).await;
    assert_eq!(metrics["metrics"]["matched"], json!(5));
    assert_eq!(metrics["metrics"]["success"], json!(5));

    let statements = wait_for_sql(&captured, 5).await;
    assert_eq!(statements.len(), 5);
    for (db, sql) in &statements {
        assert_eq!(db, "power");
        assert!(sql.starts_with("INSERT INTO sub_batch USING meters TAGS ("));
    }
}

#[tokio::test]
async fn tr_087_tdengine_auto_create_simple_insert() {
    let (td_url, captured) = start_tdengine_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (_conn, act_name) = setup_tdengine_pipeline(
        &client,
        &base_url,
        &token,
        &TdenginePipelineSpec {
            tdengine_url: &td_url,
            prefix: "tr087-autoc",
            subtable: "sub_${client_id}",
            topic: "tr087/autoc",
            batch_size: None,
            batch_time_ms: None,
        },
    )
    .await;

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr087/autoc",
            "payload": "{\"client_id\":\"dev_alpha\",\"location\":\"floor1\",\"temp\":42}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish auto-create");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 1).await;
    let statements = wait_for_sql(&captured, 1).await;
    assert_eq!(statements.len(), 1);
    assert!(statements[0]
        .1
        .starts_with("INSERT INTO sub_dev_alpha USING meters TAGS ('floor1') VALUES ("));
}

#[tokio::test]
async fn tr_087_tdengine_auto_create_batch_insert() {
    let (td_url, captured) = start_tdengine_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (_conn, act_name) = setup_tdengine_pipeline(
        &client,
        &base_url,
        &token,
        &TdenginePipelineSpec {
            tdengine_url: &td_url,
            prefix: "tr087-autob",
            subtable: "sub_${client_id}",
            topic: "tr087/autob",
            batch_size: Some(5),
            batch_time_ms: Some(10_000),
        },
    )
    .await;

    for idx in 0..2 {
        let pub_res = client
            .post(format!("{base_url}/api/v5/publish"))
            .bearer_auth(&token)
            .json(&json!({
                "topic": "tr087/autob",
                "payload": format!("{{\"client_id\":\"c1\",\"location\":\"z1\",\"temp\":{idx}}}"),
                "qos": 1
            }))
            .send()
            .await
            .expect("publish c1");
        assert_eq!(pub_res.status(), StatusCode::ACCEPTED);
    }
    for idx in 0..2 {
        let pub_res = client
            .post(format!("{base_url}/api/v5/publish"))
            .bearer_auth(&token)
            .json(&json!({
                "topic": "tr087/autob",
                "payload": format!("{{\"client_id\":\"c2\",\"location\":\"z2\",\"temp\":{idx}}}"),
                "qos": 1
            }))
            .send()
            .await
            .expect("publish c2");
        assert_eq!(pub_res.status(), StatusCode::ACCEPTED);
    }

    let mid_metrics =
        wait_for_action_metric(&client, &base_url, &token, &act_name, "matched", 4).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(captured.lock().len(), 0);
    assert_eq!(mid_metrics["metrics"]["success"], json!(0));

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr087/autob",
            "payload": "{\"client_id\":\"c2\",\"location\":\"z2\",\"temp\":2}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish final c2");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 5).await;
    assert_eq!(metrics["metrics"]["matched"], json!(5));
    assert_eq!(metrics["metrics"]["success"], json!(5));

    let statements = wait_for_sql(&captured, 5).await;
    let c1_count = statements
        .iter()
        .filter(|(_, sql)| sql.starts_with("INSERT INTO sub_c1 USING meters TAGS ("))
        .count();
    let c2_count = statements
        .iter()
        .filter(|(_, sql)| sql.starts_with("INSERT INTO sub_c2 USING meters TAGS ("))
        .count();
    assert_eq!(c1_count, 2);
    assert_eq!(c2_count, 3);
}
