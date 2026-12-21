//! Rust equivalent tests for TR-082 (IoTDB connector behaviours).

use std::sync::Arc;
use std::time::Duration;

use axum::{extract::State, http::StatusCode as AxumStatusCode, routing::post, Router};
use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use parking_lot::Mutex;
use reqwest::StatusCode;
use serde_json::json;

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

/// Start a loopback IoTDB tablet receiver and return its base URL and captured JSON bodies.
async fn start_iotdb_receiver() -> (String, Arc<Mutex<Vec<serde_json::Value>>>) {
    let bodies: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    async fn handle_insert_tablet(
        State(state): State<Arc<Mutex<Vec<serde_json::Value>>>>,
        body: String,
    ) -> (AxumStatusCode, &'static str) {
        let parsed: serde_json::Value =
            serde_json::from_str(&body).expect("parse tablet request json");
        state.lock().push(parsed);
        (AxumStatusCode::OK, "{\"code\":200}")
    }
    let app = Router::new()
        .route("/rest/v2/insertTablet", post(handle_insert_tablet))
        .with_state(Arc::clone(&bodies));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind receiver");
    let port = listener.local_addr().expect("receiver addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve receiver");
    });
    (format!("http://127.0.0.1:{port}"), bodies)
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

/// Parameters for creating an IoTDB connector, action, and rule.
struct IotdbPipelineSpec<'a> {
    iotdb_url: &'a str,
    prefix: &'a str,
    device: &'a str,
    data_type: &'a str,
    sql: &'a str,
}

/// Create an IoTDB connector, action, and rule through the v5 API.
async fn setup_iotdb_pipeline(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    spec: &IotdbPipelineSpec<'_>,
) -> (String, String) {
    let conn_name = format!("{}-conn", spec.prefix);
    let act_name = format!("{}-act", spec.prefix);
    let rule_id = format!("{}-rule", spec.prefix);

    let conn_res = client
        .post(format!("{base_url}/api/v1/connectors"))
        .bearer_auth(token)
        .json(&json!({
            "type": "iotdb",
            "name": conn_name,
            "endpoint": spec.iotdb_url,
            "username": "root",
            "password": "root",
            "device": spec.device,
            "measurements": ["temp"],
            "types": [spec.data_type]
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let act_res = client
        .post(format!("{base_url}/api/v1/actions"))
        .bearer_auth(token)
        .json(&json!({
            "type": "iotdb",
            "name": act_name,
            "connector": conn_name,
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v1/rules"))
        .bearer_auth(token)
        .json(&json!({
            "id": rule_id,
            "name": rule_id,
            "sql": spec.sql,
            "actions": [act_name]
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
            .get(format!("{base_url}/api/v1/actions/{action_id}/metrics"))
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

/// Poll captured tablet bodies until `want` requests arrive within a 5-second bound.
async fn wait_for_tablets(
    bodies: &Arc<Mutex<Vec<serde_json::Value>>>,
    want: usize,
) -> Vec<serde_json::Value> {
    for _ in 0..100 {
        let snapshot = bodies.lock().clone();
        if snapshot.len() >= want {
            return snapshot;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("iotdb receiver did not capture {want} tablets within 5s");
}

/// Publish one message and verify that IoTDB action delivery fails without sending a tablet.
async fn assert_iotdb_publish_fails(prefix: &str, data_type: &str, payload: &str) {
    let (iotdb_url, bodies) = start_iotdb_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();
    let topic = format!("{prefix}/topic");
    let sql = format!("SELECT * FROM \"{topic}\"");

    let (_, act_name) = setup_iotdb_pipeline(
        &client,
        &base_url,
        &token,
        &IotdbPipelineSpec {
            iotdb_url: &iotdb_url,
            prefix,
            device: "root.factory.d1",
            data_type,
            sql: &sql,
        },
    )
    .await;

    let pub_res = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": topic,
            "payload": payload,
            "qos": 1
        }))
        .send()
        .await
        .expect("publish message");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(&client, &base_url, &token, &act_name, "failed", 1).await;
    assert_eq!(metrics["metrics"]["failed"], json!(1));
    assert_eq!(metrics["metrics"]["success"], json!(0));
    assert!(bodies.lock().is_empty());
}

#[tokio::test]
async fn tr_082_extract_device_id_from_rule_engine_message() {
    let (iotdb_url, bodies) = start_iotdb_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (_, act_name) = setup_iotdb_pipeline(
        &client,
        &base_url,
        &token,
        &IotdbPipelineSpec {
            iotdb_url: &iotdb_url,
            prefix: "tr082-extract",
            device: "root.${payload.device_id}",
            data_type: "int32",
            sql: "SELECT payload.temp AS temp, payload.device_id AS device_id FROM \"tr082/extract\"",
        },
    )
    .await;

    let pub_res = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr082/extract",
            "payload": "{\"temp\":12,\"device_id\":\"dev42\"}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish message");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 1).await;
    assert_eq!(metrics["metrics"]["success"], json!(1));

    let tablets = wait_for_tablets(&bodies, 1).await;
    assert_eq!(tablets[0]["device"], json!("root.dev42"));
    assert_eq!(tablets[0]["values"], json!([[12]]));
}

#[tokio::test]
async fn tr_082_probe_connector_api() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let live_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind live port");
    let live_port = live_listener.local_addr().expect("live addr").port();
    tokio::spawn(async move {
        let _ = live_listener.accept().await;
    });

    let ok_res = client
        .post(format!("{base_url}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "iotdb",
            "endpoint": format!("http://127.0.0.1:{live_port}"),
            "username": "root",
            "password": "root",
            "device": "root.factory.d1",
            "measurements": ["temp"],
            "types": ["int32"]
        }))
        .send()
        .await
        .expect("probe live endpoint");
    assert_eq!(ok_res.status(), StatusCode::NO_CONTENT);

    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind closed port");
    let closed_port = closed_listener.local_addr().expect("closed addr").port();
    drop(closed_listener);

    let fail_res = client
        .post(format!("{base_url}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "iotdb",
            "endpoint": format!("http://127.0.0.1:{closed_port}"),
            "username": "root",
            "password": "root",
            "device": "root.factory.d1",
            "measurements": ["temp"],
            "types": ["int32"]
        }))
        .send()
        .await
        .expect("probe closed endpoint");
    assert_eq!(fail_res.status(), StatusCode::BAD_REQUEST);
    let fail_body: serde_json::Value = fail_res.json().await.expect("parse probe failure");
    assert_eq!(fail_body["code"], json!("TEST_FAILED"));
}

#[tokio::test]
async fn tr_082_start_stop() {
    let (iotdb_url, bodies) = start_iotdb_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (conn_name, act_name) = setup_iotdb_pipeline(
        &client,
        &base_url,
        &token,
        &IotdbPipelineSpec {
            iotdb_url: &iotdb_url,
            prefix: "tr082-ss",
            device: "root.factory.d1",
            data_type: "int32",
            sql: "SELECT * FROM \"tr082/ss\"",
        },
    )
    .await;

    let pub1 = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr082/ss",
            "payload": "{\"temp\":10}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish first");
    assert_eq!(pub1.status(), StatusCode::ACCEPTED);
    wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 1).await;
    assert_eq!(wait_for_tablets(&bodies, 1).await.len(), 1);

    let stop_res = client
        .post(format!("{base_url}/api/v1/connectors/{conn_name}/stop"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("stop connector");
    assert_eq!(stop_res.status(), StatusCode::NO_CONTENT);

    let get_stopped = client
        .get(format!("{base_url}/api/v1/connectors/{conn_name}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get stopped connector");
    assert_eq!(get_stopped.status(), StatusCode::OK);
    let stopped_body: serde_json::Value = get_stopped.json().await.expect("parse stopped body");
    assert_eq!(stopped_body["enable"], json!(false));

    let pub_stopped = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr082/ss",
            "payload": "{\"temp\":20}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish while stopped");
    assert_eq!(pub_stopped.status(), StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(bodies.lock().len(), 1);

    let start_res = client
        .post(format!("{base_url}/api/v1/connectors/{conn_name}/start"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("start connector");
    assert_eq!(start_res.status(), StatusCode::NO_CONTENT);

    let get_started = client
        .get(format!("{base_url}/api/v1/connectors/{conn_name}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get started connector");
    assert_eq!(get_started.status(), StatusCode::OK);
    let started_body: serde_json::Value = get_started.json().await.expect("parse started body");
    assert_eq!(started_body["enable"], json!(true));

    let pub2 = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr082/ss",
            "payload": "{\"temp\":30}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish after start");
    assert_eq!(pub2.status(), StatusCode::ACCEPTED);
    wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 2).await;
    assert_eq!(wait_for_tablets(&bodies, 2).await.len(), 2);
}

#[tokio::test]
async fn tr_082_sync_device_id_missing() {
    let (iotdb_url, bodies) = start_iotdb_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (_, act_name) = setup_iotdb_pipeline(
        &client,
        &base_url,
        &token,
        &IotdbPipelineSpec {
            iotdb_url: &iotdb_url,
            prefix: "tr082-missing-dev",
            device: "root.${payload.device_id}",
            data_type: "int32",
            sql: "SELECT * FROM \"tr082/missing-dev\"",
        },
    )
    .await;

    let pub_res = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr082/missing-dev",
            "payload": "{\"temp\":36}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish message");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(&client, &base_url, &token, &act_name, "failed", 1).await;
    assert_eq!(metrics["metrics"]["failed"], json!(1));
    assert_eq!(metrics["metrics"]["success"], json!(0));
    assert!(bodies.lock().is_empty());
}

#[tokio::test]
async fn tr_082_sync_query_fail() {
    assert_iotdb_publish_fails("tr082-fail", "int32", "{\"temp\":\"Anton\"}").await;
}

#[tokio::test]
async fn tr_082_sync_query_invalid_json() {
    assert_iotdb_publish_fails("tr082-bad-json", "int32", "{\"msg\":}").await;
}

#[tokio::test]
async fn tr_082_sync_query_plain_text() {
    assert_iotdb_publish_fails("tr082-plain", "int32", "this is a text").await;
}

#[tokio::test]
async fn tr_082_sync_query_unmatched_type() {
    assert_iotdb_publish_fails("tr082-unmatched", "boolean", "{\"temp\":\"not boolean\"}").await;
}

#[tokio::test]
async fn tr_082_sync_query_with_lowercase() {
    let (iotdb_url, bodies) = start_iotdb_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let (_, act_name) = setup_iotdb_pipeline(
        &client,
        &base_url,
        &token,
        &IotdbPipelineSpec {
            iotdb_url: &iotdb_url,
            prefix: "tr082-lower",
            device: "root.factory.d1",
            data_type: "int32",
            sql: "SELECT * FROM \"tr082/lower\"",
        },
    )
    .await;

    let pub_res = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr082/lower",
            "payload": "{\"temp\":36}",
            "qos": 1
        }))
        .send()
        .await
        .expect("publish message");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(&client, &base_url, &token, &act_name, "success", 1).await;
    assert_eq!(metrics["metrics"]["success"], json!(1));

    let tablets = wait_for_tablets(&bodies, 1).await;
    assert_eq!(tablets[0]["data_types"], json!(["INT32"]));
    assert_eq!(tablets[0]["values"], json!([[36]]));
}
