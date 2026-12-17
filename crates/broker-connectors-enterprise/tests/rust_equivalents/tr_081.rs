//! Rust equivalent tests for TR-081 (IoTDB device path resolution and override).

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

#[tokio::test]
async fn tr_081_iotdb_async_device_id_missing() {
    let (iotdb_url, bodies) = start_iotdb_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "iotdb",
            "name": "tr081-iotdb-missing",
            "endpoint": iotdb_url,
            "username": "root",
            "password": "root",
            "device": "root.${payload.device_id}",
            "measurements": ["temp"],
            "types": ["int32"]
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "iotdb",
            "name": "tr081-iotdb-missing-act",
            "connector": "tr081-iotdb-missing",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "tr081-iotdb-missing-rule",
            "name": "tr081-iotdb-missing-rule",
            "sql": "SELECT * FROM \"tr081/missing\"",
            "actions": ["tr081-iotdb-missing-act"]
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr081/missing",
            "payload": "{\"foo\":\"bar\",\"temp\":36}",
            "qos": 0
        }))
        .send()
        .await
        .expect("publish message");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics = wait_for_action_metric(
        &client,
        &base_url,
        &token,
        "tr081-iotdb-missing-act",
        "failed",
        1,
    )
    .await;
    assert_eq!(metrics["metrics"]["failed"], json!(1));
    assert_eq!(metrics["metrics"]["success"], json!(0));
    assert!(bodies.lock().is_empty());
}

#[tokio::test]
async fn tr_081_iotdb_device_id_override() {
    let (iotdb_url, bodies) = start_iotdb_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "iotdb",
            "name": "tr081-iotdb-dev",
            "endpoint": iotdb_url,
            "username": "root",
            "password": "root",
            "device": "root.${payload.device_id}",
            "measurements": ["test"],
            "types": ["int32"]
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "iotdb",
            "name": "tr081-iotdb-dev-act",
            "connector": "tr081-iotdb-dev",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "tr081-iotdb-dev-rule",
            "name": "tr081-iotdb-dev-rule",
            "sql": "SELECT * FROM \"tr081/device\"",
            "actions": ["tr081-iotdb-dev-act"]
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    let payload = json!({
        "device_id": "deviceFooBar123",
        "test": 33
    })
    .to_string();

    let pub1 = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr081/device",
            "payload": payload,
            "qos": 1
        }))
        .send()
        .await
        .expect("publish first message");
    assert_eq!(pub1.status(), StatusCode::ACCEPTED);

    let metrics1 = wait_for_action_metric(
        &client,
        &base_url,
        &token,
        "tr081-iotdb-dev-act",
        "success",
        1,
    )
    .await;
    assert_eq!(metrics1["metrics"]["success"], json!(1));
    let tablets1 = wait_for_tablets(&bodies, 1).await;
    assert_eq!(tablets1[0]["device"], json!("root.deviceFooBar123"));

    // Update the action with a fixed device path so it overrides payload.device_id.
    let update_res = client
        .put(format!("{base_url}/api/v5/actions/tr081-iotdb-dev-act"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "iotdb",
            "name": "tr081-iotdb-dev-act",
            "connector": "tr081-iotdb-dev",
            "parameters": {
                "device": "root.someOtherDevice234"
            }
        }))
        .send()
        .await
        .expect("update action");
    assert_eq!(update_res.status(), StatusCode::OK);

    let pub2 = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr081/device",
            "payload": payload,
            "qos": 1
        }))
        .send()
        .await
        .expect("publish second message");
    assert_eq!(pub2.status(), StatusCode::ACCEPTED);

    let metrics2 = wait_for_action_metric(
        &client,
        &base_url,
        &token,
        "tr081-iotdb-dev-act",
        "success",
        2,
    )
    .await;
    assert_eq!(metrics2["metrics"]["success"], json!(2));
    let tablets2 = wait_for_tablets(&bodies, 2).await;
    assert_eq!(tablets2.len(), 2);
    assert_eq!(tablets2[1]["device"], json!("root.someOtherDevice234"));
}
