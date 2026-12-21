//! Rust equivalent tests for TR-079 (Datalayers connector).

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

/// Start a loopback HTTP write receiver and return its base URL and captured bodies.
async fn start_datalayers_receiver() -> (String, Arc<Mutex<Vec<String>>>) {
    let bodies: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    async fn handle_write(
        State(state): State<Arc<Mutex<Vec<String>>>>,
        body: String,
    ) -> AxumStatusCode {
        state.lock().push(body);
        AxumStatusCode::NO_CONTENT
    }
    let app = Router::new()
        .route("/write", post(handle_write))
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

#[tokio::test]
async fn tr_079_start_ok() {
    let (dl_url, bodies) = start_datalayers_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr079-dl-ok",
            "server": dl_url,
            "database": "mqtt",
            "table": "mqtt",
            "timestamp_field": "ts",
            "tag_columns": ["line"],
            "field_columns": ["int_key", "uint_key", "float_key", "bool", "undef_field"]
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let act_res = client
        .post(format!("{base_url}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr079-dl-ok-act",
            "connector": "tr079-dl-ok",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v1/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "tr079-dl-ok-rule",
            "name": "tr079-dl-ok-rule",
            "sql": "SELECT * FROM \"tr079/ok\"",
            "actions": ["tr079-dl-ok-act"]
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    let payload = json!({
        "ts": 1726000000,
        "line": "L1",
        "int_key": -123,
        "uint_key": 123,
        "float_key": 24.5,
        "bool": true,
        "undef_field": null
    })
    .to_string();
    let pub_res = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr079/ok",
            "payload": payload,
            "qos": 0
        }))
        .send()
        .await
        .expect("publish message");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let metrics =
        wait_for_action_metric(&client, &base_url, &token, "tr079-dl-ok-act", "success", 1).await;
    assert_eq!(metrics["metrics"]["success"], json!(1));
    assert_eq!(metrics["metrics"]["failed"], json!(0));

    let captured = bodies.lock().clone();
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0].trim(),
        "mqtt,line=L1 bool=true,float_key=24.5,int_key=-123i,uint_key=123i 1726000000000000"
    );
}

#[tokio::test]
async fn tr_079_missing_field() {
    let (dl_url, bodies) = start_datalayers_receiver().await;
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr079-dl-missing",
            "server": dl_url,
            "database": "mqtt",
            "table": "mqtt",
            "field_columns": ["foo"]
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let act_res = client
        .post(format!("{base_url}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "datalayers",
            "name": "tr079-dl-missing-act",
            "connector": "tr079-dl-missing",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let rule_res = client
        .post(format!("{base_url}/api/v1/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "tr079-dl-missing-rule",
            "name": "tr079-dl-missing-rule",
            "sql": "SELECT * FROM \"tr079/missing\"",
            "actions": ["tr079-dl-missing-act"]
        }))
        .send()
        .await
        .expect("create rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    let pub_res = client
        .post(format!("{base_url}/api/v1/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "tr079/missing",
            "payload": "{}",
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
        "tr079-dl-missing-act",
        "failed",
        1,
    )
    .await;
    assert_eq!(metrics["metrics"]["failed"], json!(1));
    assert_eq!(metrics["metrics"]["success"], json!(0));
    assert!(
        bodies.lock().is_empty(),
        "no write request must reach the receiver when all fields are missing"
    );
}
