//! Rust equivalent tests for TR-074 (enterprise connectors).

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

/// Start the management API on a loopback socket.
///
/// Sets up `ApiState::standalone`, binds a loopback listener, and serves
/// requests with Axum. Returns the base URL and the state.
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

/// Mint an administrator API key for test requests.
fn mint_admin_key(state: &ApiState) -> String {
    let mut admin_new = NewApiKey::new("test-admin-key");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");
    admin_secret
}

#[tokio::test]
async fn tr_074_oracle_prepare_does_not_execute_user_sql() {
    broker_connectors_enterprise::oracle::clear_oracle_driver_attempts();

    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let closed_port = closed_listener.local_addr().expect("local addr").port();
    drop(closed_listener);

    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("build client");

    let connector_res = client
        .post(format!("{base_url}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "oracle",
            "name": "tr074-ora-conn",
            "server": format!("127.0.0.1:{closed_port}"),
            "username": "u",
            "password": "pwd",
            "service_name": "XE"
        }))
        .send()
        .await
        .expect("send create connector");
    assert_eq!(connector_res.status(), StatusCode::CREATED);

    let sql = "INSERT INTO mqtt_test(topic, qos, payload) VALUES (:1, :2, :3)";
    let action_res = client
        .post(format!("{base_url}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "oracle",
            "name": "tr074-ora-act",
            "connector": "tr074-ora-conn",
            "parameters": { "sql": sql }
        }))
        .send()
        .await
        .expect("send create action");
    assert_eq!(action_res.status(), StatusCode::CREATED);

    let action_body: serde_json::Value = action_res.json().await.expect("parse action json");
    assert_eq!(action_body["id"], "tr074-ora-act");
    assert_eq!(action_body["type"], "oracle");
    assert_eq!(action_body["parameters"]["sql"], sql);

    let attempts = broker_connectors_enterprise::oracle::oracle_driver_attempts();
    assert!(
        attempts.is_empty(),
        "creating an oracle action must not execute user SQL: {attempts:?}"
    );
}
