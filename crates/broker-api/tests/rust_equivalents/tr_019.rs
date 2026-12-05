//! Integration tests for auto-subscribe topic placeholder rendering.
//!
//! Covers the 2 `added` rows of TR-019 through loopback HTTP and public crate
//! items (`render_auto_topic`).

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::v5::auto_subscribe::render_auto_topic;
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Timeout for loopback HTTP requests plus test runner margin.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Start the management API on a loopback socket.
///
/// Sets up `ApiState::standalone`, binds a loopback TCP listener, and serves
/// requests with Axum. Returns the base URL and the state.
async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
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
///
/// Returns the secret key string for Bearer authentication.
fn mint_admin_key(state: &ApiState) -> String {
    let mut admin_new = NewApiKey::new("test-admin-key");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");
    admin_secret
}

/// Build an HTTP client with the fixed request timeout.
fn build_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .expect("build client")
}

/// Prove shared auto-subscribe topic substitutes client identifier placeholder.
#[tokio::test]
async fn tr_019_auto_subscribe_shared_topic_placeholder() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();

    let put_res = client
        .put(format!("{base_url}/api/v5/mqtt/auto_subscribe"))
        .bearer_auth(&token)
        .json(&json!([
            {"topic": "$share/group/auto/${clientid}", "qos": 0}
        ]))
        .send()
        .await
        .expect("put auto_subscribe shared topic");
    assert_eq!(put_res.status(), StatusCode::OK);
    let stored: Value = put_res.json().await.expect("parse stored auto_subscribe");
    assert_eq!(stored[0]["topic"], json!("$share/group/auto/${clientid}"));

    let rendered = render_auto_topic("$share/group/auto/${clientid}", "auto_sub_c", None);
    assert_eq!(rendered, "$share/group/auto/auto_sub_c");
}

/// Prove unrecognized placeholder in auto-subscribe topic stays literal.
#[tokio::test]
async fn tr_019_auto_subscribe_unknown_placeholder_preserved() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = build_client();

    let put_res = client
        .put(format!("{base_url}/api/v5/mqtt/auto_subscribe"))
        .bearer_auth(&token)
        .json(&json!([
            {"topic": "/n/${nope}", "qos": 0}
        ]))
        .send()
        .await
        .expect("put auto_subscribe unknown placeholder");
    assert_eq!(put_res.status(), StatusCode::OK);
    let stored: Value = put_res.json().await.expect("parse stored auto_subscribe");
    assert_eq!(stored[0]["topic"], json!("/n/${nope}"));

    let rendered = render_auto_topic("/n/${nope}", "auto_sub_c", Some("alice"));
    assert_eq!(rendered, "/n/${nope}");
}
