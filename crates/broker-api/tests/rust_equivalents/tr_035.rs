use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Loopback HTTP timeout plus test runner margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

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

/// Build an HTTP client with the standard loopback timeout.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("build reqwest client")
}

/// Prove that querying a retained message with a wildcard topic returns 404.
#[tokio::test]
async fn tr_035_retainer_message_wildcard_returns_not_found() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&token)
        .json(&json!({
            "topic": "c/1",
            "payload": "retained-payload",
            "qos": 0,
            "retain": true,
        }))
        .send()
        .await
        .expect("send POST /api/v5/publish");
    assert_eq!(pub_res.status(), StatusCode::ACCEPTED);

    let res = client
        .get(format!("{base_url}/api/v5/mqtt/retainer/message/c%2F%2B"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send GET /api/v5/mqtt/retainer/message/c%2F%2B");

    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: Value = res.json().await.expect("parse error response");
    assert_eq!(body["code"], json!("NOT_FOUND"));
}
