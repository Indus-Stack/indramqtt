//! Integration tests for client subscription count reporting.

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Bounded capacity for the standalone rule engine in API tests.
const TEST_RULE_ENGINE_CAPACITY: usize = 16;

/// Loopback HTTP timeout plus test runner margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Start the management API on a loopback socket.
///
/// Sets up `ApiState::standalone`, binds a loopback listener, and serves
/// requests with Axum. Returns the base URL and the state.
async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        TEST_RULE_ENGINE_CAPACITY,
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

/// Prove that client connection details report `subscriptions_cnt` equal to 1.
#[tokio::test]
async fn tr_042_client_detail_reports_subscriptions_cnt_1() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    state.sessions.get_or_create("tr-042-sub-client", true);

    let client = reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("build reqwest client");

    let sub_res = client
        .post(format!(
            "{base_url}/api/v5/clients/tr-042-sub-client/subscribe"
        ))
        .bearer_auth(&token)
        .json(&json!({"topic": "tr042/sensors/#", "qos": 1}))
        .send()
        .await
        .expect("send subscribe request");
    assert_eq!(sub_res.status(), StatusCode::OK);

    let res = client
        .get(format!("{base_url}/api/v5/clients/tr-042-sub-client"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send get client request");

    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await.expect("parse client detail json");
    assert_eq!(body["clientid"], "tr-042-sub-client");
    assert_eq!(body["subscriptions_cnt"], 1);
}
