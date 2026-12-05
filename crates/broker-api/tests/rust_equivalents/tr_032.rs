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

/// Prove that creating a trace with JSON formatter stores and returns it.
#[tokio::test]
async fn tr_032_trace_json_formatter() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let payload = json!({
        "name": "tr-032-json-trace",
        "type": "topic",
        "topic": "sensors/+/temp",
        "formatter": "json"
    });

    let create_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&payload)
        .send()
        .await
        .expect("send POST /api/v5/trace");

    assert_eq!(create_res.status(), StatusCode::OK);
    let created: Value = create_res.json().await.expect("parse create response");
    assert_eq!(created["name"], json!("tr-032-json-trace"));
    assert_eq!(created["formatter"], json!("json"));

    let list_res = client
        .get(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send GET /api/v5/trace");

    assert_eq!(list_res.status(), StatusCode::OK);
    let traces: Value = list_res.json().await.expect("parse list response");
    let entries = traces.as_array().expect("trace list is an array");
    let entry = entries
        .iter()
        .find(|item| item["name"] == json!("tr-032-json-trace"))
        .expect("created trace appears in GET /api/v5/trace");
    assert_eq!(entry["formatter"], json!("json"));
}
