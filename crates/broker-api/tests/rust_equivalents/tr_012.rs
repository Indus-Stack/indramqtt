use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Bounded capacity for the standalone rule engine in tests that do not run rules.
const TEST_RULE_ENGINE_CAPACITY: usize = 16;

/// Default HTTP response timeout for loopback requests (RULEBOOK R-NOSLOP).
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Start the management API on a loopback socket.
///
/// Sets up the server with `ApiState::standalone`, binds a loopback
/// listener, and serves requests with Axum. Returns the base URL and
/// the state.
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
    let mut admin_new = NewApiKey::new("tr-012-admin");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");
    admin_secret
}

/// Build an HTTP client with the bounded loopback timeout.
fn test_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("build reqwest client")
}

/// Send a raw HTTP/1.0 request over loopback TCP without URL dot-segment normalization.
async fn send_raw_request(
    base_url: &str,
    method: &str,
    path: &str,
    token: &str,
) -> (StatusCode, serde_json::Value) {
    let addr = base_url.strip_prefix("http://").expect("http base url");
    let raw_req = format!(
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    let response_bytes = tokio::time::timeout(HTTP_TIMEOUT, async {
        let mut stream = TcpStream::connect(addr).await.expect("connect loopback");
        stream
            .write_all(raw_req.as_bytes())
            .await
            .expect("write raw request");
        let mut buf = Vec::new();
        stream
            .read_to_end(&mut buf)
            .await
            .expect("read raw response");
        buf
    })
    .await
    .expect("raw HTTP request timed out");

    let split = response_bytes
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP header terminator");
    let head = std::str::from_utf8(&response_bytes[..split]).expect("UTF-8 headers");
    let status_code: u16 = head
        .lines()
        .next()
        .expect("HTTP status line")
        .split_whitespace()
        .nth(1)
        .expect("HTTP status code")
        .parse()
        .expect("numeric status code");
    let status = StatusCode::from_u16(status_code).expect("valid StatusCode");
    let body: serde_json::Value =
        serde_json::from_slice(&response_bytes[split + 4..]).expect("parse json");
    (status, body)
}

/// Reject directory traversal segments in global and namespace certificate routes.
#[tokio::test]
async fn tr_012_namespace_path_traversal_rejected() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = test_client();

    let upload_res = client
        .post(format!("{base_url}/api/v5/certs/global/name/victim"))
        .bearer_auth(&token)
        .json(&json!({ "key_password": "victim-secret" }))
        .send()
        .await
        .expect("upload global bundle");
    assert_eq!(upload_res.status(), StatusCode::NO_CONTENT);

    for seg in ["%2e%2e", "%2e"] {
        let (status, body) = send_raw_request(
            &base_url,
            "GET",
            &format!("/api/v5/certs/global/name/{seg}"),
            &token,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], "BAD_REQUEST");
        assert_eq!(body["message"], "bundle name is invalid");

        let (status, body) = send_raw_request(
            &base_url,
            "DELETE",
            &format!("/api/v5/certs/global/name/{seg}"),
            &token,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], "BAD_REQUEST");
        assert_eq!(body["message"], "bundle name is invalid");

        let (status, body) = send_raw_request(
            &base_url,
            "GET",
            &format!("/api/v5/certs/ns/{seg}/list"),
            &token,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], "BAD_REQUEST");
        assert_eq!(body["message"], "namespace name is invalid");

        let (status, body) = send_raw_request(
            &base_url,
            "GET",
            &format!("/api/v5/certs/ns/{seg}/name/victim"),
            &token,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], "BAD_REQUEST");
        assert_eq!(body["message"], "namespace name is invalid");

        let (status, body) = send_raw_request(
            &base_url,
            "DELETE",
            &format!("/api/v5/certs/ns/{seg}/name/victim"),
            &token,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], "BAD_REQUEST");
        assert_eq!(body["message"], "namespace name is invalid");
    }

    let list_global = client
        .get(format!("{base_url}/api/v5/certs/global/list"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list global bundles");
    assert_eq!(list_global.status(), StatusCode::OK);
    let bundles: Vec<serde_json::Value> = list_global.json().await.expect("parse list");
    assert_eq!(bundles, vec![json!({ "name": "victim" })]);
}

/// Reject an invalid `conn_state` query parameter on `GET /api/v5/clients`.
#[tokio::test]
async fn tr_012_clients_bad_value_type() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = test_client();

    let res = client
        .get(format!("{base_url}/api/v5/clients?conn_state=invalid"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("query clients with invalid conn_state");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("parse error json");
    assert_eq!(body["code"], "INVALID_PARAMETER");
}
