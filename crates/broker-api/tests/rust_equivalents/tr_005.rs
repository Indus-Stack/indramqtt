//! Rust equivalents for dashboard RBAC and scope checks, part 5.
//!
//! Holds the tests that prove our code keeps login user scope checks
//! across the listed management API routes.

use std::sync::Arc;
use std::time::Duration;

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

/// Five seconds covers loopback latency plus test runner margin.
const HTTP_TIMEOUT_SECS: u64 = 5;

/// Start the management API on a loopback socket.
///
/// Set up the server with `ApiState::standalone`.
/// Bind a loopback listener, and serve requests with Axum.
/// Return the base URL and the state.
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

/// Build an HTTP client with the bounded loopback timeout.
fn test_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
        .build()
        .expect("build client")
}

/// Create a dashboard user with explicit scopes and log in over HTTP.
///
/// Return the bearer token from `POST /api/v5/login`.
async fn create_and_login(
    client: &reqwest::Client,
    base_url: &str,
    state: &ApiState,
    username: &str,
    role: AdminRole,
    scopes: Option<Vec<String>>,
) -> String {
    let password = "Scope-pass-1a";
    state
        .admin_users
        .create_with_scopes(username, password, role, "", scopes)
        .expect("create dashboard user");
    let res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": username, "password": password}))
        .send()
        .await
        .expect("send login request");
    assert_eq!(res.status(), StatusCode::OK, "login {username}");
    let body: serde_json::Value = res.json().await.expect("parse login json");
    body["token"].as_str().expect("token").to_string()
}

/// Send an authenticated GET request and assert 403 `FORBIDDEN`.
async fn assert_get_forbidden(client: &reqwest::Client, url: &str, token: &str) {
    let res = client
        .get(url)
        .bearer_auth(token)
        .send()
        .await
        .expect("send get request");
    assert_eq!(res.status(), StatusCode::FORBIDDEN, "GET {url}");
    let body: serde_json::Value = res.json().await.expect("parse error json");
    assert_eq!(body["code"], json!("FORBIDDEN"), "GET {url}");
}

/// Prove that `connections` scope denies paths in other scopes.
#[tokio::test]
async fn tr_005_login_user_scopes_connections_denies_other_scopes() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-conn-deny",
        AdminRole::Viewer,
        Some(vec!["connections".to_string()]),
    )
    .await;

    assert_get_forbidden(&client, &format!("{base_url}/api/v5/alarms"), &token).await;
    assert_get_forbidden(&client, &format!("{base_url}/api/v5/configs"), &token).await;
}

/// Prove that `connections` scope grants access to `/api/v5/clients`.
#[tokio::test]
async fn tr_005_login_user_scopes_connections_grants_clients() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-conn-grant",
        AdminRole::Viewer,
        Some(vec!["connections".to_string()]),
    )
    .await;

    let res = client
        .get(format!("{base_url}/api/v5/clients"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get clients");
    assert_eq!(res.status(), StatusCode::OK);
}

/// Prove that an explicit empty scope list denies mapped and unmapped paths.
#[tokio::test]
async fn tr_005_login_user_scopes_explicit_empty_denies() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-empty-deny",
        AdminRole::Administrator,
        Some(Vec::new()),
    )
    .await;

    assert_get_forbidden(&client, &format!("{base_url}/api/v5/api_key"), &token).await;
    assert_get_forbidden(
        &client,
        &format!("{base_url}/api/v5/unmapped_probe"),
        &token,
    )
    .await;
}

/// Prove that an explicit empty scope list denies generic paths for an administrator.
#[tokio::test]
async fn tr_005_login_user_scopes_explicit_empty_denies_generic_paths() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-empty-gen",
        AdminRole::Administrator,
        Some(Vec::new()),
    )
    .await;

    assert_get_forbidden(&client, &format!("{base_url}/api/v5/clients"), &token).await;
    assert_get_forbidden(&client, &format!("{base_url}/api/v5/alarms"), &token).await;
}

/// Prove that a generic scope does not grant login-only management paths.
#[tokio::test]
async fn tr_005_login_user_scopes_generic_does_not_grant_login_only_paths() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-gen-no-login-only",
        AdminRole::Administrator,
        Some(vec!["connections".to_string()]),
    )
    .await;

    let clients_res = client
        .get(format!("{base_url}/api/v5/clients"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get clients");
    assert_eq!(clients_res.status(), StatusCode::OK);

    assert_get_forbidden(&client, &format!("{base_url}/api/v5/api_key"), &token).await;
}

/// Prove that `monitoring` scope grants `/api/v5/alarms` and denies `/api/v5/clients`.
#[tokio::test]
async fn tr_005_login_user_scopes_monitoring_grants_alarms() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-mon-grant",
        AdminRole::Viewer,
        Some(vec!["monitoring".to_string()]),
    )
    .await;

    let alarms_res = client
        .get(format!("{base_url}/api/v5/alarms"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get alarms");
    assert_eq!(alarms_res.status(), StatusCode::OK);

    assert_get_forbidden(&client, &format!("{base_url}/api/v5/clients"), &token).await;
}

/// Prove that unset scopes on an administrator allow generic paths.
#[tokio::test]
async fn tr_005_login_user_scopes_undefined_allows_generic_paths() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-undef-admin",
        AdminRole::Administrator,
        None,
    )
    .await;

    let clients_res = client
        .get(format!("{base_url}/api/v5/clients"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get clients");
    assert_eq!(clients_res.status(), StatusCode::OK);

    let alarms_res = client
        .get(format!("{base_url}/api/v5/alarms"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get alarms");
    assert_eq!(alarms_res.status(), StatusCode::OK);
}

/// Prove that unset scopes on a viewer fall back to common scopes only.
#[tokio::test]
async fn tr_005_login_user_scopes_undefined_falls_back() {
    let (base_url, state) = start_server().await;
    let client = test_client();
    let token = create_and_login(
        &client,
        &base_url,
        &state,
        "scope-undef-viewer",
        AdminRole::Viewer,
        None,
    )
    .await;

    assert_get_forbidden(&client, &format!("{base_url}/api/v5/api_key"), &token).await;

    let clients_res = client
        .get(format!("{base_url}/api/v5/clients"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get clients");
    assert_eq!(clients_res.status(), StatusCode::OK);
}
