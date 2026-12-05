//! Integration tests for OpenAPI summaries, password change shim, and error code routes.

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::v5::error_codes::ERROR_CODE_COUNT;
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

/// Log in as the default administrator, clear the initial password flag, and return a bearer token.
async fn login_admin(client: &reqwest::Client, base_url: &str) -> String {
    let fresh_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "admin", "password": "public"}))
        .send()
        .await
        .expect("initial admin login");
    assert_eq!(fresh_res.status(), StatusCode::OK);
    let fresh_body: Value = fresh_res.json().await.expect("parse initial login json");
    let fresh_token = fresh_body["token"].as_str().expect("initial admin token");

    let change_pwd_res = client
        .put(format!("{base_url}/api/v5/users/admin/change_pwd"))
        .bearer_auth(fresh_token)
        .json(&json!({"old_pwd": "public", "new_pwd": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("change initial admin password");
    assert_eq!(change_pwd_res.status(), StatusCode::NO_CONTENT);

    let login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "admin", "password": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("login with updated admin password");
    assert_eq!(login_res.status(), StatusCode::OK);
    let login_body: Value = login_res.json().await.expect("parse admin login json");
    login_body["token"]
        .as_str()
        .expect("admin bearer token")
        .to_string()
}

/// Build a bounded reqwest client for loopback API requests.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("build reqwest client")
}

/// Prove that every operation in `/api-docs/openapi.json` has a non-empty summary and string tags.
#[tokio::test]
async fn tr_043_swagger_summary_required() {
    let (base_url, _state) = start_server().await;
    let client = http_client();

    let res = client
        .get(format!("{base_url}/api-docs/openapi.json"))
        .send()
        .await
        .expect("send openapi spec request");
    assert_eq!(res.status(), StatusCode::OK);

    let spec: Value = res.json().await.expect("parse openapi spec json");
    let paths = spec["paths"].as_object().expect("spec paths object");
    assert!(!paths.is_empty(), "openapi paths must not be empty");

    let mut op_count = 0usize;
    for (path, item) in paths {
        let item_obj = item.as_object().expect("path item object");
        for (method, op) in item_obj {
            if !matches!(
                method.as_str(),
                "get" | "post" | "put" | "delete" | "patch" | "head"
            ) {
                continue;
            }
            op_count += 1;
            let summary = op["summary"]
                .as_str()
                .unwrap_or_else(|| panic!("{method} {path} missing string summary"));
            assert!(
                !summary.trim().is_empty(),
                "{method} {path} summary must not be empty"
            );
            let tags = op["tags"]
                .as_array()
                .unwrap_or_else(|| panic!("{method} {path} missing tags array"));
            for tag in tags {
                assert!(
                    tag.is_string(),
                    "{method} {path} tag must be a string, got {tag}"
                );
            }
        }
    }
    assert!(
        op_count > 0,
        "openapi spec must define at least one operation"
    );
}

/// Prove that a non-admin user can change its own password via `POST /api/v5/users/{username}/change_pwd`.
#[tokio::test]
async fn tr_043_shim_changes_own_password() {
    let (base_url, _state) = start_server().await;
    let client = http_client();
    let admin_token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "username": "tr043-viewer",
            "password": "OldPassword1!",
            "role": "viewer"
        }))
        .send()
        .await
        .expect("create viewer user");
    assert_eq!(create_res.status(), StatusCode::OK);

    let login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({
            "username": "tr043-viewer",
            "password": "OldPassword1!"
        }))
        .send()
        .await
        .expect("login as viewer");
    assert_eq!(login_res.status(), StatusCode::OK);
    let login_body: Value = login_res.json().await.expect("parse login json");
    let viewer_token = login_body["token"]
        .as_str()
        .expect("viewer bearer token")
        .to_string();

    let change_res = client
        .post(format!("{base_url}/api/v5/users/tr043-viewer/change_pwd"))
        .bearer_auth(&viewer_token)
        .json(&json!({
            "old_pwd": "OldPassword1!",
            "new_pwd": "NewPassword2!"
        }))
        .send()
        .await
        .expect("change own password via POST shim");
    assert_eq!(change_res.status(), StatusCode::NO_CONTENT);

    let new_login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({
            "username": "tr043-viewer",
            "password": "NewPassword2!"
        }))
        .send()
        .await
        .expect("login with new password");
    assert_eq!(new_login_res.status(), StatusCode::OK);

    let old_login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({
            "username": "tr043-viewer",
            "password": "OldPassword1!"
        }))
        .send()
        .await
        .expect("login with old password");
    assert_eq!(old_login_res.status(), StatusCode::UNAUTHORIZED);
}

/// Prove that `GET /api/v5/error_codes` returns the full bounded error code catalogue over HTTP.
#[tokio::test]
async fn tr_043_api_codes() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let res = client
        .get(format!("{base_url}/api/v5/error_codes"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send error_codes list request");
    assert_eq!(res.status(), StatusCode::OK);

    let list: Vec<Value> = res.json().await.expect("parse error_codes json array");
    assert_eq!(list.len(), ERROR_CODE_COUNT);

    let mut codes = Vec::with_capacity(list.len());
    for entry in &list {
        let code = entry["code"]
            .as_str()
            .expect("error code entry has string code");
        assert!(!code.is_empty(), "error code must not be empty");
        assert!(entry["status"].is_u64(), "error code entry has status");
        assert!(
            entry["desc"].as_str().is_some_and(|d| !d.is_empty()),
            "error code entry has non-empty desc"
        );
        codes.push(code);
    }
    assert!(codes.contains(&"BAD_REQUEST"));
    assert!(codes.contains(&"NOT_FOUND"));
}

/// Prove that `GET /api/v5/error_codes/BAD_REQUEST` returns the expected code, status, and description.
#[tokio::test]
async fn tr_043_api_code() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let res = client
        .get(format!("{base_url}/api/v5/error_codes/BAD_REQUEST"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send error_code detail request");
    assert_eq!(res.status(), StatusCode::OK);

    let body: Value = res.json().await.expect("parse error_code detail json");
    assert_eq!(body["code"], "BAD_REQUEST");
    assert_eq!(body["status"], 400);
    assert_eq!(body["desc"], "Request body, query, or filter is malformed");
}

/// Prove that error code description lookup returns a description for known codes and 404 for unknown codes.
#[tokio::test]
async fn tr_043_description_code() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let ok_res = client
        .get(format!("{base_url}/api/v5/error_codes/BAD_REQUEST"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send known error_code request");
    assert_eq!(ok_res.status(), StatusCode::OK);
    let ok_body: Value = ok_res.json().await.expect("parse known error_code json");
    assert!(ok_body["desc"].as_str().is_some_and(|d| !d.is_empty()));

    let miss_res = client
        .get(format!("{base_url}/api/v5/error_codes/_____NOT_EXIST_NAME"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send unknown error_code request");
    assert_eq!(miss_res.status(), StatusCode::NOT_FOUND);
    let miss_body: Value = miss_res
        .json()
        .await
        .expect("parse unknown error_code json");
    assert_eq!(miss_body["code"], "NOT_FOUND");
}
