//! Integration tests for data backup authorization and API key scopes.
//!
//! Covers 6 `added` rows of 20; 4 are `kept`, 7 are `defect`,
//! 2 are `unreachable`, and 1 is `not-built` (no product edits).

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Timeout for loopback HTTP requests plus test runner margin.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Start the management API on a loopback socket.
///
/// Sets up the server with `ApiState::standalone`, binds a loopback
/// listener, and serves requests with Axum. Returns the base URL and
/// the state.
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
fn build_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .expect("build reqwest client")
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

/// Log in as the default dashboard administrator and return a Bearer token.
async fn login_admin(client: &reqwest::Client, base_url: &str) -> String {
    let fresh_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "admin", "password": "public"}))
        .send()
        .await
        .expect("initial admin login");
    assert_eq!(fresh_res.status(), StatusCode::OK);
    let fresh_body: Value = fresh_res.json().await.expect("parse fresh login");
    let fresh_token = fresh_body["token"].as_str().expect("fresh token");

    let change_res = client
        .put(format!("{base_url}/api/v5/users/admin/change_pwd"))
        .bearer_auth(fresh_token)
        .json(&json!({"old_pwd": "public", "new_pwd": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("change admin password");
    assert_eq!(change_res.status(), StatusCode::NO_CONTENT);

    let login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "admin", "password": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("admin login");
    assert_eq!(login_res.status(), StatusCode::OK);
    let login_body: Value = login_res.json().await.expect("parse admin login");
    login_body["token"]
        .as_str()
        .expect("admin token")
        .to_string()
}

/// Prove that a dashboard viewer user can list stored backup archive files.
#[tokio::test]
async fn tr_014_list_files_viewer_allowed() {
    let (base_url, _state) = start_server().await;
    let client = build_client();
    let admin_token = login_admin(&client, &base_url).await;

    let create_user_res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "username": "tr014-viewer",
            "password": "Viewer-test-pass-1!",
            "role": "viewer"
        }))
        .send()
        .await
        .expect("create viewer user");
    assert_eq!(create_user_res.status(), StatusCode::OK);

    let viewer_login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({
            "username": "tr014-viewer",
            "password": "Viewer-test-pass-1!"
        }))
        .send()
        .await
        .expect("viewer login");
    assert_eq!(viewer_login_res.status(), StatusCode::OK);
    let viewer_body: Value = viewer_login_res.json().await.expect("parse viewer login");
    let viewer_token = viewer_body["token"].as_str().expect("viewer token");

    let export_res = client
        .post(format!("{base_url}/api/v5/data/export"))
        .bearer_auth(&admin_token)
        .json(&json!({"root_keys": ["rules"], "table_sets": []}))
        .send()
        .await
        .expect("export backup");
    assert_eq!(export_res.status(), StatusCode::OK);
    let export_body: Value = export_res.json().await.expect("parse export body");
    let filename = export_body["filename"]
        .as_str()
        .expect("export filename")
        .to_string();

    let list_res = client
        .get(format!("{base_url}/api/v5/data/files"))
        .bearer_auth(viewer_token)
        .send()
        .await
        .expect("list backup files as viewer");
    assert_eq!(list_res.status(), StatusCode::OK);
    let list_body: Value = list_res.json().await.expect("parse list body");
    let files = list_body["data"].as_array().expect("data array");
    assert!(
        files
            .iter()
            .any(|entry| entry["filename"] == json!(filename)),
        "viewer listing must contain exported file"
    );

    let del_res = client
        .delete(format!("{base_url}/api/v5/data/files/{filename}"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("delete backup file");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
}

/// Prove that reading an API key created without scopes returns the `"unset"` sentinel.
#[tokio::test]
async fn tr_014_api_legacy_record_shows_unset_sentinel() {
    let (base_url, _state) = start_server().await;
    let client = build_client();
    let admin_token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&admin_token)
        .json(&json!({"name": "tr014-unset-key"}))
        .send()
        .await
        .expect("create api key without scopes");
    assert_eq!(create_res.status(), StatusCode::OK);

    let read_res = client
        .get(format!("{base_url}/api/v5/api_key/tr014-unset-key"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("read api key");
    assert_eq!(read_res.status(), StatusCode::OK);
    let read_body: Value = read_res.json().await.expect("parse read body");
    assert_eq!(read_body["scopes"], json!("unset"));
}

/// Prove that updating API key scopes via PUT returns 200 and empty scopes deny all scoped endpoints.
#[tokio::test]
async fn tr_014_api_update_scopes() {
    let (base_url, _state) = start_server().await;
    let client = build_client();
    let admin_token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&admin_token)
        .json(&json!({"name": "tr014-update-key"}))
        .send()
        .await
        .expect("create api key");
    assert_eq!(create_res.status(), StatusCode::OK);
    let created: Value = create_res.json().await.expect("parse create body");
    let api_secret = created["api_secret"]
        .as_str()
        .expect("api_secret")
        .to_string();

    let put_scoped_res = client
        .put(format!("{base_url}/api/v5/api_key/tr014-update-key"))
        .bearer_auth(&admin_token)
        .json(&json!({"scopes": ["connections"]}))
        .send()
        .await
        .expect("update scopes to connections");
    assert_eq!(put_scoped_res.status(), StatusCode::OK);
    let updated_scoped: Value = put_scoped_res.json().await.expect("parse updated body");
    assert_eq!(updated_scoped["scopes"], json!(["connections"]));

    let put_empty_res = client
        .put(format!("{base_url}/api/v5/api_key/tr014-update-key"))
        .bearer_auth(&admin_token)
        .json(&json!({"scopes": []}))
        .send()
        .await
        .expect("update scopes to empty list");
    assert_eq!(put_empty_res.status(), StatusCode::OK);
    let updated_empty: Value = put_empty_res.json().await.expect("parse empty scopes body");
    assert_eq!(updated_empty["scopes"], json!([]));

    let denied_res = client
        .get(format!("{base_url}/api/v5/clients"))
        .bearer_auth(&api_secret)
        .send()
        .await
        .expect("call scoped endpoint with empty scopes");
    assert_eq!(denied_res.status(), StatusCode::FORBIDDEN);
    let denied_body: Value = denied_res.json().await.expect("parse denied body");
    assert_eq!(denied_body["code"], json!("FORBIDDEN"));
}

/// Prove that an API key with empty scopes `[]` receives 403 FORBIDDEN on scoped endpoints.
#[tokio::test]
async fn tr_014_authorize_empty_scopes() {
    let (base_url, _state) = start_server().await;
    let client = build_client();
    let admin_token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&admin_token)
        .json(&json!({"name": "tr014-empty-key", "scopes": []}))
        .send()
        .await
        .expect("create empty-scopes api key");
    assert_eq!(create_res.status(), StatusCode::OK);
    let created: Value = create_res.json().await.expect("parse create body");
    let api_secret = created["api_secret"]
        .as_str()
        .expect("api_secret")
        .to_string();

    for path in ["/api/v5/clients", "/api/v5/alarms"] {
        let res = client
            .get(format!("{base_url}{path}"))
            .bearer_auth(&api_secret)
            .send()
            .await
            .expect("call scoped endpoint");
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "path {path}");
        let body: Value = res.json().await.expect("parse forbidden body");
        assert_eq!(body["code"], json!("FORBIDDEN"), "path {path}");
    }
}

/// Prove that an administrator API key without explicit scopes accesses clients, alarms, and publish with 200.
#[tokio::test]
async fn tr_014_authorize_no_scopes() {
    let (base_url, state) = start_server().await;
    let client = build_client();
    let api_secret = mint_admin_key(&state);

    // Register a durable subscriber so POST /api/v5/publish returns 200.
    state.sessions.get_or_create("tr014-pub-client", false);
    let sub_res = client
        .post(format!(
            "{base_url}/api/v5/clients/tr014-pub-client/subscribe"
        ))
        .bearer_auth(&api_secret)
        .json(&json!({"topic": "tr014-pub", "qos": 1}))
        .send()
        .await
        .expect("subscribe client");
    assert_eq!(sub_res.status(), StatusCode::OK);

    let clients_res = client
        .get(format!("{base_url}/api/v5/clients"))
        .bearer_auth(&api_secret)
        .send()
        .await
        .expect("get clients");
    assert_eq!(clients_res.status(), StatusCode::OK);

    let alarms_res = client
        .get(format!("{base_url}/api/v5/alarms"))
        .bearer_auth(&api_secret)
        .send()
        .await
        .expect("get alarms");
    assert_eq!(alarms_res.status(), StatusCode::OK);

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&api_secret)
        .json(&json!({
            "topic": "tr014-pub",
            "payload": "hello-tr014",
            "qos": 1
        }))
        .send()
        .await
        .expect("post publish");
    assert_eq!(pub_res.status(), StatusCode::OK);
}

/// Prove that an API key with `connections` scope accesses `/clients` with 200 and receives 403 FORBIDDEN on `/alarms` and `/publish`.
#[tokio::test]
async fn tr_014_authorize_with_scopes() {
    let (base_url, _state) = start_server().await;
    let client = build_client();
    let admin_token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&admin_token)
        .json(&json!({"name": "tr014-conn-key", "scopes": ["connections"]}))
        .send()
        .await
        .expect("create connections-scoped api key");
    assert_eq!(create_res.status(), StatusCode::OK);
    let created: Value = create_res.json().await.expect("parse create body");
    let api_secret = created["api_secret"]
        .as_str()
        .expect("api_secret")
        .to_string();

    let clients_res = client
        .get(format!("{base_url}/api/v5/clients"))
        .bearer_auth(&api_secret)
        .send()
        .await
        .expect("get clients");
    assert_eq!(clients_res.status(), StatusCode::OK);

    let alarms_res = client
        .get(format!("{base_url}/api/v5/alarms"))
        .bearer_auth(&api_secret)
        .send()
        .await
        .expect("get alarms");
    assert_eq!(alarms_res.status(), StatusCode::FORBIDDEN);
    let alarms_body: Value = alarms_res.json().await.expect("parse alarms body");
    assert_eq!(alarms_body["code"], json!("FORBIDDEN"));

    let pub_res = client
        .post(format!("{base_url}/api/v5/publish"))
        .bearer_auth(&api_secret)
        .json(&json!({
            "topic": "tr014-pub",
            "payload": "hello-tr014",
            "qos": 0
        }))
        .send()
        .await
        .expect("post publish");
    assert_eq!(pub_res.status(), StatusCode::FORBIDDEN);
    let pub_body: Value = pub_res.json().await.expect("parse publish body");
    assert_eq!(pub_body["code"], json!("FORBIDDEN"));
}
