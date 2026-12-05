//! Rust equivalents for dashboard user scopes and API key checks, part 10.
//!
//! Holds the tests that prove our code keeps the dashboard user scope
//! restrictions, API key scope restrictions, and API key Basic auth
//! behaviours.

use std::sync::Arc;
use std::time::Duration;

use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

/// Default HTTP request timeout for loopback test calls (5 seconds).
/// Reason: covers loopback round-trip plus test runner scheduling margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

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
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("build client")
}

/// Log in with the default administrator and return a bearer token.
///
/// Change the default password first, then log in with the new password.
async fn login_admin(client: &reqwest::Client, base_url: &str) -> String {
    let fresh_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "admin", "password": "public"}))
        .send()
        .await
        .expect("initial admin login");
    assert_eq!(fresh_res.status(), StatusCode::OK);
    let fresh_body: serde_json::Value = fresh_res.json().await.expect("fresh json");
    let fresh_token = fresh_body["token"].as_str().expect("fresh token");

    let change_pwd_res = client
        .put(format!("{base_url}/api/v5/users/admin/change_pwd"))
        .bearer_auth(fresh_token)
        .json(&json!({"old_pwd": "public", "new_pwd": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("change admin password");
    assert_eq!(change_pwd_res.status(), StatusCode::NO_CONTENT);

    let login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "admin", "password": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("login with new admin password");
    assert_eq!(login_res.status(), StatusCode::OK);
    let login_body: serde_json::Value = login_res.json().await.expect("login json");
    login_body["token"]
        .as_str()
        .expect("admin token")
        .to_string()
}

/// Prove that dashboard user creation accepts non-privilege-only scope lists.
///
/// Create administrator users with generic non-privilege scopes and assert
/// HTTP 200 with the stored scopes returned.
#[tokio::test]
async fn tr_010_user_nonprivilege_only_lists_pass() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let cases: &[(&str, &[&str])] = &[
        ("tr010_nonpriv_1", &["connections"]),
        ("tr010_nonpriv_2", &["connections", "publish", "monitoring"]),
        ("tr010_nonpriv_3", &["audit", "license"]),
    ];

    for (username, scopes) in cases {
        let res = client
            .post(format!("{base_url}/api/v5/users"))
            .bearer_auth(&token)
            .json(&json!({
                "username": username,
                "password": "Scope-pass-1a",
                "role": "administrator",
                "description": "non-privilege test",
                "scopes": scopes,
            }))
            .send()
            .await
            .expect("create user with non-privilege scopes");
        assert_eq!(res.status(), StatusCode::OK, "username {username}");
        let body: serde_json::Value = res.json().await.expect("parse create user json");
        assert_eq!(body["username"], json!(username));
        assert_eq!(body["scopes"], json!(scopes));
    }
}

/// Prove that dashboard user creation accepts privilege-only scope lists.
///
/// Create administrator users with individual and combined privilege scopes
/// and assert HTTP 200 with the stored scopes returned.
#[tokio::test]
async fn tr_010_user_privilege_only_lists_pass() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let cases: &[(&str, &[&str])] = &[
        ("tr010_priv_1", &["system"]),
        ("tr010_priv_2", &["user_management"]),
        ("tr010_priv_3", &["api_key_management"]),
        ("tr010_priv_4", &["sso_management"]),
        (
            "tr010_priv_all",
            &[
                "system",
                "user_management",
                "api_key_management",
                "sso_management",
            ],
        ),
    ];

    for (username, scopes) in cases {
        let res = client
            .post(format!("{base_url}/api/v5/users"))
            .bearer_auth(&token)
            .json(&json!({
                "username": username,
                "password": "Scope-pass-1a",
                "role": "administrator",
                "description": "privilege test",
                "scopes": scopes,
            }))
            .send()
            .await
            .expect("create user with privilege scopes");
        assert_eq!(res.status(), StatusCode::OK, "username {username}");
        let body: serde_json::Value = res.json().await.expect("parse create user json");
        assert_eq!(body["username"], json!(username));
        assert_eq!(body["scopes"], json!(scopes));
    }
}

/// Prove that creating a viewer user with `sso_management` fails with 400.
///
/// Send POST /api/v5/users with role `viewer` and scope `sso_management`
/// and assert HTTP 400 BAD_REQUEST.
#[tokio::test]
async fn tr_010_viewer_cannot_hold_sso_management() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&token)
        .json(&json!({
            "username": "tr010_viewer_sso",
            "password": "Scope-pass-1a",
            "role": "viewer",
            "description": "test",
            "scopes": ["sso_management"],
        }))
        .send()
        .await
        .expect("create viewer with sso_management");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("parse error json");
    assert_eq!(body["code"], json!("BAD_REQUEST"));
}

/// Prove that creating a viewer user with `api_key_management` fails with 400.
///
/// Send POST /api/v5/users with role `viewer` and scope `api_key_management`
/// and assert HTTP 400 BAD_REQUEST.
#[tokio::test]
async fn tr_010_viewer_still_cannot_hold_api_key_management() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&token)
        .json(&json!({
            "username": "tr010_viewer_apikey",
            "password": "Scope-pass-1a",
            "role": "viewer",
            "description": "test",
            "scopes": ["api_key_management"],
        }))
        .send()
        .await
        .expect("create viewer with api_key_management");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("parse error json");
    assert_eq!(body["code"], json!("BAD_REQUEST"));
}

/// Prove that an administrator API key may hold the `publish` scope.
///
/// Create an administrator key with `publish`, `connections`, and `monitoring`
/// scopes and assert HTTP 200 and exact fields.
#[tokio::test]
async fn tr_010_ee_admin_role_with_publish_scope_allowed() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_admin_publish",
            "role": "administrator",
            "scopes": ["publish", "connections", "monitoring"],
        }))
        .send()
        .await
        .expect("create admin api key with publish scope");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("parse create key json");
    assert_eq!(body["name"], json!("tr010_admin_publish"));
    assert_eq!(body["role"], json!("administrator"));
    assert_eq!(
        body["scopes"],
        json!(["publish", "connections", "monitoring"])
    );

    let del_res = client
        .delete(format!("{base_url}/api/v5/api_key/tr010_admin_publish"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete api key");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
}

/// Prove that an administrator API key accepts non-privilege-only and empty scopes.
///
/// Create one key with non-privilege scopes and one key with an empty list,
/// and assert HTTP 200 with the exact stored scopes.
#[tokio::test]
async fn tr_010_ee_api_key_nonprivilege_only_allowed() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let res1 = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_apikey_nonpriv",
            "role": "administrator",
            "scopes": ["connections", "publish", "monitoring"],
        }))
        .send()
        .await
        .expect("create non-privilege api key");
    assert_eq!(res1.status(), StatusCode::OK);
    let body1: serde_json::Value = res1.json().await.expect("parse key 1 json");
    assert_eq!(body1["name"], json!("tr010_apikey_nonpriv"));
    assert_eq!(
        body1["scopes"],
        json!(["connections", "publish", "monitoring"])
    );

    let res2 = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_apikey_empty",
            "role": "administrator",
            "scopes": [],
        }))
        .send()
        .await
        .expect("create empty-scope api key");
    assert_eq!(res2.status(), StatusCode::OK);
    let body2: serde_json::Value = res2.json().await.expect("parse key 2 json");
    assert_eq!(body2["name"], json!("tr010_apikey_empty"));
    assert_eq!(body2["scopes"], json!([]));
}

/// Prove that an administrator API key accepts the `system` privilege scope alone.
///
/// Create an administrator key with `["system"]` and assert HTTP 200.
#[tokio::test]
async fn tr_010_ee_api_key_privilege_only_allowed() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_apikey_priv_only",
            "role": "administrator",
            "scopes": ["system"],
        }))
        .send()
        .await
        .expect("create privilege-only api key");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("parse key json");
    assert_eq!(body["name"], json!("tr010_apikey_priv_only"));
    assert_eq!(body["scopes"], json!(["system"]));
}

/// Prove that POST /api/v5/api_key rejects login-only scopes with HTTP 400.
///
/// Send a create request containing `mfa_management` and assert HTTP 400
/// BAD_REQUEST.
#[tokio::test]
async fn tr_010_ee_api_key_rejects_login_only_via_post() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_apikey_login_post",
            "role": "administrator",
            "scopes": ["connections", "mfa_management"],
        }))
        .send()
        .await
        .expect("create api key with login-only scope");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("parse error json");
    assert_eq!(body["code"], json!("BAD_REQUEST"));
}

/// Prove that PUT /api/v5/api_key/{name} rejects login-only scopes with HTTP 400.
///
/// Create a valid key, attempt to update its scopes with `user_management`,
/// and assert HTTP 400 BAD_REQUEST while stored scopes remain unchanged.
#[tokio::test]
async fn tr_010_ee_api_key_rejects_login_only_via_put() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_apikey_login_put",
            "role": "administrator",
            "scopes": ["connections"],
        }))
        .send()
        .await
        .expect("create api key");
    assert_eq!(create_res.status(), StatusCode::OK);

    let put_res = client
        .put(format!("{base_url}/api/v5/api_key/tr010_apikey_login_put"))
        .bearer_auth(&token)
        .json(&json!({
            "scopes": ["connections", "user_management"],
        }))
        .send()
        .await
        .expect("update api key with login-only scope");
    assert_eq!(put_res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = put_res.json().await.expect("parse error json");
    assert_eq!(body["code"], json!("BAD_REQUEST"));

    let read_res = client
        .get(format!("{base_url}/api/v5/api_key/tr010_apikey_login_put"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("read api key after rejected update");
    assert_eq!(read_res.status(), StatusCode::OK);
    let read_body: serde_json::Value = read_res.json().await.expect("parse read json");
    assert_eq!(read_body["scopes"], json!(["connections"]));
}

/// Prove that API key authorization is unaffected by a colliding dashboard username.
///
/// Create a viewer API key with `connections` scope, create a dashboard user
/// with the same name as the `api_key` identifier and empty scopes, and
/// assert HTTP Basic auth for GET /api/v5/clients returns HTTP 200.
#[tokio::test]
async fn tr_010_ee_api_key_unaffected_by_colliding_username_scopes() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let key_res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_apikey_collide",
            "role": "viewer",
            "scopes": ["connections"],
        }))
        .send()
        .await
        .expect("create viewer api key");
    assert_eq!(key_res.status(), StatusCode::OK);
    let key_body: serde_json::Value = key_res.json().await.expect("parse key json");
    let api_key = key_body["api_key"]
        .as_str()
        .expect("api_key string")
        .to_string();
    let api_secret = key_body["api_secret"]
        .as_str()
        .expect("api_secret string")
        .to_string();

    let user_res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&token)
        .json(&json!({
            "username": api_key,
            "password": "Collide-pass1!",
            "role": "viewer",
            "description": "colliding user",
            "scopes": [],
        }))
        .send()
        .await
        .expect("create colliding dashboard user");
    assert_eq!(user_res.status(), StatusCode::OK);

    let clients_res = client
        .get(format!("{base_url}/api/v5/clients"))
        .basic_auth(&api_key, Some(&api_secret))
        .send()
        .await
        .expect("call GET /api/v5/clients with Basic auth");
    assert_eq!(clients_res.status(), StatusCode::OK);
}

/// Prove that an administrator API key can read and clear /api/v5/banned.
///
/// Create an administrator API key with default scopes and assert HTTP Basic
/// requests to GET and DELETE /api/v5/banned succeed.
#[tokio::test]
async fn tr_010_ee_authorize_admin() {
    let (base_url, _state) = start_server().await;
    let client = test_client();
    let token = login_admin(&client, &base_url).await;

    let key_res = client
        .post(format!("{base_url}/api/v5/api_key"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr010_admin_auth",
            "role": "administrator",
        }))
        .send()
        .await
        .expect("create admin api key");
    assert_eq!(key_res.status(), StatusCode::OK);
    let key_body: serde_json::Value = key_res.json().await.expect("parse key json");
    let api_key = key_body["api_key"].as_str().expect("api_key string");
    let api_secret = key_body["api_secret"].as_str().expect("api_secret string");

    let get_res = client
        .get(format!("{base_url}/api/v5/banned"))
        .basic_auth(api_key, Some(api_secret))
        .send()
        .await
        .expect("GET /api/v5/banned");
    assert_eq!(get_res.status(), StatusCode::OK);

    let del_res = client
        .delete(format!("{base_url}/api/v5/banned"))
        .basic_auth(api_key, Some(api_secret))
        .send()
        .await
        .expect("DELETE /api/v5/banned");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
}
