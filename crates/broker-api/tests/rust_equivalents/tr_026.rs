use std::sync::Arc;
use std::time::Duration;

use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

/// Bounded capacity for the standalone rule engine in tests that do not run rules.
const TEST_RULE_ENGINE_CAPACITY: usize = 16;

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

/// Log in with the default administrator, clear the password flag, and return a bearer token.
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

/// Prove that setting the client key set to none removes the stored one.
///
/// Store a backend with a file key set, then write none. The second
/// write answers 200, the read shows none, and the old file content
/// is gone. Keeping the old file makes the final assertion fail.
#[tokio::test]
async fn tr_026_client_jwks_explicit_none_removes() {
    let (base_url, _state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    let file_content = "{\"keys\":[{\"kty\":\"oct\",\"k\":\"c2VjcmV0\"}]}";
    let setup_res = client
        .put(format!("{base_url}/api/v5/sso/oidc"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "enable": false,
            "issuer": "https://idp.example.invalid",
            "client_jwks": {"type": "file", "file": file_content},
        }))
        .send()
        .await
        .expect("store backend with file key set");
    assert_eq!(setup_res.status(), StatusCode::OK);

    let remove_res = client
        .put(format!("{base_url}/api/v5/sso/oidc"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "enable": false,
            "issuer": "https://idp.example.invalid",
            "client_jwks": "none",
        }))
        .send()
        .await
        .expect("remove key set with explicit none");
    assert_eq!(remove_res.status(), StatusCode::OK);
    let remove_body: serde_json::Value = remove_res.json().await.expect("remove json");
    assert_eq!(remove_body["client_jwks"], json!("none"));

    let get_res = client
        .get(format!("{base_url}/api/v5/sso/oidc"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("read backend after removal");
    assert_eq!(get_res.status(), StatusCode::OK);
    let get_text = get_res.text().await.expect("read body text");
    let get_body: serde_json::Value = serde_json::from_str(&get_text).expect("read body parses");
    assert_eq!(get_body["client_jwks"], json!("none"));
    assert!(
        !get_text.contains("c2VjcmV0"),
        "removed file content stays gone"
    );
}

/// Prove that an administrator resets another user's MFA.
///
/// Enrol MFA for a viewer through the admin route, then delete it
/// through the admin route. The delete answers 204 with no body and
/// the user reads back with MFA off. Keeping the enrolment makes the
/// final assertion fail.
#[tokio::test]
async fn tr_026_admin_resets_other_users_mfa() {
    let (base_url, _state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "username": "tr026-viewer",
            "password": "Tr026-pass-1a",
            "role": "viewer",
            "description": "reset target",
        }))
        .send()
        .await
        .expect("create viewer");
    assert_eq!(create_res.status(), StatusCode::OK);

    let enrol_res = client
        .post(format!("{base_url}/api/v5/users/tr026-viewer/mfa"))
        .bearer_auth(&admin_token)
        .json(&json!({}))
        .send()
        .await
        .expect("enrol viewer MFA");
    assert_eq!(enrol_res.status(), StatusCode::NO_CONTENT);

    let delete_res = client
        .delete(format!("{base_url}/api/v5/users/tr026-viewer/mfa"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("admin resets viewer MFA");
    assert_eq!(delete_res.status(), StatusCode::NO_CONTENT);
    let delete_bytes = delete_res.bytes().await.expect("delete body reads");
    assert!(delete_bytes.is_empty(), "delete answers 204 with no body");

    let list_res = client
        .get(format!("{base_url}/api/v5/users"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list users after reset");
    assert_eq!(list_res.status(), StatusCode::OK);
    let users: serde_json::Value = list_res.json().await.expect("users json");
    let row = users
        .as_array()
        .expect("users array")
        .iter()
        .find(|row| row["username"] == json!("tr026-viewer"))
        .expect("viewer row present");
    assert_eq!(row["mfa"], json!("none"));
}
