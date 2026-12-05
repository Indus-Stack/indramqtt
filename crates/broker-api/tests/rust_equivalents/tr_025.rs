//! Rust equivalents for dashboard user and sign-on checks, part 25.
//!
//! Holds the tests that prove our code keeps the logout, role,
//! enrolment, schema, store and sign-on behaviours.

use std::sync::Arc;
use std::time::Duration;

use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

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

/// Log in with a named user and return a bearer token.
///
/// Send the username and password to the login route.
async fn login_user(client: &reqwest::Client, base_url: &str, name: &str, pass: &str) -> String {
    let res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": name, "password": pass}))
        .send()
        .await
        .expect("user login");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("user login json");
    body["token"].as_str().expect("user token").to_string()
}

/// Prove that logout revokes the token for each role.
///
/// Log out as administrator and as viewer. Each logout answers 204.
/// Each reused token answers 401. A second use makes the denial fail.
#[tokio::test]
async fn tr_025_logout_revokes_token_for_every_role() {
    let (base_url, state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    state
        .admin_users
        .create(
            "tr025-viewer",
            "Viewer-pass-1",
            broker_api::admin_users::AdminRole::Viewer,
            "logout probe",
        )
        .expect("create viewer");
    let viewer_token = login_user(&client, &base_url, "tr025-viewer", "Viewer-pass-1").await;

    for token in [&admin_token, &viewer_token] {
        let out_res = client
            .post(format!("{base_url}/api/v5/logout"))
            .bearer_auth(token)
            .json(&json!({}))
            .send()
            .await
            .expect("logout");
        assert_eq!(out_res.status(), StatusCode::NO_CONTENT);
    }

    for token in [&admin_token, &viewer_token] {
        let reuse_res = client
            .post(format!("{base_url}/api/v5/logout"))
            .bearer_auth(token)
            .json(&json!({}))
            .send()
            .await
            .expect("logout reuse");
        assert_eq!(reuse_res.status(), StatusCode::UNAUTHORIZED);
        let reuse_body: serde_json::Value = reuse_res.json().await.expect("reuse error json");
        assert_eq!(reuse_body["code"], json!("UNAUTHORIZED"));
    }
}

/// Prove that a token issued after a role change verifies.
///
/// Create an administrator, demote to viewer, then log in.
/// The fresh token reads the own profile with the viewer role.
/// A refused login makes the token assertion fail.
#[tokio::test]
async fn tr_025_token_issued_after_role_change_verifies() {
    let (base_url, state) = start_server().await;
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
            "username": "tr025-role",
            "password": "Role-pass-1",
            "role": "administrator",
            "description": "role change probe",
        }))
        .send()
        .await
        .expect("create role probe user");
    assert_eq!(create_res.status(), StatusCode::OK);

    let demote_res = client
        .put(format!("{base_url}/api/v5/users/tr025-role"))
        .bearer_auth(&admin_token)
        .json(&json!({"role": "viewer", "scopes": "unset"}))
        .send()
        .await
        .expect("demote probe user");
    assert_eq!(demote_res.status(), StatusCode::OK);
    assert_eq!(
        state.admin_users.get("tr025-role").expect("user").role,
        broker_api::admin_users::AdminRole::Viewer
    );

    let token = login_user(&client, &base_url, "tr025-role", "Role-pass-1").await;
    let me_res = client
        .get(format!("{base_url}/api/v5/current_user"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("read own profile");
    assert_eq!(me_res.status(), StatusCode::OK);
    let me_body: serde_json::Value = me_res.json().await.expect("profile json");
    assert_eq!(me_body["username"], json!("tr025-role"));
    assert_eq!(me_body["role"], json!("viewer"));
}

/// Prove that the admin enrolment route needs the enrolment scope.
///
/// A viewer names the target and answers 403. An administrator
/// enrols the same target and answers 204. A viewer success
/// makes the denial assertion fail.
#[tokio::test]
async fn tr_025_viewer_denied_on_admin_enrolment_route() {
    let (base_url, state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    state
        .admin_users
        .create(
            "tr025-mfa-viewer",
            "Viewer-pass-2",
            broker_api::admin_users::AdminRole::Viewer,
            "enrol probe viewer",
        )
        .expect("create probe viewer");
    state
        .admin_users
        .create(
            "tr025-mfa-target",
            "Target-pass-1",
            broker_api::admin_users::AdminRole::Viewer,
            "enrol probe target",
        )
        .expect("create probe target");
    let viewer_token = login_user(&client, &base_url, "tr025-mfa-viewer", "Viewer-pass-2").await;

    let denied_res = client
        .post(format!("{base_url}/api/v5/users/tr025-mfa-target/mfa"))
        .bearer_auth(&viewer_token)
        .json(&json!({"mechanism": "totp"}))
        .send()
        .await
        .expect("viewer enrol attempt");
    assert_eq!(denied_res.status(), StatusCode::FORBIDDEN);
    let denied_body: serde_json::Value = denied_res.json().await.expect("denial json");
    assert_eq!(denied_body["code"], json!("FORBIDDEN"));

    let enrol_res = client
        .post(format!("{base_url}/api/v5/users/tr025-mfa-target/mfa"))
        .bearer_auth(&admin_token)
        .json(&json!({"mechanism": "totp"}))
        .send()
        .await
        .expect("admin enrol");
    assert_eq!(enrol_res.status(), StatusCode::NO_CONTENT);
}

/// Prove that only an administrator changes a role.
///
/// An administrator promotes a viewer and answers 200 with administrator.
/// A viewer attempts the same change and answers 403.
/// A viewer success makes the denial assertion fail.
#[tokio::test]
async fn tr_025_admin_updates_role_viewer_denied() {
    let (base_url, state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    state
        .admin_users
        .create(
            "tr025-upd-viewer",
            "Viewer-pass-3",
            broker_api::admin_users::AdminRole::Viewer,
            "update probe viewer",
        )
        .expect("create update viewer");
    state
        .admin_users
        .create(
            "tr025-upd-target",
            "Target-pass-2",
            broker_api::admin_users::AdminRole::Viewer,
            "update probe target",
        )
        .expect("create update target");
    let viewer_token = login_user(&client, &base_url, "tr025-upd-viewer", "Viewer-pass-3").await;

    let update_res = client
        .put(format!("{base_url}/api/v5/users/tr025-upd-target"))
        .bearer_auth(&admin_token)
        .json(&json!({"role": "administrator", "description": "promoted"}))
        .send()
        .await
        .expect("admin role update");
    assert_eq!(update_res.status(), StatusCode::OK);
    let update_body: serde_json::Value = update_res.json().await.expect("update json");
    assert_eq!(update_body["username"], json!("tr025-upd-target"));
    assert_eq!(update_body["role"], json!("administrator"));
    assert_eq!(update_body["description"], json!("promoted"));

    let denied_res = client
        .put(format!("{base_url}/api/v5/users/tr025-upd-target"))
        .bearer_auth(&viewer_token)
        .json(&json!({"role": "viewer", "description": "viewer try"}))
        .send()
        .await
        .expect("viewer role update");
    assert_eq!(denied_res.status(), StatusCode::FORBIDDEN);
}

/// Prove that each schema reads with valid credentials.
///
/// Read the three served names with the admin token. Each answer
/// is 200 with a JSON body. A refused read makes the status fail.
#[tokio::test]
async fn tr_025_schema_reads_with_valid_credentials() {
    let (base_url, _state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    for name in ["hotconf", "actions", "connectors"] {
        let res = client
            .get(format!("{base_url}/schemas/{name}"))
            .bearer_auth(&admin_token)
            .send()
            .await
            .expect("read schema");
        assert_eq!(res.status(), StatusCode::OK, "schema {name}");
        let raw = res.bytes().await.expect("schema bytes");
        let _value: serde_json::Value = serde_json::from_slice(&raw).expect("schema body is JSON");
    }
}

/// Prove that a user create stores role and description.
///
/// Create three users through the route with set roles.
/// Read each back through the list route.
/// A duplicate create fails with 409 and keeps the first.
/// A changed first record makes the assertion fail.
#[tokio::test]
async fn tr_025_admin_create_stores_role_and_duplicate_keeps_first() {
    let (base_url, _state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    for (name, pass, role, desc) in [
        ("tr025-u1", "User1-pass-1", "administrator", ""),
        ("tr025-u2", "User2-pass-1", "administrator", "second"),
        ("tr025-u3", "User3-pass-1", "viewer", "third"),
    ] {
        let res = client
            .post(format!("{base_url}/api/v5/users"))
            .bearer_auth(&admin_token)
            .json(&json!({
                "username": name,
                "password": pass,
                "role": role,
                "description": desc,
            }))
            .send()
            .await
            .expect("create user");
        assert_eq!(res.status(), StatusCode::OK, "create {name}");
    }

    let dup_res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "username": "tr025-u1",
            "password": "Other-pass-1",
            "role": "viewer",
            "description": "other",
        }))
        .send()
        .await
        .expect("duplicate create");
    assert_eq!(dup_res.status(), StatusCode::CONFLICT);

    let list_res = client
        .get(format!("{base_url}/api/v5/users"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list users");
    assert_eq!(list_res.status(), StatusCode::OK);
    let list: serde_json::Value = list_res.json().await.expect("list json");
    let find = |name: &str| {
        list.as_array()
            .expect("list is array")
            .iter()
            .find(|row| row["username"] == json!(name))
            .cloned()
            .unwrap_or_else(|| panic!("user {name} present"))
    };
    let first = find("tr025-u1");
    assert_eq!(first["role"], json!("administrator"));
    assert_eq!(first["description"], json!(""));
    let second = find("tr025-u2");
    assert_eq!(second["role"], json!("administrator"));
    assert_eq!(second["description"], json!("second"));
    let third = find("tr025-u3");
    assert_eq!(third["role"], json!("viewer"));
    assert_eq!(third["description"], json!("third"));
}

/// Prove that enrol then disable clears the second factor.
///
/// Enrol through the route and see pending. Disable through the
/// route and see 204. The status then reads neither enabled nor
/// pending. A lingering secret makes the status assertion fail.
#[tokio::test]
async fn tr_025_admin_enrol_disable_round_trip() {
    let (base_url, state) = start_server().await;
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
            "username": "tr025-cli-mfa",
            "password": "Cli-mfa-pass-1",
            "role": "viewer",
            "description": "cli enrol probe",
        }))
        .send()
        .await
        .expect("create enrol probe");
    assert_eq!(create_res.status(), StatusCode::OK);
    assert!(
        !state
            .admin_users
            .mfa_status("tr025-cli-mfa")
            .expect("status")
            .pending
    );

    let enrol_res = client
        .post(format!("{base_url}/api/v5/users/tr025-cli-mfa/mfa"))
        .bearer_auth(&admin_token)
        .json(&json!({"mechanism": "totp"}))
        .send()
        .await
        .expect("route enrol stores secret");
    assert_eq!(enrol_res.status(), StatusCode::NO_CONTENT);
    let pending = state
        .admin_users
        .mfa_status("tr025-cli-mfa")
        .expect("pending stored");
    assert!(!pending.enabled);
    assert!(pending.pending);

    let unknown_res = client
        .post(format!("{base_url}/api/v5/users/tr025-no-such/mfa"))
        .bearer_auth(&admin_token)
        .json(&json!({"mechanism": "totp"}))
        .send()
        .await
        .expect("unknown user enrol");
    assert_eq!(unknown_res.status(), StatusCode::NOT_FOUND);

    let bad_res = client
        .post(format!("{base_url}/api/v5/users/tr025-cli-mfa/mfa"))
        .bearer_auth(&admin_token)
        .json(&json!({"mechanism": "no-such-mechanism"}))
        .send()
        .await
        .expect("unsupported mechanism");
    assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);

    let disable_res = client
        .delete(format!("{base_url}/api/v5/users/tr025-cli-mfa/mfa"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("admin disable");
    assert_eq!(disable_res.status(), StatusCode::NO_CONTENT);
    let cleared = state
        .admin_users
        .mfa_status("tr025-cli-mfa")
        .expect("user survives");
    assert!(!cleared.enabled);
    assert!(!cleared.pending);
}

/// Prove that a password change rotates the credential.
///
/// Create a user through the route, then rotate the password
/// through the change route. The old password stops working
/// and the new password works. An unchanged verifier fails.
#[tokio::test]
async fn tr_025_admin_password_change_rotates_credential() {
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
            "username": "tr025-pw",
            "password": "Old-pass-1",
            "role": "viewer",
            "description": "password probe",
        }))
        .send()
        .await
        .expect("create password probe");
    assert_eq!(create_res.status(), StatusCode::OK);

    let change_res = client
        .put(format!("{base_url}/api/v5/users/tr025-pw/change_pwd"))
        .bearer_auth(&admin_token)
        .json(&json!({"new_pwd": "New-pass-2"}))
        .send()
        .await
        .expect("password change succeeds");
    assert_eq!(change_res.status(), StatusCode::NO_CONTENT);

    let old_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "tr025-pw", "password": "Old-pass-1"}))
        .send()
        .await
        .expect("old login attempt");
    assert_eq!(old_res.status(), StatusCode::UNAUTHORIZED);

    let new_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": "tr025-pw", "password": "New-pass-2"}))
        .send()
        .await
        .expect("new login attempt");
    assert_eq!(new_res.status(), StatusCode::OK);
}

/// Prove that an admin disable clears the enrolment.
///
/// Enrol through the route, disable through the route with 204,
/// then read the status as neither enabled nor pending.
/// A kept secret makes the status assertion fail.
#[tokio::test]
async fn tr_025_admin_disable_clears_enrolment() {
    let (base_url, state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    state
        .admin_users
        .create(
            "tr025-disable",
            "Disable-pass-1",
            broker_api::admin_users::AdminRole::Viewer,
            "disable probe",
        )
        .expect("create disable probe");
    let enrol_res = client
        .post(format!("{base_url}/api/v5/users/tr025-disable/mfa"))
        .bearer_auth(&admin_token)
        .json(&json!({"mechanism": "totp"}))
        .send()
        .await
        .expect("enrol disable probe");
    assert_eq!(enrol_res.status(), StatusCode::NO_CONTENT);

    let disable_res = client
        .delete(format!("{base_url}/api/v5/users/tr025-disable/mfa"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("admin disable enrolment");
    assert_eq!(disable_res.status(), StatusCode::NO_CONTENT);
    let status = state
        .admin_users
        .mfa_status("tr025-disable")
        .expect("user survives");
    assert!(!status.enabled);
    assert!(!status.pending);
}

/// Prove that a disable with no enrolment stays a success.
///
/// Disable a fresh user through the route. The answer is 204.
/// A miss makes the status assertion fail.
#[tokio::test]
async fn tr_025_disable_without_enrolment_stays_success() {
    let (base_url, state) = start_server().await;
    // Five seconds covers loopback latency plus test runner margin.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");
    let admin_token = login_admin(&client, &base_url).await;

    state
        .admin_users
        .create(
            "tr025-fresh",
            "Fresh-pass-1",
            broker_api::admin_users::AdminRole::Viewer,
            "fresh probe",
        )
        .expect("create fresh probe");

    let disable_res = client
        .delete(format!("{base_url}/api/v5/users/tr025-fresh/mfa"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("disable fresh enrolment");
    assert_eq!(disable_res.status(), StatusCode::NO_CONTENT);
    let status = state
        .admin_users
        .mfa_status("tr025-fresh")
        .expect("user survives");
    assert!(!status.enabled);
    assert!(!status.pending);
}
