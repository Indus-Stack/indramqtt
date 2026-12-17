use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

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
    let mut re_cfg = state.rule_engine_config.get();
    re_cfg.ssrf.allow_cidrs.push("127.0.0.1/32".to_string());
    state
        .rule_engine_config
        .replace(re_cfg)
        .expect("allow loopback ssrf in test server");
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

/// Log in as the default administrator, clear the initial password flag, and
/// return a user bearer token.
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

/// Build an HTTP client with a bounded request timeout.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("build client")
}

/// Prove that deleting a source or action succeeds when only its dual
/// kind with the same name has a rule dependency.
#[tokio::test]
async fn tr_002_delete_when_dual_has_dependencies() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let conn_res = client
        .post(format!("{base_url}/api/v5/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "dual_conn",
            "type": "mqtt",
            "server": "127.0.0.1:1883"
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(conn_res.status(), StatusCode::CREATED);

    let act_res = client
        .post(format!("{base_url}/api/v5/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "same_name",
            "type": "mqtt",
            "connector": "dual_conn",
            "parameters": { "topic": "out/dual" }
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(act_res.status(), StatusCode::CREATED);

    let src_res = client
        .post(format!("{base_url}/api/v5/sources"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "same_name",
            "type": "mqtt",
            "connector": "dual_conn",
            "parameters": { "topic": "in/dual" }
        }))
        .send()
        .await
        .expect("create source");
    assert_eq!(src_res.status(), StatusCode::CREATED);

    // Create a rule referencing the action, then delete the source.
    let rule_act_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "rule_for_action",
            "enable": true,
            "sql": "SELECT * FROM \"t\"",
            "actions": ["mqtt:same_name"]
        }))
        .send()
        .await
        .expect("create action rule");
    assert_eq!(rule_act_res.status(), StatusCode::CREATED);
    let rule_act: serde_json::Value = rule_act_res.json().await.expect("parse rule json");
    let rule_act_id = rule_act["id"].as_str().expect("rule id");

    let del_src_res = client
        .delete(format!("{base_url}/api/v5/sources/same_name"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete source");
    assert_eq!(del_src_res.status(), StatusCode::NO_CONTENT);

    // Clean up action rule and recreate source to test the reverse case.
    let del_rule_res = client
        .delete(format!("{base_url}/api/v5/rules/{rule_act_id}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete action rule");
    assert_eq!(del_rule_res.status(), StatusCode::NO_CONTENT);

    let src_res2 = client
        .post(format!("{base_url}/api/v5/sources"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "same_name",
            "type": "mqtt",
            "connector": "dual_conn",
            "parameters": { "topic": "in/dual" }
        }))
        .send()
        .await
        .expect("recreate source");
    assert_eq!(src_res2.status(), StatusCode::CREATED);

    // Create a rule referencing the source, then delete the action.
    let rule_src_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "rule_for_source",
            "enable": true,
            "sql": "SELECT * FROM \"$bridges/mqtt:same_name\"",
            "actions": []
        }))
        .send()
        .await
        .expect("create source rule");
    assert_eq!(rule_src_res.status(), StatusCode::CREATED);

    let del_act_res = client
        .delete(format!("{base_url}/api/v5/actions/same_name"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete action");
    assert_eq!(del_act_res.status(), StatusCode::NO_CONTENT);
}

/// Prove that the sole administrator cannot delete itself and that Basic
/// auth with user credentials is rejected with 401.
#[tokio::test]
async fn tr_002_admin_delete_self_failed() {
    let (base_url, _state) = start_server().await;
    let client = http_client();
    let api_token = login_admin(&client, &base_url).await;

    let create_res = client
        .post(format!("{base_url}/api/v5/users"))
        .bearer_auth(&api_token)
        .json(&json!({
            "username": "username1",
            "password": "P@ssword_1234",
            "role": "administrator",
            "description": "simple description"
        }))
        .send()
        .await
        .expect("create user");
    assert_eq!(create_res.status(), StatusCode::OK);

    // Remove the default admin so username1 is the sole administrator.
    let del_default = client
        .delete(format!("{base_url}/api/v5/users/admin"))
        .bearer_auth(&api_token)
        .send()
        .await
        .expect("delete default admin");
    assert_eq!(del_default.status(), StatusCode::NO_CONTENT);

    // Log in as username1 to obtain a user bearer token.
    let login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({
            "username": "username1",
            "password": "P@ssword_1234"
        }))
        .send()
        .await
        .expect("login username1");
    assert_eq!(login_res.status(), StatusCode::OK);
    let login_body: serde_json::Value = login_res.json().await.expect("parse login");
    let user_token = login_body["token"].as_str().expect("token");

    // Self-delete as sole administrator fails with 400 NOT_ALLOWED.
    let self_del_res = client
        .delete(format!("{base_url}/api/v5/users/username1"))
        .bearer_auth(user_token)
        .send()
        .await
        .expect("self delete");
    assert_eq!(self_del_res.status(), StatusCode::BAD_REQUEST);
    let self_del_body: serde_json::Value = self_del_res.json().await.expect("parse error");
    assert_eq!(self_del_body["code"], "NOT_ALLOWED");

    // Basic auth with dashboard user credentials is rejected with 401.
    let basic_del_res = client
        .delete(format!("{base_url}/api/v5/users/username1"))
        .basic_auth("username1", Some("P@ssword_1234"))
        .send()
        .await
        .expect("basic auth delete");
    assert_eq!(basic_del_res.status(), StatusCode::UNAUTHORIZED);
}

/// Prove that dashboard administrators can be added, listed, updated via
/// password change, and deleted through the management API.
#[tokio::test]
async fn tr_002_admins_add_delete() {
    let (base_url, _state) = start_server().await;
    let client = http_client();
    let token = login_admin(&client, &base_url).await;

    for (uname, pwd) in [
        ("user_alpha", "P@ssword_0001"),
        ("user_beta", "P@ssword_0002"),
    ] {
        let res = client
            .post(format!("{base_url}/api/v5/users"))
            .bearer_auth(&token)
            .json(&json!({
                "username": uname,
                "password": pwd,
                "role": "administrator",
                "description": "simple description"
            }))
            .send()
            .await
            .expect("create admin");
        assert_eq!(res.status(), StatusCode::OK);
    }

    let list_res = client
        .get(format!("{base_url}/api/v5/users"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list users");
    assert_eq!(list_res.status(), StatusCode::OK);
    let users: Vec<serde_json::Value> = list_res.json().await.expect("parse users");
    assert_eq!(users.len(), 3);

    let del_beta = client
        .delete(format!("{base_url}/api/v5/users/user_beta"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete user_beta");
    assert_eq!(del_beta.status(), StatusCode::NO_CONTENT);

    let list_after = client
        .get(format!("{base_url}/api/v5/users"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list users after delete");
    assert_eq!(list_after.status(), StatusCode::OK);
    let users_after: Vec<serde_json::Value> = list_after.json().await.expect("parse users");
    assert_eq!(users_after.len(), 2);

    let chpwd_res = client
        .post(format!("{base_url}/api/v5/users/user_alpha/change_pwd"))
        .bearer_auth(&token)
        .json(&json!({
            "old_pwd": "P@ssword_0001",
            "new_pwd": "N3w_Pwd_12345"
        }))
        .send()
        .await
        .expect("change password");
    assert_eq!(chpwd_res.status(), StatusCode::NO_CONTENT);

    let login_new = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({
            "username": "user_alpha",
            "password": "N3w_Pwd_12345"
        }))
        .send()
        .await
        .expect("login with new password");
    assert_eq!(login_new.status(), StatusCode::OK);

    let del_alpha = client
        .delete(format!("{base_url}/api/v5/users/user_alpha"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete user_alpha");
    assert_eq!(del_alpha.status(), StatusCode::NO_CONTENT);
}
