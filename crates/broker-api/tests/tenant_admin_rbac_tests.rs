use std::sync::Arc;

use broker_api::admin_users::AdminRole;
use broker_api::v5::api_keys::NewApiKey;
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    let _ = state.namespaces.create("tenantA");
    let _ = state.namespaces.create("tenantB");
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

fn create_user_and_token(
    state: &ApiState,
    username: &str,
    password: &str,
    role: AdminRole,
) -> String {
    state
        .admin_users
        .create(username, password, role.clone(), "test user")
        .expect("create test user");
    state.tokens.issue(username, role)
}

#[tokio::test]
async fn global_admin_changes_password_of_tenant_user_returns_204() {
    let (base, state) = start_server().await;
    let global_token = create_user_and_token(
        &state,
        "global_admin1",
        "GlobalSecret1!",
        AdminRole::Administrator,
    );
    create_user_and_token(
        &state,
        "t_user1",
        "OldPass1!",
        AdminRole::TenantViewer("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users/t_user1/change_pwd"))
        .bearer_auth(&global_token)
        .json(&json!({"new_pwd": "NewSecret1!"}))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn tenant_admin_changes_password_of_same_tenant_user_returns_204() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a2",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_a2",
        "UserSecret1!",
        AdminRole::TenantViewer("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users/user_a2/change_pwd"))
        .bearer_auth(&admin_a_token)
        .json(&json!({"new_pwd": "NewSecret2!"}))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn tenant_admin_changes_password_of_other_tenant_user_returns_404() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a3",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_b3",
        "UserSecret1!",
        AdminRole::TenantViewer("tenantB".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users/user_b3/change_pwd"))
        .bearer_auth(&admin_a_token)
        .json(&json!({"new_pwd": "NewSecret3!"}))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "USER_NOT_FOUND");
}

#[tokio::test]
async fn tenant_admin_changes_password_of_global_user_returns_404() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a4",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(&state, "global_user4", "UserSecret1!", AdminRole::Viewer);
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users/global_user4/change_pwd"))
        .bearer_auth(&admin_a_token)
        .json(&json!({"new_pwd": "NewSecret4!"}))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "USER_NOT_FOUND");
}

#[tokio::test]
async fn tenant_admin_creates_tenant_viewer_returns_200() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a5",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "username": "new_viewer_a5",
            "password": "Password1!",
            "role": "ns:tenantA::viewer"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn tenant_admin_create_global_user_returns_403() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a6",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "username": "illegal_user6",
            "password": "Password1!",
            "role": "administrator"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "FORBIDDEN");
}

#[tokio::test]
async fn tenant_admin_create_other_tenant_user_returns_403() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a7",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "username": "other_user7",
            "password": "Password1!",
            "role": "ns:tenantB::viewer"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "FORBIDDEN");
}

#[tokio::test]
async fn tenant_admin_updates_same_tenant_user_returns_200() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a8",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_a8",
        "Password1!",
        AdminRole::TenantViewer("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .put(format!("{base}/api/v5/users/user_a8"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "description": "updated description"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn tenant_admin_update_assign_global_role_returns_403() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a9",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_a9",
        "Password1!",
        AdminRole::TenantViewer("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .put(format!("{base}/api/v5/users/user_a9"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "role": "administrator"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "FORBIDDEN");
}

#[tokio::test]
async fn tenant_admin_updates_other_tenant_user_returns_404() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a10",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_b10",
        "Password1!",
        AdminRole::TenantViewer("tenantB".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .put(format!("{base}/api/v5/users/user_b10"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "description": "nope"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "USER_NOT_FOUND");
}

#[tokio::test]
async fn tenant_admin_deletes_same_tenant_user_returns_204() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a11",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_a11",
        "Password1!",
        AdminRole::TenantViewer("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .delete(format!("{base}/api/v5/users/user_a11"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn tenant_admin_deletes_other_tenant_user_returns_404() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a12",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_b12",
        "Password1!",
        AdminRole::TenantViewer("tenantB".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .delete(format!("{base}/api/v5/users/user_b12"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "USER_NOT_FOUND");
}

#[tokio::test]
async fn viewer_change_other_user_password_returns_403() {
    let (base, state) = start_server().await;
    let viewer_token = create_user_and_token(&state, "viewer13", "Password1!", AdminRole::Viewer);
    create_user_and_token(&state, "target13", "TargetPass1!", AdminRole::Viewer);
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users/target13/change_pwd"))
        .bearer_auth(&viewer_token)
        .json(&json!({"new_pwd": "NewSecret1!"}))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "FORBIDDEN");
}

#[tokio::test]
async fn viewer_changes_own_password_with_correct_old_password_returns_204() {
    let (base, state) = start_server().await;
    let viewer_token = create_user_and_token(&state, "viewer14", "OldPass1!", AdminRole::Viewer);
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users/viewer14/change_pwd"))
        .bearer_auth(&viewer_token)
        .json(&json!({
            "old_pwd": "OldPass1!",
            "new_pwd": "NewSecret1!"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn viewer_changes_own_password_with_wrong_old_password_returns_400() {
    let (base, state) = start_server().await;
    let viewer_token = create_user_and_token(&state, "viewer15", "OldPass1!", AdminRole::Viewer);
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/users/viewer15/change_pwd"))
        .bearer_auth(&viewer_token)
        .json(&json!({
            "old_pwd": "WrongPass1!",
            "new_pwd": "NewSecret1!"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "ERROR_PWD_NOT_MATCH");
}

#[tokio::test]
async fn tenant_admin_lists_only_same_tenant_users() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a16",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_a16",
        "UserSecret1!",
        AdminRole::TenantViewer("tenantA".to_string()),
    );
    create_user_and_token(
        &state,
        "user_b16",
        "UserSecret1!",
        AdminRole::TenantViewer("tenantB".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .get(format!("{base}/api/v5/users"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::OK);
    let users: Vec<serde_json::Value> = res.json().await.expect("json");
    assert!(users.iter().all(|u| {
        let role = u["role"].as_str().unwrap_or("");
        role.starts_with("ns:tenantA::")
    }));
    assert!(users.iter().any(|u| u["username"] == "admin_a16"));
    assert!(users.iter().any(|u| u["username"] == "user_a16"));
    assert!(!users.iter().any(|u| u["username"] == "user_b16"));
}

#[tokio::test]
async fn tenant_admin_lists_only_same_tenant_api_keys() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a17",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_a = NewApiKey::new("key-a17");
    key_a.namespace = Some("tenantA".to_string());
    state.api_keys.create(key_a).expect("create key a");
    let mut key_b = NewApiKey::new("key-b17");
    key_b.namespace = Some("tenantB".to_string());
    state.api_keys.create(key_b).expect("create key b");

    let client = reqwest::Client::new();
    let res = client
        .get(format!("{base}/api/v5/api_key"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::OK);
    let keys: Vec<serde_json::Value> = res.json().await.expect("json");
    assert!(keys.iter().all(|k| k["namespace"] == "tenantA"));
    assert!(keys.iter().any(|k| k["name"] == "key-a17"));
    assert!(!keys.iter().any(|k| k["name"] == "key-b17"));
}

#[tokio::test]
async fn tenant_admin_creates_same_tenant_api_key_returns_200() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a18",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/api_key"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "name": "key-create-18",
            "namespace": "tenantA",
            "role": "ns:tenantA::administrator"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["namespace"], "tenantA");
    assert_eq!(body["role"], "ns:tenantA::administrator");
}

#[tokio::test]
async fn tenant_admin_create_conflicting_namespace_and_role_returns_400() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a19",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/api_key"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "name": "key-create-19",
            "namespace": "tenantA",
            "role": "ns:tenantB::administrator"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");
}

#[tokio::test]
async fn tenant_admin_create_global_api_key_returns_403() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a20",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/api_key"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "name": "key-create-20",
            "namespace": "",
            "role": "administrator"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "FORBIDDEN");
}

#[tokio::test]
async fn tenant_admin_create_other_tenant_api_key_returns_403() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a21",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let client = reqwest::Client::new();
    let res = client
        .post(format!("{base}/api/v5/api_key"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "name": "key-create-21",
            "namespace": "tenantB",
            "role": "ns:tenantB::administrator"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "FORBIDDEN");
}

#[tokio::test]
async fn tenant_admin_reads_same_tenant_api_key_returns_200() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a22",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_a = NewApiKey::new("key-read-22");
    key_a.namespace = Some("tenantA".to_string());
    state.api_keys.create(key_a).expect("create key");
    let client = reqwest::Client::new();
    let res = client
        .get(format!("{base}/api/v5/api_key/key-read-22"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn tenant_admin_reads_other_tenant_api_key_returns_404() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a23",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_b = NewApiKey::new("key-read-23");
    key_b.namespace = Some("tenantB".to_string());
    state.api_keys.create(key_b).expect("create key");
    let client = reqwest::Client::new();
    let res = client
        .get(format!("{base}/api/v5/api_key/key-read-23"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");
}

#[tokio::test]
async fn tenant_admin_updates_same_tenant_api_key_returns_200() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a24",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_a = NewApiKey::new("key-upd-24");
    key_a.namespace = Some("tenantA".to_string());
    state.api_keys.create(key_a).expect("create key");
    let client = reqwest::Client::new();
    let res = client
        .put(format!("{base}/api/v5/api_key/key-upd-24"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "description": "updated key"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn tenant_admin_updates_other_tenant_api_key_returns_404() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a25",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_b = NewApiKey::new("key-upd-25");
    key_b.namespace = Some("tenantB".to_string());
    state.api_keys.create(key_b).expect("create key");
    let client = reqwest::Client::new();
    let res = client
        .put(format!("{base}/api/v5/api_key/key-upd-25"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "description": "updated key"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");
}

#[tokio::test]
async fn tenant_admin_update_conflicting_namespace_and_role_returns_400() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a26",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_a = NewApiKey::new("key-upd-26");
    key_a.namespace = Some("tenantA".to_string());
    state.api_keys.create(key_a).expect("create key");
    let client = reqwest::Client::new();
    let res = client
        .put(format!("{base}/api/v5/api_key/key-upd-26"))
        .bearer_auth(&admin_a_token)
        .json(&json!({
            "namespace": "tenantA",
            "role": "ns:tenantB::administrator"
        }))
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");
}

#[tokio::test]
async fn tenant_admin_deletes_same_tenant_api_key_returns_204() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a27",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_a = NewApiKey::new("key-del-27");
    key_a.namespace = Some("tenantA".to_string());
    state.api_keys.create(key_a).expect("create key");
    let client = reqwest::Client::new();
    let res = client
        .delete(format!("{base}/api/v5/api_key/key-del-27"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn tenant_admin_deletes_other_tenant_api_key_returns_404() {
    let (base, state) = start_server().await;
    let admin_a_token = create_user_and_token(
        &state,
        "admin_a28",
        "AdminSecret1!",
        AdminRole::TenantAdministrator("tenantA".to_string()),
    );
    let mut key_b = NewApiKey::new("key-del-28");
    key_b.namespace = Some("tenantB".to_string());
    state.api_keys.create(key_b).expect("create key");
    let client = reqwest::Client::new();
    let res = client
        .delete(format!("{base}/api/v5/api_key/key-del-28"))
        .bearer_auth(&admin_a_token)
        .send()
        .await
        .expect("send");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");
}
