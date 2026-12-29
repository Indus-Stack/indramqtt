//! End-to-end HTTP-router authorization tests for tenant-management permissions.
//! Every request passes through `broker_api::router(state)` and its auth middleware.

use std::sync::Arc;

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};

const TEST_PASS: &str = "Secret-Pass-1!";

async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    let _ = state.namespaces.create("acme");
    let _ = state.namespaces.create("other");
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

fn full_admin_token(state: &ApiState, username: &str) -> String {
    state
        .admin_users
        .create(username, TEST_PASS, AdminRole::Administrator, "full admin")
        .expect("create full administrator");
    state.tokens.issue(username, AdminRole::Administrator)
}

async fn send(
    base: &str,
    token: &str,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let client = reqwest::Client::new();
    let mut req = client
        .request(method, format!("{base}{path}"))
        .bearer_auth(token);
    if let Some(body) = body {
        req = req.json(&body);
    }
    let resp = req.send().await.expect("send request");
    let status = resp.status();
    let text = resp.text().await.expect("read body");
    let parsed = if text.trim().is_empty() {
        Value::Null
    } else {
        serde_json::from_str(&text).unwrap_or(Value::String(text))
    };
    (status, parsed)
}

async fn create_user_and_login(
    base: &str,
    admin_tok: &str,
    username: &str,
    role: &str,
    scopes: Option<&[&str]>,
) -> (String, Value) {
    let mut payload = json!({
        "username": username,
        "password": TEST_PASS,
        "role": role,
    });
    if let Some(list) = scopes {
        payload["scopes"] = json!(list);
    }
    let (status, created) = send(
        base,
        admin_tok,
        Method::POST,
        "/api/v1/users",
        Some(payload),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create user {username}: {created}");

    let client = reqwest::Client::new();
    let login_resp = client
        .post(format!("{base}/api/v1/login"))
        .json(&json!({ "username": username, "password": TEST_PASS }))
        .send()
        .await
        .expect("login request");
    assert_eq!(login_resp.status(), StatusCode::OK, "login {username}");
    let login_body: Value = login_resp.json().await.expect("login json");
    let token = login_body["token"]
        .as_str()
        .expect("login token string")
        .to_string();
    (token, created)
}

async fn create_api_key(
    base: &str,
    admin_tok: &str,
    name: &str,
    role: &str,
    scopes: Option<&[&str]>,
) -> String {
    let mut payload = json!({
        "name": name,
        "role": role,
    });
    if let Some(list) = scopes {
        payload["scopes"] = json!(list);
    }
    let (status, body) = send(
        base,
        admin_tok,
        Method::POST,
        "/api/v1/api_key",
        Some(payload),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create api key {name}: {body}");
    body["api_secret"]
        .as_str()
        .expect("api_secret string")
        .to_string()
}

async fn assert_tenant_manager_routes(base: &str, token: &str, label: &str, expected: StatusCode) {
    let cases = [
        (Method::GET, "/api/v1/tenants/acme/limits", None),
        (
            Method::PUT,
            "/api/v1/tenants/acme/limits",
            Some(json!({ "max_connections": 100, "max_msg_rate": 50 })),
        ),
        (Method::GET, "/api/v1/mt/ns/acme/client_count", None),
        (Method::GET, "/api/v1/mt/ns/acme/config", None),
        (Method::GET, "/api/v1/mt/ns_list", None),
    ];
    for (method, path, body) in cases {
        let (status, resp) = send(base, token, method.clone(), path, body).await;
        assert_eq!(
            status, expected,
            "{label}: expected {expected} on {method} {path}, got {status} ({resp})"
        );
    }
}

#[tokio::test]
async fn tenant_manager_permissions_matrix_via_http_router() {
    let (base, state) = start_server().await;
    let full_admin = full_admin_token(&state, "full-admin");

    // Case 1: Administrator user created via POST /api/v1/users with scopes omitted
    // gets explicit default scopes including "system" -> 200 on all 5 routes.
    let (default_scoped_admin, created) = create_user_and_login(
        &base,
        &full_admin,
        "admin-default-scopes",
        "administrator",
        None,
    )
    .await;
    let created_scopes = created["scopes"]
        .as_array()
        .expect("default scopes array on created user");
    assert!(
        created_scopes.iter().any(|s| s.as_str() == Some("system")),
        "omitted scopes must default to explicit list including system: {created}"
    );
    assert_tenant_manager_routes(
        &base,
        &default_scoped_admin,
        "case1-admin-default-scopes",
        StatusCode::OK,
    )
    .await;

    // Case 2: Scoped administrator user without "system" -> 403 on all 5 routes.
    let (admin_no_system, _) = create_user_and_login(
        &base,
        &full_admin,
        "admin-no-system",
        "administrator",
        Some(&["monitoring"]),
    )
    .await;
    assert_tenant_manager_routes(
        &base,
        &admin_no_system,
        "case2-admin-no-system",
        StatusCode::FORBIDDEN,
    )
    .await;

    // Case 3: Viewer user -> 403 on all 5 routes.
    let (viewer_user, _) =
        create_user_and_login(&base, &full_admin, "viewer-user", "viewer", None).await;
    assert_tenant_manager_routes(
        &base,
        &viewer_user,
        "case3-viewer-user",
        StatusCode::FORBIDDEN,
    )
    .await;

    // Case 4: Namespace-scoped API key (TenantAdministrator for "acme").
    // Global tenant-management endpoints and other namespaces return 403.
    // Own-namespace GET on /api/v1/mt/ns/acme/{client_count,config} is permitted
    // by the tenant-boundary allowlist.
    let tenant_key = create_api_key(
        &base,
        &full_admin,
        "tenant-admin-key",
        "ns:acme::administrator",
        None,
    )
    .await;
    for (method, path, body) in [
        (Method::GET, "/api/v1/tenants/acme/limits", None),
        (
            Method::PUT,
            "/api/v1/tenants/acme/limits",
            Some(json!({ "max_connections": 50, "max_msg_rate": 25 })),
        ),
        (Method::GET, "/api/v1/mt/ns_list", None),
        (Method::GET, "/api/v1/mt/ns/other/client_count", None),
        (Method::GET, "/api/v1/mt/ns/other/config", None),
    ] {
        let (status, resp) = send(&base, &tenant_key, method.clone(), path, body).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "case4-tenant-key: expected 403 on {method} {path}, got {status} ({resp})"
        );
    }
    for own_path in [
        "/api/v1/mt/ns/acme/client_count",
        "/api/v1/mt/ns/acme/config",
    ] {
        let (status, resp) = send(&base, &tenant_key, Method::GET, own_path, None).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "case4-tenant-key own namespace: expected 200 on GET {own_path}, got {status} ({resp})"
        );
    }

    // Case 5: Viewer API key carrying "system" scope -> 403 on all 5 routes.
    let viewer_sys_key = create_api_key(
        &base,
        &full_admin,
        "viewer-system-key",
        "viewer",
        Some(&["system"]),
    )
    .await;
    assert_tenant_manager_routes(
        &base,
        &viewer_sys_key,
        "case5-viewer-system-key",
        StatusCode::FORBIDDEN,
    )
    .await;

    // Case 6: Publisher API key carrying "system" scope -> 403 on all 5 routes.
    let publisher_sys_key = create_api_key(
        &base,
        &full_admin,
        "publisher-system-key",
        "publisher",
        Some(&["system"]),
    )
    .await;
    assert_tenant_manager_routes(
        &base,
        &publisher_sys_key,
        "case6-publisher-system-key",
        StatusCode::FORBIDDEN,
    )
    .await;

    // Case 7: Administrator API key with "system" -> 200; without "system" -> 403.
    let admin_sys_key = create_api_key(
        &base,
        &full_admin,
        "admin-system-key",
        "administrator",
        Some(&["system"]),
    )
    .await;
    assert_tenant_manager_routes(
        &base,
        &admin_sys_key,
        "case7-admin-system-key",
        StatusCode::OK,
    )
    .await;

    let admin_no_sys_key = create_api_key(
        &base,
        &full_admin,
        "admin-no-system-key",
        "administrator",
        Some(&["monitoring"]),
    )
    .await;
    assert_tenant_manager_routes(
        &base,
        &admin_no_sys_key,
        "case7-admin-no-system-key",
        StatusCode::FORBIDDEN,
    )
    .await;

    // Case 8: Full administrator (no explicit scope list) -> 200 on all 5 routes.
    assert_tenant_manager_routes(&base, &full_admin, "case8-full-admin", StatusCode::OK).await;
}

#[tokio::test]
async fn raw_secrets_and_admin_rights_change_require_full_administrator() {
    const SECRET: &str = "known-bf1-history-secret-9c4a";

    let (base, state) = start_server().await;
    let full_admin = full_admin_token(&state, "full-admin");
    let (scoped_admin, _) = create_user_and_login(
        &base,
        &full_admin,
        "api-scoped-admin",
        "administrator",
        None,
    )
    .await;

    // Seed a config history snapshot containing a connector secret.
    let (status, conn_body) = send(
        &base,
        &full_admin,
        Method::POST,
        "/api/v1/connectors",
        Some(json!({
            "type": "mqtt",
            "name": "bf1-hist-secret",
            "server": "1.2.3.4:1",
            "password": SECRET,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "seed connector: {conn_body}");

    let (status, history) = send(
        &base,
        &full_admin,
        Method::GET,
        "/api/v1/config/history",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "list history: {history}");
    let id = history["versions"][0]["id"]
        .as_u64()
        .expect("seeded history version id");
    let raw_path = format!("/api/v1/config/history/{id}?secrets=raw");

    // Raw secrets: full administrator -> 200 with secret; API-created scoped admin -> 403 without secret.
    let (status, raw_body) = send(&base, &full_admin, Method::GET, &raw_path, None).await;
    assert_eq!(status, StatusCode::OK, "full admin raw secrets: {raw_body}");
    assert!(
        raw_body.to_string().contains(SECRET),
        "raw snapshot must include the seeded secret for full administrator"
    );

    let (status, denied_body) = send(&base, &scoped_admin, Method::GET, &raw_path, None).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "scoped admin raw secrets: {denied_body}"
    );
    assert_eq!(denied_body["code"], json!("FORBIDDEN"));
    assert!(
        !denied_body.to_string().contains(SECRET),
        "403 response must not leak the secret"
    );

    // Admin-rights change via POST /api/v1/config/reload:
    // ApiState::standalone keeps admin users outside the config snapshot, so
    // push a valid administrator entry directly to trigger admin_user_rights_change.
    let mut candidate = raw_body["snapshot"].clone();
    let users = candidate["admin_users"]["users"]
        .as_array_mut()
        .expect("snapshot admin_users.users array");
    let added = users
        .first()
        .cloned()
        .map(|mut entry| {
            entry["username"] = json!("added-via-reload");
            entry["role"] = json!("administrator");
            entry
        })
        .unwrap_or_else(|| {
            json!({
                "username": "added-via-reload",
                "password_hash": "reload-test-hash-not-used-for-login",
                "role": "administrator",
            })
        });
    users.push(added);

    let reload_payload = json!({
        "snapshot": candidate,
        "actor": "bf1-test",
        "summary": "admin rights change check",
    });

    let (status, denied_reload) = send(
        &base,
        &scoped_admin,
        Method::POST,
        "/api/v1/config/reload",
        Some(reload_payload.clone()),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "scoped admin reload with admin-rights change: {denied_reload}"
    );

    let (status, allowed_reload) = send(
        &base,
        &full_admin,
        Method::POST,
        "/api/v1/config/reload",
        Some(reload_payload),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "full admin reload with admin-rights change: {allowed_reload}"
    );
}
