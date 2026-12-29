//! A tenant role must not act on other tenants or on global resources.
//! Each test goes through the real HTTP router with a real bearer token.

use std::sync::Arc;

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use reqwest::{Method, StatusCode};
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

fn token(state: &ApiState, username: &str, role: AdminRole) -> String {
    state
        .admin_users
        .create(username, "Secret-Pass-1!", role.clone(), "test user")
        .expect("create test user");
    state.tokens.issue(username, role)
}

async fn call(
    base: &str,
    token: &str,
    method: Method,
    path: &str,
    body: Option<serde_json::Value>,
) -> StatusCode {
    let client = reqwest::Client::new();
    let mut req = client
        .request(method, format!("{base}{path}"))
        .bearer_auth(token);
    if let Some(body) = body {
        req = req.json(&body);
    }
    req.send().await.expect("send").status()
}

#[tokio::test]
async fn tenant_admin_cannot_delete_another_tenant() {
    let (base, state) = start_server().await;
    let a = token(
        &state,
        "admin_a",
        AdminRole::TenantAdministrator("tenantA".into()),
    );
    let status = call(&base, &a, Method::DELETE, "/api/v1/mt/ns/tenantB", None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(
        state.namespaces.contains("tenantB"),
        "tenantB must survive the refused delete"
    );
}

#[tokio::test]
async fn tenant_admin_cannot_create_or_delete_its_own_namespace() {
    let (base, state) = start_server().await;
    let a = token(
        &state,
        "admin_a",
        AdminRole::TenantAdministrator("tenantA".into()),
    );
    assert_eq!(
        call(&base, &a, Method::DELETE, "/api/v1/mt/ns/tenantA", None).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&base, &a, Method::POST, "/api/v1/mt/ns/tenantC", None).await,
        StatusCode::FORBIDDEN
    );
    assert!(state.namespaces.contains("tenantA"));
    assert!(!state.namespaces.contains("tenantC"));
}

#[tokio::test]
async fn tenant_admin_cannot_use_organization_wide_namespace_routes() {
    let (base, state) = start_server().await;
    let a = token(
        &state,
        "admin_a",
        AdminRole::TenantAdministrator("tenantA".into()),
    );
    let cases = [
        (
            Method::DELETE,
            "/api/v1/mt/bulk_delete_ns",
            Some(json!(["tenantB"])),
        ),
        (
            Method::POST,
            "/api/v1/mt/bulk_export_ns_configs",
            Some(json!(["tenantB"])),
        ),
        (
            Method::POST,
            "/api/v1/mt/bulk_import_configs",
            Some(json!({})),
        ),
        (
            Method::POST,
            "/api/v1/mt/bulk_import_ns_configs",
            Some(json!({})),
        ),
        (Method::GET, "/api/v1/mt/ns_list", None),
        (Method::GET, "/api/v1/mt/ns_list_details", None),
        (Method::GET, "/api/v1/mt/managed_ns_list", None),
        (Method::GET, "/api/v1/mt/managed_ns_list_details", None),
    ];
    for (method, path, body) in cases {
        let status = call(&base, &a, method.clone(), path, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
    }
    assert!(state.namespaces.contains("tenantB"));
}

#[tokio::test]
async fn tenant_admin_reaches_only_its_own_namespace_routes() {
    let (base, state) = start_server().await;
    let a = token(
        &state,
        "admin_a",
        AdminRole::TenantAdministrator("tenantA".into()),
    );
    for sub in ["client_count", "client_list", "metrics", "config"] {
        let own = call(
            &base,
            &a,
            Method::GET,
            &format!("/api/v1/mt/ns/tenantA/{sub}"),
            None,
        )
        .await;
        assert_ne!(own, StatusCode::FORBIDDEN, "own {sub}");
        assert_ne!(own, StatusCode::UNAUTHORIZED, "own {sub}");
        let other = call(
            &base,
            &a,
            Method::GET,
            &format!("/api/v1/mt/ns/tenantB/{sub}"),
            None,
        )
        .await;
        assert_eq!(other, StatusCode::FORBIDDEN, "other {sub}");
    }
    assert_eq!(
        call(
            &base,
            &a,
            Method::POST,
            "/api/v1/mt/ns/tenantB/kick_all_clients",
            None
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_ne!(
        call(
            &base,
            &a,
            Method::POST,
            "/api/v1/mt/ns/tenantA/kick_all_clients",
            None
        )
        .await,
        StatusCode::FORBIDDEN
    );
    // The namespace configuration holds the tenant's quotas.
    assert_eq!(
        call(
            &base,
            &a,
            Method::PUT,
            "/api/v1/mt/ns/tenantA/config",
            Some(json!({}))
        )
        .await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn tenant_roles_cannot_read_or_mutate_global_management_state() {
    let (base, state) = start_server().await;
    let admin = token(
        &state,
        "admin_a",
        AdminRole::TenantAdministrator("tenantA".into()),
    );
    let viewer = token(
        &state,
        "viewer_a",
        AdminRole::TenantViewer("tenantA".into()),
    );
    for (method, path) in [
        (Method::GET, "/api/v1/clients"),
        (Method::GET, "/api/v1/clients_v2"),
        (Method::DELETE, "/api/v1/clients/tenantB-client"),
        (Method::DELETE, "/api/v1/gateways/coap/authentication"),
        (Method::GET, "/api/v1/data/files"),
        (Method::GET, "/api/v1/listeners"),
        (Method::PUT, "/api/v1/listeners/tcp:default"),
        (Method::GET, "/api/v1/configs"),
        (Method::DELETE, "/api/v1/users/global/mfa"),
    ] {
        for bearer in [&admin, &viewer] {
            let status = call(&base, bearer, method.clone(), path, None).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
        }
    }
    // Tenant-scoped rule metrics return 404 for global/other-tenant IDs to avoid enumeration.
    for bearer in [&admin, &viewer] {
        let status = call(
            &base,
            bearer,
            Method::GET,
            "/api/v1/rules/global-rule/metrics",
            None,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "GET /api/v1/rules/global-rule/metrics"
        );
    }
    // Tenant-scoped action mutations return 404 for tenant admins on global IDs
    // (anti-enumeration) and 403 for read-only tenant viewers.
    for (method, path) in [
        (Method::PUT, "/api/v1/actions/global-action/enable/false"),
        (Method::POST, "/api/v1/actions/global-action/start"),
    ] {
        assert_eq!(
            call(&base, &admin, method.clone(), path, None).await,
            StatusCode::NOT_FOUND,
            "admin {method} {path}"
        );
        assert_eq!(
            call(&base, &viewer, method.clone(), path, None).await,
            StatusCode::FORBIDDEN,
            "viewer {method} {path}"
        );
    }
    assert_ne!(
        call(&base, &admin, Method::GET, "/api/v1/rules", None).await,
        StatusCode::FORBIDDEN
    );
    assert_ne!(
        call(
            &base,
            &admin,
            Method::GET,
            "/api/v1/mt/ns/tenantA/client_list",
            None
        )
        .await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn global_admin_still_manages_namespaces() {
    let (base, state) = start_server().await;
    let g = token(&state, "global", AdminRole::Administrator);
    assert_eq!(
        call(&base, &g, Method::DELETE, "/api/v1/mt/ns/tenantB", None).await,
        StatusCode::NO_CONTENT
    );
    assert!(!state.namespaces.contains("tenantB"));
}

#[tokio::test]
async fn tenant_admin_cannot_manage_schema_validation_or_registry() {
    let (base, state) = start_server().await;
    let a = token(
        &state,
        "admin_a",
        AdminRole::TenantAdministrator("tenantA".into()),
    );
    let validation = json!({
        "name": "steal", "topics": ["#"], "strategy": "any_pass",
        "failure_action": "drop", "log_failure": {"level": "info"},
        "checks": [{"type": "external_http", "url": "http://127.0.0.1:9/x"}]
    });
    let cases = [
        (Method::GET, "/api/v1/schema_validations", None),
        (
            Method::POST,
            "/api/v1/schema_validations",
            Some(validation.clone()),
        ),
        (Method::PUT, "/api/v1/schema_validations", Some(validation)),
        (
            Method::DELETE,
            "/api/v1/schema_validations/validation/steal",
            None,
        ),
        (Method::GET, "/api/v1/schema_registry", None),
        (
            Method::POST,
            "/api/v1/schema_registry",
            Some(json!({"name": "s", "type": "json", "source": "{}"})),
        ),
        (
            Method::POST,
            "/api/v1/schema_registry_protobuf/bundle",
            None,
        ),
    ];
    for (method, path, body) in cases {
        let status = call(&base, &a, method.clone(), path, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
    }
}

#[tokio::test]
async fn global_admin_still_reads_schema_validations() {
    let (base, state) = start_server().await;
    let g = token(&state, "global", AdminRole::Administrator);
    assert_eq!(
        call(&base, &g, Method::GET, "/api/v1/schema_validations", None).await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn tenant_action_responses_hide_global_rule_ids() {
    let (base, state) = start_server().await;
    let tenant = token(
        &state,
        "admin_a",
        AdminRole::TenantAdministrator("tenantA".into()),
    );
    let global = token(&state, "global", AdminRole::Administrator);
    let http = reqwest::Client::new();

    let response = http
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&tenant)
        .json(&json!({"name": "tenant-action", "type": "console"}))
        .send()
        .await
        .expect("create tenant action");
    assert_eq!(response.status(), StatusCode::CREATED);

    // A global administrator can reference a tenant action from a global
    // rule. That dependency must prevent deletion without exposing its ID.
    let response = http
        .post(format!("{base}/api/v1/rules"))
        .bearer_auth(&global)
        .json(&json!({
            "name": "private-global-rule",
            "sql": "SELECT * FROM \"test/tenant\"",
            "actions": ["tenant-action"]
        }))
        .send()
        .await
        .expect("create global rule");
    assert_eq!(response.status(), StatusCode::CREATED);

    let response = http
        .get(format!("{base}/api/v1/actions_summary"))
        .bearer_auth(&tenant)
        .send()
        .await
        .expect("read tenant summary");
    assert_eq!(response.status(), StatusCode::OK);
    let summary: serde_json::Value = response.json().await.expect("summary JSON");
    let row = summary
        .as_array()
        .expect("summary list")
        .iter()
        .find(|row| row["name"] == "tenant-action")
        .expect("tenant action row");
    assert_eq!(row["rules"], json!([]));

    let response = http
        .delete(format!("{base}/api/v1/actions/tenant-action"))
        .bearer_auth(&tenant)
        .send()
        .await
        .expect("refused action delete");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let refusal: serde_json::Value = response.json().await.expect("refusal JSON");
    assert_eq!(refusal["rules"], json!([]));
    assert!(!refusal.to_string().contains("private-global-rule"));
}
