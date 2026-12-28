#![allow(dead_code)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_rules::{BackpressurePolicy, RuleEngine};
use serde_json::Value;
use tower::ServiceExt;

/// Shared two-tenant in-process harness dispatching through `broker_api::router`.
pub struct Ma1Harness {
    pub state: ApiState,
    pub tenant_a_token: String,
    pub tenant_b_token: String,
    pub admin_token: String,
}

impl Default for Ma1Harness {
    fn default() -> Self {
        Self::new()
    }
}

impl Ma1Harness {
    /// Build a standalone API state with namespaces `a` and `b` and bearer
    /// credentials for `ns:a::administrator`, `ns:b::administrator`, and
    /// `AdminRole::Administrator`.
    pub fn new() -> Self {
        let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
        let state = ApiState::standalone(engine);
        let _ = state.namespaces.create("a");
        let _ = state.namespaces.create("b");
        let tenant_a_token = create_user_and_token(
            &state,
            "ma1_admin_a",
            "TenantAPass1!",
            AdminRole::TenantAdministrator("a".to_string()),
        );
        let tenant_b_token = create_user_and_token(
            &state,
            "ma1_admin_b",
            "TenantBPass1!",
            AdminRole::TenantAdministrator("b".to_string()),
        );
        let admin_token = create_user_and_token(
            &state,
            "ma1_global_admin",
            "GlobalPass1!",
            AdminRole::Administrator,
        );
        Self {
            state,
            tenant_a_token,
            tenant_b_token,
            admin_token,
        }
    }

    pub async fn request(
        &self,
        method: Method,
        uri: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(bearer) = token {
            builder = builder.header("authorization", format!("Bearer {bearer}"));
        }
        let req_body = match body {
            Some(payload) => {
                builder = builder.header("content-type", "application/json");
                Body::from(payload.to_string())
            }
            None => Body::empty(),
        };
        let req = builder.body(req_body).expect("build request");
        let resp = broker_api::router(self.state.clone())
            .oneshot(req)
            .await
            .expect("router response");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .expect("read response body");
        let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, json)
    }

    pub async fn get(&self, uri: &str, token: &str) -> (StatusCode, Value) {
        self.request(Method::GET, uri, Some(token), None).await
    }

    pub async fn post(&self, uri: &str, token: &str, body: Value) -> (StatusCode, Value) {
        self.request(Method::POST, uri, Some(token), Some(body))
            .await
    }

    pub async fn put(&self, uri: &str, token: &str, body: Value) -> (StatusCode, Value) {
        self.request(Method::PUT, uri, Some(token), Some(body))
            .await
    }

    pub async fn delete(&self, uri: &str, token: &str) -> (StatusCode, Value) {
        self.request(Method::DELETE, uri, Some(token), None).await
    }
}

fn create_user_and_token(
    state: &ApiState,
    username: &str,
    password: &str,
    role: AdminRole,
) -> String {
    state
        .admin_users
        .create(username, password, role.clone(), "ma1 test user")
        .expect("create test user");
    state.tokens.issue(username, role)
}

#[tokio::test]
async fn matching_query_tenant_and_ns_pass_for_tenant_caller() {
    let harness = Ma1Harness::new();
    for uri in [
        "/api/v1/rules?tenant=a",
        "/api/v1/rules?ns=a",
        "/api/v1/rules?tenant=a&ns=a",
    ] {
        let (status, _body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {uri}");
    }
}

#[tokio::test]
async fn mismatched_repeated_or_malformed_query_tenant_returns_403() {
    let harness = Ma1Harness::new();
    for uri in [
        "/api/v1/rules?tenant=b",
        "/api/v1/rules?ns=b",
        "/api/v1/rules?tenant=a&tenant=b",
        "/api/v1/rules?ns=a&ns=b",
        "/api/v1/rules?tenant=a&ns=b",
        "/api/v1/rules?tenant=%zz",
        "/api/v1/rules?ns=%zz",
        "/api/v1/rules?tenant=a+",
        "/api/v1/rules?%74enant=b",
    ] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for {uri}");
        assert_eq!(body["code"], "FORBIDDEN", "expected error code for {uri}");
        assert_eq!(
            body["message"], "insufficient permissions",
            "expected error message for {uri}"
        );
    }
}

#[tokio::test]
async fn global_admin_may_query_any_tenant() {
    let harness = Ma1Harness::new();
    for uri in ["/api/v1/rules?tenant=a", "/api/v1/rules?ns=b"] {
        let (status, _body) = harness.get(uri, &harness.admin_token).await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {uri}");
    }
}
