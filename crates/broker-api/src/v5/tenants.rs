//! Per-tenant connection and publish-rate quota management endpoint.

use axum::{
    body::Bytes,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use broker_session::tenant_limits::{TenantQuota, TenantQuotaError, MAX_TENANT_QUOTA_ENTRIES};
use serde::{Deserialize, Serialize};

use crate::api_auth::FullAdministrator;
use crate::errors::ApiError;
use crate::ApiState;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PutTenantLimitsRequest {
    max_connections: u64,
    max_msg_rate: u64,
}

#[derive(Debug, Serialize)]
struct PutTenantLimitsResponse {
    namespace: String,
    max_connections: u64,
    max_msg_rate: u64,
}

fn namespace_exists(state: &ApiState, namespace: &str) -> bool {
    state.namespaces.contains(namespace)
        || state.auth.user_count_in_tenant(namespace) > 0
        || state.auth.rule_count_in_tenant(namespace) > 0
}

/// `PUT /api/v1/tenants/:namespace/limits`: set per-tenant connection and publish quotas.
///
/// Requires full global administrator credentials; returns `403` for non-admin
/// or tenant-scoped keys, `404` for unknown namespaces without allocating state,
/// `400` for invalid JSON or out-of-range limits, and `200` on success.
pub async fn put_tenant_limits(
    State(state): State<ApiState>,
    full_admin: Option<Extension<FullAdministrator>>,
    Path(namespace): Path<String>,
    body: Bytes,
) -> Response {
    if !full_admin.is_some_and(|Extension(flag)| flag.0) {
        return ApiError::Forbidden("global administrator role required".to_string())
            .into_response();
    }
    if !namespace_exists(&state, &namespace) {
        return ApiError::NotFound(format!("tenant namespace '{namespace}' not found"))
            .into_response();
    }
    let req: PutTenantLimitsRequest = match serde_json::from_slice(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            return ApiError::BadRequest(format!("invalid tenant limits payload: {err}"))
                .into_response();
        }
    };
    let quota = TenantQuota {
        max_connections: req.max_connections,
        max_msg_rate: req.max_msg_rate,
    };
    match state.tenant_quotas.set_quota(&namespace, quota) {
        Ok(()) => (
            StatusCode::OK,
            Json(PutTenantLimitsResponse {
                namespace,
                max_connections: quota.max_connections,
                max_msg_rate: quota.max_msg_rate,
            }),
        )
            .into_response(),
        Err(TenantQuotaError::InvalidBounds(msg)) => ApiError::BadRequest(msg).into_response(),
        Err(TenantQuotaError::TableFull) => {
            // TODO(parity): spec does not specify HTTP status for 4096-entry quota table full; failing closed with 400 Bad Request.
            ApiError::BadRequest(format!(
                "tenant quota table reached {MAX_TENANT_QUOTA_ENTRIES} entries"
            ))
            .into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin_users::AdminRole;
    use crate::v5::api_keys::{KeyRole, NewApiKey};
    use axum::{body::Body, http::Request};
    use broker_rules::{BackpressurePolicy, RuleEngine};
    use std::sync::Arc;
    use tower::ServiceExt;

    fn standalone_state() -> ApiState {
        let state = ApiState::standalone(Arc::new(RuleEngine::new(
            16,
            BackpressurePolicy::DropOldest,
        )));
        state
            .auth
            .set_policy(broker_auth::PasswordHashPolicy::for_tests());
        state
            .admin_users
            .create("op-admin", "Adm1n-test-pass!", AdminRole::Administrator, "")
            .expect("admin creates");
        state
            .admin_users
            .create("viewer", "V13wer-test-pass!", AdminRole::Viewer, "")
            .expect("viewer creates");
        state
            .admin_users
            .create(
                "t-admin",
                "Tadm1n-test-pass!",
                AdminRole::TenantAdministrator("acme".to_string()),
                "",
            )
            .expect("tenant admin creates");
        state
    }

    async fn send_put(
        state: ApiState,
        uri: &str,
        bearer: &str,
        body: &str,
    ) -> (StatusCode, serde_json::Value) {
        let app = crate::router(state);
        let req = Request::builder()
            .method("PUT")
            .uri(uri)
            .header("authorization", format!("Bearer {bearer}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .expect("request builds");
        let resp = app.oneshot(req).await.expect("router responds");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 64)
            .await
            .expect("body reads");
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    #[tokio::test]
    async fn put_tenant_limits_rejects_non_admin_and_tenant_scoped_keys() {
        let state = standalone_state();
        state.namespaces.create("acme").expect("namespace creates");

        let viewer_tok = state.tokens.issue("viewer", AdminRole::Viewer);
        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &viewer_tok,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let tenant_admin_tok = state.tokens.issue(
            "t-admin",
            AdminRole::TenantAdministrator("acme".to_string()),
        );
        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &tenant_admin_tok,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let mut new_key = NewApiKey::new("acme-key");
        new_key.role = KeyRole::Administrator;
        new_key.namespace = Some("acme".to_string());
        let (_rec, tenant_key) = state.api_keys.create(new_key).expect("tenant key creates");
        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &tenant_key,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(state.tenant_quotas.is_empty());
    }

    #[tokio::test]
    async fn put_tenant_limits_returns_404_for_unknown_namespace_without_allocating() {
        let state = standalone_state();
        let admin_tok = state.tokens.issue("op-admin", AdminRole::Administrator);
        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/does-not-exist/limits",
            &admin_tok,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(state.tenant_quotas.is_empty());
    }

    #[tokio::test]
    async fn put_tenant_limits_validates_bounds_and_stores_for_known_namespace() {
        let state = standalone_state();
        state.namespaces.create("acme").expect("namespace creates");
        let admin_tok = state.tokens.issue("op-admin", AdminRole::Administrator);

        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": -1, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": 1000001, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": 10, "max_msg_rate": 10000001}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": 15, "max_msg_rate": 50}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["namespace"], "acme");
        assert_eq!(body["max_connections"], 15);
        assert_eq!(body["max_msg_rate"], 50);
        assert_eq!(
            state.tenant_quotas.get_quota("acme"),
            Some(TenantQuota {
                max_connections: 15,
                max_msg_rate: 50,
            })
        );
    }
}
