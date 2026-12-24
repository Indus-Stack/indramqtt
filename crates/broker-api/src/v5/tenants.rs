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
    #[serde(default)]
    max_connections: Option<u64>,
    #[serde(default)]
    max_msg_rate: Option<u64>,
    #[serde(default)]
    version: Option<u64>,
}

#[derive(Debug, Serialize)]
struct PutTenantLimitsResponse {
    namespace: String,
    max_connections: Option<u64>,
    max_msg_rate: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<u64>,
}

fn quota_to_json(quota: TenantQuota, version: Option<u64>) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert(
        "max_connections".to_string(),
        serde_json::json!(quota.max_connections),
    );
    obj.insert(
        "max_msg_rate".to_string(),
        serde_json::json!(quota.max_msg_rate),
    );
    if let Some(v) = version {
        obj.insert("version".to_string(), serde_json::json!(v));
    }
    serde_json::Value::Object(obj)
}

/// Persist one tenant's runtime quota inside its namespace config (or the
/// dedicated `default_quota` field for the default tenant) so `state.toml`
/// retains quotas across broker restarts.
pub fn persist_tenant_quota(
    state: &ApiState,
    namespace: &str,
    quota: TenantQuota,
    version: Option<u64>,
) -> Result<(), String> {
    let quota_json = quota_to_json(quota, version);
    if namespace == broker_session::tenant::DEFAULT_TENANT_ID {
        return state.namespaces.set_default_quota(Some(quota_json));
    }
    let mut cfg = state
        .namespaces
        .get(namespace)
        .map(|ns| ns.config)
        .unwrap_or_else(|| serde_json::json!({}));
    if !cfg.is_object() {
        cfg = serde_json::json!({});
    }
    if let Some(map) = cfg.as_object_mut() {
        map.insert("quota".to_string(), quota_json);
    }
    state.namespaces.upsert_config(namespace, cfg)
}

/// Restore persisted tenant runtime quotas for the default tenant and all
/// managed namespace configs on boot.
pub fn restore_tenant_quotas_from_namespaces(
    namespaces: &crate::v5::mt::NamespaceStore,
    tenant_quotas: &broker_session::tenant_limits::TenantQuotaStore,
) {
    if let Some(qmap) = namespaces
        .get_default_quota()
        .as_ref()
        .and_then(|v| v.as_object())
    {
        if let Ok((quota, version)) = crate::v5::mt::parse_quota_object(qmap) {
            if let Err(err) = tenant_quotas.set_quota_versioned(
                broker_session::tenant::DEFAULT_TENANT_ID,
                quota,
                version,
            ) {
                tracing::warn!(tenant = "default", error = ?err, "failed to restore persisted default tenant quota");
            }
        }
    }
    for ns_name in namespaces.managed_sorted() {
        let Some(ns) = namespaces.get(&ns_name) else {
            continue;
        };
        let Some(quota_val) = ns.config.get("quota").and_then(|v| v.as_object()) else {
            continue;
        };
        let Ok((quota, version)) = crate::v5::mt::parse_quota_object(quota_val) else {
            continue;
        };
        if let Err(err) = tenant_quotas.set_quota_versioned(&ns_name, quota, version) {
            tracing::warn!(tenant = %ns_name, error = ?err, "failed to restore persisted tenant quota");
        }
    }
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
/// `400` for invalid JSON or out-of-range limits, `409` for stale versions, and
/// `200` on success.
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
    let _quota_tx = state
        .quota_tx_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let prior = state.tenant_quotas.get_entry_snapshot(&namespace);
    let effective_version = req.version.or_else(|| prior.and_then(|(_, v)| v));
    match state
        .tenant_quotas
        .set_quota_versioned(&namespace, quota, req.version)
    {
        Ok(()) => {
            if let Err(err) = persist_tenant_quota(&state, &namespace, quota, effective_version) {
                state.tenant_quotas.restore_entry(&namespace, prior);
                tracing::error!(tenant = %namespace, error = %err, "failed to persist tenant quota");
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({ "error": format!("failed to persist tenant quota: {err}") })),
                )
                    .into_response();
            }
            (
                StatusCode::OK,
                Json(PutTenantLimitsResponse {
                    namespace,
                    max_connections: quota.max_connections,
                    max_msg_rate: quota.max_msg_rate,
                    version: effective_version,
                }),
            )
                .into_response()
        }
        Err(TenantQuotaError::StaleVersion { current, provided }) => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": format!("stale quota version {provided}; current version is {current}"),
                "current_version": current,
                "provided_version": provided,
            })),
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
                max_connections: Some(15),
                max_msg_rate: Some(50),
            })
        );
    }
}
