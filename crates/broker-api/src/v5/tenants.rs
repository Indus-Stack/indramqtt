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
///
/// Managed namespaces use an existing-entry update (`put_config`) rather than
/// `upsert_config` so a limits write can never recreate a deleted namespace.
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
    let Some(ns) = state.namespaces.get(namespace) else {
        return Err(format!("namespace {namespace:?} not found"));
    };
    let mut cfg = if ns.config.is_object() {
        ns.config
    } else {
        serde_json::json!({})
    };
    if let Some(map) = cfg.as_object_mut() {
        map.insert("quota".to_string(), quota_json);
    }
    state.namespaces.put_config(namespace, cfg)
}

/// Convert a [`TenantQuotaError`] into the standard HTTP response.
pub(crate) fn quota_error_response(err: TenantQuotaError) -> Response {
    match err {
        TenantQuotaError::StaleVersion { current, provided } => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": format!("stale quota version {provided}; current version is {current}"),
                "current_version": current,
                "provided_version": provided,
            })),
        )
            .into_response(),
        TenantQuotaError::InvalidBounds(msg) => ApiError::BadRequest(msg).into_response(),
        TenantQuotaError::TableFull => ApiError::BadRequest(format!(
            "tenant quota table reached {MAX_TENANT_QUOTA_ENTRIES} entries"
        ))
        .into_response(),
    }
}

/// Reconcile `tenant_quotas` to match the current `namespaces` store.
///
/// Caller must hold `state.quota_tx_lock`. Removes entries for deleted
/// namespaces or namespaces without a valid `quota` block, then restores all
/// remaining persisted quotas.
pub(crate) fn reconcile_tenant_quotas_from_namespaces_locked(
    namespaces: &crate::v5::mt::NamespaceStore,
    tenant_quotas: &broker_session::tenant_limits::TenantQuotaStore,
) {
    let current = tenant_quotas.snapshot();
    for tenant in current.into_keys() {
        let keep = if tenant == broker_session::tenant::DEFAULT_TENANT_ID {
            namespaces
                .get_default_quota()
                .as_ref()
                .and_then(|v| v.as_object())
                .and_then(|qmap| crate::v5::mt::parse_quota_object(qmap).ok())
                .is_some()
        } else {
            namespaces
                .get(&tenant)
                .and_then(|ns| {
                    ns.config
                        .get("quota")
                        .and_then(|v| v.as_object())
                        .and_then(|qmap| crate::v5::mt::parse_quota_object(qmap).ok())
                })
                .is_some()
        };
        if !keep {
            tenant_quotas.remove(&tenant);
        }
    }
    restore_tenant_quotas_from_namespaces(namespaces, tenant_quotas);
}

/// Apply one managed namespace config replacement and its optional `quota`
/// update inside `state.quota_tx_lock`, preserving any existing version fence
/// when `quota.version` is omitted and rolling back runtime quota state on
/// persistence failure.
pub(crate) fn apply_ns_config_tx(
    state: &ApiState,
    ns: &str,
    mut config: serde_json::Value,
) -> Result<serde_json::Value, Box<Response>> {
    let parsed_quota = match config.get("quota") {
        Some(serde_json::Value::Object(qmap)) => match crate::v5::mt::parse_quota_object(qmap) {
            Ok(parsed) => Some(parsed),
            Err(message) => return Err(Box::new(ApiError::BadRequest(message).into_response())),
        },
        _ => None,
    };
    let _quota_tx = state
        .quota_tx_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let prior_quota = state.tenant_quotas.get_entry_snapshot(ns);
    if let Some((quota, version)) = parsed_quota {
        // Preserve the existing policy version fence when a namespace-config
        // replacement omits `quota.version`, so restarts cannot drop it.
        let effective_version = version.or_else(|| prior_quota.and_then(|(_, v)| v));
        if version.is_none() {
            if let Some(prev_v) = effective_version {
                if let Some(qmap) = config
                    .get_mut("quota")
                    .and_then(serde_json::Value::as_object_mut)
                {
                    qmap.insert("version".to_string(), serde_json::json!(prev_v));
                }
            }
        }
        if let Err(err) = state
            .tenant_quotas
            .set_quota_versioned(ns, quota, effective_version)
        {
            return Err(Box::new(quota_error_response(err)));
        }
    }
    if let Err(message) = state.namespaces.put_config(ns, config.clone()) {
        state.tenant_quotas.restore_entry(ns, prior_quota);
        if message.contains("not found") {
            return Err(Box::new(
                (
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({
                        "code": "NOT_FOUND",
                        "message": format!("namespace {ns:?} not found"),
                    })),
                )
                    .into_response(),
            ));
        }
        return Err(Box::new(ApiError::BadRequest(message).into_response()));
    }
    if parsed_quota.is_none() {
        state.tenant_quotas.remove(ns);
    }
    Ok(config)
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
    if !namespace_exists(&state, &namespace) {
        return ApiError::NotFound(format!("tenant namespace '{namespace}' not found"))
            .into_response();
    }
    let prior = state.tenant_quotas.get_entry_snapshot(&namespace);
    let effective_version = req.version.or_else(|| prior.and_then(|(_, v)| v));
    match state
        .tenant_quotas
        .set_quota_versioned(&namespace, quota, req.version)
    {
        Ok(()) => {
            if state.namespaces.contains(&namespace) {
                if let Err(err) = persist_tenant_quota(&state, &namespace, quota, effective_version)
                {
                    state.tenant_quotas.restore_entry(&namespace, prior);
                    tracing::error!(tenant = %namespace, error = %err, "failed to persist tenant quota");
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(serde_json::json!({ "error": format!("failed to persist tenant quota: {err}") })),
                    )
                        .into_response();
                }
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
        Err(err) => quota_error_response(err),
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_delete_and_limits_put_never_recreates_namespace() {
        let state = standalone_state();
        state.namespaces.create("acme").expect("namespace creates");
        let admin_tok = state.tokens.issue("op-admin", AdminRole::Administrator);

        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": 5, "version": 1}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let barrier = Arc::new(tokio::sync::Barrier::new(5));
        let del_state = state.clone();
        let del_tok = admin_tok.clone();
        let del_barrier = Arc::clone(&barrier);
        let del_task = tokio::spawn(async move {
            del_barrier.wait().await;
            let app = crate::router(del_state);
            let req = Request::builder()
                .method("DELETE")
                .uri("/api/v1/mt/ns/acme")
                .header("authorization", format!("Bearer {del_tok}"))
                .body(Body::empty())
                .expect("delete request builds");
            app.oneshot(req).await.expect("delete responds").status()
        });

        let mut put_tasks = Vec::new();
        for idx in 0..4u64 {
            let put_state = state.clone();
            let put_tok = admin_tok.clone();
            let put_barrier = Arc::clone(&barrier);
            put_tasks.push(tokio::spawn(async move {
                put_barrier.wait().await;
                let (status, _) = send_put(
                    put_state,
                    "/api/v1/tenants/acme/limits",
                    &put_tok,
                    &format!(r#"{{"max_connections": 10, "version": {}}}"#, idx + 2),
                )
                .await;
                status
            }));
        }

        let del_status = del_task.await.expect("delete joins");
        assert_eq!(del_status, StatusCode::NO_CONTENT);
        for task in put_tasks {
            let status = task.await.expect("put joins");
            assert!(
                matches!(
                    status,
                    StatusCode::OK | StatusCode::NOT_FOUND | StatusCode::CONFLICT
                ),
                "unexpected concurrent put status: {status}"
            );
        }

        assert!(!state.namespaces.contains("acme"));
        assert!(state.tenant_quotas.get_entry_snapshot("acme").is_none());

        let (post_status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": 10, "version": 99}"#,
        )
        .await;
        assert_eq!(post_status, StatusCode::NOT_FOUND);
        assert!(!state.namespaces.contains("acme"));
        assert!(state.tenant_quotas.get_entry_snapshot("acme").is_none());
        assert!(persist_tenant_quota(
            &state,
            "acme",
            TenantQuota {
                max_connections: Some(1),
                max_msg_rate: None,
            },
            Some(100),
        )
        .is_err());
        assert!(!state.namespaces.contains("acme"));
    }
}
