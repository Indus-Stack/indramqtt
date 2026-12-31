//! Per-tenant connection and publish-rate quota management endpoint.

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use broker_session::tenant_limits::{TenantQuota, TenantQuotaError, MAX_TENANT_QUOTA_ENTRIES};
use serde::{Deserialize, Serialize};

use crate::api_auth::RequireTenantManager;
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
    max_rules: Option<u32>,
    #[serde(default)]
    max_connectors_per_tenant: Option<u32>,
    #[serde(default)]
    max_actions_per_tenant: Option<u32>,
    #[serde(default)]
    version: Option<u64>,
}

#[derive(Debug, Serialize)]
struct PutTenantLimitsResponse {
    namespace: String,
    max_connections: Option<u64>,
    max_msg_rate: Option<u64>,
    max_rules: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<u64>,
}

#[derive(Debug, Serialize)]
struct GetTenantLimitsResponse {
    namespace: String,
    max_connections: Option<u64>,
    max_msg_rate: Option<u64>,
    max_rules: Option<u32>,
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
    if let Some(max_rules) = quota.max_rules {
        obj.insert("max_rules".to_string(), serde_json::json!(max_rules));
    }
    if quota.max_connectors_per_tenant
        != broker_session::tenant_limits::DEFAULT_MAX_CONNECTORS_PER_TENANT
    {
        obj.insert(
            "max_connectors_per_tenant".to_string(),
            serde_json::json!(quota.max_connectors_per_tenant),
        );
    }
    if quota.max_actions_per_tenant != broker_session::tenant_limits::DEFAULT_MAX_ACTIONS_PER_TENANT
    {
        obj.insert(
            "max_actions_per_tenant".to_string(),
            serde_json::json!(quota.max_actions_per_tenant),
        );
    }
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

/// Pre-validated tenant quota plan produced before a full-snapshot commit.
#[derive(Debug, Default)]
pub(crate) struct SnapshotQuotaPlan {
    pub(crate) entries: std::collections::BTreeMap<String, (TenantQuota, Option<u64>)>,
}

/// Error returned when a candidate snapshot's quota blocks fail validation or
/// monotonic policy-version fencing.
#[derive(Debug)]
pub(crate) enum SnapshotQuotaError {
    BadRequest(String),
    Conflict(TenantQuotaError),
}

fn plan_single_quota(
    tenant: &str,
    qmap: &mut serde_json::Map<String, serde_json::Value>,
    tenant_quotas: &broker_session::tenant_limits::TenantQuotaStore,
) -> Result<(TenantQuota, Option<u64>, bool), SnapshotQuotaError> {
    let (quota, provided_version) = crate::v5::mt::parse_quota_object(qmap)
        .map_err(|msg| SnapshotQuotaError::BadRequest(format!("tenant '{tenant}': {msg}")))?;
    let live_version = tenant_quotas
        .get_entry_snapshot(tenant)
        .and_then(|(_, v)| v);
    if let (Some(current), Some(provided)) = (live_version, provided_version) {
        if provided < current {
            return Err(SnapshotQuotaError::Conflict(
                TenantQuotaError::StaleVersion { current, provided },
            ));
        }
    }
    let effective_version = provided_version.or(live_version);
    let mut mutated = false;
    if provided_version.is_none() {
        if let Some(v) = effective_version {
            qmap.insert("version".to_string(), serde_json::json!(v));
            mutated = true;
        }
    }
    Ok((quota, effective_version, mutated))
}

/// Validate `candidate.default_quota` and every managed namespace `"quota"`
/// block, enforce monotonic policy-version admission against `tenant_quotas`,
/// preserve existing live policy versions when omitted in `candidate`, and
/// verify bounded [`MAX_TENANT_QUOTA_ENTRIES`] capacity.
pub(crate) fn prepare_snapshot_quotas(
    candidate: &mut broker_config::NamespacesConf,
    tenant_quotas: &broker_session::tenant_limits::TenantQuotaStore,
) -> Result<SnapshotQuotaPlan, SnapshotQuotaError> {
    let mut seen_namespaces = std::collections::HashSet::with_capacity(candidate.namespaces.len());
    for entry in &candidate.namespaces {
        broker_config::validate_managed_namespace_name(&entry.name)
            .map_err(SnapshotQuotaError::BadRequest)?;
        if !seen_namespaces.insert(entry.name.as_str()) {
            return Err(SnapshotQuotaError::BadRequest(format!(
                "duplicate managed namespace {:?}",
                entry.name
            )));
        }
    }

    let mut plan = SnapshotQuotaPlan::default();

    if let Some(raw_default) = candidate.default_quota.as_deref() {
        let mut val: serde_json::Value = serde_json::from_str(raw_default).map_err(|err| {
            SnapshotQuotaError::BadRequest(format!("invalid namespaces.default_quota JSON: {err}"))
        })?;
        let Some(qmap) = val.as_object_mut() else {
            return Err(SnapshotQuotaError::BadRequest(
                "namespaces.default_quota must be a JSON object".to_string(),
            ));
        };
        let (quota, effective_version, mutated) = plan_single_quota(
            broker_session::tenant::DEFAULT_TENANT_ID,
            qmap,
            tenant_quotas,
        )?;
        if mutated {
            let encoded = serde_json::to_string(&val).map_err(|err| {
                SnapshotQuotaError::BadRequest(format!(
                    "failed to encode namespaces.default_quota: {err}"
                ))
            })?;
            candidate.default_quota = Some(encoded);
        }
        plan.entries.insert(
            broker_session::tenant::DEFAULT_TENANT_ID.to_string(),
            (quota, effective_version),
        );
    }

    for entry in &mut candidate.namespaces {
        if entry.config_json.trim().is_empty() {
            continue;
        }
        let mut cfg: serde_json::Value =
            serde_json::from_str(&entry.config_json).map_err(|err| {
                SnapshotQuotaError::BadRequest(format!(
                    "namespace '{}': invalid config_json: {err}",
                    entry.name
                ))
            })?;
        let Some(cfg_map) = cfg.as_object_mut() else {
            return Err(SnapshotQuotaError::BadRequest(format!(
                "namespace '{}': config_json must be a JSON object",
                entry.name
            )));
        };
        if let Some(quota_val) = cfg_map.get_mut("quota") {
            let Some(qmap) = quota_val.as_object_mut() else {
                return Err(SnapshotQuotaError::BadRequest(format!(
                    "namespace '{}': field `quota` must be a JSON object",
                    entry.name
                )));
            };
            let (quota, effective_version, mutated) =
                plan_single_quota(&entry.name, qmap, tenant_quotas)?;
            if mutated {
                entry.config_json = serde_json::to_string(&cfg).map_err(|err| {
                    SnapshotQuotaError::BadRequest(format!(
                        "namespace '{}': failed to encode config_json: {err}",
                        entry.name
                    ))
                })?;
            }
            if plan
                .entries
                .insert(entry.name.clone(), (quota, effective_version))
                .is_some()
            {
                return Err(SnapshotQuotaError::BadRequest(format!(
                    "duplicate logical tenant quota key {:?}",
                    entry.name
                )));
            }
        }
    }

    if plan.entries.len() > MAX_TENANT_QUOTA_ENTRIES {
        return Err(SnapshotQuotaError::BadRequest(format!(
            "tenant quota table would exceed {MAX_TENANT_QUOTA_ENTRIES} entries (got {})",
            plan.entries.len()
        )));
    }

    Ok(plan)
}

/// Apply a pre-validated [`SnapshotQuotaPlan`] to `tenant_quotas`.
///
/// Caller must hold `state.quota_tx_lock`. Removes entries absent from `plan`
/// first so replacements at [`MAX_TENANT_QUOTA_ENTRIES`] succeed, then applies
/// each planned quota and effective policy version.
pub(crate) fn apply_snapshot_quota_plan_locked(
    plan: SnapshotQuotaPlan,
    tenant_quotas: &broker_session::tenant_limits::TenantQuotaStore,
) {
    let current = tenant_quotas.snapshot();
    for tenant in current.into_keys() {
        if !plan.entries.contains_key(&tenant) {
            tenant_quotas.remove(&tenant);
        }
    }
    for (tenant, (quota, effective_version)) in plan.entries {
        if let Err(err) = tenant_quotas.set_quota_versioned(&tenant, quota, effective_version) {
            tracing::error!(
                tenant = %tenant,
                error = ?err,
                "failed to apply pre-validated snapshot quota plan entry"
            );
        }
    }
}

/// Convert a [`SnapshotQuotaError`] into the standard HTTP response.
pub(crate) fn snapshot_quota_error_response(err: SnapshotQuotaError) -> Response {
    match err {
        SnapshotQuotaError::BadRequest(msg) => ApiError::BadRequest(msg).into_response(),
        SnapshotQuotaError::Conflict(qerr) => quota_error_response(qerr),
    }
}

/// Convert a [`SnapshotQuotaError`] into an [`ApiError`].
pub(crate) fn snapshot_quota_error_to_api_error(err: SnapshotQuotaError) -> ApiError {
    match err {
        SnapshotQuotaError::BadRequest(msg) => ApiError::BadRequest(msg),
        SnapshotQuotaError::Conflict(TenantQuotaError::StaleVersion { current, provided }) => {
            ApiError::Conflict(format!(
                "stale quota version {provided}; current version is {current} (current_version={current}, provided_version={provided})"
            ))
        }
        SnapshotQuotaError::Conflict(TenantQuotaError::InvalidBounds(msg)) => {
            ApiError::BadRequest(msg)
        }
        SnapshotQuotaError::Conflict(TenantQuotaError::TableFull) => ApiError::BadRequest(format!(
            "tenant quota table reached {MAX_TENANT_QUOTA_ENTRIES} entries"
        )),
    }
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

/// `GET /api/v1/tenants/:namespace/limits`: read per-tenant connection and publish quotas.
///
/// Requires global administrator credentials with no explicit scope list or with
/// the `system` scope (enforced by [`RequireTenantManager`]); returns `403` for
/// non-admin, scoped non-system, or tenant-scoped callers, `404` for unknown
/// namespaces, and `200` with explicit `null` fields when no quota entry exists
/// for a known namespace.
pub async fn get_tenant_limits(
    State(state): State<ApiState>,
    _tm: RequireTenantManager,
    Path(namespace): Path<String>,
) -> Response {
    if !state.namespaces.contains(&namespace) {
        return ApiError::NotFound(format!("tenant namespace '{namespace}' not found"))
            .into_response();
    }
    let (max_connections, max_msg_rate, max_rules, version) =
        match state.tenant_quotas.get_entry_snapshot(&namespace) {
            Some((quota, version)) => (
                quota.max_connections,
                quota.max_msg_rate,
                quota.max_rules,
                version,
            ),
            None => (None, None, None, None),
        };
    (
        StatusCode::OK,
        Json(GetTenantLimitsResponse {
            namespace,
            max_connections,
            max_msg_rate,
            max_rules,
            version,
        }),
    )
        .into_response()
}

/// `PUT /api/v1/tenants/:namespace/limits`: set per-tenant connection and publish quotas.
///
/// Requires global administrator credentials with no explicit scope list or with
/// the `system` scope (enforced by [`RequireTenantManager`]); returns `403` for
/// non-admin, scoped non-system, or tenant-scoped callers, `404` for unknown
/// namespaces without allocating state, `400` for invalid JSON or out-of-range
/// limits, `409` for stale versions, and `200` on success.
pub async fn put_tenant_limits(
    State(state): State<ApiState>,
    _tm: RequireTenantManager,
    Path(namespace): Path<String>,
    body: Bytes,
) -> Response {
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
        max_rules: req.max_rules,
        max_connectors_per_tenant: req
            .max_connectors_per_tenant
            .unwrap_or_else(broker_session::tenant_limits::default_max_connectors_per_tenant),
        max_actions_per_tenant: req
            .max_actions_per_tenant
            .unwrap_or_else(broker_session::tenant_limits::default_max_actions_per_tenant),
    };
    let _quota_tx = state
        .quota_tx_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    if !state.namespaces.contains(&namespace) {
        return ApiError::NotFound(format!(
            "tenant namespace '{namespace}' not found; create a managed namespace before setting limits"
        ))
        .into_response();
    }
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
                    max_rules: quota.max_rules,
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
            .admin_users
            .create_with_scopes(
                "admin-sys",
                "SysAdm1n-test-pass!",
                AdminRole::Administrator,
                "",
                Some(vec!["system".to_string()]),
            )
            .expect("scoped system admin creates");
        state
            .admin_users
            .create_with_scopes(
                "admin-nosys",
                "NoSysAdm1n-test-pass!",
                AdminRole::Administrator,
                "",
                Some(vec!["monitoring".to_string()]),
            )
            .expect("scoped non-system admin creates");
        state
    }

    async fn send_get(state: ApiState, uri: &str, bearer: &str) -> (StatusCode, serde_json::Value) {
        let app = crate::router(state);
        let req = Request::builder()
            .method("GET")
            .uri(uri)
            .header("authorization", format!("Bearer {bearer}"))
            .body(Body::empty())
            .expect("request builds");
        let resp = app.oneshot(req).await.expect("router responds");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 64)
            .await
            .expect("body reads");
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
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
        let (status, body) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &viewer_tok,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body.get("message"),
            Some(&serde_json::json!(
                "the scopes of this user do not allow this path"
            ))
        );

        let scoped_nosys_tok = state.tokens.issue("admin-nosys", AdminRole::Administrator);
        let (status, body) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &scoped_nosys_tok,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body.get("message"),
            Some(&serde_json::json!(
                "the scopes of this user do not allow this path"
            ))
        );

        assert!(state.tenant_quotas.is_empty());

        let scoped_sys_tok = state.tokens.issue("admin-sys", AdminRole::Administrator);
        let (status, _body) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &scoped_sys_tok,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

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
        assert_eq!(
            state.tenant_quotas.get_entry_snapshot("acme"),
            Some((
                TenantQuota {
                    max_connections: Some(10),
                    max_msg_rate: Some(20),
                    max_rules: None,
                    ..TenantQuota::default()
                },
                None,
            ))
        );

        let mut admin_key_req = NewApiKey::new("global-admin-key");
        admin_key_req.role = KeyRole::Administrator;
        let (_rec, admin_key) = state
            .api_keys
            .create(admin_key_req)
            .expect("admin key creates");
        let (status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_key,
            r#"{"max_connections": 10, "max_msg_rate": 20}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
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
                max_rules: None,
                ..TenantQuota::default()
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
                max_rules: None,
                ..TenantQuota::default()
            },
            Some(100),
        )
        .is_err());
        assert!(!state.namespaces.contains("acme"));
    }

    #[tokio::test]
    async fn put_tenant_limits_rejects_implicit_auth_and_acl_only_tenants() {
        let state = standalone_state();
        let admin_tok = state.tokens.issue("op-admin", AdminRole::Administrator);

        state
            .auth
            .add_user_in_tenant("auth-only", "sensor-1", b"secret-pass")
            .expect("auth-only user creates");
        state
            .auth
            .add_rule_in_tenant(
                "acl-only",
                broker_auth::AclRule::new("client-1", broker_auth::AclAction::Publish, "t/#", true),
            )
            .expect("acl-only rule creates");

        for tenant in ["auth-only", "acl-only"] {
            let (status, body) = send_put(
                state.clone(),
                &format!("/api/v1/tenants/{tenant}/limits"),
                &admin_tok,
                r#"{"max_connections": 5, "version": 1}"#,
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "tenant {tenant}: {body}");
            let message = body["message"].as_str().unwrap_or("");
            assert!(
                message.contains("managed namespace"),
                "expected managed namespace guidance for {tenant}, got: {body}"
            );
            assert!(
                state.tenant_quotas.get_entry_snapshot(tenant).is_none(),
                "must not allocate runtime-only quota for {tenant}"
            );
        }
    }

    #[test]
    fn prepare_snapshot_quotas_validates_fences_preserves_and_checks_capacity() {
        let store = broker_session::tenant_limits::TenantQuotaStore::default();
        store
            .set_quota_versioned(
                "acme",
                TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: Some(10),
                    max_rules: None,
                    ..TenantQuota::default()
                },
                Some(10),
            )
            .expect("seed acme");
        store
            .set_quota_versioned(
                broker_session::tenant::DEFAULT_TENANT_ID,
                TenantQuota {
                    max_connections: Some(50),
                    max_msg_rate: None,
                    max_rules: None,
                    ..TenantQuota::default()
                },
                Some(5),
            )
            .expect("seed default");

        // Malformed quota value -> BadRequest.
        let mut malformed = broker_config::NamespacesConf {
            default_quota: None,
            namespaces: vec![broker_config::NamespaceEntry {
                name: "acme".to_string(),
                created_at: 1,
                config_json: r#"{"quota":{"max_connections":"not-a-limit","version":11}}"#
                    .to_string(),
            }],
        };
        assert!(matches!(
            prepare_snapshot_quotas(&mut malformed, &store),
            Err(SnapshotQuotaError::BadRequest(_))
        ));

        // Unknown quota key -> BadRequest.
        let mut unknown_key = broker_config::NamespacesConf {
            default_quota: None,
            namespaces: vec![broker_config::NamespaceEntry {
                name: "acme".to_string(),
                created_at: 1,
                config_json: r#"{"quota":{"max_connections":5,"extra":1}}"#.to_string(),
            }],
        };
        assert!(matches!(
            prepare_snapshot_quotas(&mut unknown_key, &store),
            Err(SnapshotQuotaError::BadRequest(_))
        ));

        // Malformed default_quota JSON -> BadRequest.
        let mut bad_default = broker_config::NamespacesConf {
            default_quota: Some("{not-json".to_string()),
            namespaces: vec![],
        };
        assert!(matches!(
            prepare_snapshot_quotas(&mut bad_default, &store),
            Err(SnapshotQuotaError::BadRequest(_))
        ));

        // Stale version on namespace -> Conflict(StaleVersion).
        let mut stale_ns = broker_config::NamespacesConf {
            default_quota: None,
            namespaces: vec![broker_config::NamespaceEntry {
                name: "acme".to_string(),
                created_at: 1,
                config_json: r#"{"quota":{"max_connections":1,"version":1}}"#.to_string(),
            }],
        };
        assert!(matches!(
            prepare_snapshot_quotas(&mut stale_ns, &store),
            Err(SnapshotQuotaError::Conflict(
                TenantQuotaError::StaleVersion {
                    current: 10,
                    provided: 1
                }
            ))
        ));

        // Stale version on default_quota -> Conflict(StaleVersion).
        let mut stale_default = broker_config::NamespacesConf {
            default_quota: Some(r#"{"max_connections":10,"version":4}"#.to_string()),
            namespaces: vec![],
        };
        assert!(matches!(
            prepare_snapshot_quotas(&mut stale_default, &store),
            Err(SnapshotQuotaError::Conflict(
                TenantQuotaError::StaleVersion {
                    current: 5,
                    provided: 4
                }
            ))
        ));

        // Omitted version on namespace and null version on default_quota preserve live fences.
        let mut omitted = broker_config::NamespacesConf {
            default_quota: Some(r#"{"max_connections":25,"version":null}"#.to_string()),
            namespaces: vec![broker_config::NamespaceEntry {
                name: "acme".to_string(),
                created_at: 1,
                config_json: r#"{"quota":{"max_connections":2}}"#.to_string(),
            }],
        };
        let plan =
            prepare_snapshot_quotas(&mut omitted, &store).expect("omitted versions accepted");
        assert_eq!(
            plan.entries.get("acme"),
            Some(&(
                TenantQuota {
                    max_connections: Some(2),
                    max_msg_rate: None,
                    max_rules: None,
                    ..TenantQuota::default()
                },
                Some(10),
            ))
        );
        assert_eq!(
            plan.entries.get(broker_session::tenant::DEFAULT_TENANT_ID),
            Some(&(
                TenantQuota {
                    max_connections: Some(25),
                    max_msg_rate: None,
                    max_rules: None,
                    ..TenantQuota::default()
                },
                Some(5),
            ))
        );
        let ns_json: serde_json::Value =
            serde_json::from_str(&omitted.namespaces[0].config_json).expect("valid ns json");
        assert_eq!(ns_json["quota"]["version"], 10);
        let def_json: serde_json::Value =
            serde_json::from_str(omitted.default_quota.as_deref().expect("default present"))
                .expect("valid default json");
        assert_eq!(def_json["version"], 5);

        // Capacity overflow -> BadRequest.
        let mut overflow = broker_config::NamespacesConf {
            default_quota: Some(r#"{"max_connections":1}"#.to_string()),
            namespaces: (0..MAX_TENANT_QUOTA_ENTRIES)
                .map(|i| broker_config::NamespaceEntry {
                    name: format!("ns-{i}"),
                    created_at: 1,
                    config_json: r#"{"quota":{"max_connections":1}}"#.to_string(),
                })
                .collect(),
        };
        assert!(matches!(
            prepare_snapshot_quotas(&mut overflow, &store),
            Err(SnapshotQuotaError::BadRequest(_))
        ));
    }

    #[test]
    fn prepare_snapshot_quotas_rejects_reserved_and_duplicate_namespaces() {
        let store = broker_session::tenant_limits::TenantQuotaStore::default();
        store
            .set_quota_versioned(
                broker_session::tenant::DEFAULT_TENANT_ID,
                TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..TenantQuota::default()
                },
                Some(10),
            )
            .expect("seed default");

        for reserved in [
            "default",
            "DEFAULT",
            " default ",
            "global",
            "GLOBAL",
            " global ",
            "undefined",
            "null",
            "none",
        ] {
            for default_quota in [
                Some(r#"{"max_connections":0,"version":10}"#.to_string()),
                None,
            ] {
                for config_json in [r#"{"quota":{"max_connections":1,"version":10}}"#, ""] {
                    let mut candidate = broker_config::NamespacesConf {
                        default_quota: default_quota.clone(),
                        namespaces: vec![broker_config::NamespaceEntry {
                            name: reserved.to_string(),
                            created_at: 1,
                            config_json: config_json.to_string(),
                        }],
                    };
                    let before = candidate.clone();
                    assert!(
                        matches!(
                            prepare_snapshot_quotas(&mut candidate, &store),
                            Err(SnapshotQuotaError::BadRequest(_))
                        ),
                        "reserved namespace {reserved:?} must be rejected"
                    );
                    assert_eq!(candidate, before, "candidate must remain unmutated");
                }
            }
        }

        // Duplicate managed namespaces (with and without quotas) must fail.
        for config_json in [r#"{"quota":{"max_connections":1,"version":1}}"#, ""] {
            let mut duplicate = broker_config::NamespacesConf {
                default_quota: Some(r#"{"max_connections":0}"#.to_string()),
                namespaces: vec![
                    broker_config::NamespaceEntry {
                        name: "acme".to_string(),
                        created_at: 1,
                        config_json: config_json.to_string(),
                    },
                    broker_config::NamespaceEntry {
                        name: "acme".to_string(),
                        created_at: 2,
                        config_json: config_json.to_string(),
                    },
                ],
            };
            let before = duplicate.clone();
            assert!(matches!(
                prepare_snapshot_quotas(&mut duplicate, &store),
                Err(SnapshotQuotaError::BadRequest(_))
            ));
            assert_eq!(
                duplicate, before,
                "omitted default_quota version must not be mutated when duplicate fails"
            );
        }

        // Omitted default_quota version must not be mutated when a later reserved entry fails.
        let mut omitted_with_reserved = broker_config::NamespacesConf {
            default_quota: Some(r#"{"max_connections":2}"#.to_string()),
            namespaces: vec![
                broker_config::NamespaceEntry {
                    name: "acme".to_string(),
                    created_at: 1,
                    config_json: r#"{"quota":{"max_connections":3}}"#.to_string(),
                },
                broker_config::NamespaceEntry {
                    name: "default".to_string(),
                    created_at: 2,
                    config_json: r#"{"quota":{"max_connections":1,"version":10}}"#.to_string(),
                },
            ],
        };
        let before = omitted_with_reserved.clone();
        assert!(matches!(
            prepare_snapshot_quotas(&mut omitted_with_reserved, &store),
            Err(SnapshotQuotaError::BadRequest(_))
        ));
        assert_eq!(
            omitted_with_reserved, before,
            "candidate must remain completely unmutated on pre-pass failure"
        );
        assert_eq!(
            store.get_entry_snapshot(broker_session::tenant::DEFAULT_TENANT_ID),
            Some((
                TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..TenantQuota::default()
                },
                Some(10),
            )),
            "TenantQuotaStore must remain completely unmutated"
        );
    }

    #[tokio::test]
    async fn get_tenant_limits_returns_200_with_stored_or_null_values() {
        let state = standalone_state();
        state.namespaces.create("acme").expect("namespace creates");
        let admin_tok = state.tokens.issue("op-admin", AdminRole::Administrator);

        let (status, unset) =
            send_get(state.clone(), "/api/v1/tenants/acme/limits", &admin_tok).await;
        assert_eq!(status, StatusCode::OK);
        let obj = unset.as_object().expect("JSON object");
        assert_eq!(obj.get("namespace"), Some(&serde_json::json!("acme")));
        assert_eq!(obj.get("max_connections"), Some(&serde_json::Value::Null));
        assert_eq!(obj.get("max_msg_rate"), Some(&serde_json::Value::Null));
        assert_eq!(obj.get("version"), Some(&serde_json::Value::Null));

        let (put_status, _) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": 12, "max_msg_rate": 34, "version": 7}"#,
        )
        .await;
        assert_eq!(put_status, StatusCode::OK);

        let (status, stored) =
            send_get(state.clone(), "/api/v1/tenants/acme/limits", &admin_tok).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            stored,
            serde_json::json!({
                "namespace": "acme",
                "max_connections": 12,
                "max_msg_rate": 34,
                "max_rules": null,
                "version": 7,
            })
        );
    }

    #[tokio::test]
    async fn get_tenant_limits_returns_404_for_unknown_namespace() {
        let state = standalone_state();
        let admin_tok = state.tokens.issue("op-admin", AdminRole::Administrator);
        let (status, _) =
            send_get(state, "/api/v1/tenants/does-not-exist/limits", &admin_tok).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn get_tenant_limits_rejects_non_admin_and_tenant_scoped_keys() {
        let state = standalone_state();
        state.namespaces.create("acme").expect("namespace creates");

        let viewer_tok = state.tokens.issue("viewer", AdminRole::Viewer);
        let (status, body) =
            send_get(state.clone(), "/api/v1/tenants/acme/limits", &viewer_tok).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body.get("message"),
            Some(&serde_json::json!(
                "the scopes of this user do not allow this path"
            ))
        );

        let scoped_nosys_tok = state.tokens.issue("admin-nosys", AdminRole::Administrator);
        let (status, body) = send_get(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &scoped_nosys_tok,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body.get("message"),
            Some(&serde_json::json!(
                "the scopes of this user do not allow this path"
            ))
        );

        let scoped_sys_tok = state.tokens.issue("admin-sys", AdminRole::Administrator);
        let (status, _body) = send_get(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &scoped_sys_tok,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let tenant_admin_tok = state.tokens.issue(
            "t-admin",
            AdminRole::TenantAdministrator("acme".to_string()),
        );
        let (status, _) = send_get(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &tenant_admin_tok,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let mut new_key = NewApiKey::new("acme-key");
        new_key.role = KeyRole::Administrator;
        new_key.namespace = Some("acme".to_string());
        let (_rec, tenant_key) = state.api_keys.create(new_key).expect("tenant key creates");
        let (status, _) = send_get(state.clone(), "/api/v1/tenants/acme/limits", &tenant_key).await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let mut admin_key_req = NewApiKey::new("global-admin-key");
        admin_key_req.role = KeyRole::Administrator;
        let (_rec, admin_key) = state
            .api_keys
            .create(admin_key_req)
            .expect("admin key creates");
        let (status, _) = send_get(state, "/api/v1/tenants/acme/limits", &admin_key).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn put_tenant_limits_null_stores_none_and_explicit_above_default_stores_value() {
        let state = standalone_state();
        state.namespaces.create("acme").expect("namespace creates");
        let admin_tok = state.tokens.issue("op-admin", AdminRole::Administrator);

        let (status, body) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": null, "max_msg_rate": null}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            serde_json::json!({
                "namespace": "acme",
                "max_connections": null,
                "max_msg_rate": null,
                "max_rules": null,
            })
        );
        let (stored_null, _) = state
            .tenant_quotas
            .get_entry_snapshot("acme")
            .expect("quota entry stored for null payload");
        assert_eq!(stored_null.max_connections, None);
        assert_eq!(stored_null.max_msg_rate, None);

        let (status, body) = send_put(
            state.clone(),
            "/api/v1/tenants/acme/limits",
            &admin_tok,
            r#"{"max_connections": 20000, "max_msg_rate": null}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            serde_json::json!({
                "namespace": "acme",
                "max_connections": 20000,
                "max_msg_rate": null,
                "max_rules": null,
            })
        );
        let (stored_explicit, _) = state
            .tenant_quotas
            .get_entry_snapshot("acme")
            .expect("quota entry stored for explicit payload");
        assert_eq!(stored_explicit.max_connections, Some(20_000));
        assert_eq!(stored_explicit.max_msg_rate, None);
    }
}
