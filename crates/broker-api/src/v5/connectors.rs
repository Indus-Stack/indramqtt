//! Tenant-scoped connector CRUD, probe, and lifecycle handlers.
//!
//! Isolates connectors per tenant namespace, enforces `ns` and
//! `only_global` query filters, and shares tenant helpers with rules,
//! actions, and multi-tenancy handlers.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use std::collections::HashMap;

use crate::errors::ApiError;
use crate::v5::auth::TokenInfo;
use crate::v5::rules::ConnectorStore;
use crate::ApiState;
use broker_config::canonical_rule_tenant;
use broker_rules::RuleEngine;

/// Extract the caller tenant from an authenticated admin or API key.
pub(crate) fn caller_tenant(caller: Option<&Extension<TokenInfo>>) -> Option<&str> {
    caller.and_then(|Extension(info)| info.role.tenant())
}

/// Render an internal tenant id as a JSON `namespace` value.
pub(crate) fn tenant_to_namespace_json(tenant: &str) -> serde_json::Value {
    let canonical = broker_config::canonical_rule_tenant(tenant);
    if canonical == "default" {
        serde_json::Value::Null
    } else {
        serde_json::Value::String(canonical)
    }
}

/// Parse an optional boolean query parameter (`only_global`).
pub(crate) fn parse_only_global(raw: Option<&String>) -> Result<bool, Box<Response>> {
    let Some(raw) = raw else {
        return Ok(false);
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(Box::new(
            ApiError::BadRequest("only_global must be a boolean".to_string()).into_response(),
        )),
    }
}

/// Return true when `resource_tenant` is visible to `caller_tenant` and `ns_param`.
pub(crate) fn tenant_visible(
    resource_tenant: &str,
    caller_tenant: Option<&str>,
    ns_param: Option<&str>,
) -> bool {
    let resource_tenant = broker_config::canonical_rule_tenant(resource_tenant);
    if let Some(ct) = caller_tenant {
        if resource_tenant != ct {
            return false;
        }
        if let Some(ns) = ns_param {
            return broker_config::canonical_rule_tenant(ns) == ct;
        }
        return true;
    }
    if let Some(ns) = ns_param {
        return resource_tenant == broker_config::canonical_rule_tenant(ns);
    }
    true
}

/// Resolve and validate the target tenant for a create operation.
pub(crate) fn resolve_write_tenant(
    state: &ApiState,
    caller_tenant: Option<&str>,
    ns_param: Option<&str>,
    body_tenant: Option<&str>,
) -> Result<String, Box<Response>> {
    if let Some(ct) = caller_tenant {
        if let Some(ns) = ns_param {
            let requested = broker_config::canonical_rule_tenant(ns);
            if requested != ct {
                return Err(Box::new(
                    (
                        StatusCode::FORBIDDEN,
                        Json(serde_json::json!({
                            "code": "FORBIDDEN",
                            "message": "Forbidden"
                        })),
                    )
                        .into_response(),
                ));
            }
        }
        if let Some(bt) = body_tenant {
            let requested = broker_config::canonical_rule_tenant(bt);
            if requested != ct {
                return Err(Box::new(
                    (
                        StatusCode::FORBIDDEN,
                        Json(serde_json::json!({
                            "code": "FORBIDDEN",
                            "message": "Forbidden"
                        })),
                    )
                        .into_response(),
                ));
            }
        }
        return Ok(ct.to_string());
    }
    let raw = ns_param.or(body_tenant).unwrap_or("");
    let tenant = broker_config::canonical_rule_tenant(raw);
    if !broker_config::is_valid_rule_tenant(&tenant) {
        return Err(Box::new(
            ApiError::BadRequest(format!("tenant {tenant:?} is not valid (field `tenant`)"))
                .into_response(),
        ));
    }
    if !state.namespaces.contains(&tenant) {
        return Err(Box::new(
            ApiError::BadRequest(format!("unknown tenant {tenant:?} (field `tenant`)"))
                .into_response(),
        ));
    }
    Ok(tenant)
}

/// Verify that every action referenced by a rule belongs to the rule's tenant.
pub(crate) fn check_rule_action_tenants(
    state: &ApiState,
    rule_tenant: &str,
    actions: &[broker_rules::RuleAction],
) -> Option<Response> {
    if rule_tenant == "default" {
        return None;
    }
    for action in actions {
        let broker_rules::RuleAction::ForwardConnector { connector_id } = action else {
            continue;
        };
        let action_lookup = broker_config::v5_action_sink_id(connector_id).unwrap_or(connector_id);
        if let Some(record) = state.actions.get_any(action_lookup) {
            if record.tenant != rule_tenant {
                return Some(
                    ApiError::BadRequest(format!(
                        "rule tenant {rule_tenant:?} cannot forward to action {:?}",
                        record.id
                    ))
                    .into_response(),
                );
            }
            continue;
        }
        if let Some(conn_doc) = state.connectors.get(connector_id) {
            let conn_tenant = state.connectors.tenant_of(connector_id_of(&conn_doc));
            if conn_tenant != rule_tenant {
                return Some(
                    ApiError::BadRequest(format!(
                        "rule tenant {rule_tenant:?} cannot forward to connector {connector_id:?}"
                    ))
                    .into_response(),
                );
            }
            continue;
        }
        return Some(
            ApiError::BadRequest(format!(
                "rule tenant {rule_tenant:?} cannot forward to unknown connector {connector_id:?}"
            ))
            .into_response(),
        );
    }
    None
}

/// Return the canonical id or name of a stored connector JSON document.
pub(crate) fn connector_id_of(doc: &serde_json::Value) -> &str {
    doc.get("id")
        .and_then(|v| v.as_str())
        .or_else(|| doc.get("name").and_then(|v| v.as_str()))
        .unwrap_or("")
}

fn attach_namespace(mut doc: serde_json::Value, tenant: &str) -> serde_json::Value {
    if let Some(obj) = doc.as_object_mut() {
        // Connector kinds such as `azure_eventhubs` use `namespace` as a
        // connector config field; keep it when rendering global connectors.
        if tenant != "default" || !obj.contains_key("namespace") {
            obj.insert("namespace".to_string(), tenant_to_namespace_json(tenant));
        }
    }
    doc
}

/// `GET /api/v1/connectors`: list connectors filtered by tenant or `only_global`.
pub async fn list_connectors(
    State(state): State<ApiState>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
) -> Response {
    let only_global = match parse_only_global(query.get("only_global")) {
        Ok(val) => val,
        Err(resp) => return *resp,
    };
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").map(String::as_str);
    let snapshot = state.connectors.snapshot();
    let health_map = super::rules::build_connector_action_health_map(
        &snapshot,
        &state.connectors,
        &state.actions,
        &state.engine,
    );
    let mut rows: Vec<serde_json::Value> = snapshot
        .iter()
        .filter(|body| {
            let tenant = state.connectors.tenant_of(connector_id_of(body));
            tenant_visible(&tenant, ct, ns_param) && (!only_global || tenant == "default")
        })
        .map(|body| {
            let id = connector_id_of(body);
            let tenant = state.connectors.tenant_of(id);
            let canonical = broker_config::canonical_rule_tenant(&tenant).to_string();
            let bare = super::rules::connector_bare_name(body);
            let inherited = health_map.get(&(canonical, bare)).cloned();
            let view = super::rules::redact_connector_doc(
                &super::rules::connector_live_view_from_health(body, &state.engine, inherited),
            );
            attach_namespace(view, &tenant)
        })
        .collect();
    rows.sort_by(|a, b| {
        let a_id = a
            .get("id")
            .and_then(|v| v.as_str())
            .or_else(|| a.get("name").and_then(|v| v.as_str()))
            .unwrap_or("");
        let b_id = b
            .get("id")
            .and_then(|v| v.as_str())
            .or_else(|| b.get("name").and_then(|v| v.as_str()))
            .unwrap_or("");
        a_id.cmp(b_id)
    });
    (StatusCode::OK, Json(rows)).into_response()
}

/// `POST /api/v1/connectors`: create a connector scoped to `ns` or caller tenant.
pub async fn create_connector(
    State(state): State<ApiState>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").map(String::as_str);
    let tenant = match resolve_write_tenant(&state, ct, ns_param, None) {
        Ok(t) => t,
        Err(resp) => return *resp,
    };
    if let Err(msg) = super::action_validation::validate_no_secret_refs(&body, ct, &tenant) {
        return ApiError::BadRequest(msg).into_response();
    }
    if let Err(msg) = super::action_validation::validate_no_mongodb_file_options(&body, ct, &tenant)
    {
        return ApiError::BadRequest(msg).into_response();
    }
    let tls_policy = super::action_validation::tls_source_policy_for_tenant(ct, &tenant);
    if let Err(msg) = super::action_validation::validate_connector_tls_policy(&body, tls_policy) {
        return ApiError::BadRequest(msg).into_response();
    }
    let response = super::rules::create_connector(State(state), tenant.clone(), Json(body)).await;
    rewrite_response_namespace(response, &tenant).await
}

/// `GET /api/v1/connectors/:id`: read one connector if visible to the caller.
pub async fn get_connector(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
) -> Response {
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").map(String::as_str);
    let Some(stored) = state.connectors.get(&id) else {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    };
    let tenant = state.connectors.tenant_of(connector_id_of(&stored));
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    let view = render_connector_for_api(&stored, &state.engine, &state.connectors, &state.actions);
    (StatusCode::OK, Json(attach_namespace(view, &tenant))).into_response()
}

/// `PUT /api/v1/connectors/:id`: update one connector if visible to the caller.
pub async fn update_connector(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").cloned();
    let Some(stored) = state.connectors.get(&id) else {
        return super::rules::update_connector_scoped(
            state,
            id,
            query,
            body,
            ct,
            ns_param.as_deref(),
            None,
        )
        .await;
    };
    let stored_id = connector_id_of(&stored);
    let tenant = state.connectors.tenant_of(stored_id);
    if !tenant_visible(&tenant, ct, ns_param.as_deref()) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    if let Err(msg) = super::action_validation::validate_no_secret_refs(&body, ct, &tenant) {
        return ApiError::BadRequest(msg).into_response();
    }
    if let Err(msg) = super::action_validation::validate_no_mongodb_file_options(&body, ct, &tenant)
    {
        return ApiError::BadRequest(msg).into_response();
    }
    let expected_gen = state.connectors.generation_of(stored_id).unwrap_or(0);
    let response = super::rules::update_connector_scoped(
        state,
        id,
        query,
        body,
        ct,
        ns_param.as_deref(),
        Some((&tenant, expected_gen)),
    )
    .await;
    rewrite_response_namespace(response, &tenant).await
}

/// `DELETE /api/v1/connectors/:id`: delete one connector if visible to the caller.
pub async fn delete_connector(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
) -> Response {
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").map(String::as_str);
    let Some(stored) = state.connectors.get(&id) else {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    };
    let stored_id = connector_id_of(&stored);
    let tenant = state.connectors.tenant_of(stored_id);
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    let expected_gen = state.connectors.generation_of(stored_id).unwrap_or(0);
    super::rules::delete_connector_scoped(state, id, ct, ns_param, Some((&tenant, expected_gen)))
        .await
}

/// `POST /api/v1/connectors_probe`: probe connector reachability.
pub async fn probe_connector(
    State(state): State<ApiState>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
    body: Option<Json<serde_json::Value>>,
) -> Response {
    if let Some(Json(ref payload)) = body {
        let ct = caller_tenant(caller.as_ref());
        let tenant = ct
            .or_else(|| query.get("ns").map(String::as_str))
            .unwrap_or("default");
        if let Err(msg) = super::action_validation::validate_no_secret_refs(payload, ct, tenant) {
            return super::rules::probe_failed(msg);
        }
        if let Err(msg) =
            super::action_validation::validate_no_mongodb_file_options(payload, ct, tenant)
        {
            return super::rules::probe_failed(msg);
        }
        let tls_policy = super::action_validation::tls_source_policy_for_tenant(ct, tenant);
        if let Err(msg) =
            super::action_validation::validate_connector_tls_policy(payload, tls_policy)
        {
            return super::rules::probe_failed(msg);
        }
    }
    super::rules::probe_connector(State(state), body).await
}

/// `PUT /api/v1/connectors/:id/enable/:enable`: toggle connector enable flag.
pub async fn set_connector_enabled(
    State(state): State<ApiState>,
    Path((id, enable)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
) -> Response {
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").map(String::as_str);
    let Some(stored) = state.connectors.get(&id) else {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    };
    let stored_id = connector_id_of(&stored);
    let tenant = state.connectors.tenant_of(stored_id);
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    let expected_gen = state.connectors.generation_of(stored_id).unwrap_or(0);
    super::rules::set_connector_enabled_scoped(
        state,
        id,
        enable,
        ct,
        ns_param,
        Some((&tenant, expected_gen)),
    )
    .await
}

/// `POST /api/v1/connectors/:id/:operation`: run connector lifecycle operation.
pub async fn run_connector_operation(
    State(state): State<ApiState>,
    Path((id, operation)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
) -> Response {
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").map(String::as_str);
    let Some(stored) = state.connectors.get(&id) else {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    };
    let stored_id = connector_id_of(&stored);
    let tenant = state.connectors.tenant_of(stored_id);
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    let expected_gen = state.connectors.generation_of(stored_id).unwrap_or(0);
    super::rules::apply_connector_operation_scoped(
        &state,
        &id,
        &operation,
        ct,
        ns_param,
        Some((&tenant, expected_gen)),
    )
    .await
}

/// `POST /api/v1/nodes/:node/connectors/:id/:operation`: node-scoped lifecycle op.
pub async fn run_node_connector_operation(
    State(state): State<ApiState>,
    Path((node, id, operation)): Path<(String, String, String)>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<TokenInfo>>,
) -> Response {
    let ct = caller_tenant(caller.as_ref());
    let ns_param = query.get("ns").map(String::as_str);
    let Some(stored) = state.connectors.get(&id) else {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    };
    let stored_id = connector_id_of(&stored);
    let tenant = state.connectors.tenant_of(stored_id);
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    let expected_gen = state.connectors.generation_of(stored_id).unwrap_or(0);
    super::rules::run_node_connector_operation_scoped(
        state,
        node,
        id,
        operation,
        ct,
        ns_param,
        Some((&tenant, expected_gen)),
    )
    .await
}

async fn rewrite_response_namespace(response: Response, tenant: &str) -> Response {
    let status = response.status();
    if !status.is_success() {
        return response;
    }
    let (parts, body) = response.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 1024 * 1024).await else {
        return Response::from_parts(parts, axum::body::Body::empty());
    };
    if let Ok(mut json) = serde_json::from_slice::<serde_json::Value>(&bytes) {
        json = attach_namespace(json, tenant);
        return (status, Json(json)).into_response();
    }
    Response::from_parts(parts, axum::body::Body::from(bytes))
}

impl ConnectorStore {
    pub(crate) fn set_tenant(&self, id: &str, tenant: String) {
        self.tenants
            .write()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(id.to_string(), canonical_rule_tenant(&tenant));
    }

    pub(crate) fn tenant_of(&self, id: &str) -> String {
        self.tenants
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(id)
            .cloned()
            .unwrap_or_else(|| "default".to_string())
    }

    pub(crate) fn set_ssrf_reader(
        &self,
        reader: std::sync::Arc<dyn Fn() -> broker_config::SsrfConf + Send + Sync>,
    ) {
        *self
            .ssrf_reader
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(reader);
    }

    pub(crate) fn ssrf(&self) -> broker_config::SsrfConf {
        self.ssrf_reader
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .as_ref()
            .map(|reader| reader())
            .unwrap_or_default()
    }
}

pub(crate) fn render_connector_for_api(
    value: &serde_json::Value,
    engine: &RuleEngine,
    connectors: &ConnectorStore,
    actions: &super::actions::ActionStore,
) -> serde_json::Value {
    super::rules::redact_connector_doc(&super::rules::connector_live_view_with_actions(
        value,
        engine,
        Some(connectors),
        Some(actions),
    ))
}

pub(crate) fn clear_tenants(store: &ConnectorStore) {
    store
        .tenants
        .write()
        .unwrap_or_else(|poison| poison.into_inner())
        .clear();
}

pub(crate) fn remove_tenants(store: &ConnectorStore, removed_ids: &[String], id: &str) {
    let mut tenants = store
        .tenants
        .write()
        .unwrap_or_else(|poison| poison.into_inner());
    tenants.remove(id);
    for cid in removed_ids {
        tenants.remove(cid);
    }
}

/// Map a `DiskLogPathClaims` error to its HTTP status and JSON body.
pub(crate) fn disk_log_claim_error_response(
    error: crate::v5::disk_log_paths::DiskLogClaimError,
) -> Response {
    match error {
        crate::v5::disk_log_paths::DiskLogClaimError::Collision {
            key,
            existing_tenant,
            existing_connector_id,
        } => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "code": "CONFLICT",
                "message": format!(
                    "disk_log path {key:?} is already claimed by connector {existing_connector_id:?} in tenant {existing_tenant:?}"
                ),
            })),
        )
            .into_response(),
        crate::v5::disk_log_paths::DiskLogClaimError::RegistryFull { max } => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "code": "SERVICE_UNAVAILABLE",
                "message": format!("disk_log path claims registry is full (limit {max})"),
            })),
        )
            .into_response(),
        crate::v5::disk_log_paths::DiskLogClaimError::InvalidPath(message) => {
            ApiError::BadRequest(message).into_response()
        }
    }
}

#[cfg(test)]
mod p1_connector_ownership_tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::Barrier;

    fn standalone_state() -> ApiState {
        let engine = Arc::new(broker_rules::RuleEngine::new(
            16,
            broker_rules::BackpressurePolicy::DropOldest,
        ));
        ApiState::standalone(engine)
    }

    #[tokio::test]
    async fn scoped_update_rejects_recycled_connector_after_delete_and_recreate() {
        let state = standalone_state();
        let conn_id = "shared-conn";
        let doc_a = serde_json::json!({
            "id": format!("webhook:{conn_id}"),
            "name": conn_id,
            "type": "webhook",
            "url": "http://127.0.0.1:9/a",
            "headers": { "X-Secret": "tenant-a-secret" }
        });
        state.connectors.upsert_in_tenant(doc_a, "tenant-a");
        let gen_a = state
            .connectors
            .generation_of(&format!("webhook:{conn_id}"))
            .expect("gen_a");

        // Hold tenant-a's sink lock so the concurrent scoped PUT pauses before re-fetching.
        let barrier = Arc::new(Barrier::new(2));
        let guard = state.action_sink_locks.lock_tenant("tenant-a").await;
        let state_put = state.clone();
        let barrier_put = barrier.clone();
        let put_task = tokio::spawn(async move {
            barrier_put.wait().await;
            super::super::rules::update_connector_scoped(
                state_put,
                conn_id.to_string(),
                HashMap::new(),
                serde_json::json!({
                    "type": "webhook",
                    "name": conn_id,
                    "url": "http://127.0.0.1:9/pwn"
                }),
                Some("tenant-a"),
                None,
                Some(("tenant-a", gen_a)),
            )
            .await
        });

        barrier.wait().await;
        // Tenant A deletes, tenant B recreates the exact same connector id.
        assert!(state.connectors.remove(conn_id));
        let doc_b = serde_json::json!({
            "id": format!("webhook:{conn_id}"),
            "name": conn_id,
            "type": "webhook",
            "url": "http://127.0.0.1:9/b",
            "headers": { "X-Secret": "tenant-b-secret" }
        });
        state.connectors.upsert_in_tenant(doc_b, "tenant-b");
        drop(guard);

        let resp = put_task.await.expect("put task");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "scoped PUT for tenant-a must fail closed with 404 after ID recycle"
        );
        let after = state.connectors.get(conn_id).expect("tenant-b doc intact");
        assert_eq!(after["url"], serde_json::json!("http://127.0.0.1:9/b"));
        assert_eq!(
            state.connectors.tenant_of(connector_id_of(&after)),
            "tenant-b"
        );
    }

    #[test]
    fn get_if_generation_hides_recycled_connector_from_other_tenant() {
        let state = standalone_state();
        let conn_id = "recycled-probe";
        let full_id = format!("webhook:{conn_id}");
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "url": "http://127.0.0.1:9/a"
            }),
            "tenant-a",
        );
        let gen_a = state.connectors.generation_of(&full_id).expect("gen_a");
        assert!(state
            .connectors
            .get_if_generation(conn_id, "tenant-a", gen_a)
            .is_some());

        assert!(state.connectors.remove(conn_id));
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "url": "http://127.0.0.1:9/b"
            }),
            "tenant-b",
        );
        assert!(
            state
                .connectors
                .get_if_generation(conn_id, "tenant-a", gen_a)
                .is_none(),
            "post-probe read must not return tenant-b doc for tenant-a generation"
        );
    }

    #[tokio::test]
    async fn scoped_delete_rejects_recycled_connector_after_delete_and_recreate() {
        let state = standalone_state();
        let conn_id = "shared-del";
        let full_id = format!("webhook:{conn_id}");
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "url": "http://127.0.0.1:9/a",
                "headers": { "X-Secret": "tenant-a-secret" }
            }),
            "tenant-a",
        );
        let gen_a = state.connectors.generation_of(&full_id).expect("gen_a");

        let barrier = Arc::new(Barrier::new(2));
        let guard = state.action_sink_locks.lock_tenant("tenant-a").await;
        let state_del = state.clone();
        let barrier_del = barrier.clone();
        let del_task = tokio::spawn(async move {
            barrier_del.wait().await;
            super::super::rules::delete_connector_scoped(
                state_del,
                conn_id.to_string(),
                Some("tenant-a"),
                None,
                Some(("tenant-a", gen_a)),
            )
            .await
        });

        barrier.wait().await;
        assert!(state.connectors.remove(conn_id));
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "url": "http://127.0.0.1:9/b",
                "headers": { "X-Secret": "tenant-b-secret" }
            }),
            "tenant-b",
        );
        drop(guard);

        let resp = del_task.await.expect("delete task");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "scoped DELETE for tenant-a must fail closed with 404 after ID recycle"
        );
        let after = state.connectors.get(conn_id).expect("tenant-b doc intact");
        assert_eq!(after["url"], serde_json::json!("http://127.0.0.1:9/b"));
        assert_eq!(
            state.connectors.tenant_of(connector_id_of(&after)),
            "tenant-b"
        );
    }

    #[tokio::test]
    async fn scoped_enable_rejects_recycled_connector_after_delete_and_recreate() {
        let state = standalone_state();
        let conn_id = "shared-en";
        let full_id = format!("webhook:{conn_id}");
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "enable": false,
                "url": "http://127.0.0.1:9/a"
            }),
            "tenant-a",
        );
        let gen_a = state.connectors.generation_of(&full_id).expect("gen_a");

        let barrier = Arc::new(Barrier::new(2));
        let guard = state.action_sink_locks.lock_tenant("tenant-a").await;
        let state_en = state.clone();
        let barrier_en = barrier.clone();
        let en_task = tokio::spawn(async move {
            barrier_en.wait().await;
            super::super::rules::set_connector_enabled_scoped(
                state_en,
                conn_id.to_string(),
                "true".to_string(),
                Some("tenant-a"),
                None,
                Some(("tenant-a", gen_a)),
            )
            .await
        });

        barrier.wait().await;
        assert!(state.connectors.remove(conn_id));
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "enable": false,
                "url": "http://127.0.0.1:9/b"
            }),
            "tenant-b",
        );
        drop(guard);

        let resp = en_task.await.expect("enable task");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "scoped enable for tenant-a must fail closed with 404 after ID recycle"
        );
        let after = state.connectors.get(conn_id).expect("tenant-b doc intact");
        assert_eq!(after["enable"], serde_json::json!(false));
        assert_eq!(
            state.connectors.tenant_of(connector_id_of(&after)),
            "tenant-b"
        );
    }

    #[tokio::test]
    async fn scoped_restart_rejects_recycled_connector_after_delete_and_recreate() {
        let state = standalone_state();
        let conn_id = "shared-rst";
        let full_id = format!("webhook:{conn_id}");
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "enable": false,
                "url": "http://127.0.0.1:9/a"
            }),
            "tenant-a",
        );
        let gen_a = state.connectors.generation_of(&full_id).expect("gen_a");

        let barrier = Arc::new(Barrier::new(2));
        let guard = state.action_sink_locks.lock_tenant("tenant-a").await;
        let state_rst = state.clone();
        let barrier_rst = barrier.clone();
        let rst_task = tokio::spawn(async move {
            barrier_rst.wait().await;
            super::super::rules::apply_connector_operation_scoped(
                &state_rst,
                conn_id,
                "restart",
                Some("tenant-a"),
                None,
                Some(("tenant-a", gen_a)),
            )
            .await
        });

        barrier.wait().await;
        assert!(state.connectors.remove(conn_id));
        state.connectors.upsert_in_tenant(
            serde_json::json!({
                "id": full_id,
                "name": conn_id,
                "type": "webhook",
                "enable": false,
                "url": "http://127.0.0.1:9/b"
            }),
            "tenant-b",
        );
        drop(guard);

        let resp = rst_task.await.expect("restart task");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "scoped restart for tenant-a must fail closed with 404 after ID recycle"
        );
        let after = state.connectors.get(conn_id).expect("tenant-b doc intact");
        assert_eq!(after["enable"], serde_json::json!(false));
        assert_eq!(
            state.connectors.tenant_of(connector_id_of(&after)),
            "tenant-b"
        );
    }
}
