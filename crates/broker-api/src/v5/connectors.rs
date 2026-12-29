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
    let mut rows: Vec<serde_json::Value> = state
        .connectors
        .snapshot()
        .iter()
        .filter(|body| {
            let tenant = state.connectors.tenant_of(connector_id_of(body));
            tenant_visible(&tenant, ct, ns_param) && (!only_global || tenant == "default")
        })
        .map(|body| {
            let tenant = state.connectors.tenant_of(connector_id_of(body));
            let view = render_connector_for_api(body, &state.engine);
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
    let view = render_connector_for_api(&stored, &state.engine);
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
    let ns_param = query.get("ns").map(String::as_str);
    let Some(stored) = state.connectors.get(&id) else {
        return super::rules::update_connector(State(state), Path(id), Query(query), Json(body))
            .await;
    };
    let tenant = state.connectors.tenant_of(connector_id_of(&stored));
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    let mut body = body;
    broker_config::secrets::restore_masked_secrets(&mut body, &stored);
    super::action_validation::preserve_omitted_ssl_keyfile(&mut body, &stored);
    let tls_policy = super::action_validation::tls_source_policy_for_tenant(ct, &tenant);
    if let Err(msg) = super::action_validation::validate_connector_tls_policy(&body, tls_policy) {
        return ApiError::BadRequest(msg).into_response();
    }
    let response =
        super::rules::update_connector(State(state), Path(id), Query(query), Json(body)).await;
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
    let tenant = state.connectors.tenant_of(connector_id_of(&stored));
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    super::rules::delete_connector(State(state), Path(id), ct, ns_param).await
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
        let tls_policy = super::action_validation::tls_source_policy_for_tenant(ct, tenant);
        if let Err(msg) =
            super::action_validation::validate_connector_tls_policy(payload, tls_policy)
        {
            return ApiError::BadRequest(msg).into_response();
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
    let tenant = state.connectors.tenant_of(connector_id_of(&stored));
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    super::rules::set_connector_enabled(State(state), Path((id, enable))).await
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
    let tenant = state.connectors.tenant_of(connector_id_of(&stored));
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    super::rules::run_connector_operation(State(state), Path((id, operation))).await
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
    let tenant = state.connectors.tenant_of(connector_id_of(&stored));
    if !tenant_visible(&tenant, ct, ns_param) {
        return ApiError::NotFound(format!("connector {id:?} not found")).into_response();
    }
    super::rules::run_node_connector_operation(State(state), Path((node, id, operation))).await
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
) -> serde_json::Value {
    super::rules::redact_connector_doc(&super::rules::connector_live_view(value, engine))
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
