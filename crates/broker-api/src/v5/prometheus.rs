//! Exporter settings and text exposition for the v5 management API.
//!
//! Covers `GET /prometheus` (stored settings read), `PUT /prometheus`
//! (validated settings replace) and `GET /prometheus/*` (text
//! exposition of the same true counters as `GET /metrics` and
//! `GET /stats`). Reads cost one snapshot per request. Writes validate
//! fully before anything applies, then persist through the config
//! registry. Publish and deliver never touch this module.
//!
//! Store bounds (stated here and enforced by the types): one settings
//! struct (a few dozen small strings, each capped by
//! [`broker_config::MAX_PROMETHEUS_TEXT_LEN`]) plus at most
//! [`broker_config::MAX_PROMETHEUS_HEADERS`] header entries. The
//! exposition renders one line per documented key from a single
//! snapshot, so one scrape cannot balloon management memory.
//!
//! The broker stores the settings and serves the exposition from live
//! counters. It runs no push client: `push_gateway.enable` only stores
//! the operator intent. Query key `ns` applies a namespace filter on
//! `GET /prometheus/namespaced_stats` and `GET /prometheus/data_integration`.
//! Query keys `mode` and `only_global` are accepted and ignored: one node
//! holds every counter, so each mode reads the same values.

use std::sync::Arc;

use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Extension, Json,
};
use bytes::Bytes;
use serde::Deserialize;

use broker_config::{
    ConfigRegistry, PrometheusCollector, PrometheusConf, PrometheusPushGatewayConf,
};

use crate::admin_users::AdminRole;
use crate::api_auth::resolve_credentials;
use crate::v5::auth::TokenInfo;
use crate::ApiState;

/// Stored exporter settings behind one short lock plus the registry.
///
/// The kernel shares the same instance through `ApiState`, so reads
/// observe the persisted settings from boot. Management-plane only.
pub struct PrometheusStore {
    inner: std::sync::RwLock<PrometheusConf>,
    registry: std::sync::RwLock<Option<Arc<ConfigRegistry>>>,
    save_lock: std::sync::Mutex<()>,
}

impl PrometheusStore {
    /// Default settings with no registry (memory-only until seeded).
    pub fn new() -> Self {
        Self {
            inner: std::sync::RwLock::new(PrometheusConf::default()),
            registry: std::sync::RwLock::new(None),
            save_lock: std::sync::Mutex::new(()),
        }
    }

    /// Seed from the registry snapshot and persist later mutations.
    pub fn from_registry(registry: &Arc<ConfigRegistry>) -> Self {
        let store = Self::new();
        store.seed_from_registry(registry);
        store
    }

    /// Attach the registry and replace the current settings with its
    /// snapshot, in place on the same instance.
    pub fn seed_from_registry(&self, registry: &Arc<ConfigRegistry>) {
        *self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            registry.snapshot().prometheus.clone();
        *self
            .registry
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::clone(registry));
    }

    /// Snapshot the current settings.
    pub fn get(&self) -> PrometheusConf {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Replace the settings after full validation, then persist. The
    /// caller validates first; this only swaps and runs the commit.
    fn replace(&self, next: PrometheusConf) -> Result<PrometheusConf, broker_config::ConfigError> {
        *self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = next.clone();
        self.persist()?;
        Ok(next)
    }

    /// Commit the stored root and atomically save it. Any commit or
    /// save failure surfaces so callers answer 500 and the loss is
    /// never silent. Stores without a registry stay memory-only.
    fn persist(&self) -> Result<(), broker_config::ConfigError> {
        let registry = self
            .registry
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let Some(registry) = registry else {
            return Ok(());
        };
        let _guard = self
            .save_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let conf = self.get();
        registry.commit_prometheus(conf)?;
        registry.save()?;
        Ok(())
    }
}

impl Default for PrometheusStore {
    fn default() -> Self {
        Self::new()
    }
}

fn collector_name(value: &PrometheusCollector) -> &'static str {
    match value {
        PrometheusCollector::Enabled => "enabled",
        PrometheusCollector::Disabled => "disabled",
    }
}

/// Render the stored settings in the documented recommend shape. The
/// limiter object appears only while a limit is stored; every other
/// documented field is always present.
fn settings_json(conf: &PrometheusConf) -> serde_json::Value {
    let collectors = &conf.collectors;
    let gateway = &conf.push_gateway;
    let mut body = serde_json::json!({
        "collectors": {
            "mnesia": collector_name(&collectors.mnesia),
            "vm_dist": collector_name(&collectors.vm_dist),
            "vm_memory": collector_name(&collectors.vm_memory),
            "vm_msacc": collector_name(&collectors.vm_msacc),
            "vm_statistics": collector_name(&collectors.vm_statistics),
            "vm_system_info": collector_name(&collectors.vm_system_info),
        },
        "enable_basic_auth": conf.enable_basic_auth,
        "latency_buckets": conf.latency_buckets,
        "push_gateway": {
            "enable": gateway.enable,
            "headers": gateway.headers,
            "interval": gateway.interval,
            "job_name": gateway.job_name,
            "method": gateway.method,
            "url": gateway.url,
        },
    });
    if let Some(limiter) = &conf.namespaced_metrics_limiter {
        let entry = match &limiter.rate {
            Some(rate) => serde_json::json!({"rate": rate}),
            None => serde_json::json!({}),
        };
        if let Some(object) = body.as_object_mut() {
            object.insert("namespaced_metrics_limiter".to_string(), entry);
        }
    }
    body
}

/// `GET /prometheus`: the stored exporter settings in the documented
/// recommend shape. Always 200. Management-plane only: one small
/// snapshot clone per request.
pub async fn get_prometheus(State(state): State<ApiState>) -> Response {
    (StatusCode::OK, Json(settings_json(&state.prometheus.get()))).into_response()
}

fn bad_request(reason: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "code": "BAD_REQUEST",
            "message": reason,
        })),
    )
        .into_response()
}

/// Map a store persistence failure onto a 500: the in-memory mutation
/// applied but the commit or atomic save failed, so the loss must never
/// be silent.
fn persist_error(error: broker_config::ConfigError) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({
            "code": "INTERNAL_ERROR",
            "message": format!("cannot persist exporter settings: {error}"),
        })),
    )
        .into_response()
}

/// Legacy collector keys with their target field, in file order.
const LEGACY_COLLECTORS: [(&str, &str); 6] = [
    ("mnesia_collector", "mnesia"),
    ("vm_dist_collector", "vm_dist"),
    ("vm_memory_collector", "vm_memory"),
    ("vm_msacc_collector", "vm_msacc"),
    ("vm_statistics_collector", "vm_statistics"),
    ("vm_system_info_collector", "vm_system_info"),
];

/// True while the body carries at least one legacy-only key. The
/// top-level `headers`, `interval` and `job_name` keys exist only in
/// the legacy shape; the recommend shape nests them in `push_gateway`.
fn has_legacy_keys(obj: &serde_json::Map<String, serde_json::Value>) -> bool {
    [
        "enable",
        "push_gateway_server",
        "headers",
        "interval",
        "job_name",
    ]
    .iter()
    .any(|key| obj.contains_key(*key))
        || LEGACY_COLLECTORS
            .iter()
            .any(|(key, _)| obj.contains_key(*key))
}

/// True while the body carries at least one recommend key.
fn has_recommend_keys(obj: &serde_json::Map<String, serde_json::Value>) -> bool {
    [
        "collectors",
        "enable_basic_auth",
        "push_gateway",
        "latency_buckets",
        "namespaced_metrics_limiter",
    ]
    .iter()
    .any(|key| obj.contains_key(*key))
}

fn parse_collector(field: &str, raw: &serde_json::Value) -> Result<PrometheusCollector, String> {
    match raw.as_str() {
        Some("enabled") => Ok(PrometheusCollector::Enabled),
        Some("disabled") => Ok(PrometheusCollector::Disabled),
        _ => Err(format!(
            "field `collectors.{field}` must be `enabled` or `disabled`"
        )),
    }
}

fn parse_text(field: &str, raw: &serde_json::Value) -> Result<String, String> {
    raw.as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("field `{field}` must be a string"))
}

/// Apply the recommend fields present in `obj` onto `next`. Missing
/// fields keep their values. Unknown fields are ignored.
fn apply_recommend(
    obj: &serde_json::Map<String, serde_json::Value>,
    next: &mut PrometheusConf,
) -> Result<(), String> {
    if let Some(raw) = obj.get("collectors") {
        let map = raw
            .as_object()
            .ok_or_else(|| "field `collectors` must be an object".to_string())?;
        for (field, slot) in [
            ("mnesia", &mut next.collectors.mnesia),
            ("vm_dist", &mut next.collectors.vm_dist),
            ("vm_memory", &mut next.collectors.vm_memory),
            ("vm_msacc", &mut next.collectors.vm_msacc),
            ("vm_statistics", &mut next.collectors.vm_statistics),
            ("vm_system_info", &mut next.collectors.vm_system_info),
        ] {
            if let Some(raw) = map.get(field) {
                *slot = parse_collector(field, raw)?;
            }
        }
    }
    if let Some(raw) = obj.get("enable_basic_auth") {
        next.enable_basic_auth = raw
            .as_bool()
            .ok_or_else(|| "field `enable_basic_auth` must be a boolean".to_string())?;
    }
    if let Some(raw) = obj.get("latency_buckets") {
        next.latency_buckets = parse_text("latency_buckets", raw)?;
    }
    if let Some(raw) = obj.get("push_gateway") {
        let map = raw
            .as_object()
            .ok_or_else(|| "field `push_gateway` must be an object".to_string())?;
        apply_push_gateway(map, &mut next.push_gateway)?;
    }
    if let Some(raw) = obj.get("namespaced_metrics_limiter") {
        if raw.is_null() {
            next.namespaced_metrics_limiter = None;
        } else {
            let map = raw.as_object().ok_or_else(|| {
                "field `namespaced_metrics_limiter` must be an object or null".to_string()
            })?;
            let rate = match map.get("rate") {
                None => None,
                Some(raw) => Some(parse_text("namespaced_metrics_limiter.rate", raw)?),
            };
            next.namespaced_metrics_limiter =
                Some(broker_config::PrometheusRateLimiterConf { rate });
        }
    }
    Ok(())
}

/// Apply the push target fields present in `map`. Missing fields keep
/// their values. Unknown fields are ignored.
fn apply_push_gateway(
    map: &serde_json::Map<String, serde_json::Value>,
    next: &mut PrometheusPushGatewayConf,
) -> Result<(), String> {
    if let Some(raw) = map.get("enable") {
        next.enable = raw
            .as_bool()
            .ok_or_else(|| "field `push_gateway.enable` must be a boolean".to_string())?;
    }
    if let Some(raw) = map.get("headers") {
        let headers = raw
            .as_object()
            .ok_or_else(|| "field `push_gateway.headers` must be an object".to_string())?;
        let mut parsed = std::collections::BTreeMap::new();
        for (key, value) in headers {
            let text = value
                .as_str()
                .ok_or_else(|| format!("field `push_gateway.headers.{key}` must be a string"))?;
            parsed.insert(key.clone(), text.to_string());
        }
        next.headers = parsed;
    }
    for (field, slot) in [
        ("interval", &mut next.interval),
        ("job_name", &mut next.job_name),
        ("method", &mut next.method),
        ("url", &mut next.url),
    ] {
        if let Some(raw) = map.get(field) {
            *slot = parse_text(&format!("push_gateway.{field}"), raw)?;
        }
    }
    Ok(())
}

/// Apply the legacy fields present in `obj` onto `next`, mapped onto
/// the recommend shape. Missing fields keep their values.
fn apply_legacy(
    obj: &serde_json::Map<String, serde_json::Value>,
    next: &mut PrometheusConf,
) -> Result<(), String> {
    if let Some(raw) = obj.get("enable") {
        next.push_gateway.enable = raw
            .as_bool()
            .ok_or_else(|| "field `enable` must be a boolean".to_string())?;
    }
    if let Some(raw) = obj.get("headers") {
        let headers = raw
            .as_object()
            .ok_or_else(|| "field `headers` must be an object".to_string())?;
        let mut parsed = std::collections::BTreeMap::new();
        for (key, value) in headers {
            let text = value
                .as_str()
                .ok_or_else(|| format!("field `headers.{key}` must be a string"))?;
            parsed.insert(key.clone(), text.to_string());
        }
        next.push_gateway.headers = parsed;
    }
    if let Some(raw) = obj.get("interval") {
        next.push_gateway.interval = parse_text("interval", raw)?;
    }
    if let Some(raw) = obj.get("job_name") {
        next.push_gateway.job_name = parse_text("job_name", raw)?;
    }
    if let Some(raw) = obj.get("push_gateway_server") {
        next.push_gateway.url = parse_text("push_gateway_server", raw)?;
    }
    // Legacy collector switches map one-to-one onto the recommend
    // switches. Fields absent from the body keep their stored values.
    for (key, field) in LEGACY_COLLECTORS {
        let Some(raw) = obj.get(key) else {
            continue;
        };
        let value = parse_collector(key, raw)?;
        match field {
            "mnesia" => next.collectors.mnesia = value,
            "vm_dist" => next.collectors.vm_dist = value,
            "vm_memory" => next.collectors.vm_memory = value,
            "vm_msacc" => next.collectors.vm_msacc = value,
            "vm_statistics" => next.collectors.vm_statistics = value,
            _ => next.collectors.vm_system_info = value,
        }
    }
    Ok(())
}

/// `PUT /prometheus`: validated settings replace, answered in the
/// documented recommend shape.
///
/// The body is one JSON object in either documented shape (recommend or
/// legacy); a mix of both fails closed. Each present field is validated
/// before anything applies, so one bad field rejects the whole write
/// and leaves the stored values untouched. Missing fields keep their
/// values; unknown fields are ignored. An empty object reads back the
/// current values. Management-plane only.
pub async fn put_prometheus(State(state): State<ApiState>, body: Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => return bad_request(format!("invalid exporter body: {error}")),
    };
    let obj = match value.as_object() {
        Some(obj) => obj,
        None => return bad_request("exporter body must be a JSON object".to_string()),
    };
    let legacy = has_legacy_keys(obj);
    let recommend = has_recommend_keys(obj);
    if legacy && recommend {
        return bad_request(
            "exporter body mixes the recommend and legacy shapes; send one".to_string(),
        );
    }
    if !legacy && !recommend && !obj.is_empty() {
        return bad_request("exporter body matches neither documented shape".to_string());
    }
    let mut next = state.prometheus.get();
    let parsed = if legacy {
        apply_legacy(obj, &mut next)
    } else {
        apply_recommend(obj, &mut next)
    };
    if let Err(reason) = parsed {
        return bad_request(reason);
    }
    if let Err(error) = next.validate() {
        return bad_request(error.to_string());
    }
    match state.prometheus.replace(next.clone()) {
        Ok(_) => (StatusCode::OK, Json(settings_json(&next))).into_response(),
        Err(error) => persist_error(error),
    }
}

/// Accepted exposition query: every key is optional and ignored. One
/// node holds every counter, so each mode reads the same values.
#[derive(Deserialize, Default)]
pub struct PrometheusQuery {
    /// Exposition mode (`node`, `all_nodes_aggregated` or
    /// `all_nodes_unaggregated`). Accepted and ignored.
    #[serde(default)]
    pub mode: Option<String>,
    /// Namespace filter for the data-integration exposition. Accepted
    /// and ignored.
    #[serde(default)]
    pub ns: Option<String>,
    /// Global-only switch for the data-integration exposition.
    /// Accepted and ignored. Text on purpose: a malformed value must
    /// never fail the scrape; unknown query keys are ignored.
    #[serde(default)]
    pub only_global: Option<String>,
}

/// One exposition line: the documented JSON key, its Prometheus name
/// and its value. Counter keys (monotonic `GET /metrics` rows) render
/// with a `_total` suffix; gauge keys (`GET /stats` rows) render bare.
fn exposition_lines(
    rows: &serde_json::Map<String, serde_json::Value>,
    counter: bool,
) -> Vec<String> {
    let mut names: Vec<&String> = rows.keys().collect();
    names.sort();
    let mut out = Vec::with_capacity(rows.len() * 2);
    for key in names {
        let value = rows[key].as_u64().unwrap_or(0);
        let stem = key.replace('.', "_");
        let name = if counter {
            format!("indramqtt_{stem}_total")
        } else {
            format!("indramqtt_{stem}")
        };
        let kind = if counter { "counter" } else { "gauge" };
        out.push(format!("# TYPE {name} {kind}"));
        out.push(format!("{name} {value}"));
    }
    out
}

/// Shared text exposition for every `GET /prometheus/*` stats route:
/// the same true counters as `GET /metrics` (counters) and
/// `GET /stats` (gauges), one line per key. Management-plane only: two
/// bounded snapshot copies per request; nothing here runs on the
/// per-message path.
fn exposition_body(state: &ApiState) -> String {
    let metrics = super::monitoring::metrics_snapshot_for_exposition(state);
    let stats = super::monitoring::stats_snapshot_for_exposition(state);
    let mut text =
        String::from("# Same true counters as GET /metrics and GET /stats, one line per key.\n");
    for line in exposition_lines(&metrics, true) {
        text.push_str(&line);
        text.push('\n');
    }
    for line in exposition_lines(&stats, false) {
        text.push_str(&line);
        text.push('\n');
    }
    text
}

/// Answer one exposition route with the shared body.
fn exposition_response(state: &ApiState) -> Response {
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        exposition_body(state),
    )
        .into_response()
}

/// Validate that the Accept header does not prefer JSON over text exposition.
fn validate_prometheus_accept(headers: &HeaderMap) -> Option<Response> {
    let accept = headers.get(axum::http::header::ACCEPT)?;
    let Ok(accept_str) = accept.to_str() else {
        return None;
    };
    let mut best_text_q: f32 = -1.0;
    let mut best_json_q: f32 = -1.0;
    for part in accept_str.split(',') {
        let mut segments = part.split(';').map(str::trim);
        let Some(media_range) = segments.next().filter(|s| !s.is_empty()) else {
            continue;
        };
        let mut q: f32 = 1.0;
        for param in segments {
            if let Some((k, v)) = param.split_once('=') {
                if k.trim().eq_ignore_ascii_case("q") {
                    if let Ok(parsed) = v.trim().parse::<f32>() {
                        q = parsed.clamp(0.0, 1.0);
                    }
                }
            }
        }
        let lower = media_range.to_ascii_lowercase();
        if lower == "application/json" {
            best_json_q = best_json_q.max(q);
        } else if lower == "text/plain"
            || lower == "text/*"
            || lower == "*/*"
            || lower == "application/openmetrics-text"
        {
            best_text_q = best_text_q.max(q);
        }
    }
    if best_json_q > 0.0 && best_json_q > best_text_q {
        return Some(
            crate::errors::ApiError::BadRequest(
                "unsupported accept header: application/json".to_string(),
            )
            .into_response(),
        );
    }
    None
}

/// Returns HTTP 401 when basic auth is required but no credentials are
/// present.
fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [("content-type", "application/json")],
        Json(serde_json::json!({
            "code": "UNAUTHORIZED",
            "message": "missing or invalid credentials",
        })),
    )
        .into_response()
}

/// Authorize a namespace-scoped prometheus request.
///
/// Returns `None` when the caller is authorised, or `Some(Response)` with
/// 403 when a namespaced administrator requests a foreign namespace.
fn authorize_namespace(role: &AdminRole, requested_ns: Option<&str>) -> Option<Response> {
    let caller_ns = role.tenant();
    let is_global = matches!(role, AdminRole::Administrator | AdminRole::Viewer);

    if let Some(ns) = requested_ns {
        if !is_global && caller_ns != Some(ns) {
            // Namespaced caller requesting a foreign namespace -> 403.
            return Some(
                (
                    StatusCode::FORBIDDEN,
                    [("content-type", "application/json")],
                    Json(serde_json::json!({
                        "code": "FORBIDDEN",
                        "message": "namespace access denied",
                    })),
                )
                    .into_response(),
            );
        }
    }
    None
}

/// Resolves the set of namespaces to include in the namespaced exposition,
/// applying the caller's namespace scope.
///
/// - Global administrator: all configured namespaces (or just `ns` when
///   the `ns` query parameter is present).
/// - Namespaced administrator/viewer: only their own namespace.
/// - With basic auth disabled and no caller identity: every configured
///   namespace (unauthenticated scrape sees all).
/// - No namespaces configured: empty set.
fn authorized_namespaces(
    state: &ApiState,
    caller_role: Option<&AdminRole>,
    basic_auth_enabled: bool,
) -> Vec<String> {
    let is_global = matches!(
        caller_role,
        Some(AdminRole::Administrator) | Some(AdminRole::Viewer)
    );
    let caller_ns = caller_role.and_then(|r| r.tenant());

    if state.namespaces.is_empty() {
        return Vec::new();
    }

    // With basic auth disabled and no authenticated caller, an
    // unauthenticated scrape sees every configured namespace.
    if !basic_auth_enabled && caller_role.is_none() {
        return state.namespaces.managed_sorted();
    }

    let all: Vec<String> = state.namespaces.managed_sorted();
    match (is_global, caller_ns) {
        (true, _) => all,
        (false, Some(ns)) => {
            if all.contains(&ns.to_string()) {
                vec![ns.to_string()]
            } else {
                Vec::new()
            }
        }
        (false, None) => Vec::new(),
    }
}

/// Per-namespace text exposition body for `GET /prometheus/namespaced_stats`.
///
/// Every sample carries `namespace="<ns>"`. When `filter_ns` is `Some`,
/// only that namespace is included (caller already authorised). When no
/// namespaces exist, the body contains no series lines.
fn namespaced_exposition_body(
    state: &ApiState,
    caller_role: Option<&AdminRole>,
    filter_ns: Option<&str>,
    basic_auth_enabled: bool,
) -> Response {
    let namespaces = authorized_namespaces(state, caller_role, basic_auth_enabled);
    let namespaces = match filter_ns {
        Some(ns) => {
            if namespaces.contains(&ns.to_string()) {
                vec![ns.to_string()]
            } else {
                Vec::new()
            }
        }
        None => namespaces,
    };

    let start_time = state.metrics.start_time_seconds_string();
    let mut text = format!(
        "# Per-tenant metrics, one series per namespace.\n         # HELP process_start_time_seconds Start time of the process since unix epoch in seconds.\n         # TYPE process_start_time_seconds gauge\n         process_start_time_seconds {start_time}\n"
    );
    if namespaces.is_empty() {
        text.push_str(
            "# HELP indramqtt_bytes_received_total Bytes received for tenant namespace.\n\
             # TYPE indramqtt_bytes_received_total counter\n\
             # HELP indramqtt_bytes_sent_total Bytes sent for tenant namespace.\n\
             # TYPE indramqtt_bytes_sent_total counter\n\
             # HELP indramqtt_messages_received_total Messages received for tenant namespace.\n\
             # TYPE indramqtt_messages_received_total counter\n\
             # HELP indramqtt_messages_sent_total Messages sent for tenant namespace.\n\
             # TYPE indramqtt_messages_sent_total counter\n",
        );
        return (
            StatusCode::OK,
            [("content-type", "text/plain; version=0.0.4")],
            text,
        )
            .into_response();
    }

    for ns in &namespaces {
        let bytes_rx = state.metrics.tenant_bytes_received(ns);
        let bytes_tx = state.metrics.tenant_bytes_sent(ns);
        let msgs_rx = state.metrics.tenant_messages_received(ns);
        let msgs_tx = state.metrics.tenant_messages_sent(ns);
        let sessions = state.sessions.active_client_ids_in_tenant(ns).len() as u64;

        text.push_str(&format!(
            "# HELP indramqtt_bytes_received_total Bytes received for tenant namespace.\n\
             # TYPE indramqtt_bytes_received_total counter\n\
             indramqtt_bytes_received_total{{namespace=\"{ns}\"}} {bytes_rx}\n\
             # HELP indramqtt_bytes_sent_total Bytes sent for tenant namespace.\n\
             # TYPE indramqtt_bytes_sent_total counter\n\
             indramqtt_bytes_sent_total{{namespace=\"{ns}\"}} {bytes_tx}\n\
             # HELP indramqtt_messages_received_total Messages received for tenant namespace.\n\
             # TYPE indramqtt_messages_received_total counter\n\
             indramqtt_messages_received_total{{namespace=\"{ns}\"}} {msgs_rx}\n\
             # HELP indramqtt_messages_sent_total Messages sent for tenant namespace.\n\
             # TYPE indramqtt_messages_sent_total counter\n\
             indramqtt_messages_sent_total{{namespace=\"{ns}\"}} {msgs_tx}\n\
             # HELP indramqtt_sessions_count Active sessions for tenant namespace.\n\
             # TYPE indramqtt_sessions_count gauge\n\
             indramqtt_sessions_count{{namespace=\"{ns}\"}} {sessions}\n"
        ));
    }

    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        text,
    )
        .into_response()
}
/// gauges. Always 200 with `text/plain`. Management-plane only.
pub async fn get_prometheus_stats(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Query(_query): Query<PrometheusQuery>,
) -> Response {
    if let Some(rejection) = validate_prometheus_accept(&headers) {
        return rejection;
    }
    exposition_response(&state)
}

/// `GET /prometheus/auth`: same exposition as `/prometheus/stats`. One
/// node holds every counter, so the area split carries no separate
/// values; the route exists so the documented scrape target answers.
pub async fn get_prometheus_auth(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Query(_query): Query<PrometheusQuery>,
) -> Response {
    if let Some(rejection) = validate_prometheus_accept(&headers) {
        return rejection;
    }
    exposition_response(&state)
}

/// `GET /prometheus/data_integration`: own-namespace-only namespaced
/// series after basic auth (401) and namespace authorisation (403) checks.
/// Resolve caller identity (from `require_api_auth` extension or request
/// headers) and enforce namespace isolation on namespaced exposition routes.
/// Even when `enable_basic_auth` is `false`, an authenticated tenant caller
/// must remain scoped to its own namespace.
fn namespaced_stats_response(
    state: &ApiState,
    caller: Option<Extension<TokenInfo>>,
    headers: &HeaderMap,
    query: &PrometheusQuery,
) -> Response {
    let conf = state.prometheus.get();
    let resolved = resolve_credentials(state, headers);
    let caller_role = caller
        .as_ref()
        .map(|Extension(info)| &info.role)
        .or_else(|| resolved.as_ref().map(|id| &id.info.role));

    if conf.enable_basic_auth && caller_role.is_none() {
        return unauthorized_response();
    }

    if let Some(role) = caller_role {
        if let Some(rejection) = authorize_namespace(role, query.ns.as_deref()) {
            return rejection;
        }
    }

    namespaced_exposition_body(
        state,
        caller_role,
        query.ns.as_deref(),
        conf.enable_basic_auth,
    )
}

pub async fn get_prometheus_data_integration(
    State(state): State<ApiState>,
    caller: Option<Extension<TokenInfo>>,
    headers: HeaderMap,
    Query(query): Query<PrometheusQuery>,
) -> Response {
    namespaced_stats_response(&state, caller, &headers, &query)
}

/// `GET /prometheus/message_transformation`: same exposition as
/// `/prometheus/stats`, for the reason above.
pub async fn get_prometheus_message_transformation(
    State(state): State<ApiState>,
    Query(_query): Query<PrometheusQuery>,
) -> Response {
    exposition_response(&state)
}

/// `GET /prometheus/namespaced_stats`: per-namespace text exposition with
/// `namespace="<ns>"` labels on every sample. Enforces basic auth and
/// namespace isolation: global administrators see all namespaces,
/// namespaced administrators see only their own (403 for foreign ns).
/// With basic auth disabled an unauthenticated scrape sees every
/// configured namespace.
pub async fn get_prometheus_namespaced_stats(
    State(state): State<ApiState>,
    caller: Option<Extension<TokenInfo>>,
    headers: HeaderMap,
    Query(query): Query<PrometheusQuery>,
) -> Response {
    namespaced_stats_response(&state, caller, &headers, &query)
}

/// `GET /prometheus/schema_validation`: same exposition as
/// `/prometheus/stats`, for the reason above.
pub async fn get_prometheus_schema_validation(
    State(state): State<ApiState>,
    Query(_query): Query<PrometheusQuery>,
) -> Response {
    exposition_response(&state)
}

/// `GET /prometheus/topic_metrics`: same exposition as
/// `/prometheus/stats`, for the reason above.
pub async fn get_prometheus_topic_metrics(
    State(state): State<ApiState>,
    Query(_query): Query<PrometheusQuery>,
) -> Response {
    exposition_response(&state)
}

/// Prometheus text exposition of raw node counters and gauges.
pub async fn get_prometheus_node(State(state): State<ApiState>) -> Response {
    (
        [("content-type", "text/plain; version=0.0.4")],
        state.metrics.render_prometheus_metrics(),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn standalone_state() -> ApiState {
        let engine = std::sync::Arc::new(broker_rules::RuleEngine::new(
            16,
            broker_rules::BackpressurePolicy::DropOldest,
        ));
        ApiState::standalone(engine)
    }

    async fn read_json(response: Response) -> (StatusCode, serde_json::Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 256 * 1024)
            .await
            .expect("exporter body is small and readable");
        let body: serde_json::Value =
            serde_json::from_slice(&bytes).expect("exporter body is JSON");
        (status, body)
    }

    async fn read_text(response: Response) -> (StatusCode, String, String) {
        let status = response.status();
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("exposition body is small and readable");
        (
            status,
            content_type,
            String::from_utf8(bytes.to_vec()).expect("exposition is UTF-8"),
        )
    }

    fn query() -> Query<PrometheusQuery> {
        Query(PrometheusQuery::default())
    }

    #[tokio::test]
    async fn settings_read_defaults_in_documented_shape() {
        let state = standalone_state();
        let (status, body) = read_json(get_prometheus(State(state)).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["enable_basic_auth"], serde_json::json!(true));
        assert_eq!(
            body["latency_buckets"],
            serde_json::json!("10ms, 100ms, 1s, 5s, 30s")
        );
        for collector in [
            "mnesia",
            "vm_dist",
            "vm_memory",
            "vm_msacc",
            "vm_statistics",
            "vm_system_info",
        ] {
            assert_eq!(
                body["collectors"][collector],
                serde_json::json!("disabled"),
                "collector {collector}"
            );
        }
        assert_eq!(body["push_gateway"]["enable"], serde_json::json!(false));
        assert_eq!(body["push_gateway"]["method"], serde_json::json!("put"));
        assert_eq!(
            body["push_gateway"]["url"],
            serde_json::json!("http://127.0.0.1:9091")
        );
        assert!(body.get("namespaced_metrics_limiter").is_none());
    }

    #[tokio::test]
    async fn settings_replace_round_trips_and_persists() {
        let state = standalone_state();
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "enable_basic_auth": false,
                "latency_buckets": "5ms, 50ms",
                "collectors": {"vm_memory": "enabled"},
                "push_gateway": {
                    "enable": false,
                    "url": "http://push:9091",
                    "method": "post",
                    "interval": "30s",
                    "job_name": "broker",
                    "headers": {"Authorization": "Basic eA=="},
                },
                "namespaced_metrics_limiter": {"rate": "100/s"},
            }))
            .expect("update is JSON"),
        );
        let (status, after) = read_json(put_prometheus(State(state.clone()), body).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(after["enable_basic_auth"], serde_json::json!(false));
        assert_eq!(
            after["collectors"]["vm_memory"],
            serde_json::json!("enabled")
        );
        assert_eq!(after["collectors"]["mnesia"], serde_json::json!("disabled"));
        assert_eq!(after["push_gateway"]["method"], serde_json::json!("post"));
        assert_eq!(
            after["namespaced_metrics_limiter"]["rate"],
            serde_json::json!("100/s")
        );
        // The stored snapshot and the registry agree with the answer.
        assert!(!state.prometheus.get().enable_basic_auth);
        assert_eq!(
            state.config.snapshot().prometheus.push_gateway.method,
            "post".to_string()
        );
        let (status, reread) = read_json(get_prometheus(State(state)).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reread, after);
    }

    #[tokio::test]
    async fn settings_accept_legacy_shape_mapped_onto_recommend() {
        let state = standalone_state();
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "enable": false,
                "interval": "32s",
                "job_name": "legacy-job",
                "push_gateway_server": "http://legacy:9091",
                "mnesia_collector": "enabled",
                "vm_dist_collector": "disabled",
                "vm_memory_collector": "disabled",
                "vm_msacc_collector": "disabled",
                "vm_statistics_collector": "disabled",
                "vm_system_info_collector": "disabled",
                "headers": {"Authorization": "Basic bGVnYWN5"},
            }))
            .expect("legacy body is JSON"),
        );
        let (status, after) = read_json(put_prometheus(State(state.clone()), body).await).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(after["push_gateway"]["enable"], serde_json::json!(false));
        assert_eq!(after["push_gateway"]["interval"], serde_json::json!("32s"));
        assert_eq!(
            after["push_gateway"]["url"],
            serde_json::json!("http://legacy:9091")
        );
        assert_eq!(after["collectors"]["mnesia"], serde_json::json!("enabled"));
        assert_eq!(
            after["collectors"]["vm_dist"],
            serde_json::json!("disabled")
        );
        assert_eq!(after["enable_basic_auth"], serde_json::json!(true));
    }

    #[tokio::test]
    async fn settings_reject_bad_and_mixed_bodies_without_applying() {
        let state = standalone_state();
        for bad in [
            serde_json::json!({"enable_basic_auth": "yes"}),
            serde_json::json!({"collectors": {"mnesia": "sometimes"}}),
            serde_json::json!({"push_gateway": {"enable": true}}),
            serde_json::json!({"enable": true}),
            serde_json::json!({"push_gateway": {"method": "delete"}}),
            serde_json::json!({"push_gateway": {"headers": {"Authorization": 7}}}),
            serde_json::json!({"enable_basic_auth": true, "enable": true}),
            serde_json::json!({"mnesia_collector": "enabled", "collectors": {}}),
            serde_json::json!({"wrong_shape": 1}),
            serde_json::json!([]),
        ] {
            let body = Bytes::from(serde_json::to_vec(&bad).expect("bad body is JSON"));
            let (status, err) = read_json(put_prometheus(State(state.clone()), body).await).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "body {bad} must fail");
            assert_eq!(err["code"], serde_json::json!("BAD_REQUEST"));
        }
        assert!(state.prometheus.get().enable_basic_auth);
        assert!(!state.prometheus.get().push_gateway.enable);
    }

    #[tokio::test]
    async fn exposition_reflects_management_publish_as_text() {
        // Same true counters as the JSON rows, through the broker: one
        // management publish (POST /publish entry) moves the ingress
        // counters, and the exposition renders the true text. No direct
        // counter mutation here. No subscriber matches, so the entry
        // answers 202. The full MQTT proof, with delivery and
        // delayed scheduling, lives in broker-node
        // `ap09_stats_and_metrics_read_true_broker_values`.
        let state = standalone_state();
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "topic": "ap09/prom/one",
                "payload": "hello",
                "qos": 0,
            }))
            .expect("publish body is JSON"),
        );
        let response =
            crate::v5::clients::publish_message(axum::extract::State(state.clone()), body).await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let (status, content_type, text) =
            read_text(get_prometheus_stats(State(state.clone()), HeaderMap::new(), query()).await)
                .await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            content_type.starts_with("text/plain"),
            "scrape answers text, got: {content_type}"
        );
        assert!(text.contains("indramqtt_messages_received_total 1\n"));
        assert!(text.contains("indramqtt_packets_publish_received_total 1\n"));
    }

    #[tokio::test]
    async fn exposition_serves_true_counters_as_text() {
        let state = standalone_state();
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({"enable_basic_auth": false}))
                .expect("update is JSON"),
        );
        let _ = put_prometheus(State(state.clone()), body).await;
        state.metrics.inc_messages_received_by(5);
        state.metrics.inc_bytes_received_by(100);
        state.stats.set_connections(2);
        state.stats.set_retained(1);
        let (status, content_type, text) =
            read_text(get_prometheus_stats(State(state.clone()), HeaderMap::new(), query()).await)
                .await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            content_type.starts_with("text/plain"),
            "scrape answers text, got: {content_type}"
        );
        assert!(text.contains("indramqtt_messages_received_total 5\n"));
        assert!(text.contains("indramqtt_bytes_received_total 100\n"));
        assert!(text.contains("indramqtt_connections_count 2\n"));
        assert!(text.contains("indramqtt_retained_count 1\n"));
        // Every area route except the namespaced exposition and
        // data_integration serves the same true counters: data_integration
        // renders per-namespace series instead of the global snapshot.
        for route in [
            get_prometheus_auth(State(state.clone()), HeaderMap::new(), query()).await,
            get_prometheus_message_transformation(State(state.clone()), query()).await,
            get_prometheus_schema_validation(State(state.clone()), query()).await,
            get_prometheus_topic_metrics(State(state.clone()), query()).await,
        ] {
            let (status, _, area) = read_text(route).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(area, text);
        }

        // The namespaced exposition is text/plain and, with no namespaces
        // configured, carries no tenant series.
        let (ns_status, ns_content_type, ns_text) = read_text(
            get_prometheus_namespaced_stats(State(state.clone()), None, HeaderMap::new(), query())
                .await,
        )
        .await;
        assert_eq!(ns_status, StatusCode::OK);
        assert_eq!(ns_content_type, "text/plain; version=0.0.4");
        assert!(!ns_text.contains("namespace=\""));
    }

    #[test]
    fn serves_after_lock_poison() {
        // A poisoned lock must not stop the store. Reads recover the lock.
        let store = PrometheusStore::new();
        assert!(store.get().enable_basic_auth);
        std::thread::scope(|s| {
            let h = s.spawn(|| {
                let _guard = store.inner.write().unwrap();
                panic!("poison the prometheus lock");
            });
            let _ = h.join();
        });
        assert!(store.get().enable_basic_auth);
    }

    #[tokio::test]
    async fn prometheus_accept_negotiation_respects_q_weights() {
        let state = standalone_state();

        // Explicit q=0 on application/json while preferring text/plain -> 200.
        let mut h1 = HeaderMap::new();
        h1.insert(
            axum::http::header::ACCEPT,
            "text/plain, application/json;q=0".parse().unwrap(),
        );
        let (status1, _, _) =
            read_text(get_prometheus_stats(State(state.clone()), h1, query()).await).await;
        assert_eq!(status1, StatusCode::OK);

        // Higher q on text/plain than application/json -> 200.
        let mut h2 = HeaderMap::new();
        h2.insert(
            axum::http::header::ACCEPT,
            "text/plain;q=0.9, application/json;q=0.5".parse().unwrap(),
        );
        let (status2, _, _) =
            read_text(get_prometheus_stats(State(state.clone()), h2, query()).await).await;
        assert_eq!(status2, StatusCode::OK);

        // Explicit application/json preference -> 400.
        let mut h3 = HeaderMap::new();
        h3.insert(
            axum::http::header::ACCEPT,
            "application/json".parse().unwrap(),
        );
        let (status3, _, _) =
            read_text(get_prometheus_stats(State(state.clone()), h3, query()).await).await;
        assert_eq!(status3, StatusCode::BAD_REQUEST);
    }
}
