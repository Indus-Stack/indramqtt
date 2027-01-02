//! Client sessions, subscription trie inspection, and test publishing for the v5 REST API.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_router::Subscription;
use bytes::Bytes;
use serde::Deserialize;
use std::sync::Arc;

use crate::errors::ApiError;
use crate::pagination::{meta_page, paginate, PageParams};
use crate::ApiState;

/// Documented `GET /clients` filters. Every field is optional; unknown
/// query keys are ignored by the `Query` extractor. `conn_state` holds
/// a documented value (`connected`, `idle` or `disconnected`); any
/// other value fails with 400 `INVALID_PARAMETER`. `tenant` keeps one
/// tenant: an unknown tenant matches no row, never another tenant's row.
#[derive(Deserialize, Default)]
pub struct ClientFilters {
    #[serde(default)]
    pub conn_state: Option<String>,
    #[serde(default)]
    pub clientid: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
}

/// One optional tenant scope for a per-client read (`GET
/// /clients/:clientid` and its subscription list). Absent or empty
/// reads the default tenant first, then the one other tenant that
/// holds the id. A set value reads that tenant only; an unknown
/// tenant misses, never another tenant's session. Two namesakes in
/// two non-default tenants miss, so a bare read never picks another
/// tenant's row; the caller then sets `?tenant=` to select one.
#[derive(Deserialize, Default)]
pub struct TenantScope {
    #[serde(default)]
    pub tenant: Option<String>,
}

/// Resolve one bare client id to its owning tenant plus session.
/// Default tenant first, so old callers keep their shape. Else the
/// one hit in another tenant. No hit or several hits miss, so a bare
/// read never takes another tenant's row. Management-plane only.
fn resolve_bare_client(
    state: &ApiState,
    client_id: &str,
) -> Option<(String, std::sync::Arc<broker_session::Session>)> {
    if let Some(session) = state.sessions.get(client_id) {
        if session.is_detached_expired(broker_session::now_ms()) {
            return None;
        }
        return Some((
            broker_session::tenant::DEFAULT_TENANT_ID.to_string(),
            session,
        ));
    }
    let mut hits = state.sessions.sessions_for_client(client_id);
    hits.retain(|(tenant, s)| {
        tenant.as_str() != broker_session::tenant::DEFAULT_TENANT_ID
            && !s.is_detached_expired(broker_session::now_ms())
    });
    if hits.len() == 1 {
        let (tenant, session) = hits.pop()?;
        return Some((tenant.to_string(), session));
    }
    None
}

/// Resolve one scoped per-client read to its owning tenant plus
/// session. A set scope reads that tenant only. A bare scope uses
/// the bare-id rule above. Management-plane only.
fn resolve_scoped_client(
    state: &ApiState,
    client_id: &str,
    scope: &TenantScope,
) -> Option<(String, std::sync::Arc<broker_session::Session>)> {
    match scope.tenant.as_deref() {
        None | Some("") => resolve_bare_client(state, client_id),
        Some(tenant) => state
            .sessions
            .get_in_tenant(tenant, client_id)
            .filter(|session| !session.is_detached_expired(broker_session::now_ms()))
            .map(|session| (tenant.to_string(), session)),
    }
}

/// Fallback keepalive when the session record is gone.
/// Reason: 0 disables the timer on the wire, so a raced read
/// reports no demand instead of a made-up interval.
/// The read uses it only during a snapshot race.
const MISSING_SESSION_KEEPALIVE_SECS: u16 = 0;

/// Resolve one list filter to the tenant to keep, if any. `None` means
/// no filter (the global list the reference API documents). An empty
/// value also means no filter, so `?tenant=` keeps the current shape.
// TODO(parity): does an empty `tenant` value select the default tenant
// or no filter? The rulebook does not decide the empty-filter policy;
// the current choice keeps no filter so old callers work.
fn list_tenant(filters: &ClientFilters) -> Option<&str> {
    match filters.tenant.as_deref() {
        None => None,
        Some("") => None,
        Some(raw) => Some(raw),
    }
}

/// Resolve the tenant filter of the global subscription list to the
/// tenant to keep, if any. `None` means no filter (the global list the
/// reference API documents). An empty value also means no filter.
fn subscription_list_tenant(query: &SubscriptionsQuery) -> Option<&str> {
    match query.tenant.as_deref() {
        None => None,
        Some("") => None,
        Some(raw) => Some(raw),
    }
}

/// Render one client session in the documented detail shape.
///
/// `mountpoint` carries the owning tenant id (the reference API
/// documents `mountpoint` on the client; the console reads it). The
/// default tenant renders as `default`, its true stored id.
/// `connected_at` is the instant recorded where the session is already
/// being written (creation, reconnect, bind), omitted for sessions that
/// predate timestamp recording rather than substituted. `ip_address`
/// comes from the stored peer address, `proto_ver` from the negotiated
/// version, `clean_start` and `expiry_interval` from the bind, and the
/// counts from the live queues. Fields without a stored value stay
/// omitted, never substituted.
fn client_detail_json(
    client_id: &str,
    tenant: &str,
    session: Option<&std::sync::Arc<broker_session::Session>>,
    is_connected: bool,
    keepalive: u16,
) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(20);
    map.insert("clientid".to_string(), serde_json::Value::from(client_id));
    map.insert("mountpoint".to_string(), serde_json::Value::from(tenant));
    // The API types `username` as a string. Omit the field for
    // an anonymous session, never send null.
    if let Some(name) = session.and_then(|s| s.username.read().clone()) {
        map.insert("username".to_string(), serde_json::Value::from(name));
    }
    map.insert(
        "connected".to_string(),
        serde_json::Value::from(is_connected),
    );
    if let Some(ip) = session.and_then(|s| s.peerhost.read().clone()) {
        map.insert("ip_address".to_string(), serde_json::Value::from(ip));
    }
    if let Some(kx) = session.and_then(|s| s.tls_kx_group.read().clone()) {
        map.insert("tls_kx_group".to_string(), serde_json::Value::from(kx));
    }
    if let Some(pqc) = session.and_then(|s| *s.tls_pqc.read()) {
        map.insert("tls_pqc".to_string(), serde_json::Value::from(pqc));
    }
    map.insert("keepalive".to_string(), serde_json::Value::from(keepalive));
    let proto_ver = session.map(|s| s.protocol_version()).unwrap_or(5);
    let proto_name = if proto_ver == 3 { "MQIsdp" } else { "MQTT" };
    map.insert(
        "proto_name".to_string(),
        serde_json::Value::from(proto_name),
    );
    map.insert("proto_ver".to_string(), serde_json::Value::from(proto_ver));
    let clean_start = session.map(|s| s.clean_start).unwrap_or(true);
    map.insert(
        "clean_start".to_string(),
        serde_json::Value::from(clean_start),
    );
    map.insert("durable".to_string(), serde_json::Value::from(!clean_start));
    // Reason for the value: the CONNECT expiry the session stored.
    if let Some(s) = session {
        map.insert(
            "expiry_interval".to_string(),
            serde_json::Value::from(s.session_expiry()),
        );
    }
    if let Some(ms) = session.and_then(|s| *s.connected_at_ms.read()) {
        map.insert(
            "connected_at".to_string(),
            serde_json::Value::from(crate::v5::retainer::format_rfc3339_ms(ms)),
        );
    }
    // Reason for the value: the detach instant the session stamped.
    // It is valid only while disconnected.
    if !is_connected {
        if let Some(ms) = session.and_then(|s| *s.ended_at_ms.read()) {
            map.insert(
                "disconnected_at".to_string(),
                serde_json::Value::from(crate::v5::retainer::format_rfc3339_ms(ms)),
            );
        }
    }
    // Reason for the value: live QoS 1 downlinks the session tracks.
    if let Some(s) = session {
        map.insert(
            "inflight_cnt".to_string(),
            serde_json::Value::from(s.inflight_total_len() as u64),
        );
    }
    // Reason for the value: live QoS 2 inbound entries the session holds.
    if let Some(s) = session {
        map.insert(
            "awaiting_rel_cnt".to_string(),
            serde_json::Value::from(s.qos2_inbound_len() as u64),
        );
    }
    // Reason for the value: the per-session QoS 2 inbound bound.
    if let Some(s) = session {
        map.insert(
            "awaiting_rel_max".to_string(),
            serde_json::Value::from(s.max_awaiting_rel() as u64),
        );
    }
    // Reason for the value: the per-session QoS 1 window bound.
    if let Some(s) = session {
        map.insert(
            "inflight_max".to_string(),
            serde_json::Value::from(s.max_inflight() as u64),
        );
    }
    map.insert(
        "mqueue_len".to_string(),
        serde_json::Value::from(session.map(|s| s.offline_len()).unwrap_or(0) as u64),
    );
    map.insert(
        "subscriptions_cnt".to_string(),
        serde_json::Value::from(session.map(|s| s.subscriptions.read().len()).unwrap_or(0) as u64),
    );
    map.insert(
        "node".to_string(),
        serde_json::Value::from(crate::node_scope::local_node_name()),
    );
    serde_json::Value::Object(map)
}

pub async fn list_clients(
    State(state): State<ApiState>,
    params: PageParams,
    Query(filters): Query<ClientFilters>,
) -> Response {
    // Tenant-scoped session snapshot over live sessions only. Each live
    // session yields one row keyed by its own `(tenant, client id)`, so
    // the same client id in two tenants renders two rows with two tenant
    // ids. A `tenant` filter keeps that tenant only; an unknown tenant
    // matches no row, never another tenant's row. Without a filter the
    // list stays global, as the reference API documents. Management-plane
    // read only; the snapshot is bounded by the live connection count,
    // with no per-message work and no full scan per message.
    let wanted = list_tenant(&filters);
    let mut keys: Vec<(String, String)> = state
        .sessions
        .active_sessions()
        .iter()
        .map(|session| (session.tenant_id.read().clone(), session.client_id.clone()))
        .collect();
    keys.sort();
    if let Some(tenant) = wanted {
        keys.retain(|(row_tenant, _)| row_tenant.as_str() == tenant);
    }

    // The documented filter accepts only the three named states. Any
    // other value is a client error (400 `INVALID_PARAMETER`).
    if let Some(state_filter) = filters.conn_state.as_deref() {
        if state_filter != "connected" && state_filter != "idle" && state_filter != "disconnected" {
            return ApiError::InvalidParameter(
                "query parameter `conn_state` must be `connected`, `idle` or `disconnected`"
                    .to_string(),
            )
            .into_response();
        }
    }
    // Filter first, then paginate: slicing before filtering would drop
    // matching rows that fall outside the raw page window and report a
    // pre-filter count in `meta`.
    let mut matching: Vec<(String, String, bool)> = Vec::new();
    for (tenant, cid) in keys {
        if let Some(want) = filters.clientid.as_deref() {
            if cid != want {
                continue;
            }
        }
        let is_connected = state
            .sessions
            .get_in_tenant(&tenant, &cid)
            .as_ref()
            .map(|s| *s.connected.read())
            .unwrap_or(false);
        if let Some(state_filter) = filters.conn_state.as_deref() {
            // `idle` names connected sessions: the broker keeps no
            // idle tracking, so idle reads as the connected set.
            let wants_connected = state_filter != "disconnected";
            if wants_connected != is_connected {
                continue;
            }
        }
        matching.push((tenant, cid, is_connected));
    }
    let total = matching.len();
    let page_ids = paginate(&matching, params.page, params.limit);

    let mut data = Vec::new();
    for (tenant, cid, is_connected) in page_ids {
        let session = state.sessions.get_in_tenant(tenant, cid);

        // Use the fallback only during a snapshot race.
        // Reason lives at `MISSING_SESSION_KEEPALIVE_SECS`.
        let keepalive = session
            .as_ref()
            .map(|s| *s.keepalive_secs.read())
            .unwrap_or(MISSING_SESSION_KEEPALIVE_SECS);

        data.push(client_detail_json(
            cid,
            tenant,
            session.as_ref(),
            *is_connected,
            keepalive,
        ));
    }

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "data": data,
            "meta": meta_page(params.page, params.limit, total),
        })),
    )
        .into_response()
}

pub async fn get_client(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    Query(scope): Query<TenantScope>,
) -> Response {
    // Tenant-scoped detail read. A set scope reads that tenant only.
    // A bare id reads the default tenant first, then the one other
    // tenant that holds the id. A miss answers not-found, never
    // another tenant's row.
    let (tenant, session) = match resolve_scoped_client(&state, &client_id, &scope) {
        Some(hit) => hit,
        None => {
            return ApiError::ClientIdNotFound("Client not found".to_string()).into_response();
        }
    };
    let is_connected = *session.connected.read();

    let keepalive = *session.keepalive_secs.read();

    (
        StatusCode::OK,
        Json(client_detail_json(
            &client_id,
            tenant.as_str(),
            Some(&session),
            is_connected,
            keepalive,
        )),
    )
        .into_response()
}

/// Disconnect one client through the single-kick path.
///
/// Copies the bound connection id first so the read guard drops before
/// `unbind_connection` takes the write lock (or the caller deadlocks
/// itself on the session lock). Delivers `ConnClose` to the edge BEFORE
/// tearing down kernel state: the synchronous route hands the frame to
/// the still-registered connection mailbox, so delivery cannot lose a
/// race with the `unregister` below. Both sends are non-blocking and
/// never fail the kick; a dead edge only warns. Returns whether a live
/// connection was closed (false for unknown ids or sessions with nothing
/// live to disconnect) plus the kicked session's taken will, if any: a
/// kick counts as unexpected (MT-05), so the caller fires the taken will
/// into its registration tenant. The detach itself never fires, so the
/// edge's later death notice finds an empty slot and cannot double-fire.
fn kick_one(
    state: &ApiState,
    client_id: &str,
) -> (
    bool,
    Option<(
        std::sync::Arc<broker_session::Session>,
        broker_session::StoredWill,
        u32,
    )>,
) {
    // Bare-id rule: default tenant first, then the one other tenant
    // that holds the id. The detach runs in the owning tenant, so one
    // tenant's kick never drops another tenant's namesake session.
    let (tenant, session) = match resolve_bare_client(state, client_id) {
        Some(hit) => hit,
        None => return (false, None),
    };
    let conn_id = *session.conn_id.read();
    let Some(conn_id) = conn_id else {
        return (false, None);
    };
    let will = session.take_will();
    match brokerlink::BrokerFrame::new(
        brokerlink::OpCode::ConnClose,
        conn_id,
        0,
        Bytes::new(),
        Bytes::new(),
    ) {
        Ok(frame) => {
            state.conns.route(conn_id, frame.clone());
            // Specified kernel→edge close handoff. By the time
            // the forwarder routes this copy the connection is
            // unregistered, so it is dropped there by design; a
            // failed send only warns (forwarder already gone).
            if state.edge_tx.send(frame).is_err() {
                tracing::warn!(
                    client_id = %client_id,
                    conn_id,
                    "kick: edge gone, ConnClose dropped"
                );
            }
        }
        Err(error) => tracing::warn!(
            client_id = %client_id,
            conn_id,
            "kick: cannot build ConnClose frame: {error}"
        ),
    }
    let delay_secs = will
        .as_ref()
        .map_or(0, |w| session.effective_will_delay_secs(w));
    state.conns.unregister(conn_id);
    state
        .sessions
        .unbind_connection_in_tenant(&tenant, client_id, conn_id);
    (true, will.map(|w| (session, w, delay_secs)))
}

pub async fn kick_client(State(state): State<ApiState>, Path(client_id): Path<String>) -> Response {
    let (closed, will) = kick_one(&state, &client_id);
    if !closed {
        // Unknown id or known session with nothing live to disconnect:
        // report not-found with the documented error shape.
        return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
    }
    if let Some((session, will, delay_secs)) = will {
        if delay_secs > 0 {
            if let Some(tx) = state.will_delay_tx.as_ref() {
                if let Err(err) = tx.send((session, will, delay_secs)) {
                    fire_kicked_will(&state, err.0 .1).await;
                }
                return StatusCode::NO_CONTENT.into_response();
            }
        }
        fire_kicked_will(&state, will).await;
    }
    StatusCode::NO_CONTENT.into_response()
}

/// `POST /clients/kickout/bulk`: disconnect many clients. The reference
/// API documents one success status, 204 with no body. An id that has no
/// live connection is skipped.
pub async fn batch_kick_clients(State(state): State<ApiState>, body: Bytes) -> Response {
    let client_ids: Vec<String> = match serde_json::from_slice(&body[..]) {
        Ok(ids) => ids,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid bulk kick body: {error}"))
                .into_response();
        }
    };
    // Bounded fan-out over the request itself: one synchronous close
    // frame per id through the shared single-kick routine, no extra
    // buffering beyond the taken wills and no spawned tasks. The per-message
    // path stays free of new allocation (empty metadata and payload
    // frames). Taken wills fire after their kick (a kick is an unexpected
    // disconnect, MT-05).
    let mut fired_wills = Vec::new();
    for client_id in &client_ids {
        let (closed, will) = kick_one(&state, client_id);
        if let (true, Some((session, will, delay_secs))) = (closed, will) {
            if delay_secs > 0 {
                if let Some(tx) = state.will_delay_tx.as_ref() {
                    if let Err(err) = tx.send((session, will, delay_secs)) {
                        fired_wills.push(err.0 .1);
                    }
                    continue;
                }
            }
            fired_wills.push(will);
        }
    }
    for will in fired_wills {
        fire_kicked_will(&state, will).await;
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Deliver a kicked client's taken will into its registration tenant
/// (MT-05: a kick counts as unexpected).
///
/// Retained write when will-retain is set (same caps as the management
/// publish mirror, scoped to the will's tenant instead of the default),
/// then per-tenant fan-out through the router into live mailboxes.
/// At-least-once like the kernel fire path: duplicates permitted, loss
/// is a defect. Management-plane only (kicks are rare); the per-message
/// path takes no new lock.
async fn fire_kicked_will(state: &ApiState, will: broker_session::StoredWill) {
    if will.retain {
        handle_mgmt_retained_in_tenant(
            state,
            &will.topic,
            will.qos,
            true,
            &will.payload,
            &will.tenant,
        )
        .await;
    }
    let (frames, _offline, _matched) = build_publish_deliveries_in_tenant(
        state,
        &will.topic,
        will.qos,
        will.retain,
        &will.payload,
        &will.tenant,
    );
    route_publish_frames(state, &will.tenant, frames);
}

/// Maximum subscriptions returned by one per-client listing. The read
/// clones at most this many rows under a short lock, sorted by topic for
/// a deterministic order; per-connection state itself stays bounded by
/// live subscribe/unsubscribe writes. Management-plane only: the
/// delivery path never takes this lock. Reason for 1000: it covers
/// the largest console page with headroom, while one read clones at
/// most 1000 small rows so one request cannot balloon the node.
const MAX_CLIENT_SUBSCRIPTIONS: usize = 1000;

pub async fn get_client_subscriptions(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    Query(scope): Query<TenantScope>,
) -> Response {
    // Tenant-scoped per-client list. A set scope reads that tenant
    // only. A bare id reads the default tenant first, then the one
    // other tenant that holds the id. A miss answers not-found, never
    // another tenant's rows. Rows keep the documented shape (no
    // tenant field here), so the tenant selects the rows only.
    let (_tenant, session) = match resolve_scoped_client(&state, &client_id, &scope) {
        Some(hit) => hit,
        None => {
            return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
        }
    };
    // Read over the real session mirror written by the subscribe routes,
    // not the router trie: same state, no work on the fan-out path.
    let mut entries: Vec<(String, u8, u8, u8, u8)> = session
        .subscriptions
        .read()
        .iter()
        .map(|(filter, opts)| {
            (
                filter.as_str().to_string(),
                u8::from(opts.qos),
                opts.nl,
                opts.rap,
                opts.rh,
            )
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    if entries.len() > MAX_CLIENT_SUBSCRIPTIONS {
        entries.truncate(MAX_CLIENT_SUBSCRIPTIONS);
    }
    let durable = !session.clean_start;
    let subs: Vec<serde_json::Value> = entries
        .into_iter()
        .map(|(topic, qos, nl, rap, rh)| {
            serde_json::json!({
                "topic": topic,
                "qos": qos,
                "nl": nl,
                "rap": rap,
                "rh": rh,
                "node": crate::node_scope::local_node_name(),
                "clientid": client_id,
                "durable": durable,
            })
        })
        .collect();

    (StatusCode::OK, Json(subs)).into_response()
}

/// One management subscribe against the real router and session index.
/// The router copy and the session mirror both land in the owning
/// tenant, so one tenant's subscribe never registers another tenant's
/// row.
fn apply_single_subscribe(
    state: &ApiState,
    client_id: &str,
    entry: &serde_json::Value,
) -> Result<serde_json::Value, ApiError> {
    let (tenant, session) = match resolve_bare_client(state, client_id) {
        Some(hit) => hit,
        None => {
            return Err(ApiError::ClientIdNotFound("client not found".to_string()));
        }
    };
    apply_resolved_subscribe(state, &tenant, &session, client_id, entry)
}

/// Extract subscription logic into a reusable function. On failure the
/// router route is cleaned up so state stays consistent.
fn apply_resolved_subscribe(
    state: &ApiState,
    tenant: &str,
    session: &Arc<broker_session::Session>,
    client_id: &str,
    entry: &serde_json::Value,
) -> Result<serde_json::Value, ApiError> {
    let (filter, qos, nl, rap, rh) = parse_subscribe_entry(entry)?;
    // Offline sessions use 0 until a live re-subscribe replaces it.
    let conn_id = (*session.conn_id.read()).unwrap_or(0);

    // Try to add subscription to session. On failure, clean up router route
    // so state stays consistent and return ClientIdNotFound.
    let stored = state.sessions.try_add_subscription_with_options_in_tenant(
        tenant,
        client_id,
        filter.clone(),
        qos,
        nl,
        rap,
        rh,
    );
    if !stored {
        // Clean up the route we tried to add, so the router trie
        // does not hold a dangling reference.
        state
            .router
            .unsubscribe_in_tenant(&filter, client_id, tenant);
        return Err(ApiError::ClientIdNotFound(format!(
            "client {client_id} not found"
        )));
    }

    // B4-08 bound: a new entry past the subscription-table cap is denied
    // fail closed with the documented quota error, registering nothing
    // and changing no session state (no session mirror on failure).
    let router_stored = state.router.subscribe(
        &filter,
        Subscription::new_in_tenant(client_id, conn_id, qos, tenant),
    );
    if !router_stored {
        // Clean up the session subscription we just added, so the session
        // mirror does not hold a dangling reference.
        state.sessions.remove_subscription(client_id, &filter);
        return Err(ApiError::TooManyRequests(
            "subscription table full".to_string(),
        ));
    }

    Ok(serde_json::json!({
        "clientid": client_id,
        "topic": filter.as_str(),
        "qos": u8::from(qos),
        "nl": nl,
        "rap": rap,
        "rh": rh,
        "node": crate::node_scope::local_node_name(),
        "durable": !session.clean_start,
    }))
}

/// Validate one subscribe entry (`{topic, qos, nl, rap, rh}`) from a
/// pre-parsed JSON value. `topic` is required; the option fields default
/// to 0. Malformed entries are client errors, never silent drops: an
/// invalid filter, an out-of-range option, or a publish-only delayed
/// prefix fails instead of registering a wrong subscription.
fn parse_subscribe_entry(
    value: &serde_json::Value,
) -> Result<(TopicFilter, QoS, u8, u8, u8), ApiError> {
    let obj = value
        .as_object()
        .ok_or_else(|| ApiError::BadRequest("subscribe entry must be a JSON object".to_string()))?;
    let topic_str = obj
        .get("topic")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ApiError::BadRequest("field `topic` is required".to_string()))?;
    let qos_raw = get_option_u8(obj, "qos", 0)?;
    if qos_raw > 2 {
        return Err(ApiError::BadRequest(
            "field `qos` must be 0, 1 or 2".to_string(),
        ));
    }
    let nl = get_option_u8(obj, "nl", 0)?;
    if nl > 1 {
        return Err(ApiError::BadRequest(
            "field `nl` must be 0 or 1".to_string(),
        ));
    }
    let rap = get_option_u8(obj, "rap", 0)?;
    if rap > 1 {
        return Err(ApiError::BadRequest(
            "field `rap` must be 0 or 1".to_string(),
        ));
    }
    let rh = get_option_u8(obj, "rh", 0)?;
    if rh > 2 {
        return Err(ApiError::BadRequest(
            "field `rh` must be 0, 1 or 2".to_string(),
        ));
    }
    if broker_router::strip_delayed_prefix(topic_str).is_some() {
        return Err(ApiError::BadRequest(
            "delayed topics cannot be subscribed".to_string(),
        ));
    }
    let filter = TopicFilter::new(topic_str)
        .map_err(|e| ApiError::BadRequest(format!("invalid topic `{topic_str}`: {e}")))?;
    let qos = QoS::try_from(qos_raw)
        .map_err(|_| ApiError::BadRequest("field `qos` must be 0, 1 or 2".to_string()))?;
    Ok((filter, qos, nl, rap, rh))
}

/// Read one optional `0..=255` option field, defaulting when absent.
/// Wrong JSON types are client errors, not silent defaults.
fn get_option_u8(
    obj: &serde_json::Map<String, serde_json::Value>,
    field: &str,
    default: u8,
) -> Result<u8, ApiError> {
    match obj.get(field) {
        None => Ok(default),
        Some(serde_json::Value::Number(n)) => n
            .as_u64()
            .and_then(|v| u8::try_from(v).ok())
            .ok_or_else(|| {
                ApiError::BadRequest(format!("field `{field}` must be an integer 0..=255"))
            }),
        Some(_) => Err(ApiError::BadRequest(format!(
            "field `{field}` must be an integer 0..=255"
        ))),
    }
}

pub async fn client_subscribe(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    body: Bytes,
) -> Response {
    let entry: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid subscribe body: {error}"))
                .into_response();
        }
    };
    match apply_single_subscribe(&state, &client_id, &entry) {
        Ok(item) => (StatusCode::OK, Json(item)).into_response(),
        Err(error) => error.into_response(),
    }
}

pub async fn bulk_subscribe(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    body: Bytes,
) -> Response {
    let entries: Vec<serde_json::Value> = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid bulk subscribe body: {error}"))
                .into_response();
        }
    };
    // Unknown clients fail with not-found. Each entry installs one
    // subscription. Bad entries are skipped. The answer holds only
    // subscription objects.
    if resolve_bare_client(&state, &client_id).is_none() {
        return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
    }
    let mut results = Vec::with_capacity(entries.len());
    for entry in &entries {
        if let Ok(item) = apply_single_subscribe(&state, &client_id, entry) {
            results.push(item);
        }
    }
    (StatusCode::OK, Json(results)).into_response()
}

/// One management unsubscribe against the real router and session index.
/// The router copy and the session mirror both clear in the owning
/// tenant, so one tenant's teardown never clears another tenant's row.
///
/// Shared by the single and bulk routes; bulk reuses this per entry so
/// both paths remove the same state. It touches the session map and the
/// router trie and nothing on the message path. Work is bounded by the
/// request itself: one map removal plus one trie removal per entry, plus
/// a result list of the same length for bulk. Removing an absent
/// subscription still succeeds; unknown clients fail. No new buffering;
/// management-plane only.
fn apply_single_unsubscribe(
    state: &ApiState,
    client_id: &str,
    entry: &serde_json::Value,
) -> Result<serde_json::Value, ApiError> {
    let (tenant, _session) = match resolve_bare_client(state, client_id) {
        Some(hit) => hit,
        None => {
            return Err(ApiError::ClientIdNotFound("client not found".to_string()));
        }
    };
    let filter = parse_unsubscribe_entry(entry)?;
    state
        .sessions
        .remove_subscription_in_tenant(&tenant, client_id, &filter);
    state
        .router
        .unsubscribe_in_tenant(&filter, client_id, &tenant);
    Ok(serde_json::json!({
        "topic": filter.as_str(),
    }))
}

/// Validate one unsubscribe entry (`{topic}`) from a pre-parsed JSON
/// value. `topic` is required and must be a valid filter; malformed
/// entries are client errors, never silent drops. An absent subscription
/// is not malformed: it validates and removes to an empty success.
fn parse_unsubscribe_entry(value: &serde_json::Value) -> Result<TopicFilter, ApiError> {
    let obj = value.as_object().ok_or_else(|| {
        ApiError::BadRequest("unsubscribe entry must be a JSON object".to_string())
    })?;
    let topic_str = obj
        .get("topic")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ApiError::BadRequest("field `topic` is required".to_string()))?;
    if broker_router::strip_delayed_prefix(topic_str).is_some() {
        return Err(ApiError::BadRequest(
            "delayed topics cannot be unsubscribed".to_string(),
        ));
    }
    TopicFilter::new(topic_str)
        .map_err(|e| ApiError::BadRequest(format!("invalid topic `{topic_str}`: {e}")))
}

pub async fn client_unsubscribe(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    body: Bytes,
) -> Response {
    let entry: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid unsubscribe body: {error}"))
                .into_response();
        }
    };
    match apply_single_unsubscribe(&state, &client_id, &entry) {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => error.into_response(),
    }
}

pub async fn bulk_unsubscribe(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    body: Bytes,
) -> Response {
    let entries: Vec<serde_json::Value> = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid bulk unsubscribe body: {error}"))
                .into_response();
        }
    };
    // Unknown clients fail with not-found. Each entry removes one
    // filter. One bad entry fails the batch. Absent filters still succeed.
    if resolve_bare_client(&state, &client_id).is_none() {
        return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
    }
    for entry in &entries {
        if let Err(error) = apply_single_unsubscribe(&state, &client_id, entry) {
            return error.into_response();
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Query of the per-client message lists.
///
/// The console sends `position` plus `limit`. Older callers send
/// `page` plus `limit`. Both are honoured: an explicit `position`
/// wins, otherwise the page window applies. `payload` selects the
/// payload encoding (`plain`, `base64`, `none`). Unknown keys are
/// ignored so new parameters degrade instead of failing.
#[derive(Deserialize, Default)]
pub struct ClientMessagesQuery {
    #[serde(default)]
    pub position: Option<String>,
    #[serde(default)]
    pub page: Option<u32>,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub payload: Option<String>,
    #[serde(default)]
    pub max_payload_bytes: Option<String>,
}

/// Parse the limit with the shared bound (1..=1000, default 100).
fn messages_limit(raw: Option<u32>) -> u32 {
    raw.unwrap_or(crate::pagination::DEFAULT_LIMIT)
        .clamp(1, crate::pagination::MAX_LIMIT)
}

/// Parse the start index from `position` (`none`/absent is 0).
fn messages_start(raw: Option<&str>) -> usize {
    match raw {
        None => 0,
        Some(text) if text == "none" || text.is_empty() => 0,
        Some(text) => text.parse::<usize>().unwrap_or(0),
    }
}

/// Parse a byte size such as `1MB`, `512KB` or plain bytes.
fn parse_max_payload_bytes(raw: Option<&str>) -> Option<u64> {
    let text = raw?.trim().to_uppercase().replace(' ', "");
    if text.is_empty() {
        return None;
    }
    if let Some(num) = text.strip_suffix("MB") {
        return num.parse::<u64>().ok().map(|v| v * 1024 * 1024);
    }
    if let Some(num) = text.strip_suffix("KB") {
        return num.parse::<u64>().ok().map(|v| v * 1024);
    }
    if let Some(num) = text.strip_suffix('B') {
        return num.parse::<u64>().ok();
    }
    text.parse::<u64>().ok()
}

/// Encode one payload for the message lists.
fn encode_list_payload(payload: &[u8], mode: &str) -> Option<String> {
    match mode {
        "none" => None,
        "base64" => {
            use base64::{engine::general_purpose::STANDARD, Engine as _};
            Some(STANDARD.encode(payload))
        }
        _ => Some(String::from_utf8_lossy(payload).into_owned()),
    }
}

/// Build the continuation `meta` the console reads, plus the page
/// fields the shared checker asserts. `start` names the first
/// returned row, `position` names the next row or `end_of_data`.
fn messages_meta(
    page: u32,
    limit: u32,
    total: usize,
    start_token: &str,
    next_token: &str,
) -> serde_json::Value {
    let mut meta = meta_page(page, limit, total);
    if let Some(obj) = meta.as_object_mut() {
        obj.insert("start".to_string(), serde_json::Value::from(start_token));
        obj.insert("position".to_string(), serde_json::Value::from(next_token));
    }
    meta
}

/// Format one insert instant as nanoseconds since the Unix epoch.
/// The queue stamps millis; the read scales to nanos for the console.
fn inserted_at_str(ms: u64) -> String {
    ((ms as u128) * 1_000_000).to_string()
}

pub async fn get_client_inflight(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    Query(query): Query<ClientMessagesQuery>,
) -> Response {
    // Unknown clients read as not-found with the documented error shape.
    // A bare id reads the owning session in any tenant (default first,
    // then the one other tenant that holds the id).
    let (_tenant, session) = match resolve_bare_client(&state, &client_id) {
        Some(hit) => hit,
        None => {
            return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
        }
    };
    if let Some(mode) = query.payload.as_deref() {
        if mode != "plain" && mode != "base64" && mode != "none" {
            return ApiError::InvalidParameter(
                "query parameter `payload` must be one of none, base64, plain".to_string(),
            )
            .into_response();
        }
    }
    // Bounded per-client view over the real QoS 1 tracker: the window
    // snapshot plus the spill snapshot (oldest-first, window then spill),
    // clones at most window + spill entries under short read locks.
    // Management-plane read only; the delivery hot path never takes a
    // management lock (it takes the session write lock only to
    // track/ack, never to serve this view).
    let mut snapshot = session.inflight_snapshot();
    snapshot.extend(session.inflight_spill_snapshot());
    let total = snapshot.len();
    let limit = messages_limit(query.limit);
    let page = query.page.unwrap_or(1).max(1);
    let start_index = match query.position.as_deref() {
        Some(_) => messages_start(query.position.as_deref()),
        None => {
            if query.page.is_some() {
                ((u64::from(page) - 1) * u64::from(limit)).min(total as u64) as usize
            } else {
                0
            }
        }
    }
    .min(total);
    let mode = query.payload.as_deref().unwrap_or("plain");
    let budget = parse_max_payload_bytes(query.max_payload_bytes.as_deref());
    let mut data = Vec::new();
    let mut used: u64 = 0;
    let mut end = start_index;
    for m in snapshot.iter().skip(start_index) {
        if data.len() as u32 >= limit {
            break;
        }
        if let Some(cap) = budget {
            let next = used + m.payload.len() as u64;
            if !data.is_empty() && next > cap {
                break;
            }
            used = next;
        }
        let mut entry = serde_json::Map::with_capacity(8);
        entry.insert(
            "topic".to_string(),
            serde_json::Value::from(m.topic.as_str()),
        );
        // Reason for the value: the downlink packet id the session tracks.
        entry.insert(
            "msgid".to_string(),
            serde_json::Value::from(m.packet_id.to_string()),
        );
        entry.insert("qos".to_string(), serde_json::Value::from(u8::from(m.qos)));
        if let Some(text) = encode_list_payload(&m.payload, mode) {
            entry.insert("payload".to_string(), serde_json::Value::from(text));
        }
        // Omitted: `from_clientid` and `from_username`.
        if let Some(ms) = m.publish_at_ms {
            entry.insert("publish_at".to_string(), serde_json::Value::from(ms));
            entry.insert(
                "inserted_at".to_string(),
                serde_json::Value::from(inserted_at_str(ms)),
            );
        }
        data.push(serde_json::Value::Object(entry));
        end += 1;
    }
    let start_token = if data.is_empty() {
        "none".to_string()
    } else {
        start_index.to_string()
    };
    let next_token = if end >= total {
        "end_of_data".to_string()
    } else {
        end.to_string()
    };
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "data": data,
            "meta": messages_meta(page, limit, total, &start_token, &next_token),
        })),
    )
        .into_response()
}

/// Render one offline-queue entry in the documented shape. The queue
/// entry holds no message identifier, so the entry omits `msgid`.
/// The specification leaves `msgid` optional. A caller that needs the
/// identifier uses the inflight list. The inflight list carries the
/// downlink packet id as the true value. The queue keeps no publisher
/// name, so the entry omits `from_clientid` and `from_username`. The
/// queue keeps no priority, so the entry omits `mqueue_priority`.
fn mqueue_entry_json(qm: &broker_session::QueuedMessage, payload_mode: &str) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(8);
    map.insert(
        "topic".to_string(),
        serde_json::Value::from(qm.topic.as_str()),
    );
    map.insert("qos".to_string(), serde_json::Value::from(u8::from(qm.qos)));
    if let Some(text) = encode_list_payload(&qm.payload, payload_mode) {
        map.insert("payload".to_string(), serde_json::Value::from(text));
    }
    if let Some(ms) = qm.publish_at_ms {
        map.insert("publish_at".to_string(), serde_json::Value::from(ms));
        map.insert(
            "inserted_at".to_string(),
            serde_json::Value::from(inserted_at_str(ms)),
        );
    }
    serde_json::Value::Object(map)
}

pub async fn get_client_mqueue(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    Query(query): Query<ClientMessagesQuery>,
) -> Response {
    // Unknown clients read as not-found with the documented error shape.
    // A bare id reads the owning session in any tenant (default first,
    // then the one other tenant that holds the id).
    let (_tenant, session) = match resolve_bare_client(&state, &client_id) {
        Some(hit) => hit,
        None => {
            return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
        }
    };
    if let Some(mode) = query.payload.as_deref() {
        if mode != "plain" && mode != "base64" && mode != "none" {
            return ApiError::InvalidParameter(
                "query parameter `payload` must be one of none, base64, plain".to_string(),
            )
            .into_response();
        }
    }
    // Bounded per-client view over the real offline queue: the snapshot
    // clones at most `MAX_OFFLINE_QUEUE` (1024) entries under a short read
    // lock. Management-plane read only; no new buffering on the delivery
    // path and the delivery hot path never takes a management lock.
    let snapshot: Vec<broker_session::QueuedMessage> =
        session.offline_queue.read().iter().cloned().collect();
    let total = snapshot.len();
    let limit = messages_limit(query.limit);
    let page = query.page.unwrap_or(1).max(1);
    let start_index = match query.position.as_deref() {
        Some(_) => messages_start(query.position.as_deref()),
        None => {
            if query.page.is_some() {
                ((u64::from(page) - 1) * u64::from(limit)).min(total as u64) as usize
            } else {
                0
            }
        }
    }
    .min(total);
    let mode = query.payload.as_deref().unwrap_or("plain");
    let budget = parse_max_payload_bytes(query.max_payload_bytes.as_deref());
    let mut data = Vec::new();
    let mut used: u64 = 0;
    let mut end = start_index;
    for qm in snapshot.iter().skip(start_index) {
        if data.len() as u32 >= limit {
            break;
        }
        if let Some(cap) = budget {
            let next = used + qm.payload.len() as u64;
            if !data.is_empty() && next > cap {
                break;
            }
            used = next;
        }
        data.push(mqueue_entry_json(qm, mode));
        end += 1;
    }
    let start_token = if data.is_empty() {
        "none".to_string()
    } else {
        start_index.to_string()
    };
    let next_token = if end >= total {
        "end_of_data".to_string()
    } else {
        end.to_string()
    };
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "data": data,
            "meta": messages_meta(page, limit, total, &start_token, &next_token),
        })),
    )
        .into_response()
}

/// Per-client authorization decision cache read.
pub async fn get_client_authz_cache(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    Query(_ignored): Query<std::collections::HashMap<String, String>>,
) -> Response {
    // A bare id reads the owning session in any tenant (default
    // first, then the one other tenant that holds the id).
    let (_tenant, session) = match resolve_bare_client(&state, &client_id) {
        Some(hit) => hit,
        None => {
            return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
        }
    };
    // Snapshot holds at most 1024 entries, oldest first. Fresh entries
    // only: expired entries per the stored TTL read as evicted.
    let snap = state.authz_settings.snapshot();
    let ttl_ms = broker_config::parse_settings_duration_to_ms(&snap.cache.ttl);
    let now = broker_session::now_ms();
    let data: Vec<serde_json::Value> = session
        .authz_cache_snapshot()
        .iter()
        .filter(|entry| match ttl_ms {
            Some(ttl) => now.saturating_sub(entry.updated_ms) <= ttl,
            None => true,
        })
        .map(|entry| {
            serde_json::json!({
                "access": entry.action,
                "topic": entry.topic,
                "result": if entry.allow { "allow" } else { "deny" },
                "updated_time": entry.updated_ms,
            })
        })
        .collect();
    (StatusCode::OK, Json(data)).into_response()
}

/// Per-client authorization decision cache clear.
pub async fn clear_client_authz_cache(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
) -> Response {
    // A bare id clears the owning session in any tenant (default
    // first, then the one other tenant that holds the id).
    let (_tenant, session) = match resolve_bare_client(&state, &client_id) {
        Some(hit) => hit,
        None => {
            return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
        }
    };
    session.clear_authz_cache();
    StatusCode::NO_CONTENT.into_response()
}

/// Update the keepalive of one connected client.
pub async fn put_client_keepalive(
    State(state): State<ApiState>,
    Path(client_id): Path<String>,
    body: Bytes,
) -> Response {
    // A bare id writes the owning session in any tenant (default
    // first, then the one other tenant that holds the id).
    let (tenant, session) = match resolve_bare_client(&state, &client_id) {
        Some(hit) => hit,
        None => {
            return ApiError::ClientIdNotFound("client not found".to_string()).into_response();
        }
    };
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid keepalive body: {error}"))
                .into_response();
        }
    };
    let interval = value.get("interval").cloned();
    let interval = match interval {
        Some(serde_json::Value::Number(n)) => match n.as_u64() {
            Some(v) if v <= u64::from(u16::MAX) => v as u16,
            _ => {
                return ApiError::BadRequest(
                    "field `interval` must be an integer 0..=65535".to_string(),
                )
                .into_response();
            }
        },
        _ => {
            return ApiError::BadRequest("field `interval` is required".to_string())
                .into_response();
        }
    };
    // Reason for the bound: the wire field is 16 bits, so 0..=65535 is
    // the full protocol range; 0 disables the timer. One short write
    // lock on live session state; the per-message path never takes it.
    *session.keepalive_secs.write() = interval;
    let is_connected = *session.connected.read();
    (
        StatusCode::OK,
        Json(client_detail_json(
            &client_id,
            tenant.as_str(),
            Some(&session),
            is_connected,
            interval,
        )),
    )
        .into_response()
}

/// Query of the global subscription list.
///
/// Reads the session mirror, not the router trie.
/// The snapshot is bounded and sorted.
/// Unknown query keys are ignored.
/// Returns a bare list with no envelope.
/// `qos` narrows the read; a `qos` outside 0, 1 or 2 fails with 400
/// `BAD_REQUEST`. `tenant` keeps one tenant; an unknown tenant matches
/// no row, never another tenant's row. Without it the list stays global,
/// as the reference API documents. Rows keep the documented shape (the
/// reference API has no tenant field here), so the tenant selects the
/// rows only.
#[derive(Deserialize, Default)]
pub struct SubscriptionsQuery {
    #[serde(default)]
    pub qos: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
}

pub async fn list_subscriptions(
    State(state): State<ApiState>,
    params: PageParams,
    Query(query): Query<SubscriptionsQuery>,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
) -> Response {
    let qos_filter: Option<u8> = match query.qos.as_deref() {
        None => None,
        Some(raw) => match raw.trim().parse::<u8>() {
            Ok(value) if value <= 2 => Some(value),
            _ => {
                return ApiError::BadRequest("query parameter `qos` must be 0, 1 or 2".to_string())
                    .into_response();
            }
        },
    };
    let rows = match crate::v5::connectors::caller_tenant(caller.as_ref()) {
        Some(tenant) => state.sessions.global_subscriptions_in_tenant(tenant),
        None => match subscription_list_tenant(&query) {
            None => state.sessions.global_subscriptions(),
            Some(tenant) => state.sessions.global_subscriptions_in_tenant(tenant),
        },
    };
    let rows: Vec<_> = match qos_filter {
        None => rows,
        Some(want) => rows
            .into_iter()
            .filter(|entry| u8::from(entry.options.qos) == want)
            .collect(),
    };
    let page_items = paginate(&rows, params.page, params.limit);
    let data: Vec<serde_json::Value> = page_items
        .iter()
        .map(|entry| {
            serde_json::json!({
                "clientid": entry.client_id,
                "topic": entry.filter.as_str(),
                "qos": u8::from(entry.options.qos),
                "nl": entry.options.nl,
                "rap": entry.options.rap,
                "rh": entry.options.rh,
                "node": crate::node_scope::local_node_name()
            })
        })
        .collect();
    (StatusCode::OK, Json(data)).into_response()
}

/// Topic list as a paged collection (W1-15).
///
/// Reads the topic index maintained on the router via
/// [`broker_router::Router::record_topic`], not the session
/// subscription mirror, so only concrete publish topics appear (a
/// subscribe alone never creates a row). The snapshot is bounded by
/// [`broker_router::MAX_KNOWN_TOPICS`] (100_000 names, sorted for a
/// deterministic page order) and then sliced with the W0
/// `page`/`limit` helper; unknown query keys are ignored by the
/// extractor so new parameters degrade to the full first page instead
/// of a 400. Management-plane only: list reads take a short lock on
/// the topic set and never touch the subscription trie, fan-out or
/// fan-in. Returns the documented envelope (`data` plus `meta`).
pub async fn list_topics(State(state): State<ApiState>, params: PageParams) -> Response {
    let rows = state.router.list_topics();
    let total = rows.len();
    let page_items = paginate(&rows, params.page, params.limit);
    let data: Vec<serde_json::Value> = page_items
        .iter()
        .map(|t| {
            serde_json::json!({
                "topic": t,
                "node": crate::node_scope::local_node_name()
            })
        })
        .collect();
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "data": data,
            "meta": meta_page(params.page, params.limit, total),
        })),
    )
        .into_response()
}

/// Topic detail for one exact topic name (W1-15).
///
/// Looks up the topic index with an exact match on the percent-decoded
/// path parameter: no wildcard, prefix or filter matching. Known
/// topics return a JSON array with one row per node that holds the topic
/// (one row on this single node), as the reference API documents; unknown
/// topics return the documented 404 `TOPIC_NOT_FOUND`. Management-plane
/// read only: one short lock on the topic set, no work on fan-out or
/// fan-in.
pub async fn get_topic(State(state): State<ApiState>, Path(topic): Path<String>) -> Response {
    if !state.router.contains_topic(&topic) {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "code": "TOPIC_NOT_FOUND",
                "message": "topic not found"
            })),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(serde_json::json!([{
            "topic": topic,
            "node": crate::node_scope::local_node_name()
        }])),
    )
        .into_response()
}

/// Query of `GET /sessions_count`. The reference API documents `since`, a
/// UNIX time in seconds. Other query keys are ignored, so new parameters
/// degrade to the plain count instead of a 400.
#[derive(Deserialize, Default)]
pub struct SessionsCountQuery {
    #[serde(default)]
    pub since: Option<String>,
}

/// `GET /sessions_count`: the number of sessions that have not expired.
///
/// The reference API documents the body as a JSON string that holds the
/// number, for example `"3"`. The count covers sessions held in memory,
/// connected or detached. The broker keeps no history of expired sessions,
/// so `since` adds no expired sessions: the count is the same for every
/// valid `since`. A `since` that is not a whole number of seconds fails
/// with 400 `BAD_REQUEST`.
/// Management-plane only: one short read lock over the session maps;
/// never touched on fan-out or fan-in.
pub async fn get_sessions_count(
    State(state): State<ApiState>,
    Query(params): Query<SessionsCountQuery>,
) -> Response {
    if let Some(since) = params.since.as_deref() {
        if since.parse::<u64>().is_err() {
            return ApiError::BadRequest(
                "query parameter `since` must be a non-negative whole number of seconds"
                    .to_string(),
            )
            .into_response();
        }
    }
    let count = state.sessions.session_count();
    (StatusCode::OK, Json(count.to_string())).into_response()
}

/// Management-plane publish fan-out shared by `POST /publish` and the
/// rule republish sink below.
///
/// Mirrors the kernel ingress fan-out (`broker-node`): delivery QoS is
/// `min(publish QoS, subscription QoS)`; live sessions get a
/// per-session downlink packet id (QoS 1 tracked for redelivery until
/// its PUBACK); detached durable sessions buffer into their offline
/// queue; detached clean sessions drop; unknown sessions fall back to
/// the router-registered `conn_id`. Returns
/// `(live frames, offline queued, router matches)`.
fn build_publish_deliveries(
    state: &ApiState,
    topic: &Topic,
    qos: QoS,
    retain: bool,
    payload: &Bytes,
) -> (Vec<(u64, brokerlink::BrokerFrame)>, usize, usize) {
    build_publish_deliveries_in_tenant(
        state,
        topic,
        qos,
        retain,
        payload,
        broker_storage::DEFAULT_TENANT_ID,
    )
}

/// Tenant-scoped fan-out for one publish (MT-02 kernel parity, MT-05
/// will fire): only subscriptions carrying `tenant` are eligible, so a
/// message in one tenant never reaches another tenant's subscribers. The
/// default tenant follows the same walk as the unscoped path.
fn build_publish_deliveries_in_tenant(
    state: &ApiState,
    topic: &Topic,
    qos: QoS,
    retain: bool,
    payload: &Bytes,
    tenant: &str,
) -> (Vec<(u64, brokerlink::BrokerFrame)>, usize, usize) {
    let qos_raw = u8::from(qos);
    let topic_str = topic.as_str();
    // Tenant scope (MT-02, MT-03): fan-out stays inside the caller's
    // tenant, so one tenant's subscriptions never observe another
    // tenant's topic space. Mismatches deliver nothing and are counted
    // here, never an error to the publisher.
    let (matched, tenant_skipped) = state.router.matches_in_tenant_counted(topic, None, tenant);
    if tenant_skipped > 0 {
        state.metrics.inc_tenant_mismatch_dropped_by(tenant_skipped);
    }
    let matched_count = matched.len();
    let mut deliveries = Vec::new();
    let mut offline_queued = 0usize;
    for sub in matched {
        let effective = std::cmp::min(qos_raw, u8::from(sub.qos));
        match state.sessions.get_in_tenant(tenant, sub.client_id.as_ref()) {
            Some(session) => {
                if sub.session_id != 0 && session.id.0 != sub.session_id {
                    continue;
                }
                let connected = *session.connected.read();
                let live = *session.conn_id.read();
                match (connected, live) {
                    (true, Some(conn_id)) => {
                        let downlink_id = if effective == 0 {
                            0u16
                        } else {
                            match session.try_next_packet_id() {
                                Some(id) => id,
                                None => {
                                    state.metrics.inc_inflight_dropped();
                                    continue;
                                }
                            }
                        };
                        if effective == 1 {
                            // B4-01: window fast path, spill past it (still
                            // tracked for DUP replay), counted drop only
                            // past window + spill. Mirrors the kernel
                            // publish-to-delivery event.
                            match session.track_inflight_or_spill(broker_session::InflightMessage {
                                packet_id: downlink_id,
                                topic: topic.clone(),
                                qos: QoS::try_from(effective).unwrap_or(QoS::AtLeastOnce),
                                retain,
                                payload: payload.clone(),
                                enqueued_at: std::time::Instant::now(),
                                publish_at_ms: None,
                                message_expiry_interval: None,
                                v5_props: broker_session::StoredV5Props::default(),
                                from_rule: false,
                            }) {
                                broker_session::InflightTrackOutcome::Tracked => {}
                                broker_session::InflightTrackOutcome::Spilled => {
                                    state.metrics.inc_inflight_spilled();
                                }
                                broker_session::InflightTrackOutcome::Dropped => {
                                    state.metrics.inc_inflight_dropped();
                                    state.metrics.inc_inflight_spill_evicted();
                                }
                            }
                        }
                        if let Some(frame) = encode_publish_out_frame(
                            conn_id,
                            topic_str,
                            downlink_id,
                            effective,
                            retain,
                            payload,
                        ) {
                            deliveries.push((conn_id, frame));
                        }
                    }
                    _ => {
                        if !session.clean_start {
                            let before = session.offline_len();
                            let queued = session.push_offline(broker_session::QueuedMessage {
                                topic: topic.clone(),
                                qos: QoS::try_from(effective).unwrap_or(QoS::AtMostOnce),
                                retain,
                                payload: payload.clone(),
                                publish_at_ms: None,
                                message_expiry_interval: None,
                                v5_props: broker_session::StoredV5Props::default(),
                                shared_group: None,
                                from_rule: false,
                            });
                            // Fail closed: a false return means the durable
                            // append failed and nothing was queued, so neither
                            // the queued count nor eviction math advances.
                            if queued {
                                let evicted = (before + 1).saturating_sub(session.offline_len());
                                if evicted > 0 {
                                    state.metrics.inc_offline_queue_evicted_by(evicted as u64);
                                }
                                offline_queued += 1;
                            }
                        } else {
                            state.metrics.inc_detached_clean_dropped();
                        }
                    }
                }
            }
            None => {
                let downlink_id = if effective == 0 { 0u16 } else { 1u16 };
                if let Some(frame) = encode_publish_out_frame(
                    sub.conn_id,
                    topic_str,
                    downlink_id,
                    effective,
                    retain,
                    payload,
                ) {
                    deliveries.push((sub.conn_id, frame));
                }
            }
        }
    }
    (deliveries, offline_queued, matched_count)
}

/// Encode one `PublishOut` frame (`TopicLen | Topic | PacketId | QoS |
/// Retain | Dup(0)`); sequence is stamped per destination by
/// `ConnTable::route`.
fn encode_publish_out_frame(
    conn_id: u64,
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    payload: &Bytes,
) -> Option<brokerlink::BrokerFrame> {
    let mut meta = Vec::with_capacity(2 + topic.len() + 2 + 3);
    meta.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    meta.extend_from_slice(topic.as_bytes());
    meta.extend_from_slice(&packet_id.to_be_bytes());
    meta.push(qos);
    meta.push(u8::from(retain));
    meta.push(0u8);
    brokerlink::BrokerFrame::new(
        brokerlink::OpCode::PublishOut,
        conn_id,
        0,
        Bytes::from(meta),
        payload.clone(),
    )
    .ok()
}

/// Route already-built frames, counting only live mailbox arrivals as
/// forwarded/sent/delivered (drops are counted inside `ConnTable::route`).
/// Exact customer data-use bytes (`topic.len() + payload.len()`) for an API
/// outbound `PublishOut` frame (no MQTT 5.0 properties are attached on API
/// publish frames).
fn publish_out_data_bytes(frame: &brokerlink::BrokerFrame) -> u64 {
    let topic_len = if frame.metadata.len() >= 2 {
        usize::from(u16::from_be_bytes([frame.metadata[0], frame.metadata[1]]))
    } else {
        0
    };
    (topic_len + frame.payload.len()) as u64
}

fn route_publish_frames(
    state: &ApiState,
    tenant: &str,
    frames: Vec<(u64, brokerlink::BrokerFrame)>,
) -> u64 {
    let mut enqueued = 0u64;
    let mut enqueued_bytes = 0u64;
    let mut tenant_bytes = 0u64;
    for (conn_id, frame) in frames {
        let len = frame.total_frame_len() as u64;
        let data_len = publish_out_data_bytes(&frame);
        if state.conns.route(conn_id, frame) {
            enqueued += 1;
            enqueued_bytes += len;
            tenant_bytes += data_len;
        }
    }
    let tc = state.metrics.tenant_counters(tenant);
    state
        .metrics
        .record_publish_sent(tc.as_deref(), enqueued, enqueued_bytes, tenant_bytes, true);
    enqueued
}

fn publish_id() -> String {
    format!(
        "{:08X}{:08X}{:08X}{:08X}",
        rand::random::<u32>(),
        rand::random::<u32>(),
        rand::random::<u32>(),
        rand::random::<u32>(),
    )
}

/// Validate one publish entry (`{topic, payload, payload_encoding, qos,
/// retain}`) from a pre-parsed JSON value. `topic` is required and must
/// be a concrete topic; `payload` defaults to `""`; `payload_encoding`
/// is `plain` (default) or `base64`; `qos` defaults to 0 and must be
/// 0, 1 or 2; `retain` defaults to false and must be a boolean.
/// Malformed entries are client errors with `BAD_REQUEST`.
fn parse_publish_entry(value: &serde_json::Value) -> Result<(Topic, Bytes, QoS, bool), String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "publish entry must be a JSON object".to_string())?;
    let topic_str = obj
        .get("topic")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "field `topic` is required".to_string())?;
    if topic_str.len() > u16::MAX as usize {
        return Err("field `topic` is too long".to_string());
    }
    let topic = Topic::new(topic_str).map_err(|e| format!("invalid topic `{topic_str}`: {e}"))?;
    let qos_raw = match obj.get("qos") {
        None => 0u8,
        Some(serde_json::Value::Number(n)) => n
            .as_u64()
            .and_then(|v| u8::try_from(v).ok())
            .ok_or_else(|| "field `qos` must be 0, 1 or 2".to_string())?,
        Some(_) => return Err("field `qos` must be 0, 1 or 2".to_string()),
    };
    if qos_raw > 2 {
        return Err("field `qos` must be 0, 1 or 2".to_string());
    }
    let qos = QoS::try_from(qos_raw).map_err(|_| "field `qos` must be 0, 1 or 2".to_string())?;
    let retain = match obj.get("retain") {
        None => false,
        Some(serde_json::Value::Bool(b)) => *b,
        Some(_) => return Err("field `retain` must be a boolean".to_string()),
    };
    let encoding = match obj.get("payload_encoding") {
        None => "plain",
        Some(serde_json::Value::String(s)) => s.as_str(),
        Some(_) => {
            return Err("field `payload_encoding` must be \"plain\" or \"base64\"".to_string());
        }
    };
    if encoding != "plain" && encoding != "base64" {
        return Err("field `payload_encoding` must be \"plain\" or \"base64\"".to_string());
    }
    let payload_str = match obj.get("payload") {
        None => "",
        Some(serde_json::Value::String(s)) => s.as_str(),
        Some(_) => return Err("field `payload` must be a string".to_string()),
    };
    let payload = if encoding == "base64" {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        STANDARD
            .decode(payload_str.as_bytes())
            .map(Bytes::from)
            .map_err(|e| format!("field `payload` is not valid base64: {e}"))?
    } else {
        Bytes::from(payload_str.as_bytes().to_vec())
    };
    Ok((topic, payload, qos, retain))
}

/// Rule republish sink for the management publish path: pure in-memory
/// fan-out through the same session-aware builder as direct publishes,
/// so rule output observes identical QoS downgrade, packet id and
/// offline/inflight semantics. No sockets, no MQTT loopback.
pub(crate) struct ApiBrokerSink {
    pub(crate) router: std::sync::Arc<broker_router::Router>,
    pub(crate) sessions: std::sync::Arc<broker_session::SessionManager>,
    pub(crate) conns: std::sync::Arc<broker_router::ConnTable>,
    pub(crate) metrics: std::sync::Arc<broker_observability::Metrics>,
}

#[async_trait::async_trait]
impl broker_rules::BrokerSink for ApiBrokerSink {
    async fn publish(
        &self,
        topic: Topic,
        payload: Bytes,
        qos: QoS,
        retain: bool,
    ) -> Result<(), broker_rules::RuleEngineError> {
        self.publish_in_tenant(
            broker_session::tenant::DEFAULT_TENANT_ID,
            topic,
            payload,
            qos,
            retain,
        )
        .await
    }
    /// Fan out one derived message inside one tenant. The match and
    /// the session reads use that tenant only, so output never
    /// leaves it.
    async fn publish_in_tenant(
        &self,
        tenant: &str,
        topic: Topic,
        payload: Bytes,
        qos: QoS,
        retain: bool,
    ) -> Result<(), broker_rules::RuleEngineError> {
        let qos_raw = u8::from(qos);
        let topic_str = topic.as_str();
        let mut frames = Vec::new();
        let mut offline_failed = false;
        let (matched, _tenant_skipped) =
            self.router.matches_in_tenant_counted(&topic, None, tenant);
        for sub in matched {
            let effective = std::cmp::min(qos_raw, u8::from(sub.qos));
            match self.sessions.get_in_tenant(tenant, sub.client_id.as_ref()) {
                Some(session) => {
                    if sub.session_id != 0 && session.id.0 != sub.session_id {
                        continue;
                    }
                    let connected = *session.connected.read();
                    let live = *session.conn_id.read();
                    match (connected, live) {
                        (true, Some(conn_id)) => {
                            let downlink_id = if effective == 0 {
                                0u16
                            } else {
                                match session.try_next_packet_id() {
                                    Some(id) => id,
                                    None => {
                                        self.metrics.inc_inflight_dropped();
                                        continue;
                                    }
                                }
                            };
                            if effective == 1 {
                                // B4-01: spill past the window, still
                                // tracked for DUP replay; counted drop
                                // only past window + spill.
                                match session.track_inflight_or_spill(
                                    broker_session::InflightMessage {
                                        packet_id: downlink_id,
                                        topic: topic.clone(),
                                        qos: QoS::try_from(effective).unwrap_or(QoS::AtLeastOnce),
                                        retain,
                                        payload: payload.clone(),
                                        enqueued_at: std::time::Instant::now(),
                                        publish_at_ms: None,
                                        message_expiry_interval: None,
                                        v5_props: broker_session::StoredV5Props::default(),
                                        from_rule: false,
                                    },
                                ) {
                                    broker_session::InflightTrackOutcome::Tracked => {}
                                    broker_session::InflightTrackOutcome::Spilled => {
                                        self.metrics.inc_inflight_spilled();
                                    }
                                    broker_session::InflightTrackOutcome::Dropped => {
                                        self.metrics.inc_inflight_dropped();
                                        self.metrics.inc_inflight_spill_evicted();
                                    }
                                }
                            }
                            let mut meta = Vec::with_capacity(2 + topic_str.len() + 2 + 3);
                            meta.extend_from_slice(&(topic_str.len() as u16).to_be_bytes());
                            meta.extend_from_slice(topic_str.as_bytes());
                            meta.extend_from_slice(&downlink_id.to_be_bytes());
                            meta.push(effective);
                            meta.push(u8::from(retain));
                            meta.push(0u8);
                            if let Ok(frame) = brokerlink::BrokerFrame::new(
                                brokerlink::OpCode::PublishOut,
                                conn_id,
                                0,
                                Bytes::from(meta),
                                payload.clone(),
                            ) {
                                frames.push((conn_id, frame));
                            }
                        }
                        _ => {
                            if !session.clean_start {
                                let before = session.offline_len();
                                let queued = session.push_offline(broker_session::QueuedMessage {
                                    topic: topic.clone(),
                                    qos: QoS::try_from(effective).unwrap_or(QoS::AtMostOnce),
                                    retain,
                                    payload: payload.clone(),
                                    publish_at_ms: None,
                                    message_expiry_interval: None,
                                    v5_props: broker_session::StoredV5Props::default(),
                                    shared_group: None,
                                    from_rule: false,
                                });
                                // Fail closed: a false return means the
                                // durable append failed and nothing was
                                // queued, so no eviction is counted and the
                                // republish reports failure below.
                                if queued {
                                    let evicted =
                                        (before + 1).saturating_sub(session.offline_len());
                                    if evicted > 0 {
                                        self.metrics.inc_offline_queue_evicted_by(evicted as u64);
                                    }
                                } else {
                                    offline_failed = true;
                                }
                            } else {
                                self.metrics.inc_detached_clean_dropped();
                            }
                        }
                    }
                }
                None => {
                    let downlink_id = if effective == 0 { 0u16 } else { 1u16 };
                    let mut meta = Vec::with_capacity(2 + topic_str.len() + 2 + 3);
                    meta.extend_from_slice(&(topic_str.len() as u16).to_be_bytes());
                    meta.extend_from_slice(topic_str.as_bytes());
                    meta.extend_from_slice(&downlink_id.to_be_bytes());
                    meta.push(effective);
                    meta.push(u8::from(retain));
                    meta.push(0u8);
                    if let Ok(frame) = brokerlink::BrokerFrame::new(
                        brokerlink::OpCode::PublishOut,
                        sub.conn_id,
                        0,
                        Bytes::from(meta),
                        payload.clone(),
                    ) {
                        frames.push((sub.conn_id, frame));
                    }
                }
            }
        }
        let mut enqueued = 0u64;
        let mut enqueued_bytes = 0u64;
        let mut tenant_bytes = 0u64;
        for (conn_id, frame) in frames {
            let len = frame.total_frame_len() as u64;
            let data_len = publish_out_data_bytes(&frame);
            if self.conns.route(conn_id, frame) {
                enqueued += 1;
                enqueued_bytes += len;
                tenant_bytes += data_len;
            }
        }
        let tc = self.metrics.tenant_counters(tenant);
        self.metrics.record_publish_sent(
            tc.as_deref(),
            enqueued,
            enqueued_bytes,
            tenant_bytes,
            true,
        );
        // Fail closed like the kernel publish path: a detached durable
        // buffer that lost its stable copy reports failure so the rule
        // counters mark the republish failed (and an MQTT ingress caller
        // withholds its ack via the persist-failed snapshot and retries).
        if offline_failed {
            return Err(broker_rules::RuleEngineError::Execution(
                "offline queue persist failed; nothing queued".to_string(),
            ));
        }
        Ok(())
    }
}

/// Publish one message through ingress accounting, rule execution then session-aware
/// fan-out, mirroring kernel ingress order. Retain flag is preserved in delivery frames
/// and offline/inflight entries; no extra per-message buffering is added. Returns match count.
/// Retained store/clear for management publishes (W1-28), mirroring kernel ingress.
///
/// Stores (or clears on empty payload) before rules and fan-out observe the
/// message. Oversized payloads past `max_payload_size` are delivered but
/// not stored; new topics past `backend.max_retained_messages` (when
/// non-zero) are dropped while replacements still land. Both are best-effort
/// guards sharing the same `retainer_config` object the kernel ingress
/// enforces; the authoritative bound is the hard cap in
/// `broker_storage::MAX_RETAINED_MESSAGES`, enforced atomically inside the
/// store write lock. After a write the retained gauge is recounted with the
/// same helper the kernel uses, so `/stats` stays exact instead of
/// drifting. Management-plane only (retained publishes are rare, so the
/// scan never sits on fan-out or fan-in); one short-lock read plus at most
/// one write per retained publish.
async fn handle_mgmt_retained(
    state: &ApiState,
    topic: &Topic,
    qos: QoS,
    retain: bool,
    payload: &Bytes,
) {
    // Management publishes carry no client tenant. The mirror stores
    // in the default tenant only (fail closed: never another tenant's).
    // Single-tenant behaviour stays unchanged.
    handle_mgmt_retained_in_tenant(
        state,
        topic,
        qos,
        retain,
        payload,
        broker_storage::DEFAULT_TENANT_ID,
    )
    .await;
}

async fn handle_mgmt_retained_in_tenant(
    state: &ApiState,
    topic: &Topic,
    qos: QoS,
    retain: bool,
    payload: &Bytes,
    tenant: &str,
) {
    if !retain {
        return;
    }
    // Per-tenant accounting: the global `backend.max_retained_messages` cap
    // (and the hard `broker_storage::MAX_RETAINED_MESSAGES` cap inside the
    // store) counts `(tenant, topic)` pairs across all tenants. The
    // per-tenant bound drops the new topic in its own tenant only, while
    // delivery keeps working. One short-lock lookup per check, never a
    // scan. Management-plane only; the deliver path takes no lock here.
    if payload.is_empty() {
        if state
            .retained
            .clear_retained_in_tenant(topic, tenant)
            .await
            .is_ok()
        {
            sync_retained_count(state).await;
        }
        return;
    }
    let cfg = state.retainer_config.get();
    let max_bytes =
        crate::v5::retainer::parse_bytesize_to_bytes(&cfg.max_payload_size).unwrap_or(1_048_576);
    if (payload.len() as u64) > max_bytes {
        return;
    }
    let cap = cfg.backend.max_retained_messages;
    if cap > 0 {
        let already = state
            .retained
            .get_retained_in_tenant(topic, tenant)
            .await
            .ok()
            .flatten()
            .is_some();
        if !already && state.stats.retained() >= cap {
            return;
        }
    }
    let tenant_cap = state.retained.retained_cap_for_tenant(tenant);
    if tenant_cap > 0 {
        let already = state
            .retained
            .get_retained_in_tenant(topic, tenant)
            .await
            .ok()
            .flatten()
            .is_some();
        if !already {
            let used = state
                .retained
                .count_retained_in_tenant(tenant)
                .await
                .unwrap_or(usize::MAX);
            if used >= tenant_cap {
                state.metrics.inc_tenant_retained_dropped();
                tracing::warn!(
                    tenant = %tenant,
                    topic = %topic.as_str(),
                    "tenant retained limit reached: dropping new retained topic"
                );
                return;
            }
        }
    }
    if state
        .retained
        .set_retained_in_tenant(topic.clone(), qos, payload.clone(), None, tenant)
        .await
        .is_ok()
    {
        sync_retained_count(state).await;
    }
}

/// Recount retained topics into the stats gauge after a management retained
/// write, mirroring the kernel lifecycle helper. O(1) total length across
/// all tenants (no scan, no allocation), so the gauge stays exact once
/// tenants share the store; delivery never waits on it.
async fn sync_retained_count(state: &ApiState) {
    if let Ok(count) = state.retained.count_retained().await {
        state.stats.set_retained(count as u64);
    }
}

async fn do_mgmt_publish(
    state: &ApiState,
    topic: &Topic,
    payload: &Bytes,
    qos: QoS,
    retain: bool,
) -> (usize, u64, usize) {
    state.metrics.inc_messages_received();
    state.metrics.inc_publish_received();
    match qos {
        QoS::AtMostOnce => {
            state.metrics.inc_qos0_received();
        }
        QoS::AtLeastOnce => {
            state.metrics.inc_qos1_received();
        }
        QoS::ExactlyOnce => {
            state.metrics.inc_qos2_received();
        }
    }
    let _retained_sub_gate = if retain {
        Some(state.retained_subscribe_gate.write().await)
    } else {
        None
    };
    handle_mgmt_retained(state, topic, qos, retain, payload).await;
    let sink: std::sync::Arc<dyn broker_rules::BrokerSink> = std::sync::Arc::new(ApiBrokerSink {
        router: state.router.clone(),
        sessions: state.sessions.clone(),
        conns: state.conns.clone(),
        metrics: state.metrics.clone(),
    });
    let rules_fired = state
        .engine
        .dispatch_ingress(topic, payload, qos, &sink)
        .await;
    state.metrics.inc_rules_executed_by(rules_fired as u64);
    // Agent collects (MC-04): hand accepted ingress to running
    // collects in the default tenant. Idle publishes pay one atomic
    // load inside `feed`; feeds clone only for matching collects.
    state.collectors.feed(
        broker_storage::DEFAULT_TENANT_ID,
        topic,
        qos,
        retain,
        payload,
    );
    // Topic index (W1-15): remember the concrete publish topic before
    // fan-out so the list/detail reads observe it. Bounded short-lock
    // insert; delivery proceeds even when the index is full.
    // Management-plane index only, no work on fan-out or fan-in.
    state.router.record_topic(topic.as_str());
    let (frames, offline, matched) = build_publish_deliveries(state, topic, qos, retain, payload);
    let enqueued = route_publish_frames(state, broker_storage::DEFAULT_TENANT_ID, frames);
    (matched, enqueued, offline)
}

pub async fn publish_message(State(state): State<ApiState>, body: Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid publish body: {error}")).into_response();
        }
    };
    handle_publish_value(&state, &value).await
}

/// Shared publish path for `POST /publish` and the `publish` agent
/// tool (MC-04): validate, inject, then render. Both callers observe
/// identical validation, rule, retained and fan-out behaviour.
pub(crate) async fn handle_publish_value(state: &ApiState, value: &serde_json::Value) -> Response {
    let (topic, payload, qos, retain) = match parse_publish_entry(value) {
        Ok(parts) => parts,
        Err(message) => return ApiError::BadRequest(message).into_response(),
    };
    let (matched, enqueued, offline) = do_mgmt_publish(state, &topic, &payload, qos, retain).await;
    if matched == 0 {
        return (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "message": "no_matching_subscribers",
                "reason_code": 16,
            })),
        )
            .into_response();
    }
    if enqueued == 0 && offline == 0 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "message": "failed to deliver the message to subscriber(s)",
                "reason_code": 131,
            })),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(serde_json::json!({ "id": publish_id() })),
    )
        .into_response()
}

/// Bulk management publish through the single-entry injection routine.
///
/// Takes a JSON array of publish entries (same shape as `POST /publish`)
/// and injects each through `parse_publish_entry` plus `do_mgmt_publish`,
/// so bulk output observes identical validation, rule, retained and
/// fan-out semantics. A wholly malformed body (invalid JSON or not an
/// array) is a client error. One invalid entry fails the batch with 400;
/// otherwise one undelivered entry reports 202 and one failed delivery
/// reports 503, mirroring `POST /publish` per entry. Bounded iteration
/// over the request itself: one parse plus one fan-out per entry, plus a
/// result list of the same length. No extra buffering beyond the request
/// and result lists; management-plane only.
pub async fn publish_bulk(State(state): State<ApiState>, body: Bytes) -> Response {
    let entries: Vec<serde_json::Value> = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid publish bulk body: {error}"))
                .into_response();
        }
    };
    let mut results = Vec::with_capacity(entries.len());
    let mut has_invalid = false;
    let mut has_no_match = false;
    let mut has_failed = false;
    for entry in &entries {
        match parse_publish_entry(entry) {
            Ok((topic, payload, qos, retain)) => {
                let (matched, enqueued, offline) =
                    do_mgmt_publish(&state, &topic, &payload, qos, retain).await;
                if matched == 0 {
                    has_no_match = true;
                    results.push(serde_json::json!({
                        "topic": topic.as_str(),
                        "message": "no_matching_subscribers",
                        "reason_code": 16,
                    }));
                } else if enqueued == 0 && offline == 0 {
                    has_failed = true;
                    results.push(serde_json::json!({
                        "topic": topic.as_str(),
                        "message": "failed to deliver the message to subscriber(s)",
                        "reason_code": 131,
                    }));
                } else {
                    results.push(serde_json::json!({
                        "topic": topic.as_str(),
                        "id": publish_id(),
                    }));
                }
            }
            Err(message) => {
                has_invalid = true;
                let topic = entry
                    .get("topic")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                results.push(serde_json::json!({
                    "topic": topic,
                    "message": message,
                    "reason_code": 144,
                }));
            }
        }
    }
    if has_invalid {
        return (StatusCode::BAD_REQUEST, Json(results)).into_response();
    }
    if has_failed {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(results)).into_response();
    }
    if has_no_match {
        return (StatusCode::ACCEPTED, Json(results)).into_response();
    }
    (StatusCode::OK, Json(results)).into_response()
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

    async fn response_parts(response: Response) -> (StatusCode, serde_json::Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("client body is small and readable");
        let body: serde_json::Value = serde_json::from_slice(&bytes).expect("client body is JSON");
        (status, body)
    }

    #[tokio::test]
    async fn mqueue_publish_at_is_queue_time_not_a_constant() {
        use broker_protocol::{QoS, Topic};

        let state = standalone_state();
        // Connect a durable session through the broker, then detach it.
        // The session keeps replayable state for the broker publish below.
        let (session, _) = state.sessions.get_or_create("b110-mqueue", false);
        state.sessions.bind_session(&session, 9001);
        let entry = serde_json::json!({"topic": "conf/mqueue/b110", "qos": 1});
        apply_single_subscribe(&state, "b110-mqueue", &entry).expect("broker subscribe lands");
        state.sessions.unbind_connection("b110-mqueue", 9001);

        // Publish through the broker fan-out, not the store alone.
        let before = crate::v5::retainer::now_ms();
        do_mgmt_publish(
            &state,
            &Topic::new("conf/mqueue/b110").expect("valid topic"),
            &bytes::Bytes::from_static(b"hello-b110"),
            QoS::AtLeastOnce,
            false,
        )
        .await;
        let after = crate::v5::retainer::now_ms();

        let (status, body) = response_parts(
            get_client_mqueue(
                State(state),
                Path("b110-mqueue".to_string()),
                Query(ClientMessagesQuery {
                    page: Some(1),
                    limit: Some(100),
                    ..Default::default()
                }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let entry = &body["data"][0];
        let published = entry
            .get("publish_at")
            .and_then(|v| v.as_u64())
            .expect("queued entry carries publish_at");
        assert!(
            published >= before.saturating_sub(1000) && published <= after + 1000,
            "publish_at {published} must be the queue time [{before}, {after}]"
        );
        assert!(
            entry.get("inserted_at").and_then(|v| v.as_str()).is_some(),
            "queued entry carries inserted_at: {entry}"
        );
        assert!(
            entry.get("mqueue_priority").is_none(),
            "queued entry omits mqueue_priority: the queue keeps no priority: {entry}"
        );
        assert!(
            entry.get("msgid").is_none(),
            "queued entry omits msgid: the queue keeps no identifier: {entry}"
        );
    }

    #[test]
    fn mqueue_entry_omits_publish_at_without_recorded_time() {
        use broker_protocol::{QoS, Topic};

        let qm = broker_session::QueuedMessage {
            topic: Topic::new("conf/mqueue/legacy").expect("valid topic"),
            qos: QoS::AtLeastOnce,
            retain: false,
            payload: bytes::Bytes::from_static(b"old"),
            publish_at_ms: None,
            message_expiry_interval: None,
            v5_props: broker_session::StoredV5Props::default(),
            shared_group: None,
            from_rule: false,
        };
        let rendered = mqueue_entry_json(&qm, "plain");
        assert!(
            rendered.get("publish_at").is_none(),
            "entries predating timestamp recording must omit publish_at: {rendered}"
        );
        assert!(
            rendered.get("msgid").is_none(),
            "queued entries hold no identifier and must omit msgid: {rendered}"
        );
    }

    #[tokio::test]
    async fn inflight_publish_at_is_track_time_not_a_constant() {
        use broker_protocol::{QoS, Topic};

        let state = standalone_state();
        // Connect a live session through the broker bind path.
        let (session, _) = state.sessions.get_or_create("b110-inflight", true);
        state.sessions.bind_session(&session, 9003);
        let entry = serde_json::json!({"topic": "conf/inflight/b110", "qos": 1});
        apply_single_subscribe(&state, "b110-inflight", &entry).expect("broker subscribe lands");

        // Publish QoS 1 through the broker fan-out, not the store alone.
        let before = crate::v5::retainer::now_ms();
        do_mgmt_publish(
            &state,
            &Topic::new("conf/inflight/b110").expect("valid topic"),
            &bytes::Bytes::from_static(b"hello-inflight"),
            QoS::AtLeastOnce,
            false,
        )
        .await;
        let after = crate::v5::retainer::now_ms();

        let (status, body) = response_parts(
            get_client_inflight(
                State(state.clone()),
                Path("b110-inflight".to_string()),
                Query(ClientMessagesQuery {
                    page: Some(1),
                    limit: Some(100),
                    ..Default::default()
                }),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let item = &body["data"][0];
        let published = item
            .get("publish_at")
            .and_then(|v| v.as_u64())
            .expect("inflight entry carries publish_at");
        assert!(
            published >= before.saturating_sub(1000) && published <= after + 1000,
            "publish_at {published} must be the track time [{before}, {after}]"
        );
        assert!(
            item.get("inserted_at").and_then(|v| v.as_str()).is_some(),
            "inflight entry carries inserted_at: {item}"
        );
        assert!(
            item.get("msgid").and_then(|v| v.as_str()).is_some(),
            "inflight entry carries the downlink packet id as msgid: {item}"
        );

        // The detail read reports the live inflight count from the broker.
        let (status, detail) = response_parts(
            get_client(
                State(state),
                Path("b110-inflight".to_string()),
                Query(TenantScope::default()),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["inflight_cnt"], serde_json::json!(1));
    }

    #[tokio::test]
    async fn keepalive_update_goes_through_the_broker_session() {
        let state = standalone_state();
        let (session, _) = state.sessions.get_or_create("b110-keep", true);
        state.sessions.bind_session(&session, 9004);

        let body = Bytes::from_static(b"{\"interval\": 90}");
        let (status, rendered) = response_parts(
            put_client_keepalive(State(state.clone()), Path("b110-keep".to_string()), body).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(rendered["keepalive"], serde_json::json!(90));
        assert_eq!(*session.keepalive_secs.read(), 90);

        let missing = Bytes::from_static(b"{\"interval\": 60}");
        let (status, _) = response_parts(
            put_client_keepalive(State(state), Path("b110-missing".to_string()), missing).await,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn connected_at_is_bind_time_not_a_constant() {
        let state = standalone_state();
        let before = crate::v5::retainer::now_ms();
        // Connect through the broker bind path, not the store alone.
        let (session, _) = state.sessions.get_or_create("b110-conn", true);
        state.sessions.bind_session(&session, 9002);
        let after = crate::v5::retainer::now_ms();

        let (status, body) = response_parts(
            get_client(
                State(state),
                Path("b110-conn".to_string()),
                Query(TenantScope::default()),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let connected = body
            .get("connected_at")
            .and_then(|v| v.as_str())
            .expect("client carries connected_at");
        assert_ne!(connected, "2026-09-13T21:00:00Z");
        let parsed =
            crate::v5::retainer::parse_rfc3339_ms(connected).expect("connected_at is RFC3339");
        assert!(
            parsed >= before.saturating_sub(1000) && parsed <= after + 1000,
            "connected_at {connected} ({parsed}) must be the bind time [{before}, {after}]"
        );
    }

    #[test]
    fn client_detail_omits_connected_at_without_recorded_time() {
        let state = standalone_state();
        let (session, _) = state.sessions.get_or_create("b110-legacy", true);
        *session.connected_at_ms.write() = None;
        let rendered = client_detail_json("b110-legacy", "default", Some(&session), true, 60);
        assert!(
            rendered.get("connected_at").is_none(),
            "sessions predating timestamp recording must omit connected_at: {rendered}"
        );
    }

    /// B4-08 bound: a full subscription table denies the management
    /// subscribe fail closed with the documented quota error (never a
    /// 200 with a success body) and changes no session state. Fills the
    /// router to MAX_SUBSCRIPTIONS with three-level filters so each
    /// path copy stays small.
    #[tokio::test]
    async fn quota_full_subscribe_returns_error_and_changes_no_session_state() {
        let state = standalone_state();
        let (session, _) = state.sessions.get_or_create("quota-client", true);
        *session.conn_id.write() = Some(4242);
        for i in 0..broker_router::MAX_SUBSCRIPTIONS {
            let a = i / 10_000;
            let b = (i / 100) % 100;
            let c = i % 100;
            let filter = TopicFilter::new(format!("quota/fill/{a}/{b:02}/{c:02}"))
                .expect("valid fill filter");
            assert!(
                state.router.subscribe(
                    &filter,
                    Subscription::new(format!("fill-{i}"), i as u64, QoS::AtMostOnce)
                ),
                "fill subscribe {i} must succeed"
            );
        }

        let entry = serde_json::json!({"topic": "quota/probe", "qos": 0});
        let error = apply_single_subscribe(&state, "quota-client", &entry)
            .expect_err("full table must fail, never succeed");
        assert_eq!(error.code(), "TOO_MANY_REQUESTS");
        assert_eq!(error.status_code(), StatusCode::TOO_MANY_REQUESTS);

        // The failed subscribe registers nothing: no session mirror, no
        // router entry.
        assert!(
            state
                .sessions
                .get("quota-client")
                .expect("session row")
                .subscriptions
                .read()
                .keys()
                .all(|f| f.as_str() != "quota/probe"),
            "quota-denied subscribe must leave the session unchanged"
        );
        assert!(
            state
                .router
                .matches(&Topic::new("quota/probe").expect("valid probe topic"))
                .is_empty(),
            "quota-denied subscribe must leave the router unchanged"
        );

        // The HTTP route reports the documented error, never a 200 with
        // a success body.
        let body = Bytes::from(serde_json::to_vec(&entry).expect("entry is JSON"));
        let (status, rendered) = response_parts(
            client_subscribe(State(state), Path("quota-client".to_string()), body).await,
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(rendered["code"], serde_json::json!("TOO_MANY_REQUESTS"));
    }

    // Prove the per-client list bound holds through the broker.
    #[tokio::test]
    async fn client_subscriptions_truncate_at_bound() {
        let state = standalone_state();
        let (session, _) = state.sessions.get_or_create("trunc-client", true);
        *session.conn_id.write() = Some(4243);
        for i in 0..(MAX_CLIENT_SUBSCRIPTIONS + 5) {
            let entry = serde_json::json!({"topic": format!("conf/trunc/{i:05}"), "qos": 0});
            apply_single_subscribe(&state, "trunc-client", &entry).expect("broker subscribe lands");
        }
        let (status, body) = response_parts(
            get_client_subscriptions(
                State(state),
                Path("trunc-client".to_string()),
                Query(TenantScope::default()),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let subs = body.as_array().expect("subscriptions list");
        assert_eq!(subs.len(), MAX_CLIENT_SUBSCRIPTIONS);
        // List stays sorted so the bound keeps the first rows.
        assert_eq!(subs[0]["topic"], serde_json::json!("conf/trunc/00000"));
    }
    #[tokio::test]
    async fn mgmt_retained_publish_stays_in_default_tenant() {
        use broker_protocol::{QoS, Topic, TopicFilter};

        let state = standalone_state();
        let topic = Topic::new("mt4/retained").expect("valid topic");
        // Same topic retained in another tenant behind the broker path's
        // store; the management mirror must never observe or disturb it.
        state
            .retained
            .set_retained_in_tenant(
                topic.clone(),
                QoS::AtMostOnce,
                Bytes::from_static(b"from-b"),
                None,
                "tenant-b",
            )
            .await
            .expect("seed other tenant");
        // Management publish goes through the broker mirror (metrics, rule
        // dispatch, retained store, fan-out), never store-only.
        do_mgmt_publish(
            &state,
            &topic,
            &Bytes::from_static(b"from-default"),
            QoS::AtMostOnce,
            true,
        )
        .await;
        let own = state
            .retained
            .get_retained_in_tenant(&topic, broker_storage::DEFAULT_TENANT_ID)
            .await
            .expect("read default")
            .expect("management publish stored");
        assert_eq!(own.payload, Bytes::from_static(b"from-default"));
        let other = state
            .retained
            .get_retained_in_tenant(&topic, "tenant-b")
            .await
            .expect("read other")
            .expect("other tenant intact");
        assert_eq!(other.payload, Bytes::from_static(b"from-b"));
        // `#` in each tenant excludes the other's message.
        let filter = TopicFilter::new("#").expect("valid filter");
        let own_all = state
            .retained
            .find_matching_in_tenant(&filter, broker_storage::DEFAULT_TENANT_ID)
            .await
            .expect("match default");
        assert_eq!(own_all.len(), 1);
        assert_eq!(own_all[0].payload, Bytes::from_static(b"from-default"));
        let other_all = state
            .retained
            .find_matching_in_tenant(&filter, "tenant-b")
            .await
            .expect("match other");
        assert_eq!(other_all.len(), 1);
        assert_eq!(other_all[0].payload, Bytes::from_static(b"from-b"));
        // Gauge counts both tenants toward the same global cap.
        assert_eq!(state.stats.retained(), 2);
        // Clearing via the management mirror (empty retained publish)
        // clears only the default tenant.
        do_mgmt_publish(&state, &topic, &Bytes::new(), QoS::AtMostOnce, true).await;
        assert!(
            state
                .retained
                .get_retained_in_tenant(&topic, broker_storage::DEFAULT_TENANT_ID)
                .await
                .expect("read cleared")
                .is_none(),
            "default tenant cleared"
        );
        let other = state
            .retained
            .get_retained_in_tenant(&topic, "tenant-b")
            .await
            .expect("read other after clear")
            .expect("clear stays in its tenant");
        assert_eq!(other.payload, Bytes::from_static(b"from-b"));
        assert_eq!(state.stats.retained(), 1);
    }

    #[tokio::test]
    async fn mgmt_retained_default_round_trip_unchanged() {
        use broker_protocol::{QoS, Topic};

        let state = standalone_state();
        let topic = Topic::new("mt4/plain").expect("valid topic");
        // Default-tenant retained publish, subscribe-time read and clear
        // behave exactly as before the tenant change.
        do_mgmt_publish(
            &state,
            &topic,
            &Bytes::from_static(b"hello"),
            QoS::AtMostOnce,
            true,
        )
        .await;
        let stored = state
            .retained
            .get_retained(&topic)
            .await
            .expect("read stored")
            .expect("default publish stored");
        assert_eq!(stored.payload, Bytes::from_static(b"hello"));
        assert!(stored.retain);
        assert_eq!(state.stats.retained(), 1);
        do_mgmt_publish(&state, &topic, &Bytes::new(), QoS::AtMostOnce, true).await;
        assert!(
            state
                .retained
                .get_retained(&topic)
                .await
                .expect("read after clear")
                .is_none(),
            "cleared retained state must not be delivered"
        );
        assert_eq!(state.stats.retained(), 0);
    }

    #[tokio::test]
    async fn kick_fires_will_into_owning_tenant_only() {
        use broker_protocol::{QoS, Topic, TopicFilter};

        // A kick counts as unexpected (MT-05) through the management
        // path: kicking a client with a stored will delivers it to live
        // subscribers in the will's own tenant only (through the router,
        // never store-only), stores it retained when will-retain is set,
        // and fires at most once.
        let state = standalone_state();
        let (pub_session, _) = state.sessions.get_or_create("kick-will-pub", true);
        state.sessions.bind_session(&pub_session, 5001);
        pub_session.set_tenant_id("tenant-a".to_string());
        assert!(pub_session.register_will(broker_session::StoredWill {
            tenant: "tenant-a".to_string(),
            topic: Topic::new("kick/will").unwrap(),
            qos: QoS::AtMostOnce,
            retain: true,
            payload: Bytes::from_static(b"bye-kick"),
            will_delay_interval: 0,
            payload_format: 0,
            message_expiry: None,
            content_type: None,
            response_topic: None,
            correlation_data: None,
            user_properties: Vec::new(),
        }));

        // Live subscribers in tenant-a and tenant-b on the same topic.
        for (conn, client, tenant) in [
            (5002u64, "kick-sub-a", "tenant-a"),
            (5003u64, "kick-sub-b", "tenant-b"),
        ] {
            let (session, _) = state.sessions.get_or_create(client, true);
            state.sessions.bind_session(&session, conn);
            session.set_tenant_id(tenant.to_string());
            state.router.subscribe(
                &TopicFilter::new("kick/will").unwrap(),
                Subscription {
                    client_id: client.into(),
                    conn_id: conn,
                    qos: QoS::AtMostOnce,
                    group: None,
                    tenant: tenant.into(),
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: 0,
                    session_id: 0,
                },
            );
        }
        let (tx_a, mut rx_a) = tokio::sync::mpsc::unbounded_channel();
        state.conns.register(5002, tx_a);
        let (tx_b, mut rx_b) = tokio::sync::mpsc::unbounded_channel();
        state.conns.register(5003, tx_b);

        // Kick through the real handler: the session detaches and the
        // will fires into its registration tenant. QoS 0 rides the
        // bounded backlog (D1-02), never the guaranteed mailbox.
        let response = kick_client(State(state.clone()), Path("kick-will-pub".to_string())).await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(!*pub_session.connected.read());
        assert_eq!(*pub_session.conn_id.read(), None);
        assert!(!pub_session.has_will(), "kick consumes the will");

        assert!(rx_a.try_recv().is_err(), "QoS 0 never rides the mailbox");
        let queued_a = state.conns.drain_qos0(5002, 8);
        assert_eq!(queued_a.len(), 1, "A's subscriber gets the will");
        assert_eq!(queued_a[0].header.opcode, brokerlink::OpCode::PublishOut);
        assert_eq!(queued_a[0].payload, Bytes::from_static(b"bye-kick"));
        assert!(
            rx_b.try_recv().is_err(),
            "B's subscriber never sees A's will"
        );
        assert_eq!(state.conns.qos0_len(5003), 0, "B's backlog untouched");

        // Will-retain landed only in the owning tenant's retained store.
        let topic = Topic::new("kick/will").unwrap();
        let stored = state
            .retained
            .get_retained_in_tenant(&topic, "tenant-a")
            .await
            .expect("read A")
            .expect("A's retained will stored");
        assert_eq!(stored.payload, Bytes::from_static(b"bye-kick"));
        assert!(
            state
                .retained
                .get_retained_in_tenant(&topic, "tenant-b")
                .await
                .expect("read B")
                .is_none(),
            "B's retained store untouched"
        );

        // A second kick finds nothing live: not-found, no second fire.
        let response = kick_client(State(state.clone()), Path("kick-will-pub".to_string())).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(rx_a.try_recv().is_err(), "will fires at most once");
        assert_eq!(state.conns.qos0_len(5002), 0, "no second fire queued");
    }

    /// TM-09 broker-path harness: real HTTP through the production
    /// router. Setup writes mirror the kernel bind and subscribe
    /// writes. Each proof reads through the API, never the store.
    struct Tm09Server {
        port: u16,
        task: tokio::task::JoinHandle<()>,
    }

    impl Tm09Server {
        async fn start() -> (Self, ApiState) {
            let engine = std::sync::Arc::new(broker_rules::RuleEngine::new(
                16,
                broker_rules::BackpressurePolicy::DropOldest,
            ));
            let state = ApiState::standalone(engine);
            state
                .admin_users
                .create(
                    "tm09-admin",
                    "Tm09-admin-pass!",
                    crate::admin_users::AdminRole::Administrator,
                    "",
                )
                .expect("admin creates");
            state
                .admin_users
                .create(
                    "tm09-viewer",
                    "Tm09-viewer-pass!",
                    crate::admin_users::AdminRole::Viewer,
                    "",
                )
                .expect("viewer creates");
            let inner = state.clone();
            let app = crate::router(state);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind test server");
            let port = listener.local_addr().expect("local addr").port();
            let task = tokio::spawn(async move {
                axum::serve(listener, app).await.expect("serve test app");
            });
            (Self { port, task }, inner)
        }

        async fn request(
            &self,
            method: &str,
            path: &str,
            token: Option<&str>,
        ) -> (u16, serde_json::Value) {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let mut head = format!("{method} {path} HTTP/1.0\r\nHost: test\r\n");
            if let Some(token) = token {
                head.push_str(&format!("Authorization: Bearer {token}\r\n"));
            }
            head.push_str("Connection: close\r\n\r\n");
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
                .await
                .expect("connect test server");
            stream
                .write_all(head.as_bytes())
                .await
                .expect("write request");
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.expect("read response");
            let text = String::from_utf8(buf).expect("response is UTF-8");
            let (head, body) = text.split_once("\r\n\r\n").expect("header/body split");
            let status: u16 = head.lines().next().expect("status line")[9..12]
                .parse()
                .expect("status code");
            let json = if body.trim().is_empty() {
                serde_json::Value::Null
            } else {
                serde_json::from_str(body).expect("response body is JSON")
            };
            (status, json)
        }
    }

    impl Drop for Tm09Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    /// Seed one connected session with one subscription in one tenant.
    /// The writes mirror the kernel bind hook (create, pin the edge
    /// connection, record the keepalive) and the subscribe path (one
    /// router copy plus one session mirror row).
    fn tm09_seed(state: &ApiState, tenant: &str, client_id: &str, conn_id: u64, filter: &str) {
        let (session, _) = state
            .sessions
            .get_or_create_in_tenant(tenant, client_id, true);
        state.sessions.bind_session(&session, conn_id);
        *session.keepalive_secs.write() = 60;
        let parsed = TopicFilter::new(filter).expect("seed filter is valid");
        state.router.subscribe(
            &parsed,
            Subscription::new_in_tenant(client_id, conn_id, QoS::AtMostOnce, tenant),
        );
        state.sessions.add_subscription_with_options_in_tenant(
            tenant,
            client_id,
            parsed,
            QoS::AtMostOnce,
            0,
            0,
            0,
        );
    }

    fn tm09_admin(state: &ApiState) -> String {
        state
            .tokens
            .issue("tm09-admin", crate::admin_users::AdminRole::Administrator)
    }

    fn tm09_viewer(state: &ApiState) -> String {
        state
            .tokens
            .issue("tm09-viewer", crate::admin_users::AdminRole::Viewer)
    }

    /// Two clients with the same client id in two tenants render two
    /// records with two tenant ids through the API.
    #[tokio::test]
    async fn tm09_same_id_in_two_tenants_renders_two_tenant_rows() {
        let (server, state) = Tm09Server::start().await;
        let admin = tm09_admin(&state);
        tm09_seed(&state, "tm09-a", "tm09-dup", 7201, "tm09/check");
        tm09_seed(&state, "tm09-b", "tm09-dup", 7202, "tm09/check");
        tm09_seed(
            &state,
            broker_session::tenant::DEFAULT_TENANT_ID,
            "tm09-base",
            7203,
            "tm09/base",
        );

        let (status, body) = server.request("GET", "/api/v1/clients", Some(&admin)).await;
        assert_eq!(status, 200);
        let data = body["data"].as_array().expect("client list has data");
        let mut dups: Vec<&str> = Vec::new();
        for row in data.iter().filter(|row| row["clientid"] == "tm09-dup") {
            dups.push(row["mountpoint"].as_str().expect("row carries mountpoint"));
        }
        dups.sort_unstable();
        assert_eq!(dups, vec!["tm09-a", "tm09-b"]);
        let base = data
            .iter()
            .find(|row| row["clientid"] == "tm09-base")
            .expect("default client listed");
        assert_eq!(base["mountpoint"], serde_json::json!("default"));
    }

    /// A read filtered by one tenant returns that tenant rows only.
    /// An unknown tenant returns an empty page, never another tenant.
    #[tokio::test]
    async fn tm09_tenant_filter_keeps_own_rows_only() {
        let (server, state) = Tm09Server::start().await;
        let admin = tm09_admin(&state);
        tm09_seed(&state, "tm09-a", "tm09-dup", 7211, "tm09/check");
        tm09_seed(&state, "tm09-b", "tm09-dup", 7212, "tm09/check");

        for tenant in ["tm09-a", "tm09-b"] {
            let (status, body) = server
                .request(
                    "GET",
                    &format!("/api/v1/clients?tenant={tenant}"),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 200, "filter {tenant}");
            let data = body["data"].as_array().expect("client list has data");
            assert!(!data.is_empty(), "filter {tenant} keeps its rows");
            for row in data {
                assert_eq!(row["mountpoint"], serde_json::json!(tenant));
            }
            assert!(
                data.iter().all(|row| row["clientid"] == "tm09-dup"),
                "only the tenant rows show"
            );
        }
        let (status, body) = server
            .request("GET", "/api/v1/clients?tenant=tm09-ghost", Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["data"], serde_json::json!([]));
        assert_eq!(body["meta"]["count"], serde_json::json!(0));

        // Client id plus tenant selects one of the two namesakes.
        let (status, body) = server
            .request(
                "GET",
                "/api/v1/clients?clientid=tm09-dup&tenant=tm09-a",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        let data = body["data"].as_array().expect("client list has data");
        assert_eq!(data.len(), 1);
        assert_eq!(data[0]["mountpoint"], serde_json::json!("tm09-a"));
    }

    /// A per-client read with a tenant scope selects that tenant only.
    /// A bare id keeps the default tenant. A miss answers not-found,
    /// never another tenant session.
    #[tokio::test]
    async fn tm09_tenant_scope_selects_per_client_reads() {
        let (server, state) = Tm09Server::start().await;
        let admin = tm09_admin(&state);
        tm09_seed(&state, "tm09-a", "tm09-dup", 7221, "tm09/a");
        tm09_seed(&state, "tm09-b", "tm09-dup", 7222, "tm09/b");

        let (status, body) = server
            .request(
                "GET",
                "/api/v1/clients/tm09-dup?tenant=tm09-a",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["mountpoint"], serde_json::json!("tm09-a"));
        let (status, body) = server
            .request(
                "GET",
                "/api/v1/clients/tm09-dup?tenant=tm09-b",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["mountpoint"], serde_json::json!("tm09-b"));

        // No default-tenant namesake exists, so the bare read misses.
        let (status, body) = server
            .request("GET", "/api/v1/clients/tm09-dup", Some(&admin))
            .await;
        assert_eq!(status, 404);
        assert_eq!(body["code"], serde_json::json!("CLIENTID_NOT_FOUND"));
        let (status, body) = server
            .request(
                "GET",
                "/api/v1/clients/tm09-dup?tenant=tm09-ghost",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 404);
        assert_eq!(body["code"], serde_json::json!("CLIENTID_NOT_FOUND"));

        // Subscription rows keep the documented shape and scope.
        let (status, body) = server
            .request(
                "GET",
                "/api/v1/clients/tm09-dup/subscriptions?tenant=tm09-a",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        let rows = body.as_array().expect("subscription list is an array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["topic"], serde_json::json!("tm09/a"));
        assert!(rows[0].get("tenant").is_none());
        assert!(rows[0].get("mountpoint").is_none());
        let (status, body) = server
            .request(
                "GET",
                "/api/v1/clients/tm09-dup/subscriptions?tenant=tm09-b",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        let rows = body.as_array().expect("subscription list is an array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["topic"], serde_json::json!("tm09/b"));
        let (status, _) = server
            .request(
                "GET",
                "/api/v1/clients/tm09-dup/subscriptions",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 404);
    }

    /// A bare id finds the one tenant that holds it. Two namesakes
    /// in two tenants still miss, so a bare read never picks another
    /// tenant's row.
    #[tokio::test]
    async fn tm09_bare_id_finds_single_non_default_session() {
        let (server, state) = Tm09Server::start().await;
        let admin = tm09_admin(&state);
        tm09_seed(&state, "tm09-a", "tm09-lone", 7261, "tm09/lone");

        let (status, body) = server
            .request("GET", "/api/v1/clients/tm09-lone", Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["clientid"], serde_json::json!("tm09-lone"));
        assert_eq!(body["mountpoint"], serde_json::json!("tm09-a"));

        let (status, body) = server
            .request(
                "GET",
                "/api/v1/clients/tm09-lone/subscriptions",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        let rows = body.as_array().expect("subscription list is an array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["topic"], serde_json::json!("tm09/lone"));

        tm09_seed(&state, "tm09-b", "tm09-lone", 7262, "tm09/lone-b");
        let (status, body) = server
            .request("GET", "/api/v1/clients/tm09-lone", Some(&admin))
            .await;
        assert_eq!(status, 404);
        assert_eq!(body["code"], serde_json::json!("CLIENTID_NOT_FOUND"));
    }

    /// The global subscription list keeps its shape without a filter
    /// and keeps one tenant with a filter. The rows carry no tenant
    /// field (the reference API has none there).
    #[tokio::test]
    async fn tm09_subscription_list_filter_keeps_shape_and_scope() {
        let (server, state) = Tm09Server::start().await;
        let admin = tm09_admin(&state);
        tm09_seed(&state, "tm09-a", "tm09-sub-a", 7231, "tm09/a");
        tm09_seed(&state, "tm09-b", "tm09-sub-b", 7232, "tm09/b");

        let (status, body) = server
            .request("GET", "/api/v1/subscriptions", Some(&admin))
            .await;
        assert_eq!(status, 200);
        let rows = body.as_array().expect("subscription list is an array");
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert!(row.get("tenant").is_none());
            assert!(row.get("mountpoint").is_none());
            assert!(row.get("clientid").is_some());
            assert!(row.get("topic").is_some());
            assert!(row.get("node").is_some());
        }

        let (status, body) = server
            .request("GET", "/api/v1/subscriptions?tenant=tm09-a", Some(&admin))
            .await;
        assert_eq!(status, 200);
        let rows = body.as_array().expect("subscription list is an array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["clientid"], serde_json::json!("tm09-sub-a"));
        let (status, body) = server
            .request("GET", "/api/v1/subscriptions?tenant=tm09-b", Some(&admin))
            .await;
        assert_eq!(status, 200);
        let rows = body.as_array().expect("subscription list is an array");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["clientid"], serde_json::json!("tm09-sub-b"));
        let (status, body) = server
            .request(
                "GET",
                "/api/v1/subscriptions?tenant=tm09-ghost",
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body, serde_json::json!([]));
    }

    /// Default-tenant reads keep the current shapes. Client rows add
    /// only the documented tenant field; subscription, topic and
    /// session-count reads change nothing.
    #[tokio::test]
    async fn tm09_default_tenant_reads_keep_current_shapes() {
        let (server, state) = Tm09Server::start().await;
        let admin = tm09_admin(&state);
        tm09_seed(
            &state,
            broker_session::tenant::DEFAULT_TENANT_ID,
            "tm09-base",
            7241,
            "tm09/base",
        );
        state.router.record_topic("tm09/known");

        let (status, body) = server.request("GET", "/api/v1/clients", Some(&admin)).await;
        assert_eq!(status, 200);
        let data = body["data"].as_array().expect("client list has data");
        assert_eq!(data.len(), 1);
        assert_eq!(data[0]["clientid"], serde_json::json!("tm09-base"));
        assert_eq!(data[0]["mountpoint"], serde_json::json!("default"));
        assert!(data[0].get("node").is_some());

        let (status, body) = server
            .request("GET", "/api/v1/clients/tm09-base", Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["mountpoint"], serde_json::json!("default"));

        let (status, body) = server
            .request("GET", "/api/v1/subscriptions", Some(&admin))
            .await;
        assert_eq!(status, 200);
        let rows = body.as_array().expect("subscription list is an array");
        assert_eq!(rows.len(), 1);
        assert!(rows[0].get("tenant").is_none());

        let (status, body) = server.request("GET", "/api/v1/topics", Some(&admin)).await;
        assert_eq!(status, 200);
        let topics: Vec<&str> = body["data"]
            .as_array()
            .expect("topic list has data")
            .iter()
            .filter_map(|row| row["topic"].as_str())
            .collect();
        assert!(topics.contains(&"tm09/known"));

        let (status, body) = server
            .request("GET", "/api/v1/sessions_count", Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(body, serde_json::json!("1"));
    }

    /// Each changed read needs a token. A viewer reads but never
    /// writes on the changed paths.
    #[tokio::test]
    async fn tm09_changed_reads_need_token_and_viewer_reads_only() {
        let (server, state) = Tm09Server::start().await;
        let admin = tm09_admin(&state);
        let viewer = tm09_viewer(&state);
        tm09_seed(&state, "tm09-a", "tm09-dup", 7251, "tm09/check");

        let paths = [
            "/api/v1/clients",
            "/api/v1/clients?tenant=tm09-a",
            "/api/v1/clients/tm09-dup?tenant=tm09-a",
            "/api/v1/clients/tm09-dup/subscriptions?tenant=tm09-a",
            "/api/v1/subscriptions",
            "/api/v1/subscriptions?tenant=tm09-a",
        ];
        for path in paths {
            let (status, body) = server.request("GET", path, None).await;
            assert_eq!(status, 401, "no token on {path}");
            assert_eq!(body["code"], serde_json::json!("UNAUTHORIZED"));
            let (status, _) = server.request("GET", path, Some(&viewer)).await;
            assert_eq!(status, 200, "viewer reads {path}");
            let (status, _) = server.request("GET", path, Some(&admin)).await;
            assert_eq!(status, 200, "admin reads {path}");
        }

        // A viewer never kicks; an admin kick of an unknown id misses.
        let (status, body) = server
            .request("DELETE", "/api/v1/clients/tm09-ghost", Some(&viewer))
            .await;
        assert_eq!(status, 403);
        assert_eq!(body["code"], serde_json::json!("FORBIDDEN"));
        let (status, _) = server
            .request("DELETE", "/api/v1/clients/tm09-ghost", Some(&admin))
            .await;
        assert_eq!(status, 404);
    }

    /// A subscribe resolved against a detached-expired session in a
    /// non-default tenant fails with ClientIdNotFound: no router route is
    /// added and the live default-tenant route of the same client id stays.
    #[test]
    fn apply_resolved_subscribe_rejects_detached_expired_session() {
        use broker_protocol::QoS;
        let state = standalone_state();
        let client_id = "df42-unit-dup";
        let filter = TopicFilter::new("df42/unit/dup").expect("unit filter is valid");
        let entry = serde_json::json!({"topic": "df42/unit/dup", "qos": 1});

        // Default-tenant live namesake: its route must survive.
        let (default_session, _) = state.sessions.get_or_create_in_tenant(
            broker_session::tenant::DEFAULT_TENANT_ID,
            client_id,
            true,
        );
        state.sessions.bind_session(&default_session, 9501);
        state.router.subscribe(
            &filter,
            Subscription::new_in_tenant(
                client_id,
                9501,
                QoS::AtMostOnce,
                broker_session::tenant::DEFAULT_TENANT_ID,
            ),
        );
        state.sessions.add_subscription_with_options_in_tenant(
            broker_session::tenant::DEFAULT_TENANT_ID,
            client_id,
            filter.clone(),
            QoS::AtMostOnce,
            0,
            0,
            0,
        );

        // Non-default-tenant namesake: detached, disconnect stamped, expired.
        let (expired, _) = state
            .sessions
            .get_or_create_in_tenant("df42-unit-t", client_id, true);
        expired.set_session_expiry(1);
        *expired.connected.write() = false;
        *expired.ended_at_ms.write() = Some(broker_session::now_ms().saturating_sub(60_000));
        assert!(expired.is_detached_expired(broker_session::now_ms()));

        let result = apply_resolved_subscribe(&state, "df42-unit-t", &expired, client_id, &entry);
        let Err(ApiError::ClientIdNotFound(message)) = result else {
            panic!("expired detached subscribe must fail: {result:?}");
        };
        assert!(message.contains(client_id), "{message}");

        assert!(default_session.subscriptions.read().contains_key(&filter));
        assert!(expired.subscriptions.read().is_empty());
    }
}
