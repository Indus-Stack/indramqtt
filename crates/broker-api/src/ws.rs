//! MQTT-over-WebSocket bridge for the dashboard test console.
//!
//! This module bridges MQTT 3.1, 3.1.1, and 5.0 packets over WebSocket binary
//! frames through [`broker_protocol::wire`]. The browser console can CONNECT
//! (with optional credentials), SUBSCRIBE, PUBLISH (QoS 0/1), PINGREQ, and
//! DISCONNECT. Anonymous CONNECT fails once MQTT users exist, matching the
//! BrokerLink bind path. Subscriptions register in the shared router and
//! mailboxes in the shared [`ConnTable`], so edge publishes fan out to console
//! clients and console publishes fan out to edge clients through one directory.
//!
//! Publishes dispatch rules in the default tenant via
//! `dispatch_ingress_in_tenant`, bounded by [`ws_rule_dispatch_semaphore`],
//! without blocking QoS 1 PUBACK.
//!
//! Deliberate test-console boundaries (documented, not bugs): no retained
//! fetch/store, no cluster forwarding, no offline queue (online-only
//! delivery), no `$delayed` publishes, no `$share` subscribes, and no will
//! execution. Production MQTT stays on the BEAM edge and BrokerLink path.

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::{IntoResponse, Response},
};
use broker_auth::Authenticator;
use broker_protocol::{
    wire::{self, kind, FixedHeader, WireError},
    QoS, Topic, TopicFilter,
};
use broker_router::Subscription;
use brokerlink::{BrokerFrame, OpCode};
use bytes::Bytes;
use tokio::sync::mpsc;

use super::ApiState;

// ---------------------------------------------------------------------------
// Wire-codec bounds and MQTT status constants.
// ---------------------------------------------------------------------------

// Reason: caps pre-authentication incoming buffer to 64 KiB to prevent memory exhaustion.
const PRE_AUTH_MAX_BYTES: usize = 65_536;

// Reason: bounds concurrent rule dispatches spawned from WebSocket publishes.
const WS_RULE_DISPATCH_MAX_IN_FLIGHT: usize = 64;

fn ws_rule_dispatch_semaphore() -> &'static std::sync::Arc<tokio::sync::Semaphore> {
    static SEMAPHORE: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>> =
        std::sync::OnceLock::new();
    SEMAPHORE.get_or_init(|| {
        std::sync::Arc::new(tokio::sync::Semaphore::new(WS_RULE_DISPATCH_MAX_IN_FLIGHT))
    })
}

// Reason: maximum MQTT packet size per protocol specification (4 continuation bytes + 1 type byte).
const MAX_PACKET_BYTES: usize = 268_435_460;

// Reason: MQTT 3.1 and 3.1.1 CONNACK return codes (MQTT 3.1.1 Table 3.1).
const CONNACK_UNACCEPTABLE_PROTOCOL_V3: u8 = 0x01;
const CONNACK_IDENTIFIER_REJECTED_V3: u8 = 0x02;
const CONNACK_SERVER_UNAVAILABLE_V3: u8 = 0x03;
const CONNACK_BAD_CREDENTIALS_V3: u8 = 0x04;
const CONNACK_NOT_AUTHORIZED_V3: u8 = 0x05;

// Reason: MQTT 5.0 CONNACK, SUBACK, and PUBACK reason codes (MQTT 5.0 Table 2-6).
const CONNACK_CLIENT_ID_INVALID_V5: u8 = 0x85;
const CONNACK_BAD_CREDENTIALS_V5: u8 = 0x86;
const CONNACK_NOT_AUTHORIZED_V5: u8 = 0x87;
const CONNACK_BANNED_V5: u8 = 0x8A;
const CONNACK_QUOTA_EXCEEDED_V5: u8 = 0x97;
const DISCONNECT_BANNED_V5: u8 = 0x8A;
const SUBACK_FAILURE: u8 = 0x80;
const SUBACK_NOT_AUTHORIZED_V5: u8 = 0x87;
const PUBACK_NOT_AUTHORIZED_V5: u8 = 0x87;
const PUBACK_QUOTA_EXCEEDED_V5: u8 = 0x97;

fn encode_connack_for_level(
    level: u8,
    session_present: bool,
    v3_code: u8,
    v5_reason: u8,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(5);
    if level == 5 {
        wire::encode_connack_v5(
            session_present,
            v5_reason,
            &wire::ConnackProperties::default(),
            &mut out,
        );
    } else {
        wire::encode_connack(session_present, v3_code, level, &mut out);
    }
    out
}

fn active_max_packet_bytes(state: &ApiState, authenticated: bool) -> usize {
    if authenticated {
        (state.sessions.max_packet_size() as usize).min(MAX_PACKET_BYTES)
    } else {
        PRE_AUTH_MAX_BYTES
    }
}

/// Decode the BrokerLink PublishMeta layout (mirrors the BEAM contract)
/// to re-encode edge deliveries as MQTT for the browser.
fn decode_publish_meta(meta: &[u8]) -> Option<(String, u16, QoS, bool)> {
    if meta.len() < 7 {
        return None;
    }
    let topic_len = u16::from_be_bytes([meta[0], meta[1]]) as usize;
    if topic_len == 0 || meta.len() != 2 + topic_len + 5 {
        return None;
    }
    let topic = std::str::from_utf8(&meta[2..2 + topic_len]).ok()?;
    let base = 2 + topic_len;
    let packet_id = u16::from_be_bytes([meta[base], meta[base + 1]]);
    let qos = QoS::try_from(meta[base + 2]).ok()?;
    let retain = meta[base + 3] != 0;
    Some((topic.to_string(), packet_id, qos, retain))
}

// ---------------------------------------------------------------------------
// WebSocket handler.
// ---------------------------------------------------------------------------

fn normalize_origin(origin: &str) -> Option<(&'static str, String, u16)> {
    let s = origin.trim();
    let (scheme, rest) = if let Some(stripped) = s.strip_prefix("http://") {
        ("http", stripped)
    } else {
        ("https", s.strip_prefix("https://")?)
    };
    let host_port = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    let (host, port) = parse_host_port(host_port, scheme)?;
    Some((scheme, host, port))
}

#[cfg(test)]
fn normalize_host_port_from_origin(origin: &str) -> Option<(String, u16)> {
    let (_, host, port) = normalize_origin(origin)?;
    Some((host, port))
}

fn parse_host_port(host_port: &str, scheme: &str) -> Option<(String, u16)> {
    let host_port = host_port.trim();
    if host_port.is_empty() {
        return None;
    }
    if host_port.starts_with('[') {
        if let Some(end_bracket) = host_port.find(']') {
            let host = &host_port[..=end_bracket];
            let rest = &host_port[end_bracket + 1..];
            let port = if let Some(colon) = rest.strip_prefix(':') {
                colon.parse::<u16>().ok()?
            } else if scheme == "https" {
                443
            } else {
                80
            };
            return Some((host.to_ascii_lowercase(), port));
        }
        return None;
    }
    if let Some((h, p)) = host_port.rsplit_once(':') {
        if let Ok(port) = p.parse::<u16>() {
            return Some((h.to_ascii_lowercase(), port));
        }
    }
    let port = if scheme == "https" { 443 } else { 80 };
    Some((host_port.to_ascii_lowercase(), port))
}

fn normalize_host_port_from_host(host_hdr: &str) -> Option<(String, Option<u16>)> {
    let s = host_hdr.trim();
    if s.is_empty() {
        return None;
    }
    if s.starts_with('[') {
        if let Some(end_bracket) = s.find(']') {
            let host = &s[..=end_bracket];
            let rest = &s[end_bracket + 1..];
            let port = if let Some(colon) = rest.strip_prefix(':') {
                Some(colon.parse::<u16>().ok()?)
            } else {
                None
            };
            return Some((host.to_ascii_lowercase(), port));
        }
        return None;
    }
    if let Some((h, p)) = s.rsplit_once(':') {
        if let Ok(port) = p.parse::<u16>() {
            return Some((h.to_ascii_lowercase(), Some(port)));
        }
    }
    Some((s.to_ascii_lowercase(), None))
}

fn origin_matches_host(origin_str: &str, host_str: &str, expected_scheme: &str) -> bool {
    let Some((orig_scheme, orig_host, orig_port)) = normalize_origin(origin_str) else {
        return false;
    };
    if orig_scheme != expected_scheme {
        return false;
    }
    let Some((req_host, req_port)) = normalize_host_port_from_host(host_str) else {
        return false;
    };
    if orig_host != req_host {
        return false;
    }
    let expected_port = req_port.unwrap_or(if expected_scheme == "https" { 443 } else { 80 });
    orig_port == expected_port
}

fn validate_ws_origin(headers: &axum::http::HeaderMap, expected_scheme: &str) -> bool {
    let origin_value = headers.get(axum::http::header::ORIGIN);
    let origin_str = match origin_value {
        Some(val) => match val.to_str() {
            Ok(s) => s,
            Err(_) => return false,
        },
        None => return true,
    };
    let Some(host_hdr) = headers
        .get(axum::http::header::HOST)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    origin_matches_host(origin_str, host_hdr, expected_scheme)
}

fn ws_max_message_bytes(state: &ApiState) -> usize {
    (state.sessions.max_packet_size() as usize)
        .saturating_add(5)
        .clamp(1024, MAX_PACKET_BYTES)
}

/// Upgrade `GET /ws/mqtt` to an MQTT-over-WebSocket session.
pub async fn ws_mqtt_handler(
    ws: WebSocketUpgrade,
    uri: axum::http::Uri,
    headers: axum::http::HeaderMap,
    connect_info: Option<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    State(state): State<ApiState>,
) -> Response {
    let expected_scheme = if state.api_https {
        "https"
    } else if let Some(s) = uri.scheme_str() {
        if s.eq_ignore_ascii_case("https") {
            "https"
        } else {
            "http"
        }
    } else if state.trust_proxy_proto {
        match headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.split(',').next().unwrap_or("").trim())
        {
            Some(s) if s.eq_ignore_ascii_case("https") => "https",
            _ => "http",
        }
    } else {
        "http"
    };
    if !validate_ws_origin(&headers, expected_scheme) {
        return axum::http::StatusCode::FORBIDDEN.into_response();
    }
    let peerhost = connect_info.map(|axum::extract::ConnectInfo(addr)| addr.ip().to_string());
    let ws_max_bytes = ws_max_message_bytes(&state);
    ws.protocols(["mqtt", "mqttv3.1"])
        .max_message_size(ws_max_bytes)
        .max_frame_size(ws_max_bytes)
        .on_upgrade(move |socket| handle_socket(state, socket, peerhost))
}

struct WsSession {
    client_id: String,
    session_id: u64,
    level: u8,
    username: Option<String>,
    raw_username: Option<String>,
    peerhost: Option<String>,
    tenant: String,
    _tenant_conn_guard: Option<broker_session::tenant_limits::TenantConnGuard>,
}

async fn handle_socket(state: ApiState, mut socket: WebSocket, peerhost: Option<String>) {
    let conn_id = state.next_ws_conn_id();
    let (tx, mut rx) = mpsc::unbounded_channel::<BrokerFrame>();
    let mut tx = Some(tx);
    // Directed QoS 0 wakeup for this connection (D1-02): fan-out signals
    // exactly this task, never another socket.
    let waker = std::sync::Arc::new(tokio::sync::Notify::new());
    let mut session: Option<WsSession> = None;
    let mut carry: Vec<u8> = Vec::new();

    loop {
        tokio::select! {
            incoming = socket.recv() => {
                let msg = match incoming {
                    Some(Ok(msg)) => msg,
                    // Closed or transport error: unwind the session.
                    _ => break,
                };
                let Message::Binary(bytes) = msg else {
                    // Text frames are not MQTT: ignore, stay connected.
                    continue;
                };
                if drive_ws_binary_frame(
                    &state,
                    &mut socket,
                    &mut session,
                    conn_id,
                    peerhost.as_deref(),
                    &mut tx,
                    &waker,
                    &mut carry,
                    &bytes,
                )
                .await
                .is_err()
                {
                    break;
                }
                if session.is_none() && carry.is_empty() {
                    // CONNECT rejected and answered: fall through to close.
                    break;
                }
            }
            outbound = rx.recv() => {
                let Some(first) = outbound else { break };
                // Guaranteed frame first, then any queued QoS 0 for this
                // connection in sequence order (D1-02): QoS 0 rides the
                // bounded backlog, never the unbounded mailbox.
                let mut frames = vec![first];
                while let Ok(frame) = rx.try_recv() {
                    frames.push(frame);
                }
                frames.extend(state.conns.drain_qos0(conn_id, usize::MAX));
                frames.sort_by_key(|frame| frame.header.sequence_no);
                let mut ok = true;
                for frame in &frames {
                    if !forward_to_browser(&mut socket, frame, session.as_ref().map_or(4, |s| s.level)).await {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    break;
                }
            }
            () = waker.notified() => {
                // QoS-0-only burst for this connection (directed wakeup).
                // Drain both mailboxes in sequence order.
                if state.conns.qos0_len(conn_id) == 0 {
                    // Also opportunistically drain any guaranteed frames
                    // that arrived between the select and the check.
                    let mut extra = Vec::new();
                    while let Ok(frame) = rx.try_recv() {
                        extra.push(frame);
                    }
                    if extra.is_empty() {
                        continue;
                    }
                    extra.extend(state.conns.drain_qos0(conn_id, usize::MAX));
                    extra.sort_by_key(|frame| frame.header.sequence_no);
                    let mut ok = true;
                    for frame in &extra {
                        if !forward_to_browser(&mut socket, frame, session.as_ref().map_or(4, |s| s.level)).await {
                            ok = false;
                            break;
                        }
                    }
                    if !ok {
                        break;
                    }
                    continue;
                }
                let mut frames = Vec::new();
                while let Ok(frame) = rx.try_recv() {
                    frames.push(frame);
                }
                frames.extend(state.conns.drain_qos0(conn_id, usize::MAX));
                frames.sort_by_key(|frame| frame.header.sequence_no);
                let mut ok = true;
                for frame in &frames {
                    if !forward_to_browser(&mut socket, frame, session.as_ref().map_or(4, |s| s.level)).await {
                        ok = false;
                        break;
                    }
                }
                if !ok {
                    break;
                }
            }
        }
    }

    teardown_ws_session(&state, &session, conn_id, tx).await;
}

/// Process one WebSocket binary frame without copying an entire large frame
/// into `carry`. Coalesced complete MQTT packets are dispatched directly from
/// `&bytes`; only an incomplete packet spanning frames uses `carry` (bounded by
/// the active packet limit).
#[allow(clippy::too_many_arguments)]
async fn drive_ws_binary_frame(
    state: &ApiState,
    socket: &mut WebSocket,
    session: &mut Option<WsSession>,
    conn_id: u64,
    peerhost: Option<&str>,
    tx: &mut Option<mpsc::UnboundedSender<BrokerFrame>>,
    waker: &std::sync::Arc<tokio::sync::Notify>,
    carry: &mut Vec<u8>,
    bytes: &[u8],
) -> Result<(), ()> {
    let mut rest = bytes;
    if !carry.is_empty() {
        let max_buf = active_max_packet_bytes(state, session.is_some());
        let room = max_buf.saturating_sub(carry.len());
        let take = rest.len().min(room);
        carry.extend_from_slice(&rest[..take]);
        rest = &rest[take..];
        drive_packets(state, socket, session, conn_id, peerhost, tx, waker, carry).await?;
        if !carry.is_empty() {
            // Incomplete packet stays in carry; leftover bytes mean the packet exceeds max_buf.
            if !rest.is_empty() || carry.len() > max_buf {
                return Err(());
            }
            return Ok(());
        }
    }
    while !rest.is_empty() {
        let max_buf = active_max_packet_bytes(state, session.is_some());
        let header = match wire::fixed_header(rest) {
            Ok(Some(header)) => header,
            Ok(None) => {
                if rest.len() > max_buf {
                    return Err(());
                }
                carry.extend_from_slice(rest);
                return Ok(());
            }
            Err(_) => return Err(()),
        };
        let total = header.packet_len();
        if total > max_buf {
            return Err(());
        }
        if rest.len() < total {
            carry.extend_from_slice(rest);
            return Ok(());
        }
        let payload = &rest[header.header_len..total];
        rest = &rest[total..];
        handle_packet(
            state, socket, session, conn_id, peerhost, tx, waker, header, payload,
        )
        .await?;
    }
    Ok(())
}

/// Drain complete MQTT packets from the carry buffer. `Err(())` means a
/// protocol violation: the caller closes the socket.
#[allow(clippy::too_many_arguments)]
async fn drive_packets(
    state: &ApiState,
    socket: &mut WebSocket,
    session: &mut Option<WsSession>,
    conn_id: u64,
    peerhost: Option<&str>,
    tx: &mut Option<mpsc::UnboundedSender<BrokerFrame>>,
    waker: &std::sync::Arc<tokio::sync::Notify>,
    carry: &mut Vec<u8>,
) -> Result<(), ()> {
    loop {
        if carry.is_empty() {
            return Ok(());
        }
        let max_packet = active_max_packet_bytes(state, session.is_some());
        let header = match wire::fixed_header(carry) {
            Ok(Some(header)) => header,
            Ok(None) => return Ok(()),
            Err(_) => return Err(()),
        };
        let total = header.packet_len();
        if total > max_packet {
            return Err(());
        }
        if carry.len() < total {
            return Ok(());
        }
        let packet: Vec<u8> = carry.drain(..total).collect();
        let payload = &packet[header.header_len..];
        handle_packet(
            state, socket, session, conn_id, peerhost, tx, waker, header, payload,
        )
        .await?;
    }
}

async fn send_bin(socket: &mut WebSocket, bytes: Vec<u8>) -> bool {
    socket.send(Message::Binary(bytes)).await.is_ok()
}

#[allow(clippy::too_many_arguments)]
async fn handle_packet(
    state: &ApiState,
    socket: &mut WebSocket,
    session: &mut Option<WsSession>,
    conn_id: u64,
    peerhost: Option<&str>,
    tx: &mut Option<mpsc::UnboundedSender<BrokerFrame>>,
    waker: &std::sync::Arc<tokio::sync::Notify>,
    header: FixedHeader,
    payload: &[u8],
) -> Result<(), ()> {
    match (session.is_none(), header.kind) {
        // First packet must be CONNECT.
        (true, kind::CONNECT) => {
            let conn = match wire::decode_connect(payload) {
                Ok(conn) => conn,
                Err(WireError::Unsupported("protocol level")) => {
                    let mut out = Vec::with_capacity(4);
                    wire::encode_connack(false, CONNACK_UNACCEPTABLE_PROTOCOL_V3, 4, &mut out);
                    send_bin(socket, out).await;
                    return Err(());
                }
                Err(_) => return Err(()),
            };
            if conn.client_id.is_empty() {
                send_bin(
                    socket,
                    encode_connack_for_level(
                        conn.level,
                        false,
                        CONNACK_IDENTIFIER_REJECTED_V3,
                        CONNACK_CLIENT_ID_INVALID_V5,
                    ),
                )
                .await;
                return Err(());
            }
            // Enforce client, username, and peer-address bans before auth or quota.
            if state.bans.is_banned_in_tenant(
                broker_session::tenant::DEFAULT_TENANT_ID,
                &conn.client_id,
                conn.username.as_deref(),
                peerhost,
            ) {
                state.metrics.inc_auth_failures();
                state.alarms.activate_in_tenant(
                    broker_session::tenant::DEFAULT_TENANT_ID,
                    "banned_connect_rejected",
                    &format!("banned CONNECT refused for {}", conn.client_id),
                    serde_json::json!({"clientid": conn.client_id}),
                );
                send_bin(
                    socket,
                    encode_connack_for_level(
                        conn.level,
                        false,
                        CONNACK_NOT_AUTHORIZED_V3,
                        CONNACK_BANNED_V5,
                    ),
                )
                .await;
                return Err(());
            }
            // W2-02: authenticator-chain consult. Loads one lock-free
            // snapshot per connect and never takes the chain write lock;
            // publish and deliver never touch this store. A non-empty
            // chain with no enabled built-in slot fails closed (no live
            // backend can execute), mirroring the BrokerLink bind path.
            if !state.authn_chain.built_in_available() {
                // W2-08: attribute the no-live-backend refusal to the
                // first entry so status shows the outage. CONNECT-only;
                // publish and deliver never touch these counters.
                state.authn_chain.record_first_failed();
                send_bin(
                    socket,
                    encode_connack_for_level(
                        conn.level,
                        false,
                        CONNACK_BAD_CREDENTIALS_V3,
                        CONNACK_BAD_CREDENTIALS_V5,
                    ),
                )
                .await;
                return Err(());
            }
            // W2-05: authentication-settings consult. Loads one lock-free
            // snapshot per connect to observe the backend-failure flag
            // and never takes the settings write lock; publish and
            // deliver never touch this store. Only the built-in database
            // executes: an outage still fails closed (deny access and
            // log) even when the flag is set, until the checker pins the
            // intended behaviour.
            if state.authn_settings.ignore_backend_failures() {
                tracing::debug!(
                    client_id = %conn.client_id,
                    "ignore_backend_failures is set: console CONNECT still fails closed on auth failure"
                );
            }
            // A non-empty user store always wins: unauthenticated console
            // clients are rejected whenever users exist, matching the
            // BrokerLink bind path (0x05 in v3.1/v3.1.1, 0x87 in v5.0).
            if conn.username.is_none() && state.auth.user_count() > 0 {
                // W2-08: anonymous refusal is a failed verdict on the
                // first enabled built-in entry when one exists.
                // CONNECT-only; publish and deliver never touch these
                // counters.
                state.authn_chain.record_built_in_failed();
                send_bin(
                    socket,
                    encode_connack_for_level(
                        conn.level,
                        false,
                        CONNACK_NOT_AUTHORIZED_V3,
                        CONNACK_NOT_AUTHORIZED_V5,
                    ),
                )
                .await;
                return Err(());
            }
            if let Some(username) = conn.username.as_deref() {
                let password = conn.password.as_deref();
                if state
                    .auth
                    .authenticate(&conn.client_id, Some(username), password)
                    .await
                    .is_err()
                {
                    // W2-08: failed credential verdict. CONNECT-only;
                    // publish and deliver never touch these counters.
                    state.authn_chain.record_built_in_failed();
                    send_bin(
                        socket,
                        encode_connack_for_level(
                            conn.level,
                            false,
                            CONNACK_BAD_CREDENTIALS_V3,
                            CONNACK_BAD_CREDENTIALS_V5,
                        ),
                    )
                    .await;
                    return Err(());
                }
                // W2-03: record the successful credentialed CONNECT in the
                // node auth cache (one short lock, CONNECT-only; publish
                // and deliver never touch this store).
                state.authn_node_cache.record_success(username);
                // W2-08: successful credential verdict on the first
                // enabled built-in entry. CONNECT-only; publish and
                // deliver never touch these counters.
                state.authn_chain.record_built_in_success();
            }
            // Connection quotas apply to console clients exactly like
            // native binds through the shared bounded QuotaStore (release
            // happens in teardown via SessionManager::unbind_connection).
            // The liveness probe must precede get_or_create, which marks
            // resumed sessions connected.
            let incumbent_session = state.sessions.get(&conn.client_id);
            let incumbent_conn_id = incumbent_session.as_ref().and_then(|s| *s.conn_id.read());
            let same_user_takeover = incumbent_session.as_ref().is_some_and(|stored| {
                *stored.connected.read()
                    && stored.username.read().as_deref() == conn.username.as_deref()
            });
            // /ws/mqtt authenticates and operates strictly in the default tenant,
            // so quotas and bans must use the same default-tenant identity regardless
            // of whether the username contains `/`.
            let ws_tenant = broker_session::tenant::DEFAULT_TENANT_ID.to_string();
            let tenant_conn_guard = match state.tenant_quotas.try_acquire_conn(&ws_tenant) {
                Ok(guard) => guard,
                Err(_) => {
                    send_bin(
                        socket,
                        encode_connack_for_level(
                            conn.level,
                            false,
                            CONNACK_SERVER_UNAVAILABLE_V3,
                            CONNACK_QUOTA_EXCEEDED_V5,
                        ),
                    )
                    .await;
                    return Err(());
                }
            };
            let quota_key =
                broker_session::quota_store::quota_key(conn.username.as_deref(), &conn.client_id);
            let quota_store = state.sessions.quota();
            let acquired_slot: Option<String> = if same_user_takeover {
                None
            } else {
                let tenant_max = state
                    .tenant_quotas
                    .get_quota(&ws_tenant)
                    .and_then(|q| q.max_connections);
                if tenant_max == Some(0) {
                    send_bin(
                        socket,
                        encode_connack_for_level(
                            conn.level,
                            false,
                            CONNACK_SERVER_UNAVAILABLE_V3,
                            CONNACK_QUOTA_EXCEEDED_V5,
                        ),
                    )
                    .await;
                    return Err(());
                }
                let max = conn
                    .username
                    .as_deref()
                    .and_then(|u| state.auth.get_quotas(u))
                    .and_then(|quotas| quotas.max_connections)
                    .map(|limit| (limit > 0).then_some(limit))
                    .unwrap_or_else(|| {
                        quota_store
                            .default_max_connections()
                            .map(|default_max| match tenant_max {
                                Some(n) if n > 0 => {
                                    default_max.max(u32::try_from(n).unwrap_or(u32::MAX))
                                }
                                _ => default_max,
                            })
                    });
                match quota_store.acquire_connection(
                    broker_session::tenant::DEFAULT_TENANT_ID,
                    quota_key,
                    max,
                ) {
                    broker_session::quota_store::AcquireSlot::Acquired => {
                        Some(quota_key.to_string())
                    }
                    broker_session::quota_store::AcquireSlot::Unlimited => None,
                    broker_session::quota_store::AcquireSlot::Refused => {
                        state
                            .metrics
                            .set_quota_table_full_refusals(quota_store.table_full_refusals());
                        send_bin(
                            socket,
                            encode_connack_for_level(
                                conn.level,
                                false,
                                CONNACK_SERVER_UNAVAILABLE_V3,
                                CONNACK_QUOTA_EXCEEDED_V5,
                            ),
                        )
                        .await;
                        return Err(());
                    }
                }
            };
            // Only a backend-verified username can select a superuser.
            // Open mode (empty user store) verifies nothing.
            let verified_username = if conn.username.is_some() && state.auth.user_count() > 0 {
                conn.username.clone()
            } else {
                None
            };
            let verified_is_superuser = verified_username
                .as_deref()
                .is_some_and(|name| state.auth.is_superuser(name));
            let principal_mismatch = !conn.clean_start
                && state
                    .sessions
                    .get(&conn.client_id)
                    .is_some_and(|existing| existing.verified_username() != verified_username);
            if conn.clean_start || principal_mismatch {
                let stale = state.sessions.subscription_filters(&conn.client_id);
                for filter in &stale {
                    state.router.unsubscribe(filter, &conn.client_id);
                }
            }
            let (stored, present) = state
                .sessions
                .get_or_create(&conn.client_id, conn.clean_start || principal_mismatch);
            {
                let _route_guard = state.sessions.lock_route_guard();
                state.sessions.bind_session(&stored, conn_id);
            }
            if let Some(old_conn_id) = incumbent_conn_id.filter(|&old| old != conn_id) {
                state.conns.unregister(old_conn_id);
            }
            *stored.keepalive_secs.write() = conn.keepalive;
            *stored.username.write() = conn.username.clone();
            stored.set_protocol_version(conn.level);
            stored.set_verified_identity(verified_username.clone(), verified_is_superuser);
            stored.set_external_auth(false);
            if same_user_takeover {
                if let Some(inc) = incumbent_session.as_ref() {
                    if !std::sync::Arc::ptr_eq(&stored, inc) {
                        stored.set_quota_slot_key(inc.take_quota_slot_key());
                    }
                }
            } else {
                if let Some(old_key) = incumbent_session
                    .as_ref()
                    .and_then(|inc| inc.take_quota_slot_key())
                {
                    quota_store
                        .release_connection(broker_session::tenant::DEFAULT_TENANT_ID, &old_key);
                }
                stored.set_quota_slot_key(acquired_slot);
            }
            state.metrics.inc_connections();
            if let Some(sender) = tx.take() {
                state.conns.register(conn_id, sender);
            }
            // D1-02: label the mailbox for per-client shed accounting and
            // point it at this socket's directed wakeup.
            state.conns.set_client_label(conn_id, &conn.client_id);
            state.conns.set_waker(conn_id, waker);
            let session_present = conn.level != 3 && present;
            let level = conn.level;
            *session = Some(WsSession {
                client_id: conn.client_id,
                session_id: stored.id.0,
                level,
                username: verified_username,
                raw_username: conn.username,
                peerhost: peerhost.map(str::to_owned),
                tenant: ws_tenant,
                _tenant_conn_guard: tenant_conn_guard,
            });
            if !send_bin(
                socket,
                encode_connack_for_level(level, session_present, 0, 0),
            )
            .await
            {
                return Err(());
            }
            Ok(())
        }
        (true, _) => Err(()),
        (false, kind::SUBSCRIBE) => {
            handle_subscribe(state, socket, session, conn_id, payload).await
        }
        (false, kind::PUBLISH) => {
            handle_publish(state, socket, session, conn_id, header.flags, payload).await
        }
        (false, kind::PINGREQ) => {
            if !payload.is_empty() {
                return Err(());
            }
            let mut out = Vec::with_capacity(2);
            wire::encode_pingresp(&mut out);
            if !send_bin(socket, out).await {
                return Err(());
            }
            Ok(())
        }
        (false, kind::DISCONNECT) => {
            let sess = session.as_ref().ok_or(())?;
            let _ = wire::decode_disconnect(payload, sess.level).map_err(|_| ())?;
            Err(())
        }
        (false, kind::PUBACK) => {
            let sess = session.as_ref().ok_or(())?;
            let _ = wire::decode_ack(kind::PUBACK, payload, sess.level).map_err(|_| ())?;
            Ok(())
        }
        _ => Err(()),
    }
}

async fn handle_subscribe(
    state: &ApiState,
    socket: &mut WebSocket,
    session: &mut Option<WsSession>,
    conn_id: u64,
    payload: &[u8],
) -> Result<(), ()> {
    let sess = session.as_mut().ok_or(())?;
    if !state
        .sessions
        .session_for_conn(conn_id)
        .is_some_and(|s| s.client_id == sess.client_id)
    {
        return Err(());
    }
    let sub_pkt = wire::decode_subscribe(payload, sess.level).map_err(|_| ())?;
    if state.bans.is_banned_in_tenant(
        &sess.tenant,
        &sess.client_id,
        sess.raw_username.as_deref(),
        sess.peerhost.as_deref(),
    ) {
        let code = if sess.level == 5 {
            SUBACK_NOT_AUTHORIZED_V5
        } else {
            SUBACK_FAILURE
        };
        let codes = vec![code; sub_pkt.filters.len()];
        let mut out = Vec::with_capacity(5 + codes.len());
        wire::encode_suback(sub_pkt.packet_id, &codes, sess.level, &mut out);
        send_bin(socket, out).await;
        return Err(());
    }
    let mut codes = Vec::with_capacity(sub_pkt.filters.len());
    for (filter_str, options) in sub_pkt.filters {
        if sess.level == 5 && ((options & 0xC0) != 0 || ((options >> 4) & 0x03) == 3) {
            return Err(());
        }
        let requested_qos = if sess.level == 5 {
            options & 0x03
        } else {
            options
        };
        let code = match (TopicFilter::new(filter_str), QoS::try_from(requested_qos)) {
            (Ok(filter), Ok(qos)) => {
                if filter.as_str().starts_with("$delayed/") {
                    SUBACK_FAILURE
                } else if state
                    .auth
                    .authorize_subscribe_in_tenant_as(
                        broker_session::tenant::DEFAULT_TENANT_ID,
                        &sess.client_id,
                        sess.username.as_deref(),
                        &filter,
                    )
                    .await
                    .is_err()
                {
                    // Per-client decision cache (W2-01): record the denial
                    // for the management read. Bounded per-session insert
                    // on the console subscribe event only.
                    if let Some(session) = state.sessions.get(&sess.client_id) {
                        session.record_authz_decision(
                            "subscribe",
                            filter.as_str(),
                            requested_qos,
                            false,
                            false,
                        );
                    }
                    if sess.level == 5 {
                        SUBACK_NOT_AUTHORIZED_V5
                    } else {
                        SUBACK_FAILURE
                    }
                } else {
                    // B4-08 bound: a new entry past the subscription-table
                    // cap is denied fail closed with 0x80, registering
                    // nothing and changing no session state.
                    // Tenant scope (MT-02): console subscriptions carry
                    // the session's tenant. Console connects never run
                    // tenant assignment, so this is the default tenant
                    // until gateway identity is scoped.
                    // TODO(parity): what tenant should a console session
                    // act in once gateway identity carries one?
                    let _route_guard = state.sessions.lock_route_guard();
                    if !state
                        .sessions
                        .session_for_conn(conn_id)
                        .is_some_and(|s| s.client_id == sess.client_id)
                    {
                        return Err(());
                    }
                    let tenant = state
                        .sessions
                        .get(&sess.client_id)
                        .map(|stored| stored.tenant_id.read().clone())
                        .unwrap_or_else(|| broker_session::tenant::DEFAULT_TENANT_ID.to_string());
                    let stored = state.router.subscribe(
                        &filter,
                        Subscription {
                            client_id: sess.client_id.clone().into(),
                            conn_id,
                            qos,
                            group: None,
                            tenant: tenant.into(),
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 0,
                            subscription_id: 0,
                            session_id: sess.session_id,
                        },
                    );
                    if !stored {
                        SUBACK_FAILURE
                    } else {
                        // Per-client decision cache (W2-01): record the
                        // grant alongside the session mirror below. Same
                        // bounded insert, same event. Recorded only after
                        // the router accepts the entry so a quota denial
                        // records nothing.
                        if let Some(session) = state.sessions.get(&sess.client_id) {
                            session.record_authz_decision(
                                "subscribe",
                                filter.as_str(),
                                requested_qos,
                                false,
                                true,
                            );
                        }
                        state
                            .sessions
                            .add_subscription(&sess.client_id, filter.clone(), qos);
                        requested_qos
                    }
                }
            }
            _ => SUBACK_FAILURE,
        };
        codes.push(code);
    }
    let mut out = Vec::with_capacity(5 + codes.len());
    wire::encode_suback(sub_pkt.packet_id, &codes, sess.level, &mut out);
    if !send_bin(socket, out).await {
        return Err(());
    }
    Ok(())
}

async fn handle_publish(
    state: &ApiState,
    socket: &mut WebSocket,
    session: &Option<WsSession>,
    conn_id: u64,
    flags: u8,
    payload: &[u8],
) -> Result<(), ()> {
    let sess = session.as_ref().ok_or(())?;
    if !state
        .sessions
        .session_for_conn(conn_id)
        .is_some_and(|s| s.client_id == sess.client_id)
    {
        return Err(());
    }
    let publish = wire::decode_publish(flags, payload, sess.level).map_err(|_| ())?;
    let qos = QoS::try_from(publish.qos).map_err(|_| ())?;
    if !state.tenant_quotas.check_publish(&sess.tenant) {
        if qos == QoS::AtMostOnce {
            return Ok(());
        }
        let mut out = Vec::with_capacity(5);
        let ack_kind = if qos == QoS::AtLeastOnce {
            kind::PUBACK
        } else {
            kind::PUBREC
        };
        if sess.level == 5 {
            wire::encode_ack(
                ack_kind,
                publish.packet_id,
                CONNACK_QUOTA_EXCEEDED_V5,
                sess.level,
                &mut out,
            );
            let _ = send_bin(socket, out).await;
            return Ok(());
        }
        return Err(());
    }
    if state.bans.is_banned_in_tenant(
        broker_session::tenant::DEFAULT_TENANT_ID,
        &sess.client_id,
        sess.raw_username.as_deref(),
        sess.peerhost.as_deref(),
    ) {
        if sess.level == 5 {
            let mut out = Vec::with_capacity(5);
            match qos {
                QoS::AtMostOnce => {
                    wire::encode_disconnect_v5(DISCONNECT_BANNED_V5, &mut out);
                }
                QoS::AtLeastOnce => {
                    wire::encode_ack(
                        kind::PUBACK,
                        publish.packet_id,
                        PUBACK_NOT_AUTHORIZED_V5,
                        sess.level,
                        &mut out,
                    );
                }
                QoS::ExactlyOnce => {
                    wire::encode_ack(
                        kind::PUBREC,
                        publish.packet_id,
                        PUBACK_NOT_AUTHORIZED_V5,
                        sess.level,
                        &mut out,
                    );
                }
            }
            send_bin(socket, out).await;
        }
        return Err(());
    }
    if publish.topic.starts_with("$delayed/") {
        // Console boundary: delayed markers are dropped, never stored.
        tracing::warn!("WS console dropped $delayed publish (unsupported here)");
        if qos == QoS::AtLeastOnce {
            let mut out = Vec::with_capacity(5);
            wire::encode_ack(kind::PUBACK, publish.packet_id, 0, sess.level, &mut out);
            send_bin(socket, out).await;
        }
        return Ok(());
    }
    let topic = Topic::new(publish.topic).map_err(|_| ())?;
    // Per-client decision cache (W2-01): record the console publish
    // decision for the management read. One bounded per-session insert
    // on the console publish event only; delivery never touches it.
    let publish_allowed = state
        .auth
        .authorize_publish_in_tenant_as(
            broker_session::tenant::DEFAULT_TENANT_ID,
            &sess.client_id,
            sess.username.as_deref(),
            &topic,
        )
        .await
        .is_ok();
    if let Some(session) = state.sessions.get(&sess.client_id) {
        // Console publishes never carry retain (no retain flag on the
        // console path), so the entry records `retain = false`.
        session.record_authz_decision(
            "publish",
            topic.as_str(),
            u8::from(qos),
            false,
            publish_allowed,
        );
    }
    if !publish_allowed {
        if qos == QoS::AtLeastOnce {
            let mut out = Vec::with_capacity(5);
            let reason = if sess.level == 5 {
                PUBACK_NOT_AUTHORIZED_V5
            } else {
                0
            };
            wire::encode_ack(
                kind::PUBACK,
                publish.packet_id,
                reason,
                sess.level,
                &mut out,
            );
            send_bin(socket, out).await;
        }
        return Ok(());
    }
    // Rate policing through the shared bounded QuotaStore (matches native MQTT).
    let quota_allowed = {
        let quota_store = state.sessions.quota();
        let stored_sess = state.sessions.get(&sess.client_id);
        let username_guard = stored_sess.as_ref().map(|s| s.username.read());
        let username = username_guard
            .as_deref()
            .and_then(|opt| opt.as_deref())
            .or(sess.username.as_deref());
        let user_quotas = username.and_then(|u| state.auth.get_quotas(u));
        let rate = user_quotas
            .as_ref()
            .and_then(|q| q.max_publish_rate)
            .unwrap_or_else(|| quota_store.default_max_publish_rate());
        if rate == 0 {
            true
        } else {
            let burst = user_quotas
                .as_ref()
                .filter(|q| q.max_publish_rate.is_some())
                .and_then(|q| q.max_publish_burst)
                .unwrap_or_else(|| {
                    broker_session::quota_store::compute_burst(rate, quota_store.burst_multiplier())
                });
            let key = broker_session::quota_store::quota_key(username, &sess.client_id);
            let ok = quota_store.check_publish_budget(
                broker_session::tenant::DEFAULT_TENANT_ID,
                key,
                rate,
                burst,
            );
            if !ok {
                let refusals = quota_store.table_full_refusals();
                if refusals > 0 {
                    state.metrics.set_quota_table_full_refusals(refusals);
                }
            }
            ok
        }
    };
    if !quota_allowed {
        state.metrics.inc_messages_dropped();
        state.metrics.inc_overload_dropped();
        match qos {
            QoS::AtMostOnce => return Ok(()),
            QoS::AtLeastOnce | QoS::ExactlyOnce => {
                if sess.level == 5 {
                    let pkt_kind = if qos == QoS::AtLeastOnce {
                        kind::PUBACK
                    } else {
                        kind::PUBREC
                    };
                    let mut out = Vec::with_capacity(5);
                    wire::encode_ack(
                        pkt_kind,
                        publish.packet_id,
                        PUBACK_QUOTA_EXCEEDED_V5,
                        sess.level,
                        &mut out,
                    );
                    send_bin(socket, out).await;
                    return Ok(());
                }
                // MQTT 3.1.1 has no PUBACK/PUBREC reason code: drop and close.
                return Err(());
            }
        }
    }
    if !state
        .sessions
        .session_for_conn(conn_id)
        .is_some_and(|s| s.client_id == sess.client_id)
    {
        return Err(());
    }
    state.metrics.inc_messages_received();
    let mut delivered = 0u64;
    // Tenant scope (MT-02, MT-03): console publishes fan out in the
    // default tenant only (console sessions never run tenant
    // assignment), so one tenant's subscriptions never observe console
    // traffic from another tenant's topic space. Mismatches deliver
    // nothing, counted, never an error to the publisher.
    // TODO(parity): what tenant should a console session act in once
    // gateway identity carries one?
    let (matched, tenant_skipped) = state.router.matches_in_tenant_counted(
        &topic,
        None,
        broker_session::tenant::DEFAULT_TENANT_ID,
    );
    if tenant_skipped > 0 {
        state.metrics.inc_tenant_mismatch_dropped_by(tenant_skipped);
    }
    let payload_bytes = Bytes::copy_from_slice(publish.payload);
    match ws_rule_dispatch_semaphore().clone().try_acquire_owned() {
        Ok(permit) => {
            let engine = state.engine.clone();
            let metrics = state.metrics.clone();
            let rule_topic = topic.clone();
            let rule_payload = payload_bytes.clone();
            let sink: std::sync::Arc<dyn broker_rules::BrokerSink> =
                std::sync::Arc::new(crate::v5::clients::ApiBrokerSink {
                    router: state.router.clone(),
                    sessions: state.sessions.clone(),
                    conns: state.conns.clone(),
                    metrics: state.metrics.clone(),
                });
            tokio::spawn(async move {
                let _permit = permit;
                let fired = engine
                    .dispatch_ingress_in_tenant(
                        broker_session::tenant::DEFAULT_TENANT_ID,
                        &rule_topic,
                        &rule_payload,
                        qos,
                        &sink,
                    )
                    .await;
                metrics.inc_rules_executed_by(fired as u64);
            });
        }
        Err(_) => {
            state.metrics.inc_overload_dropped();
        }
    }
    for sub in matched {
        let Some(target) = state.sessions.get_in_tenant(
            broker_session::tenant::DEFAULT_TENANT_ID,
            sub.client_id.as_ref(),
        ) else {
            continue;
        };
        if sub.session_id != 0 && target.id.0 != sub.session_id {
            continue;
        }
        if !*target.connected.read() {
            continue;
        }
        let Some(dest) = *target.conn_id.read() else {
            continue;
        };
        let effective = std::cmp::min(u8::from(qos), u8::from(sub.qos));
        let downlink_id = if effective == 0 {
            0u16
        } else {
            match target.try_next_packet_id() {
                Some(id) => id,
                None => {
                    state.metrics.inc_messages_dropped();
                    continue;
                }
            }
        };
        let meta = publish_meta_bytes(publish.topic, downlink_id, effective);
        if let Ok(frame) = BrokerFrame::new(
            OpCode::PublishOut,
            dest,
            0,
            Bytes::from(meta),
            payload_bytes.clone(),
        ) {
            // Outcome counting: dead mailboxes are already counted
            // inside `ConnTable::route`, never as deliveries.
            if state.conns.route(dest, frame) {
                delivered += 1;
            }
        }
    }
    state.metrics.inc_messages_forwarded_by(delivered);
    if qos == QoS::AtLeastOnce {
        let mut out = Vec::with_capacity(5);
        wire::encode_ack(kind::PUBACK, publish.packet_id, 0, sess.level, &mut out);
        send_bin(socket, out).await;
    }
    Ok(())
}

/// Encode the BrokerLink PublishMeta layout (mirrors the BEAM contract):
/// `TopicLen:16be | Topic | PacketId:16be | QoS:8 | Retain:8 | Dup:8`.
fn publish_meta_bytes(topic: &str, packet_id: u16, qos: u8) -> Vec<u8> {
    let mut meta = Vec::with_capacity(2 + topic.len() + 5);
    meta.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    meta.extend_from_slice(topic.as_bytes());
    meta.extend_from_slice(&packet_id.to_be_bytes());
    meta.push(qos);
    meta.push(0u8);
    meta.push(0u8);
    meta
}

/// Re-encode an edge `PublishOut` frame as MQTT for the browser.
async fn forward_to_browser(socket: &mut WebSocket, frame: &BrokerFrame, level: u8) -> bool {
    if frame.header.opcode != OpCode::PublishOut {
        return true;
    }
    let Some((topic, packet_id, qos, _retain)) = decode_publish_meta(&frame.metadata) else {
        return true;
    };
    let mut out = Vec::new();
    let publish = wire::PublishOut {
        dup: false,
        qos: u8::from(qos),
        retain: false,
        topic: &topic,
        packet_id,
        alias: 0,
        subscription_id: 0,
        subscription_ids: &[],
        payload_format: 0,
        message_expiry: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: &[],
        payload: &frame.payload,
    };
    if wire::encode_publish(&publish, level, &mut out).is_err() {
        return true;
    }
    send_bin(socket, out).await
}

/// Unwind one WS session: detach, forget the mailbox, drop metrics and
/// tracked subscriptions.
async fn teardown_ws_session(
    state: &ApiState,
    session: &Option<WsSession>,
    conn_id: u64,
    tx: Option<mpsc::UnboundedSender<BrokerFrame>>,
) {
    if let Some(sender) = tx {
        state.conns.prune_sender(&sender);
    }
    state.conns.unregister(conn_id);
    if let Some(sess) = session {
        let _route_guard = state.sessions.lock_route_guard();
        if state
            .sessions
            .session_for_conn(conn_id)
            .is_some_and(|s| s.client_id == sess.client_id)
        {
            let swept = state.sessions.unbind_connection(&sess.client_id, conn_id);
            state.metrics.dec_connections();
            for filter in &swept {
                state.router.unsubscribe(filter, &sess.client_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_connack_for_level_versions() {
        assert_eq!(
            encode_connack_for_level(
                3,
                false,
                CONNACK_IDENTIFIER_REJECTED_V3,
                CONNACK_CLIENT_ID_INVALID_V5
            ),
            vec![0x20, 0x02, 0x00, 0x02]
        );
        assert_eq!(
            encode_connack_for_level(4, true, 0x00, 0x00),
            vec![0x20, 0x02, 0x01, 0x00]
        );
        assert_eq!(
            encode_connack_for_level(
                5,
                false,
                CONNACK_IDENTIFIER_REJECTED_V3,
                CONNACK_CLIENT_ID_INVALID_V5
            ),
            vec![0x20, 0x03, 0x00, 0x85, 0x00]
        );
        assert_eq!(
            encode_connack_for_level(5, true, 0x00, 0x00),
            vec![0x20, 0x03, 0x01, 0x00, 0x00]
        );
    }

    #[test]
    fn test_origin_host_port_normalization_and_matching() {
        assert_eq!(
            normalize_host_port_from_origin("http://localhost:18083"),
            Some(("localhost".to_string(), 18083))
        );
        assert_eq!(
            normalize_host_port_from_origin("https://example.com"),
            Some(("example.com".to_string(), 443))
        );
        assert_eq!(
            normalize_host_port_from_origin("http://example.com"),
            Some(("example.com".to_string(), 80))
        );
        assert_eq!(
            normalize_host_port_from_origin("http://[::1]:8083"),
            Some(("[::1]".to_string(), 8083))
        );
        assert_eq!(normalize_host_port_from_origin("null"), None);
        assert_eq!(normalize_host_port_from_origin("file:///etc/hosts"), None);

        assert_eq!(
            normalize_host_port_from_host("localhost:18083"),
            Some(("localhost".to_string(), Some(18083)))
        );
        assert_eq!(
            normalize_host_port_from_host("example.com"),
            Some(("example.com".to_string(), None))
        );
        assert_eq!(
            normalize_host_port_from_host("[::1]:8083"),
            Some(("[::1]".to_string(), Some(8083)))
        );

        // Matching Host and scheme
        assert!(origin_matches_host(
            "http://localhost:18083",
            "localhost:18083",
            "http"
        ));
        assert!(origin_matches_host(
            "http://127.0.0.1:8083",
            "127.0.0.1:8083",
            "http"
        ));
        assert!(origin_matches_host(
            "http://example.com",
            "example.com",
            "http"
        ));
        assert!(!origin_matches_host(
            "https://example.com",
            "example.com",
            "http"
        ));
        assert!(origin_matches_host(
            "https://example.com",
            "example.com",
            "https"
        ));
        assert!(!origin_matches_host(
            "http://example.com",
            "example.com",
            "https"
        ));
        assert!(!origin_matches_host(
            "http://attacker.com:18083",
            "localhost:18083",
            "http"
        ));
        assert!(!origin_matches_host(
            "http://localhost:18083",
            "localhost:18084",
            "http"
        ));
        assert!(!origin_matches_host(
            "http://localhost:8080",
            "localhost",
            "http"
        ));
    }

    #[test]
    fn test_https_and_proxy_origin_scheme_derivation() {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(axum::http::header::HOST, "example.com".parse().unwrap());

        headers.insert(
            axum::http::header::ORIGIN,
            "https://example.com".parse().unwrap(),
        );
        assert!(validate_ws_origin(&headers, "https"));
        assert!(!validate_ws_origin(&headers, "http"));

        headers.insert(
            axum::http::header::ORIGIN,
            "http://example.com".parse().unwrap(),
        );
        assert!(!validate_ws_origin(&headers, "https"));
        assert!(validate_ws_origin(&headers, "http"));
    }

    #[test]
    fn test_ws_max_message_bytes_tracks_session_limit() {
        let state = ApiState::standalone(std::sync::Arc::new(broker_rules::RuleEngine::new(
            64,
            broker_rules::BackpressurePolicy::DropNewest,
        )));
        let expected = (state.sessions.max_packet_size() as usize)
            .saturating_add(5)
            .clamp(1024, MAX_PACKET_BYTES);
        assert_eq!(ws_max_message_bytes(&state), expected);
        assert!(ws_max_message_bytes(&state) < MAX_PACKET_BYTES);
    }
    fn mqtt_connect_with_clean_start(client_id: &str, clean_start: bool) -> Vec<u8> {
        let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 4];
        body.push(if clean_start { 0x02 } else { 0x00 });
        body.extend_from_slice(&60u16.to_be_bytes());
        crate::tests::mqtt_str(&mut body, client_id);
        let mut packet = vec![0x10];
        packet.extend_from_slice(&crate::tests::mqtt_remaining(body.len()));
        packet.extend_from_slice(&body);
        packet
    }

    async fn assert_ws_closed(client: &mut crate::tests::WsClient) {
        let res = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(msg) = client.recv_msg().await {
                assert!(
                    msg.is_empty(),
                    "expected close frame or EOF, got MQTT packet: {msg:?}"
                );
            }
        })
        .await;
        assert!(
            res.is_ok(),
            "timed out waiting for superseded socket to close"
        );
    }

    fn mqtt_connect_v5(
        client_id: &str,
        username: Option<&str>,
        password: Option<&[u8]>,
    ) -> Vec<u8> {
        let mut body = vec![0, 4, b'M', b'Q', b'T', b'T', 5];
        let mut flags = 0x02u8;
        if username.is_some() {
            flags |= 0x80;
        }
        if password.is_some() {
            flags |= 0x40;
        }
        body.push(flags);
        body.extend_from_slice(&60u16.to_be_bytes());
        body.push(0x00); // properties length
        crate::tests::mqtt_str(&mut body, client_id);
        if let Some(user) = username {
            crate::tests::mqtt_str(&mut body, user);
        }
        if let Some(pass) = password {
            body.extend_from_slice(&(pass.len() as u16).to_be_bytes());
            body.extend_from_slice(pass);
        }
        let mut packet = vec![0x10];
        packet.extend_from_slice(&crate::tests::mqtt_remaining(body.len()));
        packet.extend_from_slice(&body);
        packet
    }

    fn mqtt_subscribe_v5(pid: u16, subs: &[(&str, u8)]) -> Vec<u8> {
        let mut body = pid.to_be_bytes().to_vec();
        body.push(0x00); // properties length
        for (filter, qos) in subs {
            crate::tests::mqtt_str(&mut body, filter);
            body.push(*qos);
        }
        let mut packet = vec![0x82];
        packet.extend_from_slice(&crate::tests::mqtt_remaining(body.len()));
        packet.extend_from_slice(&body);
        packet
    }

    fn mqtt_publish_v5(topic: &str, pid: u16, qos: u8, payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        crate::tests::mqtt_str(&mut body, topic);
        if qos > 0 {
            body.extend_from_slice(&pid.to_be_bytes());
        }
        body.push(0x00); // properties length
        body.extend_from_slice(payload);
        let mut packet = vec![0x30 | (qos << 1)];
        packet.extend_from_slice(&crate::tests::mqtt_remaining(body.len()));
        packet.extend_from_slice(&body);
        packet
    }

    async fn setup_ban_test_server(
        username: &str,
        password: &str,
        ban_as: &str,
        ban_who: &str,
    ) -> (crate::tests::TestServer, crate::tests::TestState, String) {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;
        let (user_status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                serde_json::json!({
                    "username": username,
                    "password": password,
                    "quotas": {"max_connections": 1}
                }),
                &token,
            )
            .await;
        assert_eq!(user_status, 201);
        let (ban_status, _) = server
            .post_auth(
                "/api/v1/banned",
                serde_json::json!({
                    "as": ban_as,
                    "who": ban_who,
                    "reason": "regression-test"
                }),
                &token,
            )
            .await;
        assert_eq!(ban_status, 200);
        (server, state, token)
    }

    async fn assert_connect_ban_rejected(
        server: &crate::tests::TestServer,
        state: &crate::tests::TestState,
        client_id: &str,
        username: &str,
        password: &str,
    ) {
        let before_failures = state.metrics.snapshot().auth_failures;

        let mut ws3 = crate::tests::WsClient::connect(server.port).await;
        ws3.send_bin(&crate::tests::mqtt_connect(
            client_id,
            Some(username),
            Some(password.as_bytes()),
        ))
        .await;
        let ack3 = ws3.recv_msg().await.expect("v3.1.1 connack");
        assert_eq!(crate::tests::mqtt_packet_type(&ack3), 2);
        assert_eq!(ack3[3], CONNACK_NOT_AUTHORIZED_V3);
        assert_ws_closed(&mut ws3).await;

        let mut ws5 = crate::tests::WsClient::connect(server.port).await;
        ws5.send_bin(&mqtt_connect_v5(
            client_id,
            Some(username),
            Some(password.as_bytes()),
        ))
        .await;
        let ack5 = ws5.recv_msg().await.expect("v5.0 connack");
        assert_eq!(crate::tests::mqtt_packet_type(&ack5), 2);
        assert_eq!(ack5[3], CONNACK_BANNED_V5);
        assert_ws_closed(&mut ws5).await;

        assert!(
            state.sessions.get(client_id).is_none(),
            "banned connect must not create a session"
        );
        assert_eq!(
            state.sessions.quota().tracked_keys(),
            0,
            "banned connect must not consume a quota slot"
        );
        assert!(
            state.metrics.snapshot().auth_failures >= before_failures + 2,
            "banned connect must increment auth_failures"
        );
        assert!(
            state
                .alarms
                .list_active_in_tenant(broker_session::tenant::DEFAULT_TENANT_ID)
                .iter()
                .any(|alarm| alarm.name == "banned_connect_rejected"),
            "banned connect must raise banned_connect_rejected alarm"
        );
    }

    #[tokio::test]
    async fn ws_rejects_banned_client_id_on_connect() {
        let (server, state, _token) =
            setup_ban_test_server("cid-user", "ban-pass", "clientid", "banned-cid").await;
        assert_connect_ban_rejected(&server, &state, "banned-cid", "cid-user", "ban-pass").await;
    }

    #[tokio::test]
    async fn ws_rejects_banned_username_on_connect() {
        let (server, state, _token) =
            setup_ban_test_server("banned-user", "ban-pass", "username", "banned-user").await;
        assert_connect_ban_rejected(&server, &state, "allowed-cid", "banned-user", "ban-pass")
            .await;
    }

    #[tokio::test]
    async fn ws_rejects_banned_peerhost_on_connect() {
        let (server, state, _token) =
            setup_ban_test_server("ip-user", "ban-pass", "peerhost", "127.0.0.1").await;
        assert_connect_ban_rejected(&server, &state, "ip-cid", "ip-user", "ban-pass").await;
    }

    async fn ban_client_id(server: &crate::tests::TestServer, token: &str, client_id: &str) {
        let (status, _) = server
            .post_auth(
                "/api/v1/banned",
                serde_json::json!({
                    "as": "clientid",
                    "who": client_id,
                    "reason": "mid-session-ban"
                }),
                token,
            )
            .await;
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn ws_disconnects_and_refuses_publish_and_subscribe_when_banned_mid_session() {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;

        let mut watcher = crate::tests::WsClient::connect(server.port).await;
        watcher
            .send_bin(&mqtt_connect_with_clean_start("ban-watcher", true))
            .await;
        let wack = watcher.recv_msg().await.expect("watcher connack");
        assert_eq!(wack[3], 0);
        watcher
            .send_bin(&crate::tests::mqtt_subscribe(1, &[("ban/test/#", 1)]))
            .await;
        let wsub = watcher.recv_msg().await.expect("watcher suback");
        assert_eq!(crate::tests::mqtt_packet_type(&wsub), 9);

        // 1. MQTT v3.1.1 SUBSCRIBE refused with 0x80 and socket closed.
        let mut sub3 = crate::tests::WsClient::connect(server.port).await;
        sub3.send_bin(&mqtt_connect_with_clean_start("mid-sub-311", true))
            .await;
        assert_eq!(sub3.recv_msg().await.expect("sub3 connack")[3], 0);
        ban_client_id(&server, &token, "mid-sub-311").await;
        sub3.send_bin(&crate::tests::mqtt_subscribe(2, &[("ban/sub3", 1)]))
            .await;
        let suback3 = sub3.recv_msg().await.expect("sub3 suback");
        assert_eq!(crate::tests::mqtt_packet_type(&suback3), 9);
        assert_eq!(&suback3[4..], &[SUBACK_FAILURE]);
        assert_ws_closed(&mut sub3).await;
        assert!(state
            .router
            .matches(&Topic::new("ban/sub3").expect("valid topic"))
            .is_empty());

        // 2. MQTT v5.0 SUBSCRIBE refused with 0x87 and socket closed.
        let mut sub5 = crate::tests::WsClient::connect(server.port).await;
        sub5.send_bin(&mqtt_connect_v5("mid-sub-5", None, None))
            .await;
        assert_eq!(sub5.recv_msg().await.expect("sub5 connack")[3], 0);
        ban_client_id(&server, &token, "mid-sub-5").await;
        sub5.send_bin(&mqtt_subscribe_v5(3, &[("ban/sub5", 1)]))
            .await;
        let suback5 = sub5.recv_msg().await.expect("sub5 suback");
        assert_eq!(crate::tests::mqtt_packet_type(&suback5), 9);
        assert_eq!(&suback5[5..], &[SUBACK_NOT_AUTHORIZED_V5]);
        assert_ws_closed(&mut sub5).await;
        assert!(state
            .router
            .matches(&Topic::new("ban/sub5").expect("valid topic"))
            .is_empty());

        // 3. MQTT v3.1.1 PUBLISH QoS 0 dropped and socket closed.
        let mut pub0_3 = crate::tests::WsClient::connect(server.port).await;
        pub0_3
            .send_bin(&mqtt_connect_with_clean_start("mid-pub0-311", true))
            .await;
        assert_eq!(pub0_3.recv_msg().await.expect("pub0_3 connack")[3], 0);
        ban_client_id(&server, &token, "mid-pub0-311").await;
        pub0_3
            .send_bin(&crate::tests::mqtt_publish("ban/test/q0", 0, 0, b"drop"))
            .await;
        assert_ws_closed(&mut pub0_3).await;

        // 4. MQTT v3.1.1 PUBLISH QoS 1 dropped and socket closed.
        let mut pub1_3 = crate::tests::WsClient::connect(server.port).await;
        pub1_3
            .send_bin(&mqtt_connect_with_clean_start("mid-pub1-311", true))
            .await;
        assert_eq!(pub1_3.recv_msg().await.expect("pub1_3 connack")[3], 0);
        ban_client_id(&server, &token, "mid-pub1-311").await;
        pub1_3
            .send_bin(&crate::tests::mqtt_publish("ban/test/q1", 10, 1, b"drop"))
            .await;
        assert_ws_closed(&mut pub1_3).await;

        // 5. MQTT v5.0 PUBLISH QoS 0 sends DISCONNECT 0x8A and closes socket.
        let mut pub0_5 = crate::tests::WsClient::connect(server.port).await;
        pub0_5
            .send_bin(&mqtt_connect_v5("mid-pub0-5", None, None))
            .await;
        assert_eq!(pub0_5.recv_msg().await.expect("pub0_5 connack")[3], 0);
        ban_client_id(&server, &token, "mid-pub0-5").await;
        pub0_5
            .send_bin(&mqtt_publish_v5("ban/test/q0v5", 0, 0, b"drop"))
            .await;
        let disc5 = pub0_5.recv_msg().await.expect("pub0_5 disconnect");
        assert_eq!(crate::tests::mqtt_packet_type(&disc5), 14);
        assert_eq!(disc5[2], DISCONNECT_BANNED_V5);
        assert_ws_closed(&mut pub0_5).await;

        // 6. MQTT v5.0 PUBLISH QoS 1 sends PUBACK 0x87 and closes socket.
        let mut pub1_5 = crate::tests::WsClient::connect(server.port).await;
        pub1_5
            .send_bin(&mqtt_connect_v5("mid-pub1-5", None, None))
            .await;
        assert_eq!(pub1_5.recv_msg().await.expect("pub1_5 connack")[3], 0);
        ban_client_id(&server, &token, "mid-pub1-5").await;
        pub1_5
            .send_bin(&mqtt_publish_v5("ban/test/q1v5", 11, 1, b"drop"))
            .await;
        let puback5 = pub1_5.recv_msg().await.expect("pub1_5 puback");
        assert_eq!(crate::tests::mqtt_packet_type(&puback5), 4);
        assert_eq!(puback5[4], PUBACK_NOT_AUTHORIZED_V5);
        assert_ws_closed(&mut pub1_5).await;

        let no_delivery =
            tokio::time::timeout(std::time::Duration::from_millis(100), watcher.recv_msg()).await;
        assert!(
            no_delivery.is_err(),
            "banned mid-session publishes must not deliver"
        );
    }

    async fn run_ws_to_ws_takeover(clean_start: bool) {
        let (server, state) = crate::tests::TestServer::start().await;
        let client_id = if clean_start {
            "ws-takeover-clean"
        } else {
            "ws-takeover-persistent"
        };

        let mut ws1 = crate::tests::WsClient::connect(server.port).await;
        ws1.send_bin(&mqtt_connect_with_clean_start(client_id, clean_start))
            .await;
        let ack1 = ws1.recv_msg().await.expect("ws1 connack");
        assert_eq!(crate::tests::mqtt_packet_type(&ack1), 2);
        assert_eq!(ack1[3], 0);
        ws1.send_bin(&crate::tests::mqtt_subscribe(1, &[("a/b", 1)]))
            .await;
        let suback1 = ws1.recv_msg().await.expect("ws1 suback");
        assert_eq!(crate::tests::mqtt_packet_type(&suback1), 9);
        assert_eq!(&suback1[4..], &[1]);

        let mut ws2 = crate::tests::WsClient::connect(server.port).await;
        ws2.send_bin(&mqtt_connect_with_clean_start(client_id, clean_start))
            .await;
        let ack2 = ws2.recv_msg().await.expect("ws2 connack");
        assert_eq!(crate::tests::mqtt_packet_type(&ack2), 2);
        assert_eq!(ack2[3], 0);
        ws2.send_bin(&crate::tests::mqtt_subscribe(2, &[("a/b", 1)]))
            .await;
        let suback2 = ws2.recv_msg().await.expect("ws2 suback");
        assert_eq!(crate::tests::mqtt_packet_type(&suback2), 9);
        assert_eq!(&suback2[4..], &[1]);

        assert_ws_closed(&mut ws1).await;
        drop(ws1);

        let subs = state
            .router
            .matches(&Topic::new("a/b").expect("valid topic"));
        assert_eq!(
            subs.len(),
            1,
            "replacement subscription must remain active after old socket closes"
        );
        assert_ne!(
            subs.iter().next().expect("active subscription").session_id,
            0,
            "session_id must be non-zero"
        );

        let mut publ = crate::tests::WsClient::connect(server.port).await;
        publ.send_bin(&mqtt_connect_with_clean_start("ws-pub", true))
            .await;
        let pub_ack = publ.recv_msg().await.expect("pub connack");
        assert_eq!(pub_ack[3], 0);
        publ.send_bin(&crate::tests::mqtt_publish("a/b", 10, 1, b"after-takeover"))
            .await;
        let puback = publ.recv_msg().await.expect("puback");
        assert_eq!(crate::tests::mqtt_packet_type(&puback), 4);

        let delivery = tokio::time::timeout(std::time::Duration::from_secs(2), ws2.recv_msg())
            .await
            .expect("delivery timeout")
            .expect("ws2 delivery");
        assert_eq!(crate::tests::mqtt_packet_type(&delivery), 3);
        assert!(delivery.ends_with(b"after-takeover"));
    }

    #[tokio::test]
    async fn ws_to_ws_takeover_preserves_replacement_subscriptions() {
        run_ws_to_ws_takeover(true).await;
        run_ws_to_ws_takeover(false).await;
    }

    async fn run_ws_to_native_takeover(clean_start: bool) {
        let (server, state) = crate::tests::TestServer::start().await;
        let client_id = if clean_start {
            "ws-to-native-clean"
        } else {
            "ws-to-native-persistent"
        };

        let mut ws1 = crate::tests::WsClient::connect(server.port).await;
        ws1.send_bin(&mqtt_connect_with_clean_start(client_id, clean_start))
            .await;
        let ack1 = ws1.recv_msg().await.expect("ws1 connack");
        assert_eq!(ack1[3], 0);
        ws1.send_bin(&crate::tests::mqtt_subscribe(1, &[("a/b", 1)]))
            .await;
        let suback1 = ws1.recv_msg().await.expect("ws1 suback");
        assert_eq!(crate::tests::mqtt_packet_type(&suback1), 9);

        let old_conn_id = state
            .sessions
            .get(client_id)
            .and_then(|s| *s.conn_id.read())
            .expect("ws1 conn_id");

        let native_conn_id = 900_001u64 + u64::from(!clean_start);
        let (native_tx, mut native_rx) = mpsc::unbounded_channel();
        state.conns.register(native_conn_id, native_tx);
        if clean_start {
            let stale = state.sessions.subscription_filters(client_id);
            for filter in &stale {
                state.router.unsubscribe(filter, client_id);
            }
        }
        let (native_sess, _) = state.sessions.get_or_create(client_id, clean_start);
        {
            let _route_guard = state.sessions.lock_route_guard();
            state.sessions.bind_session(&native_sess, native_conn_id);
        }
        let filter = TopicFilter::new("a/b").expect("valid filter");
        assert!(state.router.subscribe(
            &filter,
            Subscription {
                client_id: client_id.into(),
                conn_id: native_conn_id,
                qos: QoS::AtLeastOnce,
                group: None,
                tenant: broker_session::tenant::DEFAULT_TENANT_ID.into(),
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
                subscription_id: 0,
                session_id: native_sess.id.0,
            },
        ));
        state
            .sessions
            .add_subscription(client_id, filter, QoS::AtLeastOnce);
        state.conns.unregister(old_conn_id);

        assert_ws_closed(&mut ws1).await;
        drop(ws1);

        assert!(
            state.sessions.session_for_conn(native_conn_id).is_some(),
            "native connection must remain bound after WS teardown"
        );
        let subs = state
            .router
            .matches(&Topic::new("a/b").expect("valid topic"));
        assert_eq!(subs.len(), 1);
        assert_eq!(
            subs.iter().next().expect("active subscription").conn_id,
            native_conn_id
        );

        let mut publ = crate::tests::WsClient::connect(server.port).await;
        publ.send_bin(&mqtt_connect_with_clean_start("native-pub", true))
            .await;
        let pub_ack = publ.recv_msg().await.expect("pub connack");
        assert_eq!(pub_ack[3], 0);
        publ.send_bin(&crate::tests::mqtt_publish("a/b", 11, 1, b"to-native"))
            .await;
        let puback = publ.recv_msg().await.expect("puback");
        assert_eq!(crate::tests::mqtt_packet_type(&puback), 4);

        let delivered = tokio::time::timeout(std::time::Duration::from_secs(2), native_rx.recv())
            .await
            .expect("native delivery timeout")
            .expect("native frame");
        assert_eq!(delivered.payload.as_ref(), b"to-native");
    }

    #[tokio::test]
    async fn ws_to_native_takeover_preserves_native_subscriptions() {
        run_ws_to_native_takeover(true).await;
        run_ws_to_native_takeover(false).await;
    }

    async fn run_ws_superseded_cannot_subscribe_or_publish(clean_start: bool) {
        let (server, state) = crate::tests::TestServer::start().await;
        let client_id = if clean_start {
            "ws-superseded-clean"
        } else {
            "ws-superseded-persistent"
        };

        let mut ws1 = crate::tests::WsClient::connect(server.port).await;
        ws1.send_bin(&mqtt_connect_with_clean_start(client_id, clean_start))
            .await;
        let ack1 = ws1.recv_msg().await.expect("ws1 connack");
        assert_eq!(ack1[3], 0);

        let mut watcher = crate::tests::WsClient::connect(server.port).await;
        watcher
            .send_bin(&mqtt_connect_with_clean_start("ws-watcher", true))
            .await;
        let wack = watcher.recv_msg().await.expect("watcher connack");
        assert_eq!(wack[3], 0);
        watcher
            .send_bin(&crate::tests::mqtt_subscribe(1, &[("late/pub", 1)]))
            .await;
        let wsub = watcher.recv_msg().await.expect("watcher suback");
        assert_eq!(crate::tests::mqtt_packet_type(&wsub), 9);

        // Supersede ws1 via SessionManager without unregistering ws1's mailbox
        // so late SUBSCRIBE and PUBLISH frames reach handle_subscribe / handle_publish
        // on the open socket and must fail closed.
        let replacement_conn_id = 910_001u64 + u64::from(!clean_start);
        let (rep_tx, _rep_rx) = mpsc::unbounded_channel();
        state.conns.register(replacement_conn_id, rep_tx);
        let (rep_sess, _) = state.sessions.get_or_create(client_id, clean_start);
        {
            let _route_guard = state.sessions.lock_route_guard();
            state.sessions.bind_session(&rep_sess, replacement_conn_id);
        }

        ws1.send_bin(&crate::tests::mqtt_subscribe(2, &[("late/sub", 1)]))
            .await;
        assert_ws_closed(&mut ws1).await;
        assert!(
            state
                .router
                .matches(&Topic::new("late/sub").expect("valid topic"))
                .is_empty(),
            "superseded socket must not register routes"
        );
        assert!(
            state
                .sessions
                .get(client_id)
                .is_some_and(|s| s.subscriptions.read().is_empty()),
            "superseded socket must not mutate session subscriptions"
        );

        // Second superseded socket attempting late PUBLISH must also fail closed
        // and deliver nothing to watcher.
        let mut ws_pub = crate::tests::WsClient::connect(server.port).await;
        let pub_cid = if clean_start {
            "ws-sup-pub-clean"
        } else {
            "ws-sup-pub-persistent"
        };
        ws_pub
            .send_bin(&mqtt_connect_with_clean_start(pub_cid, clean_start))
            .await;
        let pack = ws_pub.recv_msg().await.expect("ws_pub connack");
        assert_eq!(pack[3], 0);

        let rep_pub_conn_id = 920_001u64 + u64::from(!clean_start);
        let (rep_pub_tx, _rep_pub_rx) = mpsc::unbounded_channel();
        state.conns.register(rep_pub_conn_id, rep_pub_tx);
        let (rep_pub_sess, _) = state.sessions.get_or_create(pub_cid, clean_start);
        {
            let _route_guard = state.sessions.lock_route_guard();
            state.sessions.bind_session(&rep_pub_sess, rep_pub_conn_id);
        }

        ws_pub
            .send_bin(&crate::tests::mqtt_publish("late/pub", 3, 1, b"stale-msg"))
            .await;
        assert_ws_closed(&mut ws_pub).await;
        let no_delivery =
            tokio::time::timeout(std::time::Duration::from_millis(100), watcher.recv_msg()).await;
        assert!(
            no_delivery.is_err(),
            "superseded socket must not publish messages"
        );
    }

    #[tokio::test]
    async fn ws_superseded_socket_cannot_subscribe_or_publish() {
        run_ws_superseded_cannot_subscribe_or_publish(true).await;
        run_ws_superseded_cannot_subscribe_or_publish(false).await;
    }

    #[tokio::test]
    async fn ws_publish_triggers_registered_rule() {
        let (server, state) = crate::tests::TestServer::start().await;
        let before = state.metrics.rules_executed();
        state
            .engine
            .create_rule(
                "ws-rule-test".to_string(),
                TopicFilter::new("ws/in").expect("valid filter"),
                None,
                true,
                vec![broker_rules::RuleAction::Republish {
                    topic: Topic::new("ws/out").expect("valid output topic"),
                    qos: QoS::AtMostOnce,
                }],
            )
            .expect("register ws rule");

        let mut ws_sub = crate::tests::WsClient::connect(server.port).await;
        ws_sub
            .send_bin(&mqtt_connect_with_clean_start("ws-rule-sub", true))
            .await;
        let sub_connack = ws_sub.recv_msg().await.expect("ws_sub connack");
        assert_eq!(crate::tests::mqtt_packet_type(&sub_connack), 2);
        assert_eq!(sub_connack[3], 0);
        ws_sub
            .send_bin(&crate::tests::mqtt_subscribe(1, &[("ws/out", 0)]))
            .await;
        let suback = ws_sub.recv_msg().await.expect("ws_sub suback");
        assert_eq!(crate::tests::mqtt_packet_type(&suback), 9);
        assert_eq!(&suback[4..], &[0]);

        let mut ws_pub = crate::tests::WsClient::connect(server.port).await;
        ws_pub
            .send_bin(&mqtt_connect_with_clean_start("ws-rule-pub", true))
            .await;
        let pub_connack = ws_pub.recv_msg().await.expect("ws_pub connack");
        assert_eq!(crate::tests::mqtt_packet_type(&pub_connack), 2);
        assert_eq!(pub_connack[3], 0);

        let payload = b"hello-ws-rule";
        ws_pub
            .send_bin(&crate::tests::mqtt_publish("ws/in", 7, 1, payload))
            .await;
        let puback = ws_pub.recv_msg().await.expect("ws_pub puback");
        assert_eq!(crate::tests::mqtt_packet_type(&puback), 4);

        let delivered = tokio::time::timeout(std::time::Duration::from_secs(2), ws_sub.recv_msg())
            .await
            .expect("rule republish timed out")
            .expect("rule republish frame");
        assert_eq!(crate::tests::mqtt_packet_type(&delivered), 3);
        assert!(
            delivered.windows(payload.len()).any(|w| w == payload),
            "expected republished payload in frame: {delivered:?}"
        );

        let mut observed = state.metrics.rules_executed();
        for _ in 0..50 {
            if observed > before {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            observed = state.metrics.rules_executed();
        }
        assert!(
            observed > before,
            "expected rules_executed to increase from {before}, got {observed}"
        );
    }

    #[tokio::test]
    async fn ws_refuses_tenant_max_connections_zero_before_acquire_connection() {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;
        let (user_status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                serde_json::json!({
                    "username": "ws-zero-user",
                    "password": "pw",
                }),
                &token,
            )
            .await;
        assert_eq!(user_status, 201);
        state.sessions.quota().configure(5, 100, 2.0, 65_535);
        let (limit_status, _) = server
            .put_auth(
                "/api/v1/tenants/default/limits",
                serde_json::json!({
                    "max_connections": 0,
                    "max_msg_rate": null,
                }),
                &token,
            )
            .await;
        assert_eq!(limit_status, 200);

        let mut ws = crate::tests::WsClient::connect(server.port).await;
        ws.send_bin(&crate::tests::mqtt_connect(
            "ws-zero-cid",
            Some("ws-zero-user"),
            Some(b"pw"),
        ))
        .await;
        let connack = ws.recv_msg().await.expect("connack");
        assert_eq!(crate::tests::mqtt_packet_type(&connack), 2);
        assert_ne!(
            connack.get(3).copied(),
            Some(0),
            "expected refusal CONNACK for tenant max_connections Some(0), got {connack:?}"
        );
        assert_eq!(
            state.sessions.quota().tracked_keys(),
            0,
            "try_acquire_conn must refuse before QuotaStore::acquire_connection"
        );
    }

    #[tokio::test]
    async fn ws_preserves_default_max_connections_when_tenant_limit_is_none() {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;
        let (user_status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                serde_json::json!({
                    "username": "ws-none-user",
                    "password": "pw",
                }),
                &token,
            )
            .await;
        assert_eq!(user_status, 201);
        state.sessions.quota().configure(1, 100, 2.0, 65_535);
        let (limit_status, _) = server
            .put_auth(
                "/api/v1/tenants/default/limits",
                serde_json::json!({
                    "max_connections": null,
                    "max_msg_rate": null,
                }),
                &token,
            )
            .await;
        assert_eq!(limit_status, 200);

        let mut ws1 = crate::tests::WsClient::connect(server.port).await;
        ws1.send_bin(&crate::tests::mqtt_connect(
            "ws-none-cid-1",
            Some("ws-none-user"),
            Some(b"pw"),
        ))
        .await;
        let connack1 = ws1.recv_msg().await.expect("connack1");
        assert_eq!(connack1.get(3).copied(), Some(0), "first conn accepted");

        let mut ws2 = crate::tests::WsClient::connect(server.port).await;
        ws2.send_bin(&crate::tests::mqtt_connect(
            "ws-none-cid-2",
            Some("ws-none-user"),
            Some(b"pw"),
        ))
        .await;
        let connack2 = ws2.recv_msg().await.expect("connack2");
        assert_eq!(crate::tests::mqtt_packet_type(&connack2), 2);
        assert_ne!(
            connack2.get(3).copied(),
            Some(0),
            "second conn must be refused by default_max_connections=1 even when tenant max_connections is None"
        );
    }

    #[tokio::test]
    async fn ws_inherits_tenant_max_connections_when_override_unset() {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;
        let (user_status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                serde_json::json!({
                    "username": "ws-inherit-user",
                    "password": "pw",
                }),
                &token,
            )
            .await;
        assert_eq!(user_status, 201);
        state.sessions.quota().configure(2, 100, 2.0, 65_535);
        let (limit_status, _) = server
            .put_auth(
                "/api/v1/tenants/default/limits",
                serde_json::json!({
                    "max_connections": 5,
                    "max_msg_rate": null,
                }),
                &token,
            )
            .await;
        assert_eq!(limit_status, 200);

        let mut clients = Vec::new();
        for idx in 1..=5 {
            let mut ws = crate::tests::WsClient::connect(server.port).await;
            ws.send_bin(&crate::tests::mqtt_connect(
                &format!("ws-inherit-cid-{idx}"),
                Some("ws-inherit-user"),
                Some(b"pw"),
            ))
            .await;
            let connack = ws.recv_msg().await.expect("connack");
            assert_eq!(
                connack.get(3).copied(),
                Some(0),
                "conn {idx} must be accepted under inherited tenant cap 5"
            );
            clients.push(ws);
        }

        let mut ws6 = crate::tests::WsClient::connect(server.port).await;
        ws6.send_bin(&crate::tests::mqtt_connect(
            "ws-inherit-cid-6",
            Some("ws-inherit-user"),
            Some(b"pw"),
        ))
        .await;
        let connack6 = ws6.recv_msg().await.expect("connack6");
        assert_eq!(crate::tests::mqtt_packet_type(&connack6), 2);
        assert_ne!(
            connack6.get(3).copied(),
            Some(0),
            "6th conn must be refused at tenant cap 5"
        );
        drop(clients);
    }

    #[tokio::test]
    async fn ws_per_user_override_wins_over_tenant_cap() {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;
        let (user_status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                serde_json::json!({
                    "username": "ws-override-user",
                    "password": "pw",
                    "quotas": { "max_connections": 1 },
                }),
                &token,
            )
            .await;
        assert_eq!(user_status, 201);
        state.sessions.quota().configure(2, 100, 2.0, 65_535);
        let (limit_status, _) = server
            .put_auth(
                "/api/v1/tenants/default/limits",
                serde_json::json!({
                    "max_connections": 5,
                    "max_msg_rate": null,
                }),
                &token,
            )
            .await;
        assert_eq!(limit_status, 200);

        let mut ws1 = crate::tests::WsClient::connect(server.port).await;
        ws1.send_bin(&crate::tests::mqtt_connect(
            "ws-override-cid-1",
            Some("ws-override-user"),
            Some(b"pw"),
        ))
        .await;
        let connack1 = ws1.recv_msg().await.expect("connack1");
        assert_eq!(connack1.get(3).copied(), Some(0), "first conn accepted");

        let mut ws2 = crate::tests::WsClient::connect(server.port).await;
        ws2.send_bin(&crate::tests::mqtt_connect(
            "ws-override-cid-2",
            Some("ws-override-user"),
            Some(b"pw"),
        ))
        .await;
        let connack2 = ws2.recv_msg().await.expect("connack2");
        assert_eq!(crate::tests::mqtt_packet_type(&connack2), 2);
        assert_ne!(
            connack2.get(3).copied(),
            Some(0),
            "second conn must be refused by per-user max_connections=1"
        );
    }

    #[tokio::test]
    async fn ws_keeps_default_two_when_tenant_limit_is_none() {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;
        let (user_status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                serde_json::json!({
                    "username": "ws-default-two-user",
                    "password": "pw",
                }),
                &token,
            )
            .await;
        assert_eq!(user_status, 201);
        state.sessions.quota().configure(2, 100, 2.0, 65_535);
        let (limit_status, _) = server
            .put_auth(
                "/api/v1/tenants/default/limits",
                serde_json::json!({
                    "max_connections": null,
                    "max_msg_rate": null,
                }),
                &token,
            )
            .await;
        assert_eq!(limit_status, 200);

        let mut ws1 = crate::tests::WsClient::connect(server.port).await;
        ws1.send_bin(&crate::tests::mqtt_connect(
            "ws-default-two-cid-1",
            Some("ws-default-two-user"),
            Some(b"pw"),
        ))
        .await;
        assert_eq!(
            ws1.recv_msg().await.expect("connack1").get(3).copied(),
            Some(0)
        );

        let mut ws2 = crate::tests::WsClient::connect(server.port).await;
        ws2.send_bin(&crate::tests::mqtt_connect(
            "ws-default-two-cid-2",
            Some("ws-default-two-user"),
            Some(b"pw"),
        ))
        .await;
        assert_eq!(
            ws2.recv_msg().await.expect("connack2").get(3).copied(),
            Some(0)
        );

        let mut ws3 = crate::tests::WsClient::connect(server.port).await;
        ws3.send_bin(&crate::tests::mqtt_connect(
            "ws-default-two-cid-3",
            Some("ws-default-two-user"),
            Some(b"pw"),
        ))
        .await;
        let connack3 = ws3.recv_msg().await.expect("connack3");
        assert_eq!(crate::tests::mqtt_packet_type(&connack3), 2);
        assert_ne!(
            connack3.get(3).copied(),
            Some(0),
            "third conn must be refused at default_max_connections=2 when tenant limit is None"
        );
    }

    #[tokio::test]
    async fn ws_refuses_tenant_zero_with_default_two_before_acquire_connection() {
        let (server, state) = crate::tests::TestServer::start().await;
        let token = server.login_as_admin().await;
        let (user_status, _) = server
            .post_auth(
                "/api/v1/auth/users",
                serde_json::json!({
                    "username": "ws-zero-two-user",
                    "password": "pw",
                }),
                &token,
            )
            .await;
        assert_eq!(user_status, 201);
        state.sessions.quota().configure(2, 100, 2.0, 65_535);
        let (limit_status, _) = server
            .put_auth(
                "/api/v1/tenants/default/limits",
                serde_json::json!({
                    "max_connections": 0,
                    "max_msg_rate": null,
                }),
                &token,
            )
            .await;
        assert_eq!(limit_status, 200);

        let mut ws = crate::tests::WsClient::connect(server.port).await;
        ws.send_bin(&crate::tests::mqtt_connect(
            "ws-zero-two-cid",
            Some("ws-zero-two-user"),
            Some(b"pw"),
        ))
        .await;
        let connack = ws.recv_msg().await.expect("connack");
        assert_eq!(crate::tests::mqtt_packet_type(&connack), 2);
        assert_ne!(
            connack.get(3).copied(),
            Some(0),
            "expected refusal CONNACK for tenant max_connections Some(0), got {connack:?}"
        );
        assert_eq!(
            state.sessions.quota().tracked_keys(),
            0,
            "tenant Some(0) refusal must happen before QuotaStore::acquire_connection"
        );
    }
}
