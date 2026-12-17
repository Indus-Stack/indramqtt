//! CoAP gateway authentication and session management.
//!
//! Provides connection-mode session tracking and connectionless credential
//! verification for the CoAP gateway.

use broker_api::v5::gateways::GatewayAuthStore;
use broker_gateway::coap::{
    classify_observe, format_error_reply, parse_publish_options, validate_request_options,
    CoapCode, CoapGatewayHandler, CoapMessage, CoapPublishOptions, CoapType,
};
use broker_protocol::{QoS, Topic, TopicFilter};
use brokerlink::BrokerFrame;
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use crate::Shared;

/// Maximum entries in the CoAP gateway session table.
/// 10000 entries prevent unbounded memory growth on connection logins.
pub const MAX_COAP_SESSIONS: usize = 10_000;

/// Default session token time to live in seconds.
/// 3600 seconds (1 hour) balances session reuse and security.
pub const COAP_SESSION_TTL_SECS: u64 = 3600;

/// Length of randomly generated session token bytes before hex encoding.
/// 16 bytes provide 128 bits of entropy for session tokens.
const SESSION_TOKEN_BYTES: usize = 16;

static GLOBAL_SESSIONS: OnceLock<CoapSessionTable> = OnceLock::new();

/// Error returned when session allocation fails.
#[derive(Debug, PartialEq, Eq)]
pub enum SessionError {
    TableFull,
    RandomFailed,
}

/// One active CoAP connection session.
#[derive(Debug, Clone)]
pub struct CoapSession {
    pub client_id: String,
    pub created_at: Instant,
    pub ttl: Duration,
    /// Gateway authentication policy generation that issued the session.
    /// A policy change invalidates it (PR #124 review, finding 5).
    pub generation: u64,
}

impl CoapSession {
    /// Check whether this session has expired.
    pub fn is_expired(&self, now: Instant) -> bool {
        now.duration_since(self.created_at) >= self.ttl
    }
}

/// Session table bounded to [`MAX_COAP_SESSIONS`] entries.
#[derive(Debug, Default)]
pub struct CoapSessionTable {
    sessions: RwLock<HashMap<String, CoapSession>>,
}

impl CoapSessionTable {
    /// Create a new session table.
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
        }
    }

    /// Access the global session table instance.
    pub fn global() -> &'static Self {
        GLOBAL_SESSIONS.get_or_init(Self::new)
    }

    /// Insert a new session for a client.
    pub fn insert_session(
        &self,
        client_id: String,
        ttl: Duration,
        generation: u64,
    ) -> Result<String, SessionError> {
        let mut table = self.sessions.write();
        let now = Instant::now();

        // Prune expired entries lazily when the table reaches its capacity bound.
        if table.len() >= MAX_COAP_SESSIONS {
            table.retain(|_, s| !s.is_expired(now));
            if table.len() >= MAX_COAP_SESSIONS {
                return Err(SessionError::TableFull);
            }
        }

        let mut raw = [0u8; SESSION_TOKEN_BYTES];
        if openssl::rand::rand_bytes(&mut raw).is_err() {
            return Err(SessionError::RandomFailed);
        }
        let token: String = raw.iter().map(|b| format!("{b:02x}")).collect();

        let session = CoapSession {
            client_id,
            created_at: now,
            ttl,
            generation,
        };
        table.insert(token.clone(), session);
        Ok(token)
    }

    /// Verify whether a client session token is active and valid in the
    /// current policy `generation`.
    pub fn validate_session(&self, client_id: &str, token: &str, generation: u64) -> bool {
        let table = self.sessions.read();
        if let Some(session) = table.get(token) {
            session.client_id == client_id
                && session.generation == generation
                && !session.is_expired(Instant::now())
        } else {
            false
        }
    }

    /// Remove a session token from the table.
    pub fn remove_session(&self, client_id: &str, token: &str) -> bool {
        let mut table = self.sessions.write();
        if let Some(session) = table.get(token) {
            if session.client_id == client_id {
                return table.remove(token).is_some();
            }
        }
        false
    }
}

/// Verify credentials against the configured gateway authenticator.
pub async fn verify_credentials(
    shared: &Shared,
    client_id: &str,
    username: Option<&str>,
    password: Option<&str>,
) -> bool {
    let auth_store = GatewayAuthStore::global();
    if !auth_store.is_authn_enabled("coap") {
        return true;
    }

    let (Some(user), Some(pass)) = (username, password) else {
        return false;
    };

    let res = shared
        .auth
        .authenticate_in_tenant(
            broker_session::tenant::DEFAULT_TENANT_ID,
            client_id,
            Some(user),
            Some(pass.as_bytes()),
        )
        .await;
    res.is_ok()
}

/// Dispatch incoming `/mqtt/connection` login and logout requests.
async fn send_reply(socket: &tokio::net::UdpSocket, peer: SocketAddr, reply: Option<CoapMessage>) {
    if let Some(resp) = reply {
        let _ = socket.send_to(&resp.encode(), peer).await;
    }
}

pub async fn handle_connection(
    shared: &Shared,
    req: &CoapMessage,
    peer: SocketAddr,
    socket: &tokio::net::UdpSocket,
) {
    match req.code {
        CoapCode::POST => {
            let auth_store = GatewayAuthStore::global();
            // Capture the generation before deciding whether credentials are
            // needed. A concurrent policy change must not mint an anonymous
            // token in the new authenticated generation.
            let auth_generation = auth_store.generation();
            let authn_enabled = auth_store.is_authn_enabled("coap");

            let client_id = req.query_param("clientid").unwrap_or("client1");
            let username = req.query_param("username");
            let password = req.query_param("password");

            if authn_enabled {
                let valid = verify_credentials(shared, client_id, username, password).await;
                if !valid {
                    let resp = req.make_reply(
                        CoapCode::BAD_REQUEST,
                        Bytes::from_static(b"Login Failed: not_authorized"),
                    );
                    send_reply(socket, peer, resp).await;
                    return;
                }
            }

            let session_table = CoapSessionTable::global();
            match session_table.insert_session(
                client_id.to_string(),
                Duration::from_secs(COAP_SESSION_TTL_SECS),
                auth_generation,
            ) {
                Ok(token) => {
                    let resp =
                        req.make_reply(CoapCode::CREATED, Bytes::copy_from_slice(token.as_bytes()));
                    send_reply(socket, peer, resp).await;
                }
                Err(SessionError::TableFull) => {
                    let resp = req.make_reply(
                        CoapCode::SERVICE_UNAVAILABLE,
                        Bytes::from_static(b"Service Unavailable: session table full"),
                    );
                    send_reply(socket, peer, resp).await;
                }
                Err(SessionError::RandomFailed) => {
                    let resp = req.make_reply(
                        CoapCode::INTERNAL_SERVER_ERROR,
                        Bytes::from_static(b"Internal Server Error: token generation failed"),
                    );
                    send_reply(socket, peer, resp).await;
                }
            }
        }
        CoapCode::DELETE => {
            let client_id = req.query_param("clientid");
            let token = req.query_param("token");
            let (Some(cid), Some(tok)) = (client_id, token) else {
                let resp = req.make_reply(
                    CoapCode::BAD_REQUEST,
                    Bytes::from_static(b"Bad Request: missing session parameters"),
                );
                send_reply(socket, peer, resp).await;
                return;
            };
            if cid.is_empty() || tok.is_empty() {
                let resp = req.make_reply(
                    CoapCode::BAD_REQUEST,
                    Bytes::from_static(b"Bad Request: missing session parameters"),
                );
                send_reply(socket, peer, resp).await;
                return;
            }
            CoapSessionTable::global().remove_session(cid, tok);
            // PR #124 review, finding 6: logout ends the observations too.
            shared.coap.remove_session_observers(cid, tok);
            let resp = req.make_reply(CoapCode::DELETED, Bytes::new());
            send_reply(socket, peer, resp).await;
        }
        _ => {
            let resp = req.make_reply(
                CoapCode::METHOD_NOT_ALLOWED,
                Bytes::from_static(b"Method not allowed"),
            );
            send_reply(socket, peer, resp).await;
        }
    }
}

/// Check a CoAP gateway bind address (PR #124 review, finding 4). CoAP
/// uses plain UDP, so login passwords and session tokens are readable on
/// the network. A loopback address is always allowed; any other address
/// needs `gateway.coap_allow_insecure_network = true`.
pub fn check_coap_bind_opt(bind: &str, allow: Option<bool>) -> Result<(), String> {
    check_coap_bind(bind, allow.unwrap_or(false))
}

pub fn check_coap_bind(bind: &str, allow_insecure_network: bool) -> Result<(), String> {
    let loopback = bind
        .parse::<SocketAddr>()
        .map(|addr| addr.ip().is_loopback())
        .unwrap_or_else(|_| bind.starts_with("localhost:"));
    if loopback || allow_insecure_network {
        return Ok(());
    }
    Err(format!(
        "CoAP gateway bind {bind} is not a loopback address. CoAP uses plain UDP, so passwords and session tokens are readable on the network. Bind 127.0.0.1, or set gateway.coap_allow_insecure_network = true on a trusted network."
    ))
}

/// The connection-mode session of a request: `clientid` and `token`,
/// when both are present and not empty.
pub fn request_session(req: &CoapMessage) -> Option<(String, String)> {
    match (req.query_param("clientid"), req.query_param("token")) {
        (Some(cid), Some(tok)) if !cid.is_empty() && !tok.is_empty() => {
            Some((cid.to_string(), tok.to_string()))
        }
        _ => None,
    }
}

/// Attach the gateway authentication policy file from the data directory.
pub fn attach_gateway_policy(data_dir: impl AsRef<std::path::Path>) {
    let path = data_dir.as_ref().join("gateway_authn.json");
    if let Err(e) = GatewayAuthStore::global().attach_file(path) {
        tracing::warn!(
            "Gateway authentication policy not loaded; every gateway requires authentication: {e}"
        );
    }
}

/// Return active CoAP observers for `topic_str`, removing any whose session or policy generation has ended.
///
/// Returns `(filter_key, observer, reg_id)` for each active observer.
pub fn active_observers(
    shared: &Shared,
    topic_str: &str,
) -> Vec<(String, broker_gateway::coap::CoapObserver, u64)> {
    let observers = shared.coap.matched_observers_for(topic_str);
    if observers.is_empty() {
        return Vec::new();
    }
    let generation = GatewayAuthStore::global().generation();
    let sessions = CoapSessionTable::global();
    let mut active = Vec::with_capacity(observers.len());
    let mut expired = Vec::new();
    for (filter_key, observer, reg_id) in observers {
        let valid = match &observer.session {
            Some((client_id, token)) => sessions.validate_session(client_id, token, generation),
            None => observer.generation == generation,
        };
        if valid {
            active.push((filter_key, observer, reg_id));
        } else {
            expired.push((filter_key, observer));
        }
    }
    for (filter_key, observer) in expired {
        shared
            .coap
            .remove_observer(&filter_key, observer.peer, &observer.token);
    }
    active
}

/// Return active CoAP observers for `topic_str` that remain authorized to
/// subscribe, evicting any observer whose filter ACL was revoked.
pub async fn authorized_active_observers(
    shared: &Shared,
    topic_str: &str,
) -> Vec<(String, broker_gateway::coap::CoapObserver, u64)> {
    let candidates = active_observers(shared, topic_str);
    if candidates.is_empty() {
        return Vec::new();
    }
    let Ok(topic_filter) = TopicFilter::new(topic_str) else {
        return Vec::new();
    };
    let topic_allowed = crate::authorize_coap_subscribe(shared, &topic_filter).await;
    let mut filter_authz: HashMap<String, bool> = HashMap::new();
    filter_authz.insert(topic_str.to_string(), topic_allowed);

    let mut authorized = Vec::with_capacity(candidates.len());
    for (filter_key, observer, reg_id) in candidates {
        let filter_allowed = if let Some(&allowed) = filter_authz.get(&filter_key) {
            allowed
        } else {
            let allowed = match TopicFilter::new(&filter_key) {
                Ok(obs_filter) => crate::authorize_coap_subscribe(shared, &obs_filter).await,
                Err(_) => false,
            };
            filter_authz.insert(filter_key.clone(), allowed);
            allowed
        };
        if !filter_allowed {
            shared
                .coap
                .remove_observer(&filter_key, observer.peer, &observer.token);
            continue;
        }
        if topic_allowed {
            authorized.push((filter_key, observer, reg_id));
        }
    }
    authorized
}

/// Register or deregister a CoAP Observe subscription when requested and authorized.
///
/// Returns:
/// - `None` when an error response (such as `4.00` or `4.01`) has already been sent.
/// - `Some(true)` when a new/refreshed observation was registered.
/// - `Some(false)` when no observation is active (plain GET, `Observe=1` cancel, or capacity rejection).
pub async fn try_register_observer(
    shared: &Shared,
    req: &CoapMessage,
    topic_str: &str,
    peer: SocketAddr,
    socket: &tokio::net::UdpSocket,
) -> Option<bool> {
    let store = GatewayAuthStore::global();
    let auth_generation = store.generation();
    let obs_class = classify_observe(req);
    match obs_class {
        0 => Some(false),
        2 => {
            shared.coap.remove_observer(topic_str, peer, &req.token);
            Some(false)
        }
        1 => {
            let session = request_session(req);
            if store.is_authn_enabled("coap") && session.is_none() {
                send_reply(
                    socket,
                    peer,
                    req.make_reply(CoapCode::UNAUTHORIZED, Bytes::new()),
                )
                .await;
                return None;
            }
            Some(shared.coap.register_observer(
                topic_str,
                peer,
                req.token.clone(),
                session,
                auth_generation,
            ))
        }
        _ => {
            send_reply(
                socket,
                peer,
                req.make_reply(
                    CoapCode::BAD_REQUEST,
                    Bytes::from_static(b"Bad Request: invalid observe"),
                ),
            )
            .await;
            None
        }
    }
}

/// Validate client authentication on `/ps/<topic>` requests.
///
/// Returns `None` when authorized, or `Some(err_response)` when rejected.
pub async fn check_request_auth(shared: &Shared, req: &CoapMessage) -> Option<CoapMessage> {
    let auth_store = GatewayAuthStore::global();
    let authn_enabled = auth_store.is_authn_enabled("coap");

    let client_id = req.query_param("clientid");
    let token = req.query_param("token");
    let username = req.query_param("username");
    let password = req.query_param("password");

    // Connection mode with credentials
    if let (Some(cid), Some(tok)) = (client_id, token) {
        if cid.is_empty() || tok.is_empty() {
            return req.make_reply(
                CoapCode::BAD_REQUEST,
                Bytes::from_static(b"Bad Request: missing session parameters"),
            );
        }
        if CoapSessionTable::global().validate_session(cid, tok, auth_store.generation()) {
            return None;
        }
        return req.make_reply(
            CoapCode::UNAUTHORIZED,
            Bytes::from_static(b"Unauthorized: invalid or expired session token"),
        );
    }

    // Connection mode with missing or partial token parameters
    if (client_id.is_some() && password.is_none()) || token.is_some() {
        return req.make_reply(
            CoapCode::BAD_REQUEST,
            Bytes::from_static(b"Bad Request: missing session parameters"),
        );
    }

    // Connectionless mode with credentials
    if username.is_some() || password.is_some() {
        let cid = client_id.unwrap_or("connless-client");
        if verify_credentials(shared, cid, username, password).await {
            return None;
        }
        return req.make_reply(
            CoapCode::UNAUTHORIZED,
            Bytes::from_static(b"Unauthorized: bad credentials"),
        );
    }

    // Unauthenticated request without credentials
    if authn_enabled {
        return req.make_reply(
            CoapCode::UNAUTHORIZED,
            Bytes::from_static(b"Unauthorized: authentication required"),
        );
    }

    None
}

/// Outcome of RFC 7252 pre-processing for an inbound CoAP UDP datagram.
pub enum PreprocessOutcome {
    Forward(CoapMessage),
    Reply(CoapMessage),
    Ignore,
}

/// Decode and pre-process an inbound UDP datagram before login/logout routing and auth.
pub fn preprocess_gateway_datagram(
    shared: &Shared,
    raw: &[u8],
    peer: SocketAddr,
) -> PreprocessOutcome {
    let req = match CoapMessage::decode(raw) {
        Ok(req) => req,
        Err(err) => {
            return match format_error_reply(raw, &err) {
                Some(reply) => PreprocessOutcome::Reply(reply),
                None => PreprocessOutcome::Ignore,
            };
        }
    };

    if req.message_type == CoapType::Confirmable && req.code == CoapCode::EMPTY {
        return PreprocessOutcome::Reply(CoapMessage::reset(req.message_id));
    }

    if req.message_type == CoapType::Reset {
        shared.coap.handle_reset(peer, req.message_id);
        return PreprocessOutcome::Ignore;
    }

    if !req.code.is_request() {
        return PreprocessOutcome::Ignore;
    }

    if let Err(err) = validate_request_options(&req) {
        return match format_error_reply(raw, &err) {
            Some(reply) => PreprocessOutcome::Reply(reply),
            None => PreprocessOutcome::Ignore,
        };
    }

    PreprocessOutcome::Forward(req)
}

/// Authorize and route a CoAP publish with parsed `CoapPublishOptions`.
pub async fn apply_coap_publish_with_options(
    shared: &Shared,
    topic_str: &str,
    payload: &Bytes,
    opts: CoapPublishOptions,
) -> Option<Vec<(u64, BrokerFrame)>> {
    let topic = Topic::new(topic_str.to_string()).ok()?;
    let tenant = broker_session::tenant::DEFAULT_TENANT_ID;
    if shared
        .bans
        .is_banned_in_tenant(tenant, crate::COAP_GATEWAY_CLIENT_ID, None, None)
    {
        tracing::warn!("Dropping CoAP publish: gateway identity is banned");
        shared.metrics.inc_messages_dropped();
        return None;
    }
    if !crate::authorize_coap_publish(shared, &topic).await {
        tracing::warn!("Dropping CoAP publish: access rules deny the topic");
        shared.metrics.inc_messages_dropped();
        return None;
    }
    shared.metrics.inc_publish_received();
    match opts.qos {
        QoS::AtMostOnce => {
            shared.metrics.inc_qos0_received();
        }
        QoS::AtLeastOnce => {
            shared.metrics.inc_qos1_received();
        }
        QoS::ExactlyOnce => {
            shared.metrics.inc_qos2_received();
        }
    }
    shared.metrics.inc_messages_received();
    let v5_props = crate::v5_props::PublishV5Props {
        expiry: opts.message_expiry_secs,
        ..Default::default()
    };
    let deliveries = crate::ingress_pipeline_with_publisher_and_props(
        shared,
        &topic,
        opts.qos,
        opts.retain,
        payload,
        None,
        tenant,
        &v5_props,
    )
    .await;
    crate::forward_cluster(shared, &topic, opts.qos, payload, tenant).await;
    Some(deliveries)
}

/// Snapshot active CoAP observers for `topic_str` and send one NON notification each.
pub fn notify_coap_observers(shared: &Shared, topic_str: &str, payload: &Bytes) {
    if !shared.coap.has_observers() {
        return;
    }
    let Some(socket) = shared.coap_socket.clone() else {
        return;
    };
    let shared = shared.clone();
    let topic = topic_str.to_string();
    let payload = payload.clone();
    tokio::spawn(async move {
        let observers = authorized_active_observers(&shared, &topic).await;
        if observers.is_empty() {
            return;
        }
        let handler = &shared.coap;
        let seq = handler.next_observe_seq();
        for (filter_key, observer, reg_id) in &observers {
            let mid = handler.next_notify_message_id();
            handler.record_notification(
                observer.peer,
                mid,
                filter_key.clone(),
                observer.token.clone(),
                *reg_id,
            );
            let notify = handler.build_notify_with_mid(observer, payload.clone(), seq, mid);
            let bytes = notify.encode();
            let _ = socket.send_to(&bytes, observer.peer).await;
        }
    });
}

pub async fn run_coap_gateway(shared: Shared, socket: Arc<tokio::net::UdpSocket>) {
    let mut buf = [0u8; 2048];
    loop {
        let (len, peer) = match socket.recv_from(&mut buf).await {
            Ok(next) => next,
            Err(e) => {
                tracing::warn!("CoAP gateway recv failed: {e}");
                continue;
            }
        };
        let req = match preprocess_gateway_datagram(&shared, &buf[..len], peer) {
            PreprocessOutcome::Forward(req) => req,
            PreprocessOutcome::Reply(reply) => {
                let _ = socket.send_to(&reply.encode(), peer).await;
                continue;
            }
            PreprocessOutcome::Ignore => continue,
        };
        if req.is_connection_path() {
            handle_connection(&shared, &req, peer, &socket).await;
            continue;
        }
        if let Some(err_resp) = check_request_auth(&shared, &req).await {
            let _ = socket.send_to(&err_resp.encode(), peer).await;
            continue;
        }
        match req.code {
            CoapCode::POST | CoapCode::PUT => {
                let Some(topic_str) = CoapGatewayHandler::coap_topic(&req) else {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(
                            CoapCode::BAD_REQUEST,
                            Bytes::from_static(b"Topic cannot be empty"),
                        ),
                    )
                    .await;
                    continue;
                };
                if Topic::new(&topic_str).is_err() {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(CoapCode::BAD_REQUEST, Bytes::from_static(b"Invalid topic")),
                    )
                    .await;
                    continue;
                }
                let Ok(opts) = parse_publish_options(&req) else {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(
                            CoapCode::BAD_REQUEST,
                            Bytes::from_static(b"Invalid publish options"),
                        ),
                    )
                    .await;
                    continue;
                };
                let payload = req.payload.clone();
                let Some(deliveries) =
                    apply_coap_publish_with_options(&shared, &topic_str, &payload, opts).await
                else {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(CoapCode::UNAUTHORIZED, Bytes::new()),
                    )
                    .await;
                    continue;
                };
                let mut enqueued = 0u64;
                let mut enqueued_bytes = 0u64;
                for (conn_id, routed) in deliveries {
                    let len = routed.total_frame_len() as u64;
                    if shared.conns.route(conn_id, routed) {
                        enqueued += 1;
                        enqueued_bytes += len;
                    }
                }
                shared.metrics.inc_messages_forwarded_by(enqueued);
                shared.metrics.inc_publish_sent_by(enqueued);
                shared.metrics.inc_delivered_by(enqueued);
                shared.metrics.inc_bytes_sent_by(enqueued_bytes);
                send_reply(
                    &socket,
                    peer,
                    req.make_reply(CoapCode::CHANGED, Bytes::new()),
                )
                .await;
            }
            CoapCode::GET => {
                let Some(topic_str) = CoapGatewayHandler::coap_topic(&req) else {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(
                            CoapCode::BAD_REQUEST,
                            Bytes::from_static(b"Topic cannot be empty"),
                        ),
                    )
                    .await;
                    continue;
                };
                let obs_class = classify_observe(&req);
                if obs_class == 3 {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(
                            CoapCode::BAD_REQUEST,
                            Bytes::from_static(b"Bad Request: invalid observe"),
                        ),
                    )
                    .await;
                    continue;
                }
                let Ok(filter) = TopicFilter::new(&topic_str) else {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(CoapCode::BAD_REQUEST, Bytes::from_static(b"Invalid topic")),
                    )
                    .await;
                    continue;
                };
                if !crate::authorize_coap_subscribe(&shared, &filter).await {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(CoapCode::UNAUTHORIZED, Bytes::new()),
                    )
                    .await;
                    continue;
                }
                let Some(registered) =
                    try_register_observer(&shared, &req, &topic_str, peer, &socket).await
                else {
                    continue;
                };
                let retained = match Topic::new(&topic_str) {
                    Ok(topic) => shared
                        .retained
                        .get_retained_in_tenant(&topic, broker_session::tenant::DEFAULT_TENANT_ID)
                        .await
                        .ok()
                        .flatten(),
                    Err(_) => None,
                };
                match retained {
                    Some(stored) => {
                        if registered {
                            let seq = shared.coap.next_observe_seq();
                            let resp = shared.coap.make_observe_response(
                                &req,
                                stored.payload.clone(),
                                seq,
                            );
                            let _ = socket.send_to(&resp.encode(), peer).await;
                        } else {
                            send_reply(
                                &socket,
                                peer,
                                req.make_reply(CoapCode::CONTENT, stored.payload.clone()),
                            )
                            .await;
                        }
                    }
                    None => {
                        if registered {
                            let seq = shared.coap.next_observe_seq();
                            let resp = shared.coap.make_observe_response(&req, Bytes::new(), seq);
                            let _ = socket.send_to(&resp.encode(), peer).await;
                        } else {
                            send_reply(
                                &socket,
                                peer,
                                req.make_reply(
                                    CoapCode::NOT_FOUND,
                                    Bytes::from_static(b"Not Found"),
                                ),
                            )
                            .await;
                        }
                    }
                }
            }
            CoapCode::DELETE => {
                let Some(topic_str) = CoapGatewayHandler::coap_topic(&req) else {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(
                            CoapCode::BAD_REQUEST,
                            Bytes::from_static(b"Topic cannot be empty"),
                        ),
                    )
                    .await;
                    continue;
                };
                let Ok(topic) = Topic::new(&topic_str) else {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(CoapCode::BAD_REQUEST, Bytes::from_static(b"Invalid topic")),
                    )
                    .await;
                    continue;
                };
                if !crate::authorize_coap_publish(&shared, &topic).await {
                    send_reply(
                        &socket,
                        peer,
                        req.make_reply(CoapCode::UNAUTHORIZED, Bytes::new()),
                    )
                    .await;
                    continue;
                }
                if shared
                    .retained
                    .clear_retained_in_tenant(&topic, broker_session::tenant::DEFAULT_TENANT_ID)
                    .await
                    .is_ok()
                {
                    crate::sync_retained_stat(&shared).await;
                }
                send_reply(
                    &socket,
                    peer,
                    req.make_reply(CoapCode::DELETED, Bytes::new()),
                )
                .await;
            }
            _ => {
                send_reply(
                    &socket,
                    peer,
                    req.make_reply(CoapCode::METHOD_NOT_ALLOWED, Bytes::new()),
                )
                .await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_session_table_capacity_bound_10000() {
        let table = CoapSessionTable::new();
        for i in 0..MAX_COAP_SESSIONS {
            let res = table.insert_session(
                format!("client_{i}"),
                Duration::from_secs(COAP_SESSION_TTL_SECS),
                0,
            );
            assert!(res.is_ok(), "session {i} must fit in table");
        }
        let overflow = table.insert_session(
            "overflow_client".to_string(),
            Duration::from_secs(COAP_SESSION_TTL_SECS),
            0,
        );
        assert_eq!(overflow, Err(SessionError::TableFull));
    }

    #[test]
    fn test_session_ttl_expiry_after_3600s() {
        let table = CoapSessionTable::new();
        let token = table
            .insert_session(
                "exp_client".to_string(),
                Duration::from_secs(COAP_SESSION_TTL_SECS),
                0,
            )
            .expect("session created");
        assert!(table.validate_session("exp_client", &token, 0));

        // Session with 0 TTL expires immediately
        let expired_token = table
            .insert_session("zero_ttl_client".to_string(), Duration::ZERO, 0)
            .expect("session created");
        assert!(!table.validate_session("zero_ttl_client", &expired_token, 0));
    }

    #[test]
    fn test_session_remove_and_logout() {
        let table = CoapSessionTable::new();
        let token = table
            .insert_session(
                "logout_client".to_string(),
                Duration::from_secs(COAP_SESSION_TTL_SECS),
                0,
            )
            .expect("session created");
        assert!(table.validate_session("logout_client", &token, 0));
        assert!(table.remove_session("logout_client", &token));
        assert!(!table.validate_session("logout_client", &token, 0));
    }

    #[test]
    fn a_non_loopback_coap_bind_needs_the_insecure_network_flag() {
        assert!(check_coap_bind("127.0.0.1:5683", false).is_ok());
        assert!(check_coap_bind("[::1]:5683", false).is_ok());
        assert!(check_coap_bind("localhost:5683", false).is_ok());
        let err = check_coap_bind("0.0.0.0:5683", false).expect_err("refused");
        assert!(err.contains("coap_allow_insecure_network"), "{err}");
        assert!(check_coap_bind("192.168.1.10:5683", false).is_err());
        assert!(check_coap_bind("0.0.0.0:5683", true).is_ok());
    }

    #[test]
    fn a_policy_change_invalidates_older_sessions() {
        // PR #124 review, finding 5: a token issued while authentication
        // was off must not survive turning authentication on.
        let table = CoapSessionTable::new();
        let token = table
            .insert_session(
                "early_client".to_string(),
                Duration::from_secs(COAP_SESSION_TTL_SECS),
                7,
            )
            .expect("session created");
        assert!(table.validate_session("early_client", &token, 7));
        assert!(!table.validate_session("early_client", &token, 8));
    }

    #[test]
    fn wildcard_session_expiry_pruned_by_active_observers() {
        let shared = Shared::new();
        let generation = GatewayAuthStore::global().generation();
        let token = CoapSessionTable::global()
            .insert_session("df38-exp-wildcard".to_string(), Duration::ZERO, generation)
            .expect("session created");
        let peer: SocketAddr = "127.0.0.1:15683".parse().expect("valid addr");
        assert!(shared.coap.register_observer(
            "df38/exp/+",
            peer,
            Bytes::from_static(b"w1"),
            Some(("df38-exp-wildcard".to_string(), token)),
            generation,
        ));
        assert_eq!(shared.coap.observer_count(), 1);
        let active = active_observers(&shared, "df38/exp/temp");
        assert!(active.is_empty(), "expired wildcard session must be pruned");
        assert_eq!(shared.coap.observer_count(), 0);
    }

    #[tokio::test]
    async fn cluster_forward_propagates_publish_opts_qos() {
        use broker_cluster::{ChannelRoutingPlane, NodeId, RoutingPlane};

        let peer = ChannelRoutingPlane::new(NodeId::new("peer-df38"));
        let local = ChannelRoutingPlane::new(NodeId::new("local-df38"));
        ChannelRoutingPlane::link(&peer, &local);
        peer.announce_filter(&TopicFilter::new("df38/cluster/+").expect("valid filter"))
            .await
            .expect("announce");

        let mut shared = Shared::new();
        shared.cluster = Some(local);
        let opts = CoapPublishOptions {
            qos: QoS::AtLeastOnce,
            retain: false,
            message_expiry_secs: Some(60),
        };
        let _ = apply_coap_publish_with_options(
            &shared,
            "df38/cluster/qos",
            &Bytes::from_static(b"hello"),
            opts,
        )
        .await;
        let msg = peer.recv_message().await.expect("cluster message sent");
        assert_eq!(msg.qos, QoS::AtLeastOnce);
    }
}
