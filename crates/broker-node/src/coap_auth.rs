//! CoAP gateway authentication and session management.
//!
//! Provides connection-mode session tracking and connectionless credential
//! verification for the CoAP gateway.

use broker_api::v5::gateways::GatewayAuthStore;
use broker_gateway::coap::{CoapCode, CoapMessage};
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::net::SocketAddr;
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
                    let resp = req.make_ack(
                        CoapCode::BAD_REQUEST,
                        Bytes::from_static(b"Login Failed: not_authorized"),
                    );
                    let _ = socket.send_to(&resp.encode(), peer).await;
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
                        req.make_ack(CoapCode::CREATED, Bytes::copy_from_slice(token.as_bytes()));
                    let _ = socket.send_to(&resp.encode(), peer).await;
                }
                Err(SessionError::TableFull) => {
                    let resp = req.make_ack(
                        CoapCode::SERVICE_UNAVAILABLE,
                        Bytes::from_static(b"Service Unavailable: session table full"),
                    );
                    let _ = socket.send_to(&resp.encode(), peer).await;
                }
                Err(SessionError::RandomFailed) => {
                    let resp = req.make_ack(
                        CoapCode::INTERNAL_SERVER_ERROR,
                        Bytes::from_static(b"Internal Server Error: token generation failed"),
                    );
                    let _ = socket.send_to(&resp.encode(), peer).await;
                }
            }
        }
        CoapCode::DELETE => {
            let client_id = req.query_param("clientid");
            let token = req.query_param("token");
            let (Some(cid), Some(tok)) = (client_id, token) else {
                let resp = req.make_ack(
                    CoapCode::BAD_REQUEST,
                    Bytes::from_static(b"Bad Request: missing session parameters"),
                );
                let _ = socket.send_to(&resp.encode(), peer).await;
                return;
            };
            if cid.is_empty() || tok.is_empty() {
                let resp = req.make_ack(
                    CoapCode::BAD_REQUEST,
                    Bytes::from_static(b"Bad Request: missing session parameters"),
                );
                let _ = socket.send_to(&resp.encode(), peer).await;
                return;
            }
            CoapSessionTable::global().remove_session(cid, tok);
            // PR #124 review, finding 6: logout ends the observations too.
            shared.coap.remove_session_observers(cid, tok);
            let resp = req.make_ack(CoapCode::DELETED, Bytes::new());
            let _ = socket.send_to(&resp.encode(), peer).await;
        }
        _ => {
            let resp = req.make_ack(
                CoapCode::METHOD_NOT_ALLOWED,
                Bytes::from_static(b"Method not allowed"),
            );
            let _ = socket.send_to(&resp.encode(), peer).await;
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
pub fn active_observers(
    shared: &Shared,
    topic_str: &str,
) -> Vec<broker_gateway::coap::CoapObserver> {
    let observers = shared.coap.observers_for(topic_str);
    if observers.is_empty() {
        return observers;
    }
    let generation = GatewayAuthStore::global().generation();
    let sessions = CoapSessionTable::global();
    let (active, ended): (Vec<_>, Vec<_>) =
        observers
            .into_iter()
            .partition(|observer| match &observer.session {
                Some((client_id, token)) => sessions.validate_session(client_id, token, generation),
                None => observer.generation == generation,
            });
    for observer in &ended {
        shared
            .coap
            .remove_observer(topic_str, observer.peer, &observer.token);
    }
    active
}

/// Register a CoAP Observe subscription when requested and authorized.
/// Returns `None` after sending `4.01 Unauthorized` when auth requires a session.
pub async fn try_register_observer(
    shared: &Shared,
    req: &CoapMessage,
    topic_str: &str,
    peer: SocketAddr,
    socket: &tokio::net::UdpSocket,
) -> Option<bool> {
    let store = GatewayAuthStore::global();
    let auth_generation = store.generation();
    let observing = broker_gateway::coap::CoapGatewayHandler::is_observe_register(req);
    let session = request_session(req);
    if observing && store.is_authn_enabled("coap") && session.is_none() {
        let resp = req.make_ack(CoapCode::UNAUTHORIZED, Bytes::new());
        let _ = socket.send_to(&resp.encode(), peer).await;
        return None;
    }
    Some(
        observing
            && shared.coap.register_observer(
                topic_str,
                peer,
                req.token.clone(),
                session,
                auth_generation,
            ),
    )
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
            return Some(req.make_ack(
                CoapCode::BAD_REQUEST,
                Bytes::from_static(b"Bad Request: missing session parameters"),
            ));
        }
        if CoapSessionTable::global().validate_session(cid, tok, auth_store.generation()) {
            return None;
        }
        return Some(req.make_ack(
            CoapCode::UNAUTHORIZED,
            Bytes::from_static(b"Unauthorized: invalid or expired session token"),
        ));
    }

    // Connection mode with missing or partial token parameters
    if (client_id.is_some() && password.is_none()) || token.is_some() {
        return Some(req.make_ack(
            CoapCode::BAD_REQUEST,
            Bytes::from_static(b"Bad Request: missing session parameters"),
        ));
    }

    // Connectionless mode with credentials
    if username.is_some() || password.is_some() {
        let cid = client_id.unwrap_or("connless-client");
        if verify_credentials(shared, cid, username, password).await {
            return None;
        }
        return Some(req.make_ack(
            CoapCode::UNAUTHORIZED,
            Bytes::from_static(b"Unauthorized: bad credentials"),
        ));
    }

    // Unauthenticated request without credentials
    if authn_enabled {
        return Some(req.make_ack(
            CoapCode::UNAUTHORIZED,
            Bytes::from_static(b"Unauthorized: authentication required"),
        ));
    }

    None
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
}
