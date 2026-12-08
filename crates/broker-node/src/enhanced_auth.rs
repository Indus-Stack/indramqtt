//! MQTT 5.0 initial CONNECT enhanced authentication state machine.
//!
//! Handles pre-CONNACK `CONNECT` and `AUTH` exchanges for `SCRAM-SHA-256`,
//! `SCRAM-SHA-512`, and `JWT`, bounded to 10 000 concurrent pending sessions
//! with a 30-second time-to-live.

use super::native::reauth;
use super::Shared;
use base64::Engine as _;
use broker_api::admin_users::AdminUsers;
use broker_auth::scram::{self, ScramAlgorithm, ScramServerState};
use broker_protocol::wire::{Auth, Connect};
use broker_session::CredentialAclRule;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// Maximum concurrent pending pre-CONNACK enhanced authentication sessions.
/// Reason: bounds per-connection handshake state against unauthenticated floods.
pub const MAX_PENDING_ENHANCED_AUTH: usize = 10_000;

/// Time-to-live for one pending pre-CONNACK enhanced authentication session.
/// Reason: matches the 30-second authentication timeout bound.
pub const ENHANCED_AUTH_TTL_SECS: u64 = 30;
const ENHANCED_AUTH_TTL: Duration = Duration::from_secs(ENHANCED_AUTH_TTL_SECS);

/// MQTT 5.0 CONNACK / DISCONNECT reason codes for enhanced authentication.
pub const RC_CONTINUE_AUTHENTICATION: u8 = 0x18;
pub const RC_UNSPECIFIED_ERROR: u8 = 0x80;
pub const RC_PROTOCOL_ERROR: u8 = 0x82;
pub const RC_BAD_USER_OR_PASSWORD: u8 = 0x86;
pub const RC_NOT_AUTHORIZED: u8 = 0x87;
pub const RC_BAD_AUTH_METHOD: u8 = 0x8C;

const JWT_METHOD: &str = "JWT";

/// Backend that owns the pending SCRAM challenge.
pub enum PendingScram {
    Memory(ScramServerState),
    Admin { state: reauth::ScramState },
}

struct PendingEntry {
    created_at: Instant,
    scram: PendingScram,
}

/// Bounded table of in-flight pre-CONNACK enhanced authentication sessions.
#[derive(Default)]
pub struct PendingAuthTable {
    entries: Mutex<HashMap<u64, PendingEntry>>,
}

static PENDING_AUTH: OnceLock<PendingAuthTable> = OnceLock::new();

/// Returns the process-wide bounded table of pending enhanced auth sessions.
pub fn pending_table() -> &'static PendingAuthTable {
    PENDING_AUTH.get_or_init(PendingAuthTable::new)
}

impl PendingAuthTable {
    /// Creates an empty pending enhanced authentication table.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts a pending session for `conn_id`, evicting expired entries first.
    /// Returns `false` when the table is at `MAX_PENDING_ENHANCED_AUTH`.
    pub fn insert(&self, conn_id: u64, scram: PendingScram) -> bool {
        let now = Instant::now();
        let mut entries = self.entries.lock();
        entries.retain(|_, entry| now.duration_since(entry.created_at) < ENHANCED_AUTH_TTL);
        if !entries.contains_key(&conn_id) && entries.len() >= MAX_PENDING_ENHANCED_AUTH {
            return false;
        }
        entries.insert(
            conn_id,
            PendingEntry {
                created_at: now,
                scram,
            },
        );
        true
    }

    /// Removes and returns a non-expired pending session for `conn_id`.
    pub fn take(&self, conn_id: u64) -> Option<PendingScram> {
        let now = Instant::now();
        let mut entries = self.entries.lock();
        let entry = entries.remove(&conn_id)?;
        if now.duration_since(entry.created_at) >= ENHANCED_AUTH_TTL {
            return None;
        }
        Some(entry.scram)
    }

    /// Removes any pending session for `conn_id` on disconnect.
    pub fn remove(&self, conn_id: u64) {
        self.entries.lock().remove(&conn_id);
    }
}

/// Result of handling initial CONNECT enhanced authentication.
pub enum ConnectAuthOutcome {
    /// No enhanced authentication requested on CONNECT.
    NotRequested,
    /// Enhanced authentication completed immediately (e.g. JWT).
    Verified {
        username: Option<String>,
        acls: Option<Vec<CredentialAclRule>>,
        expires_at: Option<u64>,
    },
    /// Send AUTH (0x18) challenge and wait for client AUTH (0x18).
    Continue { method: String, data: Vec<u8> },
    /// Reject CONNECT with CONNACK `reason` and close the connection.
    Reject { reason: u8 },
}

/// Result of handling a pre-CONNACK `AUTH` packet.
pub enum StepAuthOutcome {
    /// Authentication succeeded; proceed to bind connection with CONNACK 0x00.
    Success {
        method: String,
        server_final: Vec<u8>,
        username: String,
    },
    /// Reject with CONNACK `reason` and close the connection.
    Reject { reason: u8 },
}

/// Returns true if `method` is a supported SCRAM mechanism.
pub fn is_scram_method(method: &str) -> bool {
    ScramAlgorithm::from_method(method).is_some()
}

/// Extracts `n=<username>` from a SCRAM client-first-message if present.
pub fn scram_username(auth_data: Option<&[u8]>) -> Option<String> {
    auth_data
        .and_then(scram::parse_client_first)
        .map(|cf| cf.username)
}

/// Evaluates enhanced authentication properties on an incoming `CONNECT`.
pub async fn start_connect_auth(
    shared: &Shared,
    conn_id: u64,
    client_id: &str,
    tenant: &str,
    connect: &Connect,
    claimed_username: Option<&str>,
) -> ConnectAuthOutcome {
    let props = connect.properties.as_ref();
    let method = props.and_then(|p| p.auth_method.as_deref());
    let auth_data = props.and_then(|p| p.auth_data.as_deref());

    let Some(method) = method else {
        // Behaviour 2: Authentication Data without Authentication Method is a protocol error.
        if auth_data.is_some() {
            return ConnectAuthOutcome::Reject {
                reason: RC_PROTOCOL_ERROR,
            };
        }
        return ConnectAuthOutcome::NotRequested;
    };

    if method.eq_ignore_ascii_case(JWT_METHOD) {
        return verify_jwt_connect(shared, client_id, tenant, auth_data, claimed_username).await;
    }

    let Some(alg) = ScramAlgorithm::from_method(method) else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_AUTH_METHOD,
        };
    };

    let Some(data) = auth_data else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };

    match shared.auth.scram_start_in_tenant(tenant, method, data) {
        Ok(broker_auth::EnhancedAuthStep::Continue {
            method,
            server_first,
            state,
        }) => {
            if !pending_table().insert(conn_id, PendingScram::Memory(state)) {
                return ConnectAuthOutcome::Reject {
                    reason: RC_UNSPECIFIED_ERROR,
                };
            }
            ConnectAuthOutcome::Continue {
                method,
                data: server_first,
            }
        }
        Ok(broker_auth::EnhancedAuthStep::Success { .. }) => ConnectAuthOutcome::Reject {
            reason: RC_UNSPECIFIED_ERROR,
        },
        Err(_) => {
            // Fallback for admin users on SCRAM-SHA-256 (used by reauth tests).
            if alg == ScramAlgorithm::Sha256 {
                if let Some(cf) = scram::parse_client_first(data) {
                    let admins = Arc::new(AdminUsers::from_registry(&shared.config));
                    if admins.get(&cf.username).is_some() {
                        let (salt, iterations) = admins.scram_params(&cf.username);
                        if let Ok(key) = broker_auth::random_session_key() {
                            let server_nonce =
                                base64::engine::general_purpose::STANDARD_NO_PAD.encode(key);
                            let combined_nonce = format!("{}{}", cf.client_nonce, server_nonce);
                            let server_first = format!(
                                "r={combined_nonce},s={},i={iterations}",
                                base64::engine::general_purpose::STANDARD.encode(salt)
                            );
                            let state = reauth::ScramState {
                                tenant: tenant.to_string(),
                                username: cf.username,
                                bare_first: cf.bare_first,
                                server_first: server_first.clone(),
                                combined_nonce,
                                admins,
                            };
                            if !pending_table().insert(conn_id, PendingScram::Admin { state }) {
                                return ConnectAuthOutcome::Reject {
                                    reason: RC_UNSPECIFIED_ERROR,
                                };
                            }
                            return ConnectAuthOutcome::Continue {
                                method: alg.method_name().to_string(),
                                data: server_first.into_bytes(),
                            };
                        }
                    }
                }
            }
            ConnectAuthOutcome::Reject {
                reason: RC_BAD_USER_OR_PASSWORD,
            }
        }
    }
}

/// Evaluates an inbound pre-CONNACK `AUTH` packet.
pub fn handle_connect_auth_step(
    shared: &Shared,
    conn_id: u64,
    negotiated_method: Option<&str>,
    claimed_username: Option<&str>,
    auth: &Auth,
) -> StepAuthOutcome {
    if auth.reason != RC_CONTINUE_AUTHENTICATION {
        pending_table().remove(conn_id);
        return StepAuthOutcome::Reject {
            reason: RC_PROTOCOL_ERROR,
        };
    }

    if let Some(expected) = negotiated_method {
        if !auth
            .properties
            .auth_method
            .as_deref()
            .is_some_and(|actual| expected.eq_ignore_ascii_case(actual))
        {
            pending_table().remove(conn_id);
            return StepAuthOutcome::Reject {
                reason: RC_PROTOCOL_ERROR,
            };
        }
    }

    let Some(pending) = pending_table().take(conn_id) else {
        return StepAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };

    let Some(data) = auth.properties.auth_data.as_deref() else {
        return StepAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };

    match pending {
        PendingScram::Memory(state) => {
            if claimed_username.is_some_and(|claimed| claimed != state.username) {
                return StepAuthOutcome::Reject {
                    reason: RC_NOT_AUTHORIZED,
                };
            }
            match shared
                .auth
                .scram_finish_in_tenant(&state.tenant, &state, data)
            {
                Ok(server_final) => StepAuthOutcome::Success {
                    method: state.algorithm.method_name().to_string(),
                    server_final,
                    username: state.username,
                },
                Err(_) => StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                },
            }
        }
        PendingScram::Admin { state } => {
            let scram_user = state.username.clone();
            if claimed_username.is_some_and(|claimed| claimed != scram_user) {
                return StepAuthOutcome::Reject {
                    reason: RC_NOT_AUTHORIZED,
                };
            }
            let Ok(client_final) = std::str::from_utf8(data) else {
                return StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                };
            };
            let Some(nonce) = reauth::parameter(client_final, "r") else {
                return StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                };
            };
            if nonce != state.combined_nonce {
                return StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                };
            }
            let Some(proof_text) = reauth::parameter(client_final, "p") else {
                return StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                };
            };
            let Some(proof) = reauth::decode_base64(&proof_text) else {
                return StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                };
            };
            let Some(without_proof) = client_final.rsplit_once(",p=").map(|(head, _)| head) else {
                return StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                };
            };
            let auth_message = format!(
                "{},{},{}",
                state.bare_first, state.server_first, without_proof
            );
            match state
                .admins
                .scram_verify(&scram_user, &auth_message, &proof)
            {
                Some(signature) => StepAuthOutcome::Success {
                    method: ScramAlgorithm::Sha256.method_name().to_string(),
                    server_final: format!(
                        "v={}",
                        base64::engine::general_purpose::STANDARD.encode(signature)
                    )
                    .into_bytes(),
                    username: scram_user,
                },
                None => StepAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                },
            }
        }
    }
}

async fn verify_jwt_connect(
    shared: &Shared,
    client_id: &str,
    tenant: &str,
    auth_data: Option<&[u8]>,
    claimed_username: Option<&str>,
) -> ConnectAuthOutcome {
    let Some(data) = auth_data else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };
    let Ok(token) = std::str::from_utf8(data) else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };
    let Some(jwks) = shared.jwks.as_ref() else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };
    let Ok(verified) = jwks.verify_token_in_tenant(tenant, client_id, token).await else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0);
    if verified.expires_at > 0 && verified.expires_at <= now {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    }
    let Some(payload_b64) = token.split('.').nth(1) else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };
    let Some(payload_bytes) = reauth::decode_base64(payload_b64) else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };
    let Ok(claims) = serde_json::from_slice::<serde_json::Value>(&payload_bytes) else {
        return ConnectAuthOutcome::Reject {
            reason: RC_BAD_USER_OR_PASSWORD,
        };
    };
    if let Some(claim_cid) = claims.get("client_id").and_then(|v| v.as_str()) {
        if claim_cid != client_id {
            return ConnectAuthOutcome::Reject {
                reason: RC_BAD_USER_OR_PASSWORD,
            };
        }
    }
    let username = if !verified.subject.is_empty() {
        if let Some(claimed) = claimed_username {
            if claimed != verified.subject {
                return ConnectAuthOutcome::Reject {
                    reason: RC_BAD_USER_OR_PASSWORD,
                };
            }
        }
        Some(verified.subject)
    } else {
        None
    };
    ConnectAuthOutcome::Verified {
        username,
        acls: reauth::to_session_acls(verified.acls),
        expires_at: (verified.expires_at > 0).then_some(verified.expires_at),
    }
}
