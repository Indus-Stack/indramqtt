//! Gateway authentication management for the v5 API.
//!
//! Provides authenticator configuration for multi-protocol gateways
//! such as CoAP. Covers `GET`, `POST`, `PUT`, and `DELETE` on
//! `/gateways/:name/authentication`.

use axum::{
    extract::Path,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, RwLock};

use crate::errors::ApiError;

static GLOBAL_GATEWAY_AUTH: OnceLock<GatewayAuthStore> = OnceLock::new();

/// Store for gateway authenticator configurations.
///
/// Bounded by gateway count: stores at most one active authenticator per gateway.
/// The kernel attaches a file in the data directory before a gateway opens its
/// listener, so the policy survives a restart (PR #124 review, finding 3).
/// When that file exists but cannot be read, every gateway requires
/// authentication: the store fails closed. Each change increments the
/// generation, and a gateway session is valid only in the generation that
/// issued it (finding 5).
#[derive(Debug, Default)]
pub struct GatewayAuthStore {
    authenticators: RwLock<HashMap<String, serde_json::Value>>,
    file: RwLock<Option<PathBuf>>,
    load_failed: AtomicBool,
    generation: AtomicU64,
    write_gate: Mutex<()>,
}

impl GatewayAuthStore {
    /// Create a new empty gateway auth store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Access the global singleton instance.
    pub fn global() -> &'static Self {
        GLOBAL_GATEWAY_AUTH.get_or_init(Self::new)
    }

    /// Load the stored policy from `path` and save every later change there.
    /// A missing file means no gateway authenticator. A file that cannot be
    /// read makes the store fail closed and returns the error.
    pub fn attach_file(&self, path: PathBuf) -> Result<(), String> {
        let _gate = self.write_gate.lock().unwrap_or_else(|p| p.into_inner());
        let loaded = crate::v5::state_file::read_json(&path).and_then(|value| match value {
            None => Ok(HashMap::new()),
            Some(value) => serde_json::from_value::<HashMap<String, serde_json::Value>>(value)
                .map_err(|e| format!("cannot parse {}: {e}", path.display())),
        });
        *self.file.write().unwrap_or_else(|p| p.into_inner()) = Some(path);
        self.generation.fetch_add(1, Ordering::SeqCst);
        match loaded {
            Ok(map) => {
                *self
                    .authenticators
                    .write()
                    .unwrap_or_else(|p| p.into_inner()) = map;
                self.load_failed.store(false, Ordering::SeqCst);
                Ok(())
            }
            Err(err) => {
                self.load_failed.store(true, Ordering::SeqCst);
                Err(err)
            }
        }
    }

    /// The policy generation. It changes on every authenticator change.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Check whether authentication is configured for a gateway. True when
    /// the stored policy could not be loaded (fail closed).
    pub fn is_authn_enabled(&self, gateway: &str) -> bool {
        if self.load_failed.load(Ordering::SeqCst) {
            return true;
        }
        let guard = match self.authenticators.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.contains_key(&gateway.to_lowercase())
    }

    /// Retrieve the active authenticator configuration for a gateway.
    pub fn get_authn(&self, gateway: &str) -> Option<serde_json::Value> {
        let guard = match self.authenticators.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.get(&gateway.to_lowercase()).cloned()
    }

    /// Save `next` to the attached file, then make it the active policy.
    fn commit(&self, next: HashMap<String, serde_json::Value>) -> Result<(), String> {
        let path = self.file.read().unwrap_or_else(|p| p.into_inner()).clone();
        if let Some(path) = path {
            let value = serde_json::to_value(&next).map_err(|e| e.to_string())?;
            crate::v5::state_file::write_json_atomic(&path, &value)?;
        }
        *self
            .authenticators
            .write()
            .unwrap_or_else(|p| p.into_inner()) = next;
        self.load_failed.store(false, Ordering::SeqCst);
        self.generation.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// Set the authenticator configuration for a gateway.
    pub fn set_authn(&self, gateway: &str, config: serde_json::Value) -> Result<(), String> {
        let _gate = self.write_gate.lock().unwrap_or_else(|p| p.into_inner());
        let mut next = self
            .authenticators
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        next.insert(gateway.to_lowercase(), config);
        self.commit(next)
    }

    /// Delete the authenticator configuration for a gateway.
    pub fn delete_authn(&self, gateway: &str) -> Result<bool, String> {
        let _gate = self.write_gate.lock().unwrap_or_else(|p| p.into_inner());
        let mut next = self
            .authenticators
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if next.remove(&gateway.to_lowercase()).is_none() {
            return Ok(false);
        }
        self.commit(next).map(|()| true)
    }
}

/// `GET /api/v5/gateways/:name/authentication`
pub async fn get_gateway_authn(Path(name): Path<String>) -> Response {
    if let Some(config) = GatewayAuthStore::global().get_authn(&name) {
        (StatusCode::OK, Json(config)).into_response()
    } else {
        ApiError::NotFound(format!("gateway {name} authentication not configured")).into_response()
    }
}

fn validate_authn_config(body: &serde_json::Value) -> bool {
    body.get("mechanism").and_then(|v| v.as_str()) == Some("password_based")
        && body.get("backend").and_then(|v| v.as_str()) == Some("built_in_database")
}

/// `POST /api/v5/gateways/:name/authentication`
pub async fn create_gateway_authn(
    Path(name): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let store = GatewayAuthStore::global();
    if store.is_authn_enabled(&name) {
        return ApiError::BadRequest("authenticator already configured".to_string())
            .into_response();
    }
    if !validate_authn_config(&body) {
        return ApiError::BadRequest("invalid authenticator configuration".to_string())
            .into_response();
    }
    if let Err(err) = store.set_authn(&name, body.clone()) {
        return ApiError::InternalError(err).into_response();
    }
    (StatusCode::CREATED, Json(body)).into_response()
}

/// `PUT /api/v5/gateways/:name/authentication`
pub async fn update_gateway_authn(
    Path(name): Path<String>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let store = GatewayAuthStore::global();
    if !store.is_authn_enabled(&name) {
        return ApiError::NotFound(format!("gateway {name} authentication not configured"))
            .into_response();
    }
    if !validate_authn_config(&body) {
        return ApiError::BadRequest("invalid authenticator configuration".to_string())
            .into_response();
    }
    if let Err(err) = store.set_authn(&name, body.clone()) {
        return ApiError::InternalError(err).into_response();
    }
    (StatusCode::OK, Json(body)).into_response()
}

/// `DELETE /api/v5/gateways/:name/authentication`
pub async fn delete_gateway_authn(Path(name): Path<String>) -> Response {
    let store = GatewayAuthStore::global();
    match store.delete_authn(&name) {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => ApiError::NotFound(format!("gateway {name} authentication not configured"))
            .into_response(),
        Err(err) => ApiError::InternalError(err).into_response(),
    }
}
