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
use std::sync::{OnceLock, RwLock};

use crate::errors::ApiError;

static GLOBAL_GATEWAY_AUTH: OnceLock<GatewayAuthStore> = OnceLock::new();

/// Store for gateway authenticator configurations.
///
/// Bounded by gateway count: stores at most one active authenticator per gateway.
#[derive(Debug, Default)]
pub struct GatewayAuthStore {
    authenticators: RwLock<HashMap<String, serde_json::Value>>,
}

impl GatewayAuthStore {
    /// Create a new empty gateway auth store.
    pub fn new() -> Self {
        Self {
            authenticators: RwLock::new(HashMap::new()),
        }
    }

    /// Access the global singleton instance.
    pub fn global() -> &'static Self {
        GLOBAL_GATEWAY_AUTH.get_or_init(Self::new)
    }

    /// Check whether authentication is configured for a gateway.
    pub fn is_authn_enabled(&self, gateway: &str) -> bool {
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

    /// Set the authenticator configuration for a gateway.
    pub fn set_authn(&self, gateway: &str, config: serde_json::Value) {
        let mut guard = match self.authenticators.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.insert(gateway.to_lowercase(), config);
    }

    /// Delete the authenticator configuration for a gateway.
    pub fn delete_authn(&self, gateway: &str) -> bool {
        let mut guard = match self.authenticators.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.remove(&gateway.to_lowercase()).is_some()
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
    store.set_authn(&name, body.clone());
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
    store.set_authn(&name, body.clone());
    (StatusCode::OK, Json(body)).into_response()
}

/// `DELETE /api/v5/gateways/:name/authentication`
pub async fn delete_gateway_authn(Path(name): Path<String>) -> Response {
    let store = GatewayAuthStore::global();
    if store.delete_authn(&name) {
        StatusCode::NO_CONTENT.into_response()
    } else {
        ApiError::NotFound(format!("gateway {name} authentication not configured")).into_response()
    }
}
