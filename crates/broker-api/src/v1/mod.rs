//! Modular management REST API router mounted under `/api/v1`.
//!
//! Neither router registers a fallback handler so Axum merges these nested
//! routers cleanly with existing inline `/api/v1/*` routes during migration.

use axum::routing::get;
use axum::Router;

use crate::ApiState;

mod access;
mod integration;
mod mqtt;
mod ops;

/// Unauthenticated routes nested under `/api/v1`.
pub fn public_router() -> Router<ApiState> {
    Router::new()
        .merge(access::public_router())
        .merge(ops::public_router())
}

/// Authenticated routes nested under `/api/v1`.
pub fn protected_router() -> Router<ApiState> {
    Router::new()
        .route("/nodes", get(crate::v5::nodes::list_nodes))
        .route("/clients", get(crate::v5::clients::list_clients))
        .route(
            "/clients/:clientid",
            get(crate::v5::clients::get_client).delete(crate::v5::clients::kick_client),
        )
        .route("/metrics", get(crate::v5::monitoring::get_metrics))
        .route(
            "/connectors",
            get(crate::v5::connectors::list_connectors)
                .post(crate::v5::connectors::create_connector),
        )
        .route(
            "/rules",
            get(crate::v5::rules::list_rules).post(crate::v5::rules::create_rule),
        )
        .route(
            "/rules/:id",
            get(crate::v5::rules::get_rule)
                .put(crate::v5::rules::update_rule)
                .delete(crate::v5::rules::delete_rule),
        )
        .route(
            "/direct/connectors",
            get(crate::get_connectors).post(crate::create_connector),
        )
        .route(
            "/direct/rules",
            get(crate::list_rules).post(crate::create_rule),
        )
        .route(
            "/direct/rules/:id",
            get(crate::get_rule).delete(crate::delete_rule),
        )
        .merge(access::protected_router())
        .merge(integration::protected_router())
        .merge(mqtt::protected_router())
        .merge(ops::protected_router())
}
