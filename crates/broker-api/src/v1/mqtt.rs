//! Client, subscription, topic, session-count, publish, retainer, delayed,
//! auto-subscribe, topic-rewrite, topic-metrics, listeners, banned, and
//! slow-subscriptions routes mounted under `/api/v1`.
//!
//! `/clients` and `/clients/:clientid` stay unmounted here while the legacy
//! inline routes remain registered at the top-level router.

use axum::extract::{Path, Query, State};
use axum::response::Response;
use axum::routing::{delete, get, post, put};
use axum::Router;

use crate::v5::clients::{self, TenantScope};
use crate::v5::{
    auto_subscribe, banned, delayed, listeners, retainer, rewrite, slow_subscriptions,
    topic_metrics,
};
use crate::ApiState;

async fn get_node_client(
    state: State<ApiState>,
    Path((_node, client_id)): Path<(String, String)>,
    scope: Query<TenantScope>,
) -> Response {
    clients::get_client(state, Path(client_id), scope).await
}

/// Authenticated client, subscription, topic, session-count, publish, retainer,
/// delayed-publish, auto-subscribe, topic-rewrite, topic-metrics, listeners,
/// banned, and slow-subscriptions routes nested under `/api/v1`.
pub(super) fn protected_router() -> Router<ApiState> {
    Router::new()
        .route("/clients_v2", get(clients::list_clients))
        .route("/clients/kickout/bulk", post(clients::batch_kick_clients))
        .route(
            "/clients/:clientid/subscriptions",
            get(clients::get_client_subscriptions),
        )
        .route(
            "/clients/:clientid/subscribe",
            post(clients::client_subscribe),
        )
        .route(
            "/clients/:clientid/subscribe/bulk",
            post(clients::bulk_subscribe),
        )
        .route(
            "/clients/:clientid/unsubscribe",
            post(clients::client_unsubscribe),
        )
        .route(
            "/clients/:clientid/unsubscribe/bulk",
            post(clients::bulk_unsubscribe),
        )
        .route(
            "/clients/:clientid/mqueue_messages",
            get(clients::get_client_mqueue),
        )
        .route(
            "/clients/:clientid/authorization/cache",
            get(clients::get_client_authz_cache).delete(clients::clear_client_authz_cache),
        )
        .route(
            "/clients/:clientid/keepalive",
            put(clients::put_client_keepalive),
        )
        .route(
            "/clients/:clientid/inflight_messages",
            get(clients::get_client_inflight),
        )
        .route("/nodes/:node/clients/:clientid", get(get_node_client))
        .route("/subscriptions", get(clients::list_subscriptions))
        .route("/topics", get(clients::list_topics))
        .route("/topics/:topic", get(clients::get_topic))
        .route("/sessions_count", get(clients::get_sessions_count))
        .route("/publish", post(clients::publish_message))
        .route("/publish/bulk", post(clients::publish_bulk))
        .route(
            "/mqtt/auto_subscribe",
            get(auto_subscribe::get_auto_subscribe).put(auto_subscribe::put_auto_subscribe),
        )
        .route(
            "/mqtt/retainer",
            get(retainer::get_retainer_config).put(retainer::put_retainer_config),
        )
        .route(
            "/mqtt/retainer/message/:topic",
            get(retainer::get_retainer_message).delete(retainer::delete_retainer_message),
        )
        .route(
            "/mqtt/retainer/messages",
            get(retainer::list_retainer_messages).delete(retainer::clear_retainer_messages),
        )
        .route(
            "/mqtt/delayed",
            get(delayed::get_delayed_config).put(delayed::put_delayed_config),
        )
        .route(
            "/mqtt/delayed/messages",
            get(delayed::list_delayed_messages),
        )
        .route(
            "/mqtt/delayed/messages/:node/:msgid",
            get(delayed::get_delayed_message).delete(delayed::delete_delayed_message),
        )
        .route(
            "/mqtt/delayed/messages/:topic",
            delete(delayed::delete_delayed_by_topic),
        )
        .route(
            "/mqtt/topic_rewrite",
            get(rewrite::list_rewrites).put(rewrite::put_rewrites),
        )
        .route(
            "/mqtt/topic_metrics2",
            get(topic_metrics::list_collections)
                .post(topic_metrics::create_collection)
                .delete(topic_metrics::delete_all_collections),
        )
        .route(
            "/mqtt/topic_metrics2/:name",
            get(topic_metrics::get_collection).delete(topic_metrics::delete_collection),
        )
        .route(
            "/mqtt/topic_metrics2/:name/reset",
            put(topic_metrics::reset_collection),
        )
        .route(
            "/listeners",
            get(listeners::list_listeners).post(listeners::create_listener),
        )
        .route(
            "/listeners/:id",
            get(listeners::get_listener)
                .put(listeners::update_listener)
                .post(listeners::create_listener_with_id)
                .delete(listeners::delete_listener),
        )
        .route("/listeners/:id/start", post(listeners::start_listener))
        .route("/listeners/:id/stop", post(listeners::stop_listener))
        .route("/listeners/:id/restart", post(listeners::restart_listener))
        .route("/listeners_status", get(listeners::listeners_status))
        .route(
            "/banned",
            get(banned::list_banned)
                .post(banned::create_banned)
                .delete(banned::clear_banned),
        )
        .route("/banned/:as/:who", delete(banned::delete_banned_one))
        .route(
            "/slow_subscriptions",
            get(slow_subscriptions::list_slow_subscriptions)
                .delete(slow_subscriptions::clear_slow_subscriptions),
        )
        .route(
            "/slow_subscriptions/settings",
            get(slow_subscriptions::get_slow_subs_settings)
                .put(slow_subscriptions::put_slow_subs_settings),
        )
}
