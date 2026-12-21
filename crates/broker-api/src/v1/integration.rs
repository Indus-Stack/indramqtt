//! Non-colliding rule-engine, rule-events, rule-test, per-rule metrics/test,
//! connector, action, source, message-transformation, schema, schema-registry,
//! and schema-validation routes mounted under `/api/v1`.
//!
//! `/rules` and `/rules/:id` stay unmounted here while the legacy inline routes
//! remain registered in `lib.rs` until cutover. Native `/rules/functions`,
//! `/rules/sources`, and `/rules/test` also remain in `lib.rs` untouched.
//! `/connectors` stays unmounted here while the native inline route remains
//! registered in `lib.rs` until atomic cutover in `API4-02b`.

use axum::routing::{get, post, put};
use axum::Router;

use crate::v5::{
    actions, connectors, empty_states, gateways, rule_engine, rule_events, rule_test, rules,
    schema_registry, schema_validation, schemas, sources, transformations,
};
use crate::ApiState;

/// Authenticated rule-engine, rule-events, rule-test, per-rule metrics/test,
/// connector, action, source, message-transformation, schema, schema-registry,
/// and schema-validation routes nested under `/api/v1`.
pub(super) fn protected_router() -> Router<ApiState> {
    Router::new()
        .route(
            "/rule_engine",
            get(rule_engine::get_rule_engine).put(rule_engine::put_rule_engine),
        )
        .route("/rule_events", get(rule_events::list_rule_events))
        .route("/rule_test", post(rule_test::test_rule_offline))
        .route("/rules/:id/metrics", get(rules::get_rule_metrics))
        .route("/rules/:id/metrics/reset", put(rules::reset_rule_metrics))
        .route("/rules/:id/test", post(rule_test::test_stored_rule))
        .route(
            "/connectors/:id",
            get(connectors::get_connector)
                .put(connectors::update_connector)
                .delete(connectors::delete_connector),
        )
        .route("/connectors_probe", post(connectors::probe_connector))
        .route(
            "/connectors/:id/enable/:enable",
            put(connectors::set_connector_enabled),
        )
        .route(
            "/connectors/:id/:operation",
            post(connectors::run_connector_operation),
        )
        .route(
            "/nodes/:node/connectors/:id/:operation",
            post(connectors::run_node_connector_operation),
        )
        .route(
            "/actions",
            get(actions::list_actions).post(actions::create_action),
        )
        .route(
            "/actions/:id",
            get(actions::get_action)
                .put(actions::update_action)
                .delete(actions::delete_action),
        )
        .route(
            "/actions/:id/enable/:enable",
            put(actions::set_action_enabled),
        )
        .route("/actions/:id/metrics", get(actions::get_action_metrics))
        .route(
            "/actions/:id/metrics/reset",
            put(actions::reset_action_metrics),
        )
        .route(
            "/actions/:id/:operation",
            post(actions::run_action_operation),
        )
        .route(
            "/nodes/:node/actions/:id/:operation",
            post(actions::run_node_action_operation),
        )
        .route("/actions_summary", get(actions::get_actions_summary))
        .route("/action_types", get(rules::get_action_types))
        .route("/actions_probe", post(rules::probe_action))
        .route("/sources_probe", post(rules::probe_source))
        .route("/source_types", get(sources::list_source_types))
        .route(
            "/sources",
            get(sources::list_sources).post(sources::create_source),
        )
        .route(
            "/sources/:id",
            get(sources::get_source)
                .put(sources::update_source)
                .delete(sources::delete_source),
        )
        .route(
            "/sources/:id/:operation",
            post(sources::run_source_operation),
        )
        .route(
            "/sources/:id/enable/:enable",
            put(sources::set_source_enabled),
        )
        .route("/sources/:id/metrics", get(sources::get_source_metrics))
        .route(
            "/sources/:id/metrics/reset",
            put(sources::reset_source_metrics),
        )
        .route(
            "/nodes/:node/sources/:id/:operation",
            post(sources::run_node_source_operation),
        )
        .route("/sources_summary", get(sources::get_sources_summary))
        .route(
            "/message_transformations",
            get(transformations::list_transformations)
                .post(transformations::create_transformation)
                .put(transformations::replace_transformations),
        )
        .route(
            "/message_transformations/dryrun",
            post(transformations::dryrun_transformations),
        )
        .route(
            "/message_transformations/reorder",
            post(transformations::reorder_transformations),
        )
        .route(
            "/message_transformations/transformation/:name",
            get(transformations::get_transformation).delete(transformations::delete_transformation),
        )
        .route(
            "/message_transformations/transformation/:name/enable/:enable",
            post(transformations::set_transformation_enabled),
        )
        .route(
            "/message_transformations/transformation/:name/metrics",
            get(transformations::get_transformation_metrics),
        )
        .route(
            "/message_transformations/transformation/:name/metrics/reset",
            post(transformations::reset_transformation_metrics),
        )
        .route("/schemas", get(schemas::list_schemas))
        .route("/schemas/:name", get(schemas::get_schema))
        .route(
            "/schema_registry",
            get(schema_registry::list_schemas_registry)
                .post(schema_registry::create_schema_registry),
        )
        .route(
            "/schema_registry/:name",
            get(schema_registry::get_schema_registry)
                .put(schema_registry::update_schema_registry)
                .delete(schema_registry::delete_schema_registry),
        )
        .route(
            "/schema_registry_protobuf/bundle",
            post(schema_registry::create_protobuf_bundle)
                .put(schema_registry::update_protobuf_bundle),
        )
        .route(
            "/schema_validations",
            get(schema_validation::list_schema_validations)
                .post(schema_validation::create_schema_validation)
                .put(schema_validation::update_schema_validation),
        )
        .route(
            "/schema_validations/reorder",
            post(schema_validation::reorder_schema_validations),
        )
        .route(
            "/schema_validations/validation/:name",
            get(schema_validation::get_schema_validation)
                .delete(schema_validation::delete_schema_validation),
        )
        .route(
            "/schema_validations/validation/:name/enable/:enable",
            post(schema_validation::set_schema_validation_enabled),
        )
        .route(
            "/schema_validations/validation/:name/metrics",
            get(schema_validation::get_schema_validation_metrics),
        )
        .route(
            "/schema_validations/validation/:name/metrics/reset",
            post(schema_validation::reset_schema_validation_metrics),
        )
        .route(
            "/ai/providers",
            get(empty_states::list_ai_providers).post(empty_states::create_ai_provider),
        )
        .route(
            "/ai/providers/:name",
            get(empty_states::get_ai_provider)
                .put(empty_states::update_ai_provider)
                .delete(empty_states::delete_ai_provider),
        )
        .route(
            "/ai/providers/:name/models",
            get(empty_states::list_ai_provider_models),
        )
        .route("/ai/models", post(empty_states::list_ai_models))
        .route(
            "/ai/completion_profiles",
            get(empty_states::list_ai_completion_profiles)
                .post(empty_states::create_ai_completion_profile),
        )
        .route(
            "/ai/completion_profiles/:name",
            get(empty_states::get_ai_completion_profile)
                .put(empty_states::update_ai_completion_profile)
                .delete(empty_states::delete_ai_completion_profile),
        )
        .route(
            "/queues",
            get(empty_states::list_queues).post(empty_states::create_queue),
        )
        .route(
            "/queues/config",
            get(empty_states::get_queue_config).put(empty_states::put_queue_config),
        )
        .route(
            "/queue/:name",
            get(empty_states::get_queue)
                .put(empty_states::update_queue)
                .delete(empty_states::delete_queue),
        )
        .route(
            "/streams",
            get(empty_states::list_streams).post(empty_states::create_stream),
        )
        .route(
            "/streams/config",
            get(empty_states::get_stream_config).put(empty_states::put_stream_config),
        )
        .route(
            "/stream/:name",
            get(empty_states::get_stream)
                .put(empty_states::update_stream)
                .delete(empty_states::delete_stream),
        )
        .route("/gateways", get(empty_states::list_gateways))
        .route(
            "/gateways/:name",
            get(empty_states::get_gateway).put(empty_states::update_gateway),
        )
        .route(
            "/gateways/:name/enable/:enable",
            put(empty_states::set_gateway_enabled),
        )
        .route(
            "/gateways/:name/authentication",
            get(gateways::get_gateway_authn)
                .post(gateways::create_gateway_authn)
                .put(gateways::update_gateway_authn)
                .delete(gateways::delete_gateway_authn),
        )
}
