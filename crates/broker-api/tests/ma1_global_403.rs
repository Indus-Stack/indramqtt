//! Explicit `403 Forbidden` matrix for global-singleton, cross-crate-blocked,
//! and unimplemented stub routes when called by a tenant administrator
//! (`ns:a::administrator`), plus `404` checks on unmounted unprefixed paths.

mod ma1_support;

use axum::http::{Method, StatusCode};
use ma1_support::Ma1Harness;
use serde_json::json;

#[tokio::test]
async fn tenant_admin_gets_403_on_global_and_stub_routes() {
    let harness = Ma1Harness::new();
    let routes: &[(Method, &str)] = &[
        // Topics and HTTP publish
        (Method::GET, "/api/v1/topics"),
        (Method::GET, "/api/v1/topics/sensors%2Ftemp"),
        (Method::POST, "/api/v1/publish"),
        (Method::POST, "/api/v1/publish/bulk"),
        // Topic metrics
        (Method::GET, "/api/v1/mqtt/topic_metrics2"),
        (Method::POST, "/api/v1/mqtt/topic_metrics2"),
        (Method::DELETE, "/api/v1/mqtt/topic_metrics2"),
        (Method::GET, "/api/v1/mqtt/topic_metrics2/m1"),
        (Method::DELETE, "/api/v1/mqtt/topic_metrics2/m1"),
        (Method::PUT, "/api/v1/mqtt/topic_metrics2/m1/reset"),
        // Auto-subscribe and topic rewrite
        (Method::GET, "/api/v1/mqtt/auto_subscribe"),
        (Method::PUT, "/api/v1/mqtt/auto_subscribe"),
        (Method::GET, "/api/v1/mqtt/topic_rewrite"),
        (Method::PUT, "/api/v1/mqtt/topic_rewrite"),
        // Slow subscriptions
        (Method::GET, "/api/v1/slow_subscriptions"),
        (Method::DELETE, "/api/v1/slow_subscriptions"),
        (Method::GET, "/api/v1/slow_subscriptions/settings"),
        (Method::PUT, "/api/v1/slow_subscriptions/settings"),
        // Sources
        (Method::GET, "/api/v1/sources"),
        (Method::POST, "/api/v1/sources"),
        (Method::GET, "/api/v1/sources/s1"),
        (Method::PUT, "/api/v1/sources/s1"),
        (Method::DELETE, "/api/v1/sources/s1"),
        (Method::GET, "/api/v1/source_types"),
        (Method::GET, "/api/v1/sources_summary"),
        (Method::POST, "/api/v1/sources_probe"),
        // Message transformations
        (Method::GET, "/api/v1/message_transformations"),
        (Method::POST, "/api/v1/message_transformations"),
        (Method::PUT, "/api/v1/message_transformations"),
        (Method::POST, "/api/v1/message_transformations/dryrun"),
        (Method::POST, "/api/v1/message_transformations/reorder"),
        (
            Method::GET,
            "/api/v1/message_transformations/transformation/t1",
        ),
        (
            Method::DELETE,
            "/api/v1/message_transformations/transformation/t1",
        ),
        // Schema registry and schema validations
        (Method::GET, "/api/v1/schema_registry"),
        (Method::POST, "/api/v1/schema_registry"),
        (Method::GET, "/api/v1/schema_registry/s1"),
        (Method::PUT, "/api/v1/schema_registry/s1"),
        (Method::DELETE, "/api/v1/schema_registry/s1"),
        (Method::GET, "/api/v1/schema_validations"),
        (Method::POST, "/api/v1/schema_validations"),
        (Method::PUT, "/api/v1/schema_validations"),
        (Method::POST, "/api/v1/schema_validations/reorder"),
        (Method::GET, "/api/v1/schema_validations/validation/v1"),
        (Method::DELETE, "/api/v1/schema_validations/validation/v1"),
        (Method::POST, "/api/v1/schema_registry_protobuf/bundle"),
        (Method::PUT, "/api/v1/schema_registry_protobuf/bundle"),
        // Config schemas (prefixed and mounted unprefixed)
        (Method::GET, "/api/v1/schemas"),
        (Method::GET, "/api/v1/schemas/s1"),
        (Method::GET, "/schemas"),
        // AI stubs
        (Method::GET, "/api/v1/ai/providers"),
        (Method::POST, "/api/v1/ai/providers"),
        (Method::GET, "/api/v1/ai/providers/p1"),
        (Method::PUT, "/api/v1/ai/providers/p1"),
        (Method::DELETE, "/api/v1/ai/providers/p1"),
        (Method::GET, "/api/v1/ai/completion_profiles"),
        (Method::POST, "/api/v1/ai/completion_profiles"),
        (Method::GET, "/api/v1/ai/completion_profiles/c1"),
        (Method::PUT, "/api/v1/ai/completion_profiles/c1"),
        (Method::DELETE, "/api/v1/ai/completion_profiles/c1"),
        (Method::POST, "/api/v1/ai/models"),
        // Queue and stream stubs
        (Method::GET, "/api/v1/queues"),
        (Method::POST, "/api/v1/queues"),
        (Method::GET, "/api/v1/queues/config"),
        (Method::PUT, "/api/v1/queues/config"),
        (Method::GET, "/api/v1/queue/q1"),
        (Method::PUT, "/api/v1/queue/q1"),
        (Method::DELETE, "/api/v1/queue/q1"),
        (Method::GET, "/api/v1/streams"),
        (Method::POST, "/api/v1/streams"),
        (Method::GET, "/api/v1/streams/config"),
        (Method::PUT, "/api/v1/streams/config"),
        (Method::GET, "/api/v1/stream/s1"),
        (Method::PUT, "/api/v1/stream/s1"),
        (Method::DELETE, "/api/v1/stream/s1"),
    ];

    for (method, path) in routes {
        let body = if matches!(*method, Method::POST | Method::PUT) {
            Some(json!({}))
        } else {
            None
        };
        let (status, resp_body) = harness
            .request(method.clone(), path, Some(&harness.tenant_a_token), body)
            .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "expected 403 Forbidden for {method} {path}, got {status} ({resp_body})"
        );
        assert_eq!(
            resp_body["code"], "FORBIDDEN",
            "expected FORBIDDEN code for {method} {path}"
        );
        assert_eq!(
            resp_body["message"], "insufficient permissions",
            "expected insufficient permissions message for {method} {path}"
        );
    }
}

#[tokio::test]
async fn unmounted_unprefixed_paths_return_404_for_tenant_admin() {
    let harness = Ma1Harness::new();

    for path in ["/api_key", "/rules"] {
        let (status, _body) = harness.get(path, &harness.tenant_a_token).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "expected 404 Not Found for GET {path}, got {status}"
        );
    }
}
