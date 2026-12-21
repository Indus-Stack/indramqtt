//! Integration test for shared Redis pool lock recovery.
//!
//! Proves that a poisoned lock on the shared Redis connection pool recovers
//! when creating a Redis connector via the HTTP API, preventing denial of service.

use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use serde_json::json;

async fn start_server() -> (String, String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);

    let mut admin_new = NewApiKey::new("test-admin");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");

    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });

    (format!("http://127.0.0.1:{port}"), admin_secret, state)
}

#[tokio::test]
async fn redis_pool_recovers_after_lock_poisoning_http_flow() {
    let (base, admin_secret, _state) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    // A background task poisons the shared Redis pool lock by calling
    // broker_connectors::poison_redis_pool_for_test().
    let poison_result = tokio::task::spawn_blocking(|| {
        broker_connectors::poison_redis_pool_for_test();
    })
    .await;
    assert!(
        poison_result.is_err(),
        "background task must panic to poison lock"
    );

    // POST /api/v1/direct/connectors with a valid Redis connector payload.
    let payload = json!({
        "id": "redis-test",
        "kind": "redis",
        "config": {
            "endpoint": "redis://127.0.0.1:6379",
            "command": "xadd",
            "stream_template": "events"
        }
    });

    let resp = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&admin_secret)
        .json(&payload)
        .send()
        .await
        .expect("send create connector request");

    assert_eq!(resp.status(), reqwest::StatusCode::CREATED);
    let body: serde_json::Value = resp.json().await.expect("parse response body");
    assert_eq!(body, json!({"id": "redis-test", "kind": "redis"}));
}
