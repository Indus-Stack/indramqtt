//! Tests that the rocketmq connector kind is pending (not ready in MVP).
//!
//! Item 1: v5 create connector refuses with 400 ALREADY_EXISTS.
//! Item 2: v5 create action refuses with 400 ALREADY_EXISTS.
//! Item 3: v1 create connector refuses with 400 and error field.
//! Item 4: action_types list does not include rocketmq.

#[path = "connector_e2e/e2e_support/mod.rs"]
#[allow(dead_code)]
mod e2e_support;

use e2e_support::TestBroker;
use reqwest::Method;
use serde_json::json;

#[tokio::test]
async fn rocketmq_pending_refuses_create_and_list() {
    let broker = TestBroker::start("").await;

    // Item 1: v5 create connector refuses with ALREADY_EXISTS.
    let (status, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors",
            json!({"type": "rocketmq", "name": "rmq-1", "servers": "1.2.3.4:9999",
                   "access_key": "k", "secret_key": "s"}),
        )
        .await;
    assert_eq!(status, 400, "v5 create connector must refuse: {body}");
    assert_eq!(body["code"], "ALREADY_EXISTS");
    assert_eq!(
        body["message"],
        "connector type rocketmq is not available in this broker"
    );

    // Item 2: v5 create action refuses with ALREADY_EXISTS.
    let (status, body) = broker
        .api(
            Method::POST,
            "/api/v1/actions",
            json!({"type": "rocketmq", "name": "rmq-1-act",
                   "connector": "rmq-1",
                   "parameters": {"topic": "events"}}),
        )
        .await;
    assert_eq!(status, 400, "v5 create action must refuse: {body}");
    assert_eq!(body["code"], "ALREADY_EXISTS");
    assert_eq!(
        body["message"],
        "connector type rocketmq is not available in this broker"
    );

    // Item 3: v1 create connector refuses with error field.
    let (status, body) = broker
        .api(
            Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "rmq-1", "kind": "rocketmq",
                   "config": {"endpoints": ["127.0.0.1:8081"],
                              "topic": "rocket-telemetry"}}),
        )
        .await;
    assert_eq!(status, 400, "v1 create connector must refuse: {body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap_or("")
            .contains("connector type rocketmq is not available in this broker"),
        "v1 error field must name rocketmq, got: {body}"
    );

    // Item 4: action_types list does not include rocketmq.
    let (status, body) = broker
        .api(Method::GET, "/api/v1/action_types", json!(null))
        .await;
    assert_eq!(status, 200);
    let names: Vec<&str> = body
        .as_array()
        .expect("action_types is an array")
        .iter()
        .filter_map(|e| e.as_str())
        .collect();
    assert!(
        !names.contains(&"rocketmq"),
        "action_types must not list pending kind rocketmq, got: {names:?}"
    );

    broker.finish().await;
}
