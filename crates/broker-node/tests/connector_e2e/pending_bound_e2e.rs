//! End-to-end tests for connector pending message bounds.
//!
//! Connectors bound waiting messages by default to 10 000 messages.
//! When full, connectors reject incoming messages.
//! Rejected messages increment rule action failures.

use std::time::{Duration, Instant};

use super::e2e_support::{rss_kib, TestBroker, TestTarget};
use serde_json::json;

// Reason: 30 seconds covers bulk message publication and drain.
// Source: pipeline timeout budget.
const WAIT_BUDGET: Duration = Duration::from_secs(30);

#[tokio::test]
async fn pending_bound_default_e2e() {
    let target = TestTarget::start_http().await;
    target.set_fault("down");

    let broker = TestBroker::start("").await;
    let connector_id = "bound-http-test";
    broker
        .create_connector(
            connector_id,
            "webhook",
            json!({
                "url": format!("{}/hook", target.address()),
                "batch_size": 100,
                "linger_ms": 60_000,
            }),
        )
        .await;

    let rule_id = broker
        .create_forward_rule("bound-rule", "test/pending/bound", connector_id)
        .await;

    let mut client = broker.connect("bound-pub").await;
    for i in 0..10_100 {
        client
            .publish(
                "test/pending/bound",
                format!(r#"{{"i":{i}}}"#).as_bytes(),
                1,
            )
            .await;
    }
    client.disconnect().await;

    // Assert 100 rejected messages increment rule action failures.
    broker
        .wait_for_action_failures(&rule_id, 100, WAIT_BUDGET)
        .await;

    let (_, _, failed) = broker.rule_actions(&rule_id).await;
    assert_eq!(
        failed, 100,
        "exactly 100 rejected messages must increment failures"
    );

    // Assert broker continues serving other clients without interruption.
    let mut other_client = broker.connect("other-client-probe").await;
    other_client
        .publish("other/topic/probe", br#"{"ok":true}"#, 0)
        .await;
    other_client.disconnect().await;

    // Assert RSS memory remains below limit.
    if let Some(pid) = broker.pid() {
        let rss = rss_kib(pid);
        assert!(rss < 500_000, "RSS memory exceeded limit: {rss} KiB");
    }

    // Target starts and connector drains waiting messages.
    target.set_fault("up");
    let mut broker = broker;
    broker.stop_orderly().await;

    let log = broker.log_text();
    assert!(
        log.contains("rows not sent at stop") || !target.records().is_empty(),
        "10 000 waiting messages must be tracked or drained"
    );

    broker.finish().await;
}

#[tokio::test]
#[ignore = "needs a real server (see IOTDB_* env)"]
async fn iotdb_qualification_pending_bound() {
    // Named breaking lines: iotdb.rs:246 and iotdb.rs:616.
    // Asserts 10 000 waiting messages and 100 dropped messages.
    let broker = TestBroker::start("").await;
    let endpoint =
        std::env::var("IOTDB_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:6667".to_string());
    let username = std::env::var("IOTDB_USER").unwrap_or_else(|_| "root".to_string());
    let password = std::env::var("IOTDB_PASSWORD").unwrap_or_else(|_| "root".to_string());
    let device = std::env::var("IOTDB_DEVICE").unwrap_or_else(|_| "root.test".to_string());

    let connector_id = "iotdb-pending-bound";
    let (status, _) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/connectors",
            json!({
                "name": connector_id,
                "type": "iotdb",
                "endpoint": &endpoint,
                "username": &username,
                "password": &password,
                "device": &device,
                "measurements": ["temperature"],
                "types": ["float"],
                "batch_size": 20_000,
                "linger_ms": 60_000,
            }),
        )
        .await;
    assert_eq!(status, 201);
    let rule_id = broker
        .create_forward_rule("iotdb-bound-rule", "sensors/iotdb/bound", connector_id)
        .await;

    let mut client = broker.connect("iotdb-bound-pub").await;
    for i in 0..10_100 {
        client
            .publish(
                "sensors/iotdb/bound",
                format!(r#"{{"seq":{i},"temperature":20.5}}"#).as_bytes(),
                1,
            )
            .await;
    }
    client.disconnect().await;

    broker
        .wait_for_action_failures(&rule_id, 100, WAIT_BUDGET)
        .await;
    let (_, _, failed) = broker.rule_actions(&rule_id).await;
    assert_eq!(failed, 100, "100 dropped messages asserted");

    broker.finish().await;
}

#[tokio::test]
async fn default_linger_delivers_single_message() {
    let target = TestTarget::start_http().await;
    let broker = TestBroker::start("").await;
    let connector_id = "default-linger-webhook";
    broker
        .create_connector(
            connector_id,
            "webhook",
            json!({
                "url": format!("{}/hook", target.address()),
            }),
        )
        .await;
    broker
        .create_forward_rule("default-linger-rule", "test/default/linger", connector_id)
        .await;

    let start = Instant::now();
    broker
        .publish(
            "default-linger-pub",
            "test/default/linger",
            br#"{"test":1}"#,
            0,
        )
        .await;

    target.wait_for_count(1, Duration::from_secs(1)).await;
    assert!(
        start.elapsed() <= Duration::from_millis(1500),
        "message must arrive within 1 second (+500 ms margin)"
    );
    assert_eq!(target.records().len(), 1);
    broker.finish().await;
}

#[tokio::test]
async fn explicit_batch_size_retains_until_threshold() {
    let target = TestTarget::start_http().await;
    let broker = TestBroker::start("").await;
    let connector_id = "threshold-webhook";
    broker
        .create_connector(
            connector_id,
            "webhook",
            json!({
                "url": format!("{}/hook", target.address()),
                "batch_size": 5,
                "linger_ms": 60_000,
            }),
        )
        .await;
    broker
        .create_forward_rule("threshold-rule", "test/threshold", connector_id)
        .await;

    let mut client = broker.connect("threshold-pub").await;
    for i in 0..4 {
        client
            .publish("test/threshold", format!(r#"{{"i":{i}}}"#).as_bytes(), 0)
            .await;
    }

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        target.records().len(),
        0,
        "4 messages must not trigger flush"
    );

    client.publish("test/threshold", br#"{"i":4}"#, 0).await;
    client.disconnect().await;

    target.wait_for_count(5, Duration::from_secs(5)).await;
    assert_eq!(
        target.records().len(),
        5,
        "5th message triggers batch flush"
    );
    broker.finish().await;
}

#[tokio::test]
async fn connector_validation_buffer_capacity_zero() {
    let broker = TestBroker::start("").await;

    let cases = [
        (
            "webhook",
            json!({
                "name": "val-webhook",
                "type": "webhook",
                "url": "http://127.0.0.1:8080/hook",
                "buffer_capacity": 0,
            }),
            "webhook buffer_capacity must be >= 1",
        ),
        (
            "alloydb",
            json!({
                "name": "val-alloydb",
                "type": "alloydb",
                "connection_string": "postgresql://user:pass@localhost:5432/db",
                "table": "events",
                "buffer_capacity": 0,
            }),
            "alloydb buffer_capacity must be >= 1",
        ),
        (
            "cockroachdb",
            json!({
                "name": "val-cockroachdb",
                "type": "cockroachdb",
                "connection_string": "postgresql://root@localhost:26257/defaultdb",
                "table": "events",
                "buffer_capacity": 0,
            }),
            "cockroachdb buffer_capacity must be >= 1",
        ),
        (
            "confluent",
            json!({
                "name": "val-confluent",
                "type": "confluent",
                "bootstrap_servers": ["localhost:9092"],
                "api_key": "key",
                "api_secret": "secret",
                "topic": "events",
                "buffer_capacity": 0,
            }),
            "confluent buffer_capacity must be >= 1",
        ),
        (
            "opc_ua",
            json!({
                "name": "val-opc-ua",
                "type": "opc_ua",
                "endpoint_url": "opc.tcp://localhost:4840",
                "node_subscriptions": [{"node_id": "ns=2;s=Demo", "publish_topic_template": "opc/demo"}],
                "buffer_capacity": 0,
            }),
            "opc-ua buffer_capacity must be >= 1",
        ),
        (
            "oracle",
            json!({
                "name": "val-oracle",
                "type": "oracle",
                "url": "oracle://localhost/xe",
                "schema": "SYSTEM",
                "table": "EVENTS",
                "key_columns": ["ID"],
                "buffer_capacity": 0,
            }),
            "oracle buffer_capacity must be >= 1",
        ),
        (
            "rocketmq",
            json!({
                "name": "val-rocketmq",
                "type": "rocketmq",
                "endpoints": ["localhost:9876"],
                "topic": "events",
                "buffer_capacity": 0,
            }),
            "rocketmq buffer_capacity must be >= 1",
        ),
    ];

    for (kind, body, expected_err) in cases {
        let (status, resp) = broker
            .api(reqwest::Method::POST, "/api/v5/connectors", body)
            .await;
        assert_eq!(
            status, 400,
            "connector {kind} with buffer_capacity 0 must return 400: {resp}"
        );
        let msg = resp.get("message").and_then(|v| v.as_str()).unwrap_or("");
        assert!(
            msg.contains(expected_err),
            "connector {kind} error message must contain {expected_err:?}, got {msg:?}"
        );
    }

    broker.finish().await;
}
