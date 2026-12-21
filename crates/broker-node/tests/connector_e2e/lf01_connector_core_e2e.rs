//! End-to-end tests for connector core defects (LF-01).

use std::time::Duration;

use serde_json::json;

use super::e2e_support::{TestBroker, TestTarget};

#[tokio::test]
async fn lf01_duplicate_v1_create_keeps_live_sink() {
    let target_a = TestTarget::start_http().await;
    let target_b = TestTarget::start_http().await;
    let broker = TestBroker::start("").await;

    broker
        .create_connector(
            "lf01-dup",
            "webhook",
            json!({
                "url": format!("{}/hook", target_a.address()),
                "batch_size": 1,
            }),
        )
        .await;
    broker
        .create_forward_rule("lf01-dup-rule", "lf01/dup/topic", "lf01-dup")
        .await;

    broker
        .publish("lf01-dup-pub-1", "lf01/dup/topic", br#"{"msg":1}"#, 0)
        .await;
    target_a.wait_for_count(1, Duration::from_secs(10)).await;

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "lf01-dup",
                "kind": "webhook",
                "config": {
                    "url": format!("{}/hook", target_b.address()),
                    "batch_size": 1,
                },
            }),
        )
        .await;
    assert_eq!(status, 400, "duplicate create must return 400: {body}");
    assert_eq!(
        body,
        json!({"error": "connector id \"lf01-dup\" already exists"})
    );

    broker
        .publish("lf01-dup-pub-2", "lf01/dup/topic", br#"{"msg":2}"#, 0)
        .await;
    target_a.wait_for_count(2, Duration::from_secs(10)).await;
    assert!(
        target_b.records().is_empty(),
        "target B must hold no rows after refused duplicate create"
    );

    broker.finish().await;
}

#[tokio::test]
async fn lf01_influxdb_field_string_escaping_through_broker() {
    let target = TestTarget::start_http().await;
    let broker = TestBroker::start("").await;

    broker
        .create_connector(
            "lf01-influx-field",
            "influxdb",
            json!({
                "endpoint": target.address(),
                "bucket": "bkt",
                "org": "org",
                "token": "tok",
                "measurement_template": "m",
                "precision": "ms",
                "batch_size": 1,
                "batch_timeout_ms": 100,
            }),
        )
        .await;
    // Omit sql_query so the rule forwards raw non-JSON payload bytes verbatim
    // (SELECT * strips injected keys and emits `{}` for plain-text payloads).
    let (status, rule_body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/rules",
            json!({
                "name": "lf01-influx-field-rule",
                "topic_filter": "lf01/influx/field",
                "actions": [{"type": "forwardconnector", "connector_id": "lf01-influx-field"}],
            }),
        )
        .await;
    assert_eq!(status, 201, "rule create: {rule_body}");

    broker
        .publish("lf01-field-pub-1", "lf01/influx/field", b"a\\nb", 0)
        .await;
    target.wait_for_count(1, Duration::from_secs(10)).await;

    broker
        .publish("lf01-field-pub-2", "lf01/influx/field", b"a\nb", 0)
        .await;
    target.wait_for_count(2, Duration::from_secs(10)).await;

    let records = target.records();
    let body0 = String::from_utf8_lossy(&records[0].body);
    assert!(
        body0.contains(r#"payload="a\\nb""#),
        "backslash before n must be doubled: {body0}"
    );
    let body1 = String::from_utf8_lossy(&records[1].body);
    assert!(
        body1.contains(r#"payload="a\nb""#),
        "real newline must escape to \\n: {body1}"
    );

    broker.finish().await;
}

#[tokio::test]
async fn lf01_influxdb_measurement_escaping_through_broker() {
    let target = TestTarget::start_http().await;
    let broker = TestBroker::start("").await;

    broker
        .create_connector(
            "lf01-influx-meas",
            "influxdb",
            json!({
                "endpoint": target.address(),
                "bucket": "bkt",
                "org": "org",
                "token": "tok",
                "measurement_template": "{topic}",
                "precision": "ms",
                "batch_size": 1,
                "batch_timeout_ms": 100,
            }),
        )
        .await;
    broker
        .create_forward_rule("lf01-influx-meas-rule", "lf01/#", "lf01-influx-meas")
        .await;

    broker
        .publish("lf01-meas-pub", "lf01/a b,c", b"hi", 0)
        .await;
    target.wait_for_count(1, Duration::from_secs(10)).await;

    let records = target.records();
    let body = String::from_utf8_lossy(&records[0].body);
    assert!(
        body.starts_with(r"lf01/a\ b\,c,"),
        "measurement must escape space and comma: {body}"
    );

    broker.finish().await;
}
