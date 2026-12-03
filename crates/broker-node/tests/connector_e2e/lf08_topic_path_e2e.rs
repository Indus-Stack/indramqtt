//! End-to-end test for HTTP connector topic path percent-encoding over MQTT.

use std::time::Duration;

use super::e2e_support::{TestBroker, TestTarget};
use serde_json::json;

#[tokio::test]
async fn http_topic_path_percent_encodes_space_over_mqtt() {
    let target = TestTarget::start_http().await;
    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "lf08-http-topic",
            "http",
            json!({
                "url": format!("{}/ingest/${{topic}}", target.address()),
                "batch_size": 1,
            }),
        )
        .await;
    broker
        .create_forward_rule("lf08-http-topic-rule", "lf08/#", "lf08-http-topic")
        .await;

    broker
        .publish("lf08-http-topic-pub", "lf08/a b/c", br#"{"v":1}"#, 0)
        .await;

    target.wait_for_count(1, Duration::from_secs(10)).await;
    let records = target.records();
    assert_eq!(records[0].method, "POST");
    assert!(
        records[0].path.ends_with("/lf08/a%20b/c"),
        "expected encoded topic path ending with /lf08/a%20b/c, got {}",
        records[0].path
    );
    broker.finish().await;
}
