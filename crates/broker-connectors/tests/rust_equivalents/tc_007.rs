use broker_connectors::greptimedb::{
    GreptimeDbConfig, GreptimeDbSink, GreptimeFormat, GreptimePrecision, MockGreptimeDbTransport,
};
use broker_connectors::{ConnectorError, ConnectorManager};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::sync::Arc;
use tokio::time::Duration;

/// Bound every async send in this test so a stalled sink fails fast.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn tc_007_greptimedb_invalid_payload_does_not_block_sink() {
    let config = GreptimeDbConfig {
        endpoint: "http://127.0.0.1:4000/v1".to_string(),
        database: "public".to_string(),
        auth: None,
        format: GreptimeFormat::SqlInsert,
        table_template: "mqtt".to_string(),
        timestamp_precision: GreptimePrecision::Millisecond,
        batch_size: Some(1),
        buffer_capacity: Some(100),
        timeout_ms: Some(5_000),
        collision_seq_column: None,
    };
    let transport = Arc::new(MockGreptimeDbTransport::new());
    let sink = Arc::new(GreptimeDbSink::new(config, transport.clone()).expect("valid sink"));
    let manager = ConnectorManager::new();
    manager.register("greptime-tc007", sink.clone());

    let topic = Topic::new("sensors/tc007").expect("valid topic");

    let invalid_err = tokio::time::timeout(
        SEND_TIMEOUT,
        manager.send(
            "greptime-tc007",
            &topic,
            &Bytes::from_static(br#"{"": 20.5}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("invalid send completes within timeout")
    .expect_err("empty field name must fail at send");
    assert!(
        matches!(invalid_err, ConnectorError::Dispatch(_)),
        "expected Dispatch error, got {invalid_err:?}"
    );
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_count(), 0);

    tokio::time::timeout(
        SEND_TIMEOUT,
        manager.send(
            "greptime-tc007",
            &topic,
            &Bytes::from_static(br#"{"value": 42}"#),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("valid send completes within timeout")
    .expect("valid send succeeds after invalid payload");

    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_count(), 1);
    let sqls = transport.captured_sqls.lock();
    assert_eq!(sqls.len(), 1);
    assert!(sqls[0].contains("42"), "expected value 42 in {}", sqls[0]);
}
