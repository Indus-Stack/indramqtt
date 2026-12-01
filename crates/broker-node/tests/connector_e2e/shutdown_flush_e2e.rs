//! End-to-end tests for shutdown flush and unsent row reporting.
//!
//! An orderly stop flushes live connectors concurrently under a timeout.
//! Connectors restore unsent rows to their queues.
//! The broker logs the count of rows that were not sent.

use std::time::{Duration, Instant};

use super::e2e_support::{TestBroker, TestTarget};
use serde_json::json;

// Reason: 7 seconds is the stop budget specified by task CB-02.
// Source: 5 second shutdown timeout plus 2 seconds grace.
const SHUTDOWN_BUDGET: Duration = Duration::from_secs(7);

// Reason: 10 seconds is the polling timeout budget for metrics.
// Source: loopback delivery is fast.
const METRIC_TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn shutdown_flush_logs_unsent_rows_within_timeout() {
    let target = TestTarget::start_http().await;
    target.set_fault("down");

    let broker = TestBroker::start("").await;
    let connector_id = "cb02-http-stop";
    broker
        .create_connector(
            connector_id,
            "webhook",
            json!({
                "url": format!("{}/hook", target.address()),
                "batch_size": 100,
                "linger_ms": 60000,
                "max_retries": 3,
            }),
        )
        .await;

    let rule_id = broker
        .create_forward_rule("cb02-stop-rule", "cb02/stop/test", connector_id)
        .await;

    let mut client = broker.connect("cb02-publisher").await;
    for i in 0..50 {
        client
            .publish("cb02/stop/test", format!(r#"{{"i":{i}}}"#).as_bytes(), 1)
            .await;
    }
    client.disconnect().await;

    broker
        .wait_for_action_success(&rule_id, 50, METRIC_TIMEOUT)
        .await;

    let start = Instant::now();
    let mut broker = broker;
    broker.stop_orderly().await;
    let stop_duration = start.elapsed();

    assert!(
        stop_duration < SHUTDOWN_BUDGET,
        "orderly stop took {stop_duration:?}, expected under {SHUTDOWN_BUDGET:?}"
    );

    let log = broker.log_text();
    assert!(
        log.contains("rows not sent at stop"),
        "log text must contain 'rows not sent at stop': {log}"
    );
    assert!(
        log.contains(&format!("connector={connector_id}")),
        "log text must contain connector id {connector_id}: {log}"
    );
    assert!(
        log.contains("rows=50"),
        "log text must contain 'rows=50': {log}"
    );
    assert!(
        target.records().is_empty(),
        "target must receive no records"
    );

    broker.finish().await;
}
