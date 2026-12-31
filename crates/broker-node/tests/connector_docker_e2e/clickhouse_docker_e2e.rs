//! CN-07: ClickHouse connector Docker E2E against `clickhouse/clickhouse-server:24.8-alpine`.

use std::time::Duration;

use serde_json::{json, Value};

use crate::support::{
    create_action, create_connector, create_rule, mqtt_publish_qos1_batch, probe_connector,
    start_broker, target_host, target_port, telemetry_messages, wait_for_tcp, wait_until,
    wait_until_action, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "clickhouse/clickhouse-server:24.8-alpine";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn07_clickhouse_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_CLICKHOUSE_PORT", 18123);
    let port_map = format!("{port}:8123");
    let _guard = DockerGuard::start(
        "indra-e2e-clickhouse",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "CLICKHOUSE_DB=telemetry",
            "-e",
            "CLICKHOUSE_USER=default",
            "-e",
            "CLICKHOUSE_PASSWORD=indrapass",
        ],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let base_url = format!("http://{host}:{port}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client");

    wait_until("clickhouse ping", READY_TIMEOUT, || async {
        http.get(format!("{base_url}/ping"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    })
    .await;

    let exec_sql = |sql: &'static str| {
        let http = http.clone();
        let base_url = base_url.clone();
        async move {
            let resp = http
                .post(format!("{base_url}/"))
                .basic_auth("default", Some("indrapass"))
                .query(&[("database", "telemetry")])
                .body(sql)
                .send()
                .await
                .expect("clickhouse sql request");
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            assert!(
                status.is_success(),
                "clickhouse sql failed ({status}): {text}"
            );
            text
        }
    };

    exec_sql("DROP TABLE IF EXISTS telemetry").await;
    exec_sql(
        "CREATE TABLE telemetry (clientid String, temp Float64, note String) \
         ENGINE = MergeTree() ORDER BY clientid",
    )
    .await;

    let (mut broker, api) = start_broker("cn07-clickhouse-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "clickhouse",
            "url": base_url,
            "database": "telemetry",
            "username": "default",
            "password": "indrapass",
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "clickhouse",
            "url": base_url,
            "database": "telemetry",
            "username": "default",
            "password": "wrong-password",
        }),
    )
    .await;
    assert!(
        (400..600).contains(&st_bad),
        "expected error status for wrong password, got {st_bad}"
    );

    create_connector(
        &api,
        broker.api_port(),
        json!({
            "name": "cn07-clickhouse-conn",
            "type": "clickhouse",
            "url": base_url,
            "database": "telemetry",
            "table": "telemetry",
            "username": "default",
            "password": "indrapass",
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn07-clickhouse-act",
            "type": "clickhouse",
            "connector": "cn07-clickhouse-conn",
            "table": "telemetry",
            "sql": "INSERT INTO telemetry (clientid, temp, note) VALUES (${clientid}, ${temp}, ${note})",
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn07-clickhouse-rule",
        r#"SELECT clientid, payload.temp AS temp, payload.note AS note FROM "e2e/cn07/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn07");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn07-pub", &messages).await;

    wait_until_action(
        "20 clickhouse rows",
        DELIVERY_TIMEOUT,
        &api,
        broker.api_port(),
        &action_id,
        || async {
            let Ok(resp) = http
                .post(format!("{base_url}/"))
                .basic_auth("default", Some("indrapass"))
                .query(&[("database", "telemetry")])
                .body("SELECT count() FROM telemetry FORMAT TabSeparated")
                .send()
                .await
            else {
                return (false, "query_error".to_string());
            };
            let text = resp.text().await.unwrap_or_default();
            let count = text.trim().parse::<usize>().ok();
            (
                count.is_some_and(|c| c >= MESSAGE_COUNT),
                format!("rows={}", text.trim()),
            )
        },
    )
    .await;

    let raw = exec_sql("SELECT clientid, temp, note FROM telemetry FORMAT JSON").await;
    let parsed: Value = serde_json::from_str(&raw).expect("parse clickhouse JSON");
    let rows = parsed["data"].as_array().expect("clickhouse data array");
    assert_eq!(rows.len(), MESSAGE_COUNT, "expected 20 ClickHouse rows");
    assert!(
        rows.iter().any(|r| {
            r["clientid"].as_str() == Some("cn07-pub")
                && r["temp"]
                    .as_f64()
                    .is_some_and(|t| (t - 20.5).abs() < f64::EPSILON)
                && r["note"].as_str().is_some_and(|n| n.contains("O'Reilly"))
        }),
        "expected temp == 20.5 (non-zero float), clientid, and apostrophe note"
    );

    broker.stop();
}
