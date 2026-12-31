//! CN-08: InfluxDB connector Docker E2E against `influxdb:2.7-alpine`.

use std::time::Duration;

use serde_json::json;

use crate::support::{
    create_action, create_connector, create_rule, mqtt_publish_qos1_batch, probe_connector,
    start_broker, target_host, target_port, telemetry_messages, wait_for_tcp, wait_until,
    wait_until_action, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "influxdb:2.7-alpine";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn08_influxdb_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_INFLUXDB_PORT", 18086);
    let port_map = format!("{port}:8086");
    let _guard = DockerGuard::start(
        "indra-e2e-influxdb",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "DOCKER_INFLUXDB_INIT_MODE=setup",
            "-e",
            "DOCKER_INFLUXDB_INIT_USERNAME=admin",
            "-e",
            "DOCKER_INFLUXDB_INIT_PASSWORD=indrapass",
            "-e",
            "DOCKER_INFLUXDB_INIT_ORG=indraorg",
            "-e",
            "DOCKER_INFLUXDB_INIT_BUCKET=telemetry",
            "-e",
            "DOCKER_INFLUXDB_INIT_ADMIN_TOKEN=indratoken",
        ],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let base_url = format!("http://{host}:{port}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client");

    wait_until("influxdb health", READY_TIMEOUT, || async {
        http.get(format!("{base_url}/health"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    })
    .await;

    let server = format!("{host}:{port}");
    let (mut broker, api) = start_broker("cn08-influxdb-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "influxdb",
            "server": server,
            "org": "indraorg",
            "bucket": "telemetry",
            "token": "indratoken",
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "influxdb",
            "server": server,
            "org": "indraorg",
            "bucket": "telemetry",
            "token": "invalid-token",
        }),
    )
    .await;
    assert!(
        (400..600).contains(&st_bad),
        "expected error status for invalid token, got {st_bad}"
    );

    create_connector(
        &api,
        broker.api_port(),
        json!({
            "name": "cn08-influxdb-conn",
            "type": "influxdb",
            "server": server,
            "org": "indraorg",
            "bucket": "telemetry",
            "token": "indratoken",
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn08-influxdb-act",
            "type": "influxdb",
            "connector": "cn08-influxdb-conn",
            "measurement": "cn08_telemetry",
            "write_syntax": r#"cn08_telemetry,clientid=${clientid},seq=${seq} temp=${temp},note="${note}""#,
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn08-influxdb-rule",
        r#"SELECT clientid, payload.seq AS seq, payload.temp AS temp, payload.note AS note FROM "e2e/cn08/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn08");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn08-pub", &messages).await;

    let flux = r#"from(bucket: "telemetry") |> range(start: -1h) |> filter(fn: (r) => r._measurement == "cn08_telemetry" and r._field == "temp") |> group(columns: ["_measurement"]) |> count()"#;
    wait_until_action(
        "20 influxdb points",
        DELIVERY_TIMEOUT,
        &api,
        broker.api_port(),
        &action_id,
        || async {
            let Ok(resp) = http
                .post(format!("{base_url}/api/v2/query"))
                .header("Authorization", "Token indratoken")
                .header("Content-Type", "application/vnd.flux")
                .header("Accept", "application/csv")
                .query(&[("org", "indraorg")])
                .body(flux)
                .send()
                .await
            else {
                return (false, "query_error".to_string());
            };
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let done = text.lines().any(|line| {
                line.contains("cn08_telemetry")
                    && line
                        .split(',')
                        .any(|col| col.trim() == MESSAGE_COUNT.to_string())
            });
            let preview = text.lines().take(5).collect::<Vec<_>>().join(" | ");
            (done, format!("http={status} csv={preview}"))
        },
    )
    .await;

    broker.stop();
}
