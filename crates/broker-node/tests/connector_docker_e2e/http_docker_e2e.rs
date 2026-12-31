//! CN-01: HTTP connector Docker E2E against `wiremock/wiremock:3.9.1`.

use std::time::Duration;

use serde_json::json;

use crate::support::{
    closed_port, create_action, create_connector, create_rule, mqtt_publish_qos1_batch,
    probe_connector, start_broker, target_host, target_port, telemetry_messages, wait_for_tcp,
    wait_until, wait_until_action, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "wiremock/wiremock:3.9.1";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn01_http_wiremock_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_HTTP_PORT", 18080);
    let port_map = format!("{port}:8080");
    let _guard = DockerGuard::start("indra-e2e-http", IMAGE, &["-p", &port_map]);
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let base_url = format!("http://{host}:{port}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client");

    // Register catch-all stub and reset request journal.
    wait_until("wiremock health", READY_TIMEOUT, || async {
        http.get(format!("{base_url}/__admin/health"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    })
    .await;
    let _ = http
        .delete(format!("{base_url}/__admin/requests"))
        .send()
        .await;
    let stub = http
        .post(format!("{base_url}/__admin/mappings"))
        .json(&json!({
            "request": { "method": "ANY", "urlPathPattern": "/.*" },
            "response": { "status": 200, "body": "ok" }
        }))
        .send()
        .await
        .expect("register wiremock stub");
    assert!(stub.status().is_success(), "wiremock stub failed");

    let (mut broker, api) = start_broker("cn01-http-e2e").await;

    // Probe succeeds against WireMock and fails against a closed port.
    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "http", "url": base_url }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let bad_port = closed_port().await;
    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "http", "url": format!("http://127.0.0.1:{bad_port}") }),
    )
    .await;
    assert!(
        (400..600).contains(&st_bad),
        "expected error status for closed port, got {st_bad}"
    );

    create_connector(
        &api,
        broker.api_port(),
        json!({
            "name": "cn01-http-conn",
            "type": "http",
            "url": base_url,
            "headers": { "content-type": "application/json" },
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn01-http-act",
            "type": "http",
            "connector": "cn01-http-conn",
            "method": "post",
            "path": "/ingest",
            "body": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn01-http-rule",
        r#"SELECT clientid, payload.temp AS temp, payload.note AS note FROM "e2e/cn01/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn01");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn01-pub", &messages).await;

    // Verify all 20 requests recorded by WireMock with expected fields.
    wait_until_action(
        "20 wiremock requests",
        DELIVERY_TIMEOUT,
        &api,
        broker.api_port(),
        &action_id,
        || async {
            let Ok(resp) = http
                .get(format!("{base_url}/__admin/requests"))
                .send()
                .await
            else {
                return (false, "journal_request_error".to_string());
            };
            let Ok(val) = resp.json::<serde_json::Value>().await else {
                return (false, "journal_json_error".to_string());
            };
            let count = val["requests"].as_array().map(|arr| arr.len());
            (
                count.is_some_and(|c| c >= MESSAGE_COUNT),
                format!("requests={count:?}"),
            )
        },
    )
    .await;

    let journal: serde_json::Value = http
        .get(format!("{base_url}/__admin/requests"))
        .send()
        .await
        .expect("fetch journal")
        .json()
        .await
        .expect("parse journal");
    let requests = journal["requests"].as_array().expect("requests array");
    assert_eq!(requests.len(), MESSAGE_COUNT, "expected 20 HTTP requests");
    let has_expected = requests.iter().any(|r| {
        let body = r["request"]["body"].as_str().unwrap_or("");
        body.contains("cn01-pub") && body.contains("20.5") && body.contains("O'Reilly")
    });
    assert!(
        has_expected,
        "expected clientid, numeric temp, and apostrophe note in WireMock bodies"
    );

    broker.stop();
}
