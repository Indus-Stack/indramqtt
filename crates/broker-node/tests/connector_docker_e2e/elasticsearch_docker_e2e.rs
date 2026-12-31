//! CN-09: Elasticsearch connector Docker E2E against `docker.elastic.co/elasticsearch/elasticsearch:8.15.0`.

use std::time::Duration;

use serde_json::{json, Value};

use crate::support::{
    closed_port, create_action, create_connector, create_rule, mqtt_publish_qos1_batch,
    probe_connector, start_broker, target_host, target_port, telemetry_messages, wait_for_tcp,
    wait_until, wait_until_action, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "docker.elastic.co/elasticsearch/elasticsearch:8.15.0";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn09_elasticsearch_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_ES_PORT", 19200);
    let port_map = format!("{port}:9200");
    let _guard = DockerGuard::start(
        "indra-e2e-es",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "discovery.type=single-node",
            "-e",
            "xpack.security.enabled=false",
            "-e",
            "ES_JAVA_OPTS=-Xms512m -Xmx512m",
        ],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let base_url = format!("http://{host}:{port}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client");

    wait_until(
        "elasticsearch cluster health",
        Duration::from_secs(120),
        || async {
            http.get(format!(
                "{base_url}/_cluster/health?wait_for_status=yellow&timeout=5s"
            ))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        },
    )
    .await;

    let _ = http
        .delete(format!("{base_url}/cn09_telemetry"))
        .send()
        .await;

    let server = format!("{host}:{port}");
    let (mut broker, api) = start_broker("cn09-es-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "elasticsearch", "server": server }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let bad_port = closed_port().await;
    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "elasticsearch", "server": format!("127.0.0.1:{bad_port}") }),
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
            "name": "cn09-es-conn",
            "type": "elasticsearch",
            "server": server,
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn09-es-act",
            "type": "elasticsearch",
            "connector": "cn09-es-conn",
            "action": "create",
            "index": "cn09_telemetry",
            "id": "${seq}",
            "doc": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn09-es-rule",
        r#"SELECT clientid, payload.seq AS seq, payload.temp AS temp, payload.note AS note FROM "e2e/cn09/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn09");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn09-pub", &messages).await;

    wait_until_action(
        "20 elasticsearch docs",
        DELIVERY_TIMEOUT,
        &api,
        broker.api_port(),
        &action_id,
        || async {
            let _ = http
                .post(format!("{base_url}/cn09_telemetry/_refresh"))
                .send()
                .await;
            let Ok(resp) = http
                .get(format!("{base_url}/cn09_telemetry/_count"))
                .send()
                .await
            else {
                return (false, "count_request_error".to_string());
            };
            let Ok(val) = resp.json::<Value>().await else {
                return (false, "count_json_error".to_string());
            };
            let count = val["count"].as_u64();
            (
                count.is_some_and(|c| c >= MESSAGE_COUNT as u64),
                format!("docs={count:?}"),
            )
        },
    )
    .await;

    let search: Value = http
        .get(format!("{base_url}/cn09_telemetry/_search?size=50"))
        .send()
        .await
        .expect("es search")
        .json()
        .await
        .expect("parse es search");
    let hits = search["hits"]["hits"].as_array().expect("hits array");
    assert_eq!(hits.len(), MESSAGE_COUNT, "expected 20 ES documents");
    assert!(
        hits.iter().any(|h| {
            let src = &h["_source"];
            src["clientid"].as_str() == Some("cn09-pub")
                && src["temp"]
                    .as_f64()
                    .is_some_and(|t| (t - 20.5).abs() < f64::EPSILON)
                && src["note"].as_str().is_some_and(|n| n.contains("O'Reilly"))
        }),
        "expected clientid, temp=20.5, and apostrophe note in ES documents"
    );

    broker.stop();
}
