//! CN-02: Apache Kafka connector Docker E2E against `apache/kafka:3.9.0`.

use std::time::Duration;

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{ClientConfig, Message};
use serde_json::json;

use crate::support::{
    action_diagnostics, closed_port, create_action, create_connector, create_rule,
    mqtt_publish_qos1_batch, probe_connector, start_broker, target_host, target_port,
    telemetry_messages, wait_for_tcp, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "apache/kafka:3.9.0";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn02_kafka_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_KAFKA_PORT", 19092);
    let port_map = format!("{port}:9092");
    let adv = format!("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{host}:{port}");
    let _guard = DockerGuard::start(
        "indra-e2e-kafka",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "KAFKA_NODE_ID=1",
            "-e",
            "KAFKA_PROCESS_ROLES=broker,controller",
            "-e",
            "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
            "-e",
            &adv,
            "-e",
            "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            "-e",
            "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
            "-e",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
        ],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let bootstrap = format!("{host}:{port}");
    let topic = "indra-e2e-cn02";
    let (mut broker, api) = start_broker("cn02-kafka-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "kafka", "bootstrap_hosts": bootstrap }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let bad_port = closed_port().await;
    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "kafka", "bootstrap_hosts": format!("127.0.0.1:{bad_port}") }),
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
            "name": "cn02-kafka-conn",
            "type": "kafka",
            "bootstrap_hosts": bootstrap,
            "allow_auto_topic_creation": true,
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn02-kafka-act",
            "type": "kafka",
            "connector": "cn02-kafka-conn",
            "topic": topic,
            "message": {
                "key": "${clientid}",
                "value": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
            },
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn02-kafka-rule",
        r#"SELECT clientid, payload.temp AS temp, payload.note AS note FROM "e2e/cn02/#""#,
        &action_id,
    )
    .await;

    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", "cn02-verifier")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("create kafka consumer");
    consumer.subscribe(&[topic]).expect("subscribe kafka topic");

    let messages = telemetry_messages("e2e/cn02");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn02-pub", &messages).await;

    let deadline = tokio::time::Instant::now() + DELIVERY_TIMEOUT;
    let mut received = Vec::new();
    while received.len() < MESSAGE_COUNT && tokio::time::Instant::now() < deadline {
        if let Some(Ok(msg)) = consumer.poll(Duration::from_millis(250)) {
            let key = msg
                .key()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            let val = msg
                .payload()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            received.push((key, val));
        }
    }
    if received.len() != MESSAGE_COUNT {
        let diag = action_diagnostics(&api, broker.api_port(), &action_id).await;
        panic!(
            "expected {MESSAGE_COUNT} kafka records, got {}; {diag}",
            received.len()
        );
    }
    assert!(
        received
            .iter()
            .any(|(k, v)| k == "cn02-pub" && v.contains("20.5") && v.contains("O'Reilly")),
        "expected key=cn02-pub and templated value in Kafka records, received={received:?}"
    );

    broker.stop();
}
