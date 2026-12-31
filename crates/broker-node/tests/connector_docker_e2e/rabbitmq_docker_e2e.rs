//! CN-10: RabbitMQ connector Docker E2E against `rabbitmq:4-management-alpine`.

use lapin::options::{BasicGetOptions, QueueDeclareOptions};
use lapin::types::FieldTable;
use lapin::{Connection, ConnectionProperties};
use serde_json::json;

use crate::support::{
    action_diagnostics, create_action, create_connector, create_rule, mqtt_publish_qos1_batch,
    probe_connector, start_broker, target_host, target_port, telemetry_messages, wait_for_tcp,
    DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "rabbitmq:4-management-alpine";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn10_rabbitmq_docker_e2e() {
    let host = target_host();
    let amqp_port = target_port("E2E_RABBITMQ_PORT", 15672);
    let mgmt_port = target_port("E2E_RABBITMQ_MGMT_PORT", 25672);
    let amqp_map = format!("{amqp_port}:5672");
    let mgmt_map = format!("{mgmt_port}:15672");
    let _guard = DockerGuard::start(
        "indra-e2e-rabbitmq",
        IMAGE,
        &[
            "-p",
            &amqp_map,
            "-p",
            &mgmt_map,
            "-e",
            "RABBITMQ_DEFAULT_USER=indra",
            "-e",
            "RABBITMQ_DEFAULT_PASS=indrapass",
        ],
    );
    wait_for_tcp(&host, amqp_port, READY_TIMEOUT).await;

    let uri = format!("amqp://indra:indrapass@{host}:{amqp_port}/%2f");
    let deadline = tokio::time::Instant::now() + READY_TIMEOUT;
    let conn = loop {
        if let Ok(c) = Connection::connect(&uri, ConnectionProperties::default()).await {
            break c;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for rabbitmq amqp ready"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let channel = conn.create_channel().await.expect("create channel");
    channel
        .queue_declare(
            "telemetry".into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("declare queue");

    let server = format!("{host}:{amqp_port}");
    let (mut broker, api) = start_broker("cn10-rabbitmq-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "rabbitmq",
            "server": server,
            "username": "indra",
            "password": "indrapass",
            "virtual_host": "/",
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "rabbitmq",
            "server": server,
            "username": "indra",
            "password": "wrong-password",
            "virtual_host": "/",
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
            "name": "cn10-rabbitmq-conn",
            "type": "rabbitmq",
            "server": server,
            "username": "indra",
            "password": "indrapass",
            "virtual_host": "/",
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn10-rabbitmq-act",
            "type": "rabbitmq",
            "connector": "cn10-rabbitmq-conn",
            "routing_key": "telemetry",
            "exchange": "",
            "delivery_mode": "persistent",
            "payload_template": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn10-rabbitmq-rule",
        r#"SELECT clientid, payload.temp AS temp, payload.note AS note FROM "e2e/cn10/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn10");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn10-pub", &messages).await;

    let mut received = Vec::new();
    let deadline = tokio::time::Instant::now() + DELIVERY_TIMEOUT;
    while received.len() < MESSAGE_COUNT && tokio::time::Instant::now() < deadline {
        if let Ok(Some(msg)) = channel
            .basic_get("telemetry".into(), BasicGetOptions { no_ack: true })
            .await
        {
            received.push(String::from_utf8_lossy(&msg.data).into_owned());
        } else {
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        }
    }
    if received.len() != MESSAGE_COUNT {
        let diag = action_diagnostics(&api, broker.api_port(), &action_id).await;
        panic!(
            "expected {MESSAGE_COUNT} RabbitMQ messages, got {}; {diag}",
            received.len()
        );
    }
    assert!(
        received
            .iter()
            .any(|m| m.contains("cn10-pub") && m.contains("20.5") && m.contains("O'Reilly")),
        "expected clientid, temp=20.5, and apostrophe note in RabbitMQ payloads, received={received:?}"
    );

    broker.stop();
}
