//! CN-11: MQTT Bridge connector Docker E2E against `eclipse-mosquitto:2`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde_json::json;

use crate::support::{
    closed_port, create_action, create_connector, create_rule, mqtt_publish_qos1_batch,
    probe_connector, start_broker, target_host, target_port, telemetry_messages, wait_for_tcp,
    wait_until_action, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "eclipse-mosquitto:2";

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn11_mqtt_bridge_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_MOSQUITTO_PORT", 11883);
    let port_map = format!("{port}:1883");
    let _guard = DockerGuard::start_with_cmd(
        "indra-e2e-mosquitto",
        IMAGE,
        &["-p", &port_map],
        &["mosquitto", "-c", "/mosquitto-no-auth.conf"],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let mut opts = MqttOptions::new("cn11-subscriber", &host, port);
    opts.set_keep_alive(Duration::from_secs(30));
    let (sub_client, mut eventloop) = AsyncClient::new(opts, 64);
    sub_client
        .subscribe("forward/#", QoS::AtLeastOnce)
        .await
        .expect("subscribe downstream");

    let received: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let rx_copy = Arc::clone(&received);
    let (suback_tx, suback_rx) = tokio::sync::oneshot::channel();
    let sub_task = tokio::spawn(async move {
        let mut suback_tx = Some(suback_tx);
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::SubAck(_))) => {
                    if let Some(tx) = suback_tx.take() {
                        let _ = tx.send(());
                    }
                }
                Ok(Event::Incoming(Packet::Publish(p))) => {
                    let text = String::from_utf8_lossy(&p.payload).into_owned();
                    rx_copy.lock().expect("lock").push(text);
                }
                Ok(_) => {}
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    });
    tokio::time::timeout(READY_TIMEOUT, suback_rx)
        .await
        .expect("timed out waiting for downstream SUBACK")
        .expect("SUBACK channel closed");

    let server = format!("{host}:{port}");
    let (mut broker, api) = start_broker("cn11-mqtt-bridge-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "mqtt_bridge", "server": server }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let bad_port = closed_port().await;
    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({ "type": "mqtt_bridge", "server": format!("127.0.0.1:{bad_port}") }),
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
            "name": "cn11-mqtt-conn",
            "type": "mqtt_bridge",
            "server": server,
            "proto_ver": "v4",
            "clean_start": true,
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn11-mqtt-act",
            "type": "mqtt_bridge",
            "connector": "cn11-mqtt-conn",
            "topic": "forward/${topic}",
            "qos": 1,
            "retain": false,
            "payload": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn11-mqtt-rule",
        r#"SELECT clientid, topic, payload.temp AS temp, payload.note AS note FROM "e2e/cn11/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn11");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn11-pub", &messages).await;

    wait_until_action(
        "20 bridged mqtt messages",
        DELIVERY_TIMEOUT,
        &api,
        broker.api_port(),
        &action_id,
        || async {
            let count = received.lock().expect("lock").len();
            (count >= MESSAGE_COUNT, format!("received={count}"))
        },
    )
    .await;

    let items = received.lock().expect("lock").clone();
    assert_eq!(items.len(), MESSAGE_COUNT, "expected 20 bridged messages");
    assert!(
        items
            .iter()
            .any(|m| m.contains("cn11-pub") && m.contains("20.5") && m.contains("O'Reilly")),
        "expected clientid, temp=20.5, and apostrophe note in bridged payloads"
    );

    sub_task.abort();
    broker.stop();
}
