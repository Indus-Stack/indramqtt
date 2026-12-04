//! Conformance tests for TA-036: rule engine lifecycle events.
//!
//! Proves that clean MQTT disconnect fires `$events/client_disconnected` with
//! `reason = "normal"`, and resuming an already disconnected persistent
//! session with `clean_start = false` does not fire a disconnect event.

use super::support::*;

/// Provision a rule on `$events/client_disconnected` that republishes
/// `{clientid, reason}` as JSON to `repub_topic`.
async fn create_disconnect_rule(api_port: u16, name: &str, repub_topic: &str) {
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");
    let res = http
        .post(format!("{base}/api/v5/rules"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "name": name,
            "sql": "SELECT clientid, reason FROM \"$events/client_disconnected\"",
            "enable": true,
            "actions": [
                {
                    "function": "republish",
                    "args": {
                        "topic": repub_topic,
                        "qos": 0,
                        "retain": false,
                        "payload": "{\"clientid\":\"${clientid}\",\"reason\":\"${reason}\"}"
                    }
                }
            ]
        }))
        .send()
        .await
        .expect("create disconnect rule");
    assert_eq!(
        res.status(),
        reqwest::StatusCode::CREATED,
        "POST /api/v5/rules must return 201 Created"
    );
}

/// MQTT DISCONNECT packet (fixed header 0xE0, remaining length 0x00).
const DISCONNECT_PKT: [u8; 2] = [0xE0, 0x00];

/// Send MQTT DISCONNECT and await server-side socket close before dropping.
async fn disconnect_and_wait(mut client: tokio::net::TcpStream) {
    send(&mut client, &DISCONNECT_PKT).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut client)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT"
    );
    drop(client);
}

/// Proves that sending MQTT DISCONNECT closes the session cleanly and fires
/// `$events/client_disconnected` with `reason = "normal"`.
/// When `fire_client_disconnected` in `crates/broker-node/src/main.rs` is
/// missing, `recv(&mut observer)` times out waiting for the republished event.
#[tokio::test]
async fn ta_036_client_disconnected_normal() {
    let kernel = spawn_kernel("ta-036-disc-normal", None).await;
    let repub_topic = "ta36/repub/disconnected/normal";
    create_disconnect_rule(kernel.api_port, "ta36-disc-normal", repub_topic).await;

    let mut observer = dial(kernel.mqtt_port).await;
    send(&mut observer, &connect311("ta36-obs-normal", true, 60)).await;
    let (head, body) = recv(&mut observer).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(&mut observer, &subscribe(1, &[(repub_topic, 0)])).await;
    let (shead, _) = recv(&mut observer).await;
    assert_eq!(shead, 0x90);

    let mut client = dial(kernel.mqtt_port).await;
    send(&mut client, &connect311("ta36-leaver", true, 60)).await;
    let (chead, cbody) = recv(&mut client).await;
    assert_eq!(chead, 0x20);
    assert_eq!(parse_connack311(&cbody), (false, 0));

    disconnect_and_wait(client).await;

    // Trigger publish-path event drain via a probe publish on an unrelated topic.
    send(
        &mut observer,
        &publish311("ta36/probe/drain", 0, 0, false, b"{}"),
    )
    .await;

    let (phead, pbody) = recv(&mut observer).await;
    assert_eq!(phead & 0xF0, 0x30, "expected republished PUBLISH packet");
    let msg = parse_publish(phead, &pbody);
    assert_eq!(msg.topic, repub_topic);
    let event: serde_json::Value =
        serde_json::from_slice(&msg.payload).expect("republished payload is JSON");
    assert_eq!(event["clientid"], "ta36-leaver");
    assert_eq!(event["reason"], "normal");

    kernel.finish().await;
}

/// Proves that resuming an already disconnected persistent session with
/// `clean_start = false` does not fire a `takenover` disconnect event.
/// When `fire_client_disconnected` in `crates/broker-node/src/main.rs` is
/// missing, `recv(&mut observer)` times out waiting for the initial `normal`
/// disconnect event.
#[tokio::test]
async fn ta_036_offline_persistent_resume() {
    let kernel = spawn_kernel("ta-036-offline-resume", None).await;
    let repub_topic = "ta36/repub/disconnected/resume";
    create_disconnect_rule(kernel.api_port, "ta36-offline-resume", repub_topic).await;

    let mut observer = dial(kernel.mqtt_port).await;
    send(&mut observer, &connect311("ta36-obs-resume", true, 60)).await;
    let (head, body) = recv(&mut observer).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(&mut observer, &subscribe(1, &[(repub_topic, 0)])).await;
    let (shead, _) = recv(&mut observer).await;
    assert_eq!(shead, 0x90);

    let mut client1 = dial(kernel.mqtt_port).await;
    send(&mut client1, &connect311("ta36-persist", false, 60)).await;
    let (c1head, c1body) = recv(&mut client1).await;
    assert_eq!(c1head, 0x20);
    assert_eq!(parse_connack311(&c1body), (false, 0));

    disconnect_and_wait(client1).await;

    // Drain the normal disconnect event before reconnecting.
    send(
        &mut observer,
        &publish311("ta36/probe/drain1", 0, 0, false, b"{}"),
    )
    .await;

    let (phead, pbody) = recv(&mut observer).await;
    assert_eq!(phead & 0xF0, 0x30);
    let msg = parse_publish(phead, &pbody);
    assert_eq!(msg.topic, repub_topic);
    let event: serde_json::Value =
        serde_json::from_slice(&msg.payload).expect("republished payload is JSON");
    assert_eq!(event["clientid"], "ta36-persist");
    assert_eq!(event["reason"], "normal");

    // Reconnect with clean_start = false to resume the offline persistent session.
    let mut client2 = dial(kernel.mqtt_port).await;
    send(&mut client2, &connect311("ta36-persist", false, 60)).await;
    let (c2head, c2body) = recv(&mut client2).await;
    assert_eq!(c2head, 0x20);
    assert_eq!(parse_connack311(&c2body), (true, 0));

    // Probe publish to flush any queued events; none should be emitted.
    send(
        &mut observer,
        &publish311("ta36/probe/drain2", 0, 0, false, b"{}"),
    )
    .await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut observer)).await;
    assert!(
        quiet.is_err(),
        "resuming an offline persistent session must not fire a disconnect event"
    );

    kernel.finish().await;
}
