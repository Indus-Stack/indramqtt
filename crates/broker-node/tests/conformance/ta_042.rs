//! Conformance tests for basic MQTT behaviours (part 42).
//!
//! Proves that authorized publishes succeed with the correct QoS-level
//! acknowledgements over real TCP sockets: MQTT 3.1.1 QoS 1 receives PUBACK,
//! MQTT 5 QoS 0 needs no acknowledgement, MQTT 5 QoS 1 receives PUBACK with
//! reason code 0x00, and MQTT 5 QoS 2 receives PUBREC with reason code 0x00.

use super::support::*;

/// Row 10: MQTT 3.1.1 QoS 1 publish that is authorized succeeds with PUBACK.
/// The reference (IncomingPublishServiceTest.test_publish_mqtt3_valid_qos1_authorized)
/// expects the publish to go through; our kernel allows publishes by default
/// when no ACL rules exist and replies with PUBACK.
/// When the broker denies or mis-acknowledges an authorized publish,
/// `assert_eq!(ack, 0x40)` is the assertion that fails.
#[tokio::test]
async fn ta_042_mqtt3_qos1_authorized() {
    let kernel = spawn_kernel("ta-042-m3q1a", None).await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta42-m3q1a", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "CONNECT must be accepted");

    send(
        &mut sock,
        &publish311("ta42/m3/qos1", 1, 1, false, b"authorized-payload"),
    )
    .await;
    let (ack, body) = recv(&mut sock).await;
    assert_eq!(ack, 0x40, "PUBACK header for authorized QoS 1");
    assert_eq!(body, vec![0x00, 0x01], "PUBACK body mirrors packet id 1");

    kernel.finish().await;
}

/// Row 13: MQTT 5 QoS 0 publish that is authorized succeeds with no ack.
/// The reference expects the publish to go through; QoS 0 has no
/// acknowledgement on the wire.
/// When the broker wrongly sends an ack or closes the connection,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_042_mqtt5_qos0_authorized() {
    let kernel = spawn_kernel("ta-042-m5q0a", None).await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta42-m5q0a", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNECT must be accepted");

    send(
        &mut sock,
        &publish5("ta42/m5/qos0", 0, 0, false, None, b"authorized-payload"),
    )
    .await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
    assert!(
        quiet.is_err(),
        "authorized QoS 0 publish must not produce an acknowledgement"
    );

    kernel.finish().await;
}

/// Row 15: MQTT 5 QoS 1 publish that is authorized succeeds with PUBACK 0x00.
/// The reference expects PUBACK with reason code SUCCESS (0x00). MQTT 5 encodes
/// a zero reason code in the short form (no reason byte on the wire).
/// When the broker replies with a non-zero reason code or no PUBACK,
/// `assert_eq!(body, vec![0x02, 0x00, 0x01])` is the assertion that fails.
#[tokio::test]
async fn ta_042_mqtt5_qos1_authorized() {
    let kernel = spawn_kernel("ta-042-m5q1a", None).await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta42-m5q1a", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNECT must be accepted");

    send(
        &mut sock,
        &publish5("ta42/m5/qos1", 1, 1, false, None, b"authorized-payload"),
    )
    .await;
    let (ack, body) = recv(&mut sock).await;
    assert_eq!(ack, 0x40, "PUBACK header for authorized QoS 1");
    assert_eq!(
        body,
        vec![0x00, 0x01],
        "PUBACK body: short form, reason 0, packet id 1"
    );

    kernel.finish().await;
}

/// Row 17: MQTT 5 QoS 2 publish that is authorized succeeds with PUBREC 0x00.
/// The reference expects PUBREC with reason code SUCCESS (0x00). MQTT 5 encodes
/// a zero reason code in the short form (no reason byte on the wire).
/// When the broker replies with a non-zero reason code or no PUBREC,
/// `assert_eq!(body, vec![0x02, 0x00, 0x01])` is the assertion that fails.
#[tokio::test]
async fn ta_042_mqtt5_qos2_authorized() {
    let kernel = spawn_kernel("ta-042-m5q2a", None).await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta42-m5q2a", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNECT must be accepted");

    send(
        &mut sock,
        &publish5("ta42/m5/qos2", 1, 2, false, None, b"authorized-payload"),
    )
    .await;
    let (ack, body) = recv(&mut sock).await;
    assert_eq!(ack, 0x50, "PUBREC header for authorized QoS 2");
    assert_eq!(
        body,
        vec![0x00, 0x01],
        "PUBREC body: short form, reason 0, packet id 1"
    );

    kernel.finish().await;
}
