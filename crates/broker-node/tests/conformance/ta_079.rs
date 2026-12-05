//! Conformance tests for QoS 1/QoS 2 packet-id isolation, clean-session inflight
//! cleanup, PUBACK handling, and expired-session delivery suppression.

use super::support::*;

/// Inbound QoS 2 and QoS 1 publishes sharing the same packet identifier on one
/// connection do not interfere with each other, while a duplicate QoS 2 publish
/// with that packet identifier is deduplicated.
/// When QoS 1 and QoS 2 packet identifiers collide or the duplicate QoS 2 publish
/// is delivered twice,
/// `assert_eq!(got_q1.payload, b"qos1-msg", "QoS 1 publish with same packet id is delivered")`
/// or
/// `assert!(quiet.is_err(), "duplicate QoS 2 publish is not delivered twice")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_079_qos2_and_qos1_same_packet_id_do_not_interfere() {
    let kernel = spawn_kernel("ta79-qos-iso", None).await;
    let topic = "ta79/qos/isolation";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta79-iso-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta79-iso-pub", true, 60).await);

    // Send QoS 2 PUBLISH with packet id 100 and wait for PUBREC (leaving it in-flight).
    send(
        &mut pub_sock,
        &publish311(topic, 100, 2, false, b"qos2-msg"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50, "QoS 2 publish receives PUBREC");
    assert_eq!(body, vec![0x00, 100]);

    // Send QoS 1 PUBLISH with the same packet id 100 while QoS 2 packet id 100 is still in-flight.
    send(
        &mut pub_sock,
        &publish311(topic, 100, 1, false, b"qos1-msg"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(
        head, 0x40,
        "QoS 1 publish with same packet id receives PUBACK"
    );
    assert_eq!(body, vec![0x00, 100]);

    // Subscriber must receive the QoS 1 publish.
    let (head, body) = recv(&mut sub).await;
    let got_q1 = parse_publish(head, &body);
    assert_eq!(got_q1.qos, 1);
    assert_eq!(
        got_q1.payload, b"qos1-msg",
        "QoS 1 publish with same packet id is delivered"
    );
    send(&mut sub, &ack(0x40, got_q1.packet_id)).await;

    // Resend duplicate QoS 2 PUBLISH (DUP=1) with packet id 100; must be deduplicated.
    let mut dup_q2 = publish311(topic, 100, 2, false, b"qos2-msg");
    dup_q2[0] |= 0x08;
    send(&mut pub_sock, &dup_q2).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50, "duplicate QoS 2 publish receives PUBREC");
    assert_eq!(body, vec![0x00, 100]);

    // Complete the QoS 2 publish with PUBREL -> PUBCOMP.
    send(&mut pub_sock, &ack(0x62, 100)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70, "PUBREL receives PUBCOMP");
    assert_eq!(body, vec![0x00, 100]);

    // Subscriber receives exactly one QoS 2 delivery.
    let (head, body) = recv(&mut sub).await;
    let got_q2 = parse_publish(head, &body);
    assert_eq!(got_q2.qos, 2);
    assert_eq!(got_q2.payload, b"qos2-msg");
    send(&mut sub, &ack(0x50, got_q2.packet_id)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x62, "subscriber receives PUBREL");
    send(&mut sub, &ack(0x70, u16::from_be_bytes([body[0], body[1]]))).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "duplicate QoS 2 publish is not delivered twice"
    );

    kernel.finish().await;
}

/// Receiving an inbound PUBACK from a subscriber produces no outbound packet.
/// When the broker emits an unexpected packet in response to PUBACK,
/// `assert_eq!(head, 0xD0, "inbound PUBACK produces no outbound packet before PINGRESP")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_079_puback_received_produces_no_outbound() {
    let kernel = spawn_kernel("ta79-puback-rx", None).await;
    let topic = "ta79/puback/rx";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta79-puback-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta79-puback-pub", true, 60).await);
    send(&mut pub_sock, &publish311(topic, 9, 1, false, b"ack-me")).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub).await;
    let got = parse_publish(head, &body);
    assert_eq!(got.qos, 1);
    send(&mut sub, &ack(0x40, got.packet_id)).await;

    // Verify no outbound packet is emitted in response to PUBACK.
    send(&mut sub, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(
        head, 0xD0,
        "inbound PUBACK produces no outbound packet before PINGRESP"
    );
    assert!(body.is_empty());

    kernel.finish().await;
}

/// Publishing to a topic after a subscriber session has expired does not queue
/// or deliver the message when that client later reconnects.
/// When an expired session still receives messages published after expiry,
/// `assert!(quiet.is_err(), "expired session receives no message published after expiry")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_079_expired_session_does_not_receive_published_message() {
    let kernel = spawn_kernel("ta79-sess-exp", None).await;
    let client_id = "ta79-expired-sub";
    let topic = "ta79/expired/sub";
    let props = [17, 0, 0, 0, 1];

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_with_props(client_id, false, 60, &props)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    send(&mut sub, &[0xE0, 0x00]).await;
    drop(sub);

    // Wait past the 1-second session expiry interval.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta79-expired-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 10, 1, false, None, b"after-expiry"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props(client_id, false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sub2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(
        !present,
        "reconnecting after session expiry finds no existing session"
    );

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "expired session receives no message published after expiry"
    );

    kernel.finish().await;
}
