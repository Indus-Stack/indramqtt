//! Conformance tests for basic MQTT behaviours (part 39).
//!
//! Proves that later retained messages overwrite earlier retained messages.
//! Proves that non-retained publishes do not overwrite retained state.
//! Proves that zero-length payloads clear stored retained messages.
//! Proves that subscription QoS caps the delivered retained message QoS.

use super::support::*;

/// Proves that new retained messages overwrite earlier retained messages.
/// Proves that non-retained messages do not overwrite retained messages.
/// Proves that an empty payload with retain true clears the retained message.
/// When the broker fails to update or clear retained messages,
/// `assert_eq!(p1.payload, b"ta39-second-retained")` or `assert!(quiet.is_err())` fails.
#[tokio::test]
async fn ta_039_publish_retain_message() {
    let kernel = spawn_kernel("ta-039-pub-ret", None).await;
    let topic = "ta39/publish/retain";

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta39-ret-client", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // 1. Publish QoS 2 with retain true: first retained message.
    send(
        &mut sock,
        &publish5(topic, 1, 2, true, None, b"ta39-first-retained"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "PUBREC for first publish");
    assert_eq!(&body[..2], &[0x00, 1]);
    send(&mut sock, &ack(0x62, 1)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "PUBCOMP for first publish");

    // 2. Publish QoS 2 with retain true: second retained message overwrites first.
    send(
        &mut sock,
        &publish5(topic, 2, 2, true, None, b"ta39-second-retained"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "PUBREC for second publish");
    assert_eq!(&body[..2], &[0x00, 2]);
    send(&mut sock, &ack(0x62, 2)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "PUBCOMP for second publish");

    // 3. Publish QoS 2 with retain false: non-retained message does not overwrite retained state.
    send(
        &mut sock,
        &publish5(topic, 3, 2, false, None, b"ta39-not-retained"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "PUBREC for non-retained publish");
    assert_eq!(&body[..2], &[0x00, 3]);
    send(&mut sock, &ack(0x62, 3)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "PUBCOMP for non-retained publish");

    // 4. Subscribe to topic with QoS 2.
    send(&mut sock, &subscribe_v5(4, &[(topic, 0x02)], 0)).await;
    let (shead, _) = recv(&mut sock).await;
    assert_eq!(shead, 0x90, "SUBACK for subscription");

    // 5. Receive retained delivery: must be the second retained message.
    let (phead, pbody) = recv(&mut sock).await;
    assert_eq!(phead & 0xF0, 0x30, "PUBLISH delivery header");
    assert!(phead & 0x01 != 0, "delivery must carry retain flag");
    assert_eq!((phead >> 1) & 0x03, 2, "delivery has QoS 2");
    let p1 = parse_publish5(phead, &pbody);
    assert_eq!(p1.payload, b"ta39-second-retained");

    // Complete QoS 2 delivery handshake.
    send(&mut sock, &ack(0x50, p1.packet_id)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x62, "PUBREL from broker");
    send(&mut sock, &ack(0x70, p1.packet_id)).await;

    // 6. Unsubscribe from topic.
    send(&mut sock, &unsubscribe_v5(5, &[topic])).await;
    let (uhead, _) = recv(&mut sock).await;
    assert_eq!(uhead, 0xB0, "UNSUBACK for unsubscribe");

    // 7. Publish QoS 2 with empty payload and retain true: clears retained message.
    send(&mut sock, &publish5(topic, 6, 2, true, None, b"")).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "PUBREC for clearing publish");
    assert_eq!(&body[..2], &[0x00, 6]);
    send(&mut sock, &ack(0x62, 6)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "PUBCOMP for clearing publish");

    // 8. Resubscribe to topic with QoS 2.
    send(&mut sock, &subscribe_v5(7, &[(topic, 0x02)], 0)).await;
    let (shead2, _) = recv(&mut sock).await;
    assert_eq!(shead2, 0x90, "SUBACK for resubscribe");

    // 9. Confirm that no retained message is delivered.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
    assert!(
        quiet.is_err(),
        "cleared retained message must not deliver to subscriber"
    );

    kernel.finish().await;
}

/// Proves that subscription QoS caps the delivered retained message QoS.
/// A retained message published with QoS 2 delivers as QoS 0 under a QoS 0 wildcard subscription.
/// When the broker delivers QoS 2 instead of capping to QoS 0,
/// `assert_eq!((phead >> 1) & 0x03, 0)` is the assertion that fails.
#[tokio::test]
async fn ta_039_wildcard_caps_retained_qos() {
    let kernel = spawn_kernel("ta-039-wc-cap", None).await;
    let topic = "ta39/wc/cap/child";
    let filter = "ta39/wc/cap/+";

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta39-cap-client", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // Publish with QoS 2 and retain true.
    send(
        &mut sock,
        &publish5(topic, 1, 2, true, None, b"ta39-capped-payload"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "PUBREC for QoS 2 publish");
    assert_eq!(&body[..2], &[0x00, 1]);
    send(&mut sock, &ack(0x62, 1)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "PUBCOMP for QoS 2 publish");

    // Subscribe to wildcard filter with requested QoS 0 (and rh=0).
    send(&mut sock, &subscribe_v5(2, &[(filter, 0x00)], 0)).await;
    let (shead, body) = recv(&mut sock).await;
    assert_eq!(shead, 0x90, "SUBACK for subscription");
    assert_eq!(body[2], 0x00, "SUBACK granted QoS is 0");

    // Receive retained delivery.
    let (phead, pbody) = recv(&mut sock).await;
    assert_eq!(phead & 0xF0, 0x30, "PUBLISH delivery header");
    assert!(
        phead & 0x01 != 0,
        "delivered message must carry retain flag"
    );
    assert_eq!(
        (phead >> 1) & 0x03,
        0,
        "retained delivery QoS must be capped at subscription QoS 0"
    );
    let p = parse_publish5(phead, &pbody);
    assert_eq!(p.topic, topic);
    assert_eq!(p.payload, b"ta39-capped-payload");

    kernel.finish().await;
}
