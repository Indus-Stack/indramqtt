//! Conformance tests for core MQTT protocol behaviour (part 17).
//!
//! Proves that the kernel listener enforces subscription options,
//! QoS downgrade rules, and unsubscription reason codes over real TCP sockets.

use super::support::*;

/// Extracts the reason codes from an MQTT 5 SUBACK packet body.
fn suback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    &body[2 + used + prop_len..]
}

/// Extracts the reason codes from an MQTT 5 UNSUBACK packet body.
fn unsuback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    &body[2 + used + prop_len..]
}

/// Re-subscribing to an existing topic filter updates the subscription QoS.
/// Subsequent publish at a higher QoS delivers with the downgraded granted QoS.
/// Subscribing to multiple topic filters returns a SUBACK with granted QoS for each filter.
/// When the broker fails to downgrade delivery QoS to match the updated subscription,
/// `assert_eq!(deliv_qos, 1, "published QoS 2 message is delivered with downgraded QoS 1 matching updated subscription")` is the assertion that fails.
#[tokio::test]
async fn ta_017_subscribe_actions() {
    let kernel = spawn_kernel("ta-017-sub-actions", None).await;
    let topic = "ta17/actions/topic";
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta17-sub-act-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Initial subscribe with QoS 2 and subscription identifier 2333.
    send(&mut sock, &subscribe_v5(1, &[(topic, 2)], 2333)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "initial SUBSCRIBE receives SUBACK");
    assert_eq!(suback_reasons(&body), &[2], "granted QoS is 2");

    // Re-subscribe to the same topic with QoS 1 and subscription identifier 2333.
    send(&mut sock, &subscribe_v5(2, &[(topic, 1)], 2333)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "re-SUBSCRIBE receives SUBACK");
    assert_eq!(
        suback_reasons(&body),
        &[1],
        "granted QoS is updated to QoS 1"
    );

    // Publish message with QoS 2.
    let payload = b"sub-actions-payload";
    send(&mut sock, &publish5(topic, 10, 2, false, None, payload)).await;

    // Receive both the PUBREC acknowledgement and the delivered PUBLISH packet.
    let mut delivered = None;
    let mut got_pubrec = false;
    while !got_pubrec || delivered.is_none() {
        let (head, body) = recv(&mut sock).await;
        if head & 0xF0 == 0x30 {
            let qos = (head >> 1) & 0x03;
            let msg = parse_publish5(head, &body);
            if qos == 1 {
                send(&mut sock, &ack(0x40, msg.packet_id)).await;
            }
            delivered = Some((qos, msg));
        } else if head == 0x50 {
            got_pubrec = true;
            let pid = u16::from_be_bytes([body[0], body[1]]);
            send(&mut sock, &ack(0x62, pid)).await;
        } else if head == 0x70 {
            // PUBCOMP for the outgoing publish.
        }
    }

    let (deliv_qos, msg) = delivered.expect("delivered message");
    assert_eq!(
        deliv_qos, 1,
        "published QoS 2 message is delivered with downgraded QoS 1 matching updated subscription"
    );
    assert_eq!(msg.topic, topic);
    assert_eq!(msg.payload, payload);
    assert_eq!(msg.sub_id, 2333);

    // Batch subscribe to two topic filters with QoS 2.
    let topic2 = "ta17/actions/topic2";
    send(&mut sock, &subscribe_v5(3, &[(topic, 2), (topic2, 2)], 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "multi-topic subscribe receives SUBACK");
    assert_eq!(
        suback_reasons(&body),
        &[2, 2],
        "multi-topic subscribe returns SUBACK with granted QoS 2 for both filters"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Two clients subscribe to a topic filter with No Local set to 1.
/// A message published by the first client reaches only the second client.
/// When the broker delivers a message to its publisher despite No Local being set,
/// `assert!(quiet.is_err(), "publisher does not receive own message when no-local is set")` is the assertion that fails.
#[tokio::test]
async fn ta_017_subscribe_no_local() {
    let kernel = spawn_kernel("ta-017-sub-nl", None).await;
    let topic = "ta17/sub/nl";

    let mut client1 = dial(kernel.mqtt_port).await;
    send(&mut client1, &connect5("ta17-nl-cli1", true, 60, 0)).await;
    let (head, body) = recv(&mut client1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut client2 = dial(kernel.mqtt_port).await;
    send(&mut client2, &connect5("ta17-nl-cli2", true, 60, 0)).await;
    let (head, body) = recv(&mut client2).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Both clients subscribe with No Local = 1 (bit 2 = 0x04) and QoS 2 (option byte 0x06).
    send(&mut client1, &subscribe_v5(1, &[(topic, 0x06)], 0)).await;
    let (head, body) = recv(&mut client1).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[2]);

    send(&mut client2, &subscribe_v5(1, &[(topic, 0x06)], 0)).await;
    let (head, body) = recv(&mut client2).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[2]);

    // Client1 publishes a message.
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"sub-nl-payload"),
    )
    .await;

    // Client2 receives the message.
    let (head, body) = recv(&mut client2).await;
    assert_eq!(head & 0xF0, 0x30);
    let got = parse_publish5(head, &body);
    assert_eq!(
        got.payload, b"sub-nl-payload",
        "second client receives message while publisher is suppressed by no-local"
    );

    // Client1 does not receive the message because No Local is enabled.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut client1)).await;
    assert!(
        quiet.is_err(),
        "publisher does not receive own message when no-local is set"
    );

    send(&mut client1, &[0xE0, 0x00]).await;
    send(&mut client2, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client subscribes with No Local set to 1.
/// When mixed publish traffic arrives from both clients, the subscriber receives only messages from the other client.
/// When messages published by the subscriber are not suppressed by No Local,
/// `assert_eq!(received.len(), 2, "subscriber receives only the 2 messages sent by the second client")` is the assertion that fails.
#[tokio::test]
async fn ta_017_subscribe_no_local_mixed() {
    let kernel = spawn_kernel("ta-017-nl-mixed", None).await;
    let topic = "ta17/nl/mixed";

    let mut client1 = dial(kernel.mqtt_port).await;
    send(&mut client1, &connect5("ta17-mixed-cli1", true, 60, 0)).await;
    let (head, body) = recv(&mut client1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut client2 = dial(kernel.mqtt_port).await;
    send(&mut client2, &connect5("ta17-mixed-cli2", true, 60, 0)).await;
    let (head, body) = recv(&mut client2).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Client1 subscribes with No Local = 1 and QoS 2 (option byte 0x06).
    send(&mut client1, &subscribe_v5(1, &[(topic, 0x06)], 0)).await;
    let (head, body) = recv(&mut client1).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[2]);

    // Send mixed publish traffic: Client1 sends 6 messages and Client2 sends 2 messages.
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-1"),
    )
    .await;
    send(
        &mut client2,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-2"),
    )
    .await;
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-3"),
    )
    .await;
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-4"),
    )
    .await;
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-5"),
    )
    .await;
    send(
        &mut client2,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-6"),
    )
    .await;
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-7"),
    )
    .await;
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"mixed-msg-8"),
    )
    .await;

    // Client1 receives only the two messages sent by Client2.
    let mut received = Vec::new();
    while let Ok(Ok((head, body))) =
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut client1)).await
    {
        if head & 0xF0 == 0x30 {
            let got = parse_publish5(head, &body);
            received.push(got.payload);
        }
    }

    assert_eq!(
        received.len(),
        2,
        "subscriber receives only the 2 messages sent by the second client"
    );
    assert_eq!(received[0], b"mixed-msg-2");
    assert_eq!(received[1], b"mixed-msg-6");

    send(&mut client1, &[0xE0, 0x00]).await;
    send(&mut client2, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Unsubscribing from an active subscription receives UNSUBACK with reason code 0x00 Success.
/// Unsubscribing from a non-existent topic filter receives UNSUBACK with reason code 0x11 No subscription existed.
/// Batch unsubscription returns corresponding reason codes for each topic filter.
/// When the broker fails to return reason code 0x11 for a non-existent subscription,
/// `assert_eq!(reasons_nonexist, &[0x11], "unsubscribing non-existent subscription receives UNSUBACK 0x11 No subscription existed")` is the assertion that fails.
#[tokio::test]
async fn ta_017_unsubscribe() {
    let kernel = spawn_kernel("ta-017-unsub", None).await;
    let topic1 = "ta17/unsub/t1";
    let topic2 = "ta17/unsub/t2";
    let non_existent_topic = "ta17/unsub/nonexistent";

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta17-unsub-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Subscribe to topic1 with QoS 2.
    send(&mut sock, &subscribe_v5(1, &[(topic1, 2)], 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[2]);

    // Unsubscribe from topic1. Expected reason: 0x00 (Success).
    send(&mut sock, &unsubscribe_v5(10, &[topic1])).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xB0, "UNSUBSCRIBE receives UNSUBACK");
    let reasons_exist = unsuback_reasons(&body);
    assert_eq!(
        reasons_exist,
        &[0x00],
        "unsubscribing existing subscription receives UNSUBACK 0x00 Success"
    );

    // Unsubscribe from non-existent topic. Expected reason: 0x11 (No subscription existed).
    send(&mut sock, &unsubscribe_v5(11, &[non_existent_topic])).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xB0, "UNSUBSCRIBE receives UNSUBACK");
    let reasons_nonexist = unsuback_reasons(&body);
    assert_eq!(
        reasons_nonexist,
        &[0x11],
        "unsubscribing non-existent subscription receives UNSUBACK 0x11 No subscription existed"
    );

    // Subscribe to both topic1 and topic2 with QoS 2.
    send(&mut sock, &subscribe_v5(2, &[(topic1, 2), (topic2, 2)], 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[2, 2]);

    // Batch unsubscribe from [topic1, topic2, non_existent_topic].
    // Expected reason codes: [0x00, 0x00, 0x11].
    send(
        &mut sock,
        &unsubscribe_v5(12, &[topic1, topic2, non_existent_topic]),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xB0, "batch UNSUBSCRIBE receives UNSUBACK");
    let reasons_batch = unsuback_reasons(&body);
    assert_eq!(
        reasons_batch,
        &[0x00, 0x00, 0x11],
        "batch unsubscribe returns corresponding reason codes for each topic filter"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
