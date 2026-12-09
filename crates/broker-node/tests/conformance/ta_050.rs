use super::support::*;

/// A PUBLISH packet specifies a topic containing an invalid UTF-8 byte sequence.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid UTF-8 topic,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with invalid UTF-8 topic closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_topic_bad_utf8_surrogate_closes_socket() {
    let kernel = spawn_kernel("ta050-bad-utf8-surrogate", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-surr-pub", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Invalid UTF-8 topic containing surrogate prefix 0xED 0xA0.
    let mut rest = Vec::new();
    let topic_bytes = [b't', b'o', b'p', b'i', b'c', 0xED, 0xA0];
    rest.extend_from_slice(&(topic_bytes.len() as u16).to_be_bytes());
    rest.extend_from_slice(&topic_bytes);
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with invalid UTF-8 topic closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies a topic containing an overlong UTF-8 byte sequence.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on overlong UTF-8 topic,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with overlong UTF-8 topic closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_topic_bad_utf8_overlong_closes_socket() {
    let kernel = spawn_kernel("ta050-bad-utf8-overlong", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-overlong-pub", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Overlong UTF-8 sequence 0xE0 0x80 in topic.
    let mut rest = Vec::new();
    let topic_bytes = [b't', b'o', b'p', b'i', b'c', 0xE0, 0x80];
    rest.extend_from_slice(&(topic_bytes.len() as u16).to_be_bytes());
    rest.extend_from_slice(&topic_bytes);
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with overlong UTF-8 topic closes socket"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 PUBCOMP packet provides non-zero reserved fixed header flags.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid PUBCOMP flags,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBCOMP with invalid fixed header flags closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_pubcomp_invalid_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta050-comp-flags", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-comp-flags-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // PUBCOMP fixed header with reserved flags 0x02 (packet byte 0x72 instead of 0x70).
    let mut packet = vec![0x72, 0x02];
    packet.extend_from_slice(&55555u16.to_be_bytes());
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBCOMP with invalid fixed header flags closes socket"
    );
    kernel.finish().await;
}

/// An incoming PUBCOMP packet from a client is accepted.
/// The broker processes the packet and keeps the connection active.
/// When the broker fails to keep the connection active after PUBCOMP,
/// `assert_eq!(head, 0xD0, "broker responds with PINGRESP confirming connection remains active after PUBCOMP")` is the assertion that fails.
#[tokio::test]
async fn ta_050_pubcomp_received_accepted() {
    let kernel = spawn_kernel("ta050-comp-recv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-comp-recv-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send PUBCOMP for packet identifier 55555.
    let mut pubcomp = vec![0x70, 0x02];
    pubcomp.extend_from_slice(&55555u16.to_be_bytes());
    send(&mut sock, &pubcomp).await;

    // Verify connection remains active by sending PINGREQ and receiving PINGRESP.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "broker responds with PINGRESP confirming connection remains active after PUBCOMP"
    );
    kernel.finish().await;
}

/// A client publishes QoS 2 and completes the PUBREL release.
/// The broker responds with an outbound PUBCOMP packet matching the packet identifier.
/// When the broker fails to send PUBCOMP in response to PUBREL,
/// `assert_eq!(head, 0x70, "broker responds with PUBCOMP on PUBREL")` is the assertion that fails.
#[tokio::test]
async fn ta_050_pubcomp_sent_on_pubrel() {
    let kernel = spawn_kernel("ta050-comp-sent", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-comp-sent-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send QoS 2 PUBLISH with packet identifier 10.
    let pub_pkt = publish311("ta50/pubcomp/flow", 10, 2, false, b"flow-payload");
    send(&mut sock, &pub_pkt).await;

    // Receive PUBREC.
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "broker responds with PUBREC on QoS 2 publish");
    assert_eq!(
        &body[..2],
        &[0x00, 10],
        "PUBREC packet identifier matches 10"
    );

    // Send PUBREL.
    send(&mut sock, &ack(0x62, 10)).await;

    // Receive PUBCOMP.
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "broker responds with PUBCOMP on PUBREL");
    assert_eq!(body.len(), 2, "PUBCOMP body length is 2 bytes");
    let packet_id = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(
        packet_id, 10,
        "PUBCOMP packet identifier matches published packet identifier 10"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies QoS 0 with the DUP flag set.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on QoS 0 with DUP flag,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with QoS 0 and DUP flag closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_invalid_dup_set_for_qos0_closes_socket() {
    let kernel = spawn_kernel("ta050-dup-qos0", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-dup-qos0-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // First byte 0x38: kind 3 (PUBLISH), DUP set (0x08), QoS 0, retain 0.
    let mut rest = mqtt_str("ta50/dup/qos0");
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x38];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with QoS 0 and DUP flag closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies QoS 1 with packet identifier 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on QoS 1 packet identifier 0,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with QoS 1 and packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_qos1_packet_id_zero_closes_socket() {
    let kernel = spawn_kernel("ta050-zero-id1", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-zero-id1-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // First byte 0x32: kind 3 (PUBLISH), QoS 1. Packet ID is 0.
    let mut rest = mqtt_str("ta50/zero/id1");
    rest.extend_from_slice(&0u16.to_be_bytes());
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x32];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with QoS 1 and packet identifier 0 closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies QoS 2 with packet identifier 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on QoS 2 packet identifier 0,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with QoS 2 and packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_qos2_packet_id_zero_closes_socket() {
    let kernel = spawn_kernel("ta050-zero-id2", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-zero-id2-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // First byte 0x34: kind 3 (PUBLISH), QoS 2. Packet ID is 0.
    let mut rest = mqtt_str("ta50/zero/id2");
    rest.extend_from_slice(&0u16.to_be_bytes());
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x34];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with QoS 2 and packet identifier 0 closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies invalid reserved QoS 3.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on QoS 3,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with QoS 3 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_invalid_qos3_closes_socket() {
    let kernel = spawn_kernel("ta050-qos3", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-qos3-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // First byte 0x36: kind 3 (PUBLISH), QoS 3 (bits 0b0110).
    let mut rest = mqtt_str("ta50/invalid/qos3");
    rest.extend_from_slice(&1u16.to_be_bytes());
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x36];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with QoS 3 closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies an empty topic string.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on empty topic,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with empty topic string closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_empty_topic_closes_socket() {
    let kernel = spawn_kernel("ta050-empty-topic", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-empty-top-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Topic length is 0.
    let mut rest = vec![0x00, 0x00];
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with empty topic string closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies a topic length exceeding available packet bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on truncated topic bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with topic length exceeding payload closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_invalid_topic_length_closes_socket() {
    let kernel = spawn_kernel("ta050-topic-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-topic-len-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Topic length field says 1000 bytes, but only 5 bytes follow.
    let mut rest = vec![0x03, 0xE8];
    rest.extend_from_slice(b"topic");
    let mut packet = vec![0x30];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with topic length exceeding payload closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies a topic containing a multi-level wildcard.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on topic containing '#' wildcard,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with '#' wildcard in topic closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_topic_with_hash_wildcard_closes_socket() {
    let kernel = spawn_kernel("ta050-hash-wild", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-hash-wild-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let packet = publish311("ta50/topic/#", 0, 0, false, b"payload");
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with '#' wildcard in topic closes socket"
    );
    kernel.finish().await;
}

/// A PUBLISH packet specifies a topic containing a single-level wildcard.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on topic containing '+' wildcard,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBLISH with '+' wildcard in topic closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_topic_with_plus_wildcard_closes_socket() {
    let kernel = spawn_kernel("ta050-plus-wild", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-plus-wild-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let packet = publish311("ta50/+/subtopic", 0, 0, false, b"payload");
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBLISH with '+' wildcard in topic closes socket"
    );
    kernel.finish().await;
}

/// A client sends a valid QoS 0 PUBLISH packet without retain.
/// The broker processes the message and keeps the connection active.
/// When the broker fails to accept a valid QoS 0 publish,
/// `assert_eq!(head, 0xD0, "broker responds with PINGRESP confirming connection remains active after valid QoS 0 publish")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_valid_qos0_accepted() {
    let kernel = spawn_kernel("ta050-valid-qos0", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-valid-qos0-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let pub_pkt = publish311("ta50/valid/qos0", 0, 0, false, b"qos0-payload");
    send(&mut sock, &pub_pkt).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "broker responds with PINGRESP confirming connection remains active after valid QoS 0 publish"
    );
    kernel.finish().await;
}

/// A client sends a QoS 0 PUBLISH packet with retain true.
/// The broker stores the message and delivers it to a subsequent subscriber.
/// When the broker fails to deliver the retained QoS 0 message,
/// `assert_eq!(sub_payload, b"retained-val", "subscriber receives correct retained payload")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_valid_qos0_retained_accepted() {
    let kernel = spawn_kernel("ta050-retained", None).await;
    let mut pub_sock = dial(kernel.mqtt_port).await;

    send(&mut pub_sock, &connect311("ta50-retain-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20, "publisher receives CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Publish QoS 0 with retain true.
    let pub_pkt = publish311("ta50/valid/retained", 0, 0, true, b"retained-val");
    send(&mut pub_sock, &pub_pkt).await;

    // Send PINGREQ on publisher to ensure broker has processed publish.
    send(&mut pub_sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead, 0xD0, "publisher receives PINGRESP");

    // Connect subscriber and subscribe to retained topic.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect311("ta50-retain-sub", true, 60)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x20, "subscriber receives CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    send(&mut sub_sock, &subscribe(1, &[("ta50/valid/retained", 0)])).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90, "subscriber receives SUBACK");

    let (dhead, dbody) = recv(&mut sub_sock).await;
    assert_eq!(dhead & 0xF0, 0x30, "subscriber receives PUBLISH");
    assert!(
        dhead & 0x01 != 0,
        "retain flag is set on retained message delivery"
    );
    let topic_len = u16::from_be_bytes([dbody[0], dbody[1]]) as usize;
    let sub_payload = &dbody[2 + topic_len..];
    assert_eq!(
        sub_payload, b"retained-val",
        "subscriber receives correct retained payload"
    );
    kernel.finish().await;
}

/// A client sends a QoS 1 PUBLISH packet.
/// The broker receives the message and returns a PUBACK matching the packet identifier.
/// When the broker fails to return PUBACK for QoS 1 publish,
/// `assert_eq!(head, 0x40, "broker sends PUBACK for QoS 1 publish")` is the assertion that fails.
#[tokio::test]
async fn ta_050_publish_valid_qos1_receives_puback() {
    let kernel = spawn_kernel("ta050-valid-qos1", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta50-valid-qos1-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let pub_pkt = publish311("ta50/valid/qos1", 1, 1, false, b"qos1-payload");
    send(&mut sock, &pub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40, "broker sends PUBACK for QoS 1 publish");
    assert_eq!(body.len(), 2, "PUBACK body length is 2 bytes");
    let packet_id = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(packet_id, 1, "PUBACK packet identifier matches 1");
    kernel.finish().await;
}

/// A client subscribes to a 65535-byte topic and another client publishes a
/// QoS 1 message to that 65535-byte topic name.
/// The broker accepts and routes the message without failing on frame metadata bounds.
/// Assertion that fails without the fix: `assert_eq!(head, 0x40, "broker sends PUBACK for 65535-byte topic")`.
#[tokio::test]
async fn test_valid_pub_max_topic_length() {
    let kernel = spawn_kernel("ta050-max-topic", None).await;
    let topic = "a".repeat(65535);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta50-max-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x20, "subscriber receives CONNACK");

    send(&mut sub_sock, &subscribe_v5(1, &[(&topic, 1)], 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");
    assert_eq!(body[3], 1, "SUBACK grants QoS 1");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta50-max-pub", true, 60, 0)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20, "publisher receives CONNACK");

    send(
        &mut pub_sock,
        &publish5(&topic, 10, 1, false, None, b"max-topic-payload"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "broker sends PUBACK for 65535-byte topic");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 10);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30, "subscriber receives PUBLISH");
    let delivered = parse_publish5(head, &body);
    assert_eq!(delivered.topic.len(), 65535);
    assert_eq!(delivered.payload, b"max-topic-payload");
    kernel.finish().await;
}
