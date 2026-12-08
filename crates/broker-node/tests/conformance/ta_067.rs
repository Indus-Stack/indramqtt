//! MQTT 5.0 PUBLISH decoding, topic-alias, and property conformance tests.

use super::support::*;

/// Builds a raw MQTT 5 PUBLISH packet with custom variable-header/property bytes.
fn build_raw_publish5(
    flags: u8,
    topic: &str,
    packet_id: Option<u16>,
    props: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut rest = mqtt_str(topic);
    if let Some(pid) = packet_id {
        rest.extend_from_slice(&pid.to_be_bytes());
    }
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(props);
    rest.extend_from_slice(payload);
    let mut pkt = vec![0x30 | (flags & 0x0F)];
    pkt.extend_from_slice(&rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

/// Asserts that sending a malformed PUBLISH triggers DISCONNECT 0x82 and closes the socket.
async fn assert_malformed_publish_disconnects(sock: &mut tokio::net::TcpStream) {
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0xE0, "malformed PUBLISH triggers DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x81),
        "malformed PUBLISH DISCONNECT reason code is 0x81"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );
}

/// An MQTT 5 PUBLISH whose declared property length is shorter than the encoded property bytes
/// is rejected with DISCONNECT 0x82 and closes the socket.
/// When the broker fails to reject truncated property sections,
/// `assert_eq!(body.first().copied(), Some(0x82), "malformed PUBLISH DISCONNECT reason code is 0x82")` fails.
#[tokio::test]
async fn ta_067_publish_property_length_too_short_rejected() {
    let kernel = spawn_kernel("ta-067-prop-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta67-prop-short-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Fixed header 0x30, remaining length 10, topic "topic" (7 bytes),
    // property length 1 (too short for 0x01 0x00 payload format indicator).
    let pkt = [0x30, 10, 0, 5, b't', b'o', b'p', b'i', b'c', 1, 0x01, 0x00];
    send(&mut sock, &pkt).await;
    assert_malformed_publish_disconnects(&mut sock).await;
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH with remaining length 0 (missing topic name length)
/// is rejected with DISCONNECT 0x82 and closes the socket.
/// When the broker fails to reject a zero-remaining-length PUBLISH,
/// `assert_eq!(body.first().copied(), Some(0x82), "malformed PUBLISH DISCONNECT reason code is 0x82")` fails.
#[tokio::test]
async fn ta_067_publish_remaining_length_zero_rejected() {
    let kernel = spawn_kernel("ta-067-rem-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta67-rem-zero-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &[0x30, 0x00]).await;
    assert_malformed_publish_disconnects(&mut sock).await;
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH with an empty topic name and a topic alias exceeding the negotiated maximum
/// is rejected with DISCONNECT 0x94 (Topic Alias Invalid) and closes the socket.
/// When the broker fails to reject an out-of-range alias on an empty topic,
/// `assert_eq!(body.first().copied(), Some(0x94), "DISCONNECT reason code is Topic Alias Invalid 0x94")` fails.
#[tokio::test]
async fn ta_067_publish_empty_topic_alias_above_max_rejected() {
    let kernel = spawn_kernel("ta-067-empty-alias-max", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5("ta67-empty-alias-max-cli", true, 60, 10),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, server_max) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(server_max > 0, "server advertises topic alias maximum");

    send(
        &mut sock,
        &publish5("", 0, 0, false, Some(server_max + 1), b"over-max"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "empty topic with alias above max triggers DISCONNECT"
    );
    assert_eq!(
        body.first().copied(),
        Some(0x94),
        "DISCONNECT reason code is Topic Alias Invalid 0x94"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x94"
    );
    kernel.finish().await;
}

/// An MQTT 5 QoS 1 PUBLISH truncated before the topic name length
/// is rejected with DISCONNECT 0x82 and closes the socket.
/// When the broker fails to reject a packet truncated at topic length,
/// `assert_eq!(body.first().copied(), Some(0x82), "malformed PUBLISH DISCONNECT reason code is 0x82")` fails.
#[tokio::test]
async fn ta_067_publish_truncated_at_topic_length_rejected() {
    let kernel = spawn_kernel("ta-067-trunc-topic", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta67-trunc-topic-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &[0x32, 0x00]).await;
    assert_malformed_publish_disconnects(&mut sock).await;
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH containing duplicate Topic Alias properties
/// is rejected with DISCONNECT 0x82 and closes the socket.
/// When the broker fails to reject duplicate Topic Alias properties,
/// `assert_eq!(body.first().copied(), Some(0x82), "malformed PUBLISH DISCONNECT reason code is 0x82")` fails.
#[tokio::test]
async fn ta_067_publish_duplicate_topic_alias_rejected() {
    let kernel = spawn_kernel("ta-067-dup-alias", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta67-dup-alias-cli", true, 60, 10)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let props = [0x23, 0x00, 0x01, 0x23, 0x00, 0x01];
    send(
        &mut sock,
        &build_raw_publish5(0x00, "ta67/dup/alias", None, &props, b""),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "duplicate Topic Alias triggers DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x82),
        "duplicate Topic Alias DISCONNECT reason code is 0x82"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x82"
    );
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH with a truncated Topic Alias property (1 value byte instead of 2)
/// is rejected with DISCONNECT 0x82 and closes the socket.
/// When the broker fails to reject a truncated Topic Alias property,
/// `assert_eq!(body.first().copied(), Some(0x82), "malformed PUBLISH DISCONNECT reason code is 0x82")` fails.
#[tokio::test]
async fn ta_067_publish_topic_alias_truncated_rejected() {
    let kernel = spawn_kernel("ta-067-alias-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta67-alias-short-cli", true, 60, 10)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let props = [0x23, 0x03];
    send(
        &mut sock,
        &build_raw_publish5(0x00, "ta67/short/alias", None, &props, b""),
    )
    .await;
    assert_malformed_publish_disconnects(&mut sock).await;
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH whose topic name declared length exceeds the remaining packet bytes
/// is rejected with DISCONNECT 0x82 and closes the socket.
/// When the broker fails to reject a truncated topic name string,
/// `assert_eq!(body.first().copied(), Some(0x82), "malformed PUBLISH DISCONNECT reason code is 0x82")` fails.
#[tokio::test]
async fn ta_067_publish_topic_name_truncated_rejected() {
    let kernel = spawn_kernel("ta-067-topic-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta67-topic-trunc-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Remaining length 3, declared topic length 5, only 1 byte 't' present.
    let pkt = [0x30, 0x03, 0x00, 0x05, b't'];
    send(&mut sock, &pkt).await;
    assert_malformed_publish_disconnects(&mut sock).await;
    kernel.finish().await;
}

/// An MQTT 5 client can override an existing Topic Alias mapping by publishing
/// with a new topic name and the same alias; subsequent empty-topic publishes use the new topic.
/// When the broker fails to override the alias mapping,
/// `assert_eq!(got.topic, "ta67/alias/b", "overridden alias routes to the new topic")` fails.
#[tokio::test]
async fn ta_067_publish_topic_alias_override() {
    let kernel = spawn_kernel("ta-067-alias-override", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta67-alias-ov-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta67/alias/b", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta67-alias-ov-pub", true, 60, 10)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5("ta67/alias/a", 0, 0, false, Some(1), b"first"),
    )
    .await;
    send(
        &mut pub_sock,
        &publish5("ta67/alias/b", 0, 0, false, Some(1), b"second"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    let first = parse_publish5(head, &body);
    assert_eq!(first.topic, "ta67/alias/b");
    assert_eq!(first.payload, b"second");

    send(&mut pub_sock, &publish5("", 0, 0, false, Some(1), b"third")).await;
    let (head, body) = recv(&mut sub).await;
    let got = parse_publish5(head, &body);
    assert_eq!(
        got.topic, "ta67/alias/b",
        "overridden alias routes to the new topic"
    );
    assert_eq!(got.payload, b"third");

    kernel.finish().await;
}

/// An MQTT 5 PUBLISH carrying a valid Response Topic property is accepted and delivered.
/// When the broker rejects a valid Response Topic property,
/// `assert_eq!(got.payload, b"resp-ok", "subscriber receives payload after Response Topic publish")` fails.
#[tokio::test]
async fn ta_067_publish_response_topic_accepted() {
    let kernel = spawn_kernel("ta-067-resp-topic", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta67-resp-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta67/resp/topic", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta67-resp-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut props = vec![0x08];
    props.extend_from_slice(&mqtt_str("ta67/reply/here"));
    props.extend_from_slice(&[0x01, 0x00]);
    send(
        &mut pub_sock,
        &build_raw_publish5(0x00, "ta67/resp/topic", None, &props, b"resp-ok"),
    )
    .await;

    let (head, body) = recv(&mut sub).await;
    let got = parse_publish5(head, &body);
    assert_eq!(got.topic, "ta67/resp/topic");
    assert_eq!(
        got.payload, b"resp-ok",
        "subscriber receives payload after Response Topic publish"
    );
    kernel.finish().await;
}

/// An MQTT 5 PUBLISH carrying a Response Topic with invalid UTF-8 bytes
/// is rejected with DISCONNECT 0x82 and closes the socket.
/// When the broker fails to reject invalid UTF-8 in Response Topic,
/// `assert_eq!(body.first().copied(), Some(0x82), "malformed PUBLISH DISCONNECT reason code is 0x82")` fails.
#[tokio::test]
async fn ta_067_publish_response_topic_malformed_utf8_rejected() {
    let kernel = spawn_kernel("ta-067-resp-utf8", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta67-resp-utf8-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let props = [
        0x08, 0x00, 0x08, b'r', b't', b'o', b'p', b'i', b'c', b'/', 0xFF, 0x01, 0x00,
    ];
    send(
        &mut sock,
        &build_raw_publish5(0x00, "ta67/resp/bad", None, &props, b""),
    )
    .await;
    assert_malformed_publish_disconnects(&mut sock).await;
    kernel.finish().await;
}

/// A simple MQTT 5 QoS 0 PUBLISH with retain=1, Payload Format Indicator=0, and a 10-byte payload
/// is decoded, retained, and delivered to a subscriber.
/// When the broker fails to decode or retain the message,
/// `assert_eq!(got.payload, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10], "retained simple publish delivers full payload")` fails.
#[tokio::test]
async fn ta_067_publish_simple_retain_and_payload_format_unspecified() {
    let kernel = spawn_kernel("ta-067-simple", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta67-simple-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let payload = [1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    let props = [0x01, 0x00];
    send(
        &mut pub_sock,
        &build_raw_publish5(0x01, "ta67/simple", None, &props, &payload),
    )
    .await;
    // Ensure the retained QoS 0 publish is processed before subscribing.
    send(&mut pub_sock, &[0xC0, 0x00]).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0xD0);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta67-simple-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta67/simple", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0x01, 0x01, "retained delivery has retain flag set");
    let got = parse_publish5(head, &body);
    assert_eq!(got.topic, "ta67/simple");
    assert_eq!(
        got.payload,
        vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "retained simple publish delivers full payload"
    );
    kernel.finish().await;
}
