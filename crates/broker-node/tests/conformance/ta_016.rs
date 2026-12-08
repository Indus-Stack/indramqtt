//! Conformance tests for core MQTT protocol behaviour (part 16).
//!
//! Proves that the kernel listener enforces retain flags, packet size caps,
//! inflight limits on resume, unacknowledged replay flags, ping responses,
//! payload format indicators, retain-as-published options, and topic alias validation
//! over real TCP sockets.

use super::support::*;

/// Parses an MQTT 5.0 PUBLISH delivery into a `Publish` struct.
fn parse_publish(header: u8, body: &[u8]) -> Publish {
    let dup = header & 0x08 != 0;
    let qos = (header >> 1) & 0x03;
    let retain = header & 0x01 != 0;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = std::str::from_utf8(&body[2..2 + topic_len])
        .unwrap_or_default()
        .to_string();
    let mut rest = &body[2 + topic_len..];
    let packet_id = if qos > 0 {
        let id = u16::from_be_bytes([rest[0], rest[1]]);
        rest = &rest[2..];
        id
    } else {
        0
    };
    let (prop_len, used) = decode_varint(rest).unwrap_or((0, 0));
    let rest = if rest.len() >= used + prop_len {
        &rest[used + prop_len..]
    } else {
        &[]
    };
    Publish {
        topic,
        packet_id,
        qos,
        retain,
        dup,
        payload: rest.to_vec(),
    }
}

/// Builds an MQTT 5.0 CONNECT packet carrying a last will message with retain flag option.
fn connect5_will_retain(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
    will_retain: bool,
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    let mut flags = 0x06;
    if will_retain {
        flags |= 0x20;
    }
    rest.push(flags);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    // Connect properties length is 0.
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(client_id));
    // Will properties length is 0.
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5.0 PUBLISH packet with Payload Format Indicator.
fn publish5_with_format(
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    format: u8,
    payload: &[u8],
) -> Vec<u8> {
    let mut rest = mqtt_str(topic);
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }
    rest.push(0x02);
    rest.push(0x01);
    rest.push(format);
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30 | (qos << 1) | u8::from(retain)];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Extracts the Payload Format Indicator from an MQTT 5.0 PUBLISH packet body.
fn extract_payload_format(header: u8, body: &[u8]) -> Option<u8> {
    let qos = (header >> 1) & 0x03;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2 + topic_len..];
    if qos > 0 {
        if rest.len() < 2 {
            return None;
        }
        rest = &rest[2..];
    }
    let (prop_len, used) = decode_varint(rest)?;
    let mut props = &rest[used..][..prop_len];
    while !props.is_empty() {
        let (id, id_used) = decode_varint(props)?;
        props = &props[id_used..];
        if id == 1 {
            return props.first().copied();
        }
        match id {
            1 => props = &props[1..],
            2 => props = &props[4..],
            11 => {
                let (_, u) = decode_varint(props)?;
                props = &props[u..];
            }
            35 => props = &props[2..],
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => break,
        }
    }
    None
}

/// A client connects with will retain flag 0. On abnormal socket drop,
/// the broker publishes the will message with retain flag 0.
/// When the broker sets retain flag 1 on a will message configured with retain 0,
/// `assert!(!msg.retain, "delivered will message has retain flag 0")` is the assertion that fails.
#[tokio::test]
async fn ta_016_connect_will_retain_clears_retain_flag() {
    let kernel = spawn_kernel("ta-016-will-retain", None).await;
    let topic = "ta16/will/retain";
    let will_payload = b"will-retain-payload";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta16-will-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0x0A)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5_will_retain("ta16-will-pub", 60, topic, will_payload, false),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    drop(pub_sock);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(
        head & 0xF0,
        0x30,
        "subscriber receives will PUBLISH on abrupt close"
    );
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, topic);
    assert_eq!(msg.payload, will_payload);
    assert!(!msg.retain, "delivered will message has retain flag 0");

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects without Maximum-Packet-Size and subscribes at QoS 1.
/// A 1024-byte publish delivers to the subscriber.
/// When the broker drops or rejects a 1024-byte publish to an uncapped client,
/// `assert_eq!(msg.payload.len(), 1024, "1024-byte publish delivers when no maximum packet size is set")` is the assertion that fails.
#[tokio::test]
async fn ta_016_deliver_large_no_max_packet_size() {
    let kernel = spawn_kernel("ta-016-large-no-cap", None).await;
    let topic = "ta16/large/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    send(&mut sub_sock, &connect5("ta16-large-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-large-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let payload = vec![0x58u8; 1024];
    send(
        &mut pub_sock,
        &publish5(topic, 10, 1, false, None, &payload),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(
        msg.payload.len(),
        1024,
        "1024-byte publish delivers when no maximum packet size is set"
    );

    send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with Maximum-Packet-Size 1024 and subscribes at QoS 1.
/// A 1025-byte publish is discarded without delivery.
/// When the broker delivers an oversize publish exceeding Maximum-Packet-Size,
/// `assert!(quiet.is_err(), "1025-byte publish exceeding 1024-byte max packet size is discarded without delivery")` is the assertion that fails.
#[tokio::test]
async fn ta_016_deliver_packet_too_large() {
    let kernel = spawn_kernel("ta-016-too-large", None).await;
    let topic = "ta16/toolarge/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    let props = [39u8, 0, 0, 4, 0];
    send(
        &mut sub_sock,
        &connect5_with_props("ta16-toolarge-sub", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-toolarge-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let payload = vec![0x58u8; 1025];
    send(
        &mut pub_sock,
        &publish5(topic, 10, 1, false, None, &payload),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "1025-byte publish exceeding 1024-byte max packet size is discarded without delivery"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with Receive-Maximum 2 and Maximum-Packet-Size 1024.
/// Five oversize QoS 1 deliveries are discarded. A subsequent 100-byte QoS 1 publish delivers.
/// When discarded oversize deliveries exhaust the receive window and block subsequent delivers,
/// `assert_eq!(msg.payload.len(), 100, "100-byte QoS 1 publish delivers after 5 oversize deliveries are discarded")` is the assertion that fails.
#[tokio::test]
async fn ta_016_deliver_too_large_many_completes() {
    let kernel = spawn_kernel("ta-016-many-large", None).await;
    let topic = "ta16/manylarge/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    let props = [33u8, 0, 2, 39, 0, 0, 4, 0];
    send(
        &mut sub_sock,
        &connect5_with_props("ta16-manylarge-sub", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-manylarge-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let large_payload = vec![0x58u8; 1025];
    for i in 1..=5 {
        send(
            &mut pub_sock,
            &publish5(topic, i, 1, false, None, &large_payload),
        )
        .await;
        let (head, _) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40);
    }

    let small_payload = vec![0x42u8; 100];
    send(
        &mut pub_sock,
        &publish5(topic, 6, 1, false, None, &small_payload),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(
        msg.payload.len(),
        100,
        "100-byte QoS 1 publish delivers after 5 oversize deliveries are discarded"
    );
    send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with Maximum-Packet-Size 1024.
/// A 1025-byte QoS 0 publish is discarded and does not block a subsequent 10-byte QoS 0 publish.
/// When discarded oversize QoS 0 publish prevents delivery of subsequent small QoS 0 publish,
/// `assert_eq!(msg.payload.len(), 10, "subsequent 10-byte QoS 0 publish delivers after oversize QoS 0 is discarded")` is the assertion that fails.
#[tokio::test]
async fn ta_016_deliver_too_large_qos0() {
    let kernel = spawn_kernel("ta-016-qos0-large", None).await;
    let topic = "ta16/qos0large/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    let props = [39u8, 0, 0, 4, 0];
    send(
        &mut sub_sock,
        &connect5_with_props("ta16-qos0large-sub", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-qos0large-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let large_payload = vec![0x58u8; 1025];
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, &large_payload),
    )
    .await;

    let small_payload = vec![0x42u8; 10];
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, &small_payload),
    )
    .await;

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(
        msg.payload.len(),
        10,
        "subsequent 10-byte QoS 0 publish delivers after oversize QoS 0 is discarded"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with Receive-Maximum 1 and Maximum-Packet-Size 1024.
/// An oversize QoS 1 publish is discarded. The subsequent 10-byte QoS 1 publish delivers.
/// When discarded oversize QoS 1 leaves receive window occupied,
/// `assert_eq!(msg.payload.len(), 10, "subsequent 10-byte QoS 1 publish delivers after oversize QoS 1 is discarded")` is the assertion that fails.
#[tokio::test]
async fn ta_016_deliver_too_large_qos1_completes() {
    let kernel = spawn_kernel("ta-016-qos1-large", None).await;
    let topic = "ta16/qos1large/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    let props = [33u8, 0, 1, 39, 0, 0, 4, 0];
    send(
        &mut sub_sock,
        &connect5_with_props("ta16-qos1large-sub", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-qos1large-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let large_payload = vec![0x58u8; 1025];
    send(
        &mut pub_sock,
        &publish5(topic, 1, 1, false, None, &large_payload),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let small_payload = vec![0x42u8; 10];
    send(
        &mut pub_sock,
        &publish5(topic, 2, 1, false, None, &small_payload),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(
        msg.payload.len(),
        10,
        "subsequent 10-byte QoS 1 publish delivers after oversize QoS 1 is discarded"
    );
    send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with Receive-Maximum 1 and Maximum-Packet-Size 1024.
/// An oversize QoS 2 publish is discarded. The subsequent 10-byte QoS 2 publish delivers.
/// When discarded oversize QoS 2 leaves state unreleased,
/// `assert_eq!(msg.payload.len(), 10, "subsequent 10-byte QoS 2 publish delivers after oversize QoS 2 is discarded")` is the assertion that fails.
#[tokio::test]
async fn ta_016_deliver_too_large_qos2_completes() {
    let kernel = spawn_kernel("ta-016-qos2-large", None).await;
    let topic = "ta16/qos2large/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    let props = [33u8, 0, 1, 39, 0, 0, 4, 0];
    send(
        &mut sub_sock,
        &connect5_with_props("ta16-qos2large-sub", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-qos2large-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let large_payload = vec![0x58u8; 1025];
    send(
        &mut pub_sock,
        &publish5(topic, 1, 2, false, None, &large_payload),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([body[0], body[1]])),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let small_payload = vec![0x42u8; 10];
    send(
        &mut pub_sock,
        &publish5(topic, 2, 2, false, None, &small_payload),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([body[0], body[1]])),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(
        msg.payload.len(),
        10,
        "subsequent 10-byte QoS 2 publish delivers after oversize QoS 2 is discarded"
    );
    send(&mut sub_sock, &ack(0x50, msg.packet_id)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x62);
    send(
        &mut sub_sock,
        &ack(0x70, u16::from_be_bytes([body[0], body[1]])),
    )
    .await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A persistent session reconnects with Receive-Maximum updated from 3 to 1.
/// The broker bounds inflight deliveries to 1 until acknowledged.
/// When the broker ignores updated Receive-Maximum on session resume,
/// `assert!(quiet.is_err(), "broker bounds inflight replay to 1 message until acknowledged")` is the assertion that fails.
#[tokio::test]
async fn ta_016_inflight_resize_on_reconnect() {
    let kernel = spawn_kernel("ta-016-inflight-resize", None).await;
    let topic = "ta16/resize/q1";
    let client_id = "ta16-resize-cli";

    let props3 = [17u8, 0, 0, 1, 104, 33, 0, 3];
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, false, 60, &props3),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-resize-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    for i in 1..=3 {
        send(
            &mut pub_sock,
            &publish5(topic, i, 1, false, None, &[b'0' + i as u8]),
        )
        .await;
        let (head, _) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40);
    }

    let mut msgs = Vec::new();
    for _ in 0..3 {
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head & 0xF0, 0x30);
        msgs.push(parse_publish(head, &body));
    }
    assert_eq!(msgs.len(), 3);

    send(&mut sock, &[0xE0, 0x00]).await;
    drop(sock);

    let props1 = [17u8, 0, 0, 1, 104, 33, 0, 1];
    let mut resume_sock = dial(kernel.mqtt_port).await;
    send(
        &mut resume_sock,
        &connect5_with_props(client_id, false, 60, &props1),
    )
    .await;
    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, code, _) = parse_connack5(&body);
    assert_eq!(code, 0);
    assert!(present, "session is resumed");

    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let first = parse_publish(head, &body);
    assert!(first.dup, "replayed message carries DUP flag");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume_sock)).await;
    assert!(
        quiet.is_err(),
        "broker bounds inflight replay to 1 message until acknowledged"
    );

    send(&mut resume_sock, &ack(0x40, first.packet_id)).await;
    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let second = parse_publish(head, &body);
    assert!(second.dup);

    send(&mut resume_sock, &ack(0x40, second.packet_id)).await;
    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let third = parse_publish(head, &body);
    assert!(third.dup);
    send(&mut resume_sock, &ack(0x40, third.packet_id)).await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut resume_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A persistent session with unacked QoS 1 messages is taken over by a new connection.
/// Unexpired inflight messages are retried with DUP flag set to 1.
/// When the broker fails to retry unacknowledged messages with DUP flag set on session takeover,
/// `assert!(retried.dup, "retried inflight message on session resume has DUP flag set to 1")` is the assertion that fails.
#[tokio::test]
async fn ta_016_inflight_retried_after_takeover_has_dup_flag() {
    let kernel = spawn_kernel("ta-016-takeover-dup", None).await;
    let topic = "ta16/takeover/q1";
    let client_id = "ta16-takeover-cli";
    let payload = b"inflight-takeover-data";

    let props = [17u8, 0, 0, 1, 104];
    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock1, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock1).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-takeover-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut pub_sock, &publish5(topic, 1, 1, false, None, payload)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg1 = parse_publish(head, &body);
    assert!(!msg1.dup, "initial delivery has DUP flag 0");

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, code, _) = parse_connack5(&body);
    assert_eq!(code, 0);
    assert!(present, "session takeover reports session present");

    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x30);
    let retried = parse_publish(head, &body);
    assert!(
        retried.dup,
        "retried inflight message on session resume has DUP flag set to 1"
    );
    assert_eq!(retried.payload, payload);
    send(&mut sock2, &ack(0x40, retried.packet_id)).await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sock2, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client disconnects after sending PUBACK.
/// Acknowledged messages are released and not replayed upon reconnect.
/// When acknowledged messages are replayed upon reconnect,
/// `assert!(quiet.is_err(), "acknowledged message is released and not replayed upon reconnect")` is the assertion that fails.
#[tokio::test]
async fn ta_016_puback_not_lost_on_disconnect() {
    let kernel = spawn_kernel("ta-016-puback-persist", None).await;
    let topic = "ta16/puback/topic";
    let client_id = "ta16-puback-cli";

    let props = [17u8, 0, 0, 1, 104];
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-puback-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut pub_sock, &publish5(topic, 1, 1, false, None, b"msg-1")).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg1 = parse_publish(head, &body);
    assert_eq!(msg1.payload, b"msg-1");
    send(&mut sock, &ack(0x40, msg1.packet_id)).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0xD0);

    send(&mut sock, &[0xE0, 0x00]).await;
    drop(sock);

    let mut resume_sock = dial(kernel.mqtt_port).await;
    send(
        &mut resume_sock,
        &connect5_with_props(client_id, false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, code, _) = parse_connack5(&body);
    assert_eq!(code, 0);
    assert!(present);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume_sock)).await;
    assert!(
        quiet.is_err(),
        "acknowledged message is released and not replayed upon reconnect"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut resume_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client sends PINGREQ (0xC0, 0x00). The broker replies with PINGRESP (0xD0, 0x00).
/// When the broker fails to answer PINGREQ with PINGRESP,
/// `assert_eq!(head, 0xD0, "PINGREQ receives PINGRESP from broker")` is the assertion that fails.
#[tokio::test]
async fn ta_016_pingreq() {
    let kernel = spawn_kernel("ta-016-pingreq", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta16-ping-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xD0, "PINGREQ receives PINGRESP from broker");
    assert!(body.is_empty(), "PINGRESP remaining length is 0");

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client publishes with Payload-Format-Indicator 1.
/// The delivered PUBLISH packet carries Payload-Format-Indicator 1.
/// When the broker drops or alters Payload-Format-Indicator on delivery,
/// `assert_eq!(format, Some(1), "delivered PUBLISH carries Payload-Format-Indicator 1")` is the assertion that fails.
#[tokio::test]
async fn ta_016_publish_payload_format_indicator() {
    let kernel = spawn_kernel("ta-016-pfi", None).await;
    let topic = "ta16/pfi/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    send(&mut sub_sock, &connect5("ta16-pfi-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-pfi-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5_with_format(topic, 0, 0, false, 1, b"pfi-data"),
    )
    .await;

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let format = extract_payload_format(head, &body);
    assert_eq!(
        format,
        Some(1),
        "delivered PUBLISH carries Payload-Format-Indicator 1"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A subscription sets Retain As Published (RAP) to 1. A retained publish delivers
/// with retain flag set to 1. A subscription with RAP 0 clears the retain flag.
/// When the broker ignores RAP options on delivery,
/// `assert!(msg1.retain, "delivered message with RAP 1 preserves retain flag 1")` is the assertion that fails.
#[tokio::test]
async fn ta_016_publish_rap() {
    let kernel = spawn_kernel("ta-016-rap", None).await;
    let topic = "ta16/rap/topic";

    let mut sub_sock1 = dial(kernel.mqtt_port).await;
    send(&mut sub_sock1, &connect5("ta16-rap-sub1", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock1, &subscribe_v5(1, &[(topic, 0x0A)], 0)).await;
    let (head, _) = recv(&mut sub_sock1).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-rap-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 1, 1, true, None, b"rap-retained"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock1).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg1 = parse_publish(head, &body);
    assert!(
        msg1.retain,
        "delivered message with RAP 1 preserves retain flag 1"
    );
    send(&mut sub_sock1, &ack(0x40, msg1.packet_id)).await;
    send(&mut sub_sock1, &[0xE0, 0x00]).await;
    drop(sub_sock1);

    let topic2 = "ta16/rap/norap";
    let mut sub_sock2 = dial(kernel.mqtt_port).await;
    send(&mut sub_sock2, &connect5("ta16-rap-sub2", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock2, &subscribe_v5(1, &[(topic2, 0x02)], 0)).await;
    let (head, _) = recv(&mut sub_sock2).await;
    assert_eq!(head, 0x90);

    send(
        &mut pub_sock,
        &publish5(topic2, 2, 1, true, None, b"norap-retained"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock2).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg2 = parse_publish(head, &body);
    assert!(
        !msg2.retain,
        "delivered message with RAP 0 clears retain flag 0"
    );
    send(&mut sub_sock2, &ack(0x40, msg2.packet_id)).await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock2, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client publishes with Topic-Alias 0.
/// The broker sends DISCONNECT with reason code 0x94 (Topic Alias Invalid) and closes the socket.
/// When the broker permits Topic-Alias 0 without sending DISCONNECT 0x94,
/// `assert_eq!(body[0], 0x94, "DISCONNECT reason code is Topic Alias Invalid 0x94")` is the assertion that fails.
#[tokio::test]
async fn ta_016_publish_topic_alias() {
    let kernel = spawn_kernel("ta-016-alias-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta16-alias0-cli", true, 60, 10)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let pub_pkt = publish5("ta16/alias/zero", 0, 0, false, Some(0), b"alias-0-payload");
    send(&mut sock, &pub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "rejection triggers DISCONNECT");
    assert_eq!(
        body[0], 0x94,
        "DISCONNECT reason code is Topic Alias Invalid 0x94"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket is closed after DISCONNECT 0x94"
    );

    kernel.finish().await;
}

/// Extracts QoS, all Subscription-Identifier (0x0B) properties, and payload from an MQTT 5.0 PUBLISH.
fn extract_publish5_qos_and_sub_ids(header: u8, body: &[u8]) -> (u8, Vec<u32>, Vec<u8>) {
    let qos = (header >> 1) & 0x03;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2 + topic_len..];
    if qos > 0 {
        rest = &rest[2..];
    }
    let (prop_len, used) = decode_varint(rest).expect("publish prop len");
    let mut props = &rest[used..][..prop_len];
    let mut sub_ids = Vec::new();
    while !props.is_empty() {
        let (id, id_used) = decode_varint(props).expect("prop id");
        props = &props[id_used..];
        match id {
            1 => props = &props[1..],
            2 => props = &props[4..],
            11 => {
                let (v, v_used) = decode_varint(props).expect("sub id");
                sub_ids.push(v as u32);
                props = &props[v_used..];
            }
            35 => props = &props[2..],
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => break,
        }
    }
    let payload = rest[used + prop_len..].to_vec();
    (qos, sub_ids, payload)
}

/// Overlapping subscriptions for one client deliver a single PUBLISH with max QoS and all Subscription Identifiers.
/// When the broker delivers duplicate PUBLISH packets for overlapping filters,
/// `assert!(dup_check.is_err(), "overlapping subscriptions must deliver exactly one PUBLISH")` is the assertion that fails.
#[tokio::test]
async fn ta_016_publish_overlapping_subscriptions() {
    let kernel = spawn_kernel("ta-016-overlap-subs", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta16-overlap-sub", true, 60, 0)).await;
    let (ch, _) = recv(&mut sub_sock).await;
    assert_eq!(ch & 0xF0, 0x20);

    // Subscribe to '#' at QoS 0 (no sub_id), 'ta16/overlap/+' at QoS 1 (sub_id 2333),
    // and 'ta16/overlap/a' at QoS 2 (sub_id 4444).
    send(&mut sub_sock, &subscribe_v5(1, &[("#", 0)], 0)).await;
    let (sh1, _) = recv(&mut sub_sock).await;
    assert_eq!(sh1, 0x90);

    send(
        &mut sub_sock,
        &subscribe_v5(2, &[("ta16/overlap/+", 1)], 2333),
    )
    .await;
    let (sh2, _) = recv(&mut sub_sock).await;
    assert_eq!(sh2, 0x90);

    send(
        &mut sub_sock,
        &subscribe_v5(3, &[("ta16/overlap/a", 2)], 4444),
    )
    .await;
    let (sh3, _) = recv(&mut sub_sock).await;
    assert_eq!(sh3, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta16-overlap-pub", true, 60, 0)).await;
    let (ph, _) = recv(&mut pub_sock).await;
    assert_eq!(ph & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta16/overlap/a", 1, 2, false, None, b"overlap-payload"),
    )
    .await;

    let (pubrec_h, pubrec_b) = recv(&mut pub_sock).await;
    assert_eq!(pubrec_h, 0x50);
    let pub_pid = u16::from_be_bytes([pubrec_b[0], pubrec_b[1]]);
    assert_eq!(pub_pid, 1);
    send(&mut pub_sock, &ack(0x62, pub_pid)).await;
    let (pubcomp_h, pubcomp_b) = recv(&mut pub_sock).await;
    assert_eq!(pubcomp_h, 0x70);
    assert_eq!(u16::from_be_bytes([pubcomp_b[0], pubcomp_b[1]]), pub_pid);

    let (dhead, dbody) = recv(&mut sub_sock).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let (qos, mut sub_ids, payload) = extract_publish5_qos_and_sub_ids(dhead, &dbody);
    if qos == 2 {
        let tlen = u16::from_be_bytes([dbody[0], dbody[1]]) as usize;
        let sub_pid = u16::from_be_bytes([dbody[2 + tlen], dbody[3 + tlen]]);
        send(&mut sub_sock, &ack(0x50, sub_pid)).await;
        let (rel_h, rel_b) = recv(&mut sub_sock).await;
        assert_eq!(rel_h, 0x62);
        send(
            &mut sub_sock,
            &ack(0x70, u16::from_be_bytes([rel_b[0], rel_b[1]])),
        )
        .await;
    }
    sub_ids.sort_unstable();
    assert_eq!(
        qos, 2,
        "overlapping subscriptions deliver with max granted QoS"
    );
    assert_eq!(
        sub_ids,
        vec![2333, 4444],
        "single PUBLISH carries all matching Subscription-Identifiers"
    );
    assert_eq!(payload, b"overlap-payload");

    let dup_check = tokio::time::timeout(QUIET, recv(&mut sub_sock)).await;
    assert!(
        dup_check.is_err(),
        "overlapping subscriptions must deliver exactly one PUBLISH"
    );

    kernel.finish().await;
}
