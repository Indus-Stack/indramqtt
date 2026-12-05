//! Conformance tests for MQTT 5.0 PUBLISH packet decoding and encoding over real TCP sockets.

use super::support::*;

#[derive(Debug, Default, PartialEq, Eq)]
struct ExtractedPublish5Props {
    prop_len: usize,
    payload_format: Option<u8>,
    message_expiry: Option<u32>,
    user_properties: Vec<(String, String)>,
    payload: Vec<u8>,
}

fn build_publish5_with_props(
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    props: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&mqtt_str(topic));
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.extend_from_slice(&varint(props.len() as u32));
    body.extend_from_slice(props);
    body.extend_from_slice(payload);

    let flags = ((qos & 0x03) << 1) | u8::from(retain);
    let mut pkt = vec![0x30 | flags];
    pkt.extend_from_slice(&rl(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

fn extract_publish5_props(header: u8, body: &[u8]) -> ExtractedPublish5Props {
    let qos = (header >> 1) & 0x03;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2 + topic_len..];
    if qos > 0 {
        rest = &rest[2..];
    }
    let (prop_len, used) = decode_varint(rest).expect("property length");
    rest = &rest[used..];
    let mut props = &rest[..prop_len];
    let mut out = ExtractedPublish5Props {
        prop_len,
        ..Default::default()
    };
    while !props.is_empty() {
        let (id, id_used) = decode_varint(props).expect("property id");
        props = &props[id_used..];
        match id {
            1 => {
                out.payload_format = Some(props[0]);
                props = &props[1..];
            }
            2 => {
                out.message_expiry =
                    Some(u32::from_be_bytes([props[0], props[1], props[2], props[3]]));
                props = &props[4..];
            }
            11 => {
                let (_, v_used) = decode_varint(props).expect("sub id");
                props = &props[v_used..];
            }
            35 => {
                props = &props[2..];
            }
            38 => {
                let klen = u16::from_be_bytes([props[0], props[1]]) as usize;
                let k = std::str::from_utf8(&props[2..2 + klen])
                    .expect("user prop key utf8")
                    .to_string();
                props = &props[2 + klen..];
                let vlen = u16::from_be_bytes([props[0], props[1]]) as usize;
                let v = std::str::from_utf8(&props[2..2 + vlen])
                    .expect("user prop val utf8")
                    .to_string();
                props = &props[2 + vlen..];
                out.user_properties.push((k, v));
            }
            other => panic!("unexpected PUBLISH property id {other}"),
        }
    }
    out.payload = rest[prop_len..].to_vec();
    out
}

async fn assert_v5_protocol_error_disconnect_and_close(
    sock: &mut tokio::net::TcpStream,
    label: &str,
) {
    let first = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await;
    match first {
        Ok(Ok((head, body))) => {
            assert_eq!(head, 0xE0, "{label}: expected DISCONNECT");
            assert_eq!(
                body.first().copied(),
                Some(0x82),
                "{label}: expected DISCONNECT reason 0x82"
            );
            let closed = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await;
            assert!(
                matches!(closed, Ok(Err(_))),
                "{label}: socket closes after DISCONNECT"
            );
        }
        Ok(Err(_)) => {}
        Err(e) => panic!("{label}: timed out waiting for DISCONNECT or close: {e}"),
    }
}

/// An MQTT 5.0 PUBLISH packet with a truncated Topic Alias property sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts or ignores the truncated property,
/// `assert_eq!(head, 0xE0, ...)` or `assert!(matches!(closed, Ok(Err(_))), ...)` fails.
#[tokio::test]
async fn ta_068_publish_topic_alias_truncated_closes_socket() {
    let kernel = spawn_kernel("ta-068-alias-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta068-alias-trunc", true, 60, 10)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Fixed header 0x30, remaining length 5, empty topic (0,0), prop_len 2, Topic Alias (0x23) with 1 byte.
    let malformed = [0x30, 0x05, 0x00, 0x00, 0x02, 0x23, 0x00];
    send(&mut sock, &malformed).await;

    assert_v5_protocol_error_disconnect_and_close(
        &mut sock,
        "PUBLISH with truncated topic alias property",
    )
    .await;

    kernel.finish().await;
}

/// An MQTT 5.0 PUBLISH packet with an invalid UTF-8 topic name sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts a malformed UTF-8 topic name,
/// `assert_eq!(head, 0xE0, ...)` or `assert!(matches!(closed, Ok(Err(_))), ...)` fails.
#[tokio::test]
async fn ta_068_publish_malformed_utf8_topic_closes_socket() {
    let kernel = spawn_kernel("ta-068-bad-topic", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta068-bad-topic", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Topic "topic/\xFF" (7 bytes), prop_len 2, payload format indicator 0.
    let malformed = [
        0x30, 0x0C, 0x00, 0x07, b't', b'o', b'p', b'i', b'c', b'/', 0xFF, 0x02, 0x01, 0x00,
    ];
    send(&mut sock, &malformed).await;

    assert_v5_protocol_error_disconnect_and_close(&mut sock, "PUBLISH with malformed UTF-8 topic")
        .await;

    kernel.finish().await;
}

/// An MQTT 5.0 PUBLISH packet carrying a User Property is decoded and forwarded to a v5 subscriber.
/// When the broker drops or corrupts the User Property,
/// `assert_eq!(extracted.user_properties, vec![("test".to_string(), "value".to_string())], "delivered PUBLISH forwards decoded user property")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_068_publish_v5_decode_user_property() {
    let kernel = spawn_kernel("ta-068-dec-uprop", None).await;
    let topic = "ta68/decode/userprop";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta068-dec-up-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta068-dec-up-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut props = vec![0x26];
    props.extend_from_slice(&mqtt_str("test"));
    props.extend_from_slice(&mqtt_str("value"));
    send(
        &mut pub_sock,
        &build_publish5_with_props(topic, 0, 0, false, &props, b""),
    )
    .await;

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let extracted = extract_publish5_props(head, &body);
    assert_eq!(
        extracted.user_properties,
        vec![("test".to_string(), "value".to_string())],
        "delivered PUBLISH forwards decoded user property"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// An MQTT 5.0 PUBLISH packet with Message Expiry Interval encodes property 0x02 on delivery.
/// When the broker drops or alters the Message Expiry Interval,
/// `assert_eq!(extracted.message_expiry, Some(1000), "delivered PUBLISH carries message expiry interval")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_068_publish_v5_message_expiry_interval() {
    let kernel = spawn_kernel("ta-068-expiry", None).await;
    let topic = "ta68/encode/expiry";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta068-exp-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta068-exp-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut props = vec![0x02];
    props.extend_from_slice(&1000u32.to_be_bytes());
    props.extend_from_slice(&[0x01, 0x01]);
    send(
        &mut pub_sock,
        &build_publish5_with_props(topic, 15, 1, false, &props, b""),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish5(head, &body);
    let extracted = extract_publish5_props(head, &body);
    assert_eq!(
        extracted.message_expiry,
        Some(1000),
        "delivered PUBLISH carries message expiry interval"
    );
    assert_eq!(
        extracted.payload_format,
        Some(1),
        "delivered PUBLISH carries payload format indicator 1"
    );
    send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A minimal MQTT 5.0 QoS 0 PUBLISH with a 1-byte topic, empty properties, and 1-byte payload
/// is delivered with fixed header 0x30 and a 0-byte property section.
/// When the broker alters the header, topic, properties, or payload,
/// `assert_eq!(extracted.prop_len, 0, "minimal PUBLISH has empty property section")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_068_publish_v5_minimum() {
    let kernel = spawn_kernel("ta-068-minimum", None).await;
    let topic = "t";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta068-min-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta068-min-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &build_publish5_with_props(topic, 0, 0, false, &[], &[1]),
    )
    .await;

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x30, "minimal QoS 0 PUBLISH has fixed header 0x30");
    let msg = parse_publish5(head, &body);
    let extracted = extract_publish5_props(head, &body);
    assert_eq!(msg.topic, topic, "minimal PUBLISH topic matches");
    assert_eq!(msg.payload, vec![1], "minimal PUBLISH payload matches");
    assert_eq!(
        extracted.prop_len, 0,
        "minimal PUBLISH has empty property section"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A simple MQTT 5.0 QoS 0 PUBLISH with topic, unspecified payload format, and 5-byte payload
/// is delivered with fixed header 0x30 and intact topic and payload.
/// When the broker alters the header, topic, or payload,
/// `assert_eq!(msg.payload, vec![1, 2, 3, 4, 5], "simple PUBLISH payload matches")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_068_publish_v5_simple() {
    let kernel = spawn_kernel("ta-068-simple", None).await;
    let topic = "ta68/simple/topic";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta068-smp-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta068-smp-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &build_publish5_with_props(topic, 0, 0, false, &[0x01, 0x00], &[1, 2, 3, 4, 5]),
    )
    .await;

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x30, "simple QoS 0 PUBLISH has fixed header 0x30");
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, topic, "simple PUBLISH topic matches");
    assert_eq!(
        msg.payload,
        vec![1, 2, 3, 4, 5],
        "simple PUBLISH payload matches"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// MQTT 5.0 outbound PUBLISH packets encode QoS 0, QoS 1, and QoS 2 fixed-header flags
/// and packet identifiers accurately across the full delivery handshake.
/// When the broker encodes the wrong QoS bits on delivery,
/// `assert_eq!((head >> 1) & 0x03, 2, "QoS 2 delivery carries QoS 2 fixed header bits")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_068_publish_v5_qos_levels() {
    let kernel = spawn_kernel("ta-068-qos", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta068-qos-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sub_sock,
        &subscribe_v5(
            1,
            &[("ta68/qos/0", 0), ("ta68/qos/1", 1), ("ta68/qos/2", 2)],
            0,
        ),
    )
    .await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta068-qos-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // QoS 0
    send(
        &mut pub_sock,
        &build_publish5_with_props("ta68/qos/0", 0, 0, false, &[], b"q0"),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(
        (head >> 1) & 0x03,
        0,
        "QoS 0 delivery carries QoS 0 fixed header bits"
    );
    let m0 = parse_publish5(head, &body);
    assert_eq!(m0.packet_id, 0);
    assert_eq!(m0.payload, b"q0");

    // QoS 1
    send(
        &mut pub_sock,
        &build_publish5_with_props("ta68/qos/1", 7, 1, false, &[], b"q1"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(
        (head >> 1) & 0x03,
        1,
        "QoS 1 delivery carries QoS 1 fixed header bits"
    );
    let m1 = parse_publish5(head, &body);
    assert_ne!(m1.packet_id, 0);
    assert_eq!(m1.payload, b"q1");
    send(&mut sub_sock, &ack(0x40, m1.packet_id)).await;

    // QoS 2
    send(
        &mut pub_sock,
        &build_publish5_with_props("ta68/qos/2", 8, 2, false, &[], b"q2"),
    )
    .await;
    let (rhead, _) = recv(&mut pub_sock).await;
    assert_eq!(rhead, 0x50);
    send(&mut pub_sock, &ack(0x62, 8)).await;
    let (chead, _) = recv(&mut pub_sock).await;
    assert_eq!(chead, 0x70);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(
        (head >> 1) & 0x03,
        2,
        "QoS 2 delivery carries QoS 2 fixed header bits"
    );
    let m2 = parse_publish5(head, &body);
    assert_ne!(m2.packet_id, 0);
    assert_eq!(m2.payload, b"q2");
    send(&mut sub_sock, &ack(0x50, m2.packet_id)).await;
    let (rel_head, _) = recv(&mut sub_sock).await;
    assert_eq!(rel_head, 0x62);
    send(&mut sub_sock, &ack(0x70, m2.packet_id)).await;

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
