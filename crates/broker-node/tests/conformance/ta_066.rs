use super::support::*;

async fn connect_v5_client(port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = dial(port).await;
    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = tokio::time::timeout(STEP, recv(&mut sock))
        .await
        .expect("CONNACK wait timed out");
    assert_eq!(head & 0xF0, 0x20, "expected CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "expected CONNACK reason 0");
    sock
}

async fn subscribe_v5_topic(
    port: u16,
    client_id: &str,
    topic: &str,
    qos: u8,
) -> tokio::net::TcpStream {
    let mut sock = connect_v5_client(port, client_id).await;
    send(&mut sock, &subscribe_v5(1, &[(topic, qos)], 0)).await;
    let (head, body) = tokio::time::timeout(STEP, recv(&mut sock))
        .await
        .expect("SUBACK wait timed out");
    assert_eq!(head & 0xF0, 0x90, "expected SUBACK");
    assert_eq!(
        u16::from_be_bytes([body[0], body[1]]),
        1,
        "SUBACK packet id"
    );
    sock
}

async fn assert_publish_rejected(name: &str, client_id: &str, packet: &[u8], expected_reason: u8) {
    let kernel = spawn_kernel(name, None).await;
    let mut sock = connect_v5_client(kernel.mqtt_port, client_id).await;
    send(&mut sock, packet).await;

    let (disc_head, disc_body) = tokio::time::timeout(STEP, recv(&mut sock))
        .await
        .expect("DISCONNECT wait timed out");
    assert_eq!(disc_head, 0xE0, "expected DISCONNECT on invalid packet");
    assert_eq!(
        disc_body[0], expected_reason,
        "expected DISCONNECT reason {expected_reason:#04x}"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "expected socket close after DISCONNECT"
    );
    kernel.finish().await;
}

async fn assert_malformed_publish_rejected(name: &str, client_id: &str, packet: &[u8]) {
    assert_publish_rejected(name, client_id, packet, 0x81).await;
}

fn publish_payload_format_prop(body: &[u8], qos: u8) -> Option<u8> {
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2 + topic_len;
    if qos > 0 {
        pos += 2;
    }
    let (props_len, used) = decode_varint(&body[pos..])?;
    pos += used;
    let props = &body[pos..pos + props_len];
    let mut i = 0;
    while i < props.len() {
        let (id, id_len) = decode_varint(&props[i..])?;
        i += id_len;
        match id {
            1 => return Some(props[i]),
            2 | 17 | 24 | 39 => i += 4,
            19 | 33 | 34 | 35 => i += 2,
            11 => {
                let (_, vlen) = decode_varint(&props[i..])?;
                i += vlen;
            }
            3 | 8 | 18 | 21 | 26 | 28 | 31 => {
                let slen = u16::from_be_bytes([props[i], props[i + 1]]) as usize;
                i += 2 + slen;
            }
            9 | 22 => {
                let blen = u16::from_be_bytes([props[i], props[i + 1]]) as usize;
                i += 2 + blen;
            }
            38 => {
                let klen = u16::from_be_bytes([props[i], props[i + 1]]) as usize;
                i += 2 + klen;
                let vlen = u16::from_be_bytes([props[i], props[i + 1]]) as usize;
                i += 2 + vlen;
            }
            23 | 25 | 36 | 37 | 40 | 41 | 42 => i += 1,
            _ => return None,
        }
    }
    None
}

/// PUBLISH with non-UTF-8 content type property is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_invalid_content_type_utf8_rejected() {
    let packet = [
        0x30, 15, 0, 5, b't', b'o', b'p', b'i', b'c', 7, 0x03, 0, 4, b't', b'e', b'x', 0xFF,
    ];
    assert_malformed_publish_rejected("ta066-inv-ct", "ta066-inv-ct-cli", &packet).await;
}

/// Packet with reserved type 0 is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_invalid_message_type_rejected() {
    let packet = [0x00, 5, 0, 0, 2, 0x01, 0];
    assert_malformed_publish_rejected("ta066-inv-type", "ta066-inv-type-cli", &packet).await;
}

/// PUBLISH with payload format indicator > 1 is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_invalid_payload_format_indicator_rejected() {
    let packet = [0x31, 10, 0, 5, b't', b'o', b'p', b'i', b'c', 2, 0x01, 3];
    assert_malformed_publish_rejected("ta066-inv-pfi", "ta066-inv-pfi-cli", &packet).await;
}

/// PUBLISH with truncated payload format indicator property is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_payload_format_indicator_too_short_rejected() {
    let packet = [0x31, 9, 0, 5, b't', b'o', b'p', b'i', b'c', 1, 0x01];
    assert_malformed_publish_rejected("ta066-short-pfi", "ta066-short-pfi-cli", &packet).await;
}

/// PUBLISH with unknown property identifier is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_invalid_property_identifier_rejected() {
    let packet = [
        0x30, 13, 0, 5, b't', b'o', b'p', b'i', b'c', 5, 0x05, 0, 3, 0x01, 0,
    ];
    assert_malformed_publish_rejected("ta066-inv-prop", "ta066-inv-prop-cli", &packet).await;
}

/// PUBLISH with truncated user property string is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_truncated_user_property_rejected() {
    let packet = [0x30, 11, 0, 5, b't', b'o', b'p', b'i', b'c', 3, 0x26, 0, 4];
    assert_malformed_publish_rejected("ta066-trunc-up", "ta066-trunc-up-cli", &packet).await;
}

/// PUBLISH with truncated content type string is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_truncated_content_type_rejected() {
    let packet = [0x30, 11, 0, 5, b't', b'o', b'p', b'i', b'c', 3, 0x03, 0, 4];
    assert_malformed_publish_rejected("ta066-trunc-ct", "ta066-trunc-ct-cli", &packet).await;
}

/// PUBLISH with duplicate message expiry interval property is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_duplicate_message_expiry_rejected() {
    let packet = [
        0x31, 21, 0, 5, b't', b'o', b'p', b'i', b'c', 12, 0x01, 1, 0x02, 0, 0, 0, 10, 0x02, 0, 0,
        0, 10, 0x00,
    ];
    assert_publish_rejected("ta066-dup-exp", "ta066-dup-exp-cli", &packet, 0x82).await;
}

/// PUBLISH with truncated message expiry interval property is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_message_expiry_too_short_rejected() {
    let packet = [
        0x31, 13, 0, 5, b't', b'o', b'p', b'i', b'c', 4, 0x01, 1, 0x02, 0, 0x00,
    ];
    assert_malformed_publish_rejected("ta066-short-exp", "ta066-short-exp-cli", &packet).await;
}

/// PUBLISH with invalid multi-byte property identifier is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_negative_property_identifier_rejected() {
    let packet = [
        0x30, 13, 0, 5, b't', b'o', b'p', b'i', b'c', 5, 0xFF, 0, 3, 0x01, 0,
    ];
    assert_malformed_publish_rejected("ta066-neg-prop", "ta066-neg-prop-cli", &packet).await;
}

/// QoS 2 PUBLISH missing packet identifier is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_qos2_missing_packet_identifier_rejected() {
    let packet = [0x34, 8, 0, 5, b't', b'o', b'p', b'i', b'c', 0];
    assert_malformed_publish_rejected("ta066-qos2-nopid", "ta066-qos2-nopid-cli", &packet).await;
}

/// QoS 2 PUBLISH with packet identifier 0 is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_qos2_zero_packet_identifier_rejected() {
    let packet = [
        0x34, 23, 0, 5, b't', b'o', b'p', b'i', b'c', 0, 0, 13, 0x08, 0, 8, b'r', b'e', b's', b'p',
        b'o', b'n', b's', b'e', 0x01, 0,
    ];
    assert_malformed_publish_rejected("ta066-qos2-zpid", "ta066-qos2-zpid-cli", &packet).await;
}

/// PUBLISH with duplicate payload format indicator property is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_duplicate_payload_format_indicator_rejected() {
    let packet = [
        0x31, 13, 0, 5, b't', b'o', b'p', b'i', b'c', 4, 0x01, 0, 0x01, 0, 0x00,
    ];
    assert_publish_rejected("ta066-dup-pfi", "ta066-dup-pfi-cli", &packet, 0x82).await;
}

/// PUBLISH with incomplete properties length varint is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_properties_length_incomplete_rejected() {
    let packet = [0x30, 8, 0, 5, b't', b'o', b'p', b'i', b'c', 0xFF];
    assert_malformed_publish_rejected("ta066-neg-plen", "ta066-neg-plen-cli", &packet).await;
}

/// PUBLISH with properties length exceeding remaining bytes is rejected with DISCONNECT 0x82.
#[tokio::test]
async fn ta_066_publish_properties_length_too_long_rejected() {
    let packet = [0x30, 10, 0, 5, b't', b'o', b'p', b'i', b'c', 3, 0x01, 0];
    assert_malformed_publish_rejected("ta066-long-plen", "ta066-long-plen-cli", &packet).await;
}

/// Minimal MQTT 5 QoS 0 PUBLISH with empty properties and no payload delivers to subscriber.
#[tokio::test]
async fn ta_066_publish_minimal_delivers_to_subscriber() {
    let kernel = spawn_kernel("ta066-min", None).await;
    let mut sub = subscribe_v5_topic(kernel.mqtt_port, "ta066-min-sub", "t", 0).await;
    let mut pub_sock = connect_v5_client(kernel.mqtt_port, "ta066-min-pub").await;

    let packet = [0x30, 4, 0, 1, b't', 0];
    send(&mut pub_sock, &packet).await;

    let (head, body) = tokio::time::timeout(STEP, recv(&mut sub))
        .await
        .expect("PUBLISH wait timed out");
    assert_eq!(head & 0xF0, 0x30, "expected PUBLISH");
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "t");
    assert!(msg.payload.is_empty());
    kernel.finish().await;
}

/// MQTT 5 PUBLISH with no payload and UTF-8 payload format indicator delivers empty payload.
#[tokio::test]
async fn ta_066_publish_no_payload_delivers_empty_payload() {
    let kernel = spawn_kernel("ta066-nopay", None).await;
    let mut sub = subscribe_v5_topic(kernel.mqtt_port, "ta066-nopay-sub", "topic", 0).await;
    let mut pub_sock = connect_v5_client(kernel.mqtt_port, "ta066-nopay-pub").await;

    let packet = [0x31, 10, 0, 5, b't', b'o', b'p', b'i', b'c', 2, 0x01, 1];
    send(&mut pub_sock, &packet).await;

    let (head, body) = tokio::time::timeout(STEP, recv(&mut sub))
        .await
        .expect("PUBLISH wait timed out");
    assert_eq!(head & 0xF0, 0x30, "expected PUBLISH");
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "topic");
    assert!(msg.payload.is_empty());
    kernel.finish().await;
}

/// MQTT 5 QoS 0 PUBLISH with properties omits packet identifier on the wire.
#[tokio::test]
async fn ta_066_publish_qos0_omits_packet_identifier() {
    let kernel = spawn_kernel("ta066-qos0-pid", None).await;
    let mut sub = subscribe_v5_topic(kernel.mqtt_port, "ta066-qos0-sub", "topic", 0).await;
    let mut pub_sock = connect_v5_client(kernel.mqtt_port, "ta066-qos0-pub").await;

    let packet = [
        0x30, 21, 0, 5, b't', b'o', b'p', b'i', b'c', 13, 0x08, 0, 8, b'r', b'e', b's', b'p', b'o',
        b'n', b's', b'e', 0x01, 0,
    ];
    send(&mut pub_sock, &packet).await;

    let (head, body) = tokio::time::timeout(STEP, recv(&mut sub))
        .await
        .expect("PUBLISH wait timed out");
    assert_eq!(head & 0xF0, 0x30, "expected PUBLISH");
    assert_eq!((head >> 1) & 0x03, 0, "expected QoS 0");
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "topic");
    assert_eq!(msg.packet_id, 0);
    kernel.finish().await;
}

/// MQTT 5 QoS 2 PUBLISH with packet identifier 12 completes handshake and delivers.
#[tokio::test]
async fn ta_066_publish_qos2_with_packet_identifier_delivers() {
    let kernel = spawn_kernel("ta066-qos2-pid", None).await;
    let mut sub = subscribe_v5_topic(kernel.mqtt_port, "ta066-qos2-sub", "topic", 2).await;
    let mut pub_sock = connect_v5_client(kernel.mqtt_port, "ta066-qos2-pub").await;

    let packet = [
        0x34, 23, 0, 5, b't', b'o', b'p', b'i', b'c', 0, 12, 13, 0x08, 0, 8, b'r', b'e', b's',
        b'p', b'o', b'n', b's', b'e', 0x01, 0,
    ];
    send(&mut pub_sock, &packet).await;

    let (rec_head, rec_body) = tokio::time::timeout(STEP, recv(&mut pub_sock))
        .await
        .expect("PUBREC wait timed out");
    assert_eq!(rec_head & 0xF0, 0x50, "expected PUBREC");
    assert_eq!(u16::from_be_bytes([rec_body[0], rec_body[1]]), 12);

    send(&mut pub_sock, &ack(0x62, 12)).await;
    let (comp_head, comp_body) = tokio::time::timeout(STEP, recv(&mut pub_sock))
        .await
        .expect("PUBCOMP wait timed out");
    assert_eq!(comp_head & 0xF0, 0x70, "expected PUBCOMP");
    assert_eq!(u16::from_be_bytes([comp_body[0], comp_body[1]]), 12);

    let (head, body) = tokio::time::timeout(STEP, recv(&mut sub))
        .await
        .expect("PUBLISH wait timed out");
    assert_eq!(head & 0xF0, 0x30, "expected PUBLISH");
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "topic");
    assert_ne!(msg.packet_id, 0);
    kernel.finish().await;
}

/// MQTT 5 PUBLISH with UTF-8 payload format indicator delivers UTF-8 payload and indicator.
#[tokio::test]
async fn ta_066_publish_payload_format_indicator_utf8_delivers() {
    let kernel = spawn_kernel("ta066-utf8-pfi", None).await;
    let mut sub = subscribe_v5_topic(kernel.mqtt_port, "ta066-utf8-sub", "topic", 0).await;
    let mut pub_sock = connect_v5_client(kernel.mqtt_port, "ta066-utf8-pub").await;

    let packet = [
        0x31, 17, 0, 5, b't', b'o', b'p', b'i', b'c', 2, 0x01, 1, 0xE4, 0xBD, 0xA0, 0x20, 0xE5,
        0xA5, 0xBD,
    ];
    send(&mut pub_sock, &packet).await;

    let (head, body) = tokio::time::timeout(STEP, recv(&mut sub))
        .await
        .expect("PUBLISH wait timed out");
    assert_eq!(head & 0xF0, 0x30, "expected PUBLISH");
    assert_eq!(publish_payload_format_prop(&body, 0), Some(1));
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "topic");
    assert_eq!(msg.payload, "你 好".as_bytes());
    kernel.finish().await;
}
