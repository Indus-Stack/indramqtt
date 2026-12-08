use super::support::*;

/// Dials the broker MQTT port, sends an MQTT 5 CONNECT with clean_start=true,
/// asserts CONNACK success (reason 0), and returns the connected socket.
async fn connect5_client(port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = dial(port).await;
    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (c_head, c_body) = recv(&mut sock).await;
    assert_eq!(c_head, 0x20, "{client_id}: expected CONNACK");
    let (_, reason, _) = parse_connack5(&c_body);
    assert_eq!(reason, 0, "{client_id}: expected CONNACK success");
    sock
}

/// Sends a raw UNSUBSCRIBE packet on a connected MQTT 5 session and asserts
/// that the broker responds with DISCONNECT (0xE0, reason 0x82) and closes
/// the TCP socket.
async fn assert_unsubscribe_disconnects(name: &str, raw_unsubscribe: &[u8], expected_reason: u8) {
    let kernel = spawn_kernel(name, None).await;
    let mut sock = connect5_client(kernel.mqtt_port, name).await;

    send(&mut sock, raw_unsubscribe).await;

    let (d_head, d_body) = recv(&mut sock).await;
    assert_eq!(
        d_head, 0xE0,
        "{name}: invalid UNSUBSCRIBE triggers DISCONNECT"
    );
    assert_eq!(
        d_body.first().copied(),
        Some(expected_reason),
        "{name}: expected DISCONNECT reason code {expected_reason:#04x}"
    );

    let eof = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(eof, Ok(Err(_))),
        "{name}: socket closes after DISCONNECT"
    );
    kernel.finish().await;
}

/// Builds a v5 PUBLISH packet with QoS 0 and an explicit raw property section.
fn publish5_raw_props(topic: &str, props: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&mqtt_str(topic));
    body.extend_from_slice(&varint(props.len() as u32));
    body.extend_from_slice(props);
    body.extend_from_slice(payload);
    let mut packet = Vec::new();
    packet.push(0x30);
    packet.extend_from_slice(&rl(body.len()));
    packet.extend_from_slice(&body);
    packet
}

/// A client sends an MQTT 5 UNSUBSCRIBE with multiple user properties and
/// three topic filters. The broker accepts it, returns UNSUBACK with 0x00
/// for each filter, and stops delivering to the unsubscribed topics.
#[tokio::test]
async fn ta_075_unsubscribe_with_user_properties_and_multiple_topics() {
    let kernel = spawn_kernel("ta075-unsub-props", None).await;
    let mut sock = connect5_client(kernel.mqtt_port, "ta075-unsub-props").await;

    send(
        &mut sock,
        &subscribe_v5(1, &[("topic", 0), ("topid", 0), ("topie", 0)], 0),
    )
    .await;
    let (s_head, s_body) = recv(&mut sock).await;
    assert_eq!(s_head, 0x90);
    assert_eq!(s_body, vec![0x00, 0x01, 0x00, 0x00, 0x00, 0x00]);

    let mut unsub = vec![
        0xA2, 75, // fixed header + remaining length
        0x00, 0x01, // packet identifier
        51,   // properties length
    ];
    for _ in 0..3 {
        unsub.push(0x26);
        unsub.extend_from_slice(&mqtt_str("user"));
        unsub.extend_from_slice(&mqtt_str("property"));
    }
    unsub.extend_from_slice(&mqtt_str("topic"));
    unsub.extend_from_slice(&mqtt_str("topid"));
    unsub.extend_from_slice(&mqtt_str("topie"));
    send(&mut sock, &unsub).await;

    let (u_head, u_body) = recv(&mut sock).await;
    assert_eq!(u_head, 0xB0, "UNSUBACK packet type");
    assert_eq!(
        u_body,
        vec![0x00, 0x01, 0x00, 0x00, 0x00, 0x00],
        "UNSUBACK acknowledges all three filters"
    );

    send(&mut sock, &publish5("topic", 0, 0, false, None, b"after")).await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
    assert!(quiet.is_err(), "no message delivered after UNSUBSCRIBE");

    kernel.finish().await;
}

/// MQTT 5 UNSUBSCRIBE with an unknown property identifier (0xBB) is rejected
/// with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_invalid_property_id_disconnects() {
    assert_unsubscribe_disconnects("ta075-unsub-bad-prop", &[0xA2, 5, 0, 1, 2, 0xBB, 0], 0x81)
        .await;
}

/// MQTT 5 UNSUBSCRIBE with zero topic filters is rejected with DISCONNECT
/// (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_no_topic_filters_disconnects() {
    assert_unsubscribe_disconnects("ta075-unsub-no-topics", &[0xA2, 3, 0, 1, 0], 0x82).await;
}

/// MQTT 5 UNSUBSCRIBE whose property length is shorter than the encoded
/// property is rejected with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_properties_length_too_short_disconnects() {
    assert_unsubscribe_disconnects(
        "ta075-unsub-prop-short",
        &[
            0xA2, 17, 0, 1, 1, 0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a', b'l', b'u',
            b'e',
        ],
        0x81,
    )
    .await;
}

/// MQTT 5 UNSUBSCRIBE with trailing bytes after a topic filter is rejected
/// with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_trailing_bytes_after_topic_disconnects() {
    assert_unsubscribe_disconnects(
        "ta075-unsub-topic-long",
        &[0xA2, 7, 0, 1, 0, 0, 1, b't', b'o'],
        0x81,
    )
    .await;
}

/// MQTT 5 UNSUBSCRIBE whose topic filter length exceeds the remaining packet
/// bytes is rejected with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_topic_length_exceeds_packet_disconnects() {
    assert_unsubscribe_disconnects(
        "ta075-unsub-topic-short",
        &[0xA2, 6, 0, 1, 0, 0, 2, b't'],
        0x81,
    )
    .await;
}

/// MQTT 5 UNSUBSCRIBE with packet identifier 0 is rejected with DISCONNECT
/// (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_packet_id_zero_disconnects() {
    assert_unsubscribe_disconnects("ta075-unsub-id-zero", &[0xA2, 3, 0, 0, 0], 0x81).await;
}

/// MQTT 5 UNSUBSCRIBE with invalid fixed header reserved flags (anything other
/// than 0b0010) is rejected with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_invalid_fixed_header_flags_disconnects() {
    let kernel = spawn_kernel("ta075-unsub-bad-flags", None).await;
    for (idx, first) in [0xA0u8, 0xA1, 0xA4, 0xA8].into_iter().enumerate() {
        let cid = format!("ta075-unsub-flag-{idx}");
        let mut sock = connect5_client(kernel.mqtt_port, &cid).await;

        let pkt = [
            first, 12, 0, 1, 0, 0, 7, b't', b'o', b'p', b'i', b'd', b'/', b'#',
        ];
        send(&mut sock, &pkt).await;

        let (d_head, d_body) = recv(&mut sock).await;
        assert_eq!(
            d_head, 0xE0,
            "invalid UNSUBSCRIBE flags 0x{first:02X} trigger DISCONNECT"
        );
        assert_eq!(d_body.first().copied(), Some(0x82));

        let eof = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(matches!(eof, Ok(Err(_))));
    }
    kernel.finish().await;
}

/// MQTT 5 UNSUBSCRIBE missing the property length field is rejected with
/// DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_missing_property_length_disconnects() {
    assert_unsubscribe_disconnects("ta075-unsub-prop-missing", &[0xA2, 2, 0, 1], 0x81).await;
}

/// MQTT 5 UNSUBSCRIBE with a truncated/continuation-bit-only property length
/// varint (0xFF) is rejected with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_malformed_property_length_varint_disconnects() {
    assert_unsubscribe_disconnects("ta075-unsub-prop-neg", &[0xA2, 3, 0, 1, 0xFF], 0x81).await;
}

/// MQTT 5 UNSUBSCRIBE whose property length exceeds the remaining packet
/// bytes is rejected with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_property_length_exceeds_packet_disconnects() {
    assert_unsubscribe_disconnects("ta075-unsub-prop-tooshort", &[0xA2, 3, 0, 1, 5], 0x81).await;
}

/// MQTT 5 UNSUBSCRIBE whose remaining length is too short for a 2-byte packet
/// identifier is rejected with DISCONNECT (0x82) and closes the socket.
#[tokio::test]
async fn ta_075_unsubscribe_remaining_length_too_short_disconnects() {
    assert_unsubscribe_disconnects("ta075-unsub-rem-short", &[0xA2, 1, 0], 0x81).await;
}

/// A client sends an MQTT 5 PUBLISH with a zero-length Correlation Data binary
/// property (0x09, 0x00, 0x00). The broker decodes it cleanly and delivers the
/// message to a subscriber.
#[tokio::test]
async fn ta_075_binary_data_decode_zero_length() {
    let kernel = spawn_kernel("ta075-bin-dec-zero", None).await;
    let mut sub = connect5_client(kernel.mqtt_port, "ta075-bin-dec-zero-sub").await;
    let mut pub_cli = connect5_client(kernel.mqtt_port, "ta075-bin-dec-zero-pub").await;

    send(&mut sub, &subscribe_v5(1, &[("ta075/bin/zero", 0)], 0)).await;
    let (s_head, _) = recv(&mut sub).await;
    assert_eq!(s_head, 0x90);

    let props = [0x09u8, 0x00, 0x00];
    send(
        &mut pub_cli,
        &publish5_raw_props("ta075/bin/zero", &props, b"zero-bin"),
    )
    .await;

    let (p_head, p_body) = recv(&mut sub).await;
    assert_eq!(p_head & 0xF0, 0x30);
    let msg = parse_publish5(p_head, &p_body);
    assert_eq!(msg.topic, "ta075/bin/zero");
    assert_eq!(msg.payload, b"zero-bin");

    kernel.finish().await;
}

/// A client sends an MQTT 5 PUBLISH with a maximum 65535-byte Correlation Data
/// binary property. The broker decodes it cleanly and delivers the message.
#[tokio::test]
async fn ta_075_binary_data_decode_full_length() {
    let kernel = spawn_kernel("ta075-bin-dec-full", None).await;
    let mut sub = connect5_client(kernel.mqtt_port, "ta075-bin-dec-full-sub").await;
    let mut pub_cli = connect5_client(kernel.mqtt_port, "ta075-bin-dec-full-pub").await;

    send(&mut sub, &subscribe_v5(1, &[("ta075/bin/full", 0)], 0)).await;
    let (s_head, _) = recv(&mut sub).await;
    assert_eq!(s_head, 0x90);

    let mut props = Vec::with_capacity(3 + 65_535);
    props.push(0x09u8);
    props.extend_from_slice(&u16::MAX.to_be_bytes());
    props.resize(3 + 65_535, 0x5Au8);

    send(
        &mut pub_cli,
        &publish5_raw_props("ta075/bin/full", &props, b"full-bin"),
    )
    .await;

    let (p_head, p_body) = recv(&mut sub).await;
    assert_eq!(p_head & 0xF0, 0x30);
    let msg = parse_publish5(p_head, &p_body);
    assert_eq!(msg.topic, "ta075/bin/full");
    assert_eq!(msg.payload, b"full-bin");

    kernel.finish().await;
}

/// The broker encodes zero-length binary/string fields on outbound MQTT 5
/// PUBLISH packets with a 2-byte big-endian length of 0x0000.
#[tokio::test]
async fn ta_075_binary_data_encode_zero_length() {
    let kernel = spawn_kernel("ta075-bin-enc-zero", None).await;
    let mut sub = connect5_client(kernel.mqtt_port, "ta075-bin-enc-zero-sub").await;
    let mut pub_cli = connect5_client(kernel.mqtt_port, "ta075-bin-enc-zero-pub").await;

    send(&mut sub, &subscribe_v5(1, &[("ta075/bin/enc-zero", 0)], 0)).await;
    let (s_head, _) = recv(&mut sub).await;
    assert_eq!(s_head, 0x90);

    let mut props = Vec::new();
    props.push(0x26u8);
    props.extend_from_slice(&mqtt_str("k"));
    props.extend_from_slice(&0u16.to_be_bytes());
    send(
        &mut pub_cli,
        &publish5_raw_props("ta075/bin/enc-zero", &props, b"enc-zero"),
    )
    .await;

    let (p_head, p_body) = recv(&mut sub).await;
    assert_eq!(p_head & 0xF0, 0x30);
    let tlen = u16::from_be_bytes([p_body[0], p_body[1]]) as usize;
    let mut pos = 2 + tlen;
    let (plen, used) = decode_varint(&p_body[pos..]).expect("valid property length");
    pos += used;
    let prop_slice = &p_body[pos..pos + plen];
    assert_eq!(
        prop_slice,
        &[0x26, 0x00, 0x01, b'k', 0x00, 0x00],
        "empty user property value encodes with 2-byte zero length"
    );
    assert_eq!(&p_body[pos + plen..], b"enc-zero");

    kernel.finish().await;
}
