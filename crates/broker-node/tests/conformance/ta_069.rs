use std::time::Duration;
use tokio::io::AsyncWriteExt;

use super::support::*;

/// Decodes the User Property (0x26) pairs and property section length from an
/// MQTT 5 PUBLISH packet body (after the fixed header).
fn parse_publish5_props_len_and_users(header: u8, body: &[u8]) -> (usize, Vec<(String, String)>) {
    let mut pos = 0usize;
    let topic_len = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
    pos += 2 + topic_len;
    let qos = (header >> 1) & 0x03;
    if qos > 0 {
        pos += 2;
    }
    let (props_len, used) = decode_varint(&body[pos..]).expect("valid publish5 props varint");
    pos += used;
    let props_end = pos + props_len;
    let mut users = Vec::new();
    while pos < props_end {
        let id = body[pos];
        pos += 1;
        match id {
            1 => pos += 1,
            2 => pos += 4,
            11 => {
                let (_, vused) = decode_varint(&body[pos..]).expect("sub id varint");
                pos += vused;
            }
            35 => pos += 2,
            38 => {
                let klen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                let k = String::from_utf8_lossy(&body[pos..pos + klen]).into_owned();
                pos += klen;
                let vlen = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                pos += 2;
                let v = String::from_utf8_lossy(&body[pos..pos + vlen]).into_owned();
                pos += vlen;
                users.push((k, v));
            }
            other => panic!("unexpected publish5 property id {other}"),
        }
    }
    (props_len, users)
}

/// Asserts that the broker rejects a malformed MQTT 5 packet by sending
/// DISCONNECT (0xE0) and closing the socket (or closing directly).
async fn assert_disconnect_and_close(sock: &mut tokio::net::TcpStream, label: &str) {
    let first = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await;
    match first {
        Ok(Ok((head, _))) => {
            assert_eq!(head, 0xE0, "{label}: expected DISCONNECT before close");
            let closed = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await;
            assert!(
                matches!(closed, Ok(Err(_))),
                "{label}: socket closes after DISCONNECT"
            );
        }
        Ok(Err(_)) => {}
        Err(e) => panic!("{label}: timed out waiting for disconnect/close: {e}"),
    }
}

/// An outbound MQTT 5 QoS 1 PUBLISH without a topic alias encodes DUP=0,
/// property length 0, and no Topic Alias property.
/// When the broker adds an unexpected Topic Alias or wrong flags on live QoS 1 delivery,
/// `assert_eq!(props_len, 0, "MQTT 5 PUBLISH without properties encodes property length 0")` is the assertion that fails.
#[tokio::test]
async fn ta_069_publish_v5_without_topic_alias_live_qos1() {
    let kernel = spawn_kernel("ta069-no-alias-live", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta069-no-alias-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub, &subscribe_v5(1, &[("ta69/no-alias/live", 1)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta069-no-alias-pub", true, 60, 0)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta69/no-alias/live", 15, 1, false, None, b""),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x32, "live QoS 1 PUBLISH has DUP=0, QoS=1, RETAIN=0");
    let deliv = parse_publish5(head, &body);
    assert_eq!(deliv.alias, 0, "outbound PUBLISH carries no Topic Alias");
    assert!(deliv.payload.is_empty(), "empty payload preserved");
    let (props_len, users) = parse_publish5_props_len_and_users(head, &body);
    assert_eq!(
        props_len, 0,
        "MQTT 5 PUBLISH without properties encodes property length 0"
    );
    assert!(users.is_empty());

    kernel.finish().await;
}

/// A replayed unacknowledged MQTT 5 QoS 1 PUBLISH without a topic alias
/// encodes DUP=1, property length 0, and no Topic Alias property.
/// When the broker omits DUP=1 or injects a Topic Alias on QoS 1 replay,
/// `assert_eq!(head, 0x3A, "replayed QoS 1 PUBLISH sets DUP=1")` is the assertion that fails.
#[tokio::test]
async fn ta_069_publish_v5_without_topic_alias_dup_replay() {
    let kernel = spawn_kernel("ta069-no-alias-dup", None).await;

    let sub_id = "ta069-no-alias-dup-sub";
    let mut sub = dial(kernel.mqtt_port).await;
    // Session Expiry Interval = 30s so session persists across disconnect.
    send(
        &mut sub,
        &connect5_with_props(sub_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub, &subscribe_v5(1, &[("ta69/no-alias/dup", 1)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta069-no-alias-dup-pub", true, 60, 0),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta69/no-alias/dup", 2, 1, false, None, b""),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    // Receive live QoS 1 delivery and drop without sending PUBACK.
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x32, "initial QoS 1 delivery has DUP=0");
    drop(sub);

    // Reconnect and verify replay has DUP=1, property length 0, and no Topic Alias.
    let mut resume = dial(kernel.mqtt_port).await;
    send(
        &mut resume,
        &connect5_with_props(sub_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert!(present, "resumed session has session_present=true");
    assert_eq!(rc, 0);

    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x3A, "replayed QoS 1 PUBLISH sets DUP=1");
    let deliv = parse_publish5(head, &body);
    assert_eq!(deliv.alias, 0, "replayed PUBLISH carries no Topic Alias");
    assert!(deliv.payload.is_empty());
    let (props_len, _) = parse_publish5_props_len_and_users(head, &body);
    assert_eq!(props_len, 0, "replayed PUBLISH encodes property length 0");

    kernel.finish().await;
}

/// A PUBREC packet with remaining length 1 (truncated packet identifier)
/// is rejected as malformed and closes the socket.
/// When the broker accepts a 1-byte packet identifier,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBREC with 1-byte packet id: socket closes after DISCONNECT")` is the assertion that fails.
#[tokio::test]
async fn ta_069_pubrec_1_byte_packet_id_closes_socket() {
    let kernel = spawn_kernel("ta069-rec-1b-pid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta069-rec-1b-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x50, 0x01, 0x00]).await;
    assert_disconnect_and_close(&mut sock, "PUBREC with 1-byte packet id").await;

    kernel.finish().await;
}

/// An MQTT 5 PUBREC packet with reason code 0x00 and property length 0
/// is accepted and keeps the connection alive.
/// When the broker rejects a minimal PUBREC with reason code and 0 properties,
/// `assert_eq!(head, 0xD0, "PINGRESP confirms connection stays open after PUBREC with reason code")` is the assertion that fails.
#[tokio::test]
async fn ta_069_pubrec_minimal_with_reason_code_accepted() {
    let kernel = spawn_kernel("ta069-rec-min-rc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta069-rec-min-rc-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x50, 0x04, 0x00, 0x05, 0x00, 0x00]).await;
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "PINGRESP confirms connection stays open after PUBREC with reason code"
    );

    kernel.finish().await;
}

/// An MQTT 5 PUBREC packet with a 3-byte body (packet identifier and reason code,
/// omitting property length) is accepted and keeps the connection alive.
/// When the broker rejects a 3-byte PUBREC without property length,
/// `assert_eq!(head, 0xD0, "PINGRESP confirms connection stays open after 3-byte PUBREC")` is the assertion that fails.
#[tokio::test]
async fn ta_069_pubrec_with_reason_code_without_properties_accepted() {
    let kernel = spawn_kernel("ta069-rec-no-props", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta069-rec-no-props-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x50, 0x03, 0x00, 0x05, 0x10]).await;
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "PINGRESP confirms connection stays open after 3-byte PUBREC"
    );

    kernel.finish().await;
}

/// A truncated PUBREC fixed header with continuation bit set in remaining length
/// emits no packet and closes cleanly on EOF without affecting other clients.
/// When the broker crashes or emits a spurious packet on an incomplete fixed header,
/// `assert!(no_reply.is_err(), "incomplete fixed header produces no packet")` is the assertion that fails.
#[tokio::test]
async fn ta_069_pubrec_not_enough_bytes_for_fixed_header() {
    let kernel = spawn_kernel("ta069-rec-fh-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta069-rec-fh-short-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x50, 0x80]).await;
    let no_reply =
        tokio::time::timeout(Duration::from_millis(250), read_mqtt_packet(&mut sock)).await;
    assert!(
        no_reply.is_err(),
        "incomplete fixed header produces no packet"
    );

    let _ = sock.shutdown().await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "truncated fixed header closes cleanly on EOF"
    );

    let mut probe = dial(kernel.mqtt_port).await;
    send(&mut probe, &connect5("ta069-rec-fh-probe", true, 60, 0)).await;
    let (head, _) = recv(&mut probe).await;
    assert_eq!(head, 0x20, "broker remains healthy after truncated header");

    kernel.finish().await;
}

/// Malformed MQTT 5 acknowledgement packets (PUBACK, PUBREC, PUBREL, PUBCOMP)
/// with invalid properties or inconsistent property/packet lengths disconnect and close the socket.
/// When the broker accepts any malformed acknowledgement packet,
/// `assert_disconnect_and_close` panics on timeout or non-DISCONNECT packet.
#[tokio::test]
async fn ta_069_ack_malformed_table_driven() {
    let kernel = spawn_kernel("ta069-ack-malformed", None).await;
    let ack_kinds: [(&str, u8); 4] = [
        ("PUBACK", 0x40),
        ("PUBREC", 0x50),
        ("PUBREL", 0x62),
        ("PUBCOMP", 0x70),
    ];

    for (ack_name, first) in ack_kinds {
        let cases: Vec<(&str, Vec<u8>)> = vec![
            (
                "disallowed property 0x15",
                vec![first, 8, 0, 5, 0, 4, 0x15, 0, 1, b'x'],
            ),
            (
                "incorrect property length exceeding body",
                vec![
                    first, 13, 0, 5, 0, 15, 0x1F, 0, 8, b's', b'u', b'c', b'c', b'e', b's', b's',
                    b's',
                ],
            ),
            (
                "property length equal to remaining length",
                vec![
                    first, 10, 0, 5, 0, 10, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
                ],
            ),
            (
                "property length cutting through reason string",
                vec![
                    first, 14, 0, 5, 0, 9, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
                ],
            ),
            (
                "property length shorter than reason string",
                vec![
                    first, 12, 0, 5, 0, 8, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
                ],
            ),
            (
                "user property key length overrun",
                vec![
                    first, 28, 0, 5, 0, 24, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
                    0x26, 0, 4, b't', b'e', b's', b't', b'2', 0, 5, b'v', b'a', b'l', b'u', b'e',
                ],
            ),
            (
                "five-byte remaining length varint",
                vec![first, 0xFF, 0xFF, 0xFF, 0xFF, 0x01],
            ),
        ];

        for (label, pkt) in cases {
            let mut sock = dial(kernel.mqtt_port).await;
            let cid = format!("ta069-{ack_name}-mal");
            send(&mut sock, &connect5(&cid, true, 60, 0)).await;
            let (head, _) = recv(&mut sock).await;
            assert_eq!(head, 0x20);

            send(&mut sock, &pkt).await;
            assert_disconnect_and_close(&mut sock, &format!("{label} ({ack_name})")).await;
        }
    }

    kernel.finish().await;
}

/// Incomplete MQTT 5 acknowledgement packets (truncated body or overlong remaining length)
/// emit no packet and close cleanly on EOF across PUBACK, PUBREC, PUBREL, and PUBCOMP.
/// When the broker decodes an incomplete acknowledgement packet,
/// `assert!(no_reply.is_err(), "{label} ({ack_name}) produces no packet")` is the assertion that fails.
#[tokio::test]
async fn ta_069_ack_incomplete_table_driven() {
    let kernel = spawn_kernel("ta069-ack-incomplete", None).await;
    let ack_kinds: [(&str, u8); 4] = [
        ("PUBACK", 0x40),
        ("PUBREC", 0x50),
        ("PUBREL", 0x62),
        ("PUBCOMP", 0x70),
    ];

    for (ack_name, first) in ack_kinds {
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("not enough bytes for packet id", vec![first, 2, 0]),
            (
                "incomplete 128-byte remaining length",
                vec![
                    first, 0x80, 0x01, 0, 5, 0, 10, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's',
                    b's',
                ],
            ),
            (
                "incomplete 128-byte remaining length and multi-byte property length",
                vec![
                    first, 0x80, 0x01, 0, 5, 0, 0xFD, 0x01, 0x1F, 0, 7, b's', b'u', b'c', b'c',
                    b'e', b's', b's',
                ],
            ),
        ];

        for (label, pkt) in cases {
            let mut sock = dial(kernel.mqtt_port).await;
            let cid = format!("ta069-{ack_name}-inc");
            send(&mut sock, &connect5(&cid, true, 60, 0)).await;
            let (head, _) = recv(&mut sock).await;
            assert_eq!(head, 0x20);

            send(&mut sock, &pkt).await;
            let no_reply =
                tokio::time::timeout(Duration::from_millis(200), read_mqtt_packet(&mut sock)).await;
            assert!(no_reply.is_err(), "{label} ({ack_name}) produces no packet");

            let _ = sock.shutdown().await;
            let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
            assert!(
                matches!(closed, Ok(Err(_))),
                "{label} ({ack_name}) closes cleanly on EOF"
            );
        }
    }

    kernel.finish().await;
}
