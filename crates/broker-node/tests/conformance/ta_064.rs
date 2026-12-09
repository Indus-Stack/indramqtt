use std::time::Duration;

use super::support::*;

/// An MQTT 5 client sends a minimal PUBCOMP packet with only the packet
/// identifier (no reason code, no properties). The broker accepts it and
/// keeps the connection open.
#[tokio::test]
async fn ta_064_mqtt5_pubcomp_decode_minimal_packet() {
    let kernel = spawn_kernel("ta064-min", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta064-min-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0);

    // Minimal PUBCOMP: fixed header 0x70, remaining length 2, packet_id 5.
    send(&mut sock, &[0x70, 0x02, 0x00, 0x05]).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, pbody) = recv(&mut sock).await;
    assert_eq!(
        (phead, pbody),
        (0xD0, vec![]),
        "broker keeps connection open after minimal PUBCOMP"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends a PUBCOMP packet carrying a reason code and an
/// empty property section (property length 0). The broker accepts it and
/// keeps the connection open.
#[tokio::test]
async fn ta_064_mqtt5_pubcomp_decode_with_reason_code_and_empty_props() {
    let kernel = spawn_kernel("ta064-rc-empty", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta064-rc-empty-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0);

    // PUBCOMP: packet_id 5, reason code 0x00 (Success), property length 0.
    send(&mut sock, &[0x70, 0x04, 0x00, 0x05, 0x00, 0x00]).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, pbody) = recv(&mut sock).await;
    assert_eq!(
        (phead, pbody),
        (0xD0, vec![]),
        "broker keeps connection open after PUBCOMP with reason code and zero properties"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends a PUBCOMP packet carrying a non-zero reason code
/// without a property length byte. The broker accepts it and keeps the
/// connection open.
#[tokio::test]
async fn ta_064_mqtt5_pubcomp_decode_reason_code_without_properties() {
    let kernel = spawn_kernel("ta064-rc-noprop", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta064-rc-noprop-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0);

    // PUBCOMP: packet_id 5, reason code 0x92 (Packet Identifier not found), no properties.
    send(&mut sock, &[0x70, 0x03, 0x00, 0x05, 0x92]).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, pbody) = recv(&mut sock).await;
    assert_eq!(
        (phead, pbody),
        (0xD0, vec![]),
        "broker keeps connection open after PUBCOMP without property length"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends a PUBCOMP whose fixed header remaining-length
/// varint is split across two writes. The broker waits for the remaining
/// bytes without closing and accepts the packet once completed.
#[tokio::test]
async fn ta_064_mqtt5_pubcomp_split_fixed_header_waits_and_accepts() {
    let kernel = spawn_kernel("ta064-split-fh", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta064-split-fh-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0);

    // First byte of a minimal 2-byte remaining-length varint encoding 128 (0x80, 0x01).
    send(&mut sock, &[0x70, 0x80]).await;
    let pending =
        tokio::time::timeout(Duration::from_millis(150), read_mqtt_packet(&mut sock)).await;
    assert!(
        pending.is_err(),
        "broker waits for remaining fixed header bytes without disconnecting"
    );

    // Complete the varint (0x01) and 128-byte PUBCOMP body:
    // packet_id (2) + reason 0x00 (1) + prop_len 124 (1) + Reason String 0x1F (1) + len 121 (2) + 121 bytes = 128.
    let mut tail = vec![0x01, 0x00, 0x05, 0x00, 124, 0x1F, 0x00, 121];
    tail.extend(std::iter::repeat_n(b'a', 121));
    send(&mut sock, &tail).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, pbody) = recv(&mut sock).await;
    assert_eq!(
        (phead, pbody),
        (0xD0, vec![]),
        "broker accepts PUBCOMP once split fixed header completes"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends PUBCOMP packets with non-zero reserved fixed
/// header flags (bits 0..3). The broker responds with DISCONNECT 0x82 and
/// closes the socket.
#[tokio::test]
async fn ta_064_mqtt5_pubcomp_invalid_fixed_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta064-bad-flags", None).await;

    for (idx, first) in [0x71u8, 0x72, 0x74, 0x78].into_iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        let cid = format!("ta064-bad-flags-{idx}");
        send(&mut sock, &connect5(&cid, true, 60, 0)).await;
        let (head, body) = recv(&mut sock).await;
        assert_eq!(head, 0x20, "broker sends CONNACK");
        assert_eq!(parse_connack5(&body).1, 0);

        let pkt = [first, 0x08, 0x00, 0x05, 0x00, 0x04, 0x1F, 0x00, 0x01, b'x'];
        send(&mut sock, &pkt).await;

        let (d_head, d_body) = recv(&mut sock).await;
        assert_eq!(
            d_head, 0xE0,
            "invalid PUBCOMP flags {first:#04x} triggers DISCONNECT"
        );
        assert_eq!(
            d_body,
            vec![0x82],
            "invalid PUBCOMP flags {first:#04x} sends protocol error 0x82"
        );
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "broker closes socket after protocol error on flags {first:#04x}"
        );
    }
    kernel.finish().await;
}

/// Table-driven raw-byte validation across all four acknowledgement packet
/// types (PUBACK, PUBREC, PUBREL, PUBCOMP): truncated bodies, oversized
/// varints, mismatched property lengths, and malformed user properties all
/// trigger DISCONNECT 0x82 and close the socket.
#[tokio::test]
async fn ta_064_mqtt5_ack_malformed_table_closes_socket() {
    let kernel = spawn_kernel("ta064-ack-mal", None).await;

    let ack_headers: [(&str, u8); 4] = [
        ("puback", 0x40),
        ("pubrec", 0x50),
        ("pubrel", 0x62),
        ("pubcomp", 0x70),
    ];

    for (kind_name, first) in ack_headers {
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("truncated_packet_id", vec![first, 0x01, 0x00]),
            (
                "invalid_remaining_length_varint",
                vec![first, 0xFF, 0xFF, 0xFF, 0xFF, 0x00],
            ),
            (
                "invalid_property_length_varint",
                vec![first, 8, 0, 5, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0x00],
            ),
            (
                "incorrect_property_length",
                vec![
                    first, 13, 0, 5, 0x00, 15, 0x1F, 0, 8, b's', b'u', b'c', b'c', b'e', b's',
                    b's', b's',
                ],
            ),
            (
                "property_length_eq_packet_length",
                vec![
                    first, 10, 0, 5, 0x00, 10, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
                ],
            ),
            (
                "property_length_gt_packet_length",
                vec![
                    first, 14, 0, 5, 0x00, 9, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
                ],
            ),
            (
                "property_length_too_short",
                vec![
                    first, 12, 0, 5, 0x00, 8, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
                ],
            ),
            (
                "user_prop_key_len_gt",
                vec![
                    first, 18, 0, 5, 0x00, 14, 0x26, 0, 4, b't', b'e', b's', b't', b'2', 0, 5,
                    b'v', b'a', b'l', b'u', b'e',
                ],
            ),
            (
                "user_prop_key_len_lt",
                vec![
                    first, 17, 0, 5, 0x00, 13, 0x26, 0, 4, b't', b'e', b's', 0, 5, b'v', b'a',
                    b'l', b'u', b'e',
                ],
            ),
            (
                "user_prop_trailing_after_props",
                vec![
                    first, 18, 0, 5, 0x00, 0, 0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a',
                    b'l', b'u', b'e',
                ],
            ),
        ];

        for (case_name, pkt) in cases {
            let mut sock = dial(kernel.mqtt_port).await;
            let cid = format!("ta064-{kind_name}-{case_name}");
            send(&mut sock, &connect5(&cid, true, 60, 0)).await;
            let (head, body) = recv(&mut sock).await;
            assert_eq!(
                head, 0x20,
                "broker sends CONNACK for {kind_name}/{case_name}"
            );
            assert_eq!(parse_connack5(&body).1, 0);

            send(&mut sock, &pkt).await;

            let (d_head, d_body) = recv(&mut sock).await;
            assert_eq!(
                d_head, 0xE0,
                "malformed {kind_name} ({case_name}) triggers DISCONNECT"
            );
            assert_eq!(
                d_body,
                vec![0x81],
                "malformed {kind_name} ({case_name}) sends malformed packet 0x81"
            );
            let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
            assert!(
                matches!(closed, Ok(Err(_))),
                "broker closes socket after protocol error on {kind_name}/{case_name}"
            );
        }
    }
    kernel.finish().await;
}

/// An MQTT 5 client completes a QoS 2 publish flow. The broker sends
/// PUBCOMP with success (0x00) and no properties, omitting both the reason
/// code and the property length byte (2-byte body).
#[tokio::test]
async fn ta_064_mqtt5_pubcomp_encode_omits_success_reason_and_props() {
    let kernel = spawn_kernel("ta064-enc-omit", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta064-enc-omit-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0);

    let pub_pkt = publish5("ta064/pubcomp/omit", 1, 2, false, None, b"payload");
    send(&mut sock, &pub_pkt).await;

    let (r_head, r_body) = recv(&mut sock).await;
    assert_eq!(r_head, 0x50, "broker sends PUBREC");
    assert_eq!(&r_body[..2], &[0x00, 0x01]);

    send(&mut sock, &ack(0x62, 1)).await;

    let (c_head, c_body) = recv(&mut sock).await;
    assert_eq!(c_head, 0x70, "broker sends PUBCOMP");
    assert_eq!(
        c_body,
        vec![0x00, 0x01],
        "MQTT 5 PUBCOMP on success omits reason code and property length"
    );
    kernel.finish().await;
}

/// MQTT 5.0 client sends PUBREL for an unknown packet identifier.
/// Broker replies with PUBCOMP carrying reason code 0x92 (Packet Identifier Not Found).
/// Assertion that fails without the fix: `assert_eq!(body, vec![0x00, 0x2A, 0x92], "PUBCOMP carries non-success reason code 0x92")`.
#[tokio::test]
async fn encode_do_not_omit_non_success_reason_codes() {
    let kernel = spawn_kernel("ta064-pubcomp-92", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta64-pubcomp-92-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    // PUBREL (0x62) for unknown packet id 42 (0x002A)
    send(&mut sock, &[0x62, 0x02, 0x00, 0x2A]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "broker replies with PUBCOMP");
    assert_eq!(
        body,
        vec![0x00, 0x2A, 0x92],
        "PUBCOMP carries non-success reason code 0x92"
    );
    kernel.finish().await;
}
