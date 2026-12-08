use super::support::*;

/// An outbound MQTT 5 PUBREL with success reason code and no properties omits
/// both the reason code and the property length byte, leaving only the 2-byte
/// packet identifier.
/// When the broker includes a redundant success reason code or property length,
/// `assert_eq!(rel_body, delivered.packet_id.to_be_bytes().to_vec(), "outbound MQTT 5 PUBREL omits success reason code and property length")` fails.
#[tokio::test]
async fn ta_072_pubrel_v5_omits_success_reason_code() {
    let kernel = spawn_kernel("ta072-pubrel-omit", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta72-pubrel-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20, "subscriber receives CONNACK");
    assert_eq!(parse_connack5(&body).1, 0);

    let topic = "ta72/pubrel/omit";
    send(&mut sub, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (s_head, s_body) = recv(&mut sub).await;
    assert_eq!(s_head, 0x90, "subscriber receives SUBACK");
    assert_eq!(s_body[3], 2, "subscription granted QoS 2");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta72-pubrel-pub", true, 60, 0)).await;
    let (p_head, p_body) = recv(&mut pub_sock).await;
    assert_eq!(p_head, 0x20, "publisher receives CONNACK");
    assert_eq!(parse_connack5(&p_body).1, 0);

    let pub_pid = 14u16;
    send(
        &mut pub_sock,
        &publish5(topic, pub_pid, 2, false, None, b"qos2-omit-test"),
    )
    .await;
    let (rec_head, rec_body) = recv(&mut pub_sock).await;
    assert_eq!(rec_head, 0x50, "publisher receives PUBREC");
    assert_eq!(u16::from_be_bytes([rec_body[0], rec_body[1]]), pub_pid);

    send(&mut pub_sock, &ack(0x62, pub_pid)).await;
    let (comp_head, comp_body) = recv(&mut pub_sock).await;
    assert_eq!(comp_head, 0x70, "publisher receives PUBCOMP");
    assert_eq!(u16::from_be_bytes([comp_body[0], comp_body[1]]), pub_pid);

    let (deliv_head, deliv_body) = recv(&mut sub).await;
    assert_eq!(deliv_head & 0xF0, 0x30, "subscriber receives PUBLISH");
    let delivered = parse_publish5(deliv_head, &deliv_body);
    assert_eq!((deliv_head >> 1) & 0x03, 2, "delivered QoS is 2");

    send(&mut sub, &ack(0x50, delivered.packet_id)).await;
    let (rel_head, rel_body) = recv(&mut sub).await;
    assert_eq!(rel_head, 0x62, "broker sends outbound PUBREL");
    assert_eq!(
        rel_body,
        delivered.packet_id.to_be_bytes().to_vec(),
        "outbound MQTT 5 PUBREL omits success reason code and property length"
    );

    send(&mut sub, &ack(0x70, delivered.packet_id)).await;
    kernel.finish().await;
}

/// An MQTT 5 SUBSCRIBE packet carrying malformed user properties (invalid UTF-8
/// in key or value, declared key length overrunning into a NUL byte, or a
/// truncated user property header) is rejected with DISCONNECT (0x82) and
/// closes the socket.
/// When the broker accepts malformed user properties,
/// `assert_eq!(d_head, 0xE0, "{label}: malformed SUBSCRIBE triggers DISCONNECT")` fails.
#[tokio::test]
async fn ta_072_subscribe_user_property_malformed_closes_socket() {
    let kernel = spawn_kernel("ta072-sub-mal-uprop", None).await;

    let cases: &[(&str, &[u8])] = &[
        (
            "key-invalid-utf8",
            &[
                0x82, 17, 0x00, 0x01, 14, 0x26, 0x00, 0x04, b't', b'e', b's', 0xFF, 0x00, 0x05,
                b'v', b'a', b'l', b'u', b'e',
            ],
        ),
        (
            "key-length-overruns-into-null",
            &[
                0x82, 16, 0x00, 0x01, 13, 0x26, 0x00, 0x04, b't', b'e', b's', 0x00, 0x05, b'v',
                b'a', b'l', b'u', b'e',
            ],
        ),
        (
            "truncated-user-property-header",
            &[0x82, 5, 0x00, 0x01, 2, 0x26, 0x00],
        ),
        (
            "value-invalid-utf8",
            &[
                0x82, 17, 0x00, 0x01, 14, 0x26, 0x00, 0x04, b't', b'e', b's', b't', 0x00, 0x05,
                b'v', b'a', b'l', b'u', 0xFF,
            ],
        ),
    ];

    for (idx, (label, packet)) in cases.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        send(
            &mut sock,
            &connect5(&format!("ta72-sub-mal-{idx}"), true, 60, 0),
        )
        .await;
        let (c_head, c_body) = recv(&mut sock).await;
        assert_eq!(c_head, 0x20, "{label}: CONNACK received");
        assert_eq!(parse_connack5(&c_body).1, 0, "{label}: CONNACK accepted");

        send(&mut sock, packet).await;
        let (d_head, d_body) = recv(&mut sock).await;
        assert_eq!(
            d_head, 0xE0,
            "{label}: malformed SUBSCRIBE triggers DISCONNECT"
        );
        assert_eq!(
            d_body,
            vec![0x81],
            "{label}: DISCONNECT carries malformed packet 0x81"
        );
        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            matches!(closed, Ok(Err(_))),
            "{label}: socket closes after DISCONNECT"
        );
    }

    kernel.finish().await;
}
