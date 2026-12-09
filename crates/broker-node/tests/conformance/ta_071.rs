use super::support::*;

async fn connect_v5(port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = dial(port).await;
    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code, _) = parse_connack5(&body);
    assert_eq!(code, 0, "CONNACK reason code is 0");
    sock
}

async fn assert_disconnect_0x81_and_close(sock: &mut tokio::net::TcpStream, label: &str) {
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0xE0, "{label}: broker sends DISCONNECT");
    assert_eq!(body, vec![0x81], "{label}: DISCONNECT reason code is 0x81");
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "{label}: broker closes socket after DISCONNECT"
    );
}

/// An MQTT 5 client sends PUBREL with reason code 0x00 and zero-length properties.
/// The broker decodes the packet and replies with PUBCOMP.
#[tokio::test]
async fn ta_071_pubrel_v5_reason_code_and_zero_properties() {
    let kernel = spawn_kernel("ta071-prel-rc0", None).await;
    let mut sock = connect_v5(kernel.mqtt_port, "ta71-prel-rc0").await;

    send(&mut sock, &[0x62, 0x04, 0x00, 0x05, 0x00, 0x00]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "broker replies with PUBCOMP");
    assert_eq!(
        body,
        vec![0x00, 0x05, 0x92],
        "PUBCOMP carries packet id 5 and reason code 0x92"
    );
    kernel.finish().await;
}

/// An MQTT 5 client sends PUBREL with a non-zero reason code and no property length byte.
/// The broker decodes the packet and replies with PUBCOMP.
#[tokio::test]
async fn ta_071_pubrel_v5_reason_code_without_properties() {
    let kernel = spawn_kernel("ta071-prel-noprop", None).await;
    let mut sock = connect_v5(kernel.mqtt_port, "ta71-prel-noprop").await;

    send(&mut sock, &[0x62, 0x03, 0x00, 0x05, 0x92]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "broker replies with PUBCOMP");
    assert_eq!(
        body,
        vec![0x00, 0x05, 0x92],
        "PUBCOMP carries packet id 5 and reason code 0x92"
    );
    kernel.finish().await;
}

/// An MQTT 5 subscriber acknowledges a QoS 2 message with PUBREC.
/// The broker sends PUBREL and omits the success reason code and property length.
#[tokio::test]
async fn ta_071_pubrel_v5_omits_success_reason_and_properties() {
    let kernel = spawn_kernel("ta071-prel-omit", None).await;
    let topic = "ta71/q2/omit";
    let mut sub = connect_v5(kernel.mqtt_port, "ta71-prel-omit-sub").await;
    send(&mut sub, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90, "broker sends SUBACK");

    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta71-prel-omit-pub").await;
    send(&mut pub_sock, &publish5(topic, 7, 2, false, None, b"omit")).await;
    let (rhead, rbody) = recv(&mut pub_sock).await;
    assert_eq!(rhead, 0x50, "broker sends PUBREC");
    assert_eq!(&rbody[..2], &[0x00, 0x07]);
    send(&mut pub_sock, &ack(0x62, 7)).await;
    let (chead, _) = recv(&mut pub_sock).await;
    assert_eq!(chead, 0x70, "broker sends PUBCOMP");

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30, "subscriber receives PUBLISH");
    let delivered = parse_publish5(dhead, &dbody);
    send(&mut sub, &ack(0x50, delivered.packet_id)).await;

    let (rel_head, rel_body) = recv(&mut sub).await;
    assert_eq!(rel_head, 0x62, "PUBREL fixed header is 0x62");
    assert_eq!(
        rel_body,
        delivered.packet_id.to_be_bytes().to_vec(),
        "PUBREL omits success reason code and property length"
    );

    send(&mut sub, &ack(0x70, delivered.packet_id)).await;
    kernel.finish().await;
}

/// An MQTT 5 client sends incomplete PUBREL frames or frames with unfinished remaining length.
/// The broker waits for the missing bytes without replying or closing the socket.
#[tokio::test]
async fn ta_071_pubrel_incomplete_frames_wait_without_reply() {
    let kernel = spawn_kernel("ta071-prel-inc", None).await;

    let cases: [(&str, &[u8]); 3] = [
        ("incomplete-varint-header", &[0x62, 0x80]),
        (
            "unfinished-remaining-length",
            &[
                0x62, 0x80, 0x01, 0x00, 0x05, 0x00, 10, 0x1F, 0x00, 7, b's', b'u', b'c', b'c',
                b'e', b's', b's',
            ],
        ),
        (
            "unfinished-remaining-length-and-prop",
            &[
                0x62, 0x80, 0x01, 0x00, 0x05, 0x00, 0xFD, 0x01, 0x1F, 0x00, 7, b's', b'u', b'c',
                b'c', b'e', b's', b's',
            ],
        ),
    ];

    for (idx, (label, bytes)) in cases.iter().enumerate() {
        let mut sock = connect_v5(kernel.mqtt_port, &format!("ta71-inc-{idx}")).await;
        send(&mut sock, bytes).await;
        let wait = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
        assert!(wait.is_err(), "{label}: broker waits without reply");
    }

    let mut sock = connect_v5(kernel.mqtt_port, "ta71-inc-partial").await;
    send(&mut sock, &[0x62, 0x02, 0x00]).await;
    let wait = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
    assert!(wait.is_err(), "partial body waits without reply");

    send(&mut sock, &[0x05]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "completing partial PUBREL yields PUBCOMP");
    assert_eq!(body, vec![0x00, 0x05, 0x92]);

    kernel.finish().await;
}

/// An MQTT 5 client sends acknowledgement packets with malformed property lengths or strings.
/// The broker sends DISCONNECT 0x82 and closes the socket for each packet type.
#[tokio::test]
async fn ta_071_ack_malformed_properties_disconnect_and_close() {
    let kernel = spawn_kernel("ta071-ack-badprop", None).await;
    let ack_heads: [(&str, u8); 4] = [
        ("puback", 0x40),
        ("pubrec", 0x50),
        ("pubrel", 0x62),
        ("pubcomp", 0x70),
    ];

    let bodies: [(&str, &[u8]); 6] = [
        (
            "incorrect-property-length",
            &[
                13, 0x00, 0x05, 0x00, 15, 0x1C, 0x00, 8, b's', b'u', b'c', b'c', b'e', b's', b's',
                b's',
            ],
        ),
        (
            "property-length-eq-packet-length",
            &[
                10, 0x00, 0x05, 0x00, 10, 0x1C, 0x00, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
            ],
        ),
        (
            "property-length-gt-packet-length",
            &[
                14, 0x00, 0x05, 0x00, 15, 0x1C, 0x00, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
            ],
        ),
        (
            "property-length-too-short",
            &[
                12, 0x00, 0x05, 0x00, 8, 0x1C, 0x00, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
            ],
        ),
        (
            "user-prop-key-length-gt-actual",
            &[
                18, 0x00, 0x05, 0x00, 14, 0x26, 0x00, 5, b't', b'e', b's', b't', 0x00, 5, b'v',
                b'a', b'l', b'u', b'e',
            ],
        ),
        (
            "user-prop-key-length-lt-actual",
            &[
                17, 0x00, 0x05, 0x00, 13, 0x26, 0x00, 4, b't', b'e', b's', 0x00, 5, b'v', b'a',
                b'l', b'u', b'e',
            ],
        ),
    ];

    for (kind_name, first_byte) in ack_heads {
        for (case_name, rest) in bodies {
            let id = format!("ta71-{kind_name}-{case_name}");
            let mut sock = connect_v5(kernel.mqtt_port, &id).await;
            let mut packet = Vec::with_capacity(1 + rest.len());
            packet.push(first_byte);
            packet.extend_from_slice(rest);
            send(&mut sock, &packet).await;
            assert_disconnect_0x81_and_close(&mut sock, &id).await;
        }
    }

    kernel.finish().await;
}
