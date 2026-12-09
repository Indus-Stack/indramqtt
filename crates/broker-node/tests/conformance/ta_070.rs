use super::support::*;

async fn connect_v5_clean(port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = dial(port).await;
    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK reason code is 0");
    sock
}

async fn assert_v5_disconnect_reason(
    sock: &mut tokio::net::TcpStream,
    expected_reason: u8,
    label: &str,
) {
    let (d_head, d_body) = recv(sock).await;
    assert_eq!(d_head, 0xE0, "{label}: broker sends DISCONNECT");
    assert_eq!(
        d_body,
        vec![expected_reason],
        "{label}: DISCONNECT carries expected reason {expected_reason:#04x}"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "{label}: broker closes socket after DISCONNECT"
    );
}

/// An MQTT 5 PUBREL with packet identifier 0 is malformed.
/// The broker sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts packet identifier 0, `assert_eq!(d_head, 0xE0, ...)` fails.
#[tokio::test]
async fn ta_070_pubrel_v5_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta070-rel-pid0", None).await;
    let mut sock = connect_v5_clean(kernel.mqtt_port, "ta070-rel-pid0-cli").await;

    send(&mut sock, &[0x62, 0x04, 0x00, 0x00, 0x00, 0x00]).await;
    assert_v5_disconnect_reason(&mut sock, 0x81, "PUBREL packet id 0").await;

    kernel.finish().await;
}

/// An MQTT 5 PUBREL with a 1-byte truncated packet identifier is malformed.
/// The broker sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts a 1-byte PUBREL, `assert_eq!(d_head, 0xE0, ...)` fails.
#[tokio::test]
async fn ta_070_pubrel_v5_one_byte_packet_id_rejected() {
    let kernel = spawn_kernel("ta070-rel-1byte", None).await;
    let mut sock = connect_v5_clean(kernel.mqtt_port, "ta070-rel-1byte-cli").await;

    send(&mut sock, &[0x62, 0x01, 0x00]).await;
    assert_v5_disconnect_reason(&mut sock, 0x81, "PUBREL 1-byte packet id").await;

    kernel.finish().await;
}

/// An MQTT 5 PUBREC with non-zero reserved fixed header flags is malformed.
/// The broker sends DISCONNECT 0x82 and closes the socket for each flag bit.
/// When the broker accepts invalid PUBREC flags, `assert_eq!(d_head, 0xE0, ...)` fails.
#[tokio::test]
async fn ta_070_pubrec_v5_invalid_fixed_header_flags_rejected() {
    let kernel = spawn_kernel("ta070-rec-flags", None).await;

    for first in [0x51u8, 0x52, 0x54, 0x58] {
        let cid = format!("ta070-rec-flags-{first:02x}");
        let mut sock = connect_v5_clean(kernel.mqtt_port, &cid).await;

        let packet = vec![first, 0x02, 0x00, 0x05];
        send(&mut sock, &packet).await;
        assert_v5_disconnect_reason(&mut sock, 0x82, &format!("PUBREC flags {first:#04x}")).await;
    }

    kernel.finish().await;
}

/// Malformed MQTT 5 acknowledgement packets are rejected across PUBACK, PUBREC, PUBREL, and PUBCOMP.
/// Each case sends DISCONNECT 0x82 and closes the socket.
/// When the broker accepts any malformed acknowledgement, `assert_eq!(d_head, 0xE0, ...)` fails.
#[tokio::test]
async fn ta_070_ack_malformed_table_rejected() {
    let kernel = spawn_kernel("ta070-ack-malformed", None).await;

    let ack_types = [
        ("puback", 0x40u8),
        ("pubrec", 0x50u8),
        ("pubrel", 0x62u8),
        ("pubcomp", 0x70u8),
    ];

    let build_invalid_prop =
        |first: u8| -> Vec<u8> { vec![first, 8, 0, 5, 0, 4, 0x15, 0, 1, b'x'] };

    let build_key_len_lt = |first: u8| -> Vec<u8> {
        let mut p = vec![first, 17, 0, 5, 0, 13];
        p.extend_from_slice(&[0x26, 0, 4]);
        p.extend_from_slice(b"tes");
        p.extend_from_slice(&[0, 5]);
        p.extend_from_slice(b"value");
        p
    };

    let build_trailing_props = |first: u8| -> Vec<u8> {
        let mut p = vec![first, 25, 0, 5, 0, 14];
        p.extend_from_slice(&[0x26, 0, 4]);
        p.extend_from_slice(b"test");
        p.extend_from_slice(&[0, 5]);
        p.extend_from_slice(b"value");
        p.extend_from_slice(&[0x26, 0, 1, b'x', 0, 1, b'y']);
        p
    };

    type AckBuilder = fn(u8) -> Vec<u8>;
    let cases: [(&str, AckBuilder); 3] = [
        ("invalid_property", build_invalid_prop),
        ("user_prop_key_len_lt", build_key_len_lt),
        ("user_prop_trailing_after_props", build_trailing_props),
    ];

    for (case_name, builder) in cases {
        for (ack_name, first) in ack_types {
            let cid = format!("ta070-{case_name}-{ack_name}");
            let mut sock = connect_v5_clean(kernel.mqtt_port, &cid).await;
            let pkt = builder(first);
            send(&mut sock, &pkt).await;
            assert_v5_disconnect_reason(&mut sock, 0x81, &format!("{case_name}/{ack_name}")).await;
        }
    }

    kernel.finish().await;
}

/// An MQTT 5 QoS 2 publish with Success omits the PUBREC reason code and property length.
/// The broker responds with a 2-byte PUBREC body carrying only the packet identifier.
/// When the broker encodes a reason code or property length on success, `assert_eq!(body, ...)` fails.
#[tokio::test]
async fn ta_070_pubrec_v5_success_omits_reason_code_and_property_length() {
    let kernel = spawn_kernel("ta070-rec-omit-all", None).await;
    let mut sock = connect_v5_clean(kernel.mqtt_port, "ta070-rec-omit-all-cli").await;

    send(
        &mut sock,
        &publish5("ta70/omit/all", 1, 2, false, None, b"payload"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "broker responds with PUBREC");
    assert_eq!(
        body,
        vec![0x00, 0x01],
        "success PUBREC omits reason code and property length"
    );

    kernel.finish().await;
}

/// An MQTT 5 QoS 2 publish with Success omits the PUBREC reason code byte.
/// The broker responds with a 2-byte PUBREC body of length 2.
/// When the broker includes the 0x00 reason code byte, `assert_eq!(body.len(), 2, ...)` fails.
#[tokio::test]
async fn ta_070_pubrec_v5_success_omits_reason_code() {
    let kernel = spawn_kernel("ta070-rec-omit-rc", None).await;
    let mut sock = connect_v5_clean(kernel.mqtt_port, "ta070-rec-omit-rc-cli").await;

    send(
        &mut sock,
        &publish5("ta70/omit/rc", 1, 2, false, None, b"payload"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "broker responds with PUBREC");
    assert_eq!(body.len(), 2, "success PUBREC omits reason code");
    assert_eq!(body, vec![0x00, 0x01], "PUBREC carries packet id 1");

    kernel.finish().await;
}
