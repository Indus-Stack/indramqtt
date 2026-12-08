use super::support::*;

const ACK_KINDS: [u8; 4] = [0x40, 0x50, 0x62, 0x70];

async fn connect_v5_ok(sock: &mut tokio::net::TcpStream, client_id: &str) {
    send(sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head & 0xF0, 0x20, "expected CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "expected CONNACK success");
}

async fn assert_ping_alive(sock: &mut tokio::net::TcpStream, label: &str) {
    send(sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0xD0, "{label}: expected PINGRESP");
    assert!(body.is_empty(), "{label}: PINGRESP must have empty body");
}

async fn assert_malformed_ack_rejected(
    kernel_port: u16,
    prefix: &str,
    build_packet: impl Fn(u8) -> Vec<u8>,
) {
    for (idx, &kind) in ACK_KINDS.iter().enumerate() {
        let mut sock = dial(kernel_port).await;
        connect_v5_ok(&mut sock, &format!("{prefix}-{idx}")).await;
        let pkt = build_packet(kind);
        send(&mut sock, &pkt).await;

        let (head, body) = recv(&mut sock).await;
        assert_eq!(
            head, 0xE0,
            "{prefix} kind {kind:#04x}: malformed ack must trigger DISCONNECT"
        );
        assert_eq!(
            body.first().copied(),
            Some(0x81),
            "{prefix} kind {kind:#04x}: DISCONNECT reason must be 0x81"
        );

        let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
        assert!(
            closed.is_err() || matches!(&closed, Ok(Err(_))),
            "{prefix} kind {kind:#04x}: socket must close after DISCONNECT"
        );
    }
}

/// An MQTT 5 acknowledgement with packet identifier 0 is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if packet identifier 0 is accepted.
#[tokio::test]
async fn ta_062_ack_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta062-ack-zero-id", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-zero-id", |kind| {
        vec![kind, 0x04, 0x00, 0x00, 0x00, 0x00]
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement with a 1-byte packet identifier is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if a truncated packet identifier is accepted.
#[tokio::test]
async fn ta_062_ack_one_byte_packet_id_rejected() {
    let kernel = spawn_kernel("ta062-ack-1b-id", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-1b-id", |kind| {
        vec![kind, 0x01, 0x00]
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement with a disallowed property (0x15) is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if disallowed properties are accepted.
#[tokio::test]
async fn ta_062_ack_disallowed_property_rejected() {
    let kernel = spawn_kernel("ta062-ack-bad-prop", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-bad-prop", |kind| {
        vec![kind, 0x08, 0x00, 0x05, 0x00, 0x04, 0x15, 0x00, 0x01, b'x']
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement whose property length exceeds remaining body bytes is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if over-declared property length is accepted.
#[tokio::test]
async fn ta_062_ack_incorrect_property_length_rejected() {
    let kernel = spawn_kernel("ta062-ack-inc-plen", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-inc-plen", |kind| {
        vec![
            kind, 13, 0, 5, 0x00, 15, 0x1F, 0, 8, b's', b'u', b'c', b'c', b'e', b's',
        ]
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement whose property length equals total remaining length is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if property length equal to remaining length is accepted.
#[tokio::test]
async fn ta_062_ack_property_length_eq_remaining_rejected() {
    let kernel = spawn_kernel("ta062-ack-plen-eq", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-plen-eq", |kind| {
        vec![
            kind, 10, 0, 5, 0x00, 10, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's',
        ]
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement whose property length cuts off a string property is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if truncated property section is accepted.
#[tokio::test]
async fn ta_062_ack_property_length_gt_property_bytes_rejected() {
    let kernel = spawn_kernel("ta062-ack-plen-gt", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-plen-gt", |kind| {
        vec![
            kind, 14, 0, 5, 0x00, 9, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's',
        ]
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement with a too-short remaining and property length is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if a truncated reason string property is accepted.
#[tokio::test]
async fn ta_062_ack_property_length_too_short_rejected() {
    let kernel = spawn_kernel("ta062-ack-plen-short", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-plen-short", |kind| {
        vec![
            kind, 12, 0, 5, 0x00, 8, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e',
        ]
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement with an incorrect user property key length is rejected with DISCONNECT 0x82.
/// Fails on `assert_eq!(head, 0xE0, ...)` if mismatched user property key length is accepted.
#[tokio::test]
async fn ta_062_ack_user_property_bad_key_length_rejected() {
    let kernel = spawn_kernel("ta062-ack-up-keylen", None).await;
    assert_malformed_ack_rejected(kernel.mqtt_port, "ta062-up-keylen", |kind| {
        vec![
            kind, 28, 0, 5, 0x00, 24, 0x1F, 0, 7, b's', b'u', b'c', b'c', b'e', b's', b's', 0x26,
            0, 4, b't', b'e', b's', b't', b'2', 0, 5, b'v', b'a', b'l', b'u', b'e',
        ]
    })
    .await;
    kernel.finish().await;
}

/// An MQTT 5 minimal 2-byte PUBACK (packet identifier only) is accepted and keeps the session alive.
/// Fails on `assert_eq!(head, 0xD0, ...)` if the broker rejects a 2-byte v5 PUBACK.
#[tokio::test]
async fn ta_062_puback_minimal_two_bytes_accepted() {
    let kernel = spawn_kernel("ta062-puback-min", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    connect_v5_ok(&mut sock, "ta062-puback-min").await;

    send(&mut sock, &[0x40, 0x02, 0x00, 0x05]).await;
    assert_ping_alive(&mut sock, "minimal 2-byte PUBACK").await;
    kernel.finish().await;
}

/// An MQTT 5 PUBACK with packet identifier and reason code 0x10 (no properties) is accepted.
/// Fails on `assert_eq!(head, 0xD0, ...)` if a 3-byte v5 PUBACK without property length is rejected.
#[tokio::test]
async fn ta_062_puback_without_properties_accepted() {
    let kernel = spawn_kernel("ta062-puback-noprop", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    connect_v5_ok(&mut sock, "ta062-puback-noprop").await;

    send(&mut sock, &[0x40, 0x03, 0x00, 0x05, 0x10]).await;
    assert_ping_alive(&mut sock, "3-byte PUBACK without properties").await;
    kernel.finish().await;
}

/// An MQTT 5 PUBACK with packet identifier, reason code 0x00, and 0 property length is accepted.
/// Fails on `assert_eq!(head, 0xD0, ...)` if a 4-byte v5 PUBACK is rejected.
#[tokio::test]
async fn ta_062_puback_minimal_with_reason_code_accepted() {
    let kernel = spawn_kernel("ta062-puback-rc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    connect_v5_ok(&mut sock, "ta062-puback-rc").await;

    send(&mut sock, &[0x40, 0x04, 0x00, 0x05, 0x00, 0x00]).await;
    assert_ping_alive(&mut sock, "4-byte PUBACK with reason code").await;
    kernel.finish().await;
}

/// An incomplete MQTT 5 acknowledgement body waits for remaining bytes and succeeds once completed.
/// Fails if the broker disconnects prematurely or fails to process the completed packet.
#[tokio::test]
async fn ta_062_ack_not_enough_bytes_waits_then_completes() {
    let kernel = spawn_kernel("ta062-ack-partial", None).await;
    for (idx, &kind) in ACK_KINDS.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        connect_v5_ok(&mut sock, &format!("ta062-partial-{idx}")).await;

        send(&mut sock, &[kind, 0x02, 0x00]).await;
        let waiting = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
        assert!(
            waiting.is_err(),
            "kind {kind:#04x}: partial ack must wait for remaining bytes without disconnecting"
        );

        send(&mut sock, &[0x05, 0xC0, 0x00]).await;
        if kind == 0x62 {
            let (head, _) = recv(&mut sock).await;
            assert_eq!(head, 0x70, "PUBREL triggers PUBCOMP before PINGRESP");
        }
        let (head, body) = recv(&mut sock).await;
        assert_eq!(
            head, 0xD0,
            "kind {kind:#04x}: PINGRESP after completing ack"
        );
        assert!(body.is_empty());
    }
    kernel.finish().await;
}

/// An incomplete MQTT 5 acknowledgement fixed-header varint waits for remaining bytes and succeeds once completed.
/// Fails if the broker disconnects prematurely or fails to process the completed packet.
#[tokio::test]
async fn ta_062_ack_incomplete_fixed_header_waits_then_completes() {
    let kernel = spawn_kernel("ta062-ack-fh-partial", None).await;
    for (idx, &kind) in ACK_KINDS.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        connect_v5_ok(&mut sock, &format!("ta062-fh-partial-{idx}")).await;

        send(&mut sock, &[kind, 0x80]).await;
        let waiting = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
        assert!(
            waiting.is_err(),
            "kind {kind:#04x}: incomplete fixed header must wait without disconnecting"
        );

        let mut rest = vec![
            0x01, 0x00, 0x05, 0x00, 124, 0x26, 0x00, 0x01, b'k', 0x00, 118,
        ];
        rest.extend_from_slice(&[b'a'; 118]);
        rest.extend_from_slice(&[0xC0, 0x00]);
        send(&mut sock, &rest).await;
        if kind == 0x62 {
            let (head, _) = recv(&mut sock).await;
            assert_eq!(head, 0x70, "PUBREL triggers PUBCOMP before PINGRESP");
        }
        let (head, body) = recv(&mut sock).await;
        assert_eq!(
            head, 0xD0,
            "kind {kind:#04x}: PINGRESP after completing fixed header and body"
        );
        assert!(body.is_empty());
    }
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement with remaining length 0xFF 0x00 (127) and fewer than 127 body bytes stays open waiting.
/// Fails if the broker emits a packet or closes the connection before the declared bytes arrive.
#[tokio::test]
async fn ta_062_ack_long_remaining_length_keeps_socket_open() {
    let kernel = spawn_kernel("ta062-ack-long-rl", None).await;
    for (idx, &kind) in ACK_KINDS.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        connect_v5_ok(&mut sock, &format!("ta062-long-rl-{idx}")).await;

        let pkt = vec![
            kind, 0x80, 0x01, 0x00, 0x05, 0x00, 10, 0x1F, 0x00, 7, b's', b'u', b'c', b'c', b'e',
            b's', b's',
        ];
        send(&mut sock, &pkt).await;
        let waiting = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
        assert!(
            waiting.is_err(),
            "kind {kind:#04x}: incomplete 127-byte frame must keep socket open without reply"
        );
    }
    kernel.finish().await;
}

/// An MQTT 5 acknowledgement with remaining length 0xFF 0x00 (127) and multi-byte property length stays open waiting.
/// Fails if the broker emits a packet or closes the connection before the declared bytes arrive.
#[tokio::test]
async fn ta_062_ack_long_remaining_and_property_length_keeps_socket_open() {
    let kernel = spawn_kernel("ta062-ack-long-rl-pl", None).await;
    for (idx, &kind) in ACK_KINDS.iter().enumerate() {
        let mut sock = dial(kernel.mqtt_port).await;
        connect_v5_ok(&mut sock, &format!("ta062-long-rl-pl-{idx}")).await;

        let pkt = vec![
            kind, 0x80, 0x01, 0x00, 0x05, 0x00, 0xFD, 0x01, 0x1F, 0x00, 7, b's', b'u', b'c', b'c',
            b'e', b's', b's',
        ];
        send(&mut sock, &pkt).await;
        let waiting = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
        assert!(
            waiting.is_err(),
            "kind {kind:#04x}: incomplete 127-byte frame with multi-byte prop len must keep socket open"
        );
    }
    kernel.finish().await;
}
