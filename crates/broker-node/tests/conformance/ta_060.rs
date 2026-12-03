use super::support::*;

async fn assert_malformed_disconnect_rejected(name: &str, packet: &[u8]) {
    let kernel = spawn_kernel(name, None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5(name, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "expected CONNACK");
    let (_, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0, "expected CONNACK success");

    send(&mut sock, packet).await;

    let (disc_head, disc_body) = recv(&mut sock).await;
    assert_eq!(
        disc_head & 0xF0,
        0xE0,
        "broker must send DISCONNECT on malformed DISCONNECT"
    );
    assert_eq!(
        disc_body.first().copied(),
        Some(0x82),
        "DISCONNECT reason code must be 0x82"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker must close socket after DISCONNECT 0x82"
    );
    kernel.finish().await;
}

/// A connected MQTT 5 client sends DISCONNECT with a user property key shorter than its declared length.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_user_property_key_too_short_rejected() {
    let packet = [
        0xE0, 15, 0x00, 13, 0x26, 0, 4, b't', b'e', b's', 0, 5, b'v', b'a', b'l', b'u', b'e',
    ];
    assert_malformed_disconnect_rejected("ta060-up-key-short", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with a truncated user property missing the key length and value.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_user_property_too_short_rejected() {
    let packet = [0xE0, 4, 0x00, 2, 0x26, 0];
    assert_malformed_disconnect_rejected("ta060-up-short", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with invalid UTF-8 (0xFF) in a user property value.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_user_property_value_invalid_utf8_rejected() {
    let packet = [
        0xE0, 16, 0x00, 14, 0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a', b'l', b'u', 0xFF,
    ];
    assert_malformed_disconnect_rejected("ta060-up-val-utf8", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with a user property value shorter than its declared length.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_user_property_value_too_short_rejected() {
    let packet = [
        0xE0, 15, 0x00, 13, 0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a', b'l', b'u',
    ];
    assert_malformed_disconnect_rejected("ta060-up-val-short", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with an unknown property identifier.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_invalid_property_identifier_rejected() {
    let packet = [0xE0, 4, 0x00, 2, 0xFF, 100];
    assert_malformed_disconnect_rejected("ta060-inv-prop-id", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT carrying trailing payload bytes after properties.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_with_payload_rejected() {
    let packet = [0xE0, 12, 0x00, 5, 0x11, 0, 0, 0, 100, 1, 2, 3, 4, 5];
    assert_malformed_disconnect_rejected("ta060-payload", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with a null character (U+0000) in Reason String.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_reason_string_null_char_rejected() {
    let packet = [
        0xE0, 11, 0x00, 9, 0x1F, 0, 6, b'r', b'e', b'a', b's', b'o', 0,
    ];
    assert_malformed_disconnect_rejected("ta060-rs-null", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with an incomplete Reason String length prefix.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_reason_string_not_enough_bytes_rejected() {
    let packet = [0xE0, 4, 0x00, 2, 0x1F, 3];
    assert_malformed_disconnect_rejected("ta060-rs-nobytes", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with a Reason String shorter than its declared length.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_reason_string_too_short_rejected() {
    let packet = [0xE0, 7, 0x00, 5, 0x1F, 0, 3, b'r', b'e'];
    assert_malformed_disconnect_rejected("ta060-rs-short", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with a null character (U+0000) in Server Reference.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_server_reference_null_char_rejected() {
    let packet = [0xE0, 8, 0x00, 6, 0x1C, 0, 3, b'r', b'e', 0];
    assert_malformed_disconnect_rejected("ta060-sr-null", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with an incomplete Server Reference length prefix.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_server_reference_not_enough_bytes_rejected() {
    let packet = [0xE0, 4, 0x00, 2, 0x1C, 3];
    assert_malformed_disconnect_rejected("ta060-sr-nobytes", &packet).await;
}

/// A connected MQTT 5 client sends DISCONNECT with a Server Reference shorter than its declared length.
/// The broker sends DISCONNECT 0x82 and closes the socket.
#[tokio::test]
async fn ta_060_disconnect_server_reference_too_short_rejected() {
    let packet = [0xE0, 7, 0x00, 5, 0x1C, 0, 3, b'r', b'e'];
    assert_malformed_disconnect_rejected("ta060-sr-short", &packet).await;
}
