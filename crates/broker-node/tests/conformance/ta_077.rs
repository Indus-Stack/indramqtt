//! Conformance tests for MQTT PINGREQ fixed header validation (part 77).
//!
//! Proves that the kernel listener rejects PINGREQ packets with invalid
//! fixed header flags over real TCP sockets for both MQTT 3.1.1 and MQTT 5.0.

use super::support::*;

/// An MQTT 3.1.1 client sends a PINGREQ packet with non-zero fixed header flags (0xC1).
/// The broker treats the packet as malformed and closes the socket without reply.
/// When the broker accepts invalid PINGREQ fixed header flags in MQTT 3.1.1,
/// `assert!(matches!(closed, Ok(Err(_))), "PINGREQ with invalid fixed header flags closes MQTT 3.1.1 socket")` is the assertion that fails.
#[tokio::test]
async fn ta_077_pingreq_invalid_header_mqtt311_closes_socket() {
    let kernel = spawn_kernel("ta077-ping-inv-311", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta077-ping-inv-311-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // PINGREQ with reserved flag bit 0 set (0xC1) instead of 0xC0.
    send(&mut sock, &[0xC1, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PINGREQ with invalid fixed header flags closes MQTT 3.1.1 socket"
    );

    kernel.finish().await;
}

/// An MQTT 5.0 client sends a PINGREQ packet with non-zero fixed header flags (0xC1).
/// The broker sends DISCONNECT with reason code 0x82 (Protocol Error) and closes the socket.
/// When the broker accepts invalid PINGREQ fixed header flags in MQTT 5.0,
/// `assert_eq!(head, 0xE0, "broker sends DISCONNECT on invalid PINGREQ flags in MQTT 5.0")` is the assertion that fails.
#[tokio::test]
async fn ta_077_pingreq_invalid_header_mqtt5_disconnects_and_closes() {
    let kernel = spawn_kernel("ta077-ping-inv-5", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta077-ping-inv-5-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "broker sends CONNACK");
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0, "CONNACK reason code is 0");

    // PINGREQ with reserved flag bit 0 set (0xC1) instead of 0xC0.
    send(&mut sock, &[0xC1, 0x00]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "broker sends DISCONNECT on invalid PINGREQ flags in MQTT 5.0"
    );
    assert_eq!(
        body[0], 0x82,
        "DISCONNECT reason code is 0x82 Protocol Error"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT on invalid PINGREQ flags"
    );

    kernel.finish().await;
}
