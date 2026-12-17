use super::support::*;

/// Builds an MQTT 3.1 CONNECT packet with custom connect flags.
fn connect31_with_flags(client_id: &str, flags: u8, keepalive: u16) -> Vec<u8> {
    let mut rest = vec![0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, flags];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 3.1.1 CONNECT packet with custom connect flags.
fn connect311_with_flags(client_id: &str, flags: u8, keepalive: u16) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, flags];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// An MQTT 3.1 malformed CONNECT closes the socket without CONNACK.
/// When the broker keeps the socket open or sends a packet,
/// `assert!(matches!(closed, Ok(Err(_))), "malformed MQTT 3.1 CONNECT closes socket without CONNACK")` fails.
#[tokio::test]
async fn ta_076_mqtt_3_1_malformed_connect_closes_without_connack() {
    let kernel = spawn_kernel("ta076-v31-malformed", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Will flag set with Will QoS 3 (0x1E) is malformed in MQTT 3.1 (DF-32: reserved bit 0 is tolerated on v3.1).
    send(&mut sock, &connect31_with_flags("ta76-v31-mal", 0x1E, 60)).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "malformed MQTT 3.1 CONNECT closes socket without CONNACK"
    );
    kernel.finish().await;
}

/// An MQTT 3.1 CONNECT protocol error closes the socket without CONNACK.
/// When the broker keeps the socket open or sends a packet,
/// `assert!(matches!(closed, Ok(Err(_))), "MQTT 3.1 CONNECT protocol error closes socket without CONNACK")` fails.
#[tokio::test]
async fn ta_076_mqtt_3_1_protocol_error_closes_without_connack() {
    let kernel = spawn_kernel("ta076-v31-proto-err", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Password flag (0x40) without username flag (0x80) is a protocol error.
    let mut rest = vec![0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x42];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta76-v31-pe"));
    rest.extend_from_slice(&mqtt_str("secret"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "MQTT 3.1 CONNECT protocol error closes socket without CONNACK"
    );
    kernel.finish().await;
}

/// An MQTT 3.1 CONNECT with an invalid client identifier gets CONNACK 2 and closes.
/// When the broker sends another return code,
/// `assert_eq!(code, 2, "MQTT 3.1 invalid client id returns CONNACK 2")` fails.
#[tokio::test]
async fn ta_076_mqtt_3_1_invalid_client_id_sends_connack_2_and_closes() {
    let kernel = spawn_kernel("ta076-v31-bad-cid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Empty client id with clean session false (0x00) is rejected with code 2.
    send(&mut sock, &connect31_with_flags("", 0x00, 60)).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false on refusal");
    assert_eq!(code, 2, "MQTT 3.1 invalid client id returns CONNACK 2");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker closes socket after MQTT 3.1 refusal CONNACK"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 malformed CONNECT closes the socket without CONNACK.
/// When the broker keeps the socket open or sends a packet,
/// `assert!(matches!(closed, Ok(Err(_))), "malformed MQTT 3.1.1 CONNECT closes socket without CONNACK")` fails.
#[tokio::test]
async fn ta_076_mqtt_3_1_1_malformed_connect_closes_without_connack() {
    let kernel = spawn_kernel("ta076-v311-malformed", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Reserved connect flag bit 0 set is malformed in MQTT 3.1.1.
    send(&mut sock, &connect311_with_flags("ta76-v311-mal", 0x03, 60)).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "malformed MQTT 3.1.1 CONNECT closes socket without CONNACK"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 CONNECT protocol error closes the socket without CONNACK.
/// When the broker keeps the socket open or sends a packet,
/// `assert!(matches!(closed, Ok(Err(_))), "MQTT 3.1.1 CONNECT protocol error closes socket without CONNACK")` fails.
#[tokio::test]
async fn ta_076_mqtt_3_1_1_protocol_error_closes_without_connack() {
    let kernel = spawn_kernel("ta076-v311-proto-err", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Password flag (0x40) without username flag (0x80) is a protocol error.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x42];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta76-v311-pe"));
    rest.extend_from_slice(&mqtt_str("secret"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "MQTT 3.1.1 CONNECT protocol error closes socket without CONNACK"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 CONNECT with an invalid client identifier gets CONNACK 2 and closes.
/// When the broker sends another return code,
/// `assert_eq!(code, 2, "MQTT 3.1.1 invalid client id returns CONNACK 2")` fails.
#[tokio::test]
async fn ta_076_mqtt_3_1_1_invalid_client_id_sends_connack_2_and_closes() {
    let kernel = spawn_kernel("ta076-v311-bad-cid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Empty client id with clean session false (0x00) is rejected with code 2.
    send(&mut sock, &connect311_with_flags("", 0x00, 60)).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false on refusal");
    assert_eq!(code, 2, "MQTT 3.1.1 invalid client id returns CONNACK 2");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker closes socket after MQTT 3.1.1 refusal CONNACK"
    );
    kernel.finish().await;
}

/// A CONNECT with an unknown protocol name closes the socket without CONNACK.
/// When the broker keeps the socket open or sends a packet,
/// `assert!(matches!(closed, Ok(Err(_))), "unknown protocol closes socket without CONNACK")` fails.
#[tokio::test]
async fn ta_076_no_protocol_version_closes_without_connack() {
    let kernel = spawn_kernel("ta076-no-proto", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![0x00, 0x04, b'X', b'Q', b'T', b'T', 0x04, 0x02];
    rest.extend_from_slice(&60u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta76-no-proto-cli"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "unknown protocol closes socket without CONNACK"
    );
    kernel.finish().await;
}

/// A valid MQTT 5 CONNECT receives CONNACK with reason code 0 and stays open.
/// When the broker refuses the connection or closes the socket,
/// `assert_eq!(head, 0xD0, "PINGRESP confirms connection stays active after CONNACK")` fails.
#[tokio::test]
async fn ta_076_connack_success() {
    let kernel = spawn_kernel("ta076-connack-ok", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta76-ok-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert!(body.len() >= 3, "MQTT 5 CONNACK includes properties length");
    assert_eq!(body[0], 0x00, "clean start yields session present 0");
    assert_eq!(body[1], 0x00, "CONNACK reason code is SUCCESS");

    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "PINGRESP confirms connection stays active after CONNACK"
    );
    assert!(body.is_empty(), "PINGRESP has empty body");
    kernel.finish().await;
}
