//! Conformance tests for core MQTT frame serialization and packet handling (part 12).
//!
//! Proves that the kernel listener validates MQTT frame structures, packet identifiers,
//! protocol version handling, and acknowledgement flows over real TCP sockets.
//! Verifies malformed will payloads, protocol 5 packets, zero packet identifiers,
//! and ping exchanges.

use super::support::*;

/// Standard test keepalive in seconds.
/// Sockets stay open during test execution.
const KEEP_ALIVE_SECS: u16 = 60;

/// Builds an MQTT 5 DISCONNECT packet with reason code and properties.
fn disconnect5_with_props(reason: u8, props: &[u8]) -> Vec<u8> {
    let mut body = vec![reason];
    body.extend_from_slice(&varint(props.len() as u32));
    body.extend_from_slice(props);

    let mut packet = vec![0xE0];
    packet.extend_from_slice(&rl(body.len()));
    packet.extend_from_slice(&body);
    packet
}

/// Builds an MQTT 5 PUBLISH packet with raw properties.
fn publish5_with_props(
    topic: &str,
    packet_id: u16,
    qos: u8,
    props: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let flags = 0x30 | (qos << 1);
    let mut body = mqtt_str(topic);
    if qos > 0 {
        body.extend_from_slice(&packet_id.to_be_bytes());
    }
    body.extend_from_slice(&varint(props.len() as u32));
    body.extend_from_slice(props);
    body.extend_from_slice(payload);

    let mut packet = vec![flags];
    packet.extend_from_slice(&rl(body.len()));
    packet.extend_from_slice(&body);
    packet
}

/// An incoming CONNECT packet with a malformed Will payload closes the socket.
/// When the broker accepts a truncated Will payload,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with malformed will closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_012_connect_with_malformed_will() {
    let kernel = spawn_kernel("ta-012-malformed-will", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Fixed header 0x10 with MQIsdp protocol version 3 and will flag set.
    // Length prefix indicates 2 payload bytes but only 1 byte is provided.
    let mut rest = vec![0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0xCE];
    rest.extend_from_slice(&KEEP_ALIVE_SECS.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta012-bad-will-cli"));
    rest.extend_from_slice(&mqtt_str("/will"));
    rest.extend_from_slice(&2u16.to_be_bytes());
    rest.push(b'x');

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed will closes socket"
    );

    kernel.finish().await;
}

/// A successful MQTT 5.0 connection receives a CONNACK packet with reason code 0.
/// When the broker fails to answer an MQTT 5.0 connection with CONNACK 0,
/// `assert_eq!(reason, 0, "successful MQTT 5 CONNECT receives CONNACK with reason code 0")` is the assertion that fails.
#[tokio::test]
async fn ta_012_connack_v5() {
    let kernel = spawn_kernel("ta-012-connack5", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5("ta012-connack5-cli", true, KEEP_ALIVE_SECS, 0),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "fixed header 0x20 is CONNACK");
    let (present, reason, _) = parse_connack5(&body);
    assert_eq!(
        reason, 0,
        "successful MQTT 5 CONNECT receives CONNACK with reason code 0"
    );
    assert!(!present, "clean start has session present false");

    kernel.finish().await;
}

/// An MQIsdp 3.1 CONNECT packet with a Will message and credentials is accepted with return code 0.
/// When the broker refuses an MQIsdp connection with Will and credentials,
/// `assert_eq!(body[1], 0, "MQIsdp CONNECT with will is accepted with return code 0")` is the assertion that fails.
#[tokio::test]
async fn ta_012_connect_with_will() {
    let kernel = spawn_kernel("ta-012-connect-will", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0xCE];
    rest.extend_from_slice(&KEEP_ALIVE_SECS.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta012-will-cli"));
    rest.extend_from_slice(&mqtt_str("/ta12/will"));
    rest.extend_from_slice(&(11u16).to_be_bytes());
    rest.extend_from_slice(b"ta12willmsg");
    rest.extend_from_slice(&mqtt_str("test"));
    rest.extend_from_slice(&(6u16).to_be_bytes());
    rest.extend_from_slice(b"public");

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "fixed header is CONNACK 0x20");
    assert_eq!(
        body[1], 0,
        "MQIsdp CONNECT with will is accepted with return code 0"
    );

    kernel.finish().await;
}

/// An incoming MQTT 5.0 DISCONNECT packet carrying properties closes the connection cleanly.
/// When the broker fails to close cleanly on an MQTT 5.0 DISCONNECT with properties,
/// `assert!(matches!(closed, Ok(Err(_))), "socket closes cleanly after MQTT 5 DISCONNECT")` is the assertion that fails.
#[tokio::test]
async fn ta_012_disconnect_v5() {
    let kernel = spawn_kernel("ta-012-disc5", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5("ta012-disc5-cli", true, KEEP_ALIVE_SECS, 0),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // Reason code 0 with Reason-String property (id 31).
    let mut props = vec![31];
    props.extend_from_slice(&mqtt_str("normal"));
    let packet = disconnect5_with_props(0x00, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes cleanly after MQTT 5 DISCONNECT"
    );

    kernel.finish().await;
}

/// An incoming PINGREQ packet receives a PINGRESP packet from the broker.
/// When the broker does not answer PINGREQ with PINGRESP,
/// `assert_eq!(head, 0xD0, "PINGREQ receives PINGRESP from broker")` is the assertion that fails.
#[tokio::test]
async fn ta_012_pingreq_receives_pingresp() {
    let kernel = spawn_kernel("ta-012-pingreq", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect311("ta012-ping-cli", true, KEEP_ALIVE_SECS),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xD0, "PINGREQ receives PINGRESP from broker");
    assert!(body.is_empty(), "PINGRESP remaining length is 0");

    kernel.finish().await;
}

/// An unexpected PINGRESP packet received from a client closes the connection.
/// When the broker permits client PINGRESP packets without closing the socket,
/// `assert!(matches!(closed, Ok(Err(_))), "PINGRESP from client is rejected and closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_012_pingresp_from_client_rejected() {
    let kernel = spawn_kernel("ta-012-pingresp-bad", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect311("ta012-resp-cli", true, KEEP_ALIVE_SECS),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0xD0, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PINGRESP from client is rejected and closes socket"
    );

    kernel.finish().await;
}

/// An incoming PUBACK packet with packet identifier 0 closes the socket.
/// When the broker permits a PUBACK packet with identifier 0,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBACK with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_012_puback_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-012-puback-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect311("ta012-ack0-cli", true, KEEP_ALIVE_SECS),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x40, 0x02, 0x00, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBACK with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}

/// An incoming PUBCOMP packet with packet identifier 0 closes the socket.
/// When the broker permits a PUBCOMP packet with identifier 0,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBCOMP with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_012_pubcomp_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-012-pubcomp-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect311("ta012-comp0-cli", true, KEEP_ALIVE_SECS),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x70, 0x02, 0x00, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBCOMP with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}

/// An incoming MQTT 5.0 PUBLISH packet with valid properties receives PUBACK.
/// When the broker rejects an MQTT 5.0 PUBLISH carrying valid properties,
/// `assert_eq!(head, 0x40, "MQTT 5 PUBLISH with valid properties receives PUBACK")` is the assertion that fails.
#[tokio::test]
async fn ta_012_publish_v5_with_props() {
    let kernel = spawn_kernel("ta-012-pub5-props", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta012-pub5-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);

    // Properties: Payload-Format-Indicator 1, Message-Expiry-Interval 60, Content-Type text/plain.
    let mut props = Vec::new();
    props.push(1);
    props.push(1);
    props.push(2);
    props.extend_from_slice(&60u32.to_be_bytes());
    props.push(3);
    props.extend_from_slice(&mqtt_str("text/plain"));

    let packet = publish5_with_props("ta12/pub5/props", 30, 1, &props, b"valid-v5-pub-payload");
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x40,
        "MQTT 5 PUBLISH with valid properties receives PUBACK"
    );
    assert_eq!(
        &body[..2],
        &[0x00, 30],
        "PUBACK packet identifier matches publish"
    );

    kernel.finish().await;
}

/// An incoming PUBREC packet with packet identifier 0 closes the socket.
/// When the broker permits a PUBREC packet with identifier 0,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBREC with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_012_pubrec_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-012-pubrec-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect311("ta012-rec0-cli", true, KEEP_ALIVE_SECS),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x50, 0x02, 0x00, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBREC with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}

/// An incoming PUBREL packet with packet identifier 0 closes the socket.
/// When the broker permits a PUBREL packet with identifier 0,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBREL with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_012_pubrel_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-012-pubrel-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect311("ta012-rel0-cli", true, KEEP_ALIVE_SECS),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0x62, 0x02, 0x00, 0x00]).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBREL with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}

/// An incoming QoS 1 PUBLISH packet with packet identifier 0 closes the socket.
/// When the broker permits a QoS 1 PUBLISH with identifier 0,
/// `assert!(matches!(closed, Ok(Err(_))), "QoS 1 PUBLISH with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_012_qos1_publish_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-012-q1-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect311("ta012-q1-zero-cli", true, KEEP_ALIVE_SECS),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    let mut body = mqtt_str("ta12/q1/zero");
    body.extend_from_slice(&[0x00, 0x00]);
    body.extend_from_slice(b"bad-id");

    let mut packet = vec![0x32];
    packet.extend_from_slice(&rl(body.len()));
    packet.extend_from_slice(&body);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "QoS 1 PUBLISH with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}
