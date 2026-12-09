use super::support::*;

/// Builds an MQTT 3.1.1 UNSUBSCRIBE packet: fixed header 0xA2, packet id,
/// then one length-prefixed topic filter per entry.
fn unsubscribe311(packet_id: u16, filters: &[&str]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    for filter in filters {
        rest.extend_from_slice(&mqtt_str(filter));
    }
    let mut packet = vec![0xA2];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 3.1.1 UNSUBSCRIBE packet with invalid fixed header flags.
fn unsubscribe311_bad_flags(packet_id: u16, filter: &str, flags: u8) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(filter));
    let mut packet = vec![0xA0 | flags];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Row 1: the broker sends an UNSUBACK with fixed header 0xB0, remaining
/// length 2, and the matching packet identifier.
/// When the broker fails to send UNSUBACK on unsubscribe,
/// `assert_eq!(head, 0xB0, "broker responds with UNSUBACK on unsubscribe")` is the assertion that fails.
#[tokio::test]
async fn ta_053_unsuback_sent_on_unsubscribe() {
    let kernel = spawn_kernel("ta053-unsuback", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta053-unsuback-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack311(&body).1, 0, "CONNACK return code is 0");

    let topic = "ta053/unsuback/topic";
    send(&mut sock, &subscribe(7, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "SUBACK received");

    send(&mut sock, &unsubscribe311(7, &[topic])).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xB0, "broker responds with UNSUBACK on unsubscribe");
    assert_eq!(body.len(), 2, "UNSUBACK remaining length is 2");
    let packet_id = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(
        packet_id, 7,
        "UNSUBACK packet identifier matches the unsubscribe packet identifier 7"
    );
    kernel.finish().await;
}

/// Row 2: an MQTT 3 UNSUBSCRIBE without topic filters is malformed and
/// closes the connection.
/// When the broker fails to close the socket on an empty UNSUBSCRIBE,
/// `assert!(matches!(closed, Ok(Err(_))), "empty UNSUBSCRIBE closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_053_empty_unsubscribe_closes_socket() {
    let kernel = spawn_kernel("ta053-empty-unsub", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta053-empty-unsub-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack311(&body).1, 0, "CONNACK return code is 0");

    // UNSUBSCRIBE with packet id 3 and no topic filters: body is just 2 bytes.
    let mut packet = vec![0xA2, 0x02];
    packet.extend_from_slice(&3u16.to_be_bytes());
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "empty UNSUBSCRIBE closes socket"
    );
    kernel.finish().await;
}

/// Row 3: an MQTT 3 UNSUBSCRIBE with an empty topic filter is malformed and
/// closes the connection.
/// When the broker fails to close the socket on an empty topic filter,
/// `assert!(matches!(closed, Ok(Err(_))), "empty topic filter UNSUBSCRIBE closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_053_empty_topic_filter_closes_socket() {
    let kernel = spawn_kernel("ta053-empty-filter", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta053-empty-filter-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack311(&body).1, 0, "CONNACK return code is 0");

    // UNSUBSCRIBE with packet id 4 and one empty topic filter (length 0).
    let mut rest = Vec::new();
    rest.extend_from_slice(&4u16.to_be_bytes());
    rest.extend_from_slice(&[0x00, 0x00]);
    let mut packet = vec![0xA2];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "empty topic filter UNSUBSCRIBE closes socket"
    );
    kernel.finish().await;
}

/// Row 4: an MQTT 3.1 UNSUBSCRIBE with invalid fixed header flags disconnects
/// the client.
/// When the broker fails to close the socket on invalid UNSUBSCRIBE flags,
/// `assert!(matches!(closed, Ok(Err(_))), "invalid UNSUBSCRIBE flags close socket")` is the assertion that fails.
#[tokio::test]
async fn ta_053_unsubscribe_invalid_header_mqtt31_closes_socket() {
    let kernel = spawn_kernel("ta053-unsub-flags31", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect31("ta053-unsub-flags31-cli", 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack311(&body).1, 0, "CONNACK return code is 0");

    // UNSUBSCRIBE expects fixed header flags 0x02; send 0x03 instead.
    send(
        &mut sock,
        &unsubscribe311_bad_flags(5, "ta053/unsub/flags", 0x03),
    )
    .await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "invalid UNSUBSCRIBE flags close socket"
    );
    kernel.finish().await;
}

/// Row 5: an MQTT 3.1.1 UNSUBSCRIBE with invalid fixed header flags disconnects
/// the client.
/// When the broker fails to close the socket on invalid UNSUBSCRIBE flags,
/// `assert!(matches!(closed, Ok(Err(_))), "invalid UNSUBSCRIBE flags close socket")` is the assertion that fails.
#[tokio::test]
async fn ta_053_unsubscribe_invalid_header_mqtt311_closes_socket() {
    let kernel = spawn_kernel("ta053-unsub-flags311", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta053-unsub-flags311-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack311(&body).1, 0, "CONNACK return code is 0");

    // UNSUBSCRIBE expects fixed header flags 0x02; send 0x03 instead.
    send(
        &mut sock,
        &unsubscribe311_bad_flags(6, "ta053/unsub/flags311", 0x03),
    )
    .await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "invalid UNSUBSCRIBE flags close socket"
    );
    kernel.finish().await;
}

/// Row 6: a valid MQTT 3 UNSUBSCRIBE with topic filters returns an UNSUBACK
/// with the matching packet identifier.
/// When the broker fails to return UNSUBACK for a valid unsubscribe,
/// `assert_eq!(packet_id, 8, "UNSUBACK packet identifier matches the unsubscribe packet identifier 8")` is the assertion that fails.
#[tokio::test]
async fn ta_053_unsubscribe_received_returns_unsuback() {
    let kernel = spawn_kernel("ta053-unsub-recv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta053-unsub-recv-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack311(&body).1, 0, "CONNACK return code is 0");

    let topic = "ta053/unsub/recv";
    send(&mut sock, &subscribe(8, &[(topic, 1)])).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "SUBACK received");

    send(&mut sock, &unsubscribe311(8, &[topic])).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xB0,
        "broker responds with UNSUBACK on valid unsubscribe"
    );
    assert_eq!(body.len(), 2, "UNSUBACK body is 2 bytes");
    let packet_id = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(
        packet_id, 8,
        "UNSUBACK packet identifier matches the unsubscribe packet identifier 8"
    );
    kernel.finish().await;
}

/// Row 7: an MQTT 5 client sending AUTH with invalid fixed header flags is
/// rejected with a protocol error (connection close).
/// When the broker fails to close the socket on invalid AUTH flags,
/// `assert_eq!(head, 0xE0, "broker sends DISCONNECT on protocol error for invalid AUTH flags")` is the assertion that fails.
#[tokio::test]
async fn ta_053_auth_invalid_flags_closes_socket() {
    let kernel = spawn_kernel("ta053-auth-flags", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta053-auth-flags-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK reason code is 0");

    // AUTH expects fixed header flags 0x00; send 0x01 instead.
    let packet = vec![0xF1, 0x00];
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "broker sends DISCONNECT on protocol error for invalid AUTH flags"
    );
    assert_eq!(body[0], 0x82, "reason code is 0x82 Protocol Error");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "invalid AUTH flags close socket"
    );
    kernel.finish().await;
}

/// Row 12: the broker sends an MQTT 5 CONNACK with fixed header 0x20,
/// session present flag, and a valid reason code.
/// When the broker fails to send a properly formatted CONNACK,
/// `assert_eq!(head, 0x20, "broker sends CONNACK with fixed header 0x20")` is the assertion that fails.
#[tokio::test]
async fn ta_053_connack_encodes_reason_code_and_session_present() {
    let kernel = spawn_kernel("ta053-connack-reason", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5("ta053-connack-reason-cli", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK with fixed header 0x20");
    let (present, reason, _alias) = parse_connack5(&body);
    assert!(!present, "session present is false for a clean start");
    assert_eq!(
        reason, 0,
        "CONNACK reason code is 0 for a successful connect"
    );
    kernel.finish().await;
}

/// Row 15: the broker encodes all supported MQTT 5 properties in the CONNACK
/// properties section: session expiry, receive maximum, maximum packet size,
/// topic alias maximum.
/// When the broker fails to encode a supported CONNACK property,
/// `assert!(connack5_has(&body, 17), "CONNACK encodes session expiry")`,
/// `assert!(connack5_has(&body, 33), "CONNACK encodes receive maximum")`,
/// `assert!(connack5_has(&body, 34), "CONNACK encodes topic alias maximum")`,
/// or `assert!(connack5_has(&body, 39), "CONNACK encodes maximum packet size")` is the assertion that fails.
#[tokio::test]
async fn ta_053_connack_encodes_all_properties() {
    let kernel = spawn_kernel("ta053-connack-props", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // CONNECT with session expiry (17) and topic alias maximum (34) props.
    let mut props = Vec::new();
    props.push(17);
    props.extend_from_slice(&100_000u32.to_be_bytes());
    props.push(34);
    props.extend_from_slice(&10u16.to_be_bytes());
    send(
        &mut sock,
        &connect5_with_props("ta053-connack-props-cli", false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, reason, _alias) = parse_connack5(&body);
    assert!(!present, "session present is false for a new session");
    assert_eq!(reason, 0, "CONNACK reason code is 0");

    assert!(connack5_has(&body, 17), "CONNACK encodes session expiry");
    assert!(connack5_has(&body, 33), "CONNACK encodes receive maximum");
    assert!(
        connack5_has(&body, 34),
        "CONNACK encodes topic alias maximum"
    );
    assert!(
        connack5_has(&body, 39),
        "CONNACK encodes maximum packet size"
    );
    kernel.finish().await;
}

/// Row 19: when the broker supports QoS 2, it omits the Maximum QoS property
/// (0x24) from CONNACK properties because QoS 2 is the default.
/// When the broker fails to omit Maximum QoS from CONNACK,
/// `assert!(!connack5_has(&body, 0x24), "CONNACK omits Maximum QoS property 0x24")` is the assertion that fails.
#[tokio::test]
async fn ta_053_connack_omits_maximum_qos() {
    let kernel = spawn_kernel("ta053-connack-no-maxqos", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5("ta053-connack-no-maxqos-cli", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK reason code is 0");

    assert!(
        !connack5_has(&body, 0x24),
        "CONNACK omits Maximum QoS property 0x24"
    );
    kernel.finish().await;
}

/// Row 20: when the broker configures a maximum packet size limit, it sends
/// the Maximum Packet Size property (0x27) in the CONNACK packet.
/// When the broker fails to encode Maximum Packet Size in CONNACK,
/// `assert_eq!(connack5_max_packet(&body), Some(1_048_576), "CONNACK encodes Maximum Packet Size 1048576")` is the assertion that fails.
#[tokio::test]
async fn ta_053_connack_encodes_maximum_packet_size() {
    let kernel = spawn_kernel("ta053-connack-maxpkt", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5("ta053-connack-maxpkt-cli", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    assert_eq!(parse_connack5(&body).1, 0, "CONNACK reason code is 0");

    assert_eq!(
        connack5_max_packet(&body),
        Some(1_048_576),
        "CONNACK encodes Maximum Packet Size 1048576"
    );
    kernel.finish().await;
}
