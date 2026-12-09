use super::support::*;

fn raw_connect5_with_will_props(
    client_id: &str,
    connect_flags: u8,
    connect_props: &[u8],
    will_props: &[u8],
    will_tail: &[u8],
) -> Vec<u8> {
    let mut rest = vec![
        0x00,
        0x04,
        b'M',
        b'Q',
        b'T',
        b'T',
        0x05,
        connect_flags,
        0x00,
        0x00,
    ];
    rest.extend_from_slice(&varint(connect_props.len() as u32));
    rest.extend_from_slice(connect_props);
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(will_props);
    rest.extend_from_slice(will_tail);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn raw_connect5_with_will(
    client_id: &str,
    connect_flags: u8,
    will_props: &[u8],
    will_tail: &[u8],
) -> Vec<u8> {
    raw_connect5_with_will_props(client_id, connect_flags, &[], will_props, will_tail)
}

/// A client sends an MQTT 5 CONNECT whose will properties length exceeds the remaining packet bytes.
/// The broker rejects the malformed packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_properties_length_exceeds_remaining_closes_socket() {
    let kernel = spawn_kernel("ta59-will-prop-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [6u8, 0x02, 0x00, 0x00, 0x00, 0x0A];
    let packet = raw_connect5_with_will("ta59-will-prop-short-cli", 0x2C, &will_props, &[]);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with will properties length exceeding remaining bytes must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT with the will flag set but no bytes for will properties.
/// The broker rejects the truncated packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_missing_properties_length_closes_socket() {
    let kernel = spawn_kernel("ta59-will-no-props", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = raw_connect5_with_will("ta59-will-no-props-cli", 0x2C, &[], &[]);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with missing will properties length must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT whose will properties length is smaller than the enclosed property.
/// The broker rejects the malformed packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_malformed_properties_length_closes_socket() {
    let kernel = spawn_kernel("ta59-will-prop-malformed", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [4u8, 0x02, 0x00, 0x00, 0x00, 0x0A];
    let packet = raw_connect5_with_will("ta59-will-prop-mal-cli", 0x2C, &will_props, &[]);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed will properties length must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT with a will topic but no will payload field.
/// The broker rejects the truncated packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_missing_payload_closes_socket() {
    let kernel = spawn_kernel("ta59-will-no-pay", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = raw_connect5_with_will("ta59-will-no-pay-cli", 0x2C, &[0x00], &[0x00, 0x01, b't']);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with missing will payload must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT with the will flag set but no will topic field.
/// The broker rejects the truncated packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_missing_topic_closes_socket() {
    let kernel = spawn_kernel("ta59-will-no-topic", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = raw_connect5_with_will("ta59-will-no-topic-cli", 0x2C, &[0x00], &[]);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with missing will topic must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT whose will payload is shorter than its declared length.
/// The broker rejects the truncated packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_payload_too_short_closes_socket() {
    let kernel = spawn_kernel("ta59-will-pay-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_tail = [0x00, 0x01, b't', 0x00, 0x0A, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    let packet = raw_connect5_with_will("ta59-will-pay-short-cli", 0x2C, &[0x00], &will_tail);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will payload must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT whose will topic contains a null character.
/// The broker rejects the malformed string and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_topic_null_char_closes_socket() {
    let kernel = spawn_kernel("ta59-will-topic-null", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_tail = [0x00, 0x01, 0x00, 0x00, 0x00];
    let packet = raw_connect5_with_will("ta59-will-topic-null-cli", 0x2C, &[0x00], &will_tail);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with null character in will topic must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT with an empty will topic.
/// The broker refuses the connection with CONNACK reason code 0x82.
/// Fails if the broker accepts the connection or returns another reason code.
#[tokio::test]
async fn ta_059_connect_will_topic_empty_refused() {
    let kernel = spawn_kernel("ta59-will-topic-empty", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_tail = [0x00, 0x00, 0x00, 0x00];
    let packet = raw_connect5_with_will("ta59-will-topic-empty-cli", 0x2C, &[0x00], &will_tail);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0x82, "empty will topic must be refused with 0x82");
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT with an incomplete two-byte length prefix for the will topic.
/// The broker rejects the truncated packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_topic_incomplete_length_closes_socket() {
    let kernel = spawn_kernel("ta59-will-topic-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = raw_connect5_with_will("ta59-will-topic-len-cli", 0x2C, &[0x00], &[0x00]);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with incomplete will topic length must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT whose will topic is shorter than its declared length.
/// The broker rejects the truncated packet and closes the socket.
/// Fails if the broker does not close the connection.
#[tokio::test]
async fn ta_059_connect_will_topic_truncated_closes_socket() {
    let kernel = spawn_kernel("ta59-will-topic-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_tail = [0x00, 0x06, b't', b'o', b'p', b'i', b'c'];
    let packet = raw_connect5_with_will("ta59-will-topic-short-cli", 0x2C, &[0x00], &will_tail);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will topic must close socket"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT whose will topic contains the `#` wildcard.
/// The broker refuses the connection with CONNACK reason code 0x82.
/// Fails if the broker accepts the connection or returns another reason code.
#[tokio::test]
async fn ta_059_connect_will_topic_wildcard_hash_refused() {
    let kernel = spawn_kernel("ta59-will-hash", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_tail = [0x00, 0x01, b'#', 0x00, 0x00];
    let packet = raw_connect5_with_will("ta59-will-hash-cli", 0x2C, &[0x00], &will_tail);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(
        reason, 0x82,
        "wildcard # in will topic must be refused with 0x82"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT whose will topic contains the `+` wildcard.
/// The broker refuses the connection with CONNACK reason code 0x82.
/// Fails if the broker accepts the connection or returns another reason code.
#[tokio::test]
async fn ta_059_connect_will_topic_wildcard_plus_refused() {
    let kernel = spawn_kernel("ta59-will-plus", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_tail = [0x00, 0x01, b'+', 0x00, 0x00];
    let packet = raw_connect5_with_will("ta59-will-plus-cli", 0x2C, &[0x00], &will_tail);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(
        reason, 0x82,
        "wildcard + in will topic must be refused with 0x82"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT with an empty will payload.
/// The broker accepts the connection and publishes the empty will payload on DISCONNECT 0x04.
/// Fails if CONNECT is rejected or the delivered will payload is not empty.
#[tokio::test]
async fn ta_059_connect_will_payload_empty_accepted_and_published() {
    let kernel = spawn_kernel("ta59-will-empty-pay", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta59-will-empty-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta59/will/empty", 0)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    let mut will_tail = mqtt_str("ta59/will/empty");
    will_tail.extend_from_slice(&[0x00, 0x00]);
    let packet = raw_connect5_with_will("ta59-will-empty-pub", 0x0E, &[0x00], &will_tail);
    send(&mut pub_sock, &packet).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(
        parse_connack5(&body).1,
        0,
        "empty will payload must be accepted"
    );

    send(&mut pub_sock, &[0xE0, 0x01, 0x04]).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, "ta59/will/empty");
    assert!(
        msg.payload.is_empty(),
        "delivered will payload must be empty"
    );

    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT with an explicit non-empty client identifier.
/// The broker accepts the connection and omits Assigned Client Identifier (0x12) from CONNACK.
/// Fails if CONNACK includes property 18.
#[tokio::test]
async fn ta_059_connect_with_client_id_does_not_assign_client_id() {
    let kernel = spawn_kernel("ta59-clientid-not-assigned", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta59-explicit-id", false, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);
    assert!(
        !connack5_has(&body, 18),
        "CONNACK must not include Assigned Client Identifier when client supplied one"
    );
    kernel.finish().await;
}

/// A client sends an MQTT 5 CONNECT carrying all standard CONNECT properties, will properties, username, and password.
/// The broker decodes the packet and returns CONNACK reason code 0.
/// Fails if the broker rejects the CONNECT packet.
#[tokio::test]
async fn ta_059_connect_all_properties_accepted() {
    let kernel = spawn_kernel("ta59-all-props", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut conn_props = Vec::new();
    // Session Expiry Interval (0x11) = 10
    conn_props.extend_from_slice(&[0x11, 0, 0, 0, 10]);
    // Request Response Information (0x19) = 1
    conn_props.extend_from_slice(&[0x19, 1]);
    // Request Problem Information (0x17) = 0
    conn_props.extend_from_slice(&[0x17, 0]);
    // Receive Maximum (0x21) = 5
    conn_props.extend_from_slice(&[0x21, 0, 5]);
    // Topic Alias Maximum (0x22) = 10
    conn_props.extend_from_slice(&[0x22, 0, 10]);
    // Maximum Packet Size (0x27) = 100
    conn_props.extend_from_slice(&[0x27, 0, 0, 0, 100]);
    // User Properties (0x26)
    for (k, v) in [("test", "value"), ("test", "value2"), ("test2", "value")] {
        conn_props.push(0x26);
        conn_props.extend_from_slice(&mqtt_str(k));
        conn_props.extend_from_slice(&mqtt_str(v));
    }

    let mut will_props = Vec::new();
    // Message Expiry Interval (0x02) = 10
    will_props.extend_from_slice(&[0x02, 0, 0, 0, 10]);
    // Payload Format Indicator (0x01) = 1
    will_props.extend_from_slice(&[0x01, 1]);
    // Content Type (0x03) = "text"
    will_props.push(0x03);
    will_props.extend_from_slice(&mqtt_str("text"));
    // Response Topic (0x08) = "response"
    will_props.push(0x08);
    will_props.extend_from_slice(&mqtt_str("response"));
    // Correlation Data (0x09)
    will_props.extend_from_slice(&[0x09, 0, 5, 5, 4, 3, 2, 1]);
    // Will User Properties (0x26)
    for (k, v) in [("test", "value"), ("test", "value2"), ("test2", "value")] {
        will_props.push(0x26);
        will_props.extend_from_slice(&mqtt_str(k));
        will_props.extend_from_slice(&mqtt_str(v));
    }
    // Will Delay Interval (0x18) = 5
    will_props.extend_from_slice(&[0x18, 0, 0, 0, 5]);

    // Connect flags: username(1), password(1), will_retain(1), will_qos(01), will_flag(1), clean_start(1) = 0xEE
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0xEE, 0x00, 0x0A];
    rest.extend_from_slice(&varint(conn_props.len() as u32));
    rest.extend_from_slice(&conn_props);
    rest.extend_from_slice(&mqtt_str("ta59-all-props-cli"));
    rest.extend_from_slice(&varint(will_props.len() as u32));
    rest.extend_from_slice(&will_props);
    rest.extend_from_slice(&mqtt_str("ta59/all/will"));
    rest.extend_from_slice(&[0, 10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    rest.extend_from_slice(&mqtt_str("username"));
    rest.extend_from_slice(&mqtt_str("pass"));

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(
        reason, 0,
        "CONNECT with all standard properties must be accepted"
    );
    kernel.finish().await;
}

/// A client sends a large MQTT 5 DISCONNECT (multi-byte remaining length, session expiry, reason string, 9 user properties, server reference) with reason 0x00.
/// The broker decodes it cleanly, closes the socket, and suppresses the stored will.
/// Fails if the broker fails to decode the DISCONNECT and publishes the will.
#[tokio::test]
async fn ta_059_disconnect_big_packet_accepted() {
    let kernel = spawn_kernel("ta59-disc-big", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta59-disc-big-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut sub, &subscribe_v5(1, &[("ta59/big-disc", 0)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x90);

    let mut client = dial(kernel.mqtt_port).await;
    let mut will_tail = mqtt_str("ta59/big-disc");
    will_tail.extend_from_slice(&mqtt_str("should-not-publish"));
    let conn = raw_connect5_with_will_props(
        "ta59-disc-big-cli",
        0x0E,
        &[0x11, 0, 0, 0, 60],
        &[0x00],
        &will_tail,
    );
    send(&mut client, &conn).await;
    let (head, body) = recv(&mut client).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut props = Vec::new();
    // Session Expiry Interval (0x11) = 10
    props.extend_from_slice(&[0x11, 0, 0, 0, 10]);
    // Reason String (0x1F) = "success"
    props.push(0x1F);
    props.extend_from_slice(&mqtt_str("success"));
    // 9 User Properties (0x26)
    for i in 0..9 {
        props.push(0x26);
        props.extend_from_slice(&mqtt_str(&format!("test{i}")));
        props.extend_from_slice(&mqtt_str("value"));
    }
    // Extra User Property so the property section remains >128 bytes without
    // using Server Reference (0x1C), which is server-to-client only.
    props.push(0x26);
    props.extend_from_slice(&mqtt_str("reference"));
    props.extend_from_slice(&mqtt_str("client-tag"));

    let mut disc_body = vec![0x00];
    disc_body.extend_from_slice(&varint(props.len() as u32));
    disc_body.extend_from_slice(&props);
    let mut disc = vec![0xE0];
    disc.extend_from_slice(&rl(disc_body.len()));
    disc.extend_from_slice(&disc_body);
    send(&mut client, &disc).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut client)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "DISCONNECT with big property section must close cleanly"
    );

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "normal DISCONNECT (0x00) with big property section must suppress the will"
    );

    kernel.finish().await;
}

/// A connected client sends an MQTT 5 DISCONNECT with invalid UTF-8 in a user property key.
/// The broker rejects the malformed packet and closes the socket.
/// Fails if the socket remains open.
#[tokio::test]
async fn ta_059_disconnect_user_property_key_invalid_utf8_closes_socket() {
    let kernel = spawn_kernel("ta59-disc-bad-key", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta59-disc-bad-key-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let disc = [
        0xE0, 16, 0x00, 14, 0x26, 0, 4, b't', b'e', b's', 0xFF, 0, 5, b'v', b'a', b'l', b'u', b'e',
    ];
    send(&mut sock, &disc).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head & 0xF0,
        0xE0,
        "broker must send DISCONNECT on malformed DISCONNECT"
    );
    assert_eq!(
        body.first().copied(),
        Some(0x81),
        "DISCONNECT with invalid UTF-8 in user property key must be rejected with 0x81"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket must close after DISCONNECT 0x81"
    );
    kernel.finish().await;
}
