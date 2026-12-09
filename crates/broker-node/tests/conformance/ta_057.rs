use super::support::*;

/// A v5 CONNECT packet with a username length exceeding available bytes closes the socket.
/// When the broker fails to reject the truncated username,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with truncated username closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_username_too_short_closes_socket() {
    let kernel = spawn_kernel("ta057-usr-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x82, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-usr-short"));
    rest.extend_from_slice(&5u16.to_be_bytes());
    rest.extend_from_slice(b"user");

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated username closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with a property identifier not permitted in CONNECT closes the socket.
/// When the broker accepts a disallowed CONNECT property identifier,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with disallowed property identifier closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_disallowed_property_identifier_closes_socket() {
    let kernel = spawn_kernel("ta057-bad-prop", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // 0x18 (Will Delay Interval) is not permitted in CONNECT variable header properties.
    let props = [0x18, 0x00, 0x00, 0x00, 0x01];
    let packet = connect5_with_props("ta57-bad-prop", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with disallowed property identifier closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with a truncated variable header closes the socket.
/// When the broker fails to reject a truncated CONNECT variable header,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with truncated variable header closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_truncated_variable_header_closes_socket() {
    let kernel = spawn_kernel("ta057-trunc-vh", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = [0x10, 0x07, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated variable header closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with the reserved connect flag bit set closes the socket.
/// When the broker accepts a non-zero reserved connect flag bit,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with reserved flag bit set closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_reserved_flag_set_closes_socket() {
    let kernel = spawn_kernel("ta057-res-flag", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = [
        0x10, 0x0A, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x01, 0x00, 0x00,
    ];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with reserved flag bit set closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with non-zero fixed header flags closes the socket.
/// When the broker accepts invalid CONNECT fixed header flags,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with invalid fixed header flags closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_invalid_fixed_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta057-bad-fh", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = [0x11, 0x07, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid fixed header flags closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with an invalid protocol name closes the socket.
/// When the broker accepts a CONNECT packet with protocol name "MQTD",
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with invalid protocol name closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_invalid_protocol_name_closes_socket() {
    let kernel = spawn_kernel("ta057-bad-pname", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = [
        0x10, 0x0A, 0x00, 0x04, b'M', b'Q', b'T', b'D', 0x05, 0x02, 0x00, 0x00,
    ];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid protocol name closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with Will QoS set to 3 closes the socket.
/// When the broker accepts Will QoS 3 in CONNECT flags,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with Will QoS 3 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_will_qos_3_closes_socket() {
    let kernel = spawn_kernel("ta057-will-qos3", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Connect flags 0x1E: Will Flag set, Will QoS = 3, Clean Start set.
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x1E, 0x00, 0x00, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-will-qos3"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with Will QoS 3 closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with Will QoS set when Will Flag is 0 closes the socket.
/// When the broker accepts Will QoS without Will Flag,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with Will QoS without Will Flag closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_will_qos_without_will_flag_closes_socket() {
    let kernel = spawn_kernel("ta057-no-will-qos", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Connect flags 0x0A: Will Flag unset, Will QoS = 1, Clean Start set.
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x0A, 0x00, 0x00, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-no-will-qos"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with Will QoS without Will Flag closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with Will Retain set when Will Flag is 0 closes the socket.
/// When the broker accepts Will Retain without Will Flag,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with Will Retain without Will Flag closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_will_retain_without_will_flag_closes_socket() {
    let kernel = spawn_kernel("ta057-no-will-ret", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Connect flags 0x22: Will Flag unset, Will Retain set, Clean Start set.
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x22, 0x00, 0x00, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-no-will-ret"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with Will Retain without Will Flag closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet with an unknown protocol version (6) returns CONNACK 0x01
/// (unacceptable protocol level, [MQTT-3.1.2-2]) and closes the socket.
/// When the broker accepts protocol version 6 or omits CONNACK 0x01,
/// `assert_eq!(body, vec![0x00, 0x01], ...)` or
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with unknown protocol version closes socket")`
/// is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_unknown_protocol_version_closes_socket() {
    let kernel = spawn_kernel("ta057-proto6", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x06, 0x02, 0x00, 0x00, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-proto6"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(
        body,
        vec![0x00, 0x01],
        "CONNECT with unknown protocol version returns CONNACK 0x01"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with unknown protocol version closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with the password flag set and an empty password is accepted.
/// When the broker rejects an empty password,
/// `assert_eq!(code, 0x00, "CONNECT with empty password is accepted")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_empty_password_accepted() {
    let kernel = spawn_kernel("ta057-pw-empty", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Connect flags 0x42: Password flag set, Clean Start set.
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x42, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-pw-empty"));
    rest.extend_from_slice(&[0x00, 0x00]);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (present, code, _) = parse_connack5(&body);
    assert!(!present, "session present is false");
    assert_eq!(code, 0x00, "CONNECT with empty password is accepted");
    kernel.finish().await;
}

/// A v5 CONNECT packet with Request Problem Information set to 1 is accepted.
/// When the broker rejects Request Problem Information 1,
/// `assert_eq!(code, 0x00, "CONNECT with Request Problem Information 1 is accepted")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_request_problem_info_1_accepted() {
    let kernel = spawn_kernel("ta057-req-prob-1", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = connect5_with_props("ta57-req-prob-1", true, 60, &[0x17, 0x01]);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (present, code, _) = parse_connack5(&body);
    assert!(!present, "session present is false");
    assert_eq!(
        code, 0x00,
        "CONNECT with Request Problem Information 1 is accepted"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with Request Response Information set to 0 is accepted.
/// When the broker rejects Request Response Information 0,
/// `assert_eq!(code, 0x00, "CONNECT with Request Response Information 0 is accepted")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_request_response_info_0_accepted() {
    let kernel = spawn_kernel("ta057-req-resp-0", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = connect5_with_props("ta57-req-resp-0", true, 60, &[0x19, 0x00]);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (present, code, _) = parse_connack5(&body);
    assert!(!present, "session present is false");
    assert_eq!(
        code, 0x00,
        "CONNECT with Request Response Information 0 is accepted"
    );
    kernel.finish().await;
}

/// A minimal v5 CONNECT packet with Clean Start 0, keepalive 0 and no properties is accepted.
/// When the broker rejects a minimal v5 CONNECT packet,
/// `assert_eq!(code, 0x00, "minimal v5 CONNECT is accepted")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_simple_v5_accepted() {
    let kernel = spawn_kernel("ta057-simple", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet = connect5_with_props("ta57-simple", false, 0, &[]);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (present, code, _) = parse_connack5(&body);
    assert!(!present, "session present is false");
    assert_eq!(code, 0x00, "minimal v5 CONNECT is accepted");
    kernel.finish().await;
}

/// A v5 CONNECT packet with the username flag set and an empty username is accepted.
/// When the broker rejects an empty username,
/// `assert_eq!(code, 0x00, "CONNECT with empty username is accepted")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_empty_username_accepted() {
    let kernel = spawn_kernel("ta057-user-empty", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Connect flags 0x82: Username flag set, Clean Start set.
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x82, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-user-empty"));
    rest.extend_from_slice(&[0x00, 0x00]);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (present, code, _) = parse_connack5(&body);
    assert!(!present, "session present is false");
    assert_eq!(code, 0x00, "CONNECT with empty username is accepted");
    kernel.finish().await;
}

/// A v5 CONNECT packet with a truncated Will Content Type property length closes the socket.
/// When the broker fails to reject a truncated Will Content Type property,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with truncated Will Content Type closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_will_content_type_too_short_closes_socket() {
    let kernel = spawn_kernel("ta057-will-ct-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Connect flags 0x2E: Clean Start, Will Flag, Will QoS 1, Will Retain.
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x2E, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-will-ct-short"));
    // Will properties length = 2, truncated Content Type (0x03) length header.
    rest.extend_from_slice(&[0x02, 0x03, 0x05]);

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated Will Content Type closes socket"
    );
    kernel.finish().await;
}

/// A v5 CONNECT packet with a Will Correlation Data property shorter than its declared length closes the socket.
/// When the broker fails to reject truncated Will Correlation Data,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with truncated Will Correlation Data closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_057_connect_will_correlation_data_too_short_closes_socket() {
    let kernel = spawn_kernel("ta057-will-cd-short", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Connect flags 0x2E: Clean Start, Will Flag, Will QoS 1, Will Retain.
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x2E, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta57-will-cd-short"));
    // Will properties length = 4, Correlation Data (0x09) declares 5 bytes with only 1 present.
    rest.extend_from_slice(&[0x04, 0x09, 0x00, 0x05, 0x01]);

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated Will Correlation Data closes socket"
    );
    kernel.finish().await;
}

/// Build an MQTT 5 CONNECT with Will flag set and Will Properties before the Will Topic.
fn connect5_with_will_props(
    client_id: &str,
    will_topic: &str,
    will_payload: &[u8],
    will_props: &[u8],
) -> Vec<u8> {
    let mut var_header = Vec::new();
    var_header.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05]);
    // Connect flags: Will flag (0x04), clean session (0x02).
    var_header.push(0x06);
    var_header.extend_from_slice(&60u16.to_be_bytes());
    // No main connect properties.
    var_header.push(0x00);

    let mut payload = Vec::new();
    payload.extend_from_slice(&mqtt_str(client_id));
    // Will Properties: length (varint) + props (before Will Topic and Will Payload).
    payload.extend_from_slice(&varint(will_props.len() as u32));
    payload.extend_from_slice(will_props);
    payload.extend_from_slice(&mqtt_str(will_topic));
    payload.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    payload.extend_from_slice(will_payload);

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(var_header.len() + payload.len()));
    packet.extend_from_slice(&var_header);
    packet.extend_from_slice(&payload);
    packet
}

/// When a client sends CONNECT with duplicate Content Type (0x03) in Will Properties,
/// the broker rejects the packet and closes the connection.
#[tokio::test]
#[allow(non_snake_case)]
async fn decode_will_failed_by_property_content_type_moreThanOnce() {
    let kernel = spawn_kernel("ta057-will-content-type-dup", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Will Properties: Content Type (0x03) appears twice.
    let mut props = Vec::new();
    props.push(0x03);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"text");
    props.push(0x03);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"text");

    let packet = connect5_with_will_props("ta57-will-ct-dup", "ta57/will", b"bye", &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with duplicate will Content Type closes socket"
    );
    kernel.finish().await;
}

/// When a client sends CONNECT with duplicate Correlation Data (0x09) in Will Properties,
/// the broker rejects the packet and closes the connection.
#[tokio::test]
#[allow(non_snake_case)]
async fn decode_will_failed_by_property_correlation_data_moreThanOnce() {
    let kernel = spawn_kernel("ta057-will-corr-dup", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Will Properties: Correlation Data (0x09) appears twice.
    let mut props = Vec::new();
    props.push(0x09);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"corr");
    props.push(0x09);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"data");

    let packet = connect5_with_will_props("ta57-will-corr-dup", "ta57/will", b"bye", &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with duplicate will Correlation Data closes socket"
    );
    kernel.finish().await;
}
