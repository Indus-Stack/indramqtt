use super::support::*;

/// A CONNECT packet specifies a client identifier length exceeding available bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on truncated client identifier bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with client identifier length exceeding packet closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_048_invalid_client_id_length_closes_socket() {
    let kernel = spawn_kernel("ta048-cid-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session false (flags 0x00), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x00, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&100u16.to_be_bytes());
    rest.extend_from_slice(b"clientID");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with client identifier length exceeding packet closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet has an invalid variable header with all zero bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid header bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with invalid header closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_048_invalid_header_closes_socket() {
    let kernel = spawn_kernel("ta048-inv-hdr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Remaining length 11 with 11 zero bytes in the variable header.
    let mut packet = vec![0x10, 0x0B];
    packet.extend_from_slice(&[0u8; 11]);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid header closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet sets password flag without username flag.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on password without username,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with password but no username closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_048_password_without_username_closes_socket() {
    let kernel = spawn_kernel("ta048-pw-noun", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3. Flags byte 0x42: password set without username.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x42, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-pw-noun"));
    rest.extend_from_slice(&mqtt_str("secret"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with password but no username closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet contains an invalid UTF-8 byte sequence in client identifier.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on malformed client identifier UTF-8,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with malformed UTF-8 client identifier closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_bad_utf8_client_id_closes_socket() {
    let kernel = spawn_kernel("ta048-bad-utf8-cid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session true (flags 0x02), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x02, 0x00, 0x3C,
    ];
    let bad_bytes = [b'c', b'l', b'i', b'e', b'n', b't', b'I', b'd', 0xE0, 0x80];
    rest.extend_from_slice(&(bad_bytes.len() as u16).to_be_bytes());
    rest.extend_from_slice(&bad_bytes);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed UTF-8 client identifier closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet contains an invalid UTF-8 byte sequence in will topic.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on malformed will topic UTF-8,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with malformed UTF-8 will topic closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_bad_utf8_will_topic_closes_socket() {
    let kernel = spawn_kernel("ta048-bad-utf8-wt", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x06 (clean session + will).
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x06, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-bad-wt"));
    let bad_topic = [
        b'w', b'i', b'l', b'l', b'T', b'o', b'p', b'i', b'c', 0xE0, 0x80,
    ];
    rest.extend_from_slice(&(bad_topic.len() as u16).to_be_bytes());
    rest.extend_from_slice(&bad_topic);
    rest.extend_from_slice(&mqtt_str("willPayload"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed UTF-8 will topic closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet specifies persistent session, no will, and no credentials.
/// The broker returns CONNACK code 0.
/// When the broker fails to accept CONNECT with clean session false,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_no_will_no_user_no_pw_no_clean_session_accepted() {
    let kernel = spawn_kernel("ta048-no-clean", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session false (flags 0x00), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x00, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-no-clean"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for CONNECT with clean session false"
    );
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false");
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies username without password, clean session true, and no will.
/// The broker returns CONNACK code 0.
/// When the broker fails to accept CONNECT with username and no password,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_no_will_user_no_pw_accepted() {
    let kernel = spawn_kernel("ta048-user-nopw", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session true + username (flags 0x82).
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x82, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-user-nopw"));
    rest.extend_from_slice(&mqtt_str("testuser"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for CONNECT with username and no password"
    );
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies username, password, clean session true, and no will.
/// The broker returns CONNACK code 0.
/// When the broker fails to accept CONNECT with username and password,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_no_will_user_pw_accepted() {
    let kernel = spawn_kernel("ta048-user-pw", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session true + username + password (flags 0xC2).
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0xC2, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-user-pw"));
    rest.extend_from_slice(&mqtt_str("testuser"));
    rest.extend_from_slice(&mqtt_str("testpass"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for CONNECT with username and password"
    );
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies clean session true, will topic, will payload, and no credentials.
/// The broker returns CONNACK code 0.
/// When the broker fails to accept CONNECT with will and no credentials,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_will_no_user_no_pw_accepted() {
    let kernel = spawn_kernel("ta048-will-nopw", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session true + will QoS 0 (flags 0x06).
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x06, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-will-nopw"));
    rest.extend_from_slice(&mqtt_str("ta48/will"));
    rest.extend_from_slice(&mqtt_str("willPayload"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for CONNECT with will and no credentials"
    );
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies a zero-length will topic string.
/// The broker returns CONNACK code 2 and closes the socket.
/// When the broker fails to reject zero-length will topic,
/// `assert_eq!(code, 2, "CONNACK return code is 2 for zero-length will topic")` is the assertion that fails.
#[tokio::test]
async fn ta_048_will_zero_length_topic_rejected() {
    let kernel = spawn_kernel("ta048-empty-wt", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x06 (clean session + will).
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x06, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-empty-wt"));
    rest.extend_from_slice(&0u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("willPayload"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false");
    assert_eq!(
        code, 2,
        "CONNACK return code is 2 for zero-length will topic"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes on zero-length will topic refusal"
    );
    kernel.finish().await;
}

/// A CONNECT packet specifies will QoS 1 and will retain true with clean session false.
/// The broker returns CONNACK code 0.
/// When the broker fails to accept will with QoS 1 and retain,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_will_qos1_retain_no_user_no_pw_accepted() {
    let kernel = spawn_kernel("ta048-will-q1-ret", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x2C: will QoS 1, retain true, clean session false.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x2C, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-will-q1-ret"));
    rest.extend_from_slice(&mqtt_str("ta48/will/q1"));
    rest.extend_from_slice(&mqtt_str("willPayloadQ1"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for will with QoS 1 and retain"
    );
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies will QoS 2 and will retain false with clean session false.
/// The broker returns CONNACK code 0.
/// When the broker fails to accept will with QoS 2,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_will_qos2_no_user_no_pw_accepted() {
    let kernel = spawn_kernel("ta048-will-q2", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x14: will QoS 2, retain false, clean session false.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x14, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-will-q2"));
    rest.extend_from_slice(&mqtt_str("ta48/will/q2"));
    rest.extend_from_slice(&mqtt_str("willPayloadQ2"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK for will with QoS 2");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies clean session false, will, username, and password.
/// The broker returns CONNACK code 0.
/// When the broker fails to accept will with credentials,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_048_connect_will_user_pw_accepted() {
    let kernel = spawn_kernel("ta048-will-usr-pw", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0xC4: will flag + username + password, clean session false.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0xC4, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta48-will-usr-pw"));
    rest.extend_from_slice(&mqtt_str("ta48/will/userpw"));
    rest.extend_from_slice(&mqtt_str("willPayloadUserPw"));
    rest.extend_from_slice(&mqtt_str("testuser"));
    rest.extend_from_slice(&mqtt_str("testpass"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK for will with credentials");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies a client identifier length with no payload bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on truncated client identifier bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with client identifier length exceeding packet closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_048_wrong_client_id_length_closes_socket() {
    let kernel = spawn_kernel("ta048-cid-wrong-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session true (flags 0x02), keepalive 60.
    // Client ID prefix length is 1000, but 0 payload bytes follow.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x02, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&1000u16.to_be_bytes());
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with client identifier length exceeding packet closes socket"
    );
    kernel.finish().await;
}
