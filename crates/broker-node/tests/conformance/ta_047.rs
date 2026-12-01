use super::support::*;

/// A CONNECT packet specifies a client identifier length exceeding available bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on truncated client identifier bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with client identifier length exceeding packet closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_invalid_client_id_length_closes_socket() {
    let kernel = spawn_kernel("ta047-cid-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Remaining length is 20 bytes.
    // Variable header: 10 bytes.
    // Client ID prefix length is 100, but only 8 bytes "clientID" follow.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3C];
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

/// A CONNECT packet sets reserved connect flag bit 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on reserved connect flag bit 0,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with reserved flag bit 0 set closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_invalid_connect_flag_closes_socket() {
    let kernel = spawn_kernel("ta047-res-flag", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // CONNECT with reserved flag bit 0 set: flags byte is 0x03 (clean session + reserved bit).
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x03, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-res-flag"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with reserved flag bit 0 set closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet sets password flag without username flag.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on password without username,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with password but no username closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_password_without_username_closes_socket() {
    let kernel = spawn_kernel("ta047-pw-noun", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x42: clean session + password flag set without username flag.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x42, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-pw-noun"));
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

/// A persistent session CONNECT packet provides a zero-length client identifier.
/// The broker returns CONNACK code 2 and closes the socket.
/// When the broker fails to reject persistent session with empty client identifier,
/// `assert_eq!(code, 2, "CONNACK return code is 2 for empty client ID on persistent session")` is the assertion that fails.
#[tokio::test]
async fn ta_047_persistent_session_empty_client_id_rejected() {
    let kernel = spawn_kernel("ta047-empty-ps", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // CONNECT with clean session false (flags 0x00) and zero-length client ID.
    let packet = connect311("", false, 60);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false");
    assert_eq!(
        code, 2,
        "CONNACK return code is 2 for empty client ID on persistent session"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes on persistent session empty client ID refusal"
    );
    kernel.finish().await;
}

/// A CONNECT packet has protocol name in mixed case.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid protocol name case,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with invalid protocol name case closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_invalid_protocol_name_case_closes_socket() {
    let kernel = spawn_kernel("ta047-proto-case", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "Mqtt" instead of "MQTT".
    let mut rest = vec![0x00, 0x04, b'M', b'q', b't', b't', 0x04, 0x02, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-proto-case"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid protocol name case closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet has a misspelled protocol name.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on misspelled protocol name,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with misspelled protocol name closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_wrong_protocol_name_spelling_closes_socket() {
    let kernel = spawn_kernel("ta047-proto-spell", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "QMTT" instead of "MQTT".
    let mut rest = vec![0x00, 0x04, b'Q', b'M', b'T', b'T', 0x04, 0x02, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-proto-spell"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with misspelled protocol name closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet specifies a username length exceeding available bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on truncated username bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with username length exceeding packet closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_invalid_username_length_closes_socket() {
    let kernel = spawn_kernel("ta047-un-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x82: username flag set with clean session.
    // Client ID "ta47-un-len". Username length is 100, but only 4 bytes "user" follow.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x82, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-un-len"));
    rest.extend_from_slice(&100u16.to_be_bytes());
    rest.extend_from_slice(b"user");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with username length exceeding packet closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet sets will QoS 1 while will flag is 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will QoS 1 without will flag,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will flag unset but will QoS 1 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_will_not_set_but_qos1_closes_socket() {
    let kernel = spawn_kernel("ta047-nw-q1", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x0A: will flag is 0, will QoS is 1 (bits 4..3 = 01), clean session is 1.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x0A, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-nowill-qos1"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with will flag unset but will QoS 1 closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet sets will QoS 2 while will flag is 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will QoS 2 without will flag,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will flag unset but will QoS 2 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_will_not_set_but_qos2_closes_socket() {
    let kernel = spawn_kernel("ta047-nw-q2", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x12: will flag is 0, will QoS is 2 (bits 4..3 = 10), clean session is 1.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x12, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-nowill-qos2"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with will flag unset but will QoS 2 closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet sets will retain while will flag is 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will retain without will flag,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will flag unset but will retain set closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_will_not_set_but_will_retain_closes_socket() {
    let kernel = spawn_kernel("ta047-nw-ret", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x22: will flag is 0, will retain is 1 (bit 5), clean session is 1.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x22, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-nowill-ret"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with will flag unset but will retain set closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet sets will QoS 3 with will flag set.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will QoS 3,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will QoS 3 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_will_set_with_qos3_closes_socket() {
    let kernel = spawn_kernel("ta047-w-q3", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x1E: will flag is 1, will QoS is 3 (bits 4..3 = 11), clean session is 1.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x1E, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-will-qos3"));
    rest.extend_from_slice(&mqtt_str("ta47/will/topic"));
    rest.extend_from_slice(&(b"payload".len() as u16).to_be_bytes());
    rest.extend_from_slice(b"payload");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with will QoS 3 closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet specifies a will topic length exceeding available bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on truncated will topic bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will topic length exceeding packet closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_invalid_will_topic_length_closes_socket() {
    let kernel = spawn_kernel("ta047-w-top-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x06: will flag is 1, clean session is 1.
    // Client ID "ta47-will-len". Will topic prefix length is 100, but only 9 bytes "willTopic" follow.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x06, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-will-len"));
    rest.extend_from_slice(&100u16.to_be_bytes());
    rest.extend_from_slice(b"willTopic");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with will topic length exceeding packet closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet has a truncated variable header.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on truncated variable header,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with truncated variable header closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_truncated_connect_variable_header_closes_socket() {
    let kernel = spawn_kernel("ta047-no-hdr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Only 7 bytes in variable header: missing connect flags and keepalive bytes.
    let rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04];
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated variable header closes socket"
    );
    kernel.finish().await;
}

/// A CONNECT packet specifies a zero-length will topic string.
/// The broker refuses the connection with CONNACK code 2 and closes the socket.
/// When the broker fails to reject zero-length will topic,
/// `assert_eq!(code, 2, "CONNACK return code is 2 for zero-length will topic")` is the assertion that fails.
#[tokio::test]
async fn ta_047_will_zero_length_topic_rejected() {
    let kernel = spawn_kernel("ta047-w-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x06: will flag is 1, clean session is 1.
    // Client ID "ta47-will-empty", will topic "" (length 0), will payload "payload".
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x06, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-will-empty"));
    rest.extend_from_slice(&mqtt_str(""));
    rest.extend_from_slice(&(b"payload".len() as u16).to_be_bytes());
    rest.extend_from_slice(b"payload");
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

/// A CONNECT packet specifies will QoS 1 and will retain true.
/// The broker accepts the connection and returns CONNACK code 0.
/// When the broker fails to accept CONNECT with will QoS 1 and retain,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_047_connect_will_qos1_retain_accepted() {
    let kernel = spawn_kernel("ta047-w-q1ret", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x2C: clean session false, will flag 1, will QoS 1, will retain 1.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x2C, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-will-q1-ret"));
    rest.extend_from_slice(&mqtt_str("ta47/will/qos1"));
    rest.extend_from_slice(&(b"ta47-payload".len() as u16).to_be_bytes());
    rest.extend_from_slice(b"ta47-payload");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x20,
        "broker sends CONNACK for will with QoS 1 and retain"
    );
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false");
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies will QoS 2 and will retain false.
/// The broker accepts the connection and returns CONNACK code 0.
/// When the broker fails to accept CONNECT with will QoS 2,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_047_connect_will_qos2_accepted() {
    let kernel = spawn_kernel("ta047-w-q2", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0x14: clean session false, will flag 1, will QoS 2, will retain 0.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x14, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-will-q2"));
    rest.extend_from_slice(&mqtt_str("ta47/will/qos2"));
    rest.extend_from_slice(&(b"ta47-payload".len() as u16).to_be_bytes());
    rest.extend_from_slice(b"ta47-payload");
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK for will with QoS 2");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false");
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies will, username and password.
/// The broker accepts the connection and returns CONNACK code 0.
/// When the broker fails to accept CONNECT with will and credentials,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_047_connect_will_username_and_password_accepted() {
    let kernel = spawn_kernel("ta047-w-userpw", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Flags byte 0xC4: clean session false, will flag 1, will QoS 0, username 1, password 1.
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC4, 0x00, 0x3C];
    rest.extend_from_slice(&mqtt_str("ta47-will-up"));
    rest.extend_from_slice(&mqtt_str("ta47/will/userpw"));
    rest.extend_from_slice(&(b"ta47-payload".len() as u16).to_be_bytes());
    rest.extend_from_slice(b"ta47-payload");
    rest.extend_from_slice(&mqtt_str("ta47user"));
    rest.extend_from_slice(&mqtt_str("ta47pass"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK for will with credentials");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "session present is false");
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A CONNECT packet specifies a client identifier length with no payload bytes.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on missing client identifier bytes,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with client identifier length exceeding packet closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_047_wrong_client_id_length_closes_socket() {
    let kernel = spawn_kernel("ta047-cid-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Client ID prefix length is 1000, but no bytes follow (packet ends immediately).
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3C];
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
