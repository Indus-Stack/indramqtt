use super::support::*;
use tokio::io::AsyncReadExt;

/// A CONNECT packet specifies a persistent session with an empty client identifier.
/// The broker returns CONNACK code 2 and closes the socket.
/// When the broker fails to reject an empty client identifier on a persistent session,
/// `assert_eq!(code, 2, "CONNACK return code is 2 for empty client ID on persistent session")` is the assertion that fails.
#[tokio::test]
async fn ta_049_invalid_persistent_session_empty_client_id_rejected() {
    let kernel = spawn_kernel("ta049-empty-ps", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session false (flags 0x00), keepalive 14.
    let rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x00, 0x00, 0x0E, 0x00, 0x00,
    ];
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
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

/// A CONNECT packet provides the protocol name in mixed case.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid protocol name case,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with invalid protocol name case closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_invalid_protocol_name_case_closes_socket() {
    let kernel = spawn_kernel("ta049-proto-case", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "Mqisdp" with invalid case, level 3, flags 0x02, keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'q', b'i', b's', b'd', b'p', 0x03, 0x02, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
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

/// A CONNECT packet provides a misspelled protocol name.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on misspelled protocol name,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with misspelled protocol name closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_wrong_protocol_name_spelling_closes_socket() {
    let kernel = spawn_kernel("ta049-proto-spell", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "QMIsdp" misspelled, level 3, flags 0x02, keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'Q', b'M', b'I', b's', b'd', b'p', 0x03, 0x02, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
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
async fn ta_049_invalid_username_length_closes_socket() {
    let kernel = spawn_kernel("ta049-usr-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x82 (username flag set, clean session), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x82, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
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

/// A CONNECT packet sets will QoS 1 while the will flag is 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will flag unset with will QoS 1,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will flag unset but will QoS 1 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_will_not_set_but_qos1_closes_socket() {
    let kernel = spawn_kernel("ta049-will-qos1", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x08 (will flag 0, will QoS 1), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x08, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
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

/// A CONNECT packet sets will QoS 2 while the will flag is 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will flag unset with will QoS 2,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will flag unset but will QoS 2 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_will_not_set_but_qos2_closes_socket() {
    let kernel = spawn_kernel("ta049-will-qos2", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x10 (will flag 0, will QoS 2), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x10, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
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

/// A CONNECT packet sets will retain while the will flag is 0.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will flag unset with will retain set,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will flag unset but will retain set closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_will_not_set_but_will_retain_closes_socket() {
    let kernel = spawn_kernel("ta049-will-ret", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x20 (will flag 0, will retain set), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x20, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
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

/// A CONNECT packet sets will QoS 3 with the will flag set.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on will QoS 3,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with will QoS 3 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_will_set_with_qos3_closes_socket() {
    let kernel = spawn_kernel("ta049-will-qos3", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x1C (will flag 1, will QoS 3), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x1C, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
    rest.extend_from_slice(&mqtt_str("ta49/will"));
    rest.extend_from_slice(&mqtt_str("ta49-payload"));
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
async fn ta_049_invalid_will_topic_length_closes_socket() {
    let kernel = spawn_kernel("ta049-wtop-len", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, flags 0x06 (will flag 1, clean session 1), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x06, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-cid"));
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

/// A clean session CONNECT packet receives a CONNACK packet without session present.
/// The broker returns CONNACK with session present false and return code 0.
/// When the broker fails to set session present to false for clean session,
/// `assert!(!present, "CONNACK session present is false on clean session")` is the assertion that fails.
#[tokio::test]
async fn ta_049_connack_session_present_false_on_clean_session() {
    let kernel = spawn_kernel("ta049-sp-false", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta49-sp-false", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(
        !present,
        "CONNACK session present is false on clean session"
    );
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A persistent session reconnect receives a CONNACK packet with session present.
/// The broker returns CONNACK with session present true and return code 0.
/// When the broker fails to set session present to true on session resumption,
/// `assert!(present, "CONNACK session present is true on resumed session")` is the assertion that fails.
#[tokio::test]
async fn ta_049_connack_session_present_true_on_resumed_session() {
    let kernel = spawn_kernel("ta049-sp-true", None).await;

    // Initial connection creates persistent session with clean session false.
    let mut sock1 = dial(kernel.mqtt_port).await;
    send(&mut sock1, &connect311("ta49-sp-true-cid", false, 60)).await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(
        !present,
        "CONNACK session present is false on initial connection"
    );
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Client disconnects cleanly.
    send(&mut sock1, &[0xE0, 0x00]).await;
    drop(sock1);

    // Reconnecting with the same client identifier resumes the existing session.
    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect311("ta49-sp-true-cid", false, 60)).await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(
        present,
        "CONNACK session present is true on resumed session"
    );
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A level 3 CONNECT packet receives a CONNACK packet with zero flags.
/// The broker returns CONNACK with return code 0.
/// When the broker fails to accept an MQIsdp level 3 connection,
/// `assert_eq!(code, 0, "CONNACK return code is 0")` is the assertion that fails.
#[tokio::test]
async fn ta_049_connack_accepted_on_level3_connect() {
    let kernel = spawn_kernel("ta049-cack-v3", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Protocol name "MQIsdp", level 3, clean session true (flags 0x02), keepalive 60.
    let mut rest = vec![
        0x00, 0x06, b'M', b'Q', b'I', b's', b'd', b'p', 0x03, 0x02, 0x00, 0x3C,
    ];
    rest.extend_from_slice(&mqtt_str("ta49-v3-cid"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(!present, "CONNACK flags byte is 0 for level 3 connection");
    assert_eq!(code, 0, "CONNACK return code is 0");
    kernel.finish().await;
}

/// A DISCONNECT packet with reserved fixed header flags set closes the connection.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid DISCONNECT header flags,
/// `assert!(matches!(closed, Ok(Err(_))), "DISCONNECT with invalid fixed header flags closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_disconnect_invalid_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta049-disc-inv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta49-disc-inv", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send DISCONNECT with invalid fixed header flags 0x02 (first byte 0xE2).
    let packet = [0xE2, 0x00];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "DISCONNECT with invalid fixed header flags closes socket"
    );
    kernel.finish().await;
}

/// A DISCONNECT packet closes the client connection cleanly.
/// The broker processes DISCONNECT and terminates the socket without reply.
/// When the broker fails to terminate the socket upon receiving DISCONNECT,
/// `assert_eq!(n, 0, "socket closes with EOF upon receiving DISCONNECT")` is the assertion that fails.
#[tokio::test]
async fn ta_049_disconnect_received_closes_connection() {
    let kernel = spawn_kernel("ta049-disc-rec", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta49-disc-rec", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send clean DISCONNECT packet.
    let packet = [0xE0, 0x00];
    send(&mut sock, &packet).await;

    let mut buf = [0u8; 1];
    let res = tokio::time::timeout(STEP, sock.read(&mut buf)).await;
    let n = res
        .expect("read does not time out")
        .expect("socket read succeeds");
    assert_eq!(n, 0, "socket closes with EOF upon receiving DISCONNECT");
    kernel.finish().await;
}

/// A PUBACK packet with reserved fixed header flags set closes the connection.
/// The broker terminates the connection and closes the socket without reply.
/// When the broker fails to close the socket on invalid PUBACK header flags,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBACK with invalid fixed header flags closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_049_puback_invalid_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta049-puback-inv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta49-puback-inv", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send PUBACK with invalid fixed header flags 0x02 (first byte 0x42) and packet id 55555.
    let mut puback = vec![0x42, 0x02];
    puback.extend_from_slice(&55555u16.to_be_bytes());
    send(&mut sock, &puback).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBACK with invalid fixed header flags closes socket"
    );
    kernel.finish().await;
}

/// A PUBACK packet sent by a client is decoded and accepted by the broker.
/// The connection remains active and responds to later control packets.
/// When the broker drops or mishandles an accepted PUBACK packet,
/// `assert_eq!(head, 0xD0, "broker responds with PINGRESP confirming connection remains active after PUBACK")` is the assertion that fails.
#[tokio::test]
async fn ta_049_puback_received_accepted() {
    let kernel = spawn_kernel("ta049-puback-recv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta49-puback-rec", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send PUBACK for packet identifier 55555.
    let mut puback = vec![0x40, 0x02];
    puback.extend_from_slice(&55555u16.to_be_bytes());
    send(&mut sock, &puback).await;

    // Verify connection remains active by sending PINGREQ and receiving PINGRESP.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "broker responds with PINGRESP confirming connection remains active after PUBACK"
    );
    kernel.finish().await;
}

/// A QoS 1 publish from a client triggers an outbound PUBACK from the broker.
/// The broker acknowledges receipt with PUBACK matching the published packet identifier.
/// When the broker fails to send PUBACK in response to QoS 1 publish,
/// `assert_eq!(head, 0x40, "broker responds with PUBACK on QoS 1 publish")` is the assertion that fails.
#[tokio::test]
async fn ta_049_puback_sent_on_qos1_publish() {
    let kernel = spawn_kernel("ta049-puback-sent", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta49-puback-pub", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send QoS 1 PUBLISH with packet identifier 10.
    let pub_pkt = publish311("ta49/puback/topic", 10, 1, false, b"ta49-payload");
    send(&mut sock, &pub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40, "broker responds with PUBACK on QoS 1 publish");
    assert_eq!(body.len(), 2, "PUBACK body length is 2 bytes");
    let packet_id = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(
        packet_id, 10,
        "PUBACK packet identifier matches published packet identifier 10"
    );
    kernel.finish().await;
}
