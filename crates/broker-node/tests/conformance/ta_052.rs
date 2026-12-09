use super::support::*;

/// Helper to build an MQTT 3.1 CONNECT packet with protocol name "MQIsdp" and level 3.
fn connect31(client_id: &str, clean: bool, keepalive: u16) -> Vec<u8> {
    let mut rest = vec![
        0x00,
        0x06,
        b'M',
        b'Q',
        b'I',
        b's',
        b'd',
        b'p',
        0x03,
        if clean { 0x02 } else { 0x00 },
        (keepalive >> 8) as u8,
        (keepalive & 0xFF) as u8,
    ];
    rest.extend_from_slice(&mqtt_str(client_id));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// A client sends a SUBSCRIBE packet without topic filters.
/// The broker rejects the packet as malformed and closes the connection.
/// When the broker fails to close the connection on an empty SUBSCRIBE packet,
/// `assert!(matches!(closed, Ok(Err(_))), "empty SUBSCRIBE closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_052_empty_subscribe_closes_socket() {
    let kernel = spawn_kernel("ta052-empty-sub", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-empty-sub-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let packet = [0x82, 0x02, 0xD9, 0x03];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "empty SUBSCRIBE closes socket"
    );
    kernel.finish().await;
}

/// An MQTT 3.1 client sends a SUBSCRIBE packet with invalid fixed header flags.
/// The broker terminates the connection and closes the socket.
/// When the broker fails to reject invalid SUBSCRIBE header flags in MQTT 3.1,
/// `assert!(matches!(closed, Ok(Err(_))), "invalid SUBSCRIBE header flags close socket for MQTT 3.1")` is the assertion that fails.
#[tokio::test]
async fn ta_052_subscribe_invalid_header_mqtt31_closes_socket() {
    let kernel = spawn_kernel("ta052-inv-hdr31", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect31("ta52-inv-hdr31-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let mut rest = Vec::new();
    rest.extend_from_slice(&55555u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta52/inv/a"));
    rest.push(1);
    rest.extend_from_slice(&mqtt_str("ta52/inv/b"));
    rest.push(2);
    let mut packet = vec![0x84];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "invalid SUBSCRIBE header flags close socket for MQTT 3.1"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 client sends a SUBSCRIBE packet with invalid fixed header flags.
/// The broker terminates the connection and closes the socket.
/// When the broker fails to reject invalid SUBSCRIBE header flags in MQTT 3.1.1,
/// `assert!(matches!(closed, Ok(Err(_))), "invalid SUBSCRIBE header flags close socket for MQTT 3.1.1")` is the assertion that fails.
#[tokio::test]
async fn ta_052_subscribe_invalid_header_mqtt311_closes_socket() {
    let kernel = spawn_kernel("ta052-inv-hdr311", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-inv-hdr311-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let mut rest = Vec::new();
    rest.extend_from_slice(&55555u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta52/inv/a"));
    rest.push(1);
    rest.extend_from_slice(&mqtt_str("ta52/inv/b"));
    rest.push(2);
    let mut packet = vec![0x84];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "invalid SUBSCRIBE header flags close socket for MQTT 3.1.1"
    );
    kernel.finish().await;
}

/// A client sends a SUBSCRIBE packet with packet identifier 0.
/// The broker rejects the packet as malformed and closes the connection.
/// When the broker accepts packet identifier 0 in SUBSCRIBE,
/// `assert!(matches!(closed, Ok(Err(_))), "SUBSCRIBE with packet id 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_052_subscribe_zero_packet_id_closes_socket() {
    let kernel = spawn_kernel("ta052-zero-pid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-zero-pid-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let mut rest = Vec::new();
    rest.extend_from_slice(&0u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta52/zero/pid"));
    rest.push(1);
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "SUBSCRIBE with packet id 0 closes socket"
    );
    kernel.finish().await;
}

/// A client sends a SUBSCRIBE packet containing an empty topic filter.
/// The broker rejects the packet as malformed and closes the connection.
/// When the broker accepts an empty topic filter in SUBSCRIBE,
/// `assert!(matches!(closed, Ok(Err(_))), "SUBSCRIBE with empty topic filter closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_052_subscription_has_empty_topic_closes_socket() {
    let kernel = spawn_kernel("ta052-empty-top", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-empty-top-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let mut rest = Vec::new();
    rest.extend_from_slice(&55555u16.to_be_bytes());
    rest.extend_from_slice(&[0x00, 0x00]);
    rest.push(0);
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "SUBSCRIBE with empty topic filter closes socket"
    );
    kernel.finish().await;
}

/// A client sends a truncated SUBSCRIBE packet with a 1-byte packet identifier.
/// The broker rejects the packet as truncated and closes the connection.
/// When the broker fails to close the connection on a truncated SUBSCRIBE packet,
/// `assert!(matches!(closed, Ok(Err(_))), "truncated SUBSCRIBE packet closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_052_subscription_truncated_packet_id_closes_socket() {
    let kernel = spawn_kernel("ta052-trunc-pid", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-trunc-pid-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let packet = [0x82, 0x01, 0x05];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "truncated SUBSCRIBE packet closes socket"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 client sends a PUBREL packet with invalid fixed header flags.
/// The broker rejects the packet as malformed and closes the connection.
/// When the broker fails to reject invalid PUBREL header flags,
/// `assert!(matches!(closed, Ok(Err(_))), "PUBREL with invalid header flags closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_052_pubrel_invalid_header_flags_closes_socket() {
    let kernel = spawn_kernel("ta052-inv-prel", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-inv-prel-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let packet = [0x60, 0x02, 0xD9, 0x03];
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "PUBREL with invalid header flags closes socket"
    );
    kernel.finish().await;
}

/// A client sends a PUBREL packet during QoS 2 message delivery.
/// The broker receives the packet and replies with PUBCOMP.
/// When the broker fails to reply with PUBCOMP on receiving PUBREL,
/// `assert_eq!(head, 0x70, "broker responds with PUBCOMP on PUBREL")` is the assertion that fails.
#[tokio::test]
async fn ta_052_pubrel_received_replies_pubcomp() {
    let kernel = spawn_kernel("ta052-prel-recv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-prel-recv-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    send(
        &mut sock,
        &publish311("ta52/pubrel/recv", 10, 2, false, b"qos2-payload"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x50, "broker responds with PUBREC on QoS 2 publish");
    assert_eq!(
        body,
        vec![0x00, 0x0A],
        "PUBREC packet identifier matches 10"
    );

    send(&mut sock, &[0x62, 0x02, 0x00, 0x0A]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x70, "broker responds with PUBCOMP on PUBREL");
    assert_eq!(
        body,
        vec![0x00, 0x0A],
        "PUBCOMP packet identifier matches 10"
    );
    kernel.finish().await;
}

/// A subscriber acknowledges a QoS 2 publish message by sending PUBREC.
/// The broker replies with a PUBREL packet matching the packet identifier.
/// When the broker fails to send PUBREL after receiving subscriber PUBREC,
/// `assert_eq!(head, 0x62, "broker sends PUBREL with fixed header 0x62")` is the assertion that fails.
#[tokio::test]
async fn ta_052_pubrel_sent_on_subscriber_pubrec() {
    let kernel = spawn_kernel("ta052-prel-sent", None).await;
    let mut sub = dial(kernel.mqtt_port).await;

    send(&mut sub, &connect311("ta52-prel-sub", true, 60)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20, "subscriber receives CONNACK");
    assert_eq!(parse_connack311(&body).1, 0);

    send(&mut sub, &subscribe(1, &[("ta52/pubrel/out", 2)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90, "subscriber receives SUBACK");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta52-prel-pub", true, 60)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20, "publisher receives CONNACK");
    assert_eq!(parse_connack311(&body).1, 0);

    send(
        &mut pub_sock,
        &publish311("ta52/pubrel/out", 1, 2, false, b"qos2-out"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50, "publisher receives PUBREC");

    send(&mut pub_sock, &ack(0x62, 1)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70, "publisher receives PUBCOMP");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30, "subscriber receives PUBLISH");
    let pub_msg = parse_publish(head, &body);
    assert_eq!(pub_msg.qos, 2, "message QoS is 2");
    let pid = pub_msg.packet_id;

    let mut pubrec = vec![0x50, 0x02];
    pubrec.extend_from_slice(&pid.to_be_bytes());
    send(&mut sub, &pubrec).await;

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x62, "broker sends PUBREL with fixed header 0x62");
    assert_eq!(
        body,
        pid.to_be_bytes(),
        "PUBREL packet identifier matches published packet identifier"
    );

    let mut pubcomp = vec![0x70, 0x02];
    pubcomp.extend_from_slice(&pid.to_be_bytes());
    send(&mut sub, &pubcomp).await;

    kernel.finish().await;
}

/// An MQTT 3.1.1 client subscribes with multiple topic filters.
/// The broker returns SUBACK with granted QoS levels and failure codes.
/// When the broker fails to encode return codes in SUBACK,
/// `assert_eq!(&body[2..], &[0x00, 0x01, 0x02, 0x80], "SUBACK returns granted QoS and failure codes")` is the assertion that fails.
#[tokio::test]
async fn ta_052_suback_mqtt311_return_codes() {
    let kernel = spawn_kernel("ta052-suback-311", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-suback-311-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let sub_pkt = subscribe(
        10,
        &[
            ("ta52/suback/q0", 0),
            ("ta52/suback/q1", 1),
            ("ta52/suback/q2", 2),
            ("$delayed/60/ta52/denied", 0),
        ],
    );
    send(&mut sock, &sub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "broker responds with SUBACK");
    assert_eq!(&body[..2], &[0x00, 0x0A], "packet id matches 10");
    assert_eq!(
        &body[2..],
        &[0x00, 0x01, 0x02, 0x80],
        "SUBACK returns granted QoS and failure codes"
    );
    kernel.finish().await;
}

/// An MQTT 3.1 client subscribes with QoS 0, QoS 1, and QoS 2.
/// The broker returns SUBACK with granted QoS codes.
/// When the broker fails to return granted QoS codes in MQTT 3.1,
/// `assert_eq!(&body[2..], &[0x00, 0x01, 0x02], "SUBACK returns granted QoS 0, 1, 2")` is the assertion that fails.
#[tokio::test]
async fn ta_052_suback_mqtt31_return_codes() {
    let kernel = spawn_kernel("ta052-suback-31", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect31("ta52-suback-31-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let sub_pkt = subscribe(
        10,
        &[
            ("ta52/suback/31/q0", 0),
            ("ta52/suback/31/q1", 1),
            ("ta52/suback/31/q2", 2),
        ],
    );
    send(&mut sock, &sub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "broker responds with SUBACK on MQTT 3.1");
    assert_eq!(&body[..2], &[0x00, 0x0A], "packet id matches 10");
    assert_eq!(
        &body[2..],
        &[0x00, 0x01, 0x02],
        "SUBACK returns granted QoS 0, 1, 2"
    );
    kernel.finish().await;
}

/// An MQTT 3.1 client subscribes to 1000 topics with QoS 0.
/// The broker returns a large SUBACK with multibyte remaining length.
/// When the broker fails to return all 1000 return codes in a large SUBACK,
/// `assert!(body[2..].iter().all(|&c| c == 0), "all 1000 return codes are 0")` is the assertion that fails.
#[tokio::test]
async fn ta_052_suback_mqtt31_huge_size_return_codes() {
    let kernel = spawn_kernel("ta052-huge-sub", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect31("ta52-huge-sub-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let mut topics: Vec<String> = Vec::with_capacity(1000);
    for i in 0..1000 {
        topics.push(format!("s/{i}"));
    }
    let subs: Vec<(&str, u8)> = topics.iter().map(|s| (s.as_str(), 0u8)).collect();
    let sub_pkt = subscribe(10, &subs);
    send(&mut sock, &sub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x90,
        "broker responds with SUBACK on 1000 subscriptions"
    );
    assert_eq!(body.len(), 1002, "SUBACK body length is 1002 bytes");
    assert_eq!(&body[..2], &[0x00, 0x0A], "packet id matches 10");
    assert!(
        body[2..].iter().all(|&c| c == 0),
        "all 1000 return codes are 0"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 SUBACK packet omits MQTT 5 reason strings and user properties.
/// The broker formats the packet payload without properties.
/// When the broker erroneously includes properties in an MQTT 3.1.1 SUBACK,
/// `assert_eq!(body.len(), 6, "SUBACK body length is 6 bytes with no properties")` is the assertion that fails.
#[tokio::test]
async fn ta_052_suback_mqtt311_omits_properties() {
    let kernel = spawn_kernel("ta052-omit-props", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-omit-props-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let sub_pkt = subscribe(
        10,
        &[
            ("ta52/omit/q0", 0),
            ("ta52/omit/q1", 1),
            ("ta52/omit/q2", 2),
            ("$delayed/60/ta52/omit/denied", 0),
        ],
    );
    send(&mut sock, &sub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "broker responds with SUBACK");
    assert_eq!(
        body.len(),
        6,
        "SUBACK body length is 6 bytes with no properties"
    );
    assert_eq!(&body[..2], &[0x00, 0x0A], "packet id matches 10");
    assert_eq!(
        &body[2..],
        &[0x00, 0x01, 0x02, 0x80],
        "SUBACK encodes return codes directly after packet ID"
    );
    kernel.finish().await;
}

/// A client sends a valid SUBSCRIBE packet with topic filters and QoS levels.
/// The broker creates the subscriptions and returns SUBACK.
/// When the broker fails to return SUBACK on valid subscribe,
/// `assert_eq!(head, 0x90, "broker responds with SUBACK")` is the assertion that fails.
#[tokio::test]
async fn ta_052_subscribe_received_grants_subscriptions() {
    let kernel = spawn_kernel("ta052-sub-recv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-sub-recv-cli", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker sends CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    let sub_pkt = subscribe(55555, &[("ta52/sub/a", 1), ("ta52/sub/b", 2)]);
    send(&mut sock, &sub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "broker responds with SUBACK");
    assert_eq!(&body[..2], &[0xD9, 0x03], "packet id matches 55555");
    assert_eq!(
        &body[2..],
        &[0x01, 0x02],
        "SUBACK confirms granted QoS 1 and 2"
    );
    kernel.finish().await;
}

/// A client sends SUBSCRIBE with a 65535-byte topic filter.
/// The broker accepts it and returns SUBACK with granted QoS.
/// Assertion that fails without the fix: `assert_eq!(head, 0x90, "broker responds with SUBACK for 65535-byte filter")`.
#[tokio::test]
async fn test_subscribe_topic_length_max() {
    let kernel = spawn_kernel("ta052-max-filter", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta52-max-filter-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    let filter = "f".repeat(65535);
    send(&mut sock, &subscribe_v5(7, &[(&filter, 1)], 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0x90,
        "broker responds with SUBACK for 65535-byte filter"
    );
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 7);
    assert_eq!(body[3], 1);
    kernel.finish().await;
}

/// An MQTT 5.0 client sends SUBSCRIBE whose topic filter contains a null character.
/// The broker sends DISCONNECT 0x82 and closes the connection.
/// Assertion that fails without the fix: `assert_eq!(head, 0xE0, "broker sends DISCONNECT for null byte in topic filter")`.
#[tokio::test]
async fn test_subscription_has_null_byte_received() {
    let kernel = spawn_kernel("ta052-null-filter", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta52-null-filter-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    let filter = "a b";
    send(&mut sock, &subscribe_v5(8, &[(filter, 0)], 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "broker sends DISCONNECT for null byte in topic filter"
    );
    assert_eq!(body, vec![0x81]);
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(matches!(closed, Ok(Err(_))));
    kernel.finish().await;
}

/// An MQTT 3.1.1 client sends SUBSCRIBE with requested QoS 3.
/// The broker closes the connection without sending SUBACK.
/// Assertion that fails without the fix: `assert!(matches!(closed, Ok(Err(_))), "broker closes socket on QoS > 2")`.
#[tokio::test]
async fn test_subscription_qos_higher_than_2_received() {
    let kernel = spawn_kernel("ta052-qos-gt2", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-qos-gt2-cli", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &subscribe(9, &[("ta52/bad/qos", 3)])).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker closes socket on QoS > 2"
    );
    kernel.finish().await;
}

/// An MQTT 3.1.1 client sends SUBSCRIBE with an options byte outside 0..=2.
/// The broker closes the connection without sending SUBACK.
/// Assertion that fails without the fix: `assert!(matches!(closed, Ok(Err(_))), "broker closes socket on invalid QoS byte")`.
#[tokio::test]
async fn test_subscription_qos_lower_than_0_received() {
    let kernel = spawn_kernel("ta052-qos-oob", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311("ta52-qos-oob-cli", true, 60)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &subscribe(10, &[("ta52/bad/opts", 0xFF)])).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker closes socket on invalid QoS byte"
    );
    kernel.finish().await;
}
