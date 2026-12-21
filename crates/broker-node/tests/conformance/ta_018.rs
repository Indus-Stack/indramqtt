//! Conformance tests for core MQTT protocol behaviour (part 18).
//!
//! Proves that the kernel listener enforces protocol error handling on malformed packets,
//! cleans up state on clean start, queues offline messages during session expiry intervals,
//! preserves delivery QoS under QoS 2 subscriptions, handles empty topic levels, and
//! multiplexes deliveries across distinct topic streams over real TCP sockets.

use super::support::*;

/// Waits until the client id leaves the active client list.
async fn wait_client_detached(api_port: u16, client_id: &str) {
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");
    let deadline = std::time::Instant::now() + STEP;
    loop {
        if let Ok(res) = http
            .get(format!("{base}/api/v1/clients_v2"))
            .bearer_auth(API_KEY)
            .send()
            .await
        {
            if let Ok(text) = res.text().await {
                if let Ok(body) = serde_json::from_str::<serde_json::Value>(&text) {
                    if let Some(data) = body.get("data").and_then(|v| v.as_array()) {
                        if !data.iter().any(|row| {
                            row.get("clientid").and_then(|v| v.as_str()) == Some(client_id)
                                && row
                                    .get("connected")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(true)
                        }) {
                            return;
                        }
                    }
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "client detached before deadline"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// An incoming PUBLISH packet with topic alias 0 is rejected.
/// The broker sends PUBACK with reason code 0x94 and DISCONNECT with reason code 0x94.
/// When the broker fails to reject topic alias 0 with PUBACK 0x94,
/// `assert_eq!(body[2], 0x94, "PUBACK reason code is Topic Alias Invalid (0x94)")` is the assertion that fails.
#[tokio::test]
async fn ta_018_publish_invalid_topic_alias_zero_disconnects() {
    let kernel = spawn_kernel("ta-018-alias-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta18-alias-zero-cli", true, 60, 10)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let pub_pkt = publish5("ta18/alias/zero", 1, 1, false, Some(0), b"alias-zero-data");
    send(&mut sock, &pub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40, "QoS 1 publish answers PUBACK");
    assert_eq!(
        body[2], 0x94,
        "PUBACK reason code is Topic Alias Invalid (0x94)"
    );

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "rejection triggers DISCONNECT");
    assert_eq!(body[0], 0x94, "DISCONNECT reason code is 0x94");

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT"
    );

    kernel.finish().await;
}

/// An incoming SUBSCRIBE packet without topic filters is a protocol error.
/// The broker sends DISCONNECT with reason code 0x82 and closes the socket.
/// When the broker fails to send DISCONNECT 0x82 for empty topic filters,
/// `assert_eq!(body[0], 0x82, "SUBSCRIBE without topic filter receives DISCONNECT 0x82 Protocol Error")` is the assertion that fails.
#[tokio::test]
async fn ta_018_subscribe_empty_filters_disconnects() {
    let kernel = spawn_kernel("ta-018-sub-empty", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta18-sub-empty-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let empty_sub = [0x82, 0x03, 0x00, 0x01, 0x00];
    send(&mut sock, &empty_sub).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "SUBSCRIBE without topic filter receives DISCONNECT"
    );
    assert_eq!(
        body[0], 0x82,
        "SUBSCRIBE without topic filter receives DISCONNECT 0x82 Protocol Error"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "connection closes after DISCONNECT"
    );

    kernel.finish().await;
}

/// An incoming UNSUBSCRIBE packet without topic filters is a protocol error.
/// The broker sends DISCONNECT with reason code 0x82 and closes the socket.
/// When the broker fails to send DISCONNECT 0x82 for empty topic filters,
/// `assert_eq!(body[0], 0x82, "UNSUBSCRIBE without topic filter receives DISCONNECT 0x82 Protocol Error")` is the assertion that fails.
#[tokio::test]
async fn ta_018_unsubscribe_empty_filters_disconnects() {
    let kernel = spawn_kernel("ta-018-unsub-empty", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta18-unsub-empty-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let empty_unsub = [0xA2, 0x03, 0x00, 0x01, 0x00];
    send(&mut sock, &empty_unsub).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "UNSUBSCRIBE without topic filter receives DISCONNECT"
    );
    assert_eq!(
        body[0], 0x82,
        "UNSUBSCRIBE without topic filter receives DISCONNECT 0x82 Protocol Error"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "connection closes after DISCONNECT"
    );

    kernel.finish().await;
}

/// An incoming PUBLISH packet with an empty topic name and no topic alias is a protocol error.
/// The broker sends DISCONNECT with reason code 0x82 and closes the connection.
/// When the broker fails to reject an empty topic name with DISCONNECT 0x82,
/// `assert_eq!(body[0], 0x82, "PUBLISH with empty topic name receives DISCONNECT 0x82 Protocol Error")` is the assertion that fails.
#[tokio::test]
async fn ta_018_publish_empty_topic_name_disconnects() {
    let kernel = spawn_kernel("ta-018-pub-empty", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta18-pub-empty-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let empty_pub = [0x30, 0x03, 0x00, 0x00, 0x00];
    send(&mut sock, &empty_pub).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "PUBLISH with empty topic receives DISCONNECT");
    assert_eq!(
        body[0], 0x82,
        "PUBLISH with empty topic name receives DISCONNECT 0x82 Protocol Error"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "connection closes after DISCONNECT"
    );

    kernel.finish().await;
}

/// Connecting with clean_start true drops existing persistent session state and queued messages.
/// When the broker fails to drop queued messages from a previous session on clean start,
/// `assert_eq!(deliv.payload, b"msg-renewed", "reconnecting with clean_start true receives only message published after renewal")` is the assertion that fails.
#[tokio::test]
async fn ta_018_clean_start_drops_subscriptions() {
    let kernel = spawn_kernel("ta-018-cs-drop", None).await;
    let client_id = "ta18-cs-drop-client";
    let topic = "ta18/cs/drop";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock1, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock1).await;
    assert_eq!(head, 0x90);

    send(&mut sock1, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta18-cs-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 10, 1, false, None, b"msg-initial"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body[0..2], [0x00, 0x0A]);

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(!present, "clean_start true returns session_present false");

    send(&mut sock2, &subscribe_v5(2, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock2).await;
    assert_eq!(head, 0x90);

    send(
        &mut pub_sock,
        &publish5(topic, 11, 1, false, None, b"msg-renewed"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x30);
    let deliv = parse_publish5(head, &body);
    assert_eq!(
        deliv.payload, b"msg-renewed",
        "reconnecting with clean_start true receives only message published after renewal"
    );
    send(&mut sock2, &ack(0x40, deliv.packet_id)).await;

    send(&mut sock2, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock3 = dial(kernel.mqtt_port).await;
    send(
        &mut sock3,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock3).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(present, "clean_start false resumes persistent session");

    send(
        &mut pub_sock,
        &publish5(topic, 12, 1, false, None, b"msg-resumed"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sock3).await;
    assert_eq!(head & 0xF0, 0x30);
    let deliv3 = parse_publish5(head, &body);
    assert_eq!(deliv3.payload, b"msg-resumed");
    send(&mut sock3, &ack(0x40, deliv3.packet_id)).await;

    send(&mut sock3, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A persistent session disconnected with an active Session Expiry Interval queues QoS 1 messages.
/// When the broker fails to deliver queued QoS 1 messages on reconnect,
/// `assert_eq!(delivery.payload, b"exp-q1-data", "reconnected persistent session receives queued QoS 1 message")` is the assertion that fails.
#[tokio::test]
async fn ta_018_session_expiry_interval_queues_qos1() {
    let kernel = spawn_kernel("ta-018-exp-q1", None).await;
    let client_id = "ta18-exp-q1-client";
    let topic = "ta18/exp/qos1";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock1, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock1).await;
    assert_eq!(head, 0x90);

    send(&mut sock1, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta18-exp-q1-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 10, 1, false, None, b"exp-q1-data"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(body[0..2], [0x00, 0x0A]);

    let mut resume_sock = dial(kernel.mqtt_port).await;
    send(
        &mut resume_sock,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(present, "resumed session returns session_present true");

    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let delivery = parse_publish5(head, &body);
    assert_eq!(
        delivery.payload, b"exp-q1-data",
        "reconnected persistent session receives queued QoS 1 message"
    );
    send(&mut resume_sock, &ack(0x40, delivery.packet_id)).await;

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A persistent session disconnected with an active Session Expiry Interval queues QoS 2 messages.
/// When the broker fails to deliver queued QoS 2 messages on reconnect,
/// `assert_eq!(delivery.payload, b"exp-q2-data", "reconnected persistent session receives queued QoS 2 message")` is the assertion that fails.
#[tokio::test]
async fn ta_018_session_expiry_interval_queues_qos2() {
    let kernel = spawn_kernel("ta-018-exp-q2", None).await;
    let client_id = "ta18-exp-q2-client";
    let topic = "ta18/exp/qos2";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock1, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sock1).await;
    assert_eq!(head, 0x90);

    send(&mut sock1, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta18-exp-q2-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 10, 2, false, None, b"exp-q2-data"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50, "publisher receives PUBREC");
    let pid = u16::from_be_bytes([body[0], body[1]]);
    send(&mut pub_sock, &ack(0x62, pid)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70, "publisher receives PUBCOMP");

    let mut resume_sock = dial(kernel.mqtt_port).await;
    send(
        &mut resume_sock,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(present, "resumed session returns session_present true");

    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let delivery = parse_publish5(head, &body);
    assert_eq!(
        delivery.payload, b"exp-q2-data",
        "reconnected persistent session receives queued QoS 2 message"
    );
    send(&mut resume_sock, &ack(0x50, delivery.packet_id)).await;
    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head, 0x62, "subscriber receives PUBREL");
    let rel_pid = u16::from_be_bytes([body[0], body[1]]);
    send(&mut resume_sock, &ack(0x70, rel_pid)).await;

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// When subscribed with QoS 2, messages published at QoS 0, 1, and 2 deliver at their original QoS.
/// When the broker fails to deliver published QoS 2 with QoS 2,
/// `assert_eq!(deliv_qos, 2, "QoS 2 publish is delivered with QoS 2 under QoS 2 subscription")` is the assertion that fails.
#[tokio::test]
async fn ta_018_publish_delivery_matches_published_qos() {
    let kernel = spawn_kernel("ta-018-pub-persist", None).await;
    let topic = "ta18/qos/levels/t1";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta18-qos-levels-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta18/qos/levels/#", 2)], 0),
    )
    .await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta18-qos-levels-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // 1. Publish QoS 0.
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"level-zero"),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!((head >> 1) & 0x03, 0);
    let msg0 = parse_publish5(head, &body);
    assert_eq!(msg0.payload, b"level-zero");

    // 2. Publish QoS 1.
    send(
        &mut pub_sock,
        &publish5(topic, 20, 1, false, None, b"level-one"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!((head >> 1) & 0x03, 1);
    let msg1 = parse_publish5(head, &body);
    assert_eq!(msg1.payload, b"level-one");
    send(&mut sub_sock, &ack(0x40, msg1.packet_id)).await;

    // 3. Publish QoS 2.
    send(
        &mut pub_sock,
        &publish5(topic, 21, 2, false, None, b"level-two"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    let pid = u16::from_be_bytes([body[0], body[1]]);
    send(&mut pub_sock, &ack(0x62, pid)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let (head, body) = recv(&mut sub_sock).await;
    let deliv_qos = (head >> 1) & 0x03;
    assert_eq!(
        deliv_qos, 2,
        "QoS 2 publish is delivered with QoS 2 under QoS 2 subscription"
    );
    let msg2 = parse_publish5(head, &body);
    assert_eq!(msg2.payload, b"level-two");
    send(&mut sub_sock, &ack(0x50, msg2.packet_id)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x62);
    let rel_pid = u16::from_be_bytes([body[0], body[1]]);
    send(&mut sub_sock, &ack(0x70, rel_pid)).await;

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Messages published to topics with empty levels match filters with matching empty levels.
/// Non-matching level counts or paths are not delivered.
/// When the broker delivers non-matching messages or fails to match empty levels,
/// `assert_eq!(received_payloads, vec![b"payload-empty-2".to_vec(), b"payload-empty-3".to_vec(), b"payload-empty-4".to_vec()], "only messages matching empty topic level filter are delivered")` is the assertion that fails.
#[tokio::test]
async fn ta_018_publish_empty_topic_levels() {
    let kernel = spawn_kernel("ta-018-empty-levels", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5("ta18-empty-levels-sub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[("ta18//+//#", 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta18-empty-levels-pub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let messages = [
        ("ta18//1", b"payload-empty-1".as_slice()),
        ("ta18//1/", b"payload-empty-2".as_slice()),
        ("ta18//2//", b"payload-empty-3".as_slice()),
        ("ta18//2//foo", b"payload-empty-4".as_slice()),
        ("ta18//2/foo", b"payload-empty-5".as_slice()),
        ("ta18/3/bar", b"payload-empty-6".as_slice()),
    ];

    for (idx, (topic, payload)) in messages.iter().enumerate() {
        send(
            &mut pub_sock,
            &publish5(topic, (idx + 1) as u16, 1, false, None, payload),
        )
        .await;
        let (head, _) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40);
    }

    let mut received_payloads = Vec::new();
    for _ in 0..3 {
        let (head, body) = recv(&mut sub_sock).await;
        assert_eq!(head & 0xF0, 0x30);
        let msg = parse_publish5(head, &body);
        received_payloads.push(msg.payload);
        send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;
    }

    assert_eq!(
        received_payloads,
        vec![
            b"payload-empty-2".to_vec(),
            b"payload-empty-3".to_vec(),
            b"payload-empty-4".to_vec(),
        ],
        "only messages matching empty topic level filter are delivered"
    );

    let quiet = tokio::time::timeout(QUIET, recv(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "no further messages delivered for non-matching empty level topics"
    );

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Under a QoS 1 subscription, messages published at QoS 0 and QoS 1 deliver with their original QoS.
/// When the broker fails to preserve QoS 0 delivery under a QoS 1 subscription,
/// `assert_eq!(deliv_qos, 0, "QoS 0 message delivered with QoS 0 under QoS 1 subscription")` is the assertion that fails.
#[tokio::test]
async fn ta_018_qos0_delivery_under_qos1_subscription() {
    let kernel = spawn_kernel("ta-018-mixed-qos", None).await;
    let topic = "ta18/mixed/qos/1";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta18-mixed-qos-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta18/mixed/qos/#", 1)], 0),
    )
    .await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta18-mixed-qos-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // 1. QoS 0 message.
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"mixed-0a"),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    let deliv_qos0a = (head >> 1) & 0x03;
    assert_eq!(
        deliv_qos0a, 0,
        "QoS 0 message delivered with QoS 0 under QoS 1 subscription"
    );
    let msg0a = parse_publish5(head, &body);
    assert_eq!(msg0a.payload, b"mixed-0a");

    // 2. QoS 1 message.
    send(
        &mut pub_sock,
        &publish5(topic, 30, 1, false, None, b"mixed-1"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    let deliv_qos1 = (head >> 1) & 0x03;
    assert_eq!(deliv_qos1, 1, "QoS 1 message delivered with QoS 1");
    let msg1 = parse_publish5(head, &body);
    assert_eq!(msg1.payload, b"mixed-1");
    send(&mut sub_sock, &ack(0x40, msg1.packet_id)).await;

    // 3. QoS 0 message.
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"mixed-0b"),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    let deliv_qos0b = (head >> 1) & 0x03;
    assert_eq!(deliv_qos0b, 0, "second QoS 0 message delivered with QoS 0");
    let msg0b = parse_publish5(head, &body);
    assert_eq!(msg0b.payload, b"mixed-0b");

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Under a wildcard subscription, messages published across multiple distinct topic streams deliver reliably.
/// When the broker drops deliveries across distinct topic streams,
/// `assert_eq!(received.len(), 3, "subscriber receives all messages published across distinct topic streams")` is the assertion that fails.
#[tokio::test]
async fn ta_018_multi_topic_stream_delivery() {
    let kernel = spawn_kernel("ta-018-streams", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta18-streams-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[("ta18/streams/#", 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta18-streams-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let topics = [
        ("ta18/streams/a", b"stream-a".as_slice()),
        ("ta18/streams/b", b"stream-b".as_slice()),
        ("ta18/streams/c", b"stream-c".as_slice()),
    ];

    for (idx, (topic, payload)) in topics.iter().enumerate() {
        send(
            &mut pub_sock,
            &publish5(topic, (idx + 10) as u16, 1, false, None, payload),
        )
        .await;
        let (head, _) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40);
    }

    let mut received = Vec::new();
    for _ in 0..3 {
        let (head, body) = recv(&mut sub_sock).await;
        assert_eq!(head & 0xF0, 0x30);
        let msg = parse_publish5(head, &body);
        received.push((msg.topic, msg.payload));
        send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;
    }

    assert_eq!(
        received.len(),
        3,
        "subscriber receives all messages published across distinct topic streams"
    );
    assert_eq!(received[0].1, b"stream-a");
    assert_eq!(received[1].1, b"stream-b");
    assert_eq!(received[2].1, b"stream-c");

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
