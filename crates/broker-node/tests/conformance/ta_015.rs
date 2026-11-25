//! Conformance tests for core MQTT protocol behaviour (part 15).
//!
//! Proves that the kernel listener enforces packet size limits, delivers will messages,
//! transmits large frames, and processes batch subscriptions over real TCP sockets.

use super::support::*;

/// Builds an MQTT 5 CONNECT packet with a last will message.
fn connect5_will(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    // Connect flags: clean_start (0x02) | will_flag (0x04) = 0x06.
    rest.push(0x06);
    rest.extend_from_slice(&keepalive.to_be_bytes());
    // Connect properties length is 0.
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(client_id));
    // Will properties length is 0.
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// An incoming MQTT 5.0 PUBLISH packet exceeding the configured maximum packet size receives DISCONNECT 0x95 and closes the socket.
/// When the broker fails to reject an oversize PUBLISH packet with DISCONNECT 0x95,
/// `assert_eq!(body[0], 0x95, "oversized PUBLISH receives DISCONNECT 0x95 Packet too large")` is the assertion that fails.
#[tokio::test]
async fn ta_015_publish_packet_too_large() {
    let kernel = boot_kernel(
        "ta-015-pub-large",
        None,
        "\n[session]\nmax_packet_size = 1024\n",
    )
    .await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta15-pub-large-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    assert_eq!(connack5_max_packet(&body), Some(1024));

    // Send a PUBLISH packet with payload size exceeding the 1024-byte packet limit.
    let payload = vec![0x41u8; 1200];
    let pub_pkt = publish5("ta15/pub/large", 1, 1, false, None, &payload);
    assert!(pub_pkt.len() > 1024);

    send(&mut sock, &pub_pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0, "oversized PUBLISH receives DISCONNECT");
    assert_eq!(
        body[0], 0x95,
        "oversized PUBLISH receives DISCONNECT 0x95 Packet too large"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "oversized PUBLISH closes socket"
    );

    kernel.finish().await;
}

/// An MQTT 5.0 client disconnecting with reason code 0x04 publishes its Will message to subscribers. Disconnecting with reason code 0x00 suppresses the Will message.
/// When the broker fails to publish the Will message on DISCONNECT 0x04,
/// `assert_eq!(pub_msg.payload, will_payload, "subscriber receives will message on DISCONNECT with reason code 0x04")` is the assertion that fails.
#[tokio::test]
async fn ta_015_connect_will_message() {
    let kernel = spawn_kernel("ta-015-will-msg", None).await;
    let topic = "ta15/will/topic";
    let will_payload = b"ta15-will-payload";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5_will("ta15-will-pub", 60, topic, will_payload),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta15-will-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    // DISCONNECT packet with reason code 0x04 requests Will message publication.
    send(&mut pub_sock, &[0xE0, 0x01, 0x04]).await;

    let (head, body) = recv(&mut sub_sock).await;
    let pub_msg = parse_publish5(head, &body);
    assert_eq!(pub_msg.topic, topic);
    assert_eq!(
        pub_msg.payload, will_payload,
        "subscriber receives will message on DISCONNECT with reason code 0x04"
    );

    send(&mut sub_sock, &[0xE0, 0x00]).await;

    // Verify clean DISCONNECT with reason code 0x00 suppresses the Will message.
    let mut clean_pub = dial(kernel.mqtt_port).await;
    send(
        &mut clean_pub,
        &connect5_will("ta15-will-clean-pub", 60, topic, will_payload),
    )
    .await;
    let (head, body) = recv(&mut clean_pub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut clean_sub = dial(kernel.mqtt_port).await;
    send(
        &mut clean_sub,
        &connect5("ta15-will-clean-sub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut clean_sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut clean_sub, &subscribe_v5(2, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut clean_sub).await;
    assert_eq!(head, 0x90);

    send(&mut clean_pub, &[0xE0, 0x00]).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut clean_sub)).await;
    assert!(
        quiet.is_err(),
        "no will message arrives after clean DISCONNECT"
    );

    send(&mut clean_sub, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// An MQTT 5.0 client publishes and receives large QoS 1 messages of varying sizes up to 120,000 bytes with payload integrity.
/// When the broker fails to deliver all 4 large QoS 1 messages,
/// `assert_eq!(received.len(), 4, "all 4 large QoS 1 messages are received")` is the assertion that fails.
#[tokio::test]
async fn ta_015_basic_large_packets() {
    let kernel = spawn_kernel("ta-015-basic-large", None).await;
    let topic = "ta15/large/topic";

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta15-large-client", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x90);

    let sizes = [120usize, 1200, 12000, 120000];
    let mut received = Vec::new();

    for (idx, &size) in sizes.iter().enumerate() {
        let pid = (idx as u16) + 10;
        let payload = vec![b'K'; size];
        send(&mut sock, &publish5(topic, pid, 1, false, None, &payload)).await;

        let mut got_puback = false;
        let mut got_publish = false;
        while !got_puback || !got_publish {
            let (head, body) = recv(&mut sock).await;
            if head == 0x40 {
                assert_eq!(u16::from_be_bytes([body[0], body[1]]), pid);
                got_puback = true;
            } else if head & 0xF0 == 0x30 {
                let pub_msg = parse_publish5(head, &body);
                assert_eq!(pub_msg.topic, topic);
                assert_eq!(pub_msg.payload, payload);
                send(&mut sock, &ack(0x40, pub_msg.packet_id)).await;
                received.push(pub_msg.payload);
                got_publish = true;
            } else {
                panic!("unexpected packet header {head:#X}");
            }
        }
    }

    assert_eq!(received.len(), 4, "all 4 large QoS 1 messages are received");

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// An MQTT 5.0 client subscribes with QoS 1 then QoS 2, and publishes and receives 3 QoS 2 messages with complete QoS 2 handshake.
/// When the broker fails to deliver all 3 published QoS 2 messages,
/// `assert_eq!(received.len(), 3, "subscriber receives all 3 published QoS 2 messages")` is the assertion that fails.
#[tokio::test]
async fn ta_015_basic_test() {
    let kernel = spawn_kernel("ta-015-basic", None).await;
    let topic = "ta15/basic/topic";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta15-basic-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(body[body.len() - 1], 1);

    send(&mut sub_sock, &subscribe_v5(2, &[(topic, 2)], 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(body[body.len() - 1], 2);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta15-basic-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut received = Vec::new();
    let payload = b"ta15-qos2-msg";

    for pid in 10u16..=12 {
        send(
            &mut pub_sock,
            &publish5(topic, pid, 2, false, None, payload),
        )
        .await;

        let (head, body) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x50, "publisher receives PUBREC");
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), pid);

        send(&mut pub_sock, &ack(0x62, pid)).await;

        let (head, body) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x70, "publisher receives PUBCOMP");
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), pid);

        let (head, body) = recv(&mut sub_sock).await;
        let pub_msg = parse_publish5(head, &body);
        assert_eq!(pub_msg.topic, topic);
        assert_eq!(pub_msg.payload, payload);

        send(&mut sub_sock, &ack(0x50, pub_msg.packet_id)).await;

        let (head, body) = recv(&mut sub_sock).await;
        assert_eq!(head, 0x62, "subscriber receives PUBREL");
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), pub_msg.packet_id);

        send(&mut sub_sock, &ack(0x70, pub_msg.packet_id)).await;
        received.push(pub_msg.payload);
    }

    assert_eq!(
        received.len(),
        3,
        "subscriber receives all 3 published QoS 2 messages"
    );

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A batch SUBSCRIBE request with multiple topic filters denied by authorization receives SUBACK with 0x87 for each topic, and a subsequent batch UNSUBSCRIBE receives UNSUBACK with 0x11 for each topic.
/// When the broker fails to return 0x87 for denied subscriptions or 0x11 for non-existent subscriptions,
/// `assert_eq!(reasons, &[0x87, 0x87, 0x87], "batch subscribe receives SUBACK with 0x87 Not authorized for each topic")` is the assertion that fails.
#[tokio::test]
async fn ta_015_batch_subscribe() {
    let kernel = spawn_kernel("ta-015-batch-sub", None).await;

    // Configure authorization to deny unmatched subscriptions.
    let http = reqwest::Client::new();
    let res = tokio::time::timeout(
        STEP,
        http.put(format!(
            "http://127.0.0.1:{}/api/v5/authorization/settings",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "deny",
            "deny_action": "ignore",
        }))
        .send(),
    )
    .await
    .expect("update authorization settings in time")
    .expect("update authorization settings send");
    assert_eq!(res.status(), 200, "authorization settings updated");

    let res = tokio::time::timeout(
        STEP,
        http.post(format!(
            "http://127.0.0.1:{}/api/v5/authorization/sources/built_in_database/rules/all",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                {
                    "action": "subscribe",
                    "permission": "allow",
                    "topic": "ta15/batch/allowed/#"
                }
            ]
        }))
        .send(),
    )
    .await
    .expect("update authorization rules in time")
    .expect("update authorization rules send");
    assert_eq!(res.status(), 204, "authorization rules updated");

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta15-batch-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let subs = [
        ("ta15/batch/t1", 1),
        ("ta15/batch/t2", 2),
        ("ta15/batch/t3", 0),
    ];
    send(&mut sock, &subscribe_v5(1, &subs, 0)).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "receives SUBACK");
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let reasons = &body[2 + used + prop_len..];
    assert_eq!(
        reasons,
        &[0x87, 0x87, 0x87],
        "batch subscribe receives SUBACK with 0x87 Not authorized for each topic"
    );

    send(
        &mut sock,
        &unsubscribe_v5(2, &["ta15/batch/t1", "ta15/batch/t2", "ta15/batch/t3"]),
    )
    .await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xB0, "receives UNSUBACK");
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let reasons = &body[2 + used + prop_len..];
    assert_eq!(
        reasons,
        &[0x11, 0x11, 0x11],
        "batch unsubscribe receives UNSUBACK with 0x11 No subscription existed for each topic"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
