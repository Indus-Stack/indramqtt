//! Conformance tests for core MQTT protocol behaviour (part 19).
//!
//! Proves that the kernel listener handles session expiry modification,
//! queues messages during offline disconnects for QoS 1 and QoS 2,
//! discards messages for transient sessions, respects unsubscription,
//! replays in-flight messages after unsubscription, sheds oversize publishes,
//! expires sessions after expiry intervals, and updates options on resubscription.

use super::support::*;
use std::time::Duration;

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
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Helper function to parse granted QoS codes from a SUBACK body.
fn suback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    &body[2 + used + prop_len..]
}

/// Helper function to complete publisher QoS 2 handshake.
async fn pub_qos2_handshake(pub_sock: &mut tokio::net::TcpStream, packet_id: u16) {
    let (head, body) = recv(pub_sock).await;
    assert_eq!(head, 0x50, "QoS 2 publish answers PUBREC");
    let rec_pid = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(rec_pid, packet_id);

    send(pub_sock, &ack(0x62, packet_id)).await;
    let (head, body) = recv(pub_sock).await;
    assert_eq!(head, 0x70, "PUBREL answers PUBCOMP");
    let comp_pid = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(comp_pid, packet_id);
}

/// Helper function to complete subscriber QoS 2 handshake.
async fn sub_qos2_handshake(sub_sock: &mut tokio::net::TcpStream, packet_id: u16) {
    send(sub_sock, &ack(0x50, packet_id)).await;
    let (head, body) = recv(sub_sock).await;
    assert_eq!(head, 0x62, "subscriber receives PUBREL");
    let rel_pid = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(rel_pid, packet_id);
    send(sub_sock, &ack(0x70, rel_pid)).await;
}

/// Changing session expiry from 0 to non-zero on disconnect is a protocol error.
/// The session is not persisted.
/// Reconnecting with clean_start false sees session present 0.
/// When the broker persists the session despite zero expiry at connect,
/// `assert!(!present, "reconnecting with clean_start false sees session present 0")` is the assertion that fails.
#[tokio::test]
async fn ta_019_persist_on_disconnect_rejected_session_not_persisted() {
    let kernel = spawn_kernel("ta-019-persist-disc", None).await;
    let client_id = "ta19-persist-cli";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 0]),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(!present);

    let disc_pkt = [0xE0, 0x07, 0x00, 0x05, 17, 0, 0, 0, 30];
    send(&mut sock1, &disc_pkt).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock1)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(
        !present,
        "reconnecting with clean_start false sees session present 0"
    );

    kernel.finish().await;
}

/// Multiple QoS 2 messages published while client is disconnected deliver in order.
/// When the broker drops queued QoS 2 messages,
/// `assert_eq!(received_payloads, vec![b"gone-q2-m1".to_vec(), b"gone-q2-m2".to_vec(), b"gone-q2-m3".to_vec()], "all QoS 2 messages published while client was gone deliver in order")` is the assertion that fails.
#[tokio::test]
async fn ta_019_publish_many_while_client_is_gone_qos2() {
    let kernel = spawn_kernel("ta-019-many-gone-q2", None).await;
    let client_id = "ta19-many-gone-q2-sub";
    let topic = "ta19/many/gone/q2";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta19-many-gone-q2-pub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let messages = [
        (10u16, b"gone-q2-m1".as_slice()),
        (11u16, b"gone-q2-m2".as_slice()),
        (12u16, b"gone-q2-m3".as_slice()),
    ];
    for (pid, payload) in messages {
        send(
            &mut pub_sock,
            &publish5(topic, pid, 2, false, None, payload),
        )
        .await;
        pub_qos2_handshake(&mut pub_sock, pid).await;
    }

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
    assert!(present, "reconnected session has session present true");

    let mut received_payloads = Vec::new();
    let mut completed_handshakes = 0;
    while received_payloads.len() < 3 || completed_handshakes < 3 {
        let (head, body) = recv(&mut resume_sock).await;
        if head & 0xF0 == 0x30 {
            let qos = (head >> 1) & 0x03;
            assert_eq!(qos, 2);
            let deliv = parse_publish5(head, &body);
            received_payloads.push(deliv.payload);
            send(&mut resume_sock, &ack(0x50, deliv.packet_id)).await;
        } else if head == 0x62 {
            let rel_pid = u16::from_be_bytes([body[0], body[1]]);
            send(&mut resume_sock, &ack(0x70, rel_pid)).await;
            completed_handshakes += 1;
        } else {
            panic!("unexpected packet header {head:#x}");
        }
    }
    assert_eq!(
        received_payloads,
        vec![
            b"gone-q2-m1".to_vec(),
            b"gone-q2-m2".to_vec(),
            b"gone-q2-m3".to_vec()
        ],
        "all QoS 2 messages published while client was gone deliver in order"
    );

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Multiple QoS 1 messages published while client is disconnected deliver in order.
/// When the broker drops queued QoS 1 messages,
/// `assert_eq!(received_payloads, vec![b"gone-q1-m1".to_vec(), b"gone-q1-m2".to_vec(), b"gone-q1-m3".to_vec()], "all QoS 1 messages published while client was gone deliver in order")` is the assertion that fails.
#[tokio::test]
async fn ta_019_publish_many_while_client_is_gone_qos1() {
    let kernel = spawn_kernel("ta-019-many-gone-q1", None).await;
    let client_id = "ta19-many-gone-q1-sub";
    let topic = "ta19/many/gone/q1";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta19-many-gone-q1-pub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let messages = [
        (10u16, b"gone-q1-m1".as_slice()),
        (11u16, b"gone-q1-m2".as_slice()),
        (12u16, b"gone-q1-m3".as_slice()),
    ];
    for (pid, payload) in messages {
        send(
            &mut pub_sock,
            &publish5(topic, pid, 1, false, None, payload),
        )
        .await;
        let (head, body) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40);
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), pid);
    }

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
    assert!(present, "reconnected session has session present true");

    let mut received_payloads = Vec::new();
    for _ in 0..3 {
        let (head, body) = recv(&mut resume_sock).await;
        assert_eq!(head & 0xF0, 0x30);
        let qos = (head >> 1) & 0x03;
        assert_eq!(qos, 1);
        let deliv = parse_publish5(head, &body);
        received_payloads.push(deliv.payload);
        send(&mut resume_sock, &ack(0x40, deliv.packet_id)).await;
    }
    assert_eq!(
        received_payloads,
        vec![
            b"gone-q1-m1".to_vec(),
            b"gone-q1-m2".to_vec(),
            b"gone-q1-m3".to_vec()
        ],
        "all QoS 1 messages published while client was gone deliver in order"
    );

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A persistent session client receives a QoS 2 message published while disconnected.
/// When the broker drops the offline QoS 2 message,
/// `assert_eq!(delivery.payload, b"single-gone-q2", "QoS 2 message published while client was gone delivers upon reconnection")` is the assertion that fails.
#[tokio::test]
async fn ta_019_publish_while_client_is_gone_qos2() {
    let kernel = spawn_kernel("ta-019-one-gone-q2", None).await;
    let client_id = "ta19-one-gone-q2-sub";
    let topic = "ta19/one/gone/q2";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta19-one-gone-q2-pub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 20, 2, false, None, b"single-gone-q2"),
    )
    .await;
    pub_qos2_handshake(&mut pub_sock, 20).await;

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
    assert!(present, "resumed session has session present true");

    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let qos = (head >> 1) & 0x03;
    assert_eq!(qos, 2);
    let delivery = parse_publish5(head, &body);
    assert_eq!(
        delivery.payload, b"single-gone-q2",
        "QoS 2 message published while client was gone delivers upon reconnection"
    );
    sub_qos2_handshake(&mut resume_sock, delivery.packet_id).await;

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A persistent session client receives two QoS 1 messages published while disconnected.
/// When the broker drops offline QoS 1 messages,
/// `assert_eq!(received_payloads, vec![b"two-gone-q1-1".to_vec(), b"two-gone-q1-2".to_vec()], "two QoS 1 messages published while client was gone deliver upon reconnection")` is the assertion that fails.
#[tokio::test]
async fn ta_019_publish_two_while_client_is_gone_qos1() {
    let kernel = spawn_kernel("ta-019-two-gone-q1", None).await;
    let client_id = "ta19-two-gone-q1-sub";
    let topic = "ta19/two/gone/q1";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta19-two-gone-q1-pub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let messages = [
        (21u16, b"two-gone-q1-1".as_slice()),
        (22u16, b"two-gone-q1-2".as_slice()),
    ];
    for (pid, payload) in messages {
        send(
            &mut pub_sock,
            &publish5(topic, pid, 1, false, None, payload),
        )
        .await;
        let (head, body) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40);
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), pid);
    }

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
    assert!(present, "resumed session has session present true");

    let mut received_payloads = Vec::new();
    for _ in 0..2 {
        let (head, body) = recv(&mut resume_sock).await;
        assert_eq!(head & 0xF0, 0x30);
        let qos = (head >> 1) & 0x03;
        assert_eq!(qos, 1);
        let deliv = parse_publish5(head, &body);
        received_payloads.push(deliv.payload);
        send(&mut resume_sock, &ack(0x40, deliv.packet_id)).await;
    }
    assert_eq!(
        received_payloads,
        vec![b"two-gone-q1-1".to_vec(), b"two-gone-q1-2".to_vec()],
        "two QoS 1 messages published while client was gone deliver upon reconnection"
    );

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Messages published while a transient session is disconnected are discarded.
/// When the broker retains messages for transient sessions,
/// `assert!(quiet.is_err(), "no QoS 1 messages delivered to subsequent session after transient session disconnect")` is the assertion that fails.
#[tokio::test]
async fn ta_019_transient_qos1_messages_discarded_after_disconnect() {
    let kernel = spawn_kernel("ta-019-trans-q1", None).await;
    let client_id = "ta19-trans-q1-sub";
    let topic = "ta19/trans/q1";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 0]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-trans-q1-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 31, 1, false, None, b"trans-q1-msg"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 31);

    let mut next_sock = dial(kernel.mqtt_port).await;
    send(
        &mut next_sock,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 0]),
    )
    .await;
    let (head, body) = recv(&mut next_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(!present, "transient session does not persist state");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut next_sock)).await;
    assert!(
        quiet.is_err(),
        "no QoS 1 messages delivered to subsequent session after transient session disconnect"
    );

    send(&mut next_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// QoS 2 messages published while a transient session is disconnected are discarded.
/// When the broker retains messages for transient sessions,
/// `assert!(quiet.is_err(), "no QoS 2 messages delivered to subsequent session after transient session disconnect")` is the assertion that fails.
#[tokio::test]
async fn ta_019_transient_qos2_messages_discarded_after_disconnect() {
    let kernel = spawn_kernel("ta-019-trans-q2", None).await;
    let client_id = "ta19-trans-q2-sub";
    let topic = "ta19/trans/q2";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 0]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-trans-q2-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 32, 2, false, None, b"trans-q2-msg"),
    )
    .await;
    pub_qos2_handshake(&mut pub_sock, 32).await;

    let mut next_sock = dial(kernel.mqtt_port).await;
    send(
        &mut next_sock,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 0]),
    )
    .await;
    let (head, body) = recv(&mut next_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(!present, "transient session does not persist state");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut next_sock)).await;
    assert!(
        quiet.is_err(),
        "no QoS 2 messages delivered to subsequent session after transient session disconnect"
    );

    send(&mut next_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Messages published to an unsubscribed topic filter while disconnected do not deliver upon reconnection.
/// When the broker delivers messages for unsubscribed filters,
/// `assert!(quiet.is_err(), "no message delivered for unsubscribed topic filter upon reconnection")` is the assertion that fails.
#[tokio::test]
async fn ta_019_unsubscribe_prevents_offline_delivery() {
    let kernel = spawn_kernel("ta-019-unsub-off", None).await;
    let client_id = "ta19-unsub-offline-sub";
    let topic = "ta19/unsub/offline";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &unsubscribe_v5(2, &[topic])).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0xB0, "UNSUBSCRIBE receives UNSUBACK");
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let reasons = &body[2 + used + prop_len..];
    assert_eq!(reasons, &[0x00], "UNSUBACK returns Success (0x00)");

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta19-unsub-offline-pub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 41, 1, false, None, b"unsub-offline-data"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 41);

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
    assert!(present);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume_sock)).await;
    assert!(
        quiet.is_err(),
        "no message delivered for unsubscribed topic filter upon reconnection"
    );

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Unacknowledged in-flight QoS 1 messages are replayed upon reconnect after unsubscription.
/// When the broker fails to replay unacknowledged QoS 1 in-flight messages,
/// `assert_eq!(replayed_payloads, vec![b"unsub-replay-q1".to_vec()], "unacknowledged in-flight QoS 1 message is replayed upon reconnect after unsubscription")` is the assertion that fails.
#[tokio::test]
async fn ta_019_unsubscribe_replay_qos1_inflight_messages() {
    let kernel = spawn_kernel("ta-019-unsub-rep1", None).await;
    let client_id = "ta19-unsub-rep1-sub";
    let topic = "ta19/unsub/rep1";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-unsub-rep1-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 51, 1, false, None, b"unsub-replay-q1"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 51);

    // Subscriber receives the message, but does not acknowledge it.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let initial = parse_publish5(head, &body);
    assert_eq!(initial.payload, b"unsub-replay-q1");
    assert!(!initial.dup);

    // Unsubscribe from topic.
    send(&mut sub_sock, &unsubscribe_v5(2, &[topic])).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0xB0);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Reconnect client.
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
    assert!(present);

    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let replayed = parse_publish5(head, &body);
    assert_eq!(
        vec![replayed.payload],
        vec![b"unsub-replay-q1".to_vec()],
        "unacknowledged in-flight QoS 1 message is replayed upon reconnect after unsubscription"
    );
    assert!(replayed.dup, "replayed in-flight message has dup flag set");
    send(&mut resume_sock, &ack(0x40, replayed.packet_id)).await;

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Unacknowledged in-flight QoS 2 messages are replayed upon reconnect after unsubscription.
/// When the broker fails to replay unacknowledged QoS 2 in-flight messages,
/// `assert_eq!(replayed_payloads, vec![b"unsub-replay-q2".to_vec()], "unacknowledged in-flight QoS 2 message is replayed upon reconnect after unsubscription")` is the assertion that fails.
#[tokio::test]
async fn ta_019_unsubscribe_replay_qos2_inflight_messages() {
    let kernel = spawn_kernel("ta-019-unsub-rep2", None).await;
    let client_id = "ta19-unsub-rep2-sub";
    let topic = "ta19/unsub/rep2";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-unsub-rep2-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 52, 2, false, None, b"unsub-replay-q2"),
    )
    .await;
    pub_qos2_handshake(&mut pub_sock, 52).await;

    // Subscriber receives the message, but does not complete the handshake.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let initial = parse_publish5(head, &body);
    assert_eq!(initial.payload, b"unsub-replay-q2");
    assert!(!initial.dup);

    // Unsubscribe from topic.
    send(&mut sub_sock, &unsubscribe_v5(2, &[topic])).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0xB0);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Reconnect client.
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
    assert!(present);

    let (head, body) = recv(&mut resume_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let replayed = parse_publish5(head, &body);
    assert_eq!(
        vec![replayed.payload],
        vec![b"unsub-replay-q2".to_vec()],
        "unacknowledged in-flight QoS 2 message is replayed upon reconnect after unsubscription"
    );
    assert!(replayed.dup, "replayed in-flight message has dup flag set");
    sub_qos2_handshake(&mut resume_sock, replayed.packet_id).await;

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// An oversize QoS 1 publish is discarded and does not block a subsequent small QoS 1 publish.
/// When the broker blocks the receive maximum window on oversize QoS 1 publish,
/// `assert_eq!(delivery.payload, b"small-q1", "subsequent small QoS 1 message delivers when oversize message is shed")` is the assertion that fails.
#[tokio::test]
async fn ta_019_deliver_too_large_qos1_shed_allows_next() {
    let kernel = spawn_kernel("ta-019-large-q1", None).await;
    let client_id = "ta19-large-q1-sub";
    let topic = "ta19/large/q1";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    // Session Expiry = 30, Maximum-Packet-Size = 128 (39), Receive-Maximum = 1 (33)
    let conn_props = vec![17, 0, 0, 0, 30, 39, 0, 0, 0, 128, 33, 0, 1];
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &conn_props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-large-q1-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Publish oversize message (256 bytes payload > 128 byte Maximum Packet Size).
    let large_payload = vec![b'x'; 256];
    send(
        &mut pub_sock,
        &publish5(topic, 61, 1, false, None, &large_payload),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 61);

    // Publish small message.
    send(
        &mut pub_sock,
        &publish5(topic, 62, 1, false, None, b"small-q1"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 62);

    // Subscriber receives only the small message.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let delivery = parse_publish5(head, &body);
    assert_eq!(
        delivery.payload, b"small-q1",
        "subsequent small QoS 1 message delivers when oversize message is shed"
    );
    send(&mut sub_sock, &ack(0x40, delivery.packet_id)).await;

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// An oversize QoS 2 publish is discarded and does not block a subsequent small QoS 2 publish.
/// When the broker blocks the receive maximum window on oversize QoS 2 publish,
/// `assert_eq!(delivery.payload, b"small-q2", "subsequent small QoS 2 message delivers when oversize message is shed")` is the assertion that fails.
#[tokio::test]
async fn ta_019_deliver_too_large_qos2_shed_allows_next() {
    let kernel = spawn_kernel("ta-019-large-q2", None).await;
    let client_id = "ta19-large-q2-sub";
    let topic = "ta19/large/q2";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    // Session Expiry = 30, Maximum-Packet-Size = 128 (39), Receive-Maximum = 1 (33)
    let conn_props = vec![17, 0, 0, 0, 30, 39, 0, 0, 0, 128, 33, 0, 1];
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &conn_props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-large-q2-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Publish oversize message.
    let large_payload = vec![b'y'; 256];
    send(
        &mut pub_sock,
        &publish5(topic, 71, 2, false, None, &large_payload),
    )
    .await;
    pub_qos2_handshake(&mut pub_sock, 71).await;

    // Publish small message.
    send(
        &mut pub_sock,
        &publish5(topic, 72, 2, false, None, b"small-q2"),
    )
    .await;
    pub_qos2_handshake(&mut pub_sock, 72).await;

    // Subscriber receives only the small message.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let delivery = parse_publish5(head, &body);
    assert_eq!(
        delivery.payload, b"small-q2",
        "subsequent small QoS 2 message delivers when oversize message is shed"
    );
    sub_qos2_handshake(&mut sub_sock, delivery.packet_id).await;

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client session with expiry interval 1 expires after 1.5 seconds elapse.
/// Reconnecting with clean_start false sees session present 0, and pending messages are discarded.
/// When the broker fails to expire the session after the interval,
/// `assert!(!present, "expired session reconnecting with clean_start false sees session present 0")` is the assertion that fails.
#[tokio::test]
async fn ta_019_process_dies_session_expires_after_interval() {
    let kernel = spawn_kernel("ta-019-dies-exp", None).await;
    let client_id = "ta19-dies-exp-sub";
    let topic = "ta19/dies/exp";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 1]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-dies-exp-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 81, 2, false, None, b"pending-msg"),
    )
    .await;
    pub_qos2_handshake(&mut pub_sock, 81).await;

    // Wait 1.5 seconds for session expiry interval (1 second) to expire.
    tokio::time::sleep(Duration::from_millis(1500)).await;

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
    assert!(
        !present,
        "expired session reconnecting with clean_start false sees session present 0"
    );

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume_sock)).await;
    assert!(
        quiet.is_err(),
        "pending messages discarded on expired session"
    );

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client resubscribes to an existing topic filter with updated options.
/// Subsequent deliveries reflect the updated options.
/// When the broker fails to update subscription options on resubscription,
/// `assert_eq!(deliv_qos, 1, "published QoS 2 message is delivered with downgraded QoS 1 matching updated subscription")` is the assertion that fails.
#[tokio::test]
async fn ta_019_ds_resubscribe_updates_options() {
    let kernel = spawn_kernel("ta-019-resub-opts", None).await;
    let topic = "ta19/resub/test";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta19-resub-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Initial subscribe with QoS 2.
    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 2)], 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[2]);

    // Resubscribe to the same topic with QoS 1.
    send(&mut sub_sock, &subscribe_v5(2, &[(topic, 1)], 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-resub-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 91, 2, false, None, b"resub-msg"),
    )
    .await;
    pub_qos2_handshake(&mut pub_sock, 91).await;

    // Delivery to subscriber arrives with downgraded QoS 1.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let deliv_qos = (head >> 1) & 0x03;
    assert_eq!(
        deliv_qos, 1,
        "published QoS 2 message is delivered with downgraded QoS 1 matching updated subscription"
    );
    let deliv = parse_publish5(head, &body);
    assert_eq!(deliv.payload, b"resub-msg");
    send(&mut sub_sock, &ack(0x40, deliv.packet_id)).await;

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Sequences of publish, disconnect, and resume preserve delivery order and in-flight retry guarantees.
/// When the broker fails to replay in-flight unacknowledged deliveries with DUP set before offline messages,
/// `assert_eq!(received_payloads, vec![(b"fuzz-live-1".to_vec(), true), (b"fuzz-offline-2".to_vec(), false)], "replay and queued offline messages deliver in sequence with correct dup flags")` is the assertion that fails.
#[tokio::test]
async fn ta_019_fuzz_sequence_publish_disconnect_resume_preserves_order_and_retries() {
    let kernel = spawn_kernel("ta-019-fuzz-flow", None).await;
    let client_id = "ta19-fuzz-flow-sub";
    let topic = "ta19/fuzz/flow";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta19-fuzz-flow-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Live message 1.
    send(
        &mut pub_sock,
        &publish5(topic, 101, 1, false, None, b"fuzz-live-1"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 101);

    // Subscriber receives message 1, but does not acknowledge it.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg1 = parse_publish5(head, &body);
    assert_eq!(msg1.payload, b"fuzz-live-1");
    assert!(!msg1.dup);

    // Disconnect subscriber.
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Offline message 2 while subscriber is disconnected.
    send(
        &mut pub_sock,
        &publish5(topic, 102, 1, false, None, b"fuzz-offline-2"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 102);

    // Reconnect subscriber.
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
    assert!(present);

    let mut received_payloads = Vec::new();
    for _ in 0..2 {
        let (head, body) = recv(&mut resume_sock).await;
        assert_eq!(head & 0xF0, 0x30);
        let deliv = parse_publish5(head, &body);
        received_payloads.push((deliv.payload, deliv.dup));
        send(&mut resume_sock, &ack(0x40, deliv.packet_id)).await;
    }
    assert_eq!(
        received_payloads,
        vec![
            (b"fuzz-live-1".to_vec(), true),
            (b"fuzz-offline-2".to_vec(), false)
        ],
        "replay and queued offline messages deliver in sequence with correct dup flags"
    );

    send(&mut resume_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
