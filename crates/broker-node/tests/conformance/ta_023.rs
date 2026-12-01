//! Conformance tests for core MQTT protocol behaviour (part 23).
//!
//! Proves that the kernel listener handles QoS acknowledgments and shared subscription delivery flows:
//! replying with PUBCOMP upon receiving unknown PUBREL packets,
//! replaying in-flight unacknowledged deliveries with DUP set alongside queued offline messages upon reconnect,
//! dispatching shared subscriptions with QoS 0 downgrade,
//! queueing offline QoS 1 messages when all persistent group members are disconnected,
//! and delivering messages matching shared subscription topic filters over real TCP sockets.

use super::support::*;
use std::time::Duration;

/// Waits until the client identifier leaves the active client list.
async fn wait_client_detached(api_port: u16, client_id: &str) {
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");
    let deadline = std::time::Instant::now() + STEP;
    loop {
        if let Ok(res) = http
            .get(format!("{base}/api/v1/clients"))
            .bearer_auth(API_KEY)
            .send()
            .await
        {
            if let Ok(text) = res.text().await {
                if let Ok(ids) = serde_json::from_str::<Vec<String>>(&text) {
                    if !ids.iter().any(|id| id == client_id) {
                        return;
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

/// Proves that when a client sends a PUBREL packet with an unallocated packet identifier,
/// the broker replies with PUBCOMP containing the matching packet identifier without routing.
/// When the broker fails to reply with PUBCOMP to an unknown PUBREL packet,
/// `assert_eq!(chead & 0xF0, 0x70, "broker responds with PUBCOMP to unknown PUBREL")` is the assertion that fails.
#[tokio::test]
async fn ta_023_pubrel_unknown_packet_id_replies_pubcomp() {
    let kernel = spawn_kernel("ta-023-pubrel-unk", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta23-pubrel-unk-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sock, &ack(0x62, 1234)).await;
    let (chead, cbody) = recv(&mut sock).await;
    assert_eq!(
        chead & 0xF0,
        0x70,
        "broker responds with PUBCOMP to unknown PUBREL"
    );
    assert_eq!(
        u16::from_be_bytes([cbody[0], cbody[1]]),
        1234,
        "PUBCOMP echoes the packet identifier"
    );
    kernel.finish().await;
}

/// Proves that on session reconnect with clean_start false,
/// unacknowledged inflight messages replay with the DUP flag set to 1,
/// followed by queued offline messages in order.
/// When the broker fails to set the DUP flag on replayed inflight messages,
/// `assert!(r1.dup, "replayed unacknowledged inflight message has DUP flag set")` is the assertion that fails.
#[tokio::test]
async fn ta_023_session_resume_replays_inflight_dup_and_queued() {
    let kernel = spawn_kernel("ta-023-replay", None).await;
    let client_id = "ta23-replay-sub";
    let topic = "ta23/replay/flow";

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
    send(&mut pub_sock, &connect5("ta23-replay-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // Live message 1: subscriber receives it but does not acknowledge.
    send(
        &mut pub_sock,
        &publish5(topic, 201, 1, false, None, b"replay-inflight-1"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg1 = parse_publish5(head, &body);
    assert_eq!(msg1.payload, b"replay-inflight-1");
    assert!(!msg1.dup);

    // Disconnect subscriber cleanly and wait for detachment.
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Offline message 2: published while subscriber is disconnected.
    send(
        &mut pub_sock,
        &publish5(topic, 202, 1, false, None, b"replay-offline-2"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    // Reconnect subscriber with clean_start false.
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

    // First replayed message is the unacknowledged in-flight message with DUP flag set.
    let (h1, b1) = recv(&mut resume_sock).await;
    assert_eq!(h1 & 0xF0, 0x30);
    let r1 = parse_publish5(h1, &b1);
    assert!(
        r1.dup,
        "replayed unacknowledged inflight message has DUP flag set"
    );
    assert_eq!(r1.payload, b"replay-inflight-1");
    send(&mut resume_sock, &ack(0x40, r1.packet_id)).await;

    // Second replayed message is the queued offline message with DUP flag 0.
    let (h2, b2) = recv(&mut resume_sock).await;
    assert_eq!(h2 & 0xF0, 0x30);
    let r2 = parse_publish5(h2, &b2);
    assert!(!r2.dup, "queued offline message has DUP flag 0");
    assert_eq!(r2.payload, b"replay-offline-2");
    send(&mut resume_sock, &ack(0x40, r2.packet_id)).await;

    kernel.finish().await;
}

/// Proves that messages published to a shared subscription with QoS 0 subscribers
/// deliver with QoS downgraded to 0 to an active group member.
/// When the broker fails to downgrade the delivery QoS to 0,
/// `assert_eq!(deliv_qos, 0, "delivered message QoS is downgraded to 0")` is the assertion that fails.
#[tokio::test]
async fn ta_023_shared_subscription_dispatch_qos0_downgrade() {
    let kernel = spawn_kernel("ta-023-shared-q0", None).await;

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta23-sh-q0-sub1", true, 60, 0)).await;
    let (head1, _) = recv(&mut sub1).await;
    assert_eq!(head1 & 0xF0, 0x20);
    send(
        &mut sub1,
        &subscribe_v5(1, &[("$share/ta23gq0/work", 0)], 0),
    )
    .await;
    let (shead1, _) = recv(&mut sub1).await;
    assert_eq!(shead1, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta23-sh-q0-sub2", true, 60, 0)).await;
    let (head2, _) = recv(&mut sub2).await;
    assert_eq!(head2 & 0xF0, 0x20);
    send(
        &mut sub2,
        &subscribe_v5(1, &[("$share/ta23gq0/work", 0)], 0),
    )
    .await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta23-sh-q0-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    // Publish QoS 2 message.
    send(
        &mut pub_sock,
        &publish5("work", 51, 2, false, None, b"q0-downgrade-payload"),
    )
    .await;
    let (rhead, rbody) = recv(&mut pub_sock).await;
    assert_eq!(rhead, 0x50);
    let rpid = u16::from_be_bytes([rbody[0], rbody[1]]);
    send(&mut pub_sock, &ack(0x62, rpid)).await;
    let (chead, _) = recv(&mut pub_sock).await;
    assert_eq!(chead, 0x70);

    // Exactly one subscriber receives the message with QoS downgraded to 0.
    let (winner_head, winner_body, winner_idx) = tokio::select! {
        (head, body) = recv(&mut sub1) => (head, body, 1),
        (head, body) = recv(&mut sub2) => (head, body, 2),
    };
    let deliv_qos = (winner_head >> 1) & 0x03;
    assert_eq!(deliv_qos, 0, "delivered message QoS is downgraded to 0");
    let p = parse_publish5(winner_head, &winner_body);
    assert_eq!(p.payload, b"q0-downgrade-payload");

    // The second subscriber does not receive a message.
    let other_res = if winner_idx == 1 {
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await
    } else {
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub1)).await
    };
    assert!(
        other_res.is_err(),
        "second subscriber must not receive shared message"
    );

    kernel.finish().await;
}

/// Proves that when all members of a shared subscription group with persistent sessions are disconnected,
/// incoming QoS 1 messages enqueue into an offline member session queue and deliver upon reconnect.
/// When the broker fails to enqueue the QoS 1 message into an offline member queue,
/// `assert_eq!(received.len(), 1, "exactly one reconnected group member receives the queued message")` is the assertion that fails.
#[tokio::test]
async fn ta_023_shared_subscription_qos1_offline_queue_when_all_down() {
    let kernel = spawn_kernel("ta-023-sh-down", None).await;
    let client1 = "ta23-sh-down-sub1";
    let client2 = "ta23-sh-down-sub2";
    let topic = "ta23/sh/down/job";
    let share = "$share/ta23alldown/ta23/sh/down/job";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(
        &mut sub1,
        &connect5_with_props(client1, true, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (head1, body1) = recv(&mut sub1).await;
    assert_eq!(head1 & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body1).1, 0);
    send(&mut sub1, &subscribe_v5(1, &[(share, 1)], 0)).await;
    let (shead1, _) = recv(&mut sub1).await;
    assert_eq!(shead1, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props(client2, true, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (head2, body2) = recv(&mut sub2).await;
    assert_eq!(head2 & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body2).1, 0);
    send(&mut sub2, &subscribe_v5(1, &[(share, 1)], 0)).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);

    // Disconnect both subscribers.
    send(&mut sub1, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub1)).await;
    wait_client_detached(kernel.api_port, client1).await;

    send(&mut sub2, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub2)).await;
    wait_client_detached(kernel.api_port, client2).await;

    // Publish QoS 1 message while both subscribers are offline.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta23-sh-down-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5(topic, 71, 1, false, None, b"offline-shared-q1"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    // Reconnect both subscribers with clean_start false.
    let mut resume1 = dial(kernel.mqtt_port).await;
    send(
        &mut resume1,
        &connect5_with_props(client1, false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (rhead1, rbody1) = recv(&mut resume1).await;
    assert_eq!(rhead1 & 0xF0, 0x20);
    assert!(parse_connack5(&rbody1).0);

    let mut resume2 = dial(kernel.mqtt_port).await;
    send(
        &mut resume2,
        &connect5_with_props(client2, false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (rhead2, rbody2) = recv(&mut resume2).await;
    assert_eq!(rhead2 & 0xF0, 0x20);
    assert!(parse_connack5(&rbody2).0);

    // Exactly one reconnected subscriber receives the queued message.
    let mut received = Vec::new();
    let res1 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume1)).await;
    if let Ok(Ok((head, body))) = res1 {
        if head & 0xF0 == 0x30 {
            let p = parse_publish5(head, &body);
            received.push(p.payload);
            send(&mut resume1, &ack(0x40, p.packet_id)).await;
        }
    }
    let res2 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume2)).await;
    if let Ok(Ok((head, body))) = res2 {
        if head & 0xF0 == 0x30 {
            let p = parse_publish5(head, &body);
            received.push(p.payload);
            send(&mut resume2, &ack(0x40, p.packet_id)).await;
        }
    }

    assert_eq!(
        received.len(),
        1,
        "exactly one reconnected group member receives the queued message"
    );
    assert_eq!(received[0], b"offline-shared-q1");

    kernel.finish().await;
}

/// Proves that a subscriber on a shared subscription receives published messages matching the subscribed topic filter.
/// When the broker fails to balance shared groups and dispatches to both subscribers,
/// `assert!(other_res.is_err(), "second subscriber must not receive shared message")` is the assertion that fails.
#[tokio::test]
async fn ta_023_shared_subscription_basic_delivery() {
    let kernel = spawn_kernel("ta-023-basic", None).await;

    let topic = "ta23/basic/target";
    let share = "$share/ta23grp/ta23/basic/target";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta23-basic-sub1", true, 60, 0)).await;
    let (head1, _) = recv(&mut sub1).await;
    assert_eq!(head1 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &[(share, 2)], 0)).await;
    let (shead1, _) = recv(&mut sub1).await;
    assert_eq!(shead1, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta23-basic-sub2", true, 60, 0)).await;
    let (head2, _) = recv(&mut sub2).await;
    assert_eq!(head2 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &[(share, 2)], 0)).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta23-basic-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5(topic, 101, 2, false, None, b"basic-payload-data"),
    )
    .await;
    let (rhead, rbody) = recv(&mut pub_sock).await;
    assert_eq!(rhead, 0x50);
    let rpid = u16::from_be_bytes([rbody[0], rbody[1]]);
    send(&mut pub_sock, &ack(0x62, rpid)).await;
    let (chead, _) = recv(&mut pub_sock).await;
    assert_eq!(chead, 0x70);

    // Exactly one subscriber receives the message.
    let (winner_head, winner_body, winner_idx) = tokio::select! {
        (head, body) = recv(&mut sub1) => (head, body, 1),
        (head, body) = recv(&mut sub2) => (head, body, 2),
    };
    assert_eq!(winner_head & 0xF0, 0x30);
    let p = parse_publish5(winner_head, &winner_body);
    assert_eq!(
        p.payload, b"basic-payload-data",
        "subscriber receives matching published message"
    );

    // Complete QoS 2 handshake for the winner.
    let winner_sock = if winner_idx == 1 {
        &mut sub1
    } else {
        &mut sub2
    };
    send(winner_sock, &ack(0x50, p.packet_id)).await;
    let (rel_head, rel_body) = recv(winner_sock).await;
    assert_eq!(rel_head & 0xF0, 0x60);
    send(
        winner_sock,
        &ack(0x70, u16::from_be_bytes([rel_body[0], rel_body[1]])),
    )
    .await;

    // The second subscriber does not receive a message.
    let other_res = if winner_idx == 1 {
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await
    } else {
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub1)).await
    };
    assert!(
        other_res.is_err(),
        "second subscriber must not receive shared message"
    );

    kernel.finish().await;
}
