//! Conformance tests for core MQTT protocol behaviour (part 22).
//!
//! Proves that the kernel listener handles QoS acknowledgments and publish delivery flows:
//! acknowledging QoS 1 delivery removes inflight state,
//! unknown PUBACK packets are dropped safely,
//! receiving PUBCOMP completes QoS 2 delivery,
//! unknown PUBCOMP packets are dropped safely,
//! publishing QoS 0 delivers without inflight tracking,
//! publishing QoS 1 acknowledges with matching packet identifier,
//! publishing QoS 2 completes handshake to PUBCOMP,
//! receiving PUBREC advances QoS 2 delivery to PUBREL,
//! unknown PUBREC packets are dropped safely,
//! and sending PUBREL releases QoS 2 messages for delivery over real TCP sockets.

use super::support::*;
use std::time::Duration;

/// Waits until the client identifier leaves the active client list.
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

/// Proves that a subscriber acknowledging a delivered QoS 1 message via PUBACK
/// removes the message from inflight tracking and clears the inflight entry.
#[tokio::test]
async fn ta_022_puback_removes_inflight_entry() {
    let kernel = spawn_kernel("ta-022-puback-rem", None).await;
    let client_id = "ta22-puback-rem-sub";
    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta22/puback/ack", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-puback-rem-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta22/puback/ack", 11, 1, false, None, b"payload-puback-ack"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let p = parse_publish5(dhead, &dbody);
    assert_ne!(p.packet_id, 0);
    assert_eq!(p.payload, b"payload-puback-ack");

    send(&mut sub, &ack(0x40, p.packet_id)).await;
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (rhead, rbody) = recv(&mut sub2).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&rbody);
    assert_eq!(rc, 0);
    assert!(present, "session is present on reconnect");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "acknowledged message is not replayed on reconnect"
    );
    kernel.finish().await;
}

/// Proves that when a client sends PUBACK for an unknown or unallocated packet identifier,
/// the broker drops the packet safely and keeps the connection alive.
#[tokio::test]
async fn ta_022_puback_unknown_packet_id_dropped_safely() {
    let kernel = spawn_kernel("ta-022-puback-unk", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta22-puback-unk-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &ack(0x40, 9999)).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut sock).await;
    assert_eq!(
        phead, 0xD0,
        "broker responds to PINGREQ after safely dropping unknown PUBACK"
    );
    kernel.finish().await;
}

/// Proves that during QoS 2 delivery, receiving PUBCOMP completes delivery
/// and clears the inflight entry so that it is not replayed upon reconnect.
#[tokio::test]
async fn ta_022_pubcomp_completes_qos2_delivery() {
    let kernel = spawn_kernel("ta-022-pubcomp-comp", None).await;
    let client_id = "ta22-pubcomp-comp-sub";
    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta22/pubcomp/flow", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta22-pubcomp-comp-pub", true, 60, 0),
    )
    .await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta22/pubcomp/flow", 21, 2, false, None, b"qos2-body"),
    )
    .await;
    let (ahead, abody) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x50);
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([abody[0], abody[1]])),
    )
    .await;
    let (comp_head, _) = recv(&mut pub_sock).await;
    assert_eq!(comp_head, 0x70);

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let p = parse_publish5(dhead, &dbody);
    assert_ne!(p.packet_id, 0);

    send(&mut sub, &ack(0x50, p.packet_id)).await;
    let (rel_head, rel_body) = recv(&mut sub).await;
    assert_eq!(rel_head & 0xF0, 0x60);
    let rel_pid = u16::from_be_bytes([rel_body[0], rel_body[1]]);
    assert_eq!(rel_pid, p.packet_id);

    send(&mut sub, &ack(0x70, rel_pid)).await;

    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (rhead, rbody) = recv(&mut sub2).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&rbody);
    assert_eq!(rc, 0);
    assert!(present);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "completed QoS 2 delivery is not replayed on reconnect"
    );
    kernel.finish().await;
}

/// Proves that when a client sends PUBCOMP for an unknown packet identifier,
/// the broker drops the packet safely and keeps the connection alive.
#[tokio::test]
async fn ta_022_pubcomp_unknown_packet_id_dropped_safely() {
    let kernel = spawn_kernel("ta-022-pubcomp-unk", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta22-pubcomp-unk-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &ack(0x70, 8888)).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut sock).await;
    assert_eq!(
        phead, 0xD0,
        "broker responds to PINGREQ after safely dropping unknown PUBCOMP"
    );
    kernel.finish().await;
}

/// Proves that publishing a QoS 0 message delivers to subscribers without
/// allocating inflight tracking or expecting an acknowledgment.
#[tokio::test]
async fn ta_022_publish_qos0_delivers_without_inflight() {
    let kernel = spawn_kernel("ta-022-pub-q0", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pub-q0-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta22/q0/topic", 0)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pub-q0-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    let payload = b"qos0-payload-data";
    send(
        &mut pub_sock,
        &publish5("ta22/q0/topic", 0, 0, false, None, payload),
    )
    .await;

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    assert_eq!((dhead >> 1) & 0x03, 0, "delivered with QoS 0");
    let p = parse_publish5(dhead, &dbody);
    assert_eq!(p.packet_id, 0, "QoS 0 delivery has packet id 0");
    assert_eq!(p.payload, payload);

    send(&mut pub_sock, &[0xC0, 0x00]).await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(
        ahead, 0xD0,
        "publisher receives PINGRESP without expecting PUBACK"
    );
    kernel.finish().await;
}

/// Proves that publishing a QoS 1 message replies with PUBACK containing
/// the matching packet identifier and delivers the message to matching subscribers.
#[tokio::test]
async fn ta_022_publish_qos1_acknowledges_with_matching_packet_id() {
    let kernel = spawn_kernel("ta-022-pub-q1", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pub-q1-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta22/q1/topic", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pub-q1-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    let packet_id = 77u16;
    let payload = b"qos1-payload-data";
    send(
        &mut pub_sock,
        &publish5("ta22/q1/topic", packet_id, 1, false, None, payload),
    )
    .await;

    let (ahead, abody) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40, "broker responds with PUBACK");
    let ack_pid = u16::from_be_bytes([abody[0], abody[1]]);
    assert_eq!(
        ack_pid, packet_id,
        "PUBACK packet id matches published packet id"
    );

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let p = parse_publish5(dhead, &dbody);
    assert_eq!(p.payload, payload);
    send(&mut sub, &ack(0x40, p.packet_id)).await;
    kernel.finish().await;
}

/// Proves that publishing a QoS 2 message stores the packet identifier as awaiting
/// release, replies with PUBREC, and replies with PUBCOMP upon receiving PUBREL.
#[tokio::test]
async fn ta_022_publish_qos2_handshake_completes_to_pubcomp() {
    let kernel = spawn_kernel("ta-022-pub-q2", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pub-q2-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta22/q2/topic", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pub-q2-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    let packet_id = 66u16;
    let payload = b"qos2-handshake-data";
    send(
        &mut pub_sock,
        &publish5("ta22/q2/topic", packet_id, 2, false, None, payload),
    )
    .await;

    let (rhead, rbody) = recv(&mut pub_sock).await;
    assert_eq!(rhead, 0x50, "broker responds with PUBREC");
    let rec_pid = u16::from_be_bytes([rbody[0], rbody[1]]);
    assert_eq!(
        rec_pid, packet_id,
        "PUBREC packet id matches published packet id"
    );

    send(&mut pub_sock, &ack(0x62, packet_id)).await;

    let (chead, cbody) = recv(&mut pub_sock).await;
    assert_eq!(chead, 0x70, "broker responds with PUBCOMP");
    let comp_pid = u16::from_be_bytes([cbody[0], cbody[1]]);
    assert_eq!(
        comp_pid, packet_id,
        "PUBCOMP packet id matches published packet id"
    );

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let p = parse_publish5(dhead, &dbody);
    assert_eq!(p.payload, payload);

    send(&mut pub_sock, &ack(0x62, packet_id)).await;
    let (c2head, c2body) = recv(&mut pub_sock).await;
    assert_eq!(c2head, 0x70, "retried PUBREL receives duplicate PUBCOMP");
    let c2_pid = u16::from_be_bytes([c2body[0], c2body[1]]);
    assert_eq!(c2_pid, packet_id);

    kernel.finish().await;
}

/// Proves that receiving PUBREC during QoS 2 delivery advances state to wait_comp
/// and causes the broker to send PUBREL to the subscriber.
#[tokio::test]
async fn ta_022_pubrec_advances_delivery_to_pubrel() {
    let kernel = spawn_kernel("ta-022-pubrec-adv", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pubrec-adv-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta22/pubrec/flow", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pubrec-adv-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta22/pubrec/flow", 81, 2, false, None, b"pubrec-test-data"),
    )
    .await;
    let (ahead, abody) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x50);
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([abody[0], abody[1]])),
    )
    .await;
    let (comp_head, _) = recv(&mut pub_sock).await;
    assert_eq!(comp_head, 0x70);

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    assert_eq!((dhead >> 1) & 0x03, 2);
    let p = parse_publish5(dhead, &dbody);
    assert_ne!(p.packet_id, 0);

    send(&mut sub, &ack(0x50, p.packet_id)).await;

    let (rel_head, rel_body) = recv(&mut sub).await;
    assert_eq!(
        rel_head & 0xF0,
        0x60,
        "broker responds to PUBREC with PUBREL"
    );
    let rel_pid = u16::from_be_bytes([rel_body[0], rel_body[1]]);
    assert_eq!(rel_pid, p.packet_id, "PUBREL carries matching packet id");

    send(&mut sub, &ack(0x70, p.packet_id)).await;
    kernel.finish().await;
}

/// Proves that when a client sends PUBREC for an unknown packet identifier,
/// the broker drops the packet safely and keeps the connection alive.
#[tokio::test]
async fn ta_022_pubrec_unknown_packet_id_dropped_safely() {
    let kernel = spawn_kernel("ta-022-pubrec-unk", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta22-pubrec-unk-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &ack(0x50, 7777)).await;

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut sock).await;
    assert_eq!(
        phead, 0xD0,
        "broker responds to PINGREQ after safely dropping unknown PUBREC"
    );
    kernel.finish().await;
}

/// Proves that when a client sends PUBREL for a QoS 2 message awaiting release,
/// the broker releases the message for delivery and replies with PUBCOMP.
#[tokio::test]
async fn ta_022_pubrel_releases_qos2_message_for_delivery() {
    let kernel = spawn_kernel("ta-022-pubrel-rel", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pubrel-rel-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta22/pubrel/dest", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pubrel-rel-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    let packet_id = 99u16;
    let payload = b"released-qos2-payload";
    send(
        &mut pub_sock,
        &publish5("ta22/pubrel/dest", packet_id, 2, false, None, payload),
    )
    .await;

    let (ahead, abody) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x50, "PUBREC received for QoS 2 publish");
    assert_eq!(u16::from_be_bytes([abody[0], abody[1]]), packet_id);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "subscriber receives nothing while message is awaiting release"
    );

    send(&mut pub_sock, &ack(0x62, packet_id)).await;

    let (chead, cbody) = recv(&mut pub_sock).await;
    assert_eq!(chead, 0x70, "broker responds to PUBREL with PUBCOMP");
    assert_eq!(u16::from_be_bytes([cbody[0], cbody[1]]), packet_id);

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let p = parse_publish5(dhead, &dbody);
    assert_eq!(
        p.payload, payload,
        "subscriber receives released QoS 2 message"
    );
    send(&mut sub, &ack(0x40, p.packet_id)).await;

    kernel.finish().await;
}

#[tokio::test]
async fn t_puback_error_packet_id_in_use() {
    let kernel = spawn_kernel("ta-022-puback-in-use", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pa-inuse-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta22/pa/inuse", 2)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pa-inuse-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5("ta22/pa/inuse", 1, 2, false, None, b"q2"),
    )
    .await;
    let (_, abody) = recv(&mut pub_sock).await;
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([abody[0], abody[1]])),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let (dh, db) = recv(&mut sub).await;
    let p = parse_publish5(dh, &db);
    // Send PUBACK for an outbound QoS 2 packet id -> DISCONNECT 0x91.
    send(&mut sub, &ack(0x40, p.packet_id)).await;
    let (disc_h, disc_b) = recv(&mut sub).await;
    assert_eq!(disc_h, 0xE0);
    assert_eq!(disc_b.first().copied(), Some(0x91));
    kernel.finish().await;
}

#[tokio::test]
async fn t_puback_inflight_over_receive_maximum() {
    let kernel = spawn_kernel("ta-022-pa-over-rmax", None).await;
    let cid = "ta22-over-rmax-sub";
    let mut sub1 = dial(kernel.mqtt_port).await;
    send(
        &mut sub1,
        &connect5_with_props(cid, false, 60, &[17, 0, 0, 1, 0x2C, 33, 0, 4]),
    )
    .await;
    assert_eq!(recv(&mut sub1).await.0 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &[("ta22/overrmax", 1)], 0)).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-over-rmax-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);
    for i in 1..=3u16 {
        let pay = format!("m{i}");
        send(
            &mut pub_sock,
            &publish5("ta22/overrmax", i, 1, false, None, pay.as_bytes()),
        )
        .await;
        assert_eq!(recv(&mut pub_sock).await.0, 0x40);
        let _ = recv(&mut sub1).await;
    }
    // Disconnect without acking 3 inflight messages, then queue a 4th while offline.
    send(&mut sub1, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, cid).await;
    send(
        &mut pub_sock,
        &publish5("ta22/overrmax", 4, 1, false, None, b"m4"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    // Resume with Receive-Maximum = 2 (< 3 inflight).
    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props(cid, false, 60, &[17, 0, 0, 1, 0x2C, 33, 0, 2]),
    )
    .await;
    assert_eq!(recv(&mut sub2).await.0 & 0xF0, 0x20);
    let (rh1, rb1) = recv(&mut sub2).await;
    let rp1 = parse_publish5(rh1, &rb1);
    let (rh2, rb2) = recv(&mut sub2).await;
    let rp2 = parse_publish5(rh2, &rb2);
    // Ack 1 -> unacked drops to 2 (not strictly < 2), so m4 must NOT dequeue yet.
    send(&mut sub2, &ack(0x40, rp1.packet_id)).await;
    let (rh3, rb3) = recv(&mut sub2).await;
    let rp3 = parse_publish5(rh3, &rb3);
    assert_eq!(rp3.payload, b"m3");
    assert!(tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2))
        .await
        .is_err());
    // Ack 2nd -> unacked drops strictly below 2 -> m4 dequeues.
    send(&mut sub2, &ack(0x40, rp2.packet_id)).await;
    let (rh4, rb4) = recv(&mut sub2).await;
    let rp4 = parse_publish5(rh4, &rb4);
    assert_eq!(rp4.payload, b"m4");
    send(&mut sub2, &ack(0x40, rp3.packet_id)).await;
    send(&mut sub2, &ack(0x40, rp4.packet_id)).await;
    kernel.finish().await;
}

#[tokio::test]
async fn t_puback_with_dequeue() {
    let kernel = spawn_kernel("ta-022-pa-dequeue", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_recvmax("ta22-deq-sub", 60, 1)).await;
    assert_eq!(recv(&mut sub).await.0 & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta22/deq", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-deq-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5("ta22/deq", 1, 1, false, None, b"first"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);
    send(
        &mut pub_sock,
        &publish5("ta22/deq", 2, 1, false, None, b"second"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (dh1, db1) = recv(&mut sub).await;
    let p1 = parse_publish5(dh1, &db1);
    assert_eq!(p1.payload, b"first");
    send(&mut sub, &ack(0x40, p1.packet_id)).await;

    let (dh2, db2) = recv(&mut sub).await;
    let p2 = parse_publish5(dh2, &db2);
    assert_eq!(p2.payload, b"second");
    assert_ne!(p2.packet_id, 0);
    send(&mut sub, &ack(0x40, p2.packet_id)).await;
    kernel.finish().await;
}

#[tokio::test]
async fn t_pubcomp_error_packetid_in_use() {
    let kernel = spawn_kernel("ta-022-pc-inuse", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pc-inuse-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0 & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta22/pc/inuse", 2)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pc-inuse-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5("ta22/pc/inuse", 1, 2, false, None, b"q2"),
    )
    .await;
    let (_, abody) = recv(&mut pub_sock).await;
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([abody[0], abody[1]])),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let (dh, db) = recv(&mut sub).await;
    let p = parse_publish5(dh, &db);
    // Send PUBCOMP while still awaiting PUBREC -> DISCONNECT 0x91.
    send(&mut sub, &ack(0x70, p.packet_id)).await;
    let (disc_h, disc_b) = recv(&mut sub).await;
    assert_eq!(disc_h, 0xE0);
    assert_eq!(disc_b.first().copied(), Some(0x91));
    kernel.finish().await;
}

#[tokio::test]
async fn t_pubcomp_qos1_protocol_error() {
    let kernel = spawn_kernel("ta-022-pc-q1-err", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pc-q1-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0 & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta22/pc/q1", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pc-q1-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5("ta22/pc/q1", 1, 1, false, None, b"q1"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (dh, db) = recv(&mut sub).await;
    let p = parse_publish5(dh, &db);
    send(&mut sub, &ack(0x70, p.packet_id)).await;
    let (disc_h, disc_b) = recv(&mut sub).await;
    assert_eq!(disc_h, 0xE0);
    assert_eq!(disc_b.first().copied(), Some(0x82));
    kernel.finish().await;
}

#[tokio::test]
async fn t_publish_qos2_with_error_return() {
    let kernel = spawn_kernel("ta-022-q2-err-ret", None).await;
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-q2-err-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    // First QoS 2 PUBLISH with pid=42 -> PUBREC 0x00.
    send(
        &mut pub_sock,
        &publish5("ta22/q2/err", 42, 2, false, None, b"one"),
    )
    .await;
    let (h1, b1) = recv(&mut pub_sock).await;
    assert_eq!(h1, 0x50);
    assert_eq!(b1.get(2).copied().unwrap_or(0), 0x00);

    // Second QoS 2 PUBLISH with DUP=0 and same pid=42 -> PUBREC 0x91.
    send(
        &mut pub_sock,
        &publish5("ta22/q2/err", 42, 2, false, None, b"two"),
    )
    .await;
    let (h2, b2) = recv(&mut pub_sock).await;
    assert_eq!(h2, 0x50);
    assert_eq!(b2.get(2).copied(), Some(0x91));

    // Complete pid=42, then exceed default max_awaiting_rel (100) -> PUBREC 0x93.
    send(&mut pub_sock, &ack(0x62, 42)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);
    for pid in 1..=100u16 {
        send(
            &mut pub_sock,
            &publish5("ta22/q2/err", pid, 2, false, None, b"fill"),
        )
        .await;
        let (rh, rb) = recv(&mut pub_sock).await;
        assert_eq!(rh, 0x50);
        assert_eq!(rb.get(2).copied().unwrap_or(0), 0x00);
    }
    send(
        &mut pub_sock,
        &publish5("ta22/q2/err", 101, 2, false, None, b"over"),
    )
    .await;
    let (rh_over, rb_over) = recv(&mut pub_sock).await;
    assert_eq!(
        rh_over, 0xE0,
        "exceeding Receive Maximum sends DISCONNECT, never PUBREC"
    );
    assert_eq!(rb_over.first().copied(), Some(0x93));
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after DISCONNECT 0x93"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_pubrec_packet_id_in_use_error() {
    let kernel = spawn_kernel("ta-022-pr-inuse", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pr-inuse-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0 & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta22/pr/inuse", 2)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pr-inuse-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5("ta22/pr/inuse", 1, 2, false, None, b"q2"),
    )
    .await;
    let (_, abody) = recv(&mut pub_sock).await;
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([abody[0], abody[1]])),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let (dh, db) = recv(&mut sub).await;
    let p = parse_publish5(dh, &db);
    send(&mut sub, &ack(0x50, p.packet_id)).await;
    assert_eq!(recv(&mut sub).await.0 & 0xF0, 0x60);

    // Second PUBREC while in wait_comp -> resend PUBREL ([MQTT-4.3.3-1], [MQTT-4.4.0-1]).
    send(&mut sub, &ack(0x50, p.packet_id)).await;
    let (rel_h, rel_b) = recv(&mut sub).await;
    assert_eq!(rel_h, 0x62);
    assert_eq!(u16::from_be_bytes([rel_b[0], rel_b[1]]), p.packet_id);
    send(&mut sub, &ack(0x70, p.packet_id)).await;
    kernel.finish().await;
}

#[tokio::test]
async fn t_pubrec_qos1_protocol_error() {
    let kernel = spawn_kernel("ta-022-pr-q1-err", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta22-pr-q1-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0 & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta22/pr/q1", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta22-pr-q1-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5("ta22/pr/q1", 1, 1, false, None, b"q1"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (dh, db) = recv(&mut sub).await;
    let p = parse_publish5(dh, &db);
    send(&mut sub, &ack(0x50, p.packet_id)).await;
    let (disc_h, disc_b) = recv(&mut sub).await;
    assert_eq!(disc_h, 0xE0);
    assert_eq!(disc_b.first().copied(), Some(0x82));
    kernel.finish().await;
}
