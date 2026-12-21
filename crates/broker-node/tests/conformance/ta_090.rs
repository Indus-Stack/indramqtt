//! Conformance tests for offline queue replay, pacing, and PUBREL recovery.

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

/// Builds an MQTT 5 CONNECT with Session Expiry Interval and Receive Maximum.
fn connect5_session_recvmax(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    expiry: u32,
    recv_max: u16,
) -> Vec<u8> {
    let mut props = Vec::with_capacity(8);
    props.push(17);
    props.extend_from_slice(&expiry.to_be_bytes());
    props.push(33);
    props.extend_from_slice(&recv_max.to_be_bytes());
    connect5_with_props(client_id, clean, keepalive, &props)
}

/// Sends an MQTT 5 QoS 2 publish and completes the publisher handshake.
async fn publish5_qos2(sock: &mut tokio::net::TcpStream, topic: &str, pid: u16, payload: &[u8]) {
    send(sock, &publish5(topic, pid, 2, false, None, payload)).await;
    let (rec_head, rec_body) = recv(sock).await;
    assert_eq!(rec_head & 0xF0, 0x50);
    let rec_pid = u16::from_be_bytes([rec_body[0], rec_body[1]]);
    assert_eq!(rec_pid, pid);
    send(sock, &ack(0x62, rec_pid)).await;
    let (comp_head, comp_body) = recv(sock).await;
    assert_eq!(comp_head & 0xF0, 0x70);
    assert_eq!(u16::from_be_bytes([comp_body[0], comp_body[1]]), pid);
}

/// Proves that a second reconnect drains the remaining offline messages
/// after an earlier reconnect stopped at Receive Maximum 1 without ACKs.
#[tokio::test]
async fn ta_090_read_new_twice() {
    let kernel = spawn_kernel("ta-090-read-twice", None).await;
    let client_id = "ta90-twice-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 4),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta90/twice/+", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta90-twice-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    publish5_qos2(&mut pub_sock, "ta90/twice/0", 10, b"ta90-twice-0").await;
    send(
        &mut pub_sock,
        &publish5("ta90/twice/1", 11, 1, false, None, b"ta90-twice-1"),
    )
    .await;
    let (ahead1, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead1, 0x40);
    publish5_qos2(&mut pub_sock, "ta90/twice/2", 12, b"ta90-twice-2").await;
    send(
        &mut pub_sock,
        &publish5("ta90/twice/3", 13, 1, false, None, b"ta90-twice-3"),
    )
    .await;
    let (ahead3, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead3, 0x40);

    let mut first = dial(kernel.mqtt_port).await;
    send(
        &mut first,
        &connect5_session_recvmax(client_id, false, 60, 300, 1),
    )
    .await;
    let (fhead, fbody) = recv(&mut first).await;
    assert_eq!(fhead & 0xF0, 0x20);
    let (fpresent, freason, _) = parse_connack5(&fbody);
    assert!(fpresent);
    assert_eq!(freason, 0);

    let (dhead0, dbody0) = recv(&mut first).await;
    assert_eq!(dhead0 & 0xF0, 0x30);
    let first_msg = parse_publish5(dhead0, &dbody0);
    assert_eq!(first_msg.topic, "ta90/twice/0");
    assert_ne!(first_msg.packet_id, 0);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut first)).await;
    assert!(quiet.is_err(), "first reconnect delivers only one message");

    send(&mut first, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut second = dial(kernel.mqtt_port).await;
    send(
        &mut second,
        &connect5_session_recvmax(client_id, false, 60, 300, 4),
    )
    .await;
    let (rhead, rbody) = recv(&mut second).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let mut delivered = Vec::new();
    for _ in 0..4 {
        let (dhead, dbody) = recv(&mut second).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let qos = (dhead >> 1) & 0x03;
        let msg = parse_publish5(dhead, &dbody);
        delivered.push((qos, msg));
    }
    assert!(
        delivered[0].1.dup,
        "unacknowledged first message replays with DUP set"
    );
    assert_eq!(delivered[0].1.topic, "ta90/twice/0");
    assert_eq!(delivered[1].1.topic, "ta90/twice/1");
    assert_eq!(delivered[2].1.topic, "ta90/twice/2");
    assert_eq!(delivered[3].1.topic, "ta90/twice/3");

    for (qos, msg) in delivered {
        if qos == 1 {
            send(&mut second, &ack(0x40, msg.packet_id)).await;
        } else {
            send(&mut second, &ack(0x50, msg.packet_id)).await;
            let (rel_head, rel_body) = recv(&mut second).await;
            assert_eq!(rel_head & 0xF0, 0x60);
            send(
                &mut second,
                &ack(0x70, u16::from_be_bytes([rel_body[0], rel_body[1]])),
            )
            .await;
        }
    }

    let quiet2 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut second)).await;
    assert!(quiet2.is_err(), "no extra offline messages remain");

    kernel.finish().await;
}

/// Proves that QoS 2 deliveries awaiting PUBCOMP replay as PUBREL on
/// durable session reconnect.
#[tokio::test]
async fn ta_090_read_inflight_pubrel() {
    let kernel = spawn_kernel("ta-090-pubrel", None).await;
    let client_id = "ta90-pubrel-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta90/pubrel/+", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta90-pubrel-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    let mut expected_pids = Vec::new();
    for i in 0..4u16 {
        let topic = format!("ta90/pubrel/{i}");
        let payload = format!("ta90-pubrel-{i}");
        publish5_qos2(&mut pub_sock, &topic, i + 1, payload.as_bytes()).await;

        let (dhead, dbody) = recv(&mut sub).await;
        assert_eq!(dhead & 0xF0, 0x30);
        assert_eq!((dhead >> 1) & 0x03, 2);
        let msg = parse_publish5(dhead, &dbody);
        assert_ne!(msg.packet_id, 0);
        expected_pids.push(msg.packet_id);

        send(&mut sub, &ack(0x50, msg.packet_id)).await;
        let (rel_head, rel_body) = recv(&mut sub).await;
        assert_eq!(rel_head, 0x62);
        assert_eq!(
            u16::from_be_bytes([rel_body[0], rel_body[1]]),
            msg.packet_id
        );
    }

    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut res = dial(kernel.mqtt_port).await;
    send(
        &mut res,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let mut replayed_pids = Vec::new();
    for _ in 0..4 {
        let (rel_head, rel_body) = recv(&mut res).await;
        assert_eq!(rel_head, 0x62, "replayed packet is PUBREL");
        let pid = u16::from_be_bytes([rel_body[0], rel_body[1]]);
        replayed_pids.push(pid);
        send(&mut res, &ack(0x70, pid)).await;
    }
    assert_eq!(replayed_pids, expected_pids);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet.is_err(), "no extra packets replay after PUBCOMP");

    kernel.finish().await;
}

/// Proves that durable reconnect replays pending QoS 2 PUBREL packets
/// before unacknowledged QoS 1 and QoS 2 PUBLISH packets.
#[tokio::test]
async fn ta_090_read_inflight_pubrel_and_publish() {
    let kernel = spawn_kernel("ta-090-pubrel-pub", None).await;
    let client_id = "ta90-pubrel-pub-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta90/both/+", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta90-both-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    let mut expected_rel_pids = Vec::new();
    for i in 0..4u16 {
        let topic = format!("ta90/both/rel{i}");
        let payload = format!("ta90-rel-{i}");
        publish5_qos2(&mut pub_sock, &topic, i + 1, payload.as_bytes()).await;

        let (dhead, dbody) = recv(&mut sub).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let msg = parse_publish5(dhead, &dbody);
        expected_rel_pids.push(msg.packet_id);

        send(&mut sub, &ack(0x50, msg.packet_id)).await;
        let (rel_head, rel_body) = recv(&mut sub).await;
        assert_eq!(rel_head, 0x62);
        assert_eq!(
            u16::from_be_bytes([rel_body[0], rel_body[1]]),
            msg.packet_id
        );
    }

    let mut expected_pub_topics = Vec::new();
    for i in 0..4u16 {
        let topic = format!("ta90/both/pub{i}");
        let payload = format!("ta90-pub-{i}");
        if i % 2 == 0 {
            publish5_qos2(&mut pub_sock, &topic, 10 + i, payload.as_bytes()).await;
        } else {
            send(
                &mut pub_sock,
                &publish5(&topic, 10 + i, 1, false, None, payload.as_bytes()),
            )
            .await;
            let (ahead, _) = recv(&mut pub_sock).await;
            assert_eq!(ahead, 0x40);
        }

        let (dhead, dbody) = recv(&mut sub).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let msg = parse_publish5(dhead, &dbody);
        expected_pub_topics.push(msg.topic);
    }

    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut res = dial(kernel.mqtt_port).await;
    send(
        &mut res,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let mut got_rel_pids = Vec::new();
    for _ in 0..4 {
        let (rel_head, rel_body) = recv(&mut res).await;
        assert_eq!(rel_head, 0x62, "pending PUBREL replays before PUBLISH");
        let pid = u16::from_be_bytes([rel_body[0], rel_body[1]]);
        got_rel_pids.push(pid);
        send(&mut res, &ack(0x70, pid)).await;
    }
    assert_eq!(got_rel_pids, expected_rel_pids);

    let mut got_pub_topics = Vec::new();
    let mut replayed_pubs = Vec::new();
    for _ in 0..4 {
        let (dhead, dbody) = recv(&mut res).await;
        assert_eq!(dhead & 0xF0, 0x30, "unacked PUBLISH replays after PUBREL");
        let qos = (dhead >> 1) & 0x03;
        let msg = parse_publish5(dhead, &dbody);
        assert!(msg.dup, "replayed PUBLISH has DUP set");
        got_pub_topics.push(msg.topic.clone());
        replayed_pubs.push((qos, msg));
    }
    got_pub_topics.sort();
    expected_pub_topics.sort();
    assert_eq!(got_pub_topics, expected_pub_topics);

    for (qos, msg) in replayed_pubs {
        if qos == 1 {
            send(&mut res, &ack(0x40, msg.packet_id)).await;
        } else {
            send(&mut res, &ack(0x50, msg.packet_id)).await;
            let (rel_head, rel_body) = recv(&mut res).await;
            assert_eq!(rel_head, 0x62);
            send(
                &mut res,
                &ack(0x70, u16::from_be_bytes([rel_body[0], rel_body[1]])),
            )
            .await;
        }
    }

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet.is_err(), "no extra inflight packets remain");

    kernel.finish().await;
}
