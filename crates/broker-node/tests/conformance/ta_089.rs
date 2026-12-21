//! Conformance tests for offline queue and inflight QoS 1/2 replay state.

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

/// Proves that unacknowledged QoS 1 and QoS 2 deliveries replay on reconnect
/// with DUP set and their original packet identifiers.
#[tokio::test]
async fn ta_089_read_inflight() {
    let kernel = spawn_kernel("ta-089-inflight", None).await;
    let client_id = "ta89-inflight-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta89/inflight/+", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta89-inflight-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    let mut expected = Vec::new();
    for i in 0..3u16 {
        let topic = format!("ta89/inflight/{i}");
        let payload = format!("ta89-inflight-{i}");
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
        let qos = (dhead >> 1) & 0x03;
        let msg = parse_publish5(dhead, &dbody);
        assert!(!msg.dup);
        assert_ne!(msg.packet_id, 0);
        expected.push((qos, msg.packet_id, msg.topic));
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

    let mut replayed = Vec::new();
    for _ in 0..3 {
        let (dhead, dbody) = recv(&mut res).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let qos = (dhead >> 1) & 0x03;
        let msg = parse_publish5(dhead, &dbody);
        assert!(msg.dup, "replayed inflight message has DUP set");
        replayed.push((qos, msg.packet_id, msg.topic));
    }
    replayed.sort_by_key(|&(_, pid, _)| pid);
    expected.sort_by_key(|&(_, pid, _)| pid);
    assert_eq!(
        replayed, expected,
        "replayed inflight messages keep original packet identifiers"
    );

    for (qos, pid, _) in replayed {
        if qos == 1 {
            send(&mut res, &ack(0x40, pid)).await;
        } else {
            send(&mut res, &ack(0x50, pid)).await;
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

/// Proves that PUBREC for an unknown packet identifier is ignored
/// and leaves the active inflight QoS 2 PUBLISH intact for reconnect.
#[tokio::test]
async fn ta_089_pubrec_unknown_packet_id_ignored() {
    let kernel = spawn_kernel("ta-089-pubrec-unk", None).await;
    let client_id = "ta89-pubrec-unk-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta89/unk/+", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta89-pubrec-unk-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    publish5_qos2(&mut pub_sock, "ta89/unk/0", 1, b"ta89-unk-0").await;

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    assert_eq!((dhead >> 1) & 0x03, 2);
    let msg = parse_publish5(dhead, &dbody);
    let real_pid = msg.packet_id;
    assert_ne!(real_pid, 0);

    let unknown_pid = if real_pid == 9999 { 9998 } else { 9999 };
    send(&mut sub, &ack(0x50, unknown_pid)).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "unknown PUBREC produces no PUBREL response");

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

    let (re_head, re_body) = recv(&mut res).await;
    assert_eq!(
        re_head & 0xF0,
        0x30,
        "unacked QoS 2 PUBLISH still replays as PUBLISH"
    );
    let re_msg = parse_publish5(re_head, &re_body);
    assert!(re_msg.dup);
    assert_eq!(re_msg.packet_id, real_pid);
    assert_eq!(re_msg.topic, "ta89/unk/0");

    send(&mut res, &ack(0x50, real_pid)).await;
    let (rel_head, rel_body) = recv(&mut res).await;
    assert_eq!(rel_head, 0x62);
    assert_eq!(u16::from_be_bytes([rel_body[0], rel_body[1]]), real_pid);
    send(&mut res, &ack(0x70, real_pid)).await;

    let quiet2 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet2.is_err(), "no extra packets remain after PUBCOMP");

    kernel.finish().await;
}

/// Proves that a duplicate PUBREC preserves the PUBREL state
/// and replays PUBREL on reconnect before PUBCOMP.
#[tokio::test]
async fn ta_089_duplicate_pubrec_keeps_pubrel_state() {
    let kernel = spawn_kernel("ta-089-dup-pubrec", None).await;
    let client_id = "ta89-dup-pubrec-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta89/duprec/+", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta89-dup-pubrec-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    publish5_qos2(&mut pub_sock, "ta89/duprec/0", 1, b"ta89-duprec-0").await;

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    assert_eq!((dhead >> 1) & 0x03, 2);
    let msg = parse_publish5(dhead, &dbody);
    let pid = msg.packet_id;
    assert_ne!(pid, 0);

    send(&mut sub, &ack(0x50, pid)).await;
    let (rel_head1, rel_body1) = recv(&mut sub).await;
    assert_eq!(rel_head1, 0x62);
    assert_eq!(u16::from_be_bytes([rel_body1[0], rel_body1[1]]), pid);

    send(&mut sub, &ack(0x50, pid)).await;
    let (rel_head2, rel_body2) = recv(&mut sub).await;
    assert_eq!(
        rel_head2, 0x62,
        "duplicate PUBREC in wait_comp resends PUBREL"
    );
    assert_eq!(u16::from_be_bytes([rel_body2[0], rel_body2[1]]), pid);
    drop(sub);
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

    let (re_rel_head, re_rel_body) = recv(&mut res).await;
    assert_eq!(re_rel_head, 0x62, "replayed packet is PUBREL");
    assert_eq!(u16::from_be_bytes([re_rel_body[0], re_rel_body[1]]), pid);
    send(&mut res, &ack(0x70, pid)).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet.is_err(), "no extra packets remain after PUBCOMP");

    kernel.finish().await;
}
