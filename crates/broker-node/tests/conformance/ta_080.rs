use super::support::*;
use std::time::Duration;

const DETACH_PAUSE: Duration = Duration::from_millis(200);

fn connect5_durable(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    expiry_secs: u32,
    recv_max: u16,
) -> Vec<u8> {
    let mut props = Vec::new();
    props.push(17);
    props.extend_from_slice(&expiry_secs.to_be_bytes());
    props.push(33);
    props.extend_from_slice(&recv_max.to_be_bytes());
    connect5_with_props(client_id, clean, keepalive, &props)
}

fn ack5_with_reason(kind: u8, packet_id: u16, reason: u8) -> Vec<u8> {
    vec![
        kind,
        0x03,
        (packet_id >> 8) as u8,
        (packet_id & 0xFF) as u8,
        reason,
    ]
}

fn publish311_dup(
    topic: &str,
    packet_id: u16,
    qos: u8,
    dup: bool,
    retain: bool,
    payload: &[u8],
) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&mqtt_str(topic));
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }
    rest.extend_from_slice(payload);
    let mut head = 0x30 | ((qos & 0x03) << 1);
    if dup {
        head |= 0x08;
    }
    if retain {
        head |= 0x01;
    }
    let mut packet = vec![head];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

async fn setup_durable_v5_sub(port: u16, client_id: &str, topic: &str, qos: u8, recv_max: u16) {
    let mut sub = dial(port).await;
    send(
        &mut sub,
        &connect5_durable(client_id, true, 60, 300, recv_max),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20, "initial CONNACK");
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0, "initial CONNACK accepted");

    send(&mut sub, &subscribe_v5(1, &[(topic, qos)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90, "SUBACK received");

    send(&mut sub, &[0xE0, 0x00]).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "clean disconnect closes socket"
    );
    drop(sub);
    tokio::time::sleep(DETACH_PAUSE).await;
}

async fn publish_qos1_batch(port: u16, pub_id: &str, topic: &str, payloads: &[&[u8]]) {
    let mut pub_sock = dial(port).await;
    assert!(!connect_client(&mut pub_sock, pub_id, true, 60).await);
    for (idx, payload) in payloads.iter().enumerate() {
        let pid = (idx + 1) as u16;
        send(&mut pub_sock, &publish311(topic, pid, 1, false, payload)).await;
        let (head, body) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40, "publisher receives PUBACK");
        assert_eq!(body, pid.to_be_bytes());
    }
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    drop(pub_sock);
}

async fn publish_qos2_batch(port: u16, pub_id: &str, topic: &str, payloads: &[&[u8]]) {
    let mut pub_sock = dial(port).await;
    assert!(!connect_client(&mut pub_sock, pub_id, true, 60).await);
    for (idx, payload) in payloads.iter().enumerate() {
        let pid = (idx + 1) as u16;
        send(&mut pub_sock, &publish311(topic, pid, 2, false, payload)).await;
        let (head, body) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x50, "publisher receives PUBREC");
        assert_eq!(body, pid.to_be_bytes());
        send(&mut pub_sock, &ack(0x62, pid)).await;
        let (chead, cbody) = recv(&mut pub_sock).await;
        assert_eq!(chead, 0x70, "publisher receives PUBCOMP");
        assert_eq!(cbody, pid.to_be_bytes());
    }
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    drop(pub_sock);
}

/// With Receive-Maximum=1, replaying queued QoS 1 messages holds the remaining
/// messages until each preceding PUBACK arrives, releasing the next one on ack.
#[tokio::test]
async fn ta_080_qos1_puback_releases_next_queued_message() {
    let kernel = spawn_kernel("ta80-q1-next", None).await;
    let topic = "ta80/q1/next";
    let sub_id = "ta80-q1-next-sub";

    setup_durable_v5_sub(kernel.mqtt_port, sub_id, topic, 1, 1).await;
    publish_qos1_batch(
        kernel.mqtt_port,
        "ta80-q1-next-pub",
        topic,
        &[b"m1", b"m2", b"m3"],
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_durable(sub_id, false, 60, 300, 1)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20, "reconnect CONNACK");
    let (present, reason, _) = parse_connack5(&body);
    assert!(present, "durable session present");
    assert_eq!(reason, 0, "reconnect accepted");

    let (h1, b1) = recv(&mut sub).await;
    assert_eq!(h1 & 0xF0, 0x30, "first queued PUBLISH arrives");
    let p1 = parse_publish5(h1, &b1);
    assert_eq!(p1.payload, b"m1");

    let quiet1 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet1.is_err(), "second message held while window is full");

    send(&mut sub, &ack(0x40, p1.packet_id)).await;
    let (h2, b2) = recv(&mut sub).await;
    assert_eq!(h2 & 0xF0, 0x30, "PUBACK releases second queued PUBLISH");
    let p2 = parse_publish5(h2, &b2);
    assert_eq!(p2.payload, b"m2");

    let quiet2 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet2.is_err(), "third message held while window is full");

    send(&mut sub, &ack(0x40, p2.packet_id)).await;
    let (h3, b3) = recv(&mut sub).await;
    assert_eq!(h3 & 0xF0, 0x30, "PUBACK releases third queued PUBLISH");
    let p3 = parse_publish5(h3, &b3);
    assert_eq!(p3.payload, b"m3");

    send(&mut sub, &ack(0x40, p3.packet_id)).await;
    let quiet3 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet3.is_err(), "no extra messages after queue drains");

    kernel.finish().await;
}

/// Duplicate PUBACKs for an already-acked QoS 1 packet identifier are ignored
/// without disturbing the release of subsequent queued messages.
#[tokio::test]
async fn ta_080_qos1_duplicate_puback_releases_queued_messages() {
    let kernel = spawn_kernel("ta80-q1-dupack", None).await;
    let topic = "ta80/q1/dupack";
    let sub_id = "ta80-q1-dupack-sub";

    setup_durable_v5_sub(kernel.mqtt_port, sub_id, topic, 1, 1).await;
    publish_qos1_batch(
        kernel.mqtt_port,
        "ta80-q1-dupack-pub",
        topic,
        &[b"q1", b"q2", b"q3"],
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_durable(sub_id, false, 60, 300, 1)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20, "reconnect CONNACK");
    let (present, reason, _) = parse_connack5(&body);
    assert!(present, "durable session present");
    assert_eq!(reason, 0, "reconnect accepted");

    let (h1, b1) = recv(&mut sub).await;
    let p1 = parse_publish5(h1, &b1);
    assert_eq!(p1.payload, b"q1");

    // Send duplicate PUBACKs for the first message.
    send(&mut sub, &ack(0x40, p1.packet_id)).await;
    send(&mut sub, &ack(0x40, p1.packet_id)).await;

    let (h2, b2) = recv(&mut sub).await;
    let p2 = parse_publish5(h2, &b2);
    assert_eq!(p2.payload, b"q2");

    send(&mut sub, &ack(0x40, p2.packet_id)).await;
    let (h3, b3) = recv(&mut sub).await;
    let p3 = parse_publish5(h3, &b3);
    assert_eq!(p3.payload, b"q3");

    send(&mut sub, &ack(0x40, p3.packet_id)).await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "all three messages drained cleanly");

    send(&mut sub, &[0xE0, 0x00]).await;
    drop(sub);
    tokio::time::sleep(DETACH_PAUSE).await;

    let mut verify = dial(kernel.mqtt_port).await;
    send(&mut verify, &connect5_durable(sub_id, false, 60, 300, 1)).await;
    let (vh, vb) = recv(&mut verify).await;
    assert_eq!(vh, 0x20);
    assert_eq!(parse_connack5(&vb).1, 0);
    let empty = tokio::time::timeout(QUIET, read_mqtt_packet(&mut verify)).await;
    assert!(empty.is_err(), "no unacked messages remain on reconnect");

    kernel.finish().await;
}

/// With Receive-Maximum=3 and 6 queued QoS 1 messages, 3 are delivered initially,
/// and duplicate PUBACKs drain the remaining 3 without error.
#[tokio::test]
async fn ta_080_qos1_multiple_pubacks_drain_window_and_queue() {
    let kernel = spawn_kernel("ta80-q1-multi", None).await;
    let topic = "ta80/q1/multi";
    let sub_id = "ta80-q1-multi-sub";

    setup_durable_v5_sub(kernel.mqtt_port, sub_id, topic, 1, 3).await;
    publish_qos1_batch(
        kernel.mqtt_port,
        "ta80-q1-multi-pub",
        topic,
        &[b"w1", b"w2", b"w3", b"w4", b"w5", b"w6"],
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_durable(sub_id, false, 60, 300, 3)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(present, "durable session present");
    assert_eq!(reason, 0);

    let mut first_pids = Vec::new();
    let mut payloads = Vec::new();
    for _ in 0..3 {
        let (h, b) = recv(&mut sub).await;
        assert_eq!(h & 0xF0, 0x30);
        let p = parse_publish5(h, &b);
        first_pids.push(p.packet_id);
        payloads.push(p.payload);
    }
    assert_eq!(
        payloads,
        vec![b"w1".to_vec(), b"w2".to_vec(), b"w3".to_vec()]
    );

    let held = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(held.is_err(), "4th message held when 3 are inflight");

    send(&mut sub, &ack(0x40, first_pids[0])).await;
    send(&mut sub, &ack(0x40, first_pids[0])).await;
    send(&mut sub, &ack(0x40, first_pids[1])).await;
    send(&mut sub, &ack(0x40, first_pids[2])).await;

    let mut second_pids = Vec::new();
    let mut second_payloads = Vec::new();
    for _ in 0..3 {
        let (h, b) = recv(&mut sub).await;
        assert_eq!(h & 0xF0, 0x30);
        let p = parse_publish5(h, &b);
        second_pids.push(p.packet_id);
        second_payloads.push(p.payload);
    }
    assert_eq!(
        second_payloads,
        vec![b"w4".to_vec(), b"w5".to_vec(), b"w6".to_vec()]
    );

    for pid in second_pids {
        send(&mut sub, &ack(0x40, pid)).await;
        send(&mut sub, &ack(0x40, pid)).await;
    }

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "queue and inflight window are empty");

    kernel.finish().await;
}

/// A failed MQTT 5 PUBREC (reason code >= 0x80) releases the QoS 2 inflight slot
/// without sending PUBREL and immediately dispatches the next queued QoS 2 message.
#[tokio::test]
async fn ta_080_qos2_failed_pubrec_releases_next_queued_message() {
    let kernel = spawn_kernel("ta80-q2-failrec", None).await;
    let topic = "ta80/q2/failrec";
    let sub_id = "ta80-q2-failrec-sub";

    setup_durable_v5_sub(kernel.mqtt_port, sub_id, topic, 2, 1).await;
    publish_qos2_batch(
        kernel.mqtt_port,
        "ta80-q2-failrec-pub",
        topic,
        &[b"f1", b"f2", b"f3"],
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_durable(sub_id, false, 60, 300, 1)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(present);
    assert_eq!(reason, 0);

    let (h1, b1) = recv(&mut sub).await;
    assert_eq!(h1 & 0xF0, 0x30);
    let p1 = parse_publish5(h1, &b1);
    assert_eq!(p1.payload, b"f1");

    // Failed PUBREC (0x80 Unspecified error): no PUBREL, next queued message arrives.
    send(&mut sub, &ack5_with_reason(0x50, p1.packet_id, 0x80)).await;
    let (h2, b2) = recv(&mut sub).await;
    assert_eq!(
        h2 & 0xF0,
        0x30,
        "failed PUBREC releases next PUBLISH instead of sending PUBREL"
    );
    let p2 = parse_publish5(h2, &b2);
    assert_eq!(p2.payload, b"f2");

    send(&mut sub, &ack5_with_reason(0x50, p2.packet_id, 0x80)).await;
    let (h3, b3) = recv(&mut sub).await;
    assert_eq!(
        h3 & 0xF0,
        0x30,
        "second failed PUBREC releases third PUBLISH"
    );
    let p3 = parse_publish5(h3, &b3);
    assert_eq!(p3.payload, b"f3");

    send(&mut sub, &ack(0x50, p3.packet_id)).await;
    let (rh3, rb3) = recv(&mut sub).await;
    assert_eq!(rh3, 0x62, "normal PUBREC yields PUBREL");
    send(&mut sub, &ack(0x70, u16::from_be_bytes([rb3[0], rb3[1]]))).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "no remaining queued QoS 2 messages");

    kernel.finish().await;
}

/// With Receive-Maximum=1, replaying queued QoS 2 messages holds the next message
/// until PUBCOMP completes the current QoS 2 handshake.
#[tokio::test]
async fn ta_080_qos2_pubcomp_releases_next_queued_message() {
    let kernel = spawn_kernel("ta80-q2-comp", None).await;
    let topic = "ta80/q2/comp";
    let sub_id = "ta80-q2-comp-sub";

    setup_durable_v5_sub(kernel.mqtt_port, sub_id, topic, 2, 1).await;
    publish_qos2_batch(
        kernel.mqtt_port,
        "ta80-q2-comp-pub",
        topic,
        &[b"c1", b"c2", b"c3"],
    )
    .await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_durable(sub_id, false, 60, 300, 1)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(present);
    assert_eq!(reason, 0);

    let (h1, b1) = recv(&mut sub).await;
    let p1 = parse_publish5(h1, &b1);
    assert_eq!(p1.payload, b"c1");

    let held_before_rec = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(held_before_rec.is_err(), "second QoS 2 held before PUBREC");

    send(&mut sub, &ack(0x50, p1.packet_id)).await;
    let (rh1, rb1) = recv(&mut sub).await;
    assert_eq!(rh1, 0x62, "PUBREL received for first message");

    let held_before_comp = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        held_before_comp.is_err(),
        "second QoS 2 held before PUBCOMP"
    );

    send(&mut sub, &ack(0x70, u16::from_be_bytes([rb1[0], rb1[1]]))).await;
    let (h2, b2) = recv(&mut sub).await;
    assert_eq!(h2 & 0xF0, 0x30, "PUBCOMP releases second QoS 2 PUBLISH");
    let p2 = parse_publish5(h2, &b2);
    assert_eq!(p2.payload, b"c2");

    send(&mut sub, &ack(0x50, p2.packet_id)).await;
    let (rh2, rb2) = recv(&mut sub).await;
    assert_eq!(rh2, 0x62);
    send(&mut sub, &ack(0x70, u16::from_be_bytes([rb2[0], rb2[1]]))).await;

    let (h3, b3) = recv(&mut sub).await;
    assert_eq!(h3 & 0xF0, 0x30, "PUBCOMP releases third QoS 2 PUBLISH");
    let p3 = parse_publish5(h3, &b3);
    assert_eq!(p3.payload, b"c3");

    send(&mut sub, &ack(0x50, p3.packet_id)).await;
    let (rh3, rb3) = recv(&mut sub).await;
    assert_eq!(rh3, 0x62);
    send(&mut sub, &ack(0x70, u16::from_be_bytes([rb3[0], rb3[1]]))).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "all three QoS 2 messages completed");

    kernel.finish().await;
}

/// An inbound QoS 0 PUBLISH is never acknowledged with PUBACK or PUBREC.
#[tokio::test]
async fn ta_080_qos0_publish_not_acknowledged() {
    let kernel = spawn_kernel("ta80-q0-noack", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "ta80-q0-cli", true, 60).await);

    send(
        &mut sock,
        &publish311("ta80/qos0/noack", 0, 0, false, b"fire-and-forget"),
    )
    .await;
    send(&mut sock, &[0xC0, 0x00]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xD0, "next packet is PINGRESP, not PUBACK or PUBREC");
    assert!(body.is_empty());

    kernel.finish().await;
}

/// Sending an identical QoS 2 PUBLISH twice before PUBREL receives PUBREC for both
/// but routes the message to subscribers exactly once upon PUBREL.
#[tokio::test]
async fn ta_080_qos2_duplicate_publish_delivered_once() {
    let kernel = spawn_kernel("ta80-q2-dup0", None).await;
    let topic = "ta80/q2/dup0";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta80-q2-dup0-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta80-q2-dup0-pub", true, 60).await);

    let pkt = publish311_dup(topic, 42, 2, false, false, b"once-0");
    send(&mut pub_sock, &pkt).await;
    let (r1, b1) = recv(&mut pub_sock).await;
    assert_eq!(r1, 0x50, "first QoS 2 PUBLISH receives PUBREC");
    assert_eq!(b1, 42u16.to_be_bytes());

    send(&mut pub_sock, &pkt).await;
    let (r2, b2) = recv(&mut pub_sock).await;
    assert_eq!(r2, 0x50, "duplicate QoS 2 PUBLISH receives PUBREC");
    assert_eq!(b2, 42u16.to_be_bytes());

    send(&mut pub_sock, &ack(0x62, 42)).await;
    let (ch, cb) = recv(&mut pub_sock).await;
    assert_eq!(ch, 0x70, "PUBREL receives PUBCOMP");
    assert_eq!(cb, 42u16.to_be_bytes());

    let (dh, db) = recv(&mut sub).await;
    assert_eq!(dh & 0xF0, 0x30);
    let msg = parse_publish(dh, &db);
    assert_eq!(msg.payload, b"once-0");
    send(&mut sub, &ack(0x50, msg.packet_id)).await;
    let (rh, rb) = recv(&mut sub).await;
    assert_eq!(rh, 0x62);
    send(&mut sub, &ack(0x70, u16::from_be_bytes([rb[0], rb[1]]))).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "duplicate QoS 2 PUBLISH is delivered only once"
    );

    kernel.finish().await;
}

/// Sending a QoS 2 PUBLISH with DUP=1 twice before PUBREL receives PUBREC for both
/// and delivers the message to subscribers exactly once upon PUBREL.
#[tokio::test]
async fn ta_080_qos2_dup_flag_duplicate_publish_delivered_once() {
    let kernel = spawn_kernel("ta80-q2-dup1", None).await;
    let topic = "ta80/q2/dup1";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta80-q2-dup1-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 2)])).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta80-q2-dup1-pub", true, 60).await);

    let pkt = publish311_dup(topic, 43, 2, true, false, b"once-1");
    send(&mut pub_sock, &pkt).await;
    let (r1, b1) = recv(&mut pub_sock).await;
    assert_eq!(r1, 0x50, "first QoS 2 DUP=1 PUBLISH receives PUBREC");
    assert_eq!(b1, 43u16.to_be_bytes());

    send(&mut pub_sock, &pkt).await;
    let (r2, b2) = recv(&mut pub_sock).await;
    assert_eq!(r2, 0x50, "second QoS 2 DUP=1 PUBLISH receives PUBREC");
    assert_eq!(b2, 43u16.to_be_bytes());

    send(&mut pub_sock, &ack(0x62, 43)).await;
    let (ch, cb) = recv(&mut pub_sock).await;
    assert_eq!(ch, 0x70, "PUBREL receives PUBCOMP");
    assert_eq!(cb, 43u16.to_be_bytes());

    let (dh, db) = recv(&mut sub).await;
    assert_eq!(dh & 0xF0, 0x30);
    let msg = parse_publish(dh, &db);
    assert_eq!(msg.payload, b"once-1");
    send(&mut sub, &ack(0x50, msg.packet_id)).await;
    let (rh, rb) = recv(&mut sub).await;
    assert_eq!(rh, 0x62);
    send(&mut sub, &ack(0x70, u16::from_be_bytes([rb[0], rb[1]]))).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "QoS 2 DUP=1 duplicate is delivered only once"
    );

    kernel.finish().await;
}

/// Reconnecting a durable session that has no inflight or offline messages
/// reports session_present=true and replays nothing.
#[tokio::test]
async fn ta_080_reconnect_empty_inflight_replays_nothing() {
    let kernel = spawn_kernel("ta80-empty-inflight", None).await;
    let client_id = "ta80-empty-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, client_id, false, 60).await);
    send(&mut sub, &subscribe(1, &[("ta80/empty/inflight", 1)])).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    drop(sub);
    tokio::time::sleep(DETACH_PAUSE).await;

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311(client_id, false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20, "reconnect CONNACK");
    let (present, code) = parse_connack311(&body);
    assert!(present, "durable session present");
    assert_eq!(code, 0, "reconnect accepted");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume)).await;
    assert!(quiet.is_err(), "empty inflight queue replays nothing");

    kernel.finish().await;
}
