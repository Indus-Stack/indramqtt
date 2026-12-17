//! DF-33: E2E MQTT 3.1.1 and 5.0 socket conformance tests for QoS 2 handshakes
//! and Shared Subscriptions.

use crate::support::{
    ack, connect311, connect5, connect5_with_props, dial, mqtt_str, parse_connack311,
    parse_connack5, parse_publish, parse_publish5, publish311, publish5, read_mqtt_packet, recv,
    rl, send, spawn_kernel, subscribe, subscribe_v5, unsubscribe_v5, QUIET,
};
use std::time::Duration;

const EXPIRY_WAIT: Duration = Duration::from_secs(2);
const SHORT_TIMEOUT: Duration = Duration::from_millis(500);
const SESSION_EXPIRY_PROPS_300S: [u8; 5] = [17, 0, 0, 1, 0x2C];

fn publish5_with_expiry(
    topic: &str,
    packet_id: u16,
    qos: u8,
    expiry_secs: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut rest = mqtt_str(topic);
    if qos > 0 {
        rest.extend_from_slice(&packet_id.to_be_bytes());
    }
    rest.push(0x05); // property length: 1 byte id + 4 byte u32
    rest.push(0x02); // Message Expiry Interval property id
    rest.extend_from_slice(&expiry_secs.to_be_bytes());
    rest.extend_from_slice(payload);
    let mut packet = vec![0x30 | (qos << 1)];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

async fn assert_socket_closed(sock: &mut tokio::net::TcpStream) {
    let res = tokio::time::timeout(SHORT_TIMEOUT, read_mqtt_packet(sock)).await;
    assert!(
        matches!(res, Ok(Err(_))),
        "expected broker to close TCP connection, got {res:?}"
    );
}

/// DF-33 #1: Duplicate PUBREC while awaiting PUBCOMP resends PUBREL instead of
/// disconnecting (MQTT 3.1.1 & 5.0 `[MQTT-4.3.3-1]`, `[MQTT-4.4.0-1]`).
#[tokio::test]
async fn df_33_duplicate_pubrec_resends_pubrel_v311_and_v5() {
    let kernel = spawn_kernel("df33-dup-pubrec", None).await;

    let mut sub5 = dial(kernel.mqtt_port).await;
    send(&mut sub5, &connect5("df33-duprec-s5", true, 60, 0)).await;
    let (h, b) = recv(&mut sub5).await;
    assert_eq!(h, 0x20);
    assert_eq!(parse_connack5(&b).1, 0);
    send(&mut sub5, &subscribe_v5(1, &[("df33/duprec", 2)], 0)).await;
    assert_eq!(recv(&mut sub5).await.0, 0x90);

    let mut sub4 = dial(kernel.mqtt_port).await;
    send(&mut sub4, &connect311("df33-duprec-s4", true, 60)).await;
    let (h, b) = recv(&mut sub4).await;
    assert_eq!(h, 0x20);
    assert_eq!(parse_connack311(&b).1, 0);
    send(&mut sub4, &subscribe(1, &[("df33/duprec", 2)])).await;
    assert_eq!(recv(&mut sub4).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df33-duprec-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);
    send(
        &mut pub_sock,
        &publish5("df33/duprec", 10, 2, false, None, b"q2-dup-rec"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x50);
    send(&mut pub_sock, &ack(0x62, 10)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    // v5 subscriber: PUBREC -> PUBREL, duplicate PUBREC -> PUBREL again, PUBCOMP -> stays open.
    let (dh5, db5) = recv(&mut sub5).await;
    let p5 = parse_publish5(dh5, &db5);
    assert_eq!(p5.payload, b"q2-dup-rec");
    send(&mut sub5, &ack(0x50, p5.packet_id)).await;
    let (rh1, rb1) = recv(&mut sub5).await;
    assert_eq!(rh1, 0x62);
    assert_eq!(u16::from_be_bytes([rb1[0], rb1[1]]), p5.packet_id);
    send(&mut sub5, &ack(0x50, p5.packet_id)).await;
    let (rh2, rb2) = recv(&mut sub5).await;
    assert_eq!(rh2, 0x62, "v5 duplicate PUBREC must resend PUBREL");
    assert_eq!(u16::from_be_bytes([rb2[0], rb2[1]]), p5.packet_id);
    send(&mut sub5, &ack(0x70, p5.packet_id)).await;
    send(&mut sub5, &[0xC0, 0x00]).await;
    assert_eq!(recv(&mut sub5).await.0, 0xD0, "v5 connection remains open");

    // v3.1.1 subscriber: same duplicate PUBREC resend behavior.
    let (dh4, db4) = recv(&mut sub4).await;
    let p4 = parse_publish(dh4, &db4);
    assert_eq!(p4.payload, b"q2-dup-rec");
    send(&mut sub4, &ack(0x50, p4.packet_id)).await;
    let (rh1, rb1) = recv(&mut sub4).await;
    assert_eq!(rh1, 0x62);
    assert_eq!(u16::from_be_bytes([rb1[0], rb1[1]]), p4.packet_id);
    send(&mut sub4, &ack(0x50, p4.packet_id)).await;
    let (rh2, rb2) = recv(&mut sub4).await;
    assert_eq!(rh2, 0x62, "v3.1.1 duplicate PUBREC must resend PUBREL");
    assert_eq!(u16::from_be_bytes([rb2[0], rb2[1]]), p4.packet_id);
    send(&mut sub4, &ack(0x70, p4.packet_id)).await;
    send(&mut sub4, &[0xC0, 0x00]).await;
    assert_eq!(
        recv(&mut sub4).await.0,
        0xD0,
        "v3.1.1 connection remains open"
    );

    kernel.finish().await;
}

/// DF-33 #2: Duplicate inbound QoS 2 PUBLISH on MQTT 3.1.1 replies PUBREC and
/// delivers the message once (`[MQTT-4.3.3-2]`).
#[tokio::test]
async fn df_33_duplicate_qos2_publish_v311_returns_pubrec() {
    let kernel = spawn_kernel("df33-dup-pub-v311", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("df33-duppub-sub", true, 60)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe(1, &[("df33/duppub", 2)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("df33-duppub-pub", true, 60)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    let mut dup_pkt = publish311("df33/duppub", 7, 2, false, b"once");
    send(&mut pub_sock, &dup_pkt).await;
    let (h1, b1) = recv(&mut pub_sock).await;
    assert_eq!(h1, 0x50);
    assert_eq!(&b1[..2], &7u16.to_be_bytes());

    // Retransmit with DUP=1 before PUBREL: must receive PUBREC again.
    dup_pkt[0] |= 0x08;
    send(&mut pub_sock, &dup_pkt).await;
    let (h2, b2) = recv(&mut pub_sock).await;
    assert_eq!(
        h2, 0x50,
        "v3.1.1 duplicate QoS 2 PUBLISH must receive PUBREC"
    );
    assert_eq!(&b2[..2], &7u16.to_be_bytes());

    // Complete handshake with PUBREL -> PUBCOMP; subscriber gets message once.
    send(&mut pub_sock, &ack(0x62, 7)).await;
    let (ch, cb) = recv(&mut pub_sock).await;
    assert_eq!(ch, 0x70);
    assert_eq!(&cb[..2], &7u16.to_be_bytes());

    let (dh, db) = recv(&mut sub).await;
    let p = parse_publish(dh, &db);
    assert_eq!(p.payload, b"once");
    send(&mut sub, &ack(0x50, p.packet_id)).await;
    assert_eq!(recv(&mut sub).await.0, 0x62);
    send(&mut sub, &ack(0x70, p.packet_id)).await;

    let extra = tokio::time::timeout(SHORT_TIMEOUT, read_mqtt_packet(&mut sub)).await;
    assert!(extra.is_err(), "duplicate PUBLISH must not deliver twice");

    kernel.finish().await;
}

/// DF-33 #3: Unacked QoS 2 shared-subscription message is NOT redispatched to
/// another shared-group member on disconnect (`[MQTT-4.8.2-4..5]`), and replays
/// to the original persistent client upon reconnect.
#[tokio::test]
async fn df_33_qos2_shared_disconnect_does_not_redispatch_to_peer() {
    let kernel = spawn_kernel("df33-shared-q2", None).await;
    let share = "$share/df33q2/df33/jobs";

    let mut s1 = dial(kernel.mqtt_port).await;
    send(
        &mut s1,
        &connect5_with_props("df33-sh-s1", false, 60, &SESSION_EXPIRY_PROPS_300S),
    )
    .await;
    assert_eq!(recv(&mut s1).await.0, 0x20);
    send(&mut s1, &subscribe_v5(1, &[(share, 2)], 0)).await;
    assert_eq!(recv(&mut s1).await.0, 0x90);

    let mut s2 = dial(kernel.mqtt_port).await;
    send(
        &mut s2,
        &connect5_with_props("df33-sh-s2", false, 60, &SESSION_EXPIRY_PROPS_300S),
    )
    .await;
    assert_eq!(recv(&mut s2).await.0, 0x20);
    send(&mut s2, &subscribe_v5(1, &[(share, 2)], 0)).await;
    assert_eq!(recv(&mut s2).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df33-sh-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);
    send(
        &mut pub_sock,
        &publish5("df33/jobs", 1, 2, false, None, b"job-once"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x50);
    send(&mut pub_sock, &ack(0x62, 1)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let got_s1 = tokio::time::timeout(SHORT_TIMEOUT, read_mqtt_packet(&mut s1)).await;
    let (dropped_cid, peer) = if let Ok(Ok((dh, db))) = got_s1 {
        assert_eq!(parse_publish5(dh, &db).payload, b"job-once");
        drop(s1);
        ("df33-sh-s1", &mut s2)
    } else {
        let (dh, db) = recv(&mut s2).await;
        assert_eq!(parse_publish5(dh, &db).payload, b"job-once");
        drop(s2);
        ("df33-sh-s2", &mut s1)
    };

    let peer_msg = tokio::time::timeout(QUIET, read_mqtt_packet(peer)).await;
    assert!(
        peer_msg.is_err(),
        "already-sent QoS 2 shared message must NOT redispatch to peer"
    );

    // Reconnect the original persistent client: it must receive the replayed QoS 2 PUBLISH.
    let mut reconn = dial(kernel.mqtt_port).await;
    send(
        &mut reconn,
        &connect5_with_props(dropped_cid, false, 60, &SESSION_EXPIRY_PROPS_300S),
    )
    .await;
    let (ch, cb) = recv(&mut reconn).await;
    assert_eq!(ch, 0x20);
    assert!(parse_connack5(&cb).0, "persistent session present");

    let (rh, rb) = recv(&mut reconn).await;
    let replayed = parse_publish5(rh, &rb);
    assert!(replayed.dup, "replayed QoS 2 PUBLISH must have DUP=1");
    assert_eq!(replayed.payload, b"job-once");
    send(&mut reconn, &ack(0x50, replayed.packet_id)).await;
    assert_eq!(recv(&mut reconn).await.0, 0x62);
    send(&mut reconn, &ack(0x70, replayed.packet_id)).await;

    kernel.finish().await;
}

/// DF-33 #4: Already-transmitted outbound QoS 2 PUBLISH completes its handshake
/// even after Message Expiry Interval elapses, both while connected and across
/// reconnect replay (`[MQTT-4.3.3-7]`).
#[tokio::test]
async fn df_33_expired_already_sent_qos2_completes_handshake() {
    let kernel = spawn_kernel("df33-qos2-exp", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_with_props("df33-exp-sub", false, 60, &SESSION_EXPIRY_PROPS_300S),
    )
    .await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("df33/exp/q2", 2)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df33-exp-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    // Case A: connected sweeper runs after expiry elapses; PUBREC must still yield PUBREL.
    send(
        &mut pub_sock,
        &publish5_with_expiry("df33/exp/q2", 1, 2, 1, b"live-exp"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x50);
    send(&mut pub_sock, &ack(0x62, 1)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let (dh1, db1) = recv(&mut sub).await;
    let p1 = parse_publish5(dh1, &db1);
    assert_eq!(p1.payload, b"live-exp");
    tokio::time::sleep(EXPIRY_WAIT).await;
    send(&mut sub, &ack(0x50, p1.packet_id)).await;
    let (rh1, rb1) = recv(&mut sub).await;
    assert_eq!(
        rh1, 0x62,
        "expired already-sent QoS 2 must still send PUBREL"
    );
    assert_eq!(u16::from_be_bytes([rb1[0], rb1[1]]), p1.packet_id);
    send(&mut sub, &ack(0x70, p1.packet_id)).await;

    // Case B: disconnect before PUBREC, wait past expiry, reconnect -> replay & complete.
    send(
        &mut pub_sock,
        &publish5_with_expiry("df33/exp/q2", 2, 2, 1, b"reconn-exp"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x50);
    send(&mut pub_sock, &ack(0x62, 2)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let (dh2, db2) = recv(&mut sub).await;
    let p2 = parse_publish5(dh2, &db2);
    assert_eq!(p2.payload, b"reconn-exp");
    send(&mut sub, &[0xE0, 0x00]).await;
    drop(sub);
    tokio::time::sleep(EXPIRY_WAIT).await;

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props("df33-exp-sub", false, 60, &SESSION_EXPIRY_PROPS_300S),
    )
    .await;
    let (ch, cb) = recv(&mut sub2).await;
    assert_eq!(ch, 0x20);
    assert!(parse_connack5(&cb).0);

    let (rh2, rb2) = recv(&mut sub2).await;
    let replayed = parse_publish5(rh2, &rb2);
    assert!(replayed.dup, "replayed QoS 2 PUBLISH carries DUP=1");
    assert_eq!(replayed.payload, b"reconn-exp");
    send(&mut sub2, &ack(0x50, replayed.packet_id)).await;
    let (rel_h, rel_b) = recv(&mut sub2).await;
    assert_eq!(rel_h, 0x62);
    assert_eq!(u16::from_be_bytes([rel_b[0], rel_b[1]]), replayed.packet_id);
    send(&mut sub2, &ack(0x70, replayed.packet_id)).await;

    kernel.finish().await;
}

/// DF-33 #5: UNSUBSCRIBE matches exact filter string without stripping
/// `$share/{ShareName}/` (`[MQTT-3.10.4-1]`).
#[tokio::test]
async fn df_33_unsubscribe_exact_shared_filter_comparison() {
    let kernel = spawn_kernel("df33-unsub-exact", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("df33-unsub-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("$share/g1/sensors/#", 1)], 0)).await;
    let (sh, sb) = recv(&mut sub).await;
    assert_eq!(sh, 0x90);
    assert_eq!(sb.last().copied(), Some(0x01));

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df33-unsub-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    // Plain UNSUBSCRIBE `sensors/#` must NOT remove `$share/g1/sensors/#`.
    send(&mut sub, &unsubscribe_v5(2, &["sensors/#"])).await;
    let (uh, ub) = recv(&mut sub).await;
    assert_eq!(uh, 0xB0);
    assert_eq!(
        ub.last().copied(),
        Some(0x11),
        "plain UNSUBSCRIBE must report No Subscription Existed (0x11)"
    );

    // Wrong share group UNSUBSCRIBE `$share/g2/sensors/#` must NOT remove g1.
    send(&mut sub, &unsubscribe_v5(3, &["$share/g2/sensors/#"])).await;
    let (uh, ub) = recv(&mut sub).await;
    assert_eq!(uh, 0xB0);
    assert_eq!(ub.last().copied(), Some(0x11));

    // Shared subscription is still active and receives publishes.
    send(
        &mut pub_sock,
        &publish5("sensors/temp", 1, 1, false, None, b"still-subbed"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);
    let (dh, db) = recv(&mut sub).await;
    let p = parse_publish5(dh, &db);
    assert_eq!(p.payload, b"still-subbed");
    send(&mut sub, &ack(0x40, p.packet_id)).await;

    // Exact UNSUBSCRIBE `$share/g1/sensors/#` succeeds (0x00) and stops delivery.
    send(&mut sub, &unsubscribe_v5(4, &["$share/g1/sensors/#"])).await;
    let (uh, ub) = recv(&mut sub).await;
    assert_eq!(uh, 0xB0);
    assert_eq!(ub.last().copied(), Some(0x00));

    send(
        &mut pub_sock,
        &publish5("sensors/temp", 2, 1, false, None, b"after-unsub"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);
    let after = tokio::time::timeout(SHORT_TIMEOUT, read_mqtt_packet(&mut sub)).await;
    assert!(after.is_err(), "no delivery after exact shared UNSUBSCRIBE");

    kernel.finish().await;
}

/// DF-33 #6: Retained messages are NEVER delivered in response to a Shared
/// Subscription (MQTT 5.0 §4.8.2 `[MQTT-4.8.2-6]`).
#[tokio::test]
async fn df_33_shared_subscribe_receives_no_retained_messages() {
    let kernel = spawn_kernel("df33-shared-ret", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("df33-ret-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);
    send(
        &mut pub_sock,
        &publish5("df33/ret/topic", 1, 1, true, None, b"stored-retained"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    // Shared subscriber with retain_handling=0 (default) must receive NO retained message.
    let mut sh5 = dial(kernel.mqtt_port).await;
    send(&mut sh5, &connect5("df33-ret-sh5", true, 60, 0)).await;
    assert_eq!(recv(&mut sh5).await.0, 0x20);
    send(
        &mut sh5,
        &subscribe_v5(1, &[("$share/df33ret/df33/ret/topic", 0x01)], 0),
    )
    .await;
    assert_eq!(recv(&mut sh5).await.0, 0x90);
    assert!(
        tokio::time::timeout(SHORT_TIMEOUT, read_mqtt_packet(&mut sh5))
            .await
            .is_err(),
        "v5 shared subscribe must not receive retained messages"
    );

    // v3.1.1 shared subscriber also receives NO retained message.
    let mut sh4 = dial(kernel.mqtt_port).await;
    send(&mut sh4, &connect311("df33-ret-sh4", true, 60)).await;
    assert_eq!(recv(&mut sh4).await.0, 0x20);
    send(
        &mut sh4,
        &subscribe(1, &[("$share/df33ret/df33/ret/topic", 1)]),
    )
    .await;
    assert_eq!(recv(&mut sh4).await.0, 0x90);
    assert!(
        tokio::time::timeout(SHORT_TIMEOUT, read_mqtt_packet(&mut sh4))
            .await
            .is_err(),
        "v3.1.1 shared subscribe must not receive retained messages"
    );

    // Control: plain subscriber DOES receive the stored retained message.
    let mut plain = dial(kernel.mqtt_port).await;
    send(&mut plain, &connect5("df33-ret-plain", true, 60, 0)).await;
    assert_eq!(recv(&mut plain).await.0, 0x20);
    send(&mut plain, &subscribe_v5(1, &[("df33/ret/topic", 0x01)], 0)).await;
    assert_eq!(recv(&mut plain).await.0, 0x90);
    let (dh, db) = recv(&mut plain).await;
    assert_eq!(parse_publish5(dh, &db).payload, b"stored-retained");

    kernel.finish().await;
}

/// DF-33 #7: `No Local = 1` on a Shared Subscription returns `DISCONNECT 0x82`
/// (Protocol Error) and closes the connection (`[MQTT-3.8.3-4]`).
#[tokio::test]
async fn df_33_no_local_on_shared_disconnects_protocol_error_0x82() {
    let kernel = spawn_kernel("df33-nl-shared", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("df33-nl-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);

    // QoS 1 | No Local (0x04) = 0x05 on a shared subscription.
    send(
        &mut sub,
        &subscribe_v5(1, &[("$share/df33nl/sensors/#", 0x05)], 0),
    )
    .await;
    let (dh, db) = recv(&mut sub).await;
    assert_eq!(dh, 0xE0, "No Local=1 on shared sub must send DISCONNECT");
    assert_eq!(
        db.first().copied(),
        Some(0x82),
        "reason code must be Protocol Error (0x82)"
    );
    assert_socket_closed(&mut sub).await;

    kernel.finish().await;
}

/// DF-33 #8: Reserved SUBSCRIBE option bits (6..7) return `DISCONNECT 0x81`
/// (Malformed Packet) and `Retain Handling = 3` returns `DISCONNECT 0x82`
/// (Protocol Error) (`[MQTT-3.8.3-5]`, §3.8.3.1).
#[tokio::test]
async fn df_33_subscribe_reserved_bits_0x81_and_rh3_0x82() {
    let kernel = spawn_kernel("df33-sub-opts", None).await;

    // Reserved bit 6 set (0x40) -> DISCONNECT 0x81.
    let mut c1 = dial(kernel.mqtt_port).await;
    send(&mut c1, &connect5("df33-opt-b6", true, 60, 0)).await;
    assert_eq!(recv(&mut c1).await.0, 0x20);
    send(&mut c1, &subscribe_v5(1, &[("df33/opt/b6", 0x40)], 0)).await;
    let (h, b) = recv(&mut c1).await;
    assert_eq!(h, 0xE0, "reserved bit 6 must send DISCONNECT");
    assert_eq!(b.first().copied(), Some(0x81), "Malformed Packet (0x81)");
    assert_socket_closed(&mut c1).await;

    // Reserved bit 7 set (0x80) -> DISCONNECT 0x81.
    let mut c2 = dial(kernel.mqtt_port).await;
    send(&mut c2, &connect5("df33-opt-b7", true, 60, 0)).await;
    assert_eq!(recv(&mut c2).await.0, 0x20);
    send(&mut c2, &subscribe_v5(1, &[("df33/opt/b7", 0x81)], 0)).await;
    let (h, b) = recv(&mut c2).await;
    assert_eq!(h, 0xE0, "reserved bit 7 must send DISCONNECT");
    assert_eq!(b.first().copied(), Some(0x81), "Malformed Packet (0x81)");
    assert_socket_closed(&mut c2).await;

    // Retain Handling = 3 (bits 4..5 == 0b11, i.e. 0x31) -> DISCONNECT 0x82.
    let mut c3 = dial(kernel.mqtt_port).await;
    send(&mut c3, &connect5("df33-opt-rh3", true, 60, 0)).await;
    assert_eq!(recv(&mut c3).await.0, 0x20);
    send(&mut c3, &subscribe_v5(1, &[("df33/opt/rh3", 0x31)], 0)).await;
    let (h, b) = recv(&mut c3).await;
    assert_eq!(h, 0xE0, "Retain Handling = 3 must send DISCONNECT");
    assert_eq!(b.first().copied(), Some(0x82), "Protocol Error (0x82)");
    assert_socket_closed(&mut c3).await;

    kernel.finish().await;
}
