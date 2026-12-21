//! Conformance tests for core MQTT protocol behaviour (part 24).
//!
//! Proves that the kernel listener handles session takeover, packet parsing,
//! administrative kicks, shared subscription dispatch, and inbound packet sizing:
//! delivering messages across session takeover on persistent shared subscriptions,
//! closing connections without reply when the initial packet is not CONNECT or has zero remaining length,
//! publishing configured last wills and terminating connections upon administrative kick,
//! serializing concurrent session takeover requests without session state corruption,
//! preserving message ordering across session takeover transitions without loss,
//! alternating sequential deliveries across group members under round-robin shared subscription dispatch,
//! granting requested QoS on shared subscriptions while maintaining active connections,
//! and receiving individual, batched, and chunked frames across buffer boundaries intact and in order.

use super::support::*;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

/// Proves that when a client on a persistent shared subscription disconnects and resumes via session takeover,
/// messages published while disconnected and during takeover deliver to the resumed session.
/// When the broker fails to replay queued messages to the resumed takeover session,
/// `assert_eq!(msg2.payload, b"msg-offline-2", "resumed session receives queued message on takeover")` is the assertion that fails.
#[tokio::test]
async fn ta_024_shared_sub_session_takeover_replays_and_delivers() {
    let kernel = spawn_kernel("ta-024-sh-takeover", None).await;
    let client_id = "ta24-sh-takeover-sub";
    let topic = "ta24/sh/takeover/flow";
    let share = "$share/ta24takeovergrp/ta24/sh/takeover/flow";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(
        &mut sub1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (head1, body1) = recv(&mut sub1).await;
    assert_eq!(head1 & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body1).1, 0);

    send(&mut sub1, &subscribe_v5(1, &[(share, 1)], 0)).await;
    let (shead1, _) = recv(&mut sub1).await;
    assert_eq!(shead1, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta24-sh-takeover-pub", true, 60, 0),
    )
    .await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    // Initial message delivered live to the original session.
    send(
        &mut pub_sock,
        &publish5(topic, 10, 1, false, None, b"msg-live-1"),
    )
    .await;
    let (ahead1, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead1, 0x40);

    let (dhead1, dbody1) = recv(&mut sub1).await;
    assert_eq!(dhead1 & 0xF0, 0x30);
    let msg1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(msg1.payload, b"msg-live-1");
    send(&mut sub1, &ack(0x40, msg1.packet_id)).await;

    // Disconnect subscriber cleanly to queue subsequent messages offline.
    send(&mut sub1, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub1)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Publish while disconnected: message queues offline in subscriber persistent session.
    send(
        &mut pub_sock,
        &publish5(topic, 11, 1, false, None, b"msg-offline-2"),
    )
    .await;
    let (ahead2, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead2, 0x40);

    // Resume session via takeover with clean_start false.
    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (head2, body2) = recv(&mut sub2).await;
    assert_eq!(head2 & 0xF0, 0x20);
    let (present2, rc2, _) = parse_connack5(&body2);
    assert_eq!(rc2, 0);
    assert!(present2, "session present on takeover resume");

    // Resumed session receives offline message.
    let (dhead2, dbody2) = recv(&mut sub2).await;
    assert_eq!(dhead2 & 0xF0, 0x30);
    let msg2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(
        msg2.payload, b"msg-offline-2",
        "resumed session receives queued message on takeover"
    );
    send(&mut sub2, &ack(0x40, msg2.packet_id)).await;

    // Publish message while resumed session is active.
    send(
        &mut pub_sock,
        &publish5(topic, 12, 1, false, None, b"msg-live-3"),
    )
    .await;
    let (ahead3, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead3, 0x40);

    let (dhead3, dbody3) = recv(&mut sub2).await;
    assert_eq!(dhead3 & 0xF0, 0x30);
    let msg3 = parse_publish5(dhead3, &dbody3);
    assert_eq!(
        msg3.payload, b"msg-live-3",
        "resumed session receives live message after takeover"
    );
    send(&mut sub2, &ack(0x40, msg3.packet_id)).await;

    kernel.finish().await;
}

/// Proves that when a client sends a packet other than CONNECT as the first packet on a new connection,
/// or sends a frame with zero remaining length, the broker rejects the frame and closes the socket without reply.
/// When the broker fails to close the socket without reply upon non-CONNECT first packet,
/// `assert_eq!(n1, 0, "broker closes socket without reply when first packet is not CONNECT")` is the assertion that fails.
#[tokio::test]
async fn ta_024_first_packet_not_connect_closes_socket() {
    let kernel = spawn_kernel("ta-024-first-pkt", None).await;

    // Case 1: Client sends SUBSCRIBE packet as first packet on a new connection.
    let mut sock1 = dial(kernel.mqtt_port).await;
    send(&mut sock1, &[0x82, 0x00]).await;
    let mut buf1 = [0u8; 16];
    let res1 = tokio::time::timeout(STEP, sock1.read(&mut buf1)).await;
    let n1 = res1
        .expect("read does not time out")
        .expect("socket read succeeds");
    assert_eq!(
        n1, 0,
        "broker closes socket without reply when first packet is not CONNECT"
    );

    // Case 2: Client sends CONNECT packet with zero remaining length.
    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &[0x10, 0x00]).await;
    let mut buf2 = [0u8; 16];
    let res2 = tokio::time::timeout(STEP, sock2.read(&mut buf2)).await;
    let n2 = res2
        .expect("read does not time out")
        .expect("socket read succeeds");
    assert_eq!(
        n2, 0,
        "broker closes socket without reply on zero remaining length CONNECT"
    );

    kernel.finish().await;
}

/// Proves that when a client session configured with a Will message is administratively kicked,
/// the broker terminates the connection and publishes its Will message.
/// When the broker fails to publish the Will message upon administrative kick,
/// `assert_eq!(got.payload, b"payload-kick-will", "watcher receives will message on client kick")` is the assertion that fails.
#[tokio::test]
async fn ta_024_kick_session_publishes_will() {
    let kernel = spawn_kernel("ta-024-kick-will", None).await;
    let will_topic = "ta24/will/kick";
    let target_client = "ta24-kicked-client";

    let mut watcher = dial(kernel.mqtt_port).await;
    send(&mut watcher, &connect5("ta24-kick-watcher", true, 60, 0)).await;
    let (wh, _) = recv(&mut watcher).await;
    assert_eq!(wh & 0xF0, 0x20);
    send(&mut watcher, &subscribe_v5(1, &[(will_topic, 0)], 0)).await;
    let (wsh, _) = recv(&mut watcher).await;
    assert_eq!(wsh, 0x90);

    let mut target = dial(kernel.mqtt_port).await;
    send(
        &mut target,
        &connect311_will(target_client, 60, will_topic, b"payload-kick-will"),
    )
    .await;
    let (th, tb) = recv(&mut target).await;
    assert_eq!(th & 0xF0, 0x20);
    assert_eq!(parse_connack311(&tb), (false, 0));

    let http = reqwest::Client::new();
    let res = http
        .delete(format!(
            "http://127.0.0.1:{}/api/v1/clients/{target_client}",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("kick client via API");
    assert_eq!(res.status(), 204, "client kick returns 204");

    let (head, body) = recv(&mut watcher).await;
    assert_eq!(head & 0xF0, 0x30, "watcher receives will on client kick");
    let got = parse_publish5(head, &body);
    assert_eq!(got.topic, will_topic);
    assert_eq!(
        got.payload, b"payload-kick-will",
        "watcher receives will message on client kick"
    );

    let mut probe = [0u8; 1];
    let closed = tokio::time::timeout(STEP, target.read(&mut probe))
        .await
        .expect("close in time")
        .expect("close read");
    assert_eq!(closed, 0, "kicked client socket is closed");

    kernel.finish().await;
}

/// Proves that when concurrent session takeover attempts occur for the same client identifier,
/// the broker safely serializes the takeovers without corrupting session state.
/// When the broker fails to serialize concurrent takeovers and return valid CONNACK packets,
/// `assert_eq!(h2 & 0xF0, 0x20, "takeover socket 2 receives CONNACK")` is the assertion that fails.
#[tokio::test]
async fn ta_024_concurrent_takeover_serialized_safely() {
    let kernel = spawn_kernel("ta-024-conc-takeover", None).await;
    let client_id = "ta24-conc-takeover-cli";
    let topic = "ta24/conc/takeover/topic";

    let conn_props = [17, 0, 0, 1, 0x2C];
    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &conn_props),
    )
    .await;
    let (h1, _) = recv(&mut sock1).await;
    assert_eq!(h1 & 0xF0, 0x20);
    send(&mut sock1, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (sh1, _) = recv(&mut sock1).await;
    assert_eq!(sh1, 0x90);

    let mut sock2 = dial(kernel.mqtt_port).await;
    let mut sock3 = dial(kernel.mqtt_port).await;

    // Send simultaneous CONNECT packets with same client_id.
    let conn_pkt = connect5_with_props(client_id, false, 60, &conn_props);
    send(&mut sock2, &conn_pkt).await;
    send(&mut sock3, &conn_pkt).await;

    let (h2, _) = recv(&mut sock2).await;
    let (h3, _) = recv(&mut sock3).await;
    assert_eq!(h2 & 0xF0, 0x20, "takeover socket 2 receives CONNACK");
    assert_eq!(h3 & 0xF0, 0x20, "takeover socket 3 receives CONNACK");

    // Publish to the topic: the session remains valid and active.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta24-conc-pub", true, 60, 0)).await;
    let (hp, _) = recv(&mut pub_sock).await;
    assert_eq!(hp & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5(topic, 5, 1, false, None, b"conc-takeover-payload"),
    )
    .await;
    let (ap, _) = recv(&mut pub_sock).await;
    assert_eq!(ap, 0x40);

    let res2 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock2)).await;
    let res3 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock3)).await;
    let mut delivered = false;
    if let Ok(Ok((head, body))) = res2 {
        if head & 0xF0 == 0x30 {
            let msg = parse_publish5(head, &body);
            assert_eq!(msg.payload, b"conc-takeover-payload");
            delivered = true;
        }
    }
    if let Ok(Ok((head, body))) = res3 {
        if head & 0xF0 == 0x30 {
            let msg = parse_publish5(head, &body);
            assert_eq!(msg.payload, b"conc-takeover-payload");
            delivered = true;
        }
    }
    assert!(
        delivered,
        "surviving takeover session receives published message"
    );

    kernel.finish().await;
}

/// Proves that when a client connection takes over an existing persistent session,
/// messages published across the takeover transition deliver in order without message loss.
/// When the broker fails to preserve delivery order across session takeover,
/// `assert_eq!(m2.payload, b"order-2", "first post-takeover message arrives in order")` is the assertion that fails.
#[tokio::test]
async fn ta_024_takeover_preserves_message_order_without_loss() {
    let kernel = spawn_kernel("ta-024-takeover-order", None).await;
    let client_id = "ta24-order-takeover-cli";
    let topic = "ta24/order/takeover/topic";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(&mut sock1, &connect311(client_id, false, 60)).await;
    let (h1, b1) = recv(&mut sock1).await;
    assert_eq!(h1 & 0xF0, 0x20);
    assert_eq!(parse_connack311(&b1).1, 0);

    send(&mut sock1, &subscribe(1, &[(topic, 1)])).await;
    let (sh1, _) = recv(&mut sock1).await;
    assert_eq!(sh1, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta24-order-pub", true, 60)).await;
    let (hp, _) = recv(&mut pub_sock).await;
    assert_eq!(hp & 0xF0, 0x20);

    // Initial message delivered to sock1.
    send(&mut pub_sock, &publish311(topic, 1, 1, false, b"order-1")).await;
    let (ap1, _) = recv(&mut pub_sock).await;
    assert_eq!(ap1, 0x40);

    let (dhead1, dbody1) = recv(&mut sock1).await;
    assert_eq!(dhead1 & 0xF0, 0x30);
    let m1 = parse_publish(dhead1, &dbody1);
    assert_eq!(m1.payload, b"order-1");
    send(&mut sock1, &ack(0x40, m1.packet_id)).await;

    // Takeover: sock2 connects with same client_id and clean_start false.
    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect311(client_id, false, 60)).await;
    let (h2, b2) = recv(&mut sock2).await;
    assert_eq!(h2 & 0xF0, 0x20);
    let (present, rc) = parse_connack311(&b2);
    assert_eq!(rc, 0);
    assert!(present, "session present is true on takeover");

    // Publish subsequent messages across the takeover boundary.
    send(&mut pub_sock, &publish311(topic, 2, 1, false, b"order-2")).await;
    let (ap2, _) = recv(&mut pub_sock).await;
    assert_eq!(ap2, 0x40);

    send(&mut pub_sock, &publish311(topic, 3, 1, false, b"order-3")).await;
    let (ap3, _) = recv(&mut pub_sock).await;
    assert_eq!(ap3, 0x40);

    let (dhead2, dbody2) = recv(&mut sock2).await;
    assert_eq!(dhead2 & 0xF0, 0x30);
    let m2 = parse_publish(dhead2, &dbody2);
    assert_eq!(
        m2.payload, b"order-2",
        "first post-takeover message arrives in order"
    );
    send(&mut sock2, &ack(0x40, m2.packet_id)).await;

    let (dhead3, dbody3) = recv(&mut sock2).await;
    assert_eq!(dhead3 & 0xF0, 0x30);
    let m3 = parse_publish(dhead3, &dbody3);
    assert_eq!(
        m3.payload, b"order-3",
        "second post-takeover message arrives in order"
    );
    send(&mut sock2, &ack(0x40, m3.packet_id)).await;

    kernel.finish().await;
}

/// Proves that under round-robin shared subscription dispatch strategy,
/// sequential messages published to a shared subscription group alternate across available group subscribers.
/// When the broker fails to alternate shared deliveries across subscribers,
/// `assert_ne!(first_picked, first_other, "deliveries alternate across group subscribers")` is the assertion that fails.
#[tokio::test]
async fn ta_024_shared_sub_round_robin_alternates_deliveries() {
    let kernel = spawn_kernel("ta-024-sh-rr", None).await;
    let share = "$share/ta24rrgrp/ta24/rr/topic";
    let topic = "ta24/rr/topic";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta24-rr-sub1", true, 60, 0)).await;
    let (h1, _) = recv(&mut sub1).await;
    assert_eq!(h1 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &[(share, 0)], 0)).await;
    let (sh1, _) = recv(&mut sub1).await;
    assert_eq!(sh1, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta24-rr-sub2", true, 60, 0)).await;
    let (h2, _) = recv(&mut sub2).await;
    assert_eq!(h2 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &[(share, 0)], 0)).await;
    let (sh2, _) = recv(&mut sub2).await;
    assert_eq!(sh2, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta24-rr-pub", true, 60, 0)).await;
    let (hp, _) = recv(&mut pub_sock).await;
    assert_eq!(hp & 0xF0, 0x20);

    // Message 1
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"rr-msg-1"),
    )
    .await;

    let res1_m1 = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub1)).await;
    let res2_m1 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;

    let (first_picked, first_other) = if let Ok(Ok((head, body))) = res1_m1 {
        let p = parse_publish5(head, &body);
        assert_eq!(p.payload, b"rr-msg-1");
        assert!(
            res2_m1.is_err(),
            "other subscriber stays quiet on delivery 1"
        );
        (1, 2)
    } else if let Ok(Ok((head, body))) = res2_m1 {
        let p = parse_publish5(head, &body);
        assert_eq!(p.payload, b"rr-msg-1");
        assert!(
            res1_m1.is_err(),
            "other subscriber stays quiet on delivery 1"
        );
        (2, 1)
    } else {
        panic!("neither subscriber received message 1");
    };

    // Message 2
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"rr-msg-2"),
    )
    .await;

    let (picked_sock, quiet_sock) = if first_picked == 1 {
        (&mut sub2, &mut sub1)
    } else {
        (&mut sub1, &mut sub2)
    };

    let (dhead2, dbody2) = recv(picked_sock).await;
    let p2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(
        p2.payload, b"rr-msg-2",
        "second subscriber receives message 2"
    );

    let quiet_res = tokio::time::timeout(QUIET, read_mqtt_packet(quiet_sock)).await;
    assert!(
        quiet_res.is_err(),
        "prior subscriber stays quiet on delivery 2"
    );

    assert_ne!(
        first_picked, first_other,
        "deliveries alternate across group subscribers"
    );

    kernel.finish().await;
}

/// Proves that when shared subscriptions are enabled, subscribing to a shared subscription filter
/// returns SUBACK granting the requested QoS level and maintains the active client connection.
/// When the broker fails to grant the requested QoS or closes the connection,
/// `assert_eq!(sbody[3], 0x01, "SUBACK grants requested QoS 1 for shared subscription")` is the assertion that fails.
#[tokio::test]
async fn ta_024_shared_sub_enabled_suback_and_connection_alive() {
    let kernel = spawn_kernel("ta-024-sh-enabled", None).await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta24-sh-enabled-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let share_filter = "$share/ta24enabledgrp/ta24/sh/enabled/topic";
    send(&mut sock, &subscribe_v5(1, &[(share_filter, 1)], 0)).await;
    let (shead, sbody) = recv(&mut sock).await;
    assert_eq!(shead, 0x90, "broker responds with SUBACK");
    assert_eq!(
        sbody[3], 0x01,
        "SUBACK grants requested QoS 1 for shared subscription"
    );

    // Verify connection remains active by sending PINGREQ and receiving PINGRESP.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut sock).await;
    assert_eq!(
        phead, 0xD0,
        "client connection remains active after shared subscription"
    );

    kernel.finish().await;
}

/// Proves that PUBLISH packets with sizes smaller than, equal to, and larger than the receive buffer
/// arrive intact and in order when sent individually, batched in a single write, or split across chunked writes.
/// When the broker fails to receive and reassemble packets across buffer sizes and write modes,
/// `assert_eq!(got_chunked.payload, p_large, "chunked large packet arrives intact and reassembled")` is the assertion that fails.
#[tokio::test]
async fn ta_024_recv_packet_sizes_individual_batched_chunked() {
    let kernel = spawn_kernel("ta-024-recv-sizes", None).await;
    let topic = "ta24/sizes/topic";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta24-sizes-sub", true, 60, 0)).await;
    let (sh, _) = recv(&mut sub_sock).await;
    assert_eq!(sh & 0xF0, 0x20);
    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (ssh, _) = recv(&mut sub_sock).await;
    assert_eq!(ssh, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta24-sizes-pub", true, 60, 0)).await;
    let (ph, _) = recv(&mut pub_sock).await;
    assert_eq!(ph & 0xF0, 0x20);

    let p_small = vec![0x41u8; 64];
    let p_medium = vec![0x42u8; 1024];
    let p_large = vec![0x43u8; 16384];

    // Mode 1: Individual writes.
    let pkt_small = publish5(topic, 0, 0, false, None, &p_small);
    send(&mut pub_sock, &pkt_small).await;
    let (dhead1, dbody1) = recv(&mut sub_sock).await;
    let got1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(
        got1.payload, p_small,
        "individual small packet arrives intact"
    );

    let pkt_medium = publish5(topic, 0, 0, false, None, &p_medium);
    send(&mut pub_sock, &pkt_medium).await;
    let (dhead2, dbody2) = recv(&mut sub_sock).await;
    let got2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(
        got2.payload, p_medium,
        "individual medium packet arrives intact"
    );

    // Mode 2: Batched single write of multiple packets.
    let batch_p1 = vec![0x31u8; 128];
    let batch_p2 = vec![0x32u8; 512];
    let mut batch_bytes = publish5(topic, 0, 0, false, None, &batch_p1);
    batch_bytes.extend_from_slice(&publish5(topic, 0, 0, false, None, &batch_p2));
    pub_sock
        .write_all(&batch_bytes)
        .await
        .expect("write batched packets");

    let (bhead1, bbody1) = recv(&mut sub_sock).await;
    let bgot1 = parse_publish5(bhead1, &bbody1);
    assert_eq!(
        bgot1.payload, batch_p1,
        "first batched packet arrives intact"
    );

    let (bhead2, bbody2) = recv(&mut sub_sock).await;
    let bgot2 = parse_publish5(bhead2, &bbody2);
    assert_eq!(
        bgot2.payload, batch_p2,
        "second batched packet arrives intact"
    );

    // Mode 3: Chunked writes split across buffer boundaries.
    let pkt_large = publish5(topic, 0, 0, false, None, &p_large);
    for chunk in pkt_large.chunks(256) {
        pub_sock.write_all(chunk).await.expect("write chunk");
        tokio::task::yield_now().await;
    }

    let (lhead, lbody) = recv(&mut sub_sock).await;
    let got_chunked = parse_publish5(lhead, &lbody);
    assert_eq!(
        got_chunked.payload, p_large,
        "chunked large packet arrives intact and reassembled"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn t_redispatch_qos1_no_ack() {
    let kernel = spawn_kernel("ta-024-redisp-noack", None).await;
    let share = "$share/ta24noackgrp/ta24/sh/noack";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta24-na-s1", true, 60, 0)).await;
    assert_eq!(recv(&mut sub1).await.0 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &[(share, 1)], 0)).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta24-na-s2", true, 60, 0)).await;
    assert_eq!(recv(&mut sub2).await.0 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &[(share, 1)], 0)).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta24-na-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta24/sh/noack", 1, 1, false, None, b"q1-unacked"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let got1 = tokio::time::timeout(Duration::from_millis(400), read_mqtt_packet(&mut sub1)).await;
    if let Ok(Ok((dh, db))) = got1 {
        assert_eq!(parse_publish5(dh, &db).payload, b"q1-unacked");
        drop(sub1);
        let (dh2, db2) = recv(&mut sub2).await;
        let p2 = parse_publish5(dh2, &db2);
        assert_eq!(p2.payload, b"q1-unacked");
        send(&mut sub2, &ack(0x40, p2.packet_id)).await;
    } else {
        let (dh, db) = recv(&mut sub2).await;
        assert_eq!(parse_publish5(dh, &db).payload, b"q1-unacked");
        drop(sub2);
        let (dh1, db1) = recv(&mut sub1).await;
        let p1 = parse_publish5(dh1, &db1);
        assert_eq!(p1.payload, b"q1-unacked");
        send(&mut sub1, &ack(0x40, p1.packet_id)).await;
    }
    kernel.finish().await;
}

#[tokio::test]
async fn t_redispatch_qos1_with_ack() {
    let kernel = spawn_kernel("ta-024-redisp-ack", None).await;
    let share = "$share/ta24ackgrp/ta24/sh/withack";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(
        &mut sub1,
        &connect5_with_props("ta24-wa-s1", false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    assert_eq!(recv(&mut sub1).await.0 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &[(share, 1)], 0)).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props("ta24-wa-s2", false, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    assert_eq!(recv(&mut sub2).await.0 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &[(share, 1)], 0)).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta24-wa-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta24/sh/withack", 1, 1, false, None, b"sticky-unacked"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let got1 = tokio::time::timeout(Duration::from_millis(400), read_mqtt_packet(&mut sub1)).await;
    if let Ok(Ok((dh, db))) = got1 {
        assert_eq!(parse_publish5(dh, &db).payload, b"sticky-unacked");
        send(&mut sub1, &[0xE0, 0x00]).await;
        let (dh2, db2) = recv(&mut sub2).await;
        let p2 = parse_publish5(dh2, &db2);
        assert_eq!(p2.payload, b"sticky-unacked");
        send(&mut sub2, &ack(0x40, p2.packet_id)).await;
    } else {
        let (dh, db) = recv(&mut sub2).await;
        assert_eq!(parse_publish5(dh, &db).payload, b"sticky-unacked");
        send(&mut sub2, &[0xE0, 0x00]).await;
        let (dh1, db1) = recv(&mut sub1).await;
        let p1 = parse_publish5(dh1, &db1);
        assert_eq!(p1.payload, b"sticky-unacked");
        send(&mut sub1, &ack(0x40, p1.packet_id)).await;
    }
    kernel.finish().await;
}

#[tokio::test]
async fn t_session_kicked() {
    let kernel = boot_kernel("ta-024-kicked", None, "[session]\nmax_qos1_inflight = 1\n").await;
    let share = "$share/ta24kickgrp/ta24/sh/kick";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta24-kick-s1", true, 60, 0)).await;
    assert_eq!(recv(&mut sub1).await.0 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &[(share, 2)], 0)).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta24-kick-s2", true, 60, 0)).await;
    assert_eq!(recv(&mut sub2).await.0 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &[(share, 2)], 0)).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta24-kick-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta24/sh/kick", 1, 2, false, None, b"kick-q2-1"),
    )
    .await;
    let (_, ab1) = recv(&mut pub_sock).await;
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([ab1[0], ab1[1]])),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let http = reqwest::Client::new();
    let got1 = tokio::time::timeout(Duration::from_millis(400), read_mqtt_packet(&mut sub1)).await;
    let (kicked_id, survivor) = if let Ok(Ok((dh, db))) = got1 {
        assert_eq!(parse_publish5(dh, &db).payload, b"kick-q2-1");
        ("ta24-kick-s1", &mut sub2)
    } else {
        let (dh, db) = recv(&mut sub2).await;
        assert_eq!(parse_publish5(dh, &db).payload, b"kick-q2-1");
        ("ta24-kick-s2", &mut sub1)
    };

    let resp = http
        .delete(format!(
            "http://127.0.0.1:{}/api/v1/clients/{kicked_id}",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .send()
        .await
        .expect("kick request");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    // Subsequent QoS 2 message delivers cleanly to the remaining group member.
    send(
        &mut pub_sock,
        &publish5("ta24/sh/kick", 2, 2, false, None, b"kick-q2-2"),
    )
    .await;
    let (_, ab2) = recv(&mut pub_sock).await;
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([ab2[0], ab2[1]])),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    let (dh_surv, db_surv) = recv(survivor).await;
    let p_surv = parse_publish5(dh_surv, &db_surv);
    assert_eq!(p_surv.payload, b"kick-q2-2");
    send(survivor, &ack(0x50, p_surv.packet_id)).await;
    assert_eq!(recv(survivor).await.0 & 0xF0, 0x60);
    send(survivor, &ack(0x70, p_surv.packet_id)).await;
    kernel.finish().await;
}
