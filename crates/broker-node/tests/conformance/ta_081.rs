//! Conformance tests for retained message delivery, QoS capping,
//! retain-handling filter combinations, and receive-maximum pacing
//! over real TCP sockets.

use super::support::*;
use std::time::Duration;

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

/// Proves that when a QoS 2 retained message matches a wildcard subscription
/// granted at QoS 0, the broker downgrades the delivered retained message to QoS 0.
/// When the broker fails to downgrade the retained QoS to match the subscription,
/// `assert_eq!(qos, 0, "retained delivery QoS downgraded to subscription QoS 0")` fails.
#[tokio::test]
async fn ta_081_wildcard_retained_qos_downgraded() {
    let kernel = spawn_kernel("ta-081-ret-down", None).await;
    let topic = "ta81/downgrade/item";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta81-down-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 1, 2, true, None, b"ta81-qos2-retained"),
    )
    .await;
    let (rhead, rbody) = recv(&mut pub_sock).await;
    assert_eq!(rhead, 0x50);
    let rpid = u16::from_be_bytes([rbody[0], rbody[1]]);
    send(&mut pub_sock, &ack(0x62, rpid)).await;
    let (chead, _) = recv(&mut pub_sock).await;
    assert_eq!(chead, 0x70);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta81-down-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta81/downgrade/#", 0)], 0),
    )
    .await;
    let (shead, sbody) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);
    assert_eq!(sbody.last().copied(), Some(0));

    let (phead, pbody) = recv(&mut sub_sock).await;
    assert_eq!(phead & 0xF0, 0x30);
    assert_ne!(phead & 0x01, 0, "retained flag must be set");
    let qos = (phead >> 1) & 0x03;
    assert_eq!(
        qos, 0,
        "retained delivery QoS downgraded to subscription QoS 0"
    );
    let p = parse_publish5(phead, &pbody);
    assert_eq!(p.topic, topic);
    assert_eq!(p.payload, b"ta81-qos2-retained");

    kernel.finish().await;
}

/// Proves that when a QoS 0 retained message matches a wildcard subscription
/// granted at QoS 2, the broker does not upgrade the delivered retained message above QoS 0.
/// When the broker upgrades the retained QoS to the subscription QoS,
/// `assert_eq!(qos, 0, "retained delivery QoS must not upgrade above stored QoS 0")` fails.
#[tokio::test]
async fn ta_081_wildcard_retained_qos_not_upgraded() {
    let kernel = spawn_kernel("ta-081-ret-noup", None).await;
    let topic = "ta81/noupgrade/item";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta81-noup-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, true, None, b"ta81-qos0-retained"),
    )
    .await;
    send(&mut pub_sock, &[0xC0, 0x00]).await;
    let (ping_resp, _) = recv(&mut pub_sock).await;
    assert_eq!(ping_resp, 0xD0);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta81-noup-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta81/noupgrade/#", 2)], 0),
    )
    .await;
    let (shead, sbody) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);
    assert_eq!(sbody.last().copied(), Some(2));

    let (phead, pbody) = recv(&mut sub_sock).await;
    assert_eq!(phead & 0xF0, 0x30);
    assert_ne!(phead & 0x01, 0, "retained flag must be set");
    let qos = (phead >> 1) & 0x03;
    assert_eq!(
        qos, 0,
        "retained delivery QoS must not upgrade above stored QoS 0"
    );
    let p = parse_publish5(phead, &pbody);
    assert_eq!(p.topic, topic);
    assert_eq!(p.payload, b"ta81-qos0-retained");

    kernel.finish().await;
}

/// Proves that offline QoS 1 replay on reconnect respects the client's MQTT 5
/// Receive Maximum and delivers remaining queued messages as PUBACKs arrive.
/// When the broker ignores Receive Maximum during offline replay,
/// `assert!(quiet.is_err(), "third queued message waits for PUBACK credit")` fails.
#[tokio::test]
async fn ta_081_offline_replay_respects_receive_maximum() {
    let kernel = spawn_kernel("ta-081-off-rm", None).await;
    let client_id = "ta81-off-rm-sub";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 1, 0x2C]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[("ta81/batch/+", 1)], 0)).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta81-off-rm-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    for (idx, payload) in [(1u16, b"m1".as_slice()), (2, b"m2"), (3, b"m3")] {
        let topic = format!("ta81/batch/{idx}");
        send(
            &mut pub_sock,
            &publish5(&topic, idx, 1, false, None, payload),
        )
        .await;
        let (ahead, _) = recv(&mut pub_sock).await;
        assert_eq!(ahead, 0x40);
    }

    // Reconnect with Receive Maximum = 2 and Session Expiry Interval = 300.
    let mut resume = dial(kernel.mqtt_port).await;
    send(
        &mut resume,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 1, 0x2C, 33, 0, 2]),
    )
    .await;
    let (rhead, rbody) = recv(&mut resume).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&rbody);
    assert_eq!(rc, 0);
    assert!(present);

    let (h1, b1) = recv(&mut resume).await;
    assert_eq!(h1 & 0xF0, 0x30);
    let m1 = parse_publish5(h1, &b1);
    assert_eq!(m1.payload, b"m1");

    let (h2, b2) = recv(&mut resume).await;
    assert_eq!(h2 & 0xF0, 0x30);
    let m2 = parse_publish5(h2, &b2);
    assert_eq!(m2.payload, b"m2");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut resume)).await;
    assert!(
        quiet.is_err(),
        "third queued message waits for PUBACK credit"
    );

    send(&mut resume, &ack(0x40, m1.packet_id)).await;
    let (h3, b3) = recv(&mut resume).await;
    assert_eq!(h3 & 0xF0, 0x30);
    let m3 = parse_publish5(h3, &b3);
    assert_eq!(m3.payload, b"m3");

    send(&mut resume, &ack(0x40, m2.packet_id)).await;
    send(&mut resume, &ack(0x40, m3.packet_id)).await;

    kernel.finish().await;
}

/// Proves that when retained QoS 1 messages exceed the client's Receive Maximum,
/// the broker defers excess retained messages and resumes sending them on PUBACK.
/// When the broker fails to defer or resume retained messages past Receive Maximum,
/// `assert!(quiet.is_err(), "second retained message waits for PUBACK credit")` fails.
#[tokio::test]
async fn ta_081_retained_qos1_defers_when_receive_maximum_full() {
    let kernel = spawn_kernel("ta-081-ret-rm", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta81-ret-rm-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    for (idx, payload) in [(1u16, b"r1".as_slice()), (2, b"r2")] {
        let topic = format!("ta81/retdef/{idx}");
        send(
            &mut pub_sock,
            &publish5(&topic, idx, 1, true, None, payload),
        )
        .await;
        let (ahead, _) = recv(&mut pub_sock).await;
        assert_eq!(ahead, 0x40);
    }

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5_recvmax("ta81-ret-rm-sub", 60, 1)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[("ta81/retdef/+", 1)], 0)).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    let (h1, b1) = recv(&mut sub_sock).await;
    assert_eq!(h1 & 0xF0, 0x30);
    assert_ne!(h1 & 0x01, 0);
    assert_eq!((h1 >> 1) & 0x03, 1);
    let r1 = parse_publish5(h1, &b1);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "second retained message waits for PUBACK credit"
    );

    send(&mut sub_sock, &ack(0x40, r1.packet_id)).await;

    let (h2, b2) = recv(&mut sub_sock).await;
    assert_eq!(h2 & 0xF0, 0x30);
    assert_ne!(h2 & 0x01, 0);
    assert_eq!((h2 >> 1) & 0x03, 1);
    let r2 = parse_publish5(h2, &b2);
    send(&mut sub_sock, &ack(0x40, r2.packet_id)).await;

    let mut payloads = [r1.payload, r2.payload];
    payloads.sort();
    assert_eq!(payloads[0], b"r1");
    assert_eq!(payloads[1], b"r2");

    kernel.finish().await;
}

/// Proves that in a multi-filter SUBSCRIBE packet combining retain-handling 0
/// and retain-handling 2, only the non-suppressed filter receives its retained message.
/// When the broker fails to filter per-subscription retain-handling options,
/// `assert!(quiet.is_err(), "rh=2 filter must not deliver retained message")` fails.
#[tokio::test]
async fn ta_081_subscribe_mixed_retain_handling_filters() {
    let kernel = spawn_kernel("ta-081-mix-rh", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta81-mix-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta81/mix/keep", 1, 1, true, None, b"kept-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);
    send(
        &mut pub_sock,
        &publish5("ta81/mix/skip", 2, 1, true, None, b"skipped-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta81-mix-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // First filter: QoS 1, RH=0 (0x01). Second filter: QoS 1, RH=2 (0x21).
    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta81/mix/keep", 0x01), ("ta81/mix/skip", 0x21)], 0),
    )
    .await;
    let (shead, sbody) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);
    assert_eq!(&sbody[sbody.len() - 2..], &[1, 1]);

    let (phead, pbody) = recv(&mut sub_sock).await;
    assert_eq!(phead & 0xF0, 0x30);
    assert_ne!(phead & 0x01, 0);
    let p = parse_publish5(phead, &pbody);
    assert_eq!(p.topic, "ta81/mix/keep");
    assert_eq!(p.payload, b"kept-msg");
    send(&mut sub_sock, &ack(0x40, p.packet_id)).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "rh=2 filter must not deliver retained message"
    );

    kernel.finish().await;
}

/// Proves that subscribing to `#` when no retained messages exist succeeds with
/// SUBACK and delivers no PUBLISH packets.
/// When the broker emits a spurious packet on an empty retained store,
/// `assert!(quiet.is_err(), "no retained message should be delivered")` fails.
#[tokio::test]
async fn ta_081_wildcard_subscribe_no_retained_messages() {
    let kernel = spawn_kernel("ta-081-no-ret", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta81-noret-sub", true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[("#", 1)], 0)).await;
    let (shead, sbody) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);
    assert_eq!(sbody.last().copied(), Some(1));

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(quiet.is_err(), "no retained message should be delivered");

    kernel.finish().await;
}

/// Proves that subscribing to multiple exact topic filters with distinct QoS
/// levels in one SUBSCRIBE delivers each matching retained message capped at its filter's QoS.
/// When the broker fails to deliver each retained message with its filter-capped QoS,
/// `assert_eq!(got, expected)` fails.
#[tokio::test]
async fn ta_081_multi_exact_subscribe_retained_distinct_qos() {
    let kernel = spawn_kernel("ta-081-exact-multi", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta81-exact-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta81/exact/q2", 1, 2, true, None, b"exact-q2"),
    )
    .await;
    let (rhead, rbody) = recv(&mut pub_sock).await;
    assert_eq!(rhead, 0x50);
    let rpid = u16::from_be_bytes([rbody[0], rbody[1]]);
    send(&mut pub_sock, &ack(0x62, rpid)).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x70);

    send(
        &mut pub_sock,
        &publish5("ta81/exact/q0", 0, 0, true, None, b"exact-q0"),
    )
    .await;
    send(&mut pub_sock, &[0xC0, 0x00]).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0xD0);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta81-exact-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta81/exact/q2", 2), ("ta81/exact/q0", 0)], 0),
    )
    .await;
    let (shead, sbody) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);
    assert_eq!(&sbody[sbody.len() - 2..], &[2, 0]);

    let mut got: Vec<(String, u8, Vec<u8>)> = Vec::new();
    let mut pending_q2: Option<u16> = None;
    while got.len() < 2 || pending_q2.is_some() {
        let (phead, pbody) = recv(&mut sub_sock).await;
        match phead & 0xF0 {
            0x30 => {
                assert_ne!(phead & 0x01, 0, "retained flag must be set");
                let qos = (phead >> 1) & 0x03;
                let p = parse_publish5(phead, &pbody);
                if qos == 2 {
                    send(&mut sub_sock, &ack(0x50, p.packet_id)).await;
                    pending_q2 = Some(p.packet_id);
                }
                got.push((p.topic, qos, p.payload));
            }
            0x60 => {
                let expected_pid = pending_q2.take().expect("PUBREL without pending QoS 2");
                let rel_pid = u16::from_be_bytes([pbody[0], pbody[1]]);
                assert_eq!(rel_pid, expected_pid);
                send(&mut sub_sock, &ack(0x70, rel_pid)).await;
            }
            other => panic!("unexpected packet type 0x{other:02x}"),
        }
    }
    got.sort_by(|a, b| a.0.cmp(&b.0));
    let expected = vec![
        ("ta81/exact/q0".to_string(), 0u8, b"exact-q0".to_vec()),
        ("ta81/exact/q2".to_string(), 2u8, b"exact-q2".to_vec()),
    ];
    assert_eq!(got, expected);

    kernel.finish().await;
}
