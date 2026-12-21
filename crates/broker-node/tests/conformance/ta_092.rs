//! Conformance tests for subscription identifiers, shared subscriptions,
//! and client disconnect session state.

use super::support::*;
use reqwest::StatusCode;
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
            "client did not detach before deadline"
        );
        // Poll every 50 ms until the API drops the detached client.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Builds an MQTT 5 CONNECT with Session Expiry Interval.
fn connect5_expiry(client_id: &str, clean: bool, keepalive: u16, expiry: u32) -> Vec<u8> {
    let mut props = Vec::with_capacity(5);
    props.push(17);
    props.extend_from_slice(&expiry.to_be_bytes());
    connect5_with_props(client_id, clean, keepalive, &props)
}

/// Builds an MQTT 5 CONNECT with Session Expiry Interval and a QoS 1 Will.
fn connect5_will_expiry(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    expiry: u32,
    will_topic: &str,
    will_payload: &[u8],
) -> Vec<u8> {
    let mut props = Vec::with_capacity(5);
    props.push(17);
    props.extend_from_slice(&expiry.to_be_bytes());

    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    // Will Flag (0x04) + Will QoS 1 (0x08) + optional Clean Start (0x02).
    rest.push(0x0C | if clean { 0x02 } else { 0x00 });
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(&mqtt_str(client_id));
    // Will properties (empty).
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Multiple subscription identifiers persist across disconnect and reconnect.
#[tokio::test]
async fn ta_092_subscription_identifiers_preserved_across_subscriptions() {
    let kernel = spawn_kernel("ta-092-subid", None).await;
    let client_id = "ta92-subid-cli";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_expiry(client_id, false, 60, 300)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    for (pid, filter, sub_id) in [
        (1u16, "ta92/subid/a", 1u32),
        (2u16, "ta92/subid/b/#", 2u32),
        (3u16, "ta92/subid/c/+", 3u32),
    ] {
        send(&mut sub, &subscribe_v5(pid, &[(filter, 1)], sub_id)).await;
        let (shead, sbody) = recv(&mut sub).await;
        assert_eq!(shead, 0x90);
        assert_eq!(&sbody[..2], &pid.to_be_bytes());
        assert_eq!(sbody.last().copied(), Some(0x01));
    }

    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5_expiry(client_id, false, 60, 300)).await;
    let (rhead, rbody) = recv(&mut sub2).await;
    assert_eq!(rhead & 0xF0, 0x20);
    assert!(
        parse_connack5(&rbody).0,
        "durable session resumes after disconnect"
    );

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta92-subid-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    for (topic, payload, expected_id) in [
        ("ta92/subid/a", b"p1".as_slice(), 1u32),
        ("ta92/subid/b/x", b"p2".as_slice(), 2u32),
        ("ta92/subid/c/y", b"p3".as_slice(), 3u32),
    ] {
        send(&mut pub_sock, &publish5(topic, 0, 0, false, None, payload)).await;
        let (dhead, dbody) = recv(&mut sub2).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let got = parse_publish5(dhead, &dbody);
        assert_eq!(got.topic, topic);
        assert_eq!(got.sub_id, expected_id);
        assert_eq!(got.payload, payload);
    }

    kernel.finish().await;
}

/// Subscribing to multiple shared filters in one SUBSCRIBE packet registers all
/// filters and delivers each topic to one group member.
#[tokio::test]
async fn ta_092_subscribe_multiple_shared_filters() {
    let kernel = spawn_kernel("ta-092-multi-sh", None).await;
    let filters = [
        ("$share/ta92grp/ta92/msh/one", 1u8),
        ("$share/ta92grp/ta92/msh/two", 1u8),
    ];

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta92-msh-sub1", true, 60, 0)).await;
    assert_eq!(recv(&mut sub1).await.0 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &filters, 0)).await;
    let (sh1, sb1) = recv(&mut sub1).await;
    assert_eq!(sh1, 0x90);
    assert_eq!(&sb1[sb1.len() - 2..], &[0x01, 0x01]);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta92-msh-sub2", true, 60, 0)).await;
    assert_eq!(recv(&mut sub2).await.0 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &filters, 0)).await;
    let (sh2, sb2) = recv(&mut sub2).await;
    assert_eq!(sh2, 0x90);
    assert_eq!(&sb2[sb2.len() - 2..], &[0x01, 0x01]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta92-msh-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    for (topic, payload) in [
        ("ta92/msh/one", b"msg-one".as_slice()),
        ("ta92/msh/two", b"msg-two".as_slice()),
    ] {
        send(&mut pub_sock, &publish5(topic, 0, 0, false, None, payload)).await;
        let (whead, wbody, winner) = tokio::select! {
            (head, body) = recv(&mut sub1) => (head, body, 1),
            (head, body) = recv(&mut sub2) => (head, body, 2),
        };
        assert_eq!(whead & 0xF0, 0x30);
        let got = parse_publish5(whead, &wbody);
        assert_eq!(got.topic, topic);
        assert_eq!(got.payload, payload);
        if got.packet_id > 0 {
            let sock = if winner == 1 { &mut sub1 } else { &mut sub2 };
            send(sock, &ack(0x40, got.packet_id)).await;
        }
        let other = if winner == 1 {
            tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await
        } else {
            tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub1)).await
        };
        assert!(
            other.is_err(),
            "second subscriber must not receive shared message"
        );
    }

    kernel.finish().await;
}

/// Unsubscribing multiple shared filters in one UNSUBSCRIBE packet removes the
/// member so only the remaining member receives messages.
#[tokio::test]
async fn ta_092_unsubscribe_shared_subscriptions() {
    let kernel = spawn_kernel("ta-092-unsub-sh", None).await;
    let filters = [
        ("$share/ta92rm/ta92/rm/one", 0u8),
        ("$share/ta92rm/ta92/rm/two", 0u8),
    ];

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta92-rm-sub1", true, 60, 0)).await;
    assert_eq!(recv(&mut sub1).await.0 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &filters, 0)).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta92-rm-sub2", true, 60, 0)).await;
    assert_eq!(recv(&mut sub2).await.0 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(1, &filters, 0)).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    send(
        &mut sub1,
        &unsubscribe_v5(
            2,
            &["$share/ta92rm/ta92/rm/one", "$share/ta92rm/ta92/rm/two"],
        ),
    )
    .await;
    let (uhead, ubody) = recv(&mut sub1).await;
    assert_eq!(uhead, 0xB0);
    assert_eq!(&ubody[..2], &[0x00, 0x02]);
    assert_eq!(&ubody[ubody.len() - 2..], &[0x00, 0x00]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta92-rm-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    for (topic, payload) in [
        ("ta92/rm/one", b"only-sub2-1".as_slice()),
        ("ta92/rm/two", b"only-sub2-2".as_slice()),
    ] {
        send(&mut pub_sock, &publish5(topic, 0, 0, false, None, payload)).await;
        let (dhead, dbody) = recv(&mut sub2).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let got = parse_publish5(dhead, &dbody);
        assert_eq!(got.topic, topic);
        assert_eq!(got.payload, payload);
    }

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub1)).await;
    assert!(
        quiet.is_err(),
        "unsubscribed member receives no shared messages"
    );

    kernel.finish().await;
}

/// Ungraceful disconnect marks the session disconnected, keeps its expiry interval,
/// and publishes its Will message.
#[tokio::test]
async fn ta_092_client_disconnected_marks_session_disconnected_and_fires_will() {
    let kernel = spawn_kernel("ta-092-disc-will", None).await;
    let client_id = "ta92-disc-cli";
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta92-disc-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0 & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta92/disc/will", 1)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let cli = dial(kernel.mqtt_port).await;
    let mut cli = cli;
    send(
        &mut cli,
        &connect5_will_expiry(
            client_id,
            false,
            60,
            300,
            "ta92/disc/will",
            b"client-dropped",
        ),
    )
    .await;
    assert_eq!(recv(&mut cli).await.0 & 0xF0, 0x20);

    let res = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/{client_id}"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get connected client in time")
    .expect("get connected client");
    assert_eq!(res.status(), StatusCode::OK);
    let json: serde_json::Value = res.json().await.expect("client json");
    assert_eq!(json["connected"], serde_json::Value::Bool(true));

    // Close TCP without DISCONNECT so the Will message fires.
    drop(cli);

    let (whead, wbody) = recv(&mut sub).await;
    assert_eq!(whead & 0xF0, 0x30);
    let will = parse_publish5(whead, &wbody);
    assert_eq!(will.topic, "ta92/disc/will");
    assert_eq!(will.payload, b"client-dropped");
    if will.packet_id > 0 {
        send(&mut sub, &ack(0x40, will.packet_id)).await;
    }

    let deadline = std::time::Instant::now() + STEP;
    loop {
        let res2 = tokio::time::timeout(
            STEP,
            http.get(format!("{base}/api/v1/clients/{client_id}"))
                .bearer_auth(API_KEY)
                .send(),
        )
        .await
        .expect("get disconnected client in time")
        .expect("get disconnected client");
        assert_eq!(res2.status(), StatusCode::OK);
        let json2: serde_json::Value = res2.json().await.expect("client json 2");
        if json2["connected"] == serde_json::Value::Bool(false) {
            assert_eq!(json2["expiry_interval"], serde_json::json!(300));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "session remained connected after TCP drop"
        );
        // Poll every 50 ms until the session records disconnect.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    kernel.finish().await;
}

/// A disconnected MQTT 5 session whose elapsed time since disconnect equals
/// its session expiry interval is expired.
#[test]
fn ta_092_disconnected_session_expired_at_exact_expiry_boundary() {
    let session = broker_session::Session::new(
        broker_session::SessionId(92),
        "ta92-expiry-boundary".to_string(),
        false,
    );
    session.apply_v5_connect(5, 30, 16, 0);
    *session.connected.write() = false;
    let disconnected_at_ms = 1_700_000_000_000u64;
    *session.ended_at_ms.write() = Some(disconnected_at_ms);

    let exact_expiry_ms = disconnected_at_ms + 30_000;
    assert!(
        !session.session_expired(exact_expiry_ms - 1),
        "session must remain unexpired before the expiry interval elapses"
    );
    assert!(
        session.session_expired(exact_expiry_ms),
        "session must be expired when elapsed time equals the expiry interval"
    );
    assert!(
        session.session_expired(exact_expiry_ms + 1),
        "session must remain expired after the expiry interval elapses"
    );
}
