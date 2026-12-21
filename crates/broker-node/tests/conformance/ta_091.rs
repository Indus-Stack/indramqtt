//! Conformance tests for offline ack matching, session expiry cleanup,
//! and session connection state.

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

/// A PUBACK with a mismatched packet identifier keeps the QoS 1 message in-flight.
/// It replays on durable reconnect.
#[tokio::test]
async fn ta_091_puback_wrong_packet_id_keeps_inflight() {
    let kernel = spawn_kernel("ta-091-false-ack", None).await;
    let client_id = "ta91-false-ack-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_expiry(client_id, false, 60, 300)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub, &subscribe_v5(1, &[("ta91/ack/test", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta91-false-ack-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta91/ack/test", 7, 1, false, None, b"keep-me"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let delivered = parse_publish5(dhead, &dbody);
    assert_ne!(delivered.packet_id, 0);

    // Send PUBACK for a different packet id.
    let wrong_pid = delivered.packet_id.wrapping_add(1).max(1);
    send(&mut sub, &ack(0x40, wrong_pid)).await;
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut res = dial(kernel.mqtt_port).await;
    send(&mut res, &connect5_expiry(client_id, false, 60, 300)).await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let (rpub_head, rpub_body) = recv(&mut res).await;
    assert_eq!(rpub_head & 0xF0, 0x30);
    let replayed = parse_publish5(rpub_head, &rpub_body);
    assert!(replayed.dup, "unacknowledged message replays with DUP set");
    assert_eq!(replayed.payload, b"keep-me");

    send(&mut res, &ack(0x40, replayed.packet_id)).await;
    send(&mut res, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut final_sock = dial(kernel.mqtt_port).await;
    send(&mut final_sock, &connect5_expiry(client_id, false, 60, 300)).await;
    let (fhead, fbody) = recv(&mut final_sock).await;
    assert_eq!(fhead & 0xF0, 0x20);
    assert_eq!(parse_connack5(&fbody).1, 0);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut final_sock)).await;
    assert!(quiet.is_err(), "no message replays after matching PUBACK");

    kernel.finish().await;
}

/// A PUBREC for an unknown packet identifier sends no PUBREL.
/// The pending QoS 2 delivery still replays on durable reconnect.
#[tokio::test]
async fn ta_091_pubrec_unknown_packet_id_keeps_queue() {
    let kernel = spawn_kernel("ta-091-unk-rec", None).await;
    let client_id = "ta91-unk-rec-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_expiry(client_id, false, 60, 300)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta91/rec/test", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta91-unk-rec-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);
    publish5_qos2(&mut pub_sock, "ta91/rec/test", 11, b"qos2-item").await;

    let mut res = dial(kernel.mqtt_port).await;
    send(&mut res, &connect5_expiry(client_id, false, 60, 300)).await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    assert!(parse_connack5(&rbody).0);

    let (dhead, dbody) = recv(&mut res).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let delivered = parse_publish5(dhead, &dbody);
    assert_eq!(delivered.payload, b"qos2-item");

    // Send PUBREC for an unknown packet id.
    let wrong_pid = delivered.packet_id.wrapping_add(50).max(1);
    send(&mut res, &ack(0x50, wrong_pid)).await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet.is_err(), "unknown PUBREC produces no PUBREL");

    send(&mut res, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut res2 = dial(kernel.mqtt_port).await;
    send(&mut res2, &connect5_expiry(client_id, false, 60, 300)).await;
    let (rhead2, _) = recv(&mut res2).await;
    assert_eq!(rhead2 & 0xF0, 0x20);

    let (dhead2, dbody2) = recv(&mut res2).await;
    assert_eq!(dhead2 & 0xF0, 0x30);
    let replayed = parse_publish5(dhead2, &dbody2);
    assert!(replayed.dup, "unacknowledged QoS 2 publish replays");
    assert_eq!(replayed.payload, b"qos2-item");

    send(&mut res2, &ack(0x50, replayed.packet_id)).await;
    let (rel_head, rel_body) = recv(&mut res2).await;
    assert_eq!(rel_head, 0x62);
    send(
        &mut res2,
        &ack(0x70, u16::from_be_bytes([rel_body[0], rel_body[1]])),
    )
    .await;

    kernel.finish().await;
}

/// Expired disconnected sessions are cleaned up.
/// Unexpired disconnected sessions and connected sessions remain intact.
#[tokio::test]
async fn ta_091_clean_up_expired_sessions() {
    let kernel = spawn_kernel("ta-091-cleanup", None).await;
    let expired_id = "ta91-exp-cli";
    let unexpired_id = "ta91-keep-cli";
    let live_id = "ta91-live-cli";

    let mut s_exp = dial(kernel.mqtt_port).await;
    send(&mut s_exp, &connect5_expiry(expired_id, false, 60, 1)).await;
    assert_eq!(recv(&mut s_exp).await.0 & 0xF0, 0x20);
    send(&mut s_exp, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, expired_id).await;

    let mut s_keep = dial(kernel.mqtt_port).await;
    send(&mut s_keep, &connect5_expiry(unexpired_id, false, 60, 300)).await;
    assert_eq!(recv(&mut s_keep).await.0 & 0xF0, 0x20);
    send(&mut s_keep, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, unexpired_id).await;

    let mut s_live = dial(kernel.mqtt_port).await;
    send(&mut s_live, &connect5_expiry(live_id, false, 60, 1)).await;
    assert_eq!(recv(&mut s_live).await.0 & 0xF0, 0x20);
    send(
        &mut s_live,
        &subscribe_v5(1, &[("ta91/cleanup/live", 0)], 0),
    )
    .await;
    assert_eq!(recv(&mut s_live).await.0, 0x90);

    // Wait 1500 ms: 1 s Session Expiry Interval plus 500 ms margin.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let mut sweeper = dial(kernel.mqtt_port).await;
    send(&mut sweeper, &connect5("ta91-sweeper", true, 60, 0)).await;
    assert_eq!(recv(&mut sweeper).await.0 & 0xF0, 0x20);

    // Expired disconnected session is gone.
    let mut r_exp = dial(kernel.mqtt_port).await;
    send(&mut r_exp, &connect5_expiry(expired_id, false, 60, 1)).await;
    let (_, b_exp) = recv(&mut r_exp).await;
    assert!(!parse_connack5(&b_exp).0, "expired session is dropped");

    // Unexpired disconnected session survives.
    let mut r_keep = dial(kernel.mqtt_port).await;
    send(&mut r_keep, &connect5_expiry(unexpired_id, false, 60, 300)).await;
    let (_, b_keep) = recv(&mut r_keep).await;
    assert!(parse_connack5(&b_keep).0, "unexpired session survives");

    // Connected session with short expiry stays connected and receives publishes.
    send(
        &mut sweeper,
        &publish5("ta91/cleanup/live", 0, 0, false, None, b"still-here"),
    )
    .await;
    let (lhead, lbody) = recv(&mut s_live).await;
    assert_eq!(lhead & 0xF0, 0x30);
    assert_eq!(parse_publish5(lhead, &lbody).payload, b"still-here");

    kernel.finish().await;
}

/// Repeated cleanup sweeps are idempotent after an expired session is removed.
#[tokio::test]
async fn ta_091_clean_up_expired_sessions_twice() {
    let kernel = spawn_kernel("ta-091-cleanup-twice", None).await;
    let client_id = "ta91-twice-exp";
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5_expiry(client_id, false, 60, 1)).await;
    assert_eq!(recv(&mut sock).await.0 & 0xF0, 0x20);
    send(&mut sock, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Wait 1500 ms: 1 s Session Expiry Interval plus 500 ms margin.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    // First sweep via another CONNECT removes the expired session.
    let mut sweep1 = dial(kernel.mqtt_port).await;
    send(&mut sweep1, &connect5("ta91-sweep-1", true, 60, 0)).await;
    assert_eq!(recv(&mut sweep1).await.0 & 0xF0, 0x20);

    let res1 = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/{client_id}"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get client 1 in time")
    .expect("get client 1");
    assert_eq!(res1.status(), StatusCode::NOT_FOUND);

    // Second sweep via another CONNECT remains clean.
    let mut sweep2 = dial(kernel.mqtt_port).await;
    send(&mut sweep2, &connect5("ta91-sweep-2", true, 60, 0)).await;
    assert_eq!(recv(&mut sweep2).await.0 & 0xF0, 0x20);

    let res2 = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/{client_id}"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get client 2 in time")
    .expect("get client 2");
    assert_eq!(res2.status(), StatusCode::NOT_FOUND);

    let mut re = dial(kernel.mqtt_port).await;
    send(&mut re, &connect5_expiry(client_id, false, 60, 1)).await;
    let (_, rbody) = recv(&mut re).await;
    assert!(!parse_connack5(&rbody).0, "cleaned session is absent");

    kernel.finish().await;
}

/// An expired disconnected session with a Will is removed on cleanup.
/// Reconnecting sees session_present=false.
#[tokio::test]
async fn ta_091_get_expired_session_after_clean_up() {
    let kernel = spawn_kernel("ta-091-will-exp", None).await;
    let client_id = "ta91-will-exp-cli";
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_will_expiry(client_id, false, 60, 1, "ta91/will/topic", b"bye"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Wait 1500 ms: 1 s Session Expiry Interval plus 500 ms margin.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let mut sweeper = dial(kernel.mqtt_port).await;
    send(&mut sweeper, &connect5("ta91-will-sweep", true, 60, 0)).await;
    assert_eq!(recv(&mut sweeper).await.0 & 0xF0, 0x20);

    let res = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/{client_id}"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get expired will client in time")
    .expect("get expired will client");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    let mut re = dial(kernel.mqtt_port).await;
    send(&mut re, &connect5_expiry(client_id, false, 60, 1)).await;
    let (_, rbody) = recv(&mut re).await;
    assert!(
        !parse_connack5(&rbody).0,
        "expired will session is absent after cleanup"
    );

    kernel.finish().await;
}

/// Reconnecting after an expire-on-disconnect session starts a fresh session
/// and applies the new Session Expiry Interval.
#[tokio::test]
async fn ta_091_reconnect_after_expire_on_disconnect_sets_new_expiry() {
    let kernel = spawn_kernel("ta-091-exp-new", None).await;
    let client_id = "ta91-exp-new-cli";
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let mut s1 = dial(kernel.mqtt_port).await;
    send(&mut s1, &connect5_expiry(client_id, false, 60, 0)).await;
    let (_, b1) = recv(&mut s1).await;
    assert!(!parse_connack5(&b1).0);
    send(&mut s1, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut s2 = dial(kernel.mqtt_port).await;
    send(&mut s2, &connect5_expiry(client_id, false, 60, 500)).await;
    let (h2, b2) = recv(&mut s2).await;
    assert_eq!(h2 & 0xF0, 0x20);
    let (present2, reason2, _) = parse_connack5(&b2);
    assert!(!present2, "expiry-0 session dropped at disconnect");
    assert_eq!(reason2, 0);

    let res = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/{client_id}"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get client in time")
    .expect("get client");
    assert_eq!(res.status(), StatusCode::OK);
    let json: serde_json::Value = res.json().await.expect("client json");
    assert_eq!(json["connected"], serde_json::Value::Bool(true));
    assert_eq!(json["expiry_interval"], serde_json::json!(500));

    send(&mut s2, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut s3 = dial(kernel.mqtt_port).await;
    send(&mut s3, &connect5_expiry(client_id, false, 60, 500)).await;
    let (_, b3) = recv(&mut s3).await;
    assert!(
        parse_connack5(&b3).0,
        "new 500s session persists across disconnect"
    );

    kernel.finish().await;
}

/// Kicking a disconnected persistent client via the API returns 404.
#[tokio::test]
async fn ta_091_kick_disconnected_client_returns_404() {
    let kernel = spawn_kernel("ta-091-kick-off", None).await;
    let client_id = "ta91-kick-off-cli";
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5_expiry(client_id, false, 60, 300)).await;
    assert_eq!(recv(&mut sock).await.0 & 0xF0, 0x20);
    send(&mut sock, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let res = tokio::time::timeout(
        STEP,
        http.delete(format!("{base}/api/v1/clients/{client_id}"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("kick disconnected client in time")
    .expect("kick disconnected client");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    kernel.finish().await;
}

/// Connecting a client marks its session connected in management state,
/// and clean_start=true clears prior subscriptions.
#[tokio::test]
async fn ta_091_client_connected_marks_session_connected() {
    let kernel = spawn_kernel("ta-091-connected", None).await;
    let client_id = "ta91-conn-cli";
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let mut s1 = dial(kernel.mqtt_port).await;
    send(&mut s1, &connect5_expiry(client_id, false, 60, 300)).await;
    assert_eq!(recv(&mut s1).await.0 & 0xF0, 0x20);
    send(&mut s1, &subscribe_v5(1, &[("ta91/conn/topic", 1)], 0)).await;
    assert_eq!(recv(&mut s1).await.0, 0x90);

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
    assert_eq!(json["subscriptions_cnt"], serde_json::json!(1));

    send(&mut s1, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut s2 = dial(kernel.mqtt_port).await;
    send(&mut s2, &connect5_expiry(client_id, true, 60, 300)).await;
    let (_, b2) = recv(&mut s2).await;
    assert!(
        !parse_connack5(&b2).0,
        "clean_start=true drops prior session"
    );

    let res2 = tokio::time::timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/{client_id}"))
            .bearer_auth(API_KEY)
            .send(),
    )
    .await
    .expect("get clean client in time")
    .expect("get clean client");
    assert_eq!(res2.status(), StatusCode::OK);
    let json2: serde_json::Value = res2.json().await.expect("client json 2");
    assert_eq!(json2["connected"], serde_json::Value::Bool(true));
    assert_eq!(json2["subscriptions_cnt"], serde_json::json!(0));

    kernel.finish().await;
}
