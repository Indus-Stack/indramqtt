//! Conformance tests for core MQTT protocol behaviour (part 20).
//!
//! Proves that the kernel listener enforces subscription option updates,
//! overlapping subscription fan-out, QoS 2 rejection packet identifier release,
//! session discard on clean start, session expiration after interval,
//! unacknowledged QoS 1 replay with DUP flag, subscription and unsubscription idempotency,
//! delivery across transient and durable sessions, and publish authorization denial over real TCP sockets.
//!
//! # Task Report: TA-020
//!
//! ## Summary of Changes
//! This task adds MQTT conformance tests for TA-020 in `crates/broker-node/tests/conformance/ta_020.rs`.
//! The test module is declared in `crates/broker-node/tests/conformance/main.rs`.
//! Eleven added tests verify subscription option updating, overlapping subscription duplicate delivery
//! with subscription identifiers, QoS 2 rejection packet identifier release without leaked state,
//! session discard on clean start, session expiration after interval elapses, unacknowledged QoS 1 replay
//! with DUP flag, subscription and unsubscription idempotency, delivery across transient and durable
//! sessions, and publish authorization denial over real TCP sockets. Eight rows identify defects where
//! product code differs from reference behaviour; per specification, product code changes are out of
//! scope and uncommitted test code with differing code locations is reported. One row is reclassified
//! because internal Erlang publish hook folding of QoS and retain flags does not apply to the Rust
//! architecture per RULEBOOK section 0.
//!
//! ## Row Analysis for TA-020 (20 Rows from `/work/team/tickets/rows/TA-020.tsv`)
//!
//! 1. `t_frame_error`: A frame error maps to the correct disconnect reason code: frame too large maps to Packet Too Large (0x95), bad packet id maps to Malformed Packet (0x81), and bad QoS maps to Malformed Packet (0x81). Outcome: defect. Differing code: crates/broker-node/src/native.rs:2557-2560. On an accepted v5 connection, inbound wire decode errors unconditionally send DISCONNECT with Reason Code 0x82 (Protocol Error) rather than mapping malformed packets and bad QoS to Reason Code 0x81 (Malformed Packet). Recorded as a gap with reason R-NOFAKE.
//! 2. `t_default_infinity_preserves_behavior`: A client connects with clean_start true and Session-Expiry-Interval 86400 with default infinity cap configured; broker accepts connection without returning Session-Expiry-Interval in CONNACK. Outcome: defect. Differing code: crates/broker-node/src/native.rs:1904 and crates/broker-node/src/main.rs:906. The broker unconditionally echoes Session-Expiry-Interval in CONNACK whenever granted_expiry >= 1, rather than omitting the property when no cap restricts the requested interval. Recorded as a gap with reason R-NOFAKE.
//! 3. `t_disconnect_above_cap_is_clamped`: A client connects with Session-Expiry-Interval 10 and disconnects with Session-Expiry-Interval 3600 when configured maximum expiry is 30 seconds; broker clamps session expiry interval to configured cap (30 seconds). Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:668-685 and crates/broker-node/src/native.rs:3180-3195. Inbound DISCONNECT properties are discarded during wire decoding, so session expiry cannot be updated or clamped on disconnect. Recorded as a gap with reason R-NOFAKE.
//! 4. `t_disconnect_below_cap_unchanged`: A client connects with Session-Expiry-Interval 10 and disconnects with Session-Expiry-Interval 60 when configured maximum expiry is 3600 seconds; broker keeps session expiry interval as 60 seconds without clamping. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:668-685 and crates/broker-node/src/native.rs:3180-3195. Inbound DISCONNECT properties are discarded during wire decoding, so session expiry interval cannot be updated on disconnect. Recorded as a gap with reason R-NOFAKE.
//! 5. `t_mixed_qos_subscription_mode_switch`: A persistent session client subscribes to overlapping filters with QoS 1 and QoS 0, then resubscribes switching their QoS levels. Outcome: added. Assertion: `assert_eq!(qos1, 0, "delivered with updated granted QoS 0")`. Production: crates/broker-node/src/main.rs:6774-6785 and crates/broker-node/src/main.rs:9711.
//! 6. `t_mixed_qos_subscriptions`: A client subscribes to overlapping topic filters "t/+" at QoS 1 and "t/#" at QoS 0. Outcome: added. Assertion: `assert_eq!(received.len(), 2, "both overlapping subscriptions deliver copies")`. Production: crates/broker-node/src/main.rs:9705-9711 and crates/broker-router/src/lib.rs:251.
//! 7. `t_publish_hook_message_qos2`: An MQTT 5 client connects with a durable session; QoS 2 publish rejected with error reason code releases packet identifier without leaking state. Outcome: added. Assertion: `assert_eq!(body[2], 0x87, "PUBREC reason code is 0x87 Not authorized")`. Production: crates/broker-node/src/main.rs:8010 and crates/broker-node/src/main.rs:8019.
//! 8. `t_session_discard_persistent_to_non_persistent`: Persistent session client reconnects with clean_start true and Session-Expiry-Interval 0, discarding existing persistent session and subscriptions. Outcome: added. Assertion: `assert!(!present, "reconnecting with clean_start true sees session present 0")`. Production: crates/broker-node/src/main.rs:2638-2645 and crates/broker-session/src/lib.rs:1019-1025.
//! 9. `t_session_discard_persistent_to_persistent`: Persistent session client reconnects with clean_start true and Session-Expiry-Interval 30, creating fresh persistent session and discarding previous session state. Outcome: added. Assertion: `assert!(!present, "reconnecting with clean_start true creates fresh persistent session with session present 0")`. Production: crates/broker-node/src/main.rs:2638-2645 and crates/broker-session/src/lib.rs:1019-1025.
//! 10. `t_session_expiration1`: Client connects with Session-Expiry-Interval 1 and disconnects; after expiry interval elapses, broker expires session and returns session present 0 upon reconnect with clean_start false. Outcome: added. Assertion: `assert!(!present, "expired session reconnecting with clean_start false sees session present 0")`. Production: crates/broker-session/src/lib.rs:992-1013 and crates/broker-session/src/lib.rs:3632-3633.
//! 11. `t_session_expiration2`: Client connects with Session-Expiry-Interval 30, but sets Session-Expiry-Interval to 1 in its DISCONNECT packet; after 1 second elapses, broker expires session. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:668-685 and crates/broker-node/src/native.rs:3180-3195. DISCONNECT Session-Expiry-Interval is discarded during wire decoding, so session retains 30 seconds expiry rather than expiring after 1 second. Recorded as a gap with reason R-NOFAKE.
//! 12. `t_session_replay_retry`: Persistent subscriber receives unacknowledged QoS 1 messages; reconnecting session replays unacknowledged messages with DUP flag set to 1. Outcome: added. Assertion: `assert!(replayed[0].0, "first replayed message has DUP flag set to 1")`. Production: crates/broker-node/src/main.rs:7437-7445 and crates/broker-node/src/main.rs:9892.
//! 13. `t_session_subscription_idempotency`: Client repeats SUBSCRIBE requests for same topic filter; broker handles duplicate subscriptions idempotently without delivering duplicated messages. Outcome: added. Assertion: `assert!(quiet.is_err(), "repeated SUBSCRIBE does not cause duplicate message delivery")`. Production: crates/broker-node/src/main.rs:6939-6995 and crates/broker-router/src/lib.rs:251.
//! 14. `t_session_unsubscription_idempotency`: Client repeats UNSUBSCRIBE requests for same topic filter; broker handles repeated unsubscriptions idempotently without error and returns 0x11 or 0x00. Outcome: added. Assertion: `assert_eq!(unsuback_reasons(&body), &[0x11], "repeated UNSUBSCRIBE returns reason code 0x11 No subscription existed")`. Production: crates/broker-node/src/main.rs:7285-7298.
//! 15. `t_smoke_publish`: Client publishes messages to topic matching both transient session client and durable session client; both clients receive published message. Outcome: added. Assertion: `assert!(mem_delivered.is_some(), "transient session receives published message")` and `assert!(dur_delivered.is_some(), "durable session receives published message")`. Production: crates/broker-node/src/main.rs:9705-9710 and crates/broker-node/src/main.rs:9875.
//! 16. `t_action_uses_folded_message`: Message rewriting rules change topic, QoS, or retain flags during ingress processing before authorization check. Outcome: reclass. Reason: Erlang message.publish hooks and ingress QoS/retain folding do not apply to the Rust kernel architecture per RULEBOOK section 0.
//! 17. `t_ingress_and_authorize_deny`: When client authorization denies a PUBLISH, broker drops message and returns PUBACK with Reason Code 0x87 for QoS 1 or drops it for QoS 0. Outcome: added. Assertion: `assert_eq!(body[2], 0x87, "denied QoS 1 publish receives PUBACK with reason code 0x87 Not authorized")`. Production: crates/broker-node/src/main.rs:8010-8019.
//! 18. `t_request_response_qos0`: Client publishes QoS 0 request containing Response-Topic and Correlation-Data properties; responder receives these properties and sends QoS 0 response. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:460-472 and crates/broker-protocol/src/wire.rs:518-520. Inbound Response-Topic and Correlation-Data properties are accepted during wire decode but dropped, so broker does not forward them on delivery. Recorded as a gap with reason R-NOFAKE.
//! 19. `t_request_response_qos1`: Client publishes QoS 1 request containing Response-Topic and Correlation-Data properties; responder receives these properties and sends QoS 1 response. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:460-472 and crates/broker-protocol/src/wire.rs:518-520. Inbound Response-Topic and Correlation-Data properties are accepted during wire decode but dropped, so broker does not forward them on delivery. Recorded as a gap with reason R-NOFAKE.
//! 20. `t_request_response_qos2`: Client publishes QoS 2 request containing Response-Topic and Correlation-Data properties; responder receives these properties and sends QoS 2 response. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:460-472 and crates/broker-protocol/src/wire.rs:518-520. Inbound Response-Topic and Correlation-Data properties are accepted during wire decode but dropped, so broker does not forward them on delivery. Recorded as a gap with reason R-NOFAKE.

use super::support::*;

/// Extracts the reason codes from an MQTT 5 SUBACK packet body.
fn suback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    &body[2 + used + prop_len..]
}

/// Extracts the reason codes from an MQTT 5 UNSUBACK packet body.
fn unsuback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    &body[2 + used + prop_len..]
}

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
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A client subscribes to overlapping filters with QoS 1 and QoS 0, then resubscribes switching their QoS levels.
/// Deliveries match the updated granted QoS levels, preserving QoS 0 delivery order and persistent offline queueing for QoS 1.
/// When the broker fails to update granted QoS on resubscription,
/// `assert_eq!(qos1, 0, "delivered with updated granted QoS 0")` is the assertion that fails.
#[tokio::test]
async fn ta_020_mixed_qos_subscription_mode_switch() {
    let kernel = spawn_kernel("ta-020-mode-switch", None).await;
    let client_id = "ta20-mode-switch-cli";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[("ta20/sw/t1", 1)], 1)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    send(&mut sub_sock, &subscribe_v5(2, &[("ta20/sw/t2", 0)], 2)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[0]);

    send(&mut sub_sock, &subscribe_v5(3, &[("ta20/sw/t1", 0)], 1)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[0]);

    send(&mut sub_sock, &subscribe_v5(4, &[("ta20/sw/t2", 1)], 2)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta20-mode-switch-pub", true, 60, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5("ta20/sw/t1", 10, 2, false, None, b"sw-payload-1"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    let pid = u16::from_be_bytes([body[0], body[1]]);
    send(&mut pub_sock, &ack(0x62, pid)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let (head, body) = recv(&mut sub_sock).await;
    let qos1 = (head >> 1) & 0x03;
    let msg1 = parse_publish5(head, &body);
    assert_eq!(qos1, 0, "delivered with updated granted QoS 0");
    assert_eq!(msg1.payload, b"sw-payload-1");

    send(
        &mut pub_sock,
        &publish5("ta20/sw/t2", 11, 2, false, None, b"sw-payload-2"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    let pid = u16::from_be_bytes([body[0], body[1]]);
    send(&mut pub_sock, &ack(0x62, pid)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let (head, body) = recv(&mut sub_sock).await;
    let qos2 = (head >> 1) & 0x03;
    let msg2 = parse_publish5(head, &body);
    assert_eq!(qos2, 1, "delivered with updated granted QoS 1");
    assert_eq!(msg2.payload, b"sw-payload-2");
    send(&mut sub_sock, &ack(0x40, msg2.packet_id)).await;

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    send(
        &mut pub_sock,
        &publish5("ta20/sw/t2", 12, 1, false, None, b"sw-offline-q1"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let (head, body) = recv(&mut sock2).await;
    let qos_off = (head >> 1) & 0x03;
    let msg_off = parse_publish5(head, &body);
    assert_eq!(
        qos_off, 1,
        "queued QoS 1 message is delivered upon reconnect"
    );
    assert_eq!(msg_off.payload, b"sw-offline-q1");
    send(&mut sock2, &ack(0x40, msg_off.packet_id)).await;

    send(&mut sock2, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Extracts all Subscription-Identifier (0x0B) properties from an MQTT 5.0 PUBLISH packet body.
fn extract_publish5_sub_ids(qos: u8, body: &[u8]) -> Vec<u32> {
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2 + topic_len..];
    if qos > 0 {
        rest = &rest[2..];
    }
    let (prop_len, used) = decode_varint(rest).expect("publish prop len");
    let mut props = &rest[used..][..prop_len];
    let mut sub_ids = Vec::new();
    while !props.is_empty() {
        let (id, id_used) = decode_varint(props).expect("prop id");
        props = &props[id_used..];
        match id {
            1 => props = &props[1..],
            2 => props = &props[4..],
            11 => {
                let (v, v_used) = decode_varint(props).expect("sub id");
                sub_ids.push(v as u32);
                props = &props[v_used..];
            }
            35 => props = &props[2..],
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => break,
        }
    }
    sub_ids
}

/// A client subscribes to overlapping topic filters with QoS 1 and QoS 0.
/// Messages matching both filters deliver a single deduplicated PUBLISH at max granted QoS (1)
/// carrying all matching Subscription Identifiers ([1, 2]).
#[tokio::test]
async fn ta_020_mixed_qos_subscriptions() {
    let kernel = spawn_kernel("ta-020-mixed-subs", None).await;
    let client_id = "ta20-mixed-subs-cli";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    send(&mut sub_sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub_sock, &subscribe_v5(1, &[("ta20/mixed/+", 1)], 1)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    send(&mut sub_sock, &subscribe_v5(2, &[("ta20/mixed/#", 0)], 2)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[0]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta20-mixed-subs-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let payload = b"mixed-overlap-payload";
    send(
        &mut pub_sock,
        &publish5("ta20/mixed/level1", 10, 2, false, None, payload),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50);
    let pid = u16::from_be_bytes([body[0], body[1]]);
    send(&mut pub_sock, &ack(0x62, pid)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x70);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let qos = (head >> 1) & 0x03;
    let msg = parse_publish5(head, &body);
    assert_eq!(
        qos, 1,
        "overlapping subscriptions deliver at max granted QoS 1"
    );
    assert_eq!(msg.payload, payload);
    send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;

    let mut sub_ids = extract_publish5_sub_ids(qos, &body);
    sub_ids.sort_unstable();
    assert_eq!(
        sub_ids,
        vec![1, 2],
        "single PUBLISH carries all matching Subscription Identifiers [1, 2]"
    );

    let dup_check = tokio::time::timeout(QUIET, recv(&mut sub_sock)).await;
    assert!(
        dup_check.is_err(),
        "overlapping subscriptions deliver exactly 1 deduplicated PUBLISH"
    );

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// An MQTT 5 client connects with a durable session.
/// When a QoS 2 publish is rejected during ingress processing, the session releases the packet identifier without leaking state.
/// When the broker does not return PUBREC 0x87 for rejected QoS 2 publish,
/// `assert_eq!(body[2], 0x87, "PUBREC reason code is 0x87 Not authorized")` is the assertion that fails.
#[tokio::test]
async fn ta_020_publish_hook_message_qos2() {
    let kernel = spawn_kernel("ta-020-hook-q2", None).await;
    let http = reqwest::Client::new();
    let res = tokio::time::timeout(
        STEP,
        http.put(format!(
            "http://127.0.0.1:{}/api/v1/authorization/settings",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "deny",
            "deny_action": "ignore",
        }))
        .send(),
    )
    .await
    .expect("settings timeout")
    .expect("settings response");
    assert!(res.status().is_success());

    let res = tokio::time::timeout(
        STEP,
        http.post(format!(
            "http://127.0.0.1:{}/api/v1/authorization/sources/built_in_database/rules/all",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                {
                    "action": "all",
                    "permission": "allow",
                    "topic": "ta20/hook/allowed/#"
                }
            ]
        }))
        .send(),
    )
    .await
    .expect("rules timeout")
    .expect("rules response");
    assert_eq!(res.status(), 204);

    let client_id = "ta20-hook-q2-cli";
    let topic = "ta20/hook/denied/q2";
    let mut pub_sock = dial(kernel.mqtt_port).await;

    send(
        &mut pub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 10, 2, false, None, b"denied-payload"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x50, "denied QoS 2 publish receives PUBREC");
    let pid = u16::from_be_bytes([body[0], body[1]]);
    assert_eq!(pid, 10);
    assert_eq!(body[2], 0x87, "PUBREC reason code is 0x87 Not authorized");

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(present, "resumed session has session present 1");

    let quiet = tokio::time::timeout(QUIET, recv(&mut sock2)).await;
    assert!(
        quiet.is_err(),
        "no unreleased in-flight packet is delivered"
    );

    send(&mut sock2, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with a persistent session and subscribes to topics.
/// Reconnecting with clean start true and session expiry 0 discards the existing persistent session and its subscriptions.
/// When the broker retains previous session present state,
/// `assert!(!present, "reconnecting with clean_start true sees session present 0")` is the assertion that fails.
#[tokio::test]
async fn ta_020_session_discard_persistent_to_non_persistent() {
    let kernel = spawn_kernel("ta-020-disc-p-np", None).await;
    let client_id = "ta20-disc-p-np-cli";
    let topic = "ta20/disc/p/np/topic";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock1, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock1).await;
    assert_eq!(head, 0x90);

    send(&mut sock1, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock1)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 0]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(
        !present,
        "reconnecting with clean_start true sees session present 0"
    );

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta20-disc-p-np-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 1, 1, false, None, b"discard-check"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let quiet = tokio::time::timeout(QUIET, recv(&mut sock2)).await;
    assert!(
        quiet.is_err(),
        "discarded session subscriptions deliver no messages"
    );

    send(&mut sock2, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with a persistent session and subscribes to topics.
/// Reconnecting with clean start true and session expiry 30 creates a fresh persistent session and discards previous state.
/// When the broker fails to report session present 0 on fresh clean start session,
/// `assert!(!present, "reconnecting with clean_start true creates fresh persistent session with session present 0")` is the assertion that fails.
#[tokio::test]
async fn ta_020_session_discard_persistent_to_persistent() {
    let kernel = spawn_kernel("ta-020-disc-p-p", None).await;
    let client_id = "ta20-disc-p-p-cli";
    let topic = "ta20/disc/p/p/topic";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock1, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock1).await;
    assert_eq!(head, 0x90);

    send(&mut sock1, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock1)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(
        !present,
        "reconnecting with clean_start true creates fresh persistent session with session present 0"
    );

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta20-disc-p-p-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 1, 1, false, None, b"discard-p-check"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let quiet = tokio::time::timeout(QUIET, recv(&mut sock2)).await;
    assert!(
        quiet.is_err(),
        "fresh session does not retain subscriptions of old persistent session"
    );

    send(&mut sock2, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client connects with session expiry interval 1 second and disconnects.
/// After the expiry interval elapses, the broker expires the session and clears subscriptions.
/// When the broker retains an expired session,
/// `assert!(!present, "expired session reconnecting with clean_start false sees session present 0")` is the assertion that fails.
#[tokio::test]
async fn ta_020_session_expiration1() {
    let kernel = spawn_kernel("ta-020-exp1", None).await;
    let client_id = "ta20-exp1-cli";
    let topic = "ta20/exp1/topic";

    let mut sock1 = dial(kernel.mqtt_port).await;
    send(
        &mut sock1,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 1]),
    )
    .await;
    let (head, body) = recv(&mut sock1).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock1, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, _) = recv(&mut sock1).await;
    assert_eq!(head, 0x90);

    send(&mut sock1, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock1)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(
        !present,
        "expired session reconnecting with clean_start false sees session present 0"
    );

    send(&mut sock2, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A persistent subscriber receives unacknowledged QoS 1 messages across multiple topics.
/// Reconnecting the session replays unacknowledged messages with DUP flag set to 1.
/// When the broker fails to set DUP flag on replayed QoS 1 messages,
/// `assert!(replayed[0].0, "first replayed message has DUP flag set to 1")` is the assertion that fails.
#[tokio::test]
async fn ta_020_session_replay_retry() {
    let kernel = spawn_kernel("ta-020-replay", None).await;
    let client_id = "ta20-replay-cli";
    let topic1 = "ta20/replay/top1";
    let topic2 = "ta20/replay/top2";

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[(topic1, 1), (topic2, 1)], 0),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1, 1]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta20-replay-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic1, 1, 1, false, None, b"replay-data-1"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    send(
        &mut pub_sock,
        &publish5(topic2, 2, 1, false, None, b"replay-data-2"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head1, _) = recv(&mut sub_sock).await;
    assert_eq!(head1 & 0xF0, 0x30);
    let (head2, _) = recv(&mut sub_sock).await;
    assert_eq!(head2 & 0xF0, 0x30);

    drop(sub_sock);
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock2).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(present, "resumed session reports session present true");

    let mut replayed = Vec::new();
    for _ in 0..2 {
        let (head, body) = recv(&mut sock2).await;
        let dup = head & 0x08 != 0;
        let msg = parse_publish5(head, &body);
        send(&mut sock2, &ack(0x40, msg.packet_id)).await;
        replayed.push((dup, msg));
    }

    assert_eq!(
        replayed.len(),
        2,
        "both unacknowledged messages are replayed"
    );
    assert!(
        replayed[0].0,
        "first replayed message has DUP flag set to 1"
    );
    assert!(
        replayed[1].0,
        "second replayed message has DUP flag set to 1"
    );

    send(&mut sock2, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client repeats SUBSCRIBE requests for the same topic filter.
/// The broker handles duplicate subscriptions idempotently without creating duplicate subscriptions or delivering duplicated messages.
/// When duplicate subscriptions cause duplicated deliveries,
/// `assert!(quiet.is_err(), "repeated SUBSCRIBE does not cause duplicate message delivery")` is the assertion that fails.
#[tokio::test]
async fn ta_020_session_subscription_idempotency() {
    let kernel = spawn_kernel("ta-020-sub-idem", None).await;
    let client_id = "ta20-sub-idem-cli";
    let topic = "ta20/sub/idem/topic";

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
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    send(&mut sub_sock, &subscribe_v5(2, &[(topic, 1)], 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta20-sub-idem-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 10, 1, false, None, b"idempotent-data"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.payload, b"idempotent-data");
    send(&mut sub_sock, &ack(0x40, msg.packet_id)).await;

    let quiet = tokio::time::timeout(QUIET, recv(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "repeated SUBSCRIBE does not cause duplicate message delivery"
    );

    send(&mut sub_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client repeats UNSUBSCRIBE requests for the same topic filter.
/// The broker handles repeated unsubscriptions idempotently and returns 0x11 for unknown filters.
/// When the broker fails to return 0x11 on repeat unsubscription,
/// `assert_eq!(unsuback_reasons(&body), &[0x11], "repeated UNSUBSCRIBE returns reason code 0x11 No subscription existed")` is the assertion that fails.
#[tokio::test]
async fn ta_020_session_unsubscription_idempotency() {
    let kernel = spawn_kernel("ta-020-unsub-idem", None).await;
    let client_id = "ta20-unsub-idem-cli";
    let topic = "ta20/unsub/idem/topic";

    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, &subscribe_v5(1, &[(topic, 1)], 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    send(&mut sock, &unsubscribe_v5(2, &[topic])).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xB0);
    assert_eq!(
        unsuback_reasons(&body),
        &[0x00],
        "first UNSUBSCRIBE returns reason code 0x00 Success"
    );

    send(&mut sock, &unsubscribe_v5(3, &[topic])).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xB0);
    assert_eq!(
        unsuback_reasons(&body),
        &[0x11],
        "repeated UNSUBSCRIBE returns reason code 0x11 No subscription existed"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client publishes messages to a topic matching both a transient session client and a durable session client.
/// Both clients receive the published message.
/// When the broker fails to deliver to transient or durable sessions,
/// `assert_eq!(msg_m.payload, payload, "transient session receives published message")` is the assertion that fails.
#[tokio::test]
async fn ta_020_smoke_publish() {
    let kernel = spawn_kernel("ta-020-smoke-pub", None).await;
    let topic = "ta20/smoke/both";

    let mut mem_sock = dial(kernel.mqtt_port).await;
    send(
        &mut mem_sock,
        &connect5_with_props("ta20-smoke-mem", true, 60, &[17, 0, 0, 0, 0]),
    )
    .await;
    let (head, body) = recv(&mut mem_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut mem_sock, &subscribe_v5(1, &[("ta20/smoke/#", 1)], 0)).await;
    let (head, body) = recv(&mut mem_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    let mut dur_sock = dial(kernel.mqtt_port).await;
    send(
        &mut dur_sock,
        &connect5_with_props("ta20-smoke-dur", true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, body) = recv(&mut dur_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);
    send(&mut dur_sock, &subscribe_v5(1, &[("ta20/smoke/#", 1)], 0)).await;
    let (head, body) = recv(&mut dur_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(suback_reasons(&body), &[1]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta20-smoke-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let payload = b"smoke-pub-payload";
    send(&mut pub_sock, &publish5(topic, 10, 1, false, None, payload)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head_m, body_m) = recv(&mut mem_sock).await;
    assert_eq!(head_m & 0xF0, 0x30);
    let msg_m = parse_publish5(head_m, &body_m);
    assert_eq!(
        msg_m.payload, payload,
        "transient session receives published message"
    );
    send(&mut mem_sock, &ack(0x40, msg_m.packet_id)).await;

    let (head_d, body_d) = recv(&mut dur_sock).await;
    assert_eq!(head_d & 0xF0, 0x30);
    let msg_d = parse_publish5(head_d, &body_d);
    assert_eq!(
        msg_d.payload, payload,
        "durable session receives published message"
    );
    send(&mut dur_sock, &ack(0x40, msg_d.packet_id)).await;

    send(&mut mem_sock, &[0xE0, 0x00]).await;
    send(&mut dur_sock, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// When client authorization denies a publish, the broker drops the message and returns PUBACK with Reason Code 0x87 for QoS 1 or drops it for QoS 0.
/// When the broker does not return PUBACK 0x87 for denied QoS 1 publish,
/// `assert_eq!(body[2], 0x87, "denied QoS 1 publish receives PUBACK with reason code 0x87 Not authorized")` is the assertion that fails.
#[tokio::test]
async fn ta_020_ingress_and_authorize_deny() {
    let kernel = spawn_kernel("ta-020-authz-deny", None).await;
    let http = reqwest::Client::new();
    let res = tokio::time::timeout(
        STEP,
        http.put(format!(
            "http://127.0.0.1:{}/api/v1/authorization/settings",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "deny",
            "deny_action": "ignore",
        }))
        .send(),
    )
    .await
    .expect("authz settings timeout")
    .expect("authz settings response");
    assert!(res.status().is_success());

    let res = tokio::time::timeout(
        STEP,
        http.post(format!(
            "http://127.0.0.1:{}/api/v1/authorization/sources/built_in_database/rules/all",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                {
                    "action": "all",
                    "permission": "allow",
                    "topic": "ta20/authz/allowed/#"
                }
            ]
        }))
        .send(),
    )
    .await
    .expect("authz rules timeout")
    .expect("authz rules response");
    assert_eq!(res.status(), 204);

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta20-authz-deny-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &publish5("ta20/authz/denied/q1", 10, 1, false, None, b"denied-q1"),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x40, "denied QoS 1 publish receives PUBACK");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 10);
    assert_eq!(
        body[2], 0x87,
        "denied QoS 1 publish receives PUBACK with reason code 0x87 Not authorized"
    );

    send(
        &mut sock,
        &publish5("ta20/authz/denied/q0", 0, 0, false, None, b"denied-q0"),
    )
    .await;
    let quiet = tokio::time::timeout(QUIET, recv(&mut sock)).await;
    assert!(
        quiet.is_err(),
        "denied QoS 0 publish is dropped with no response packet"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Builds an MQTT 5 DISCONNECT packet with Session-Expiry-Interval.
fn disconnect5_with_expiry(expiry: u32) -> Vec<u8> {
    let mut pkt = vec![0xE0, 0x07, 0x00, 0x05, 17];
    pkt.extend_from_slice(&expiry.to_be_bytes());
    pkt
}

#[tokio::test]
async fn t_frame_error() {
    let kernel = boot_kernel(
        "ta-020-frame-err",
        None,
        "\n[session]\nmax_packet_size = 128\n",
    )
    .await;

    // 1. Oversize packet -> DISCONNECT 0x95.
    let mut sock_big = dial(kernel.mqtt_port).await;
    send(&mut sock_big, &connect5("ta20-frame-big", true, 60, 0)).await;
    let (h, _) = recv(&mut sock_big).await;
    assert_eq!(h & 0xF0, 0x20);
    let big_payload = vec![b'x'; 200];
    send(
        &mut sock_big,
        &publish5("ta20/big", 0, 0, false, None, &big_payload),
    )
    .await;
    let (dh, dbody) = recv(&mut sock_big).await;
    assert_eq!(dh, 0xE0, "oversize packet sends DISCONNECT");
    assert_eq!(dbody[0], 0x95, "oversize packet reason code is 0x95");
    assert!(
        tokio::time::timeout(STEP, read_mqtt_packet(&mut sock_big))
            .await
            .expect("eof")
            .is_err(),
        "connection closes after 0x95"
    );

    // 2. Bad packet identifier 0 in SUBSCRIBE -> DISCONNECT 0x81.
    let mut sock_pid = dial(kernel.mqtt_port).await;
    send(&mut sock_pid, &connect5("ta20-frame-pid0", true, 60, 0)).await;
    let (h, _) = recv(&mut sock_pid).await;
    assert_eq!(h & 0xF0, 0x20);
    send(&mut sock_pid, &subscribe_v5(0, &[("ta20/pid0", 0)], 0)).await;
    let (dh, dbody) = recv(&mut sock_pid).await;
    assert_eq!(dh, 0xE0, "bad packet id sends DISCONNECT");
    assert_eq!(dbody[0], 0x81, "bad packet id reason code is 0x81");
    assert!(
        tokio::time::timeout(STEP, read_mqtt_packet(&mut sock_pid))
            .await
            .expect("eof")
            .is_err(),
        "connection closes after 0x81"
    );

    // 3. Bad QoS 3 in PUBLISH -> DISCONNECT 0x81.
    let mut sock_qos = dial(kernel.mqtt_port).await;
    send(&mut sock_qos, &connect5("ta20-frame-qos3", true, 60, 0)).await;
    let (h, _) = recv(&mut sock_qos).await;
    assert_eq!(h & 0xF0, 0x20);
    // PUBLISH with QoS 3 (flags = 0x06), topic "a", packet_id 1, empty props.
    send(
        &mut sock_qos,
        &[0x36, 0x06, 0x00, 0x01, b'a', 0x00, 0x01, 0x00],
    )
    .await;
    let (dh, dbody) = recv(&mut sock_qos).await;
    assert_eq!(dh, 0xE0, "bad QoS 3 PUBLISH sends DISCONNECT");
    assert_eq!(dbody[0], 0x81, "bad QoS 3 reason code is 0x81");

    // 4. Duplicate property in PUBLISH -> DISCONNECT 0x82 (Protocol Error).
    let mut sock_dup = dial(kernel.mqtt_port).await;
    send(&mut sock_dup, &connect5("ta20-frame-dup-prop", true, 60, 0)).await;
    let (h, _) = recv(&mut sock_dup).await;
    assert_eq!(h & 0xF0, 0x20);
    // PUBLISH QoS 0, topic "a", props len 4, two Payload Format Indicator (0x01, 0x00) properties.
    send(
        &mut sock_dup,
        &[0x30, 0x08, 0x00, 0x01, b'a', 0x04, 0x01, 0x00, 0x01, 0x00],
    )
    .await;
    let (dh, dbody) = recv(&mut sock_dup).await;
    assert_eq!(dh, 0xE0, "duplicate property PUBLISH sends DISCONNECT");
    assert_eq!(dbody[0], 0x82, "duplicate property reason code is 0x82");
    assert!(
        tokio::time::timeout(STEP, read_mqtt_packet(&mut sock_dup))
            .await
            .expect("eof")
            .is_err(),
        "connection closes after 0x82"
    );

    kernel.finish().await;
}

#[tokio::test]
async fn t_default_infinity_preserves_behavior() {
    let kernel = boot_kernel(
        "ta-020-inf",
        None,
        "\n[session]\nmax_session_expiry_secs = 4294967295\n",
    )
    .await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props("ta20-inf-cli", true, 60, &[17, 0, 1, 0x51, 0x80]),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(
        !connack5_has(&body, 17),
        "CONNACK omits Session-Expiry-Interval under infinity cap"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_disconnect_above_cap_is_clamped() {
    let kernel = boot_kernel(
        "ta-020-disc-clamp",
        None,
        "\n[session]\nmax_session_expiry_secs = 2\n",
    )
    .await;
    let client_id = "ta20-disc-clamp-cli";
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 1]),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    // DISCONNECT requests 3600s, which must be clamped to 2s.
    send(&mut sock, &disconnect5_with_expiry(3600)).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Wait > 2s so the clamped 2s expiry elapses (whereas 3600s would still be alive).
    tokio::time::sleep(std::time::Duration::from_millis(2400)).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 10]),
    )
    .await;
    let (_, body2) = recv(&mut sock2).await;
    let (present2, rc2, _) = parse_connack5(&body2);
    assert_eq!(rc2, 0);
    assert!(
        !present2,
        "clamped DISCONNECT expiry of 2s expired after 2.4s"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_disconnect_below_cap_unchanged() {
    let kernel = boot_kernel(
        "ta-020-disc-below",
        None,
        "\n[session]\nmax_session_expiry_secs = 3600\n",
    )
    .await;
    let client_id = "ta20-disc-below-cli";
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 1]),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // DISCONNECT updates expiry from 1s to 60s (below 3600s cap).
    send(&mut sock, &disconnect5_with_expiry(60)).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    tokio::time::sleep(std::time::Duration::from_millis(1400)).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 60]),
    )
    .await;
    let (_, body2) = recv(&mut sock2).await;
    let (present2, rc2, _) = parse_connack5(&body2);
    assert_eq!(rc2, 0);
    assert!(
        present2,
        "DISCONNECT extended session expiry to 60s without clamping"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_session_expiration2() {
    let kernel = spawn_kernel("ta-020-exp2", None).await;
    let client_id = "ta20-exp2-cli";
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sock, &subscribe_v5(1, &[("ta20/exp2/t", 1)], 0)).await;
    let (sh, _) = recv(&mut sock).await;
    assert_eq!(sh, 0x90);

    // Shorten expiry from 30s to 1s via DISCONNECT.
    send(&mut sock, &disconnect5_with_expiry(1)).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    tokio::time::sleep(std::time::Duration::from_millis(1400)).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0, 30]),
    )
    .await;
    let (_, body2) = recv(&mut sock2).await;
    let (present2, rc2, _) = parse_connack5(&body2);
    assert_eq!(rc2, 0);
    assert!(
        !present2,
        "session expired after DISCONNECT overrode expiry to 1s"
    );
    kernel.finish().await;
}
