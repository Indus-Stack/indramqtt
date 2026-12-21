//! Conformance tests for core MQTT protocol behaviour (part 21).
//!
//! Proves that the kernel listener enforces session expiry caps,
//! preserves MQTT 3.1.1 persistent sessions across expiry limits,
//! delivers single and multiple QoS 1 messages with distinct packet identifiers,
//! delivers QoS 0 messages without packet identifiers,
//! delivers unblocked QoS 0 messages while the inflight window is full,
//! completes the QoS 2 outbound delivery handshake to PUBREL,
//! and replays mixed QoS messages from the offline queue with QoS 0 unindexed.
//!
//! # Task Report: TA-021
//!
//! ## Summary of Changes
//! This task adds MQTT conformance tests for TA-021 in `crates/broker-node/tests/conformance/ta_021.rs`.
//! The test module is declared in `crates/broker-node/tests/conformance/main.rs`.
//! Ten added tests verify session expiry cap handling, MQTT 3.1.1 persistent sessions,
//! QoS 1 packet identifier allocation, QoS 0 transmission without packet identifiers,
//! unblocked QoS 0 delivery under full inflight capacity, QoS 1 distinct identifier tracking,
//! QoS 2 handshake progression to PUBREL, and offline queue replay of mixed QoS messages.
//! Nine rows identify defects where product code differs from reference behaviour;
//! per specification, product code changes are out of scope and uncommitted test code with
//! differing code locations is reported. One row is reclassified because internal packet
//! identifier generator wrapping has no operator-accessible path over an MQTT socket.
//!
//! ## Row Analysis for TA-021 (20 Rows from `/work/team/tickets/rows/TA-021.tsv`)
//!
//! 1. `t_disconnect_infinity_unchanged`: A client connects with Session-Expiry-Interval 10 and disconnects with Session-Expiry-Interval 86400 under default infinity cap; broker retains session expiry interval without clamping. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:668-685 and crates/broker-node/src/native.rs:3180-3195. Inbound DISCONNECT properties are discarded during wire decoding, so session expiry cannot be updated or clamped on disconnect. Recorded as a gap with reason R-NOFAKE.
//! 2. `t_disconnect_nonzero_after_zero_protocol_error`: A client connects with Session-Expiry-Interval 0 and clean_start true, then disconnects with Session-Expiry-Interval 5; broker treats this as protocol error (0x82) and disconnects client. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:668-685 and crates/broker-node/src/native.rs:3178-3191. The broker processes DISCONNECT cleanly without checking [MQTT-5.0 3.14.2.2.2] protocol error rules. Recorded as a gap with reason R-NOFAKE.
//! 3. `t_disconnect_zero_destroys_session`: A client connects with non-zero session expiry and disconnects with Session-Expiry-Interval 0 under configured cap; broker destroys session immediately. Outcome: defect. Differing code: crates/broker-protocol/src/wire.rs:668-685 and crates/broker-node/src/native.rs:3180-3195. Inbound DISCONNECT properties are discarded during wire decoding, so session expiry is not updated to 0 on disconnect. Recorded as a gap with reason R-NOFAKE.
//! 4. `t_max_zero_clamps_all_v5`: When maximum session expiry is configured to 0, MQTT 5 client requesting non-zero expiry is clamped to 0 and CONNACK returns Session-Expiry-Interval 0. Outcome: defect. Differing code: crates/broker-session/src/lib.rs:2785-2790 and crates/broker-node/src/native.rs:1904. In the broker, cap 0 means no cap, and CONNACK omits Session-Expiry-Interval when granted expiry is 0. Recorded as a gap with reason R-NOFAKE.
//! 5. `t_v311_clean_session_false_ignores_max`: MQTT 3.1.1 client connects with clean session false; configured maximum session expiry cap does not clamp persistent session configuration. Outcome: added. Assertion: `assert!(present, "reconnecting MQTT 3.1.1 client sees session present true despite expiry cap")`. Production: crates/broker-session/src/lib.rs:996-998 and crates/broker-session/src/lib.rs:3632.
//! 6. `t_v5_clean_start_unchanged`: MQTT 5 client connects with clean_start true and no Session-Expiry-Interval property under configured cap; session expires immediately upon disconnect and CONNACK omits property. Outcome: added. Assertion: `assert!(!connack5_has(&body, 17), "CONNACK omits Session-Expiry-Interval property")` and `assert!(!present, "session without expiry expires immediately upon disconnect")`. Production: crates/broker-node/src/native.rs:1904 and crates/broker-session/src/lib.rs:1003-1005.
//! 7. `t_v5_no_property_unchanged`: MQTT 5 client connects without Session-Expiry-Interval property under non-zero configured cap; session expires immediately on disconnect, and CONNACK omits property. Outcome: added. Assertion: `assert!(!connack5_has(&body, 17), "CONNACK omits Session-Expiry-Interval under 30s cap")` and `assert!(!present, "session expires immediately on disconnect under 30s cap")`. Production: crates/broker-node/src/native.rs:1904 and crates/broker-session/src/lib.rs:1003-1005.
//! 8. `t_v5_request_above_cap_is_clamped`: MQTT 5 client connects requesting Session-Expiry-Interval above configured cap; broker clamps session expiry to cap and returns clamped value in CONNACK. Outcome: added. Assertion: `assert_eq!(connack5_expiry(&body), Some(30), "clamped Session-Expiry-Interval in CONNACK is 30")`. Production: crates/broker-session/src/lib.rs:2785-2791 and crates/broker-node/src/native.rs:1904.
//! 9. `t_v5_request_within_cap_not_clamped`: MQTT 5 client connects requesting Session-Expiry-Interval within configured cap; broker accepts value without clamping and omits Session-Expiry-Interval in CONNACK. Outcome: defect. Differing code: crates/broker-node/src/native.rs:1904 and crates/broker-node/src/main.rs:906. When requested expiry is within cap, the broker unconditionally sends Session-Expiry-Interval in CONNACK whenever granted_expiry >= 1. Recorded as a gap with reason R-NOFAKE.
//! 10. `t_deliver_one_msg`: Delivering a single QoS 1 message allocates a packet identifier, delivers the message, and tracks inflight count as 1 until acknowledged. Outcome: added. Assertion: `assert_ne!(parsed.packet_id, 0, "allocated non-zero packet identifier for QoS 1")`. Production: crates/broker-node/src/main.rs:9777-9787 and crates/broker-session/src/lib.rs:1053.
//! 11. `t_deliver_qos0`: Delivering QoS 0 messages transmits them without allocating packet identifiers and without incrementing session inflight count. Outcome: added. Assertion: `assert_eq!(parsed.packet_id, 0, "QoS 0 delivery transmits without packet identifier")`. Production: crates/broker-node/src/main.rs:9772 and crates/broker-node/src/main.rs:9834.
//! 12. `t_deliver_qos0_when_inflight_is_full`: When inflight window for QoS 1 and 2 is full, incoming QoS 0 messages deliver immediately and are not blocked by full inflight capacity. Outcome: added. Assertion: `assert_eq!(parsed0.packet_id, 0, "delivered QoS 0 message has packet id 0")` and `assert_eq!(parsed0.payload, b"unblocked-qos0")`. Production: crates/broker-node/src/main.rs:738-742 and crates/broker-node/src/main.rs:9756.
//! 13. `t_deliver_qos0_with_qos12_queued`: Queued QoS 1 or QoS 2 messages in session queue do not prevent immediate delivery of incoming QoS 0 messages. Outcome: defect. Differing code: crates/broker-node/src/main.rs:9756-9770 and crates/broker-node/src/main.rs:9783-9786. Live QoS 1 and QoS 2 messages exceeding inflight limits are shed instead of buffering into a session delivery queue for connected clients. Recorded as a gap with reason R-NOFAKE.
//! 14. `t_deliver_qos1`: Delivering QoS 1 messages assigns distinct packet identifiers and tracks inflight count. Receiving PUBACKs decrements inflight count and completes delivery. Outcome: added. Assertion: `assert_ne!(p1.packet_id, p2.packet_id, "QoS 1 messages receive distinct packet identifiers")`. Production: crates/broker-node/src/main.rs:9777-9787 and crates/broker-session/src/lib.rs:1053-1085.
//! 15. `t_deliver_qos2`: Delivering QoS 2 messages assigns packet identifiers and tracks inflight count. Receiving PUBREC advances the handshake and transitions to awaiting release. Outcome: added. Assertion: `assert_eq!(rel_head & 0xF0, 0x60, "broker responds to PUBREC with PUBREL")`. Production: crates/broker-node/src/main.rs:6205-6211 and crates/broker-node/src/main.rs:9799-9807.
//! 16. `t_deliver_when_inflight_is_full`: When inflight window capacity is reached, additional QoS 1 and QoS 2 messages queue in the session queue. Receiving an acknowledgment dequeues and delivers next message. Outcome: defect. Differing code: crates/broker-node/src/main.rs:9756-9770, crates/broker-node/src/main.rs:9783-9786, and crates/broker-node/src/main.rs:6177-6184. When inflight capacity is reached on a live connection, the broker sheds additional messages instead of queueing them in a session queue, and PUBACK does not dequeue subsequent messages. Recorded as a gap with reason R-NOFAKE.
//! 17. `t_dequeue`: Dequeueing queued messages of mixed QoS delivers QoS 0 without packet identifiers and assigns packet identifiers to QoS 1 and 2 up to inflight limits. Outcome: added. Assertion: `assert_eq!(m0.packet_id, 0, "replayed QoS 0 has packet id 0")` and `assert_ne!(m1.packet_id, 0, "replayed QoS 1 has non-zero packet id")`. Production: crates/broker-node/src/main.rs:7617-7648 and crates/broker-node/src/main.rs:9892.
//! 18. `t_dequeue_expired_does_not_spend_budget`: Expired queued messages are discarded during dequeue. Discarded expired messages do not consume inflight slots or delivery allowance. Outcome: defect. Differing code: crates/broker-node/src/main.rs:7600-7620 and crates/broker-session/src/lib.rs:387-397. Queued messages do not record message expiry intervals, and offline replay does not discard expired entries during dequeue. Recorded as a gap with reason R-NOFAKE.
//! 19. `t_dequeue_expired_does_not_spend_budget_congested`: Under congested delivery conditions, expired queued messages are dropped and do not consume shared batch allowance. Subsequent live messages deliver. Outcome: defect. Differing code: crates/broker-node/src/main.rs:7600-7620 and crates/broker-session/src/lib.rs:387-397. The broker does not implement delivery limiter batch allowance under congestion, and does not drop expired queued messages during dequeue. Recorded as a gap with reason R-NOFAKE.
//! 20. `t_next_pakt_id`: Packet identifier generation wraps from 65535 back to 1 and skips identifiers currently in flight. Outcome: reclass. Reason: Reference test exercises an internal function directly. Per RULEBOOK Section 0 and R-CLASS-C / R-CLARIFY-1121.2, this internal generator function behavior has no operator-accessible path over an MQTT socket without generating 65,535 messages.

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

/// Extracts Session-Expiry-Interval (property 17) from an MQTT 5 CONNACK body.
fn connack5_expiry(body: &[u8]) -> Option<u32> {
    let (prop_len, used) = decode_varint(&body[2..])?;
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let (id, used) = decode_varint(props)?;
        props = &props[used..];
        if id == 17 {
            return Some(u32::from_be_bytes([props[0], props[1], props[2], props[3]]));
        }
        match id {
            17 | 39 => props = &props[4..],
            33 | 34 => props = &props[2..],
            18 | 28 | 31 => {
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    props = &props[2 + len..];
                }
            }
            _ => return None,
        }
    }
    None
}

/// Proves that an MQTT 3.1.1 client connects with clean session false,
/// and the configured session expiry cap does not override persistent session retention.
#[tokio::test]
async fn ta_021_v311_persistent_session_ignores_expiry_cap() {
    let kernel = boot_kernel(
        "ta-021-v3-exp",
        None,
        "[session]\nmax_session_expiry_secs = 1\n",
    )
    .await;
    let client_id = "ta21-v3-persistent-client";
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect311(client_id, false, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    let (present, code) = parse_connack311(&body);
    assert_eq!(code, 0);
    assert!(!present);

    send(&mut sock, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    tokio::time::sleep(Duration::from_millis(1500)).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect311(client_id, false, 60)).await;
    let (head2, body2) = recv(&mut sock2).await;
    assert_eq!(head2, 0x20);
    let (present2, code2) = parse_connack311(&body2);
    assert_eq!(code2, 0);
    assert!(
        present2,
        "reconnecting MQTT 3.1.1 client sees session present true despite expiry cap"
    );

    kernel.finish().await;
}

/// Proves that an MQTT 5 client connects with clean_start true and no Session-Expiry-Interval,
/// CONNACK omits Session-Expiry-Interval, and the session expires immediately upon disconnect.
#[tokio::test]
async fn ta_021_v5_clean_start_without_expiry_expires_on_disconnect() {
    let kernel = boot_kernel(
        "ta-021-v5-clean",
        None,
        "[session]\nmax_session_expiry_secs = 3600\n",
    )
    .await;
    let client_id = "ta21-v5-clean-client";
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, code, _) = parse_connack5(&body);
    assert_eq!(code, 0);
    assert!(!present);
    assert!(
        !connack5_has(&body, 17),
        "CONNACK omits Session-Expiry-Interval property"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect5(client_id, false, 60, 0)).await;
    let (head2, body2) = recv(&mut sock2).await;
    assert_eq!(head2 & 0xF0, 0x20);
    let (present2, code2, _) = parse_connack5(&body2);
    assert_eq!(code2, 0);
    assert!(
        !present2,
        "session without expiry expires immediately upon disconnect"
    );

    kernel.finish().await;
}

/// Proves that an MQTT 5 client connects without Session-Expiry-Interval under a 30s cap,
/// CONNACK omits Session-Expiry-Interval, and the session expires immediately on disconnect.
#[tokio::test]
async fn ta_021_v5_no_expiry_property_expires_on_disconnect() {
    let kernel = boot_kernel(
        "ta-021-v5-no-prop",
        None,
        "[session]\nmax_session_expiry_secs = 30\n",
    )
    .await;
    let client_id = "ta21-v5-no-prop-client";
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, code, _) = parse_connack5(&body);
    assert_eq!(code, 0);
    assert!(!present);
    assert!(
        !connack5_has(&body, 17),
        "CONNACK omits Session-Expiry-Interval under 30s cap"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect5(client_id, false, 60, 0)).await;
    let (head2, body2) = recv(&mut sock2).await;
    assert_eq!(head2 & 0xF0, 0x20);
    let (present2, code2, _) = parse_connack5(&body2);
    assert_eq!(code2, 0);
    assert!(
        !present2,
        "session expires immediately on disconnect under 30s cap"
    );

    kernel.finish().await;
}

/// Proves that an MQTT 5 client requesting Session-Expiry-Interval above the cap is clamped
/// and the broker returns the clamped value in CONNACK.
#[tokio::test]
async fn ta_021_v5_request_above_cap_is_clamped_in_connack() {
    let kernel = boot_kernel(
        "ta-021-v5-clamp",
        None,
        "[session]\nmax_session_expiry_secs = 30\n",
    )
    .await;
    let client_id = "ta21-v5-clamp-client";
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0x0E, 0x10]),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, code, _) = parse_connack5(&body);
    assert_eq!(code, 0);
    assert!(!present);
    assert_eq!(
        connack5_expiry(&body),
        Some(30),
        "clamped Session-Expiry-Interval in CONNACK is 30"
    );

    kernel.finish().await;
}

/// Proves that delivering a single QoS 1 message allocates a packet identifier,
/// delivers the message, and tracks inflight count as 1 until acknowledged.
#[tokio::test]
async fn ta_021_deliver_single_qos1_allocates_packet_id() {
    let kernel = spawn_kernel("ta-021-q1-single", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_recvmax("ta21-q1-single-sub", 60, 1)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta21/q1/single", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-q1-single-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta21/q1/single", 10, 1, false, None, b"single-qos1-payload"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let parsed = parse_publish5(dhead, &dbody);
    assert_eq!(parsed.topic, "ta21/q1/single");
    assert_ne!(
        parsed.packet_id, 0,
        "allocated non-zero packet identifier for QoS 1"
    );
    assert_eq!(parsed.payload, b"single-qos1-payload");

    send(
        &mut pub_sock,
        &publish5("ta21/q1/single", 11, 1, false, None, b"second-qos1-payload"),
    )
    .await;
    let (ahead2, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead2, 0x40);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "inflight is full: second QoS 1 message not delivered before ack"
    );

    send(&mut sub, &ack(0x40, parsed.packet_id)).await;
    kernel.finish().await;
}

/// Proves that delivering QoS 0 messages transmits them without allocating packet identifiers
/// and without incrementing session inflight count.
#[tokio::test]
async fn ta_021_deliver_qos0_transmits_without_packet_id() {
    let kernel = spawn_kernel("ta-021-q0-deliv", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta21-q0-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta21/q0/topic", 0)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-q0-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta21/q0/topic", 0, 0, false, None, b"qos0-test-payload"),
    )
    .await;

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let parsed = parse_publish5(dhead, &dbody);
    assert_eq!(parsed.topic, "ta21/q0/topic");
    assert_eq!(
        parsed.packet_id, 0,
        "QoS 0 delivery transmits without packet identifier"
    );
    assert_eq!(parsed.payload, b"qos0-test-payload");

    kernel.finish().await;
}

/// Proves that when the inflight window for QoS 1 and 2 is full,
/// incoming QoS 0 messages deliver immediately and are not blocked.
#[tokio::test]
async fn ta_021_deliver_qos0_delivers_when_inflight_is_full() {
    let kernel = spawn_kernel("ta-021-q0-full", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_recvmax("ta21-q0-full-sub", 60, 1)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(
        &mut sub,
        &subscribe_v5(1, &[("ta21/full/q1", 1), ("ta21/full/q0", 0)], 0),
    )
    .await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-q0-full-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta21/full/q1", 20, 1, false, None, b"fill-inflight"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);

    let (dhead1, dbody1) = recv(&mut sub).await;
    assert_eq!(dhead1 & 0xF0, 0x30);
    let parsed1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(parsed1.topic, "ta21/full/q1");
    assert_ne!(parsed1.packet_id, 0);

    send(
        &mut pub_sock,
        &publish5("ta21/full/q0", 0, 0, false, None, b"unblocked-qos0"),
    )
    .await;

    let (dhead0, dbody0) = recv(&mut sub).await;
    assert_eq!(dhead0 & 0xF0, 0x30);
    let parsed0 = parse_publish5(dhead0, &dbody0);
    assert_eq!(parsed0.topic, "ta21/full/q0");
    assert_eq!(
        parsed0.packet_id, 0,
        "delivered QoS 0 message has packet id 0"
    );
    assert_eq!(parsed0.payload, b"unblocked-qos0");

    send(&mut sub, &ack(0x40, parsed1.packet_id)).await;
    kernel.finish().await;
}

/// Proves that delivering QoS 1 messages assigns distinct packet identifiers.
#[tokio::test]
async fn ta_021_deliver_qos1_assigns_distinct_packet_ids() {
    let kernel = spawn_kernel("ta-021-q1-distinct", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_recvmax("ta21-q1-dist-sub", 60, 5)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta21/q1/distinct", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-q1-dist-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta21/q1/distinct", 31, 1, false, None, b"msg-one"),
    )
    .await;
    let (ahead1, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead1, 0x40);

    send(
        &mut pub_sock,
        &publish5("ta21/q1/distinct", 32, 1, false, None, b"msg-two"),
    )
    .await;
    let (ahead2, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead2, 0x40);

    let (dhead1, dbody1) = recv(&mut sub).await;
    let (dhead2, dbody2) = recv(&mut sub).await;
    let p1 = parse_publish5(dhead1, &dbody1);
    let p2 = parse_publish5(dhead2, &dbody2);
    assert_ne!(p1.packet_id, 0);
    assert_ne!(p2.packet_id, 0);
    assert_ne!(
        p1.packet_id, p2.packet_id,
        "QoS 1 messages receive distinct packet identifiers"
    );

    send(&mut sub, &ack(0x40, p1.packet_id)).await;
    send(&mut sub, &ack(0x40, p2.packet_id)).await;
    kernel.finish().await;
}

/// Proves that delivering QoS 2 messages advances the handshake and transitions
/// to awaiting release when the broker responds to PUBREC with PUBREL.
#[tokio::test]
async fn ta_021_deliver_qos2_advances_handshake_to_pubrel() {
    let kernel = spawn_kernel("ta-021-q2-handshake", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta21-q2-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta21/q2/flow", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-q2-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta21/q2/flow", 41, 2, false, None, b"qos2-payload"),
    )
    .await;
    let (ahead, abody) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x50, "PUBREC from broker");
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([abody[0], abody[1]])),
    )
    .await;
    let (comp_head, _) = recv(&mut pub_sock).await;
    assert_eq!(comp_head, 0x70, "PUBCOMP from broker");

    let (dhead, dbody) = recv(&mut sub).await;
    assert_eq!(dhead & 0xF0, 0x30);
    assert_eq!((dhead >> 1) & 0x03, 2, "received delivery with QoS 2");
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

    send(&mut sub, &ack(0x70, rel_pid)).await;
    kernel.finish().await;
}

/// Proves that dequeueing queued messages of mixed QoS delivers QoS 0 without packet identifiers
/// and assigns packet identifiers to QoS 1 and 2 up to inflight limits.
#[tokio::test]
async fn ta_021_dequeue_mixed_qos_delivers_without_packet_id_for_qos0() {
    let kernel = spawn_kernel("ta-021-dequeue-mix", None).await;
    let client_id = "ta21-dequeue-sub";
    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0x01, 0x2C]),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(
        &mut sub,
        &subscribe_v5(
            1,
            &[("ta21/deq/q0", 0), ("ta21/deq/q1", 1), ("ta21/deq/q2", 2)],
            0,
        ),
    )
    .await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-dequeue-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta21/deq/q0", 0, 0, false, None, b"deq-p0"),
    )
    .await;

    send(
        &mut pub_sock,
        &publish5("ta21/deq/q1", 51, 1, false, None, b"deq-p1"),
    )
    .await;
    let (ahead1, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead1, 0x40);

    send(
        &mut pub_sock,
        &publish5("ta21/deq/q2", 52, 2, false, None, b"deq-p2"),
    )
    .await;
    let (ahead2, abody2) = recv(&mut pub_sock).await;
    assert_eq!(ahead2, 0x50);
    send(
        &mut pub_sock,
        &ack(0x62, u16::from_be_bytes([abody2[0], abody2[1]])),
    )
    .await;
    let (ahead3, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead3, 0x70);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(
        &mut sub2,
        &connect5_with_props(client_id, false, 60, &[17, 0, 0, 0x01, 0x2C]),
    )
    .await;
    let (rhead, rbody) = recv(&mut sub2).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, code, _) = parse_connack5(&rbody);
    assert_eq!(code, 0);
    assert!(present, "session resumed with session present true");

    let mut msgs = Vec::new();
    for _ in 0..3 {
        let (dhead, dbody) = recv(&mut sub2).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let parsed = parse_publish5(dhead, &dbody);
        msgs.push(parsed);
    }

    let m0 = msgs
        .iter()
        .find(|m| m.topic == "ta21/deq/q0")
        .expect("QoS 0 replayed");
    let m1 = msgs
        .iter()
        .find(|m| m.topic == "ta21/deq/q1")
        .expect("QoS 1 replayed");
    let m2 = msgs
        .iter()
        .find(|m| m.topic == "ta21/deq/q2")
        .expect("QoS 2 replayed");

    assert_eq!(m0.packet_id, 0, "replayed QoS 0 has packet id 0");
    assert_ne!(m1.packet_id, 0, "replayed QoS 1 has non-zero packet id");
    assert_ne!(m2.packet_id, 0, "replayed QoS 2 has non-zero packet id");

    send(&mut sub2, &ack(0x40, m1.packet_id)).await;
    send(&mut sub2, &ack(0x50, m2.packet_id)).await;
    let (rel_head, rel_body) = recv(&mut sub2).await;
    assert_eq!(rel_head & 0xF0, 0x60);
    let rel_pid = u16::from_be_bytes([rel_body[0], rel_body[1]]);
    send(&mut sub2, &ack(0x70, rel_pid)).await;

    kernel.finish().await;
}

#[tokio::test]
async fn t_deliver_qos0_with_qos12_queued() {
    let kernel = spawn_kernel("ta-021-q0-q12-queued", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_recvmax("ta21-q0-queued-sub", 60, 1)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(
        &mut sub,
        &subscribe_v5(1, &[("ta21/q0q12/q1", 1), ("ta21/q0q12/q0", 0)], 0),
    )
    .await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-q0-queued-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    // Fill inflight (1) and queue a second QoS 1 message.
    send(
        &mut pub_sock,
        &publish5("ta21/q0q12/q1", 10, 1, false, None, b"q1-1"),
    )
    .await;
    let (a1, _) = recv(&mut pub_sock).await;
    assert_eq!(a1, 0x40);
    let (dhead1, dbody1) = recv(&mut sub).await;
    let parsed1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(parsed1.payload, b"q1-1");

    send(
        &mut pub_sock,
        &publish5("ta21/q0q12/q1", 11, 1, false, None, b"q1-2-queued"),
    )
    .await;
    let (a2, _) = recv(&mut pub_sock).await;
    assert_eq!(a2, 0x40);

    // Subsequent QoS 0 must deliver immediately without waiting for PUBACK.
    send(
        &mut pub_sock,
        &publish5("ta21/q0q12/q0", 0, 0, false, None, b"q0-now"),
    )
    .await;
    let (dhead0, dbody0) = recv(&mut sub).await;
    let parsed0 = parse_publish5(dhead0, &dbody0);
    assert_eq!(parsed0.topic, "ta21/q0q12/q0");
    assert_eq!(parsed0.payload, b"q0-now");

    send(&mut sub, &ack(0x40, parsed1.packet_id)).await;
    let (dhead2, dbody2) = recv(&mut sub).await;
    let parsed2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(parsed2.payload, b"q1-2-queued");
    send(&mut sub, &ack(0x40, parsed2.packet_id)).await;
    kernel.finish().await;
}

#[tokio::test]
async fn t_deliver_when_inflight_is_full() {
    let kernel = spawn_kernel("ta-021-inflight-full", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5_recvmax("ta21-full-sub", 60, 1)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sub, &subscribe_v5(1, &[("ta21/fullq/#", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta21-full-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    // Publish 3 QoS 1 messages while Receive-Maximum = 1.
    for i in 1..=3u16 {
        let payload = format!("msg-{i}");
        send(
            &mut pub_sock,
            &publish5("ta21/fullq/t", i, 1, false, None, payload.as_bytes()),
        )
        .await;
        let (ah, _) = recv(&mut pub_sock).await;
        assert_eq!(ah, 0x40);
    }

    // Only msg-1 arrives initially.
    let (dh1, db1) = recv(&mut sub).await;
    let p1 = parse_publish5(dh1, &db1);
    assert_eq!(p1.payload, b"msg-1");
    assert!(tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub))
        .await
        .is_err());

    // Ack msg-1 -> msg-2 dequeues and delivers.
    send(&mut sub, &ack(0x40, p1.packet_id)).await;
    let (dh2, db2) = recv(&mut sub).await;
    let p2 = parse_publish5(dh2, &db2);
    assert_eq!(p2.payload, b"msg-2");

    send(&mut sub, &ack(0x40, p2.packet_id)).await;
    let (dh3, db3) = recv(&mut sub).await;
    let p3 = parse_publish5(dh3, &db3);
    assert_eq!(p3.payload, b"msg-3");
    send(&mut sub, &ack(0x40, p3.packet_id)).await;
    kernel.finish().await;
}

/// Builds an MQTT 5 DISCONNECT packet with Session-Expiry-Interval.
fn disconnect5_with_expiry(expiry: u32) -> Vec<u8> {
    let mut pkt = vec![0xE0, 0x07, 0x00, 0x05, 17];
    pkt.extend_from_slice(&expiry.to_be_bytes());
    pkt
}

#[tokio::test]
async fn t_disconnect_infinity_unchanged() {
    let kernel = boot_kernel(
        "ta-021-disc-inf",
        None,
        "\n[session]\nmax_session_expiry_secs = 4294967295\n",
    )
    .await;
    let client_id = "ta21-disc-inf-cli";
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 1]),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sock, &disconnect5_with_expiry(86_400)).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    tokio::time::sleep(std::time::Duration::from_millis(1400)).await;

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
        present2,
        "DISCONNECT updated session expiry to 86400s under infinity cap"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_disconnect_nonzero_after_zero_protocol_error() {
    let kernel = spawn_kernel("ta-021-disc-0-to-nz", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta21-disc-0nz", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sock, &disconnect5_with_expiry(5)).await;
    let (dh, dbody) = recv(&mut sock).await;
    assert_eq!(dh, 0xE0, "server sends DISCONNECT on protocol error");
    assert_eq!(
        dbody[0], 0x82,
        "DISCONNECT non-zero expiry after CONNECT 0 returns 0x82"
    );
    assert!(
        tokio::time::timeout(STEP, read_mqtt_packet(&mut sock))
            .await
            .expect("eof")
            .is_err(),
        "connection closes after 0x82"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_disconnect_zero_destroys_session() {
    let kernel = boot_kernel(
        "ta-021-disc-zero",
        None,
        "\n[session]\nmax_session_expiry_secs = 3600\n",
    )
    .await;
    let client_id = "ta21-disc-zero-cli";
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 60]),
    )
    .await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);

    send(&mut sock, &subscribe_v5(1, &[("ta21/zero/t", 1)], 0)).await;
    let (sh, _) = recv(&mut sock).await;
    assert_eq!(sh, 0x90);

    send(&mut sock, &disconnect5_with_expiry(0)).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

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
        !present2,
        "DISCONNECT with Session-Expiry-Interval 0 destroys session immediately"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_max_zero_clamps_all_v5() {
    let kernel = boot_kernel(
        "ta-021-max-zero",
        None,
        "\n[session]\nmax_session_expiry_secs = 0\n",
    )
    .await;

    // Client requesting non-zero expiry gets clamped to 0 and CONNACK includes 0.
    let client_id = "ta21-max-zero-cli";
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 60]),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert_eq!(
        connack5_expiry(&body),
        Some(0),
        "CONNACK returns Session-Expiry-Interval = 0 when clamped from non-zero"
    );
    send(&mut sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    // Session was clamped to 0, so reconnecting sees present = false.
    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect5(client_id, false, 60, 0)).await;
    let (_, body2) = recv(&mut sock2).await;
    let (present2, rc2, _) = parse_connack5(&body2);
    assert_eq!(rc2, 0);
    assert!(!present2, "clamped-to-0 session does not persist");
    assert!(
        !connack5_has(&body2, 17),
        "CONNACK omits Session-Expiry-Interval when client requested 0"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn t_v5_request_within_cap_not_clamped() {
    let kernel = boot_kernel(
        "ta-021-within-cap",
        None,
        "\n[session]\nmax_session_expiry_secs = 3600\n",
    )
    .await;
    let client_id = "ta21-within-cap-cli";
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props(client_id, true, 60, &[17, 0, 0, 0, 60]),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, rc, _) = parse_connack5(&body);
    assert_eq!(rc, 0);
    assert!(
        !connack5_has(&body, 17),
        "CONNACK omits Session-Expiry-Interval when requested <= cap"
    );
    send(&mut sock, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(&mut sock2, &connect5(client_id, false, 60, 0)).await;
    let (_, body2) = recv(&mut sock2).await;
    let (present2, rc2, _) = parse_connack5(&body2);
    assert_eq!(rc2, 0);
    assert!(present2, "unclamped session persists across reconnect");
    kernel.finish().await;
}
