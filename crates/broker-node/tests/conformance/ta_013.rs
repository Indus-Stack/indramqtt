//! Conformance tests for core MQTT packet serialization and stream handling (part 13).
//!
//! Proves that the kernel listener validates MQTT frame structures,
//! subscription identifiers, and keepalive deadlines over real TCP sockets.

use super::support::*;

/// Standard test keepalive in seconds. Sockets stay open during test execution.
const KEEP_ALIVE_SECS: u16 = 60;

/// Keepalive interval for deadline tests in seconds.
const KA_SECS: u16 = 2;

/// Keepalive idle deadline duration (1.5 times keepalive interval).
const KA_DEADLINE: std::time::Duration = std::time::Duration::from_millis(3000);

/// Wait interval before sending wakeup publish to subscriber.
const WAKEUP_DELAY: std::time::Duration = std::time::Duration::from_millis(1000);

/// Erroneous deadline if message delivery resets keepalive.
const RESET_DEADLINE: std::time::Duration = std::time::Duration::from_millis(4000);

/// Timeout bound for observing socket closure before the reset deadline.
const CLOSE_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(2600);

/// Value for subscription identifier test.
const SUB_ID_VAL: u32 = 99;

/// An incoming QoS 2 PUBLISH packet with packet identifier 0 closes the socket.
/// When the broker accepts a QoS 2 PUBLISH with zero packet identifier,
/// `assert!(matches!(closed, Ok(Err(_))), "QoS 2 PUBLISH with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_013_qos2_publish_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-013-qos2-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "ta13-qos2-zero-cli", true, KEEP_ALIVE_SECS).await);

    // Fixed header 0x34 is PUBLISH QoS 2.
    let topic = "ta13/qos2/zero";
    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&0u16.to_be_bytes());
    rest.extend_from_slice(b"payload");

    let mut packet = vec![0x34];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "QoS 2 PUBLISH with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}

/// An incoming SUBSCRIBE packet with packet identifier 0 closes the socket.
/// When the broker accepts a SUBSCRIBE with zero packet identifier,
/// `assert!(matches!(closed, Ok(Err(_))), "SUBSCRIBE with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_013_subscribe_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-013-sub-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "ta13-sub-zero-cli", true, KEEP_ALIVE_SECS).await);

    // Fixed header 0x82 is SUBSCRIBE.
    let mut rest = Vec::new();
    rest.extend_from_slice(&0u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta13/sub/zero"));
    rest.push(0);

    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "SUBSCRIBE with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}

/// An MQTT 5.0 SUBSCRIBE packet carrying a Subscription Identifier property is accepted and acknowledged.
/// A message delivered on the matching subscription carries the subscription identifier.
/// When the broker does not carry the subscription identifier on delivery,
/// `assert_eq!(msg.sub_id, SUB_ID_VAL, "delivered message carries subscription identifier 99")` is the assertion that fails.
#[tokio::test]
async fn ta_013_subscribe_v5_with_subscription_id() {
    let kernel = spawn_kernel("ta-013-subid", None).await;
    let topic = "ta13/subid/topic";
    let mut sub_sock = dial(kernel.mqtt_port).await;

    send(
        &mut sub_sock,
        &connect5("ta13-subid-cli", true, KEEP_ALIVE_SECS, 0),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);

    send(&mut sub_sock, &subscribe_v5(22, &[(topic, 2)], SUB_ID_VAL)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(
        head, 0x90,
        "SUBSCRIBE with subscription identifier receives SUBACK"
    );
    assert_eq!(
        &body[..2],
        &[0x00, 22],
        "SUBACK packet identifier matches SUBSCRIBE"
    );
    assert_eq!(body[3], 2, "SUBACK returns granted QoS 2");

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5("ta13-subid-pub", true, KEEP_ALIVE_SECS, 0),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"sub-id-payload"),
    )
    .await;

    let (head, body) = recv(&mut sub_sock).await;
    let msg = parse_publish5(head, &body);
    assert_eq!(
        msg.sub_id, SUB_ID_VAL,
        "delivered message carries subscription identifier 99"
    );
    assert_eq!(msg.payload, b"sub-id-payload");

    kernel.finish().await;
}

/// An incoming UNSUBSCRIBE packet with packet identifier 0 closes the socket.
/// When the broker accepts an UNSUBSCRIBE with zero packet identifier,
/// `assert!(matches!(closed, Ok(Err(_))), "UNSUBSCRIBE with packet identifier 0 closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_013_unsubscribe_zero_packet_id_rejected() {
    let kernel = spawn_kernel("ta-013-unsub-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "ta13-unsub-zero-cli", true, KEEP_ALIVE_SECS).await);

    // Fixed header 0xA2 is UNSUBSCRIBE.
    let mut rest = Vec::new();
    rest.extend_from_slice(&0u16.to_be_bytes());
    rest.extend_from_slice(&mqtt_str("ta13/unsub/zero"));

    let mut packet = vec![0xA2];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "UNSUBSCRIBE with packet identifier 0 closes socket"
    );

    kernel.finish().await;
}

/// An MQTT 5.0 UNSUBSCRIBE packet carrying User-Property pairs is accepted and acknowledged.
/// When the broker rejects valid user properties in UNSUBSCRIBE,
/// `assert_eq!(head, 0xB0, "UNSUBSCRIBE v5 with user properties receives UNSUBACK")` is the assertion that fails.
#[tokio::test]
async fn ta_013_unsubscribe_v5_with_user_properties() {
    let kernel = spawn_kernel("ta-013-unsub-prop", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(
        &mut sock,
        &connect5("ta13-unsub-prop-cli", true, KEEP_ALIVE_SECS, 0),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0);

    let mut props = Vec::new();
    props.push(38); // User Property 0x26
    props.extend_from_slice(&mqtt_str("key"));
    props.extend_from_slice(&mqtt_str("val"));

    let mut rest = Vec::new();
    rest.extend_from_slice(&44u16.to_be_bytes());
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(&mqtt_str("ta13/unsub/prop"));

    let mut packet = vec![0xA2];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xB0,
        "UNSUBSCRIBE v5 with user properties receives UNSUBACK"
    );
    assert_eq!(
        &body[..2],
        &[0x00, 44],
        "UNSUBACK packet identifier matches UNSUBSCRIBE"
    );

    kernel.finish().await;
}

/// An incoming QoS 0 PUBLISH packet with the DUP flag set is rejected and closes the socket.
/// When the broker accepts a QoS 0 PUBLISH with DUP flag set,
/// `assert!(matches!(closed, Ok(Err(_))), "QoS 0 PUBLISH with DUP flag set closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_013_publish_with_dup_flag() {
    let kernel = spawn_kernel("ta-013-dup-flag", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "ta13-dup-cli", true, KEEP_ALIVE_SECS).await);

    // Fixed header 0x38: PUBLISH with DUP flag set (0x08) and QoS 0 (0x00).
    let topic = "ta13/dup/qos0";
    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(b"dup-payload");

    let mut packet = vec![0x38];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "QoS 0 PUBLISH with DUP flag set closes socket"
    );

    kernel.finish().await;
}

/// A message delivery to a subscribed client does not reset its keepalive idle deadline.
/// When message delivery erroneously resets the keepalive deadline,
/// `assert!(elapsed < RESET_DEADLINE, "socket closed before delivery-reset deadline")` is the assertion that fails.
#[tokio::test]
async fn ta_013_keepalive_deadline_from_last_packet() {
    let kernel = spawn_kernel("ta-013-keepalive-dl", None).await;
    let topic = "ta13/keepalive/delivery";
    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta13-ka-sub", true, KA_SECS).await);

    // Record baseline time right when subscriber sends its last packet.
    let t_last_packet = std::time::Instant::now();
    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    // Wait before sending wakeup publish to subscriber.
    tokio::time::sleep(WAKEUP_DELAY).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta13-ka-pub", true, KEEP_ALIVE_SECS).await);
    send(&mut pub_sock, &publish311(topic, 0, 0, false, b"wakeup")).await;

    // Subscriber receives the published message.
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x30);
    assert_eq!(parse_publish(head, &body).payload, b"wakeup");

    // The subscriber sends no further packets. Keepalive is 2s, so deadline is 3s from SUBSCRIBE.
    // Wait for the subscriber socket to close within CLOSE_WAIT_TIMEOUT.
    // If delivery reset keepalive, the socket would remain open until 4s from SUBSCRIBE,
    // so this wait would time out and fail.
    let closed = tokio::time::timeout(CLOSE_WAIT_TIMEOUT, read_mqtt_packet(&mut sub)).await;
    let elapsed = t_last_packet.elapsed();
    assert!(
        matches!(closed, Ok(Err(_))),
        "subscriber socket closes at keepalive deadline despite message delivery"
    );
    assert!(
        elapsed >= KA_DEADLINE,
        "socket stayed open until keepalive deadline"
    );
    assert!(
        elapsed < RESET_DEADLINE,
        "socket closed before delivery-reset deadline"
    );

    kernel.finish().await;
}
