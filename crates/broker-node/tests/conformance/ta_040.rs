//! Conformance tests for basic MQTT behaviours (part 40).
//!
//! Proves client takeover behaviour for MQTT 3.1.1 and MQTT 5,
//! keep-alive acceptance without server override, outbound maximum packet
//! size enforcement, own client identifier handling, and MQTT 5 session
//! expiry interval zero, maximum, and server-capped override over real TCP
//! sockets.

use super::support::*;

fn connack5_u32_prop(body: &[u8], prop_id: usize) -> Option<u32> {
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let (id, used) = decode_varint(props).expect("property id");
        props = &props[used..];
        if id == prop_id {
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
            _ => panic!("unexpected CONNACK property {id}"),
        }
    }
    None
}

/// Proves that an MQTT 3.1.1 client takeover closes the old socket without
/// sending a DISCONNECT packet while keeping the new connection open.
/// When the broker fails to close the old connection or sends a DISCONNECT,
/// `assert!(matches!(closed, Ok(Err(_))))` is the assertion that fails.
#[tokio::test]
async fn ta_040_client_takeover_mqtt3() {
    let kernel = spawn_kernel("ta-040-takeover-v4", None).await;
    let client_id = "ta40-takeover-v4";

    let mut first = dial(kernel.mqtt_port).await;
    send(&mut first, &connect311(client_id, true, 60)).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let mut second = dial(kernel.mqtt_port).await;
    send(&mut second, &connect311(client_id, true, 60)).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut first)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "old MQTT 3.1.1 connection must close without a DISCONNECT packet"
    );

    send(&mut second, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head, 0xD0);
    assert!(body.is_empty());
    kernel.finish().await;
}

/// Proves that an MQTT 5 client takeover sends DISCONNECT with reason code
/// 0x8E (Session Taken Over) to the old connection and closes it while
/// keeping the new connection open.
/// When the broker omits DISCONNECT 0x8E on takeover,
/// `assert_eq!(body.first().copied(), Some(0x8E))` is the assertion that fails.
#[tokio::test]
async fn ta_040_client_takeover_mqtt5() {
    let kernel = spawn_kernel("ta-040-takeover-v5", None).await;
    let client_id = "ta40-takeover-v5";

    let mut first = dial(kernel.mqtt_port).await;
    send(&mut first, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut second = dial(kernel.mqtt_port).await;
    send(&mut second, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let (head, body) = recv(&mut first).await;
    assert_eq!(head & 0xF0, 0xE0);
    assert_eq!(body.first().copied(), Some(0x8E));

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut first)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "old MQTT 5 connection must close after DISCONNECT 0x8E"
    );

    send(&mut second, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head, 0xD0);
    assert!(body.is_empty());
    kernel.finish().await;
}

/// Proves that rapid back-to-back MQTT 3.1.1 takeovers cleanly close
/// superseded connections without DISCONNECT and keep the latest client open.
/// When rapid takeover fails to settle on the latest client,
/// `assert_eq!(head, 0xD0)` is the assertion that fails.
#[tokio::test]
async fn ta_040_client_takeover_retry_mqtt3() {
    let kernel = spawn_kernel("ta-040-takeover-retry-v4", None).await;
    let client_id = "ta40-retry-v4";

    let mut first = dial(kernel.mqtt_port).await;
    send(&mut first, &connect311(client_id, true, 60)).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let mut second = dial(kernel.mqtt_port).await;
    let mut third = dial(kernel.mqtt_port).await;
    send(&mut second, &connect311(client_id, true, 60)).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(&mut third, &connect311(client_id, true, 60)).await;
    let (head, body) = recv(&mut third).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    let closed_first = tokio::time::timeout(STEP, read_mqtt_packet(&mut first)).await;
    assert!(matches!(closed_first, Ok(Err(_))));
    let closed_second = tokio::time::timeout(STEP, read_mqtt_packet(&mut second)).await;
    assert!(matches!(closed_second, Ok(Err(_))));

    send(&mut third, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut third).await;
    assert_eq!(head, 0xD0);
    assert!(body.is_empty());
    kernel.finish().await;
}

/// Proves that rapid back-to-back MQTT 5 takeovers send DISCONNECT 0x8E to
/// superseded connections and keep the latest client open.
/// When rapid MQTT 5 takeover fails to send 0x8E or keep the latest client open,
/// `assert_eq!(body.first().copied(), Some(0x8E))` is the assertion that fails.
#[tokio::test]
async fn ta_040_client_takeover_retry_mqtt5() {
    let kernel = spawn_kernel("ta-040-takeover-retry-v5", None).await;
    let client_id = "ta40-retry-v5";

    let mut first = dial(kernel.mqtt_port).await;
    send(&mut first, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut first).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let mut second = dial(kernel.mqtt_port).await;
    let mut third = dial(kernel.mqtt_port).await;
    send(&mut second, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut second).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut third, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut third).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    let (head, body) = recv(&mut first).await;
    assert_eq!(head & 0xF0, 0xE0);
    assert_eq!(body.first().copied(), Some(0x8E));

    let (head, body) = recv(&mut second).await;
    assert_eq!(head & 0xF0, 0xE0);
    assert_eq!(body.first().copied(), Some(0x8E));

    send(&mut third, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut third).await;
    assert_eq!(head, 0xD0);
    assert!(body.is_empty());
    kernel.finish().await;
}

/// Proves that an MQTT 5 CONNECT with an acceptable keep-alive succeeds
/// without setting the Server Keep Alive property in CONNACK.
/// When the broker unexpectedly overrides keep-alive in CONNACK,
/// `assert!(!connack5_has(&body, 19))` is the assertion that fails.
#[tokio::test]
async fn ta_040_connect_with_keep_alive_ok() {
    let kernel = spawn_kernel("ta-040-keepalive-ok", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta40-ka-ok", true, 360, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0);
    assert!(!connack5_has(&body, 19));

    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xD0);
    assert!(body.is_empty());
    kernel.finish().await;
}

/// Proves that an MQTT 5 CONNECT with Maximum Packet Size caps outbound
/// PUBLISH delivery to that client while delivering smaller messages.
/// When the broker ignores the client's Maximum Packet Size,
/// `assert!(oversized.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_040_connect_with_max_packet_size() {
    let kernel = spawn_kernel("ta-040-max-pkt", None).await;
    let topic = "ta40/maxpkt";

    let mut props = vec![39];
    props.extend_from_slice(&300u32.to_be_bytes());
    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_with_props("ta40-max-pkt-sub", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sub, &subscribe_v5(1, &[(topic, 0)], 0)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta40-max-pkt-pub", true, 60, 0)).await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"small-ok"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    let got = parse_publish5(head, &body);
    assert_eq!(got.payload, b"small-ok");

    let big = vec![b'x'; 350];
    send(&mut pub_sock, &publish5(topic, 0, 0, false, None, &big)).await;
    let oversized = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        oversized.is_err(),
        "outbound PUBLISH exceeding client Maximum Packet Size 300 must not be delivered"
    );

    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"after-shed"),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    let got = parse_publish5(head, &body);
    assert_eq!(got.payload, b"after-shed");
    kernel.finish().await;
}

/// Proves that an MQTT 5 CONNECT with a client-supplied identifier does not
/// receive an Assigned Client Identifier property in CONNACK.
/// When the broker sends an Assigned Client Identifier for an explicit client ID,
/// `assert!(!connack5_has(&body, 18))` is the assertion that fails.
#[tokio::test]
async fn ta_040_connect_with_own_client_identifier() {
    let kernel = spawn_kernel("ta-040-own-id", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta40-own-client-id", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0);
    assert!(!connack5_has(&body, 18));
    kernel.finish().await;
}

/// Proves that an MQTT 5 CONNECT with Session Expiry Interval set to u32::MAX
/// persists the session without capping when max_session_expiry_secs is 0.
/// When the broker caps or drops the session despite unlimited configuration,
/// `assert!(present)` is the assertion that fails.
#[tokio::test]
async fn ta_040_connect_with_session_expiry_interval_max() {
    let kernel = boot_kernel(
        "ta-040-expiry-max",
        None,
        "[session]\nmax_session_expiry_secs = 0\n",
    )
    .await;
    let client_id = "ta40-exp-max";

    let mut props = vec![17];
    props.extend_from_slice(&u32::MAX.to_be_bytes());
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5_with_props(client_id, true, 60, &props)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0);
    if let Some(granted) = connack5_u32_prop(&body, 17) {
        assert_eq!(granted, u32::MAX);
    }

    send(&mut sock, &[0xE0, 0x00]).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(closed.is_err() || matches!(closed, Ok(Err(_))));

    let mut reconnect = dial(kernel.mqtt_port).await;
    send(
        &mut reconnect,
        &connect5_with_props(client_id, false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut reconnect).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(present, "session with u32::MAX expiry must persist");
    assert_eq!(reason, 0);
    kernel.finish().await;
}

/// Proves that an MQTT 5 CONNECT requesting a Session Expiry Interval above
/// the configured server maximum is overridden and advertised in CONNACK.
/// When the broker fails to cap and advertise the overridden interval,
/// `assert_eq!(connack5_u32_prop(&body, 17), Some(10_000))` is the assertion that fails.
#[tokio::test]
async fn ta_040_connect_with_session_expiry_interval_overridden() {
    let kernel = boot_kernel(
        "ta-040-expiry-override",
        None,
        "[session]\nmax_session_expiry_secs = 10000\n",
    )
    .await;

    let mut props = vec![17];
    props.extend_from_slice(&u32::MAX.to_be_bytes());
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_with_props("ta40-exp-ovr", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0);
    assert_eq!(connack5_u32_prop(&body, 17), Some(10_000));
    kernel.finish().await;
}

/// Proves that an MQTT 5 CONNECT with Session Expiry Interval 0 discards
/// the session immediately when the client disconnects cleanly.
/// When the broker retains the session despite expiry 0,
/// `assert!(!present)` on reconnect is the assertion that fails.
#[tokio::test]
async fn ta_040_connect_with_session_expiry_interval_zero() {
    let kernel = spawn_kernel("ta-040-expiry-zero", None).await;
    let client_id = "ta40-exp-zero";

    let mut props = vec![17];
    props.extend_from_slice(&0u32.to_be_bytes());
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5_with_props(client_id, true, 60, &props)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present);
    assert_eq!(reason, 0);

    send(&mut sock, &subscribe_v5(1, &[("ta40/exp0", 1)], 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x90);

    send(&mut sock, &[0xE0, 0x00]).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(closed.is_err() || matches!(closed, Ok(Err(_))));

    let mut reconnect = dial(kernel.mqtt_port).await;
    send(
        &mut reconnect,
        &connect5_with_props(client_id, false, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut reconnect).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(
        !present,
        "session with expiry 0 must not persist after disconnect"
    );
    assert_eq!(reason, 0);
    kernel.finish().await;
}
