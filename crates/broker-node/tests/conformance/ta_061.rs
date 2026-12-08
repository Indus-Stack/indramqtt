use super::support::*;

/// Builds an MQTT 5 CONNECT packet with a last will message.
fn connect5_with_will(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x06];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.push(0x00); // CONNECT properties length = 0
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.push(0x00); // Will properties length = 0
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Sends a malformed DISCONNECT and verifies that the broker sends
/// DISCONNECT 0x82 and closes the socket.
async fn assert_disconnect_rejected(
    name: &str,
    client_id: &str,
    raw_disconnect: &[u8],
    expected_reason: u8,
) {
    let kernel = spawn_kernel(name, None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut sock, raw_disconnect).await;
    let (d_head, d_body) = recv(&mut sock).await;
    assert_eq!(d_head, 0xE0, "broker sends DISCONNECT on invalid packet");
    assert_eq!(
        d_body,
        vec![expected_reason],
        "broker sends DISCONNECT reason {expected_reason:#04x}"
    );

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "broker closes socket after error DISCONNECT"
    );
    kernel.finish().await;
}

#[tokio::test]
async fn ta_061_disconnect_session_expiry_truncated_closes_socket() {
    let pkt = [0xE0, 0x06, 0x00, 0x04, 0x11, 0x00, 0x00, 0x64];
    assert_disconnect_rejected("ta061-exp-trunc", "ta061-exp-trunc-cli", &pkt, 0x81).await;
}

#[tokio::test]
async fn ta_061_disconnect_invalid_flags_closes_socket() {
    let pkt = [0xE2, 0x00];
    assert_disconnect_rejected("ta061-bad-flags", "ta061-bad-flags-cli", &pkt, 0x82).await;
}

#[tokio::test]
async fn ta_061_disconnect_properties_length_truncated_varint_closes_socket() {
    let pkt = [0xE0, 0x02, 0x00, 0xFF];
    assert_disconnect_rejected("ta061-prop-neg", "ta061-prop-neg-cli", &pkt, 0x81).await;
}

#[tokio::test]
async fn ta_061_disconnect_properties_length_exceeds_remaining_closes_socket() {
    let pkt = [0xE0, 0x03, 0x00, 0x02, 0x11];
    assert_disconnect_rejected("ta061-prop-short", "ta061-prop-short-cli", &pkt, 0x81).await;
}

/// A client sends a minimal DISCONNECT packet with zero remaining length.
/// The broker closes the socket cleanly and suppresses the last will.
/// The quiet-wait assertion fails if the broker publishes the will.
#[tokio::test]
async fn ta_061_disconnect_minimal_normal_closes_cleanly_without_will() {
    let kernel = spawn_kernel("ta061-min-norm", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta061-min-norm-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta061/will/normal", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5_with_will("ta061-min-norm-pub", 60, "ta061/will/normal", b"bye"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut pub_sock, &[0xE0, 0x00]).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "minimal DISCONNECT closes socket cleanly without server DISCONNECT"
    );

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "normal DISCONNECT must suppress stored will"
    );
    kernel.finish().await;
}

/// A client sends a minimal DISCONNECT packet with a non-zero reason code.
/// The broker closes the socket cleanly and suppresses the last will.
/// The quiet-wait assertion fails if the broker rejects the packet or fires the will.
#[tokio::test]
async fn ta_061_disconnect_minimal_with_reason_code_closes_cleanly_without_will() {
    let kernel = spawn_kernel("ta061-min-rc", None).await;
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta061-min-rc-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta061/will/rc", 0)], 0)).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5_with_will("ta061-min-rc-pub", 60, "ta061/will/rc", b"bye"),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(&mut pub_sock, &[0xE0, 0x01, 0x95]).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "DISCONNECT with reason code 0x95 closes socket cleanly"
    );

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(
        quiet.is_err(),
        "DISCONNECT with reason code 0x95 must suppress stored will"
    );
    kernel.finish().await;
}

/// The broker encodes server-sent DISCONNECT reason codes with no properties.
/// Each triggered server DISCONNECT carries a 1-byte body equal to the reason code.
/// The body assertion fails if the broker omits or corrupts the reason code.
#[tokio::test]
async fn ta_061_server_disconnect_reason_codes_have_no_properties() {
    let kernel = boot_kernel(
        "ta061-srv-rcs",
        None,
        "\n[session]\nmax_packet_size = 256\n",
    )
    .await;

    // 0x82 Protocol Error via invalid PINGREQ flags.
    let mut s1 = dial(kernel.mqtt_port).await;
    send(&mut s1, &connect5("ta061-rc-82", true, 60, 0)).await;
    assert_eq!(recv(&mut s1).await.0, 0x20);
    send(&mut s1, &[0xC2, 0x00]).await;
    let (h1, b1) = recv(&mut s1).await;
    assert_eq!((h1, b1), (0xE0, vec![0x82]));

    // 0x94 Topic Alias Invalid via alias 0.
    let mut s2 = dial(kernel.mqtt_port).await;
    send(&mut s2, &connect5("ta061-rc-94", true, 60, 0)).await;
    assert_eq!(recv(&mut s2).await.0, 0x20);
    send(
        &mut s2,
        &publish5("ta061/alias", 0, 0, false, Some(0), b"x"),
    )
    .await;
    let (h2, b2) = recv(&mut s2).await;
    assert_eq!((h2, b2), (0xE0, vec![0x94]));

    // 0x95 Packet Too Large via oversized PUBLISH.
    let mut s3 = dial(kernel.mqtt_port).await;
    send(&mut s3, &connect5("ta061-rc-95", true, 60, 0)).await;
    assert_eq!(recv(&mut s3).await.0, 0x20);
    let big = vec![b'a'; 300];
    send(&mut s3, &publish5("ta061/big", 0, 0, false, None, &big)).await;
    let (h3, b3) = recv(&mut s3).await;
    assert_eq!((h3, b3), (0xE0, vec![0x95]));

    kernel.finish().await;
}

/// The broker sends a minimal DISCONNECT packet with only the reason code.
/// The remaining length is 1 and the body is the single reason code byte.
/// The body length assertion fails if extra property bytes are present.
#[tokio::test]
async fn ta_061_server_disconnect_minimal_error_packet() {
    let kernel = spawn_kernel("ta061-srv-min", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta061-srv-min-cli", true, 60, 0)).await;
    assert_eq!(recv(&mut sock).await.0, 0x20);

    send(&mut sock, &[0xC2, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0);
    assert_eq!(
        body.len(),
        1,
        "minimal DISCONNECT has no property length byte"
    );
    assert_eq!(body[0], 0x82);
    kernel.finish().await;
}

/// The broker sends DISCONNECT with reason code 0x94 on invalid topic alias.
/// The body contains the exact reason code byte 0x94 before socket close.
/// The reason code assertion fails if the broker sends another code or closes silently.
#[tokio::test]
async fn ta_061_server_disconnect_topic_alias_invalid_reason_code() {
    let kernel = spawn_kernel("ta061-srv-94", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta061-srv-94-cli", true, 60, 0)).await;
    assert_eq!(recv(&mut sock).await.0, 0x20);

    send(&mut sock, &publish5("ta061/t", 0, 0, false, Some(0), b"hi")).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xE0);
    assert_eq!(body, vec![0x94]);

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(matches!(closed, Ok(Err(_))));
    kernel.finish().await;
}

/// Client connected with Session Expiry 0 sends DISCONNECT with non-zero Session Expiry.
/// Broker sends DISCONNECT 0x82 and closes abnormally.
/// Assertion that fails without the fix: `assert_eq!(head, 0xE0, "broker sends DISCONNECT 0x82 on zero session expiry overwrite")`.
#[tokio::test]
async fn decode_failed_disconnect_with_session_expiry_zero_overwrite() {
    let kernel = spawn_kernel("ta061-zero-exp", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta61-zero-exp-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    let mut body = vec![0x00, 5, 17];
    body.extend_from_slice(&60u32.to_be_bytes());
    let mut pkt = vec![0xE0];
    pkt.extend_from_slice(&rl(body.len()));
    pkt.extend_from_slice(&body);
    send(&mut sock, &pkt).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "broker sends DISCONNECT 0x82 on zero session expiry overwrite"
    );
    assert_eq!(body, vec![0x82]);
    kernel.finish().await;
}

/// MQTT 5.0 client sends DISCONNECT with invalid reason code 0x50.
/// Broker sends DISCONNECT 0x82 and closes abnormally.
/// Assertion that fails without the fix: `assert_eq!(head, 0xE0, "broker sends DISCONNECT 0x82 on invalid DISCONNECT reason code")`.
#[tokio::test]
async fn decode_failed_reason_code() {
    let kernel = spawn_kernel("ta061-bad-rc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta61-bad-rc-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head, 0x20);

    send(&mut sock, &[0xE0, 0x01, 0x50]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xE0,
        "broker sends DISCONNECT 0x82 on invalid DISCONNECT reason code"
    );
    assert_eq!(body, vec![0x82]);
    kernel.finish().await;
}
