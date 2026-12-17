use super::support::*;

/// Builds an MQTT 5 SUBSCRIBE packet from raw topic filter byte slices.
fn subscribe5_raw_filters(packet_id: u16, filters: &[(&[u8], u8)]) -> Vec<u8> {
    let mut rest = packet_id.to_be_bytes().to_vec();
    rest.push(0x00); // zero properties
    for (filter, opts) in filters {
        rest.extend_from_slice(&(filter.len() as u16).to_be_bytes());
        rest.extend_from_slice(filter);
        rest.push(*opts);
    }

    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 CONNECT packet with a single raw Will UTF-8 string property.
fn connect5_with_raw_will_str_prop(client_id: &str, prop_id: u8, raw_bytes: &[u8]) -> Vec<u8> {
    let mut wp = vec![prop_id];
    wp.extend_from_slice(&(raw_bytes.len() as u16).to_be_bytes());
    wp.extend_from_slice(raw_bytes);

    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05,
        0x2E, // clean_start=1, will_flag=1, will_qos=1, will_retain=1
        0x00, 0x3C, // keepalive = 60
        0x00, // connect properties length = 0
    ];
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&varint(wp.len() as u32));
    rest.extend_from_slice(&wp);
    rest.extend_from_slice(&mqtt_str("will/topic"));
    rest.extend_from_slice(&[0x00, 0x00]); // empty will payload

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Asserts that an MQTT 5 client receives DISCONNECT `0x81` and closes,
/// while `sibling` stays connected.
async fn assert_disconnect_81_closes_only_sender(
    bad: &mut tokio::net::TcpStream,
    sibling: &mut tokio::net::TcpStream,
    label: &str,
) {
    let (head, body) = recv(bad).await;
    assert_eq!(head, 0xE0, "{label}: v5 rejected packet gets DISCONNECT");
    assert_eq!(body, vec![0x81], "{label}: v5 DISCONNECT reason is 0x81");
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(bad)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "{label}: socket closes after DISCONNECT"
    );

    send(sibling, &[0xC0, 0x00]).await;
    let (ping_head, ping_body) = recv(sibling).await;
    assert_eq!(ping_head, 0xD0, "{label}: sibling stays connected");
    assert!(ping_body.is_empty());
}

/// Sends a CONNECT packet with malformed Will Properties and asserts the socket closes,
/// while `sibling` stays connected.
async fn check_v5_rejected_will_connect(tag: &str, prop_id: u8, raw_bytes: &[u8], label: &str) {
    let kernel = spawn_kernel(tag, None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5(&format!("{tag}-sib"), true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    let pkt = connect5_with_raw_will_str_prop(&format!("{tag}-bad"), prop_id, raw_bytes);
    send(&mut bad, &pkt).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut bad)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "{label}: malformed will property closes socket"
    );

    send(&mut sibling, &[0xC0, 0x00]).await;
    let (ping_head, ping_body) = recv(&mut sibling).await;
    assert_eq!(ping_head, 0xD0, "{label}: sibling stays connected");
    assert!(ping_body.is_empty());
    kernel.finish().await;
}

/// SUBSCRIBE with a C0 control character (`U+0001`) in the topic filter sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![0x81], ...)` if control-character topic filters are accepted.
#[tokio::test]
async fn ta_108_subscribe_topic_filter_utf8_should_not_control_char_rejected() {
    let kernel = spawn_kernel("ta108-sub-ctrl", None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5("ta108-sub-ctrl-sib", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    send(&mut bad, &connect5("ta108-sub-ctrl-bad", true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut bad).await.1).1, 0);

    let pkt = subscribe5_raw_filters(1, &[(b"topic\x01", 0x01)]);
    send(&mut bad, &pkt).await;
    assert_disconnect_81_closes_only_sender(&mut bad, &mut sibling, "sub_filter_control_char")
        .await;
    kernel.finish().await;
}

/// CONNECT with a UTF-16 surrogate (`\uD800`) in Will Content Type closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_108_will_content_type_utf8_must_not_surrogate_rejected() {
    check_v5_rejected_will_connect(
        "ta108-will-ct-sur",
        0x03,
        b"topic\xED\xA0\x80",
        "will_content_type_surrogate",
    )
    .await;
}

/// CONNECT with a C0 control character (`U+0001`) in Will Content Type closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_108_will_content_type_utf8_should_not_control_char_rejected() {
    check_v5_rejected_will_connect(
        "ta108-will-ct-ctrl",
        0x03,
        b"topic\x01",
        "will_content_type_control_char",
    )
    .await;
}

/// CONNECT with a UTF-16 surrogate (`\uD800`) in Will Response Topic closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_108_will_response_topic_utf8_must_not_surrogate_rejected() {
    check_v5_rejected_will_connect(
        "ta108-will-rt-sur",
        0x08,
        b"topic\xED\xA0\x80",
        "will_response_topic_surrogate",
    )
    .await;
}

/// CONNECT with a C0 control character (`U+0001`) in Will Response Topic closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_108_will_response_topic_utf8_should_not_control_char_rejected() {
    check_v5_rejected_will_connect(
        "ta108-will-rt-ctrl",
        0x08,
        b"topic\x01",
        "will_response_topic_control_char",
    )
    .await;
}
