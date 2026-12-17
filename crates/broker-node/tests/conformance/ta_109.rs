use super::support::*;

/// Builds an MQTT 5 CONNECT packet with raw Will Topic bytes and empty Will Properties.
fn connect5_with_raw_will_topic(client_id: &str, will_topic_bytes: &[u8]) -> Vec<u8> {
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05,
        0x2E, // clean_start=1, will_flag=1, will_qos=1, will_retain=1
        0x00, 0x3C, // keepalive = 60
        0x00, // connect properties length = 0
    ];
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.push(0x00); // will properties length = 0
    rest.extend_from_slice(&(will_topic_bytes.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_topic_bytes);
    rest.extend_from_slice(&[0x00, 0x00]); // empty will payload

    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 CONNECT packet with a single raw Will User Property (0x26).
fn connect5_with_raw_will_user_prop(client_id: &str, name: &[u8], value: &[u8]) -> Vec<u8> {
    let mut wp = vec![0x26];
    wp.extend_from_slice(&(name.len() as u16).to_be_bytes());
    wp.extend_from_slice(name);
    wp.extend_from_slice(&(value.len() as u16).to_be_bytes());
    wp.extend_from_slice(value);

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

/// Sends a malformed CONNECT packet and asserts only the sender's socket closes,
/// while a healthy sibling connection stays alive.
async fn assert_malformed_connect_closes_only_sender(tag: &str, pkt: &[u8], label: &str) {
    let kernel = spawn_kernel(tag, None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5(&format!("{tag}-sib"), true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    send(&mut bad, pkt).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut bad)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "{label}: malformed will field closes socket"
    );

    send(&mut sibling, &[0xC0, 0x00]).await;
    let (ping_head, ping_body) = recv(&mut sibling).await;
    assert_eq!(ping_head, 0xD0, "{label}: sibling stays connected");
    assert!(ping_body.is_empty());
    kernel.finish().await;
}

/// CONNECT with a UTF-16 surrogate (`\uD800`) in Will Topic closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_109_will_topic_utf8_must_not_surrogate_rejected() {
    let pkt = connect5_with_raw_will_topic("ta109-wt-sur-bad", b"asd\xED\xA0\x80");
    assert_malformed_connect_closes_only_sender("ta109-wt-sur", &pkt, "will_topic_surrogate").await;
}

/// CONNECT with a C0 control character (`U+0001`) in Will Topic closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_109_will_topic_utf8_should_not_control_char_rejected() {
    let pkt = connect5_with_raw_will_topic("ta109-wt-ctrl-bad", b"asd\x01");
    assert_malformed_connect_closes_only_sender("ta109-wt-ctrl", &pkt, "will_topic_control_char")
        .await;
}

/// CONNECT with a UTF-16 surrogate (`\uD800`) in Will User Property name closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_109_will_user_property_name_utf8_must_not_surrogate_rejected() {
    let pkt = connect5_with_raw_will_user_prop("ta109-wuk-sur-bad", b"topic\xED\xA0\x80", b"val");
    assert_malformed_connect_closes_only_sender(
        "ta109-wuk-sur",
        &pkt,
        "will_user_prop_name_surrogate",
    )
    .await;
}

/// CONNECT with a C0 control character (`U+0001`) in Will User Property name closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_109_will_user_property_name_utf8_should_not_control_char_rejected() {
    let pkt = connect5_with_raw_will_user_prop("ta109-wuk-ctrl-bad", b"topic\x01", b"val");
    assert_malformed_connect_closes_only_sender(
        "ta109-wuk-ctrl",
        &pkt,
        "will_user_prop_name_control_char",
    )
    .await;
}

/// CONNECT with a UTF-16 surrogate (`\uD800`) in Will User Property value closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_109_will_user_property_value_utf8_must_not_surrogate_rejected() {
    let pkt = connect5_with_raw_will_user_prop("ta109-wuv-sur-bad", b"key", b"val\xED\xA0\x80");
    assert_malformed_connect_closes_only_sender(
        "ta109-wuv-sur",
        &pkt,
        "will_user_prop_value_surrogate",
    )
    .await;
}

/// CONNECT with a C0 control character (`U+0001`) in Will User Property value closes the socket.
/// Fails at `assert!(matches!(closed, Ok(Err(_))), ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_109_will_user_property_value_utf8_should_not_control_char_rejected() {
    let pkt = connect5_with_raw_will_user_prop("ta109-wuv-ctrl-bad", b"key", b"val\x01");
    assert_malformed_connect_closes_only_sender(
        "ta109-wuv-ctrl",
        &pkt,
        "will_user_prop_value_control_char",
    )
    .await;
}
