use super::support::*;

/// Builds an MQTT 5 QoS 0 PUBLISH packet with raw topic bytes and configurable retain flag.
fn publish5_raw_topic(topic: &[u8], retain: bool, payload: &[u8]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&(topic.len() as u16).to_be_bytes());
    rest.extend_from_slice(topic);
    rest.push(0x00);
    rest.extend_from_slice(payload);

    let mut packet = vec![if retain { 0x31 } else { 0x30 }];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds a retained MQTT 5 QoS 0 PUBLISH packet carrying one raw string property.
fn retained_publish5_with_raw_str_prop(
    topic: &str,
    prop_id: u8,
    raw_bytes: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut props = vec![prop_id];
    props.extend_from_slice(&(raw_bytes.len() as u16).to_be_bytes());
    props.extend_from_slice(raw_bytes);

    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(payload);

    let mut packet = vec![0x31];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Asserts that an MQTT 5 client receives DISCONNECT with `expected_rc` and closes,
/// while `sibling` remains connected.
async fn assert_disconnect_closes_only_sender(
    bad: &mut tokio::net::TcpStream,
    sibling: &mut tokio::net::TcpStream,
    expected_rc: u8,
    label: &str,
) {
    let (head, body) = recv(bad).await;
    assert_eq!(head, 0xE0, "{label}: v5 rejected publish gets DISCONNECT");
    assert_eq!(
        body,
        vec![expected_rc],
        "{label}: v5 DISCONNECT reason is 0x{expected_rc:02X}"
    );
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

/// Connects an MQTT 5 sibling and sender client, sends `pkt` on the sender,
/// and verifies DISCONNECT `expected_rc` + socket close while the sibling stays open.
async fn check_v5_rejected_publish(tag: &str, pkt: &[u8], expected_rc: u8, label: &str) {
    let kernel = spawn_kernel(tag, None).await;
    let mut sibling = dial(kernel.mqtt_port).await;
    send(&mut sibling, &connect5(&format!("{tag}-sib"), true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut sibling).await.1).1, 0);

    let mut bad = dial(kernel.mqtt_port).await;
    send(&mut bad, &connect5(&format!("{tag}-bad"), true, 60, 0)).await;
    assert_eq!(parse_connack5(&recv(&mut bad).await.1).1, 0);

    send(&mut bad, pkt).await;
    assert_disconnect_closes_only_sender(&mut bad, &mut sibling, expected_rc, label).await;
    kernel.finish().await;
}

/// Retained PUBLISH to a wildcard topic (`#`) is rejected with DISCONNECT 0x82 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if wildcard retained topics are accepted.
#[tokio::test]
async fn ta_106_retained_publish_wildcard_topic_rejected() {
    let pkt = publish5_raw_topic(b"#", true, b"retained");
    check_v5_rejected_publish("ta106-ret-wild", &pkt, 0x82, "retained_wildcard_topic").await;
}

/// Publishing with a UTF-16 surrogate (`\uD800`) in the topic sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if ill-formed UTF-8 topic bytes are accepted.
#[tokio::test]
async fn ta_106_publish_topic_utf8_must_not_surrogate_rejected() {
    let pkt = publish5_raw_topic(b"topic\xED\xA0\x80", false, b"hi");
    check_v5_rejected_publish("ta106-top-sur", &pkt, 0x81, "publish_topic_surrogate").await;
}

/// Retained PUBLISH with a UTF-16 surrogate (`\uD800`) in Content Type sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_106_retained_publish_content_type_utf8_must_not_surrogate_rejected() {
    let pkt =
        retained_publish5_with_raw_str_prop("ta106/ret-ct-sur", 0x03, b"topic\xED\xA0\x80", b"hi");
    check_v5_rejected_publish(
        "ta106-ret-ct-sur",
        &pkt,
        0x81,
        "retained_content_type_surrogate",
    )
    .await;
}

/// Retained PUBLISH with a C0 control character (`U+0001`) in Content Type sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_106_retained_publish_content_type_utf8_should_not_control_char_rejected() {
    let pkt = retained_publish5_with_raw_str_prop("ta106/ret-ct-ctrl", 0x03, b"topic\x01", b"hi");
    check_v5_rejected_publish(
        "ta106-ret-ct-ctrl",
        &pkt,
        0x81,
        "retained_content_type_ctrl",
    )
    .await;
}

/// Retained PUBLISH with a UTF-16 surrogate (`\uD800`) in Response Topic sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_106_retained_publish_response_topic_utf8_must_not_surrogate_rejected() {
    let pkt =
        retained_publish5_with_raw_str_prop("ta106/ret-rt-sur", 0x08, b"topic\xED\xA0\x80", b"hi");
    check_v5_rejected_publish(
        "ta106-ret-rt-sur",
        &pkt,
        0x81,
        "retained_response_topic_surrogate",
    )
    .await;
}

/// Retained PUBLISH with a C0 control character (`U+0001`) in Response Topic sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_106_retained_publish_response_topic_utf8_should_not_control_char_rejected() {
    let pkt = retained_publish5_with_raw_str_prop("ta106/ret-rt-ctrl", 0x08, b"topic\x01", b"hi");
    check_v5_rejected_publish(
        "ta106-ret-rt-ctrl",
        &pkt,
        0x81,
        "retained_response_topic_ctrl",
    )
    .await;
}

/// Retained PUBLISH with a UTF-16 surrogate (`\uD800`) in the topic sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if ill-formed UTF-8 topic bytes are accepted.
#[tokio::test]
async fn ta_106_retained_publish_topic_utf8_must_not_surrogate_rejected() {
    let pkt = publish5_raw_topic(b"topic\xED\xA0\x80", true, b"hi");
    check_v5_rejected_publish("ta106-ret-top-sur", &pkt, 0x81, "retained_topic_surrogate").await;
}

/// Retained PUBLISH with a C0 control character (`U+0001`) in the topic sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if control-character topic bytes are accepted.
#[tokio::test]
async fn ta_106_retained_publish_topic_utf8_should_not_control_char_rejected() {
    let pkt = publish5_raw_topic(b"topic\x01", true, b"hi");
    check_v5_rejected_publish("ta106-ret-top-ctrl", &pkt, 0x81, "retained_topic_ctrl").await;
}
