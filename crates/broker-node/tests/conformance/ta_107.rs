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

/// Builds a retained MQTT 5 QoS 0 PUBLISH packet carrying one raw user property pair.
fn retained_publish5_with_raw_user_prop(
    topic: &str,
    name: &[u8],
    value: &[u8],
    payload: &[u8],
) -> Vec<u8> {
    let mut props = vec![0x26];
    props.extend_from_slice(&(name.len() as u16).to_be_bytes());
    props.extend_from_slice(name);
    props.extend_from_slice(&(value.len() as u16).to_be_bytes());
    props.extend_from_slice(value);

    let mut rest = mqtt_str(topic);
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(&props);
    rest.extend_from_slice(payload);

    let mut packet = vec![0x31];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 SUBSCRIBE packet from raw topic filter byte slices.
fn subscribe5_raw_filters(packet_id: u16, filters: &[(&[u8], u8)], props: &[u8]) -> Vec<u8> {
    let mut rest = packet_id.to_be_bytes().to_vec();
    rest.extend_from_slice(&varint(props.len() as u32));
    rest.extend_from_slice(props);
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

/// Builds an MQTT 5 UNSUBSCRIBE packet from raw topic filter byte slices.
fn unsubscribe5_raw_filters(packet_id: u16, filters: &[&[u8]]) -> Vec<u8> {
    let mut rest = packet_id.to_be_bytes().to_vec();
    rest.push(0x00); // zero properties
    for filter in filters {
        rest.extend_from_slice(&(filter.len() as u16).to_be_bytes());
        rest.extend_from_slice(filter);
    }

    let mut packet = vec![0xA2];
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
    assert_eq!(head, 0xE0, "{label}: v5 rejected packet gets DISCONNECT");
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
async fn check_v5_rejected_packet(tag: &str, pkt: &[u8], expected_rc: u8, label: &str) {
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

/// Retained PUBLISH with a UTF-16 surrogate (`\uD800`) in User Property name sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_107_retained_publish_user_property_name_utf8_must_not_surrogate_rejected() {
    let pkt = retained_publish5_with_raw_user_prop(
        "ta107/ret-upn-sur",
        b"topic\xED\xA0\x80",
        b"val",
        b"hi",
    );
    check_v5_rejected_packet(
        "ta107-ret-upn-sur",
        &pkt,
        0x81,
        "retained_user_prop_name_surrogate",
    )
    .await;
}

/// Retained PUBLISH with a C0 control character (`U+0001`) in User Property name sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_107_retained_publish_user_property_name_utf8_should_not_control_char_rejected() {
    let pkt =
        retained_publish5_with_raw_user_prop("ta107/ret-upn-ctrl", b"topic\x01", b"val", b"hi");
    check_v5_rejected_packet(
        "ta107-ret-upn-ctrl",
        &pkt,
        0x81,
        "retained_user_prop_name_ctrl",
    )
    .await;
}

/// Retained PUBLISH with a UTF-16 surrogate (`\uD800`) in User Property value sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if ill-formed UTF-8 bytes are accepted.
#[tokio::test]
async fn ta_107_retained_publish_user_property_value_utf8_must_not_surrogate_rejected() {
    let pkt = retained_publish5_with_raw_user_prop(
        "ta107/ret-upv-sur",
        b"key",
        b"val\xED\xA0\x80",
        b"hi",
    );
    check_v5_rejected_packet(
        "ta107-ret-upv-sur",
        &pkt,
        0x81,
        "retained_user_prop_value_surrogate",
    )
    .await;
}

/// Retained PUBLISH with a C0 control character (`U+0001`) in User Property value sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if control-character bytes are accepted.
#[tokio::test]
async fn ta_107_retained_publish_user_property_value_utf8_should_not_control_char_rejected() {
    let pkt = retained_publish5_with_raw_user_prop("ta107/ret-upv-ctrl", b"key", b"val\x01", b"hi");
    check_v5_rejected_packet(
        "ta107-ret-upv-ctrl",
        &pkt,
        0x81,
        "retained_user_prop_value_ctrl",
    )
    .await;
}

/// SUBSCRIBE with a 5-byte malformed Variable Byte Integer for Subscription Identifier sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if an overlong varint is accepted.
#[tokio::test]
async fn ta_107_subscribe_sub_id_varint_too_big_rejected() {
    let props = [0x0B, 0xFF, 0xFF, 0xFF, 0xFF, 0x01];
    let pkt = subscribe5_raw_filters(1, &[(b"topic", 0x01)], &props);
    check_v5_rejected_packet("ta107-subid-big", &pkt, 0x81, "subscribe_sub_id_too_big").await;
}

/// SUBSCRIBE with a NUL byte (`U+0000`) in the topic filter sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if a NUL byte in a topic filter is accepted.
#[tokio::test]
async fn ta_107_subscribe_topic_filter_null_char_rejected() {
    let pkt = subscribe5_raw_filters(1, &[(b"123\x00", 0x01)], &[]);
    check_v5_rejected_packet("ta107-sub-null", &pkt, 0x81, "subscribe_filter_null").await;
}

/// Multi-filter SUBSCRIBE containing a NUL byte (`U+0000`) in one topic filter sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if a NUL byte in a multi-filter SUBSCRIBE is accepted.
#[tokio::test]
async fn ta_107_subscribe_multi_topic_filter_null_char_rejected() {
    let pkt = subscribe5_raw_filters(1, &[(b"topic", 0x01), (b"123\x00", 0x01)], &[]);
    check_v5_rejected_packet("ta107-sub-mnull", &pkt, 0x81, "subscribe_multi_filter_null").await;
}

/// UNSUBSCRIBE with a NUL byte (`U+0000`) in the topic filter sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if a NUL byte in UNSUBSCRIBE is accepted.
#[tokio::test]
async fn ta_107_unsubscribe_topic_filter_null_char_rejected() {
    let pkt = unsubscribe5_raw_filters(1, &[b"123\x00"]);
    check_v5_rejected_packet("ta107-unsub-null", &pkt, 0x81, "unsubscribe_filter_null").await;
}

/// UNSUBSCRIBE with an empty topic filter (`""`) sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if an empty topic filter in UNSUBSCRIBE is accepted.
#[tokio::test]
async fn ta_107_unsubscribe_empty_topic_filter_rejected() {
    let pkt = unsubscribe5_raw_filters(1, &[b""]);
    check_v5_rejected_packet("ta107-unsub-empty", &pkt, 0x81, "unsubscribe_filter_empty").await;
}

/// Multi-filter UNSUBSCRIBE containing a NUL byte (`U+0000`) in one filter sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if a NUL byte in multi-filter UNSUBSCRIBE is accepted.
#[tokio::test]
async fn ta_107_unsubscribe_multi_topic_filter_null_char_rejected() {
    let pkt = unsubscribe5_raw_filters(1, &[b"topic", b"123\x00"]);
    check_v5_rejected_packet(
        "ta107-unsub-mnull",
        &pkt,
        0x81,
        "unsubscribe_multi_filter_null",
    )
    .await;
}

/// Multi-filter UNSUBSCRIBE containing an empty filter (`""`) sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if an empty filter in multi-filter UNSUBSCRIBE is accepted.
#[tokio::test]
async fn ta_107_unsubscribe_multi_empty_topic_filter_rejected() {
    let pkt = unsubscribe5_raw_filters(1, &[b"topic", b"", b"huhu"]);
    check_v5_rejected_packet(
        "ta107-unsub-mempty",
        &pkt,
        0x81,
        "unsubscribe_multi_filter_empty",
    )
    .await;
}

/// PUBLISH to a topic name containing a NUL byte (`U+0000`) sends DISCONNECT 0x81 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if a NUL byte in a PUBLISH topic is accepted.
#[tokio::test]
async fn ta_107_publish_topic_null_char_rejected() {
    let pkt = publish5_raw_topic(b"123\x00", false, b"hi");
    check_v5_rejected_packet("ta107-pub-null", &pkt, 0x81, "publish_topic_null").await;
}

/// PUBLISH to a topic name containing a `#` wildcard sends DISCONNECT 0x82 and closes.
/// Fails at `assert_eq!(body, vec![expected_rc], ...)` if a `#` wildcard in a PUBLISH topic is accepted.
#[tokio::test]
async fn ta_107_publish_topic_hash_wildcard_rejected() {
    let pkt = publish5_raw_topic(b"topic/#", false, b"hi");
    check_v5_rejected_packet("ta107-pub-hash", &pkt, 0x82, "publish_topic_hash_wildcard").await;
}
