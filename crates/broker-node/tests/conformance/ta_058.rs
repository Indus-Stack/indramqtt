use super::support::*;

/// Builds an MQTT 5 CONNECT packet with the Will flag set, raw will properties bytes
/// (including the will-properties length prefix), and a valid will topic and payload.
fn connect5_with_raw_will_props(client_id: &str, raw_will_props_section: &[u8]) -> Vec<u8> {
    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05,
        0x2E, // clean_start=1, will_flag=1, will_qos=1, will_retain=1
        0x00, 0x3C, // keepalive = 60
        0x00, // connect properties length = 0
    ];
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(raw_will_props_section);
    rest.extend_from_slice(&mqtt_str("will/topic"));
    rest.extend_from_slice(&[0x00, 0x00]); // empty will payload
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5 CONNECT packet with the Will flag set, the given will properties body,
/// and a valid will topic and payload.
fn connect5_with_will_props(client_id: &str, will_props: &[u8]) -> Vec<u8> {
    let mut section = varint(will_props.len() as u32);
    section.extend_from_slice(will_props);
    connect5_with_raw_will_props(client_id, &section)
}

/// A client sends CONNECT with invalid UTF-8 in a will user property key.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_user_property_key_invalid_utf8_closes_socket() {
    let kernel = spawn_kernel("ta058-will-key-utf8", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [
        0x26, 0, 4, b't', b'e', b's', 0xFF, 0, 5, b'v', b'a', b'l', b'u', b'e',
    ];
    let packet = connect5_with_will_props("ta58-will-key-utf8-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid UTF-8 in will user property key closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated will user property key.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_user_property_key_truncated_closes_socket() {
    let kernel = spawn_kernel("ta058-will-key-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [
        0x26, 0, 4, b't', b'e', b's', 0, 5, b'v', b'a', b'l', b'u', b'e',
    ];
    let packet = connect5_with_will_props("ta58-will-key-trunc-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will user property key closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with an incomplete will user property header.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_user_property_header_truncated_closes_socket() {
    let kernel = spawn_kernel("ta058-will-uprop-hdr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [0x26, 0];
    let packet = connect5_with_will_props("ta58-will-uprop-hdr-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will user property header closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with invalid UTF-8 in a will user property value.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_user_property_value_invalid_utf8_closes_socket() {
    let kernel = spawn_kernel("ta058-will-val-utf8", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [
        0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a', b'l', b'u', 0xFF,
    ];
    let packet = connect5_with_will_props("ta58-will-val-utf8-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid UTF-8 in will user property value closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated will user property value.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_user_property_value_truncated_closes_socket() {
    let kernel = spawn_kernel("ta058-will-val-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [
        0x26, 0, 4, b't', b'e', b's', b't', 0, 5, b'v', b'a', b'l', b'u',
    ];
    let packet = connect5_with_will_props("ta58-will-val-trunc-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will user property value closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with an unknown property identifier in will properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_unknown_property_closes_socket() {
    let kernel = spawn_kernel("ta058-will-unk-prop", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [0x2D, 0x01];
    let packet = connect5_with_will_props("ta58-will-unk-prop-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with unknown will property identifier closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with an overlong 5-byte varint for the will properties length.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_properties_length_malformed_varint_closes_socket() {
    let kernel = spawn_kernel("ta058-will-len-neg", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let packet =
        connect5_with_raw_will_props("ta58-will-len-neg-cli", &[0xFF, 0xFF, 0xFF, 0xFF, 0x01]);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with malformed will properties length varint closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated correlation data property in will properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_correlation_data_truncated_closes_socket() {
    let kernel = spawn_kernel("ta058-will-corr-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [0x09, 0];
    let packet = connect5_with_will_props("ta58-will-corr-trunc-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will correlation data closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated message expiry interval in will properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_message_expiry_interval_truncated_closes_socket() {
    let kernel = spawn_kernel("ta058-will-exp-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [0x02, 0, 5];
    let packet = connect5_with_will_props("ta58-will-exp-trunc-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will message expiry interval closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated payload format indicator in will properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_payload_format_indicator_truncated_closes_socket() {
    let kernel = spawn_kernel("ta058-will-pfi-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [0x01];
    let packet = connect5_with_will_props("ta58-will-pfi-trunc-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will payload format indicator closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated response topic in will properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_058_will_response_topic_truncated_closes_socket() {
    let kernel = spawn_kernel("ta058-will-rt-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let will_props = [0x08, 8];
    let packet = connect5_with_will_props("ta58-will-rt-trunc-cli", &will_props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated will response topic closes socket"
    );
    kernel.finish().await;
}
