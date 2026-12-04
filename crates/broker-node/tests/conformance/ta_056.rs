use super::support::*;

/// Builds a raw MQTT 5 CONNECT packet with the given CONNECT flags byte and
/// the bytes following the 2-byte keepalive (properties section + payload).
fn raw_connect5(flags: u8, after_keepalive: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(10 + after_keepalive.len());
    body.extend_from_slice(&[0, 4, b'M', b'Q', b'T', b'T', 5, flags, 0, 0]);
    body.extend_from_slice(after_keepalive);
    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&rl(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

/// Boots a kernel, sends one malformed CONNECT packet, and asserts that the
/// broker closes the socket without sending CONNACK.
async fn assert_connect_closes_socket(name: &str, packet: &[u8], msg: &str) {
    let kernel = spawn_kernel(name, None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, packet).await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(matches!(closed, Ok(Err(_))), "{msg}");
    kernel.finish().await;
}

/// A client sends MQTT 5 CONNECT with the password flag set and a truncated
/// 1-byte password length prefix. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_password_length_malformed_closes_socket() {
    let mut after = vec![11, 0x15, 0, 8];
    after.extend_from_slice(b"GS2-KRB5");
    after.extend_from_slice(&[0, 4]);
    after.extend_from_slice(b"huhu");
    after.push(0);
    let pkt = raw_connect5(0b0100_0000, &after);
    assert_connect_closes_socket(
        "ta056-pw-len-mal",
        &pkt,
        "CONNECT with truncated password length closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with the password flag set and fewer password
/// bytes than the declared length. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_password_too_short_closes_socket() {
    let mut after = vec![11, 0x15, 0, 8];
    after.extend_from_slice(b"GS2-KRB5");
    after.extend_from_slice(&[0, 4]);
    after.extend_from_slice(b"huhu");
    after.extend_from_slice(&[0, 5, 1, 2, 3, 4]);
    let pkt = raw_connect5(0b0100_0000, &after);
    assert_connect_closes_socket(
        "ta056-pw-short",
        &pkt,
        "CONNECT with truncated password bytes closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with a properties length varint whose high bit
/// is set (0xFF), causing the decoded length to overrun the packet.
/// The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_properties_length_high_bit_closes_socket() {
    let mut after = vec![0xFF];
    after.extend_from_slice(&[0, 4]);
    after.extend_from_slice(b"test");
    let pkt = raw_connect5(0, &after);
    assert_connect_closes_socket(
        "ta056-props-neg",
        &pkt,
        "CONNECT with invalid properties length varint closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT whose properties length (4) is smaller than
/// the Session Expiry Interval property inside it (5 bytes).
/// The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_properties_length_too_small_for_property_closes_socket() {
    let mut after = vec![4, 0x11, 0, 0, 0, 10];
    after.extend_from_slice(&[0, 4]);
    after.extend_from_slice(b"test");
    let pkt = raw_connect5(0, &after);
    assert_connect_closes_socket(
        "ta056-props-small",
        &pkt,
        "CONNECT with properties length smaller than property closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT whose properties length (27) exceeds the
/// remaining bytes in the packet. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_properties_length_exceeds_packet_closes_socket() {
    let mut after = vec![27];
    after.extend_from_slice(&[0, 4]);
    after.extend_from_slice(b"test");
    let pkt = raw_connect5(0, &after);
    assert_connect_closes_socket(
        "ta056-props-large",
        &pkt,
        "CONNECT with properties length exceeding packet closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with a truncated Receive Maximum property
/// (1 byte instead of 2). The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_receive_maximum_truncated_closes_socket() {
    let pkt = raw_connect5(0, &[2, 0x21, 0]);
    assert_connect_closes_socket(
        "ta056-rxmax-short",
        &pkt,
        "CONNECT with truncated receive maximum closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with duplicate Receive Maximum properties.
/// The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_duplicate_receive_maximum_closes_socket() {
    let props = [0x21, 0, 3, 0x21, 0, 3];
    let pkt = connect5_with_props("ta056-rxmax-dup-cli", false, 0, &props);
    assert_connect_closes_socket(
        "ta056-rxmax-dup",
        &pkt,
        "CONNECT with duplicate receive maximum closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with Request Problem Information set to 3
/// (only 0 or 1 is valid). The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_request_problem_info_out_of_range_closes_socket() {
    let props = [0x17, 3];
    let pkt = connect5_with_props("ta056-rpi-3-cli", false, 0, &props);
    assert_connect_closes_socket(
        "ta056-rpi-3",
        &pkt,
        "CONNECT with request problem information 3 closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with a truncated Request Problem Information
/// property (missing its 1-byte value). The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_request_problem_info_truncated_closes_socket() {
    let pkt = raw_connect5(0, &[1, 0x17]);
    assert_connect_closes_socket(
        "ta056-rpi-short",
        &pkt,
        "CONNECT with truncated request problem information closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with duplicate Request Problem Information
/// properties. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_duplicate_request_problem_info_closes_socket() {
    let props = [0x17, 0, 0x17, 0];
    let pkt = connect5_with_props("ta056-rpi-dup-cli", false, 0, &props);
    assert_connect_closes_socket(
        "ta056-rpi-dup",
        &pkt,
        "CONNECT with duplicate request problem information closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with Request Response Information set to 3
/// (only 0 or 1 is valid). The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_request_response_info_out_of_range_closes_socket() {
    let props = [0x19, 3];
    let pkt = connect5_with_props("ta056-rri-3-cli", false, 0, &props);
    assert_connect_closes_socket(
        "ta056-rri-3",
        &pkt,
        "CONNECT with request response information 3 closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with a truncated Request Response Information
/// property (missing its 1-byte value). The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_request_response_info_truncated_closes_socket() {
    let pkt = raw_connect5(0, &[1, 0x19]);
    assert_connect_closes_socket(
        "ta056-rri-short",
        &pkt,
        "CONNECT with truncated request response information closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with duplicate Request Response Information
/// properties. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_duplicate_request_response_info_closes_socket() {
    let props = [0x19, 1, 0x19, 1];
    let pkt = connect5_with_props("ta056-rri-dup-cli", false, 0, &props);
    assert_connect_closes_socket(
        "ta056-rri-dup",
        &pkt,
        "CONNECT with duplicate request response information closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with a truncated Session Expiry Interval
/// property (3 bytes instead of 4). The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_session_expiry_truncated_closes_socket() {
    let pkt = raw_connect5(0, &[4, 0x11, 0, 0, 10]);
    assert_connect_closes_socket(
        "ta056-sexp-short",
        &pkt,
        "CONNECT with truncated session expiry interval closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with duplicate Session Expiry Interval
/// properties. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_duplicate_session_expiry_closes_socket() {
    let props = [0x11, 0, 0, 0, 10, 0x11, 0, 0, 0, 10];
    let pkt = connect5_with_props("ta056-sexp-dup-cli", false, 0, &props);
    assert_connect_closes_socket(
        "ta056-sexp-dup",
        &pkt,
        "CONNECT with duplicate session expiry interval closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with a truncated Topic Alias Maximum
/// property (1 byte instead of 2). The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_topic_alias_maximum_truncated_closes_socket() {
    let pkt = raw_connect5(0, &[2, 0x22, 10]);
    assert_connect_closes_socket(
        "ta056-tam-short",
        &pkt,
        "CONNECT with truncated topic alias maximum closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with duplicate Topic Alias Maximum properties.
/// The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_duplicate_topic_alias_maximum_closes_socket() {
    let props = [0x22, 0, 10, 0x22, 0, 10];
    let pkt = connect5_with_props("ta056-tam-dup-cli", false, 0, &props);
    assert_connect_closes_socket(
        "ta056-tam-dup",
        &pkt,
        "CONNECT with duplicate topic alias maximum closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with the username flag set but no username
/// in the payload. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_username_flag_without_username_closes_socket() {
    let mut after = vec![11, 0x15, 0, 8];
    after.extend_from_slice(b"GS2-KRB5");
    after.extend_from_slice(&[0, 4]);
    after.extend_from_slice(b"huhu");
    let pkt = raw_connect5(0b1000_0000, &after);
    assert_connect_closes_socket(
        "ta056-user-none",
        &pkt,
        "CONNECT with username flag set and no username closes socket",
    )
    .await;
}

/// A client sends MQTT 5 CONNECT with the username flag set and a truncated
/// 1-byte username length prefix. The broker rejects it and closes the socket.
#[tokio::test]
async fn ta_056_connect_username_length_malformed_closes_socket() {
    let mut after = vec![11, 0x15, 0, 8];
    after.extend_from_slice(b"GS2-KRB5");
    after.extend_from_slice(&[0, 4]);
    after.extend_from_slice(b"huhu");
    after.push(0);
    let pkt = raw_connect5(0b1000_0000, &after);
    assert_connect_closes_socket(
        "ta056-user-len-mal",
        &pkt,
        "CONNECT with truncated username length closes socket",
    )
    .await;
}
