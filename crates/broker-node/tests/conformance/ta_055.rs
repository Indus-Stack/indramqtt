use super::support::*;

/// A client sends CONNECT with invalid UTF-8 in a user property value.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_user_property_value_invalid_utf8_closes_socket() {
    let kernel = spawn_kernel("ta055-prop-val-inv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(38u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"test");
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(b"valu\xFF");

    let packet = connect5_with_props("ta55-prop-val-inv-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid UTF-8 in user property value closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated user property value.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_user_property_value_truncated_closes_socket() {
    let kernel = spawn_kernel("ta055-prop-val-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(38u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"test");
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(b"valu");

    let packet = connect5_with_props("ta55-prop-val-trunc-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated user property value closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with truncated Authentication Data.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_auth_data_truncated_data_closes_socket() {
    let kernel = spawn_kernel("ta055-auth-data-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(22u8);
    props.extend_from_slice(&10u16.to_be_bytes());
    props.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 9]);

    let packet = connect5_with_props("ta55-auth-data-trunc-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated auth data closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with an incomplete Authentication Data length header.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_auth_data_truncated_header_closes_socket() {
    let kernel = spawn_kernel("ta055-auth-data-hdr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let props = vec![22u8, 0u8];
    let packet = connect5_with_props("ta55-auth-data-hdr-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated auth data length header closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with duplicate Authentication Data properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_duplicate_auth_data_closes_socket() {
    let kernel = spawn_kernel("ta055-auth-data-dup", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(22u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"tok1");
    props.push(22u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"tok2");

    let packet = connect5_with_props("ta55-auth-data-dup-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with duplicate auth data closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with an incomplete Authentication Method length header.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_auth_method_truncated_header_closes_socket() {
    let kernel = spawn_kernel("ta055-auth-meth-hdr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let props = vec![21u8, 0u8];
    let packet = connect5_with_props("ta55-auth-meth-hdr-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated auth method length header closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated Authentication Method string.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_auth_method_truncated_string_closes_socket() {
    let kernel = spawn_kernel("ta055-auth-meth-str", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(21u8);
    props.extend_from_slice(&8u16.to_be_bytes());
    props.extend_from_slice(b"GS2-KRB");

    let packet = connect5_with_props("ta55-auth-meth-str-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated auth method string closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a UTF-16 surrogate codepoint in the Authentication Method.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_auth_method_utf16_surrogate_closes_socket() {
    let kernel = spawn_kernel("ta055-auth-meth-surr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(21u8);
    props.extend_from_slice(&3u16.to_be_bytes());
    props.extend_from_slice(&[0xED, 0xA0, 0x62]);

    let packet = connect5_with_props("ta55-auth-meth-surr-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with UTF-16 surrogate in auth method closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with duplicate Authentication Method properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_duplicate_auth_method_closes_socket() {
    let kernel = spawn_kernel("ta055-auth-meth-dup", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(21u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"MET1");
    props.push(21u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"MET2");

    let packet = connect5_with_props("ta55-auth-meth-dup-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with duplicate auth method closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated Client Identifier.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_client_id_truncated_closes_socket() {
    let kernel = spawn_kernel("ta055-cli-id-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&[0x00, 0x04, b'c', b'l', b'i']);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated client identifier closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a UTF-16 surrogate codepoint in the Client Identifier.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_client_id_utf16_surrogate_closes_socket() {
    let kernel = spawn_kernel("ta055-cli-id-surr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&[0x00, 0x04, b'c', 0xED, 0xA0, b'l']);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with UTF-16 surrogate in client identifier closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with invalid UTF-8 in the Client Identifier.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_client_id_invalid_utf8_closes_socket() {
    let kernel = spawn_kernel("ta055-cli-id-inv", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&[0x00, 0x04, b'c', b'l', b'i', 0xFF]);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid UTF-8 in client identifier closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated Maximum Packet Size property.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_maximum_packet_size_truncated_closes_socket() {
    let kernel = spawn_kernel("ta055-max-pkt-trunc", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let props = vec![39u8, 0u8];
    let packet = connect5_with_props("ta55-max-pkt-trunc-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated maximum packet size closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with duplicate Maximum Packet Size properties.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_duplicate_maximum_packet_size_closes_socket() {
    let kernel = spawn_kernel("ta055-max-pkt-dup", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(39u8);
    props.extend_from_slice(&100u32.to_be_bytes());
    props.push(39u8);
    props.extend_from_slice(&100u32.to_be_bytes());

    let packet = connect5_with_props("ta55-max-pkt-dup-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with duplicate maximum packet size closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with Maximum Packet Size set to 0.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_maximum_packet_size_zero_closes_socket() {
    let kernel = spawn_kernel("ta055-max-pkt-zero", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(39u8);
    props.extend_from_slice(&0u32.to_be_bytes());

    let packet = connect5_with_props("ta55-max-pkt-zero-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with maximum packet size zero closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with the password flag set but omits the password data.
/// The broker rejects the packet as malformed and closes the connection.
/// The socket close assertion fails if the broker keeps the connection open.
#[tokio::test]
async fn ta_055_connect_password_flag_missing_data_closes_socket() {
    let kernel = spawn_kernel("ta055-pwd-missing", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut rest = vec![
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x42, 0x00, 0x3C, 0x00,
    ];
    rest.extend_from_slice(&mqtt_str("ta55-pwd-flag-cli"));
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);

    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with password flag but missing password closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with Authentication Data (0x16) and no Authentication Method (0x15).
/// The broker rejects the connection as a protocol error and closes the connection.
/// Assertion that fails without the fix: `assert!(matches!(closed, Ok(Err(_))), "CONNECT with auth data and no auth method closes socket")`.
#[tokio::test]
async fn decode_failed_auth_data_no_method() {
    let kernel = spawn_kernel("ta055-auth-no-method", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = vec![22u8];
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"data");
    send(
        &mut sock,
        &connect5_with_props("ta55-auth-no-method-cli", true, 60, &props),
    )
    .await;

    match tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await {
        Ok(Ok((0x20, body))) => {
            assert_eq!(
                body.get(1).copied(),
                Some(0x82),
                "CONNACK carries Protocol Error (0x82)"
            );
            let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
            assert!(
                matches!(closed, Ok(Err(_))),
                "CONNECT with auth data and no auth method closes socket"
            );
        }
        Ok(Err(_)) => {}
        other => panic!("unexpected response to CONNECT with auth data no method: {other:?}"),
    }
    kernel.finish().await;
}
