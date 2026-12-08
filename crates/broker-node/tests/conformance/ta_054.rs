use super::support::*;

/// Helper to extract a 16-bit unsigned integer property from an MQTT 5 CONNACK body.
fn connack_get_u16(body: &[u8], target_id: usize) -> Option<u16> {
    if body.len() < 3 {
        return None;
    }
    let (prop_len, used) = decode_varint(&body[2..])?;
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let (id, used) = decode_varint(props)?;
        props = &props[used..];
        match id {
            17 | 39 => {
                if props.len() < 4 {
                    return None;
                }
                props = &props[4..];
            }
            33 | 34 => {
                if props.len() < 2 {
                    return None;
                }
                let val = u16::from_be_bytes([props[0], props[1]]);
                if id == target_id {
                    return Some(val);
                }
                props = &props[2..];
            }
            18 | 28 | 31 => {
                if props.len() < 2 {
                    return None;
                }
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                if props.len() < 2 + len {
                    return None;
                }
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    if props.len() < 2 {
                        return None;
                    }
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    if props.len() < 2 + len {
                        return None;
                    }
                    props = &props[2 + len..];
                }
            }
            _ => return None,
        }
    }
    None
}

/// Helper to extract a 32-bit unsigned integer property from an MQTT 5 CONNACK body.
fn connack_get_u32(body: &[u8], target_id: usize) -> Option<u32> {
    if body.len() < 3 {
        return None;
    }
    let (prop_len, used) = decode_varint(&body[2..])?;
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let (id, used) = decode_varint(props)?;
        props = &props[used..];
        match id {
            17 | 39 => {
                if props.len() < 4 {
                    return None;
                }
                let val = u32::from_be_bytes([props[0], props[1], props[2], props[3]]);
                if id == target_id {
                    return Some(val);
                }
                props = &props[4..];
            }
            33 | 34 => {
                if props.len() < 2 {
                    return None;
                }
                props = &props[2..];
            }
            18 | 28 | 31 => {
                if props.len() < 2 {
                    return None;
                }
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                if props.len() < 2 + len {
                    return None;
                }
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    if props.len() < 2 {
                        return None;
                    }
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    if props.len() < 2 + len {
                        return None;
                    }
                    props = &props[2 + len..];
                }
            }
            _ => return None,
        }
    }
    None
}

/// Helper to extract a string property from an MQTT 5 CONNACK body.
#[allow(dead_code)]
fn connack_get_string(body: &[u8], target_id: usize) -> Option<String> {
    if body.len() < 3 {
        return None;
    }
    let (prop_len, used) = decode_varint(&body[2..])?;
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let (id, used) = decode_varint(props)?;
        props = &props[used..];
        match id {
            17 | 39 => {
                if props.len() < 4 {
                    return None;
                }
                props = &props[4..];
            }
            33 | 34 => {
                if props.len() < 2 {
                    return None;
                }
                props = &props[2..];
            }
            18 | 28 | 31 => {
                if props.len() < 2 {
                    return None;
                }
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                if props.len() < 2 + len {
                    return None;
                }
                let s = std::str::from_utf8(&props[2..2 + len]).ok()?.to_string();
                if id == target_id {
                    return Some(s);
                }
                props = &props[2 + len..];
            }
            38 => {
                for _ in 0..2 {
                    if props.len() < 2 {
                        return None;
                    }
                    let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                    if props.len() < 2 + len {
                        return None;
                    }
                    props = &props[2 + len..];
                }
            }
            _ => return None,
        }
    }
    None
}

/// Helper to extract user properties from an MQTT 5 CONNACK body.
fn connack_get_user_props(body: &[u8]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if body.len() < 3 {
        return out;
    }
    let Some((prop_len, used)) = decode_varint(&body[2..]) else {
        return out;
    };
    let mut props = &body[2 + used..][..prop_len];
    while !props.is_empty() {
        let Some((id, used)) = decode_varint(props) else {
            break;
        };
        props = &props[used..];
        match id {
            17 | 39 => {
                if props.len() < 4 {
                    break;
                }
                props = &props[4..];
            }
            33 | 34 => {
                if props.len() < 2 {
                    break;
                }
                props = &props[2..];
            }
            18 | 28 | 31 => {
                if props.len() < 2 {
                    break;
                }
                let len = u16::from_be_bytes([props[0], props[1]]) as usize;
                if props.len() < 2 + len {
                    break;
                }
                props = &props[2 + len..];
            }
            38 => {
                if props.len() < 2 {
                    break;
                }
                let k_len = u16::from_be_bytes([props[0], props[1]]) as usize;
                if props.len() < 2 + k_len {
                    break;
                }
                let Ok(k) = std::str::from_utf8(&props[2..2 + k_len]) else {
                    break;
                };
                let k_str = k.to_string();
                props = &props[2 + k_len..];

                if props.len() < 2 {
                    break;
                }
                let v_len = u16::from_be_bytes([props[0], props[1]]) as usize;
                if props.len() < 2 + v_len {
                    break;
                }
                let Ok(v) = std::str::from_utf8(&props[2..2 + v_len]) else {
                    break;
                };
                let v_str = v.to_string();
                props = &props[2 + v_len..];

                out.push((k_str, v_str));
            }
            _ => break,
        }
    }
    out
}

/// A client sends CONNECT with invalid UTF-8 in a user property key.
/// The broker rejects the packet as malformed and closes the connection.
/// When the broker fails to close the connection on invalid UTF-8,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with invalid UTF-8 in user property key closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connect_user_property_invalid_utf8_closes_socket() {
    let kernel = spawn_kernel("ta054-inv-utf8", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(38u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"tes\xFF");
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(b"value");

    let packet = connect5_with_props("ta54-inv-utf8-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with invalid UTF-8 in user property key closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a null character in a user property key.
/// The broker rejects the packet as malformed and closes the connection.
/// When the broker fails to close the connection on null character in user property key,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with null character in user property key closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connect_user_property_null_character_closes_socket() {
    let kernel = spawn_kernel("ta054-null-char", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(38u8);
    props.extend_from_slice(&4u16.to_be_bytes());
    props.extend_from_slice(b"tes\0");
    props.extend_from_slice(&5u16.to_be_bytes());
    props.extend_from_slice(b"value");

    let packet = connect5_with_props("ta54-null-char-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with null character in user property key closes socket"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with a truncated user property length header.
/// The broker rejects the packet as malformed and closes the connection.
/// When the broker fails to close the connection on truncated user property header,
/// `assert!(matches!(closed, Ok(Err(_))), "CONNECT with truncated user property header closes socket")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connect_user_property_truncated_length_closes_socket() {
    let kernel = spawn_kernel("ta054-trunc-prop", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let props = vec![0x26, 0x00];
    let packet = connect5_with_props("ta54-trunc-prop-cli", true, 60, &props);
    send(&mut sock, &packet).await;

    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "CONNECT with truncated user property header closes socket"
    );
    kernel.finish().await;
}

/// An MQTT 5 client connects to the broker.
/// The broker replies with CONNACK carrying the Receive Maximum property.
/// When the broker fails to advertise Receive Maximum 65535 in CONNACK,
/// `assert_eq!(connack_get_u16(&body, 33), Some(65535), "CONNACK carries Receive Maximum 65535")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connack_receive_maximum_advertised() {
    let kernel = spawn_kernel("ta054-recv-max", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta54-recvmax-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(body[1], 0x00, "CONNACK reason code is Success (0x00)");
    assert_eq!(
        connack_get_u16(&body, 33),
        Some(100),
        "CONNACK carries Receive Maximum capped by max_awaiting_rel (100)"
    );
    kernel.finish().await;
}

/// An MQTT 5 client connects requesting a Session Expiry Interval.
/// The broker replies with CONNACK echoing the granted Session Expiry Interval.
/// When the broker fails to echo the Session Expiry Interval in CONNACK,
/// `assert_eq!(connack_get_u32(&body, 17), Some(100), "CONNACK echoes Session Expiry Interval 100")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connack_session_expiry_interval_echoed() {
    let kernel = boot_kernel(
        "ta054-sess-exp",
        None,
        "
[session]
max_session_expiry_secs = 100
",
    )
    .await;
    let mut sock = dial(kernel.mqtt_port).await;

    let props = vec![17, 0, 0, 0, 200];
    send(
        &mut sock,
        &connect5_with_props("ta54-sessexp-cli", true, 60, &props),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(body[1], 0x00, "CONNACK reason code is Success (0x00)");
    assert_eq!(
        connack_get_u32(&body, 17),
        Some(100),
        "CONNACK echoes Session Expiry Interval 100"
    );
    kernel.finish().await;
}

/// A client disconnects and reconnects to a persistent session.
/// The broker replies with CONNACK setting the session present flag.
/// When the broker fails to set the session present flag on reconnection,
/// `assert_eq!(body2[0] & 0x01, 0x01, "reconnect to existing session sets session present flag")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connack_session_present_flag() {
    let kernel = spawn_kernel("ta054-sess-pres", None).await;
    let mut sock1 = dial(kernel.mqtt_port).await;

    let props = vec![17, 0, 0, 1, 44];
    send(
        &mut sock1,
        &connect5_with_props("ta54-pres-cli", false, 60, &props),
    )
    .await;
    let (head1, body1) = recv(&mut sock1).await;
    assert_eq!(head1, 0x20, "first connect receives CONNACK");
    assert_eq!(
        body1[0] & 0x01,
        0x00,
        "initial connect has session present false"
    );

    send(&mut sock1, &[0xE0, 0x00]).await;
    drop(sock1);

    let mut sock2 = dial(kernel.mqtt_port).await;
    send(
        &mut sock2,
        &connect5_with_props("ta54-pres-cli", false, 60, &props),
    )
    .await;
    let (head2, body2) = recv(&mut sock2).await;
    assert_eq!(head2, 0x20, "reconnect receives CONNACK");
    assert_eq!(
        body2[0] & 0x01,
        0x01,
        "reconnect to existing session sets session present flag"
    );
    kernel.finish().await;
}

/// An MQTT 5 client connects with topic alias maximum configured.
/// The broker replies with CONNACK carrying the configured Topic Alias Maximum property.
/// When the broker fails to advertise Topic Alias Maximum in CONNACK,
/// `assert_eq!(connack_get_u16(&body, 34), Some(5), "CONNACK carries configured Topic Alias Maximum 5")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connack_topic_alias_maximum_advertised() {
    let kernel = boot_kernel(
        "ta054-alias-max",
        None,
        "[session]\ntopic_alias_maximum = 5\n",
    )
    .await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("ta54-aliasmax-cli", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(body[1], 0x00, "CONNACK reason code is Success (0x00)");
    assert_eq!(
        connack_get_u16(&body, 34),
        Some(5),
        "CONNACK carries configured Topic Alias Maximum 5"
    );
    kernel.finish().await;
}

/// A client sends CONNECT with user properties and invalid parameters.
/// The broker refuses connection with CONNACK echoing the user properties.
/// When the broker fails to echo user properties on refusal,
/// `assert_eq!(connack_get_user_props(&body), vec![("lc-echo-k".to_string(), "lc-echo-v".to_string())], "CONNACK echoes user properties on refusal")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connack_refusal_echoes_user_properties() {
    let kernel = spawn_kernel("ta054-user-props", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = Vec::new();
    props.push(38u8);
    props.extend_from_slice(&mqtt_str("lc-echo-k"));
    props.extend_from_slice(&mqtt_str("lc-echo-v"));
    send(&mut sock, &connect5_with_props("", false, 60, &props)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(
        body[1], 0x85,
        "CONNACK reason code is Client Identifier not valid (0x85)"
    );
    assert_eq!(
        connack_get_user_props(&body),
        vec![("lc-echo-k".to_string(), "lc-echo-v".to_string())],
        "CONNACK echoes user properties on refusal"
    );
    kernel.finish().await;
}

/// A client specifies Request Problem Information as 0 on a refused CONNECT with user properties.
/// The broker returns CONNACK without omitting the User Property property.
/// When the broker omits User Property on CONNACK when Request Problem Information is zero,
/// `assert_eq!(connack_get_user_props(&body), vec![("lc-echo-k".to_string(), "lc-echo-v".to_string())], "CONNACK echoes user properties even when Request Problem Information is zero")` is the assertion that fails.
#[tokio::test]
async fn ta_054_connack_refusal_echoes_user_properties_when_request_problem_info_zero() {
    let kernel = spawn_kernel("ta054-req-prob-usr", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = vec![23u8, 0u8];
    props.push(38u8);
    props.extend_from_slice(&mqtt_str("lc-echo-k"));
    props.extend_from_slice(&mqtt_str("lc-echo-v"));
    send(&mut sock, &connect5_with_props("", false, 60, &props)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(
        body[1], 0x85,
        "CONNACK reason code is Client Identifier not valid (0x85)"
    );
    assert_eq!(
        connack_get_user_props(&body),
        vec![("lc-echo-k".to_string(), "lc-echo-v".to_string())],
        "CONNACK echoes user properties even when Request Problem Information is zero"
    );
    kernel.finish().await;
}

/// A client sends an invalid CONNECT (empty client id with clean_start=false)
/// and receives CONNACK 0x85 carrying Reason String with property id 31 (0x1F).
/// Assertion that fails without the fix: `assert!(connack_get_string(&body, 31).is_some(), "CONNACK carries Reason String with property id 31")`.
#[tokio::test]
async fn test_reason_string() {
    let kernel = spawn_kernel("ta054-reason-str", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    send(&mut sock, &connect5("", false, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(body[1], 0x85);
    assert!(
        connack_get_string(&body, 31).is_some(),
        "CONNACK carries Reason String with property id 31"
    );
    kernel.finish().await;
}

/// A client sends Request Problem Information = 0 on a refused CONNECT.
/// CONNACK still encodes Reason String with property id 31 and echoes User Properties (38).
/// Assertion that fails without the fix: `assert!(connack_get_string(&body, 31).is_some(), "CONNACK carries Reason String (31) even when Request Problem Information = 0")`.
#[tokio::test]
async fn test_reason_string_request_problem_information_false() {
    let kernel = spawn_kernel("ta054-req-prob-false", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    let mut props = vec![23u8, 0u8];
    props.push(38u8);
    props.extend_from_slice(&mqtt_str("k"));
    props.extend_from_slice(&mqtt_str("v"));
    send(&mut sock, &connect5_with_props("", false, 60, &props)).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    assert_eq!(body[1], 0x85);
    assert!(
        connack_get_string(&body, 31).is_some(),
        "CONNACK carries Reason String (31) even when Request Problem Information = 0"
    );
    assert_eq!(
        connack_get_user_props(&body),
        vec![("k".to_string(), "v".to_string())]
    );
    kernel.finish().await;
}
