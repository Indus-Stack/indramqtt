use super::support::*;

/// Builds an MQTT 3.1.1 CONNECT packet carrying a last will with configurable QoS and retain flag.
fn connect311_will_opts(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
    will_qos: u8,
    will_retain: bool,
) -> Vec<u8> {
    let mut flags = 0x06u8 | ((will_qos & 0x03) << 3);
    if will_retain {
        flags |= 0x20;
    }
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, flags];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Builds an MQTT 5.0 CONNECT packet carrying a last will with configurable QoS and retain flag.
fn connect5_will_opts(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
    will_qos: u8,
    will_retain: bool,
) -> Vec<u8> {
    let mut flags = 0x06u8 | ((will_qos & 0x03) << 3);
    if will_retain {
        flags |= 0x20;
    }
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, flags];
    rest.extend_from_slice(&keepalive.to_be_bytes());
    // Connect properties: empty.
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(client_id));
    // Will properties: empty.
    rest.push(0x00);
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// An MQTT 5.0 client connects with a last will on an explicitly authorized topic.
/// The broker accepts the connection with CONNACK reason code 0x00 and keeps the socket active.
/// When the broker rejects an authorized will on CONNECT,
/// `assert_eq!(reason, 0x00, "CONNACK reason code is 0x00 when will topic is authorized")` is the assertion that fails.
#[tokio::test]
async fn ta_041_will_authorization_success() {
    let kernel = spawn_kernel("ta-041-will-auth-ok", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .put(format!("{base}/api/v5/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "deny",
            "deny_action": "ignore"
        }))
        .send()
        .await
        .expect("update authorization settings");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules/all"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                {
                    "action": "publish",
                    "permission": "allow",
                    "topic": "ta41/will/allowed"
                }
            ]
        }))
        .send()
        .await
        .expect("update authorization rules");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_will_opts(
            "ta41-will-auth-cli",
            60,
            "ta41/will/allowed",
            b"allowed-will",
            1,
            false,
        ),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(
        reason, 0x00,
        "CONNACK reason code is 0x00 when will topic is authorized"
    );

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut sock).await;
    assert_eq!(phead, 0xD0, "connection stays active for PINGRESP");
    kernel.finish().await;
}

/// An MQTT 3.1.1 client connects with a retained last will when retained messages are enabled.
/// The broker accepts the connection with CONNACK return code 0x00 and keeps the socket active.
/// When the broker rejects a retained will in MQTT 3.1.1,
/// `assert_eq!(code, 0x00, "MQTT 3.1.1 CONNACK return code is 0x00 for retained will")` is the assertion that fails.
#[tokio::test]
async fn ta_041_will_retain_supported_mqtt3() {
    let kernel = spawn_kernel("ta-041-will-ret3", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect311_will_opts("ta41-will-ret3-cli", 60, "ta41/will/ret3", b"ret3", 2, true),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(
        code, 0x00,
        "MQTT 3.1.1 CONNACK return code is 0x00 for retained will"
    );

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut sock).await;
    assert_eq!(phead, 0xD0, "connection stays active for PINGRESP");
    kernel.finish().await;
}

/// An MQTT 5.0 client connects with a retained last will when retained messages are enabled.
/// The broker accepts the connection with CONNACK reason code 0x00 and keeps the socket active.
/// When the broker rejects a retained will in MQTT 5.0,
/// `assert_eq!(reason, 0x00, "MQTT 5.0 CONNACK reason code is 0x00 for retained will")` is the assertion that fails.
#[tokio::test]
async fn ta_041_will_retain_supported_mqtt5() {
    let kernel = spawn_kernel("ta-041-will-ret5", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect5_will_opts("ta41-will-ret5-cli", 60, "ta41/will/ret5", b"ret5", 2, true),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(
        reason, 0x00,
        "MQTT 5.0 CONNACK reason code is 0x00 for retained will"
    );

    send(&mut sock, &[0xC0, 0x00]).await;
    let (phead, _) = recv(&mut sock).await;
    assert_eq!(phead, 0xD0, "connection stays active for PINGRESP");
    kernel.finish().await;
}

/// An MQTT 3.1.1 client connects with a wildcard in the last will topic.
/// The broker rejects the connection with CONNACK return code 2 and closes the socket.
/// When the broker accepts a wildcard will topic,
/// `assert_eq!(code, 2, "CONNACK rejects wildcard will topic with return code 2")` is the assertion that fails.
#[tokio::test]
async fn ta_041_will_topic_wildcard_rejected() {
    let kernel = spawn_kernel("ta-041-will-wild", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(
        &mut sock,
        &connect311_will_opts(
            "ta41-will-wild-cli",
            60,
            "top/#",
            b"wildcard-will",
            2,
            false,
        ),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "broker responds with CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(
        code, 2,
        "CONNACK rejects wildcard will topic with return code 2"
    );
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "socket closes after rejecting wildcard will topic"
    );
    kernel.finish().await;
}
