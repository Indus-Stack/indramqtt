//! Conformance tests for TA-035: MQTT authorization and last will testament behaviours.

use super::support::*;

/// When a client connects with a last will and is banned while connected,
/// the broker suppresses the last will upon abnormal disconnect.
/// When the broker publishes the last will of a banned client,
/// `assert!(quiet.is_err(), "banned client last will message must not be published")` is the assertion that fails.
#[tokio::test]
async fn ta_035_publish_last_will_banned_client() {
    let kernel = spawn_kernel("ta-035-banned-lwt", None).await;

    // Subscriber connects and subscribes to the will topic.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect311("ta35-sub-ban", true, 60)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x20);
    send(&mut sub_sock, &subscribe(1, &[("ta35/banned/lwt", 0)])).await;
    let (ahead, _) = recv(&mut sub_sock).await;
    assert_eq!(ahead, 0x90);

    // Client connects with a registered last will.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect311_will(
            "ta35-banned-pub",
            60,
            "ta35/banned/lwt",
            b"banned-lwt-payload",
        ),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);

    // Ban the client while it remains connected.
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = http
        .post(format!("{base}/api/v5/banned"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "as": "clientid",
            "who": "ta35-banned-pub",
            "by": "test",
            "reason": "banned-test"
        }))
        .send()
        .await
        .expect("create ban entry");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    // Client connection drops abruptly without sending DISCONNECT.
    drop(pub_sock);

    // Verify subscriber receives no last will delivery from banned client.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "banned client last will message must not be published"
    );

    // Unbanned client connects with the same will topic.
    let mut norm_sock = dial(kernel.mqtt_port).await;
    send(
        &mut norm_sock,
        &connect311_will("ta35-norm-pub", 60, "ta35/banned/lwt", b"norm-lwt-payload"),
    )
    .await;
    let (head, _) = recv(&mut norm_sock).await;
    assert_eq!(head, 0x20);

    // Unbanned client drops connection abruptly.
    drop(norm_sock);

    // Subscriber receives the last will from the unbanned client.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    let pub_msg = parse_publish(head, &body);
    assert_eq!(pub_msg.payload, b"norm-lwt-payload");

    kernel.finish().await;
}

/// When a client registers a last will on an unauthorized topic,
/// the broker accepts CONNECT but denies will publish on disconnect.
/// When the broker publishes a last will to an unauthorized topic,
/// `assert!(quiet.is_err(), "last will message on unauthorized topic must not be delivered")` is the assertion that fails.
#[tokio::test]
async fn ta_035_publish_last_will_denied_topic() {
    let kernel = spawn_kernel("ta-035-denied-lwt", None).await;

    // Configure authorization with an explicit deny rule on the will topic.
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = http
        .put(format!("{base}/api/v5/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "allow",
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
                    "permission": "deny",
                    "topic": "ta35/denied/will/#"
                }
            ]
        }))
        .send()
        .await
        .expect("update authorization rules");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    // Subscriber connects and subscribes to both topics.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect311("ta35-sub-deny", true, 60)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut sub_sock,
        &subscribe(
            1,
            &[
                ("ta35/denied/will/topic", 0),
                ("ta35/allowed/will/topic", 0),
            ],
        ),
    )
    .await;
    let (ahead, _) = recv(&mut sub_sock).await;
    assert_eq!(ahead, 0x90);

    // Client connects with last will on the denied topic.
    let mut denied_pub = dial(kernel.mqtt_port).await;
    send(
        &mut denied_pub,
        &connect311_will(
            "ta35-denied-pub",
            60,
            "ta35/denied/will/topic",
            b"denied-will-payload",
        ),
    )
    .await;
    let (head, body) = recv(&mut denied_pub).await;
    assert_eq!(
        head, 0x20,
        "CONNECT succeeds even when will topic is unauthorized"
    );
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Denied client connection drops abruptly.
    drop(denied_pub);

    // Subscriber receives no message because will publish is unauthorized.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "last will message on unauthorized topic must not be delivered"
    );

    // Client connects with last will on an allowed topic.
    let mut allowed_pub = dial(kernel.mqtt_port).await;
    send(
        &mut allowed_pub,
        &connect311_will(
            "ta35-allowed-pub",
            60,
            "ta35/allowed/will/topic",
            b"allowed-will-payload",
        ),
    )
    .await;
    let (head, _) = recv(&mut allowed_pub).await;
    assert_eq!(head, 0x20);

    // Allowed client connection drops abruptly.
    drop(allowed_pub);

    // Subscriber receives the last will on the allowed topic.
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(
        head & 0xF0,
        0x30,
        "subscriber receives will on allowed topic"
    );
    let pub_msg = parse_publish(head, &body);
    assert_eq!(pub_msg.payload, b"allowed-will-payload");

    kernel.finish().await;
}

/// Builds an MQTT 5.0 CONNECT packet with a Last Will Testament.
fn connect5_will(
    client_id: &str,
    keepalive: u16,
    will_topic: &str,
    will_payload: &[u8],
) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05];
    rest.push(0x06); // clean_start + will_flag
    rest.extend_from_slice(&keepalive.to_be_bytes());
    rest.push(0x00); // connect properties length
    rest.extend_from_slice(&mqtt_str(client_id));
    rest.push(0x00); // will properties length
    rest.extend_from_slice(&mqtt_str(will_topic));
    rest.extend_from_slice(&(will_payload.len() as u16).to_be_bytes());
    rest.extend_from_slice(will_payload);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Unauthorized MQTT PUBLISH under deny_action = "disconnect" closes the publisher and delivers its LWT payload to a subscriber.
/// On pre-fix trunk, `assert_eq!(pub_msg.payload, b"pub-deny-lwt")` fails with timeout because ConnClose triggered Stop::Clean.
#[tokio::test]
async fn t_publish_deny_disconnect_publishes_last_will_testament() {
    let kernel = spawn_kernel("ta-035-pub-deny-lwt", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .put(format!("{base}/api/v5/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "allow",
            "deny_action": "disconnect"
        }))
        .send()
        .await
        .expect("update authz settings");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules/all"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                { "action": "publish", "permission": "deny", "topic": "ta35/forbidden/pub" }
            ]
        }))
        .send()
        .await
        .expect("update authz rules");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    // Watcher subscribes to LWT topic.
    let mut watcher = dial(kernel.mqtt_port).await;
    send(&mut watcher, &connect5("ta35-pub-lwt-watcher", true, 60, 0)).await;
    assert_eq!(recv(&mut watcher).await.0, 0x20);
    send(
        &mut watcher,
        &subscribe_v5(1, &[("ta35/lwt/pubdeny", 0)], 0),
    )
    .await;
    assert_eq!(recv(&mut watcher).await.0, 0x90);

    // Publisher connects with LWT, then publishes to forbidden topic.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut pub_sock,
        &connect5_will("ta35-pub-deny-cli", 60, "ta35/lwt/pubdeny", b"pub-deny-lwt"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta35/forbidden/pub", 1, 1, false, None, b"denied"),
    )
    .await;

    // Publisher receives PUBACK(0x87) + DISCONNECT(0x87) or DISCONNECT(0x87) and socket closes.
    let mut got_disconnect_0x87 = false;
    for _ in 0..3 {
        match tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await {
            Ok(Ok((0xE0, body))) => {
                if body.first() == Some(&0x87) {
                    got_disconnect_0x87 = true;
                }
            }
            Ok(Ok(_)) => continue,
            Ok(Err(_)) | Err(_) => break,
        }
    }
    assert!(
        got_disconnect_0x87,
        "publisher must receive DISCONNECT 0x87"
    );

    // Watcher receives LWT payload.
    let (wh, wb) = recv(&mut watcher).await;
    assert_eq!(wh & 0xF0, 0x30);
    let pub_msg = parse_publish5(wh, &wb);
    assert_eq!(pub_msg.payload, b"pub-deny-lwt");

    send(&mut watcher, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Unauthorized MQTT SUBSCRIBE under deny_action = "disconnect" closes the subscriber and delivers its LWT payload to a watcher.
/// On pre-fix trunk, `assert_eq!(pub_msg.payload, b"sub-deny-lwt")` fails with timeout because ConnClose triggered Stop::Clean.
#[tokio::test]
async fn t_subscribe_deny_disconnect_publishes_last_will_testament() {
    let kernel = spawn_kernel("ta-035-sub-deny-lwt", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = http
        .put(format!("{base}/api/v5/authorization/settings"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "allow",
            "deny_action": "disconnect"
        }))
        .send()
        .await
        .expect("update authz settings");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let res = http
        .post(format!(
            "{base}/api/v5/authorization/sources/built_in_database/rules/all"
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                { "action": "subscribe", "permission": "deny", "topic": "ta35/forbidden/sub" }
            ]
        }))
        .send()
        .await
        .expect("update authz rules");
    assert_eq!(res.status(), reqwest::StatusCode::NO_CONTENT);

    // Watcher subscribes to LWT topic.
    let mut watcher = dial(kernel.mqtt_port).await;
    send(&mut watcher, &connect5("ta35-sub-lwt-watcher", true, 60, 0)).await;
    assert_eq!(recv(&mut watcher).await.0, 0x20);
    send(
        &mut watcher,
        &subscribe_v5(1, &[("ta35/lwt/subdeny", 0)], 0),
    )
    .await;
    assert_eq!(recv(&mut watcher).await.0, 0x90);

    // Subscriber connects with LWT, then subscribes to forbidden topic.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_will("ta35-sub-deny-cli", 60, "ta35/lwt/subdeny", b"sub-deny-lwt"),
    )
    .await;
    assert_eq!(recv(&mut sub_sock).await.0, 0x20);

    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("ta35/forbidden/sub", 0)], 0),
    )
    .await;

    let mut got_disconnect_0x87 = false;
    for _ in 0..3 {
        match tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_sock)).await {
            Ok(Ok((0xE0, body))) => {
                if body.first() == Some(&0x87) {
                    got_disconnect_0x87 = true;
                }
            }
            Ok(Ok(_)) => continue,
            Ok(Err(_)) | Err(_) => break,
        }
    }
    assert!(
        got_disconnect_0x87,
        "subscriber must receive DISCONNECT 0x87"
    );

    // Watcher receives LWT payload.
    let (wh, wb) = recv(&mut watcher).await;
    assert_eq!(wh & 0xF0, 0x30);
    let pub_msg = parse_publish5(wh, &wb);
    assert_eq!(pub_msg.payload, b"sub-deny-lwt");

    send(&mut watcher, &[0xE0, 0x00]).await;
    kernel.finish().await;
}
