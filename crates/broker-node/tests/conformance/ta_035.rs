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
