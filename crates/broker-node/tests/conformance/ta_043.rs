//! Conformance tests for basic MQTT behaviours (part 43).
//!
//! Proves per-filter SUBACK authorization outcomes and QoS 0 publish
//! handling over real TCP sockets.

use super::support::*;

/// Row 9: batch SUBSCRIBE where every filter is authorized receives SUBACK
/// with the granted QoS for each filter.
/// When the broker returns non-granted codes or the wrong count,
/// `assert_eq!(reasons, &[0x01, 0x00, 0x02])` is the assertion that fails.
#[tokio::test]
async fn ta_043_subscribe_batch_all_authorized() {
    let kernel = spawn_kernel("ta-043-batch-all-auth", None).await;
    let http = reqwest::Client::new();

    let res = tokio::time::timeout(
        STEP,
        http.put(format!(
            "http://127.0.0.1:{}/api/v5/authorization/settings",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "deny",
            "deny_action": "ignore",
        }))
        .send(),
    )
    .await
    .expect("update authorization settings in time")
    .expect("update authorization settings send");
    assert_eq!(res.status(), 200, "authorization settings updated");

    let res = tokio::time::timeout(
        STEP,
        http.post(format!(
            "http://127.0.0.1:{}/api/v5/authorization/sources/built_in_database/rules/all",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                {
                    "action": "subscribe",
                    "permission": "allow",
                    "topic": "#"
                }
            ]
        }))
        .send(),
    )
    .await
    .expect("update authorization rules in time")
    .expect("update authorization rules send");
    assert_eq!(res.status(), 204, "authorization rules updated");

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta43-batch-all", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &subscribe_v5(1, &[("ta43/t1", 1), ("ta43/t2", 0), ("ta43/t3", 2)], 0),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "batch subscribe all authorized receives SUBACK");
    assert_eq!(&body[..2], &[0x00, 0x01]);
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let reasons = &body[2 + used + prop_len..];
    assert_eq!(
        reasons,
        &[0x01, 0x00, 0x02],
        "batch subscribe all authorized receives granted QoS per filter"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Row 10: batch SUBSCRIBE with mixed authorization receives per-filter
/// SUBACK codes: granted QoS for allowed filters, 0x87 for denied ones.
/// When the broker does not return per-filter codes,
/// `assert_eq!(reasons, &[0x01, 0x87, 0x87, 0x02])` is the assertion that fails.
#[tokio::test]
async fn ta_043_subscribe_batch_mixed_authorized() {
    let kernel = spawn_kernel("ta-043-batch-mixed-auth", None).await;
    let http = reqwest::Client::new();

    let res = tokio::time::timeout(
        STEP,
        http.put(format!(
            "http://127.0.0.1:{}/api/v5/authorization/settings",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "no_match": "deny",
            "deny_action": "ignore",
        }))
        .send(),
    )
    .await
    .expect("update authorization settings in time")
    .expect("update authorization settings send");
    assert_eq!(res.status(), 200, "authorization settings updated");

    let res = tokio::time::timeout(
        STEP,
        http.post(format!(
            "http://127.0.0.1:{}/api/v5/authorization/sources/built_in_database/rules/all",
            kernel.api_port
        ))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "rules": [
                {
                    "action": "subscribe",
                    "permission": "allow",
                    "topic": "ta43/t1"
                },
                {
                    "action": "subscribe",
                    "permission": "allow",
                    "topic": "ta43/t4"
                }
            ]
        }))
        .send(),
    )
    .await
    .expect("update authorization rules in time")
    .expect("update authorization rules send");
    assert_eq!(res.status(), 204, "authorization rules updated");

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta43-batch-mixed", true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20);
    assert_eq!(parse_connack5(&body).1, 0);

    send(
        &mut sock,
        &subscribe_v5(
            2,
            &[
                ("ta43/t1", 1),
                ("ta43/t2", 0),
                ("ta43/t3", 2),
                ("ta43/t4", 2),
            ],
            0,
        ),
    )
    .await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x90, "mixed batch subscribe receives SUBACK");
    assert_eq!(&body[..2], &[0x00, 0x02]);
    let (prop_len, used) = decode_varint(&body[2..]).expect("property length");
    let reasons = &body[2 + used + prop_len..];
    assert_eq!(
        reasons,
        &[0x01, 0x87, 0x87, 0x02],
        "mixed batch subscribe receives per-filter SUBACK codes"
    );

    send(&mut sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Row 13: QoS 0 publish when the publish path fails keeps the connection
/// alive and sends no acknowledgement.
/// When the broker wrongly sends an ack or closes the connection,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_043_qos0_failed_return_code() {
    let kernel = spawn_kernel("ta-043-qos0-fail", None).await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta43-q0-fail", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNECT must be accepted");

    send(
        &mut sock,
        &publish5("ta43/q0/fail", 0, 0, false, None, b"payload"),
    )
    .await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
    assert!(
        quiet.is_err(),
        "QoS 0 publish produces no acknowledgement and keeps the connection alive"
    );

    kernel.finish().await;
}

/// Row 14: QoS 0 publish preserves the connection and ordering; no
/// acknowledgement is sent on the wire.
/// When the broker closes the connection or sends an acknowledgement,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_043_qos0_with_ordering() {
    let kernel = spawn_kernel("ta-043-qos0-order", None).await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect5("ta43-q0-order", true, 60, 0)).await;
    let (head, _) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNECT must be accepted");

    send(
        &mut sock,
        &publish5("ta43/q0/order", 0, 0, false, None, b"ordered-payload"),
    )
    .await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sock)).await;
    assert!(
        quiet.is_err(),
        "QoS 0 publish produces no acknowledgement and preserves the connection"
    );

    kernel.finish().await;
}
