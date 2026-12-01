//! Conformance tests for management API publish and subscription operations (part 30).
//!
//! Proves that the broker supports management API publish, bulk publish,
//! invalid topic rejection, offline durable session queueing, and unmatched
//! subscriber responses over real TCP sockets and the management API.

use super::support::*;
use reqwest::StatusCode;

/// Management publish delivers a message to an active subscriber over TCP.
/// When the broker fails to deliver the published message to the subscriber,
/// `assert_eq!(msg.payload, b"hello-ta30-single", "client receives payload published via API")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_api_delivers_to_subscriber() {
    let kernel = spawn_kernel("ta030-pub-single", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta30-cli-pub-single", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(&mut sock, &subscribe(1, &[("ta30/pub/single", 0)])).await;
    let (suback_head, _) = recv(&mut sock).await;
    assert_eq!(suback_head, 0x90);

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "ta30/pub/single",
                "payload": "hello-ta30-single",
                "qos": 0
            }))
            .send(),
    )
    .await
    .expect("publish in time")
    .expect("publish send");
    assert_eq!(res.status(), StatusCode::OK, "publish returns 200 OK");

    let body: serde_json::Value = res.json().await.expect("json body");
    assert!(
        body["id"].is_string(),
        "publish response contains id string"
    );

    let (p_head, p_body) = recv(&mut sock).await;
    assert_eq!(p_head & 0xF0, 0x30, "received publish packet");
    let msg = parse_publish(p_head, &p_body);
    assert_eq!(msg.topic, "ta30/pub/single");
    assert_eq!(
        msg.payload, b"hello-ta30-single",
        "client receives payload published via API"
    );

    kernel.finish().await;
}

/// Management publish with an invalid topic filter returns HTTP 400 Bad Request.
/// When the broker accepts an invalid topic on publish,
/// `assert_eq!(res.status(), StatusCode::BAD_REQUEST, "invalid topic publish returns 400")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_bad_topic_returns_bad_request() {
    let kernel = spawn_kernel("ta030-pub-bad", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "not/a+/valid/topic",
                "payload": "hello-bad"
            }))
            .send(),
    )
    .await
    .expect("publish in time")
    .expect("publish send");
    assert_eq!(
        res.status(),
        StatusCode::BAD_REQUEST,
        "invalid topic publish returns 400"
    );

    let body: serde_json::Value = res.json().await.expect("json body");
    assert_eq!(body["code"], "BAD_REQUEST", "error code is BAD_REQUEST");

    kernel.finish().await;
}

/// Bulk management publish with an invalid topic returns HTTP 400 Bad Request.
/// When the broker accepts a bulk batch containing an invalid topic,
/// `assert_eq!(res.status(), StatusCode::BAD_REQUEST, "bulk publish with invalid topic returns 400")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_bad_topic_bulk_returns_bad_request() {
    let kernel = spawn_kernel("ta030-pub-bad-bulk", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish/bulk"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                {"topic": "not/a+/valid/topic", "payload": "hello-bad"},
                {"topic": "ta30/good/topic", "payload": "hello-good"}
            ]))
            .send(),
    )
    .await
    .expect("bulk publish in time")
    .expect("bulk publish send");
    assert_eq!(
        res.status(),
        StatusCode::BAD_REQUEST,
        "bulk publish with invalid topic returns 400"
    );

    kernel.finish().await;
}

/// Bulk management publish delivers messages to multiple matching subscribers.
/// When the broker fails to deliver bulk published messages to the subscribers,
/// `assert_eq!(msg1.payload, b"bulk-payload-1", "subscriber receives first bulk payload")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_bulk_api_delivers_messages() {
    let kernel = spawn_kernel("ta030-pub-bulk", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta30-cli-bulk", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(
        &mut sock,
        &subscribe(1, &[("ta30/bulk/topic1", 0), ("ta30/bulk/topic2", 0)]),
    )
    .await;
    let (suback_head, _) = recv(&mut sock).await;
    assert_eq!(suback_head, 0x90);

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish/bulk"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                {"topic": "ta30/bulk/topic1", "payload": "bulk-payload-1", "qos": 0},
                {"topic": "ta30/bulk/topic2", "payload": "bulk-payload-2", "qos": 0}
            ]))
            .send(),
    )
    .await
    .expect("bulk publish in time")
    .expect("bulk publish send");
    assert_eq!(res.status(), StatusCode::OK, "bulk publish returns 200 OK");

    let body: serde_json::Value = res.json().await.expect("json body");
    let arr = body.as_array().expect("response is array");
    assert_eq!(arr.len(), 2, "bulk response holds two results");
    assert!(arr[0]["id"].is_string(), "first entry contains id");
    assert!(arr[1]["id"].is_string(), "second entry contains id");

    let (h1, b1) = recv(&mut sock).await;
    let msg1 = parse_publish(h1, &b1);
    assert_eq!(
        msg1.payload, b"bulk-payload-1",
        "subscriber receives first bulk payload"
    );

    let (h2, b2) = recv(&mut sock).await;
    let msg2 = parse_publish(h2, &b2);
    assert_eq!(
        msg2.payload, b"bulk-payload-2",
        "subscriber receives second bulk payload"
    );

    kernel.finish().await;
}

/// Bulk publish containing one invalid topic rejects the whole batch with HTTP 400.
/// When the broker accepts a batch with one invalid topic,
/// `assert_eq!(res.status(), StatusCode::BAD_REQUEST, "bulk publish with one invalid topic returns 400 Bad Request")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_bulk_one_invalid_topic_fails_batch() {
    let kernel = spawn_kernel("ta030-bulk-inv-topic", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta30-cli-bulk-inv", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(
        &mut sock,
        &subscribe(1, &[("ta30/bulk/valid1", 0), ("ta30/bulk/valid2", 0)]),
    )
    .await;
    let (suback_head, _) = recv(&mut sock).await;
    assert_eq!(suback_head, 0x90);

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish/bulk"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                {"topic": "ta30/bulk/valid1", "payload": "p1", "qos": 0},
                {"topic": "ta30/bulk/valid2", "payload": "p2", "qos": 0},
                {"topic": "bad/#/wildcard", "payload": "p3", "qos": 0}
            ]))
            .send(),
    )
    .await
    .expect("bulk publish in time")
    .expect("bulk publish send");
    assert_eq!(
        res.status(),
        StatusCode::BAD_REQUEST,
        "bulk publish with one invalid topic returns 400 Bad Request"
    );

    kernel.finish().await;
}

/// Publishing to a topic without subscribers returns HTTP 202 Accepted.
/// When the broker returns a non-202 status for unmatched publish,
/// `assert_eq!(res.status(), StatusCode::ACCEPTED, "publish with no matching subscribers returns 202 Accepted")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_no_subscriber_returns_accepted() {
    let kernel = spawn_kernel("ta030-pub-no-sub", None).await;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);

    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "ta30/nobody/home",
                "payload": "hello-nobody",
                "qos": 0
            }))
            .send(),
    )
    .await
    .expect("publish in time")
    .expect("publish send");
    assert_eq!(
        res.status(),
        StatusCode::ACCEPTED,
        "publish with no matching subscribers returns 202 Accepted"
    );

    let body: serde_json::Value = res.json().await.expect("json body");
    assert_eq!(
        body["reason_code"], 16,
        "reason code is 16 no matching subscribers"
    );
    assert_eq!(
        body["message"], "no_matching_subscribers",
        "message is no_matching_subscribers"
    );

    kernel.finish().await;
}

/// Bulk publish with one unmatched topic returns HTTP 202 Accepted with per-message results.
/// When the broker fails to report HTTP 202 Accepted for partially matched bulk publish,
/// `assert_eq!(res.status(), StatusCode::ACCEPTED, "bulk publish with one unmatched topic returns 202 Accepted")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_no_subscriber_bulk_returns_accepted() {
    let kernel = spawn_kernel("ta030-pub-no-sub-bulk", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta30-cli-no-sub-bulk", true, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(
        &mut sock,
        &subscribe(1, &[("ta30/bulk/sub1", 0), ("ta30/bulk/sub2", 0)]),
    )
    .await;
    let (suback_head, _) = recv(&mut sock).await;
    assert_eq!(suback_head, 0x90);

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish/bulk"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!([
                {"topic": "ta30/bulk/sub1", "payload": "matched1", "qos": 0},
                {"topic": "ta30/bulk/sub2", "payload": "matched2", "qos": 0},
                {"topic": "ta30/bulk/unmatched", "payload": "unmatched", "qos": 0}
            ]))
            .send(),
    )
    .await
    .expect("bulk publish in time")
    .expect("bulk publish send");
    assert_eq!(
        res.status(),
        StatusCode::ACCEPTED,
        "bulk publish with one unmatched topic returns 202 Accepted"
    );

    let body: serde_json::Value = res.json().await.expect("json body");
    let arr = body.as_array().expect("response is array");
    assert_eq!(arr.len(), 3, "bulk response holds three results");
    assert!(arr[0]["id"].is_string(), "first entry contains id");
    assert!(arr[1]["id"].is_string(), "second entry contains id");
    assert_eq!(
        arr[2]["reason_code"], 16,
        "unmatched entry has reason_code 16"
    );
    assert_eq!(
        arr[2]["message"], "no_matching_subscribers",
        "unmatched entry message"
    );

    let (h1, b1) = recv(&mut sock).await;
    let msg1 = parse_publish(h1, &b1);
    assert_eq!(
        msg1.payload, b"matched1",
        "subscriber receives first matched message"
    );

    let (h2, b2) = recv(&mut sock).await;
    let msg2 = parse_publish(h2, &b2);
    assert_eq!(
        msg2.payload, b"matched2",
        "subscriber receives second matched message"
    );

    kernel.finish().await;
}

/// Management publish queues messages for offline durable sessions and delivers upon reconnect.
/// When the broker fails to deliver queued messages to a reconnected durable session,
/// `assert_eq!(msg.payload, b"hello-offline-durable", "reconnected durable client receives offline queued message")` is the assertion that fails.
#[tokio::test]
async fn ta_030_publish_offline_durable_session_queues_and_delivers() {
    let kernel = spawn_kernel("ta030-pub-offline", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, &connect311("ta30-cli-offline", false, 60)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (false, 0));

    send(&mut sock, &subscribe(1, &[("ta30/offline/delivery", 1)])).await;
    let (suback_head, _) = recv(&mut sock).await;
    assert_eq!(suback_head, 0x90);

    drop(sock);

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = tokio::time::timeout(
        STEP,
        http.post(format!("{base}/api/v5/publish"))
            .bearer_auth(API_KEY)
            .json(&serde_json::json!({
                "topic": "ta30/offline/delivery",
                "payload": "hello-offline-durable",
                "qos": 1
            }))
            .send(),
    )
    .await
    .expect("publish in time")
    .expect("publish send");
    assert_eq!(
        res.status(),
        StatusCode::OK,
        "API publish to offline durable session returns 200 OK"
    );

    let body: serde_json::Value = res.json().await.expect("json body");
    assert!(
        body["id"].is_string(),
        "publish response contains id string"
    );

    let mut resume = dial(kernel.mqtt_port).await;
    send(&mut resume, &connect311("ta30-cli-offline", false, 60)).await;
    let (head, body) = recv(&mut resume).await;
    assert_eq!(head, 0x20);
    assert_eq!(parse_connack311(&body), (true, 0));

    let (p_head, p_body) = recv(&mut resume).await;
    assert_eq!(p_head & 0xF0, 0x30, "received publish packet on resume");
    let msg = parse_publish(p_head, &p_body);
    assert_eq!(msg.topic, "ta30/offline/delivery");
    assert_eq!(msg.qos, 1);
    assert_eq!(
        msg.payload, b"hello-offline-durable",
        "reconnected durable client receives offline queued message"
    );

    kernel.finish().await;
}
