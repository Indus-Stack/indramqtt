//! Conformance tests for basic MQTT behaviours (part 38).
//!
//! Proves that the broker honours retain handling options, cleans retained messages
//! upon publishing an empty payload, ignores topics with dollar sign prefixes for
//! root wildcard subscriptions, delivers matching retained messages for single-level
//! and multi-level wildcards, forwards subscription identifiers on delivery, retains
//! stored messages when publishers are banned, enforces payload size caps on retained
//! storage, delivers retained messages upon session resumption without duplication,
//! and drops new topics when the retained table capacity is reached over real TCP sockets.

use super::support::*;

/// Proves that when an MQTT 5 client subscribes with Retain Handling options (rh=0, rh=1, rh=2),
/// the broker sends retained messages on every subscription for rh=0, only on new subscriptions
/// for rh=1, and never for rh=2.
/// When the broker fails to evaluate Retain Handling options,
/// `assert_eq!(p1.payload, b"ta38-rh-data")` is the assertion that fails.
#[tokio::test]
async fn ta_038_retain_handling() {
    let kernel = spawn_kernel("ta-038-rh", None).await;
    let topic = "ta38/rh/topic";

    // Publisher stores one retained message.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-rh-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311(topic, 1, 1, true, b"ta38-rh-data"),
    )
    .await;
    let (ack, _) = recv(&mut pub_sock).await;
    assert_eq!(ack, 0x40);

    // Client 1 subscribes with rh=0 (0x00). Retained message delivers on every subscribe.
    let mut cli1 = dial(kernel.mqtt_port).await;
    send(&mut cli1, &connect5("ta38-rh-c1", true, 60, 0)).await;
    let (head, _) = recv(&mut cli1).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut cli1, &subscribe_v5(1, &[(topic, 0x00)], 0)).await;
    let (shead, _) = recv(&mut cli1).await;
    assert_eq!(shead, 0x90);
    let (phead, pbody) = recv(&mut cli1).await;
    let p1 = parse_publish5(phead, &pbody);
    assert_eq!(p1.payload, b"ta38-rh-data");

    // Client 1 resubscribes with rh=0. Retained message delivers again.
    send(&mut cli1, &subscribe_v5(2, &[(topic, 0x00)], 0)).await;
    let (shead2, _) = recv(&mut cli1).await;
    assert_eq!(shead2, 0x90);
    let (phead2, pbody2) = recv(&mut cli1).await;
    let p2 = parse_publish5(phead2, &pbody2);
    assert_eq!(p2.payload, b"ta38-rh-data");

    // Client 2 subscribes with rh=2 (0x20). Never delivers retained message on subscribe.
    let mut cli2 = dial(kernel.mqtt_port).await;
    send(&mut cli2, &connect5("ta38-rh-c2", true, 60, 0)).await;
    let (head, _) = recv(&mut cli2).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut cli2, &subscribe_v5(1, &[(topic, 0x20)], 0)).await;
    let (shead, _) = recv(&mut cli2).await;
    assert_eq!(shead, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut cli2)).await;
    assert!(quiet.is_err(), "rh=2 must not deliver retained message");

    // Client 3 subscribes with rh=1 (0x10). First subscription is new and delivers.
    let mut cli3 = dial(kernel.mqtt_port).await;
    send(&mut cli3, &connect5("ta38-rh-c3", true, 60, 0)).await;
    let (head, _) = recv(&mut cli3).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut cli3, &subscribe_v5(1, &[(topic, 0x10)], 0)).await;
    let (shead, _) = recv(&mut cli3).await;
    assert_eq!(shead, 0x90);
    let (phead, pbody) = recv(&mut cli3).await;
    let p3 = parse_publish5(phead, &pbody);
    assert_eq!(p3.payload, b"ta38-rh-data");

    // Client 3 resubscribes with rh=1 (0x10). Pre-existing subscription suppresses delivery.
    send(&mut cli3, &subscribe_v5(2, &[(topic, 0x10)], 0)).await;
    let (shead2, _) = recv(&mut cli3).await;
    assert_eq!(shead2, 0x90);
    let quiet3 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut cli3)).await;
    assert!(
        quiet3.is_err(),
        "rh=1 must not deliver retained message on resubscribe"
    );

    kernel.finish().await;
}

/// Proves that when a client publishes a message with retain true, the broker stores
/// the message and delivers it to future subscribers; publishing a zero-length payload
/// with retain true deletes the stored message so subsequent subscribers receive nothing.
/// When the broker fails to clear the retained message,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_038_store_and_clean() {
    let kernel = spawn_kernel("ta-038-st-clean", None).await;
    let topic = "ta38/store/clean";

    // Publisher stores a retained message.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-sc-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311(topic, 1, 1, true, b"ta38-retained-data"),
    )
    .await;
    let (ack1, _) = recv(&mut pub_sock).await;
    assert_eq!(ack1, 0x40);

    // Subscriber 1 connects and receives the retained message.
    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect311("ta38-sc-sub1", true, 60)).await;
    let (head, _) = recv(&mut sub1).await;
    assert_eq!(head, 0x20);
    send(&mut sub1, &subscribe(1, &[(topic, 0)])).await;
    let (shead, _) = recv(&mut sub1).await;
    assert_eq!(shead, 0x90);
    let (phead, pbody) = recv(&mut sub1).await;
    let p1 = parse_publish(phead, &pbody);
    assert_eq!(p1.payload, b"ta38-retained-data");
    assert!(p1.retain, "replayed message must carry retain true");

    // Publisher clears the retained message with a zero-length payload and retain true.
    send(&mut pub_sock, &publish311(topic, 2, 1, true, b"")).await;
    let (ack2, _) = recv(&mut pub_sock).await;
    assert_eq!(ack2, 0x40);

    // Subscriber 2 connects later and subscribes. Receives no retained message.
    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect311("ta38-sc-sub2", true, 60)).await;
    let (head, _) = recv(&mut sub2).await;
    assert_eq!(head, 0x20);
    send(&mut sub2, &subscribe(2, &[(topic, 0)])).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "cleared topic must not deliver retained message to subsequent subscribers"
    );

    kernel.finish().await;
}

/// Proves that when a client subscribes to the `#` wildcard topic filter, the broker
/// delivers matching retained messages on standard topics but does not deliver
/// retained messages on topics starting with `$`.
/// When the broker delivers a dollar-prefixed message under `#`,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_038_wildcard_no_dollar_sign_prefix() {
    let kernel = spawn_kernel("ta-038-nodollar", None).await;

    // Publisher stores a standard retained message and a dollar-prefixed retained message.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-nd-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311("ta38/standard/topic", 1, 1, true, b"standard-data"),
    )
    .await;
    let (ack1, _) = recv(&mut pub_sock).await;
    assert_eq!(ack1, 0x40);
    send(
        &mut pub_sock,
        &publish311("$ta38/dollar/topic", 2, 1, true, b"dollar-data"),
    )
    .await;
    let (ack2, _) = recv(&mut pub_sock).await;
    assert_eq!(ack2, 0x40);
    drop(pub_sock);

    // Subscriber subscribes to `#`.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect311("ta38-nd-sub", true, 60)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x20);
    send(&mut sub_sock, &subscribe(1, &[("#", 0)])).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    // Standard topic delivery arrives.
    let (phead, pbody) = recv(&mut sub_sock).await;
    let p = parse_publish(phead, &pbody);
    assert_eq!(p.topic, "ta38/standard/topic");
    assert_eq!(p.payload, b"standard-data");

    // Dollar-prefixed topic must not arrive under `#`.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "wildcard subscription must not match topic starting with dollar sign"
    );

    kernel.finish().await;
}

/// Proves that when a client subscribes using topic filters with single-level (`+`)
/// and multi-level (`#`) wildcards, the broker delivers all matching stored retained
/// messages across topic levels.
/// When the broker fails to match wildcard filters against retained topics,
/// `assert_eq!(p.payload, b"ta38-wild-0")` is the assertion that fails.
#[tokio::test]
async fn ta_038_wildcard_subscription() {
    let kernel = spawn_kernel("ta-038-wildcard", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-wild-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311("ta38/wild/0", 1, 1, true, b"ta38-wild-0"),
    )
    .await;
    let (a1, _) = recv(&mut pub_sock).await;
    assert_eq!(a1, 0x40);
    send(
        &mut pub_sock,
        &publish311("ta38/wild/1", 2, 1, true, b"ta38-wild-1"),
    )
    .await;
    let (a2, _) = recv(&mut pub_sock).await;
    assert_eq!(a2, 0x40);
    send(
        &mut pub_sock,
        &publish311("ta38/wild/a/b/c", 3, 1, true, b"ta38-wild-abc"),
    )
    .await;
    let (a3, _) = recv(&mut pub_sock).await;
    assert_eq!(a3, 0x40);

    // Single-level wildcard subscription `ta38/wild/+` matches 0 and 1.
    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect311("ta38-wild-sub1", true, 60)).await;
    let (head, _) = recv(&mut sub1).await;
    assert_eq!(head, 0x20);
    send(&mut sub1, &subscribe(1, &[("ta38/wild/+", 0)])).await;
    let (shead, _) = recv(&mut sub1).await;
    assert_eq!(shead, 0x90);

    let (h1, b1) = recv(&mut sub1).await;
    let (h2, b2) = recv(&mut sub1).await;
    let p1 = parse_publish(h1, &b1);
    let p2 = parse_publish(h2, &b2);
    let mut payloads = [p1.payload, p2.payload];
    payloads.sort();
    assert_eq!(payloads[0], b"ta38-wild-0");
    assert_eq!(payloads[1], b"ta38-wild-1");

    // Multi-level wildcard subscription `ta38/wild/+/b/#` matches `ta38/wild/a/b/c`.
    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect311("ta38-wild-sub2", true, 60)).await;
    let (head, _) = recv(&mut sub2).await;
    assert_eq!(head, 0x20);
    send(&mut sub2, &subscribe(2, &[("ta38/wild/+/b/#", 0)])).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);

    let (h3, b3) = recv(&mut sub2).await;
    let p3 = parse_publish(h3, &b3);
    assert_eq!(p3.topic, "ta38/wild/a/b/c");
    assert_eq!(p3.payload, b"ta38-wild-abc");

    kernel.finish().await;
}

/// Proves that when a client subscribes to a topic with an MQTT 5 Subscription Identifier,
/// messages delivered to that subscriber include the configured Subscription Identifier property.
/// When the broker omits the subscription identifier from the delivery,
/// `assert_eq!(got.sub_id, 25)` is the assertion that fails.
#[tokio::test]
async fn ta_038_subscription_identifier() {
    let kernel = spawn_kernel("ta-038-subid", None).await;
    let topic = "ta38/subid/topic";

    // Subscriber subscribes with Subscription Identifier 25.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta38-subid-cli", true, 60, 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub_sock, &subscribe_v5(1, &[(topic, 0x00)], 25)).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    // Publisher publishes to the topic.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta38-subid-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, false, None, b"ta38-subid-payload"),
    )
    .await;

    // Subscriber receives the message with Subscription Identifier 25.
    let (head, body) = recv(&mut sub_sock).await;
    let got = parse_publish5(head, &body);
    assert_eq!(
        got.sub_id, 25,
        "delivered publish must carry subscription identifier"
    );
    assert_eq!(got.payload, b"ta38-subid-payload");

    kernel.finish().await;
}

/// Proves that when a client publishes retained messages and the publisher client identifier
/// is later banned, the broker keeps the stored retained messages and delivers them to new subscribers.
/// When the broker admits a banned publisher on reconnect,
/// `assert_eq!(code, 5, "banned publisher connection is rejected")` is the assertion that fails.
#[tokio::test]
async fn ta_038_deliver_when_banned() {
    let kernel = spawn_kernel("ta-038-ban", None).await;

    // Publisher connects, stores retained messages, and disconnects.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-banned-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311("ta38/banned/1", 1, 1, true, b"retained-1"),
    )
    .await;
    let (ack1, _) = recv(&mut pub_sock).await;
    assert_eq!(ack1, 0x40);
    send(
        &mut pub_sock,
        &publish311("ta38/banned/2", 2, 1, true, b"retained-2"),
    )
    .await;
    let (ack2, _) = recv(&mut pub_sock).await;
    assert_eq!(ack2, 0x40);
    drop(pub_sock);

    // Ban the publisher client ID via the management API.
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = http
        .post(format!("{base}/api/v5/banned"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "as": "clientid",
            "who": "ta38-banned-pub",
            "reason": "conformance-test"
        }))
        .send()
        .await
        .expect("post ban");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    // Banned publisher attempts to reconnect; broker must reject the connection.
    let mut reconn_sock = dial(kernel.mqtt_port).await;
    send(&mut reconn_sock, &connect311("ta38-banned-pub", true, 60)).await;
    let (rhead, rbody) = recv(&mut reconn_sock).await;
    assert_eq!(rhead, 0x20);
    let (present, code) = parse_connack311(&rbody);
    assert!(!present);
    assert_eq!(code, 5, "banned publisher connection is rejected");
    drop(reconn_sock);

    // New subscriber connects and subscribes to `ta38/banned/+`.
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect311("ta38-banned-sub", true, 60)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x20);
    send(&mut sub_sock, &subscribe(1, &[("ta38/banned/+", 0)])).await;
    let (shead, _) = recv(&mut sub_sock).await;
    assert_eq!(shead, 0x90);

    // Both retained messages deliver to the new subscriber.
    let (h1, b1) = recv(&mut sub_sock).await;
    let (h2, b2) = recv(&mut sub_sock).await;
    let p1 = parse_publish(h1, &b1);
    let p2 = parse_publish(h2, &b2);
    let mut payloads = [p1.payload, p2.payload];
    payloads.sort();
    assert_eq!(
        payloads[0], b"retained-1",
        "retained message delivered after publisher was banned"
    );
    assert_eq!(
        payloads[1], b"retained-2",
        "second retained message delivered after publisher was banned"
    );

    kernel.finish().await;
}

/// Proves that when a client publishes a retained message larger than the configured maximum
/// payload size (`max_payload_size`), the broker delivers the message to existing subscribers
/// but does not save it in the retained store.
/// When the broker stores an oversized payload in the retained store,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_038_max_payload_size() {
    let kernel = spawn_kernel("ta-038-maxsize", None).await;

    // Set max_payload_size to 10 bytes via management API.
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = http
        .put(format!("{base}/api/v5/mqtt/retainer"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "max_payload_size": "10B"
        }))
        .send()
        .await
        .expect("put retainer config");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let topic = "ta38/maxsize/topic";
    let oversized_payload = b"01234567890123456789"; // 20 bytes, exceeds 10 bytes cap

    // Subscriber 1 is active before the publish.
    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect311("ta38-ms-sub1", true, 60)).await;
    let (head, _) = recv(&mut sub1).await;
    assert_eq!(head, 0x20);
    send(&mut sub1, &subscribe(1, &[(topic, 0)])).await;
    let (shead, _) = recv(&mut sub1).await;
    assert_eq!(shead, 0x90);

    // Publisher publishes oversized retained message.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-ms-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, true, oversized_payload),
    )
    .await;

    // Active subscriber receives live delivery.
    let (phead, pbody) = recv(&mut sub1).await;
    let p = parse_publish(phead, &pbody);
    assert_eq!(p.payload, oversized_payload);

    // Subscriber 2 connects later. Receives no retained message because it was not stored.
    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect311("ta38-ms-sub2", true, 60)).await;
    let (head, _) = recv(&mut sub2).await;
    assert_eq!(head, 0x20);
    send(&mut sub2, &subscribe(2, &[(topic, 0)])).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "oversized retained message must not be stored"
    );

    kernel.finish().await;
}

/// Proves that when a persistent session resumes and resubscribes to an existing topic that
/// holds a retained message, the broker delivers the retained message to the client without
/// sending duplicates.
/// When the broker duplicates delivery of retained messages on resubscribe,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_038_resume_and_resubscribe() {
    let kernel = spawn_kernel("ta-038-resume", None).await;
    let topic = "ta38/resume/topic";

    // Publisher stores a retained message.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-res-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);
    send(
        &mut pub_sock,
        &publish311(topic, 1, 1, true, b"ta38-resume-payload"),
    )
    .await;
    let (ack, _) = recv(&mut pub_sock).await;
    assert_eq!(ack, 0x40);

    // Subscriber connects with a persistent session (clean_session=false).
    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect311("ta38-resume-client", false, 60)).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x20);
    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);

    // Receives the retained message.
    let (h1, b1) = recv(&mut sub).await;
    let p1 = parse_publish(h1, &b1);
    assert_eq!(p1.payload, b"ta38-resume-payload");

    // Disconnect.
    drop(sub);

    // Resume the persistent session with a new socket (clean_session=false).
    let mut sub_resumed = dial(kernel.mqtt_port).await;
    send(
        &mut sub_resumed,
        &connect311("ta38-resume-client", false, 60),
    )
    .await;
    let (head, body) = recv(&mut sub_resumed).await;
    assert_eq!(head, 0x20);
    assert_eq!(body[0] & 0x01, 0x01, "session present must be true");

    // Resubscribe to the same topic.
    send(&mut sub_resumed, &subscribe(2, &[(topic, 0)])).await;
    let (shead2, _) = recv(&mut sub_resumed).await;
    assert_eq!(shead2, 0x90);

    // Receives exactly one retained message.
    let (h2, b2) = recv(&mut sub_resumed).await;
    let p2 = parse_publish(h2, &b2);
    assert_eq!(p2.payload, b"ta38-resume-payload");

    // No duplicate message must arrive.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_resumed)).await;
    assert!(
        quiet.is_err(),
        "retained message must not be duplicated on resubscribe"
    );

    kernel.finish().await;
}

/// Proves that when the retained message store reaches the maximum message limit
/// (`max_retained_messages`), the broker drops new retained messages on new topics
/// while still updating existing retained topics.
/// When the broker stores new topics exceeding the limit,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_038_table_full() {
    let kernel = spawn_kernel("ta-038-tblfull", None).await;

    // Set max_retained_messages to 1 via management API.
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let res = http
        .put(format!("{base}/api/v5/mqtt/retainer"))
        .bearer_auth(API_KEY)
        .json(&serde_json::json!({
            "backend": {
                "max_retained_messages": 1
            }
        }))
        .send()
        .await
        .expect("put retainer config");
    assert_eq!(res.status(), reqwest::StatusCode::OK);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta38-tf-pub", true, 60)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x20);

    // First retained message on topic 1 is stored.
    send(
        &mut pub_sock,
        &publish311("ta38/tbl/1", 1, 1, true, b"tbl-1-init"),
    )
    .await;
    let (ack1, _) = recv(&mut pub_sock).await;
    assert_eq!(ack1, 0x40);

    // Second retained message on topic 2 is dropped from store because limit is 1.
    send(
        &mut pub_sock,
        &publish311("ta38/tbl/2", 2, 1, true, b"tbl-2-data"),
    )
    .await;
    let (ack2, _) = recv(&mut pub_sock).await;
    assert_eq!(ack2, 0x40);

    // Subscriber 1 subscribes to topic 1: receives tbl-1-init.
    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect311("ta38-tf-sub1", true, 60)).await;
    let (head, _) = recv(&mut sub1).await;
    assert_eq!(head, 0x20);
    send(&mut sub1, &subscribe(1, &[("ta38/tbl/1", 0)])).await;
    let (shead, _) = recv(&mut sub1).await;
    assert_eq!(shead, 0x90);
    let (h1, b1) = recv(&mut sub1).await;
    let p1 = parse_publish(h1, &b1);
    assert_eq!(p1.payload, b"tbl-1-init");

    // Subscriber 2 subscribes to topic 2: receives no message.
    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect311("ta38-tf-sub2", true, 60)).await;
    let (head, _) = recv(&mut sub2).await;
    assert_eq!(head, 0x20);
    send(&mut sub2, &subscribe(2, &[("ta38/tbl/2", 0)])).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await;
    assert!(
        quiet.is_err(),
        "second retained message on new topic must be dropped when table is full"
    );

    // Updating existing topic 1 succeeds even when table is at capacity.
    send(
        &mut pub_sock,
        &publish311("ta38/tbl/1", 3, 1, true, b"tbl-1-updated"),
    )
    .await;
    let (ack3, _) = recv(&mut pub_sock).await;
    assert_eq!(ack3, 0x40);

    // Subscriber 3 connects and subscribes to topic 1: receives updated message.
    let mut sub3 = dial(kernel.mqtt_port).await;
    send(&mut sub3, &connect311("ta38-tf-sub3", true, 60)).await;
    let (head, _) = recv(&mut sub3).await;
    assert_eq!(head, 0x20);
    send(&mut sub3, &subscribe(3, &[("ta38/tbl/1", 0)])).await;
    let (shead3, _) = recv(&mut sub3).await;
    assert_eq!(shead3, 0x90);
    let (h3, b3) = recv(&mut sub3).await;
    let p3 = parse_publish(h3, &b3);
    assert_eq!(p3.payload, b"tbl-1-updated");

    kernel.finish().await;
}
