//! Conformance tests for basic MQTT behaviours (part 82).
//!
//! Proves that the broker enforces retain handling on wildcard subscriptions,
//! matches exact, single-level, and multi-level wildcard topic filters,
//! routes shared and overlapping subscriptions, and orders pipelined
//! subscribes and publishes on one TCP stream.

use super::support::*;

/// Proves that an MQTT 5 wildcard subscription with retain handling 0
/// receives matching retained messages on subscribe.
/// When the broker fails to deliver retained messages for a wildcard filter,
/// `assert_eq!(msg.payload, b"ta82-rh0")` fails.
#[tokio::test]
async fn ta_082_wildcard_retain_handling_send() {
    let kernel = spawn_kernel("ta-082-rh0", None).await;
    let topic = "ta82/ret/send";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-rh0-pub", true, 60).await);
    send(&mut pub_sock, &publish311(topic, 1, 1, true, b"ta82-rh0")).await;
    let (ack_head, _) = recv(&mut pub_sock).await;
    assert_eq!(ack_head, 0x40);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta82-rh0-sub", true, 60, 0)).await;
    let (connack_head, _) = recv(&mut sub_sock).await;
    assert_eq!(connack_head & 0xF0, 0x20);

    // Retain Handling = 0 (send retained messages at subscribe time).
    send(&mut sub_sock, &subscribe_v5(1, &[("#", 0x00)], 0)).await;
    let (suback_head, suback_body) = recv(&mut sub_sock).await;
    assert_eq!(suback_head, 0x90);
    assert_eq!(&suback_body[3..], &[0x00]);

    let (phead, pbody) = recv(&mut sub_sock).await;
    assert_eq!(phead & 0xF0, 0x30);
    assert_ne!(phead & 0x01, 0, "retained flag is set on subscribe replay");
    let msg = parse_publish5(phead, &pbody);
    assert_eq!(msg.topic, topic);
    assert_eq!(msg.payload, b"ta82-rh0");

    kernel.finish().await;
}

/// Proves that an MQTT 5 wildcard subscription with retain handling 1
/// receives retained messages when new and suppresses them when existing.
/// When the broker fails to check existing wildcard subscriptions,
/// `assert!(quiet.is_err())` fails.
#[tokio::test]
async fn ta_082_wildcard_retain_handling_send_if_not_existing() {
    let kernel = spawn_kernel("ta-082-rh1", None).await;
    let topic = "ta82/ret/ifnew";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-rh1-pub", true, 60).await);
    send(&mut pub_sock, &publish311(topic, 1, 1, true, b"ta82-rh1")).await;
    let (ack_head, _) = recv(&mut pub_sock).await;
    assert_eq!(ack_head, 0x40);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta82-rh1-sub", true, 60, 0)).await;
    let (connack_head, _) = recv(&mut sub_sock).await;
    assert_eq!(connack_head & 0xF0, 0x20);

    // First subscribe with Retain Handling = 1 delivers the retained message.
    send(&mut sub_sock, &subscribe_v5(1, &[("#", 0x10)], 0)).await;
    let (suback_head, _) = recv(&mut sub_sock).await;
    assert_eq!(suback_head, 0x90);
    let (phead, pbody) = recv(&mut sub_sock).await;
    assert_eq!(phead & 0xF0, 0x30);
    assert_ne!(phead & 0x01, 0, "retained flag is set on first subscribe");
    let msg = parse_publish5(phead, &pbody);
    assert_eq!(msg.topic, topic);
    assert_eq!(msg.payload, b"ta82-rh1");

    // Second subscribe to the same wildcard filter with Retain Handling = 1 sends nothing.
    send(&mut sub_sock, &subscribe_v5(2, &[("#", 0x10)], 0)).await;
    let (suback2_head, _) = recv(&mut sub_sock).await;
    assert_eq!(suback2_head, 0x90);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(
        quiet.is_err(),
        "existing wildcard subscription suppresses retained replay for rh=1"
    );

    kernel.finish().await;
}

/// Proves that two subscribers on the same first-level exact topic both
/// receive a publish to that topic.
/// When the router drops a subscriber on an exact first-level node,
/// `assert_eq!(msg2.payload, b"ta82-exact")` fails.
#[tokio::test]
async fn ta_082_first_level_exact_multiple_subscribers() {
    let kernel = spawn_kernel("ta-082-first-exact", None).await;
    let topic = "ta82topic";

    let mut sub1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub1, "ta82-fe-1", true, 60).await);
    send(&mut sub1, &subscribe(1, &[(topic, 0)])).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub2, "ta82-fe-2", true, 60).await);
    send(&mut sub2, &subscribe(1, &[(topic, 0)])).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-fe-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, false, b"ta82-exact"),
    )
    .await;

    let (h1, b1) = recv(&mut sub1).await;
    let msg1 = parse_publish(h1, &b1);
    assert_eq!(msg1.topic, topic);
    assert_eq!(msg1.payload, b"ta82-exact");

    let (h2, b2) = recv(&mut sub2).await;
    let msg2 = parse_publish(h2, &b2);
    assert_eq!(msg2.topic, topic);
    assert_eq!(msg2.payload, b"ta82-exact");

    kernel.finish().await;
}

/// Proves that multiple subscribers across distinct first-level topics
/// receive publishes only for their subscribed topic.
/// When the router cross-delivers between first-level segments,
/// `assert!(quiet.is_err())` fails.
#[tokio::test]
async fn ta_082_multiple_first_level_exact_subscriptions() {
    let kernel = spawn_kernel("ta-082-multi-first", None).await;

    let mut sub_a = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_a, "ta82-mf-a", true, 60).await);
    send(&mut sub_a, &subscribe(1, &[("ta82a", 0)])).await;
    assert_eq!(recv(&mut sub_a).await.0, 0x90);

    let mut sub_b1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_b1, "ta82-mf-b1", true, 60).await);
    send(&mut sub_b1, &subscribe(1, &[("ta82b", 0)])).await;
    assert_eq!(recv(&mut sub_b1).await.0, 0x90);

    let mut sub_b2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_b2, "ta82-mf-b2", true, 60).await);
    send(&mut sub_b2, &subscribe(1, &[("ta82b", 0)])).await;
    assert_eq!(recv(&mut sub_b2).await.0, 0x90);

    let mut sub_c = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_c, "ta82-mf-c", true, 60).await);
    send(&mut sub_c, &subscribe(1, &[("ta82c", 0)])).await;
    assert_eq!(recv(&mut sub_c).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-mf-pub", true, 60).await);
    send(&mut pub_sock, &publish311("ta82b", 0, 0, false, b"msg-b")).await;

    let (hb1, bb1) = recv(&mut sub_b1).await;
    assert_eq!(parse_publish(hb1, &bb1).payload, b"msg-b");
    let (hb2, bb2) = recv(&mut sub_b2).await;
    assert_eq!(parse_publish(hb2, &bb2).payload, b"msg-b");

    let quiet_a = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_a)).await;
    assert!(quiet_a.is_err(), "ta82a must not receive ta82b publish");
    let quiet_c = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_c)).await;
    assert!(quiet_c.is_err(), "ta82c must not receive ta82b publish");

    kernel.finish().await;
}

/// Proves that single-level wildcard filters at level 1, level 2, and nested
/// positions match only topics at the corresponding hierarchy depth.
/// When the router misroutes single-level wildcard segments,
/// `assert_eq!(m3.payload, b"three-level")` fails.
#[tokio::test]
async fn ta_082_single_level_wildcard_tree_levels() {
    let kernel = spawn_kernel("ta-082-slw", None).await;

    let mut sub1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub1, "ta82-slw-1", true, 60).await);
    send(&mut sub1, &subscribe(1, &[("+", 0)])).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub2, "ta82-slw-2", true, 60).await);
    send(&mut sub2, &subscribe(1, &[("+/+", 0)])).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut sub3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub3, "ta82-slw-3", true, 60).await);
    send(&mut sub3, &subscribe(1, &[("ta82test/+/test", 0)])).await;
    assert_eq!(recv(&mut sub3).await.0, 0x90);

    let mut sub4 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub4, "ta82-slw-4", true, 60).await);
    send(&mut sub4, &subscribe(1, &[("ta82test/+/#", 0)])).await;
    assert_eq!(recv(&mut sub4).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-slw-pub", true, 60).await);

    send(
        &mut pub_sock,
        &publish311("ta82one", 0, 0, false, b"one-level"),
    )
    .await;
    let (h1, b1) = recv(&mut sub1).await;
    assert_eq!(parse_publish(h1, &b1).payload, b"one-level");

    send(
        &mut pub_sock,
        &publish311("ta82a/b", 0, 0, false, b"two-level"),
    )
    .await;
    let (h2, b2) = recv(&mut sub2).await;
    assert_eq!(parse_publish(h2, &b2).payload, b"two-level");

    send(
        &mut pub_sock,
        &publish311("ta82test/mid/test", 0, 0, false, b"three-level"),
    )
    .await;
    let (h3, b3) = recv(&mut sub3).await;
    let m3 = parse_publish(h3, &b3);
    assert_eq!(m3.payload, b"three-level");
    let (h4, b4) = recv(&mut sub4).await;
    assert_eq!(parse_publish(h4, &b4).payload, b"three-level");

    let quiet1 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub1)).await;
    assert!(quiet1.is_err(), "+ must not match multi-level topics");

    kernel.finish().await;
}

/// Proves that a root multi-level wildcard subscription matches both
/// first-level and nested topics.
/// When root wildcard matching fails, `assert_eq!(m1.payload, b"root-1")` fails.
#[tokio::test]
async fn ta_082_root_wildcard_first_level() {
    let kernel = spawn_kernel("ta-082-root-wc", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta82-rwc-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[("#", 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-rwc-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta82root", 0, 0, false, b"root-1"),
    )
    .await;
    send(
        &mut pub_sock,
        &publish311("ta82root/sub", 0, 0, false, b"root-2"),
    )
    .await;

    let (h1, b1) = recv(&mut sub).await;
    let m1 = parse_publish(h1, &b1);
    assert_eq!(m1.payload, b"root-1");
    let (h2, b2) = recv(&mut sub).await;
    let m2 = parse_publish(h2, &b2);
    assert_eq!(m2.payload, b"root-2");

    kernel.finish().await;
}

/// Proves that a second-level multi-level wildcard subscription matches
/// the parent topic and deeper levels while ignoring unrelated topics.
/// When second-level `#` matching fails, `assert_eq!(m1.payload, b"sec-0")` fails.
#[tokio::test]
async fn ta_082_second_level_wildcard() {
    let kernel = spawn_kernel("ta-082-sec-wc", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta82-swc-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[("ta82top/#", 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-swc-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta82other/a", 0, 0, false, b"miss"),
    )
    .await;
    send(&mut pub_sock, &publish311("ta82top", 0, 0, false, b"sec-0")).await;
    send(
        &mut pub_sock,
        &publish311("ta82top/a/b", 0, 0, false, b"sec-2"),
    )
    .await;

    let (h1, b1) = recv(&mut sub).await;
    let m1 = parse_publish(h1, &b1);
    assert_eq!(m1.topic, "ta82top");
    assert_eq!(m1.payload, b"sec-0");

    let (h2, b2) = recv(&mut sub).await;
    let m2 = parse_publish(h2, &b2);
    assert_eq!(m2.topic, "ta82top/a/b");
    assert_eq!(m2.payload, b"sec-2");

    kernel.finish().await;
}

/// Proves that two-segment exact and wildcard subscriptions all match
/// a matching two-segment topic publish.
/// When the router misses any two-segment match, `assert_eq!(m3.payload, b"two-seg")` fails.
#[tokio::test]
async fn ta_082_two_segment_overlapping_wildcards() {
    let kernel = spawn_kernel("ta-082-two-seg", None).await;

    let mut sub1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub1, "ta82-2s-1", true, 60).await);
    send(&mut sub1, &subscribe(1, &[("t1/s1", 1)])).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub2, "ta82-2s-2", true, 60).await);
    send(&mut sub2, &subscribe(1, &[("t1/+", 1)])).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut sub3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub3, "ta82-2s-3", true, 60).await);
    send(&mut sub3, &subscribe(1, &[("+/s1", 1)])).await;
    assert_eq!(recv(&mut sub3).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-2s-pub", true, 60).await);
    send(&mut pub_sock, &publish311("t1/s1", 1, 1, false, b"two-seg")).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h1, b1) = recv(&mut sub1).await;
    let m1 = parse_publish(h1, &b1);
    assert_eq!(m1.payload, b"two-seg");
    let (h2, b2) = recv(&mut sub2).await;
    let m2 = parse_publish(h2, &b2);
    assert_eq!(m2.payload, b"two-seg");
    let (h3, b3) = recv(&mut sub3).await;
    let m3 = parse_publish(h3, &b3);
    assert_eq!(m3.payload, b"two-seg");

    kernel.finish().await;
}

/// Proves that shared groups and individual subscriptions route a matching
/// publish to the individual subscriber, each distinct share group, and
/// at most one member within a share group.
/// When the router duplicates delivery within a share group or skips a group,
/// `assert_eq!(g1_total, 1)` fails.
#[tokio::test]
async fn ta_082_shared_subscriber_groups_and_individual() {
    let kernel = spawn_kernel("ta-082-sh-grp", None).await;
    let topic = "ta82/sh/topic";

    let mut sub1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub1, "ta82-sg-1", true, 60).await);
    send(&mut sub1, &subscribe(1, &[("$share/g1/ta82/sh/topic", 1)])).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub2, "ta82-sg-2", true, 60).await);
    send(&mut sub2, &subscribe(1, &[(topic, 1)])).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut sub3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub3, "ta82-sg-3", true, 60).await);
    send(&mut sub3, &subscribe(1, &[("$share/g2/ta82/sh/topic", 1)])).await;
    assert_eq!(recv(&mut sub3).await.0, 0x90);

    let mut sub4 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub4, "ta82-sg-4", true, 60).await);
    send(&mut sub4, &subscribe(1, &[("$share/g1/#", 1)])).await;
    assert_eq!(recv(&mut sub4).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-sg-pub", true, 60).await);
    send(&mut pub_sock, &publish311(topic, 1, 1, false, b"sh-msg")).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h2, b2) = recv(&mut sub2).await;
    assert_eq!(parse_publish(h2, &b2).payload, b"sh-msg");
    let (h3, b3) = recv(&mut sub3).await;
    assert_eq!(parse_publish(h3, &b3).payload, b"sh-msg");

    // Exactly one of sub1 or sub4 (both in share group g1) receives the publish.
    let r1 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub1)).await;
    let r4 = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub4)).await;
    let g1_total = usize::from(matches!(r1, Ok(Ok(_)))) + usize::from(matches!(r4, Ok(Ok(_))));
    assert_eq!(
        g1_total, 1,
        "exactly one member of share group g1 receives the publish"
    );

    kernel.finish().await;
}

/// Proves that a client holding both a shared subscription and an overlapping
/// individual subscription receives matching publishes alongside other subscribers.
/// When overlapping shared and individual subscriptions drop delivery,
/// `assert_eq!(parse_publish(h1, &b1).payload, b"ov-msg")` fails.
#[tokio::test]
async fn ta_082_shared_subscriber_overlapping_individual() {
    let kernel = spawn_kernel("ta-082-sh-ov", None).await;
    let topic = "ta82/ov/topic";

    let mut sub1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub1, "ta82-ov-1", true, 60).await);
    send(&mut sub1, &subscribe(1, &[("$share/g1/#", 1), ("#", 1)])).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub2, "ta82-ov-2", true, 60).await);
    send(&mut sub2, &subscribe(1, &[("#", 1)])).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-ov-pub", true, 60).await);
    send(&mut pub_sock, &publish311(topic, 1, 1, false, b"ov-msg")).await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h1, b1) = recv(&mut sub1).await;
    assert_eq!(parse_publish(h1, &b1).payload, b"ov-msg");
    let (h2, b2) = recv(&mut sub2).await;
    assert_eq!(parse_publish(h2, &b2).payload, b"ov-msg");

    kernel.finish().await;
}

/// Proves that one client subscribing to multiple shared filters in the same
/// group receives one delivery when only one filter matches a publish.
/// When the router duplicates delivery for the same client across shared filters,
/// `assert!(quiet.is_err())` fails.
#[tokio::test]
async fn ta_082_shared_subscriber_same_client_multiple_filters() {
    let kernel = spawn_kernel("ta-082-sh-same", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta82-same-cli", true, 60).await);
    send(
        &mut sub,
        &subscribe(
            1,
            &[
                ("$share/g1/ta82same/a", 1),
                ("$share/g1/ta82same/+", 1),
                ("$share/g1/#", 1),
            ],
        ),
    )
    .await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta82-same-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta82same", 1, 1, false, b"same-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h1, b1) = recv(&mut sub).await;
    let m1 = parse_publish(h1, &b1);
    assert_eq!(m1.topic, "ta82same");
    assert_eq!(m1.payload, b"same-msg");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "only one copy is delivered to the client");

    kernel.finish().await;
}

/// Proves that a PUBLISH pipelined right after a SUBSCRIBE on one TCP stream
/// is processed only after SUBACK completes, so the new subscription receives it.
/// When the broker processes the pipelined PUBLISH before the SUBSCRIBE finishes,
/// `assert_eq!(h2 & 0xF0, 0x30)` fails.
#[tokio::test]
async fn ta_082_pipelined_subscribe_then_publish_same_stream() {
    let kernel = spawn_kernel("ta-082-pipe-1", None).await;
    let topic = "ta82/pipe/one";

    let mut cli = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut cli, "ta82-pipe1-cli", true, 60).await);

    let mut batch = subscribe(1, &[(topic, 0)]);
    batch.extend_from_slice(&publish311(topic, 0, 0, false, b"after-sub"));
    send(&mut cli, &batch).await;

    let (h1, _) = recv(&mut cli).await;
    assert_eq!(h1, 0x90, "SUBACK arrives before pipelined PUBLISH delivery");

    let (h2, b2) = recv(&mut cli).await;
    assert_eq!(
        h2 & 0xF0,
        0x30,
        "pipelined PUBLISH matches new subscription"
    );
    let msg = parse_publish(h2, &b2);
    assert_eq!(msg.topic, topic);
    assert_eq!(msg.payload, b"after-sub");

    kernel.finish().await;
}

/// Proves that multiple pipelined SUBSCRIBEs and PUBLISHes on one TCP stream
/// execute in stream order, so each SUBACK precedes deliveries for that filter.
/// When the broker reorders pipelined PUBLISHes ahead of SUBSCRIBE,
/// `assert_eq!(payloads, vec![b"m1".to_vec(), b"m2".to_vec()])` fails.
#[tokio::test]
async fn ta_082_pipelined_multiple_subscribes_and_publishes() {
    let kernel = spawn_kernel("ta-082-pipe-2", None).await;

    let mut cli = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut cli, "ta82-pipe2-cli", true, 60).await);

    let mut batch = subscribe(1, &[("ta82/pipe/a", 0)]);
    batch.extend_from_slice(&publish311("ta82/pipe/a", 0, 0, false, b"m1"));
    batch.extend_from_slice(&publish311("ta82/pipe/b", 0, 0, false, b"before-b"));
    batch.extend_from_slice(&subscribe(2, &[("ta82/pipe/b", 0)]));
    batch.extend_from_slice(&publish311("ta82/pipe/b", 0, 0, false, b"m2"));
    send(&mut cli, &batch).await;

    let mut suback_ids = Vec::new();
    let mut payloads = Vec::new();
    let mut suback1_idx = None;
    let mut suback2_idx = None;
    let mut m1_idx = None;
    let mut m2_idx = None;

    for idx in 0..4 {
        let (head, body) = recv(&mut cli).await;
        if head == 0x90 {
            let pid = u16::from_be_bytes([body[0], body[1]]);
            suback_ids.push(pid);
            if pid == 1 {
                suback1_idx = Some(idx);
            } else if pid == 2 {
                suback2_idx = Some(idx);
            }
        } else {
            assert_eq!(head & 0xF0, 0x30);
            let msg = parse_publish(head, &body);
            if msg.payload == b"m1" {
                m1_idx = Some(idx);
            } else if msg.payload == b"m2" {
                m2_idx = Some(idx);
            }
            payloads.push(msg.payload);
        }
    }

    assert_eq!(suback_ids, vec![1, 2]);
    assert_eq!(payloads, vec![b"m1".to_vec(), b"m2".to_vec()]);
    assert!(
        suback1_idx.unwrap() < m1_idx.unwrap(),
        "SUBACK 1 precedes m1"
    );
    assert!(
        suback2_idx.unwrap() < m2_idx.unwrap(),
        "SUBACK 2 precedes m2"
    );

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut cli)).await;
    assert!(
        quiet.is_err(),
        "publish before subscribe(b) must not be delivered"
    );

    kernel.finish().await;
}
