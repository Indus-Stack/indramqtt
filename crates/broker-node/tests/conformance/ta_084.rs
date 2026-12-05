use super::support::*;

fn suback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("suback props varint");
    &body[2 + used + prop_len..]
}

/// Shared and non-shared subscriptions across distinct groups and wildcard filters
/// deliver to their matching targets and skip non-matching filters.
/// When a matching group or non-shared subscriber misses delivery,
/// `assert_eq!(got.payload, b"group-topic-msg", "non-shared subscriber receives publish")` fails.
#[tokio::test]
async fn ta_084_shared_and_non_shared_multiple_groups() {
    let kernel = spawn_kernel("ta84-shared-multi", None).await;

    let mut sub1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub1, "ta84-sh-sub1", true, 60).await);
    send(
        &mut sub1,
        &subscribe(1, &[("$share/group/ta84/sh/topic", 1)]),
    )
    .await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub2, "ta84-sh-sub2", true, 60).await);
    send(&mut sub2, &subscribe(1, &[("ta84/sh/topic", 1)])).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut sub3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub3, "ta84-sh-sub3", true, 60).await);
    send(
        &mut sub3,
        &subscribe(1, &[("$share/group2/ta84/sh/topic", 1)]),
    )
    .await;
    assert_eq!(recv(&mut sub3).await.0, 0x90);

    let mut sub4 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub4, "ta84-sh-sub4", true, 60).await);
    send(
        &mut sub4,
        &subscribe(1, &[("$share/group/ta84/sh/other/#", 1)]),
    )
    .await;
    assert_eq!(recv(&mut sub4).await.0, 0x90);

    let mut sub5 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub5, "ta84-sh-sub5", true, 60).await);
    send(
        &mut sub5,
        &subscribe(1, &[("$share/group/ta84/sh/topic/+/b", 1)]),
    )
    .await;
    assert_eq!(recv(&mut sub5).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-sh-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta84/sh/topic", 1, 1, false, b"group-topic-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h1, b1) = recv(&mut sub1).await;
    let g1 = parse_publish(h1, &b1);
    assert_eq!(
        g1.payload, b"group-topic-msg",
        "group member sub1 receives publish"
    );
    send(&mut sub1, &ack(0x40, g1.packet_id)).await;

    let (h2, b2) = recv(&mut sub2).await;
    let g2 = parse_publish(h2, &b2);
    assert_eq!(
        g2.payload, b"group-topic-msg",
        "non-shared subscriber receives publish"
    );
    send(&mut sub2, &ack(0x40, g2.packet_id)).await;

    let (h3, b3) = recv(&mut sub3).await;
    let g3 = parse_publish(h3, &b3);
    assert_eq!(
        g3.payload, b"group-topic-msg",
        "second shared group receives publish"
    );
    send(&mut sub3, &ack(0x40, g3.packet_id)).await;

    assert!(
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub4))
            .await
            .is_err(),
        "non-matching shared filter must not receive publish"
    );
    assert!(
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub5))
            .await
            .is_err(),
        "deeper shared filter must not receive publish"
    );

    kernel.finish().await;
}

/// Overlapping shared subscriptions in distinct groups each receive one delivery
/// for matching topics, while non-matching groups remain silent.
/// When any matching shared group misses delivery,
/// `assert_eq!(got.payload, b"overlap-topic-msg", "each distinct group receives publish")` fails.
#[tokio::test]
async fn ta_084_shared_overlapping_distinct_groups() {
    let kernel = spawn_kernel("ta84-shared-ov", None).await;

    let mut sub1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub1, "ta84-ov-sub1", true, 60).await);
    send(&mut sub1, &subscribe(1, &[("$share/group1/#", 1)])).await;
    assert_eq!(recv(&mut sub1).await.0, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub2, "ta84-ov-sub2", true, 60).await);
    send(&mut sub2, &subscribe(1, &[("$share/group2/#", 1)])).await;
    assert_eq!(recv(&mut sub2).await.0, 0x90);

    let mut sub3 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub3, "ta84-ov-sub3", true, 60).await);
    send(
        &mut sub3,
        &subscribe(1, &[("$share/group3/ta84/ov/topic", 1)]),
    )
    .await;
    assert_eq!(recv(&mut sub3).await.0, 0x90);

    let mut sub4 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub4, "ta84-ov-sub4", true, 60).await);
    send(
        &mut sub4,
        &subscribe(1, &[("$share/group4/ta84/ov/topic", 1)]),
    )
    .await;
    assert_eq!(recv(&mut sub4).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-ov-pub", true, 60).await);

    // Publish to a topic matching only group1 and group2.
    send(
        &mut pub_sock,
        &publish311("ta84/ov/other", 1, 1, false, b"overlap-other-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    for sub in [&mut sub1, &mut sub2] {
        let (h, b) = recv(sub).await;
        let got = parse_publish(h, &b);
        assert_eq!(got.payload, b"overlap-other-msg");
        send(sub, &ack(0x40, got.packet_id)).await;
    }
    for sub in [&mut sub3, &mut sub4] {
        assert!(
            tokio::time::timeout(QUIET, read_mqtt_packet(sub))
                .await
                .is_err(),
            "exact shared group must not receive unrelated topic"
        );
    }

    // Publish to a topic matching all four distinct shared groups.
    send(
        &mut pub_sock,
        &publish311("ta84/ov/topic", 2, 1, false, b"overlap-topic-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    for sub in [&mut sub1, &mut sub2, &mut sub3, &mut sub4] {
        let (h, b) = recv(sub).await;
        let got = parse_publish(h, &b);
        assert_eq!(
            got.payload, b"overlap-topic-msg",
            "each distinct group receives publish"
        );
        send(sub, &ack(0x40, got.packet_id)).await;
    }

    kernel.finish().await;
}

/// A single client subscribed to multiple overlapping filters in the same shared group
/// receives only one delivery per matching publish.
/// When duplicate copies are delivered for the same shared group,
/// `assert!(quiet.is_err(), "same shared group delivers only once")` fails.
#[tokio::test]
async fn ta_084_shared_same_client_overlapping_filters() {
    let kernel = spawn_kernel("ta84-shared-same", None).await;

    let mut client = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut client, "ta84-same-cli", true, 60).await);
    send(
        &mut client,
        &subscribe(
            1,
            &[
                ("$share/group/ta84/same/a", 1),
                ("$share/group/ta84/same/+", 1),
                ("$share/group/#", 1),
            ],
        ),
    )
    .await;
    let (h, b) = recv(&mut client).await;
    assert_eq!(h, 0x90);
    assert_eq!(&b[2..], &[0x01, 0x01, 0x01]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-same-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta84/same/a", 1, 1, false, b"single-group-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let (h, b) = recv(&mut client).await;
    let got = parse_publish(h, &b);
    assert_eq!(got.payload, b"single-group-msg");
    send(&mut client, &ack(0x40, got.packet_id)).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut client)).await;
    assert!(quiet.is_err(), "same shared group delivers only once");

    kernel.finish().await;
}

/// Publishing to a topic that does not match an active subscription delivers nothing
/// to that subscriber.
/// When a non-matching publish is erroneously delivered,
/// `assert!(quiet.is_err(), "non-matching subscriber stays quiet")` fails.
#[tokio::test]
async fn ta_084_no_delivery_for_non_matching_topic() {
    let kernel = spawn_kernel("ta84-nomatch", None).await;

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta84-nm-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[("ta84/topic", 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-nm-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta84/anothertopic", 1, 1, false, b"miss-msg"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub)).await;
    assert!(quiet.is_err(), "non-matching subscriber stays quiet");

    kernel.finish().await;
}

/// A subscriber on a deep multi-level exact topic filter receives matching publishes.
/// When deep exact topic matching fails,
/// `assert_eq!(got.payload, b"long-exact-msg")` fails.
#[tokio::test]
async fn ta_084_single_subscriber_long_topic_filter() {
    let kernel = spawn_kernel("ta84-long-exact", None).await;
    let topic = "topic/1/2/3/4/5/6/7/8/9/0";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta84-le-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(topic, 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-le-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, false, b"long-exact-msg"),
    )
    .await;

    let (h, b) = recv(&mut sub).await;
    let got = parse_publish(h, &b);
    assert_eq!(got.topic, topic);
    assert_eq!(got.payload, b"long-exact-msg");

    kernel.finish().await;
}

/// A subscriber on a deep topic filter ending with `#` receives matching publishes.
/// When deep `#` wildcard matching fails,
/// `assert_eq!(got.payload, b"long-hash-msg")` fails.
#[tokio::test]
async fn ta_084_single_subscriber_long_filter_hash_wildcard() {
    let kernel = spawn_kernel("ta84-long-hash", None).await;
    let filter = "topic/1/2/3/4/5/6/7/8/9/0/#";
    let topic = "topic/1/2/3/4/5/6/7/8/9/0/tail";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta84-lh-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(filter, 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-lh-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, false, b"long-hash-msg"),
    )
    .await;

    let (h, b) = recv(&mut sub).await;
    let got = parse_publish(h, &b);
    assert_eq!(got.topic, topic);
    assert_eq!(got.payload, b"long-hash-msg");

    kernel.finish().await;
}

/// A subscriber on a deep topic filter combining `+` and `#` receives matching publishes.
/// When deep `+` and `#` wildcard matching fails,
/// `assert_eq!(got.payload, b"long-plus-hash-msg")` fails.
#[tokio::test]
async fn ta_084_single_subscriber_long_filter_plus_and_hash() {
    let kernel = spawn_kernel("ta84-long-ph", None).await;
    let filter = "topic/1/2/3/4/+/6/7/8/9/0/#";
    let topic = "topic/1/2/3/4/mid/6/7/8/9/0/end";

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta84-lph-sub", true, 60).await);
    send(&mut sub, &subscribe(1, &[(filter, 0)])).await;
    assert_eq!(recv(&mut sub).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-lph-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311(topic, 0, 0, false, b"long-plus-hash-msg"),
    )
    .await;

    let (h, b) = recv(&mut sub).await;
    let got = parse_publish(h, &b);
    assert_eq!(got.topic, topic);
    assert_eq!(got.payload, b"long-plus-hash-msg");

    kernel.finish().await;
}

/// An MQTT 5 subscriber with no-local, retain-as-published, and retain-handling flags set
/// receives another client's retained publish with the retain bit preserved.
/// When subscription flags prevent delivery or strip the retain bit,
/// `assert_ne!(h & 0x01, 0, "retain-as-published preserves retain flag")` fails.
#[tokio::test]
async fn ta_084_single_subscriber_with_v5_flags() {
    let kernel = spawn_kernel("ta84-flags", None).await;
    let topic = "ta84/flags/topic";

    let mut sub = dial(kernel.mqtt_port).await;
    send(&mut sub, &connect5("ta84-flags-sub", true, 60, 0)).await;
    let (h, b) = recv(&mut sub).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(parse_connack5(&b).1, 0);

    // Options byte 0x1C: QoS 0, no_local (0x04), retain_as_published (0x08), retain_handling=1 (0x10).
    send(&mut sub, &subscribe_v5(1, &[(topic, 0x1C)], 0)).await;
    let (h, b) = recv(&mut sub).await;
    assert_eq!(h, 0x90);
    assert_eq!(suback_reasons(&b), &[0]);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta84-flags-pub", true, 60, 0)).await;
    let (h, b) = recv(&mut pub_sock).await;
    assert_eq!(h & 0xF0, 0x20);
    assert_eq!(parse_connack5(&b).1, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 0, 0, true, None, b"flags-msg"),
    )
    .await;

    let (h, b) = recv(&mut sub).await;
    assert_ne!(h & 0x01, 0, "retain-as-published preserves retain flag");
    let got = parse_publish5(h, &b);
    assert_eq!(got.topic, topic);
    assert_eq!(got.payload, b"flags-msg");

    kernel.finish().await;
}

/// Twenty clients subscribed to the root wildcard `#` all receive a matching publish.
/// When any root wildcard subscriber misses delivery,
/// `assert_eq!(got.payload, b"root-wc-20", "all 20 root wildcard subscribers receive publish")` fails.
#[tokio::test]
async fn ta_084_multiple_root_wildcard_subscribers() {
    let kernel = spawn_kernel("ta84-root20", None).await;
    let mut subs = Vec::with_capacity(20);
    for i in 0..20 {
        let mut s = dial(kernel.mqtt_port).await;
        let cid = format!("ta84-rwc-{i}");
        assert!(!connect_client(&mut s, &cid, true, 60).await);
        send(&mut s, &subscribe(1, &[("#", 1)])).await;
        assert_eq!(recv(&mut s).await.0, 0x90);
        subs.push(s);
    }

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-rwc-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta84/root/wc", 1, 1, false, b"root-wc-20"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    for mut s in subs {
        let (h, b) = recv(&mut s).await;
        let got = parse_publish(h, &b);
        assert_eq!(
            got.payload, b"root-wc-20",
            "all 20 root wildcard subscribers receive publish"
        );
        send(&mut s, &ack(0x40, got.packet_id)).await;
    }

    kernel.finish().await;
}

/// Twenty clients subscribed to a subtree wildcard `ta84/mw/#` all receive a matching publish.
/// When any subtree wildcard subscriber misses delivery,
/// `assert_eq!(got.payload, b"multi-wc-20", "all 20 subtree wildcard subscribers receive publish")` fails.
#[tokio::test]
async fn ta_084_multiple_subtree_wildcard_subscribers() {
    let kernel = spawn_kernel("ta84-mw20", None).await;
    let mut subs = Vec::with_capacity(20);
    for i in 0..20 {
        let mut s = dial(kernel.mqtt_port).await;
        let cid = format!("ta84-mw-{i}");
        assert!(!connect_client(&mut s, &cid, true, 60).await);
        send(&mut s, &subscribe(1, &[("ta84/mw/#", 1)])).await;
        assert_eq!(recv(&mut s).await.0, 0x90);
        subs.push(s);
    }

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta84-mw-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("ta84/mw/sub/1", 1, 1, false, b"multi-wc-20"),
    )
    .await;
    assert_eq!(recv(&mut pub_sock).await.0, 0x40);

    for mut s in subs {
        let (h, b) = recv(&mut s).await;
        let got = parse_publish(h, &b);
        assert_eq!(
            got.payload, b"multi-wc-20",
            "all 20 subtree wildcard subscribers receive publish"
        );
        send(&mut s, &ack(0x40, got.packet_id)).await;
    }

    kernel.finish().await;
}
