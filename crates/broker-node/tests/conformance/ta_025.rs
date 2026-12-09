//! Conformance tests for core MQTT topic matching behaviour (part 25).
//!
//! Proves that the kernel MQTT listener correctly evaluates multi-level wildcard filters
//! against topic hierarchies containing '$' at non-leading sublevels.
//! When a client subscribes to a multi-level wildcard filter, messages published to
//! matching topics deliver across the socket connection, including topics containing '$'
//! in non-initial path segments.

use super::support::*;

/// Proves that multi-level wildcard filters match topic hierarchies containing '$' at non-leading sublevels.
/// When the broker fails to deliver a message with a '$' sub-segment to a matching multi-level wildcard filter,
/// `assert_eq!(msg2.payload, b"payload-dollar-fw", "multi-level wildcard matches topic with dollar sub-segment")` is the assertion that fails.
#[tokio::test]
async fn ta_025_topic_matching_multilevel_wildcard_and_dollar_sublevels() {
    let kernel = spawn_kernel("ta-025-topic-match-multi", None).await;

    // Subscriber 1 subscribes to the root multi-level wildcard under ta25/devices/alpha.
    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5("ta25-match3-sub1", true, 60, 0)).await;
    let (h1, _) = recv(&mut sub1).await;
    assert_eq!(h1 & 0xF0, 0x20);

    send(
        &mut sub1,
        &subscribe_v5(1, &[("ta25/devices/alpha/#", 0)], 0),
    )
    .await;
    let (sh1, _) = recv(&mut sub1).await;
    assert_eq!(sh1, 0x90);

    // Subscriber 2 subscribes to the multi-level wildcard under ta25/devices/alpha/$fw.
    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5("ta25-match3-sub2", true, 60, 0)).await;
    let (h2, _) = recv(&mut sub2).await;
    assert_eq!(h2 & 0xF0, 0x20);

    send(
        &mut sub2,
        &subscribe_v5(2, &[("ta25/devices/alpha/$fw/#", 0)], 0),
    )
    .await;
    let (sh2, _) = recv(&mut sub2).await;
    assert_eq!(sh2, 0x90);

    // Publisher connects.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta25-match3-pub", true, 60, 0)).await;
    let (hp, _) = recv(&mut pub_sock).await;
    assert_eq!(hp & 0xF0, 0x20);

    // Vector 1: ta25/devices/alpha/fw -> matches sub1.
    send(
        &mut pub_sock,
        &publish5(
            "ta25/devices/alpha/fw",
            0,
            0,
            false,
            None,
            b"payload-plain-fw",
        ),
    )
    .await;
    let (dhead1, dbody1) = recv(&mut sub1).await;
    assert_eq!(dhead1 & 0xF0, 0x30);
    let msg1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(msg1.topic, "ta25/devices/alpha/fw");
    assert_eq!(msg1.payload, b"payload-plain-fw");

    // Vector 2: ta25/devices/alpha/$fw -> matches sub1 and sub2.
    send(
        &mut pub_sock,
        &publish5(
            "ta25/devices/alpha/$fw",
            0,
            0,
            false,
            None,
            b"payload-dollar-fw",
        ),
    )
    .await;
    let (dhead2, dbody2) = recv(&mut sub1).await;
    assert_eq!(dhead2 & 0xF0, 0x30);
    let msg2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(msg2.topic, "ta25/devices/alpha/$fw");
    assert_eq!(
        msg2.payload, b"payload-dollar-fw",
        "multi-level wildcard matches topic with dollar sub-segment"
    );

    let (dhead2_sub2, dbody2_sub2) = recv(&mut sub2).await;
    assert_eq!(dhead2_sub2 & 0xF0, 0x30);
    let msg2_sub2 = parse_publish5(dhead2_sub2, &dbody2_sub2);
    assert_eq!(msg2_sub2.topic, "ta25/devices/alpha/$fw");
    assert_eq!(msg2_sub2.payload, b"payload-dollar-fw");

    // Vector 3: ta25/devices/alpha/$fw/fw -> matches sub1 and sub2.
    send(
        &mut pub_sock,
        &publish5(
            "ta25/devices/alpha/$fw/fw",
            0,
            0,
            false,
            None,
            b"payload-nested-dollar-fw",
        ),
    )
    .await;
    let (dhead3_sub1, dbody3_sub1) = recv(&mut sub1).await;
    assert_eq!(dhead3_sub1 & 0xF0, 0x30);
    let msg3_sub1 = parse_publish5(dhead3_sub1, &dbody3_sub1);
    assert_eq!(msg3_sub1.topic, "ta25/devices/alpha/$fw/fw");
    assert_eq!(msg3_sub1.payload, b"payload-nested-dollar-fw");

    let (dhead3_sub2, dbody3_sub2) = recv(&mut sub2).await;
    assert_eq!(dhead3_sub2 & 0xF0, 0x30);
    let msg3_sub2 = parse_publish5(dhead3_sub2, &dbody3_sub2);
    assert_eq!(msg3_sub2.topic, "ta25/devices/alpha/$fw/fw");
    assert_eq!(msg3_sub2.payload, b"payload-nested-dollar-fw");

    // Vector 4: ta25/devices/alpha/fw/checksum -> matches sub1.
    send(
        &mut pub_sock,
        &publish5(
            "ta25/devices/alpha/fw/checksum",
            0,
            0,
            false,
            None,
            b"payload-plain-checksum",
        ),
    )
    .await;
    let (dhead4, dbody4) = recv(&mut sub1).await;
    assert_eq!(dhead4 & 0xF0, 0x30);
    let msg4 = parse_publish5(dhead4, &dbody4);
    assert_eq!(msg4.topic, "ta25/devices/alpha/fw/checksum");
    assert_eq!(msg4.payload, b"payload-plain-checksum");

    // Vector 5: ta25/devices/alpha/$fw/checksum -> matches sub1 and sub2.
    send(
        &mut pub_sock,
        &publish5(
            "ta25/devices/alpha/$fw/checksum",
            0,
            0,
            false,
            None,
            b"payload-dollar-checksum",
        ),
    )
    .await;
    let (dhead5_sub1, dbody5_sub1) = recv(&mut sub1).await;
    assert_eq!(dhead5_sub1 & 0xF0, 0x30);
    let msg5_sub1 = parse_publish5(dhead5_sub1, &dbody5_sub1);
    assert_eq!(msg5_sub1.topic, "ta25/devices/alpha/$fw/checksum");
    assert_eq!(msg5_sub1.payload, b"payload-dollar-checksum");

    let (dhead5_sub2, dbody5_sub2) = recv(&mut sub2).await;
    assert_eq!(dhead5_sub2 & 0xF0, 0x30);
    let msg5_sub2 = parse_publish5(dhead5_sub2, &dbody5_sub2);
    assert_eq!(msg5_sub2.topic, "ta25/devices/alpha/$fw/checksum");
    assert_eq!(msg5_sub2.payload, b"payload-dollar-checksum");

    // Vector 6: ta25/devices/alpha/dust/type -> matches sub1.
    send(
        &mut pub_sock,
        &publish5(
            "ta25/devices/alpha/dust/type",
            0,
            0,
            false,
            None,
            b"payload-dust-type",
        ),
    )
    .await;
    let (dhead6, dbody6) = recv(&mut sub1).await;
    assert_eq!(dhead6 & 0xF0, 0x30);
    let msg6 = parse_publish5(dhead6, &dbody6);
    assert_eq!(msg6.topic, "ta25/devices/alpha/dust/type");
    assert_eq!(msg6.payload, b"payload-dust-type");

    // Subscriber 2 must receive no messages outside its ta25/devices/alpha/$fw/# filter.
    let quiet_check = tokio::time::timeout(QUIET, recv(&mut sub2)).await;
    assert!(
        quiet_check.is_err(),
        "subscriber for $fw prefix receives no messages outside its prefix"
    );

    kernel.finish().await;
}

/// Leading wildcard filters ('+', '#', '+/x/y', '+/+/#') never match '$'-prefixed topic names per MQTT-4.7.2-1.
/// When the broker delivers '$share/x/y' to a leading-wildcard subscriber,
/// `assert!(quiet.is_err(), "leading wildcards must not match $-prefixed topics")` is the assertion that fails.
#[tokio::test]
async fn ta_025_match1() {
    let kernel = spawn_kernel("ta-025-match1", None).await;

    let mut wild_sock = dial(kernel.mqtt_port).await;
    send(&mut wild_sock, &connect5("ta25-m1-wild", true, 60, 0)).await;
    assert_eq!(recv(&mut wild_sock).await.0 & 0xF0, 0x20);
    send(
        &mut wild_sock,
        &subscribe_v5(1, &[("+", 0), ("#", 0), ("+/x/y", 0), ("+/+/#", 0)], 0),
    )
    .await;
    assert_eq!(recv(&mut wild_sock).await.0, 0x90);

    let mut exact_sock = dial(kernel.mqtt_port).await;
    send(&mut exact_sock, &connect5("ta25-m1-exact", true, 60, 0)).await;
    assert_eq!(recv(&mut exact_sock).await.0 & 0xF0, 0x20);
    send(&mut exact_sock, &subscribe_v5(1, &[("$SYS/x/y", 0)], 0)).await;
    assert_eq!(recv(&mut exact_sock).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta25-m1-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("$share/x/y", 0, 0, false, None, b"dollar-share"),
    )
    .await;
    send(
        &mut pub_sock,
        &publish5("$SYS/x/y", 0, 0, false, None, b"dollar-sys"),
    )
    .await;

    let (eh, eb) = recv(&mut exact_sock).await;
    assert_eq!(eh & 0xF0, 0x30);
    assert_eq!(parse_publish5(eh, &eb).payload, b"dollar-sys");

    let quiet = tokio::time::timeout(QUIET, recv(&mut wild_sock)).await;
    assert!(
        quiet.is_err(),
        "leading wildcards must not match $-prefixed topics"
    );

    kernel.finish().await;
}

/// Multi-level and single-level leading wildcards match non-'$' hierarchical subtopics while rejecting '$'-prefixed topics.
/// When the broker delivers '$a/x/y' or fails to deliver 'a/x/y',
/// `assert!(quiet.is_err(), "leading wildcards reject $-prefixed topics")` is the assertion that fails.
#[tokio::test]
async fn ta_025_match2() {
    let kernel = spawn_kernel("ta-025-match2", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta25-m2-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub_sock).await.0 & 0xF0, 0x20);
    send(
        &mut sub_sock,
        &subscribe_v5(1, &[("+/x/y", 0), ("+/+/#", 0)], 0),
    )
    .await;
    assert_eq!(recv(&mut sub_sock).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta25-m2-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("a/x/y", 0, 0, false, None, b"plain-axy"),
    )
    .await;
    let (h1, b1) = recv(&mut sub_sock).await;
    assert_eq!(h1 & 0xF0, 0x30);
    assert_eq!(parse_publish5(h1, &b1).payload, b"plain-axy");

    send(
        &mut pub_sock,
        &publish5("a/b/c", 0, 0, false, None, b"plain-abc"),
    )
    .await;
    let (h2, b2) = recv(&mut sub_sock).await;
    assert_eq!(h2 & 0xF0, 0x30);
    assert_eq!(parse_publish5(h2, &b2).payload, b"plain-abc");

    send(
        &mut pub_sock,
        &publish5("$a/x/y", 0, 0, false, None, b"dollar-axy"),
    )
    .await;
    send(
        &mut pub_sock,
        &publish5("$a/b/c", 0, 0, false, None, b"dollar-abc"),
    )
    .await;

    let quiet = tokio::time::timeout(QUIET, recv(&mut sub_sock)).await;
    assert!(quiet.is_err(), "leading wildcards reject $-prefixed topics");

    kernel.finish().await;
}

/// Topic matching evaluates UTF-8 level boundaries, keeps leading wildcards off '$SYS/x', and rejects wildcard publish topics.
/// When the broker delivers '$SYS/x' to '#' or '+/x',
/// `assert!(quiet.is_err(), "leading wildcards must not match $SYS/x")` is the assertion that fails.
#[tokio::test]
async fn ta_025_match_binary_levels() {
    let kernel = spawn_kernel("ta-025-match-bin", None).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta25-mbin-sub", true, 60, 0)).await;
    assert_eq!(recv(&mut sub_sock).await.0 & 0xF0, 0x20);
    send(&mut sub_sock, &subscribe_v5(1, &[("#", 0), ("+/x", 0)], 0)).await;
    assert_eq!(recv(&mut sub_sock).await.0, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta25-mbin-pub", true, 60, 0)).await;
    assert_eq!(recv(&mut pub_sock).await.0 & 0xF0, 0x20);

    let utf8_topic = "ta25/utf8/\u{00e9}\u{1f525}/end";
    send(
        &mut pub_sock,
        &publish5(utf8_topic, 0, 0, false, None, b"utf8-ok"),
    )
    .await;
    let (h1, b1) = recv(&mut sub_sock).await;
    assert_eq!(h1 & 0xF0, 0x30);
    let m1 = parse_publish5(h1, &b1);
    assert_eq!(m1.topic, utf8_topic);
    assert_eq!(m1.payload, b"utf8-ok");

    send(
        &mut pub_sock,
        &publish5("$SYS/x", 0, 0, false, None, b"sys-x"),
    )
    .await;
    let quiet = tokio::time::timeout(QUIET, recv(&mut sub_sock)).await;
    assert!(quiet.is_err(), "leading wildcards must not match $SYS/x");

    // Concrete publish topic containing '+' must be rejected per MQTT-4.7.0-1.
    send(
        &mut pub_sock,
        &publish5("ta25/bad+topic", 0, 0, false, None, b"bad"),
    )
    .await;
    let closed = tokio::time::timeout(STEP, read_mqtt_packet(&mut pub_sock)).await;
    assert!(
        matches!(closed, Ok(Ok((0xE0, _))) | Ok(Err(_))),
        "publish to wildcard topic is rejected"
    );

    kernel.finish().await;
}
