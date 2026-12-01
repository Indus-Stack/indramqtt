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
