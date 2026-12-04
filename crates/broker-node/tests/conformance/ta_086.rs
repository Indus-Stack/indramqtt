//! Conformance tests for topic matching, unsubscribe edge cases, and
//! duplicate/overlapping subscriptions over real TCP MQTT sockets.

use super::support::*;

fn suback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("suback property length");
    &body[2 + used + prop_len..]
}

fn unsuback_reasons(body: &[u8]) -> &[u8] {
    let (prop_len, used) = decode_varint(&body[2..]).expect("unsuback property length");
    &body[2 + used + prop_len..]
}

async fn connect_v5(port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = dial(port).await;
    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK for {client_id}");
    assert_eq!(
        parse_connack5(&body).1,
        0,
        "CONNACK reason 0 for {client_id}"
    );
    sock
}

async fn sub_v5(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str, qos: u8) {
    send(sock, &subscribe_v5(packet_id, &[(filter, qos)], 0)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x90, "SUBACK for {filter}");
    assert_eq!(
        suback_reasons(&body),
        &[qos],
        "SUBACK granted QoS for {filter}"
    );
}

async fn unsub_v5(
    sock: &mut tokio::net::TcpStream,
    packet_id: u16,
    filter: &str,
    expected_reason: u8,
) {
    send(sock, &unsubscribe_v5(packet_id, &[filter])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0xB0, "UNSUBACK for {filter}");
    assert_eq!(
        unsuback_reasons(&body),
        &[expected_reason],
        "UNSUBACK reason for {filter}"
    );
}

async fn pub_qos1_v5(
    sock: &mut tokio::net::TcpStream,
    packet_id: u16,
    topic: &str,
    payload: &[u8],
) {
    send(sock, &publish5(topic, packet_id, 1, false, None, payload)).await;
    let (head, _) = recv(sock).await;
    assert_eq!(head, 0x40, "PUBACK for {topic}");
}

async fn expect_publish_v5(
    sock: &mut tokio::net::TcpStream,
    expected_topic: &str,
    expected_payload: &[u8],
) {
    let (head, body) = recv(sock).await;
    assert_eq!(head & 0xF0, 0x30, "PUBLISH delivered");
    let qos = (head >> 1) & 0x03;
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.topic, expected_topic);
    assert_eq!(msg.payload, expected_payload);
    if qos == 1 {
        send(sock, &ack(0x40, msg.packet_id)).await;
    } else if qos == 2 {
        send(sock, &ack(0x50, msg.packet_id)).await;
        let (rel_head, _) = recv(sock).await;
        assert_eq!(rel_head, 0x62, "PUBREL from broker");
        send(sock, &ack(0x70, msg.packet_id)).await;
    }
}

async fn expect_quiet(sock: &mut tokio::net::TcpStream, context: &str) {
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await;
    assert!(quiet.is_err(), "{context}");
}

/// Unsubscribing from `#` stops all subsequent deliveries to that subscriber.
#[tokio::test]
async fn ta_086_unsubscribe_root_wildcard() {
    let kernel = spawn_kernel("ta86-unsub-root", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-unsub-root-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-unsub-root-pub").await;

    sub_v5(&mut sub, 1, "#", 1).await;
    pub_qos1_v5(&mut pub_sock, 1, "ta86/root/before", b"before").await;
    expect_publish_v5(&mut sub, "ta86/root/before", b"before").await;

    unsub_v5(&mut sub, 2, "#", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 2, "ta86/root/after", b"after").await;
    expect_quiet(&mut sub, "no delivery after unsubscribing from #").await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Unsubscribing a non-existent client from a multi-level exact filter leaves
/// another subscriber's subscription intact.
#[tokio::test]
async fn ta_086_unsubscribe_nonexistent_preserves_other_subscriber() {
    let kernel = spawn_kernel("ta86-unsub-other-exact", None).await;
    let mut sub1 = connect_v5(kernel.mqtt_port, "ta86-other-exact-1").await;
    let mut sub2 = connect_v5(kernel.mqtt_port, "ta86-other-exact-2").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-other-exact-pub").await;

    sub_v5(&mut sub1, 1, "my/topic", 1).await;
    unsub_v5(&mut sub2, 1, "my/topic", 0x11).await;

    pub_qos1_v5(&mut pub_sock, 1, "my/topic", b"still-here").await;
    expect_publish_v5(&mut sub1, "my/topic", b"still-here").await;

    send(&mut sub1, &[0xE0, 0x00]).await;
    send(&mut sub2, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Unsubscribing a non-existent client from a multi-level wildcard filter leaves
/// another subscriber's wildcard subscription intact.
#[tokio::test]
async fn ta_086_unsubscribe_nonexistent_wildcard_preserves_other_subscriber() {
    let kernel = spawn_kernel("ta86-unsub-other-wc", None).await;
    let mut sub1 = connect_v5(kernel.mqtt_port, "ta86-other-wc-1").await;
    let mut sub2 = connect_v5(kernel.mqtt_port, "ta86-other-wc-2").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-other-wc-pub").await;

    sub_v5(&mut sub1, 1, "my/topic/#", 1).await;
    unsub_v5(&mut sub2, 1, "my/topic/#", 0x11).await;

    pub_qos1_v5(&mut pub_sock, 1, "my/topic/sub", b"wc-still-here").await;
    expect_publish_v5(&mut sub1, "my/topic/sub", b"wc-still-here").await;

    send(&mut sub1, &[0xE0, 0x00]).await;
    send(&mut sub2, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A client can subscribe, unsubscribe, and re-subscribe to the same topic filter.
#[tokio::test]
async fn ta_086_resubscribe_after_unsubscribe() {
    let kernel = spawn_kernel("ta86-add-remove", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-add-remove-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-add-remove-pub").await;

    sub_v5(&mut sub, 1, "a/b", 2).await;
    pub_qos1_v5(&mut pub_sock, 1, "a/b", b"first").await;
    expect_publish_v5(&mut sub, "a/b", b"first").await;

    unsub_v5(&mut sub, 2, "a/b", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 2, "a/b", b"dropped").await;
    expect_quiet(&mut sub, "no delivery while unsubscribed").await;

    sub_v5(&mut sub, 3, "a/b", 2).await;
    pub_qos1_v5(&mut pub_sock, 3, "a/b", b"second").await;
    expect_publish_v5(&mut sub, "a/b", b"second").await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Subscribing twice to the same `+` wildcard filter delivers each publish only once.
#[tokio::test]
async fn ta_086_subscribe_same_plus_filter_twice_no_duplicate() {
    let kernel = spawn_kernel("ta86-plus-twice", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-plus-twice-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-plus-twice-pub").await;

    sub_v5(&mut sub, 1, "a/+/b", 2).await;
    sub_v5(&mut sub, 2, "a/+/b", 2).await;

    pub_qos1_v5(&mut pub_sock, 1, "a/x/b", b"plus-once").await;
    expect_publish_v5(&mut sub, "a/x/b", b"plus-once").await;
    expect_quiet(
        &mut sub,
        "duplicate + subscription does not duplicate delivery",
    )
    .await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Multiple clients each subscribing twice to `a/+/b` can unsubscribe and re-subscribe
/// independently without affecting remaining subscribers.
#[tokio::test]
async fn ta_086_subscribe_same_plus_filter_twice_multiple_clients() {
    let kernel = spawn_kernel("ta86-plus-multi", None).await;
    let mut c1 = connect_v5(kernel.mqtt_port, "ta86-plus-m1").await;
    let mut c2 = connect_v5(kernel.mqtt_port, "ta86-plus-m2").await;
    let mut c3 = connect_v5(kernel.mqtt_port, "ta86-plus-m3").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-plus-mpub").await;

    for (c, base_id) in [(&mut c1, 1), (&mut c2, 10), (&mut c3, 20)] {
        sub_v5(c, base_id, "a/+/b", 2).await;
        sub_v5(c, base_id + 1, "a/+/b", 2).await;
    }

    pub_qos1_v5(&mut pub_sock, 1, "a/x/b", b"m1").await;
    expect_publish_v5(&mut c1, "a/x/b", b"m1").await;
    expect_publish_v5(&mut c2, "a/x/b", b"m1").await;
    expect_publish_v5(&mut c3, "a/x/b", b"m1").await;

    unsub_v5(&mut c3, 22, "a/+/b", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 2, "a/x/b", b"m2").await;
    expect_publish_v5(&mut c1, "a/x/b", b"m2").await;
    expect_publish_v5(&mut c2, "a/x/b", b"m2").await;
    expect_quiet(&mut c3, "c3 unsubscribed from a/+/b").await;

    unsub_v5(&mut c2, 12, "a/+/b", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 3, "a/x/b", b"m3").await;
    expect_publish_v5(&mut c1, "a/x/b", b"m3").await;
    expect_quiet(&mut c2, "c2 unsubscribed from a/+/b").await;

    sub_v5(&mut c3, 23, "a/+/b", 2).await;
    pub_qos1_v5(&mut pub_sock, 4, "a/x/b", b"m4").await;
    expect_publish_v5(&mut c1, "a/x/b", b"m4").await;
    expect_publish_v5(&mut c3, "a/x/b", b"m4").await;

    for c in [&mut c1, &mut c2, &mut c3, &mut pub_sock] {
        send(c, &[0xE0, 0x00]).await;
    }
    kernel.finish().await;
}

/// Re-subscribing to the same exact topic with a lower QoS updates the granted QoS.
#[tokio::test]
async fn ta_086_resubscribe_exact_topic_updates_qos() {
    let kernel = spawn_kernel("ta86-exact-qos", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-exact-qos-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-exact-qos-pub").await;

    sub_v5(&mut sub, 1, "a/b", 2).await;
    sub_v5(&mut sub, 2, "a/b", 1).await;

    send(
        &mut pub_sock,
        &publish5("a/b", 1, 2, false, None, b"qos-downgrade"),
    )
    .await;
    let (rec_head, _) = recv(&mut pub_sock).await;
    assert_eq!(rec_head, 0x50, "PUBREC for QoS 2 publish");
    send(&mut pub_sock, &ack(0x62, 1)).await;
    let (comp_head, _) = recv(&mut pub_sock).await;
    assert_eq!(comp_head, 0x70, "PUBCOMP for QoS 2 publish");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let delivered_qos = (head >> 1) & 0x03;
    assert_eq!(
        delivered_qos, 1,
        "re-subscription updates delivery QoS to 1"
    );
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.payload, b"qos-downgrade");
    send(&mut sub, &ack(0x40, msg.packet_id)).await;
    expect_quiet(&mut sub, "no duplicate delivery after QoS update").await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Multiple clients each subscribing twice to `a/b` can unsubscribe and re-subscribe
/// independently without affecting remaining subscribers.
#[tokio::test]
async fn ta_086_subscribe_same_exact_topic_twice_multiple_clients() {
    let kernel = spawn_kernel("ta86-exact-multi", None).await;
    let mut c1 = connect_v5(kernel.mqtt_port, "ta86-exact-m1").await;
    let mut c2 = connect_v5(kernel.mqtt_port, "ta86-exact-m2").await;
    let mut c3 = connect_v5(kernel.mqtt_port, "ta86-exact-m3").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-exact-mpub").await;

    for (c, base_id) in [(&mut c1, 1), (&mut c2, 10), (&mut c3, 20)] {
        sub_v5(c, base_id, "a/b", 2).await;
        sub_v5(c, base_id + 1, "a/b", 2).await;
    }

    pub_qos1_v5(&mut pub_sock, 1, "a/b", b"e1").await;
    expect_publish_v5(&mut c1, "a/b", b"e1").await;
    expect_publish_v5(&mut c2, "a/b", b"e1").await;
    expect_publish_v5(&mut c3, "a/b", b"e1").await;

    unsub_v5(&mut c3, 22, "a/b", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 2, "a/b", b"e2").await;
    expect_publish_v5(&mut c1, "a/b", b"e2").await;
    expect_publish_v5(&mut c2, "a/b", b"e2").await;
    expect_quiet(&mut c3, "c3 unsubscribed from a/b").await;

    unsub_v5(&mut c2, 12, "a/b", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 3, "a/b", b"e3").await;
    expect_publish_v5(&mut c1, "a/b", b"e3").await;
    expect_quiet(&mut c2, "c2 unsubscribed from a/b").await;

    sub_v5(&mut c3, 23, "a/b", 2).await;
    pub_qos1_v5(&mut pub_sock, 4, "a/b", b"e4").await;
    expect_publish_v5(&mut c1, "a/b", b"e4").await;
    expect_publish_v5(&mut c3, "a/b", b"e4").await;

    for c in [&mut c1, &mut c2, &mut c3, &mut pub_sock] {
        send(c, &[0xE0, 0x00]).await;
    }
    kernel.finish().await;
}

/// Subscribing twice to `#` delivers each publish only once.
#[tokio::test]
async fn ta_086_subscribe_same_hash_filter_twice_no_duplicate() {
    let kernel = spawn_kernel("ta86-hash-twice", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-hash-twice-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-hash-twice-pub").await;

    sub_v5(&mut sub, 1, "#", 2).await;
    sub_v5(&mut sub, 2, "#", 2).await;

    pub_qos1_v5(&mut pub_sock, 1, "ta86/any", b"hash-once").await;
    expect_publish_v5(&mut sub, "ta86/any", b"hash-once").await;
    expect_quiet(
        &mut sub,
        "duplicate # subscription does not duplicate delivery",
    )
    .await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Re-subscribing to `#` with increasing QoS (0 -> 1 -> 2) upgrades delivery to QoS 2.
#[tokio::test]
async fn ta_086_resubscribe_hash_filter_updates_qos() {
    let kernel = spawn_kernel("ta86-hash-qos", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-hash-qos-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-hash-qos-pub").await;

    sub_v5(&mut sub, 1, "#", 0).await;
    sub_v5(&mut sub, 2, "#", 1).await;
    sub_v5(&mut sub, 3, "#", 2).await;

    send(
        &mut pub_sock,
        &publish5("ta86/any", 1, 2, false, None, b"qos-upgrade"),
    )
    .await;
    let (rec_head, _) = recv(&mut pub_sock).await;
    assert_eq!(rec_head, 0x50, "PUBREC for QoS 2 publish");
    send(&mut pub_sock, &ack(0x62, 1)).await;
    let (comp_head, _) = recv(&mut pub_sock).await;
    assert_eq!(comp_head, 0x70, "PUBCOMP for QoS 2 publish");

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let delivered_qos = (head >> 1) & 0x03;
    assert_eq!(
        delivered_qos, 2,
        "re-subscription upgrades # delivery QoS to 2"
    );
    let msg = parse_publish5(head, &body);
    assert_eq!(msg.payload, b"qos-upgrade");
    send(&mut sub, &ack(0x50, msg.packet_id)).await;
    let (rel_head, _) = recv(&mut sub).await;
    assert_eq!(rel_head, 0x62, "PUBREL from broker");
    send(&mut sub, &ack(0x70, msg.packet_id)).await;
    expect_quiet(&mut sub, "no duplicate delivery after # QoS upgrade").await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Multiple clients each subscribing twice to `#` can unsubscribe and re-subscribe
/// independently without affecting remaining subscribers.
#[tokio::test]
async fn ta_086_subscribe_same_hash_filter_twice_multiple_clients() {
    let kernel = spawn_kernel("ta86-hash-multi", None).await;
    let mut c1 = connect_v5(kernel.mqtt_port, "ta86-hash-m1").await;
    let mut c2 = connect_v5(kernel.mqtt_port, "ta86-hash-m2").await;
    let mut c3 = connect_v5(kernel.mqtt_port, "ta86-hash-m3").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-hash-mpub").await;

    for (c, base_id) in [(&mut c1, 1), (&mut c2, 10), (&mut c3, 20)] {
        sub_v5(c, base_id, "#", 2).await;
        sub_v5(c, base_id + 1, "#", 2).await;
    }

    pub_qos1_v5(&mut pub_sock, 1, "ta86/h", b"h1").await;
    expect_publish_v5(&mut c1, "ta86/h", b"h1").await;
    expect_publish_v5(&mut c2, "ta86/h", b"h1").await;
    expect_publish_v5(&mut c3, "ta86/h", b"h1").await;

    unsub_v5(&mut c3, 22, "#", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 2, "ta86/h", b"h2").await;
    expect_publish_v5(&mut c1, "ta86/h", b"h2").await;
    expect_publish_v5(&mut c2, "ta86/h", b"h2").await;
    expect_quiet(&mut c3, "c3 unsubscribed from #").await;

    unsub_v5(&mut c2, 12, "#", 0x00).await;
    pub_qos1_v5(&mut pub_sock, 3, "ta86/h", b"h3").await;
    expect_publish_v5(&mut c1, "ta86/h", b"h3").await;
    expect_quiet(&mut c2, "c2 unsubscribed from #").await;

    sub_v5(&mut c3, 23, "#", 2).await;
    pub_qos1_v5(&mut pub_sock, 4, "ta86/h", b"h4").await;
    expect_publish_v5(&mut c1, "ta86/h", b"h4").await;
    expect_publish_v5(&mut c3, "ta86/h", b"h4").await;

    for c in [&mut c1, &mut c2, &mut c3, &mut pub_sock] {
        send(c, &[0xE0, 0x00]).await;
    }
    kernel.finish().await;
}

/// `+` matches empty middle (`a//b` with `a/+/b`) and empty trailing (`a/b/` with `a/b/+`) levels.
#[tokio::test]
async fn ta_086_plus_wildcard_matches_empty_middle_and_trailing_level() {
    let kernel = spawn_kernel("ta86-empty-plus", None).await;
    let mut sub1 = connect_v5(kernel.mqtt_port, "ta86-empty-plus-1").await;
    let mut sub2 = connect_v5(kernel.mqtt_port, "ta86-empty-plus-2").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-empty-plus-pub").await;

    sub_v5(&mut sub1, 1, "a/+/b", 1).await;
    sub_v5(&mut sub2, 1, "a/b/+", 1).await;

    pub_qos1_v5(&mut pub_sock, 1, "a//b", b"empty-mid").await;
    expect_publish_v5(&mut sub1, "a//b", b"empty-mid").await;
    expect_quiet(&mut sub2, "a/b/+ does not match a//b").await;

    pub_qos1_v5(&mut pub_sock, 2, "a/b/", b"empty-end").await;
    expect_publish_v5(&mut sub2, "a/b/", b"empty-end").await;
    expect_quiet(&mut sub1, "a/+/b does not match a/b/").await;

    for c in [&mut sub1, &mut sub2, &mut pub_sock] {
        send(c, &[0xE0, 0x00]).await;
    }
    kernel.finish().await;
}

/// An exact filter of five slashes (`/////`) matches `/////` and does not match `////`.
#[tokio::test]
async fn ta_086_only_slashes_exact_match() {
    let kernel = spawn_kernel("ta86-slashes-exact", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-slashes-exact-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-slashes-exact-pub").await;

    sub_v5(&mut sub, 1, "/////", 1).await;

    pub_qos1_v5(&mut pub_sock, 1, "////", b"four-slashes").await;
    expect_quiet(&mut sub, "///// does not match ////").await;

    pub_qos1_v5(&mut pub_sock, 2, "/////", b"five-slashes").await;
    expect_publish_v5(&mut sub, "/////", b"five-slashes").await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Six-level `+` wildcard filters with empty levels match `/////`.
#[tokio::test]
async fn ta_086_only_slashes_wildcard_match() {
    let kernel = spawn_kernel("ta86-slashes-wc", None).await;
    let mut sub1 = connect_v5(kernel.mqtt_port, "ta86-slashes-wc1").await;
    let mut sub2 = connect_v5(kernel.mqtt_port, "ta86-slashes-wc2").await;
    let mut sub3 = connect_v5(kernel.mqtt_port, "ta86-slashes-wc3").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-slashes-wcpub").await;

    sub_v5(&mut sub1, 1, "+/+/+/+/+/+", 1).await;
    sub_v5(&mut sub2, 1, "+/+/+/+/+/", 1).await;
    sub_v5(&mut sub3, 1, "/+/+/+/+/", 1).await;

    pub_qos1_v5(&mut pub_sock, 1, "/////", b"slashes-wc").await;
    expect_publish_v5(&mut sub1, "/////", b"slashes-wc").await;
    expect_publish_v5(&mut sub2, "/////", b"slashes-wc").await;
    expect_publish_v5(&mut sub3, "/////", b"slashes-wc").await;

    for c in [&mut sub1, &mut sub2, &mut sub3, &mut pub_sock] {
        send(c, &[0xE0, 0x00]).await;
    }
    kernel.finish().await;
}

/// Exact filter `/` matches topic `/`.
#[tokio::test]
async fn ta_086_single_slash_exact_match() {
    let kernel = spawn_kernel("ta86-slash-exact", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-slash-exact-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-slash-exact-pub").await;

    sub_v5(&mut sub, 1, "/", 1).await;
    pub_qos1_v5(&mut pub_sock, 1, "/", b"slash-exact").await;
    expect_publish_v5(&mut sub, "/", b"slash-exact").await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// Wildcard filter `+/+` matches topic `/`.
#[tokio::test]
async fn ta_086_single_slash_plus_wildcard_match() {
    let kernel = spawn_kernel("ta86-slash-wc", None).await;
    let mut sub = connect_v5(kernel.mqtt_port, "ta86-slash-wc-sub").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-slash-wc-pub").await;

    sub_v5(&mut sub, 1, "+/+", 1).await;
    pub_qos1_v5(&mut pub_sock, 1, "/", b"slash-plus").await;
    expect_publish_v5(&mut sub, "/", b"slash-plus").await;

    send(&mut sub, &[0xE0, 0x00]).await;
    send(&mut pub_sock, &[0xE0, 0x00]).await;
    kernel.finish().await;
}

/// A leading `+` wildcard (`+/test`) and an exact filter (`a/test`) across multiple
/// subscribers all match a publish to `a/test`.
#[tokio::test]
async fn ta_086_leading_plus_wildcard_matches_normal_topic() {
    let kernel = spawn_kernel("ta86-leading-plus", None).await;
    let mut sub1 = connect_v5(kernel.mqtt_port, "ta86-lead-1").await;
    let mut sub2 = connect_v5(kernel.mqtt_port, "ta86-lead-2").await;
    let mut sub3 = connect_v5(kernel.mqtt_port, "ta86-lead-3").await;
    let mut pub_sock = connect_v5(kernel.mqtt_port, "ta86-lead-pub").await;

    sub_v5(&mut sub1, 1, "+/test", 1).await;
    sub_v5(&mut sub2, 1, "a/test", 1).await;
    sub_v5(&mut sub3, 1, "+/test", 1).await;

    pub_qos1_v5(&mut pub_sock, 1, "a/test", b"lead-msg").await;
    expect_publish_v5(&mut sub1, "a/test", b"lead-msg").await;
    expect_publish_v5(&mut sub2, "a/test", b"lead-msg").await;
    expect_publish_v5(&mut sub3, "a/test", b"lead-msg").await;

    for c in [&mut sub1, &mut sub2, &mut sub3, &mut pub_sock] {
        send(c, &[0xE0, 0x00]).await;
    }
    kernel.finish().await;
}
