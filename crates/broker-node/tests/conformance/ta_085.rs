use super::support::*;

async fn connect_v5_ok(port: u16, client_id: &str) -> tokio::net::TcpStream {
    let mut sock = dial(port).await;
    send(&mut sock, &connect5(client_id, true, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0x20, "expected CONNACK for {client_id}");
    let (_, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0, "expected successful CONNACK for {client_id}");
    sock
}

async fn sub_v5_ok(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str, opts: u8) {
    send(sock, &subscribe_v5(packet_id, &[(filter, opts)], 0)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x90, "expected SUBACK for {filter}");
    assert_eq!(body[..2], packet_id.to_be_bytes());
    let reason = *body.last().expect("SUBACK reason code");
    assert!(
        reason <= 2,
        "expected granted QoS for {filter}, got {reason}"
    );
}

async fn unsub_v5_reason(
    sock: &mut tokio::net::TcpStream,
    packet_id: u16,
    filter: &str,
    expected_reason: u8,
) {
    send(sock, &unsubscribe_v5(packet_id, &[filter])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0xB0, "expected UNSUBACK for {filter}");
    assert_eq!(body[..2], packet_id.to_be_bytes());
    let reason = *body.last().expect("UNSUBACK reason code");
    assert_eq!(
        reason, expected_reason,
        "unexpected UNSUBACK reason for {filter}"
    );
}

async fn unsub_v5_ok(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    unsub_v5_reason(sock, packet_id, filter, 0x00).await;
}

async fn pub_v5_qos(
    sock: &mut tokio::net::TcpStream,
    topic: &str,
    packet_id: u16,
    qos: u8,
    payload: &[u8],
) {
    send(sock, &publish5(topic, packet_id, qos, false, None, payload)).await;
    if qos == 1 {
        let (head, body) = recv(sock).await;
        assert_eq!(head, 0x40, "expected PUBACK for {topic}");
        assert_eq!(body[..2], packet_id.to_be_bytes());
    } else if qos == 2 {
        let (head, body) = recv(sock).await;
        assert_eq!(head, 0x50, "expected PUBREC for {topic}");
        assert_eq!(body[..2], packet_id.to_be_bytes());
        send(sock, &ack(0x62, packet_id)).await;
        let (head, body) = recv(sock).await;
        assert_eq!(head, 0x70, "expected PUBCOMP for {topic}");
        assert_eq!(body[..2], packet_id.to_be_bytes());
    }
}

async fn recv_pub_v5(
    sock: &mut tokio::net::TcpStream,
    expected_topic: &str,
    expected_payload: &[u8],
) -> u8 {
    let (head, body) = recv(sock).await;
    assert_eq!(head & 0xF0, 0x30, "expected PUBLISH for {expected_topic}");
    let qos = (head >> 1) & 0x03;
    let p = parse_publish5(head, &body);
    assert_eq!(p.topic, expected_topic);
    assert_eq!(p.payload, expected_payload);
    if qos == 1 {
        send(sock, &ack(0x40, p.packet_id)).await;
    } else if qos == 2 {
        send(sock, &ack(0x50, p.packet_id)).await;
        let (rel_head, rel_body) = recv(sock).await;
        assert_eq!(rel_head, 0x62, "expected PUBREL for {expected_topic}");
        assert_eq!(rel_body[..2], p.packet_id.to_be_bytes());
        send(sock, &ack(0x70, p.packet_id)).await;
    }
    qos
}

async fn assert_no_packet(sock: &mut tokio::net::TcpStream, msg: &str) {
    let res = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await;
    assert!(res.is_err(), "{msg}");
}

/// Re-subscribing with ascending QoS alongside another subscriber delivers once per subscriber at QoS 2.
/// `assert_eq!(recv_pub_v5(...), 2)` and `assert_no_packet` fail if QoS is not updated or duplicates occur.
#[tokio::test]
async fn ta_085_qos_subscriptions_multiple_subscribers() {
    let kernel = spawn_kernel("ta085-qos-multi", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta085-qm-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta085-qm-s2").await;

    sub_v5_ok(&mut s1, 1, "topic", 0).await;
    sub_v5_ok(&mut s1, 2, "topic", 1).await;
    sub_v5_ok(&mut s1, 3, "topic", 2).await;
    sub_v5_ok(&mut s2, 1, "topic", 2).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-qm-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 2, b"qos2-msg").await;

    assert_eq!(recv_pub_v5(&mut s1, "topic", b"qos2-msg").await, 2);
    assert_eq!(recv_pub_v5(&mut s2, "topic", b"qos2-msg").await, 2);
    assert_no_packet(&mut s1, "first subscriber must receive only one copy").await;
    assert_no_packet(&mut s2, "second subscriber must receive only one copy").await;
    kernel.finish().await;
}

/// Multiple subscribers on the root multi-level wildcard `#` all receive a matching publish.
/// `recv_pub_v5` fails if any `#` subscriber misses the message.
#[tokio::test]
async fn ta_085_root_multi_wildcard_multiple_subscribers() {
    let kernel = spawn_kernel("ta085-multi-hash", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta085-mh-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta085-mh-s2").await;
    let mut s3 = connect_v5_ok(kernel.mqtt_port, "ta085-mh-s3").await;

    sub_v5_ok(&mut s1, 1, "#", 0).await;
    sub_v5_ok(&mut s2, 1, "#", 0).await;
    sub_v5_ok(&mut s3, 1, "#", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-mh-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"all-hash").await;

    recv_pub_v5(&mut s1, "topic", b"all-hash").await;
    recv_pub_v5(&mut s2, "topic", b"all-hash").await;
    recv_pub_v5(&mut s3, "topic", b"all-hash").await;
    kernel.finish().await;
}

/// A subscriber on the root single-level wildcard `+` receives a single-segment publish.
/// `recv_pub_v5` fails if `+` does not match a single-level topic.
#[tokio::test]
async fn ta_085_root_single_wildcard_subscriber() {
    let kernel = spawn_kernel("ta085-root-plus", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-rp-sub").await;
    sub_v5_ok(&mut sub, 1, "+", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-rp-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"one-seg").await;

    recv_pub_v5(&mut sub, "topic", b"one-seg").await;
    kernel.finish().await;
}

/// A subscriber on `+/#` receives a two-level publish.
/// `recv_pub_v5` fails if `+/#` does not match `topic/level`.
#[tokio::test]
async fn ta_085_root_plus_hash_wildcard_subscriber() {
    let kernel = spawn_kernel("ta085-plus-hash", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-ph-sub").await;
    sub_v5_ok(&mut sub, 1, "+/#", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-ph-pub").await;
    pub_v5_qos(&mut pub_sock, "topic/level", 0, 0, b"two-seg").await;

    recv_pub_v5(&mut sub, "topic/level", b"two-seg").await;
    kernel.finish().await;
}

/// A subscriber on the root multi-level wildcard `#` receives a single-segment publish.
/// `recv_pub_v5` fails if `#` does not match `topic`.
#[tokio::test]
async fn ta_085_root_hash_wildcard_subscriber() {
    let kernel = spawn_kernel("ta085-root-hash", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-rh-sub").await;
    sub_v5_ok(&mut sub, 1, "#", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-rh-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"root-hash").await;

    recv_pub_v5(&mut sub, "topic", b"root-hash").await;
    kernel.finish().await;
}

/// Subscribing twice to the same exact topic from the same client delivers only one copy per publish.
/// `assert_no_packet` fails if a duplicate delivery occurs.
#[tokio::test]
async fn ta_085_duplicate_exact_subscribe_delivers_once() {
    let kernel = spawn_kernel("ta085-dup-sub", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-ds-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    sub_v5_ok(&mut sub, 2, "topic", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-ds-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"once").await;

    recv_pub_v5(&mut sub, "topic", b"once").await;
    assert_no_packet(&mut sub, "duplicate subscribe must not deliver twice").await;
    kernel.finish().await;
}

/// Re-subscribing to the same topic with different option flags replaces the subscription and delivers once.
/// `assert_no_packet` fails if a duplicate delivery occurs.
#[tokio::test]
async fn ta_085_resubscribe_different_flags_delivers_once() {
    let kernel = spawn_kernel("ta085-dup-flags", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-df-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0x00).await;
    sub_v5_ok(&mut sub, 2, "topic", 0x0C).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-df-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"once-flags").await;

    recv_pub_v5(&mut sub, "topic", b"once-flags").await;
    assert_no_packet(&mut sub, "re-subscribe with flags must not deliver twice").await;
    kernel.finish().await;
}

/// Re-subscribing to the same topic with QoS 0, 1, and 2 delivers once at the latest QoS (2).
/// `assert_eq!` on QoS fails if QoS is not updated, and `assert_no_packet` fails on extra deliveries.
#[tokio::test]
async fn ta_085_resubscribe_different_qos_delivers_once() {
    let kernel = spawn_kernel("ta085-dup-qos", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-dq-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    sub_v5_ok(&mut sub, 2, "topic", 1).await;
    sub_v5_ok(&mut sub, 3, "topic", 2).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-dq-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 2, b"latest-qos").await;

    assert_eq!(recv_pub_v5(&mut sub, "topic", b"latest-qos").await, 2);
    assert_no_packet(
        &mut sub,
        "re-subscribe with different QoS must deliver once",
    )
    .await;
    kernel.finish().await;
}

/// Subscribing and then unsubscribing from a topic stops subsequent deliveries to that client.
/// `assert_no_packet` fails if the unsubscribed client still receives a publish.
#[tokio::test]
async fn ta_085_subscribe_then_unsubscribe_stops_delivery() {
    let kernel = spawn_kernel("ta085-add-del", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-ad-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    unsub_v5_ok(&mut sub, 2, "topic").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-ad-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"after-unsub").await;

    assert_no_packet(&mut sub, "unsubscribed client must not receive publish").await;
    kernel.finish().await;
}

/// Subscribing across multiple QoS levels on the same filter and unsubscribing once stops all deliveries.
/// `assert_no_packet` fails if any prior subscription remains active after unsubscribe.
#[tokio::test]
async fn ta_085_multi_qos_subscribe_then_unsubscribe_stops_delivery() {
    let kernel = spawn_kernel("ta085-add-del-multi", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-adm-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    sub_v5_ok(&mut sub, 2, "topic", 1).await;
    sub_v5_ok(&mut sub, 3, "topic", 2).await;
    unsub_v5_ok(&mut sub, 4, "topic").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-adm-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"after-unsub").await;

    assert_no_packet(&mut sub, "unsubscribed client must not receive publish").await;
    kernel.finish().await;
}

/// A subscriber on `$SYS/+` receives a publish to `$SYS/topic`.
/// `recv_pub_v5` fails if `$SYS/+` does not match `$SYS/topic`.
#[tokio::test]
async fn ta_085_sys_topic_plus_wildcard_receives_publish() {
    let kernel = spawn_kernel("ta085-sys-plus", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-sp-sub").await;
    sub_v5_ok(&mut sub, 1, "$SYS/+", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-sp-pub").await;
    pub_v5_qos(&mut pub_sock, "$SYS/topic", 0, 0, b"sys-wild").await;

    recv_pub_v5(&mut sub, "$SYS/topic", b"sys-wild").await;
    kernel.finish().await;
}

/// A subscriber on `+/+` receives a two-level publish on `topic/level`.
/// `recv_pub_v5` fails if `+/+` does not match `topic/level`.
#[tokio::test]
async fn ta_085_two_level_plus_wildcard_matches_two_level_topic() {
    let kernel = spawn_kernel("ta085-two-plus", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-tp-sub").await;
    sub_v5_ok(&mut sub, 1, "+/+", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-tp-pub").await;
    pub_v5_qos(&mut pub_sock, "topic/level", 0, 0, b"two-plus").await;

    recv_pub_v5(&mut sub, "topic/level", b"two-plus").await;
    kernel.finish().await;
}

/// Unsubscribing from a non-matching deeper filter preserves the existing multi-level subscription.
/// `recv_pub_v5` fails if the unrelated unsubscribe removed `my/topic/subscription`.
#[tokio::test]
async fn ta_085_unsub_non_matching_deeper_filter_preserves_subscription() {
    let kernel = spawn_kernel("ta085-unsub-nomatch", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-unm-sub").await;
    sub_v5_ok(&mut sub, 1, "my/topic/subscription", 0).await;
    unsub_v5_reason(&mut sub, 2, "my/topic/subscription/test", 0x11).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-unm-pub").await;
    pub_v5_qos(&mut pub_sock, "my/topic/subscription", 0, 0, b"still-here").await;

    recv_pub_v5(&mut sub, "my/topic/subscription", b"still-here").await;
    kernel.finish().await;
}

/// Unsubscribing the second subscriber from `level0/#` leaves the first subscriber receiving publishes.
/// `recv_pub_v5` on `s1` or `assert_no_packet` on `s2` fails if removal affects the wrong subscriber.
#[tokio::test]
async fn ta_085_remove_second_subscriber_first_level_multi_wildcard() {
    let kernel = spawn_kernel("ta085-rem2-l0hash", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta085-r2l0-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta085-r2l0-s2").await;
    sub_v5_ok(&mut s1, 1, "level0/#", 0).await;
    sub_v5_ok(&mut s2, 1, "level0/#", 0).await;
    unsub_v5_ok(&mut s2, 2, "level0/#").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-r2l0-pub").await;
    pub_v5_qos(&mut pub_sock, "level0/sub", 0, 0, b"keep-s1").await;

    recv_pub_v5(&mut s1, "level0/sub", b"keep-s1").await;
    assert_no_packet(
        &mut s2,
        "unsubscribed second subscriber must receive nothing",
    )
    .await;
    kernel.finish().await;
}

/// Unsubscribing the second subscriber from `+` leaves the first subscriber receiving publishes.
/// `recv_pub_v5` on `s1` or `assert_no_packet` on `s2` fails if removal affects the wrong subscriber.
#[tokio::test]
async fn ta_085_remove_second_subscriber_one_level_wildcard() {
    let kernel = spawn_kernel("ta085-rem2-plus", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta085-r2p-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta085-r2p-s2").await;
    sub_v5_ok(&mut s1, 1, "+", 0).await;
    sub_v5_ok(&mut s2, 1, "+", 0).await;
    unsub_v5_ok(&mut s2, 2, "+").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-r2p-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"keep-s1").await;

    recv_pub_v5(&mut s1, "topic", b"keep-s1").await;
    assert_no_packet(
        &mut s2,
        "unsubscribed second subscriber must receive nothing",
    )
    .await;
    kernel.finish().await;
}

/// Unsubscribing the second subscriber from `#` leaves the first subscriber receiving publishes.
/// `recv_pub_v5` on `s1` or `assert_no_packet` on `s2` fails if removal affects the wrong subscriber.
#[tokio::test]
async fn ta_085_remove_second_subscriber_root_wildcard() {
    let kernel = spawn_kernel("ta085-rem2-hash", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta085-r2h-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta085-r2h-s2").await;
    sub_v5_ok(&mut s1, 1, "#", 0).await;
    sub_v5_ok(&mut s2, 1, "#", 0).await;
    unsub_v5_ok(&mut s2, 2, "#").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-r2h-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"keep-s1").await;

    recv_pub_v5(&mut s1, "topic", b"keep-s1").await;
    assert_no_packet(
        &mut s2,
        "unsubscribed second subscriber must receive nothing",
    )
    .await;
    kernel.finish().await;
}

/// Subscribing, unsubscribing, subscribing again, and unsubscribing again leaves no active subscription.
/// `assert_no_packet` fails if the re-added subscription is not cleanly removed.
#[tokio::test]
async fn ta_085_add_remove_add_remove_stops_delivery() {
    let kernel = spawn_kernel("ta085-add-rem-twice", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-art-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    unsub_v5_ok(&mut sub, 2, "topic").await;
    sub_v5_ok(&mut sub, 3, "topic", 0).await;
    unsub_v5_ok(&mut sub, 4, "topic").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-art-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"none").await;

    assert_no_packet(&mut sub, "second unsubscribe must stop delivery").await;
    kernel.finish().await;
}

/// Subscribing to a single-level exact topic and unsubscribing stops subsequent deliveries.
/// `assert_no_packet` fails if the single-level subscription remains active.
#[tokio::test]
async fn ta_085_remove_one_level_exact_subscription() {
    let kernel = spawn_kernel("ta085-rem-exact", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-re-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    unsub_v5_ok(&mut sub, 2, "topic").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-re-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"none").await;

    assert_no_packet(&mut sub, "unsubscribed exact topic must not deliver").await;
    kernel.finish().await;
}

/// Subscribing to `+` and unsubscribing from `+` stops subsequent deliveries.
/// `assert_no_packet` fails if the single-level wildcard subscription remains active.
#[tokio::test]
async fn ta_085_remove_one_level_wildcard_subscription() {
    let kernel = spawn_kernel("ta085-rem-plus", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta085-rp-unsub").await;
    sub_v5_ok(&mut sub, 1, "+", 0).await;
    unsub_v5_ok(&mut sub, 2, "+").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta085-rp-unsub-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"none").await;

    assert_no_packet(&mut sub, "unsubscribed '+' must not deliver").await;
    kernel.finish().await;
}
