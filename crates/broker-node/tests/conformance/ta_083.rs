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

async fn unsub_v5_ok(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    send(sock, &unsubscribe_v5(packet_id, &[filter])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0xB0, "expected UNSUBACK for {filter}");
    assert_eq!(body[..2], packet_id.to_be_bytes());
    let reason = *body.last().expect("UNSUBACK reason code");
    assert_eq!(reason, 0, "expected UNSUBACK success for {filter}");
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

/// Exact, single-level wildcard, multi-level wildcard, and shared subscribers on a topic all receive a matching publish.
/// `recv_pub_v5` fails if any of the four subscribers does not receive the message.
#[tokio::test]
async fn ta_083_mixed_exact_wildcard_and_shared_subscribers_all_receive() {
    let kernel = spawn_kernel("ta083-mixed-subs", None).await;
    let mut c1 = connect_v5_ok(kernel.mqtt_port, "ta083-mixed-c1").await;
    let mut c2 = connect_v5_ok(kernel.mqtt_port, "ta083-mixed-c2").await;
    let mut c3 = connect_v5_ok(kernel.mqtt_port, "ta083-mixed-c3").await;
    let mut c4 = connect_v5_ok(kernel.mqtt_port, "ta083-mixed-c4").await;

    sub_v5_ok(&mut c1, 1, "topic/a", 0).await;
    sub_v5_ok(&mut c2, 1, "topic/+", 1).await;
    sub_v5_ok(&mut c3, 1, "#", 2).await;
    sub_v5_ok(&mut c4, 1, "$share/grp/topic/a", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-mixed-pub").await;
    let payload = b"ta083-mixed";
    pub_v5_qos(&mut pub_sock, "topic/a", 10, 2, payload).await;

    assert_eq!(recv_pub_v5(&mut c1, "topic/a", payload).await, 0);
    assert_eq!(recv_pub_v5(&mut c2, "topic/a", payload).await, 1);
    assert_eq!(recv_pub_v5(&mut c3, "topic/a", payload).await, 2);
    assert_eq!(recv_pub_v5(&mut c4, "topic/a", payload).await, 0);

    kernel.finish().await;
}

/// Publishing to a topic with no matching subscription delivers nothing to a subscriber on another topic.
/// `assert_no_packet` fails if the unrelated subscriber receives a message.
#[tokio::test]
async fn ta_083_non_matching_topic_delivers_nothing() {
    let kernel = spawn_kernel("ta083-no-match", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-nomatch-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-nomatch-pub").await;
    pub_v5_qos(&mut pub_sock, "anothertopic", 10, 1, b"miss").await;

    assert_no_packet(
        &mut sub,
        "subscriber on 'topic' must not receive 'anothertopic'",
    )
    .await;
    kernel.finish().await;
}

/// Publishing QoS 1 when no subscribers exist in the router succeeds with a PUBACK.
/// `pub_v5_qos` fails if the broker drops or errors on a publish with zero subscribers.
#[tokio::test]
async fn ta_083_publish_with_no_subscribers_succeeds() {
    let kernel = spawn_kernel("ta083-empty-tree", None).await;
    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-empty-pub").await;
    pub_v5_qos(&mut pub_sock, "any", 10, 1, b"nobody").await;
    kernel.finish().await;
}

/// Multiple root-level wildcard filters matching a two-level topic deliver while a non-matching filter does not.
/// `recv_pub_v5` fails if any matching wildcard misses, and `assert_no_packet` fails if the non-matching filter receives.
#[tokio::test]
async fn ta_083_multiple_root_wildcard_filters_match_two_level_topic() {
    let kernel = spawn_kernel("ta083-root-wild-multi", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta083-rwm-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta083-rwm-s2").await;
    let mut s3 = connect_v5_ok(kernel.mqtt_port, "ta083-rwm-s3").await;
    let mut s4 = connect_v5_ok(kernel.mqtt_port, "ta083-rwm-s4").await;

    sub_v5_ok(&mut s1, 1, "+/test", 0).await;
    sub_v5_ok(&mut s2, 1, "+/+", 0).await;
    sub_v5_ok(&mut s3, 1, "#", 0).await;
    sub_v5_ok(&mut s4, 1, "test/+", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-rwm-pub").await;
    let payload = b"a-test";
    pub_v5_qos(&mut pub_sock, "a/test", 10, 1, payload).await;

    recv_pub_v5(&mut s1, "a/test", payload).await;
    recv_pub_v5(&mut s2, "a/test", payload).await;
    recv_pub_v5(&mut s3, "a/test", payload).await;
    assert_no_packet(&mut s4, "subscriber on 'test/+' must not receive 'a/test'").await;

    kernel.finish().await;
}

/// A single exact subscriber receives a matching publish.
/// `recv_pub_v5` fails if the subscriber does not receive the message.
#[tokio::test]
async fn ta_083_single_exact_subscriber_receives_publish() {
    let kernel = spawn_kernel("ta083-single-exact", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-se-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-se-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"hello").await;

    recv_pub_v5(&mut sub, "topic", b"hello").await;
    kernel.finish().await;
}

/// A subscriber with MQTT 5 subscription option flags set receives a publish from another client.
/// `recv_pub_v5` fails if subscription option flags prevent delivery from another publisher.
#[tokio::test]
async fn ta_083_single_subscriber_with_v5_flags_receives_publish() {
    let kernel = spawn_kernel("ta083-single-flags", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-sf-sub").await;
    // QoS 0 + no_local (0x04) + retain_as_published (0x08).
    sub_v5_ok(&mut sub, 1, "topic", 0x0C).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-sf-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"flagged").await;

    recv_pub_v5(&mut sub, "topic", b"flagged").await;
    kernel.finish().await;
}

/// Multiple subscribers on an exact `$SYS/` topic both receive a publish to that topic.
/// `recv_pub_v5` fails if either `$SYS/` subscriber misses the message.
#[tokio::test]
async fn ta_083_multiple_subscribers_for_sys_topic_receive_publish() {
    let kernel = spawn_kernel("ta083-sys-multi", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta083-sysm-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta083-sysm-s2").await;
    sub_v5_ok(&mut s1, 1, "$SYS/topic", 0).await;
    sub_v5_ok(&mut s2, 1, "$SYS/topic", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-sysm-pub").await;
    pub_v5_qos(&mut pub_sock, "$SYS/topic", 0, 0, b"sys-msg").await;

    recv_pub_v5(&mut s1, "$SYS/topic", b"sys-msg").await;
    recv_pub_v5(&mut s2, "$SYS/topic", b"sys-msg").await;
    kernel.finish().await;
}

/// Multiple subscribers on the same exact topic both receive a matching publish.
/// `recv_pub_v5` fails if either subscriber misses the message.
#[tokio::test]
async fn ta_083_multiple_exact_subscribers_receive_publish() {
    let kernel = spawn_kernel("ta083-multi-exact", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta083-me-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta083-me-s2").await;
    sub_v5_ok(&mut s1, 1, "topic", 0).await;
    sub_v5_ok(&mut s2, 1, "topic", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-me-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"fanout").await;

    recv_pub_v5(&mut s1, "topic", b"fanout").await;
    recv_pub_v5(&mut s2, "topic", b"fanout").await;
    kernel.finish().await;
}

/// Re-subscribing with ascending QoS alongside another subscriber delivers exactly once per subscriber at QoS 2.
/// `recv_pub_v5` fails if QoS is not 2, and `assert_no_packet` fails if duplicate deliveries occur.
#[tokio::test]
async fn ta_083_resubscribe_qos_upgrade_and_second_subscriber_receive_once() {
    let kernel = spawn_kernel("ta083-qos-multi", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta083-qm-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta083-qm-s2").await;

    sub_v5_ok(&mut s1, 1, "topic", 0).await;
    sub_v5_ok(&mut s1, 2, "topic", 1).await;
    sub_v5_ok(&mut s1, 3, "topic", 2).await;
    sub_v5_ok(&mut s2, 1, "topic", 2).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-qm-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 2, b"qos2-msg").await;

    assert_eq!(recv_pub_v5(&mut s1, "topic", b"qos2-msg").await, 2);
    assert_eq!(recv_pub_v5(&mut s2, "topic", b"qos2-msg").await, 2);
    assert_no_packet(&mut s1, "s1 must receive only one delivery").await;
    assert_no_packet(&mut s2, "s2 must receive only one delivery").await;
    kernel.finish().await;
}

/// Multiple subscribers on the root multi-level wildcard `#` all receive a non-`$` publish.
/// `recv_pub_v5` fails if any `#` subscriber misses the message.
#[tokio::test]
async fn ta_083_multiple_root_hash_subscribers_all_receive() {
    let kernel = spawn_kernel("ta083-multi-hash", None).await;
    let mut s1 = connect_v5_ok(kernel.mqtt_port, "ta083-mh-s1").await;
    let mut s2 = connect_v5_ok(kernel.mqtt_port, "ta083-mh-s2").await;
    let mut s3 = connect_v5_ok(kernel.mqtt_port, "ta083-mh-s3").await;

    sub_v5_ok(&mut s1, 1, "#", 0).await;
    sub_v5_ok(&mut s2, 1, "#", 0).await;
    sub_v5_ok(&mut s3, 1, "#", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-mh-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"all").await;

    recv_pub_v5(&mut s1, "topic", b"all").await;
    recv_pub_v5(&mut s2, "topic", b"all").await;
    recv_pub_v5(&mut s3, "topic", b"all").await;
    kernel.finish().await;
}

/// A subscriber on root single-level wildcard `+` receives a single-segment publish.
/// `recv_pub_v5` fails if `+` does not match a single-level topic.
#[tokio::test]
async fn ta_083_single_level_root_plus_matches_single_segment() {
    let kernel = spawn_kernel("ta083-root-plus", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-rp-sub").await;
    sub_v5_ok(&mut sub, 1, "+", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-rp-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"one").await;

    recv_pub_v5(&mut sub, "topic", b"one").await;
    kernel.finish().await;
}

/// A subscriber on `+/#` receives a two-level publish.
/// `recv_pub_v5` fails if `+/#` does not match `topic/level`.
#[tokio::test]
async fn ta_083_plus_hash_matches_two_level_topic() {
    let kernel = spawn_kernel("ta083-plus-hash", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-ph-sub").await;
    sub_v5_ok(&mut sub, 1, "+/#", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-ph-pub").await;
    pub_v5_qos(&mut pub_sock, "topic/level", 0, 0, b"two").await;

    recv_pub_v5(&mut sub, "topic/level", b"two").await;
    kernel.finish().await;
}

/// A subscriber on root multi-level wildcard `#` receives a single-segment publish.
/// `recv_pub_v5` fails if `#` does not match `topic`.
#[tokio::test]
async fn ta_083_root_hash_matches_single_level_topic() {
    let kernel = spawn_kernel("ta083-root-hash", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-rh-sub").await;
    sub_v5_ok(&mut sub, 1, "#", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-rh-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 0, 0, b"root").await;

    recv_pub_v5(&mut sub, "topic", b"root").await;
    kernel.finish().await;
}

/// Subscribing twice to the same topic from the same client delivers only one copy per publish.
/// `assert_no_packet` fails if a duplicate delivery occurs.
#[tokio::test]
async fn ta_083_duplicate_exact_subscribe_delivers_once() {
    let kernel = spawn_kernel("ta083-dup-sub", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-ds-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    sub_v5_ok(&mut sub, 2, "topic", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-ds-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"once").await;

    recv_pub_v5(&mut sub, "topic", b"once").await;
    assert_no_packet(&mut sub, "duplicate subscribe must not deliver twice").await;
    kernel.finish().await;
}

/// Re-subscribing to the same topic with different option flags replaces the subscription and delivers once.
/// `assert_no_packet` fails if a duplicate delivery occurs.
#[tokio::test]
async fn ta_083_resubscribe_with_different_flags_delivers_once() {
    let kernel = spawn_kernel("ta083-dup-flags", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-df-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0x00).await;
    sub_v5_ok(&mut sub, 2, "topic", 0x0C).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-df-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"once-flags").await;

    recv_pub_v5(&mut sub, "topic", b"once-flags").await;
    assert_no_packet(&mut sub, "re-subscribe with flags must not deliver twice").await;
    kernel.finish().await;
}

/// Re-subscribing to the same topic with QoS 0, 1, and 2 delivers once at the latest QoS (2).
/// `assert_eq!` on QoS fails if QoS is not updated, and `assert_no_packet` fails on extra deliveries.
#[tokio::test]
async fn ta_083_resubscribe_with_different_qos_delivers_once_at_latest_qos() {
    let kernel = spawn_kernel("ta083-dup-qos", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-dq-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    sub_v5_ok(&mut sub, 2, "topic", 1).await;
    sub_v5_ok(&mut sub, 3, "topic", 2).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-dq-pub").await;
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
async fn ta_083_subscribe_then_unsubscribe_stops_delivery() {
    let kernel = spawn_kernel("ta083-add-del", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-ad-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    unsub_v5_ok(&mut sub, 2, "topic").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-ad-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"after-unsub").await;

    assert_no_packet(&mut sub, "unsubscribed client must not receive publish").await;
    kernel.finish().await;
}

/// Subscribing across multiple QoS levels on the same filter and unsubscribing once stops all deliveries.
/// `assert_no_packet` fails if any prior subscription remains active after unsubscribe.
#[tokio::test]
async fn ta_083_multi_qos_subscribe_then_unsubscribe_stops_delivery() {
    let kernel = spawn_kernel("ta083-add-del-multi", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-adm-sub").await;
    sub_v5_ok(&mut sub, 1, "topic", 0).await;
    sub_v5_ok(&mut sub, 2, "topic", 1).await;
    sub_v5_ok(&mut sub, 3, "topic", 2).await;
    unsub_v5_ok(&mut sub, 4, "topic").await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-adm-pub").await;
    pub_v5_qos(&mut pub_sock, "topic", 10, 1, b"after-unsub").await;

    assert_no_packet(&mut sub, "unsubscribed client must not receive publish").await;
    kernel.finish().await;
}

/// A subscriber on `$SYS/+` receives a publish to `$SYS/topic`.
/// `recv_pub_v5` fails if `$SYS/+` does not match `$SYS/topic`.
#[tokio::test]
async fn ta_083_sys_topic_plus_wildcard_receives_publish() {
    let kernel = spawn_kernel("ta083-sys-plus", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-sp-sub").await;
    sub_v5_ok(&mut sub, 1, "$SYS/+", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-sp-pub").await;
    pub_v5_qos(&mut pub_sock, "$SYS/topic", 0, 0, b"sys-wild").await;

    recv_pub_v5(&mut sub, "$SYS/topic", b"sys-wild").await;
    kernel.finish().await;
}

/// A subscriber on `+/+` receives a two-level publish on `topic/level`.
/// `recv_pub_v5` fails if `+/+` does not match `topic/level`.
#[tokio::test]
async fn ta_083_two_level_plus_wildcard_matches_two_level_topic() {
    let kernel = spawn_kernel("ta083-two-plus", None).await;
    let mut sub = connect_v5_ok(kernel.mqtt_port, "ta083-tp-sub").await;
    sub_v5_ok(&mut sub, 1, "+/+", 0).await;

    let mut pub_sock = connect_v5_ok(kernel.mqtt_port, "ta083-tp-pub").await;
    pub_v5_qos(&mut pub_sock, "topic/level", 0, 0, b"two-plus").await;

    recv_pub_v5(&mut sub, "topic/level", b"two-plus").await;
    kernel.finish().await;
}
