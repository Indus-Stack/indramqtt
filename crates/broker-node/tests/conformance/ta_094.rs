use super::support::*;

/// Builds an MQTT 3.1.1 UNSUBSCRIBE packet.
fn unsubscribe311(packet_id: u16, filters: &[&str]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    for filter in filters {
        rest.extend_from_slice(&mqtt_str(filter));
    }
    let mut packet = vec![0xA2];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

/// Subscribes to one filter at QoS 0 and checks SUBACK.
async fn sub_qos0(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    send(sock, &subscribe(packet_id, &[(filter, 0)])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x90, "SUBACK arrives for {filter}");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), packet_id);
    assert_eq!(body[2], 0, "QoS 0 granted for {filter}");
}

/// Unsubscribes from one filter and checks UNSUBACK.
async fn unsub_one(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    send(sock, &unsubscribe311(packet_id, &[filter])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0xB0, "UNSUBACK arrives for {filter}");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), packet_id);
}

/// Receives `count` QoS 0 publishes and returns their topics.
async fn recv_topics(sock: &mut tokio::net::TcpStream, count: usize) -> Vec<String> {
    let mut topics = Vec::with_capacity(count);
    for _ in 0..count {
        let (head, body) = recv(sock).await;
        assert_eq!(head & 0xF0, 0x30, "expected PUBLISH packet");
        let msg = parse_publish(head, &body);
        topics.push(msg.topic);
    }
    let extra = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await;
    assert!(
        extra.is_err(),
        "unexpected extra delivery after {count} publishes"
    );
    topics
}

/// Completes a QoS 2 publish from the publisher side.
async fn publish_qos2_retained(
    sock: &mut tokio::net::TcpStream,
    topic: &str,
    packet_id: u16,
    payload: &[u8],
) {
    send(sock, &publish311(topic, packet_id, 2, true, payload)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x50, "PUBREC arrives for {topic}");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), packet_id);
    send(sock, &ack(0x62, packet_id)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x70, "PUBCOMP arrives for {topic}");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), packet_id);
}

/// Verifies multi-level `#` and trailing-slash `+` wildcard edge cases.
/// When the router mishandles `a/b/c/#` or `a/b/+`, `assert_eq!(got, vec!["a/b/"])` fails.
#[tokio::test]
async fn ta_094_wildcard_edge_cases() {
    let kernel = spawn_kernel("ta-094-wild-edge", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta94-wild-pub", true, 60).await);

    let mut sub_hash = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_hash, "ta94-wild-sub1", true, 60).await);
    sub_qos0(&mut sub_hash, 1, "a/b/c/#").await;

    send(&mut pub_sock, &publish311("a/b/c", 0, 0, false, b"1")).await;
    send(&mut pub_sock, &publish311("a/b/c/d", 0, 0, false, b"2")).await;

    let mut got = recv_topics(&mut sub_hash, 2).await;
    got.sort();
    assert_eq!(got, vec!["a/b/c", "a/b/c/d"]);

    unsub_one(&mut sub_hash, 2, "a/b/c/#").await;

    let mut sub_all = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_all, "ta94-wild-all", true, 60).await);
    sub_qos0(&mut sub_all, 1, "#").await;

    let mut sub_plus = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_plus, "ta94-wild-plus", true, 60).await);
    sub_qos0(&mut sub_plus, 1, "a/b/+").await;

    send(&mut pub_sock, &publish311("a/b/", 0, 0, false, b"3")).await;
    send(&mut pub_sock, &publish311("a/b", 0, 0, false, b"4")).await;

    let mut all_got = recv_topics(&mut sub_all, 2).await;
    all_got.sort();
    assert_eq!(all_got, vec!["a/b", "a/b/"]);

    let plus_got = recv_topics(&mut sub_plus, 1).await;
    assert_eq!(plus_got, vec!["a/b/"]);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_hash)).await;
    assert!(
        quiet.is_err(),
        "unsubscribed client receives no further messages"
    );

    kernel.finish().await;
}

/// Verifies that subscribing to `#` delivers all stored retained topics.
/// When a retained topic is missing, `assert_eq!(topics, expected)` fails.
#[tokio::test]
async fn ta_094_retained_get_all_topics() {
    let kernel = spawn_kernel("ta-094-ret-all", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta94-ret-all-pub", true, 60).await);

    send(
        &mut pub_sock,
        &publish311("topic/0", 0, 0, true, &[1, 2, 3]),
    )
    .await;
    send(
        &mut pub_sock,
        &publish311("topic/1", 1, 1, true, &[1, 2, 3]),
    )
    .await;
    let (head, body) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40, "PUBACK arrives for topic/1");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), 1);
    publish_qos2_retained(&mut pub_sock, "topic/2", 2, &[1, 2, 3]).await;
    send(&mut pub_sock, &publish311("topic", 0, 0, true, &[1, 2, 3])).await;

    let mut sub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_sock, "ta94-ret-all-sub", true, 60).await);
    sub_qos0(&mut sub_sock, 1, "#").await;

    let mut topics = recv_topics(&mut sub_sock, 4).await;
    topics.sort();
    assert_eq!(topics, vec!["topic", "topic/0", "topic/1", "topic/2"]);

    kernel.finish().await;
}

/// Verifies that publishing retained messages to the same topic replaces the stored payload.
/// When the old payload remains, `assert_eq!(msg.payload, b"message4")` fails.
#[tokio::test]
async fn ta_094_retained_replace_same_topic() {
    let kernel = spawn_kernel("ta-094-ret-rep", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta94-ret-rep-pub", true, 60).await);

    for (idx, payload) in [
        (1u16, b"message1".as_slice()),
        (2, b"message2"),
        (3, b"message3"),
        (4, b"message4"),
    ] {
        send(&mut pub_sock, &publish311("topic", idx, 1, true, payload)).await;
        let (head, body) = recv(&mut pub_sock).await;
        assert_eq!(head, 0x40, "PUBACK arrives for publish {idx}");
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), idx);
    }

    let mut sub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_sock, "ta94-ret-rep-sub", true, 60).await);
    sub_qos0(&mut sub_sock, 1, "topic").await;

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30, "retained PUBLISH arrives");
    let msg = parse_publish(head, &body);
    assert!(msg.retain, "retained flag is set");
    assert_eq!(msg.topic, "topic");
    assert_eq!(msg.payload, b"message4");

    let extra = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(extra.is_err(), "only the latest retained message arrives");

    kernel.finish().await;
}

/// Verifies `$share/group/topic/subtopic` load-balances while `topic/subtopic` fans out.
/// When shared subscriptions fan out or normal subscriptions load-balance, the counts fail.
#[tokio::test]
async fn ta_094_check_for_shared_subscription() {
    let kernel = spawn_kernel("ta-094-chk-share", None).await;

    let mut s1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut s1, "ta94-sh-1", true, 60).await);
    sub_qos0(&mut s1, 1, "$share/group/topic/subtopic").await;

    let mut s2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut s2, "ta94-sh-2", true, 60).await);
    sub_qos0(&mut s2, 1, "$share/group/topic/subtopic").await;

    let mut n1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut n1, "ta94-norm-1", true, 60).await);
    sub_qos0(&mut n1, 1, "topic/subtopic").await;

    let mut n2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut n2, "ta94-norm-2", true, 60).await);
    sub_qos0(&mut n2, 1, "topic/subtopic").await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta94-sh-pub", true, 60).await);
    send(
        &mut pub_sock,
        &publish311("topic/subtopic", 0, 0, false, b"one"),
    )
    .await;
    send(
        &mut pub_sock,
        &publish311("topic/subtopic", 0, 0, false, b"two"),
    )
    .await;

    // Normal subscribers each receive both publishes.
    assert_eq!(
        recv_topics(&mut n1, 2).await,
        vec!["topic/subtopic", "topic/subtopic"]
    );
    assert_eq!(
        recv_topics(&mut n2, 2).await,
        vec!["topic/subtopic", "topic/subtopic"]
    );

    // Shared subscribers split the two publishes across the group.
    let mut shared_count = 0usize;
    for sock in [&mut s1, &mut s2] {
        while let Ok(Ok((head, body))) = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await {
            assert_eq!(head & 0xF0, 0x30);
            let msg = parse_publish(head, &body);
            assert_eq!(msg.topic, "topic/subtopic");
            shared_count += 1;
        }
    }
    assert_eq!(
        shared_count, 2,
        "shared group receives two deliveries total"
    );

    kernel.finish().await;
}

/// Verifies `share/group1/topic/2` without `$` is a normal subscription with MQTT 5 options.
/// When `no_local`, `retain_as_published`, `retain_handling`, or `sub_id` fails, its assertion fails.
#[tokio::test]
async fn ta_094_create_subscription_non_shared() {
    let kernel = spawn_kernel("ta-094-nonshare-opt", None).await;
    let topic = "share/group1/topic/2";

    // Store a retained message before subscribing to verify retain_handling=2.
    let mut pub_b = dial(kernel.mqtt_port).await;
    send(&mut pub_b, &connect5("ta94-ns-pub-b", true, 60, 0)).await;
    let (head, _) = recv(&mut pub_b).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut pub_b, &publish5(topic, 1, 1, true, None, b"initial")).await;
    let (head, _) = recv(&mut pub_b).await;
    assert_eq!(head, 0x40);

    // Subscribe with QoS 1 | no_local (0x04) | retain_as_published (0x08) | retain_handling=2 (0x20).
    let mut sub_a = dial(kernel.mqtt_port).await;
    send(&mut sub_a, &connect5("ta94-ns-sub-a", true, 60, 0)).await;
    let (head, _) = recv(&mut sub_a).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub_a, &subscribe_v5(1, &[(topic, 0x2D)], 1)).await;
    let (head, body) = recv(&mut sub_a).await;
    assert_eq!(head, 0x90, "SUBACK arrives");
    assert_eq!(*body.last().expect("reason code"), 0x01, "QoS 1 granted");

    // retain_handling=2 suppresses the stored retained message on subscribe.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_a)).await;
    assert!(quiet.is_err(), "retain_handling=2 must not send retained");

    // no_local=true suppresses sub_a's own publish.
    send(&mut sub_a, &publish5(topic, 2, 1, true, None, b"self-pub")).await;
    let (head, _) = recv(&mut sub_a).await;
    assert_eq!(head, 0x40, "PUBACK arrives for self-publish");
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_a)).await;
    assert!(quiet.is_err(), "no_local=true must suppress self delivery");

    // Another client's retained publish arrives with QoS 1, retain=true, and sub_id=1.
    send(&mut pub_b, &publish5(topic, 2, 1, true, None, b"from-b")).await;
    let (head, _) = recv(&mut pub_b).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_a).await;
    assert_eq!(head & 0xF0, 0x30, "PUBLISH arrives for sub_a");
    assert_eq!((head >> 1) & 0x03, 1, "QoS 1 preserved");
    assert_ne!(head & 0x01, 0, "retain_as_published=true preserves retain");
    let got = parse_publish5(head, &body);
    assert_eq!(got.topic, topic);
    assert_eq!(got.sub_id, 1, "sub_id=1 preserved");
    assert_eq!(got.payload, b"from-b");

    kernel.finish().await;
}

/// Verifies `$share/group1/topic/1` honours MQTT 5 options and disconnects on `no_local=true`.
/// When `0x82`, `retain_as_published`, `retain_handling`, or `sub_id` fails, its assertion fails.
#[tokio::test]
async fn ta_094_create_subscription_shared() {
    let kernel = spawn_kernel("ta-094-share-opt", None).await;
    let filter = "$share/group1/topic/1";
    let topic = "topic/1";

    // Store a retained message before subscribing to verify shared subscriptions receive no retained.
    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta94-sh-opt-pub", true, 60, 0)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    send(
        &mut pub_sock,
        &publish5(topic, 1, 1, true, None, b"initial"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let mut bad_sub = dial(kernel.mqtt_port).await;
    send(&mut bad_sub, &connect5("ta94-sh-opt-bad", true, 60, 0)).await;
    let (head, _) = recv(&mut bad_sub).await;
    assert_eq!(head & 0xF0, 0x20);

    // MQTT 5 [MQTT-3.8.3-4] forbids no_local=true (0x04) on shared subscriptions: DISCONNECT 0x82.
    send(&mut bad_sub, &subscribe_v5(1, &[(filter, 0x2D)], 1)).await;
    let (head, body) = recv(&mut bad_sub).await;
    assert_eq!(head, 0xE0, "no_local=true on shared sends DISCONNECT");
    assert_eq!(
        body.first().copied(),
        Some(0x82),
        "no_local=true on shared subscription returns Protocol Error 0x82"
    );
    drop(bad_sub);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(&mut sub_sock, &connect5("ta94-sh-opt-sub", true, 60, 0)).await;
    let (head, _) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // Subscribe with QoS 1 | retain_as_published (0x08) | retain_handling=2 (0x20).
    send(&mut sub_sock, &subscribe_v5(2, &[(filter, 0x29)], 1)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90, "SUBACK arrives");
    assert_eq!(*body.last().expect("reason code"), 0x01, "QoS 1 granted");

    // retain_handling=2 suppresses the stored retained message on subscribe.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(quiet.is_err(), "retain_handling=2 must not send retained");

    // Retained publish arrives with QoS 1, retain=true, and sub_id=1.
    send(
        &mut pub_sock,
        &publish5(topic, 2, 1, true, None, b"shared-msg"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x30, "PUBLISH arrives for shared subscriber");
    assert_eq!((head >> 1) & 0x03, 1, "QoS 1 preserved");
    assert_ne!(head & 0x01, 0, "retain_as_published=true preserves retain");
    let got = parse_publish5(head, &body);
    assert_eq!(got.topic, topic);
    assert_eq!(got.sub_id, 1, "sub_id=1 preserved");
    assert_eq!(got.payload, b"shared-msg");

    kernel.finish().await;
}
