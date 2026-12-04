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

/// Subscribes to one filter at QoS 0 and verifies SUBACK.
async fn sub_qos0(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    send(sock, &subscribe(packet_id, &[(filter, 0)])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x90, "SUBACK arrives for {filter}");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), packet_id);
    assert_eq!(body[2], 0, "QoS 0 granted for {filter}");
}

/// Unsubscribes from one filter and verifies UNSUBACK.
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

/// Verifies exact and wildcard topic matching across single-level and multi-level filters.
/// When the router drops a wildcard match, `assert_eq!(got, expected)` fails.
#[tokio::test]
async fn ta_093_topic_tree_add_and_wildcard_matching() {
    let kernel = spawn_kernel("ta-093-add-get", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta93-add-pub", true, 60).await);

    let filters = [
        ("sub-slash", "/"),
        ("sub-plus", "+"),
        ("sub-hash", "#"),
        ("sub-plus-a", "+/a"),
        ("sub-plus-plus", "+/+"),
        ("sub-topic", "topic"),
        ("sub-topic-plus", "topic/+"),
        ("sub-topic-a-a", "topic/a/a"),
        ("sub-topic-pluses", "topic/+/+"),
        ("sub-deep-plus", "topic/a/a/a/a/+"),
    ];
    let mut subs = Vec::with_capacity(filters.len());
    for (id, filter) in &filters {
        let mut sock = dial(kernel.mqtt_port).await;
        assert!(!connect_client(&mut sock, id, true, 60).await);
        sub_qos0(&mut sock, 1, filter).await;
        subs.push(sock);
    }

    let published = [
        "topic/a",
        "topic/b",
        "topic",
        "/",
        "topic/a/a",
        "topic/a/a/a/a/a",
        "topic/a/a/a/a/b",
    ];
    for topic in published {
        send(&mut pub_sock, &publish311(topic, 0, 0, false, b"v")).await;
    }

    let expected: [&[&str]; 10] = [
        &["/"],
        &["topic"],
        &[
            "topic/a",
            "topic/b",
            "topic",
            "/",
            "topic/a/a",
            "topic/a/a/a/a/a",
            "topic/a/a/a/a/b",
        ],
        &["topic/a"],
        &["topic/a", "topic/b", "/"],
        &["topic"],
        &["topic/a", "topic/b"],
        &["topic/a/a"],
        &["topic/a/a"],
        &["topic/a/a/a/a/a", "topic/a/a/a/a/b"],
    ];

    for ((sock, (id, filter)), exp) in subs.iter_mut().zip(filters.iter()).zip(expected.iter()) {
        let got = recv_topics(sock, exp.len()).await;
        let exp_vec: Vec<String> = exp.iter().map(|s| (*s).to_string()).collect();
        assert_eq!(got, exp_vec, "matched topics for {id} ({filter})");
    }

    kernel.finish().await;
}

/// Verifies removing subscriptions preserves sibling and child subscriptions.
/// When unsubscribe removes a sibling or child, `assert_eq!(got, expected)` fails.
#[tokio::test]
async fn ta_093_topic_tree_remove_preserves_siblings_and_children() {
    let kernel = spawn_kernel("ta-093-remove", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta93-rem-pub", true, 60).await);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_sock, "ta93-rem-sub", true, 60).await);

    // Removing from an empty tree succeeds cleanly.
    unsub_one(&mut sub_sock, 1, "topic").await;
    unsub_one(&mut sub_sock, 2, "topic/a").await;

    sub_qos0(&mut sub_sock, 3, "topic/a").await;
    unsub_one(&mut sub_sock, 4, "topic/a").await;
    send(&mut pub_sock, &publish311("topic/a", 0, 0, false, b"1")).await;
    assert!(
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock))
            .await
            .is_err(),
        "unsubscribed topic/a receives no message"
    );

    sub_qos0(&mut sub_sock, 5, "topic/a").await;
    sub_qos0(&mut sub_sock, 6, "topic/b").await;
    unsub_one(&mut sub_sock, 7, "topic/a").await;
    send(&mut pub_sock, &publish311("topic/a", 0, 0, false, b"2")).await;
    send(&mut pub_sock, &publish311("topic/b", 0, 0, false, b"3")).await;
    let got = recv_topics(&mut sub_sock, 1).await;
    assert_eq!(got, vec!["topic/b"]);
    unsub_one(&mut sub_sock, 8, "topic/b").await;

    sub_qos0(&mut sub_sock, 9, "topic").await;
    unsub_one(&mut sub_sock, 10, "topic/a").await;
    send(&mut pub_sock, &publish311("topic", 0, 0, false, b"4")).await;
    let got = recv_topics(&mut sub_sock, 1).await;
    assert_eq!(got, vec!["topic"]);
    unsub_one(&mut sub_sock, 11, "topic").await;

    sub_qos0(&mut sub_sock, 12, "topic/a/a").await;
    sub_qos0(&mut sub_sock, 13, "topic/b").await;
    sub_qos0(&mut sub_sock, 14, "topic/b/a").await;
    unsub_one(&mut sub_sock, 15, "topic/b").await;

    send(&mut pub_sock, &publish311("topic/a/a", 0, 0, false, b"5")).await;
    send(&mut pub_sock, &publish311("topic/b", 0, 0, false, b"6")).await;
    send(&mut pub_sock, &publish311("topic/b/a", 0, 0, false, b"7")).await;
    let got = recv_topics(&mut sub_sock, 2).await;
    assert_eq!(got, vec!["topic/a/a", "topic/b/a"]);

    kernel.finish().await;
}

/// Verifies unsubscribing absent parent or sibling topics keeps existing subscriptions.
/// When removing an absent topic drops a real subscription, `assert_eq!(got, expected)` fails.
#[tokio::test]
async fn ta_093_topic_tree_remove_nonexistent_preserves_existing() {
    let kernel = spawn_kernel("ta-093-rem-edge1", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta93-e1-pub", true, 60).await);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_sock, "ta93-e1-sub", true, 60).await);

    sub_qos0(&mut sub_sock, 1, "topic/a/a").await;
    unsub_one(&mut sub_sock, 2, "topic").await;
    send(&mut pub_sock, &publish311("topic/a/a", 0, 0, false, b"1")).await;
    assert_eq!(recv_topics(&mut sub_sock, 1).await, vec!["topic/a/a"]);

    unsub_one(&mut sub_sock, 3, "topic/a/b").await;
    send(&mut pub_sock, &publish311("topic/a/a", 0, 0, false, b"2")).await;
    assert_eq!(recv_topics(&mut sub_sock, 1).await, vec!["topic/a/a"]);

    sub_qos0(&mut sub_sock, 4, "topic/a/c").await;
    unsub_one(&mut sub_sock, 5, "topic/a/b").await;
    send(&mut pub_sock, &publish311("topic/a/a", 0, 0, false, b"3")).await;
    send(&mut pub_sock, &publish311("topic/a/c", 0, 0, false, b"4")).await;
    assert_eq!(
        recv_topics(&mut sub_sock, 2).await,
        vec!["topic/a/a", "topic/a/c"]
    );

    kernel.finish().await;
}

/// Verifies removing deep leaf and sibling branch topics preserves remaining paths.
/// When branch cleanup drops a sibling or parent, `assert_eq!(got, expected)` fails.
#[tokio::test]
async fn ta_093_topic_tree_remove_leaf_and_branch_edge_cases() {
    let kernel = spawn_kernel("ta-093-rem-edge2", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta93-e2-pub", true, 60).await);

    let mut sub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub_sock, "ta93-e2-sub", true, 60).await);

    sub_qos0(&mut sub_sock, 1, "topic/a").await;
    sub_qos0(&mut sub_sock, 2, "topic/a/b").await;
    sub_qos0(&mut sub_sock, 3, "topic/a/b/c").await;
    unsub_one(&mut sub_sock, 4, "topic/a/b/c").await;

    for topic in ["topic/a", "topic/a/b", "topic/a/b/c"] {
        send(&mut pub_sock, &publish311(topic, 0, 0, false, b"1")).await;
    }
    assert_eq!(
        recv_topics(&mut sub_sock, 2).await,
        vec!["topic/a", "topic/a/b"]
    );

    sub_qos0(&mut sub_sock, 5, "topic/a/b/c").await;
    sub_qos0(&mut sub_sock, 6, "topic/a/d/c").await;
    unsub_one(&mut sub_sock, 7, "topic/a/b/c").await;

    for topic in ["topic/a", "topic/a/b", "topic/a/b/c", "topic/a/d/c"] {
        send(&mut pub_sock, &publish311(topic, 0, 0, false, b"2")).await;
    }
    assert_eq!(
        recv_topics(&mut sub_sock, 3).await,
        vec!["topic/a", "topic/a/b", "topic/a/d/c"]
    );

    sub_qos0(&mut sub_sock, 8, "topic/a/b/c").await;
    unsub_one(&mut sub_sock, 9, "topic/a/d/c").await;

    for topic in ["topic/a", "topic/a/b", "topic/a/b/c", "topic/a/d/c"] {
        send(&mut pub_sock, &publish311(topic, 0, 0, false, b"3")).await;
    }
    assert_eq!(
        recv_topics(&mut sub_sock, 3).await,
        vec!["topic/a", "topic/a/b", "topic/a/b/c"]
    );

    kernel.finish().await;
}

/// Verifies that TLS ClientHello bytes sent to the plain TCP listener close the socket.
/// When the plain listener accepts or hangs on TLS bytes, `assert!(reply.is_err())` fails.
#[tokio::test]
async fn ta_093_tls_client_hello_on_plain_tcp_refused() {
    let kernel = spawn_kernel("ta-093-non-ssl", None).await;

    let mut tls_sock = dial(kernel.mqtt_port).await;
    let tls_client_hello = [0x16, 0x03, 0x03, 0x00, 0x05, 0x01, 0x00, 0x00, 0x01, 0x00];
    send(&mut tls_sock, &tls_client_hello).await;

    let reply = tokio::time::timeout(STEP, read_mqtt_packet(&mut tls_sock))
        .await
        .expect("broker closes plain socket on TLS bytes in time");
    assert!(
        reply.is_err(),
        "plain TCP listener must close socket on TLS handshake bytes"
    );

    let mut ok_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut ok_sock, "ta93-plain-ok", true, 60).await);

    kernel.finish().await;
}
