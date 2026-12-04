use super::support::*;

/// Subscribes to one MQTT 3.1.1 filter at QoS 0 and verifies SUBACK.
async fn sub_qos0(sock: &mut tokio::net::TcpStream, packet_id: u16, filter: &str) {
    send(sock, &subscribe(packet_id, &[(filter, 0)])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x90, "SUBACK arrives for {filter}");
    assert_eq!(u16::from_be_bytes([body[0], body[1]]), packet_id);
    assert_eq!(body[2], 0x00, "QoS 0 granted for {filter}");
}

/// Verifies empty shared group lookup delivers nothing and a subscribed member receives publishes.
/// When shared subscriber lookup fails, `assert_eq!(got1.payload, b"first")` fails.
#[tokio::test]
async fn ta_095_get_shared_subscriber() {
    let kernel = spawn_kernel("ta-095-sub-lookup", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta95-lkp-pub", true, 60).await);

    let mut watch_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut watch_sock, "ta95-lkp-watch", true, 60).await);
    sub_qos0(&mut watch_sock, 1, "ta95/lkp/watch").await;

    // Publish before any member joins the shared group.
    send(&mut pub_sock, &publish311("topic", 0, 0, false, b"nobody")).await;
    send(
        &mut pub_sock,
        &publish311("ta95/lkp/watch", 0, 0, false, b"alive"),
    )
    .await;
    let (head, body) = recv(&mut watch_sock).await;
    assert_eq!(head & 0xF0, 0x30);
    assert_eq!(parse_publish(head, &body).payload, b"alive");

    // Subscribe one member to the shared group and publish twice.
    let mut sh_sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sh_sub, "ta95-lkp-sub", true, 60).await);
    sub_qos0(&mut sh_sub, 2, "$share/group/topic").await;

    send(&mut pub_sock, &publish311("topic", 0, 0, false, b"first")).await;
    send(&mut pub_sock, &publish311("topic", 0, 0, false, b"second")).await;

    let (h1, b1) = recv(&mut sh_sub).await;
    assert_eq!(h1 & 0xF0, 0x30);
    let got1 = parse_publish(h1, &b1);
    assert_eq!(got1.topic, "topic");
    assert_eq!(
        got1.payload, b"first",
        "shared subscriber receives first publish"
    );

    let (h2, b2) = recv(&mut sh_sub).await;
    assert_eq!(h2 & 0xF0, 0x30);
    let got2 = parse_publish(h2, &b2);
    assert_eq!(got2.topic, "topic");
    assert_eq!(
        got2.payload, b"second",
        "shared subscriber receives second publish"
    );

    kernel.finish().await;
}

/// Verifies a persistent session stores shared subscriptions and delivers across reconnect.
/// When session restore drops shared subscriptions, `assert_eq!(got1.payload, b"after-1")` fails.
#[tokio::test]
async fn ta_095_get_shared_subscriptions() {
    let kernel = spawn_kernel("ta-095-get-subs", None).await;
    let topic = "ta95/gss/topic";
    let filter = "$share/grp/ta95/gss/topic";

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta95-gss-pub", true, 60, 0)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // Session Expiry Interval = 60s keeps the session across disconnect.
    let session_props = [17u8, 0, 0, 0, 60];
    let mut sub_sock = dial(kernel.mqtt_port).await;
    send(
        &mut sub_sock,
        &connect5_with_props("ta95-gss-client", false, 60, &session_props),
    )
    .await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(!present, "fresh session has session_present=false");
    assert_eq!(reason, 0);

    // No shared subscription is registered yet.
    send(
        &mut pub_sock,
        &publish5(topic, 1, 1, false, None, b"before"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_sock)).await;
    assert!(quiet.is_err(), "unsubscribed client receives nothing");

    // Register shared subscription and disconnect cleanly.
    send(&mut sub_sock, &subscribe_v5(1, &[(filter, 1)], 0)).await;
    let (head, body) = recv(&mut sub_sock).await;
    assert_eq!(head, 0x90);
    assert_eq!(*body.last().expect("reason code"), 0x01, "QoS 1 granted");
    send(&mut sub_sock, &[0xE0, 0x00]).await;
    drop(sub_sock);

    // Reconnect with clean_start=false and verify the shared subscription still delivers.
    let mut sub_reconn = dial(kernel.mqtt_port).await;
    send(
        &mut sub_reconn,
        &connect5_with_props("ta95-gss-client", false, 60, &session_props),
    )
    .await;
    let (head, body) = recv(&mut sub_reconn).await;
    assert_eq!(head & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&body);
    assert!(present, "persistent session is present on reconnect");
    assert_eq!(reason, 0);

    send(
        &mut pub_sock,
        &publish5(topic, 2, 1, false, None, b"after-1"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);
    send(
        &mut pub_sock,
        &publish5(topic, 3, 1, false, None, b"after-2"),
    )
    .await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head, 0x40);

    let (h1, b1) = recv(&mut sub_reconn).await;
    assert_eq!(h1 & 0xF0, 0x30);
    let got1 = parse_publish5(h1, &b1);
    assert_eq!(got1.topic, topic);
    assert_eq!(
        got1.payload, b"after-1",
        "restored session receives shared publish"
    );
    send(&mut sub_reconn, &ack(0x40, got1.packet_id)).await;

    let (h2, b2) = recv(&mut sub_reconn).await;
    assert_eq!(h2 & 0xF0, 0x30);
    let got2 = parse_publish5(h2, &b2);
    assert_eq!(got2.topic, topic);
    assert_eq!(got2.payload, b"after-2");
    send(&mut sub_reconn, &ack(0x40, got2.packet_id)).await;

    kernel.finish().await;
}

/// Verifies `$share/` prefix is stripped for shared filters while normal filters stay intact.
/// When prefix removal or normal matching fails, `assert_eq!(shared_count, 2)` or `assert_eq!(got_n.topic, "topic/a")` fails.
#[tokio::test]
async fn ta_095_remove_prefix() {
    let kernel = spawn_kernel("ta-095-rm-prefix", None).await;

    let mut s1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut s1, "ta95-rm-s1", true, 60).await);
    sub_qos0(&mut s1, 1, "$share/group/topic").await;

    let mut s2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut s2, "ta95-rm-s2", true, 60).await);
    sub_qos0(&mut s2, 1, "$share/group/topic").await;

    let mut n1 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut n1, "ta95-rm-n1", true, 60).await);
    sub_qos0(&mut n1, 1, "topic/a").await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta95-rm-pub", true, 60).await);
    send(&mut pub_sock, &publish311("topic", 0, 0, false, b"s-1")).await;
    send(&mut pub_sock, &publish311("topic", 0, 0, false, b"s-2")).await;
    send(&mut pub_sock, &publish311("topic/a", 0, 0, false, b"n-1")).await;

    let (hn, bn) = recv(&mut n1).await;
    assert_eq!(hn & 0xF0, 0x30);
    let got_n = parse_publish(hn, &bn);
    assert_eq!(got_n.topic, "topic/a");
    assert_eq!(got_n.payload, b"n-1");
    let extra_n = tokio::time::timeout(QUIET, read_mqtt_packet(&mut n1)).await;
    assert!(
        extra_n.is_err(),
        "normal subscriber receives no extra publish"
    );

    let mut shared_count = 0usize;
    for sock in [&mut s1, &mut s2] {
        while let Ok(Ok((head, body))) = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await {
            assert_eq!(head & 0xF0, 0x30);
            let msg = parse_publish(head, &body);
            assert_eq!(msg.topic, "topic");
            shared_count += 1;
        }
    }
    assert_eq!(shared_count, 2, "shared group receives two deliveries");

    kernel.finish().await;
}

/// Verifies splitting `$share/<group>/<filter>` for nested, empty, and leading-slash filters.
/// When empty filters are accepted or leading slashes are lost, `0x8F` or `assert_eq!(got3.topic, "/a")` fails.
#[tokio::test]
async fn ta_095_split_shared_subscriptions() {
    let kernel = spawn_kernel("ta-095-split", None).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta95-spl-pub", true, 60, 0)).await;
    let (head, _) = recv(&mut pub_sock).await;
    assert_eq!(head & 0xF0, 0x20);

    // 1. `$share/group/topic/a` -> group "group", filter "topic/a".
    let mut s1 = dial(kernel.mqtt_port).await;
    send(&mut s1, &connect5("ta95-spl-s1", true, 60, 0)).await;
    let (head, _) = recv(&mut s1).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut s1, &subscribe_v5(1, &[("$share/group/topic/a", 0)], 0)).await;
    let (head, body) = recv(&mut s1).await;
    assert_eq!(head, 0x90);
    assert_eq!(*body.last().expect("reason code"), 0x00);

    // 2. `$share/group/` -> empty inner filter is rejected with 0x8F.
    let mut s2 = dial(kernel.mqtt_port).await;
    send(&mut s2, &connect5("ta95-spl-s2", true, 60, 0)).await;
    let (head, _) = recv(&mut s2).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut s2, &subscribe_v5(1, &[("$share/group/", 0)], 0)).await;
    let (head, body) = recv(&mut s2).await;
    assert_eq!(head, 0x90);
    assert_eq!(
        *body.last().expect("reason code"),
        0x8F,
        "empty inner filter is rejected"
    );

    // 3. `$share/group//a` -> group "group", filter "/a".
    let mut s3 = dial(kernel.mqtt_port).await;
    send(&mut s3, &connect5("ta95-spl-s3", true, 60, 0)).await;
    let (head, _) = recv(&mut s3).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut s3, &subscribe_v5(1, &[("$share/group//a", 0)], 0)).await;
    let (head, body) = recv(&mut s3).await;
    assert_eq!(head, 0x90);
    assert_eq!(*body.last().expect("reason code"), 0x00);

    send(
        &mut pub_sock,
        &publish5("topic/a", 0, 0, false, None, b"p-topic-a"),
    )
    .await;
    let (h1, b1) = recv(&mut s1).await;
    assert_eq!(h1 & 0xF0, 0x30);
    let got1 = parse_publish5(h1, &b1);
    assert_eq!(got1.topic, "topic/a");
    assert_eq!(got1.payload, b"p-topic-a");

    send(
        &mut pub_sock,
        &publish5("/a", 0, 0, false, None, b"p-slash-a"),
    )
    .await;
    let (h3, b3) = recv(&mut s3).await;
    assert_eq!(h3 & 0xF0, 0x30);
    let got3 = parse_publish5(h3, &b3);
    assert_eq!(
        got3.topic, "/a",
        "leading slash in inner filter is preserved"
    );
    assert_eq!(got3.payload, b"p-slash-a");

    // Plain "a" must not match "/a".
    send(
        &mut pub_sock,
        &publish5("a", 0, 0, false, None, b"p-plain-a"),
    )
    .await;
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut s3)).await;
    assert!(quiet.is_err(), "plain topic does not match /a");

    kernel.finish().await;
}
