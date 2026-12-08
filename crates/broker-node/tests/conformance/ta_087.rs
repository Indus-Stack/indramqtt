use super::support::*;
use std::collections::HashSet;
use std::time::Duration;

async fn connect_v5_ok(port: u16, client_id: &str, clean: bool) -> (tokio::net::TcpStream, bool) {
    let mut sock = dial(port).await;
    send(&mut sock, &connect5(client_id, clean, 60, 0)).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNACK fixed header for {client_id}");
    let (present, reason, _) = parse_connack5(&body);
    assert_eq!(reason, 0, "CONNECT v5 accepted for {client_id}");
    (sock, present)
}

async fn connect_v311_ok(port: u16, client_id: &str, clean: bool) -> tokio::net::TcpStream {
    let mut sock = dial(port).await;
    let _ = connect_client(&mut sock, client_id, clean, 60).await;
    sock
}

fn subscribe_v5_rh1(packet_id: u16, subs: &[(&str, u8)]) -> Vec<u8> {
    let mut rest = Vec::new();
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.push(0x00);
    for (topic, qos) in subs {
        rest.extend_from_slice(&mqtt_str(topic));
        rest.push((qos & 0x03) | 0x10);
    }
    let mut packet = vec![0x82];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

fn unsubscribe_v311(packet_id: u16, filters: &[&str]) -> Vec<u8> {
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

async fn sub_v5_ok(sock: &mut tokio::net::TcpStream, packet_id: u16, topic: &str, qos: u8) {
    send(sock, &subscribe_v5(packet_id, &[(topic, qos)], 0)).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x90, "SUBACK fixed header for {topic}");
    assert_eq!(&body[..2], &packet_id.to_be_bytes());
    assert_eq!(body[2], 0x00, "SUBACK property length");
    assert_eq!(body[3], qos, "SUBACK granted QoS for {topic}");
}

async fn sub_v5_rh1_ok(sock: &mut tokio::net::TcpStream, packet_id: u16, topic: &str, qos: u8) {
    send(sock, &subscribe_v5_rh1(packet_id, &[(topic, qos)])).await;
    let (head, body) = recv(sock).await;
    assert_eq!(head, 0x90, "SUBACK fixed header for {topic}");
    assert_eq!(&body[..2], &packet_id.to_be_bytes());
    assert_eq!(body[2], 0x00, "SUBACK property length");
    assert_eq!(body[3], qos, "SUBACK granted QoS for {topic}");
}

async fn pub_v5_qos(
    sock: &mut tokio::net::TcpStream,
    topic: &str,
    packet_id: u16,
    qos: u8,
    retain: bool,
    payload: &[u8],
) {
    send(
        sock,
        &publish5(topic, packet_id, qos, retain, None, payload),
    )
    .await;
    if qos == 1 {
        let (head, body) = recv(sock).await;
        assert_eq!(head, 0x40, "PUBACK expected for {topic}");
        assert_eq!(&body[..2], &packet_id.to_be_bytes());
    } else if qos == 2 {
        let (head, body) = recv(sock).await;
        assert_eq!(head, 0x50, "PUBREC expected for {topic}");
        assert_eq!(&body[..2], &packet_id.to_be_bytes());
        send(sock, &ack(0x62, packet_id)).await;
        let (head, body) = recv(sock).await;
        assert_eq!(head, 0x70, "PUBCOMP expected for {topic}");
        assert_eq!(&body[..2], &packet_id.to_be_bytes());
    }
}

async fn recv_pub_v5(
    sock: &mut tokio::net::TcpStream,
    expected_topic: &str,
    expected_payload: &[u8],
) -> u8 {
    let (head, body) = recv(sock).await;
    assert_eq!(head & 0xF0, 0x30, "PUBLISH packet expected");
    let qos = (head >> 1) & 0x03;
    let parsed = parse_publish5(head, &body);
    assert_eq!(parsed.topic, expected_topic);
    assert_eq!(parsed.payload, expected_payload);
    if qos == 1 {
        send(sock, &ack(0x40, parsed.packet_id)).await;
    } else if qos == 2 {
        send(sock, &ack(0x50, parsed.packet_id)).await;
        let (rel_head, rel_body) = recv(sock).await;
        assert_eq!(rel_head, 0x62, "PUBREL expected for QoS 2 delivery");
        assert_eq!(&rel_body[..2], &parsed.packet_id.to_be_bytes());
        send(sock, &ack(0x70, parsed.packet_id)).await;
    }
    qos
}

async fn recv_retained_topics_v5(sock: &mut tokio::net::TcpStream, expected: &[&str]) {
    let mut got = HashSet::new();
    for _ in 0..expected.len() {
        let (head, body) = recv(sock).await;
        assert_eq!(head & 0xF0, 0x30, "retained PUBLISH packet expected");
        let qos = (head >> 1) & 0x03;
        let parsed = parse_publish5(head, &body);
        if qos == 1 {
            send(sock, &ack(0x40, parsed.packet_id)).await;
        } else if qos == 2 {
            send(sock, &ack(0x50, parsed.packet_id)).await;
            let (rel_head, rel_body) = recv(sock).await;
            assert_eq!(rel_head, 0x62, "PUBREL expected for retained QoS 2");
            assert_eq!(&rel_body[..2], &parsed.packet_id.to_be_bytes());
            send(sock, &ack(0x70, parsed.packet_id)).await;
        }
        got.insert(parsed.topic);
    }
    let want: HashSet<String> = expected.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(got, want, "retained topics delivered match expected set");
    assert_no_packet(sock, "no extra retained publish expected").await;
}

async fn assert_no_packet(sock: &mut tokio::net::TcpStream, msg: &str) {
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(sock)).await;
    assert!(quiet.is_err(), "{msg}");
}

async fn restart_kernel(kernel: &mut Kernel) {
    let _ = kernel.child.kill().await;
    let _ = kernel.child.wait().await;
    let child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&kernel.config_dir)
        .arg("--allow-anonymous")
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("respawn real kernel");
    kernel.child = child;
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let deadline = std::time::Instant::now() + BOOT;
    loop {
        let up = tokio::time::timeout(
            Duration::from_secs(2),
            http.get(format!("{base}/healthz")).send(),
        )
        .await;
        if let Ok(Ok(res)) = up {
            if let Ok(text) = res.text().await {
                if text == "OK"
                    && tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
                        .await
                        .is_ok()
                {
                    return;
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "restarted kernel never became ready"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Multiple subscribers mixing middle single-level wildcard (`a/+/test`) and exact (`a/b/test`)
/// all receive a matching publish to `a/b/test`.
#[tokio::test]
async fn ta_087_plus_wildcard_middle_edge_case() {
    let kernel = spawn_kernel("ta087-plus-mid", None).await;
    let (mut s1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pm-s1", true).await;
    let (mut s2, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pm-s2", true).await;
    let (mut s3, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pm-s3", true).await;

    sub_v5_ok(&mut s1, 1, "a/+/test", 0).await;
    sub_v5_ok(&mut s2, 1, "a/b/test", 0).await;
    sub_v5_ok(&mut s3, 1, "a/+/test", 0).await;

    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pm-pub", true).await;
    pub_v5_qos(&mut pub_sock, "a/b/test", 0, 0, false, b"mid-wild").await;

    assert_eq!(recv_pub_v5(&mut s1, "a/b/test", b"mid-wild").await, 0);
    assert_eq!(recv_pub_v5(&mut s2, "a/b/test", b"mid-wild").await, 0);
    assert_eq!(recv_pub_v5(&mut s3, "a/b/test", b"mid-wild").await, 0);
    kernel.finish().await;
}

/// Multiple subscribers mixing trailing single-level wildcard (`a/test/+`) and exact (`a/test/b`)
/// all receive a matching publish to `a/test/b`.
#[tokio::test]
async fn ta_087_plus_wildcard_ending_edge_case() {
    let kernel = spawn_kernel("ta087-plus-end", None).await;
    let (mut s1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pe-s1", true).await;
    let (mut s2, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pe-s2", true).await;
    let (mut s3, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pe-s3", true).await;

    sub_v5_ok(&mut s1, 1, "a/test/+", 0).await;
    sub_v5_ok(&mut s2, 1, "a/test/b", 0).await;
    sub_v5_ok(&mut s3, 1, "a/test/+", 0).await;

    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-pe-pub", true).await;
    pub_v5_qos(&mut pub_sock, "a/test/b", 0, 0, false, b"end-wild").await;

    assert_eq!(recv_pub_v5(&mut s1, "a/test/b", b"end-wild").await, 0);
    assert_eq!(recv_pub_v5(&mut s2, "a/test/b", b"end-wild").await, 0);
    assert_eq!(recv_pub_v5(&mut s3, "a/test/b", b"end-wild").await, 0);
    kernel.finish().await;
}

/// Subscribing to `a/b` and `#` then unsubscribing from `#` preserves the exact `a/b`
/// subscription while stopping delivery on other topics.
#[tokio::test]
async fn ta_087_remove_wildcard_preserves_exact_subscription() {
    let kernel = spawn_kernel("ta087-rem-wild", None).await;
    let (mut sub, _) = connect_v5_ok(kernel.mqtt_port, "ta087-rw-sub", true).await;
    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-rw-pub", true).await;

    sub_v5_ok(&mut sub, 1, "a/b", 2).await;
    pub_v5_qos(&mut pub_sock, "a/b", 1, 1, false, b"before-wild").await;
    assert_eq!(recv_pub_v5(&mut sub, "a/b", b"before-wild").await, 1);

    sub_v5_ok(&mut sub, 2, "#", 2).await;
    pub_v5_qos(&mut pub_sock, "a/b", 2, 1, false, b"with-wild").await;
    assert_eq!(recv_pub_v5(&mut sub, "a/b", b"with-wild").await, 1);

    send(&mut sub, &unsubscribe_v5(3, &["#"])).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xB0);
    assert_eq!(&body[..2], &3u16.to_be_bytes());
    assert_eq!(body[2], 0x00);
    assert_eq!(body[3], 0x00);

    pub_v5_qos(&mut pub_sock, "a/c", 3, 1, false, b"other-topic").await;
    assert_no_packet(&mut sub, "unsubscribed '#' must not deliver a/c").await;

    pub_v5_qos(&mut pub_sock, "a/b", 4, 2, false, b"after-rem-wild").await;
    assert_eq!(recv_pub_v5(&mut sub, "a/b", b"after-rem-wild").await, 2);
    kernel.finish().await;
}

/// Removing one client's subscription and upgrading a remaining client's QoS on `a/b`
/// delivers only to the remaining client at the upgraded QoS.
#[tokio::test]
async fn ta_087_topic_overwritten_by_resubscribe_qos() {
    let kernel = spawn_kernel("ta087-overwrite", None).await;
    let (mut c1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ow-c1", true).await;
    let (mut c2, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ow-c2", true).await;

    sub_v5_ok(&mut c1, 1, "a/b", 2).await;
    sub_v5_ok(&mut c2, 1, "a/b", 1).await;

    send(&mut c1, &unsubscribe_v5(2, &["a/b"])).await;
    let (head, body) = recv(&mut c1).await;
    assert_eq!(head, 0xB0);
    assert_eq!(body[3], 0x00);

    sub_v5_ok(&mut c2, 2, "a/b", 2).await;

    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ow-pub", true).await;
    pub_v5_qos(&mut pub_sock, "a/b", 1, 2, false, b"upgraded-qos2").await;

    assert_eq!(recv_pub_v5(&mut c2, "a/b", b"upgraded-qos2").await, 2);
    assert_no_packet(&mut c1, "unsubscribed client1 must not receive").await;
    kernel.finish().await;
}

/// Retain-handling 1 delivers retained messages on first `#` subscription for each client
/// and suppresses retained replay when `#` already exists for that client.
#[tokio::test]
async fn ta_087_existing_root_wildcard_suppresses_retained() {
    let kernel = spawn_kernel("ta087-ex-root", None).await;
    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-er-pub", true).await;
    pub_v5_qos(&mut pub_sock, "root/t1", 1, 1, true, b"r1").await;

    let (mut c1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-er-c1", true).await;
    let (mut c2, _) = connect_v5_ok(kernel.mqtt_port, "ta087-er-c2", true).await;

    sub_v5_rh1_ok(&mut c1, 1, "#", 2).await;
    recv_retained_topics_v5(&mut c1, &["root/t1"]).await;

    sub_v5_rh1_ok(&mut c2, 1, "#", 2).await;
    recv_retained_topics_v5(&mut c2, &["root/t1"]).await;

    sub_v5_rh1_ok(&mut c2, 2, "#", 2).await;
    assert_no_packet(&mut c2, "existing '#' for c2 suppresses retained").await;

    sub_v5_rh1_ok(&mut c1, 2, "#", 2).await;
    assert_no_packet(&mut c1, "existing '#' for c1 suppresses retained").await;
    kernel.finish().await;
}

/// Retain-handling 1 treats existing multi-level wildcards (`a/#`, `topic/#`) as existing
/// per client while treating narrower exact filters (`a/b`, `a`, `a/`) as distinct new filters.
#[tokio::test]
async fn ta_087_existing_multi_wildcard_suppresses_retained() {
    let kernel = spawn_kernel("ta087-ex-wild", None).await;
    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ew-pub", true).await;
    pub_v5_qos(&mut pub_sock, "a/b", 1, 1, true, b"v-ab").await;
    pub_v5_qos(&mut pub_sock, "a", 2, 1, true, b"v-a").await;
    pub_v5_qos(&mut pub_sock, "a/", 3, 1, true, b"v-as").await;
    pub_v5_qos(&mut pub_sock, "topic/x", 4, 1, true, b"v-tx").await;

    let (mut c1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ew-c1", true).await;
    let (mut c2, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ew-c2", true).await;

    sub_v5_rh1_ok(&mut c1, 1, "a/#", 2).await;
    recv_retained_topics_v5(&mut c1, &["a/b", "a", "a/"]).await;

    sub_v5_rh1_ok(&mut c2, 1, "topic/#", 2).await;
    recv_retained_topics_v5(&mut c2, &["topic/x"]).await;

    sub_v5_rh1_ok(&mut c2, 2, "topic/#", 2).await;
    assert_no_packet(&mut c2, "existing topic/# suppresses retained").await;

    sub_v5_rh1_ok(&mut c2, 3, "a/#", 2).await;
    recv_retained_topics_v5(&mut c2, &["a/b", "a", "a/"]).await;

    sub_v5_rh1_ok(&mut c1, 2, "a/#", 2).await;
    assert_no_packet(&mut c1, "existing a/# suppresses retained").await;

    sub_v5_rh1_ok(&mut c1, 3, "a/b", 2).await;
    recv_retained_topics_v5(&mut c1, &["a/b"]).await;

    sub_v5_rh1_ok(&mut c1, 4, "a", 2).await;
    recv_retained_topics_v5(&mut c1, &["a"]).await;

    sub_v5_rh1_ok(&mut c1, 5, "a/", 2).await;
    recv_retained_topics_v5(&mut c1, &["a/"]).await;
    kernel.finish().await;
}

/// Retain-handling 1 tracks `+` wildcard subscriptions (`+/a`, `topic/+/a`, `topic/+/b`)
/// independently per client and filter.
#[tokio::test]
async fn ta_087_existing_plus_wildcard_suppresses_retained() {
    let kernel = spawn_kernel("ta087-ex-plus", None).await;
    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ep-pub", true).await;
    pub_v5_qos(&mut pub_sock, "b/a", 1, 1, true, b"ba").await;
    pub_v5_qos(&mut pub_sock, "topic/x/a", 2, 1, true, b"txa").await;
    pub_v5_qos(&mut pub_sock, "topic/x/b", 3, 1, true, b"txb").await;
    pub_v5_qos(&mut pub_sock, "a/x", 4, 1, true, b"ax").await;

    let (mut c1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ep-c1", true).await;
    let (mut c2, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ep-c2", true).await;

    sub_v5_rh1_ok(&mut c1, 1, "+/a", 2).await;
    recv_retained_topics_v5(&mut c1, &["b/a"]).await;

    sub_v5_rh1_ok(&mut c2, 1, "topic/+/a", 2).await;
    recv_retained_topics_v5(&mut c2, &["topic/x/a"]).await;

    sub_v5_rh1_ok(&mut c2, 2, "topic/+/b", 2).await;
    recv_retained_topics_v5(&mut c2, &["topic/x/b"]).await;

    sub_v5_rh1_ok(&mut c2, 3, "topic/+/a", 2).await;
    assert_no_packet(&mut c2, "existing topic/+/a suppresses retained").await;

    sub_v5_rh1_ok(&mut c2, 4, "a/#", 2).await;
    recv_retained_topics_v5(&mut c2, &["a/x"]).await;

    sub_v5_rh1_ok(&mut c2, 5, "#", 2).await;
    recv_retained_topics_v5(&mut c2, &["b/a", "topic/x/a", "topic/x/b", "a/x"]).await;

    sub_v5_rh1_ok(&mut c1, 2, "+/a", 2).await;
    assert_no_packet(&mut c1, "existing +/a suppresses retained").await;

    sub_v5_rh1_ok(&mut c1, 3, "b/a", 2).await;
    recv_retained_topics_v5(&mut c1, &["b/a"]).await;

    sub_v5_rh1_ok(&mut c1, 4, "b/#", 2).await;
    recv_retained_topics_v5(&mut c1, &["b/a"]).await;

    sub_v5_rh1_ok(&mut c1, 5, "#", 2).await;
    recv_retained_topics_v5(&mut c1, &["b/a", "topic/x/a", "topic/x/b", "a/x"]).await;
    kernel.finish().await;
}

/// Retain-handling 1 tracks exact filters (`a/b`, `topic/a`) per client and does not
/// confuse them with distinct wildcard or sibling filters.
#[tokio::test]
async fn ta_087_existing_exact_filter_suppresses_retained() {
    let kernel = spawn_kernel("ta087-ex-exact", None).await;
    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ee-pub", true).await;
    pub_v5_qos(&mut pub_sock, "a/b", 1, 1, true, b"ab").await;
    pub_v5_qos(&mut pub_sock, "topic/a", 2, 1, true, b"ta").await;
    pub_v5_qos(&mut pub_sock, "topic/x/b", 3, 1, true, b"txb").await;
    pub_v5_qos(&mut pub_sock, "a/x", 4, 1, true, b"ax").await;
    pub_v5_qos(&mut pub_sock, "b/a", 5, 1, true, b"ba").await;

    let (mut c1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ee-c1", true).await;
    let (mut c2, _) = connect_v5_ok(kernel.mqtt_port, "ta087-ee-c2", true).await;

    sub_v5_rh1_ok(&mut c1, 1, "a/b", 2).await;
    recv_retained_topics_v5(&mut c1, &["a/b"]).await;

    sub_v5_rh1_ok(&mut c2, 1, "topic/a", 2).await;
    recv_retained_topics_v5(&mut c2, &["topic/a"]).await;

    sub_v5_rh1_ok(&mut c2, 2, "topic/a", 2).await;
    assert_no_packet(&mut c2, "existing topic/a suppresses retained").await;

    sub_v5_rh1_ok(&mut c2, 3, "topic/+/b", 2).await;
    recv_retained_topics_v5(&mut c2, &["topic/x/b"]).await;

    sub_v5_rh1_ok(&mut c2, 4, "a/#", 2).await;
    recv_retained_topics_v5(&mut c2, &["a/b", "a/x"]).await;

    sub_v5_rh1_ok(&mut c2, 5, "#", 2).await;
    recv_retained_topics_v5(&mut c2, &["a/b", "topic/a", "topic/x/b", "a/x", "b/a"]).await;

    sub_v5_rh1_ok(&mut c1, 2, "a/b", 2).await;
    assert_no_packet(&mut c1, "existing a/b suppresses retained").await;

    sub_v5_rh1_ok(&mut c1, 3, "+/a", 2).await;
    recv_retained_topics_v5(&mut c1, &["topic/a", "b/a"]).await;

    sub_v5_rh1_ok(&mut c1, 4, "b/a", 2).await;
    recv_retained_topics_v5(&mut c1, &["b/a"]).await;

    sub_v5_rh1_ok(&mut c1, 5, "b/#", 2).await;
    recv_retained_topics_v5(&mut c1, &["b/a"]).await;

    sub_v5_rh1_ok(&mut c1, 6, "#", 2).await;
    recv_retained_topics_v5(&mut c1, &["a/b", "topic/a", "topic/x/b", "a/x", "b/a"]).await;
    kernel.finish().await;
}

/// Clean-session subscriptions (`clean_start=true`, `session_expiry=0`) are not
/// restored when the kernel restarts.
#[tokio::test]
async fn ta_087_clean_session_subs_not_restored_on_restart() {
    let mut kernel = boot_kernel("ta087-clean-boot", None, "").await;
    let (mut c1, _) = connect_v5_ok(kernel.mqtt_port, "ta087-cs-c1", true).await;
    sub_v5_ok(&mut c1, 1, "ta087/clean/t1", 1).await;
    drop(c1);

    restart_kernel(&mut kernel).await;

    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-cs-pub", true).await;
    pub_v5_qos(&mut pub_sock, "ta087/clean/t1", 1, 1, false, b"after-boot").await;

    let (mut c1_after, present) = connect_v5_ok(kernel.mqtt_port, "ta087-cs-c1", false).await;
    assert!(!present, "clean session must not survive restart");
    assert_no_packet(
        &mut c1_after,
        "clean session must not receive after restart",
    )
    .await;
    kernel.finish().await;
}

/// MQTT 5 single-topic UNSUBSCRIBE acknowledges with reason code 0x00 and stops delivery.
#[tokio::test]
async fn ta_087_unsubscribe_single_topic_v5_success() {
    let kernel = spawn_kernel("ta087-u1-v5", None).await;
    let (mut sub, _) = connect_v5_ok(kernel.mqtt_port, "ta087-u1v5-sub", true).await;
    sub_v5_ok(&mut sub, 1, "myTopic", 1).await;

    send(&mut sub, &unsubscribe_v5(10, &["myTopic"])).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xB0);
    assert_eq!(&body[..2], &10u16.to_be_bytes());
    assert_eq!(body[2], 0x00, "UNSUBACK v5 property length");
    assert_eq!(&body[3..], &[0x00], "UNSUBACK reason code 0x00");

    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-u1v5-pub", true).await;
    pub_v5_qos(&mut pub_sock, "myTopic", 1, 1, false, b"gone").await;
    assert_no_packet(&mut sub, "unsubscribed topic must not deliver").await;
    kernel.finish().await;
}

/// MQTT 3.1.1 single-topic UNSUBSCRIBE acknowledges with UNSUBACK packet id and stops delivery.
#[tokio::test]
async fn ta_087_unsubscribe_single_topic_v311_success() {
    let kernel = spawn_kernel("ta087-u1-v3", None).await;
    let mut sub = connect_v311_ok(kernel.mqtt_port, "ta087-u1v3-sub", true).await;
    send(&mut sub, &subscribe(1, &[("myTopic", 1)])).await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, 0x90);

    send(&mut sub, &unsubscribe_v311(10, &["myTopic"])).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xB0);
    assert_eq!(body, 10u16.to_be_bytes());

    let mut pub_sock = connect_v311_ok(kernel.mqtt_port, "ta087-u1v3-pub", true).await;
    send(&mut pub_sock, &publish311("myTopic", 1, 1, false, b"gone")).await;
    let (pub_head, _) = recv(&mut pub_sock).await;
    assert_eq!(pub_head, 0x40);
    assert_no_packet(&mut sub, "unsubscribed topic must not deliver").await;
    kernel.finish().await;
}

/// MQTT 5 multi-topic UNSUBSCRIBE acknowledges each topic with 0x00 and stops delivery on all.
#[tokio::test]
async fn ta_087_unsubscribe_multiple_topics_v5_success() {
    let kernel = spawn_kernel("ta087-um-v5", None).await;
    let (mut sub, _) = connect_v5_ok(kernel.mqtt_port, "ta087-umv5-sub", true).await;
    send(
        &mut sub,
        &subscribe_v5(1, &[("myTopic1", 1), ("myTopic2", 1), ("myTopic3", 1)], 0),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(&body[3..], &[1, 1, 1]);

    send(
        &mut sub,
        &unsubscribe_v5(10, &["myTopic1", "myTopic2", "myTopic3"]),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xB0);
    assert_eq!(&body[..2], &10u16.to_be_bytes());
    assert_eq!(body[2], 0x00);
    assert_eq!(&body[3..], &[0x00, 0x00, 0x00]);

    let (mut pub_sock, _) = connect_v5_ok(kernel.mqtt_port, "ta087-umv5-pub", true).await;
    for (idx, t) in ["myTopic1", "myTopic2", "myTopic3"].iter().enumerate() {
        pub_v5_qos(&mut pub_sock, t, (idx + 1) as u16, 1, false, b"gone").await;
    }
    assert_no_packet(&mut sub, "unsubscribed topics must not deliver").await;
    kernel.finish().await;
}

/// MQTT 3.1.1 multi-topic UNSUBSCRIBE acknowledges with UNSUBACK packet id and stops delivery on all.
#[tokio::test]
async fn ta_087_unsubscribe_multiple_topics_v311_success() {
    let kernel = spawn_kernel("ta087-um-v3", None).await;
    let mut sub = connect_v311_ok(kernel.mqtt_port, "ta087-umv3-sub", true).await;
    send(
        &mut sub,
        &subscribe(1, &[("myTopic1", 1), ("myTopic2", 1), ("myTopic3", 1)]),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(&body[2..], &[1, 1, 1]);

    send(
        &mut sub,
        &unsubscribe_v311(10, &["myTopic1", "myTopic2", "myTopic3"]),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0xB0);
    assert_eq!(body, 10u16.to_be_bytes());

    let mut pub_sock = connect_v311_ok(kernel.mqtt_port, "ta087-umv3-pub", true).await;
    for (idx, t) in ["myTopic1", "myTopic2", "myTopic3"].iter().enumerate() {
        send(
            &mut pub_sock,
            &publish311(t, (idx + 1) as u16, 1, false, b"gone"),
        )
        .await;
        let (pub_head, _) = recv(&mut pub_sock).await;
        assert_eq!(pub_head, 0x40);
    }
    assert_no_packet(&mut sub, "unsubscribed topics must not deliver").await;
    kernel.finish().await;
}

// Conformance tests for startup durable subscription restore (TA-087).
use std::path::Path;

fn connect5_user(client_id: &str, username: &str, clean: bool, expiry: u32) -> Vec<u8> {
    let mut props = vec![17];
    props.extend_from_slice(&expiry.to_be_bytes());
    let mut body = Vec::new();
    body.extend_from_slice(&mqtt_str("MQTT"));
    body.push(5);
    body.push(if clean { 0x82 } else { 0x80 });
    body.extend_from_slice(&60u16.to_be_bytes());
    body.extend_from_slice(&varint(props.len() as u32));
    body.extend_from_slice(&props);
    body.extend_from_slice(&mqtt_str(client_id));
    body.extend_from_slice(&mqtt_str(username));
    let mut pkt = vec![0x10];
    pkt.extend_from_slice(&rl(body.len()));
    pkt.extend_from_slice(&body);
    pkt
}

async fn boot_with_data_dir(name: &str, data_dir: &Path, extra_toml: &str) -> Kernel {
    for attempt in 1..=3 {
        let run_tag = format!("{}-{attempt}", tag(name));
        let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
        std::fs::create_dir_all(&config_dir).expect("create temp config dir");
        std::fs::create_dir_all(data_dir).expect("create data dir");
        let (bl_port, mqtt_port, ws_port, api_port) = distinct_ports();
        std::fs::write(
            config_dir.join("indra.toml"),
            format!(
                "[node]\n\
                 id = \"lc-{run_tag}\"\n\
                 data_dir = \"{}\"\n\
                 brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
                 \n\
                 [listeners.tcp]\n\
                 bind = \"127.0.0.1:{mqtt_port}\"\n\
                 native = true\n\
                 [listeners.ws]\n\
                 bind = \"127.0.0.1:{ws_port}\"\n\
                 native = true\n\
                 [listeners.api]\n\
                 bind = \"127.0.0.1:{api_port}\"\n\
                 [logging]\n\
                 level = \"warn\"\n\
                 {extra_toml}",
                data_dir.display(),
            ),
        )
        .expect("write indra.toml");
        let mut child = tokio::process::Command::new(kernel_binary())
            .arg("--config-dir")
            .arg(&config_dir)
            .arg("--allow-anonymous")
            .env("INDRA_API_KEYS", API_KEY)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn real kernel");
        let http = reqwest::Client::new();
        let base = format!("http://127.0.0.1:{api_port}");
        let deadline = std::time::Instant::now() + BOOT;
        loop {
            let up = tokio::time::timeout(
                Duration::from_secs(2),
                http.get(format!("{base}/healthz")).send(),
            )
            .await;
            if let Ok(Ok(res)) = up {
                if let Ok(text) = res.text().await {
                    if text == "OK"
                        && tokio::net::TcpStream::connect(("127.0.0.1", mqtt_port))
                            .await
                            .is_ok()
                    {
                        return Kernel {
                            child,
                            mqtt_port,
                            ws_port,
                            api_port,
                            scratch: data_dir.to_path_buf(),
                            config_dir,
                        };
                    }
                }
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill().await;
                let _ = std::fs::remove_dir_all(&config_dir);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    panic!("kernel failed to boot");
}

#[tokio::test]
async fn test_populate_topic_tree() {
    let data_dir = std::env::temp_dir().join(format!("indramqtt-ta87-{}", tag("restore")));
    let _ = std::fs::remove_dir_all(&data_dir);
    let extra = "\n[[tenants.rules]]\nlistener = \"*\"\nattribute = \"tenant\"\nexpression = \"${username}\"\n";

    let mut k1 = boot_with_data_dir("ta-087-1", &data_dir, extra).await;

    // Tenant A durable subscriber.
    let mut sub_a = dial(k1.mqtt_port).await;
    send(
        &mut sub_a,
        &connect5_user("shared-cli", "tenant-a", false, 3600),
    )
    .await;
    assert_eq!(recv(&mut sub_a).await.0 & 0xF0, 0x20);
    send(&mut sub_a, &subscribe_v5(1, &[("ta87/shared/topic", 1)], 0)).await;
    assert_eq!(recv(&mut sub_a).await.0, 0x90);
    send(&mut sub_a, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_a)).await;

    // Tenant B durable subscriber with the same client_id on the same topic.
    let mut sub_b = dial(k1.mqtt_port).await;
    send(
        &mut sub_b,
        &connect5_user("shared-cli", "tenant-b", false, 3600),
    )
    .await;
    assert_eq!(recv(&mut sub_b).await.0 & 0xF0, 0x20);
    send(&mut sub_b, &subscribe_v5(1, &[("ta87/shared/topic", 1)], 0)).await;
    assert_eq!(recv(&mut sub_b).await.0, 0x90);
    send(&mut sub_b, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_b)).await;

    // Clean-session subscriber in Tenant A (must not be restored).
    let mut sub_clean = dial(k1.mqtt_port).await;
    send(
        &mut sub_clean,
        &connect5_user("clean-cli", "tenant-a", true, 0),
    )
    .await;
    assert_eq!(recv(&mut sub_clean).await.0 & 0xF0, 0x20);
    send(
        &mut sub_clean,
        &subscribe_v5(1, &[("ta87/shared/topic", 1)], 0),
    )
    .await;
    assert_eq!(recv(&mut sub_clean).await.0, 0x90);
    send(&mut sub_clean, &[0xE0, 0x00]).await;
    let _ = tokio::time::timeout(STEP, read_mqtt_packet(&mut sub_clean)).await;

    // Stop kernel 1, keeping data_dir intact.
    let _ = k1.child.kill().await;
    let _ = k1.child.wait().await;
    let _ = std::fs::remove_dir_all(&k1.config_dir);

    // Boot kernel 2 from the same data_dir.
    let k2 = boot_with_data_dir("ta-087-2", &data_dir, extra).await;

    // Publish in tenant-a before any subscriber reconnects.
    let mut pub_a = dial(k2.mqtt_port).await;
    send(&mut pub_a, &connect5_user("pub-a", "tenant-a", true, 0)).await;
    assert_eq!(recv(&mut pub_a).await.0 & 0xF0, 0x20);
    send(
        &mut pub_a,
        &publish5("ta87/shared/topic", 1, 1, false, None, b"after-restart-a"),
    )
    .await;
    assert_eq!(recv(&mut pub_a).await.0, 0x40);

    // Reconnect tenant-a durable subscriber -> receives queued offline message.
    let mut sub_a2 = dial(k2.mqtt_port).await;
    send(
        &mut sub_a2,
        &connect5_user("shared-cli", "tenant-a", false, 3600),
    )
    .await;
    let (h_a2, b_a2) = recv(&mut sub_a2).await;
    assert_eq!(h_a2 & 0xF0, 0x20);
    assert!(parse_connack5(&b_a2).0, "tenant-a durable session present");
    let (ph, pb) = recv(&mut sub_a2).await;
    assert_eq!(ph & 0xF0, 0x30);
    assert_eq!(
        parse_publish5(ph, &pb).payload,
        b"after-restart-a",
        "tenant-a durable client receives publish routed via restored topic tree"
    );

    // Reconnect tenant-b durable subscriber -> must NOT receive tenant-a's message.
    let mut sub_b2 = dial(k2.mqtt_port).await;
    send(
        &mut sub_b2,
        &connect5_user("shared-cli", "tenant-b", false, 3600),
    )
    .await;
    let (h_b2, b_b2) = recv(&mut sub_b2).await;
    assert_eq!(h_b2 & 0xF0, 0x20);
    assert!(parse_connack5(&b_b2).0, "tenant-b durable session present");
    assert!(
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub_b2))
            .await
            .is_err(),
        "no cross-tenant leakage into tenant-b"
    );

    // Reconnect clean-session client -> not restored.
    let mut sub_clean2 = dial(k2.mqtt_port).await;
    send(
        &mut sub_clean2,
        &connect5_user("clean-cli", "tenant-a", false, 3600),
    )
    .await;
    let (h_c2, b_c2) = recv(&mut sub_clean2).await;
    assert_eq!(h_c2 & 0xF0, 0x20);
    assert!(
        !parse_connack5(&b_c2).0,
        "clean-session client not restored"
    );

    k2.finish().await;
}
