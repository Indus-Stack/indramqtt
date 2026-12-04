use super::support::*;
use std::collections::BTreeSet;

/// Sends raw bytes and asserts that the broker closes the connection.
async fn assert_disconnects(sock: &mut tokio::net::TcpStream) {
    let reply = tokio::time::timeout(STEP, read_mqtt_packet(sock))
        .await
        .expect("close in time");
    assert!(reply.is_err(), "broker closes connection on invalid packet");
}

/// Builds a raw MQTT 3.1.1 CONNECT packet with raw client id bytes.
fn connect311_raw_client_id(client_id: &[u8]) -> Vec<u8> {
    let mut rest = vec![0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x3C];
    rest.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
    rest.extend_from_slice(client_id);
    let mut packet = vec![0x10];
    packet.extend_from_slice(&rl(rest.len()));
    packet.extend_from_slice(&rest);
    packet
}

#[tokio::test]
async fn ta_096_non_dollar_topics_matched_by_wildcards() {
    let k = boot_kernel("nodollar", None, "").await;

    let mut sub = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta096-nodollar-sub", true, 30).await);
    send(&mut sub, &subscribe(1, &[("#", 0)])).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(body, vec![0x00, 0x01, 0x00]);

    let mut pub_sock = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta096-nodollar-pub", true, 30).await);
    send(&mut pub_sock, &publish311("/$", 0, 0, false, b"ok")).await;
    send(&mut pub_sock, &publish311("to$ic", 0, 0, false, b"ok")).await;

    let mut received = BTreeSet::new();
    for _ in 0..2 {
        let (head, body) = recv(&mut sub).await;
        assert_eq!(head & 0xF0, 0x30);
        let msg = parse_publish(head, &body);
        assert_eq!(msg.payload, b"ok");
        received.insert(msg.topic);
    }
    assert_eq!(
        received,
        ["/$", "to$ic"].into_iter().map(str::to_string).collect()
    );

    k.finish().await;
}

#[tokio::test]
async fn ta_096_invalid_publish_topics_rejected() {
    let k = boot_kernel("bad-pub-topic", None, "").await;

    let invalid_topics = [
        "",
        "#",
        "topic/#",
        "topic/#/topic",
        "+",
        "topic/+",
        "topic/+/topic",
        "\u{0000}",
        "topic/\u{0000}",
        "topic/utf\u{0000}",
    ];
    for (idx, topic) in invalid_topics.iter().enumerate() {
        let mut sock = dial(k.mqtt_port).await;
        let cid = format!("ta096-badpub-{idx}");
        assert!(!connect_client(&mut sock, &cid, true, 30).await);
        send(&mut sock, &publish311(topic, 1, 1, false, b"bad")).await;
        assert_disconnects(&mut sock).await;
    }

    let mut ok_sock = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut ok_sock, "ta096-badpub-ok", true, 30).await);

    k.finish().await;
}

#[tokio::test]
async fn ta_096_valid_publish_topics_delivered() {
    let k = boot_kernel("good-pub-topic", None, "").await;

    let mut sub = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta096-goodpub-sub", true, 30).await);
    send(&mut sub, &subscribe(1, &[("the/topic", 0), ("t", 0)])).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(body, vec![0x00, 0x01, 0x00, 0x00]);

    let mut pub_sock = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta096-goodpub-pub", true, 30).await);
    send(&mut pub_sock, &publish311("the/topic", 0, 0, false, b"p1")).await;
    send(&mut pub_sock, &publish311("t", 0, 0, false, b"p2")).await;

    let mut received = BTreeSet::new();
    for _ in 0..2 {
        let (head, body) = recv(&mut sub).await;
        assert_eq!(head & 0xF0, 0x30);
        let msg = parse_publish(head, &body);
        received.insert((msg.topic, msg.payload));
    }
    assert_eq!(
        received,
        [
            ("the/topic".to_string(), b"p1".to_vec()),
            ("t".to_string(), b"p2".to_vec()),
        ]
        .into_iter()
        .collect()
    );

    k.finish().await;
}

#[tokio::test]
async fn ta_096_valid_subscribe_filters_accepted() {
    let k = boot_kernel("good-sub-filter", None, "").await;

    let valid_filters = [
        ("#", 0),
        ("/#", 0),
        ("/////#", 0),
        ("topic/#", 0),
        ("topic/topic/#", 0),
        ("+", 0),
        ("topic/+", 0),
        ("topic/+/+", 0),
        ("+/topic/+/+", 0),
        ("+/topic/topic/+/topic/", 0),
        ("+/+", 0),
        ("/+/+", 0),
        ("////+/+", 0),
        ("////+////+/", 0),
        ("+/+/#", 0),
        ("///+/+///#", 0),
    ];

    let mut sub = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta096-goodsub-sub", true, 30).await);
    send(&mut sub, &subscribe(10, &valid_filters)).await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    let mut expected = vec![0x00, 0x0A];
    expected.extend(std::iter::repeat_n(0x00u8, valid_filters.len()));
    assert_eq!(body, expected);

    k.finish().await;
}

#[tokio::test]
async fn ta_096_valid_shared_sub_accepted_and_delivers() {
    let k = boot_kernel("good-shared-sub", None, "").await;

    let mut sub = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta096-shared-sub", true, 30).await);
    send(
        &mut sub,
        &subscribe(
            11,
            &[
                ("$share/group/+/topic", 0),
                ("$share/group/topic/+/topic", 0),
                ("$share/group/+/topic/+/topic", 0),
            ],
        ),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(body, vec![0x00, 0x0B, 0x00, 0x00, 0x00]);

    let mut pub_sock = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut pub_sock, "ta096-shared-pub", true, 30).await);
    send(&mut pub_sock, &publish311("a/topic", 0, 0, false, b"sh")).await;

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x30);
    let msg = parse_publish(head, &body);
    assert_eq!(msg.topic, "a/topic");
    assert_eq!(msg.payload, b"sh");

    k.finish().await;
}

#[tokio::test]
async fn ta_096_shared_sub_requires_group_and_inner_filter() {
    let k = boot_kernel("shared-sub-shape", None, "").await;

    let mut sub = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut sub, "ta096-shshape-sub", true, 30).await);

    send(
        &mut sub,
        &subscribe(
            12,
            &[("$share/a/b", 0), ("$share/a/#", 0), ("$share/a/+", 0)],
        ),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(body, vec![0x00, 0x0C, 0x00, 0x00, 0x00]);

    send(
        &mut sub,
        &subscribe(13, &[("$share/abc", 0), ("$share/+", 0), ("$share/#", 0)]),
    )
    .await;
    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, 0x90);
    assert_eq!(body, vec![0x00, 0x0D, 0x80, 0x80, 0x80]);

    k.finish().await;
}

#[tokio::test]
async fn ta_096_ill_formed_utf8_rejected() {
    let k = boot_kernel("bad-utf8", None, "").await;

    let mut bad = dial(k.mqtt_port).await;
    // Surrogate code point in UTF-8 bytes (0xED 0xA0 0x80) is ill-formed.
    send(&mut bad, &connect311_raw_client_id(b"abc\xED\xA0\x80def")).await;
    assert_disconnects(&mut bad).await;

    let mut ok = dial(k.mqtt_port).await;
    assert!(!connect_client(&mut ok, "ta096-utf8-ok", true, 30).await);

    k.finish().await;
}

#[tokio::test]
async fn ta_096_invalid_keystore_refuses_boot() {
    let run_tag = tag("bad-keystore");
    let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
    std::fs::create_dir_all(&config_dir).expect("create temp config dir");
    let (bl_port, mqtt_port, tls_port, api_port) = distinct_ports();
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
             \n\
             [listeners.tls]\n\
             enabled = true\n\
             bind = \"127.0.0.1:{tls_port}\"\n\
             cert_file = \"/nonexistent/ta096-cert.pem\"\n\
             key_file = \"/nonexistent/ta096-key.pem\"\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:{api_port}\"\n",
            scratch.display(),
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
        .expect("spawn kernel");

    let status = tokio::time::timeout(BOOT, child.wait())
        .await
        .expect("kernel exits in time")
        .expect("wait succeeds");
    let _ = std::fs::remove_dir_all(&scratch);
    let _ = std::fs::remove_dir_all(&config_dir);
    assert!(!status.success(), "missing TLS cert refuses kernel boot");
}
