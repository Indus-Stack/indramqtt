//! Conformance tests for offline queue replay capacity and client isolation.

use super::support::*;
use std::time::Duration;

/// Waits until the client identifier leaves the active client list.
async fn wait_client_detached(api_port: u16, client_id: &str) {
    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{api_port}");
    let deadline = std::time::Instant::now() + STEP;
    loop {
        if let Ok(res) = http
            .get(format!("{base}/api/v1/clients_v2"))
            .bearer_auth(API_KEY)
            .send()
            .await
        {
            if let Ok(text) = res.text().await {
                if let Ok(body) = serde_json::from_str::<serde_json::Value>(&text) {
                    if let Some(data) = body.get("data").and_then(|v| v.as_array()) {
                        if !data.iter().any(|row| {
                            row.get("clientid").and_then(|v| v.as_str()) == Some(client_id)
                                && row
                                    .get("connected")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(true)
                        }) {
                            return;
                        }
                    }
                }
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "client detached before deadline"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Builds an MQTT 5 CONNECT with Session Expiry Interval and Receive Maximum.
fn connect5_session_recvmax(
    client_id: &str,
    clean: bool,
    keepalive: u16,
    expiry: u32,
    recv_max: u16,
) -> Vec<u8> {
    let mut props = Vec::with_capacity(8);
    props.push(17);
    props.extend_from_slice(&expiry.to_be_bytes());
    props.push(33);
    props.extend_from_slice(&recv_max.to_be_bytes());
    connect5_with_props(client_id, clean, keepalive, &props)
}

/// Sends an MQTT 5 QoS 2 publish and completes the publisher handshake.
async fn publish5_qos2(sock: &mut tokio::net::TcpStream, topic: &str, pid: u16, payload: &[u8]) {
    send(sock, &publish5(topic, pid, 2, false, None, payload)).await;
    let (rec_head, rec_body) = recv(sock).await;
    assert_eq!(rec_head & 0xF0, 0x50);
    let rec_pid = u16::from_be_bytes([rec_body[0], rec_body[1]]);
    assert_eq!(rec_pid, pid);
    send(sock, &ack(0x62, rec_pid)).await;
    let (comp_head, comp_body) = recv(sock).await;
    assert_eq!(comp_head & 0xF0, 0x70);
    assert_eq!(u16::from_be_bytes([comp_body[0], comp_body[1]]), pid);
}

/// Proves that offline replay delivers only the reconnecting client's queued message
/// when fewer messages are queued than the client's Receive Maximum.
/// Other clients keep their own queued messages until they reconnect.
#[tokio::test]
async fn ta_088_read_new_less_available() {
    let kernel = spawn_kernel("ta-088-less-avail", None).await;
    let c1 = "ta88-less-sub1";
    let c2 = "ta88-less-sub2";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect5_session_recvmax(c1, false, 60, 300, 3)).await;
    let (head1, _) = recv(&mut sub1).await;
    assert_eq!(head1 & 0xF0, 0x20);
    send(&mut sub1, &subscribe_v5(1, &[("ta88/less/1", 1)], 0)).await;
    let (shead1, _) = recv(&mut sub1).await;
    assert_eq!(shead1, 0x90);
    send(&mut sub1, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, c1).await;

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect5_session_recvmax(c2, false, 60, 300, 3)).await;
    let (head2, _) = recv(&mut sub2).await;
    assert_eq!(head2 & 0xF0, 0x20);
    send(&mut sub2, &subscribe_v5(2, &[("ta88/less/2", 2)], 0)).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);
    send(&mut sub2, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, c2).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta88-less-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    send(
        &mut pub_sock,
        &publish5("ta88/less/1", 10, 1, false, None, b"ta88-less-msg1"),
    )
    .await;
    let (ahead, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead, 0x40);
    publish5_qos2(&mut pub_sock, "ta88/less/2", 11, b"ta88-less-msg2").await;

    let mut res1 = dial(kernel.mqtt_port).await;
    send(&mut res1, &connect5_session_recvmax(c1, false, 60, 300, 3)).await;
    let (rhead1, rbody1) = recv(&mut res1).await;
    assert_eq!(rhead1 & 0xF0, 0x20);
    let (present1, reason1, _) = parse_connack5(&rbody1);
    assert!(present1);
    assert_eq!(reason1, 0);

    let (dhead1, dbody1) = recv(&mut res1).await;
    assert_eq!(dhead1 & 0xF0, 0x30);
    assert_eq!((dhead1 >> 1) & 0x03, 1);
    let msg1 = parse_publish5(dhead1, &dbody1);
    assert_eq!(msg1.topic, "ta88/less/1");
    assert_ne!(msg1.packet_id, 0);
    assert_eq!(msg1.payload, b"ta88-less-msg1");
    send(&mut res1, &ack(0x40, msg1.packet_id)).await;

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res1)).await;
    assert!(quiet.is_err(), "first client receives only its own message");

    let mut res2 = dial(kernel.mqtt_port).await;
    send(&mut res2, &connect5_session_recvmax(c2, false, 60, 300, 3)).await;
    let (rhead2, rbody2) = recv(&mut res2).await;
    assert_eq!(rhead2 & 0xF0, 0x20);
    let (present2, reason2, _) = parse_connack5(&rbody2);
    assert!(present2);
    assert_eq!(reason2, 0);

    let (dhead2, dbody2) = recv(&mut res2).await;
    assert_eq!(dhead2 & 0xF0, 0x30);
    assert_eq!((dhead2 >> 1) & 0x03, 2);
    let msg2 = parse_publish5(dhead2, &dbody2);
    assert_eq!(msg2.topic, "ta88/less/2");
    assert_ne!(msg2.packet_id, 0);
    assert_eq!(msg2.payload, b"ta88-less-msg2");

    send(&mut res2, &ack(0x50, msg2.packet_id)).await;
    let (rel_head, rel_body) = recv(&mut res2).await;
    assert_eq!(rel_head & 0xF0, 0x60);
    send(
        &mut res2,
        &ack(0x70, u16::from_be_bytes([rel_body[0], rel_body[1]])),
    )
    .await;

    kernel.finish().await;
}

/// Proves that offline replay delivers at most Receive Maximum QoS 1/2 messages
/// on reconnect and delivers the remaining queued message after an ACK frees a slot.
#[tokio::test]
async fn ta_088_read_new_more_available() {
    let kernel = spawn_kernel("ta-088-more-avail", None).await;
    let client_id = "ta88-more-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 3),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta88/more/+", 2)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta88-more-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    publish5_qos2(&mut pub_sock, "ta88/more/0", 20, b"ta88-more-0").await;
    send(
        &mut pub_sock,
        &publish5("ta88/more/1", 21, 1, false, None, b"ta88-more-1"),
    )
    .await;
    let (ahead1, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead1, 0x40);
    publish5_qos2(&mut pub_sock, "ta88/more/2", 22, b"ta88-more-2").await;
    send(
        &mut pub_sock,
        &publish5("ta88/more/3", 23, 1, false, None, b"ta88-more-3"),
    )
    .await;
    let (ahead3, _) = recv(&mut pub_sock).await;
    assert_eq!(ahead3, 0x40);

    let mut res = dial(kernel.mqtt_port).await;
    send(
        &mut res,
        &connect5_session_recvmax(client_id, false, 60, 300, 3),
    )
    .await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let mut delivered = Vec::new();
    for _ in 0..3 {
        let (dhead, dbody) = recv(&mut res).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let qos = (dhead >> 1) & 0x03;
        let parsed = parse_publish5(dhead, &dbody);
        assert_ne!(parsed.packet_id, 0);
        delivered.push((qos, parsed));
    }
    assert_eq!(delivered[0].0, 2);
    assert_eq!(delivered[0].1.topic, "ta88/more/0");
    assert_eq!(delivered[1].0, 1);
    assert_eq!(delivered[1].1.topic, "ta88/more/1");
    assert_eq!(delivered[2].0, 2);
    assert_eq!(delivered[2].1.topic, "ta88/more/2");

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(
        quiet.is_err(),
        "fourth message waits until Receive Maximum slot opens"
    );

    send(&mut res, &ack(0x40, delivered[1].1.packet_id)).await;

    let (dhead4, dbody4) = recv(&mut res).await;
    assert_eq!(dhead4 & 0xF0, 0x30);
    assert_eq!((dhead4 >> 1) & 0x03, 1);
    let msg4 = parse_publish5(dhead4, &dbody4);
    assert_eq!(msg4.topic, "ta88/more/3");
    assert_eq!(msg4.payload, b"ta88-more-3");
    send(&mut res, &ack(0x40, msg4.packet_id)).await;

    for idx in [0usize, 2usize] {
        send(&mut res, &ack(0x50, delivered[idx].1.packet_id)).await;
        let (rel_head, rel_body) = recv(&mut res).await;
        assert_eq!(rel_head & 0xF0, 0x60);
        send(
            &mut res,
            &ack(0x70, u16::from_be_bytes([rel_body[0], rel_body[1]])),
        )
        .await;
    }

    kernel.finish().await;
}

/// Proves that `max_offline_queue = 3` evicts the oldest three of six
/// queued QoS 1 messages and replays only the newest three on reconnect.
#[tokio::test]
async fn ta_088_offline_queue_cap_evicts_oldest_of_six() {
    let kernel = boot_kernel("ta-088-cap6", None, "[session]\nmax_offline_queue = 3\n").await;
    let client_id = "ta88-cap6-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta88/cap6/+", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta88-cap6-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    for i in 1..=6u16 {
        let topic = format!("ta88/cap6/{i}");
        let payload = format!("ta88-cap6-msg-{i}");
        send(
            &mut pub_sock,
            &publish5(&topic, i, 1, false, None, payload.as_bytes()),
        )
        .await;
        let (ahead, abody) = recv(&mut pub_sock).await;
        assert_eq!(ahead, 0x40);
        assert_eq!(u16::from_be_bytes([abody[0], abody[1]]), i);
    }

    let mut res = dial(kernel.mqtt_port).await;
    send(
        &mut res,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let mut topics = Vec::new();
    for _ in 0..3 {
        let (dhead, dbody) = recv(&mut res).await;
        assert_eq!(dhead & 0xF0, 0x30);
        assert_eq!((dhead >> 1) & 0x03, 1);
        let msg = parse_publish5(dhead, &dbody);
        assert_ne!(msg.packet_id, 0);
        topics.push(msg.topic);
        send(&mut res, &ack(0x40, msg.packet_id)).await;
    }
    assert_eq!(topics, vec!["ta88/cap6/4", "ta88/cap6/5", "ta88/cap6/6"]);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet.is_err(), "oldest three messages were evicted");

    kernel.finish().await;
}

/// Proves that offline QoS 0 messages buffer for a durable session and
/// replay in order on reconnect.
#[tokio::test]
async fn ta_088_offline_queue_qos0_replays_on_reconnect() {
    let kernel = spawn_kernel("ta-088-qos0", None).await;
    let client_id = "ta88-qos0-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta88/qos0/+", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta88-qos0-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    for i in 0..4 {
        let topic = format!("ta88/qos0/{i}");
        let payload = format!("ta88-qos0-{i}");
        send(
            &mut pub_sock,
            &publish5(&topic, 0, 0, false, None, payload.as_bytes()),
        )
        .await;
    }
    send(&mut pub_sock, &[0xC0, 0x00]).await;
    let (ping_head, _) = recv(&mut pub_sock).await;
    assert_eq!(ping_head, 0xD0);

    let mut res = dial(kernel.mqtt_port).await;
    send(
        &mut res,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let mut got_topics = Vec::new();
    for i in 0..4 {
        let (dhead, dbody) = recv(&mut res).await;
        assert_eq!(dhead & 0xF0, 0x30);
        assert_eq!((dhead >> 1) & 0x03, 0);
        let msg = parse_publish5(dhead, &dbody);
        assert_eq!(msg.packet_id, 0);
        assert_eq!(msg.payload, format!("ta88-qos0-{i}").as_bytes());
        got_topics.push(msg.topic);
    }
    assert_eq!(
        got_topics,
        vec!["ta88/qos0/0", "ta88/qos0/1", "ta88/qos0/2", "ta88/qos0/3"]
    );

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet.is_err(), "no extra QoS 0 messages remain");

    kernel.finish().await;
}

/// Proves that mixed QoS 0 and QoS 1 offline messages all replay on
/// durable reconnect.
#[tokio::test]
async fn ta_088_offline_queue_mixed_qos0_and_qos1_replay() {
    let kernel = spawn_kernel("ta-088-mixed", None).await;
    let client_id = "ta88-mixed-sub";

    let mut sub = dial(kernel.mqtt_port).await;
    send(
        &mut sub,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head & 0xF0, 0x20);
    send(&mut sub, &subscribe_v5(1, &[("ta88/mixed/+", 1)], 0)).await;
    let (shead, _) = recv(&mut sub).await;
    assert_eq!(shead, 0x90);
    send(&mut sub, &[0xE0, 0x00]).await;
    wait_client_detached(kernel.api_port, client_id).await;

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect5("ta88-mixed-pub", true, 60, 0)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead & 0xF0, 0x20);

    for i in 0..6u16 {
        let topic = format!("ta88/mixed/{i}");
        let payload = format!("ta88-mixed-{i}");
        if i % 2 == 0 {
            send(
                &mut pub_sock,
                &publish5(&topic, 0, 0, false, None, payload.as_bytes()),
            )
            .await;
        } else {
            send(
                &mut pub_sock,
                &publish5(&topic, i + 1, 1, false, None, payload.as_bytes()),
            )
            .await;
            let (ahead, abody) = recv(&mut pub_sock).await;
            assert_eq!(ahead, 0x40);
            assert_eq!(u16::from_be_bytes([abody[0], abody[1]]), i + 1);
        }
    }
    send(&mut pub_sock, &[0xC0, 0x00]).await;
    let (ping_head, _) = recv(&mut pub_sock).await;
    assert_eq!(ping_head, 0xD0);

    let mut res = dial(kernel.mqtt_port).await;
    send(
        &mut res,
        &connect5_session_recvmax(client_id, false, 60, 300, 10),
    )
    .await;
    let (rhead, rbody) = recv(&mut res).await;
    assert_eq!(rhead & 0xF0, 0x20);
    let (present, reason, _) = parse_connack5(&rbody);
    assert!(present);
    assert_eq!(reason, 0);

    let mut qos0_count = 0usize;
    let mut qos1_count = 0usize;
    for _ in 0..6 {
        let (dhead, dbody) = recv(&mut res).await;
        assert_eq!(dhead & 0xF0, 0x30);
        let qos = (dhead >> 1) & 0x03;
        let msg = parse_publish5(dhead, &dbody);
        if qos == 0 {
            assert_eq!(msg.packet_id, 0);
            qos0_count += 1;
        } else {
            assert_eq!(qos, 1);
            assert_ne!(msg.packet_id, 0);
            send(&mut res, &ack(0x40, msg.packet_id)).await;
            qos1_count += 1;
        }
    }
    assert_eq!(qos0_count, 3);
    assert_eq!(qos1_count, 3);

    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut res)).await;
    assert!(quiet.is_err(), "no extra mixed messages remain");

    kernel.finish().await;
}

/// Proves that invalid non-TLS bytes on the TLS listener close that socket
/// without affecting a sibling TCP client.
#[tokio::test]
async fn ta_088_tls_invalid_handshake_closes_socket() {
    let cert_tmp = tempfile::TempDir::new().expect("create cert dir");
    let cert_dir = cert_tmp.path().to_path_buf();
    let ca_k = rcgen::KeyPair::generate().expect("generate ca key");
    let mut ca_p = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_p.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let ca = ca_p.self_signed(&ca_k).expect("self sign ca");
    let srv_k = rcgen::KeyPair::generate().expect("generate server key");
    let mut srv_p = rcgen::CertificateParams::new(vec!["127.0.0.1".into(), "localhost".into()])
        .expect("server params");
    srv_p.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let srv = srv_p
        .signed_by(&srv_k, &ca, &ca_k)
        .expect("sign server cert");
    let cert_p = cert_dir.join("server-cert.pem");
    let key_p = cert_dir.join("server-key.pem");
    std::fs::write(&cert_p, srv.pem()).expect("write server cert");
    std::fs::write(&key_p, srv_k.serialize_pem()).expect("write server key");

    let extra_toml = format!(
        "\n[listeners.tls]\nenabled = true\nbind = \"127.0.0.1:0\"\ncert_file = \"{}\"\nkey_file = \"{}\"\n",
        cert_p.display(),
        key_p.display()
    );
    let kernel = boot_kernel("ta-088-tls", None, &extra_toml).await;
    let tls_port = kernel.broker.listener_port(1).expect("tls listener port");

    let mut tcp_client = dial(kernel.mqtt_port).await;
    send(&mut tcp_client, &connect5("ta88-tls-sibling", true, 60, 0)).await;
    let (chead, _) = recv(&mut tcp_client).await;
    assert_eq!(chead & 0xF0, 0x20);

    let mut bad_tls = dial(tls_port).await;
    send(&mut bad_tls, b"NOT_A_TLS_CLIENT_HELLO\r\n").await;
    let mut buf = Vec::new();
    let closed = tokio::time::timeout(
        STEP,
        tokio::io::AsyncReadExt::read_to_end(&mut bad_tls, &mut buf),
    )
    .await;
    assert!(
        matches!(closed, Ok(Ok(_)) | Ok(Err(_))),
        "TLS listener closes invalid handshake socket: {closed:?}"
    );

    send(
        &mut tcp_client,
        &subscribe_v5(1, &[("ta88/tls/sibling", 1)], 0),
    )
    .await;
    let (head, _) = recv(&mut tcp_client).await;
    assert_eq!(head, 0x90);

    let _ = std::fs::remove_dir_all(&cert_dir);
    kernel.finish().await;
}
