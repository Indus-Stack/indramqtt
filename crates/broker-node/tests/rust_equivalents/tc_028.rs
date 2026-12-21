//! Broker-node integration tests for auto-subscribe ACLs, listeners, and connection errors.

use std::net::TcpListener;
use std::process::Stdio;
use std::sync::Arc;

use reqwest::{Client, StatusCode};
use rustls::pki_types::pem::PemObject as _;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

use crate::support::{
    boot_kernel, connect311, connect311_will, connect_client, dial, distinct_ports, ephemeral_port,
    kernel_binary, parse_connack311, parse_publish, publish311, recv, send, subscribe, tag,
    API_KEY, BOOT, STEP,
};

/// Standard MQTT 3.1.1 keepalive interval for test connections.
const MQTT_KEEPALIVE_SECS: u16 = 60;
/// Fixed header byte for MQTT CONNACK (MQTT 3.1.1 section 3.2.1).
const MQTT_CONNACK_HEADER: u8 = 0x20;
/// Remaining length byte for MQTT 3.1.1 CONNACK (MQTT 3.1.1 section 3.2.1).
const MQTT_CONNACK_REMAINING_LEN: u8 = 0x02;
/// Session-present flag byte for a clean-session CONNACK (MQTT 3.1.1 section 3.2.2.2).
const MQTT_CONNACK_FLAGS_CLEAN: u8 = 0x00;
/// Return code byte for Connection Accepted (MQTT 3.1.1 section 3.2.2.3).
const MQTT_CONNACK_ACCEPTED: u8 = 0x00;
/// Total encoded byte length of one MQTT 3.1.1 CONNACK packet (MQTT 3.1.1 section 3.2).
const MQTT_CONNACK_LEN_BYTES: usize = 4;
/// Fixed header byte for MQTT QoS 0 PUBLISH (MQTT 3.1.1 section 3.3.1).
const MQTT_PUBLISH_QOS0_HEADER: u8 = 0x30;
/// High nibble mask for MQTT control packet type (MQTT 3.1.1 section 2.2.1).
const MQTT_PACKET_TYPE_MASK: u8 = 0xF0;
/// Fixed header byte for MQTT PUBACK (MQTT 3.1.1 section 3.4.1).
const MQTT_PUBACK_HEADER: u8 = 0x40;
/// Fixed header byte for MQTT SUBACK (MQTT 3.1.1 section 3.9.1).
const MQTT_SUBACK_HEADER: u8 = 0x90;
/// Fixed header byte for MQTT DISCONNECT (MQTT 3.1.1 section 3.14.1).
const MQTT_DISCONNECT_HEADER: u8 = 0xE0;
/// QoS 1 level for test subscriptions and publishes (MQTT 3.1.1 section 4.3.2).
const MQTT_QOS1: u8 = 1;
/// First MQTT packet identifier in a test sequence (MQTT 3.1.1 section 2.3.1).
const MQTT_PACKET_ID_FIRST: u16 = 1;
/// Second MQTT packet identifier in a test sequence (MQTT 3.1.1 section 2.3.1).
const MQTT_PACKET_ID_SECOND: u16 = 2;
/// TLS record content type for alerts (RFC 8446 section 5.1).
const TLS_ALERT_CONTENT_TYPE: u8 = 0x15;
/// Read buffer size to detect unexpected bytes before peer EOF.
const CLOSE_READ_BUF_BYTES: usize = 64;
/// Upper bound for bytes read from one failed TLS handshake.
const TLS_REPLY_BUF_BYTES: usize = 256;
/// Small initial listener cap before switching to unlimited connections.
const INITIAL_MAX_CONNECTIONS: u32 = 2;
/// Concurrent client count that proves a listener exceeds its prior cap.
const UNLIMITED_PROBE_CLIENTS: usize = 6;
/// Five continuation bytes overflow the four-byte MQTT remaining length (MQTT 3.1.1 section 2.2.3).
const MALFORMED_VARINT_FRAME: &[u8] = &[0x30, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF];
/// Valid MQTT PINGREQ frame sent before CONNECT (violates MQTT 3.1.1 section 3.1.0).
const NON_CONNECT_FIRST_PACKET: &[u8] = &[0xC0, 0x00];
/// Plaintext bytes that force a TLS listener handshake failure.
const NON_TLS_HANDSHAKE_BYTES: &[u8] = b"NOT_A_TLS_CLIENT_HELLO\r\n";

/// Builds an HTTP client whose requests fail when no reply finishes within `STEP`.
fn bounded_http_client() -> Client {
    Client::builder()
        .timeout(STEP)
        .build()
        .expect("build bounded http client")
}

/// Verifies that the peer closes the TCP socket without sending unexpected bytes.
async fn assert_peer_closed(sock: &mut tokio::net::TcpStream, context: &str) {
    let mut buf = [0u8; CLOSE_READ_BUF_BYTES];
    match timeout(STEP, sock.read(&mut buf)).await {
        Ok(Ok(0)) => {}
        Ok(Err(err))
            if matches!(
                err.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
            ) => {}
        Ok(Ok(n)) => panic!("{context}: read {n} unexpected bytes: {:?}", &buf[..n]),
        Ok(Err(err)) => panic!("{context}: unexpected read error: {err}"),
        Err(_) => panic!("{context}: timed out waiting for peer close"),
    }
}

/// Auto-subscribe skips topics that subscribe ACL rules deny and installs allowed topics.
#[tokio::test]
async fn tc_028_auto_subscribe_respects_acl_denial() {
    let kernel = boot_kernel("auto-sub-acl", None, "").await;
    let http = bounded_http_client();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let auth_header = format!("Bearer {API_KEY}");

    let acl_resp = timeout(
        STEP,
        http.post(format!(
            "{base}/api/v1/authorization/sources/built_in_database/rules/all"
        ))
        .header("Authorization", &auth_header)
        .json(&json!({
            "rules": [
                { "topic": "denied/#", "permission": "deny", "action": "subscribe" },
                { "topic": "#", "permission": "allow", "action": "all" }
            ]
        }))
        .send(),
    )
    .await
    .expect("post catch-all acl rules in time")
    .expect("post catch-all acl rules");
    assert_eq!(acl_resp.status(), StatusCode::NO_CONTENT);

    let auto_resp = timeout(
        STEP,
        http.put(format!("{base}/api/v1/mqtt/auto_subscribe"))
            .header("Authorization", &auth_header)
            .json(&json!([
                { "topic": "denied/${clientid}", "qos": MQTT_QOS1 },
                { "topic": "allowed/${clientid}", "qos": MQTT_QOS1 }
            ]))
            .send(),
    )
    .await
    .expect("put auto-subscribe rules in time")
    .expect("put auto-subscribe rules");
    assert_eq!(auto_resp.status(), StatusCode::OK);

    let client_id = "auto-acl-sub";
    let denied_topic = format!("denied/{client_id}");
    let allowed_topic = format!("allowed/{client_id}");

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, client_id, true, MQTT_KEEPALIVE_SECS).await);

    let subs_resp = timeout(
        STEP,
        http.get(format!("{base}/api/v1/clients/{client_id}/subscriptions"))
            .header("Authorization", &auth_header)
            .send(),
    )
    .await
    .expect("get client subscriptions in time")
    .expect("get client subscriptions");
    assert_eq!(subs_resp.status(), StatusCode::OK);
    let subs: Vec<serde_json::Value> = timeout(STEP, subs_resp.json())
        .await
        .expect("parse subscriptions json in time")
        .expect("parse subscriptions json");
    let topics: Vec<&str> = subs
        .iter()
        .filter_map(|row| row.get("topic").and_then(serde_json::Value::as_str))
        .collect();
    assert_eq!(
        topics.as_slice(),
        &[allowed_topic.as_str()],
        "auto-subscribe skips ACL-denied topic and keeps allowed topic"
    );

    let mut publisher = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut publisher, "auto-acl-pub", true, MQTT_KEEPALIVE_SECS).await);

    send(
        &mut publisher,
        &publish311(
            &denied_topic,
            MQTT_PACKET_ID_FIRST,
            MQTT_QOS1,
            false,
            b"denied-payload",
        ),
    )
    .await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, MQTT_PUBACK_HEADER);
    assert_eq!(body.as_slice(), &MQTT_PACKET_ID_FIRST.to_be_bytes());

    send(
        &mut publisher,
        &publish311(
            &allowed_topic,
            MQTT_PACKET_ID_SECOND,
            MQTT_QOS1,
            false,
            b"allowed-payload",
        ),
    )
    .await;
    let (head, body) = recv(&mut publisher).await;
    assert_eq!(head, MQTT_PUBACK_HEADER);
    assert_eq!(body.as_slice(), &MQTT_PACKET_ID_SECOND.to_be_bytes());

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head & MQTT_PACKET_TYPE_MASK, MQTT_PUBLISH_QOS0_HEADER);
    let delivered = parse_publish(head, &body);
    assert_eq!(delivered.topic, allowed_topic);
    assert_eq!(delivered.payload.as_slice(), b"allowed-payload");

    kernel.finish().await;
}

/// The kernel exits non-zero when an enabled listener cannot bind and reports bind state via API.
#[tokio::test]
async fn tc_028_listener_bind_failure_exits_and_reports_running_bind() {
    let blocker = TcpListener::bind("127.0.0.1:0").expect("bind blocker port");
    let occupied_port = blocker.local_addr().expect("blocker addr").port();
    let (bl_port, api_port) = loop {
        let (bl, _, _, api) = distinct_ports();
        if bl != occupied_port && api != occupied_port {
            break (bl, api);
        }
    };

    let run_tag = tag("bind-fail");
    let scratch = std::env::temp_dir().join(format!("indramqtt-{run_tag}-data"));
    let config_dir = std::env::temp_dir().join(format!("indramqtt-{run_tag}-cfg"));
    std::fs::create_dir_all(&config_dir).expect("create temp config dir");
    std::fs::write(
        config_dir.join("indra.toml"),
        format!(
            "[node]\n\
             id = \"tc28-{run_tag}\"\n\
             data_dir = \"{}\"\n\
             brokerlink_bind = \"127.0.0.1:{bl_port}\"\n\
             \n\
             [listeners.tcp]\n\
             enabled = true\n\
             bind = \"127.0.0.1:{occupied_port}\"\n\
             native = true\n\
             \n\
             [listeners.ws]\n\
             enabled = false\n\
             \n\
             [listeners.api]\n\
             bind = \"127.0.0.1:{api_port}\"\n\
             \n\
             [logging]\n\
             level = \"warn\"\n",
            scratch.display(),
        ),
    )
    .expect("write bind-fail config");

    let child = tokio::process::Command::new(kernel_binary())
        .arg("--config-dir")
        .arg(&config_dir)
        .arg("--allow-anonymous")
        .env("INDRA_API_KEYS", API_KEY)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn kernel with occupied port");

    let output = timeout(BOOT, child.wait_with_output())
        .await
        .expect("kernel exits before boot timeout")
        .expect("collect kernel output");
    drop(blocker);
    let _ = std::fs::remove_dir_all(&scratch);
    let _ = std::fs::remove_dir_all(&config_dir);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "kernel exits non-zero when the enabled listener cannot bind"
    );
    assert!(
        stderr.contains("listeners tcp:default"),
        "stderr names the failed listener: {stderr}"
    );

    let kernel = boot_kernel("listener-bind", None, "").await;
    let http = bounded_http_client();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let auth_header = format!("Bearer {API_KEY}");

    let list_resp = timeout(
        STEP,
        http.get(format!("{base}/api/v1/listeners"))
            .header("Authorization", &auth_header)
            .send(),
    )
    .await
    .expect("get listeners in time")
    .expect("get listeners");
    assert_eq!(list_resp.status(), StatusCode::OK);
    let rows: Vec<serde_json::Value> = timeout(STEP, list_resp.json())
        .await
        .expect("parse listeners json in time")
        .expect("parse listeners json");
    let tcp_row = rows
        .iter()
        .find(|row| row.get("id").and_then(serde_json::Value::as_str) == Some("tcp:default"))
        .expect("tcp:default listener row is present");
    assert_eq!(
        tcp_row.get("running").and_then(serde_json::Value::as_bool),
        Some(true)
    );
    let expected_bind = format!("127.0.0.1:{}", kernel.mqtt_port);
    assert_eq!(
        tcp_row.get("bind").and_then(serde_json::Value::as_str),
        Some(expected_bind.as_str())
    );

    let invalid_bind = "256.256.256.256:1883";
    let put_resp = timeout(
        STEP,
        http.put(format!("{base}/api/v1/listeners/tcp:default"))
            .header("Authorization", &auth_header)
            .json(&json!({
                "type": "tcp",
                "bind": invalid_bind,
            }))
            .send(),
    )
    .await
    .expect("put invalid listener bind in time")
    .expect("put invalid listener bind");
    assert_eq!(put_resp.status(), StatusCode::BAD_REQUEST);
    let put_err: serde_json::Value = timeout(STEP, put_resp.json())
        .await
        .expect("parse invalid bind error json in time")
        .expect("parse invalid bind error json");
    assert_eq!(
        put_err.get("code").and_then(serde_json::Value::as_str),
        Some("BAD_REQUEST")
    );
    let message = put_err
        .get("message")
        .and_then(serde_json::Value::as_str)
        .expect("invalid bind error includes message");
    assert!(
        message.contains("bind") && message.contains(invalid_bind),
        "invalid bind error reports the failed bind address: {message}"
    );

    let after_resp = timeout(
        STEP,
        http.get(format!("{base}/api/v1/listeners"))
            .header("Authorization", &auth_header)
            .send(),
    )
    .await
    .expect("get listeners after failed rebind in time")
    .expect("get listeners after failed rebind");
    assert_eq!(after_resp.status(), StatusCode::OK);
    let after_rows: Vec<serde_json::Value> = timeout(STEP, after_resp.json())
        .await
        .expect("parse listeners after failed rebind in time")
        .expect("parse listeners after failed rebind");
    let after_tcp = after_rows
        .iter()
        .find(|row| row.get("id").and_then(serde_json::Value::as_str) == Some("tcp:default"))
        .expect("tcp:default listener row remains present");
    assert_eq!(
        after_tcp
            .get("running")
            .and_then(serde_json::Value::as_bool),
        Some(false)
    );
    assert_eq!(
        after_tcp.get("bind").and_then(serde_json::Value::as_str),
        Some(expected_bind.as_str())
    );

    kernel.finish().await;
}

/// Switching a listener to unlimited connections accepts concurrent clients past its prior cap.
#[tokio::test]
async fn tc_028_unlimited_listener_accepts_connections_past_prior_cap() {
    let kernel = boot_kernel("unlimited-conn", Some(INITIAL_MAX_CONNECTIONS), "").await;
    let http = bounded_http_client();
    let base = format!("http://127.0.0.1:{}", kernel.api_port);
    let auth_header = format!("Bearer {API_KEY}");

    let update_resp = timeout(
        STEP,
        http.put(format!("{base}/api/v1/listeners/tcp:default"))
            .header("Authorization", &auth_header)
            .json(&json!({ "max_connections": "infinity" }))
            .send(),
    )
    .await
    .expect("update listener max_connections in time")
    .expect("update listener max_connections");
    assert_eq!(update_resp.status(), StatusCode::OK);
    let updated: serde_json::Value = timeout(STEP, update_resp.json())
        .await
        .expect("parse updated listener in time")
        .expect("parse updated listener");
    assert_eq!(
        updated
            .get("max_connections")
            .and_then(serde_json::Value::as_str),
        Some("infinity")
    );

    let restart_resp = timeout(
        STEP,
        http.post(format!("{base}/api/v1/listeners/tcp:default/restart"))
            .header("Authorization", &auth_header)
            .send(),
    )
    .await
    .expect("restart listener in time")
    .expect("restart listener");
    assert_eq!(restart_resp.status(), StatusCode::OK);

    let mut clients = Vec::with_capacity(UNLIMITED_PROBE_CLIENTS);
    for idx in 0..UNLIMITED_PROBE_CLIENTS {
        let mut sock = dial(kernel.mqtt_port).await;
        let client_id = format!("tc28-unlim-{idx}");
        assert!(!connect_client(&mut sock, &client_id, true, MQTT_KEEPALIVE_SECS).await);
        clients.push(sock);
    }
    assert_eq!(clients.len(), UNLIMITED_PROBE_CLIENTS);

    drop(clients);
    kernel.finish().await;
}

/// An abrupt peer close without DISCONNECT publishes the stored last will to a subscriber.
#[tokio::test]
async fn tc_028_abrupt_socket_close_publishes_last_will() {
    let kernel = boot_kernel("abrupt-close", None, "").await;

    let will_topic = "will/abrupt-close";
    let will_payload = b"peer-dropped";
    let mut sender = dial(kernel.mqtt_port).await;
    send(
        &mut sender,
        &connect311_will("will-sender", MQTT_KEEPALIVE_SECS, will_topic, will_payload),
    )
    .await;
    let (head, body) = recv(&mut sender).await;
    assert_eq!(head, MQTT_CONNACK_HEADER);
    assert_eq!(parse_connack311(&body), (false, MQTT_CONNACK_ACCEPTED));

    let mut sub = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sub, "will-receiver", true, MQTT_KEEPALIVE_SECS).await);

    send(
        &mut sub,
        &subscribe(MQTT_PACKET_ID_FIRST, &[(will_topic, MQTT_QOS1)]),
    )
    .await;
    let (head, _) = recv(&mut sub).await;
    assert_eq!(head, MQTT_SUBACK_HEADER);

    drop(sender);

    let (head, body) = recv(&mut sub).await;
    assert_eq!(head, MQTT_PUBLISH_QOS0_HEADER);
    let pub_msg = parse_publish(head, &body);
    assert_eq!(pub_msg.topic, will_topic);
    assert_eq!(pub_msg.payload.as_slice(), will_payload);

    kernel.finish().await;
}

/// A malformed MQTT fixed header closes only that connection and keeps the kernel healthy.
#[tokio::test]
async fn tc_028_corrupted_frame_closes_connection() {
    let kernel = boot_kernel("corrupted-frame", None, "").await;

    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "corrupted-client", true, MQTT_KEEPALIVE_SECS).await);

    send(&mut sock, MALFORMED_VARINT_FRAME).await;
    assert_peer_closed(&mut sock, "corrupted frame closes connection").await;

    let mut healthy = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut healthy, "corrupted-sibling", true, MQTT_KEEPALIVE_SECS).await);

    kernel.finish().await;
}

/// A peer write half-close ends the connection abnormally and leaves the kernel healthy.
#[tokio::test]
async fn tc_028_socket_eof_closes_and_keeps_kernel_healthy() {
    let kernel = boot_kernel("socket-eof", None, "").await;

    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "eof-client", true, MQTT_KEEPALIVE_SECS).await);

    timeout(STEP, sock.shutdown())
        .await
        .expect("shutdown write half in time")
        .expect("shutdown write half");
    assert_peer_closed(&mut sock, "socket EOF closes connection").await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock2, "eof-sibling", true, MQTT_KEEPALIVE_SECS).await);

    kernel.finish().await;
}

/// A valid non-CONNECT first packet closes that connection and leaves the kernel healthy.
#[tokio::test]
async fn tc_028_non_connect_first_packet_closes_connection() {
    let kernel = boot_kernel("non-connect-first", None, "").await;

    let mut sock = dial(kernel.mqtt_port).await;
    send(&mut sock, NON_CONNECT_FIRST_PACKET).await;
    assert_peer_closed(&mut sock, "non-CONNECT first packet closes connection").await;

    let mut sock2 = dial(kernel.mqtt_port).await;
    assert!(
        !connect_client(
            &mut sock2,
            "first-packet-sibling",
            true,
            MQTT_KEEPALIVE_SECS
        )
        .await
    );

    kernel.finish().await;
}

/// A failed TLS handshake closes the raw socket without an MQTT DISCONNECT and keeps TLS serving.
#[tokio::test]
async fn tc_028_tls_handshake_failure_closes_without_mqtt_disconnect() {
    let cert_dir = std::env::temp_dir().join(format!("indramqtt-{}", tag("tls-err-certs")));
    std::fs::create_dir_all(&cert_dir).expect("create temp tls cert dir");
    let ca_key = rcgen::KeyPair::generate().expect("generate ca key");
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let ca_cert = ca_params.self_signed(&ca_key).expect("sign ca cert");
    let srv_key = rcgen::KeyPair::generate().expect("generate server key");
    let mut srv_params =
        rcgen::CertificateParams::new(vec!["127.0.0.1".into(), "localhost".into()])
            .expect("server params");
    srv_params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    let srv_cert = srv_params
        .signed_by(&srv_key, &ca_cert, &ca_key)
        .expect("sign server cert");
    let cert_path = cert_dir.join("server-cert.pem");
    let key_path = cert_dir.join("server-key.pem");
    std::fs::write(&cert_path, srv_cert.pem()).expect("write cert pem");
    std::fs::write(&key_path, srv_key.serialize_pem()).expect("write key pem");

    let tls_port = ephemeral_port();
    let extra_toml = format!(
        "\n[listeners.tls]\n\
         enabled = true\n\
         bind = \"127.0.0.1:{tls_port}\"\n\
         cert_file = \"{}\"\n\
         key_file = \"{}\"\n",
        cert_path.display(),
        key_path.display(),
    );
    let kernel = boot_kernel("tls-handshake-err", None, &extra_toml).await;

    let mut bad_tls = dial(tls_port).await;
    send(&mut bad_tls, NON_TLS_HANDSHAKE_BYTES).await;

    let mut reply = Vec::new();
    let mut buf = [0u8; TLS_REPLY_BUF_BYTES];
    loop {
        match timeout(STEP, bad_tls.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                reply.extend_from_slice(&buf[..n]);
                assert!(
                    reply.len() <= TLS_REPLY_BUF_BYTES,
                    "TLS handshake failure exceeds reply bound"
                );
            }
            Ok(Err(err))
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                break;
            }
            Ok(Err(err)) => panic!("unexpected read error after bad TLS bytes: {err}"),
            Err(_) => panic!("timed out waiting for TLS listener to close failed handshake"),
        }
    }
    let &first = reply
        .first()
        .expect("TLS listener writes a TLS alert before closing a failed handshake");
    assert_eq!(
        first, TLS_ALERT_CONTENT_TYPE,
        "failed TLS handshake emits a TLS alert record: {reply:?}"
    );
    assert_ne!(
        first, MQTT_DISCONNECT_HEADER,
        "failed TLS handshake never sends MQTT DISCONNECT"
    );

    let ca_pem = ca_cert.pem();
    let ca_certs: Vec<rustls::pki_types::CertificateDer<'static>> =
        rustls::pki_types::CertificateDer::pem_slice_iter(ca_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .expect("parse ca cert pem");
    let mut roots = rustls::RootCertStore::empty();
    for cert in ca_certs {
        roots.add(cert).expect("add ca root");
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let client_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("configure tls versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
    let server_name =
        rustls::pki_types::ServerName::try_from("127.0.0.1".to_string()).expect("tls server name");
    let tls_tcp = dial(tls_port).await;
    let mut tls_sock = timeout(STEP, connector.connect(server_name, tls_tcp))
        .await
        .expect("tls sibling handshake in time")
        .expect("tls listener accepts valid handshake after failed peer");
    timeout(
        STEP,
        tls_sock.write_all(&connect311("tls-err-sibling", true, MQTT_KEEPALIVE_SECS)),
    )
    .await
    .expect("tls connect write in time")
    .expect("tls connect write");
    let mut connack = [0u8; MQTT_CONNACK_LEN_BYTES];
    timeout(STEP, tls_sock.read_exact(&mut connack))
        .await
        .expect("tls connack read in time")
        .expect("tls connack read");
    assert_eq!(
        connack,
        [
            MQTT_CONNACK_HEADER,
            MQTT_CONNACK_REMAINING_LEN,
            MQTT_CONNACK_FLAGS_CLEAN,
            MQTT_CONNACK_ACCEPTED,
        ],
        "TLS listener serves valid MQTT CONNECT after handshake error"
    );

    kernel.finish().await;
    let _ = std::fs::remove_dir_all(&cert_dir);
}
