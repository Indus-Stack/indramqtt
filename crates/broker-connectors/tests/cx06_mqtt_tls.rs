//! Integration tests for CX-06: `mqtts://` TLS across `mqtt_bridge`, `mqtt_source`, and `sparkplug_b`.

use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use broker_connectors::cloud_tls::{read_client_connect, test_certs, TlsClientOptions};
use broker_connectors::mqtt_bridge::{
    MqttBridgeProtocol, MqttBridgeSink, MqttBridgeSinkConfig, RumqttcMqttBridgeTransport,
};
use broker_connectors::mqtt_source::{
    run_mqtt_source, MqttSourceConfig, MqttSourceEvent, MqttSourceHandler, MqttSourceMessage,
};
use broker_connectors::Sink;
use broker_connectors_enterprise::sparkplug_b::{
    RumqttcSparkplugTransport, SparkplugBSink, SparkplugSinkConfig, SPARKPLUG_TIER,
};
use broker_protocol::wire::{decode_publish, encode_publish, fixed_header_for_level, PublishOut};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{watch, Mutex};
use tokio_rustls::TlsAcceptor;

struct TestPki {
    ca_pem: String,
    srv_pem: String,
    srv_key: String,
    cli_pem: String,
    cli_key: String,
}

fn test_pki() -> &'static TestPki {
    static PKI: OnceLock<TestPki> = OnceLock::new();
    PKI.get_or_init(|| {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "indramqtt-cx06-ca");
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let srv_key = rcgen::KeyPair::generate().unwrap();
        let mut srv_params = rcgen::CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        srv_params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
                Ipv4Addr::LOCALHOST,
            )));
        let srv_cert = srv_params.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();

        let cli_key = rcgen::KeyPair::generate().unwrap();
        let mut cli_params =
            rcgen::CertificateParams::new(vec!["cx06-client".to_string()]).unwrap();
        cli_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "cx06-client");
        let cli_cert = cli_params.signed_by(&cli_key, &ca_cert, &ca_key).unwrap();

        TestPki {
            ca_pem: ca_cert.pem(),
            srv_pem: srv_cert.pem(),
            srv_key: srv_key.serialize_pem(),
            cli_pem: cli_cert.pem(),
            cli_key: cli_key.serialize_pem(),
        }
    })
}

fn write_temp_pem(name: &str, pem: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("indramqtt-cx06-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    std::fs::write(&path, pem).unwrap();
    path
}

async fn read_one_packet<S: AsyncReadExt + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
) -> (u8, u8, Vec<u8>) {
    loop {
        if let Some(h) = fixed_header_for_level(buf, 4).unwrap() {
            let total = h.packet_len();
            if buf.len() >= total {
                let body = buf[h.header_len..total].to_vec();
                let pt = h.kind << 4;
                let fl = h.flags;
                buf.drain(..total);
                return (pt, fl, body);
            }
        }
        let mut tmp = [0u8; 2048];
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "unexpected EOF reading MQTT packet");
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn bridge_config(port: u16, tls: Option<TlsClientOptions>) -> MqttBridgeSinkConfig {
    MqttBridgeSinkConfig {
        broker_address: format!("mqtts://127.0.0.1:{port}"),
        client_id: "cx06-bridge-client".to_string(),
        clean_start: true,
        username: None,
        password: None,
        keep_alive_secs: 30,
        topic_prefix: None,
        topic_template: None,
        payload_template: None,
        qos_override: Some(0),
        retain_override: Some(false),
        max_inflight: Some(100),
        max_batch_size: Some(1),
        linger_ms: Some(10),
        protocol: MqttBridgeProtocol::V311,
        tls,
    }
}

#[tokio::test]
async fn cx06_mqtt_bridge_publishes_over_tls_with_custom_ca_and_rejects_untrusted() {
    let pki = test_pki();
    let ca_path = write_temp_pem("ca.pem", &pki.ca_pem);
    let server_cfg = test_certs::server_config(&pki.srv_pem, &pki.srv_key, None).unwrap();
    let acceptor = TlsAcceptor::from(server_cfg);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let received = Arc::new(Mutex::new(Vec::new()));
    let received_srv = Arc::clone(&received);

    let server = tokio::spawn(async move {
        // 1) Trusted connection: CONNECT -> CONNACK -> PUBLISH
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let (cid, _, _) = read_client_connect(&mut tls).await.unwrap();
        assert_eq!(cid, "cx06-bridge-client");
        tls.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
        let mut buf = Vec::new();
        let (pt, fl, body) = read_one_packet(&mut tls, &mut buf).await;
        assert_eq!(pt, 0x30);
        let pub_pkt = decode_publish(fl, &body, 4).unwrap();
        received_srv
            .lock()
            .await
            .push((pub_pkt.topic.to_string(), pub_pkt.payload.to_vec()));

        // 2) Untrusted connection (no custom CA): handshake fails
        let (tcp, _) = listener.accept().await.unwrap();
        let _ = acceptor.accept(tcp).await;

        // 3) verify_none connection: handshake succeeds
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let _ = read_client_connect(&mut tls).await.unwrap();
        tls.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
    });

    // 1) Valid custom CA publishes
    let cfg = bridge_config(
        port,
        Some(TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: Some(ca_path),
            client_cert_file: None,
            client_key_file: None,
            source_policy: Default::default(),
        }),
    );
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&cfg).unwrap());
    let sink = MqttBridgeSink::new(cfg, transport).unwrap();
    sink.send(
        &Topic::new("sensors/temp").unwrap(),
        &Bytes::from_static(br#"{"c":22}"#),
        QoS::AtMostOnce,
    )
    .await
    .unwrap();
    sink.flush().await.unwrap();

    // 2) Untrusted server cert fails closed when verify_peer = true and no custom CA
    let untrusted_cfg = bridge_config(
        port,
        Some(TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: None,
            client_cert_file: None,
            client_key_file: None,
            source_policy: Default::default(),
        }),
    );
    let untrusted = RumqttcMqttBridgeTransport::new(&untrusted_cfg).unwrap();
    use broker_connectors::MqttBridgeTransport as _;
    assert!(
        untrusted.connect().await.is_err(),
        "verify_peer=true must reject untrusted CA"
    );

    // 3) verify_peer = false (verify_none) accepts self-signed/unknown CA
    let verify_none_cfg = bridge_config(
        port,
        Some(TlsClientOptions {
            enable: true,
            verify_peer: false,
            ca_cert_file: None,
            client_cert_file: None,
            client_key_file: None,
            source_policy: Default::default(),
        }),
    );
    let verify_none = RumqttcMqttBridgeTransport::new(&verify_none_cfg).unwrap();
    verify_none.connect().await.unwrap();

    // 4) Half-configured mTLS fails closed at construction
    let half_mtls = bridge_config(
        port,
        Some(TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: None,
            client_cert_file: Some(write_temp_pem("cli_only.pem", &pki.cli_pem)),
            client_key_file: None,
            source_policy: Default::default(),
        }),
    );
    assert!(RumqttcMqttBridgeTransport::new(&half_mtls).is_err());

    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        received.lock().await.as_slice(),
        &[("sensors/temp".to_string(), br#"{"c":22}"#.to_vec())]
    );
}

#[tokio::test]
async fn cx06_mqtt_bridge_mtls_client_cert_authenticates() {
    let pki = test_pki();
    let ca_path = write_temp_pem("mtls_ca.pem", &pki.ca_pem);
    let cli_cert_path = write_temp_pem("mtls_cli.pem", &pki.cli_pem);
    let cli_key_path = write_temp_pem("mtls_cli.key", &pki.cli_key);

    let server_cfg =
        test_certs::server_config(&pki.srv_pem, &pki.srv_key, Some(&pki.ca_pem)).unwrap();
    let acceptor = TlsAcceptor::from(server_cfg);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let _ = read_client_connect(&mut tls).await.unwrap();
        tls.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
        let mut buf = Vec::new();
        let (pt, fl, body) = read_one_packet(&mut tls, &mut buf).await;
        assert_eq!(pt, 0x30);
        let pub_pkt = decode_publish(fl, &body, 4).unwrap();
        assert_eq!(pub_pkt.topic, "mtls/ok");
    });

    let cfg = bridge_config(
        port,
        Some(TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: Some(ca_path),
            client_cert_file: Some(cli_cert_path),
            client_key_file: Some(cli_key_path),
            source_policy: Default::default(),
        }),
    );
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&cfg).unwrap());
    let sink = MqttBridgeSink::new(cfg, transport).unwrap();
    sink.send(
        &Topic::new("mtls/ok").unwrap(),
        &Bytes::from_static(b"ok"),
        QoS::AtMostOnce,
    )
    .await
    .unwrap();
    sink.flush().await.unwrap();

    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap();
}

struct CaptureSourceHandler {
    events: Mutex<Vec<MqttSourceEvent>>,
    notify: tokio::sync::Notify,
}

#[async_trait]
impl MqttSourceHandler for CaptureSourceHandler {
    async fn on_event(&self, event: MqttSourceEvent) {
        self.events.lock().await.push(event);
        self.notify.notify_waiters();
    }
}

#[tokio::test]
async fn cx06_mqtt_source_subscribes_and_delivers_over_tls() {
    let pki = test_pki();
    let ca_path = write_temp_pem("src_ca.pem", &pki.ca_pem);
    let server_cfg = test_certs::server_config(&pki.srv_pem, &pki.srv_key, None).unwrap();
    let acceptor = TlsAcceptor::from(server_cfg);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let (cid, _, _) = read_client_connect(&mut tls).await.unwrap();
        assert_eq!(cid, "cx06-src-1");
        tls.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();

        let mut buf = Vec::new();
        let (pt, _, body) = read_one_packet(&mut tls, &mut buf).await;
        assert_eq!(pt, 0x80, "expected SUBSCRIBE");
        let pid = u16::from_be_bytes([body[0], body[1]]);
        tls.write_all(&[0x90, 0x03, (pid >> 8) as u8, pid as u8, 0x00])
            .await
            .unwrap();

        let mut pub_frame = Vec::new();
        encode_publish(
            &PublishOut {
                topic: "sensors/tls",
                payload: b"hello-tls",
                qos: QoS::AtMostOnce.into(),
                retain: false,
                dup: false,
                packet_id: 0,
                alias: 0,
                subscription_id: 0,
                subscription_ids: &[],
                payload_format: 0,
                message_expiry: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: &[],
            },
            4,
            &mut pub_frame,
        )
        .unwrap();
        tls.write_all(&pub_frame).await.unwrap();
        tls.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
    });

    let handler = Arc::new(CaptureSourceHandler {
        events: Mutex::new(Vec::new()),
        notify: tokio::sync::Notify::new(),
    });
    let (stop_tx, stop_rx) = watch::channel(false);
    let cfg = MqttSourceConfig {
        host: "127.0.0.1".to_string(),
        port,
        client_id: "cx06-src-1".to_string(),
        username: None,
        password: None,
        keep_alive_secs: 30,
        clean_session: true,
        topic: "sensors/#".to_string(),
        previous_topics: Vec::new(),
        qos: 0,
        retry_delay: Duration::from_millis(50),
        connection_timeout: Some(Duration::from_secs(5)),
        tls: Some(TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: Some(ca_path),
            client_cert_file: None,
            client_key_file: None,
            source_policy: Default::default(),
        }),
    };
    let task = tokio::spawn(run_mqtt_source(
        cfg,
        Arc::clone(&handler) as Arc<dyn MqttSourceHandler>,
        stop_rx,
    ));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        {
            let evs = handler.events.lock().await;
            if evs.iter().any(|e| {
                matches!(
                    e,
                    MqttSourceEvent::Message(MqttSourceMessage { topic, payload, .. })
                    if topic == "sensors/tls" && payload.as_ref() == b"hello-tls"
                )
            }) {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for TLS source message"
        );
        let _ = tokio::time::timeout(Duration::from_millis(200), handler.notify.notified()).await;
    }

    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn cx06_sparkplug_b_delivers_over_tls() {
    let pki = test_pki();
    let ca_path = write_temp_pem("spb_ca.pem", &pki.ca_pem);
    let server_cfg = test_certs::server_config(&pki.srv_pem, &pki.srv_key, None).unwrap();
    let acceptor = TlsAcceptor::from(server_cfg);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let received: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let received_srv = Arc::clone(&received);

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let (cid, _, _) = read_client_connect(&mut tls).await.unwrap();
        assert_eq!(cid, "cx06-spb-1");
        tls.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
        let mut buf = Vec::new();
        let (pt, fl, body) = read_one_packet(&mut tls, &mut buf).await;
        assert_eq!(pt, 0x30);
        let pub_pkt = decode_publish(fl, &body, 4).unwrap();
        received_srv.lock().await.push(pub_pkt.topic.to_string());
    });

    let url = format!("mqtts://127.0.0.1:{port}");
    let tls_opts = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path),
        client_cert_file: None,
        client_key_file: None,
        source_policy: Default::default(),
    };
    let transport = Arc::new(
        RumqttcSparkplugTransport::new_with_tls(&url, Some("cx06-spb-1"), Some(tls_opts)).unwrap(),
    );
    let config = SparkplugSinkConfig {
        topic_prefix: Some("spBv1.0/plant1".to_string()),
        tier: SPARKPLUG_TIER.to_string(),
        batch_size: Some(1),
        linger_ms: Some(0),
        timeout_ms: Some(5000),
        mqtt_url: Some(url),
        client_id: Some("cx06-spb-1".to_string()),
        max_aliases: Some(100),
    };
    let sink = SparkplugBSink::new(config, transport).unwrap();
    sink.send(
        &Topic::new("spBv1.0/plant1/NDATA/node1").unwrap(),
        &Bytes::from_static(br#"{"metrics":{"temp":42}}"#),
        QoS::AtLeastOnce,
    )
    .await
    .unwrap();
    sink.flush().await.unwrap();

    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        received.lock().await.as_slice(),
        &["spBv1.0/plant1/NDATA/node1".to_string()]
    );
}

#[test]
fn cx06_tls_options_from_connector_json_reads_parameters_and_env() {
    let pki = test_pki();
    let ca_path = write_temp_pem("env_ca.pem", &pki.ca_pem);
    let env_name = "CX06_TEST_CA_PATH";
    std::env::set_var(env_name, ca_path.to_string_lossy().as_ref());
    let doc = serde_json::json!({
        "parameters": {
            "ssl": {
                "enable": true,
                "verify": "verify_peer",
                "cacertfile": format!("env:{env_name}"),
            }
        }
    });
    let opts = broker_connectors::mqtt_tls_transport::tls_options_from_connector_json(&doc, false)
        .unwrap()
        .expect("parameters.ssl should produce TlsClientOptions");
    assert!(opts.enable);
    assert!(opts.verify_peer);
    assert_eq!(opts.ca_cert_file, Some(ca_path));
    std::env::remove_var(env_name);
}

#[tokio::test]
async fn cx06_mqtt_bridge_uses_tls_when_config_tls_enable_is_true() {
    let pki = test_pki();
    let ca_path = write_temp_pem("cfg_tls_ca.pem", &pki.ca_pem);
    let server_cfg = test_certs::server_config(&pki.srv_pem, &pki.srv_key, None).unwrap();
    let acceptor = TlsAcceptor::from(server_cfg);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut tls = acceptor.accept(tcp).await.unwrap();
        let (cid, _, _) = read_client_connect(&mut tls).await.unwrap();
        assert_eq!(cid, "cx06-cfg-tls");
        tls.write_all(&[0x20, 0x02, 0x00, 0x00]).await.unwrap();
        let mut buf = Vec::new();
        let (pt, fl, body) = read_one_packet(&mut tls, &mut buf).await;
        assert_eq!(pt, 0x30);
        let pub_pkt = decode_publish(fl, &body, 4).unwrap();
        assert_eq!(pub_pkt.topic, "bridge/cfg-tls");
    });

    let cfg = MqttBridgeSinkConfig {
        broker_address: format!("127.0.0.1:{port}"),
        client_id: "cx06-cfg-tls".to_string(),
        clean_start: true,
        username: None,
        password: None,
        keep_alive_secs: 30,
        topic_prefix: None,
        topic_template: Some("${topic}".to_string()),
        payload_template: None,
        qos_override: Some(0),
        retain_override: None,
        max_inflight: Some(16),
        max_batch_size: Some(1),
        linger_ms: Some(0),
        protocol: MqttBridgeProtocol::V311,
        tls: Some(TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: Some(ca_path),
            client_cert_file: None,
            client_key_file: None,
            source_policy: Default::default(),
        }),
    };
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&cfg).unwrap());
    let sink = MqttBridgeSink::new(cfg, transport).unwrap();
    sink.send(
        &Topic::new("bridge/cfg-tls").unwrap(),
        &Bytes::from_static(b"ok"),
        QoS::AtMostOnce,
    )
    .await
    .unwrap();
    sink.flush().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap();
}
