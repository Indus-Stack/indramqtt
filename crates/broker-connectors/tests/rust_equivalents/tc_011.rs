use broker_connectors::mqtt_bridge::{
    parse_bridge_address, BridgeEndpoint, MqttBridgeProtocol, MqttBridgeSink, MqttBridgeSinkConfig,
    MqttBridgeTransport, RumqttcMqttBridgeTransport,
};
use broker_connectors::ConnectorError;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// `BackoffState::failure` sets a 2s (`2^1`) delay on the first error;
/// 200ms margin ensures the retry window is open.
const FIRST_BACKOFF_WAIT: Duration = Duration::from_millis(2_200);

/// Bounded wait for asynchronous background pump delivery to the peer.
const PEER_DELIVERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Poll interval while waiting for peer delivery.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Bounded wait for test peer task shutdown.
const SERVER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

type ReceivedMessages = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct NullBrokerSink;

#[async_trait::async_trait]
impl BrokerSink for NullBrokerSink {
    async fn publish(
        &self,
        _topic: Topic,
        _payload: Bytes,
        _qos: QoS,
        _retain: bool,
    ) -> std::result::Result<(), RuleEngineError> {
        Ok(())
    }
}

fn mqtt_bridge_test_config(port: u16) -> MqttBridgeSinkConfig {
    MqttBridgeSinkConfig {
        broker_address: format!("mqtt://127.0.0.1:{port}"),
        client_id: "indra-bridge-test".to_string(),
        clean_start: true,
        username: None,
        password: None,
        keep_alive_secs: 60,
        topic_prefix: None,
        topic_template: None,
        payload_template: None,
        qos_override: None,
        retain_override: None,
        max_inflight: Some(10_000),
        max_batch_size: Some(1),
        linger_ms: Some(0),
        protocol: MqttBridgeProtocol::V311,
        tls: None,
    }
}

async fn read_mqtt_packet(stream: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut header = [0u8; 1];
    stream.read_exact(&mut header).await?;
    let mut multiplier = 1usize;
    let mut remaining_len = 0usize;
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b).await?;
        remaining_len += ((b[0] & 0x7F) as usize) * multiplier;
        if (b[0] & 0x80) == 0 {
            break;
        }
        multiplier *= 128;
    }
    let mut body = vec![0u8; remaining_len];
    if remaining_len > 0 {
        stream.read_exact(&mut body).await?;
    }
    Ok((header[0], body))
}

fn validate_v311_connect(pkt_type: u8, body: &[u8], expected_client_id: &str) {
    assert_eq!(pkt_type & 0xF0, 0x10, "expected MQTT CONNECT packet");
    assert!(body.len() >= 12, "CONNECT body too short: {}", body.len());
    assert_eq!(
        &body[0..7],
        &[0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04],
        "expected MQTT 3.1.1 protocol header"
    );
    let cid_len = u16::from_be_bytes([body[10], body[11]]) as usize;
    assert!(
        body.len() >= 12 + cid_len,
        "CONNECT client_id truncated: {} < {}",
        body.len(),
        12 + cid_len
    );
    let cid = std::str::from_utf8(&body[12..12 + cid_len]).expect("utf8 client_id");
    assert_eq!(cid, expected_client_id, "unexpected bridge client_id");
}

fn spawn_validating_mqtt_peer(
    listener: TcpListener,
    expected_client_id: &'static str,
    received: ReceivedMessages,
) -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let mut conns = Vec::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    for h in conns {
                        let _: tokio::task::JoinHandle<()> = h;
                        h.abort();
                    }
                    drop(listener);
                    break;
                }
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else {
                        break;
                    };
                    let received = received.clone();
                    let conn_task = tokio::spawn(async move {
                        let Ok((pkt_type, body)) = read_mqtt_packet(&mut stream).await else {
                            return;
                        };
                        validate_v311_connect(pkt_type, &body, expected_client_id);
                        if stream.write_all(&[0x20, 0x02, 0x00, 0x00]).await.is_err() {
                            return;
                        }
                        while let Ok((pkt_type, body)) = read_mqtt_packet(&mut stream).await {
                            match pkt_type & 0xF0 {
                                0x30 => {
                                    if body.len() < 2 {
                                        break;
                                    }
                                    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
                                    if body.len() < 2 + topic_len {
                                        break;
                                    }
                                    let topic = std::str::from_utf8(&body[2..2 + topic_len])
                                        .expect("utf8 topic")
                                        .to_string();
                                    let qos = (pkt_type >> 1) & 0x03;
                                    let mut pos = 2 + topic_len;
                                    if qos > 0 {
                                        if body.len() < pos + 2 {
                                            break;
                                        }
                                        let pid = [body[pos], body[pos + 1]];
                                        pos += 2;
                                        if qos == 1
                                            && stream.write_all(&[0x40, 0x02, pid[0], pid[1]]).await.is_err()
                                        {
                                            break;
                                        }
                                    }
                                    if pos <= body.len() {
                                        received.lock().expect("lock").push((topic, body[pos..].to_vec()));
                                    }
                                }
                                0xC0 => {
                                    if stream.write_all(&[0xD0, 0x00]).await.is_err() {
                                        break;
                                    }
                                }
                                0xE0 => break,
                                _ => {}
                            }
                        }
                    });
                    conns.push(conn_task);
                }
            }
        }
    });
    (stop_tx, handle)
}

async fn wait_for_received(
    received: &ReceivedMessages,
    expected_len: usize,
) -> Vec<(String, Vec<u8>)> {
    tokio::time::timeout(PEER_DELIVERY_TIMEOUT, async {
        loop {
            {
                let guard = received.lock().expect("lock");
                if guard.len() >= expected_len {
                    return guard.clone();
                }
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .expect("peer receives expected messages within timeout")
}

fn setup_bridge_rule(
    engine: &RuleEngine,
    connector_id: &str,
    topic_filter: &str,
    sink: Arc<MqttBridgeSink>,
) {
    engine.connectors().register(connector_id, sink);
    engine.ensure_action_metrics(connector_id);
    engine
        .create_rule(
            format!("rule-{connector_id}"),
            TopicFilter::new(topic_filter).expect("valid topic filter"),
            None,
            true,
            vec![RuleAction::ForwardConnector {
                connector_id: connector_id.to_string(),
            }],
        )
        .expect("create bridge rule");
}

#[tokio::test]
async fn tc_011_mqtt_bridge_closed_connection_reason_classified() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();

    // Accept the TCP connection, validate CONNECT, and close without CONNACK.
    let peer_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let (pkt_type, body) = read_mqtt_packet(&mut stream).await.expect("read connect");
        validate_v311_connect(pkt_type, &body, "indra-bridge-test");
        drop(stream);
    });

    let config = mqtt_bridge_test_config(port);
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("valid transport"));
    let sink = Arc::new(MqttBridgeSink::new(config, transport).expect("valid sink"));

    let engine = RuleEngine::new(65_536, BackpressurePolicy::DropOldest);
    setup_bridge_rule(&engine, "bridge-closed", "sensors/#", sink.clone());
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);

    let topic = Topic::new("sensors/t1").expect("valid topic");
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(b"test"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;

    let metrics = engine
        .action_metrics_snapshot_for("bridge-closed")
        .expect("action metrics exist");
    assert_eq!(metrics.failed, 1, "rule action records failure on EOF");
    assert_eq!(metrics.success, 0, "rule action must not succeed on EOF");
    assert_eq!(
        sink.buffered_rows(),
        1,
        "connection error restores row for retry instead of dropping"
    );
    assert_eq!(sink.sent_records(), 0);

    tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, peer_task)
        .await
        .expect("peer task finishes")
        .expect("peer task succeeds");
}

#[tokio::test]
async fn tc_011_mqtt_bridge_pool_query_errors_classified() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let config = mqtt_bridge_test_config(port);
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("valid transport"));
    let sink = Arc::new(MqttBridgeSink::new(config, transport).expect("valid sink"));

    let engine = RuleEngine::new(65_536, BackpressurePolicy::DropOldest);
    setup_bridge_rule(&engine, "bridge-pool", "sensors/#", sink.clone());
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);

    let topic = Topic::new("sensors/t1").expect("valid topic");
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(b"test"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;

    let metrics = engine
        .action_metrics_snapshot_for("bridge-pool")
        .expect("action metrics exist");
    assert_eq!(metrics.failed, 1);
    assert_eq!(metrics.dropped, 0);
    assert_eq!(
        sink.buffered_rows(),
        1,
        "unavailable transport preserves message for retry"
    );

    let listener2 = TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("rebind loopback");
    let received = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, server_handle) =
        spawn_validating_mqtt_peer(listener2, "indra-bridge-test", received.clone());

    tokio::time::sleep(FIRST_BACKOFF_WAIT).await;
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(b"test2"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;

    let metrics_after = engine
        .action_metrics_snapshot_for("bridge-pool")
        .expect("action metrics exist");
    assert_eq!(metrics_after.success, 1);
    assert_eq!(sink.sent_records(), 2);
    assert_eq!(sink.buffered_rows(), 0);

    let delivered = wait_for_received(&received, 2).await;
    assert_eq!(
        delivered,
        vec![
            ("sensors/t1".to_string(), b"test".to_vec()),
            ("sensors/t1".to_string(), b"test2".to_vec()),
        ]
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, server_handle).await;

    // Non-MQTT peer response fails fast on rule dispatch.
    let bad_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind bad peer");
    let bad_port = bad_listener.local_addr().expect("bad peer addr").port();
    let bad_task = tokio::spawn(async move {
        let (mut stream, _) = bad_listener.accept().await.expect("accept");
        let (pkt_type, body) = read_mqtt_packet(&mut stream).await.expect("read connect");
        validate_v311_connect(pkt_type, &body, "indra-bridge-test");
        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await;
    });

    let bad_config = mqtt_bridge_test_config(bad_port);
    let bad_transport =
        Arc::new(RumqttcMqttBridgeTransport::new(&bad_config).expect("valid transport"));
    let bad_sink = Arc::new(MqttBridgeSink::new(bad_config, bad_transport).expect("valid sink"));
    setup_bridge_rule(&engine, "bridge-nonmqtt", "nonmqtt/#", bad_sink.clone());

    let bad_topic = Topic::new("nonmqtt/t1").expect("valid topic");
    engine
        .dispatch_ingress(
            &bad_topic,
            &Bytes::from_static(b"not-mqtt"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;

    let bad_metrics = engine
        .action_metrics_snapshot_for("bridge-nonmqtt")
        .expect("action metrics exist");
    assert_eq!(bad_metrics.failed, 1);
    assert_eq!(bad_metrics.success, 0);
    assert_eq!(bad_sink.sent_records(), 0);

    tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, bad_task)
        .await
        .expect("bad peer finishes")
        .expect("bad peer succeeds");
}

#[tokio::test]
async fn tc_011_mqtt_bridge_publish_while_tcp_closed_concurrently() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let config = mqtt_bridge_test_config(port);
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("valid transport"));
    let sink = Arc::new(MqttBridgeSink::new(config, transport).expect("valid sink"));

    let engine = RuleEngine::new(65_536, BackpressurePolicy::DropOldest);
    setup_bridge_rule(&engine, "bridge-retry", "sensors/#", sink.clone());
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);

    let topic = Topic::new("sensors/t1").expect("valid topic");
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(b"first"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;

    let metrics = engine
        .action_metrics_snapshot_for("bridge-retry")
        .expect("action metrics exist");
    assert_eq!(metrics.failed, 1);
    assert_eq!(sink.buffered_rows(), 1);
    assert_eq!(sink.sent_records(), 0);

    let listener2 = TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("rebind loopback");
    let received = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, server_handle) =
        spawn_validating_mqtt_peer(listener2, "indra-bridge-test", received.clone());

    tokio::time::sleep(FIRST_BACKOFF_WAIT).await;
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(b"second"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;

    let metrics_after = engine
        .action_metrics_snapshot_for("bridge-retry")
        .expect("action metrics exist");
    assert_eq!(metrics_after.success, 1);
    assert_eq!(sink.sent_records(), 2);
    assert_eq!(sink.buffered_rows(), 0);

    let delivered = wait_for_received(&received, 2).await;
    assert_eq!(
        delivered,
        vec![
            ("sensors/t1".to_string(), b"first".to_vec()),
            ("sensors/t1".to_string(), b"second".to_vec()),
        ]
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, server_handle).await;
}

#[test]
fn tc_011_mqtt_bridge_connector_server_scheme() {
    let valid_cases = [
        ("mqtt://[::1]:1883", "[::1]", 1883, false),
        ("mqtts://[::1]:8883", "[::1]", 8883, true),
        ("mqtt://127.0.0.1:1883", "127.0.0.1", 1883, false),
        ("[::1]:1883", "[::1]", 1883, false),
        ("127.0.0.1:1883", "127.0.0.1", 1883, false),
    ];

    for (address, expected_host, expected_port, expected_tls) in valid_cases {
        let parsed = parse_bridge_address(address).expect("valid bridge server address");
        assert_eq!(
            parsed,
            BridgeEndpoint {
                host: expected_host.to_string(),
                port: expected_port,
                tls: expected_tls,
            },
            "unexpected parsed endpoint for {address}"
        );

        let mut config = mqtt_bridge_test_config(expected_port);
        config.broker_address = address.to_string();
        assert!(
            RumqttcMqttBridgeTransport::new(&config).is_ok(),
            "transport accepts valid scheme/address {address}"
        );
    }

    let bad_address = "mqtt-tcp://[::1]:1883";
    let err = parse_bridge_address(bad_address).expect_err("unsupported scheme must fail");
    match err {
        ConnectorError::Dispatch(msg) => {
            assert!(
                msg.contains("mqtt bridge scheme must be mqtt:// or mqtts://"),
                "unexpected scheme error message: {msg}"
            );
        }
        other => panic!("expected Dispatch error for unsupported scheme, got {other:?}"),
    }

    let mut bad_config = mqtt_bridge_test_config(1883);
    bad_config.broker_address = bad_address.to_string();
    assert!(
        matches!(
            RumqttcMqttBridgeTransport::new(&bad_config),
            Err(ConnectorError::Dispatch(_))
        ),
        "transport rejects unsupported scheme {bad_address}"
    );
}

fn parse_publish_topic_and_pid(pkt_type: u8, body: &[u8]) -> (String, u8, Option<u16>) {
    let qos = (pkt_type >> 1) & 0x03;
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let topic = std::str::from_utf8(&body[2..2 + topic_len])
        .expect("utf8 publish topic")
        .to_string();
    let pid = if qos > 0 {
        Some(u16::from_be_bytes([
            body[2 + topic_len],
            body[3 + topic_len],
        ]))
    } else {
        None
    };
    (topic, qos, pid)
}

#[tokio::test]
async fn tc_011_mqtt_bridge_health_check_unresponsive_remote() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let delivered: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let delivered_srv = Arc::clone(&delivered);

    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut conn_idx = 0usize;
        loop {
            let (mut stream, _) = tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => match res {
                    Ok(pair) => pair,
                    Err(_) => break,
                },
            };
            conn_idx += 1;
            if conn_idx == 1 {
                // First connection: accept CONNECT, send CONNACK, read PUBLISH, withhold PUBACK.
                tokio::spawn(async move {
                    let (pkt, _) = read_mqtt_packet(&mut stream).await.expect("connect");
                    assert_eq!(pkt & 0xF0, 0x10);
                    stream
                        .write_all(&[0x20, 0x02, 0x00, 0x00])
                        .await
                        .expect("connack");
                    while read_mqtt_packet(&mut stream).await.is_ok() {}
                });
            } else {
                // Subsequent connections: healthy peer ACKs every PUBLISH.
                let (pkt, _) = read_mqtt_packet(&mut stream).await.expect("connect");
                assert_eq!(pkt & 0xF0, 0x10);
                stream
                    .write_all(&[0x20, 0x02, 0x00, 0x00])
                    .await
                    .expect("connack");
                let deliv = Arc::clone(&delivered_srv);
                tokio::spawn(async move {
                    while let Ok((pkt, body)) = read_mqtt_packet(&mut stream).await {
                        match pkt & 0xF0 {
                            0x30 => {
                                let (topic, qos, pid) = parse_publish_topic_and_pid(pkt, &body);
                                deliv.lock().expect("lock").push(topic);
                                if qos == 1 {
                                    if let Some(id) = pid {
                                        let [hi, lo] = id.to_be_bytes();
                                        let _ = stream.write_all(&[0x40, 0x02, hi, lo]).await;
                                    }
                                }
                            }
                            0xC0 => {
                                let _ = stream.write_all(&[0xD0, 0x00]).await;
                            }
                            0xE0 => break,
                            _ => {}
                        }
                    }
                });
            }
        }
    });

    let mut config = mqtt_bridge_test_config(port);
    config.keep_alive_secs = 1;
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("transport"));
    let sink = Arc::new(MqttBridgeSink::new(config, transport).expect("sink"));

    let engine = RuleEngine::new(64, BackpressurePolicy::DropOldest);
    let cid = "bridge-unresponsive";
    engine.connectors().register(cid, sink.clone());
    engine.ensure_action_metrics(cid);
    engine
        .create_rule(
            "r-unresp".to_string(),
            TopicFilter::new("sensors/#").expect("filter"),
            None,
            true,
            vec![RuleAction::ForwardConnector {
                connector_id: cid.to_string(),
            }],
        )
        .expect("rule");
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);

    engine
        .dispatch_ingress(
            &Topic::new("sensors/one").expect("topic"),
            &Bytes::from_static(b"1"),
            QoS::AtLeastOnce,
            &broker_sink,
        )
        .await;

    let m1 = engine.action_metrics_snapshot_for(cid).expect("metrics");
    assert_eq!(m1.failed, 1);
    assert_eq!(m1.success, 0);
    assert_eq!(sink.buffered_rows(), 1);

    tokio::time::sleep(FIRST_BACKOFF_WAIT).await;
    engine
        .dispatch_ingress(
            &Topic::new("sensors/two").expect("topic"),
            &Bytes::from_static(b"2"),
            QoS::AtLeastOnce,
            &broker_sink,
        )
        .await;

    let m2 = engine.action_metrics_snapshot_for(cid).expect("metrics");
    assert_eq!(m2.success, 1);
    assert_eq!(sink.buffered_rows(), 0);
    let got = delivered.lock().expect("lock").clone();
    assert_eq!(
        got,
        vec!["sensors/one".to_string(), "sensors/two".to_string()]
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_011_mqtt_bridge_idle_keepalive_timeout_reconnects_or_fails() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let server = tokio::spawn(async move {
        let mut conn_idx = 0usize;
        loop {
            let (mut stream, _) = tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => match res {
                    Ok(pair) => pair,
                    Err(_) => break,
                },
            };
            conn_idx += 1;
            if conn_idx == 1 {
                // Accept CONNECT, send CONNACK, read QoS 0 PUBLISH, then ignore PINGREQ.
                let _ = read_mqtt_packet(&mut stream).await;
                let _ = stream.write_all(&[0x20, 0x02, 0x00, 0x00]).await;
                tokio::spawn(async move {
                    while let Ok((pkt, _)) = read_mqtt_packet(&mut stream).await {
                        if (pkt & 0xF0) == 0xE0 {
                            break;
                        }
                        // Intentionally do not answer PINGREQ (0xC0).
                    }
                });
            } else {
                // Keep TcpListener bound, close new connections before CONNACK so redial fails closed.
                drop(stream);
            }
        }
    });

    let mut config = mqtt_bridge_test_config(port);
    config.keep_alive_secs = 1;
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("transport"));
    let sink = Arc::new(MqttBridgeSink::new(config, transport).expect("sink"));

    let engine = RuleEngine::new(64, BackpressurePolicy::DropOldest);
    let cid = "bridge-idle-ka";
    engine.connectors().register(cid, sink.clone());
    engine.ensure_action_metrics(cid);
    engine
        .create_rule(
            "r-idle".to_string(),
            TopicFilter::new("sensors/#").expect("filter"),
            None,
            true,
            vec![RuleAction::ForwardConnector {
                connector_id: cid.to_string(),
            }],
        )
        .expect("rule");
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);

    engine
        .dispatch_ingress(
            &Topic::new("sensors/qos0").expect("topic"),
            &Bytes::from_static(b"ok"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;
    assert_eq!(
        engine.action_metrics_snapshot_for(cid).expect("m").success,
        1
    );

    // Wait for keep_alive (1s) + rumqttc ping timeout (~2s).
    tokio::time::sleep(Duration::from_millis(2_800)).await;

    engine
        .dispatch_ingress(
            &Topic::new("sensors/qos0-after").expect("topic"),
            &Bytes::from_static(b"fail"),
            QoS::AtMostOnce,
            &broker_sink,
        )
        .await;
    let m2 = engine.action_metrics_snapshot_for(cid).expect("m");
    assert_eq!(m2.failed, 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_011_mqtt_bridge_pipelined_batch_and_concurrent_flush() {
    use broker_connectors::mqtt_bridge::SerializedMqttPacket;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let accept_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accept_count_srv = Arc::clone(&accept_count);
    let withhold_pubcomp = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let withhold_srv = Arc::clone(&withhold_pubcomp);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => match res {
                    Ok(pair) => pair,
                    Err(_) => break,
                },
            };
            accept_count_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let withhold = Arc::clone(&withhold_srv);
            tokio::spawn(async move {
                let Ok((pkt, _)) = read_mqtt_packet(&mut stream).await else {
                    return;
                };
                if (pkt & 0xF0) != 0x10 {
                    return;
                }
                if stream.write_all(&[0x20, 0x02, 0x00, 0x00]).await.is_err() {
                    return;
                }
                while let Ok((pkt, body)) = read_mqtt_packet(&mut stream).await {
                    match pkt & 0xF0 {
                        0x30 => {
                            let (_, qos, pid) = parse_publish_topic_and_pid(pkt, &body);
                            if let Some(id) = pid {
                                let [hi, lo] = id.to_be_bytes();
                                if qos == 1 {
                                    let _ = stream.write_all(&[0x40, 0x02, hi, lo]).await;
                                } else if qos == 2 {
                                    let _ = stream.write_all(&[0x50, 0x02, hi, lo]).await;
                                }
                            }
                        }
                        0x60 => {
                            if !withhold.load(std::sync::atomic::Ordering::SeqCst) {
                                let _ = stream.write_all(&[0x70, 0x02, body[0], body[1]]).await;
                            }
                        }
                        0xC0 => {
                            let _ = stream.write_all(&[0xD0, 0x00]).await;
                        }
                        0xE0 => break,
                        _ => {}
                    }
                }
            });
        }
    });

    let mut config = mqtt_bridge_test_config(port);
    config.keep_alive_secs = 1;
    config.max_batch_size = Some(10);
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("transport"));
    transport.connect().await.expect("connect");

    let mk = |topic: &str, qos: u8, pid: u16| SerializedMqttPacket {
        bytes: Vec::new(),
        topic: topic.to_string(),
        qos,
        packet_id: pid,
        retain: false,
        payload: b"p".to_vec(),
    };

    // 1. Multi-message QoS 1/2 batch (>= 3 packets).
    let batch = vec![mk("t/1", 1, 1), mk("t/2", 2, 2), mk("t/3", 1, 3)];
    transport.publish_batch(&batch).await.expect("batch ok");

    // 2. Consecutive healthy reuse (accept_count == 1).
    transport.connect().await.expect("reuse connect");
    let batch2 = vec![mk("t/4", 1, 4), mk("t/5", 1, 5)];
    let batch3 = vec![mk("t/6", 2, 6), mk("t/7", 1, 7)];

    // 3. Serialized concurrent flushes on the same transport.
    let (r1, r2) = tokio::join!(
        transport.publish_batch(&batch2),
        transport.publish_batch(&batch3)
    );
    r1.expect("concurrent batch 1 ok");
    r2.expect("concurrent batch 2 ok");
    assert_eq!(
        accept_count.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "healthy session must reuse the single open TCP connection"
    );

    // 4. QoS 2 PUBCOMP timeout.
    withhold_pubcomp.store(true, std::sync::atomic::Ordering::SeqCst);
    let err = transport
        .publish_batch(&[mk("t/qos2-timeout", 2, 8)])
        .await
        .expect_err("missing PUBCOMP must fail");
    assert!(matches!(err, ConnectorError::Connection(_)));

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_011_mqtt_bridge_v5_reason_codes_disconnect_and_drop() {
    use broker_connectors::mqtt_bridge::SerializedMqttPacket;

    #[derive(Clone, Copy)]
    enum Mode {
        NoMatchingSubscribersOk,
        RejectPubAck,
        RejectPubRec,
        RejectPubComp,
        UnsolicitedDisconnect,
        HoldOpenForDrop,
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let mode = Arc::new(Mutex::new(Mode::NoMatchingSubscribersOk));
    let mode_srv = Arc::clone(&mode);
    let drop_eof = Arc::new(tokio::sync::Notify::new());
    let drop_eof_srv = Arc::clone(&drop_eof);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = tokio::select! {
                _ = &mut stop_rx => break,
                res = listener.accept() => match res {
                    Ok(pair) => pair,
                    Err(_) => break,
                },
            };
            let m = *mode_srv.lock().expect("lock");
            let eof_notify = Arc::clone(&drop_eof_srv);
            tokio::spawn(async move {
                let Ok((pkt, _)) = read_mqtt_packet(&mut stream).await else {
                    return;
                };
                if (pkt & 0xF0) != 0x10 {
                    return;
                }
                // v5 CONNACK: flags=0, reason=0, props_len=0
                if stream
                    .write_all(&[0x20, 0x03, 0x00, 0x00, 0x00])
                    .await
                    .is_err()
                {
                    return;
                }
                if matches!(m, Mode::UnsolicitedDisconnect) {
                    let _ = stream.write_all(&[0xE0, 0x02, 0x8B, 0x00]).await;
                    return;
                }
                loop {
                    match read_mqtt_packet(&mut stream).await {
                        Ok((pkt, body)) => match pkt & 0xF0 {
                            0x30 => {
                                let (_, qos, pid) = parse_publish_topic_and_pid(pkt, &body);
                                if let Some(id) = pid {
                                    let [hi, lo] = id.to_be_bytes();
                                    match m {
                                        Mode::NoMatchingSubscribersOk => {
                                            if qos == 1 {
                                                let _ = stream
                                                    .write_all(&[0x40, 0x03, hi, lo, 0x10])
                                                    .await;
                                            } else if qos == 2 {
                                                let _ = stream
                                                    .write_all(&[0x50, 0x03, hi, lo, 0x10])
                                                    .await;
                                            }
                                        }
                                        Mode::RejectPubAck => {
                                            let _ =
                                                stream.write_all(&[0x40, 0x03, hi, lo, 0x80]).await;
                                        }
                                        Mode::RejectPubRec => {
                                            let _ =
                                                stream.write_all(&[0x50, 0x03, hi, lo, 0x80]).await;
                                        }
                                        Mode::RejectPubComp => {
                                            let _ =
                                                stream.write_all(&[0x50, 0x03, hi, lo, 0x00]).await;
                                        }
                                        Mode::UnsolicitedDisconnect | Mode::HoldOpenForDrop => {}
                                    }
                                }
                            }
                            0x60 => {
                                let reason = if matches!(m, Mode::RejectPubComp) {
                                    0x80
                                } else {
                                    0x00
                                };
                                let _ = stream
                                    .write_all(&[0x70, 0x03, body[0], body[1], reason])
                                    .await;
                            }
                            0xC0 => {
                                let _ = stream.write_all(&[0xD0, 0x00]).await;
                            }
                            0xE0 => break,
                            _ => {}
                        },
                        Err(_) => {
                            if matches!(m, Mode::HoldOpenForDrop) {
                                eof_notify.notify_waiters();
                            }
                            break;
                        }
                    }
                }
            });
        }
    });

    let mut config = mqtt_bridge_test_config(port);
    config.protocol = MqttBridgeProtocol::V50;
    config.keep_alive_secs = 10;
    let transport = RumqttcMqttBridgeTransport::new(&config).expect("transport");
    let mk = |qos: u8, pid: u16| SerializedMqttPacket {
        bytes: Vec::new(),
        topic: "v5/test".to_string(),
        qos,
        packet_id: pid,
        retain: false,
        payload: b"v5".to_vec(),
    };

    // 1. PubAck & PubRec 0x10 (NoMatchingSubscribers) succeed.
    transport.connect().await.expect("connect");
    transport
        .publish_batch(&[mk(1, 1), mk(2, 2)])
        .await
        .expect("0x10 PubAck and PubRec must succeed");

    // 2. Rejected PubAck / PubRec / PubComp and unsolicited Disconnect fail immediately (< 1s).
    for bad_mode in [
        Mode::RejectPubAck,
        Mode::RejectPubRec,
        Mode::RejectPubComp,
        Mode::UnsolicitedDisconnect,
    ] {
        *mode.lock().expect("lock") = bad_mode;
        // Force fresh connection by dropping/replacing or reconnecting after failure.
        let t = RumqttcMqttBridgeTransport::new(&config).expect("transport");
        t.connect().await.expect("connect");
        if matches!(bad_mode, Mode::UnsolicitedDisconnect) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let qos = if matches!(bad_mode, Mode::RejectPubAck) {
            1
        } else {
            2
        };
        let res = tokio::time::timeout(Duration::from_secs(1), t.publish_batch(&[mk(qos, 3)]))
            .await
            .expect("must fail immediately without waiting for per_ack timeout");
        assert!(
            res.is_err(),
            "expected failure for rejected v5 reason/disconnect"
        );
    }

    // 3. Drop aborts pump and closes socket promptly.
    *mode.lock().expect("lock") = Mode::HoldOpenForDrop;
    let t_drop = RumqttcMqttBridgeTransport::new(&config).expect("transport");
    t_drop.connect().await.expect("connect");
    let mut eof_fut = std::pin::pin!(drop_eof.notified());
    eof_fut.as_mut().enable();
    drop(t_drop);
    tokio::time::timeout(Duration::from_secs(1), eof_fut)
        .await
        .expect("Drop must abort pump and close TCP connection");

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(SERVER_SHUTDOWN_TIMEOUT, server).await;
}
