use axum::{http::StatusCode, routing::post, Json, Router};
use broker_connectors::mqtt_bridge::{
    MqttBridgeProtocol, MqttBridgeSink, MqttBridgeSinkConfig, RumqttcMqttBridgeTransport,
};
use broker_connectors::mysql::{
    DriverMySqlTransport, MemoryMySqlTransport, MySqlSink, MySqlSinkConfig,
};
use broker_connectors::opentsdb::{
    NetworkOpenTsdbTransport, OpenTsdbCompression, OpenTsdbConfig, OpenTsdbProtocol, OpenTsdbSink,
};
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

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

fn spawn_mqtt_stub(
    listener: TcpListener,
    received: Arc<Mutex<Vec<Vec<u8>>>>,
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
                        while let Ok((pkt_type, body)) = read_mqtt_packet(&mut stream).await {
                            match pkt_type & 0xF0 {
                                0x10 => {
                                    // CONNECT -> CONNACK (accepted)
                                    if stream.write_all(&[0x20, 0x02, 0x00, 0x00]).await.is_err() {
                                        break;
                                    }
                                }
                                0x30 => {
                                    // PUBLISH
                                    if body.len() < 2 {
                                        break;
                                    }
                                    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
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
                                        received.lock().expect("lock").push(body[pos..].to_vec());
                                    }
                                }
                                0xC0 => {
                                    // PINGREQ -> PINGRESP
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

fn mqtt_bridge_config(port: u16) -> MqttBridgeSinkConfig {
    MqttBridgeSinkConfig {
        broker_address: format!("mqtt://127.0.0.1:{port}"),
        client_id: "tc003-bridge".to_string(),
        clean_start: true,
        username: None,
        password: None,
        keep_alive_secs: 60,
        topic_prefix: None,
        topic_template: None,
        payload_template: None,
        qos_override: None,
        retain_override: None,
        max_inflight: Some(100),
        max_batch_size: Some(1),
        linger_ms: Some(0),
        protocol: MqttBridgeProtocol::V311,
        tls: None,
    }
}

#[tokio::test]
async fn tc_003_mqtt_bridge_egress_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let received = Arc::new(Mutex::new(Vec::new()));
    let (stop_tx, server_handle) = spawn_mqtt_stub(listener, received.clone());

    let config = mqtt_bridge_config(port);
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("valid transport"));
    let sink = MqttBridgeSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("bridge/reconnect").expect("valid topic");

    tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"hello-1"), QoS::AtLeastOnce),
    )
    .await
    .expect("send 1 within timeout")
    .expect("send 1 succeeds");
    assert_eq!(sink.sent_records(), 1);
    assert_eq!(sink.buffered_rows(), 0);

    let deadline1 = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if received.lock().expect("lock").len() == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline1,
            "timed out waiting for initial payload"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Stop the remote listener and wait for the task to close it.
    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server_handle).await;

    let err2 = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"hello-2"), QoS::AtLeastOnce),
    )
    .await
    .expect("send 2 within timeout")
    .expect_err("send 2 must fail while disconnected");
    assert!(matches!(err2, ConnectorError::Connection(_)));

    let err3 = tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &Bytes::from_static(b"hello-3"), QoS::AtLeastOnce),
    )
    .await
    .expect("send 3 within timeout")
    .expect_err("send 3 must fail during backoff");
    assert!(matches!(err3, ConnectorError::Connection(_)));
    assert_eq!(sink.buffered_rows(), 2);

    // Restart the listener on the same port and wait past the 2s backoff.
    let listener2 = TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("rebind loopback");
    let (stop_tx2, server_handle2) = spawn_mqtt_stub(listener2, received.clone());

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    tokio::time::timeout(Duration::from_secs(5), sink.flush())
        .await
        .expect("flush within timeout")
        .expect("reconnect flush succeeds");

    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_records(), 3);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if received.lock().expect("lock").len() == 3 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 3 delivered payloads"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let got = received.lock().expect("lock").clone();
    assert_eq!(
        got,
        vec![
            b"hello-1".to_vec(),
            b"hello-2".to_vec(),
            b"hello-3".to_vec()
        ]
    );

    let _ = stop_tx2.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server_handle2).await;
}

#[tokio::test]
async fn tc_003_mqtt_bridge_egress_async_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let config = mqtt_bridge_config(port);
    let transport = Arc::new(RumqttcMqttBridgeTransport::new(&config).expect("valid transport"));
    let sink = MqttBridgeSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("bridge/async_reconnect").expect("valid topic");

    for payload in [b"msg-1", b"msg-2", b"msg-3"] {
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            sink.send(&topic, &Bytes::from_static(payload), QoS::AtLeastOnce),
        )
        .await
        .expect("send within timeout")
        .expect_err("send while listener down must fail");
        assert!(matches!(err, ConnectorError::Connection(_)));
    }
    assert_eq!(sink.sent_records(), 0);
    assert_eq!(sink.buffered_rows(), 3);

    let received = Arc::new(Mutex::new(Vec::new()));
    let listener2 = TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("bind loopback after down");
    let (stop_tx, server_handle) = spawn_mqtt_stub(listener2, received.clone());

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    tokio::time::timeout(Duration::from_secs(5), sink.flush())
        .await
        .expect("flush within timeout")
        .expect("flush after reconnect succeeds");

    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_records(), 3);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if received.lock().expect("lock").len() == 3 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 3 delivered payloads"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let got = received.lock().expect("lock").clone();
    assert_eq!(
        got,
        vec![b"msg-1".to_vec(), b"msg-2".to_vec(), b"msg-3".to_vec()]
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server_handle).await;
}

fn mysql_test_config(url: &str, sql_template: &str) -> MySqlSinkConfig {
    MySqlSinkConfig {
        connection_url: url.to_string(),
        sql_template: sql_template.to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: 60_000,
    }
}

#[tokio::test]
async fn tc_003_mysql_binary_payload_all_bytes_preserved() {
    let transport = Arc::new(MemoryMySqlTransport::new());
    let config = mysql_test_config(
        "mysql://user:pass@127.0.0.1:3306/db",
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)",
    );
    let sink = MySqlSink::new(config, transport.clone()).expect("valid sink");
    let topic = Topic::new("sensors/raw").expect("valid topic");
    let all_bytes: Vec<u8> = (0u8..=255).collect();

    tokio::time::timeout(
        Duration::from_secs(2),
        sink.send(&topic, &Bytes::from(all_bytes.clone()), QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout")
    .expect("send succeeds");

    assert_eq!(sink.inserted_rows(), 1);
    assert_eq!(sink.buffered_rows(), 0);
    let batches = transport.batches();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].rows.len(), 1);
    assert_eq!(batches[0].rows[0][2], all_bytes);
}

#[tokio::test]
async fn tc_003_mysql_backslash_quote_payload_not_interpolated_into_sql() {
    let transport = Arc::new(MemoryMySqlTransport::new());
    let sql = "INSERT INTO mqtt_users (topic, qos, note) VALUES (?, ?, ?)";
    let config = mysql_test_config("mysql://user:pass@127.0.0.1:3306/db", sql);
    let sink = MySqlSink::new(config, transport.clone()).expect("valid sink");
    let topic = Topic::new("users/note").expect("valid topic");
    let injection_payload = br"\', NOW()),(CHAR(97,100,109,105,110),CHAR(112,119,110),NOW()) -- ";

    tokio::time::timeout(
        Duration::from_secs(2),
        sink.send(
            &topic,
            &Bytes::from_static(injection_payload),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("send within timeout")
    .expect("send succeeds");

    let batches = transport.batches();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].sql, sql);
    assert_eq!(batches[0].rows.len(), 1);
    assert_eq!(batches[0].rows[0][2], injection_payload);
}

#[tokio::test]
async fn tc_003_mysql_write_timeout_retains_buffered_row() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _)) => held.push(stream),
                        Err(_) => break,
                    }
                }
            }
        }
    });

    let url = format!("mysql://root:pass@127.0.0.1:{port}/db");
    let transport = Arc::new(DriverMySqlTransport::new(&url, 1).expect("valid driver transport"));
    let config = mysql_test_config(
        &url,
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)",
    );
    let sink = MySqlSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("sensors/timeout").expect("valid topic");

    let err = tokio::time::timeout(
        Duration::from_secs(10),
        sink.send(
            &topic,
            &Bytes::from_static(b"timeout-row"),
            QoS::AtLeastOnce,
        ),
    )
    .await
    .expect("driver connect timeout must fire within 10s")
    .expect_err("stalled server must return timeout error");

    assert!(matches!(err, ConnectorError::Connection(_)));
    assert_eq!(sink.inserted_rows(), 0);
    assert_eq!(sink.buffered_rows(), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
}

#[tokio::test]
async fn tc_003_opentsdb_missing_value_defaults_to_zero() {
    let captured_body = Arc::new(Mutex::new(String::new()));
    let app = {
        let captured_body = captured_body.clone();
        Router::new().route(
            "/api/put",
            post(move |body: Bytes| {
                let captured_body = captured_body.clone();
                async move {
                    *captured_body.lock().expect("lock") =
                        String::from_utf8_lossy(&body).into_owned();
                    (
                        StatusCode::OK,
                        Json(serde_json::json!({ "success": 1, "failed": 0 })),
                    )
                }
            }),
        )
    };
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut tag_mappings = HashMap::new();
    tag_mappings.insert("host".to_string(), "${payload.tags.host}".to_string());
    let config = OpenTsdbConfig {
        endpoint: format!("http://{addr}"),
        protocol: OpenTsdbProtocol::Http,
        metric_template: "${payload.metric}".to_string(),
        tag_mappings,
        value_field: "value".to_string(),
        summary: true,
        compression: OpenTsdbCompression::None,
        batch_size: Some(1),
        buffer_capacity: Some(100),
        timeout_ms: Some(2000),
    };
    let transport = Arc::new(NetworkOpenTsdbTransport::new(&config));
    let sink = OpenTsdbSink::new(config, transport).expect("valid sink");
    let topic = Topic::new("metrics/invalid").expect("valid topic");
    let payload = Bytes::from_static(br#"{"metric":"cpu.load","tags":{"host":"serverA"}}"#);

    tokio::time::timeout(
        Duration::from_secs(5),
        sink.send(&topic, &payload, QoS::AtLeastOnce),
    )
    .await
    .expect("send within timeout")
    .expect("missing value defaults to 0.0 and succeeds");

    assert_eq!(sink.sent_count(), 1);
    assert_eq!(sink.buffered_rows(), 0);
    let body = captured_body.lock().expect("lock").clone();
    assert!(
        body.contains("\"value\":0.0"),
        "expected defaulted value 0.0 in body, got: {body}"
    );
    assert!(
        body.contains("\"metric\":\"cpu.load\""),
        "expected metric in body, got: {body}"
    );

    server.abort();
}
