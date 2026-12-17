//! Equivalent connector tests for Redis and MySQL lifecycle behaviour.

use broker_connectors::mysql::{DriverMySqlTransport, MySqlSink, MySqlSinkConfig};
use broker_connectors::redis::{
    DriverRedisTransport, RedisCommandKind, RedisSink, RedisSinkConfig,
};
use broker_connectors::Sink;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// Bounds one loopback Redis or MySQL operation to 5 s per RULEBOOK.md §2.
const TEST_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Sets batch_timeout_ms to 60 s (MySqlSinkConfig in crates/broker-connectors/src/mysql.rs) so linger waits past batch_size = 1.
const LINGER_IDLE_TIMEOUT_MS: u64 = 60_000;

/// Matches RuleEngine::new ingress channel capacity in crates/broker-rules/src/lib.rs.
const RULE_CHANNEL_CAPACITY: usize = 65_536;

/// Bounds recorded Redis loopback commands to 10_000 entries per RULEBOOK.md R-CLARIFY-1121 §6.
const MAX_RECORDED_COMMANDS: usize = 10_000;

/// Bounds MySQL loopback execute count to 10_000 per RULEBOOK.md R-CLARIFY-1121 §6.
const MAX_MYSQL_EXECUTES: usize = 10_000;

/// MySQL Client/Server Protocol HandshakeV10 lower capability flags (CLIENT_LONG_PASSWORD | FOUND_ROWS | LONG_FLAG | CONNECT_WITH_DB | PROTOCOL_41 | TRANSACTIONS | SECURE_CONNECTION).
const MYSQL_PROTOCOL_V41_CAP_LOWER: u16 = 0xa20f;

/// MySQL Client/Server Protocol HandshakeV10 upper capability flag bit 19 (CLIENT_PLUGIN_AUTH, 0x0008 << 16).
const MYSQL_PROTOCOL_CAP_UPPER: u16 = 0x0008;

/// MySQL Client/Server Protocol server status flag SERVER_STATUS_AUTOCOMMIT (0x0002).
const MYSQL_STATUS_AUTOCOMMIT: u16 = 2;

/// MySQL Client/Server Protocol character set ID 33 (utf8mb3_general_ci).
const MYSQL_CHARSET_UTF8: u8 = 33;

/// MySQL Client/Server Protocol HandshakeV10 auth_plugin_data_len (21): 20-byte scramble plus NUL.
const MYSQL_AUTH_PLUGIN_LEN: u8 = 21;

/// Rejects unexpected MQTT republishes because TC-015 rules forward only to connector sinks.
struct NullBrokerSink;

#[async_trait::async_trait]
impl BrokerSink for NullBrokerSink {
    async fn publish(
        &self,
        topic: Topic,
        _payload: Bytes,
        _qos: QoS,
        _retain: bool,
    ) -> std::result::Result<(), RuleEngineError> {
        panic!("unexpected BrokerSink::publish call for topic {topic:?} in connector-only rule");
    }
}

async fn dispatch_with_timeout(
    engine: &RuleEngine,
    topic: &Topic,
    payload: &'static [u8],
    broker_sink: &Arc<dyn BrokerSink>,
    label: &str,
) {
    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            topic,
            &Bytes::from_static(payload),
            QoS::AtLeastOnce,
            broker_sink,
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("{label} dispatch timed out"));
}

fn register_rule_engine(
    connector_id: &str,
    rule_id: &str,
    filter: &str,
    sink: Arc<dyn Sink>,
) -> (RuleEngine, Arc<dyn BrokerSink>) {
    let engine = RuleEngine::new(RULE_CHANNEL_CAPACITY, BackpressurePolicy::DropOldest);
    engine.connectors().register(connector_id, sink);
    engine.ensure_action_metrics(connector_id);
    engine
        .create_rule(
            rule_id.to_string(),
            TopicFilter::new(filter).expect("valid topic filter"),
            None,
            true,
            vec![RuleAction::ForwardConnector {
                connector_id: connector_id.to_string(),
            }],
        )
        .expect("create rule");
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);
    (engine, broker_sink)
}

async fn read_resp_command(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> std::io::Result<Option<Vec<String>>> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Ok(None);
    }
    let trimmed = line.trim_end_matches(['\r', '\n']);
    let count: usize = trimmed
        .strip_prefix('*')
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad resp array"))?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        line.clear();
        reader.read_line(&mut line).await?;
        let bulk_hdr = line.trim_end_matches(['\r', '\n']);
        let len: usize = bulk_hdr
            .strip_prefix('$')
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad resp bulk"))?;
        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf).await?;
        buf.truncate(len);
        args.push(String::from_utf8_lossy(&buf).into_owned());
    }
    Ok(Some(args))
}

async fn spawn_redis_loopback() -> (
    u16,
    Arc<Mutex<Vec<Vec<String>>>>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let recorded: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded_srv = recorded.clone();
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
                    break;
                }
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let recorded_conn = recorded_srv.clone();
                    let conn_task = tokio::spawn(async move {
                        let (read_half, mut write_half) = stream.into_split();
                        let mut reader = BufReader::new(read_half);
                        while let Ok(Some(args)) = read_resp_command(&mut reader).await {
                            let cmd = args
                                .first()
                                .map(|s| s.to_ascii_uppercase())
                                .unwrap_or_default();
                            if cmd != "SELECT" && cmd != "CLIENT" {
                                let mut guard = recorded_conn.lock().expect("lock");
                                assert!(
                                    guard.len() < MAX_RECORDED_COMMANDS,
                                    "recorded Redis commands exceeded bound {MAX_RECORDED_COMMANDS}"
                                );
                                guard.push(args);
                            }
                            if write_half.write_all(b"+OK\r\n").await.is_err() {
                                break;
                            }
                        }
                    });
                    conns.push(conn_task);
                }
            }
        }
    });

    (port, recorded, stop_tx, handle)
}

fn mysql_packet(seq: u8, payload: &[u8]) -> Vec<u8> {
    let len = payload.len() as u32;
    let mut out = Vec::with_capacity(4 + payload.len());
    out.push((len & 0xff) as u8);
    out.push(((len >> 8) & 0xff) as u8);
    out.push(((len >> 16) & 0xff) as u8);
    out.push(seq);
    out.extend_from_slice(payload);
    out
}

async fn read_mysql_packet(stream: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    let mut body = vec![0u8; len];
    if len > 0 {
        stream.read_exact(&mut body).await?;
    }
    Ok((hdr[3], body))
}

fn mysql_initial_handshake() -> Vec<u8> {
    let mut p = Vec::new();
    p.push(10);
    p.extend_from_slice(b"8.0.0\0");
    p.extend_from_slice(&1u32.to_le_bytes());
    p.extend_from_slice(b"12345678");
    p.push(0);
    p.extend_from_slice(&MYSQL_PROTOCOL_V41_CAP_LOWER.to_le_bytes());
    p.push(MYSQL_CHARSET_UTF8);
    p.extend_from_slice(&MYSQL_STATUS_AUTOCOMMIT.to_le_bytes());
    p.extend_from_slice(&MYSQL_PROTOCOL_CAP_UPPER.to_le_bytes());
    p.push(MYSQL_AUTH_PLUGIN_LEN);
    p.extend_from_slice(&[0u8; 10]);
    p.extend_from_slice(b"123456789012\0");
    p.extend_from_slice(b"mysql_native_password\0");
    mysql_packet(0, &p)
}

fn mysql_ok_packet(seq: u8) -> Vec<u8> {
    mysql_packet(seq, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00])
}

fn mysql_param_def_packet(seq: u8) -> Vec<u8> {
    let mut p = Vec::new();
    for field in [b"def".as_slice(), b"", b"", b"", b"?", b""] {
        p.push(field.len() as u8);
        p.extend_from_slice(field);
    }
    p.push(0x0c);
    p.extend_from_slice(&u16::from(MYSQL_CHARSET_UTF8).to_le_bytes());
    p.extend_from_slice(&255u32.to_le_bytes());
    p.push(0xfd);
    p.extend_from_slice(&0u16.to_le_bytes());
    p.push(0);
    p.extend_from_slice(&0u16.to_le_bytes());
    mysql_packet(seq, &p)
}

async fn spawn_mysql_loopback() -> (
    u16,
    Arc<AtomicUsize>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback mysql");
    let port = listener.local_addr().expect("local addr").port();
    let executes = Arc::new(AtomicUsize::new(0));
    let executes_srv = executes.clone();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else {
                        break;
                    };
                    let executes_conn = executes_srv.clone();
                    tokio::spawn(async move {
                        if stream.write_all(&mysql_initial_handshake()).await.is_err() {
                            return;
                        }
                        if read_mysql_packet(&mut stream).await.is_err() {
                            return;
                        }
                        if stream.write_all(&mysql_ok_packet(2)).await.is_err() {
                            return;
                        }
                        let mut next_stmt_id = 1u32;
                        while let Ok((_seq, body)) = read_mysql_packet(&mut stream).await {
                            let Some(&cmd) = body.first() else {
                                break;
                            };
                            match cmd {
                                // COM_QUIT
                                0x01 => break,
                                // COM_STMT_CLOSE
                                0x19 => {}
                                // COM_STMT_PREPARE
                                0x16 => {
                                    let stmt_id = next_stmt_id;
                                    next_stmt_id += 1;
                                    let mut ok = vec![0x00];
                                    ok.extend_from_slice(&stmt_id.to_le_bytes());
                                    ok.extend_from_slice(&0u16.to_le_bytes());
                                    ok.extend_from_slice(&3u16.to_le_bytes());
                                    ok.push(0x00);
                                    ok.extend_from_slice(&0u16.to_le_bytes());
                                    let mut resp = mysql_packet(1, &ok);
                                    resp.extend_from_slice(&mysql_param_def_packet(2));
                                    resp.extend_from_slice(&mysql_param_def_packet(3));
                                    resp.extend_from_slice(&mysql_param_def_packet(4));
                                    resp.extend_from_slice(&mysql_packet(
                                        5,
                                        &[0xfe, 0x00, 0x00, 0x02, 0x00],
                                    ));
                                    if stream.write_all(&resp).await.is_err() {
                                        break;
                                    }
                                }
                                // COM_STMT_EXECUTE
                                0x17 => {
                                    assert!(
                                        executes_conn.load(Ordering::SeqCst) < MAX_MYSQL_EXECUTES,
                                        "MySQL execute count exceeded bound {MAX_MYSQL_EXECUTES}"
                                    );
                                    executes_conn.fetch_add(1, Ordering::SeqCst);
                                    if stream.write_all(&mysql_ok_packet(1)).await.is_err() {
                                        break;
                                    }
                                }
                                _ => {
                                    if stream.write_all(&mysql_ok_packet(1)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    });
                }
            }
        }
    });

    (port, executes, stop_tx, handle)
}

/// Verifies Redis sink start, stop, and restart through RuleEngine dispatch.
#[tokio::test]
async fn tc_015_redis_start_stop() {
    let (port, recorded, stop_tx, server) = spawn_redis_loopback().await;
    let endpoint = format!("redis://127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid redis transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "device:${topic}:state".to_string(),
            ttl_seconds: None,
        },
    };
    let sink = Arc::new(RedisSink::new(config, transport).expect("valid redis sink"));

    let connector_id = "redis-start-stop";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-redis-start-stop",
        "devices/#",
        sink.clone(),
    );
    let topic = Topic::new("devices/sensor-1").expect("valid topic");

    dispatch_with_timeout(&engine, &topic, b"first", &broker_sink, "first").await;

    assert_eq!(sink.sent_count(), 1);
    assert_eq!(recorded.lock().expect("lock").len(), 1);

    // Stop the action and verify dispatch skips the sink.
    engine.set_action_enabled(connector_id, false);
    assert!(!engine.is_action_enabled(connector_id));

    dispatch_with_timeout(&engine, &topic, b"while-stopped", &broker_sink, "stopped").await;

    assert_eq!(sink.sent_count(), 1);
    assert_eq!(recorded.lock().expect("lock").len(), 1);

    // Restart the action and verify delivery resumes.
    engine.set_action_enabled(connector_id, true);
    assert!(engine.is_action_enabled(connector_id));

    dispatch_with_timeout(&engine, &topic, b"restarted", &broker_sink, "restarted").await;

    assert_eq!(sink.sent_count(), 2);
    {
        let cmds = recorded.lock().expect("lock");
        assert_eq!(cmds.len(), 2);
        assert_eq!(
            cmds[1],
            vec![
                "SET".to_string(),
                "device:devices/sensor-1:state".to_string(),
                "restarted".to_string(),
            ]
        );
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Verifies MySQL sink start, stop, restart, and removal through RuleEngine dispatch.
#[tokio::test]
async fn tc_015_mysql_lifecycle() {
    let (port, executes, stop_tx, server) = spawn_mysql_loopback().await;
    let transport = Arc::new(
        DriverMySqlTransport::from_parts("127.0.0.1", port, "root", "", "mqtt", 1, None)
            .expect("valid loopback transport"),
    );
    let config = MySqlSinkConfig {
        connection_url: format!("mysql://root@127.0.0.1:{port}/mqtt"),
        sql_template: "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)".to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    let sink = Arc::new(MySqlSink::new(config, transport).expect("valid mysql sink"));

    let connector_id = "mysql-lifecycle";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-mysql-lifecycle",
        "sensors/#",
        sink.clone(),
    );
    let topic = Topic::new("sensors/temp").expect("valid topic");

    dispatch_with_timeout(&engine, &topic, b"21.5", &broker_sink, "first").await;

    assert_eq!(sink.inserted_rows(), 1);
    assert_eq!(executes.load(Ordering::SeqCst), 1);

    // Stop the action, repeat stop idempotently, and verify dispatch skips the sink.
    engine.set_action_enabled(connector_id, false);
    engine.set_action_enabled(connector_id, false);
    assert!(!engine.is_action_enabled(connector_id));

    dispatch_with_timeout(&engine, &topic, b"22.0", &broker_sink, "stopped").await;

    assert_eq!(sink.inserted_rows(), 1);
    assert_eq!(executes.load(Ordering::SeqCst), 1);

    // Restart the action and verify delivery resumes.
    engine.set_action_enabled(connector_id, true);
    assert!(engine.is_action_enabled(connector_id));

    dispatch_with_timeout(&engine, &topic, b"23.0", &broker_sink, "restarted").await;

    assert_eq!(sink.inserted_rows(), 2);
    assert_eq!(executes.load(Ordering::SeqCst), 2);

    // Unregister the connector and verify dispatch fails without reaching MySQL.
    assert!(engine.connectors().unregister(connector_id));

    dispatch_with_timeout(&engine, &topic, b"24.0", &broker_sink, "removed").await;

    assert_eq!(sink.inserted_rows(), 2);
    assert_eq!(executes.load(Ordering::SeqCst), 2);
    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.success, 2);
    assert_eq!(metrics.failed, 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}
