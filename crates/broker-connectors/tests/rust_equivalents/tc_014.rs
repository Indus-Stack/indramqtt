//! Equivalent connector tests for PostgreSQL and Redis behaviour.

use broker_connectors::postgres::{DriverPgTransport, PostgreSqlSink, PostgreSqlSinkConfig};
use broker_connectors::redis::{
    DriverRedisTransport, RedisCommandKind, RedisSink, RedisSinkConfig,
};
use broker_connectors::Sink;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// Bounds one loopback PostgreSQL or Redis operation to 5 s so stalled peers fail fast.
const TEST_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Sets batch_timeout_ms to 60 s so background linger does not fire before explicit flush.
const LINGER_IDLE_TIMEOUT_MS: u64 = 60_000;

/// Matches RuleEngine ingress dispatch channel capacity.
const RULE_CHANNEL_CAPACITY: usize = 65_536;

/// PostgreSQL v3 protocol version 3.0 (196608 = 0x00030000).
const PG_PROTO_V3: i32 = 196_608;

/// PostgreSQL OID 25 (TEXT) binds all three parameters as UTF-8 text.
const PG_OID_TEXT: i32 = 25;

/// Matches the three SQL parameters: topic, qos, and payload.
const PG_PARAM_COUNT: usize = 3;

/// PostgreSQL startup packet requires at least 8 bytes (length plus protocol version).
const PG_STARTUP_MIN_BYTES: usize = 8;

/// PostgreSQL message length field is 4 bytes and includes itself.
const PG_MSG_HEADER_BYTES: usize = 4;

/// PostgreSQL transaction status 'I' indicates an idle connection.
const PG_TX_IDLE: u8 = b'I';

/// PostgreSQL SQLSTATE 42P01: undefined_table when the target table is missing.
const PG_SQLSTATE_UNDEFINED_TABLE: &str = "42P01";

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

type RecordedPgQueries = Arc<Mutex<Vec<(String, Vec<String>)>>>;

#[derive(Clone, Default)]
struct PgLoopbackState {
    recorded: RecordedPgQueries,
    inject_table_missing: Arc<AtomicBool>,
}

fn pg_msg(kind: u8, body: &[u8]) -> Vec<u8> {
    let len = (body.len() + PG_MSG_HEADER_BYTES) as i32;
    let mut out = Vec::with_capacity(1 + PG_MSG_HEADER_BYTES + body.len());
    out.push(kind);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn pg_auth_ok() -> Vec<u8> {
    pg_msg(b'R', &0i32.to_be_bytes())
}

fn pg_ready_for_query() -> Vec<u8> {
    pg_msg(b'Z', &[PG_TX_IDLE])
}

fn pg_error_response(sqlstate: &str, message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'V');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(sqlstate.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    pg_msg(b'E', &body)
}

fn read_c_string(buf: &[u8], pos: &mut usize) -> String {
    let start = *pos;
    while *pos < buf.len() && buf[*pos] != 0 {
        *pos += 1;
    }
    let text = String::from_utf8_lossy(&buf[start..*pos]).into_owned();
    if *pos < buf.len() {
        *pos += 1;
    }
    text
}

fn read_i16(buf: &[u8], pos: &mut usize) -> i16 {
    let val = i16::from_be_bytes([buf[*pos], buf[*pos + 1]]);
    *pos += 2;
    val
}

fn read_i32(buf: &[u8], pos: &mut usize) -> i32 {
    let val = i32::from_be_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
    *pos += 4;
    val
}

fn parse_bind_params(body: &[u8]) -> (String, Vec<String>) {
    let mut pos = 0;
    let _portal = read_c_string(body, &mut pos);
    let stmt = read_c_string(body, &mut pos);
    let num_formats = read_i16(body, &mut pos) as usize;
    pos += num_formats * 2;
    let num_params = read_i16(body, &mut pos) as usize;
    let mut params = Vec::with_capacity(num_params);
    for _ in 0..num_params {
        let len = read_i32(body, &mut pos);
        if len < 0 {
            params.push(String::new());
        } else {
            let end = pos + (len as usize);
            params.push(String::from_utf8_lossy(&body[pos..end]).into_owned());
            pos = end;
        }
    }
    (stmt, params)
}

async fn handle_pg_connection(mut stream: TcpStream, state: PgLoopbackState) {
    let mut startup_len_buf = [0u8; PG_MSG_HEADER_BYTES];
    if stream.read_exact(&mut startup_len_buf).await.is_err() {
        return;
    }
    let startup_len = i32::from_be_bytes(startup_len_buf) as usize;
    if startup_len < PG_STARTUP_MIN_BYTES {
        return;
    }
    let mut startup_body = vec![0u8; startup_len - PG_MSG_HEADER_BYTES];
    if stream.read_exact(&mut startup_body).await.is_err() {
        return;
    }
    let proto = i32::from_be_bytes([
        startup_body[0],
        startup_body[1],
        startup_body[2],
        startup_body[3],
    ]);
    if proto != PG_PROTO_V3 {
        return;
    }

    let mut greeting = pg_auth_ok();
    greeting.extend_from_slice(&pg_ready_for_query());
    if stream.write_all(&greeting).await.is_err() {
        return;
    }

    let mut prepared_sqls: HashMap<String, String> = HashMap::new();
    let mut pending_bind: Option<(String, Vec<String>)> = None;

    loop {
        let mut tag_buf = [0u8; 1];
        if stream.read_exact(&mut tag_buf).await.is_err() {
            break;
        }
        let mut len_buf = [0u8; PG_MSG_HEADER_BYTES];
        if stream.read_exact(&mut len_buf).await.is_err() {
            break;
        }
        let len = i32::from_be_bytes(len_buf) as usize;
        if len < PG_MSG_HEADER_BYTES {
            break;
        }
        let mut body = vec![0u8; len - PG_MSG_HEADER_BYTES];
        if !body.is_empty() && stream.read_exact(&mut body).await.is_err() {
            break;
        }

        match tag_buf[0] {
            b'P' => {
                let mut pos = 0;
                let stmt = read_c_string(&body, &mut pos);
                let sql = read_c_string(&body, &mut pos);
                prepared_sqls.insert(stmt, sql);
                if stream.write_all(&pg_msg(b'1', &[])).await.is_err() {
                    break;
                }
            }
            b'D' => {
                let mut desc_body = Vec::with_capacity(2 + PG_PARAM_COUNT * 4);
                desc_body.extend_from_slice(&(PG_PARAM_COUNT as i16).to_be_bytes());
                for _ in 0..PG_PARAM_COUNT {
                    desc_body.extend_from_slice(&PG_OID_TEXT.to_be_bytes());
                }
                let mut resp = pg_msg(b't', &desc_body);
                resp.extend_from_slice(&pg_msg(b'n', &[]));
                if stream.write_all(&resp).await.is_err() {
                    break;
                }
            }
            b'B' => {
                let (stmt, params) = parse_bind_params(&body);
                pending_bind = Some((stmt, params));
                if stream.write_all(&pg_msg(b'2', &[])).await.is_err() {
                    break;
                }
            }
            b'E' => {
                if let Some((stmt, params)) = pending_bind.take() {
                    if state.inject_table_missing.load(Ordering::SeqCst) {
                        let err = pg_error_response(
                            PG_SQLSTATE_UNDEFINED_TABLE,
                            "relation \"mqtt_test\" does not exist",
                        );
                        if stream.write_all(&err).await.is_err() {
                            break;
                        }
                    } else {
                        let sql = prepared_sqls.get(&stmt).cloned().unwrap_or_default();
                        state.recorded.lock().expect("lock").push((sql, params));
                        if stream
                            .write_all(&pg_msg(b'C', b"INSERT 0 1\0"))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
            b'S' => {
                if stream.write_all(&pg_ready_for_query()).await.is_err() {
                    break;
                }
            }
            b'X' => break,
            _ => {}
        }
    }
}

async fn spawn_pg_loopback(
    state: PgLoopbackState,
) -> (u16, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let conn_state = state.clone();
                    tokio::spawn(async move {
                        handle_pg_connection(stream, conn_state).await;
                    });
                }
            }
        }
    });
    (port, stop_tx, handle)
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

async fn spawn_redis_loopback(
    require_auth: bool,
    reject_cmd: Option<&'static str>,
) -> (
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
                            let reply: &[u8] = if require_auth {
                                if cmd == "AUTH" {
                                    b"-ERR invalid password\r\n"
                                } else {
                                    b"-NOAUTH Authentication required.\r\n"
                                }
                            } else if cmd == "SELECT" || cmd == "CLIENT" {
                                b"+OK\r\n"
                            } else {
                                recorded_conn.lock().expect("lock").push(args.clone());
                                if reject_cmd.is_some_and(|bad| cmd == bad) {
                                    b"-ERR unknown command\r\n"
                                } else {
                                    b"+OK\r\n"
                                }
                            };
                            if write_half.write_all(reply).await.is_err() {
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

/// Drops a PostgreSQL target table after one write and verifies the next dispatch fails and restores the row.
#[tokio::test]
async fn tc_014_postgres_table_removed_after_initial_success() {
    let state = PgLoopbackState::default();
    let (port, stop_tx, server) = spawn_pg_loopback(state.clone()).await;

    let connection_url = format!("postgresql://postgres@127.0.0.1:{port}/postgres");
    let config = PostgreSqlSinkConfig {
        connection_url,
        sql_template: "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    let transport = Arc::new(
        DriverPgTransport::new(&config.connection_url, config.pool_size)
            .expect("valid pg transport"),
    );
    let sink = Arc::new(PostgreSqlSink::new(config, transport).expect("valid pg sink"));

    let connector_id = "pg-table-removed";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-pg-table-removed",
        "sensors/#",
        sink.clone(),
    );
    let topic = Topic::new("sensors/drop").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"first"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("first dispatch within timeout");

    let first_metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(first_metrics.matched, 1);
    assert_eq!(first_metrics.success, 1);
    assert_eq!(first_metrics.failed, 0);
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(sink.pending_rows(), 0);

    state.inject_table_missing.store(true, Ordering::SeqCst);

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"second"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("second dispatch within timeout");

    let second_metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(second_metrics.matched, 2);
    assert_eq!(second_metrics.success, 1);
    assert_eq!(second_metrics.failed, 1);
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(sink.rejected_rows(), 0);
    assert_eq!(sink.pending_rows(), 1);
    assert_eq!(state.recorded.lock().expect("lock").len(), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Dispatches an MQTT event through RuleEngine to a Redis SET sink and verifies the wire command.
#[tokio::test]
async fn tc_014_redis_rule_action_delivers_command() {
    let (port, recorded, stop_tx, server) = spawn_redis_loopback(false, None).await;
    let endpoint = format!("redis://127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid redis transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "device:${topic}:state".to_string(),
            ttl_seconds: Some(60),
        },
    };
    let sink = Arc::new(RedisSink::new(config, transport).expect("valid redis sink"));

    let connector_id = "redis-rule-action";
    let (engine, broker_sink) =
        register_rule_engine(connector_id, "rule-redis-action", "devices/#", sink.clone());
    let topic = Topic::new("devices/sensor-1").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"online"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.matched, 1);
    assert_eq!(metrics.success, 1);
    assert_eq!(metrics.failed, 0);
    assert_eq!(sink.sent_count(), 1);

    {
        let cmds = recorded.lock().expect("lock");
        assert_eq!(
            cmds.as_slice(),
            &[vec![
                "SET".to_string(),
                "device:devices/sensor-1:state".to_string(),
                "online".to_string(),
                "EX".to_string(),
                "60".to_string(),
            ]]
        );
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Dispatches an invalid raw Redis command through RuleEngine and verifies the sink fails the dispatch.
#[tokio::test]
async fn tc_014_redis_permanent_error_unknown_command_fails_dispatch() {
    let (port, recorded, stop_tx, server) = spawn_redis_loopback(false, Some("BAD")).await;
    let endpoint = format!("redis://127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid redis transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Raw {
            argv_templates: vec![
                "BAD".to_string(),
                "COMMAND".to_string(),
                "${payload}".to_string(),
            ],
        },
    };
    let sink = Arc::new(RedisSink::new(config, transport).expect("valid redis sink"));

    let connector_id = "redis-perm-err";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-redis-perm-err",
        "devices/#",
        sink.clone(),
    );
    let topic = Topic::new("devices/err").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"hey"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.matched, 1);
    assert_eq!(metrics.success, 0);
    assert_eq!(metrics.failed, 1);
    assert_eq!(sink.sent_count(), 0);
    assert_eq!(
        recorded.lock().expect("lock").as_slice(),
        &[vec![
            "BAD".to_string(),
            "COMMAND".to_string(),
            "hey".to_string(),
        ]]
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Creates a Redis sink pointing at a closed port and verifies RuleEngine fails closed on send.
#[tokio::test]
async fn tc_014_redis_create_disconnected_and_fail_closed_on_send() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let closed_port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let endpoint = format!("redis://127.0.0.1:{closed_port}/0");
    let transport =
        Arc::new(DriverRedisTransport::new(&endpoint).expect("lazy transport succeeds"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "device:${topic}:state".to_string(),
            ttl_seconds: None,
        },
    };
    let sink = Arc::new(RedisSink::new(config, transport).expect("lazy sink succeeds"));

    let connector_id = "redis-disconnected";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-redis-disconnected",
        "devices/#",
        sink.clone(),
    );
    let topic = Topic::new("devices/down").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"down"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.matched, 1);
    assert_eq!(metrics.success, 0);
    assert_eq!(metrics.failed, 1);
    assert_eq!(sink.sent_count(), 0);
}

/// Connects to an auth-requiring Redis server with empty credentials and verifies dispatch fails.
#[tokio::test]
async fn tc_014_redis_no_username_password_rejected_by_auth_server() {
    let (port, recorded, stop_tx, server) = spawn_redis_loopback(true, None).await;
    let endpoint = format!("redis://:@127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid redis transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "device:${topic}:state".to_string(),
            ttl_seconds: None,
        },
    };
    let sink = Arc::new(RedisSink::new(config, transport).expect("valid redis sink"));

    let connector_id = "redis-no-auth";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-redis-no-auth",
        "devices/#",
        sink.clone(),
    );
    let topic = Topic::new("devices/noauth").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"unauth"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.matched, 1);
    assert_eq!(metrics.success, 0);
    assert_eq!(metrics.failed, 1);
    assert_eq!(sink.sent_count(), 0);
    assert!(recorded.lock().expect("lock").is_empty());

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Verifies `map_to_redis_hset_args` expansion through RuleEngine and `build_command`.
#[tokio::test]
async fn tc_014_redis_map_to_hset_args_expands_hmset_fields() {
    use broker_connectors::redis::build_command;
    use broker_connectors::ConnectorError;

    // 1. End-to-end RuleEngine projection -> HMSET through loopback Redis server.
    let (port, recorded, stop_tx, server) = spawn_redis_loopback(false, None).await;
    let endpoint = format!("redis://127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid redis transport"));
    let config = RedisSinkConfig {
        endpoint: endpoint.clone(),
        command: RedisCommandKind::Raw {
            argv_templates: vec![
                "HMSET".to_string(),
                "device:hset:1".to_string(),
                "${payload}".to_string(),
            ],
        },
    };
    let sink = Arc::new(RedisSink::new(config.clone(), transport).expect("valid redis sink"));

    let connector_id = "redis-hset-expand";
    let engine = RuleEngine::new(RULE_CHANNEL_CAPACITY, BackpressurePolicy::DropOldest);
    engine.connectors().register(connector_id, sink);
    engine.ensure_action_metrics(connector_id);
    engine
        .create_rule(
            "rule-redis-hset-expand".to_string(),
            TopicFilter::new("devices/#").expect("valid topic filter"),
            Some(
                "SELECT map_to_redis_hset_args(payload) AS payload FROM \"devices/#\"".to_string(),
            ),
            true,
            vec![RuleAction::ForwardConnector {
                connector_id: connector_id.to_string(),
            }],
        )
        .expect("create rule");
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);
    let topic = Topic::new("devices/hset-1").expect("valid topic");
    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"temp":22,"unit":"C"}"#),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("metrics exist");
    assert_eq!(metrics.success, 1);
    assert_eq!(metrics.failed, 0);

    let cmds = recorded.lock().expect("lock").clone();
    assert_eq!(cmds.len(), 1);
    assert_eq!(
        cmds[0].len(),
        6,
        "HMSET + key + 2 field/value pairs = 6 args"
    );
    assert_eq!(cmds[0][0], "HMSET");
    assert_eq!(cmds[0][1], "device:hset:1");
    let pairs: HashMap<Vec<u8>, Vec<u8>> = cmds[0][2..]
        .chunks_exact(2)
        .map(|c| (c[0].clone().into_bytes(), c[1].clone().into_bytes()))
        .collect();
    assert_eq!(pairs.get(b"temp".as_slice()), Some(&b"22".to_vec()));
    assert_eq!(pairs.get(b"unit".as_slice()), Some(&b"C".to_vec()));

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;

    // 2. Bare array with string, number, boolean, null, and nested JSON values.
    let bare_payload = Bytes::from_static(
        br#"["map_to_redis_hset_args","s","hello","n",42,"b",true,"nil",null,"obj",{"k":1}]"#,
    );
    let cmd_bare = build_command(&config, &topic, &bare_payload).expect("bare array expands");
    assert_eq!(
        cmd_bare.argv,
        vec![
            b"HMSET".to_vec(),
            b"device:hset:1".to_vec(),
            b"s".to_vec(),
            b"hello".to_vec(),
            b"n".to_vec(),
            b"42".to_vec(),
            b"b".to_vec(),
            b"true".to_vec(),
            b"nil".to_vec(),
            Vec::new(),
            b"obj".to_vec(),
            br#"{"k":1}"#.to_vec(),
        ]
    );

    // 3. `${payload.<field>}` expansion.
    let field_config = RedisSinkConfig {
        endpoint: endpoint.clone(),
        command: RedisCommandKind::Raw {
            argv_templates: vec![
                "hset".to_string(),
                "device:hset:2".to_string(),
                "${payload.fields}".to_string(),
            ],
        },
    };
    let field_payload =
        Bytes::from_static(br#"{"fields":["map_to_redis_hset_args","a",1,"b",false]}"#);
    let cmd_field =
        build_command(&field_config, &topic, &field_payload).expect("field array expands");
    assert_eq!(
        cmd_field.argv,
        vec![
            b"hset".to_vec(),
            b"device:hset:2".to_vec(),
            b"a".to_vec(),
            b"1".to_vec(),
            b"b".to_vec(),
            b"false".to_vec(),
        ]
    );

    // 4. Empty, odd-arity, and oversized marker arrays fail closed with Dispatch error.
    for bad in [
        br#"["map_to_redis_hset_args"]"#.as_slice(),
        br#"["map_to_redis_hset_args","only_key"]"#.as_slice(),
    ] {
        let err = build_command(&config, &topic, &Bytes::copy_from_slice(bad))
            .expect_err("invalid marker array must fail closed");
        assert!(matches!(err, ConnectorError::Dispatch(_)));
    }
    let mut oversized = vec![serde_json::json!("map_to_redis_hset_args")];
    for i in 0..2050 {
        oversized.push(serde_json::json!(format!("k{i}")));
    }
    let oversized_bytes = Bytes::from(serde_json::to_vec(&oversized).expect("serialize"));
    let err = build_command(&config, &topic, &oversized_bytes)
        .expect_err("oversized marker array must fail closed");
    assert!(matches!(err, ConnectorError::Dispatch(_)));

    // 5. Non-HSET/HMSET and key-position index < 2 do not expand.
    let set_config = RedisSinkConfig {
        endpoint: endpoint.clone(),
        command: RedisCommandKind::Raw {
            argv_templates: vec![
                "SET".to_string(),
                "device:k".to_string(),
                "${payload}".to_string(),
            ],
        },
    };
    let cmd_set = build_command(&set_config, &topic, &bare_payload).expect("SET keeps single arg");
    assert_eq!(cmd_set.argv.len(), 3);
    assert_eq!(cmd_set.argv[2], bare_payload.as_ref());

    let key_pos_config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Raw {
            argv_templates: vec![
                "HSET".to_string(),
                "${payload}".to_string(),
                "f".to_string(),
                "v".to_string(),
            ],
        },
    };
    let cmd_key_pos =
        build_command(&key_pos_config, &topic, &bare_payload).expect("key pos does not expand");
    assert_eq!(cmd_key_pos.argv.len(), 4);
    assert_eq!(cmd_key_pos.argv[1], bare_payload.as_ref());
}
