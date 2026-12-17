//! Equivalent connector tests for PostgreSQL and Redis lifecycle and concurrency.

use broker_connectors::postgres::{DriverPgTransport, PostgreSqlSink, PostgreSqlSinkConfig};
use broker_connectors::redis::{
    DriverRedisTransport, RedisCommand, RedisCommandKind, RedisReply, RedisSink, RedisSinkConfig,
    RedisTransport,
};
use broker_connectors::Sink;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// Bounds one loopback I/O or dispatch step to 5 s per RULEBOOK.md §2.
const TEST_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Sets batch_timeout_ms to 60 s (PostgreSqlSinkConfig) so batch tests flush by batch_size.
const LINGER_IDLE_TIMEOUT_MS: u64 = 60_000;

/// Matches RuleEngine::new ingress channel capacity in crates/broker-rules/src/lib.rs.
const RULE_CHANNEL_CAPACITY: usize = 65_536;

/// Bounds recorded PostgreSQL loopback executions to 10_000 per RULEBOOK.md R-CLARIFY-1121 §6.
const MAX_PG_EXECUTES: usize = 10_000;

/// Bounds recorded Redis loopback commands to 10_000 per RULEBOOK.md R-CLARIFY-1121 §6.
const MAX_REDIS_COMMANDS: usize = 10_000;

/// PostgreSQL wire protocol v3.0 startup version (3 << 16).
const PG_PROTO_V3: i32 = 196_608;

/// PostgreSQL wire message length header size in bytes (Int32 self-inclusive length).
const PG_MSG_HEADER_BYTES: usize = 4;

/// Minimum PostgreSQL startup packet length (4-byte length + 4-byte protocol version).
const PG_STARTUP_MIN_BYTES: usize = 8;

/// PostgreSQL ReadyForQuery transaction status byte for idle ('I').
const PG_TX_IDLE: u8 = b'I';

/// PostgreSQL ParameterDescription count matching PostgreSqlSink (topic, qos, payload).
const PG_PARAM_COUNT: usize = 3;

/// PostgreSQL OID for TEXT (pg_type.oid = 25).
const PG_OID_TEXT: i32 = 25;

/// Number of concurrent single-row PostgreSQL dispatches on a pool_size = 1 transport.
const CONCURRENT_QUERY_COUNT: usize = 50;

/// Number of concurrent batch tasks (15 per sink, 2 rows each) on a shared pool_size = 1 transport.
const CONCURRENT_BATCH_TASKS: usize = 30;

/// Batch size for concurrent batch query tests (2 rows per flush).
const CONCURRENT_BATCH_SIZE: usize = 2;

/// Rejects unexpected MQTT republishes because TC-016 rules forward only to connector sinks.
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
    payload: Vec<u8>,
    broker_sink: &Arc<dyn BrokerSink>,
    label: &str,
) {
    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(topic, &Bytes::from(payload), QoS::AtLeastOnce, broker_sink),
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
    register_connector_and_rule(&engine, connector_id, rule_id, filter, sink);
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);
    (engine, broker_sink)
}

fn register_connector_and_rule(
    engine: &RuleEngine,
    connector_id: &str,
    rule_id: &str,
    filter: &str,
    sink: Arc<dyn Sink>,
) {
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
}

type PgRecordedQuery = (String, Vec<String>);

#[derive(Clone, Default)]
struct PgLoopbackState {
    recorded: Arc<Mutex<Vec<PgRecordedQuery>>>,
}

fn pg_msg(kind: u8, body: &[u8]) -> Vec<u8> {
    let len = (body.len() + PG_MSG_HEADER_BYTES) as i32;
    let mut out = Vec::with_capacity(1 + PG_MSG_HEADER_BYTES + body.len());
    out.push(kind);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    out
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

    let mut greeting = pg_msg(b'R', &0i32.to_be_bytes());
    greeting.extend_from_slice(&pg_msg(b'Z', &[PG_TX_IDLE]));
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
                    let sql = prepared_sqls.get(&stmt).cloned().unwrap_or_default();
                    {
                        let mut guard = state.recorded.lock().expect("lock");
                        if guard.len() < MAX_PG_EXECUTES {
                            guard.push((sql, params));
                        }
                    }
                    if stream
                        .write_all(&pg_msg(b'C', b"INSERT 0 1\0"))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
            b'S' => {
                if stream
                    .write_all(&pg_msg(b'Z', &[PG_TX_IDLE]))
                    .await
                    .is_err()
                {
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
        .expect("bind loopback postgres");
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
        let mut len_line = String::new();
        reader.read_line(&mut len_line).await?;
        let len: usize = len_line
            .trim_end_matches(['\r', '\n'])
            .strip_prefix('$')
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "bad resp bulk"))?;
        let mut buf = vec![0u8; len + 2];
        reader.read_exact(&mut buf).await?;
        args.push(String::from_utf8_lossy(&buf[..len]).to_string());
    }
    Ok(Some(args))
}

async fn spawn_redis_loopback(
    expected_password: &'static str,
) -> (
    u16,
    Arc<Mutex<Vec<Vec<String>>>>,
    Arc<AtomicUsize>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback redis");
    let port = listener.local_addr().expect("local addr").port();
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let overflow_count = Arc::new(AtomicUsize::new(0));
    let recorded_srv = recorded.clone();
    let overflow_srv = overflow_count.clone();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else {
                        break;
                    };
                    let rec = recorded_srv.clone();
                    let ovf = overflow_srv.clone();
                    tokio::spawn(async move {
                        let (rd, mut wr) = stream.into_split();
                        let mut reader = BufReader::new(rd);
                        while let Ok(Some(args)) = read_resp_command(&mut reader).await {
                            let cmd = args.first().map(|s| s.to_ascii_uppercase()).unwrap_or_default();
                            let reply = match cmd.as_str() {
                                "AUTH" => {
                                    let pass = args.last().map(String::as_str).unwrap_or("");
                                    if pass == expected_password {
                                        b"+OK\r\n".as_slice()
                                    } else {
                                        b"-WRONGPASS invalid username-password pair or user is disabled.\r\n"
                                            .as_slice()
                                    }
                                }
                                "SELECT" | "CLIENT" => b"+OK\r\n".as_slice(),
                                "PING" => b"+PONG\r\n".as_slice(),
                                "INVALID_COMMAND" => {
                                    b"-ERR unknown command 'INVALID_COMMAND'\r\n".as_slice()
                                }
                                _ => {
                                    let mut guard = rec.lock().expect("lock");
                                    if guard.len() < MAX_REDIS_COMMANDS {
                                        guard.push(args);
                                    } else {
                                        ovf.fetch_add(1, Ordering::Relaxed);
                                    }
                                    b"+OK\r\n".as_slice()
                                }
                            };
                            if wr.write_all(reply).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            }
        }
    });

    (port, recorded, overflow_count, stop_tx, handle)
}

/// Verifies PostgreSQL sink start, stop, restart, and unregister through RuleEngine dispatch.
#[tokio::test]
async fn tc_016_postgres_lifecycle() {
    let state = PgLoopbackState::default();
    let (port, stop_tx, server) = spawn_pg_loopback(state.clone()).await;
    let url = format!("postgresql://postgres@127.0.0.1:{port}/mqtt");
    let transport = Arc::new(DriverPgTransport::new(&url, 1).expect("valid pg transport"));
    let config = PostgreSqlSinkConfig {
        connection_url: url,
        sql_template: "INSERT INTO t_life (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    let sink = Arc::new(PostgreSqlSink::new(config, transport).expect("valid pg sink"));

    let connector_id = "pg-lifecycle";
    let (engine, broker_sink) =
        register_rule_engine(connector_id, "rule-pg-lifecycle", "pg/#", sink.clone());
    let topic = Topic::new("pg/dev1").expect("valid topic");

    dispatch_with_timeout(&engine, &topic, b"first".to_vec(), &broker_sink, "first").await;
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(state.recorded.lock().expect("lock").len(), 1);

    // Stop is idempotent and suppresses delivery while disabled.
    engine.set_action_enabled(connector_id, false);
    engine.set_action_enabled(connector_id, false);
    assert!(!engine.is_action_enabled(connector_id));

    dispatch_with_timeout(
        &engine,
        &topic,
        b"stopped".to_vec(),
        &broker_sink,
        "stopped",
    )
    .await;
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(state.recorded.lock().expect("lock").len(), 1);

    // Restart resumes delivery.
    engine.set_action_enabled(connector_id, true);
    assert!(engine.is_action_enabled(connector_id));

    dispatch_with_timeout(
        &engine,
        &topic,
        b"restarted".to_vec(),
        &broker_sink,
        "restarted",
    )
    .await;
    assert_eq!(sink.sent_batches(), 2);
    assert_eq!(state.recorded.lock().expect("lock").len(), 2);

    // Unregister removes the connector from the registry.
    assert!(engine.connectors().unregister(connector_id));
    assert!(!engine.connectors().unregister(connector_id));
    dispatch_with_timeout(
        &engine,
        &topic,
        b"removed".to_vec(),
        &broker_sink,
        "removed",
    )
    .await;
    assert_eq!(sink.sent_batches(), 2);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Verifies concurrent single-row PostgreSQL dispatches on a pool_size = 1 transport succeed without errors.
#[tokio::test]
async fn tc_016_postgres_concurrent_queries_no_errors() {
    let state = PgLoopbackState::default();
    let (port, stop_tx, server) = spawn_pg_loopback(state.clone()).await;
    let url = format!("postgresql://postgres@127.0.0.1:{port}/mqtt");
    let transport = Arc::new(DriverPgTransport::new(&url, 1).expect("valid pg transport"));
    let config = PostgreSqlSinkConfig {
        connection_url: url,
        sql_template: "INSERT INTO t_conc (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    let sink = Arc::new(PostgreSqlSink::new(config, transport).expect("valid pg sink"));
    let (engine, broker_sink) =
        register_rule_engine("pg-conc", "rule-pg-conc", "conc/#", sink.clone());
    let engine = Arc::new(engine);

    let mut handles = Vec::with_capacity(CONCURRENT_QUERY_COUNT);
    for idx in 0..CONCURRENT_QUERY_COUNT {
        let eng = engine.clone();
        let b_sink = broker_sink.clone();
        let topic = Topic::new("conc/item").expect("valid topic");
        handles.push(tokio::spawn(async move {
            let payload = format!("msg-{idx}").into_bytes();
            dispatch_with_timeout(&eng, &topic, payload, &b_sink, "concurrent").await;
        }));
    }

    for handle in handles {
        tokio::time::timeout(TEST_IO_TIMEOUT, handle)
            .await
            .expect("concurrent task timeout")
            .expect("concurrent task panic");
    }

    assert_eq!(sink.rejected_rows(), 0);
    assert_eq!(sink.sent_batches(), CONCURRENT_QUERY_COUNT as u64);

    {
        let recorded = state.recorded.lock().expect("lock");
        assert_eq!(recorded.len(), CONCURRENT_QUERY_COUNT);
        let actual_payloads: HashSet<String> = recorded
            .iter()
            .map(|(_, params)| params[2].clone())
            .collect();
        let expected_payloads: HashSet<String> = (0..CONCURRENT_QUERY_COUNT)
            .map(|i| format!("msg-{i}"))
            .collect();
        assert_eq!(actual_payloads, expected_payloads);
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Verifies concurrent PostgreSQL batch queries across two SQL templates sharing one pool_size = 1 transport succeed without statement races.
#[tokio::test]
async fn tc_016_postgres_concurrent_batch_queries_no_errors() {
    let state = PgLoopbackState::default();
    let (port, stop_tx, server) = spawn_pg_loopback(state.clone()).await;
    let url = format!("postgresql://postgres@127.0.0.1:{port}/mqtt");
    let shared_transport =
        Arc::new(DriverPgTransport::new(&url, 1).expect("valid shared pg transport"));

    let sql_a = "INSERT INTO t_a (topic, qos) VALUES ($1, $2)".to_string();
    let sql_b = "INSERT INTO t_b (topic, qos, payload) VALUES ($1, $2, $3)".to_string();

    let sink_a = Arc::new(
        PostgreSqlSink::new(
            PostgreSqlSinkConfig {
                connection_url: url.clone(),
                sql_template: sql_a.clone(),
                pool_size: 1,
                batch_size: CONCURRENT_BATCH_SIZE,
                batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
            },
            shared_transport.clone(),
        )
        .expect("valid sink a"),
    );
    let sink_b = Arc::new(
        PostgreSqlSink::new(
            PostgreSqlSinkConfig {
                connection_url: url,
                sql_template: sql_b.clone(),
                pool_size: 1,
                batch_size: CONCURRENT_BATCH_SIZE,
                batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
            },
            shared_transport,
        )
        .expect("valid sink b"),
    );

    let engine = Arc::new(RuleEngine::new(
        RULE_CHANNEL_CAPACITY,
        BackpressurePolicy::DropOldest,
    ));
    register_connector_and_rule(
        &engine,
        "pg-batch-a",
        "rule-pg-batch-a",
        "batch/a",
        sink_a.clone(),
    );
    register_connector_and_rule(
        &engine,
        "pg-batch-b",
        "rule-pg-batch-b",
        "batch/b",
        sink_b.clone(),
    );
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);

    let mut handles = Vec::with_capacity(CONCURRENT_BATCH_TASKS);
    for idx in 0..CONCURRENT_BATCH_TASKS {
        let eng = engine.clone();
        let b_sink = broker_sink.clone();
        let is_a = idx % 2 == 0;
        let topic = Topic::new(if is_a { "batch/a" } else { "batch/b" }).expect("valid topic");
        handles.push(tokio::spawn(async move {
            for sub in 0..CONCURRENT_BATCH_SIZE {
                let payload = format!("task-{idx}-{sub}").into_bytes();
                dispatch_with_timeout(&eng, &topic, payload, &b_sink, "concurrent batch").await;
            }
        }));
    }

    for handle in handles {
        tokio::time::timeout(TEST_IO_TIMEOUT, handle)
            .await
            .expect("concurrent batch task timeout")
            .expect("concurrent batch task panic");
    }

    assert_eq!(sink_a.rejected_rows(), 0);
    assert_eq!(sink_b.rejected_rows(), 0);
    assert_eq!(sink_a.pending_rows(), 0);
    assert_eq!(sink_b.pending_rows(), 0);
    assert_eq!(
        sink_a.sent_batches() + sink_b.sent_batches(),
        CONCURRENT_BATCH_TASKS as u64
    );

    {
        let recorded = state.recorded.lock().expect("lock");
        assert_eq!(
            recorded.len(),
            CONCURRENT_BATCH_TASKS * CONCURRENT_BATCH_SIZE
        );
        let count_a = recorded.iter().filter(|(sql, _)| *sql == sql_a).count();
        let count_b = recorded.iter().filter(|(sql, _)| *sql == sql_b).count();
        assert_eq!(
            count_a,
            (CONCURRENT_BATCH_TASKS / 2) * CONCURRENT_BATCH_SIZE
        );
        assert_eq!(
            count_b,
            (CONCURRENT_BATCH_TASKS / 2) * CONCURRENT_BATCH_SIZE
        );
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

/// Verifies Redis single-node lifecycle: start, single/pipelined commands, auth failure, stop, restart, and unregister.
#[tokio::test]
async fn tc_016_redis_single_lifecycle() {
    let (port, recorded, overflow_count, stop_tx, server) = spawn_redis_loopback("secret").await;
    let endpoint = format!("redis://:secret@127.0.0.1:{port}/0");
    let transport = Arc::new(DriverRedisTransport::new(&endpoint).expect("valid redis transport"));
    let config = RedisSinkConfig {
        endpoint,
        command: RedisCommandKind::Set {
            key_template: "device:${topic}:state".to_string(),
            ttl_seconds: None,
        },
    };
    let sink = Arc::new(RedisSink::new(config, transport.clone()).expect("valid redis sink"));

    let connector_id = "redis-single-life";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-redis-single-life",
        "devices/#",
        sink.clone(),
    );
    let topic = Topic::new("devices/sensor-1").expect("valid topic");

    dispatch_with_timeout(&engine, &topic, b"first".to_vec(), &broker_sink, "first").await;
    assert_eq!(sink.sent_count(), 1);
    assert_eq!(recorded.lock().expect("lock").len(), 1);

    // Single and pipelined commands execute in order; invalid command surfaces a dispatch error.
    let ping = RedisCommand {
        argv: vec![b"PING".to_vec()],
    };
    let single_reply = tokio::time::timeout(TEST_IO_TIMEOUT, transport.execute(ping.clone()))
        .await
        .expect("ping timeout")
        .expect("ping reply");
    assert_eq!(single_reply, RedisReply::Simple("PONG".to_string()));

    let pipe_replies = tokio::time::timeout(
        TEST_IO_TIMEOUT,
        transport.execute_pipelined(vec![ping.clone(), ping.clone()]),
    )
    .await
    .expect("pipe timeout")
    .expect("pipe replies");
    assert_eq!(
        pipe_replies,
        vec![
            RedisReply::Simple("PONG".to_string()),
            RedisReply::Simple("PONG".to_string()),
        ]
    );

    let err_pipe = tokio::time::timeout(
        TEST_IO_TIMEOUT,
        transport.execute_pipelined(vec![
            ping.clone(),
            RedisCommand {
                argv: vec![b"INVALID_COMMAND".to_vec()],
            },
        ]),
    )
    .await
    .expect("err pipe timeout");
    assert!(err_pipe.is_err(), "invalid command in pipeline must fail");

    // Wrong password fails closed with a connection error.
    let bad_endpoint = format!("redis://:wrongpass@127.0.0.1:{port}/0");
    let bad_transport =
        DriverRedisTransport::new(&bad_endpoint).expect("valid bad-auth redis transport");
    let bad_auth = tokio::time::timeout(TEST_IO_TIMEOUT, bad_transport.execute(ping))
        .await
        .expect("bad auth timeout");
    assert!(bad_auth.is_err(), "wrong password must fail closed");

    // Stop is idempotent and suppresses delivery while disabled.
    engine.set_action_enabled(connector_id, false);
    engine.set_action_enabled(connector_id, false);
    dispatch_with_timeout(
        &engine,
        &topic,
        b"stopped".to_vec(),
        &broker_sink,
        "stopped",
    )
    .await;
    assert_eq!(sink.sent_count(), 1);
    assert_eq!(recorded.lock().expect("lock").len(), 1);

    // Restart resumes delivery.
    engine.set_action_enabled(connector_id, true);
    dispatch_with_timeout(
        &engine,
        &topic,
        b"restarted".to_vec(),
        &broker_sink,
        "restarted",
    )
    .await;
    assert_eq!(sink.sent_count(), 2);
    assert_eq!(recorded.lock().expect("lock").len(), 2);

    // Unregister removes the connector.
    assert!(engine.connectors().unregister(connector_id));
    assert!(!engine.connectors().unregister(connector_id));
    dispatch_with_timeout(
        &engine,
        &topic,
        b"removed".to_vec(),
        &broker_sink,
        "removed",
    )
    .await;
    assert_eq!(sink.sent_count(), 2);
    assert_eq!(overflow_count.load(Ordering::Relaxed), 0);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}
