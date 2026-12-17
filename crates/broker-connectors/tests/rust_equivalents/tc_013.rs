//! Equivalent connector tests for OpenTSDB and PostgreSQL behaviour.

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use broker_connectors::opentsdb::{
    NetworkOpenTsdbTransport, OpenTsdbCompression, OpenTsdbConfig, OpenTsdbDataPoint,
    OpenTsdbProtocol, OpenTsdbSink,
};
use broker_connectors::postgres::{DriverPgTransport, PostgreSqlSink, PostgreSqlSinkConfig};
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// Bounds one loopback HTTP or PostgreSQL operation to 5 s so stalled peers fail fast.
const TEST_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Waits 2.2 s so BackoffState's 2 s initial delay expires before retry.
const FIRST_BACKOFF_WAIT: Duration = Duration::from_millis(2_200);

/// Sets batch_timeout_ms to 60 s so background linger does not fire before explicit flush.
const LINGER_IDLE_TIMEOUT_MS: u64 = 60_000;

/// Bounds one loopback OpenTSDB HTTP POST to 2 s within TEST_IO_TIMEOUT.
const OPENTSDB_REQUEST_TIMEOUT_MS: u64 = 2_000;

/// Matches RuleEngine's standard 65,536-slot ingress dispatch channel capacity.
const RULE_CHANNEL_CAPACITY: usize = 65_536;

/// PostgreSQL v3 protocol version 3.0 (196608 = 0x00030000).
const PG_PROTO_V3: i32 = 196_608;

/// PostgreSQL OID 25 (TEXT) so the driver binds all three parameters as UTF-8 text.
const PG_OID_TEXT: i32 = 25;

/// PostgreSQL transaction status 'I' (idle, not in a transaction block).
const PG_TX_IDLE: u8 = b'I';

/// PostgreSQL SQLSTATE 23502: NOT NULL constraint violation.
const PG_SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";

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
    sql: Option<&str>,
    sink: Arc<dyn Sink>,
) -> (RuleEngine, Arc<dyn BrokerSink>) {
    let engine = RuleEngine::new(RULE_CHANNEL_CAPACITY, BackpressurePolicy::DropOldest);
    engine.connectors().register(connector_id, sink);
    engine.ensure_action_metrics(connector_id);
    engine
        .create_rule(
            rule_id.to_string(),
            TopicFilter::new(filter).expect("valid topic filter"),
            sql.map(str::to_string),
            true,
            vec![RuleAction::ForwardConnector {
                connector_id: connector_id.to_string(),
            }],
        )
        .expect("create rule");
    let broker_sink: Arc<dyn BrokerSink> = Arc::new(NullBrokerSink);
    (engine, broker_sink)
}

async fn spawn_opentsdb_loopback() -> (
    u16,
    Arc<Mutex<Vec<OpenTsdbDataPoint>>>,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let received: Arc<Mutex<Vec<OpenTsdbDataPoint>>> = Arc::new(Mutex::new(Vec::new()));
    let received_srv = received.clone();

    let app = Router::new()
        .route(
            "/api/put",
            post(
                |State(store): State<Arc<Mutex<Vec<OpenTsdbDataPoint>>>>,
                 Json(points): Json<Vec<OpenTsdbDataPoint>>| async move {
                    let count = points.len();
                    store.lock().expect("lock").extend(points);
                    (
                        StatusCode::OK,
                        Json(serde_json::json!({
                            "success": count,
                            "failed": 0,
                            "errors": []
                        })),
                    )
                },
            ),
        )
        .with_state(received_srv);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind opentsdb loopback");
    let port = listener.local_addr().expect("local addr").port();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stop_rx.await;
            })
            .await;
    });

    (port, received, stop_tx, server)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedPgExecution {
    sql: String,
    params: Vec<String>,
}

#[derive(Clone, Default)]
struct PgLoopbackState {
    recorded: Arc<Mutex<Vec<RecordedPgExecution>>>,
    reject_payload: Option<String>,
}

fn pg_msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let len = (4 + body.len()) as i32;
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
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

fn pg_parse_complete() -> Vec<u8> {
    pg_msg(b'1', &[])
}

fn pg_bind_complete() -> Vec<u8> {
    pg_msg(b'2', &[])
}

fn pg_no_data() -> Vec<u8> {
    pg_msg(b'n', &[])
}

fn pg_parameter_description(param_count: usize) -> Vec<u8> {
    let mut body = Vec::with_capacity(2 + param_count * 4);
    body.extend_from_slice(&(param_count as i16).to_be_bytes());
    for _ in 0..param_count {
        body.extend_from_slice(&PG_OID_TEXT.to_be_bytes());
    }
    pg_msg(b't', &body)
}

fn pg_command_complete(tag: &str) -> Vec<u8> {
    let mut body = tag.as_bytes().to_vec();
    body.push(0);
    pg_msg(b'C', &body)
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
    let s = String::from_utf8_lossy(&buf[start..*pos]).into_owned();
    if *pos < buf.len() {
        *pos += 1;
    }
    s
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
    let mut startup_len_buf = [0u8; 4];
    if stream.read_exact(&mut startup_len_buf).await.is_err() {
        return;
    }
    let startup_len = i32::from_be_bytes(startup_len_buf) as usize;
    if startup_len < 8 {
        return;
    }
    let mut startup_body = vec![0u8; startup_len - 4];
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
        let mut len_buf = [0u8; 4];
        if stream.read_exact(&mut len_buf).await.is_err() {
            break;
        }
        let len = i32::from_be_bytes(len_buf) as usize;
        if len < 4 {
            break;
        }
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() && stream.read_exact(&mut body).await.is_err() {
            break;
        }

        match tag_buf[0] {
            b'P' => {
                let mut pos = 0;
                let stmt = read_c_string(&body, &mut pos);
                let sql = read_c_string(&body, &mut pos);
                prepared_sqls.insert(stmt, sql);
                if stream.write_all(&pg_parse_complete()).await.is_err() {
                    break;
                }
            }
            b'D' => {
                let mut resp = pg_parameter_description(3);
                resp.extend_from_slice(&pg_no_data());
                if stream.write_all(&resp).await.is_err() {
                    break;
                }
            }
            b'B' => {
                let (stmt, params) = parse_bind_params(&body);
                pending_bind = Some((stmt, params));
                if stream.write_all(&pg_bind_complete()).await.is_err() {
                    break;
                }
            }
            b'E' => {
                if let Some((stmt, params)) = pending_bind.take() {
                    let sql = prepared_sqls.get(&stmt).cloned().unwrap_or_default();
                    let should_reject = state
                        .reject_payload
                        .as_deref()
                        .is_some_and(|bad| params.get(2).map(String::as_str) == Some(bad));
                    if should_reject {
                        let err = pg_error_response(
                            PG_SQLSTATE_NOT_NULL_VIOLATION,
                            "null value in column \"payload\" violates not-null constraint",
                        );
                        if stream.write_all(&err).await.is_err() {
                            break;
                        }
                    } else {
                        state
                            .recorded
                            .lock()
                            .expect("lock")
                            .push(RecordedPgExecution { sql, params });
                        if stream
                            .write_all(&pg_command_complete("INSERT 0 1"))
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

async fn spawn_pg_loopback_on(
    listener: TcpListener,
    state: PgLoopbackState,
) -> (oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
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
    (stop_tx, handle)
}

#[tokio::test]
async fn tc_013_opentsdb_list_tags_with_var() {
    let (port, received, stop_tx, server) = spawn_opentsdb_loopback().await;

    let config = OpenTsdbConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        protocol: OpenTsdbProtocol::Http,
        metric_template: "${metric}".to_string(),
        tag_mappings: HashMap::from([("host".to_string(), "${value}".to_string())]),
        value_field: "${value}".to_string(),
        summary: true,
        compression: OpenTsdbCompression::None,
        batch_size: Some(1),
        buffer_capacity: None,
        timeout_ms: Some(OPENTSDB_REQUEST_TIMEOUT_MS),
    };
    let transport = Arc::new(NetworkOpenTsdbTransport::new(&config));
    let sink = Arc::new(OpenTsdbSink::new(config, transport).expect("valid opentsdb sink"));
    let connector_id = "opentsdb-tag-var";
    let (engine, broker_sink) =
        register_rule_engine(connector_id, "rule-opentsdb-var", "sensors/#", None, sink);

    let topic = Topic::new("sensors/opentsdb").expect("valid topic");
    let payload =
        Bytes::from_static(br#"{"value": 12, "metric": "cpu.load", "tags": {"host": "serverA"}}"#);

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(&topic, &payload, QoS::AtLeastOnce, &broker_sink),
    )
    .await
    .expect("opentsdb dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.matched, 1);
    assert_eq!(metrics.success, 1);
    assert_eq!(metrics.failed, 0);

    {
        let pts = received.lock().expect("lock");
        assert_eq!(pts.len(), 1);
        assert_eq!(pts[0].metric, "cpu.load");
        assert_eq!(pts[0].value, 12.0);
        assert_eq!(pts[0].tags.get("host").map(String::as_str), Some("12"));
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_013_opentsdb_rule_action_delivers_metric_and_tags() {
    let (port, received, stop_tx, server) = spawn_opentsdb_loopback().await;

    let config = OpenTsdbConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        protocol: OpenTsdbProtocol::Http,
        metric_template: "${metric}".to_string(),
        tag_mappings: HashMap::from([("host".to_string(), "${tags.host}".to_string())]),
        value_field: "${value}".to_string(),
        summary: true,
        compression: OpenTsdbCompression::None,
        batch_size: Some(1),
        buffer_capacity: None,
        timeout_ms: Some(OPENTSDB_REQUEST_TIMEOUT_MS),
    };
    let transport = Arc::new(NetworkOpenTsdbTransport::new(&config));
    let sink = Arc::new(OpenTsdbSink::new(config, transport).expect("valid opentsdb sink"));
    let connector_id = "opentsdb-rule-action";
    let rule_sql = "SELECT payload.metric AS metric, payload.tags AS tags, payload.value AS value FROM \"sensors/#\"";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-opentsdb-action",
        "sensors/#",
        Some(rule_sql),
        sink,
    );

    let topic = Topic::new("sensors/temp").expect("valid topic");
    let payload = Bytes::from_static(
        br#"{"metric": "sensors.temp", "tags": {"host": "serverA"}, "value": 12}"#,
    );

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(&topic, &payload, QoS::AtLeastOnce, &broker_sink),
    )
    .await
    .expect("opentsdb dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.matched, 1);
    assert_eq!(metrics.success, 1);
    assert_eq!(metrics.failed, 0);

    {
        let pts = received.lock().expect("lock");
        assert_eq!(pts.len(), 1);
        assert_eq!(pts[0].metric, "sensors.temp");
        assert_eq!(pts[0].value, 12.0);
        assert_eq!(pts[0].tags.get("host").map(String::as_str), Some("serverA"));
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_013_postgres_rule_action_delivers_row() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback postgres");
    let port = listener.local_addr().expect("local addr").port();
    let state = PgLoopbackState::default();
    let (stop_tx, server) = spawn_pg_loopback_on(listener, state.clone()).await;

    let sql = "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)";
    let config = PostgreSqlSinkConfig {
        connection_url: format!("postgresql://root:public@127.0.0.1:{port}/mqtt"),
        sql_template: sql.to_string(),
        pool_size: 1,
        batch_size: 1,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    let transport =
        Arc::new(DriverPgTransport::new(&config.connection_url, 1).expect("driver transport"));
    let sink = Arc::new(PostgreSqlSink::new(config, transport).expect("valid postgres sink"));
    let connector_id = "pg-rule-action";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-pg-action",
        "sensors/#",
        None,
        sink.clone(),
    );

    let topic = Topic::new("sensors/pg").expect("valid topic");
    let payload = Bytes::from_static(b"hello-pg");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(&topic, &payload, QoS::AtLeastOnce, &broker_sink),
    )
    .await
    .expect("pg dispatch within timeout");

    let metrics = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics.matched, 1);
    assert_eq!(metrics.success, 1);
    assert_eq!(metrics.failed, 0);
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(sink.buffered_rows(), 0);

    {
        let rows = state.recorded.lock().expect("lock");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].sql, sql);
        assert_eq!(
            rows[0].params,
            vec![
                "sensors/pg".to_string(),
                "1".to_string(),
                "hello-pg".to_string(),
            ]
        );
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_013_postgres_missing_data_not_null_violation_drops_bad_row() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback postgres");
    let port = listener.local_addr().expect("local addr").port();
    let state = PgLoopbackState {
        recorded: Arc::new(Mutex::new(Vec::new())),
        reject_payload: Some("missing-data".to_string()),
    };
    let (stop_tx, server) = spawn_pg_loopback_on(listener, state.clone()).await;

    let sql = "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)";
    let config = PostgreSqlSinkConfig {
        connection_url: format!("postgresql://root:public@127.0.0.1:{port}/mqtt"),
        sql_template: sql.to_string(),
        pool_size: 1,
        batch_size: 2,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    let transport =
        Arc::new(DriverPgTransport::new(&config.connection_url, 1).expect("driver transport"));
    let sink = Arc::new(PostgreSqlSink::new(config, transport).expect("valid postgres sink"));
    let connector_id = "pg-missing-data";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-pg-missing",
        "sensors/#",
        None,
        sink.clone(),
    );

    let topic = Topic::new("sensors/pg").expect("valid topic");
    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"missing-data"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("first dispatch within timeout");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"valid-row"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("second dispatch within timeout");

    assert_eq!(sink.rejected_rows(), 1);
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_batches(), 1);

    {
        let rows = state.recorded.lock().expect("lock");
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].params,
            vec![
                "sensors/pg".to_string(),
                "1".to_string(),
                "valid-row".to_string(),
            ]
        );
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_013_postgres_disconnected_worker_retries_after_recovery() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback postgres");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let sql = "INSERT INTO mqtt_test (topic, qos, payload) VALUES ($1, $2, $3)";
    let config = PostgreSqlSinkConfig {
        connection_url: format!("postgresql://root:public@127.0.0.1:{port}/mqtt"),
        sql_template: sql.to_string(),
        pool_size: 1,
        batch_size: 2,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    let transport =
        Arc::new(DriverPgTransport::new(&config.connection_url, 1).expect("driver transport"));
    let sink = Arc::new(PostgreSqlSink::new(config, transport).expect("valid postgres sink"));
    let connector_id = "pg-retry";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-pg-retry",
        "sensors/#",
        None,
        sink.clone(),
    );

    let topic = Topic::new("sensors/pg").expect("valid topic");
    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"msg-1"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("first dispatch within timeout");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"msg-2"),
            QoS::AtLeastOnce,
            &broker_sink,
        ),
    )
    .await
    .expect("second dispatch within timeout");

    let metrics_failed = engine
        .action_metrics_snapshot_for(connector_id)
        .expect("action metrics exist");
    assert_eq!(metrics_failed.failed, 1);
    assert_eq!(metrics_failed.dropped, 0);
    assert_eq!(sink.buffered_rows(), 2);
    assert_eq!(sink.sent_batches(), 0);

    let flush_err = tokio::time::timeout(TEST_IO_TIMEOUT, sink.flush())
        .await
        .expect("flush completes")
        .expect_err("backoff rejects immediate retry");
    assert!(matches!(flush_err, ConnectorError::Connection(_)));

    let listener2 = TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("rebind loopback postgres");
    let state = PgLoopbackState::default();
    let (stop_tx, server) = spawn_pg_loopback_on(listener2, state.clone()).await;

    tokio::time::sleep(FIRST_BACKOFF_WAIT).await;
    tokio::time::timeout(TEST_IO_TIMEOUT, sink.flush())
        .await
        .expect("retry flush within timeout")
        .expect("retry flush succeeds after recovery");

    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_batches(), 1);

    {
        let rows = state.recorded.lock().expect("lock");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].params[2], "msg-1");
        assert_eq!(rows[1].params[2], "msg-2");
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}
