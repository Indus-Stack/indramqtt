//! Equivalent connector tests for MySQL and OpenTSDB behaviour.

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use broker_connectors::mysql::{DriverMySqlTransport, MySqlSink, MySqlSinkConfig};
use broker_connectors::opentsdb::{
    NetworkOpenTsdbTransport, OpenTsdbCompression, OpenTsdbConfig, OpenTsdbDataPoint,
    OpenTsdbProtocol, OpenTsdbSink,
};
use broker_connectors::Sink;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// Bounds one loopback MySQL or HTTP operation to 5 s so a stalled peer fails fast.
const TEST_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Sets batch_timeout_ms to 60 s so background linger never flushes before batch_size = 1 completes.
const LINGER_IDLE_TIMEOUT_MS: u64 = 60_000;

/// Bounds one loopback OpenTSDB HTTP POST to 2 s so stalled writes fail within TEST_IO_TIMEOUT.
const OPENTSDB_REQUEST_TIMEOUT_MS: u64 = 2_000;

/// Matches RuleEngine's standard 65,536-slot ingress dispatch channel capacity.
const RULE_CHANNEL_CAPACITY: usize = 65_536;

/// MySQL 8.0 Server Error Reference ER_BAD_NULL_ERROR (1048): column cannot be null.
const MYSQL_ERR_CANNOT_BE_NULL: u16 = 1048;

/// MySQL 8.0 Server Error Reference ER_NO_SUCH_TABLE (1146): target table does not exist.
const MYSQL_ERR_NO_SUCH_TABLE: u16 = 1146;

/// MySQL HandshakeV10 lower capability bits: LONG_PASSWORD | FOUND_ROWS | LONG_FLAG | CONNECT_WITH_DB | PROTOCOL_41 | TRANSACTIONS | SECURE_CONNECTION.
const MYSQL_PROTOCOL_V41_CAP_LOWER: u16 = 0xa20f;

/// MySQL HandshakeV10 upper capability bit 19 (0x0008 << 16): CLIENT_PLUGIN_AUTH.
const MYSQL_PROTOCOL_CAP_UPPER: u16 = 0x0008;

/// MySQL Client/Server Protocol SERVER_STATUS_AUTOCOMMIT (0x0002): autocommit mode enabled.
const MYSQL_STATUS_AUTOCOMMIT: u16 = 2;

/// MySQL Client/Server Protocol collation ID 33: utf8mb3_general_ci character set.
const MYSQL_CHARSET_UTF8: u8 = 33;

/// MySQL HandshakeV10 auth_plugin_data_len (21): 20-byte scramble plus NUL terminator.
const MYSQL_AUTH_PLUGIN_LEN: u8 = 21;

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

type SharedMysqlError = Arc<Mutex<Option<(u16, [u8; 5], String)>>>;

#[derive(Clone, Default)]
struct MySqlLoopbackState {
    prepared_sqls: Arc<Mutex<Vec<String>>>,
    executes: Arc<AtomicUsize>,
    prepare_error: SharedMysqlError,
    execute_error: SharedMysqlError,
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
    p.push(0x0a);
    p.extend_from_slice(b"8.0.0\0");
    p.extend_from_slice(&1u32.to_le_bytes());
    p.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    p.push(0x00);
    p.extend_from_slice(&MYSQL_PROTOCOL_V41_CAP_LOWER.to_le_bytes());
    p.push(MYSQL_CHARSET_UTF8);
    p.extend_from_slice(&MYSQL_STATUS_AUTOCOMMIT.to_le_bytes());
    p.extend_from_slice(&MYSQL_PROTOCOL_CAP_UPPER.to_le_bytes());
    p.push(MYSQL_AUTH_PLUGIN_LEN);
    p.extend_from_slice(&[0u8; 10]);
    p.extend_from_slice(&[9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 0]);
    p.extend_from_slice(b"mysql_native_password\0");
    mysql_packet(0, &p)
}

fn mysql_ok_packet(seq: u8) -> Vec<u8> {
    mysql_packet(seq, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00])
}

fn mysql_err_packet(seq: u8, code: u16, sql_state: &[u8; 5], msg: &str) -> Vec<u8> {
    let mut p = Vec::with_capacity(9 + msg.len());
    p.push(0xff);
    p.extend_from_slice(&code.to_le_bytes());
    p.push(b'#');
    p.extend_from_slice(sql_state);
    p.extend_from_slice(msg.as_bytes());
    mysql_packet(seq, &p)
}

fn mysql_param_def_packet(seq: u8) -> Vec<u8> {
    let mut p = Vec::new();
    for field in [b"def".as_slice(), b"", b"", b"", b"param", b""] {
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

async fn spawn_mysql_loopback(
    state: MySqlLoopbackState,
) -> (u16, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback mysql");
    let port = listener.local_addr().expect("local addr").port();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else {
                        break;
                    };
                    let conn_state = state.clone();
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
                                    let sql = String::from_utf8_lossy(&body[1..]).into_owned();
                                    conn_state.prepared_sqls.lock().expect("lock").push(sql);
                                    let prep_err = conn_state.prepare_error.lock().expect("lock").clone();
                                    if let Some((code, sql_state, msg)) = prep_err {
                                        let pkt = mysql_err_packet(1, code, &sql_state, &msg);
                                        if stream.write_all(&pkt).await.is_err() {
                                            break;
                                        }
                                    } else {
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
                                }
                                // COM_STMT_EXECUTE
                                0x17 => {
                                    conn_state.executes.fetch_add(1, Ordering::SeqCst);
                                    let exec_err = conn_state.execute_error.lock().expect("lock").clone();
                                    let pkt = if let Some((code, sql_state, msg)) = exec_err {
                                        mysql_err_packet(1, code, &sql_state, &msg)
                                    } else {
                                        mysql_ok_packet(1)
                                    };
                                    if stream.write_all(&pkt).await.is_err() {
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

    (port, stop_tx, handle)
}

fn mysql_sink_for_port(port: u16, sql_template: &str, pool_size: usize) -> MySqlSink {
    let transport = Arc::new(
        DriverMySqlTransport::from_parts("127.0.0.1", port, "root", "", "mqtt", pool_size, None)
            .expect("valid loopback transport"),
    );
    let config = MySqlSinkConfig {
        connection_url: format!("mysql://root@127.0.0.1:{port}/mqtt"),
        sql_template: sql_template.to_string(),
        pool_size,
        batch_size: 1,
        batch_timeout_ms: LINGER_IDLE_TIMEOUT_MS,
    };
    MySqlSink::new(config, transport).expect("valid mysql sink")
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

#[tokio::test]
async fn tc_012_mysql_server_row_rejection_drops_row_without_retry() {
    let state = MySqlLoopbackState::default();
    *state.execute_error.lock().expect("lock") = Some((
        MYSQL_ERR_CANNOT_BE_NULL,
        *b"23000",
        "Column 'arrived' cannot be null".to_string(),
    ));
    let (port, stop_tx, server) = spawn_mysql_loopback(state.clone()).await;

    let sink = Arc::new(mysql_sink_for_port(
        port,
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)",
        1,
    ));
    let connector_id = "mysql-row-rejection";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-row-rejection",
        "sensors/#",
        sink.clone(),
    );
    let topic = Topic::new("sensors/missing").expect("valid topic");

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
    assert_eq!(metrics.success, 1);
    assert_eq!(metrics.failed, 0);
    assert_eq!(sink.rejected_rows(), 1);
    assert_eq!(sink.inserted_rows(), 0);
    assert_eq!(sink.buffered_rows(), 0);
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(state.executes.load(Ordering::SeqCst), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_012_mysql_missing_table_fails_prepare_with_dispatch_error() {
    let state = MySqlLoopbackState::default();
    *state.prepare_error.lock().expect("lock") = Some((
        MYSQL_ERR_NO_SUCH_TABLE,
        *b"42S02",
        "Table 'mqtt.mqtt_test' doesn't exist".to_string(),
    ));
    let (port, stop_tx, server) = spawn_mysql_loopback(state.clone()).await;

    let sink = Arc::new(mysql_sink_for_port(
        port,
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)",
        1,
    ));
    let connector_id = "mysql-missing-table";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-missing-table",
        "sensors/#",
        sink.clone(),
    );
    let topic = Topic::new("sensors/missing-table").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"val"),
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
    assert_eq!(sink.inserted_rows(), 0);
    assert_eq!(sink.sent_batches(), 0);
    assert_eq!(state.executes.load(Ordering::SeqCst), 0);
    assert_eq!(state.prepared_sqls.lock().expect("lock").len(), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_012_mysql_non_batch_update_statement_is_allowed() {
    let state = MySqlLoopbackState::default();
    let (port, stop_tx, server) = spawn_mysql_loopback(state.clone()).await;

    let sql = "UPDATE mqtt_test SET topic = ?, qos = ? WHERE payload = ?";
    let sink = Arc::new(mysql_sink_for_port(port, sql, 1));
    let connector_id = "mysql-non-batch-update";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-non-batch-update",
        "sensors/#",
        sink.clone(),
    );
    let topic = Topic::new("sensors/update").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"aaaa"),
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
    assert_eq!(sink.inserted_rows(), 1);
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(state.executes.load(Ordering::SeqCst), 1);
    {
        let prepared = state.prepared_sqls.lock().expect("lock");
        assert_eq!(prepared.as_slice(), &[sql.to_string()]);
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_012_mysql_rule_action_dispatches_to_sink() {
    let state = MySqlLoopbackState::default();
    let (port, stop_tx, server) = spawn_mysql_loopback(state.clone()).await;

    let sink = Arc::new(mysql_sink_for_port(
        port,
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)",
        1,
    ));
    let connector_id = "mysql-rule-action";
    let (engine, broker_sink) =
        register_rule_engine(connector_id, "rule-mysql-action", "sensors/#", sink.clone());
    let topic = Topic::new("sensors/temp").expect("valid topic");

    tokio::time::timeout(
        TEST_IO_TIMEOUT,
        engine.dispatch_ingress(
            &topic,
            &Bytes::from_static(b"{\"temp\":21}"),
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
    assert_eq!(sink.inserted_rows(), 1);
    assert_eq!(state.executes.load(Ordering::SeqCst), 1);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_012_mysql_table_removed_after_initial_success() {
    let state = MySqlLoopbackState::default();
    let (port, stop_tx, server) = spawn_mysql_loopback(state.clone()).await;

    let sink = Arc::new(mysql_sink_for_port(
        port,
        "INSERT INTO mqtt_test (topic, qos, payload) VALUES (?, ?, ?)",
        1,
    ));
    let connector_id = "mysql-table-removed";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-table-removed",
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
    assert_eq!(first_metrics.success, 1);
    assert_eq!(first_metrics.failed, 0);
    assert_eq!(sink.inserted_rows(), 1);

    *state.prepare_error.lock().expect("lock") = Some((
        MYSQL_ERR_NO_SUCH_TABLE,
        *b"42S02",
        "Table 'mqtt.mqtt_test' doesn't exist".to_string(),
    ));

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
    assert_eq!(sink.inserted_rows(), 1);
    assert_eq!(sink.sent_batches(), 1);
    assert_eq!(state.executes.load(Ordering::SeqCst), 1);
    assert_eq!(state.prepared_sqls.lock().expect("lock").len(), 2);

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}

#[tokio::test]
async fn tc_012_opentsdb_list_tags_uses_configured_tag_mapping() {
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

    let config = OpenTsdbConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        protocol: OpenTsdbProtocol::Http,
        metric_template: "${metric}".to_string(),
        tag_mappings: HashMap::from([("host".to_string(), "valueA".to_string())]),
        value_field: "${value}".to_string(),
        summary: true,
        compression: OpenTsdbCompression::None,
        batch_size: Some(1),
        buffer_capacity: None,
        timeout_ms: Some(OPENTSDB_REQUEST_TIMEOUT_MS),
    };
    let transport = Arc::new(NetworkOpenTsdbTransport::new(&config));
    let sink = Arc::new(OpenTsdbSink::new(config, transport).expect("valid opentsdb sink"));
    let connector_id = "opentsdb-list-tags";
    let (engine, broker_sink) = register_rule_engine(
        connector_id,
        "rule-opentsdb-tags",
        "sensors/#",
        sink.clone(),
    );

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
        assert_eq!(pts[0].tags.get("host").map(String::as_str), Some("valueA"));
    }

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(TEST_IO_TIMEOUT, server).await;
}
