//! End-to-end tests for the Oracle connector.
//!
//! Each test boots one broker.
//! It creates the connector and rule.
//! It publishes on a real MQTT socket.
//! It reads each result where an operator sees it.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::e2e_support::{MqttClient, TestBroker};

/// Bound for one server round trip.
/// Reason: 30 s covers a slow server insert.
/// Source: CE2-14 specification.
const ROW_WAIT: Duration = Duration::from_secs(30);

/// Bound for batch flush delivery.
/// Reason: 10 s satisfies the spec flush window.
/// Source: CE2-14 batch size case.
const BATCH_WAIT: Duration = Duration::from_secs(10);

/// Bound for a timeout failure check.
/// Reason: 3 s proves 500 ms timeout beats 5000 ms default.
/// Source: CE2-14 timeout case.
const TIMEOUT_FAIL_WAIT: Duration = Duration::from_secs(3);

/// Quiet bound before asserting zero rows or zero requests.
/// Reason: 5 s lets any unexpected write arrive.
/// Source: CE2-14 specification.
const QUIET_WAIT: Duration = Duration::from_secs(5);

/// Pause between server polls.
/// Reason: 200 ms polls fast without load.
/// Source: loopback delivery is instant.
const POLL_WAIT: Duration = Duration::from_millis(200);

/// Connect timeout for observer sessions.
/// Reason: 60 s covers initial Oracle session handshake.
/// Source: qualification server startup budget.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(60);

/// Batch size for the v1 batching test.
/// Reason: 10 rows proves batching across multiple publishes.
/// Source: CE2-14 batch size case.
const BATCH_SIZE: usize = 10;

/// Partial batch count sent before the quiet wait.
/// Reason: 9 rows stays below batch_size 10.
/// Source: CE2-14 batch size case.
const PARTIAL_BATCH: usize = 9;

/// Queue capacity for the v1 buffer_capacity API test.
/// Reason: 100 exercises a non-default positive capacity.
/// Source: CE2-14 buffer capacity case.
const TEST_BUFFER_CAPACITY: usize = 100;

/// Request timeout for the v1 timeout test.
/// Reason: 500 ms fails within 3 s, below the 5000 ms default.
/// Source: CE2-14 timeout case.
const TEST_TIMEOUT_MS: u64 = 500;

/// Hold time for the silent TCP listener.
/// Reason: 60 s exceeds the 500 ms client timeout.
/// Source: CE2-14 timeout case.
const SILENT_HOLD: Duration = Duration::from_secs(60);

struct OracleEnv {
    host: String,
    port: u16,
    service: String,
    user: String,
    password: String,
    table_base: String,
}

impl OracleEnv {
    /// Reads required server settings from the environment.
    /// Reason: a missing variable must fail, never skip.
    /// Source: CE2-14 qualification rule.
    fn load() -> Self {
        Self {
            host: qual_env("ORACLE_HOST"),
            port: qual_env("ORACLE_PORT").parse().expect("ORACLE_PORT parses"),
            service: qual_env("ORACLE_SERVICE"),
            user: qual_env("ORACLE_USER"),
            password: qual_env("ORACLE_PASSWORD"),
            table_base: check_ident("ORACLE_TABLE", &qual_env("ORACLE_TABLE")),
        }
    }

    fn table(&self, case: &str) -> String {
        let name = format!("{}_{case}_{}", self.table_base, std::process::id());
        check_ident("table", &name)
    }

    fn server_addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// Reads one required environment variable.
fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must point at a real server for qualification"))
}

/// Checks that a SQL identifier holds only ASCII letters, digits, or `_`.
fn check_ident(name: &str, value: &str) -> String {
    assert!(
        !value.is_empty()
            && value
                .bytes()
                .all(|b| b == b'_' || b.is_ascii_alphanumeric()),
        "{name} must stay a plain identifier"
    );
    value.to_string()
}

/// Connects one observer client to Oracle.
async fn connect_oracle(env: &OracleEnv) -> oracle_rs::Connection {
    let config = oracle_rs::Config::new(
        env.host.clone(),
        env.port,
        env.service.clone(),
        env.user.clone(),
        env.password.clone(),
    );
    tokio::time::timeout(
        CONNECT_TIMEOUT,
        oracle_rs::Connection::connect_with_config(config),
    )
    .await
    .expect("oracle connect timed out")
    .unwrap_or_else(|e| panic!("oracle connect failed: {e:?}"))
}

/// Drops a test table if it exists.
async fn drop_table(conn: &oracle_rs::Connection, table: &str) {
    match conn
        .execute(&format!("DROP TABLE IF EXISTS {table}"), &[])
        .await
    {
        Ok(_) => {
            let _ = conn.commit().await;
        }
        Err(_) => {
            let _ = conn.rollback().await;
        }
    }
}

/// Creates a clean table for one qualification case.
async fn create_table(conn: &oracle_rs::Connection, table: &str) {
    drop_table(conn, table).await;
    conn.execute(
        &format!("CREATE TABLE {table} (topic VARCHAR2(256), qos NUMBER, payload VARCHAR2(4000))"),
        &[],
    )
    .await
    .expect("create oracle table");
    conn.commit().await.expect("commit create table");
}

/// Reads an integer column value.
fn as_i64(value: &oracle_rs::Value) -> i64 {
    if let Some(n) = value.as_i64() {
        return n;
    }
    if let Some(n) = value.as_f64() {
        return n as i64;
    }
    if let Some(s) = value.as_str() {
        if let Ok(n) = s.trim().parse::<i64>() {
            return n;
        }
    }
    panic!("expected integer value, got {value:?}");
}

/// Reads a text column value.
fn as_str(value: &oracle_rs::Value) -> String {
    value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| panic!("expected string value, got {value:?}"))
}

/// Counts all rows in `table`.
async fn count_rows(conn: &oracle_rs::Connection, table: &str) -> i64 {
    let res = conn
        .query(&format!("SELECT COUNT(*) FROM {table}"), &[])
        .await
        .expect("count rows");
    res.rows
        .first()
        .and_then(|r| r.get(0))
        .map(as_i64)
        .expect("count column")
}

/// Counts rows in `table` matching `topic`.
async fn count_rows_for_topic(conn: &oracle_rs::Connection, table: &str, topic: &str) -> i64 {
    let res = conn
        .query(
            &format!("SELECT COUNT(*) FROM {table} WHERE topic = :1"),
            &[oracle_rs::Value::String(topic.to_string())],
        )
        .await
        .expect("count rows for topic");
    res.rows
        .first()
        .and_then(|r| r.get(0))
        .map(as_i64)
        .expect("count column")
}

/// Waits until `table` holds at least `expected` rows.
async fn wait_rows(conn: &oracle_rs::Connection, table: &str, expected: i64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let count = count_rows(conn, table).await;
        if count >= expected {
            return;
        }
        if Instant::now() >= deadline {
            panic!("table {table} has {count} rows, expected at least {expected}");
        }
        tokio::time::sleep(POLL_WAIT).await;
    }
}

/// Reads all rows from `table` as `(topic, qos, payload)`.
async fn read_rows(conn: &oracle_rs::Connection, table: &str) -> Vec<(String, i64, String)> {
    let res = conn
        .query(&format!("SELECT topic, qos, payload FROM {table}"), &[])
        .await
        .expect("select rows");
    res.rows
        .iter()
        .map(|row| {
            let topic = row.get(0).map(as_str).expect("topic col");
            let qos = row.get(1).map(as_i64).expect("qos col");
            let payload = row.get(2).map(as_str).expect("payload col");
            (topic, qos, payload)
        })
        .collect()
}

/// Sends one POST request to a v5 route and asserts 201.
async fn post_v5_201(broker: &TestBroker, path: &str, body: Value) {
    let (status, resp) = broker.api(reqwest::Method::POST, path, body).await;
    assert_eq!(
        status, 201,
        "POST {path} expected 201, got {status}: {resp}"
    );
}

/// Creates a v5 Oracle connector, action, and rule for `topic`.
async fn setup_v5_oracle_pipeline(
    broker: &TestBroker,
    name: &str,
    env: &OracleEnv,
    password: &str,
    table: &str,
    topic: &str,
) {
    let conn_body = json!({
        "name": name,
        "type": "oracle",
        "server": env.server_addr(),
        "service_name": env.service,
        "username": env.user,
        "password": password,
    });
    post_v5_201(broker, "/api/v5/connectors", conn_body).await;

    let act_name = format!("{name}-act");
    let sql = format!("INSERT INTO {table} (topic, qos, payload) VALUES (:1, :2, :3)");
    let act_body = json!({
        "name": act_name,
        "type": "oracle",
        "connector": name,
        "parameters": { "sql": sql },
    });
    post_v5_201(broker, "/api/v5/actions", act_body).await;

    let rule_name = format!("{name}-rule");
    let rule_sql = format!("SELECT * FROM \"{topic}\"");
    let rule_body = json!({
        "id": rule_name,
        "name": rule_name,
        "sql": rule_sql,
        "actions": [act_name],
    });
    post_v5_201(broker, "/api/v5/rules", rule_body).await;
}

/// Checks that v1 connector creation fails with status 400 and expected text.
async fn assert_v1_rejected(broker: &TestBroker, id: &str, config: Value, expected: &str) {
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({"id": id, "kind": "oracle", "config": config}),
        )
        .await;
    assert_eq!(
        status, 400,
        "connector {id} expected 400, got {status}: {body}"
    );
    let text = body.to_string();
    assert!(
        text.contains(expected),
        "connector {id} error {text} does not contain {expected}"
    );
}

/// Reads one HTTP request from `stream`, parses its JSON body, and replies 200 OK.
async fn handle_http_request(mut stream: TcpStream, recorded: Arc<Mutex<Vec<Value>>>) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut chunk).await.expect("read http request");
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }
    let headers = String::from_utf8_lossy(&buf[..header_end]);
    let content_len = headers
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut chunk).await.expect("read http body");
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let body_bytes = &buf[header_end..header_end + content_len];
    if let Ok(val) = serde_json::from_slice::<Value>(body_bytes) {
        recorded.lock().expect("lock recorded").push(val);
    }
    let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
    let _ = stream.write_all(reply).await;
}

/// Case 1: verifies v5 Oracle delivery and wrong-password failure through the broker.
#[tokio::test]
#[ignore = "needs a real server (see ORACLE_* env)"]
async fn oracle_end_to_end_through_broker() {
    let env = OracleEnv::load();
    let table = env.table("e2e");
    let conn = connect_oracle(&env).await;
    create_table(&conn, &table).await;

    let broker = TestBroker::start("").await;
    setup_v5_oracle_pipeline(
        &broker,
        "ce2-oracle-e2e",
        &env,
        &env.password,
        &table,
        "ce2/oracle/e2e",
    )
    .await;

    broker
        .publish("pub-e2e", "ce2/oracle/e2e", b"msg-1", 1)
        .await;
    wait_rows(&conn, &table, 1, ROW_WAIT).await;
    let rows = read_rows(&conn, &table).await;
    assert_eq!(rows.len(), 1, "expected 1 row in {table}");
    assert_eq!(rows[0].0, "ce2/oracle/e2e");
    assert_eq!(rows[0].1, 1);
    assert_eq!(rows[0].2, "msg-1");

    setup_v5_oracle_pipeline(
        &broker,
        "ce2-oracle-badpw",
        &env,
        "wrong-password-ce2",
        &table,
        "ce2/oracle/badpw",
    )
    .await;
    broker
        .publish("pub-badpw", "ce2/oracle/badpw", b"msg-badpw", 1)
        .await;
    let (_, _, failed) = broker
        .wait_for_action_failures("ce2-oracle-badpw-rule", 1, ROW_WAIT)
        .await;
    assert!(failed >= 1, "expected failed >= 1, got {failed}");
    assert_eq!(
        count_rows_for_topic(&conn, &table, "ce2/oracle/badpw").await,
        0,
        "wrong password must not insert rows"
    );

    drop_table(&conn, &table).await;
    broker.finish().await;
}

/// Case 2: verifies v1 Oracle configuration fields and validation errors via HTTP API.
#[tokio::test]
#[ignore = "needs no server; v1 API validation runs in qualification"]
async fn oracle_settings_through_api() {
    let broker = TestBroker::start("").await;
    let valid = json!({
        "url": "http://127.0.0.1:8080/ords/qual/_/sql",
        "schema": "qual",
        "table": "qual_t",
        "username": "qual",
        "password": "qual",
        "key_columns": ["device_id"],
        "custom_upsert": "MERGE INTO qual_t t USING (SELECT :1 AS device_id, :2 AS reading FROM DUAL) s ON (t.device_id = s.device_id) WHEN MATCHED THEN UPDATE SET t.reading = s.reading WHEN NOT MATCHED THEN INSERT (device_id, reading) VALUES (s.device_id, s.reading)",
        "batch_size": 1,
    });
    broker
        .create_connector("ce2-oracle-settings", "oracle", valid)
        .await;

    let (status, list) = broker
        .api(reqwest::Method::GET, "/api/v1/connectors", Value::Null)
        .await;
    assert_eq!(status, 200, "GET /api/v1/connectors: {list}");
    let listed = list
        .as_array()
        .expect("connector list is array")
        .iter()
        .any(|entry| entry["id"].as_str() == Some("ce2-oracle-settings"));
    assert!(listed, "ce2-oracle-settings missing from {list}");

    assert_v1_rejected(
        &broker,
        "bad-url",
        json!({"url": "", "schema": "qual", "table": "qual_t", "username": "qual", "password": "qual", "key_columns": ["device_id"]}),
        "oracle url cannot be empty",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "bad-schema",
        json!({"url": "http://127.0.0.1:8080/ords/qual/_/sql", "schema": "", "table": "qual_t", "username": "qual", "password": "qual", "key_columns": ["device_id"]}),
        "oracle schema cannot be empty",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "bad-table",
        json!({"url": "http://127.0.0.1:8080/ords/qual/_/sql", "schema": "qual", "table": "", "username": "qual", "password": "qual", "key_columns": ["device_id"]}),
        "oracle table cannot be empty",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "bad-username",
        json!({"url": "http://127.0.0.1:8080/ords/qual/_/sql", "schema": "qual", "table": "qual_t", "username": "", "password": "qual", "key_columns": ["device_id"]}),
        "oracle username cannot be empty",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "bad-keys",
        json!({"url": "http://127.0.0.1:8080/ords/qual/_/sql", "schema": "qual", "table": "qual_t", "username": "qual", "password": "qual", "key_columns": []}),
        "oracle sink requires key_columns when custom_upsert is not provided",
    )
    .await;

    broker.finish().await;
}

/// Case 3: verifies v1 batch_size holds 9 messages and flushes all 10 on the 10th.
#[tokio::test]
#[ignore = "needs no server; local HTTP listener measures batch_size"]
async fn oracle_batch_size_through_broker() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind http listener");
    let port = listener.local_addr().expect("listener addr").port();
    let recorded: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let recorded_srv = Arc::clone(&recorded);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let rec = Arc::clone(&recorded_srv);
            tokio::spawn(handle_http_request(stream, rec));
        }
    });

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "url": format!("http://127.0.0.1:{port}/ords/qual/_/sql"),
        "schema": "qual",
        "table": "qual_t",
        "username": "qual",
        "password": "qual",
        "key_columns": ["device_id"],
        "batch_size": BATCH_SIZE,
    });
    broker
        .create_connector("ce2-oracle-batch", "oracle", cfg)
        .await;
    broker
        .create_forward_rule(
            "ce2-oracle-batch-rule",
            "ce2/oracle/batch",
            "ce2-oracle-batch",
        )
        .await;

    let mut client = MqttClient::connect(broker.mqtt_port, "pub-oracle-batch").await;
    for i in 0..PARTIAL_BATCH {
        let payload =
            json!({"device_id": format!("dev-{i}"), "seq": i, "reading": 1.5, "payload": "ok"})
                .to_string();
        client
            .publish("ce2/oracle/batch", payload.as_bytes(), 1)
            .await;
    }
    tokio::time::sleep(QUIET_WAIT).await;
    assert_eq!(
        recorded.lock().expect("lock recorded").len(),
        0,
        "9 messages must not flush before batch_size 10"
    );

    let last = json!({"device_id": "dev-9", "seq": 9, "reading": 1.5, "payload": "ok"}).to_string();
    client.publish("ce2/oracle/batch", last.as_bytes(), 1).await;

    let deadline = Instant::now() + BATCH_WAIT;
    loop {
        let count = recorded.lock().expect("lock recorded").len();
        if count >= BATCH_SIZE {
            break;
        }
        if Instant::now() >= deadline {
            panic!("expected {BATCH_SIZE} recorded requests, got {count}");
        }
        tokio::time::sleep(POLL_WAIT).await;
    }

    let reqs = recorded.lock().expect("lock recorded").clone();
    for i in 0..BATCH_SIZE {
        let expected = format!("dev-{i}");
        let found = reqs.iter().any(|req| req.to_string().contains(&expected));
        assert!(found, "missing row for {expected} in {reqs:?}");
    }

    broker.finish().await;
}

/// Case 4: verifies v1 buffer_capacity is accepted and listed by the HTTP API.
#[tokio::test]
#[ignore = "needs no server; v1 buffer_capacity API check runs in qualification"]
async fn oracle_buffer_capacity_through_api() {
    let broker = TestBroker::start("").await;
    let cfg = json!({
        "url": "http://127.0.0.1:8080/ords/qual/_/sql",
        "schema": "qual",
        "table": "qual_t",
        "username": "qual",
        "password": "qual",
        "key_columns": ["device_id"],
        "batch_size": 1,
        "buffer_capacity": TEST_BUFFER_CAPACITY,
    });
    broker
        .create_connector("ce2-oracle-bufcap", "oracle", cfg)
        .await;

    let (status, list) = broker
        .api(reqwest::Method::GET, "/api/v1/connectors", Value::Null)
        .await;
    assert_eq!(status, 200, "GET /api/v1/connectors: {list}");
    let listed = list
        .as_array()
        .expect("connector list is array")
        .iter()
        .any(|entry| entry["id"].as_str() == Some("ce2-oracle-bufcap"));
    assert!(listed, "ce2-oracle-bufcap missing from {list}");

    broker.finish().await;
}

/// Case 5: verifies v1 timeout_ms fails within 3 seconds on a silent TCP listener.
#[tokio::test]
#[ignore = "needs no server; local TCP listener measures timeout_ms"]
async fn oracle_timeout_through_broker() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind silent listener");
    let port = listener.local_addr().expect("listener addr").port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _keep = stream;
                tokio::time::sleep(SILENT_HOLD).await;
            });
        }
    });

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "url": format!("http://127.0.0.1:{port}/ords/qual/_/sql"),
        "schema": "qual",
        "table": "qual_t",
        "username": "qual",
        "password": "qual",
        "key_columns": ["device_id"],
        "batch_size": 1,
        "timeout_ms": TEST_TIMEOUT_MS,
    });
    broker
        .create_connector("ce2-oracle-timeout", "oracle", cfg)
        .await;
    let rule_id = broker
        .create_forward_rule(
            "ce2-oracle-timeout-rule",
            "ce2/oracle/timeout",
            "ce2-oracle-timeout",
        )
        .await;

    let payload = json!({"device_id": "d1", "seq": 1, "reading": 1.0, "payload": "t"}).to_string();
    broker
        .publish(
            "pub-oracle-timeout",
            "ce2/oracle/timeout",
            payload.as_bytes(),
            1,
        )
        .await;
    let (_, _, failed) = broker
        .wait_for_action_failures(&rule_id, 1, TIMEOUT_FAIL_WAIT)
        .await;
    assert!(failed >= 1, "expected failed >= 1 within 3 s, got {failed}");

    broker.finish().await;
}

/// Case 6: verifies v5 duplicate Oracle connector creation returns 400 ALREADY_EXISTS.
#[tokio::test]
#[ignore = "needs no server; v5 duplicate rejection runs in qualification"]
async fn oracle_duplicate_through_broker() {
    let broker = TestBroker::start("").await;
    let body = json!({
        "name": "ce2-oracle-dup",
        "type": "oracle",
        "server": "127.0.0.1:1521",
        "service_name": "FREEPDB1",
        "username": "system",
        "password": "Oraclepass1",
    });
    post_v5_201(&broker, "/api/v5/connectors", body.clone()).await;

    let (status, resp) = broker
        .api(reqwest::Method::POST, "/api/v5/connectors", body)
        .await;
    assert_eq!(
        status, 400,
        "duplicate connector expected 400, got {status}: {resp}"
    );
    assert_eq!(
        resp.get("code").and_then(|c| c.as_str()),
        Some("ALREADY_EXISTS"),
        "expected ALREADY_EXISTS: {resp}"
    );

    broker.finish().await;
}

/// Case 7: verifies unmatched topics write zero rows to Oracle.
#[tokio::test]
#[ignore = "needs a real server (see ORACLE_* env)"]
async fn oracle_unmatched_topic_through_broker() {
    let env = OracleEnv::load();
    let table = env.table("unmatched");
    let conn = connect_oracle(&env).await;
    create_table(&conn, &table).await;

    let broker = TestBroker::start("").await;
    setup_v5_oracle_pipeline(
        &broker,
        "ce2-oracle-unmatched",
        &env,
        &env.password,
        &table,
        "ce2/oracle/rule",
    )
    .await;

    broker
        .publish("pub-unmatched", "ce2/oracle/other", b"msg-other", 1)
        .await;
    tokio::time::sleep(QUIET_WAIT).await;
    assert_eq!(
        count_rows(&conn, &table).await,
        0,
        "unmatched topic must insert 0 rows"
    );

    drop_table(&conn, &table).await;
    broker.finish().await;
}

/// Case 8: verifies v5 Oracle connector, action, and rule persist across an orderly restart.
#[tokio::test]
#[ignore = "needs a real server (see ORACLE_* env)"]
async fn oracle_persist_across_restart_through_broker() {
    let env = OracleEnv::load();
    let table = env.table("restart");
    let conn = connect_oracle(&env).await;
    create_table(&conn, &table).await;

    let mut broker = TestBroker::start("").await;
    setup_v5_oracle_pipeline(
        &broker,
        "ce2-oracle-restart",
        &env,
        &env.password,
        &table,
        "ce2/oracle/restart",
    )
    .await;

    broker
        .publish("pub-rst-1", "ce2/oracle/restart", b"restart-1", 1)
        .await;
    wait_rows(&conn, &table, 1, ROW_WAIT).await;

    broker.stop_and_restart_orderly().await;

    broker
        .publish("pub-rst-2", "ce2/oracle/restart", b"restart-2", 1)
        .await;
    wait_rows(&conn, &table, 2, ROW_WAIT).await;

    drop_table(&conn, &table).await;
    broker.finish().await;
}
