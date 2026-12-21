//! End-to-end tests for the TimescaleDB connector.
//!
//! Each test boots one real broker.
//! It creates the connector and rule.
//! It publishes on a real socket.
//! It reads each row back from the server.

use std::time::{Duration, Instant, SystemTime};

use super::e2e_support::TestBroker;
use serde_json::{json, Value};

/// Bound for one server round trip.
/// Reason: 60 s covers a slow server insert.
/// Source: pipeline timeout budget.
const ROW_WAIT: Duration = Duration::from_secs(60);
/// Bound for batch and timeout flushes.
/// Reason: 10 s satisfies the spec flush window.
/// Source: CE2-22 batch proof method.
const BATCH_WAIT: Duration = Duration::from_secs(10);
/// Pause between server polls.
/// Reason: 200 ms polls fast without load.
/// Source: loopback delivery is instant.
const POLL_WAIT: Duration = Duration::from_millis(200);
/// Quiet bound before asserting zero rows.
/// Reason: 5 s lets any unexpected write arrive.
/// Source: CE2-22 quiet proof method.
const QUIET_WAIT: Duration = Duration::from_secs(5);
/// Rows of one size-triggered batch.
/// Reason: 10 proves a batch, not one send.
/// Source: CE2-22 batch size case.
const BATCH_ROWS: usize = 10;
/// Linger of the time-triggered test.
/// Reason: 200 ms flushes fast above scheduling noise.
/// Source: CE2-22 batch timeout case.
const TIMEOUT_MS: u64 = 200;
/// Wait past linger before publishing the flushing message.
/// Reason: 300 ms exceeds TIMEOUT_MS cleanly.
/// Source: CE2-22 batch timeout case.
const LINGER_WAIT: Duration = Duration::from_millis(300);
/// Pool bound of the pool test.
/// Reason: 2 bounds server sessions per the spec.
/// Source: CE2-22 pool size case.
const POOL_SIZE: usize = 2;
/// Rows of the concurrent pool load.
/// Reason: 20 exceeds one batch and exercises the pool.
/// Source: CE2-22 pool size case.
const POOL_ROWS: usize = 20;
/// Single expected row count.
/// Reason: 1 row proves delivery and template binding.
/// Source: CE2-22 forward case.
const ONE_ROW: i64 = 1;
/// Default pool size for standard test configs.
/// Reason: 10 matches the sink default.
/// Source: CE2-22 default test config.
const DEFAULT_POOL_SIZE: usize = 10;
/// Default batch timeout for standard test configs.
/// Reason: 50 ms matches the sink default.
/// Source: CE2-22 default test config.
const DEFAULT_TIMEOUT_MS: u64 = 50;
/// Maximum allowed clock skew for inserted `time` column.
/// Reason: 120 s covers test startup and server round trip.
/// Source: CE2-22 forward timestamp check.
const TIME_SKEW_BOUND: Duration = Duration::from_secs(120);

struct TsEnv {
    host: String,
    port: u16,
    database: String,
    user: String,
    password: String,
    table_base: String,
}

impl TsEnv {
    /// Reads required server settings from the environment.
    /// Reason: a missing variable must fail, never skip.
    /// Source: CE2-22 qualification rule.
    fn load() -> Self {
        Self {
            host: qual_env("TIMESCALEDB_HOST"),
            port: qual_env("TIMESCALEDB_PORT").parse().expect("port parses"),
            database: check_ident("database", &qual_env("TIMESCALEDB_DATABASE")),
            user: qual_env("TIMESCALEDB_USER"),
            password: qual_env("TIMESCALEDB_PASSWORD"),
            table_base: check_ident("table", &qual_env("TIMESCALEDB_TABLE")),
        }
    }

    fn url(&self, user: &str, password: &str) -> String {
        format!(
            "postgresql://{user}:{password}@{}:{}/{}",
            self.host, self.port, self.database
        )
    }

    fn table(&self, case: &str) -> String {
        let name = format!("{}_{case}_{}", self.table_base, run_suffix());
        check_ident("table", &name)
    }
}

/// Reads one required environment variable.
fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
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

/// Builds a unique suffix for one test run.
fn run_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|span| span.as_nanos())
        .unwrap_or(0);
    format!("{nanos}_{}", std::process::id())
}

/// Connects one observer client to TimescaleDB.
async fn connect_ts(env: &TsEnv) -> tokio_postgres::Client {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env.host)
        .port(env.port)
        .user(&env.user)
        .password(&env.password)
        .dbname(&env.database);
    let (client, connection) = cfg
        .connect(tokio_postgres::NoTls)
        .await
        .expect("observer connects to timescaledb");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// Creates a test hypertable with the requested time column.
async fn create_hypertable(client: &tokio_postgres::Client, table: &str, time_col: &str) {
    client
        .batch_execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
        .await
        .expect("install timescaledb extension");
    client
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS {table}; CREATE TABLE {table} ({time_col} TIMESTAMPTZ NOT NULL, device_id TEXT NOT NULL, topic TEXT NOT NULL, metrics JSONB NOT NULL, PRIMARY KEY ({time_col}, device_id))"
        ))
        .await
        .expect("create hypertable base table");
    client
        .batch_execute(&format!(
            "SELECT create_hypertable('{table}', '{time_col}', chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE)"
        ))
        .await
        .expect("convert table to hypertable");
}

/// Drops a test hypertable.
async fn drop_table(client: &tokio_postgres::Client, table: &str) {
    let _ = client
        .batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await;
}

/// Counts rows in a test hypertable.
async fn count_rows(client: &tokio_postgres::Client, table: &str) -> i64 {
    let row = client
        .query_one(&format!("SELECT COUNT(*) FROM {table}"), &[])
        .await
        .expect("count query succeeds");
    row.get(0)
}

/// Polls until the test hypertable holds `expected` rows or times out.
async fn wait_rows(client: &tokio_postgres::Client, table: &str, expected: i64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let count = count_rows(client, table).await;
        if count == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {expected} rows in {table}; got {count}"
        );
        tokio::time::sleep(POLL_WAIT).await;
    }
}

/// Reads the first `(time, device_id, topic, metrics)` tuple from a hypertable.
async fn read_first_row(
    client: &tokio_postgres::Client,
    table: &str,
    time_col: &str,
) -> (SystemTime, String, String, Value) {
    let row = client
        .query_one(
            &format!("SELECT {time_col}, device_id, topic, metrics::text FROM {table} LIMIT 1"),
            &[],
        )
        .await
        .expect("read row succeeds");
    let metrics_text: String = row.get(3);
    let metrics: Value = serde_json::from_str(&metrics_text).expect("metrics JSON parses");
    (row.get(0), row.get(1), row.get(2), metrics)
}

/// Counts open server connections for one user and database, excluding the observer.
async fn active_connections(client: &tokio_postgres::Client, user: &str, database: &str) -> i64 {
    let row = client
        .query_one(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE usename = $1 AND datname = $2 AND pid <> pg_backend_pid()",
            &[&user, &database],
        )
        .await
        .expect("pg_stat_activity query succeeds");
    row.get(0)
}

/// Builds a v1 TimescaleDB connector configuration.
fn ts_config(url: &str, table: &str, time_col: &str, extra: Value) -> Value {
    let mut config = json!({
        "connection_url": url,
        "hypertable": table,
        "time_column": time_col,
        "sql_template": format!(
            "INSERT INTO {table} ({time_col}, device_id, topic, metrics)              VALUES ($1, $2, $3, $4::jsonb)              ON CONFLICT ({time_col}, device_id) DO UPDATE SET metrics = EXCLUDED.metrics"
        ),
        "pool_size": DEFAULT_POOL_SIZE,
        "batch_size": 1,
        "batch_timeout_ms": DEFAULT_TIMEOUT_MS,
    });
    for (key, val) in extra.as_object().expect("extra is an object") {
        config[key] = val.clone();
    }
    config
}

/// Asserts that a v1 connector create fails with 400 and stores nothing.
async fn assert_v1_rejected(broker: &TestBroker, id: &str, config: Value, expected_text: &str) {
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": id,
                "kind": "timescaledb",
                "config": config,
            }),
        )
        .await;
    assert_eq!(status, 400, "create {id} must fail: {body}");
    assert!(
        body.to_string().contains(expected_text),
        "error must contain {expected_text:?}, got: {body}"
    );
    let listed = broker.list_connectors().await;
    assert!(
        !listed
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["id"] == id)),
        "refused connector {id} must store nothing"
    );
}

/// Case 1: forwards one message through the broker to TimescaleDB at QoS 1.
///
/// Covers `hypertable`, `time_column`, and `sql_template`.
#[tokio::test]
#[ignore = "needs a real TimescaleDB server (see TIMESCALEDB_* env)"]
async fn timescaledb_forward_through_broker() {
    let env = TsEnv::load();
    let table = env.table("fwd");
    let time_col = "time";
    let url = env.url(&env.user, &env.password);
    let client = connect_ts(&env).await;
    create_hypertable(&client, &table, time_col).await;

    let before = SystemTime::now();
    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-ts-fwd",
            "timescaledb",
            ts_config(&url, &table, time_col, json!({})),
        )
        .await;
    let rule = broker
        .create_forward_rule("ce2-ts-fwd-rule", "sensors/qual", "ce2-ts-fwd")
        .await;

    broker
        .publish(
            "ce2-ts-fwd-pub",
            "sensors/qual",
            br#"{"device_id":"dev-00001","temp":21.5}"#,
            1,
        )
        .await;
    broker
        .wait_for_action_success(&rule, ONE_ROW as u64, ROW_WAIT)
        .await;
    wait_rows(&client, &table, ONE_ROW, ROW_WAIT).await;

    let (ts, device_id, topic, metrics) = read_first_row(&client, &table, time_col).await;
    let skew = match ts.duration_since(before) {
        Ok(d) => d,
        Err(e) => e.duration(),
    };
    assert!(
        skew <= TIME_SKEW_BOUND,
        "inserted time {ts:?} is too far from UTC now {before:?}: {skew:?}"
    );
    assert_eq!(device_id, "dev-00001", "device_id matches");
    assert_eq!(topic, "sensors/qual", "topic matches");
    assert_eq!(metrics["temp"], json!(21.5), "metrics payload matches");

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 2: rejects invalid `sql_template`, `hypertable`, and `time_column` at connector create.
///
/// Needs no server.
#[tokio::test]
async fn timescaledb_sql_template_rejected_through_broker() {
    let broker = TestBroker::start("").await;
    let url = "postgresql://qual:qualpass1@127.0.0.1:5432/qual";
    let valid_sql =
        "INSERT INTO m (time, device_id, topic, metrics) VALUES ($1, $2, $3, $4::jsonb)";
    let cases = [
        (
            "ce2-ts-tpl-missing",
            json!({
                "connection_url": url,
                "hypertable": "m",
                "sql_template": "INSERT INTO m VALUES ($1, $2)",
            }),
            "timescaledb sql_template must reference exactly $1",
        ),
        (
            "ce2-ts-tpl-param5",
            json!({
                "connection_url": url,
                "hypertable": "m",
                "sql_template": "INSERT INTO m VALUES ($1, $2, $3, $4, $5)",
            }),
            "timescaledb sql_template must reference exactly $1",
        ),
        (
            "ce2-ts-bad-table",
            json!({
                "connection_url": url,
                "hypertable": "bad-table!",
                "sql_template": valid_sql,
            }),
            "timescaledb hypertable must match [A-Za-z0-9_]+",
        ),
        (
            "ce2-ts-bad-time-col",
            json!({
                "connection_url": url,
                "hypertable": "m",
                "time_column": "bad-col!",
                "sql_template": valid_sql,
            }),
            "timescaledb time_column must match [A-Za-z0-9_]+",
        ),
    ];
    for (id, cfg, expected) in cases {
        assert_v1_rejected(&broker, id, cfg, expected).await;
    }
    broker.finish().await;
}

/// Case 3: proves `connection_url` authentication, wrong-password failure counter, and URL validation.
///
/// Covers `connection_url`.
#[tokio::test]
#[ignore = "needs a real TimescaleDB server (see TIMESCALEDB_* env)"]
async fn timescaledb_auth_through_broker() {
    let env = TsEnv::load();
    let ok_table = env.table("auth_ok");
    let bad_table = env.table("auth_bad");
    let client = connect_ts(&env).await;
    create_hypertable(&client, &ok_table, "time").await;
    create_hypertable(&client, &bad_table, "time").await;

    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-ts-auth-ok",
            "timescaledb",
            ts_config(
                &env.url(&env.user, &env.password),
                &ok_table,
                "time",
                json!({}),
            ),
        )
        .await;
    let ok_rule = broker
        .create_forward_rule(
            "ce2-ts-auth-ok-rule",
            "ce2/timescaledb/auth/ok",
            "ce2-ts-auth-ok",
        )
        .await;

    broker
        .create_connector(
            "ce2-ts-auth-bad",
            "timescaledb",
            ts_config(
                &env.url(&env.user, "wrong-password-ce2-22"),
                &bad_table,
                "time",
                json!({}),
            ),
        )
        .await;
    let bad_rule = broker
        .create_forward_rule(
            "ce2-ts-auth-bad-rule",
            "ce2/timescaledb/auth/bad",
            "ce2-ts-auth-bad",
        )
        .await;

    broker
        .publish(
            "ce2-ts-auth-ok-pub",
            "ce2/timescaledb/auth/ok",
            br#"{"auth":"ok"}"#,
            1,
        )
        .await;
    broker
        .wait_for_action_success(&ok_rule, ONE_ROW as u64, ROW_WAIT)
        .await;
    wait_rows(&client, &ok_table, ONE_ROW, ROW_WAIT).await;

    broker
        .publish(
            "ce2-ts-auth-bad-pub",
            "ce2/timescaledb/auth/bad",
            br#"{"auth":"bad"}"#,
            1,
        )
        .await;
    broker
        .wait_for_action_failures(&bad_rule, 1, ROW_WAIT)
        .await;
    assert_eq!(
        count_rows(&client, &bad_table).await,
        0,
        "wrong password must not write"
    );

    assert_v1_rejected(
        &broker,
        "ce2-ts-url-scheme",
        ts_config(
            "mysql://qual:qualpass1@127.0.0.1:5432/qual",
            &ok_table,
            "time",
            json!({}),
        ),
        "timescaledb connection_url must be postgresql://",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "ce2-ts-url-port",
        ts_config(
            "postgresql://qual:qualpass1@127.0.0.1:notaport/qual",
            &ok_table,
            "time",
            json!({}),
        ),
        "timescaledb bad port",
    )
    .await;

    drop_table(&client, &ok_table).await;
    drop_table(&client, &bad_table).await;
    broker.finish().await;
}

/// Case 4: bounds open server connections under concurrent QoS 1 load.
///
/// Covers `pool_size`.
#[tokio::test]
#[ignore = "needs a real TimescaleDB server (see TIMESCALEDB_* env)"]
async fn timescaledb_pool_size_through_broker() {
    let env = TsEnv::load();
    let table = env.table("pool");
    let url = env.url(&env.user, &env.password);
    let client = connect_ts(&env).await;
    create_hypertable(&client, &table, "time").await;

    let broker = TestBroker::start("").await;
    assert_v1_rejected(
        &broker,
        "ce2-ts-pool-zero",
        ts_config(&url, &table, "time", json!({"pool_size": 0})),
        "timescaledb pool_size must be >= 1",
    )
    .await;

    broker
        .create_connector(
            "ce2-ts-pool",
            "timescaledb",
            ts_config(
                &url,
                &table,
                "time",
                json!({"pool_size": POOL_SIZE, "batch_size": 5, "batch_timeout_ms": 60_000}),
            ),
        )
        .await;
    let rule = broker
        .create_forward_rule("ce2-ts-pool-rule", "ce2/timescaledb/pool", "ce2-ts-pool")
        .await;

    let ids: Vec<String> = (0..POOL_ROWS)
        .map(|seq| format!("ce2-ts-pool-pub-{seq}"))
        .collect();
    let payloads: Vec<Vec<u8>> = (0..POOL_ROWS)
        .map(|seq| format!(r#"{{"device_id":"dev-pool-{seq:02}","seq":{seq}}}"#).into_bytes())
        .collect();
    futures::future::join_all(
        ids.iter()
            .zip(payloads.iter())
            .map(|(id, payload)| broker.publish(id, "ce2/timescaledb/pool", payload, 1)),
    )
    .await;

    let mut max_conns = 0i64;
    let deadline = Instant::now() + ROW_WAIT;
    loop {
        let conns = active_connections(&client, &env.user, &env.database).await;
        max_conns = max_conns.max(conns);
        if count_rows(&client, &table).await == POOL_ROWS as i64 {
            break;
        }
        assert!(Instant::now() < deadline, "pool rows did not arrive");
        tokio::time::sleep(POLL_WAIT).await;
    }
    broker
        .wait_for_action_success(&rule, POOL_ROWS as u64, ROW_WAIT)
        .await;
    assert!(
        max_conns <= POOL_SIZE as i64,
        "open server connections stayed at {max_conns}, max is {POOL_SIZE}"
    );

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 5: flushes a batch when `batch_size` is reached.
///
/// Covers `batch_size`.
#[tokio::test]
#[ignore = "needs a real TimescaleDB server (see TIMESCALEDB_* env)"]
async fn timescaledb_batch_size_through_broker() {
    let env = TsEnv::load();
    let table = env.table("batch");
    let url = env.url(&env.user, &env.password);
    let client = connect_ts(&env).await;
    create_hypertable(&client, &table, "time").await;

    let broker = TestBroker::start("").await;
    assert_v1_rejected(
        &broker,
        "ce2-ts-batch-zero",
        ts_config(&url, &table, "time", json!({"batch_size": 0})),
        "timescaledb batch_size must be >= 1",
    )
    .await;

    broker
        .create_connector(
            "ce2-ts-batch",
            "timescaledb",
            ts_config(
                &url,
                &table,
                "time",
                json!({"batch_size": BATCH_ROWS, "batch_timeout_ms": 60_000}),
            ),
        )
        .await;
    broker
        .create_forward_rule("ce2-ts-batch-rule", "ce2/timescaledb/batch", "ce2-ts-batch")
        .await;

    for seq in 0..(BATCH_ROWS - 1) {
        broker
            .publish(
                &format!("ce2-ts-batch-pub-{seq}"),
                "ce2/timescaledb/batch",
                format!(r#"{{"seq":{seq}}}"#).as_bytes(),
                1,
            )
            .await;
    }

    tokio::time::sleep(QUIET_WAIT).await;
    assert_eq!(
        count_rows(&client, &table).await,
        0,
        "nine rows stay buffered below batch_size"
    );

    broker
        .publish(
            "ce2-ts-batch-pub-last",
            "ce2/timescaledb/batch",
            br#"{"seq":9}"#,
            1,
        )
        .await;
    wait_rows(&client, &table, BATCH_ROWS as i64, BATCH_WAIT).await;

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 6: flushes a stale partial batch when a later publish arrives after `batch_timeout_ms`.
///
/// Covers `batch_timeout_ms`.
#[tokio::test]
#[ignore = "needs a real TimescaleDB server (see TIMESCALEDB_* env)"]
async fn timescaledb_batch_timeout_through_broker() {
    let env = TsEnv::load();
    let table = env.table("timeout");
    let url = env.url(&env.user, &env.password);
    let client = connect_ts(&env).await;
    create_hypertable(&client, &table, "time").await;

    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-ts-timeout",
            "timescaledb",
            ts_config(
                &url,
                &table,
                "time",
                json!({"batch_size": 100, "batch_timeout_ms": TIMEOUT_MS}),
            ),
        )
        .await;
    broker
        .create_forward_rule(
            "ce2-ts-timeout-rule",
            "ce2/timescaledb/timeout",
            "ce2-ts-timeout",
        )
        .await;

    for seq in 1..=2 {
        broker
            .publish(
                &format!("ce2-ts-timeout-pub-{seq}"),
                "ce2/timescaledb/timeout",
                format!(r#"{{"seq":{seq}}}"#).as_bytes(),
                1,
            )
            .await;
    }

    tokio::time::sleep(LINGER_WAIT).await;
    assert_eq!(
        count_rows(&client, &table).await,
        0,
        "two messages stay buffered until a post-linger publish triggers flush"
    );

    broker
        .publish(
            "ce2-ts-timeout-pub-3",
            "ce2/timescaledb/timeout",
            br#"{"seq":3}"#,
            1,
        )
        .await;
    wait_rows(&client, &table, 3, BATCH_WAIT).await;

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 7: recovers and writes after server backends are terminated.
#[tokio::test]
#[ignore = "needs a real TimescaleDB server (see TIMESCALEDB_* env)"]
async fn timescaledb_retry_on_connection_error_through_broker() {
    let env = TsEnv::load();
    let table = env.table("retry");
    let url = env.url(&env.user, &env.password);
    let client = connect_ts(&env).await;
    create_hypertable(&client, &table, "time").await;

    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-ts-retry",
            "timescaledb",
            ts_config(&url, &table, "time", json!({"pool_size": 1})),
        )
        .await;
    let rule = broker
        .create_forward_rule("ce2-ts-retry-rule", "ce2/timescaledb/retry", "ce2-ts-retry")
        .await;

    broker
        .publish(
            "ce2-ts-retry-pub-1",
            "ce2/timescaledb/retry",
            br#"{"device_id":"dev-retry-1","seq":1}"#,
            1,
        )
        .await;
    broker
        .wait_for_action_success(&rule, ONE_ROW as u64, ROW_WAIT)
        .await;
    wait_rows(&client, &table, ONE_ROW, ROW_WAIT).await;

    let killed: Vec<bool> = client
        .query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1 AND datname = $2 AND pid <> pg_backend_pid()",
            &[&env.user, &env.database],
        )
        .await
        .expect("terminate pooled backends")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(
        killed.into_iter().any(|granted| granted),
        "expected at least one pooled backend to terminate"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;

    broker
        .publish(
            "ce2-ts-retry-pub-2",
            "ce2/timescaledb/retry",
            br#"{"device_id":"dev-retry-2","seq":2}"#,
            1,
        )
        .await;
    wait_rows(&client, &table, 2, ROW_WAIT).await;

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 8: rejects duplicate connector creation via `/api/v1/connectors`.
///
/// Needs no server.
#[tokio::test]
async fn timescaledb_duplicate_through_broker() {
    let broker = TestBroker::start("").await;
    let body = json!({
        "name": "ce2-timescaledb-dup",
        "type": "timescaledb",
        "server": "127.0.0.1:5432",
        "database": "qual",
        "username": "qual",
        "password": "qualpass1",
    });
    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body.clone())
        .await;
    assert_eq!(status, 201, "first create succeeds: {answer}");

    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body)
        .await;
    assert_eq!(status, 400, "duplicate create fails: {answer}");
    assert_eq!(
        answer.get("code").and_then(|code| code.as_str()),
        Some("ALREADY_EXISTS"),
        "duplicate returns ALREADY_EXISTS: {answer}"
    );
    broker.finish().await;
}

/// Case 9: writes no rows when no rule matches the published topic.
#[tokio::test]
#[ignore = "needs a real TimescaleDB server (see TIMESCALEDB_* env)"]
async fn timescaledb_unmatched_topic_through_broker() {
    let env = TsEnv::load();
    let table = env.table("nomatch");
    let url = env.url(&env.user, &env.password);
    let client = connect_ts(&env).await;
    create_hypertable(&client, &table, "time").await;

    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-ts-nomatch",
            "timescaledb",
            ts_config(&url, &table, "time", json!({})),
        )
        .await;
    broker
        .create_forward_rule(
            "ce2-ts-nomatch-rule",
            "ce2/timescaledb/rule",
            "ce2-ts-nomatch",
        )
        .await;

    broker
        .publish(
            "ce2-ts-nomatch-pub",
            "ce2/timescaledb/other",
            br#"{"seq":1}"#,
            1,
        )
        .await;
    tokio::time::sleep(QUIET_WAIT).await;
    assert_eq!(
        count_rows(&client, &table).await,
        0,
        "unmatched topic writes no row"
    );

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 10: persists `/api/v1` connector, action, and rule across an orderly restart.
#[tokio::test]
#[ignore = "defect: no v5 timescaledb arm in crates/broker-api/src/v5/action_sinks.rs (action_owned_kind) or v5/rules.rs; kept untouched per CE2-22 Not in scope"]
async fn timescaledb_persist_across_restart_through_broker() {
    let env = TsEnv::load();
    let table = env.table("restart");
    let client = connect_ts(&env).await;
    create_hypertable(&client, &table, "time").await;
    let sql = format!(
        "INSERT INTO {table} (time, device_id, topic, metrics)          VALUES ($1, $2, $3, $4::jsonb)          ON CONFLICT (time, device_id) DO UPDATE SET metrics = EXCLUDED.metrics"
    );

    let mut broker = TestBroker::start("").await;
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "ce2-timescaledb-restart",
                "type": "timescaledb",
                "server": format!("{}:{}", env.host, env.port),
                "database": env.database,
                "username": env.user,
                "password": env.password,
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 connector creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/actions",
            json!({
                "name": "ce2-timescaledb-restart-act",
                "type": "timescaledb",
                "connector": "ce2-timescaledb-restart",
                "parameters": {"hypertable": table, "sql": sql},
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 action creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/rules",
            json!({
                "id": "ce2-timescaledb-restart-rule",
                "name": "ce2-timescaledb-restart-rule",
                "sql": "SELECT * FROM \"ce2/timescaledb/restart\"",
                "actions": ["ce2-timescaledb-restart-act"],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule creates: {body}");

    broker
        .publish(
            "ce2-ts-restart-pub1",
            "ce2/timescaledb/restart",
            br#"{"seq":11}"#,
            1,
        )
        .await;
    wait_rows(&client, &table, ONE_ROW, ROW_WAIT).await;

    broker.stop_and_restart_orderly().await;

    broker
        .publish(
            "ce2-ts-restart-pub2",
            "ce2/timescaledb/restart",
            br#"{"seq":12}"#,
            1,
        )
        .await;
    wait_rows(&client, &table, 2, ROW_WAIT).await;

    drop_table(&client, &table).await;
    broker.finish().await;
}
