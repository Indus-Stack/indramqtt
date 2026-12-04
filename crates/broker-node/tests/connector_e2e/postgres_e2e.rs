//! End-to-end tests for the PostgreSQL connector.
//!
//! Each test boots one real broker.
//! It creates the connector and rule.
//! It publishes on a real socket.
//! It reads each row back from the server.

use std::time::{Duration, Instant};

use super::e2e_support::TestBroker;
use serde_json::{json, Value};

/// Bound for one server round trip.
/// Reason: 60 s covers a slow server insert.
/// Source: pipeline timeout budget.
const ROW_WAIT: Duration = Duration::from_secs(60);
/// Bound for batch and timeout flushes.
/// Reason: 10 s satisfies the spec flush window.
/// Source: CE2-15 batch proof method.
const BATCH_WAIT: Duration = Duration::from_secs(10);
/// Pause between server polls.
/// Reason: 200 ms polls fast without load.
/// Source: loopback delivery is instant.
const POLL_WAIT: Duration = Duration::from_millis(200);
/// Quiet bound before asserting zero rows.
/// Reason: 5 s lets any unexpected write arrive.
/// Source: CE2-15 quiet proof method.
const QUIET_WAIT: Duration = Duration::from_secs(5);
/// Rows of one size-triggered batch.
/// Reason: 10 proves a batch, not one send.
/// Source: CE2-15 batch size case.
const BATCH_ROWS: usize = 10;
/// Linger of the time-triggered test.
/// Reason: 200 ms flushes fast above scheduling noise.
/// Source: CE2-15 batch timeout case.
const TIMEOUT_MS: u64 = 200;
/// Pool bound of the pool test.
/// Reason: 2 bounds server sessions per the spec.
/// Source: CE2-15 pool size case.
const POOL_SIZE: usize = 2;
/// Rows of the concurrent pool load.
/// Reason: 10 exceeds one batch and exercises the pool.
/// Source: CE2-15 pool size case.
const POOL_ROWS: usize = 10;
/// Single expected row count.
/// Reason: 1 row proves delivery and template binding.
/// Source: CE2-15 forward case.
const ONE_ROW: i64 = 1;
/// Default pool size for standard test configs.
/// Reason: 10 matches the sink default.
/// Source: CE2-15 default test config.
const DEFAULT_POOL_SIZE: usize = 10;
/// Default batch timeout for standard test configs.
/// Reason: 50 ms matches the sink default.
/// Source: CE2-15 default test config.
const DEFAULT_TIMEOUT_MS: u64 = 50;

struct PgEnv {
    host: String,
    port: u16,
    database: String,
    user: String,
    password: String,
    table_base: String,
}

impl PgEnv {
    /// Reads required server settings from the environment.
    /// Reason: a missing variable must fail, never skip.
    /// Source: CE2-15 qualification rule.
    fn load() -> Self {
        Self {
            host: qual_env("POSTGRES_HOST"),
            port: qual_env("POSTGRES_PORT").parse().expect("port parses"),
            database: check_ident("database", &qual_env("POSTGRES_DATABASE")),
            user: qual_env("POSTGRES_USER"),
            password: qual_env("POSTGRES_PASSWORD"),
            table_base: check_ident("table", &qual_env("POSTGRES_TABLE")),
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
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|span| span.as_nanos())
        .unwrap_or(0);
    format!("{nanos}_{}", std::process::id())
}

/// Connects one observer client to PostgreSQL.
async fn connect_pg(env: &PgEnv) -> tokio_postgres::Client {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(&env.host)
        .port(env.port)
        .user(&env.user)
        .password(&env.password)
        .dbname(&env.database);
    let (client, connection) = cfg
        .connect(tokio_postgres::NoTls)
        .await
        .expect("observer connects to postgres");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// Drops one test table if it exists.
async fn drop_table(client: &tokio_postgres::Client, table: &str) {
    client
        .batch_execute(&format!("DROP TABLE IF EXISTS {table}"))
        .await
        .expect("drop table succeeds");
}

/// Creates one test table with `topic`, `qos`, and `payload` columns.
async fn create_table(client: &tokio_postgres::Client, table: &str) {
    drop_table(client, table).await;
    client
        .batch_execute(&format!(
            "CREATE TABLE {table} (topic TEXT NOT NULL, qos TEXT NOT NULL, payload TEXT NOT NULL)"
        ))
        .await
        .expect("create table succeeds");
}

/// Counts rows in one test table.
async fn count_rows(client: &tokio_postgres::Client, table: &str) -> i64 {
    let row = client
        .query_one(&format!("SELECT COUNT(*) FROM {table}"), &[])
        .await
        .expect("count query succeeds");
    row.get(0)
}

/// Waits until one table holds the expected row count.
async fn wait_rows(client: &tokio_postgres::Client, table: &str, expect: i64, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let seen = count_rows(client, table).await;
        if seen == expect {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "table {table} holds {seen} rows, want {expect}"
        );
        tokio::time::sleep(POLL_WAIT).await;
    }
}

/// Reads the first row as `(topic, qos, payload)`.
async fn read_first_row(client: &tokio_postgres::Client, table: &str) -> (String, String, String) {
    let row = client
        .query_one(
            &format!("SELECT topic, qos, payload FROM {table} LIMIT 1"),
            &[],
        )
        .await
        .expect("read row succeeds");
    (row.get(0), row.get(1), row.get(2))
}

/// Counts open server connections for one user and database.
async fn active_connections(client: &tokio_postgres::Client, user: &str, database: &str) -> i64 {
    let row = client
        .query_one(
            "SELECT COUNT(*) FROM pg_stat_activity WHERE usename = $1 AND datname = $2",
            &[&user, &database],
        )
        .await
        .expect("pg_stat_activity query succeeds");
    row.get(0)
}

/// Builds a v1 PostgreSQL connector configuration.
fn pg_config(url: &str, table: &str, extra: Value) -> Value {
    let mut config = json!({
        "connection_url": url,
        "sql_template": format!("INSERT INTO {table} (topic, qos, payload) VALUES ($1, $2, $3)"),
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
            "/api/v1/connectors",
            json!({
                "id": id,
                "kind": "postgres",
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

/// Case 1: forwards one message through the broker to PostgreSQL.
///
/// Covers `sql_template`.
#[tokio::test]
#[ignore = "needs a real server (see POSTGRES_* env)"]
async fn postgres_forward_through_broker() {
    let env = PgEnv::load();
    let table = env.table("fwd");
    let url = env.url(&env.user, &env.password);
    let client = connect_pg(&env).await;
    create_table(&client, &table).await;

    let broker = TestBroker::start("").await;
    broker
        .create_connector("ce2-pg-fwd", "postgres", pg_config(&url, &table, json!({})))
        .await;
    let rule = broker
        .create_forward_rule("ce2-pg-fwd-rule", "ce2/postgres/fwd", "ce2-pg-fwd")
        .await;

    broker
        .publish("ce2-pg-fwd-pub", "ce2/postgres/fwd", br#"{"seq":1}"#, 0)
        .await;
    broker
        .wait_for_action_success(&rule, ONE_ROW as u64, ROW_WAIT)
        .await;
    wait_rows(&client, &table, ONE_ROW, ROW_WAIT).await;

    let (topic, qos, payload) = read_first_row(&client, &table).await;
    assert_eq!(topic, "ce2/postgres/fwd", "topic matches");
    assert_eq!(qos, "0", "qos matches");
    assert_eq!(payload, r#"{"seq":1}"#, "payload matches");

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 2: proves SCRAM auth, MD5 auth, wrong password refusal, and URL validation.
///
/// Covers `connection_url`.
#[tokio::test]
#[ignore = "needs a real server (see POSTGRES_* env)"]
async fn postgres_auth_through_broker() {
    let env = PgEnv::load();
    let md5_user = qual_env("POSTGRES_MD5_USER");
    let md5_password = qual_env("POSTGRES_MD5_PASSWORD");
    let scram_table = env.table("auth_scram");
    let md5_table = env.table("auth_md5");
    let bad_table = env.table("auth_bad");

    let client = connect_pg(&env).await;
    for table in [&scram_table, &md5_table, &bad_table] {
        create_table(&client, table).await;
    }
    // The md5 user only has schema usage (QUAL-SETUP); grant INSERT on its
    // auth table so the broker can write through it.
    client
        .batch_execute(&format!("GRANT INSERT ON TABLE {md5_table} TO {md5_user}"))
        .await
        .expect("grant insert on md5 auth table succeeds");

    let scram_url = env.url(&env.user, &env.password);
    let md5_url = env.url(&md5_user, &md5_password);
    let bad_url = env.url(&env.user, "wrongpass1");

    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-pg-scram",
            "postgres",
            pg_config(&scram_url, &scram_table, json!({})),
        )
        .await;
    broker
        .create_connector(
            "ce2-pg-md5",
            "postgres",
            pg_config(&md5_url, &md5_table, json!({})),
        )
        .await;
    broker
        .create_connector(
            "ce2-pg-bad",
            "postgres",
            pg_config(&bad_url, &bad_table, json!({})),
        )
        .await;

    let scram_rule = broker
        .create_forward_rule("ce2-pg-scram-rule", "ce2/postgres/scram", "ce2-pg-scram")
        .await;
    let md5_rule = broker
        .create_forward_rule("ce2-pg-md5-rule", "ce2/postgres/md5", "ce2-pg-md5")
        .await;
    let bad_rule = broker
        .create_forward_rule("ce2-pg-bad-rule", "ce2/postgres/bad", "ce2-pg-bad")
        .await;

    broker
        .publish("ce2-pg-scram-pub", "ce2/postgres/scram", br#"{"seq":1}"#, 0)
        .await;
    broker
        .publish("ce2-pg-md5-pub", "ce2/postgres/md5", br#"{"seq":2}"#, 0)
        .await;
    broker
        .wait_for_action_success(&scram_rule, ONE_ROW as u64, ROW_WAIT)
        .await;
    broker
        .wait_for_action_success(&md5_rule, ONE_ROW as u64, ROW_WAIT)
        .await;
    wait_rows(&client, &scram_table, ONE_ROW, ROW_WAIT).await;
    wait_rows(&client, &md5_table, ONE_ROW, ROW_WAIT).await;

    broker
        .publish("ce2-pg-bad-pub", "ce2/postgres/bad", br#"{"seq":3}"#, 0)
        .await;
    let (_, _, failed) = broker
        .wait_for_action_failures(&bad_rule, ONE_ROW as u64, ROW_WAIT)
        .await;
    assert!(failed >= ONE_ROW as u64, "wrong password counts a failure");
    tokio::time::sleep(QUIET_WAIT).await;
    assert_eq!(
        count_rows(&client, &bad_table).await,
        0,
        "wrong password writes no row"
    );

    assert_v1_rejected(
        &broker,
        "ce2-pg-empty-url",
        pg_config("", &scram_table, json!({})),
        "postgres connection_url must not be empty",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "ce2-pg-bad-scheme",
        pg_config("mysql://u:p@127.0.0.1:5432/qual", &scram_table, json!({})),
        "postgres url must start with postgresql://",
    )
    .await;

    for table in [&scram_table, &md5_table, &bad_table] {
        drop_table(&client, table).await;
    }
    broker.finish().await;
}

/// Case 3: rejects invalid `sql_template` values at create time.
///
/// Needs no server.
#[tokio::test]
#[ignore = "needs no server; template validation runs in qualification"]
async fn postgres_sql_template_rejected_through_broker() {
    let broker = TestBroker::start("").await;
    let url = "postgresql://qual:qualpass1@127.0.0.1:5432/qual";
    let cases = [
        (
            "ce2-pg-tpl-4",
            "INSERT INTO t VALUES ($1, $2, $4)",
            "postgres only $1 (topic), $2 (qos) and $3 (payload) exist, got $4",
        ),
        (
            "ce2-pg-tpl-0",
            "INSERT INTO t VALUES ($0, $1, $2)",
            "postgres only $1 (topic), $2 (qos) and $3 (payload) exist, got $0",
        ),
        (
            "ce2-pg-tpl-empty",
            "",
            "postgres sql_template must not be empty",
        ),
    ];
    for (id, sql_template, expected) in cases {
        let cfg = json!({ "connection_url": url, "sql_template": sql_template });
        assert_v1_rejected(&broker, id, cfg, expected).await;
    }
    broker.finish().await;
}

/// Case 4: bounds open server connections under concurrent load.
///
/// Covers `pool_size`.
#[tokio::test]
#[ignore = "needs a real server (see POSTGRES_* env)"]
async fn postgres_pool_size_through_broker() {
    let env = PgEnv::load();
    let table = env.table("pool");
    let url = env.url(&env.user, &env.password);
    let client = connect_pg(&env).await;
    create_table(&client, &table).await;

    let broker = TestBroker::start("").await;
    assert_v1_rejected(
        &broker,
        "ce2-pg-pool-zero",
        pg_config(&url, &table, json!({"pool_size": 0})),
        "postgres pool_size must be >= 1",
    )
    .await;

    broker
        .create_connector(
            "ce2-pg-pool",
            "postgres",
            pg_config(
                &url,
                &table,
                json!({"pool_size": POOL_SIZE, "batch_size": 5, "batch_timeout_ms": 60_000}),
            ),
        )
        .await;
    let rule = broker
        .create_forward_rule("ce2-pg-pool-rule", "ce2/postgres/pool", "ce2-pg-pool")
        .await;

    let ids: Vec<String> = (0..POOL_ROWS)
        .map(|seq| format!("ce2-pg-pool-pub-{seq}"))
        .collect();
    let payloads: Vec<Vec<u8>> = (0..POOL_ROWS)
        .map(|seq| format!(r#"{{"seq":{seq}}}"#).into_bytes())
        .collect();
    futures::future::join_all(
        ids.iter()
            .zip(payloads.iter())
            .map(|(id, payload)| broker.publish(id, "ce2/postgres/pool", payload, 0)),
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
        max_conns <= (POOL_SIZE as i64) + ONE_ROW,
        "open server connections stayed at {max_conns}, max is {}",
        POOL_SIZE + 1
    );

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 5: flushes a batch when `batch_size` is reached.
///
/// Covers `batch_size`.
#[tokio::test]
#[ignore = "needs a real server (see POSTGRES_* env)"]
async fn postgres_batch_size_through_broker() {
    let env = PgEnv::load();
    let table = env.table("batch");
    let url = env.url(&env.user, &env.password);
    let client = connect_pg(&env).await;
    create_table(&client, &table).await;

    let broker = TestBroker::start("").await;
    assert_v1_rejected(
        &broker,
        "ce2-pg-batch-zero",
        pg_config(&url, &table, json!({"batch_size": 0})),
        "postgres batch_size must be >= 1",
    )
    .await;

    broker
        .create_connector(
            "ce2-pg-batch",
            "postgres",
            pg_config(
                &url,
                &table,
                json!({"batch_size": BATCH_ROWS, "batch_timeout_ms": 60_000}),
            ),
        )
        .await;
    broker
        .create_forward_rule("ce2-pg-batch-rule", "ce2/postgres/batch", "ce2-pg-batch")
        .await;

    let mut publisher = broker.connect("ce2-pg-batch-pub").await;
    for seq in 0..(BATCH_ROWS - 1) {
        publisher
            .publish(
                "ce2/postgres/batch",
                format!(r#"{{"seq":{seq}}}"#).as_bytes(),
                0,
            )
            .await;
    }
    drop(publisher);

    tokio::time::sleep(QUIET_WAIT).await;
    assert_eq!(
        count_rows(&client, &table).await,
        0,
        "nine rows stay buffered below batch_size"
    );

    broker
        .publish(
            "ce2-pg-batch-pub-last",
            "ce2/postgres/batch",
            br#"{"seq":9}"#,
            0,
        )
        .await;
    wait_rows(&client, &table, BATCH_ROWS as i64, BATCH_WAIT).await;

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 6: flushes a partial batch after `batch_timeout_ms`.
///
/// Covers `batch_timeout_ms`.
#[tokio::test]
#[ignore = "needs a real server (see POSTGRES_* env)"]
async fn postgres_batch_timeout_through_broker() {
    let env = PgEnv::load();
    let table = env.table("timeout");
    let url = env.url(&env.user, &env.password);
    let client = connect_pg(&env).await;
    create_table(&client, &table).await;

    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-pg-timeout",
            "postgres",
            pg_config(
                &url,
                &table,
                json!({"batch_size": 100, "batch_timeout_ms": TIMEOUT_MS}),
            ),
        )
        .await;
    broker
        .create_forward_rule(
            "ce2-pg-timeout-rule",
            "ce2/postgres/timeout",
            "ce2-pg-timeout",
        )
        .await;

    broker
        .publish(
            "ce2-pg-timeout-pub",
            "ce2/postgres/timeout",
            br#"{"seq":1}"#,
            0,
        )
        .await;
    wait_rows(&client, &table, ONE_ROW, BATCH_WAIT).await;

    drop_table(&client, &table).await;
    broker.finish().await;
}

/// Case 7: accepts `sslmode=require` in `connection_url` via HTTP API.
///
/// Covers `tls` (known limit: server has no TLS configured).
#[tokio::test]
#[ignore = "needs no server; the TLS API check runs in qualification"]
async fn postgres_tls_through_api() {
    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-pg-tls",
            "postgres",
            json!({
                "connection_url": "postgresql://qual:qualpass1@127.0.0.1:5432/qual?sslmode=require",
                "sql_template": "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)",
            }),
        )
        .await;

    let listed = broker.list_connectors().await;
    assert!(
        listed
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["id"] == "ce2-pg-tls")),
        "connector with sslmode=require is stored"
    );
    broker.finish().await;
}

/// Case 8: rejects duplicate connector creation via `/api/v5/connectors`.
///
/// Needs no server.
#[tokio::test]
#[ignore = "needs no server; the v5 duplicate path runs in qualification"]
async fn postgres_duplicate_through_broker() {
    let broker = TestBroker::start("").await;
    let body = json!({
        "name": "ce2-postgres-dup",
        "type": "postgres",
        "server": "127.0.0.1:5432",
        "database": "qual",
        "username": "qual",
        "password": "qualpass1",
    });
    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v5/connectors", body.clone())
        .await;
    assert_eq!(status, 201, "first create succeeds: {answer}");

    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v5/connectors", body)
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
#[ignore = "needs a real server (see POSTGRES_* env)"]
async fn postgres_unmatched_topic_through_broker() {
    let env = PgEnv::load();
    let table = env.table("nomatch");
    let url = env.url(&env.user, &env.password);
    let client = connect_pg(&env).await;
    create_table(&client, &table).await;

    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-pg-nomatch",
            "postgres",
            pg_config(&url, &table, json!({})),
        )
        .await;
    broker
        .create_forward_rule("ce2-pg-nomatch-rule", "ce2/postgres/rule", "ce2-pg-nomatch")
        .await;

    broker
        .publish(
            "ce2-pg-nomatch-pub",
            "ce2/postgres/other",
            br#"{"seq":1}"#,
            0,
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

/// Case 10: persists `/api/v5` connector, action, and rule across an orderly restart.
#[tokio::test]
#[ignore = "needs a real server (see POSTGRES_* env)"]
async fn postgres_persist_across_restart_through_broker() {
    let env = PgEnv::load();
    let table = env.table("restart");
    let client = connect_pg(&env).await;
    create_table(&client, &table).await;
    let sql = format!("INSERT INTO {table} (topic, qos, payload) VALUES ($1, $2, $3)");

    let mut broker = TestBroker::start("").await;
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/connectors",
            json!({
                "name": "ce2-postgres-restart",
                "type": "postgres",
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
            "/api/v5/actions",
            json!({
                "name": "ce2-postgres-restart-act",
                "type": "postgres",
                "connector": "ce2-postgres-restart",
                "parameters": {"sql": sql},
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 action creates: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/rules",
            json!({
                "id": "ce2-postgres-restart-rule",
                "name": "ce2-postgres-restart-rule",
                "sql": "SELECT * FROM \"ce2/postgres/restart\"",
                "actions": ["ce2-postgres-restart-act"],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule creates: {body}");

    broker
        .publish(
            "ce2-pg-restart-pub1",
            "ce2/postgres/restart",
            br#"{"seq":11}"#,
            0,
        )
        .await;
    wait_rows(&client, &table, ONE_ROW, ROW_WAIT).await;

    broker.stop_and_restart_orderly().await;

    broker
        .publish(
            "ce2-pg-restart-pub2",
            "ce2/postgres/restart",
            br#"{"seq":12}"#,
            0,
        )
        .await;
    wait_rows(&client, &table, 2, ROW_WAIT).await;

    drop_table(&client, &table).await;
    broker.finish().await;
}
