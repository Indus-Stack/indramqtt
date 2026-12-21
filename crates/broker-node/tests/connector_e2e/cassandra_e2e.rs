//! End-to-end tests for the Cassandra connector.
//!
//! Each test boots one real broker.
//! It creates the connector and rule.
//! It publishes on a real socket.
//! It reads each row back from the server.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use super::e2e_support::{TestBroker, QUAL_FAULT_FILE};

/// Bound for one server round trip.
/// Reason: 60 s covers a slow Cassandra write or metadata refresh.
/// Source: pipeline timeout budget.
const ROW_WAIT: Duration = Duration::from_secs(60);
/// Bound for batch and linger flushes.
/// Reason: 10 s satisfies the spec flush window.
/// Source: CE2-01 batch and linger proof methods.
const BATCH_WAIT: Duration = Duration::from_secs(10);
/// Quiet bound before asserting zero rows.
/// Reason: 5 s lets any unexpected write arrive.
/// Source: CE2-01 size, byte, linger, and no-match proof methods.
const QUIET_WAIT: Duration = Duration::from_secs(5);
/// Pause between server polls.
/// Reason: 200 ms polls fast without load.
/// Source: loopback delivery is instant.
const POLL_WAIT: Duration = Duration::from_millis(200);
/// TTL used by the expiry test.
/// Reason: 8 s survives the first read and expires before 15 s.
/// Source: CE2-01 case 4.
const TTL_SECS: u32 = 8;
/// Wait after TTL write before asserting expiry.
/// Reason: 15 s exceeds the 8 s TTL plus clock skew.
/// Source: CE2-01 case 4.
const TTL_EXPIRE_WAIT: Duration = Duration::from_secs(15);
/// Maximum wait for the qualification runner to clear the fault file.
/// Reason: 180 s covers a full Cassandra container restart.
/// Source: CE2-01 outage proof method.
const OUTAGE_WAIT: Duration = Duration::from_secs(180);
/// Interval between outage publishes.
/// Reason: 500 ms paces numbered messages across the restart window.
/// Source: CE2-01 outage proof method.
const OUTAGE_PUBLISH_INTERVAL: Duration = Duration::from_millis(500);
/// Bound for buffered outage rows to drain after recovery.
/// Reason: 120 s covers retries draining up to 360 messages.
/// Source: CE2-01 case 8.
const POST_OUTAGE_WAIT: Duration = Duration::from_secs(120);

type RowTuple = (String, String, i64, String);

struct CassandraEnv {
    contact_points: Vec<String>,
    keyspace: String,
    table_base: String,
    user: String,
    password: String,
}

impl CassandraEnv {
    /// Reads required server settings from the environment.
    /// Reason: a missing variable must fail, never skip.
    /// Source: CE2-01 qualification rule.
    fn load() -> Self {
        let raw_points = qual_env("CASSANDRA_CONTACT_POINTS");
        let contact_points: Vec<String> = raw_points
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        assert!(
            !contact_points.is_empty(),
            "CASSANDRA_CONTACT_POINTS must list at least one endpoint"
        );
        Self {
            contact_points,
            keyspace: check_ident("keyspace", &qual_env("CASSANDRA_KEYSPACE")),
            table_base: check_ident("table", &qual_env("CASSANDRA_TABLE")),
            user: qual_env("CASSANDRA_USER"),
            password: qual_env("CASSANDRA_PASSWORD"),
        }
    }

    fn table(&self, case: &str) -> String {
        let name = format!("{}_{case}", self.table_base);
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

/// Checks that a CQL identifier holds only ASCII letters, digits, or `_`.
fn check_ident(name: &str, value: &str) -> String {
    assert!(
        !value.is_empty()
            && value
                .bytes()
                .all(|b| b == b'_' || b.is_ascii_alphanumeric()),
        "{name} must stay a plain CQL identifier"
    );
    value.to_string()
}

/// Connects one observer session to Cassandra.
async fn connect_scylla(env: &CassandraEnv) -> scylla::client::session::Session {
    scylla::client::session_builder::SessionBuilder::new()
        .known_nodes(&env.contact_points)
        .user(&env.user, &env.password)
        .build()
        .await
        .expect("observer connects to cassandra")
}

/// Drops one test table if it exists.
async fn drop_table(session: &scylla::client::session::Session, keyspace: &str, table: &str) {
    session
        .query_unpaged(format!("DROP TABLE IF EXISTS {keyspace}.{table}"), &[])
        .await
        .expect("drop table succeeds");
}

/// Creates one test table with the required four columns and primary key.
async fn create_table(session: &scylla::client::session::Session, keyspace: &str, table: &str) {
    drop_table(session, keyspace, table).await;
    session
        .query_unpaged(
            format!(
                "CREATE TABLE {keyspace}.{table} \
                 (device_id text, bucket_hour text, event_time bigint, payload text, \
                 PRIMARY KEY ((device_id, bucket_hour), event_time))"
            ),
            &[],
        )
        .await
        .expect("create table succeeds");
}

/// Reads all rows from one test table.
async fn fetch_rows(
    session: &scylla::client::session::Session,
    keyspace: &str,
    table: &str,
) -> Vec<RowTuple> {
    let result = session
        .query_unpaged(
            format!("SELECT device_id, bucket_hour, event_time, payload FROM {keyspace}.{table}"),
            &[],
        )
        .await
        .expect("select rows succeeds");
    let rows_result = result.into_rows_result().expect("select returns rows");
    rows_result
        .rows::<RowTuple>()
        .expect("row iterator")
        .map(|row| row.expect("decode row"))
        .collect()
}

/// Waits until one table satisfies `pred`.
async fn wait_rows<F>(
    session: &scylla::client::session::Session,
    keyspace: &str,
    table: &str,
    timeout: Duration,
    pred: F,
) -> Vec<RowTuple>
where
    F: Fn(&[RowTuple]) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let rows = fetch_rows(session, keyspace, table).await;
        if pred(&rows) {
            return rows;
        }
        assert!(
            Instant::now() < deadline,
            "table {keyspace}.{table} holds {} rows, predicate not met within {timeout:?}",
            rows.len()
        );
        tokio::time::sleep(POLL_WAIT).await;
    }
}

/// Builds the standard CQL insert statement for one table.
fn insert_cql(table: &str, with_ttl: bool) -> String {
    if with_ttl {
        format!(
            "INSERT INTO {table} (device_id, bucket_hour, event_time, payload) \
             VALUES (?, ?, ?, ?) USING TTL ?"
        )
    } else {
        format!(
            "INSERT INTO {table} (device_id, bucket_hour, event_time, payload) \
             VALUES (?, ?, ?, ?)"
        )
    }
}

/// Builds the base connector config for one table.
fn base_config(env: &CassandraEnv, table: &str, with_ttl: bool) -> Value {
    json!({
        "contact_points": env.contact_points,
        "keyspace": env.keyspace,
        "table_template": table,
        "partition_key_template": "${client_id}",
        "cql_statement_template": insert_cql(table, with_ttl),
        "batch_size": 1,
    })
}

/// Drops test tables and stops the broker in order.
async fn finish_test(
    mut broker: TestBroker,
    session: &scylla::client::session::Session,
    keyspace: &str,
    tables: &[&str],
) {
    for table in tables {
        drop_table(session, keyspace, table).await;
    }
    broker.stop_orderly().await;
}

/// Case 1: delivers through a rule, fails on a missing keyspace, and rejects unknown template vars.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_end_to_end_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("e2e");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let cfg = base_config(&env, &table, false);
    broker
        .create_connector("ce2-cass-e2e", "cassandra", cfg.clone())
        .await;
    broker
        .create_forward_rule("ce2-cass-e2e-rule", "ce2/cassandra/e2e", "ce2-cass-e2e")
        .await;

    let payload_a = json!({"device_id": "dev-a", "v": 1}).to_string();
    let mut mqtt = broker.connect("ce2-cass-e2e-pub").await;
    mqtt.publish("ce2/cassandra/e2e", payload_a.as_bytes(), 1)
        .await;

    let rows = wait_rows(&session, &env.keyspace, &table, ROW_WAIT, |r| !r.is_empty()).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "dev-a");
    assert_eq!(rows[0].3, payload_a);

    let mut bad_ks_cfg = cfg.clone();
    bad_ks_cfg["keyspace"] = json!("nonexistent_qual_ks");
    broker
        .create_connector("ce2-cass-bad-ks", "cassandra", bad_ks_cfg)
        .await;
    let bad_rule = broker
        .create_forward_rule(
            "ce2-cass-bad-ks-rule",
            "ce2/cassandra/bad_ks",
            "ce2-cass-bad-ks",
        )
        .await;

    let payload_b = json!({"device_id": "dev-b", "v": 2}).to_string();
    mqtt.publish("ce2/cassandra/bad_ks", payload_b.as_bytes(), 1)
        .await;
    mqtt.disconnect().await;

    let (_, _, failed) = broker
        .wait_for_action_failures(&bad_rule, 1, ROW_WAIT)
        .await;
    assert!(
        failed >= 1,
        "expected at least 1 action failure, got {failed}"
    );
    let after_bad = fetch_rows(&session, &env.keyspace, &table).await;
    assert_eq!(after_bad.len(), 1, "bad keyspace must not add rows");

    let mut bad_table_tpl = cfg.clone();
    bad_table_tpl["table_template"] = json!("${nope}");
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-cass-bad-tbl", "kind": "cassandra", "config": bad_table_tpl}),
        )
        .await;
    assert_eq!(status, 400, "unknown table_template var: {body}");
    assert!(
        body.to_string().contains("unknown template variable"),
        "expected unknown template variable error, got {body}"
    );

    let mut bad_pk_tpl = cfg;
    bad_pk_tpl["partition_key_template"] = json!("${nope}");
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-cass-bad-pk", "kind": "cassandra", "config": bad_pk_tpl}),
        )
        .await;
    assert_eq!(status, 400, "unknown partition_key_template var: {body}");
    assert!(
        body.to_string().contains("unknown template variable"),
        "expected unknown template variable error, got {body}"
    );

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}

/// Case 2: writes with One, Quorum, LocalQuorum, and All consistency levels.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_consistency_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("cons");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let levels = ["one", "quorum", "localquorum", "all"];
    let mut mqtt = broker.connect("ce2-cass-cons-pub").await;

    for level in levels {
        let mut cfg = base_config(&env, &table, false);
        cfg["consistency"] = json!(level);
        let cid = format!("ce2-cass-cons-{level}");
        let rid = format!("ce2-cass-cons-rule-{level}");
        let topic = format!("ce2/cassandra/cons/{level}");
        broker.create_connector(&cid, "cassandra", cfg).await;
        broker.create_forward_rule(&rid, &topic, &cid).await;

        let payload = json!({"device_id": format!("cons-{level}"), "level": level}).to_string();
        mqtt.publish(&topic, payload.as_bytes(), 1).await;
    }
    mqtt.disconnect().await;

    let rows = wait_rows(&session, &env.keyspace, &table, ROW_WAIT, |r| r.len() >= 4).await;
    assert_eq!(rows.len(), 4);
    let actual: BTreeSet<String> = rows.into_iter().map(|r| r.0).collect();
    let expected: BTreeSet<String> = levels.iter().map(|l| format!("cons-{l}")).collect();
    assert_eq!(actual, expected);

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}

/// Case 3: writes with None and Password auth and rejects empty password username.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_auth_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("auth");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let cfg_none = base_config(&env, &table, false);
    broker
        .create_connector("ce2-cass-auth-none", "cassandra", cfg_none.clone())
        .await;
    broker
        .create_forward_rule(
            "ce2-cass-auth-none-rule",
            "ce2/cassandra/auth/none",
            "ce2-cass-auth-none",
        )
        .await;

    let mut cfg_pass = cfg_none.clone();
    cfg_pass["auth"] = json!({
        "type": "password",
        "username": env.user,
        "password": env.password,
    });
    broker
        .create_connector("ce2-cass-auth-pass", "cassandra", cfg_pass)
        .await;
    broker
        .create_forward_rule(
            "ce2-cass-auth-pass-rule",
            "ce2/cassandra/auth/pass",
            "ce2-cass-auth-pass",
        )
        .await;

    let mut mqtt = broker.connect("ce2-cass-auth-pub").await;
    mqtt.publish(
        "ce2/cassandra/auth/none",
        json!({"device_id": "auth-none"}).to_string().as_bytes(),
        1,
    )
    .await;
    mqtt.publish(
        "ce2/cassandra/auth/pass",
        json!({"device_id": "auth-pass"}).to_string().as_bytes(),
        1,
    )
    .await;
    mqtt.disconnect().await;

    let rows = wait_rows(&session, &env.keyspace, &table, ROW_WAIT, |r| r.len() >= 2).await;
    assert_eq!(rows.len(), 2);
    let actual: BTreeSet<String> = rows.into_iter().map(|r| r.0).collect();
    let expected: BTreeSet<String> = ["auth-none", "auth-pass"]
        .into_iter()
        .map(str::to_string)
        .collect();
    assert_eq!(actual, expected);

    let mut bad_auth = cfg_none;
    bad_auth["auth"] = json!({
        "type": "password",
        "username": "",
        "password": "secret",
    });
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-cass-bad-auth", "kind": "cassandra", "config": bad_auth}),
        )
        .await;
    assert_eq!(status, 400, "empty username must fail: {body}");
    assert!(
        body.to_string()
            .contains("cassandra username must not be empty"),
        "expected empty username error, got {body}"
    );

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}

/// Case 4: expires rows after `ttl_secs` and rejects missing 5th `?` marker.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_ttl_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("ttl");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, &table, true);
    cfg["ttl_secs"] = json!(TTL_SECS);
    broker
        .create_connector("ce2-cass-ttl", "cassandra", cfg)
        .await;
    broker
        .create_forward_rule("ce2-cass-ttl-rule", "ce2/cassandra/ttl", "ce2-cass-ttl")
        .await;

    let mut mqtt = broker.connect("ce2-cass-ttl-pub").await;
    mqtt.publish(
        "ce2/cassandra/ttl",
        json!({"device_id": "ttl-dev", "v": 1})
            .to_string()
            .as_bytes(),
        1,
    )
    .await;
    mqtt.disconnect().await;

    let rows = wait_rows(&session, &env.keyspace, &table, ROW_WAIT, |r| !r.is_empty()).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "ttl-dev");

    tokio::time::sleep(TTL_EXPIRE_WAIT).await;
    let after_ttl = fetch_rows(&session, &env.keyspace, &table).await;
    assert_eq!(after_ttl.len(), 0, "row must expire after ttl_secs");

    let mut bad_ttl_cfg = base_config(&env, &table, false);
    bad_ttl_cfg["ttl_secs"] = json!(TTL_SECS);
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": "ce2-cass-bad-ttl", "kind": "cassandra", "config": bad_ttl_cfg}),
        )
        .await;
    assert_eq!(status, 400, "missing TTL marker must fail: {body}");
    assert!(
        body.to_string()
            .contains("cassandra ttl_secs needs a 5th ? marker (USING TTL ?)"),
        "expected missing 5th marker error, got {body}"
    );

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}

/// Case 5: buffers below `batch_size` and flushes when the 10th row arrives.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_batch_size_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("batch_size");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, &table, false);
    cfg["batch_size"] = json!(10);
    cfg["linger_ms"] = json!(600_000);
    broker
        .create_connector("ce2-cass-bsize", "cassandra", cfg)
        .await;
    broker
        .create_forward_rule(
            "ce2-cass-bsize-rule",
            "ce2/cassandra/bsize",
            "ce2-cass-bsize",
        )
        .await;

    let mut mqtt = broker.connect("ce2-cass-bsize-pub").await;
    for i in 0..9 {
        let payload = json!({"device_id": format!("batch-{i}"), "i": i}).to_string();
        mqtt.publish("ce2/cassandra/bsize", payload.as_bytes(), 1)
            .await;
    }

    tokio::time::sleep(QUIET_WAIT).await;
    let before = fetch_rows(&session, &env.keyspace, &table).await;
    assert_eq!(before.len(), 0, "9 rows must stay buffered");

    let payload_last = json!({"device_id": "batch-9", "i": 9}).to_string();
    mqtt.publish("ce2/cassandra/bsize", payload_last.as_bytes(), 1)
        .await;
    mqtt.disconnect().await;

    let rows = wait_rows(&session, &env.keyspace, &table, BATCH_WAIT, |r| {
        r.len() >= 10
    })
    .await;
    assert_eq!(rows.len(), 10);

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}

/// Case 6: buffers below `batch_bytes` and flushes when the 3rd row crosses 3000 bytes.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_batch_bytes_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("batch_bytes");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, &table, false);
    cfg["batch_size"] = json!(1000);
    cfg["linger_ms"] = json!(600_000);
    cfg["batch_bytes"] = json!(3000);
    broker
        .create_connector("ce2-cass-bbytes", "cassandra", cfg)
        .await;
    broker
        .create_forward_rule(
            "ce2-cass-bbytes-rule",
            "ce2/cassandra/bbytes",
            "ce2-cass-bbytes",
        )
        .await;

    let pad = "x".repeat(1000);
    let mut mqtt = broker.connect("ce2-cass-bbytes-pub").await;
    for i in 0..2 {
        let payload = json!({"device_id": format!("bytes-{i}"), "pad": pad}).to_string();
        mqtt.publish("ce2/cassandra/bbytes", payload.as_bytes(), 1)
            .await;
    }

    tokio::time::sleep(QUIET_WAIT).await;
    let before = fetch_rows(&session, &env.keyspace, &table).await;
    assert_eq!(before.len(), 0, "2 rows must stay below batch_bytes");

    let payload_3 = json!({"device_id": "bytes-2", "pad": pad}).to_string();
    mqtt.publish("ce2/cassandra/bbytes", payload_3.as_bytes(), 1)
        .await;
    mqtt.disconnect().await;

    let rows = wait_rows(&session, &env.keyspace, &table, BATCH_WAIT, |r| {
        r.len() >= 3
    })
    .await;
    assert_eq!(rows.len(), 3);

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}

/// Case 7: holds A and B while younger than `linger_ms` and flushes all 3 when C arrives.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_linger_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("linger");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, &table, false);
    cfg["batch_size"] = json!(100);
    cfg["linger_ms"] = json!(1000);
    broker
        .create_connector("ce2-cass-linger", "cassandra", cfg)
        .await;
    broker
        .create_forward_rule(
            "ce2-cass-linger-rule",
            "ce2/cassandra/linger",
            "ce2-cass-linger",
        )
        .await;

    let mut mqtt = broker.connect("ce2-cass-linger-pub").await;
    mqtt.publish(
        "ce2/cassandra/linger",
        json!({"device_id": "linger-a"}).to_string().as_bytes(),
        1,
    )
    .await;
    mqtt.publish(
        "ce2/cassandra/linger",
        json!({"device_id": "linger-b"}).to_string().as_bytes(),
        1,
    )
    .await;

    tokio::time::sleep(QUIET_WAIT).await;
    let before = fetch_rows(&session, &env.keyspace, &table).await;
    assert_eq!(before.len(), 0, "no timer flush before next publish");

    mqtt.publish(
        "ce2/cassandra/linger",
        json!({"device_id": "linger-c"}).to_string().as_bytes(),
        1,
    )
    .await;
    mqtt.disconnect().await;

    let rows = wait_rows(&session, &env.keyspace, &table, BATCH_WAIT, |r| {
        r.len() >= 3
    })
    .await;
    assert_eq!(rows.len(), 3);

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}

/// Case 8: retries through a server outage when `max_retries` is 600 and fails when it is 0.
#[tokio::test]
#[ignore = "needs a real server and QUAL_FAULT_FILE outage"]
async fn cassandra_retry_through_outage() {
    let env = CassandraEnv::load();
    let fault_var = std::env::var(QUAL_FAULT_FILE)
        .unwrap_or_else(|_| panic!("{QUAL_FAULT_FILE} must be set for outage test"));
    let fault_path = PathBuf::from(fault_var);

    let session = connect_scylla(&env).await;
    let table_r0 = env.table("retry_r0");
    let table_r600 = env.table("retry_r600");
    create_table(&session, &env.keyspace, &table_r0).await;
    create_table(&session, &env.keyspace, &table_r600).await;

    let broker = TestBroker::start("").await;
    let outage_cfg = |table: &str, max_retries: usize| {
        let mut cfg = base_config(&env, table, false);
        cfg["timeout_ms"] = json!(500);
        cfg["initial_backoff_ms"] = json!(50);
        cfg["max_backoff_ms"] = json!(200);
        cfg["max_retries"] = json!(max_retries);
        cfg
    };

    broker
        .create_connector("ce2-cass-r0", "cassandra", outage_cfg(&table_r0, 0))
        .await;
    let rule_r0 = broker
        .create_forward_rule("ce2-cass-r0-rule", "ce2/cassandra/r0", "ce2-cass-r0")
        .await;

    broker
        .create_connector("ce2-cass-r600", "cassandra", outage_cfg(&table_r600, 600))
        .await;
    broker
        .create_forward_rule("ce2-cass-r600-rule", "ce2/cassandra/r600", "ce2-cass-r600")
        .await;

    let mut mqtt = broker.connect("ce2-cass-outage-pub").await;
    std::fs::write(&fault_path, b"restart").expect("write QUAL_FAULT_FILE");

    let mut seq = 0usize;
    let deadline = Instant::now() + OUTAGE_WAIT;
    while fault_path.exists() {
        assert!(
            Instant::now() < deadline,
            "fault file not cleared within {OUTAGE_WAIT:?}"
        );
        let p0 = json!({"device_id": format!("r0-{seq}"), "seq": seq}).to_string();
        let p600 = json!({"device_id": format!("r600-{seq}"), "seq": seq}).to_string();
        mqtt.publish("ce2/cassandra/r0", p0.as_bytes(), 1).await;
        mqtt.publish("ce2/cassandra/r600", p600.as_bytes(), 1).await;
        seq += 1;
        tokio::time::sleep(OUTAGE_PUBLISH_INTERVAL).await;
    }
    mqtt.disconnect().await;

    let n = seq;
    let r600_rows = wait_rows(
        &session,
        &env.keyspace,
        &table_r600,
        POST_OUTAGE_WAIT,
        |r| r.len() >= n,
    )
    .await;
    assert_eq!(r600_rows.len(), n);
    let expected: BTreeSet<usize> = (0..n).collect();
    let actual: BTreeSet<usize> = r600_rows
        .iter()
        .filter_map(|row| {
            serde_json::from_str::<Value>(&row.3)
                .ok()
                .and_then(|v| v.get("seq").and_then(Value::as_u64))
                .map(|s| s as usize)
        })
        .collect();
    assert_eq!(actual, expected, "R600 must hold every numbered message");

    let (_, _, r0_failed) = broker.wait_for_action_failures(&rule_r0, 1, ROW_WAIT).await;
    assert!(r0_failed >= 1, "expected R0 failure, got {r0_failed}");
    let r0_rows = fetch_rows(&session, &env.keyspace, &table_r0).await;
    assert!(
        r0_rows.len() < n,
        "R0 holds {} rows, expected fewer than {n}",
        r0_rows.len()
    );

    finish_test(broker, &session, &env.keyspace, &[&table_r0, &table_r600]).await;
}

/// Case 9: ignores publishes on topics that no rule matches.
#[tokio::test]
#[ignore = "needs a real server (see CASSANDRA_* env)"]
async fn cassandra_unmatched_topic_through_broker() {
    let env = CassandraEnv::load();
    let session = connect_scylla(&env).await;
    let table = env.table("unmatched");
    create_table(&session, &env.keyspace, &table).await;

    let broker = TestBroker::start("").await;
    let cfg = base_config(&env, &table, false);
    broker
        .create_connector("ce2-cass-unmatched", "cassandra", cfg)
        .await;
    broker
        .create_forward_rule(
            "ce2-cass-unmatched-rule",
            "ce2/cassandra/rule",
            "ce2-cass-unmatched",
        )
        .await;

    let mut mqtt = broker.connect("ce2-cass-unmatched-pub").await;
    mqtt.publish(
        "ce2/cassandra/other",
        json!({"device_id": "unmatched-dev", "v": 1})
            .to_string()
            .as_bytes(),
        1,
    )
    .await;
    mqtt.disconnect().await;

    tokio::time::sleep(QUIET_WAIT).await;
    let rows = fetch_rows(&session, &env.keyspace, &table).await;
    assert_eq!(rows.len(), 0, "unmatched topic must write 0 rows");

    finish_test(broker, &session, &env.keyspace, &[&table]).await;
}
