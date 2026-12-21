//! End-to-end tests for the MongoDB connector.
//!
//! Each test boots one real broker, creates the connector and rule,
//! publishes on a real socket, and reads documents back with the driver.

use std::collections::BTreeSet;
use std::future::IntoFuture;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use futures::TryStreamExt as _;
use mongodb::bson::{doc, Bson, Document};
use serde_json::{json, Value};
use tokio::net::TcpListener;

use super::e2e_support::{TestBroker, QUAL_FAULT_FILE};

/// Bound for one MongoDB read or drop call (30 s covers slow startup or reconnect).
const MONGO_OP_TIMEOUT: Duration = Duration::from_secs(30);
/// Quiet bound after an unmatched or buffered publish (5 s lets unexpected writes land).
const QUIET: Duration = Duration::from_secs(5);
/// Poll bound for a batched or normal write (10 s covers flush and driver round-trip).
const POLL: Duration = Duration::from_secs(10);
/// Poll bound after a broker restart (30 s covers cold reconnect and write).
const RESTART_POLL: Duration = Duration::from_secs(30);
/// Poll interval between MongoDB read-back checks (100 ms avoids busy loops).
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Bound for the timeout test failure counter (3 s is below the 5000 ms default).
const TIMEOUT_CHECK: Duration = Duration::from_secs(3);
/// Timeout setting for timeout and outage tests (500 ms fails fast).
const TIMEOUT_MS: u64 = 500;
/// Records that fill a size batch (10 proves a batch, not one send).
const BATCH_RECORDS: usize = 10;
/// Byte bound of the byte-triggered batch (3000 bytes sits between two and three rows).
const BATCH_BYTES: usize = 3000;
/// Padding length for byte-batch payloads (1000 bytes keeps two rows under 3000 bytes).
const PAD_LEN: usize = 1000;
/// Large linger window for size and byte batching tests (600000 ms prevents timer flushes).
const LONG_LINGER_MS: u64 = 600_000;
/// Linger window for the linger test (1000 ms separates buffer from trigger publish).
const LINGER_MS: u64 = 1000;
/// Initial retry backoff for the outage test (50 ms retries quickly).
const OUTAGE_INITIAL_BACKOFF_MS: u64 = 50;
/// Maximum retry backoff for the outage test (200 ms caps backoff).
const OUTAGE_MAX_BACKOFF_MS: u64 = 200;
/// Retry count for the retrying outage connector (30 retries outlast a restart).
const OUTAGE_MAX_RETRIES: usize = 30;
/// Maximum wait for the runner to clear the fault file (120 s bounds restart).
const OUTAGE_WAIT: Duration = Duration::from_secs(120);
/// Maximum wait for R30 documents after recovery (90 s covers retry drain).
const POST_OUTAGE_WAIT: Duration = Duration::from_secs(90);
/// Publish interval during the outage loop (500 ms spaces numbered messages).
const OUTAGE_PUBLISH_INTERVAL: Duration = Duration::from_millis(500);

fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must be set for MongoDB qualification"))
}

struct MongoEnv {
    url: String,
    database: String,
    collection: String,
}

impl MongoEnv {
    fn from_env() -> Self {
        Self {
            url: qual_env("MONGODB_URL"),
            database: qual_env("MONGODB_DATABASE"),
            collection: qual_env("MONGODB_COLLECTION"),
        }
    }

    fn coll(&self, suffix: &str) -> String {
        format!("{}_{suffix}", self.collection)
    }
}

fn base_config(env: &MongoEnv, coll: &str, batch_size: usize) -> Value {
    json!({
        "connection_string": env.url, "database": env.database,
        "collection_template": coll, "batch_size": batch_size,
    })
}

fn op_config(env: &MongoEnv, coll: &str, op_type: &str, upsert: bool) -> Value {
    let mut cfg = base_config(env, coll, 1);
    cfg["operation"] = json!({
        "type": op_type, "filter_template": r#"{"client_id":"${client_id}"}"#, "upsert": upsert,
    });
    cfg
}

async fn mongo_ok<T, E: std::fmt::Debug>(
    fut: impl IntoFuture<Output = Result<T, E>>,
    label: &str,
) -> T {
    tokio::time::timeout(MONGO_OP_TIMEOUT, fut)
        .await
        .unwrap_or_else(|_| panic!("{label} timed out"))
        .unwrap_or_else(|e| panic!("{label} failed: {e:?}"))
}

async fn mongo_client(url: &str) -> mongodb::Client {
    mongo_ok(mongodb::Client::with_uri_str(url), "mongo connect").await
}

async fn drop_collection(client: &mongodb::Client, database: &str, collection: &str) {
    let coll = client.database(database).collection::<Document>(collection);
    mongo_ok(coll.drop(), "mongo drop collection").await;
}

async fn start_with_coll(env: &MongoEnv, suffix: &str) -> (mongodb::Client, String, TestBroker) {
    let client = mongo_client(&env.url).await;
    let coll = env.coll(suffix);
    drop_collection(&client, &env.database, &coll).await;
    let broker = TestBroker::start("").await;
    (client, coll, broker)
}

async fn finish_test(broker: TestBroker, client: &mongodb::Client, db: &str, colls: &[&str]) {
    for coll in colls {
        drop_collection(client, db, coll).await;
    }
    broker.finish().await;
}

async fn find_all(client: &mongodb::Client, db: &str, coll: &str) -> Result<Vec<Document>, String> {
    let handle = client.database(db).collection::<Document>(coll);
    let cursor = tokio::time::timeout(MONGO_OP_TIMEOUT, handle.find(doc! {}))
        .await
        .map_err(|_| "mongo find timed out".to_string())?
        .map_err(|e| format!("mongo find: {e}"))?;
    tokio::time::timeout(MONGO_OP_TIMEOUT, cursor.try_collect::<Vec<Document>>())
        .await
        .map_err(|_| "mongo cursor timed out".to_string())?
        .map_err(|e| format!("mongo cursor: {e}"))
}

async fn wait_docs<F>(
    client: &mongodb::Client,
    db: &str,
    coll: &str,
    timeout: Duration,
    pred: F,
) -> Vec<Document>
where
    F: Fn(&[Document]) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(docs) = find_all(client, db, coll).await {
            if pred(&docs) {
                return docs;
            }
        }
        assert!(
            Instant::now() < deadline,
            "{db}.{coll} did not match predicate within {timeout:?}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn count_docs(client: &mongodb::Client, db: &str, coll: &str) -> u64 {
    find_all(client, db, coll)
        .await
        .expect("read collection")
        .len() as u64
}

fn bson_i64(doc: &Document, key: &str) -> Option<i64> {
    match doc.get(key) {
        Some(Bson::Int32(v)) => Some(i64::from(*v)),
        Some(Bson::Int64(v)) => Some(*v),
        _ => None,
    }
}

async fn post_v5_201(broker: &TestBroker, path: &str, body: Value) {
    let (status, answer) = broker.api(reqwest::Method::POST, path, body).await;
    assert_eq!(status, 201, "POST {path} answers 201: {answer}");
}

async fn setup_rule(broker: &TestBroker, id: &str, topic: &str, config: Value) -> String {
    broker.create_connector(id, "mongodb", config).await;
    broker
        .create_forward_rule(&format!("{id}-rule"), topic, id)
        .await
}

/// Case 1: forwards QoS 1 messages into templated collections with default InsertOne.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_end_to_end_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll_alpha, broker) = start_with_coll(&env, "fwd_alpha").await;
    let coll_beta = env.coll("fwd_beta");
    drop_collection(&client, &env.database, &coll_beta).await;

    let tpl = format!("{}_fwd_${{client_id}}", env.collection);
    setup_rule(
        &broker,
        "ce2-mongo-fwd",
        "ce2/mongodb/fwd",
        base_config(&env, &tpl, 1),
    )
    .await;

    let mut mqtt = broker.connect("ce2-mongo-fwd-pub").await;
    mqtt.publish(
        "ce2/mongodb/fwd",
        br#"{"client_id":"alpha","seq":1,"note":"first"}"#,
        1,
    )
    .await;
    mqtt.publish("ce2/mongodb/fwd", br#"{"client_id":"beta","seq":2}"#, 1)
        .await;
    mqtt.disconnect().await;

    let alpha_docs = wait_docs(&client, &env.database, &coll_alpha, POLL, |d| !d.is_empty()).await;
    let beta_docs = wait_docs(&client, &env.database, &coll_beta, POLL, |d| !d.is_empty()).await;
    assert_eq!(alpha_docs.len(), 1);
    assert_eq!(beta_docs.len(), 1);

    let doc_a = &alpha_docs[0];
    assert!(
        matches!(doc_a.get("_id"), Some(Bson::ObjectId(_))),
        "_id is ObjectId"
    );
    assert_eq!(bson_i64(doc_a, "seq"), Some(1));
    assert_eq!(doc_a.get_str("note").ok(), Some("first"));
    let meta = doc_a.get_document("_mqtt").expect("_mqtt subdocument");
    assert_eq!(meta.get_str("topic").ok(), Some("ce2/mongodb/fwd"));
    assert_eq!(meta.get_str("client_id").ok(), Some("alpha"));
    assert_eq!(bson_i64(&beta_docs[0], "seq"), Some(2));

    finish_test(broker, &client, &env.database, &[&coll_alpha, &coll_beta]).await;
}

/// Case 2: writes to a second database without touching the primary database.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_database_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "db").await;
    let alt_db = format!("{}_alt", env.database);
    mongo_ok(client.database(&alt_db).drop(), "drop alt db").await;

    let cfg = json!({
        "connection_string": env.url, "database": alt_db,
        "collection_template": coll, "batch_size": 1,
    });
    setup_rule(&broker, "ce2-mongo-db", "ce2/mongodb/db", cfg).await;
    broker
        .publish(
            "ce2-mongo-db-pub",
            "ce2/mongodb/db",
            br#"{"client_id":"db1","seq":1}"#,
            1,
        )
        .await;

    let docs = wait_docs(&client, &alt_db, &coll, POLL, |d| !d.is_empty()).await;
    assert_eq!(docs.len(), 1);
    let primary_names = mongo_ok(
        client.database(&env.database).list_collection_names(),
        "list collections",
    )
    .await;
    assert!(!primary_names.iter().any(|name| name == &coll));

    let _ = client.database(&alt_db).drop().await;
    broker.finish().await;
}

/// Case 3: refuses an invalid connection string scheme and stores no connector.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_connection_string_refused_through_broker() {
    let env = MongoEnv::from_env();
    let broker = TestBroker::start("").await;
    let bad_id = "ce2-mongo-bad-uri";
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": bad_id, "kind": "mongodb",
                "config": {
                    "connection_string": "http://127.0.0.1:27017",
                    "database": env.database, "collection_template": env.coll("bad"),
                }
            }),
        )
        .await;
    assert_eq!(status, 400, "invalid scheme answers 400: {body}");
    assert!(body
        .to_string()
        .contains("mongodb connection string must start with mongodb:// or mongodb+srv://"));
    let list = broker.list_connectors().await;
    assert!(!list
        .as_array()
        .expect("connectors array")
        .iter()
        .any(|r| r["id"].as_str() == Some(bad_id)));
    broker.finish().await;
}

/// Case 4: applies payload_template and refuses a non-JSON payload_template.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_payload_template_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "tpl").await;
    let mut cfg = base_config(&env, &coll, 1);
    cfg["payload_template"] =
        json!(r#"{"device":"${client_id}","reading":${payload.value},"src":"${topic}"}"#);
    setup_rule(&broker, "ce2-mongo-tpl", "ce2/mongodb/tpl", cfg).await;
    broker
        .publish(
            "ce2-mongo-tpl-pub",
            "ce2/mongodb/tpl",
            br#"{"client_id":"d9","value":7}"#,
            1,
        )
        .await;

    let docs = wait_docs(&client, &env.database, &coll, POLL, |d| !d.is_empty()).await;
    assert_eq!(docs.len(), 1);
    let doc = &docs[0];
    assert_eq!(doc.len(), 4, "document must hold exact 4 fields: {doc:?}");
    assert!(doc.contains_key("_id") && !doc.contains_key("_mqtt"));
    assert_eq!(doc.get_str("device").ok(), Some("d9"));
    assert_eq!(bson_i64(doc, "reading"), Some(7));
    assert_eq!(doc.get_str("src").ok(), Some("ce2/mongodb/tpl"));

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "ce2-mongo-bad-tpl", "kind": "mongodb",
                "config": {
                    "connection_string": env.url, "database": env.database,
                    "collection_template": coll, "payload_template": "not json ${topic}",
                }
            }),
        )
        .await;
    assert_eq!(status, 400, "invalid payload_template answers 400: {body}");
    assert!(body
        .to_string()
        .contains("mongodb payload_template must render a JSON document"));
    finish_test(broker, &client, &env.database, &[&coll]).await;
}

/// Case 5: updates matching documents with UpdateOne and ignores non-matching publishes.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_update_one_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "upd").await;
    let handle = client.database(&env.database).collection::<Document>(&coll);
    mongo_ok(
        handle.insert_one(doc! { "client_id": "d1", "v": 0, "keep": "x" }),
        "seed insert",
    )
    .await;

    let rule_id = setup_rule(
        &broker,
        "ce2-mongo-upd",
        "ce2/mongodb/upd",
        op_config(&env, &coll, "updateone", false),
    )
    .await;

    let mut mqtt = broker.connect("ce2-mongo-upd-pub").await;
    mqtt.publish("ce2/mongodb/upd", br#"{"client_id":"d1","v":7}"#, 1)
        .await;
    let docs = wait_docs(&client, &env.database, &coll, POLL, |rows| {
        rows.iter()
            .any(|r| r.get_str("client_id").ok() == Some("d1") && bson_i64(r, "v") == Some(7))
    })
    .await;
    let d1: Vec<&Document> = docs
        .iter()
        .filter(|r| r.get_str("client_id").ok() == Some("d1"))
        .collect();
    assert_eq!(d1.len(), 1);
    assert_eq!(d1[0].get_str("keep").ok(), Some("x"));

    mqtt.publish("ce2/mongodb/upd", br#"{"client_id":"none","v":9}"#, 1)
        .await;
    mqtt.disconnect().await;
    tokio::time::sleep(QUIET).await;
    let after = find_all(&client, &env.database, &coll)
        .await
        .expect("read collection");
    assert!(!after
        .iter()
        .any(|r| r.get_str("client_id").ok() == Some("none")));
    assert_eq!(broker.rule_actions(&rule_id).await.2, 0);
    finish_test(broker, &client, &env.database, &[&coll]).await;
}

/// Case 6: replaces documents with ReplaceOne and creates on upsert=true.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_replace_one_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "rep").await;
    let handle = client.database(&env.database).collection::<Document>(&coll);
    mongo_ok(
        handle.insert_one(doc! { "client_id": "d1", "v": 0, "keep": "x" }),
        "seed insert",
    )
    .await;

    let rule_id = setup_rule(
        &broker,
        "ce2-mongo-rep",
        "ce2/mongodb/rep",
        op_config(&env, &coll, "replaceone", false),
    )
    .await;
    setup_rule(
        &broker,
        "ce2-mongo-rep-up",
        "ce2/mongodb/rep_upsert",
        op_config(&env, &coll, "replaceone", true),
    )
    .await;

    let mut mqtt = broker.connect("ce2-mongo-rep-pub").await;
    mqtt.publish("ce2/mongodb/rep", br#"{"client_id":"d1","v":7}"#, 1)
        .await;
    let docs = wait_docs(&client, &env.database, &coll, POLL, |rows| {
        rows.iter()
            .any(|r| r.get_str("client_id").ok() == Some("d1") && bson_i64(r, "v") == Some(7))
    })
    .await;
    let d1 = docs
        .iter()
        .find(|r| r.get_str("client_id").ok() == Some("d1"))
        .expect("d1 row");
    assert!(!d1.contains_key("keep"), "replaceone drops keep field");

    mqtt.publish("ce2/mongodb/rep", br#"{"client_id":"none","v":9}"#, 1)
        .await;
    tokio::time::sleep(QUIET).await;
    let after = find_all(&client, &env.database, &coll)
        .await
        .expect("read collection");
    assert!(!after
        .iter()
        .any(|r| r.get_str("client_id").ok() == Some("none")));
    assert_eq!(broker.rule_actions(&rule_id).await.2, 0);

    mqtt.publish("ce2/mongodb/rep_upsert", br#"{"client_id":"d2","v":11}"#, 1)
        .await;
    mqtt.disconnect().await;
    wait_docs(&client, &env.database, &coll, POLL, |rows| {
        rows.iter()
            .any(|r| r.get_str("client_id").ok() == Some("d2"))
    })
    .await;
    finish_test(broker, &client, &env.database, &[&coll]).await;
}

/// Case 7: buffers until batch_size is reached.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_batch_size_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "batch").await;
    let mut cfg = base_config(&env, &coll, BATCH_RECORDS);
    cfg["linger_ms"] = json!(LONG_LINGER_MS);
    setup_rule(&broker, "ce2-mongo-batch", "ce2/mongodb/batch", cfg).await;

    let mut mqtt = broker.connect("ce2-mongo-batch-pub").await;
    for seq in 0..(BATCH_RECORDS - 1) {
        mqtt.publish(
            "ce2/mongodb/batch",
            format!(r#"{{"client_id":"b","seq":{seq}}}"#).as_bytes(),
            1,
        )
        .await;
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(count_docs(&client, &env.database, &coll).await, 0);

    mqtt.publish(
        "ce2/mongodb/batch",
        format!(r#"{{"client_id":"b","seq":{}}}"#, BATCH_RECORDS - 1).as_bytes(),
        1,
    )
    .await;
    mqtt.disconnect().await;
    let docs = wait_docs(&client, &env.database, &coll, POLL, |d| {
        d.len() >= BATCH_RECORDS
    })
    .await;
    assert_eq!(docs.len(), BATCH_RECORDS);
    finish_test(broker, &client, &env.database, &[&coll]).await;
}

/// Case 8: buffers until batch_bytes is reached.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_batch_bytes_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "bytes").await;
    let mut cfg = base_config(&env, &coll, 1000);
    cfg["linger_ms"] = json!(LONG_LINGER_MS);
    cfg["batch_bytes"] = json!(BATCH_BYTES);
    setup_rule(&broker, "ce2-mongo-bytes", "ce2/mongodb/bytes", cfg).await;

    let pad = "x".repeat(PAD_LEN);
    let mut mqtt = broker.connect("ce2-mongo-bytes-pub").await;
    for seq in 0..2 {
        let payload = json!({"client_id": "bytes", "seq": seq, "pad": pad}).to_string();
        mqtt.publish("ce2/mongodb/bytes", payload.as_bytes(), 1)
            .await;
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(count_docs(&client, &env.database, &coll).await, 0);

    let third = json!({"client_id": "bytes", "seq": 2, "pad": pad}).to_string();
    mqtt.publish("ce2/mongodb/bytes", third.as_bytes(), 1).await;
    mqtt.disconnect().await;
    let docs = wait_docs(&client, &env.database, &coll, POLL, |d| d.len() >= 3).await;
    assert_eq!(docs.len(), 3);
    finish_test(broker, &client, &env.database, &[&coll]).await;
}

/// Case 9: flushes stale buffered rows on a publish after linger_ms.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_linger_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "linger").await;
    let mut cfg = base_config(&env, &coll, 100);
    cfg["linger_ms"] = json!(LINGER_MS);
    setup_rule(&broker, "ce2-mongo-linger", "ce2/mongodb/linger", cfg).await;

    let mut mqtt = broker.connect("ce2-mongo-linger-pub").await;
    mqtt.publish("ce2/mongodb/linger", br#"{"client_id":"l","seq":1}"#, 1)
        .await;
    mqtt.publish("ce2/mongodb/linger", br#"{"client_id":"l","seq":2}"#, 1)
        .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(count_docs(&client, &env.database, &coll).await, 0);

    mqtt.publish("ce2/mongodb/linger", br#"{"client_id":"l","seq":3}"#, 1)
        .await;
    mqtt.disconnect().await;
    let docs = wait_docs(&client, &env.database, &coll, POLL, |d| d.len() >= 3).await;
    assert_eq!(docs.len(), 3);
    finish_test(broker, &client, &env.database, &[&coll]).await;
}

/// Case 10: fails within timeout_ms against a silent TCP listener.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_timeout_through_broker() {
    let _env = MongoEnv::from_env();
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind silent listener");
    let addr = listener.local_addr().expect("listener addr");
    let accept_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "connection_string": format!("mongodb://127.0.0.1:{}", addr.port()),
        "database": "qual_timeout", "collection_template": "timeout_rows",
        "timeout_ms": TIMEOUT_MS, "max_retries": 0, "batch_size": 1,
    });
    let rule_id = setup_rule(&broker, "ce2-mongo-timeout", "ce2/mongodb/timeout", cfg).await;
    broker
        .publish(
            "ce2-mongo-timeout-pub",
            "ce2/mongodb/timeout",
            br#"{"client_id":"t","seq":1}"#,
            1,
        )
        .await;

    let (_, _, failed) = broker
        .wait_for_action_failures(&rule_id, 1, TIMEOUT_CHECK)
        .await;
    assert!(failed >= 1);
    accept_task.abort();
    broker.finish().await;
}

/// Case 11: retries bridge a server restart while max_retries=0 drops messages.
#[tokio::test]
#[ignore = "needs a real server and QUAL_FAULT_FILE outage"]
async fn mongodb_retry_through_outage() {
    let env = MongoEnv::from_env();
    let fault_var = std::env::var(QUAL_FAULT_FILE)
        .unwrap_or_else(|_| panic!("{QUAL_FAULT_FILE} must be set for outage test"));
    let fault_path = PathBuf::from(fault_var);

    let (client, coll_r0, broker) = start_with_coll(&env, "r0").await;
    let coll_r30 = env.coll("r30");
    drop_collection(&client, &env.database, &coll_r30).await;

    let outage_cfg = |coll: &str, max_retries: usize| {
        json!({
            "connection_string": env.url, "database": env.database, "collection_template": coll,
            "batch_size": 1, "timeout_ms": TIMEOUT_MS,
            "initial_backoff_ms": OUTAGE_INITIAL_BACKOFF_MS,
            "max_backoff_ms": OUTAGE_MAX_BACKOFF_MS, "max_retries": max_retries,
        })
    };
    let rule_r0 = setup_rule(
        &broker,
        "ce2-mongo-r0",
        "ce2/mongodb/r0",
        outage_cfg(&coll_r0, 0),
    )
    .await;
    setup_rule(
        &broker,
        "ce2-mongo-r30",
        "ce2/mongodb/r30",
        outage_cfg(&coll_r30, OUTAGE_MAX_RETRIES),
    )
    .await;

    let mut mqtt = broker.connect("ce2-mongo-outage-pub").await;
    std::fs::write(&fault_path, b"restart").expect("write QUAL_FAULT_FILE");

    let mut seq = 0usize;
    let deadline = Instant::now() + OUTAGE_WAIT;
    while fault_path.exists() {
        assert!(
            Instant::now() < deadline,
            "fault file not cleared within {OUTAGE_WAIT:?}"
        );
        let p0 = json!({"client_id": format!("r0-{seq}"), "seq": seq}).to_string();
        let p30 = json!({"client_id": format!("r30-{seq}"), "seq": seq}).to_string();
        mqtt.publish("ce2/mongodb/r0", p0.as_bytes(), 1).await;
        mqtt.publish("ce2/mongodb/r30", p30.as_bytes(), 1).await;
        seq += 1;
        tokio::time::sleep(OUTAGE_PUBLISH_INTERVAL).await;
    }
    mqtt.disconnect().await;

    let n = seq;
    let r30_docs = wait_docs(&client, &env.database, &coll_r30, POST_OUTAGE_WAIT, |d| {
        d.len() >= n
    })
    .await;
    assert_eq!(r30_docs.len(), n);
    let expected: BTreeSet<i64> = (0..n as i64).collect();
    let actual: BTreeSet<i64> = r30_docs.iter().filter_map(|d| bson_i64(d, "seq")).collect();
    assert_eq!(actual, expected, "R30 must hold every numbered message");

    let (_, _, r0_failed) = broker.wait_for_action_failures(&rule_r0, 1, POLL).await;
    assert!(r0_failed >= 1);
    assert!((count_docs(&client, &env.database, &coll_r0).await as usize) < n);
    finish_test(broker, &client, &env.database, &[&coll_r0, &coll_r30]).await;
}

/// Case 12: rejects duplicate v5 connector names with HTTP 400 and ALREADY_EXISTS.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_duplicate_through_broker() {
    let env = MongoEnv::from_env();
    let broker = TestBroker::start("").await;
    let body = json!({"name": "ce2-mongodb-dup", "type": "mongodb", "server": env.url, "database": env.database});
    post_v5_201(&broker, "/api/v1/connectors", body.clone()).await;

    let (status, answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body)
        .await;
    assert_eq!(status, 400, "duplicate connector answers 400: {answer}");
    assert_eq!(
        answer.get("code").and_then(|c| c.as_str()),
        Some("ALREADY_EXISTS")
    );
    broker.finish().await;
}

/// Case 13: ignores publishes on topics that no rule matches.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_unmatched_topic_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, broker) = start_with_coll(&env, "unmatched").await;
    setup_rule(
        &broker,
        "ce2-mongo-unmatched",
        "ce2/mongodb/rule",
        base_config(&env, &coll, 1),
    )
    .await;
    broker
        .publish(
            "ce2-mongo-unmatched-pub",
            "ce2/mongodb/other",
            br#"{"client_id":"u","seq":1}"#,
            1,
        )
        .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(count_docs(&client, &env.database, &coll).await, 0);
    finish_test(broker, &client, &env.database, &[&coll]).await;
}

/// Case 14: persists v5 connector, action, and rule across an orderly broker restart.
#[tokio::test]
#[ignore = "needs a real server (see MONGODB_* env)"]
async fn mongodb_persist_across_restart_through_broker() {
    let env = MongoEnv::from_env();
    let (client, coll, mut broker) = start_with_coll(&env, "restart").await;
    post_v5_201(&broker, "/api/v1/connectors", json!({
        "name": "ce2-mongodb-restart", "type": "mongodb", "server": env.url, "database": env.database,
    })).await;
    post_v5_201(
        &broker,
        "/api/v1/actions",
        json!({
            "name": "ce2-mongodb-restart-act", "type": "mongodb",
            "connector": "ce2-mongodb-restart", "parameters": { "collection": coll },
        }),
    )
    .await;
    post_v5_201(
        &broker,
        "/api/v1/rules",
        json!({
            "id": "ce2-mongodb-restart-rule", "name": "ce2-mongodb-restart-rule",
            "sql": r#"SELECT * FROM "ce2/mongodb/restart""#, "actions": ["ce2-mongodb-restart-act"],
        }),
    )
    .await;

    broker
        .publish(
            "ce2-mongodb-restart-1",
            "ce2/mongodb/restart",
            br#"{"client_id":"r1","seq":1}"#,
            1,
        )
        .await;
    assert_eq!(
        wait_docs(&client, &env.database, &coll, RESTART_POLL, |d| !d
            .is_empty())
        .await
        .len(),
        1
    );

    broker.stop_and_restart_orderly().await;

    broker
        .publish(
            "ce2-mongodb-restart-2",
            "ce2/mongodb/restart",
            br#"{"client_id":"r2","seq":2}"#,
            1,
        )
        .await;
    assert_eq!(
        wait_docs(&client, &env.database, &coll, RESTART_POLL, |d| d.len()
            >= 2)
        .await
        .len(),
        2
    );
    finish_test(broker, &client, &env.database, &[&coll]).await;
}
