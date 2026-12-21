//! End-to-end tests for the Couchbase connector.
//!
//! Each test boots one real broker, creates the connector and rule,
//! publishes on a real socket, and reads documents back with the driver.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use couchbase::authenticator::PasswordAuthenticator;
use couchbase::cluster::Cluster;
use couchbase::collection::Collection;
use couchbase::error::ErrorKind as CouchbaseErrorKind;
use couchbase::options::cluster_options::ClusterOptions;
use serde_json::{json, Value};

use super::e2e_support::{TestBroker, QUAL_FAULT_FILE};

/// Bound for one Couchbase driver connect or KV call (30 s covers startup).
const CB_OP_TIMEOUT: Duration = Duration::from_secs(30);
/// Quiet bound after an unmatched or buffered publish (5 s lets stray writes land).
const QUIET: Duration = Duration::from_secs(5);
/// Poll bound for a batched or normal write (10 s covers flush and driver round-trip).
const POLL: Duration = Duration::from_secs(10);
/// Poll bound for rule failure counters and restart recovery (30 s covers reconnect).
const LONG_POLL: Duration = Duration::from_secs(30);
/// Wait bound after an 8 s TTL write (15 s ensures expiry on the server).
const EXPIRY_WAIT: Duration = Duration::from_secs(15);
/// Poll interval between Couchbase KV checks (100 ms avoids busy loops).
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Document TTL for the expiry test (8 s expires well inside the 15 s wait).
const EXPIRY_SECS: u32 = 8;
/// Records that fill a size batch (10 proves a batch, not one send).
const BATCH_RECORDS: usize = 10;
/// Byte bound of the byte-triggered batch (3000 bytes sits between two and three rows).
const BATCH_BYTES: usize = 3000;
/// Padding length for byte-batch payloads (1000 bytes keeps two rows under 3000 bytes).
const PAD_LEN: usize = 1000;
/// Large linger window for size and byte batching tests (600000 ms avoids flush).
const LONG_LINGER_MS: u64 = 600_000;
/// Linger window for the linger test (1000 ms separates buffer from trigger publish).
const LINGER_MS: u64 = 1000;
/// Timeout setting for the outage test (500 ms fails fast).
const OUTAGE_TIMEOUT_MS: u64 = 500;
/// Initial retry backoff for the outage test (50 ms retries quickly).
const OUTAGE_INITIAL_BACKOFF_MS: u64 = 50;
/// Maximum retry backoff for the outage test (200 ms caps backoff).
const OUTAGE_MAX_BACKOFF_MS: u64 = 200;
/// Retry count for the retrying outage connector (600 retries outlast a restart).
const OUTAGE_MAX_RETRIES: usize = 600;
/// Maximum wait for the runner to clear the fault file (300 s bounds restart).
const OUTAGE_WAIT: Duration = Duration::from_secs(300);
/// Maximum wait for R600 documents after recovery (240 s covers retry drain).
const POST_OUTAGE_WAIT: Duration = Duration::from_secs(240);
/// Publish interval during the outage loop (500 ms spaces numbered messages).
const OUTAGE_PUBLISH_INTERVAL: Duration = Duration::from_millis(500);

fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must be set for Couchbase qualification"))
}

struct CouchbaseEnv {
    url: String,
    username: String,
    password: String,
    bucket: String,
}

impl CouchbaseEnv {
    fn from_env() -> Self {
        Self {
            url: qual_env("COUCHBASE_URL"),
            username: qual_env("COUCHBASE_USERNAME"),
            password: qual_env("COUCHBASE_PASSWORD"),
            bucket: qual_env("COUCHBASE_BUCKET"),
        }
    }
}

fn base_config(env: &CouchbaseEnv, doc_id_template: &str, batch_size: usize) -> Value {
    json!({
        "connection_string": env.url,
        "bucket": env.bucket,
        "auth": {
            "username": env.username,
            "password": env.password,
        },
        "doc_id_template": doc_id_template,
        "batch_size": batch_size,
    })
}

fn sql_template_for(bucket: &str) -> String {
    format!(
        r#"UPSERT INTO `{bucket}` (KEY, VALUE) VALUES (${{payload.id}}, {{"id": ${{payload.id}}, "seq": ${{payload.seq}}}})"#
    )
}

async fn cb_cluster(env: &CouchbaseEnv) -> Cluster {
    let auth = PasswordAuthenticator::new(env.username.clone(), env.password.clone());
    let options = ClusterOptions::new(auth.into());
    let cluster = tokio::time::timeout(CB_OP_TIMEOUT, Cluster::connect(&env.url, options))
        .await
        .expect("couchbase connect timed out")
        .expect("couchbase connect failed");
    let bucket = cluster.bucket(&env.bucket);
    tokio::time::timeout(CB_OP_TIMEOUT, bucket.wait_until_ready(None))
        .await
        .expect("couchbase bucket ready timed out")
        .expect("couchbase bucket ready failed");
    cluster
}

fn default_coll(cluster: &Cluster, bucket: &str) -> Collection {
    cluster.bucket(bucket).default_collection()
}

fn scoped_coll(cluster: &Cluster, bucket: &str, scope: &str, coll: &str) -> Collection {
    cluster.bucket(bucket).scope(scope).collection(coll)
}

async fn delete_keys(coll: &Collection, keys: &[&str]) {
    for key in keys {
        match tokio::time::timeout(CB_OP_TIMEOUT, coll.remove(*key, None)).await {
            Ok(Ok(_)) => {}
            Ok(Err(err)) if *err.kind() == CouchbaseErrorKind::DocumentNotFound => {}
            Ok(Err(err)) => panic!("couchbase remove {key:?} failed: {err}"),
            Err(_) => panic!("couchbase remove {key:?} timed out"),
        }
    }
}

async fn get_doc(coll: &Collection, key: &str) -> Option<Value> {
    match tokio::time::timeout(CB_OP_TIMEOUT, coll.get(key, None)).await {
        Ok(Ok(res)) => Some(
            res.content_as::<Value>()
                .unwrap_or_else(|err| panic!("couchbase decode {key:?} failed: {err}")),
        ),
        Ok(Err(err)) if *err.kind() == CouchbaseErrorKind::DocumentNotFound => None,
        Ok(Err(err)) => panic!("couchbase get {key:?} failed: {err}"),
        Err(_) => panic!("couchbase get {key:?} timed out"),
    }
}

async fn wait_doc(coll: &Collection, key: &str, timeout: Duration) -> Value {
    wait_doc_matching(coll, key, timeout, |_| true).await
}

async fn wait_doc_matching(
    coll: &Collection,
    key: &str,
    timeout: Duration,
    pred: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(doc) = get_doc(coll, key).await {
            if pred(&doc) {
                return doc;
            }
        }
        assert!(
            Instant::now() < deadline,
            "document {key:?} did not match within {timeout:?}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn assert_absent(coll: &Collection, key: &str) {
    assert!(
        get_doc(coll, key).await.is_none(),
        "document {key:?} must not exist"
    );
}

async fn setup_rule(broker: &TestBroker, connector_id: &str, topic: &str, config: Value) -> String {
    broker
        .create_connector(connector_id, "couchbase", config)
        .await;
    broker
        .create_forward_rule(&format!("{connector_id}-rule"), topic, connector_id)
        .await
}

async fn post_v5_201(broker: &TestBroker, path: &str, body: Value) {
    let (status, answer) = broker.api(reqwest::Method::POST, path, body).await;
    assert_eq!(status, 201, "POST {path} failed: {answer}");
}

async fn post_v1_expect_400(broker: &TestBroker, id: &str, config: Value, expected: &str) {
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({"id": id, "kind": "couchbase", "config": config}),
        )
        .await;
    assert_eq!(status, 400, "connector {id} must answer 400: {body}");
    let text = body.to_string();
    assert!(
        text.contains(expected),
        "connector {id} error {text:?} must contain {expected:?}"
    );
}

/// Case 1: covers connection_string, bucket, auth, doc_id_template, and Upsert.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_end_to_end_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    delete_keys(
        &coll,
        &["couchbase-a1", "couchbase-miss1", "couchbase-badauth1"],
    )
    .await;

    let broker = TestBroker::start("").await;
    let topic = "ce2/couchbase/e2e";
    setup_rule(
        &broker,
        "ce2-cb-e2e",
        topic,
        base_config(&env, "couchbase-${payload.id}", 1),
    )
    .await;

    let mut mqtt = broker.connect("ce2-cb-e2e-pub").await;
    mqtt.publish(topic, br#"{"id":"a1","v":1}"#, 1).await;
    mqtt.publish(topic, br#"{"id":"a1","v":2}"#, 1).await;
    mqtt.disconnect().await;

    let doc = wait_doc_matching(&coll, "couchbase-a1", POLL, |d| d["v"] == 2).await;
    assert_eq!(doc["v"], 2);
    assert_eq!(doc["_mqtt"]["topic"], topic);

    let mut miss_cfg = base_config(&env, "couchbase-${payload.id}", 1);
    miss_cfg["bucket"] = json!(format!("{}_missing", env.bucket));
    miss_cfg["max_retries"] = json!(0);
    let miss_rule = setup_rule(&broker, "ce2-cb-miss", "ce2/couchbase/miss", miss_cfg).await;
    broker
        .publish(
            "ce2-cb-miss-pub",
            "ce2/couchbase/miss",
            br#"{"id":"miss1","v":1}"#,
            1,
        )
        .await;
    let (_, _, failed) = broker
        .wait_for_action_failures(&miss_rule, 1, LONG_POLL)
        .await;
    assert!(failed >= 1);
    assert_absent(&coll, "couchbase-miss1").await;

    let mut bad_auth_cfg = base_config(&env, "couchbase-${payload.id}", 1);
    bad_auth_cfg["auth"]["password"] = json!("wrong-password");
    bad_auth_cfg["max_retries"] = json!(0);
    let bad_rule = setup_rule(
        &broker,
        "ce2-cb-badauth",
        "ce2/couchbase/badauth",
        bad_auth_cfg,
    )
    .await;
    broker
        .publish(
            "ce2-cb-badauth-pub",
            "ce2/couchbase/badauth",
            br#"{"id":"badauth1","v":1}"#,
            1,
        )
        .await;
    let (_, _, failed) = broker
        .wait_for_action_failures(&bad_rule, 1, LONG_POLL)
        .await;
    assert!(failed >= 1);
    assert_absent(&coll, "couchbase-badauth1").await;

    let mut bad_url = base_config(&env, "couchbase-${payload.id}", 1);
    bad_url["connection_string"] = json!("http://127.0.0.1:8091");
    post_v1_expect_400(
        &broker,
        "ce2-cb-bad-url",
        bad_url,
        "couchbase connection string must start with couchbase:// or couchbases://",
    )
    .await;

    let mut empty_user = base_config(&env, "couchbase-${payload.id}", 1);
    empty_user["auth"]["username"] = json!("");
    post_v1_expect_400(
        &broker,
        "ce2-cb-empty-user",
        empty_user,
        "couchbase username must not be empty",
    )
    .await;

    let bad_tpl = base_config(&env, "${nope}", 1);
    post_v1_expect_400(
        &broker,
        "ce2-cb-bad-tpl",
        bad_tpl,
        "unknown template variable",
    )
    .await;

    delete_keys(
        &coll,
        &["couchbase-a1", "couchbase-miss1", "couchbase-badauth1"],
    )
    .await;
    broker.finish().await;
}

/// Case 2: covers scope and collection routing.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_scope_collection_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let def_coll = default_coll(&cluster, &env.bucket);
    let target_coll = scoped_coll(&cluster, &env.bucket, "ce2scope", "ce2coll");
    delete_keys(&def_coll, &["sc-s1"]).await;
    delete_keys(&target_coll, &["sc-s1"]).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, "sc-${payload.id}", 1);
    cfg["scope"] = json!("ce2scope");
    cfg["collection"] = json!("ce2coll");
    let topic = "ce2/couchbase/scope";
    setup_rule(&broker, "ce2-cb-scope", topic, cfg).await;

    broker
        .publish("ce2-cb-scope-pub", topic, br#"{"id":"s1","v":1}"#, 1)
        .await;

    let doc = wait_doc(&target_coll, "sc-s1", POLL).await;
    assert_eq!(doc["v"], 1);
    assert_eq!(doc["_mqtt"]["topic"], topic);
    assert_absent(&def_coll, "sc-s1").await;

    delete_keys(&def_coll, &["sc-s1"]).await;
    delete_keys(&target_coll, &["sc-s1"]).await;
    broker.finish().await;
}

/// Case 3: covers operation, operation.Insert, and operation.Replace.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_operation_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    delete_keys(&coll, &["op-i1", "op-r1", "op-r-missing"]).await;

    let broker = TestBroker::start("").await;

    let mut insert_cfg = base_config(&env, "op-${payload.id}", 1);
    insert_cfg["operation"] = json!("insert");
    let insert_rule =
        setup_rule(&broker, "ce2-cb-insert", "ce2/couchbase/insert", insert_cfg).await;

    let mut mqtt = broker.connect("ce2-cb-op-pub").await;
    mqtt.publish("ce2/couchbase/insert", br#"{"id":"i1","v":1}"#, 1)
        .await;
    let doc = wait_doc(&coll, "op-i1", POLL).await;
    assert_eq!(doc["v"], 1);

    mqtt.publish("ce2/couchbase/insert", br#"{"id":"i1","v":2}"#, 1)
        .await;
    let (_, _, failed) = broker
        .wait_for_action_failures(&insert_rule, 1, LONG_POLL)
        .await;
    assert!(failed >= 1);
    let kept = get_doc(&coll, "op-i1")
        .await
        .expect("op-i1 must still exist");
    assert_eq!(kept["v"], 1);

    tokio::time::timeout(
        CB_OP_TIMEOUT,
        coll.insert("op-r1", json!({"id": "r1", "v": 0}), None),
    )
    .await
    .expect("couchbase insert op-r1 timed out")
    .expect("couchbase insert op-r1 failed");

    let mut replace_cfg = base_config(&env, "op-${payload.id}", 1);
    replace_cfg["operation"] = json!("replace");
    let replace_rule = setup_rule(
        &broker,
        "ce2-cb-replace",
        "ce2/couchbase/replace",
        replace_cfg,
    )
    .await;

    mqtt.publish("ce2/couchbase/replace", br#"{"id":"r1","v":7}"#, 1)
        .await;
    let replaced = wait_doc_matching(&coll, "op-r1", POLL, |d| d["v"] == 7).await;
    assert_eq!(replaced["v"], 7);

    mqtt.publish("ce2/couchbase/replace", br#"{"id":"r-missing","v":9}"#, 1)
        .await;
    mqtt.disconnect().await;

    let (_, _, failed) = broker
        .wait_for_action_failures(&replace_rule, 1, LONG_POLL)
        .await;
    assert!(failed >= 1);
    assert_absent(&coll, "op-r-missing").await;

    delete_keys(&coll, &["op-i1", "op-r1", "op-r-missing"]).await;
    broker.finish().await;
}

/// Case 4: covers sql_template execution and empty template validation.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_sql_template_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    delete_keys(&coll, &["q1"]).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, "sql-${payload.id}", 1);
    cfg["sql_template"] = json!(sql_template_for(&env.bucket));
    setup_rule(&broker, "ce2-cb-sql", "ce2/couchbase/sql", cfg).await;

    broker
        .publish(
            "ce2-cb-sql-pub",
            "ce2/couchbase/sql",
            br#"{"id":"q1","seq":"5"}"#,
            1,
        )
        .await;

    let doc = wait_doc(&coll, "q1", POLL).await;
    assert_eq!(doc["id"], "q1");
    assert_eq!(doc["seq"], "5");

    let mut empty_sql = base_config(&env, "sql-${payload.id}", 1);
    empty_sql["sql_template"] = json!("   ");
    post_v1_expect_400(
        &broker,
        "ce2-cb-empty-sql",
        empty_sql,
        "couchbase sql_template must not be empty",
    )
    .await;

    delete_keys(&coll, &["q1"]).await;
    broker.finish().await;
}

/// Case 5: covers expiry_secs document TTL.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_expiry_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    delete_keys(&coll, &["exp-e1"]).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, "exp-${payload.id}", 1);
    cfg["expiry_secs"] = json!(EXPIRY_SECS);
    setup_rule(&broker, "ce2-cb-exp", "ce2/couchbase/exp", cfg).await;

    broker
        .publish(
            "ce2-cb-exp-pub",
            "ce2/couchbase/exp",
            br#"{"id":"e1","v":1}"#,
            1,
        )
        .await;

    let doc = wait_doc(&coll, "exp-e1", POLL).await;
    assert_eq!(doc["v"], 1);

    tokio::time::sleep(EXPIRY_WAIT).await;
    assert_absent(&coll, "exp-e1").await;

    delete_keys(&coll, &["exp-e1"]).await;
    broker.finish().await;
}

/// Case 6: covers batch_size flushing at the threshold.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_batch_size_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    let keys: Vec<String> = (0..BATCH_RECORDS).map(|i| format!("bs-b{i}")).collect();
    let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
    delete_keys(&coll, &key_refs).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, "bs-${payload.id}", BATCH_RECORDS);
    cfg["linger_ms"] = json!(LONG_LINGER_MS);
    let topic = "ce2/couchbase/batch-size";
    setup_rule(&broker, "ce2-cb-bs", topic, cfg).await;

    let mut mqtt = broker.connect("ce2-cb-bs-pub").await;
    for i in 0..(BATCH_RECORDS - 1) {
        let payload = json!({"id": format!("b{i}"), "v": i}).to_string();
        mqtt.publish(topic, payload.as_bytes(), 1).await;
    }

    tokio::time::sleep(QUIET).await;
    for key in &key_refs[..(BATCH_RECORDS - 1)] {
        assert_absent(&coll, key).await;
    }

    let last = json!({"id": format!("b{}", BATCH_RECORDS - 1), "v": BATCH_RECORDS - 1}).to_string();
    mqtt.publish(topic, last.as_bytes(), 1).await;
    mqtt.disconnect().await;

    for key in &key_refs {
        wait_doc(&coll, key, POLL).await;
    }

    delete_keys(&coll, &key_refs).await;
    broker.finish().await;
}

/// Case 7: covers batch_bytes flushing when payload bytes reach the bound.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_batch_bytes_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    let keys = ["bb-0", "bb-1", "bb-2"];
    delete_keys(&coll, &keys).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, "bb-${payload.id}", 1000);
    cfg["linger_ms"] = json!(LONG_LINGER_MS);
    cfg["batch_bytes"] = json!(BATCH_BYTES);
    let topic = "ce2/couchbase/batch-bytes";
    setup_rule(&broker, "ce2-cb-bb", topic, cfg).await;

    let pad = "x".repeat(PAD_LEN);
    let mut mqtt = broker.connect("ce2-cb-bb-pub").await;
    for i in 0..2 {
        let payload = json!({"id": i.to_string(), "pad": pad}).to_string();
        mqtt.publish(topic, payload.as_bytes(), 1).await;
    }

    tokio::time::sleep(QUIET).await;
    assert_absent(&coll, "bb-0").await;
    assert_absent(&coll, "bb-1").await;

    let third = json!({"id": "2", "pad": pad}).to_string();
    mqtt.publish(topic, third.as_bytes(), 1).await;
    mqtt.disconnect().await;

    for key in keys {
        wait_doc(&coll, key, POLL).await;
    }

    delete_keys(&coll, &keys).await;
    broker.finish().await;
}

/// Case 8: covers linger_ms flushing on the next publish after the window.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_linger_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    let keys = ["lng-A", "lng-B", "lng-C"];
    delete_keys(&coll, &keys).await;

    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, "lng-${payload.id}", 100);
    cfg["linger_ms"] = json!(LINGER_MS);
    let topic = "ce2/couchbase/linger";
    setup_rule(&broker, "ce2-cb-linger", topic, cfg).await;

    let mut mqtt = broker.connect("ce2-cb-linger-pub").await;
    mqtt.publish(topic, br#"{"id":"A"}"#, 1).await;
    mqtt.publish(topic, br#"{"id":"B"}"#, 1).await;

    tokio::time::sleep(QUIET).await;
    assert_absent(&coll, "lng-A").await;
    assert_absent(&coll, "lng-B").await;

    mqtt.publish(topic, br#"{"id":"C"}"#, 1).await;
    mqtt.disconnect().await;

    for key in keys {
        wait_doc(&coll, key, POLL).await;
    }

    delete_keys(&coll, &keys).await;
    broker.finish().await;
}

/// Case 9: covers max_retries, initial_backoff_ms, max_backoff_ms, and timeout_ms.
#[tokio::test]
#[ignore = "needs a real server and QUAL_FAULT_FILE outage"]
async fn couchbase_retry_through_outage() {
    let env = CouchbaseEnv::from_env();
    let fault_var = std::env::var(QUAL_FAULT_FILE)
        .unwrap_or_else(|_| panic!("{QUAL_FAULT_FILE} must be set for outage test"));
    let fault_path = PathBuf::from(fault_var);

    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    let broker = TestBroker::start("").await;

    let outage_cfg = |prefix: &str, max_retries: usize| {
        json!({
            "connection_string": env.url,
            "bucket": env.bucket,
            "auth": {
                "username": env.username,
                "password": env.password,
            },
            "doc_id_template": format!("{prefix}-${{payload.id}}"),
            "batch_size": 1,
            "timeout_ms": OUTAGE_TIMEOUT_MS,
            "initial_backoff_ms": OUTAGE_INITIAL_BACKOFF_MS,
            "max_backoff_ms": OUTAGE_MAX_BACKOFF_MS,
            "max_retries": max_retries,
        })
    };

    let rule_r0 = setup_rule(
        &broker,
        "ce2-cb-r0",
        "ce2/couchbase/r0",
        outage_cfg("outage-r0", 0),
    )
    .await;
    setup_rule(
        &broker,
        "ce2-cb-r600",
        "ce2/couchbase/r600",
        outage_cfg("outage-r600", OUTAGE_MAX_RETRIES),
    )
    .await;

    let mut mqtt = broker.connect("ce2-cb-outage-pub").await;
    std::fs::write(&fault_path, b"restart").expect("write QUAL_FAULT_FILE");

    let mut seq = 0usize;
    let deadline = Instant::now() + OUTAGE_WAIT;
    while fault_path.exists() {
        assert!(
            Instant::now() < deadline,
            "fault file not cleared within {OUTAGE_WAIT:?}"
        );
        let p = json!({"id": seq.to_string(), "seq": seq}).to_string();
        mqtt.publish("ce2/couchbase/r0", p.as_bytes(), 1).await;
        mqtt.publish("ce2/couchbase/r600", p.as_bytes(), 1).await;
        seq += 1;
        tokio::time::sleep(OUTAGE_PUBLISH_INTERVAL).await;
    }
    mqtt.disconnect().await;

    let n = seq;
    assert!(n > 0, "at least one message must publish during outage");

    let r600_deadline = Instant::now() + POST_OUTAGE_WAIT;
    for i in 0..n {
        let key = format!("outage-r600-{i}");
        let remaining = r600_deadline.saturating_duration_since(Instant::now());
        wait_doc(&coll, &key, remaining).await;
    }

    let (_, _, r0_failed) = broker
        .wait_for_action_failures(&rule_r0, 1, LONG_POLL)
        .await;
    assert!(r0_failed >= 1);

    let mut r0_present = 0usize;
    for i in 0..n {
        if get_doc(&coll, &format!("outage-r0-{i}")).await.is_some() {
            r0_present += 1;
        }
    }
    assert!(
        r0_present < n,
        "R0 lost messages during outage: present={r0_present} total={n}"
    );

    let r0_keys: Vec<String> = (0..n).map(|i| format!("outage-r0-{i}")).collect();
    let r600_keys: Vec<String> = (0..n).map(|i| format!("outage-r600-{i}")).collect();
    let all_refs: Vec<&str> = r0_keys
        .iter()
        .chain(r600_keys.iter())
        .map(String::as_str)
        .collect();
    delete_keys(&coll, &all_refs).await;
    broker.finish().await;
}

/// Case 10: covers tls scheme acceptance via the v1 API.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_tls_scheme_through_api() {
    let env = CouchbaseEnv::from_env();
    let broker = TestBroker::start("").await;
    let mut cfg = base_config(&env, "tls-${payload.id}", 1);
    cfg["connection_string"] = json!("couchbases://127.0.0.1");
    broker
        .create_connector("ce2-cb-tls", "couchbase", cfg)
        .await;
    broker.finish().await;
}

/// Case 11: rejects duplicate v5 connector names with HTTP 400 and ALREADY_EXISTS.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_duplicate_through_broker() {
    let env = CouchbaseEnv::from_env();
    let broker = TestBroker::start("").await;
    let body = json!({
        "name": "ce2-couchbase-dup",
        "type": "couchbase",
        "server": env.url,
        "username": env.username,
        "password": env.password,
    });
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

/// Case 12: ignores publishes on topics that no rule matches.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_unmatched_topic_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    delete_keys(&coll, &["unmatched-u1"]).await;

    let broker = TestBroker::start("").await;
    setup_rule(
        &broker,
        "ce2-cb-unmatched",
        "ce2/couchbase/rule",
        base_config(&env, "unmatched-${payload.id}", 1),
    )
    .await;

    broker
        .publish(
            "ce2-cb-unmatched-pub",
            "ce2/couchbase/other",
            br#"{"id":"u1","v":1}"#,
            1,
        )
        .await;
    tokio::time::sleep(QUIET).await;
    assert_absent(&coll, "unmatched-u1").await;

    delete_keys(&coll, &["unmatched-u1"]).await;
    broker.finish().await;
}

/// Case 13: persists v5 connector, action, and rule across an orderly broker restart.
#[tokio::test]
#[ignore = "needs a real server (see COUCHBASE_* env)"]
async fn couchbase_persist_across_restart_through_broker() {
    let env = CouchbaseEnv::from_env();
    let cluster = cb_cluster(&env).await;
    let coll = default_coll(&cluster, &env.bucket);
    delete_keys(&coll, &["restart-1", "restart-2"]).await;

    let mut broker = TestBroker::start("").await;
    post_v5_201(
        &broker,
        "/api/v1/connectors",
        json!({
            "name": "ce2-couchbase-restart",
            "type": "couchbase",
            "server": env.url,
            "username": env.username,
            "password": env.password,
        }),
    )
    .await;
    post_v5_201(
        &broker,
        "/api/v1/actions",
        json!({
            "name": "ce2-couchbase-restart-act",
            "type": "couchbase",
            "connector": "ce2-couchbase-restart",
            "parameters": {
                "sql": sql_template_for(&env.bucket),
            },
        }),
    )
    .await;
    post_v5_201(
        &broker,
        "/api/v1/rules",
        json!({
            "id": "ce2-couchbase-restart-rule",
            "name": "ce2-couchbase-restart-rule",
            "sql": r#"SELECT * FROM "ce2/couchbase/restart""#,
            "actions": ["ce2-couchbase-restart-act"],
        }),
    )
    .await;

    broker
        .publish(
            "ce2-cb-restart-1",
            "ce2/couchbase/restart",
            br#"{"id":"restart-1","seq":"1"}"#,
            1,
        )
        .await;
    let d1 = wait_doc(&coll, "restart-1", LONG_POLL).await;
    assert_eq!(d1["id"], "restart-1");

    broker.stop_and_restart_orderly().await;

    broker
        .publish(
            "ce2-cb-restart-2",
            "ce2/couchbase/restart",
            br#"{"id":"restart-2","seq":"2"}"#,
            1,
        )
        .await;
    let d2 = wait_doc(&coll, "restart-2", LONG_POLL).await;
    assert_eq!(d2["id"], "restart-2");

    let d1_after = get_doc(&coll, "restart-1")
        .await
        .expect("restart-1 must still exist after restart");
    assert_eq!(d1_after["id"], "restart-1");

    delete_keys(&coll, &["restart-1", "restart-2"]).await;
    broker.finish().await;
}
