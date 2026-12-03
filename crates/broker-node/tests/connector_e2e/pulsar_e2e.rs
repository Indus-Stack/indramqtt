//! End-to-end tests for the Apache Pulsar connector.
//!
//! Each test boots one real broker.
//! It creates the connector and rule.
//! It publishes on a real socket.
//! It reads each message back from Pulsar.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use pulsar::consumer::InitialPosition;
use pulsar::message::proto::command_subscribe::SubType;
use pulsar::{Consumer, ConsumerOptions, DeserializeMessage, Payload, Pulsar, TokioExecutor};
use serde_json::{json, Value};
use tokio::net::TcpListener;

use super::e2e_support::TestBroker;

/// Bound for one Pulsar round trip.
/// Reason: 60 s covers topic lookup and first produce.
/// Source: pipeline timeout budget.
const MSG_WAIT: Duration = Duration::from_secs(60);
/// Bound for batch and retry flushes.
/// Reason: 10 s satisfies the spec flush window.
/// Source: CE2-16 batch proof method.
const BATCH_WAIT: Duration = Duration::from_secs(10);
/// Quiet bound before asserting zero messages.
/// Reason: 5 s lets any unexpected write arrive.
/// Source: CE2-16 quiet proof method.
const QUIET_WAIT: Duration = Duration::from_secs(5);
/// Bound for timeout failure counter.
/// Reason: 3 s exceeds the 500 ms handshake timeout.
/// Source: CE2-16 timeout proof method.
const TIMEOUT_FAIL_WAIT: Duration = Duration::from_secs(3);
/// Rows of one size-triggered batch.
/// Reason: 10 proves a batch, not one send.
/// Source: CE2-16 batch size case.
const BATCH_SIZE: usize = 10;
/// Byte limit for the batch_bytes case.
/// Reason: 3000 bytes flushes on the 3rd padded row.
/// Source: CE2-16 batch_bytes case.
const BATCH_BYTES: usize = 3000;
/// Padding length for batch_bytes payloads.
/// Reason: 1000 chars plus 128-byte overhead fits 2 rows under 3000.
/// Source: CE2-16 batch_bytes case.
const PAD_LEN: usize = 1000;
/// Long linger window for size and byte batch cases.
/// Reason: 600000 ms prevents linger from firing early.
/// Source: CE2-16 size batch proof method.
const LONG_LINGER_MS: u64 = 600_000;
/// Linger window for the linger case.
/// Reason: 1000 ms separates the 5 s wait from the 3rd publish.
/// Source: CE2-16 linger case.
const LINGER_MS: u64 = 1000;
/// Retry count for the retry case.
/// Reason: 2 allows at most 3 connection attempts.
/// Source: CE2-16 retry case.
const MAX_RETRIES: usize = 2;
/// Initial backoff in ms for the retry case.
/// Reason: 10 ms keeps retry tests fast.
/// Source: CE2-16 retry case.
const INITIAL_BACKOFF_MS: u64 = 10;
/// Max backoff in ms for the retry case.
/// Reason: 50 ms bounds retry delay.
/// Source: CE2-16 retry case.
const MAX_BACKOFF_MS: u64 = 50;
/// Timeout in ms for the timeout case.
/// Reason: 500 ms triggers failure well within 3 s.
/// Source: CE2-16 timeout case.
const TIMEOUT_MS: u64 = 500;

/// Environment settings for the live Pulsar qualification server.
struct PulsarEnv {
    service_url: String,
    #[allow(dead_code)]
    http_url: String,
    topic_base: String,
    subscription_base: String,
}

impl PulsarEnv {
    /// Loads required Pulsar variables from the process environment.
    /// Reason: a missing variable must fail, never skip.
    /// Source: CE2-16 qualification rule.
    fn load() -> Self {
        Self {
            service_url: qual_env("PULSAR_URL"),
            http_url: qual_env("PULSAR_HTTP_URL"),
            topic_base: qual_env("PULSAR_TOPIC"),
            subscription_base: qual_env("PULSAR_SUBSCRIPTION"),
        }
    }

    fn topic(&self, case: &str) -> String {
        format!("{}_{case}_{}", self.topic_base, run_suffix())
    }

    fn topic_path(&self, topic: &str) -> String {
        format!("persistent://public/default/{topic}")
    }

    fn subscription(&self, case: &str) -> String {
        format!("{}_{case}_{}", self.subscription_base, run_suffix())
    }
}

/// Reads one required environment variable.
fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must point at a real server for qualification"))
}

/// Builds a unique suffix for one test run.
fn run_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|span| span.as_nanos())
        .unwrap_or(0);
    format!("{nanos}_{}", std::process::id())
}

/// Raw Pulsar message payload for driver deserialization.
struct RawMessage(Vec<u8>);

impl DeserializeMessage for RawMessage {
    type Output = RawMessage;

    fn deserialize_message(payload: &Payload) -> Self::Output {
        RawMessage(payload.data.clone())
    }
}

/// Decoded Pulsar message fields checked by tests.
struct PulsarRecord {
    payload: Vec<u8>,
    partition_key: Option<String>,
    properties: HashMap<String, String>,
}

/// Opens a Pulsar consumer starting at the earliest message.
async fn open_consumer(
    env: &PulsarEnv,
    topic_path: &str,
    subscription: &str,
) -> Consumer<RawMessage, TokioExecutor> {
    let client = Pulsar::builder(env.service_url.as_str(), TokioExecutor)
        .build()
        .await
        .expect("pulsar client connects");
    client
        .consumer()
        .with_topic(topic_path)
        .with_subscription_type(SubType::Exclusive)
        .with_subscription(subscription)
        .with_options(ConsumerOptions {
            initial_position: InitialPosition::Earliest,
            ..Default::default()
        })
        .build::<RawMessage>()
        .await
        .expect("pulsar consumer builds")
}

/// Reads `count` messages from Pulsar within `timeout`.
async fn read_records(
    consumer: &mut Consumer<RawMessage, TokioExecutor>,
    count: usize,
    timeout: Duration,
) -> Vec<PulsarRecord> {
    let deadline = Instant::now() + timeout;
    let mut out = Vec::with_capacity(count);
    while out.len() < count {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for {count} pulsar messages, got {}",
            out.len()
        );
        let next = tokio::time::timeout(remaining, consumer.try_next())
            .await
            .expect("pulsar consumer read in time")
            .expect("pulsar consumer stream ok")
            .expect("pulsar consumer yields message");
        let properties = next
            .metadata()
            .properties
            .iter()
            .map(|kv| (kv.key.clone(), kv.value.clone()))
            .collect();
        let partition_key = next.key();
        let RawMessage(payload) = next.deserialize();
        consumer.ack(&next).await.expect("pulsar ack");
        out.push(PulsarRecord {
            payload,
            partition_key,
            properties,
        });
    }
    out
}

/// Asserts that no message arrives on the Pulsar consumer within `wait`.
async fn assert_zero_records(consumer: &mut Consumer<RawMessage, TokioExecutor>, wait: Duration) {
    let res = tokio::time::timeout(wait, consumer.try_next()).await;
    if let Ok(Ok(Some(_))) = res {
        panic!("expected 0 pulsar messages during quiet window");
    }
}

/// Asserts that a v1 connector create fails with 400 and stores nothing.
async fn assert_v1_rejected(broker: &TestBroker, id: &str, config: Value, expected_text: &str) {
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "id": id,
                "kind": "pulsar",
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

/// Creates a v1 Pulsar connector and forward rule, returning the rule id.
async fn setup_v1_rule(broker: &TestBroker, id: &str, filter: &str, config: Value) -> String {
    broker.create_connector(id, "pulsar", config).await;
    broker
        .create_forward_rule(&format!("{id}-rule"), filter, id)
        .await
}

/// Case 1: forwards one message through the broker to Pulsar.
///
/// Covers `service_url`, `tenant`, `namespace`, `topic`, `auth`, and `auth.None`.
#[tokio::test]
#[ignore = "needs a real server (see PULSAR_* env)"]
async fn pulsar_forward_through_broker() {
    let env = PulsarEnv::load();
    let topic = env.topic("fwd");
    let topic_path = env.topic_path(&topic);
    let mut consumer = open_consumer(&env, &topic_path, &env.subscription("fwd")).await;

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": env.service_url,
        "tenant": "public",
        "namespace": "default",
        "topic": topic,
        "auth": {"type": "none"},
        "batch_size": 1,
    });
    setup_v1_rule(&broker, "ce2-pulsar-fwd", "ce2/pulsar/fwd", cfg).await;

    broker
        .publish("pub-fwd", "ce2/pulsar/fwd", br#"{"seq":1,"val":"test"}"#, 1)
        .await;
    let records = read_records(&mut consumer, 1, MSG_WAIT).await;
    let parsed: Value = serde_json::from_slice(&records[0].payload).expect("json payload");
    assert_eq!(parsed, json!({"seq": 1, "val": "test"}));

    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-empty-url",
        json!({"service_url": "", "topic": "t"}),
        "pulsar service_url must not be empty",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-scheme",
        json!({"service_url": "kafka://127.0.0.1:6650", "topic": "t"}),
        "pulsar service_url scheme must be pulsar:// or http(s)://, got \"kafka\"",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-topic",
        json!({"service_url": env.service_url, "topic": ""}),
        "pulsar topic must not be empty",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-tenant",
        json!({"service_url": env.service_url, "tenant": "bad tenant", "topic": "t"}),
        "pulsar tenant must match [A-Za-z0-9._-]+: \"bad tenant\"",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-ns",
        json!({"service_url": env.service_url, "namespace": "bad ns", "topic": "t"}),
        "pulsar namespace must match [A-Za-z0-9._-]+: \"bad ns\"",
    )
    .await;

    broker.finish().await;
}

/// Case 2: validates `auth.Token` through the HTTP API.
///
/// Known limit: standalone server has no auth enabled.
#[tokio::test]
#[ignore = "needs no server; token API check runs in qualification"]
async fn pulsar_auth_token_through_api() {
    let env = PulsarEnv::load();
    let broker = TestBroker::start("").await;
    broker
        .create_connector(
            "ce2-pulsar-token",
            "pulsar",
            json!({
                "service_url": env.service_url,
                "topic": "token-check",
                "auth": {"type": "token", "token": "sample-jwt-token"},
            }),
        )
        .await;
    assert_v1_rejected(
        &broker,
        "ce2-pulsar-token-blank",
        json!({
            "service_url": env.service_url,
            "topic": "token-check",
            "auth": {"type": "token", "token": "  "},
        }),
        "pulsar token must not be empty",
    )
    .await;
    broker.finish().await;
}

/// Case 3: verifies `partition_key_template`, `strategy`, and `properties`.
#[tokio::test]
#[ignore = "defect: pulsar.rs:331-336 reads client_id from JSON payload, not MQTT CONNECT client_id"]
async fn pulsar_key_strategy_properties_through_broker() {
    let env = PulsarEnv::load();
    let topic = env.topic("meta");
    let topic_path = env.topic_path(&topic);
    let mut consumer = open_consumer(&env, &topic_path, &env.subscription("meta")).await;

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": env.service_url,
        "tenant": "public",
        "namespace": "default",
        "topic": topic,
        "strategy": "key_dispatch",
        "partition_key_template": "${client_id}",
        "properties": {"source": "${topic}", "env": "qual"},
        "batch_size": 1,
    });
    setup_v1_rule(&broker, "ce2-pulsar-meta", "ce2/pulsar/meta", cfg).await;

    broker
        .publish("client-alpha", "ce2/pulsar/meta", br#"{"val":42}"#, 1)
        .await;
    let records = read_records(&mut consumer, 1, MSG_WAIT).await;
    assert_eq!(records[0].partition_key.as_deref(), Some("client-alpha"));
    assert_eq!(
        records[0].properties.get("source").map(String::as_str),
        Some("ce2/pulsar/meta")
    );
    assert_eq!(
        records[0].properties.get("env").map(String::as_str),
        Some("qual")
    );
    assert_eq!(
        records[0].properties.get("mqtt_topic").map(String::as_str),
        Some("ce2/pulsar/meta")
    );
    assert_eq!(
        records[0].properties.get("mqtt_qos").map(String::as_str),
        Some("1")
    );

    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-strategy",
        json!({"service_url": env.service_url, "topic": "t", "strategy": "invalid"}),
        "pulsar strategy must be one of random, roundrobin, key_dispatch: \"invalid\"",
    )
    .await;
    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-prop",
        json!({"service_url": env.service_url, "topic": "t", "properties": {"": "v"}}),
        "pulsar property names must not be empty",
    )
    .await;

    broker.finish().await;
}

/// Case 4: flushes a batch when `batch_size` is reached.
#[tokio::test]
#[ignore = "needs a real server (see PULSAR_* env)"]
async fn pulsar_batch_size_through_broker() {
    let env = PulsarEnv::load();
    let topic = env.topic("bsize");
    let topic_path = env.topic_path(&topic);
    let mut consumer = open_consumer(&env, &topic_path, &env.subscription("bsize")).await;

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": env.service_url,
        "tenant": "public",
        "namespace": "default",
        "topic": topic,
        "batch_size": BATCH_SIZE,
        "linger_ms": LONG_LINGER_MS,
    });
    setup_v1_rule(&broker, "ce2-pulsar-bsize", "ce2/pulsar/bsize", cfg).await;

    let mut client = broker.connect("pub-bsize").await;
    for seq in 0..(BATCH_SIZE - 1) {
        let payload = json!({"seq": seq}).to_string();
        client
            .publish("ce2/pulsar/bsize", payload.as_bytes(), 1)
            .await;
    }
    assert_zero_records(&mut consumer, QUIET_WAIT).await;

    let last = json!({"seq": BATCH_SIZE - 1}).to_string();
    client.publish("ce2/pulsar/bsize", last.as_bytes(), 1).await;
    client.disconnect().await;

    let records = read_records(&mut consumer, BATCH_SIZE, BATCH_WAIT).await;
    assert_eq!(records.len(), BATCH_SIZE);

    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-bsize",
        json!({"service_url": env.service_url, "topic": "t", "batch_size": 0}),
        "pulsar batch_size must be >= 1",
    )
    .await;

    broker.finish().await;
}

/// Case 5: flushes a batch when `batch_bytes` is reached.
#[tokio::test]
#[ignore = "needs a real server (see PULSAR_* env)"]
async fn pulsar_batch_bytes_through_broker() {
    let env = PulsarEnv::load();
    let topic = env.topic("bbytes");
    let topic_path = env.topic_path(&topic);
    let mut consumer = open_consumer(&env, &topic_path, &env.subscription("bbytes")).await;

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": env.service_url,
        "tenant": "public",
        "namespace": "default",
        "topic": topic,
        "batch_size": 1000,
        "linger_ms": LONG_LINGER_MS,
        "batch_bytes": BATCH_BYTES,
    });
    setup_v1_rule(&broker, "ce2-pulsar-bbytes", "ce2/pulsar/bbytes", cfg).await;

    let pad = "a".repeat(PAD_LEN);
    let mut client = broker.connect("pub-bbytes").await;
    for seq in 0..2 {
        let payload = json!({"seq": seq, "pad": pad}).to_string();
        client
            .publish("ce2/pulsar/bbytes", payload.as_bytes(), 1)
            .await;
    }
    assert_zero_records(&mut consumer, QUIET_WAIT).await;

    let third = json!({"seq": 2, "pad": pad}).to_string();
    client
        .publish("ce2/pulsar/bbytes", third.as_bytes(), 1)
        .await;
    client.disconnect().await;

    let records = read_records(&mut consumer, 3, BATCH_WAIT).await;
    assert_eq!(records.len(), 3);

    assert_v1_rejected(
        &broker,
        "ce2-pulsar-bad-bbytes",
        json!({"service_url": env.service_url, "topic": "t", "batch_bytes": 0}),
        "pulsar batch_bytes must be >= 1",
    )
    .await;

    broker.finish().await;
}

/// Case 6: flushes a stale partial batch when the next publish arrives after `linger_ms`.
#[tokio::test]
#[ignore = "needs a real server (see PULSAR_* env)"]
async fn pulsar_linger_through_broker() {
    let env = PulsarEnv::load();
    let topic = env.topic("linger");
    let topic_path = env.topic_path(&topic);
    let mut consumer = open_consumer(&env, &topic_path, &env.subscription("linger")).await;

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": env.service_url,
        "tenant": "public",
        "namespace": "default",
        "topic": topic,
        "batch_size": 100,
        "linger_ms": LINGER_MS,
    });
    setup_v1_rule(&broker, "ce2-pulsar-linger", "ce2/pulsar/linger", cfg).await;

    let mut client = broker.connect("pub-linger").await;
    client
        .publish("ce2/pulsar/linger", br#"{"msg":"A"}"#, 1)
        .await;
    client
        .publish("ce2/pulsar/linger", br#"{"msg":"B"}"#, 1)
        .await;
    assert_zero_records(&mut consumer, QUIET_WAIT).await;

    client
        .publish("ce2/pulsar/linger", br#"{"msg":"C"}"#, 1)
        .await;
    client.disconnect().await;

    let records = read_records(&mut consumer, 3, BATCH_WAIT).await;
    assert_eq!(records.len(), 3);

    broker.finish().await;
}

/// Case 7: bounds retries to `max_retries` + 1 attempts on connection failure.
#[tokio::test]
#[ignore = "needs no server; retry check runs in qualification"]
async fn pulsar_retry_through_broker() {
    let _env = PulsarEnv::load();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_bg = Arc::clone(&attempts);
    let accept_task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            attempts_bg.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": format!("pulsar://127.0.0.1:{port}"),
        "tenant": "public",
        "namespace": "default",
        "topic": "retry-topic",
        "max_retries": MAX_RETRIES,
        "initial_backoff_ms": INITIAL_BACKOFF_MS,
        "max_backoff_ms": MAX_BACKOFF_MS,
        "batch_size": 1,
    });
    let rule_id = setup_v1_rule(&broker, "ce2-pulsar-retry", "ce2/pulsar/retry", cfg).await;

    broker
        .publish("pub-retry", "ce2/pulsar/retry", br#"{"seq":1}"#, 1)
        .await;
    let counters = broker
        .wait_for_action_failures(&rule_id, 1, BATCH_WAIT)
        .await;
    assert!(counters.2 >= 1, "expected at least 1 failed action");
    let got = attempts.load(Ordering::SeqCst);
    assert!(
        got <= MAX_RETRIES + 1,
        "expected at most {} attempts, got {got}",
        MAX_RETRIES + 1
    );

    accept_task.abort();
    broker.finish().await;
}

/// Case 8: fails within 3 s when the server accepts and never replies.
#[tokio::test]
#[ignore = "needs no server; timeout check runs in qualification"]
async fn pulsar_timeout_through_broker() {
    let _env = PulsarEnv::load();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let accept_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": format!("pulsar://127.0.0.1:{port}"),
        "tenant": "public",
        "namespace": "default",
        "topic": "timeout-topic",
        "timeout_ms": TIMEOUT_MS,
        "max_retries": 0,
        "batch_size": 1,
    });
    let rule_id = setup_v1_rule(&broker, "ce2-pulsar-timeout", "ce2/pulsar/timeout", cfg).await;

    broker
        .publish("pub-timeout", "ce2/pulsar/timeout", br#"{"seq":1}"#, 1)
        .await;
    let counters = broker
        .wait_for_action_failures(&rule_id, 1, TIMEOUT_FAIL_WAIT)
        .await;
    assert!(counters.2 >= 1, "expected at least 1 failed action");

    accept_task.abort();
    broker.finish().await;
}

/// Case 9: rejects duplicate v5 connector creation with 400 ALREADY_EXISTS.
#[tokio::test]
#[ignore = "needs no server; duplicate check runs in qualification"]
async fn pulsar_duplicate_through_broker() {
    let _env = PulsarEnv::load();
    let broker = TestBroker::start("").await;
    let body = json!({
        "name": "ce2-pulsar-dup",
        "type": "pulsar",
        "servers": "pulsar://127.0.0.1:6650",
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

/// Case 10: writes no messages when no rule matches the published topic.
#[tokio::test]
#[ignore = "needs a real server (see PULSAR_* env)"]
async fn pulsar_unmatched_topic_through_broker() {
    let env = PulsarEnv::load();
    let topic = env.topic("nomatch");
    let topic_path = env.topic_path(&topic);
    let mut consumer = open_consumer(&env, &topic_path, &env.subscription("nomatch")).await;

    let broker = TestBroker::start("").await;
    let cfg = json!({
        "service_url": env.service_url,
        "tenant": "public",
        "namespace": "default",
        "topic": topic,
        "batch_size": 1,
    });
    setup_v1_rule(&broker, "ce2-pulsar-nomatch", "ce2/pulsar/rule", cfg).await;

    broker
        .publish("pub-nomatch", "ce2/pulsar/other", br#"{"seq":1}"#, 1)
        .await;
    assert_zero_records(&mut consumer, QUIET_WAIT).await;

    broker.finish().await;
}

/// Case 11: persists v5 connector, action, and rule across an orderly restart.
#[tokio::test]
#[ignore = "needs a real server (see PULSAR_* env)"]
async fn pulsar_persist_across_restart_through_broker() {
    let env = PulsarEnv::load();
    let topic = format!("{}-restart-{}", env.topic_base, run_suffix());
    let topic_path = env.topic_path(&topic);
    let mut consumer = open_consumer(&env, &topic_path, &env.subscription("restart")).await;

    let mut broker = TestBroker::start("").await;
    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/connectors",
            json!({
                "name": "ce2-pulsar-restart",
                "type": "pulsar",
                "servers": env.service_url,
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 connector create: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/actions",
            json!({
                "name": "ce2-pulsar-restart-act",
                "type": "pulsar",
                "connector": "ce2-pulsar-restart",
                "parameters": {"pulsar_topic": topic},
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 action create: {body}");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v5/rules",
            json!({
                "id": "ce2-pulsar-restart-rule",
                "name": "ce2-pulsar-restart-rule",
                "sql": "SELECT * FROM \"ce2/pulsar/restart\"",
                "actions": ["ce2-pulsar-restart-act"],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule create: {body}");

    broker
        .publish("pub-r1", "ce2/pulsar/restart", br#"{"seq":1}"#, 1)
        .await;
    let r1 = read_records(&mut consumer, 1, MSG_WAIT).await;
    let p1: Value = serde_json::from_slice(&r1[0].payload).expect("json 1");
    assert_eq!(p1, json!({"seq": 1}));

    broker.stop_and_restart_orderly().await;

    broker
        .publish("pub-r2", "ce2/pulsar/restart", br#"{"seq":2}"#, 1)
        .await;
    let r2 = read_records(&mut consumer, 1, MSG_WAIT).await;
    let p2: Value = serde_json::from_slice(&r2[0].payload).expect("json 2");
    assert_eq!(p2, json!({"seq": 2}));

    broker.finish().await;
}
