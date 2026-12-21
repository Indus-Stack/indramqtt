//! End-to-end tests for the Sparkplug B connector.
//!
//! Each test boots one real broker, creates the connector and rule,
//! publishes JSON on a real MQTT socket, and reads decoded Protobuf
//! frames back from the target MQTT server.

use std::sync::Arc;
use std::time::{Duration, Instant};

use broker_connectors_enterprise::sparkplug_b::{decode_payload_prost, SpbPayload, SpbValue};
use parking_lot::Mutex;
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde_json::{json, Value};
use tokio::sync::Notify;

use super::e2e_support::TestBroker;

/// Quiet bound after an unmatched or buffered publish (5 s lets unexpected writes land).
const QUIET: Duration = Duration::from_secs(5);
/// Poll bound for a batched or normal write (10 s covers flush and driver round-trip).
const POLL: Duration = Duration::from_secs(10);
/// Poll bound after a broker restart (30 s covers cold reconnect and write).
const RESTART_POLL: Duration = Duration::from_secs(30);
/// Bound for the test subscriber's initial connect and subscribe handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Batch size used in the size-batch test.
const BATCH_RECORDS: usize = 10;
/// Long linger window so size-batch tests do not flush on staleness.
const LONG_LINGER_MS: u64 = 600_000;
/// Linger window for the linger test (1000 ms separates buffer from trigger publish).
const LINGER_MS: u64 = 1000;
/// Stored timeout value for the API known-limit test.
const API_TIMEOUT_MS: u64 = 3000;

fn qual_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("{name} must be set for Sparkplug B qualification"))
}

struct SparkplugEnv {
    mqtt_url: String,
    group_id: String,
    node_id: String,
}

impl SparkplugEnv {
    fn from_env() -> Self {
        Self {
            mqtt_url: qual_env("SPARKPLUG_MQTT_URL"),
            group_id: qual_env("SPARKPLUG_GROUP_ID"),
            node_id: qual_env("SPARKPLUG_NODE_ID"),
        }
    }

    fn topic_prefix(&self) -> String {
        format!("spBv1.0/{}", self.group_id)
    }

    fn ndata_topic(&self) -> String {
        format!("{}/NDATA/{}", self.topic_prefix(), self.node_id)
    }
}

#[derive(Debug, Clone)]
struct ReceivedFrame {
    topic: String,
    payload: SpbPayload,
}

struct SparkplugSubscriber {
    frames: Arc<Mutex<Vec<ReceivedFrame>>>,
    notify: Arc<Notify>,
    _pump: tokio::task::JoinHandle<()>,
}

impl Drop for SparkplugSubscriber {
    fn drop(&mut self) {
        self._pump.abort();
    }
}

impl SparkplugSubscriber {
    async fn connect(mqtt_url: &str, suffix: &str) -> Self {
        let endpoint =
            broker_connectors::parse_bridge_address(mqtt_url).expect("parse SPARKPLUG_MQTT_URL");
        assert!(!endpoint.tls, "qualification server expects plain mqtt://");
        let client_id = format!("ce2-spb-sub-{suffix}-{}", std::process::id());
        let mut options = MqttOptions::new(client_id, endpoint.host, endpoint.port);
        options.set_keep_alive(Duration::from_secs(30));
        options.set_clean_session(true);

        let (client, mut eventloop) = AsyncClient::new(options, 128);
        tokio::time::timeout(CONNECT_TIMEOUT, async {
            loop {
                if let Event::Incoming(Packet::ConnAck(_)) =
                    eventloop.poll().await.expect("subscriber connack")
                {
                    break;
                }
            }
        })
        .await
        .expect("subscriber connect in time");

        client
            .subscribe("spBv1.0/#", QoS::AtLeastOnce)
            .await
            .expect("subscribe spBv1.0/#");

        let frames = Arc::new(Mutex::new(Vec::new()));
        let notify = Arc::new(Notify::new());

        tokio::time::timeout(CONNECT_TIMEOUT, async {
            loop {
                match eventloop.poll().await.expect("subscriber suback") {
                    Event::Incoming(Packet::SubAck(_)) => break,
                    Event::Incoming(Packet::Publish(publish)) => {
                        let decoded = decode_payload_prost(&publish.payload)
                            .expect("decode sparkplug protobuf payload");
                        frames.lock().push(ReceivedFrame {
                            topic: publish.topic,
                            payload: decoded,
                        });
                        notify.notify_waiters();
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("subscriber suback in time");

        let frames_bg = Arc::clone(&frames);
        let notify_bg = Arc::clone(&notify);
        let pump = tokio::spawn(async move {
            let _keep_client = client;
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        let decoded = decode_payload_prost(&publish.payload)
                            .expect("decode sparkplug protobuf payload");
                        frames_bg.lock().push(ReceivedFrame {
                            topic: publish.topic,
                            payload: decoded,
                        });
                        notify_bg.notify_waiters();
                    }
                    Ok(_) => {}
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            }
        });

        Self {
            frames,
            notify,
            _pump: pump,
        }
    }

    fn count(&self) -> usize {
        self.frames.lock().len()
    }

    fn frames(&self) -> Vec<ReceivedFrame> {
        self.frames.lock().clone()
    }

    async fn wait_for_count(&self, expected: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if self.count() >= expected {
                return;
            }
            let now = Instant::now();
            if now >= deadline {
                panic!(
                    "expected at least {expected} sparkplug frames, got {}",
                    self.count()
                );
            }
            let _ = tokio::time::timeout(deadline - now, self.notify.notified()).await;
        }
    }
}

fn spb_doc(timestamp: u64, seq: u64, metric_name: &str, value: f64) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "timestamp": timestamp,
        "seq": seq,
        "metrics": {
            metric_name: value
        }
    }))
    .expect("serialize sparkplug json")
}

fn base_config(env: &SparkplugEnv, client_id: &str) -> Value {
    json!({
        "topic_prefix": env.topic_prefix(),
        "tier": "enterprise",
        "mqtt_url": env.mqtt_url,
        "client_id": client_id,
        "batch_size": 1,
    })
}

fn error_text(body: &Value) -> &str {
    body.get("error")
        .and_then(|v| v.as_str())
        .or_else(|| body.as_str())
        .unwrap_or("")
}

/// Case 1: end-to-end forward, topic_prefix, mqtt_url, client_id, and validation errors.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_end_to_end_through_broker() {
    let env = SparkplugEnv::from_env();
    let sub = SparkplugSubscriber::connect(&env.mqtt_url, "e2e").await;
    let broker = TestBroker::start("").await;

    let prefix = env.topic_prefix();
    let topic = env.ndata_topic();
    broker
        .create_connector("spb-e2e", "sparkplug_b", base_config(&env, "ce2-spb-fwd"))
        .await;
    broker
        .create_forward_rule("spb-e2e-rule", &format!("{prefix}/#"), "spb-e2e")
        .await;

    broker
        .publish(
            "spb-e2e-pub",
            &topic,
            &spb_doc(1_726_145_890_000, 1, "Temperature", 82.5),
            1,
        )
        .await;
    sub.wait_for_count(1, POLL).await;

    let frames = sub.frames();
    assert_eq!(frames[0].topic, topic);
    assert_eq!(frames[0].payload.timestamp, Some(1_726_145_890_000));
    assert_eq!(frames[0].payload.seq, Some(1));
    let metric = frames[0]
        .payload
        .metrics
        .iter()
        .find(|m| m.name.as_deref() == Some("Temperature"))
        .expect("Temperature metric present");
    match metric.value {
        SpbValue::Double(v) => assert!((v - 82.5).abs() < f64::EPSILON),
        ref other => panic!("expected Double(82.5), got {other:?}"),
    }

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "spb-empty-url",
                "kind": "sparkplug_b",
                "config": { "mqtt_url": "" }
            }),
        )
        .await;
    assert_eq!(status, 400, "empty mqtt_url rejected: {body}");
    let err = error_text(&body);
    assert!(
        err.contains("invalid sparkplug_b sink:")
            && err.contains("mqtt_url")
            && err.contains("is necessary"),
        "unexpected empty mqtt_url error: {body}"
    );

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "spb-empty-cid",
                "kind": "sparkplug_b",
                "config": { "mqtt_url": env.mqtt_url, "client_id": "" }
            }),
        )
        .await;
    assert_eq!(status, 400, "empty client_id rejected: {body}");
    assert!(
        error_text(&body).contains("sparkplug client_id must not be empty"),
        "unexpected empty client_id error: {body}"
    );

    let other_rule = broker
        .create_forward_rule("spb-other-rule", "spBv1.0/other/#", "spb-e2e")
        .await;
    broker
        .publish(
            "spb-other-pub",
            &format!("spBv1.0/other/NDATA/{}", env.node_id),
            &spb_doc(1_726_145_890_001, 2, "Temperature", 10.0),
            1,
        )
        .await;
    let (_, _, failed) = broker.wait_for_action_failures(&other_rule, 1, POLL).await;
    assert!(failed >= 1, "outside-prefix publish increments failed");
    tokio::time::sleep(QUIET).await;
    assert_eq!(sub.count(), 1, "outside-prefix publish must not forward");

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "spb-wild-prefix",
                "kind": "sparkplug_b",
                "config": {
                    "mqtt_url": env.mqtt_url,
                    "topic_prefix": "spBv1.0/+/x"
                }
            }),
        )
        .await;
    assert_eq!(status, 400, "wildcard prefix rejected: {body}");
    assert!(
        error_text(&body).contains("sparkplug topic_prefix must be concrete: \"spBv1.0/+/x\""),
        "unexpected wildcard prefix error: {body}"
    );

    broker.finish().await;
}

/// Case 2: enterprise tier gate validation and default.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_tier_through_broker() {
    let env = SparkplugEnv::from_env();
    let broker = TestBroker::start("").await;

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "spb-tier-community",
                "kind": "sparkplug_b",
                "config": { "tier": "community", "mqtt_url": env.mqtt_url }
            }),
        )
        .await;
    assert_eq!(status, 400, "community tier rejected: {body}");
    assert!(
        error_text(&body).contains(
            "sparkplug_b requires the enterprise tier (got \"community\"); see INDRA_ENTERPRISE_LICENSE"
        ),
        "unexpected tier error: {body}"
    );

    broker
        .create_connector(
            "spb-tier-enterprise",
            "sparkplug_b",
            json!({ "tier": "enterprise", "mqtt_url": env.mqtt_url }),
        )
        .await;
    broker
        .create_connector(
            "spb-tier-default",
            "sparkplug_b",
            json!({ "mqtt_url": env.mqtt_url }),
        )
        .await;

    broker.finish().await;
}

/// Case 3: batch_size validation and size-based batch flush.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_batch_size_through_broker() {
    let env = SparkplugEnv::from_env();
    let sub = SparkplugSubscriber::connect(&env.mqtt_url, "batch").await;
    let broker = TestBroker::start("").await;

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "spb-batch-zero",
                "kind": "sparkplug_b",
                "config": { "mqtt_url": env.mqtt_url, "batch_size": 0 }
            }),
        )
        .await;
    assert_eq!(status, 400, "batch_size=0 rejected: {body}");
    assert!(
        error_text(&body).contains("sparkplug batch_size must be >= 1"),
        "unexpected batch_size error: {body}"
    );

    let mut config = base_config(&env, "ce2-spb-batch");
    config["batch_size"] = json!(BATCH_RECORDS);
    config["linger_ms"] = json!(LONG_LINGER_MS);
    broker
        .create_connector("spb-batch", "sparkplug_b", config)
        .await;
    broker
        .create_forward_rule(
            "spb-batch-rule",
            &format!("{}/#", env.topic_prefix()),
            "spb-batch",
        )
        .await;

    let topic = env.ndata_topic();
    for seq in 0..(BATCH_RECORDS - 1) {
        broker
            .publish(
                "spb-batch-pub",
                &topic,
                &spb_doc(
                    1_726_145_891_000 + seq as u64,
                    seq as u64,
                    "BatchVal",
                    seq as f64,
                ),
                1,
            )
            .await;
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(sub.count(), 0, "partial batch must not flush early");

    broker
        .publish(
            "spb-batch-pub-last",
            &topic,
            &spb_doc(1_726_145_891_009, 9, "BatchVal", 9.0),
            1,
        )
        .await;
    sub.wait_for_count(BATCH_RECORDS, POLL).await;

    broker.finish().await;
}

/// Case 4: linger_ms flushes stale buffered rows on the next publish.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_linger_through_broker() {
    let env = SparkplugEnv::from_env();
    let sub = SparkplugSubscriber::connect(&env.mqtt_url, "linger").await;
    let broker = TestBroker::start("").await;

    let mut config = base_config(&env, "ce2-spb-linger");
    config["batch_size"] = json!(100);
    config["linger_ms"] = json!(LINGER_MS);
    broker
        .create_connector("spb-linger", "sparkplug_b", config)
        .await;
    broker
        .create_forward_rule(
            "spb-linger-rule",
            &format!("{}/#", env.topic_prefix()),
            "spb-linger",
        )
        .await;

    let topic = env.ndata_topic();
    broker
        .publish(
            "spb-linger-a",
            &topic,
            &spb_doc(1_726_145_892_001, 1, "Linger", 1.0),
            1,
        )
        .await;
    broker
        .publish(
            "spb-linger-b",
            &topic,
            &spb_doc(1_726_145_892_002, 2, "Linger", 2.0),
            1,
        )
        .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(sub.count(), 0, "sink has no background timer flush");

    broker
        .publish(
            "spb-linger-c",
            &topic,
            &spb_doc(1_726_145_892_003, 3, "Linger", 3.0),
            1,
        )
        .await;
    sub.wait_for_count(3, POLL).await;

    broker.finish().await;
}

/// Case 5: timeout_ms is accepted and stored (known limit: sink does not apply it).
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_timeout_through_broker() {
    let env = SparkplugEnv::from_env();
    let broker = TestBroker::start("").await;

    let mut config = base_config(&env, "ce2-spb-timeout-v1");
    config["timeout_ms"] = json!(API_TIMEOUT_MS);
    broker
        .create_connector("spb-timeout-v1", "sparkplug_b", config)
        .await;

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "spb-timeout-v5",
                "type": "sparkplug_b",
                "mqtt_url": env.mqtt_url,
                "client_id": "ce2-spb-timeout-v5",
                "timeout_ms": API_TIMEOUT_MS,
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 create with timeout_ms answers 201: {body}");

    let (list_status, listed) = broker
        .api(reqwest::Method::GET, "/api/v1/connectors", Value::Null)
        .await;
    assert_eq!(list_status, 200, "list v5 connectors: {listed}");
    let stored = listed
        .as_array()
        .expect("v5 connectors array")
        .iter()
        .find(|item| item["id"] == "spb-timeout-v5" || item["name"] == "spb-timeout-v5")
        .expect("spb-timeout-v5 stored");
    assert_eq!(stored["timeout_ms"], API_TIMEOUT_MS);

    broker.finish().await;
}

/// Case 6: mqtts:// TLS endpoint is rejected cleanly when TLS transport is disabled.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_tls_through_broker() {
    let _env = SparkplugEnv::from_env();
    let broker = TestBroker::start("").await;

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "spb-tls",
                "kind": "sparkplug_b",
                "config": { "mqtt_url": "mqtts://127.0.0.1:8883" }
            }),
        )
        .await;
    assert_eq!(status, 400, "mqtts:// rejected: {body}");
    assert!(
        error_text(&body).contains(
            "sparkplug mqtts TLS transport not enabled in this build; use mqtt:// or terminate TLS in a sidecar proxy"
        ),
        "unexpected tls error: {body}"
    );

    broker.finish().await;
}

/// Case 7: max_aliases validation, alias assignment, cap failure, and alias reuse.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_max_aliases_through_broker() {
    let env = SparkplugEnv::from_env();
    let sub = SparkplugSubscriber::connect(&env.mqtt_url, "aliases").await;
    let broker = TestBroker::start("").await;

    let (status, body) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/direct/connectors",
            json!({
                "id": "spb-alias-zero",
                "kind": "sparkplug_b",
                "config": { "mqtt_url": env.mqtt_url, "max_aliases": 0 }
            }),
        )
        .await;
    assert_eq!(status, 400, "max_aliases=0 rejected: {body}");
    assert!(
        error_text(&body).contains("sparkplug max_aliases must be >= 1"),
        "unexpected max_aliases error: {body}"
    );

    let mut config = base_config(&env, "ce2-spb-alias");
    config["max_aliases"] = json!(2);
    broker
        .create_connector("spb-alias", "sparkplug_b", config)
        .await;
    let rule_id = broker
        .create_forward_rule(
            "spb-alias-rule",
            &format!("{}/#", env.topic_prefix()),
            "spb-alias",
        )
        .await;

    let topic = env.ndata_topic();
    broker
        .publish(
            "spb-alias-1",
            &topic,
            &spb_doc(1_726_145_893_001, 1, "m1", 1.0),
            1,
        )
        .await;
    sub.wait_for_count(1, POLL).await;
    assert_eq!(sub.frames()[0].payload.metrics[0].alias, Some(1));

    broker
        .publish(
            "spb-alias-2",
            &topic,
            &spb_doc(1_726_145_893_002, 2, "m2", 2.0),
            1,
        )
        .await;
    sub.wait_for_count(2, POLL).await;
    assert_eq!(sub.frames()[1].payload.metrics[0].alias, Some(2));

    broker
        .publish(
            "spb-alias-3",
            &topic,
            &spb_doc(1_726_145_893_003, 3, "m3", 3.0),
            1,
        )
        .await;
    let (_, _, failed) = broker.wait_for_action_failures(&rule_id, 1, POLL).await;
    assert!(
        failed >= 1,
        "alias cap failure increments rule failed counter"
    );
    tokio::time::sleep(QUIET).await;
    assert_eq!(sub.count(), 2, "rejected metric m3 must not forward");

    broker
        .publish(
            "spb-alias-4",
            &topic,
            &spb_doc(1_726_145_893_004, 4, "m1", 4.0),
            1,
        )
        .await;
    sub.wait_for_count(3, POLL).await;
    let last = &sub.frames()[2];
    assert_eq!(last.payload.metrics[0].name.as_deref(), Some("m1"));
    assert_eq!(last.payload.metrics[0].alias, Some(1));

    broker.finish().await;
}

/// Case 8: duplicate connector id returns 400 ALREADY_EXISTS.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_duplicate_id_through_broker() {
    let env = SparkplugEnv::from_env();
    let broker = TestBroker::start("").await;

    let body = json!({
        "name": "spb-dup",
        "type": "sparkplug_b",
        "mqtt_url": env.mqtt_url,
        "client_id": "ce2-spb-dup",
    });
    let (first_status, first_answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body.clone())
        .await;
    assert_eq!(
        first_status, 201,
        "first create answers 201: {first_answer}"
    );

    let (dup_status, dup_answer) = broker
        .api(reqwest::Method::POST, "/api/v1/connectors", body)
        .await;
    assert_eq!(
        dup_status, 400,
        "duplicate create answers 400: {dup_answer}"
    );
    assert_eq!(
        dup_answer.get("code").and_then(|c| c.as_str()),
        Some("ALREADY_EXISTS"),
        "duplicate returns ALREADY_EXISTS: {dup_answer}"
    );

    broker.finish().await;
}

/// Case 9: unmatched topic forwards zero messages.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_unmatched_topic_through_broker() {
    let env = SparkplugEnv::from_env();
    let sub = SparkplugSubscriber::connect(&env.mqtt_url, "unmatched").await;
    let broker = TestBroker::start("").await;

    broker
        .create_connector(
            "spb-unmatched",
            "sparkplug_b",
            base_config(&env, "ce2-spb-unmatched"),
        )
        .await;
    broker
        .create_forward_rule(
            "spb-unmatched-rule",
            &format!("{}/#", env.topic_prefix()),
            "spb-unmatched",
        )
        .await;

    broker
        .publish(
            "spb-unmatched-pub",
            "unmatched/test/topic",
            &spb_doc(1_726_145_894_001, 1, "Temp", 20.0),
            1,
        )
        .await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(sub.count(), 0, "unmatched topic must not forward");

    broker.finish().await;
}

/// Case 10: v5 connector, action, and rule survive an orderly broker restart.
#[tokio::test]
#[ignore = "needs a real server (see SPARKPLUG_* env)"]
async fn sparkplug_b_restart_through_broker() {
    let env = SparkplugEnv::from_env();
    let sub = SparkplugSubscriber::connect(&env.mqtt_url, "restart").await;
    let mut broker = TestBroker::start("").await;
    let prefix = env.topic_prefix();

    let (status, answer) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/connectors",
            json!({
                "name": "ce2-spb-restart",
                "type": "sparkplug_b",
                "mqtt_url": env.mqtt_url,
                "client_id": "ce2-spb-restart",
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 connector create: {answer}");

    let (status, answer) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/actions",
            json!({
                "name": "ce2-spb-restart-act",
                "type": "sparkplug_b",
                "connector": "ce2-spb-restart",
                "parameters": { "topic_prefix": prefix },
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 action create: {answer}");

    let (status, answer) = broker
        .api(
            reqwest::Method::POST,
            "/api/v1/rules",
            json!({
                "id": "ce2-spb-restart-rule",
                "name": "ce2-spb-restart-rule",
                "sql": format!("SELECT * FROM \"{prefix}/#\""),
                "actions": ["ce2-spb-restart-act"],
            }),
        )
        .await;
    assert_eq!(status, 201, "v5 rule create: {answer}");

    let topic = env.ndata_topic();
    broker
        .publish(
            "spb-restart-1",
            &topic,
            &spb_doc(1_726_145_895_001, 1, "Temp", 21.0),
            1,
        )
        .await;
    sub.wait_for_count(1, POLL).await;
    assert_eq!(sub.frames()[0].payload.seq, Some(1));

    broker.stop_and_restart_orderly().await;

    broker
        .publish(
            "spb-restart-2",
            &topic,
            &spb_doc(1_726_145_895_002, 2, "Temp", 22.0),
            1,
        )
        .await;
    sub.wait_for_count(2, RESTART_POLL).await;
    assert_eq!(sub.frames()[1].payload.seq, Some(2));

    broker.finish().await;
}
