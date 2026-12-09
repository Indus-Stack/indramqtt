//! Rule-engine action error isolation, execution, and concurrency tests.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{
    parse_function_action, BackpressurePolicy, BrokerSink, Rule, RuleAction, RuleEngine,
    RuleEngineError,
};
use bytes::Bytes;
use serde_json::{json, Value};

/// Wait bound (seconds) for async flushes and parallel tasks; keeps CI bounded.
const WAIT_TIMEOUT_SECS: u64 = 15;
/// Polling interval (ms) while waiting for async counters; avoids busy spin.
const POLL_INTERVAL_MS: u64 = 20;
/// Total messages for the many-clients test (100 clients * 10 messages).
const MANY_CLIENTS_TOTAL: usize = 1_000;
/// Distinct client count for the many-clients test.
const MANY_CLIENTS_COUNT: usize = 100;
/// Concurrent producer count for the delayed parallel dispatch test.
const PRODUCER_TASKS: usize = 4;
/// Messages per producer task (4 * 50 = 200 delayed dispatches).
const MESSAGES_PER_PRODUCER: usize = 50;
/// Distinct client count for the delayed parallel test (10 messages each).
const PARALLEL_CLIENTS: usize = 20;
/// Artificial per-send delay (ms) to force overlap across concurrent producers.
const SINK_DELAY_MS: u64 = 1;
/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;

#[derive(Clone, Copy)]
enum FailMode {
    Never,
    FirstOnly,
}

struct TestBrokerSink {
    fail_first: bool,
    yield_before_fail: bool,
    calls: AtomicUsize,
    published: Mutex<Vec<(String, Value)>>,
}

impl TestBrokerSink {
    fn recording() -> Self {
        Self::new(false, false)
    }

    fn new(fail_first: bool, yield_before_fail: bool) -> Self {
        Self {
            fail_first,
            yield_before_fail,
            calls: AtomicUsize::new(0),
            published: Mutex::new(Vec::new()),
        }
    }

    fn rows(&self) -> Vec<(String, Value)> {
        self.published.lock().expect("broker sink lock").clone()
    }
}

#[async_trait]
impl BrokerSink for TestBrokerSink {
    async fn publish(
        &self,
        topic: Topic,
        payload: Bytes,
        _qos: QoS,
        _retain: bool,
    ) -> Result<(), RuleEngineError> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_first && idx == 0 {
            if self.yield_before_fail {
                tokio::task::yield_now().await;
            }
            return Err(RuleEngineError::Execution("injected failure".to_string()));
        }
        let val: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
        let entry = (topic.as_str().to_string(), val);
        self.published.lock().expect("broker sink lock").push(entry);
        Ok(())
    }
}

struct TestConnector {
    fail_mode: FailMode,
    delay: Option<Duration>,
    calls: AtomicUsize,
    events: Mutex<Vec<(String, Value)>>,
}

impl TestConnector {
    fn recording() -> Self {
        Self::new(FailMode::Never, None)
    }

    fn new(fail_mode: FailMode, delay: Option<Duration>) -> Self {
        Self {
            fail_mode,
            delay,
            calls: AtomicUsize::new(0),
            events: Mutex::new(Vec::new()),
        }
    }

    fn rows(&self) -> Vec<(String, Value)> {
        self.events.lock().expect("connector lock").clone()
    }
}

#[async_trait]
impl Sink for TestConnector {
    async fn send(&self, topic: &Topic, payload: &Bytes, _qos: QoS) -> Result<(), ConnectorError> {
        if let Some(delay) = self.delay {
            tokio::time::sleep(delay).await;
        }
        let idx = self.calls.fetch_add(1, Ordering::SeqCst);
        if matches!(self.fail_mode, FailMode::FirstOnly) && idx == 0 {
            return Err(ConnectorError::Dispatch("first send failed".to_string()));
        }
        let val: Value = serde_json::from_slice(payload).unwrap_or(Value::Null);
        let entry = (topic.as_str().to_string(), val);
        self.events.lock().expect("connector lock").push(entry);
        Ok(())
    }

    fn kind(&self) -> &'static str {
        "test"
    }
}

fn new_engine() -> RuleEngine {
    RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest)
}

fn republish(topic: &str) -> RuleAction {
    RuleAction::Republish {
        topic: Topic::new(topic).expect("republish topic"),
        qos: QoS::AtMostOnce,
    }
}

fn forward(connector_id: &str) -> RuleAction {
    RuleAction::ForwardConnector {
        connector_id: connector_id.to_string(),
    }
}

fn count_window_rule(engine: &RuleEngine, name: &str, actions: Vec<RuleAction>) -> Rule {
    let sql = r#"SELECT avg(temperature) AS avg_temp FROM "sensors/+" GROUP BY COUNTWINDOW(1)"#
        .to_string();
    let filter = TopicFilter::new("sensors/+").expect("sensor filter");
    engine
        .create_rule(name.to_string(), filter, Some(sql), true, actions)
        .expect("window rule creates")
}

fn inline_temp_rule(engine: &RuleEngine, name: &str, actions: Vec<RuleAction>) -> Rule {
    let sql = r#"SELECT temperature FROM "sensors/+""#.to_string();
    let filter = TopicFilter::new("sensors/+").expect("sensor filter");
    engine
        .create_rule(name.to_string(), filter, Some(sql), true, actions)
        .expect("inline temp rule creates")
}

fn clients_rule(engine: &RuleEngine, name: &str, connector_id: &str) -> Rule {
    let sql = r#"SELECT client, seq FROM "clients/+/data""#.to_string();
    let filter = TopicFilter::new("clients/+/data").expect("clients filter");
    engine
        .create_rule(
            name.to_string(),
            filter,
            Some(sql),
            true,
            vec![forward(connector_id)],
        )
        .expect("clients rule creates")
}

async fn send_temp(engine: &RuleEngine, sink: &Arc<dyn BrokerSink>, topic: &str, temp: f64) {
    let t = Topic::new(topic).expect("sensor topic");
    let body = Bytes::from(json!({ "temperature": temp }).to_string());
    engine
        .dispatch_ingress(&t, &body, QoS::AtMostOnce, sink)
        .await;
}

async fn wait_actions_total(engine: &RuleEngine, rule_id: &str, expected: u64, label: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(WAIT_TIMEOUT_SECS);
    loop {
        let count = engine
            .get_rule(rule_id)
            .expect("rule exists")
            .actions_total_cnt
            .load(Ordering::Relaxed);
        if count >= expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{label}: timed out waiting for actions_total_cnt >= {expected}, got {count}"
        );
        tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)).await;
    }
}

fn assert_action_counts(engine: &RuleEngine, id: &str, total: u64, ok: u64, fail: u64) {
    let r = engine.get_rule(id).expect("rule stored");
    assert_eq!(r.actions_total_cnt.load(Ordering::Relaxed), total);
    assert_eq!(r.actions_success_cnt.load(Ordering::Relaxed), ok);
    assert_eq!(r.actions_failed_cnt.load(Ordering::Relaxed), fail);
}

fn assert_per_client_counts(rows: Vec<(String, Value)>, clients: usize, total: usize) {
    assert_eq!(rows.len(), total);
    let mut counts: HashMap<String, usize> = HashMap::new();
    for (_, val) in rows {
        let cid = val["client"].as_str().expect("client present").to_string();
        *counts.entry(cid).or_insert(0) += 1;
    }
    assert_eq!(counts.len(), clients);
    let expected = total / clients;
    for idx in 0..clients {
        let key = format!("c{idx}");
        assert_eq!(counts.get(&key).copied(), Some(expected), "client {key}");
    }
}

// Action dispatch error resilience: async windowed and inline stateless paths.

#[tokio::test]
async fn tr_099_async_republish_error_queue_continues() {
    let engine = new_engine();
    let sink = Arc::new(TestBrokerSink::new(true, false));
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let rule = count_window_rule(
        &engine,
        "async-republish-recover",
        vec![republish("out/async_republish")],
    );

    send_temp(&engine, &sink_obj, "sensors/s1", 10.0).await;
    send_temp(&engine, &sink_obj, "sensors/s1", 25.0).await;
    wait_actions_total(&engine, &rule.id, 2, "async_republish_error").await;

    assert_action_counts(&engine, &rule.id, 2, 1, 1);
    let rows = sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/async_republish");
    assert_eq!(rows[0].1["avg_temp"], json!(25.0));
}

#[tokio::test]
async fn tr_099_async_connector_error_queue_continues() {
    let engine = new_engine();
    let connector = Arc::new(TestConnector::new(FailMode::FirstOnly, None));
    engine
        .connectors()
        .register("async-flaky", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());
    engine.set_broker_sink(sink_obj.clone());

    let rule = count_window_rule(
        &engine,
        "async-connector-recover",
        vec![forward("async-flaky")],
    );

    send_temp(&engine, &sink_obj, "sensors/s2", 11.0).await;
    send_temp(&engine, &sink_obj, "sensors/s2", 22.0).await;
    wait_actions_total(&engine, &rule.id, 2, "async_connector_error").await;

    assert_action_counts(&engine, &rule.id, 2, 1, 1);
    let rows = connector.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "sensors/s2");
    assert_eq!(rows[0].1["avg_temp"], json!(22.0));
}

#[tokio::test]
async fn tr_099_async_republish_fn_error_queue_continues() {
    let engine = new_engine();
    let sink = Arc::new(TestBrokerSink::new(true, true));
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let args = json!({ "topic": "out/async_fn" });
    let action = parse_function_action("republish", Some(&args)).expect("republish fn parses");
    let rule = count_window_rule(&engine, "async-fn-recover", vec![action]);

    send_temp(&engine, &sink_obj, "sensors/s3", 15.0).await;
    send_temp(&engine, &sink_obj, "sensors/s3", 35.0).await;
    wait_actions_total(&engine, &rule.id, 2, "async_republish_fn_error").await;

    assert_action_counts(&engine, &rule.id, 2, 1, 1);
    let rows = sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/async_fn");
    assert_eq!(rows[0].1["avg_temp"], json!(35.0));
}

#[tokio::test]
async fn tr_099_inline_republish_error_continues() {
    let engine = new_engine();
    let sink = Arc::new(TestBrokerSink::new(true, false));
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let rule = inline_temp_rule(
        &engine,
        "inline-republish-recover",
        vec![republish("out/inline_republish")],
    );

    send_temp(&engine, &sink_obj, "sensors/s4", 10.0).await;
    send_temp(&engine, &sink_obj, "sensors/s4", 30.0).await;

    assert_action_counts(&engine, &rule.id, 2, 1, 1);
    let rows = sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/inline_republish");
    assert_eq!(rows[0].1["temperature"], json!(30.0));
}

#[tokio::test]
async fn tr_099_inline_connector_error_continues() {
    let engine = new_engine();
    let connector = Arc::new(TestConnector::new(FailMode::FirstOnly, None));
    engine
        .connectors()
        .register("inline-flaky", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());
    let rule = inline_temp_rule(
        &engine,
        "inline-connector-recover",
        vec![forward("inline-flaky")],
    );

    send_temp(&engine, &sink_obj, "sensors/s5", 12.0).await;
    send_temp(&engine, &sink_obj, "sensors/s5", 44.0).await;

    assert_action_counts(&engine, &rule.id, 2, 1, 1);
    let rows = connector.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "sensors/s5");
    assert_eq!(rows[0].1["temperature"], json!(44.0));
}

// Action dispatch execution: async/inline actions, many clients, concurrency.

#[tokio::test]
async fn tr_099_async_transform_republish_executes() {
    let engine = new_engine();
    let sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let rule = count_window_rule(&engine, "async-inout", vec![republish("out/async_inout")]);

    send_temp(&engine, &sink_obj, "sensors/dev1", 42.0).await;
    wait_actions_total(&engine, &rule.id, 1, "async_transform_republish").await;

    assert_action_counts(&engine, &rule.id, 1, 1, 0);
    let rows = sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/async_inout");
    assert_eq!(rows[0].1["avg_temp"], json!(42.0));
}

#[tokio::test]
async fn tr_099_async_connector_forward_executes() {
    let engine = new_engine();
    let connector = Arc::new(TestConnector::recording());
    engine.connectors().register("async-out", connector.clone());
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let rule = count_window_rule(&engine, "async-out-rule", vec![forward("async-out")]);

    send_temp(&engine, &sink_obj, "sensors/dev2", 19.5).await;
    wait_actions_total(&engine, &rule.id, 1, "async_connector_forward").await;

    assert_action_counts(&engine, &rule.id, 1, 1, 0);
    assert!(broker_sink.rows().is_empty());
    let rows = connector.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "sensors/dev2");
    assert_eq!(rows[0].1["avg_temp"], json!(19.5));
}

#[tokio::test]
async fn tr_099_inline_consume_only_action_executes() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let rule = engine
        .create_rule(
            "inline-consume".to_string(),
            TopicFilter::new("in/+").expect("input filter"),
            Some(r#"SELECT value FROM "in/+""#.to_string()),
            true,
            vec![RuleAction::Console, RuleAction::Log],
        )
        .expect("inline consume rule creates");

    let topic = Topic::new("in/c1").expect("input topic");
    let body = Bytes::from_static(br#"{"value": 7}"#);
    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;

    assert_eq!(matched, 1);
    let state = engine.get_rule(&rule.id).expect("rule stored");
    assert_eq!(state.matched_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(state.passed_cnt.load(Ordering::Relaxed), 1);
    assert_action_counts(&engine, &rule.id, 2, 2, 0);
    assert!(broker_sink.rows().is_empty());
}

#[tokio::test]
async fn tr_099_inline_transform_republish_executes() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let rule = engine
        .create_rule(
            "inline-inout".to_string(),
            TopicFilter::new("in/+").expect("input filter"),
            Some(r#"SELECT client, value FROM "in/+" WHERE value > 0"#.to_string()),
            true,
            vec![republish("out/inline_inout")],
        )
        .expect("inline inout rule creates");

    let topic = Topic::new("in/c1").expect("input topic");
    let body = Bytes::from_static(br#"{"client": "c1", "value": 99, "extra": "drop"}"#);
    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;

    assert_eq!(matched, 1);
    assert_action_counts(&engine, &rule.id, 1, 1, 0);
    let rows = broker_sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/inline_inout");
    assert_eq!(rows[0].1, json!({ "client": "c1", "value": 99 }));
}

#[tokio::test]
async fn tr_099_many_clients_action_dispatch_all_execute() {
    let engine = new_engine();
    let connector = Arc::new(TestConnector::recording());
    engine
        .connectors()
        .register("many-clients", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());
    let rule = clients_rule(&engine, "many-clients-rule", "many-clients");

    for seq in 0..MANY_CLIENTS_TOTAL {
        let cid = seq % MANY_CLIENTS_COUNT;
        let topic = Topic::new(format!("clients/c{cid}/data")).expect("client topic");
        let payload = Bytes::from(format!(r#"{{"client":"c{cid}","seq":{seq}}}"#));
        let matched = engine
            .dispatch_ingress(&topic, &payload, QoS::AtMostOnce, &sink_obj)
            .await;
        assert_eq!(matched, 1);
    }

    let state = engine.get_rule(&rule.id).expect("rule stored");
    let expected = MANY_CLIENTS_TOTAL as u64;
    assert_eq!(state.matched_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(state.passed_cnt.load(Ordering::Relaxed), expected);
    assert_action_counts(&engine, &rule.id, expected, expected, 0);
    assert_per_client_counts(connector.rows(), MANY_CLIENTS_COUNT, MANY_CLIENTS_TOTAL);
}

#[tokio::test]
async fn tr_099_parallel_producers_delayed_action_dispatch() {
    let engine = Arc::new(new_engine());
    let delay = Duration::from_millis(SINK_DELAY_MS);
    let connector = Arc::new(TestConnector::new(FailMode::Never, Some(delay)));
    engine
        .connectors()
        .register("parallel-delayed", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());
    let rule = clients_rule(&engine, "parallel-delayed-rule", "parallel-delayed");

    let mut handles = Vec::with_capacity(PRODUCER_TASKS);
    for producer in 0..PRODUCER_TASKS {
        let engine_ref = Arc::clone(&engine);
        let sink_ref = Arc::clone(&sink_obj);
        handles.push(tokio::spawn(async move {
            let start = producer * MESSAGES_PER_PRODUCER;
            for seq in start..(start + MESSAGES_PER_PRODUCER) {
                let cid = seq % PARALLEL_CLIENTS;
                let topic = Topic::new(format!("clients/c{cid}/data")).expect("client topic");
                let payload = Bytes::from(format!(r#"{{"client":"c{cid}","seq":{seq}}}"#));
                let matched = engine_ref
                    .dispatch_ingress(&topic, &payload, QoS::AtMostOnce, &sink_ref)
                    .await;
                assert_eq!(matched, 1);
            }
        }));
    }

    tokio::time::timeout(Duration::from_secs(WAIT_TIMEOUT_SECS), async {
        for handle in handles {
            handle.await.expect("producer task succeeds");
        }
    })
    .await
    .expect("parallel_producers_delayed_action_dispatch timed out");

    let total = PRODUCER_TASKS * MESSAGES_PER_PRODUCER;
    let state = engine.get_rule(&rule.id).expect("rule stored");
    assert_eq!(state.matched_cnt.load(Ordering::Relaxed), total as u64);
    assert_eq!(state.passed_cnt.load(Ordering::Relaxed), total as u64);
    assert_action_counts(&engine, &rule.id, total as u64, total as u64, 0);
    assert_per_client_counts(connector.rows(), PARALLEL_CLIENTS, total);
}
