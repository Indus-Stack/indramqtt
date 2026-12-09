//! Multi-client rule-engine action dispatch, date SQL function, and template
//! rendering tests.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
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
use chrono::{DateTime, Utc};
use serde_json::{json, Value};

/// Wait bound (seconds) for async flushes and parallel tasks; keeps CI bounded.
const WAIT_TIMEOUT_SECS: u64 = 15;
/// Polling interval (ms) while waiting for async counters; avoids busy spin.
const POLL_INTERVAL_MS: u64 = 20;
/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// Total messages for single-producer and parallel non-delayed runs.
const MANY_CLIENTS_TOTAL: usize = 1_000;
/// Distinct client count for 1,000-message runs (10 messages per client).
const MANY_CLIENTS_COUNT: usize = 100;
/// Concurrent producer tasks for parallel dispatch tests.
const PRODUCER_TASKS: usize = 4;
/// Messages per producer for non-delayed parallel runs (4 * 250 = 1,000).
const NON_DELAYED_PER_PRODUCER: usize = 250;
/// Messages per producer for delayed parallel runs (4 * 50 = 200).
const DELAYED_PER_PRODUCER: usize = 50;
/// Distinct client count for delayed parallel runs (10 messages per client).
const DELAYED_CLIENTS_COUNT: usize = 20;
/// Artificial per-send delay (ms) to force overlap across concurrent producers.
const SINK_DELAY_MS: u64 = 1;
/// Wall-clock margin (seconds) around `mongo_date()` assertions to tolerate CI scheduling jitter.
const MONGO_DATE_WINDOW_MARGIN_SECS: i64 = 5;

struct TestBrokerSink {
    delay: Option<Duration>,
    published: Mutex<Vec<(String, Bytes)>>,
}

impl TestBrokerSink {
    fn recording() -> Self {
        Self {
            delay: None,
            published: Mutex::new(Vec::new()),
        }
    }

    fn delayed(delay: Duration) -> Self {
        Self {
            delay: Some(delay),
            published: Mutex::new(Vec::new()),
        }
    }

    fn rows_raw(&self) -> Vec<(String, Bytes)> {
        self.published.lock().expect("broker sink lock").clone()
    }

    fn rows_json(&self) -> Vec<(String, Value)> {
        self.rows_raw()
            .into_iter()
            .map(|(topic, bytes)| {
                let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                (topic, val)
            })
            .collect()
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
        if let Some(delay) = self.delay {
            tokio::time::sleep(delay).await;
        }
        let entry = (topic.as_str().to_string(), payload);
        self.published.lock().expect("broker sink lock").push(entry);
        Ok(())
    }
}

struct TestConnector {
    delay: Option<Duration>,
    events: Mutex<Vec<(String, Value)>>,
}

impl TestConnector {
    fn recording() -> Self {
        Self {
            delay: None,
            events: Mutex::new(Vec::new()),
        }
    }

    fn delayed(delay: Duration) -> Self {
        Self {
            delay: Some(delay),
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

fn inline_clients_rule(engine: &RuleEngine, name: &str, actions: Vec<RuleAction>) -> Rule {
    let sql = r#"SELECT client, seq FROM "clients/+/data" WHERE seq >= 0"#.to_string();
    let filter = TopicFilter::new("clients/+/data").expect("clients filter");
    engine
        .create_rule(name.to_string(), filter, Some(sql), true, actions)
        .expect("inline clients rule creates")
}

fn async_clients_rule(engine: &RuleEngine, name: &str, actions: Vec<RuleAction>) -> Rule {
    let sql =
        r#"SELECT client, avg(seq) AS avg_seq FROM "clients/+/data" GROUP BY client, COUNTWINDOW(1)"#
            .to_string();
    let filter = TopicFilter::new("clients/+/data").expect("clients filter");
    engine
        .create_rule(name.to_string(), filter, Some(sql), true, actions)
        .expect("async clients rule creates")
}

async fn dispatch_client_range(
    engine: &RuleEngine,
    sink: &Arc<dyn BrokerSink>,
    start: usize,
    count: usize,
    clients: usize,
) {
    for seq in start..(start + count) {
        let cid = seq % clients;
        let topic = Topic::new(format!("clients/c{cid}/data")).expect("client topic");
        let payload = Bytes::from(format!(
            r#"{{"client":"c{cid}","seq":{seq},"extra":"drop"}}"#
        ));
        let matched = engine
            .dispatch_ingress(&topic, &payload, QoS::AtMostOnce, sink)
            .await;
        assert_eq!(matched, 1);
    }
}

async fn run_parallel_producers(
    engine: &Arc<RuleEngine>,
    sink: &Arc<dyn BrokerSink>,
    per_producer: usize,
    clients: usize,
    label: &str,
) {
    let mut handles = Vec::with_capacity(PRODUCER_TASKS);
    for producer in 0..PRODUCER_TASKS {
        let engine_ref = Arc::clone(engine);
        let sink_ref = Arc::clone(sink);
        handles.push(tokio::spawn(async move {
            let start = producer * per_producer;
            dispatch_client_range(&engine_ref, &sink_ref, start, per_producer, clients).await;
        }));
    }
    tokio::time::timeout(Duration::from_secs(WAIT_TIMEOUT_SECS), async {
        for handle in handles {
            handle.await.expect("producer task succeeds");
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{label}: producer tasks timed out"));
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

fn assert_rule_and_action_counts(engine: &RuleEngine, id: &str, expected: u64) {
    let r = engine.get_rule(id).expect("rule stored");
    assert_eq!(r.matched_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(r.passed_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(r.actions_total_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(r.actions_success_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(r.actions_failed_cnt.load(Ordering::Relaxed), 0);
}

fn assert_client_deliveries(
    rows: Vec<(String, Value)>,
    expected_topic: Option<&str>,
    seq_field: &str,
    clients: usize,
    total: usize,
) {
    assert_eq!(rows.len(), total);
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut seen_seqs: HashSet<usize> = HashSet::with_capacity(total);
    for (topic, val) in rows {
        if let Some(want_topic) = expected_topic {
            assert_eq!(topic, want_topic);
        }
        assert!(
            val.get("extra").is_none(),
            "unprojected input field must be dropped"
        );
        let cid = val["client"].as_str().expect("client present").to_string();
        let seq_num = val[seq_field]
            .as_u64()
            .or_else(|| val[seq_field].as_f64().map(|f| f.round() as u64))
            .expect("seq present") as usize;
        assert_eq!(cid, format!("c{}", seq_num % clients));
        assert!(
            seen_seqs.insert(seq_num),
            "duplicate seq {seq_num} delivered"
        );
        *counts.entry(cid).or_insert(0) += 1;
    }
    assert_eq!(seen_seqs.len(), total);
    assert_eq!(counts.len(), clients);
    let per_client = total / clients;
    for idx in 0..clients {
        let key = format!("c{idx}");
        assert_eq!(counts.get(&key).copied(), Some(per_client), "client {key}");
    }
}

// Multi-client async transform-and-republish dispatch (rows 1-3).

#[tokio::test]
async fn tr_100_async_inout_many_clients_all_execute() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let rule = async_clients_rule(
        &engine,
        "async-inout-many",
        vec![republish("out/async_inout_many")],
    );

    dispatch_client_range(
        &engine,
        &sink_obj,
        0,
        MANY_CLIENTS_TOTAL,
        MANY_CLIENTS_COUNT,
    )
    .await;
    let total = MANY_CLIENTS_TOTAL as u64;
    wait_actions_total(&engine, &rule.id, total, "async_inout_many_clients").await;

    assert_rule_and_action_counts(&engine, &rule.id, total);
    assert_client_deliveries(
        broker_sink.rows_json(),
        Some("out/async_inout_many"),
        "avg_seq",
        MANY_CLIENTS_COUNT,
        MANY_CLIENTS_TOTAL,
    );
}

#[tokio::test]
async fn tr_100_async_inout_parallel_producers_all_execute() {
    let engine = Arc::new(new_engine());
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let rule = async_clients_rule(
        &engine,
        "async-inout-parallel",
        vec![republish("out/async_inout_parallel")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        NON_DELAYED_PER_PRODUCER,
        MANY_CLIENTS_COUNT,
        "async_inout_parallel_producers",
    )
    .await;
    let total = PRODUCER_TASKS * NON_DELAYED_PER_PRODUCER;
    wait_actions_total(
        &engine,
        &rule.id,
        total as u64,
        "async_inout_parallel_producers",
    )
    .await;

    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(
        broker_sink.rows_json(),
        Some("out/async_inout_parallel"),
        "avg_seq",
        MANY_CLIENTS_COUNT,
        total,
    );
}

#[tokio::test]
async fn tr_100_async_inout_parallel_producers_delayed_all_execute() {
    let engine = Arc::new(new_engine());
    let broker_sink = Arc::new(TestBrokerSink::delayed(Duration::from_millis(
        SINK_DELAY_MS,
    )));
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let rule = async_clients_rule(
        &engine,
        "async-inout-parallel-delayed",
        vec![republish("out/async_inout_delayed")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        DELAYED_PER_PRODUCER,
        DELAYED_CLIENTS_COUNT,
        "async_inout_parallel_delayed",
    )
    .await;
    let total = PRODUCER_TASKS * DELAYED_PER_PRODUCER;
    wait_actions_total(
        &engine,
        &rule.id,
        total as u64,
        "async_inout_parallel_delayed",
    )
    .await;

    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(
        broker_sink.rows_json(),
        Some("out/async_inout_delayed"),
        "avg_seq",
        DELAYED_CLIENTS_COUNT,
        total,
    );
}

// Multi-client inline transform-and-republish dispatch (rows 4-6).

#[tokio::test]
async fn tr_100_inline_inout_many_clients_all_execute() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let rule = inline_clients_rule(
        &engine,
        "inline-inout-many",
        vec![republish("out/inline_inout_many")],
    );

    dispatch_client_range(
        &engine,
        &sink_obj,
        0,
        MANY_CLIENTS_TOTAL,
        MANY_CLIENTS_COUNT,
    )
    .await;

    assert_rule_and_action_counts(&engine, &rule.id, MANY_CLIENTS_TOTAL as u64);
    assert_client_deliveries(
        broker_sink.rows_json(),
        Some("out/inline_inout_many"),
        "seq",
        MANY_CLIENTS_COUNT,
        MANY_CLIENTS_TOTAL,
    );
}

#[tokio::test]
async fn tr_100_inline_inout_parallel_producers_all_execute() {
    let engine = Arc::new(new_engine());
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let rule = inline_clients_rule(
        &engine,
        "inline-inout-parallel",
        vec![republish("out/inline_inout_parallel")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        NON_DELAYED_PER_PRODUCER,
        MANY_CLIENTS_COUNT,
        "inline_inout_parallel_producers",
    )
    .await;

    let total = PRODUCER_TASKS * NON_DELAYED_PER_PRODUCER;
    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(
        broker_sink.rows_json(),
        Some("out/inline_inout_parallel"),
        "seq",
        MANY_CLIENTS_COUNT,
        total,
    );
}

#[tokio::test]
async fn tr_100_inline_inout_parallel_producers_delayed_all_execute() {
    let engine = Arc::new(new_engine());
    let broker_sink = Arc::new(TestBrokerSink::delayed(Duration::from_millis(
        SINK_DELAY_MS,
    )));
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let rule = inline_clients_rule(
        &engine,
        "inline-inout-parallel-delayed",
        vec![republish("out/inline_inout_delayed")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        DELAYED_PER_PRODUCER,
        DELAYED_CLIENTS_COUNT,
        "inline_inout_parallel_delayed",
    )
    .await;

    let total = PRODUCER_TASKS * DELAYED_PER_PRODUCER;
    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(
        broker_sink.rows_json(),
        Some("out/inline_inout_delayed"),
        "seq",
        DELAYED_CLIENTS_COUNT,
        total,
    );
}

// Multi-client async outbound connector dispatch (rows 7-9).

#[tokio::test]
async fn tr_100_async_out_many_clients_all_execute() {
    let engine = new_engine();
    let connector = Arc::new(TestConnector::recording());
    engine
        .connectors()
        .register("async-out-many", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());
    engine.set_broker_sink(sink_obj.clone());

    let rule = async_clients_rule(
        &engine,
        "async-out-many-rule",
        vec![forward("async-out-many")],
    );

    dispatch_client_range(
        &engine,
        &sink_obj,
        0,
        MANY_CLIENTS_TOTAL,
        MANY_CLIENTS_COUNT,
    )
    .await;
    let total = MANY_CLIENTS_TOTAL as u64;
    wait_actions_total(&engine, &rule.id, total, "async_out_many_clients").await;

    assert_rule_and_action_counts(&engine, &rule.id, total);
    assert_client_deliveries(
        connector.rows(),
        None,
        "avg_seq",
        MANY_CLIENTS_COUNT,
        MANY_CLIENTS_TOTAL,
    );
}

#[tokio::test]
async fn tr_100_async_out_parallel_producers_all_execute() {
    let engine = Arc::new(new_engine());
    let connector = Arc::new(TestConnector::recording());
    engine
        .connectors()
        .register("async-out-parallel", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());
    engine.set_broker_sink(sink_obj.clone());

    let rule = async_clients_rule(
        &engine,
        "async-out-parallel-rule",
        vec![forward("async-out-parallel")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        NON_DELAYED_PER_PRODUCER,
        MANY_CLIENTS_COUNT,
        "async_out_parallel_producers",
    )
    .await;
    let total = PRODUCER_TASKS * NON_DELAYED_PER_PRODUCER;
    wait_actions_total(
        &engine,
        &rule.id,
        total as u64,
        "async_out_parallel_producers",
    )
    .await;

    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(connector.rows(), None, "avg_seq", MANY_CLIENTS_COUNT, total);
}

#[tokio::test]
async fn tr_100_async_out_parallel_producers_delayed_all_execute() {
    let engine = Arc::new(new_engine());
    let connector = Arc::new(TestConnector::delayed(Duration::from_millis(SINK_DELAY_MS)));
    engine
        .connectors()
        .register("async-out-delayed", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());
    engine.set_broker_sink(sink_obj.clone());

    let rule = async_clients_rule(
        &engine,
        "async-out-delayed-rule",
        vec![forward("async-out-delayed")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        DELAYED_PER_PRODUCER,
        DELAYED_CLIENTS_COUNT,
        "async_out_parallel_delayed",
    )
    .await;
    let total = PRODUCER_TASKS * DELAYED_PER_PRODUCER;
    wait_actions_total(
        &engine,
        &rule.id,
        total as u64,
        "async_out_parallel_delayed",
    )
    .await;

    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(
        connector.rows(),
        None,
        "avg_seq",
        DELAYED_CLIENTS_COUNT,
        total,
    );
}

// Multi-client and single inline outbound connector dispatch (rows 10-13).

#[tokio::test]
async fn tr_100_inline_out_many_clients_all_execute() {
    let engine = new_engine();
    let connector = Arc::new(TestConnector::recording());
    engine
        .connectors()
        .register("inline-out-many", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());

    let rule = inline_clients_rule(
        &engine,
        "inline-out-many-rule",
        vec![forward("inline-out-many")],
    );

    dispatch_client_range(
        &engine,
        &sink_obj,
        0,
        MANY_CLIENTS_TOTAL,
        MANY_CLIENTS_COUNT,
    )
    .await;

    assert_rule_and_action_counts(&engine, &rule.id, MANY_CLIENTS_TOTAL as u64);
    assert_client_deliveries(
        connector.rows(),
        None,
        "seq",
        MANY_CLIENTS_COUNT,
        MANY_CLIENTS_TOTAL,
    );
}

#[tokio::test]
async fn tr_100_inline_out_parallel_producers_all_execute() {
    let engine = Arc::new(new_engine());
    let connector = Arc::new(TestConnector::recording());
    engine
        .connectors()
        .register("inline-out-parallel", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());

    let rule = inline_clients_rule(
        &engine,
        "inline-out-parallel-rule",
        vec![forward("inline-out-parallel")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        NON_DELAYED_PER_PRODUCER,
        MANY_CLIENTS_COUNT,
        "inline_out_parallel_producers",
    )
    .await;

    let total = PRODUCER_TASKS * NON_DELAYED_PER_PRODUCER;
    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(connector.rows(), None, "seq", MANY_CLIENTS_COUNT, total);
}

#[tokio::test]
async fn tr_100_inline_out_parallel_producers_delayed_all_execute() {
    let engine = Arc::new(new_engine());
    let connector = Arc::new(TestConnector::delayed(Duration::from_millis(SINK_DELAY_MS)));
    engine
        .connectors()
        .register("inline-out-delayed", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());

    let rule = inline_clients_rule(
        &engine,
        "inline-out-delayed-rule",
        vec![forward("inline-out-delayed")],
    );

    run_parallel_producers(
        &engine,
        &sink_obj,
        DELAYED_PER_PRODUCER,
        DELAYED_CLIENTS_COUNT,
        "inline_out_parallel_delayed",
    )
    .await;

    let total = PRODUCER_TASKS * DELAYED_PER_PRODUCER;
    assert_rule_and_action_counts(&engine, &rule.id, total as u64);
    assert_client_deliveries(connector.rows(), None, "seq", DELAYED_CLIENTS_COUNT, total);
}

#[tokio::test]
async fn tr_100_inline_out_single_executes() {
    let engine = new_engine();
    let connector = Arc::new(TestConnector::recording());
    engine
        .connectors()
        .register("inline-out-single", connector.clone());
    let sink_obj: Arc<dyn BrokerSink> = Arc::new(TestBrokerSink::recording());

    let rule = inline_clients_rule(
        &engine,
        "inline-out-single-rule",
        vec![forward("inline-out-single")],
    );

    let topic = Topic::new("clients/c0/data").expect("client topic");
    let body = Bytes::from_static(br#"{"client":"c0","seq":1,"extra":"drop"}"#);
    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;

    assert_eq!(matched, 1);
    assert_rule_and_action_counts(&engine, &rule.id, 1);
    let rows = connector.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "clients/c0/data");
    assert_eq!(rows[0].1, json!({ "client": "c0", "seq": 1 }));
}

// Date SQL function evaluation in a rule (row 14).

#[tokio::test]
async fn tr_100_mongo_date_rule_sql_functions() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/mongo_dates",
            "payload": r#"{"date_0":"${date_0}","date_1":"${date_1}","date_2":"${date_2}"}"#,
        })),
    )
    .expect("republish function parses");

    let sql = r#"SELECT mongo_date() AS date_0, mongo_date(1000) AS date_1, mongo_date(1, 'second') AS date_2 FROM "dates/+""#
        .to_string();
    let rule = engine
        .create_rule(
            "mongo-date-sql".to_string(),
            TopicFilter::new("dates/+").expect("dates filter"),
            Some(sql),
            true,
            vec![action],
        )
        .expect("mongo_date rule creates");

    let before = Utc::now() - chrono::Duration::seconds(MONGO_DATE_WINDOW_MARGIN_SECS);
    let topic = Topic::new("dates/t1").expect("dates topic");
    let body = Bytes::from_static(b"hey");
    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;
    let after = Utc::now() + chrono::Duration::seconds(MONGO_DATE_WINDOW_MARGIN_SECS);

    assert_eq!(matched, 1);
    assert_rule_and_action_counts(&engine, &rule.id, 1);
    let rows = broker_sink.rows_json();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/mongo_dates");

    let date_0_str = rows[0].1["date_0"]
        .as_str()
        .expect("date_0 must be an RFC-3339 string");
    let date_0 = DateTime::parse_from_rfc3339(date_0_str)
        .expect("date_0 parses as RFC-3339")
        .with_timezone(&Utc);
    assert!(
        date_0 >= before && date_0 <= after,
        "date_0 {date_0} outside expected window [{before}, {after}]"
    );
    assert_eq!(rows[0].1["date_1"], json!("1970-01-01T00:00:01Z"));
    assert_eq!(rows[0].1["date_2"], json!("1970-01-01T00:00:01Z"));
}

// Placeholder rendering of string, integer, float, and nested object values (row 15).

#[tokio::test]
async fn tr_100_placeholder_renders_scalar_and_nested_object() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/tmpl",
            "payload": "a:${a},b:${b},c:${c},d:${d}",
        })),
    )
    .expect("republish function parses");

    let rule = engine
        .create_rule(
            "placeholder-basic".to_string(),
            TopicFilter::new("tmpl/+").expect("tmpl filter"),
            None,
            true,
            vec![action],
        )
        .expect("placeholder rule creates");

    let topic = Topic::new("tmpl/basic").expect("tmpl topic");
    let body = Bytes::from_static(br#"{"a":"1","b":1,"c":1.0,"d":{"d1":"hi"}}"#);
    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;

    assert_eq!(matched, 1);
    assert_rule_and_action_counts(&engine, &rule.id, 1);
    let rows = broker_sink.rows_raw();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/tmpl");
    assert_eq!(
        rows[0].1,
        Bytes::from_static(br#"a:1,b:1,c:1.0,d:{"d1":"hi"}"#)
    );
}
