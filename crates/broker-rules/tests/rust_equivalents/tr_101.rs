//! Placeholder nested-path rendering, topic-filter rule matching, and
//! event-source rule routing tests.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{
    parse_function_action, BackpressurePolicy, BrokerSink, ClientConnectedEvent,
    ClientDisconnectedEvent, EventSource, MessageAckedEvent, MessageDeliveredEvent,
    MessageDroppedEvent, RuleAction, RuleEngine, RuleEngineError, SessionSubscribedEvent,
    SessionUnsubscribedEvent,
};
use bytes::Bytes;
use serde_json::json;

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// MQTT keepalive interval (seconds) used in synthetic client-connected events.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// MQTT protocol version 5 wire constant for synthetic client-connected events.
const MQTT_PROTO_V5: u8 = 5;
/// Synthetic MQTT packet identifier for delivery and acknowledgement events.
const TEST_MSG_ID: u16 = 7;
/// Sample Unix epoch milliseconds timestamp for synthetic connect events.
const TEST_CONNECTED_AT_MS: i64 = 1_700_000_000_000;

struct TestBrokerSink {
    published: Mutex<Vec<(String, Bytes)>>,
}

impl TestBrokerSink {
    fn recording() -> Self {
        Self {
            published: Mutex::new(Vec::new()),
        }
    }

    fn rows_raw(&self) -> Vec<(String, Bytes)> {
        self.published.lock().expect("broker sink lock").clone()
    }

    fn drain_topics(&self) -> Vec<String> {
        let mut guard = self.published.lock().expect("broker sink lock");
        let topics = guard.iter().map(|(topic, _)| topic.clone()).collect();
        guard.clear();
        topics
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
        self.published
            .lock()
            .expect("broker sink lock")
            .push((topic.as_str().to_string(), payload));
        Ok(())
    }
}

fn new_engine() -> RuleEngine {
    RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest)
}

fn assert_rule_and_action_counts(engine: &RuleEngine, rule_id: &str, expected: u64) {
    let rule = engine.get_rule(rule_id).expect("rule exists");
    assert_eq!(rule.matched_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(rule.passed_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(rule.actions_total_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(rule.actions_success_cnt.load(Ordering::Relaxed), expected);
    assert_eq!(rule.actions_failed_cnt.load(Ordering::Relaxed), 0);
}

fn add_republish_rule(engine: &RuleEngine, id: &str, filter: &str, sql: &str, out_topic: &str) {
    engine
        .create_rule_with_id(
            id.to_string(),
            id.to_string(),
            TopicFilter::new(filter).expect("valid topic filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new(out_topic).expect("valid output topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");
}

async fn drain_events(engine: &RuleEngine, sink: &Arc<dyn BrokerSink>) {
    let trigger = Topic::new("drain/trigger").expect("drain trigger topic");
    let body = Bytes::from_static(b"{}");
    let matched = engine
        .dispatch_ingress(&trigger, &body, QoS::AtMostOnce, sink)
        .await;
    assert_eq!(matched, 0, "drain trigger topic must not match test rules");
}

// Nested dotted placeholder path resolution on republish templates (row 1).

#[tokio::test]
async fn tr_101_placeholder_nested_path_renders_value() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/tmpl",
            "payload": "d.d1:${d.d1}",
        })),
    )
    .expect("republish function parses");

    let rule = engine
        .create_rule(
            "placeholder-path".to_string(),
            TopicFilter::new("tmpl/+").expect("tmpl filter"),
            None,
            true,
            vec![action],
        )
        .expect("placeholder rule creates");

    let topic = Topic::new("tmpl/path").expect("tmpl topic");
    let body = Bytes::from_static(br#"{"d":{"d1":"hi"}}"#);
    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;

    assert_eq!(matched, 1);
    assert_rule_and_action_counts(&engine, &rule.id, 1);
    let rows = broker_sink.rows_raw();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/tmpl");
    assert_eq!(rows[0].1, Bytes::from_static(b"d.d1:hi"));
}

// Exact-topic rule matching and removal (row 13).

#[tokio::test]
async fn tr_101_rules_for_topic_matches_and_removes() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let topic = Topic::new("simple/topic").expect("simple topic");
    let body = Bytes::from_static(br#"{"v":1}"#);

    let baseline = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;
    assert_eq!(baseline, 0);
    assert!(broker_sink.drain_topics().is_empty());

    add_republish_rule(
        &engine,
        "rule-topic-1",
        "simple/topic",
        r#"SELECT * FROM "simple/topic""#,
        "out/rule-topic-1",
    );
    add_republish_rule(
        &engine,
        "rule-topic-2",
        "simple/topic",
        r#"SELECT * FROM "simple/topic""#,
        "out/rule-topic-2",
    );

    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;
    assert_eq!(matched, baseline + 2);
    assert_rule_and_action_counts(&engine, "rule-topic-1", 1);
    assert_rule_and_action_counts(&engine, "rule-topic-2", 1);

    let delivered: BTreeSet<String> = broker_sink.drain_topics().into_iter().collect();
    let expected: BTreeSet<String> = ["out/rule-topic-1", "out/rule-topic-2"]
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(delivered, expected);

    assert!(engine
        .remove_rule("rule-topic-1")
        .expect("remove rule-topic-1"));
    assert!(engine
        .remove_rule("rule-topic-2")
        .expect("remove rule-topic-2"));
    assert!(engine.list_rules().is_empty());

    let after_delete = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;
    assert_eq!(after_delete, 0);
    assert!(broker_sink.drain_topics().is_empty());
}

// Wildcard and multi-FROM topic matching across six rules (row 14).

#[tokio::test]
async fn tr_101_rules_for_topic_wildcards_and_multi_from() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let topic = Topic::new("simple/1").expect("simple/1 topic");
    let body = Bytes::from_static(br#"{"v":1}"#);

    let baseline = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;
    assert_eq!(baseline, 0);

    let specs = [
        ("rule-wf-1", "simple/#", r#"SELECT * FROM "simple/#""#),
        ("rule-wf-2", "simple/+", r#"SELECT * FROM "simple/+""#),
        ("rule-wf-3", "simple/+/1", r#"SELECT * FROM "simple/+/1""#),
        ("rule-wf-4", "simple/1", r#"SELECT * FROM "simple/1""#),
        (
            "rule-wf-5",
            "#",
            r#"SELECT * FROM "simple/2", "simple/+", "simple/3""#,
        ),
        (
            "rule-wf-6",
            "#",
            r#"SELECT * FROM "simple/2", "simple/3", "simple/4""#,
        ),
    ];

    for (id, filter, sql) in specs {
        add_republish_rule(&engine, id, filter, sql, &format!("out/{id}"));
    }

    let matched = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;
    assert_eq!(matched, baseline + 4);

    let delivered: BTreeSet<String> = broker_sink.drain_topics().into_iter().collect();
    let expected: BTreeSet<String> = [
        "out/rule-wf-1",
        "out/rule-wf-2",
        "out/rule-wf-4",
        "out/rule-wf-5",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    assert_eq!(delivered, expected);

    for hit_id in ["rule-wf-1", "rule-wf-2", "rule-wf-4", "rule-wf-5"] {
        assert_rule_and_action_counts(&engine, hit_id, 1);
    }
    for miss_id in ["rule-wf-3", "rule-wf-6"] {
        assert_rule_and_action_counts(&engine, miss_id, 0);
    }

    for (id, _, _) in specs {
        assert!(engine.remove_rule(id).expect("remove wildcard rule"));
    }
    assert!(engine.list_rules().is_empty());

    let after_delete = engine
        .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
        .await;
    assert_eq!(after_delete, 0);
    assert!(broker_sink.drain_topics().is_empty());
}

// Per-event rule routing across seven lifecycle events and multi-source rules (row 17).

#[tokio::test]
async fn tr_101_rules_with_same_event_route_and_clear() {
    let engine = new_engine();
    let broker_sink = Arc::new(TestBrokerSink::recording());
    let sink_obj: Arc<dyn BrokerSink> = broker_sink.clone();

    let checked_events = [
        EventSource::ClientConnected,
        EventSource::ClientDisconnected,
        EventSource::SessionSubscribed,
        EventSource::SessionUnsubscribed,
        EventSource::MessageDelivered,
        EventSource::MessageAcked,
        EventSource::MessageDropped,
    ];

    for event in checked_events {
        assert!(!engine.is_event_source_selected(event));
    }
    let body = Bytes::from_static(br#"{"v":1}"#);
    assert_eq!(
        engine
            .dispatch_ingress(
                &Topic::new("simple/1").expect("simple/1 topic"),
                &body,
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await,
        0
    );

    let specs = [
        ("r1", "simple/#", r#"SELECT * FROM "simple/#""#),
        ("r2", "abc/+", r#"SELECT * FROM "abc/+""#),
        ("r3", "#", r#"SELECT * FROM "$events/client_connected""#),
        ("r4", "#", r#"SELECT * FROM "$events/client_disconnected""#),
        ("r5", "#", r#"SELECT * FROM "$events/session_subscribed""#),
        ("r6", "#", r#"SELECT * FROM "$events/session_unsubscribed""#),
        ("r7", "#", r#"SELECT * FROM "$events/message_delivered""#),
        ("r8", "#", r#"SELECT * FROM "$events/message_acked""#),
        ("r9", "#", r#"SELECT * FROM "$events/message_dropped""#),
        (
            "r10",
            "#",
            r#"SELECT * FROM "t/1", "$events/session_subscribed", "$events/client_connected""#,
        ),
    ];

    for (id, filter, sql) in specs {
        add_republish_rule(&engine, id, filter, sql, &format!("out/{id}"));
    }

    for event in checked_events {
        assert!(engine.is_event_source_selected(event));
    }

    // Topic publishes fire only the matching topic rules (r1, r2, r10), never event-only rules.
    let mut topic_rule_hits = BTreeSet::new();
    for topic_name in ["simple/1", "abc/1", "t/1"] {
        let matched = engine
            .dispatch_ingress(
                &Topic::new(topic_name).expect("publish topic"),
                &body,
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(matched, 1);
        for out in broker_sink.drain_topics() {
            topic_rule_hits.insert(out);
        }
    }
    let expected_topic_hits: BTreeSet<String> = ["out/r1", "out/r2", "out/r10"]
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(topic_rule_hits, expected_topic_hits);

    // $events/client_connected -> 2 rules (r3, r10).
    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "c1".to_string(),
        username: Some("u1".to_string()),
        peerhost: Some("127.0.0.1".to_string()),
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(
        broker_sink
            .drain_topics()
            .into_iter()
            .collect::<BTreeSet<_>>(),
        ["out/r3", "out/r10"]
            .into_iter()
            .map(String::from)
            .collect::<BTreeSet<_>>()
    );

    // $events/client_disconnected -> 1 rule (r4).
    engine.fire_client_disconnected(ClientDisconnectedEvent {
        client_id: "c1".to_string(),
        username: Some("u1".to_string()),
        peerhost: Some("127.0.0.1".to_string()),
        reason: "normal".to_string(),
        disconnect_code: Some(0),
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(broker_sink.drain_topics(), vec!["out/r4".to_string()]);

    // $events/session_subscribed -> 2 rules (r5, r10).
    engine.fire_session_subscribed(SessionSubscribedEvent {
        client_id: "c1".to_string(),
        username: Some("u1".to_string()),
        peerhost: Some("127.0.0.1".to_string()),
        topic: "sensors/+".to_string(),
        qos: 0,
        nl: 0,
        rap: 0,
        rh: 0,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(
        broker_sink
            .drain_topics()
            .into_iter()
            .collect::<BTreeSet<_>>(),
        ["out/r5", "out/r10"]
            .into_iter()
            .map(String::from)
            .collect::<BTreeSet<_>>()
    );

    // $events/session_unsubscribed -> 1 rule (r6).
    engine.fire_session_unsubscribed(SessionUnsubscribedEvent {
        client_id: "c1".to_string(),
        username: Some("u1".to_string()),
        peerhost: Some("127.0.0.1".to_string()),
        topic: "sensors/+".to_string(),
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(broker_sink.drain_topics(), vec!["out/r6".to_string()]);

    // $events/message_delivered -> 1 rule (r7).
    engine.fire_message_delivered(MessageDeliveredEvent {
        client_id: "c1".to_string(),
        username: Some("u1".to_string()),
        peerhost: Some("127.0.0.1".to_string()),
        topic: "sensors/1".to_string(),
        qos: 0,
        retain: false,
        payload: Bytes::from_static(br#"{"v":1}"#),
        msg_id: Some(TEST_MSG_ID),
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(broker_sink.drain_topics(), vec!["out/r7".to_string()]);

    // $events/message_acked -> 1 rule (r8).
    engine.fire_message_acked(MessageAckedEvent {
        client_id: "c1".to_string(),
        username: Some("u1".to_string()),
        peerhost: Some("127.0.0.1".to_string()),
        topic: "sensors/1".to_string(),
        qos: 1,
        msg_id: TEST_MSG_ID,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(broker_sink.drain_topics(), vec!["out/r8".to_string()]);

    // $events/message_dropped -> 1 rule (r9).
    engine.fire_message_dropped(MessageDroppedEvent {
        client_id: "c1".to_string(),
        username: Some("u1".to_string()),
        peerhost: Some("127.0.0.1".to_string()),
        topic: "sensors/1".to_string(),
        qos: 0,
        reason: "no_subscribers".to_string(),
        pub_props: None,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(broker_sink.drain_topics(), vec!["out/r9".to_string()]);

    for (id, _, _) in specs {
        assert!(engine.remove_rule(id).expect("remove event rule"));
    }
    assert!(engine.list_rules().is_empty());
    for event in checked_events {
        assert!(!engine.is_event_source_selected(event));
    }
}
