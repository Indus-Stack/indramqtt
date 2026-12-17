//! Standard rule SQL tests for mixed FROM quote styles, searched and simple
//! CASE expressions, and lifecycle event sources.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{
    BackpressurePolicy, BrokerSink, ClientConnectedEvent, RuleAction, RuleEngine, RuleEngineError,
    SessionSubscribedEvent,
};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// MQTT keepalive interval (seconds) for synthetic client-connected events.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// MQTT protocol version 5 wire constant for synthetic client-connected events.
const MQTT_PROTO_V5: u8 = 5;
/// Sample Unix epoch milliseconds timestamp for synthetic connect events.
const TEST_CONNECTED_AT_MS: i64 = 1_700_000_000_000;

struct RecordingSink {
    published: Mutex<Vec<(String, Value)>>,
}

impl RecordingSink {
    fn new() -> Self {
        Self {
            published: Mutex::new(Vec::new()),
        }
    }

    fn drain_rows(&self) -> Vec<(String, Value)> {
        let mut guard = self.published.lock().expect("recording sink lock");
        std::mem::take(&mut *guard)
    }
}

#[async_trait]
impl BrokerSink for RecordingSink {
    async fn publish(
        &self,
        topic: Topic,
        payload: Bytes,
        _qos: QoS,
        _retain: bool,
    ) -> Result<(), RuleEngineError> {
        let value: Value = serde_json::from_slice(&payload).expect("republished row is JSON");
        self.published
            .lock()
            .expect("recording sink lock")
            .push((topic.as_str().to_string(), value));
        Ok(())
    }
}

fn new_engine() -> RuleEngine {
    RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest)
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

// Mixed single-quoted and double-quoted sources in FROM for SELECT and FOREACH (row 14).

#[tokio::test]
async fn tr_102_both_string_types_in_from() {
    let sql_select = r#"select clientid, topic as tp from 't/tt', "$events/client_connected""#;
    let (matched, projected) =
        broker_rules::try_evaluate(Some(sql_select), None, "t/tt", &json!({"clientid": "abc"}))
            .expect("mixed-quote SELECT evaluates");
    assert!(matched);
    assert_eq!(projected, Some(json!({"clientid": "abc", "tp": "t/tt"})));

    let (miss_matched, miss_projected) = broker_rules::try_evaluate(
        Some(sql_select),
        None,
        "t/other",
        &json!({"clientid": "abc"}),
    )
    .expect("non-matching topic evaluates");
    assert!(!miss_matched);
    assert_eq!(miss_projected, None);

    let (evt_matched, evt_projected) = broker_rules::try_evaluate(
        Some(sql_select),
        None,
        "$events/client_connected",
        &json!({"clientid": "abc"}),
    )
    .expect("event source in mixed-quote SELECT evaluates");
    assert!(evt_matched);
    assert_eq!(
        evt_projected,
        Some(json!({"clientid": "abc", "tp": "$events/client_connected"}))
    );

    let sql_foreach = r#"foreach payload.sensors from 't/#', "$events/client_connected""#;
    let (non_array_matched, non_array_rows) =
        broker_rules::try_evaluate(Some(sql_foreach), None, "t/a", &json!({"sensors": 1}))
            .expect("mixed-quote FOREACH evaluates non-array");
    assert!(non_array_matched);
    assert_eq!(non_array_rows, Some(json!([])));

    let (array_matched, array_rows) =
        broker_rules::try_evaluate(Some(sql_foreach), None, "t/a", &json!({"sensors": [1, 2]}))
            .expect("mixed-quote FOREACH evaluates array");
    assert!(array_matched);
    let rows = array_rows
        .expect("mixed-quote FOREACH array rows")
        .as_array()
        .cloned()
        .expect("array");
    assert_eq!(rows.len(), 2);
    for (idx, expected_item) in [1, 2].into_iter().enumerate() {
        let row = rows[idx].as_object().expect("row object");
        assert_eq!(row.get("item"), Some(&json!(expected_item)));
        assert_eq!(row.get("sensors"), Some(&json!([1, 2])));
        assert_eq!(row.get("payload"), Some(&json!({"sensors": [1, 2]})));
        assert_eq!(row.get("topic"), Some(&json!("t/a")));
        assert_eq!(row.get("metadata"), Some(&json!({"rule_id": "dry-run"})));
        assert_eq!(row.get("user_properties"), Some(&json!({})));
        assert!(row.get("timestamp").and_then(|v| v.as_i64()).is_some());
        assert!(!row.contains_key("clientid"));
    }

    let (foreach_miss, foreach_miss_rows) = broker_rules::try_evaluate(
        Some(sql_foreach),
        None,
        "other/a",
        &json!({"sensors": [1, 2]}),
    )
    .expect("mixed-quote FOREACH ignores non-matching topic");
    assert!(!foreach_miss);
    assert_eq!(foreach_miss_rows, None);

    // Verify the mixed-quote SELECT rule through RuleEngine ingress dispatch.
    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    add_republish_rule(&engine, "mixed-from-select", "#", sql_select, "out/mixed");
    let count = engine
        .dispatch_ingress(
            &Topic::new("t/tt").expect("t/tt topic"),
            &Bytes::from_static(br#"{"clientid":"abc"}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(count, 1);
    assert_eq!(
        sink.drain_rows(),
        vec![(
            "out/mixed".to_string(),
            json!({"clientid": "abc", "tp": "t/tt"}),
        )]
    );
}

// Multi-branch searched CASE WHEN ... ELSE ... END boundary evaluation (row 15).

#[tokio::test]
async fn tr_102_searched_case_when_else_branches() {
    let sql = concat!(
        "select ",
        "  case when payload.x < 0 then 0 ",
        "       when payload.x > 7 then 7 ",
        "       else payload.x ",
        "  end as y ",
        "from \"t/#\""
    );
    let cases = [(1, 1), (0, 0), (-1, 0), (7, 7), (8, 7)];
    for (x, expected_y) in cases {
        let (matched, projected) =
            broker_rules::try_evaluate(Some(sql), None, "t/a", &json!({"x": x}))
                .expect("searched CASE evaluates");
        assert!(matched, "expected match for x={x}");
        assert_eq!(
            projected,
            Some(json!({"y": expected_y})),
            "wrong y for x={x}"
        );
    }

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    add_republish_rule(&engine, "searched-case", "t/#", sql, "out/searched");
    let topic = Topic::new("t/a").expect("t/a topic");
    for x in [-1, 1, 8] {
        let body = Bytes::from(serde_json::to_vec(&json!({"x": x})).expect("json body"));
        let count = engine
            .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
            .await;
        assert_eq!(count, 1);
    }
    assert_eq!(
        sink.drain_rows(),
        vec![
            ("out/searched".to_string(), json!({"y": 0})),
            ("out/searched".to_string(), json!({"y": 1})),
            ("out/searched".to_string(), json!({"y": 7})),
        ]
    );
}

// Multi-branch simple switch CASE <expr> WHEN ... ELSE ... END evaluation (row 16).

#[tokio::test]
async fn tr_102_simple_case_switch_when_else_branches() {
    let sql = concat!(
        "select ",
        "  case payload.x when 1 then 2 ",
        "                 when 2 then 3 ",
        "                 else 4 ",
        "  end as y ",
        "from \"t/#\""
    );
    let cases = [(1, 2), (2, 3), (4, 4), (7, 4), (8, 4)];
    for (x, expected_y) in cases {
        let (matched, projected) =
            broker_rules::try_evaluate(Some(sql), None, "t/a", &json!({"x": x}))
                .expect("simple CASE evaluates");
        assert!(matched, "expected match for x={x}");
        assert_eq!(
            projected,
            Some(json!({"y": expected_y})),
            "wrong y for x={x}"
        );
    }

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    add_republish_rule(&engine, "simple-case", "t/#", sql, "out/simple");
    let topic = Topic::new("t/a").expect("t/a topic");
    for x in [1, 2, 7] {
        let body = Bytes::from(serde_json::to_vec(&json!({"x": x})).expect("json body"));
        let count = engine
            .dispatch_ingress(&topic, &body, QoS::AtMostOnce, &sink_obj)
            .await;
        assert_eq!(count, 1);
    }
    assert_eq!(
        sink.drain_rows(),
        vec![
            ("out/simple".to_string(), json!({"y": 2})),
            ("out/simple".to_string(), json!({"y": 3})),
            ("out/simple".to_string(), json!({"y": 4})),
        ]
    );
}

// Searched CASE WHEN without ELSE returns SQL null when no branch matches (row 17).

#[test]
fn tr_102_searched_case_without_else() {
    let sql = concat!(
        "select ",
        "  case when payload.x < 0 then 0 ",
        "       when payload.x > 7 then 7 ",
        "  end as y ",
        "from \"t/#\""
    );
    let cases = [
        (1, Value::Null),
        (5, Value::Null),
        (0, Value::Null),
        (-1, json!(0)),
        (7, Value::Null),
        (8, json!(7)),
    ];
    for (x, expected_y) in cases {
        let (matched, projected) =
            broker_rules::try_evaluate(Some(sql), None, "t/a", &json!({"x": x}))
                .expect("CASE without ELSE evaluates");
        assert!(matched, "expected match for x={x}");
        assert_eq!(
            projected,
            Some(json!({"y": expected_y})),
            "wrong y for x={x}"
        );
    }
}

// Event source $events/session_subscribed projects topic with AS alias (row 18).

#[tokio::test]
async fn tr_102_event_session_subscribed_select_topic_alias() {
    let sql = r#"select topic as tp from "$events/session_subscribed""#;
    let (matched, projected) = broker_rules::try_evaluate(
        Some(sql),
        None,
        "$events/session_subscribed",
        &json!({"topic": "t/tt"}),
    )
    .expect("session_subscribed SQL evaluates");
    assert!(matched);
    assert_eq!(projected, Some(json!({"tp": "t/tt"})));

    let (plain_matched, plain_projected) =
        broker_rules::try_evaluate(Some(sql), None, "t/tt", &json!({"topic": "t/tt"}))
            .expect("plain topic does not match event rule");
    assert!(!plain_matched);
    assert_eq!(plain_projected, None);

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    add_republish_rule(&engine, "evt-sub-alias", "#", sql, "out/evt-sub");

    engine.fire_session_subscribed(SessionSubscribedEvent {
        client_id: "sub-client".to_string(),
        username: None,
        peerhost: None,
        topic: "t/tt".to_string(),
        qos: 0,
        nl: 0,
        rap: 0,
        rh: 0,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(
        sink.drain_rows(),
        vec![("out/evt-sub".to_string(), json!({"tp": "t/tt"}))]
    );
}

// Event source $events/client_connected projects clientid (row 19).

#[tokio::test]
async fn tr_102_event_client_connected_select_clientid() {
    let sql = r#"select clientid from "$events/client_connected""#;
    let (matched, projected) = broker_rules::try_evaluate(
        Some(sql),
        None,
        "$events/client_connected",
        &json!({"clientid": "abc"}),
    )
    .expect("client_connected SQL evaluates");
    assert!(matched);
    assert_eq!(projected, Some(json!({"clientid": "abc"})));

    let (plain_matched, plain_projected) =
        broker_rules::try_evaluate(Some(sql), None, "t/tt", &json!({"clientid": "abc"}))
            .expect("plain topic does not match event rule");
    assert!(!plain_matched);
    assert_eq!(plain_projected, None);

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    add_republish_rule(&engine, "evt-conn-cid", "#", sql, "out/evt-conn");

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "abc".to_string(),
        username: None,
        peerhost: None,
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(
        sink.drain_rows(),
        vec![("out/evt-conn".to_string(), json!({"clientid": "abc"}))]
    );
}

// Multi-source FROM combining a topic filter and $events/client_connected (row 20).

#[tokio::test]
async fn tr_102_event_and_topic_multi_from_select() {
    let sql = r#"select clientid, topic as tp from "t/tt", "$events/client_connected""#;
    let (matched, projected) =
        broker_rules::try_evaluate(Some(sql), None, "t/tt", &json!({"clientid": "abc"}))
            .expect("multi-source SELECT evaluates on topic");
    assert!(matched);
    assert_eq!(projected, Some(json!({"clientid": "abc", "tp": "t/tt"})));

    let (miss_matched, miss_projected) =
        broker_rules::try_evaluate(Some(sql), None, "t/other", &json!({"clientid": "abc"}))
            .expect("multi-source SELECT rejects non-matching topic");
    assert!(!miss_matched);
    assert_eq!(miss_projected, None);

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    add_republish_rule(&engine, "evt-and-topic", "#", sql, "out/evt-topic");

    let count = engine
        .dispatch_ingress(
            &Topic::new("t/tt").expect("t/tt topic"),
            &Bytes::from_static(br#"{"clientid":"abc"}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(count, 1);
    assert_eq!(
        sink.drain_rows(),
        vec![(
            "out/evt-topic".to_string(),
            json!({"clientid": "abc", "tp": "t/tt"}),
        )]
    );

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "abc".to_string(),
        username: None,
        peerhost: None,
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(
        sink.drain_rows(),
        vec![(
            "out/evt-topic".to_string(),
            json!({"clientid": "abc", "tp": "$events/client_connected"}),
        )]
    );
}

async fn run_dispatch(id: &str, sql: &str, topic: &str, body: &[u8]) -> Vec<(String, Value)> {
    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    add_republish_rule(&engine, id, "t/#", sql, "out/tr102");
    let _ = engine
        .dispatch_ingress(
            &Topic::new(topic).expect("valid topic"),
            &Bytes::copy_from_slice(body),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    sink.drain_rows()
}

#[tokio::test]
async fn tr_102_row_06_unaliased_nested_and_indexed_shapes() {
    let payload = json!({"x": [1, {"y": 3}, 4]});
    let sql_nested = r#"SELECT payload.x[2].y FROM "t/#""#;
    let (m, p) = broker_rules::try_evaluate(Some(sql_nested), None, "t/1", &payload).expect("eval");
    assert!(m);
    assert_eq!(p, Some(json!({"payload": {"x": [{"y": 3}]}})));
    assert_eq!(
        run_dispatch("r6a", sql_nested, "t/1", br#"{"x":[1,{"y":3},4]}"#).await,
        vec![(
            "out/tr102".to_string(),
            json!({"payload": {"x": [{"y": 3}]}})
        )]
    );

    let sql_elem = r#"SELECT payload.x[2] FROM "t/#""#;
    let (_, p2) = broker_rules::try_evaluate(Some(sql_elem), None, "t/1", &json!({"x": [1, 3, 4]}))
        .expect("eval");
    assert_eq!(p2, Some(json!({"payload": {"x": [3]}})));

    let sql_alias = r#"SELECT payload.x[2].y AS b FROM "t/#""#;
    let (_, p3) = broker_rules::try_evaluate(Some(sql_alias), None, "t/1", &payload).expect("eval");
    assert_eq!(p3, Some(json!({"b": 3})));
}

#[tokio::test]
async fn tr_102_row_07_negative_index_and_nested_alias_write() {
    let payload = json!({"x": [1, {"y": 3}, 4]});
    let sql_neg = r#"SELECT payload.x[-2].y AS b FROM "t/#""#;
    let (_, p) = broker_rules::try_evaluate(Some(sql_neg), None, "t/1", &payload).expect("eval");
    assert_eq!(p, Some(json!({"b": 3})));
    assert_eq!(
        run_dispatch("r7a", sql_neg, "t/1", br#"{"x":[1,{"y":3},4]}"#).await,
        vec![("out/tr102".to_string(), json!({"b": 3}))]
    );

    let sql_sparse = r#"SELECT 0 AS payload.x[2].y FROM "t/#""#;
    let (_, p2) =
        broker_rules::try_evaluate(Some(sql_sparse), None, "t/1", &json!({})).expect("eval");
    assert_eq!(p2, Some(json!({"payload": {"x": [{"y": 0}]}})));

    let sql_inplace = r#"SELECT payload.x, 0 AS payload.x[2].y FROM "t/#""#;
    let (_, p3) =
        broker_rules::try_evaluate(Some(sql_inplace), None, "t/1", &payload).expect("eval");
    assert_eq!(p3, Some(json!({"payload": {"x": [1, {"y": 0}, 4]}})));
}

#[tokio::test]
async fn tr_102_row_08_map_new_and_nested_data_alias() {
    let sql =
        r#"SELECT map_new() AS a, map_new() AS b, map_new() AS x.y, map_new() AS c[-0] FROM "t/#""#;
    let (_, p) = broker_rules::try_evaluate(Some(sql), None, "t/1", &json!({})).expect("eval");
    assert_eq!(
        p,
        Some(json!({"a": {}, "b": {}, "x": {"y": {}}, "c": [{}]}))
    );
    assert_eq!(
        run_dispatch("r8", sql, "t/1", b"{}").await,
        vec![(
            "out/tr102".to_string(),
            json!({"a": {}, "b": {}, "x": {"y": {}}, "c": [{}]})
        )]
    );
}

#[tokio::test]
async fn tr_102_row_09_bool_nested_alias_and_parent_preserve() {
    let sql_bool = r#"SELECT true AS a, false AS b, false AS x.y, true AS c[-0] FROM "t/#""#;
    let (_, p) = broker_rules::try_evaluate(Some(sql_bool), None, "t/1", &json!({})).expect("eval");
    assert_eq!(
        p,
        Some(json!({"a": true, "b": false, "x": {"y": false}, "c": [true]}))
    );

    let sql_parent = r#"SELECT payload, payload.x[2].y FROM "t/#""#;
    let raw = r#"{"x": [1,{"y": [1,2]},3]}"#;
    let (_, p2) =
        broker_rules::try_evaluate(Some(sql_parent), None, "t/1", &json!(raw)).expect("eval");
    assert_eq!(p2, Some(json!({"payload": {"x": [1, {"y": [1, 2]}, 3]}})));
    assert_eq!(
        run_dispatch("r9", sql_parent, "t/1", raw.as_bytes()).await,
        vec![(
            "out/tr102".to_string(),
            json!({"payload": {"x": [1, {"y": [1, 2]}, 3]}})
        )]
    );
}

#[tokio::test]
async fn tr_102_row_10_array_literals_and_quote_preservation() {
    let sql_lit = r#"SELECT [1, 2, 3, 4] FROM "t/#""#;
    let (_, p) = broker_rules::try_evaluate(Some(sql_lit), None, "t/1", &json!("")).expect("eval");
    assert_eq!(p, Some(json!([1, 2, 3, 4])));
    assert_eq!(
        run_dispatch("r10a", sql_lit, "t/1", b"").await,
        vec![("out/tr102".to_string(), json!([1, 2, 3, 4]))]
    );

    let sql_nested = r#"SELECT [21 + 21, abs(-abs(-2)), [1 + 1], 4] FROM "t/#""#;
    let (_, p2) =
        broker_rules::try_evaluate(Some(sql_nested), None, "t/1", &json!("")).expect("eval");
    assert_eq!(p2, Some(json!([42, 2, [2], 4])));

    let sql_quotes = r#"SELECT [payload.a, "topic", 'c'] AS arr FROM "t/#""#;
    let (_, p3) =
        broker_rules::try_evaluate(Some(sql_quotes), None, "t/q", &json!({"a": 9})).expect("eval");
    assert_eq!(p3, Some(json!({"arr": [9, "t/q", "c"]})));
}

#[tokio::test]
async fn tr_102_row_11_inclusive_range_literals() {
    let sql = r#"SELECT [1..4] FROM "t/#""#;
    let (_, p) = broker_rules::try_evaluate(Some(sql), None, "t/1", &json!("")).expect("eval");
    assert_eq!(p, Some(json!([1, 2, 3, 4])));
    assert_eq!(
        run_dispatch("r11a", sql, "t/1", b"").await,
        vec![("out/tr102".to_string(), json!([1, 2, 3, 4]))]
    );

    let sql_empty = r#"SELECT [4..1] AS r FROM "t/#""#;
    let (_, p2) =
        broker_rules::try_evaluate(Some(sql_empty), None, "t/1", &json!("")).expect("eval");
    assert_eq!(p2, Some(json!({"r": []})));

    let sql_big = r#"SELECT [1..10001] FROM "t/#""#;
    assert!(broker_rules::try_evaluate(Some(sql_big), None, "t/1", &json!("")).is_err());
    assert!(run_dispatch("r11b", sql_big, "t/1", b"").await.is_empty());
}

#[tokio::test]
async fn tr_102_row_12_inclusive_range_indexing() {
    let sql_top = r#"SELECT a[2..4] FROM "t/#""#;
    let (_, p1) =
        broker_rules::try_evaluate(Some(sql_top), None, "t/1", &json!({"a": [1, 2, 3, 4, 5]}))
            .expect("eval");
    assert_eq!(p1, Some(json!({"a": [2, 3, 4]})));

    let sql_pay = r#"SELECT payload.a[1..4] FROM "t/#""#;
    let (_, p2) = broker_rules::try_evaluate(
        Some(sql_pay),
        None,
        "t/1",
        &json!({"a": [0, 1, 2, 3, 4, 5]}),
    )
    .expect("eval");
    assert_eq!(p2, Some(json!({"payload": {"a": [0, 1, 2, 3]}})));
    assert_eq!(
        run_dispatch("r12a", sql_pay, "t/1", br#"{"a":[0,1,2,3,4,5]}"#).await,
        vec![(
            "out/tr102".to_string(),
            json!({"payload": {"a": [0, 1, 2, 3]}})
        )]
    );

    let sql_neg = r#"SELECT payload.a[-2..-1] AS s FROM "t/#""#;
    let (_, p3) =
        broker_rules::try_evaluate(Some(sql_neg), None, "t/1", &json!({"a": [10, 20, 30]}))
            .expect("eval");
    assert_eq!(p3, Some(json!({"s": [20, 30]})));

    let sql_err = r#"SELECT payload.missing[1..2] AS s FROM "t/#""#;
    assert!(broker_rules::try_evaluate(Some(sql_err), None, "t/1", &json!({})).is_err());
    assert!(run_dispatch("r12b", sql_err, "t/1", b"{}").await.is_empty());
}

#[tokio::test]
async fn tr_102_row_13_cascaded_select_aliases() {
    let sql1 = r#"SELECT json_decode(payload) AS p, p[1] AS a FROM "t/#""#;
    let (_, p1) =
        broker_rules::try_evaluate(Some(sql1), None, "t/1", &json!("[10, 20]")).expect("eval");
    assert_eq!(p1, Some(json!({"p": [10, 20], "a": 10})));
    assert_eq!(
        run_dispatch("r13a", sql1, "t/1", br#""[10, 20]""#).await,
        vec![("out/tr102".to_string(), json!({"p": [10, 20], "a": 10}))]
    );

    let sql2 = r#"SELECT payload AS p, p.a.b AS c FROM "t/#""#;
    let (_, p2) =
        broker_rules::try_evaluate(Some(sql2), None, "t/1", &json!({"a": {"b": 7}})).expect("eval");
    assert_eq!(p2, Some(json!({"p": {"a": {"b": 7}}, "c": 7})));
}
