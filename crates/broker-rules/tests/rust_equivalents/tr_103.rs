//! Standard rule SQL tests for binary and unary addition and subtraction
//! expressions.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;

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

// Binary addition/subtraction and unary +/- over empty payload (row 19).

#[tokio::test]
async fn tr_103_select_binary_and_unary_add_subtract() {
    let cases = [
        ("sub-no-spaces", r#"select 1-1 as a from "t/#""#, 0_i64),
        ("unary-neg-add", r#"select -1 + 1 as a from "t/#""#, 0_i64),
        ("binary-add", r#"select 1 + 1 as a from "t/#""#, 2_i64),
        ("unary-pos", r#"select +1 as a from "t/#""#, 1_i64),
    ];

    for (label, sql, expected) in cases {
        let (matched, projected) = broker_rules::try_evaluate(Some(sql), None, "t/a", &json!(""))
            .expect("arithmetic SELECT evaluates");
        assert!(matched, "{label}: matching topic must match");
        assert_eq!(
            projected,
            Some(json!({"a": expected})),
            "{label}: wrong projected value"
        );

        let (miss_matched, miss_projected) =
            broker_rules::try_evaluate(Some(sql), None, "other/a", &json!(""))
                .expect("non-matching topic evaluates");
        assert!(!miss_matched, "{label}: non-matching topic must not match");
        assert_eq!(
            miss_projected, None,
            "{label}: non-matching row must be None"
        );

        let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
        let sink = Arc::new(RecordingSink::new());
        let sink_obj: Arc<dyn BrokerSink> = sink.clone();
        let out_topic = format!("out/{label}");
        engine
            .create_rule_with_id(
                label.to_string(),
                label.to_string(),
                TopicFilter::new("t/#").expect("valid topic filter"),
                Some(sql.to_string()),
                true,
                vec![RuleAction::Republish {
                    topic: Topic::new(out_topic.as_str()).expect("valid output topic"),
                    qos: QoS::AtMostOnce,
                }],
            )
            .expect("rule creates");

        let matched_count = engine
            .dispatch_ingress(
                &Topic::new("t/a").expect("t/a topic"),
                &Bytes::new(),
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(
            matched_count, 1,
            "{label}: ingress dispatch must match once"
        );
        assert_eq!(
            sink.drain_rows(),
            vec![(out_topic, json!({"a": expected}))],
            "{label}: wrong republished row"
        );
    }
}

async fn run_dispatch_103(id: &str, sql: &str, body: &[u8]) -> Vec<(String, Value)> {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            id.to_string(),
            id.to_string(),
            TopicFilter::new("t/#").expect("valid filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/tr103").expect("valid out topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");
    let _ = engine
        .dispatch_ingress(
            &Topic::new("t/1").expect("valid topic"),
            &Bytes::copy_from_slice(body),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    sink.drain_rows()
}

#[tokio::test]
async fn tr_103_row_12_from_less_rejected() {
    assert!(broker_rules::rule_sql_sources("SELECT 1 + 1").is_err());
    assert!(broker_rules::try_evaluate(Some("SELECT 1 + 1"), None, "t/1", &json!({})).is_err());
}

#[tokio::test]
async fn tr_103_row_13_append_prepend_from_prior_alias() {
    let sql = r#"SELECT payload.x AS b, 1 AS c[-0], 2 AS c[-0], b AS c[0] FROM "t/#""#;
    let (_, p) =
        broker_rules::try_evaluate(Some(sql), None, "t/1", &json!({"x": 0})).expect("eval");
    assert_eq!(p, Some(json!({"b": 0, "c": [0, 1, 2]})));
    assert_eq!(
        run_dispatch_103("r13", sql, br#"{"x":0}"#).await,
        vec![("out/tr103".to_string(), json!({"b": 0, "c": [0, 1, 2]}))]
    );
}

#[tokio::test]
async fn tr_103_row_14_append_prepend_from_empty_array() {
    let sql = r#"SELECT [] AS c, 1 AS c[-0], 2 AS c[-0], 0 AS c[0] FROM "t/#""#;
    let (_, p) = broker_rules::try_evaluate(Some(sql), None, "t/1", &json!({})).expect("eval");
    assert_eq!(p, Some(json!({"c": [0, 1, 2]})));
    assert_eq!(
        run_dispatch_103("r14", sql, b"{}").await,
        vec![("out/tr103".to_string(), json!({"c": [0, 1, 2]}))]
    );
}

#[tokio::test]
async fn tr_103_row_16_dotted_alias_deep_merge_and_bounds() {
    let sql = concat!(
        "SELECT payload, ",
        "map_get('engineWorkTime', payload.params, -1) AS payload.params.engineWorkTime, ",
        "map_get('hydOilTem', payload.params, -1) AS payload.params.hydOilTem ",
        r#"FROM "t/#""#,
    );
    let input = json!({"params": {"engineWorkTime": 55, "rpm": 1200}});
    let expected =
        json!({"payload": {"params": {"engineWorkTime": 55, "hydOilTem": -1, "rpm": 1200}}});
    let (_, p) = broker_rules::try_evaluate(Some(sql), None, "t/1", &input).expect("eval");
    assert_eq!(p, Some(expected.clone()));
    assert_eq!(
        run_dispatch_103(
            "r16",
            sql,
            br#"{"params":{"engineWorkTime":55,"rpm":1200}}"#
        )
        .await,
        vec![("out/tr103".to_string(), expected)]
    );

    let bad = r#"SELECT 0 AS payload.x[10001].y FROM "t/#""#;
    assert!(broker_rules::try_evaluate(Some(bad), None, "t/1", &json!({})).is_err());
    assert!(run_dispatch_103("r16-bad", bad, b"{}").await.is_empty());
}

#[tokio::test]
async fn tr_103_row_17_undefined_equality_and_ordering() {
    let sql_eq = r#"SELECT a, b FROM "t/#" WHERE a = b"#;
    let (m1, p1) = broker_rules::try_evaluate(Some(sql_eq), None, "t/1", &json!({})).expect("eval");
    assert!(m1);
    assert_eq!(p1, Some(json!({"a": null, "b": null})));
    assert_eq!(
        run_dispatch_103("r17a", sql_eq, b"{}").await,
        vec![("out/tr103".to_string(), json!({"a": null, "b": null}))]
    );

    let sql_eq_null = r#"SELECT a FROM "t/#" WHERE a = null"#;
    let (m2, _) =
        broker_rules::try_evaluate(Some(sql_eq_null), None, "t/1", &json!({})).expect("eval");
    assert!(!m2);

    let sql_neq_null = r#"SELECT a FROM "t/#" WHERE a != null"#;
    let (m3, _) =
        broker_rules::try_evaluate(Some(sql_neq_null), None, "t/1", &json!({})).expect("eval");
    assert!(m3);

    let sql_ord = r#"SELECT a < b AS c FROM "t/#""#;
    let (m4, p4) =
        broker_rules::try_evaluate(Some(sql_ord), None, "t/1", &json!({})).expect("eval");
    assert!(m4);
    assert_eq!(p4, Some(json!({"c": false})));

    let sql_gt = r#"SELECT a FROM "t/#" WHERE a > b"#;
    let (m5, _) = broker_rules::try_evaluate(Some(sql_gt), None, "t/1", &json!({})).expect("eval");
    assert!(!m5);
}

#[tokio::test]
async fn tr_103_row_18_where_alias_visibility() {
    let sql = concat!(
        "SELECT payload.cmd AS cmd, payload.meta AS meta ",
        r#"FROM "t/#" WHERE cmd.info = 'tt' AND meta.info = 'tt'"#,
    );
    let input = json!({"cmd": {"info": "tt"}, "meta": {"info": "tt"}});
    let (m, p) = broker_rules::try_evaluate(Some(sql), None, "t/1", &input).expect("eval");
    assert!(m);
    assert_eq!(p, Some(input));
    assert_eq!(
        run_dispatch_103("r18", sql, br#"{"cmd":{"info":"tt"},"meta":{"info":"tt"}}"#,).await,
        vec![(
            "out/tr103".to_string(),
            json!({"cmd": {"info": "tt"}, "meta": {"info": "tt"}})
        )]
    );

    let (miss, _) = broker_rules::try_evaluate(
        Some(sql),
        None,
        "t/1",
        &json!({"cmd": {"info": "no"}, "meta": {"info": "tt"}}),
    )
    .expect("eval");
    assert!(!miss);
}

#[tokio::test]
async fn tr_103_rows_01_to_06_foreach_aliases_context_top_array_and_empty() {
    // Row 1 & 2: FOREACH with explicit AS alias and parent context without DO.
    let sql_no_do = r#"FOREACH payload.sensors AS s FROM "t/#""#;
    let input = json!({"sensors": [{"id": 1}, {"id": 2}]});
    let (m, p) = broker_rules::try_evaluate(Some(sql_no_do), None, "t/1", &input).expect("eval");
    assert!(m);
    let rows = p.expect("rows").as_array().cloned().expect("array");
    assert_eq!(rows.len(), 2);
    for (i, id_val) in [1, 2].into_iter().enumerate() {
        let obj = rows[i].as_object().expect("row object");
        assert_eq!(obj.get("s"), Some(&json!({"id": id_val})));
        assert_eq!(obj.get("topic"), Some(&json!("t/1")));
        assert_eq!(obj.get("metadata"), Some(&json!({"rule_id": "dry-run"})));
        assert_eq!(obj.get("user_properties"), Some(&json!({})));
        assert!(obj.get("timestamp").and_then(Value::as_i64).is_some());
        assert!(!obj.contains_key("clientid"));
    }
    let live = run_dispatch_103("r1", sql_no_do, br#"{"sensors":[{"id":1},{"id":2}]}"#).await;
    assert_eq!(live.len(), 2);
    assert_eq!(live[0].1["s"], json!({"id": 1}));
    assert_eq!(live[0].1["metadata"], json!({"rule_id": "r1"}));

    // Row 3: top-level JSON array payload and JSON-encoded array string.
    let sql_top = r#"FOREACH payload AS item DO item.data AS next_data FROM "t/#""#;
    let top_arr = json!([{"data": "value1"}, {"data": "value2"}]);
    let (_, p_top) =
        broker_rules::try_evaluate(Some(sql_top), None, "t/1", &top_arr).expect("eval");
    assert_eq!(
        p_top,
        Some(json!([{"next_data": "value1"}, {"next_data": "value2"}]))
    );
    let top_str = json!(r#"[{"data":"value1"},{"data":"value2"}]"#);
    let (_, p_str) =
        broker_rules::try_evaluate(Some(sql_top), None, "t/1", &top_str).expect("eval");
    assert_eq!(
        p_str,
        Some(json!([{"next_data": "value1"}, {"next_data": "value2"}]))
    );
    assert_eq!(
        run_dispatch_103("r3", sql_top, br#"[{"data":"value1"},{"data":"value2"}]"#).await,
        vec![
            ("out/tr103".to_string(), json!({"next_data": "value1"})),
            ("out/tr103".to_string(), json!({"next_data": "value2"})),
        ]
    );

    // Row 4 & 5: DO and INCASE bind explicit alias and default "item".
    let sql_incase = r#"FOREACH payload.sensors AS s DO s.v AS val INCASE s.v > 1 FROM "t/#""#;
    let (_, p_incase) = broker_rules::try_evaluate(
        Some(sql_incase),
        None,
        "t/1",
        &json!({"sensors": [{"v": 1}, {"v": 2}]}),
    )
    .expect("eval");
    assert_eq!(p_incase, Some(json!([{"val": 2}])));
    assert_eq!(
        run_dispatch_103("r4", sql_incase, br#"{"sensors":[{"v":1},{"v":2}]}"#,).await,
        vec![("out/tr103".to_string(), json!({"val": 2}))]
    );

    // Row 6 & 10: empty array, non-array, or INCASE filtering all yields [] and 0 dispatches.
    for empty_in in [
        json!({"sensors": []}),
        json!({"sensors": 42}),
        json!({"sensors": [{"v": 0}]}),
    ] {
        let (em, ep) =
            broker_rules::try_evaluate(Some(sql_incase), None, "t/1", &empty_in).expect("eval");
        assert!(em);
        assert_eq!(ep, Some(json!([])));
    }
    assert!(run_dispatch_103("r6", sql_incase, br#"{"sensors":[]}"#)
        .await
        .is_empty());
}

#[tokio::test]
async fn tr_103_rows_08_09_cascaded_foreach_two_phase_where_and_bounds() {
    let sql = concat!(
        "FOREACH json_decode(payload) AS p, p.sensors AS s, s.collection AS c, ",
        "sublist(2, 1, c.info) AS info ",
        "DO p.id AS id, info.name AS name ",
        r#"INCASE info.active = true FROM "t/#" WHERE s.page = '2'"#,
    );
    let raw_match = r#"{"id":7,"sensors":{"page":"2","collection":{"info":[{"name":"a","active":true},{"name":"b","active":true}]}}}"#;
    let (m, p) =
        broker_rules::try_evaluate(Some(sql), None, "t/1", &json!(raw_match)).expect("eval");
    assert!(m);
    assert_eq!(p, Some(json!([{"id": 7, "name": "b"}])));
    assert_eq!(
        run_dispatch_103("r8", sql, raw_match.as_bytes()).await,
        vec![("out/tr103".to_string(), json!({"id": 7, "name": "b"}))]
    );

    // Phase-1 WHERE false returns (false, None).
    let raw_miss = r#"{"id":7,"sensors":{"page":"1","collection":{"info":[{"name":"a","active":true},{"name":"b","active":true}]}}}"#;
    let (mm, mp) =
        broker_rules::try_evaluate(Some(sql), None, "t/1", &json!(raw_miss)).expect("eval");
    assert!(!mm);
    assert_eq!(mp, None);

    // Phase-2 WHERE filtering all expanded elements returns (true, Some([])).
    let sql_p2 = r#"FOREACH payload.items AS it DO it AS v FROM "t/#" WHERE it > 10"#;
    let (m2, p2) = broker_rules::try_evaluate(Some(sql_p2), None, "t/1", &json!({"items": [1, 2]}))
        .expect("eval");
    assert!(m2);
    assert_eq!(p2, Some(json!([])));

    // Bound: > 32 bindings fails SQL parsing.
    let too_many_bindings = (0..33)
        .map(|i| format!("payload.a AS b{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let bad_sql = format!(r#"FOREACH {too_many_bindings} FROM "t/#""#);
    assert!(broker_rules::try_evaluate(Some(&bad_sql), None, "t/1", &json!({})).is_err());

    // Bound: > 10_000 emitted rows fails evaluation and increments failed_cnt on ingress.
    let overflow_sql = r#"FOREACH [1..200] AS a, [1..60] AS b DO a AS a FROM "t/#""#;
    assert!(broker_rules::try_evaluate(Some(overflow_sql), None, "t/1", &json!({})).is_err());
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            "r8-over".to_string(),
            "r8-over".to_string(),
            TopicFilter::new("t/#").expect("valid filter"),
            Some(overflow_sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/tr103").expect("valid out"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");
    engine
        .dispatch_ingress(
            &Topic::new("t/1").expect("t/1"),
            &Bytes::from_static(b"{}"),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(sink.drain_rows().is_empty());
    let stored = engine.get_rule("r8-over").expect("rule stored");
    assert_eq!(
        stored.failed_cnt.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[tokio::test]
async fn tr_103_rows_07_15_context_injection_and_select_star_stripping() {
    // Row 7: SELECT payload omits metadata; SELECT payload, metadata includes it.
    let (_, p_only) = broker_rules::try_evaluate(
        Some(r#"SELECT payload FROM "t/#""#),
        None,
        "t/1",
        &json!({"x": 1}),
    )
    .expect("eval");
    assert_eq!(p_only, Some(json!({"payload": {"x": 1}})));

    let (_, p_meta) = broker_rules::try_evaluate(
        Some(r#"SELECT payload, metadata FROM "t/#""#),
        None,
        "t/1",
        &json!({"x": 1}),
    )
    .expect("eval");
    assert_eq!(
        p_meta,
        Some(json!({"payload": {"x": 1}, "metadata": {"rule_id": "dry-run"}}))
    );

    // Row 15: SELECT * keeps caller-provided context keys and strips synthetic ones.
    let (_, p_star) = broker_rules::try_evaluate(
        Some(r#"SELECT * FROM "t/#""#),
        None,
        "t/1",
        &json!({"a": 1, "metadata": {"custom": true}}),
    )
    .expect("eval");
    assert_eq!(p_star, Some(json!({"a": 1, "metadata": {"custom": true}})));

    // Plain non-JSON string preserves payload under SELECT *.
    let (_, p_str) = broker_rules::try_evaluate(
        Some(r#"SELECT * FROM "t/#""#),
        None,
        "t/1",
        &json!("plain-text"),
    )
    .expect("eval");
    assert_eq!(p_str, Some(json!({"payload": "plain-text"})));
    assert_eq!(
        run_dispatch_103(
            "r15",
            r#"SELECT payload, metadata FROM "t/#""#,
            br#"{"x":1}"#
        )
        .await,
        vec![(
            "out/tr103".to_string(),
            json!({"payload": {"x": 1}, "metadata": {"rule_id": "r15"}})
        )]
    );
}

#[tokio::test]
async fn tr_103_row_11_malformed_json_payload_traversal_errors() {
    let sql_sel = r#"SELECT payload.a[1..4] AS c FROM "t/#""#;
    let bad_sel = json!(r#"{"x":[0,1,2,3,}"#);
    assert!(broker_rules::try_evaluate(Some(sql_sel), None, "t/1", &bad_sel).is_err());

    let sql_fe = r#"FOREACH payload.sensors DO item.cmd AS msg_type FROM "t/#""#;
    let bad_fe = json!(r#"{"sensors": [{"cmd":"1"} {"cmd":}]}"#);
    assert!(broker_rules::try_evaluate(Some(sql_fe), None, "t/1", &bad_fe).is_err());

    // Raw SELECT payload without traversal succeeds.
    let (m, p) =
        broker_rules::try_evaluate(Some(r#"SELECT payload FROM "t/#""#), None, "t/1", &bad_sel)
            .expect("raw payload succeeds");
    assert!(m);
    assert_eq!(p, Some(json!({"payload": r#"{"x":[0,1,2,3,}"#})));

    // Live ingress drops malformed payload and increments failed_cnt.
    assert!(run_dispatch_103("r11", sql_sel, br#"{"x":[0,1,2,3,}"#)
        .await
        .is_empty());
}

#[tokio::test]
async fn tr_103_row_20_std_jq_subset_and_error_handling() {
    let sql_pipe =
        r#"SELECT jq('.a|.[]', payload) AS jq_action, jq_action[1].b AS first_b FROM "t/#""#;
    let raw = r#"{"a": [{"b": 1}, {"b": 2}, {"b": 3}]}"#;
    let (m, p) =
        broker_rules::try_evaluate(Some(sql_pipe), None, "t/1", &json!(raw)).expect("eval");
    assert!(m);
    assert_eq!(
        p,
        Some(json!({"jq_action": [{"b": 1}, {"b": 2}, {"b": 3}], "first_b": 1}))
    );

    let sql_add = r#"SELECT jq('.what + .what', payload) AS res FROM "t/#""#;
    let (_, p_add) =
        broker_rules::try_evaluate(Some(sql_add), None, "t/1", &json!({"what": 4})).expect("eval");
    assert_eq!(p_add, Some(json!({"res": [8]})));

    assert_eq!(
        run_dispatch_103("r20", sql_add, br#"{"what":4}"#).await,
        vec![("out/tr103".to_string(), json!({"res": [8]}))]
    );

    // Invalid jq filter returns Err in try_evaluate.
    let bad_jq = r#"SELECT jq('.a | [', payload) AS res FROM "t/#""#;
    assert!(broker_rules::try_evaluate(Some(bad_jq), None, "t/1", &json!({"a": 1})).is_err());
}
