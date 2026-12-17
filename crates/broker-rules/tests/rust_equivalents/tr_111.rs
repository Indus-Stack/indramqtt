//! Rule-engine tests for array length/nth/sublist, string case/pad/reverse/split,
//! map constructors/accessors/entries/range mapping, math functions, and proc_dict state.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// Relative tolerance for IEEE-754 f64 comparisons across math SQL functions.
const FLOAT_TOLERANCE: f64 = 1e-12;

struct RecordingSink {
    published: Mutex<Vec<(String, Bytes)>>,
}

impl RecordingSink {
    fn new() -> Self {
        Self {
            published: Mutex::new(Vec::new()),
        }
    }

    fn drain_json(&self) -> Vec<(String, Value)> {
        let items = {
            let mut guard = self.published.lock().expect("recording sink lock");
            std::mem::take(&mut *guard)
        };
        items
            .into_iter()
            .map(|(topic, bytes)| {
                let value: Value =
                    serde_json::from_slice(&bytes).expect("republished payload parses as JSON");
                (topic, value)
            })
            .collect()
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
        self.published
            .lock()
            .expect("recording sink lock")
            .push((topic.as_str().to_string(), payload));
        Ok(())
    }
}

fn eval_match(sql: &str, topic: &str, payload: &Value) -> Value {
    let (matched, projected) =
        broker_rules::try_evaluate(Some(sql), None, topic, payload).expect("SQL evaluates");
    assert!(matched, "SQL matches topic {topic}");
    projected.expect("matched SQL returns projected row")
}

fn assert_t(sql: &str, payload: &Value, expected: Value) {
    assert_eq!(eval_match(sql, "t/1", payload), expected, "SQL {sql:?}");
}

fn assert_sel(expr: &str, payload: &Value, want: Value) {
    let sql = format!(r#"SELECT {expr} AS v FROM "t/#""#);
    assert_eq!(
        eval_match(&sql, "t/1", payload),
        json!({"v": want}),
        "{expr}"
    );
}

fn assert_close(row: &Value, field: &str, want: f64, ctx: &str) {
    let got = row
        .get(field)
        .and_then(Value::as_f64)
        .unwrap_or_else(|| panic!("field {field} missing float in {ctx}: {row}"));
    let limit = FLOAT_TOLERANCE * want.abs().max(1.0);
    assert!(
        (got - want).abs() <= limit,
        "field {field} mismatch in {ctx}: got {got}, want {want}"
    );
}

async fn dispatch_single(rule_id: &str, sql: &str, topic: &str, payload: &[u8]) -> Value {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            rule_id.to_string(),
            rule_id.to_string(),
            TopicFilter::new("t/#").expect("rule filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/tr111").expect("out/tr111 topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");
    let matched = engine
        .dispatch_ingress(
            &Topic::new(topic).expect("publish topic"),
            &Bytes::copy_from_slice(payload),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1, "rule {rule_id} matches one ingress message");
    let rows = sink.drain_json();
    assert_eq!(rows.len(), 1, "rule {rule_id} republishes one row");
    assert_eq!(rows[0].0, "out/tr111");
    rows.into_iter().next().expect("single row").1
}

// length returns the element count for non-empty and empty arrays.

#[tokio::test]
async fn tr_111_length_counts_non_empty_and_empty_arrays() {
    let sql = r#"SELECT length(payload.items) AS n FROM "t/#""#;

    assert_t(sql, &json!({"items": [10, 20, 30, 40]}), json!({"n": 4}));
    assert_t(sql, &json!({"items": [99]}), json!({"n": 1}));
    assert_t(sql, &json!({"items": []}), json!({"n": 0}));
    assert_t(sql, &json!({"items": 42}), json!({"n": null}));
    assert_sel("length()", &json!({}), Value::Null);

    let got_many = dispatch_single("len-many", sql, "t/1", br#"{"items":[10,20,30,40]}"#).await;
    assert_eq!(got_many, json!({"n": 4}));
    let got_empty = dispatch_single("len-empty", sql, "t/1", br#"{"items":[]}"#).await;
    assert_eq!(got_empty, json!({"n": 0}));
}

// upper and lower convert letter case while keeping digits unchanged.

#[tokio::test]
async fn tr_111_lower_and_upper_convert_letter_case() {
    let sql = r#"SELECT upper(payload.u) AS up, lower(payload.l) AS lo FROM "t/#""#;

    assert_t(
        sql,
        &json!({"u": "pqrs8", "l": "9PQRS"}),
        json!({"up": "PQRS8", "lo": "9pqrs"}),
    );
    assert_t(
        sql,
        &json!({"u": "MiXeD7", "l": "MiXeD7"}),
        json!({"up": "MIXED7", "lo": "mixed7"}),
    );
    assert_sel("upper('xy3')", &json!({}), json!("XY3"));
    assert_sel("lower('4XY')", &json!({}), json!("4xy"));

    let got = dispatch_single("case-conv", sql, "t/1", br#"{"u":"pqrs8","l":"9PQRS"}"#).await;
    assert_eq!(got, json!({"up": "PQRS8", "lo": "9pqrs"}));
}

// map builds an object from key-value pair lists or JSON strings and rejects invalid inputs.

#[tokio::test]
async fn tr_111_map_builds_objects_from_pairs_and_json() {
    let sql = r#"SELECT map(payload.src) AS out FROM "t/#""#;

    assert_t(
        sql,
        &json!({"src": [["rev", "3.0"], ["node", "alpha"]]}),
        json!({"out": {"rev": "3.0", "node": "alpha"}}),
    );
    assert_t(sql, &json!({"src": r#"{"k":7}"#}), json!({"out": {"k": 7}}));
    assert_t(
        sql,
        &json!({"src": {"m": true}}),
        json!({"out": {"m": true}}),
    );
    assert_t(sql, &json!({"src": "plain"}), json!({"out": null}));
    assert_t(sql, &json!({"src": 3.5}), json!({"out": null}));
    assert_t(sql, &json!({"src": [["solo"]]}), json!({"out": null}));
    assert_sel("map()", &json!({}), Value::Null);

    let got = dispatch_single(
        "map-pairs",
        sql,
        "t/1",
        br#"{"src":[["rev","3.0"],["node","alpha"]]}"#,
    )
    .await;
    assert_eq!(got, json!({"out": {"rev": "3.0", "node": "alpha"}}));
}

// map_get reads top-level and dotted nested keys and returns null when absent.

#[tokio::test]
async fn tr_111_map_get_reads_flat_and_dotted_paths() {
    let sql = r#"SELECT map_get(payload.k, payload.m) AS out FROM "t/#""#;

    assert_t(sql, &json!({"k": "k", "m": {"k": 7}}), json!({"out": 7}));
    assert_t(sql, &json!({"k": "k", "m": {}}), json!({"out": null}));
    assert_t(
        sql,
        &json!({"k": "p.q", "m": {"p": {"q": 7}}}),
        json!({"out": 7}),
    );
    assert_t(
        sql,
        &json!({"k": "p.r", "m": {"p": {"q": 7}}}),
        json!({"out": null}),
    );
    assert_sel(
        "map_get('p.r', payload.m, 99)",
        &json!({"m": {"p": {"q": 7}}}),
        json!(99),
    );

    let got = dispatch_single(
        "map-get-nested",
        sql,
        "t/1",
        br#"{"k":"p.q","m":{"p":{"q":7}}}"#,
    )
    .await;
    assert_eq!(got, json!({"out": 7}));
}

// map_put inserts, overwrites, and creates nested paths without dropping sibling keys.

#[tokio::test]
async fn tr_111_map_put_sets_flat_and_nested_paths() {
    let sql = r#"SELECT map_put(payload.k, payload.v, payload.m) AS out FROM "t/#""#;

    assert_t(
        sql,
        &json!({"k": "k", "v": 7, "m": {}}),
        json!({"out": {"k": 7}}),
    );
    assert_t(
        sql,
        &json!({"k": "k", "v": 12, "m": {"k": 7}}),
        json!({"out": {"k": 12}}),
    );
    assert_t(
        sql,
        &json!({"k": "p.q", "v": 7, "m": {}}),
        json!({"out": {"p": {"q": 7}}}),
    );
    assert_t(
        sql,
        &json!({"k": "p.r", "v": 15, "m": {"p": {"q": 7}}}),
        json!({"out": {"p": {"q": 7, "r": 15}}}),
    );
    assert_sel("map_put('k', 1)", &json!({}), Value::Null);

    let got = dispatch_single(
        "map-put-sibling",
        sql,
        "t/1",
        br#"{"k":"p.r","v":15,"m":{"p":{"q":7}}}"#,
    )
    .await;
    assert_eq!(got, json!({"out": {"p": {"q": 7, "r": 15}}}));
}

// map_to_entries converts empty objects, populated objects, and JSON object strings into entry lists.

#[tokio::test]
async fn tr_111_map_to_entries_converts_objects_and_json() {
    let sql = r#"SELECT map_to_entries(payload.m) AS out FROM "t/#""#;

    assert_t(sql, &json!({"m": {}}), json!({"out": []}));
    assert_sel("map_to_entries(1)", &json!({}), Value::Null);

    for payload in [
        json!({"m": {"x": 7, "y": "tag"}}),
        json!({"m": r#"{"x":7,"y":"tag"}"#}),
    ] {
        let row = eval_match(sql, "t/1", &payload);
        let entries = row
            .get("out")
            .and_then(Value::as_array)
            .expect("map_to_entries returns array");
        assert_eq!(entries.len(), 2);
        assert!(entries.contains(&json!({"key": "x", "value": 7})));
        assert!(entries.contains(&json!({"key": "y", "value": "tag"})));
    }

    let got = dispatch_single(
        "map-entries",
        sql,
        "t/1",
        br#"{"m":"{\"x\":7,\"y\":\"tag\"}"}"#,
    )
    .await;
    let entries = got
        .get("out")
        .and_then(Value::as_array)
        .expect("republished entries array");
    assert_eq!(entries.len(), 2);
    assert!(entries.contains(&json!({"key": "x", "value": 7})));
    assert!(entries.contains(&json!({"key": "y", "value": "tag"})));
}

// map_to_range maps integers and big-endian byte strings into [min, max] and rejects bad bounds.

#[tokio::test]
async fn tr_111_map_to_range_maps_numbers_and_bytes() {
    let sql = r#"SELECT map_to_range(payload.v, payload.lo, payload.hi) AS out FROM "t/#""#;

    assert_t(sql, &json!({"v": 11, "lo": 0, "hi": 3}), json!({"out": 3}));
    assert_t(sql, &json!({"v": 8, "lo": 0, "hi": 3}), json!({"out": 0}));
    assert_t(sql, &json!({"v": 9, "lo": 9, "hi": 9}), json!({"out": 9}));
    assert_t(
        sql,
        &json!({"v": "\u{0002}", "lo": 0, "hi": 3}),
        json!({"out": 2}),
    );
    // ASCII 'e' is 101; 0 + (101 % 4) = 1.
    assert_t(sql, &json!({"v": "e", "lo": 0, "hi": 3}), json!({"out": 1}));
    assert_t(
        sql,
        &json!({"v": 11, "lo": 3, "hi": 0}),
        json!({"out": null}),
    );
    assert_t(
        sql,
        &json!({"v": null, "lo": 0, "hi": 3}),
        json!({"out": null}),
    );
    assert_sel("map_to_range(11, 0)", &json!({}), Value::Null);

    let got = dispatch_single("map-range", sql, "t/1", br#"{"v":"e","lo":0,"hi":3}"#).await;
    assert_eq!(got, json!({"out": 1}));
}

// Math SQL functions match IEEE-754 f64 results on positive numeric inputs.

#[tokio::test]
async fn tr_111_math_functions_match_f64_operations() {
    let sql = concat!(
        "SELECT ",
        "acosh(payload.x) AS v_acosh, ",
        "asinh(payload.x) AS v_asinh, ",
        "atan(payload.x) AS v_atan, ",
        "ceil(payload.x) AS v_ceil, ",
        "cos(payload.x) AS v_cos, ",
        "cosh(payload.x) AS v_cosh, ",
        "exp(payload.x) AS v_exp, ",
        "floor(payload.x) AS v_floor, ",
        "fmod(payload.x, payload.y) AS v_fmod, ",
        "log(payload.x) AS v_log, ",
        "log10(payload.x) AS v_log10, ",
        "log2(payload.x) AS v_log2, ",
        "sin(payload.x) AS v_sin, ",
        "sinh(payload.x) AS v_sinh, ",
        "sqrt(payload.x) AS v_sqrt, ",
        "tan(payload.x) AS v_tan, ",
        "tanh(payload.x) AS v_tanh ",
        r#"FROM "t/#""#,
    );

    let samples = [
        (json!(1), json!(1), 1.0_f64, 1.0_f64),
        (json!(2), json!(3), 2.0, 3.0),
        (json!(2.25), json!(1.5), 2.25, 1.5),
        (json!(5), json!(2), 5.0, 2.0),
        (json!(10), json!(4), 10.0, 4.0),
    ];
    for (x, y, xf, yf) in samples {
        let row = eval_match(sql, "t/1", &json!({"x": x, "y": y}));
        let ctx = format!("x={xf}, y={yf}");
        assert_close(&row, "v_acosh", xf.acosh(), &ctx);
        assert_close(&row, "v_asinh", xf.asinh(), &ctx);
        assert_close(&row, "v_atan", xf.atan(), &ctx);
        assert_close(&row, "v_ceil", xf.ceil(), &ctx);
        assert_close(&row, "v_cos", xf.cos(), &ctx);
        assert_close(&row, "v_cosh", xf.cosh(), &ctx);
        assert_close(&row, "v_exp", xf.exp(), &ctx);
        assert_close(&row, "v_floor", xf.floor(), &ctx);
        assert_close(&row, "v_fmod", xf - (xf / yf).trunc() * yf, &ctx);
        assert_close(&row, "v_log", xf.ln(), &ctx);
        assert_close(&row, "v_log10", xf.log10(), &ctx);
        assert_close(&row, "v_log2", xf.log2(), &ctx);
        assert_close(&row, "v_sin", xf.sin(), &ctx);
        assert_close(&row, "v_sinh", xf.sinh(), &ctx);
        assert_close(&row, "v_sqrt", xf.sqrt(), &ctx);
        assert_close(&row, "v_tan", xf.tan(), &ctx);
        assert_close(&row, "v_tanh", xf.tanh(), &ctx);
    }

    let got = dispatch_single("math-all", sql, "t/1", br#"{"x":10.25,"y":4}"#).await;
    assert_close(&got, "v_ceil", 11.0, "dispatch x=10.25");
    assert_close(&got, "v_floor", 10.0, "dispatch x=10.25");
    assert_close(&got, "v_log", 10.25_f64.ln(), "dispatch x=10.25");
    assert_close(&got, "v_log10", 10.25_f64.log10(), "dispatch x=10.25");
    assert_close(&got, "v_fmod", 2.25, "dispatch x=10.25, y=4");
    assert_close(&got, "v_acosh", 10.25_f64.acosh(), "dispatch x=10.25");
}

// mget reads literal flat keys from objects and JSON strings without splitting on dots.

#[tokio::test]
async fn tr_111_mget_reads_flat_keys_from_objects_and_json() {
    let sql = r#"SELECT mget(payload.k, payload.m) AS out FROM "t/#""#;

    assert_t(sql, &json!({"k": "k", "m": {"k": 7}}), json!({"out": 7}));
    assert_t(
        sql,
        &json!({"k": "k", "m": r#"{"k" : 7}"#}),
        json!({"out": 7}),
    );
    assert_t(
        sql,
        &json!({"k": "p.q", "m": {"p.q": 7}}),
        json!({"out": 7}),
    );
    assert_t(
        sql,
        &json!({"k": "p.q", "m": {"p": {"q": 7}}}),
        json!({"out": null}),
    );
    assert_t(sql, &json!({"k": "k", "m": {}}), json!({"out": null}));
    assert_sel("mget('k', payload.m, 5)", &json!({"m": {}}), json!(5));

    let got = dispatch_single("mget-flat", sql, "t/1", br#"{"k":"p.q","m":{"p.q":7}}"#).await;
    assert_eq!(got, json!({"out": 7}));
}

// mput inserts and overwrites literal flat keys in objects and JSON strings.

#[tokio::test]
async fn tr_111_mput_writes_flat_keys_in_objects_and_json() {
    let sql = r#"SELECT mput(payload.k, payload.v, payload.m) AS out FROM "t/#""#;

    assert_t(
        sql,
        &json!({"k": "k", "v": 7, "m": {}}),
        json!({"out": {"k": 7}}),
    );
    assert_t(
        sql,
        &json!({"k": "k", "v": 12, "m": {"k": 7}}),
        json!({"out": {"k": 12}}),
    );
    assert_t(
        sql,
        &json!({"k": "k", "v": 12, "m": r#"{"k" : 7}"#}),
        json!({"out": {"k": 12}}),
    );
    assert_t(
        sql,
        &json!({"k": "p.q", "v": 12, "m": {"p.q": 7}}),
        json!({"out": {"p.q": 12}}),
    );
    assert_sel("mput('k', 1)", &json!({}), Value::Null);

    let got = dispatch_single(
        "mput-json",
        sql,
        "t/1",
        br#"{"k":"k","v":12,"m":"{\"k\" : 7}"}"#,
    )
    .await;
    assert_eq!(got, json!({"out": {"k": 12}}));
}

// nth returns the 1-based element of an array and returns empty string out of bounds.

#[tokio::test]
async fn tr_111_nth_returns_one_based_array_elements() {
    let sql = r#"SELECT nth(payload.idx, payload.items) AS out FROM "t/#""#;

    assert_t(
        sql,
        &json!({"idx": 2, "items": [10, 20, 30, 40]}),
        json!({"out": 20}),
    );
    assert_t(
        sql,
        &json!({"idx": 4, "items": [10, 20, 30, 40]}),
        json!({"out": 40}),
    );
    assert_t(
        sql,
        &json!({"idx": 1, "items": [10, 20, 30, 40]}),
        json!({"out": 10}),
    );
    assert_t(
        sql,
        &json!({"idx": 5, "items": [10, 20, 30, 40]}),
        json!({"out": ""}),
    );
    assert_sel("nth(2, 99)", &json!({}), Value::Null);

    let got = dispatch_single(
        "nth-four",
        sql,
        "t/1",
        br#"{"idx":4,"items":[10,20,30,40]}"#,
    )
    .await;
    assert_eq!(got, json!({"out": 40}));
}

// pad aligns strings with spaces on trailing, both, and leading sides and preserves strings at width 0.

#[tokio::test]
async fn tr_111_pad_aligns_strings_with_spaces() {
    let sql2 = r#"SELECT pad(payload.s, payload.w) AS out FROM "t/#""#;
    let sql3 = r#"SELECT pad(payload.s, payload.w, payload.side) AS out FROM "t/#""#;

    assert_t(sql2, &json!({"s": "xyz", "w": 5}), json!({"out": "xyz  "}));
    assert_t(sql2, &json!({"s": "xyz", "w": 0}), json!({"out": "xyz"}));
    assert_t(
        sql3,
        &json!({"s": "xyz", "w": 5, "side": "trailing"}),
        json!({"out": "xyz  "}),
    );
    assert_t(
        sql3,
        &json!({"s": "xyz", "w": 0, "side": "trailing"}),
        json!({"out": "xyz"}),
    );
    assert_t(
        sql3,
        &json!({"s": "xyz", "w": 5, "side": "both"}),
        json!({"out": " xyz "}),
    );
    assert_t(
        sql3,
        &json!({"s": "xyz", "w": 0, "side": "both"}),
        json!({"out": "xyz"}),
    );
    assert_t(
        sql3,
        &json!({"s": "xyz", "w": 5, "side": "leading"}),
        json!({"out": "  xyz"}),
    );
    assert_t(
        sql3,
        &json!({"s": "xyz", "w": 0, "side": "leading"}),
        json!({"out": "xyz"}),
    );
    assert_sel("pad('xyz', -1)", &json!({}), Value::Null);

    let got = dispatch_single(
        "pad-both",
        sql3,
        "t/1",
        br#"{"s":"xyz","w":5,"side":"both"}"#,
    )
    .await;
    assert_eq!(got, json!({"out": " xyz "}));
}

// proc_dict_get, proc_dict_put, and proc_dict_del store, read, isolate, and remove rule-local state.

#[tokio::test]
async fn tr_111_proc_dict_put_get_del_lifecycle() {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let main_sql = concat!(
        "SELECT CASE payload.op ",
        "WHEN 'get' THEN proc_dict_get(payload.k) ",
        "WHEN 'put' THEN proc_dict_put(payload.k, payload.v) ",
        "WHEN 'del' THEN proc_dict_del(payload.k) ",
        r#"END AS out FROM "t/pd""#,
    );
    let other_sql = r#"SELECT proc_dict_get(payload.k) AS out FROM "t/pd-other""#;

    engine
        .create_rule_with_id(
            "tr111-pd-main".to_string(),
            "tr111-pd-main".to_string(),
            TopicFilter::new("t/pd").expect("pd filter"),
            Some(main_sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/pd-main").expect("out/pd-main topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("main proc_dict rule creates");
    engine
        .create_rule_with_id(
            "tr111-pd-other".to_string(),
            "tr111-pd-other".to_string(),
            TopicFilter::new("t/pd-other").expect("pd-other filter"),
            Some(other_sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/pd-other").expect("out/pd-other topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("other proc_dict rule creates");

    let main_topic = Topic::new("t/pd").expect("t/pd topic");
    let other_topic = Topic::new("t/pd-other").expect("t/pd-other topic");
    let steps: [(&Topic, &[u8], &str, Value); 6] = [
        (
            &main_topic,
            br#"{"op":"get","k":"tr111_slot_k"}"#,
            "out/pd-main",
            json!({"out": null}),
        ),
        (
            &main_topic,
            br#"{"op":"put","k":"tr111_slot_k","v":77}"#,
            "out/pd-main",
            json!({"out": 77}),
        ),
        (
            &main_topic,
            br#"{"op":"get","k":"tr111_slot_k"}"#,
            "out/pd-main",
            json!({"out": 77}),
        ),
        (
            &other_topic,
            br#"{"k":"tr111_slot_k"}"#,
            "out/pd-other",
            json!({"out": null}),
        ),
        (
            &main_topic,
            br#"{"op":"del","k":"tr111_slot_k"}"#,
            "out/pd-main",
            json!({"out": 77}),
        ),
        (
            &main_topic,
            br#"{"op":"get","k":"tr111_slot_k"}"#,
            "out/pd-main",
            json!({"out": null}),
        ),
    ];

    for (topic, body, want_topic, want_row) in steps {
        let matched = engine
            .dispatch_ingress(
                topic,
                &Bytes::copy_from_slice(body),
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(matched, 1);
        let rows = sink.drain_json();
        assert_eq!(rows, vec![(want_topic.to_string(), want_row)]);
    }
}

// reverse inverts the character order of strings.

#[tokio::test]
async fn tr_111_reverse_inverts_character_order() {
    let sql = r#"SELECT reverse(payload.s) AS out FROM "t/#""#;

    assert_t(sql, &json!({"s": "pqrs"}), json!({"out": "srqp"}));
    assert_t(sql, &json!({"s": "5678"}), json!({"out": "8765"}));
    assert_t(sql, &json!({"s": ""}), json!({"out": ""}));
    assert_sel("reverse('mnop')", &json!({}), json!("ponm"));

    let got = dispatch_single("rev-str", sql, "t/1", br#"{"s":"pqrs"}"#).await;
    assert_eq!(got, json!({"out": "srqp"}));
}

// sublist slices arrays by length or 1-based start and length with clamping past the end.

#[tokio::test]
async fn tr_111_sublist_extracts_array_ranges_with_clamping() {
    let sql2 = r#"SELECT sublist(payload.n, payload.items) AS out FROM "t/#""#;
    let sql3 = r#"SELECT sublist(payload.start, payload.len, payload.items) AS out FROM "t/#""#;

    assert_t(
        sql2,
        &json!({"n": 4, "items": [10, 20, 30, 40]}),
        json!({"out": [10, 20, 30, 40]}),
    );
    assert_t(
        sql2,
        &json!({"n": 2, "items": [10, 20, 30, 40]}),
        json!({"out": [10, 20]}),
    );
    assert_t(
        sql3,
        &json!({"start": 4, "len": 1, "items": [10, 20, 30, 40]}),
        json!({"out": [40]}),
    );
    assert_t(
        sql3,
        &json!({"start": 4, "len": 2, "items": [10, 20, 30, 40]}),
        json!({"out": [40]}),
    );
    assert_t(
        sql3,
        &json!({"start": 5, "len": 2, "items": [10, 20, 30, 40]}),
        json!({"out": []}),
    );
    assert_t(
        sql3,
        &json!({"start": 2, "len": 2, "items": [10, 20, 30, 40]}),
        json!({"out": [20, 30]}),
    );
    assert_t(
        sql3,
        &json!({"start": 1, "len": 1, "items": [10, 20, 30, 40]}),
        json!({"out": [10]}),
    );
    assert_sel(
        "sublist(-1, payload.items)",
        &json!({"items": [10]}),
        Value::Null,
    );

    let got = dispatch_single(
        "sublist-mid",
        sql3,
        "t/1",
        br#"{"start":2,"len":2,"items":[10,20,30,40]}"#,
    )
    .await;
    assert_eq!(got, json!({"out": [20, 30]}));
}

// split drops empty segments on repeated or edge separators while preserving whitespace and newlines.

#[tokio::test]
async fn tr_111_split_drops_empty_segments_and_keeps_whitespace() {
    let sql = r#"SELECT split(payload.s, payload.sep) AS out FROM "t/#""#;

    assert_t(sql, &json!({"s": "", "sep": "/"}), json!({"out": []}));
    assert_t(sql, &json!({"s": "/", "sep": "/"}), json!({"out": []}));
    assert_t(
        sql,
        &json!({"s": "/p/q/r", "sep": "/"}),
        json!({"out": ["p", "q", "r"]}),
    );
    assert_t(
        sql,
        &json!({"s": "/p/q//r/", "sep": "/"}),
        json!({"out": ["p", "q", "r"]}),
    );
    assert_t(
        sql,
        &json!({"s": "p,q,r", "sep": ","}),
        json!({"out": ["p", "q", "r"]}),
    );
    assert_t(
        sql,
        &json!({"s": "p, q ,r", "sep": ","}),
        json!({"out": ["p", " q ", "r"]}),
    );
    assert_t(
        sql,
        &json!({"s": "p,q,r\n", "sep": ","}),
        json!({"out": ["p", "q", "r\n"]}),
    );
    assert_t(
        sql,
        &json!({"s": "p,q,r\r\n", "sep": ","}),
        json!({"out": ["p", "q", "r\r\n"]}),
    );
    assert_sel("split('p,q', '')", &json!({}), Value::Null);

    let got = dispatch_single("split-all", sql, "t/1", br#"{"s":"/p/q//r/","sep":"/"}"#).await;
    assert_eq!(got, json!({"out": ["p", "q", "r"]}));
}

#[tokio::test]
async fn tr_111_row_6_map_put_nested_and_scalar() {
    let sql = r#"SELECT map_put('a.b', 2, payload.m) AS nested, map_put('x', 1, 'scalar') AS built FROM "t/#""#;
    assert_t(
        sql,
        &json!({"m": {"a": "{\"keep\":1}"}}),
        json!({"nested": {"a": {"keep": 1, "b": 2}}, "built": {"x": 1}}),
    );
    let got = dispatch_single("tr111-r6", sql, "t/mput", br#"{"m":{"a":"{\"keep\":1}"}}"#).await;
    assert_eq!(
        got,
        json!({"nested": {"a": {"keep": 1, "b": 2}}, "built": {"x": 1}})
    );
}

#[tokio::test]
async fn tr_111_row_9_map_to_redis_hset_args_non_map() {
    assert_sel(
        "map_to_redis_hset_args('not-a-map')",
        &json!({}),
        json!(["map_to_redis_hset_args"]),
    );
    assert_sel(
        "map_to_redis_hset_args(123)",
        &json!({}),
        json!(["map_to_redis_hset_args"]),
    );
    assert_sel("map_to_redis_hset_args()", &json!({}), Value::Null);
    let sql = r#"SELECT map_to_redis_hset_args(payload.v) AS out FROM "t/#""#;
    let got = dispatch_single("tr111-r9", sql, "t/hset", br#"{"v":123}"#).await;
    assert_eq!(got, json!({"out": ["map_to_redis_hset_args"]}));
}

#[tokio::test]
async fn tr_111_row_15_pad_multi_char() {
    assert_sel(
        "pad('xyz', 5, 'trailing', 'wx')",
        &json!({}),
        json!("xyzwxwx"),
    );
    assert_sel("pad('xyz', 5, 'both', 'wx')", &json!({}), json!("wxxyzwx"));
    assert_sel(
        "pad('xyz', 5, 'leading', 'wx')",
        &json!({}),
        json!("wxwxxyz"),
    );
    assert_sel("pad('xyz', 5, 'leading', '')", &json!({}), Value::Null);
    assert_sel("pad('xyz', -1, 'leading', 'x')", &json!({}), Value::Null);
    let sql = r#"SELECT pad(payload.s, 5, 'both', 'wx') AS out FROM "t/#""#;
    let got = dispatch_single("tr111-r15", sql, "t/pad", br#"{"s":"xyz"}"#).await;
    assert_eq!(got, json!({"out": "wxxyzwx"}));
}

#[tokio::test]
async fn tr_111_row_17_replace_and_regex_replace() {
    assert_sel(
        "replace('axbxcx', 'x', 'Y', 'leading')",
        &json!({}),
        json!("aYbxcx"),
    );
    assert_sel(
        "replace('axbxcx', 'x', 'Y', 'trailing')",
        &json!({}),
        json!("axbxcY"),
    );
    assert_sel(
        "regex_replace('mkkpnk', 'k+', '<&>')",
        &json!({}),
        json!("m<kk>pn<k>"),
    );
    assert_sel(
        r#"regex_replace('mkkpnk', 'k+', '<\\&>')"#,
        &json!({}),
        json!("m<&>pn<&>"),
    );
    let sql = r#"SELECT replace(payload.s, 'x', 'Y', 'trailing') AS r, regex_replace(payload.t, 'k+', '<&>') AS rx FROM "t/#""#;
    let got = dispatch_single("tr111-r17", sql, "t/rep", br#"{"s":"axbxcx","t":"mkkpnk"}"#).await;
    assert_eq!(got, json!({"r": "axbxcY", "rx": "m<kk>pn<k>"}));
}
