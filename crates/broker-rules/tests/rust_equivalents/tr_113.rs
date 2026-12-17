//! Rule-engine tests for term encode/decode round-tripping, SQL range
//! expressions over topic tokens, character-set tokenization with `nocrlf`,
//! and edge whitespace trimming (`trim`, `ltrim`, `rtrim`).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// Expected SHA-256 shard in 0..=3 for topic segment "DEV_042" (trailing nibble 0x1).
const DEV_042_SHARD_MOD_4: i64 = 1;
/// Expected map_to_range(11, 0, 3) output: 0 + (11 % 4) = 3.
const MAP_RANGE_EXPECTED_IDX: i64 = 3;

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
                topic: Topic::new("out/tr113").expect("out/tr113 topic"),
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
    assert_eq!(rows[0].0, "out/tr113");
    rows.into_iter().next().expect("single row").1
}

// term_encode encodes values as portable JSON bytes that term_decode restores verbatim.

#[tokio::test]
async fn tr_113_term_encode_roundtrips_via_term_decode() {
    let sql = r#"SELECT term_encode(payload.v) AS enc, term_decode(term_encode(payload.v)) AS dec FROM "t/#""#;
    let cases = [
        (json!("xyz"), "\"xyz\""),
        (json!({"k": 7}), "{\"k\":7}"),
        (json!({"9": [2, 5, 8]}), "{\"9\":[2,5,8]}"),
    ];
    for (value, encoded) in cases {
        assert_t(
            sql,
            &json!({"v": value}),
            json!({"enc": encoded, "dec": value}),
        );
    }
    assert_sel("term_decode(123)", &json!({}), Value::Null);
    assert_sel("term_encode('x', 'y')", &json!({}), Value::Null);

    let got = dispatch_single("term-encode", sql, "t/1", br#"{"v":{"9":[2,5,8]}}"#).await;
    assert_eq!(
        got,
        json!({"enc": "{\"9\":[2,5,8]}", "dec": {"9": [2, 5, 8]}})
    );
}

// hash_to_range and map_to_range evaluate inside SQL queries over topic tokens and literals.

#[tokio::test]
async fn tr_113_range_functions_evaluate_in_sql_expressions() {
    let direct_sql = r#"SELECT hash_to_range('DEV_042', 0, 3) AS shard FROM "t/#""#;
    let topic_sql = r#"SELECT hash_to_range(nth(2, tokens(topic, '/')), 0, 3) AS shard FROM "t/#""#;
    let map_sql = r#"SELECT map_to_range(11, 0, 3) AS idx FROM "t/#""#;
    let missing_seg_sql =
        r#"SELECT hash_to_range(nth(5, tokens(topic, '/')), 0, 3) AS shard FROM "t/#""#;

    let direct = eval_match(direct_sql, "t/1", &json!({}));
    assert_eq!(direct, json!({"shard": DEV_042_SHARD_MOD_4}));

    let from_topic = eval_match(topic_sql, "t/DEV_042/telemetry", &json!({}));
    assert_eq!(from_topic, direct);

    let mapped = eval_match(map_sql, "t/1", &json!({}));
    assert_eq!(mapped, json!({"idx": MAP_RANGE_EXPECTED_IDX}));

    let missing = eval_match(missing_seg_sql, "t/DEV_042/telemetry", &json!({}));
    assert_eq!(missing, json!({"shard": null}));

    let got_shard =
        dispatch_single("range-hash-sql", topic_sql, "t/DEV_042/telemetry", br#"{}"#).await;
    assert_eq!(got_shard, json!({"shard": DEV_042_SHARD_MOD_4}));

    let got_idx = dispatch_single("range-map-sql", map_sql, "t/1", br#"{}"#).await;
    assert_eq!(got_idx, json!({"idx": MAP_RANGE_EXPECTED_IDX}));
}

// tokens splits on any separator character, drops empty parts, and splits CR/LF with 'nocrlf'.

#[tokio::test]
async fn tr_113_tokens_splits_on_separator_chars_and_nocrlf() {
    let sql_two = r#"SELECT tokens(payload.s, payload.sep) AS out FROM "t/#""#;
    let two_arg_cases = [
        ("", "/", json!([])),
        ("/", "/", json!([])),
        ("/p/q/r", "/", json!(["p", "q", "r"])),
        ("/p/q//r/", "/", json!(["p", "q", "r"])),
        (" /p/ q /r", " /", json!(["p", "q", "r"])),
        ("p ,\nq,r\n", ", ", json!(["p", "\nq", "r\n"])),
        ("p ,q,r\r\n", ", ", json!(["p", "q", "r\r\n"])),
    ];
    for (s, sep, want) in two_arg_cases {
        assert_t(sql_two, &json!({"s": s, "sep": sep}), json!({"out": want}));
    }

    let sql_nocrlf = r#"SELECT tokens(payload.s, payload.sep, 'nocrlf') AS out FROM "t/#""#;
    let nocrlf_cases = [
        ("p,q, r\n", ", ", json!(["p", "q", "r"])),
        ("p,q,r\r\n", ",", json!(["p", "q", "r"])),
        ("p,q\r\n,r\n", ",", json!(["p", "q", "r"])),
        ("\r\n", ",", json!([])),
        (
            "\u{661F}\u{8FB0}, \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n",
            ", ",
            json!(["\u{661F}\u{8FB0}", "\u{5927}\u{6D77}", "\u{5C71}\u{5DDD}"]),
        ),
    ];
    for (s, sep, want) in nocrlf_cases {
        assert_t(
            sql_nocrlf,
            &json!({"s": s, "sep": sep}),
            json!({"out": want}),
        );
    }

    assert_sel("tokens('p,q', ',', 'unknown')", &json!({}), Value::Null);
    assert_sel("tokens('p,q', '')", &json!({}), Value::Null);
    assert_sel("tokens(123, ',')", &json!({}), Value::Null);

    let got = dispatch_single(
        "tokens-nocrlf",
        sql_nocrlf,
        "t/1",
        br#"{"s":"p,q\r\n,r\n","sep":","}"#,
    )
    .await;
    assert_eq!(got, json!({"out": ["p", "q", "r"]}));
}

// trim, ltrim, and rtrim remove leading and trailing whitespace and preserve empty strings.

#[tokio::test]
async fn tr_113_trim_ltrim_rtrim_strip_edge_whitespace() {
    let sql =
        r#"SELECT trim(payload.s) AS t, ltrim(payload.s) AS l, rtrim(payload.s) AS r FROM "t/#""#;
    assert_t(sql, &json!({"s": ""}), json!({"t": "", "l": "", "r": ""}));
    assert_t(
        sql,
        &json!({"s": " xyz "}),
        json!({"t": "xyz", "l": "xyz ", "r": " xyz"}),
    );
    assert_t(
        sql,
        &json!({"s": " xyz"}),
        json!({"t": "xyz", "l": "xyz", "r": " xyz"}),
    );
    assert_t(
        sql,
        &json!({"s": null}),
        json!({"t": null, "l": null, "r": null}),
    );
    assert_sel("rtrim(123)", &json!({}), Value::Null);

    let got = dispatch_single("trim-whitespace", sql, "t/1", br#"{"s":" xyz "}"#).await;
    assert_eq!(got, json!({"t": "xyz", "l": "xyz ", "r": " xyz"}));
}

#[tokio::test]
async fn tr_113_row_2_timezone_to_offset() {
    assert_sel("timezone_to_offset_seconds()", &json!({}), Value::Null);
    assert_sel("timezone_to_offset_seconds(null)", &json!({}), json!(0));
    assert_sel(
        "timezone_to_offset_seconds(payload.missing)",
        &json!({}),
        json!(0),
    );
    assert_sel("timezone_to_offset_seconds(55)", &json!({}), json!(55));
    assert_sel("timezone_to_second(123)", &json!({}), json!(123));
    assert_sel("timezone_to_offset_seconds('z')", &json!({}), json!(0));
    assert_sel(
        "timezone_to_offset_seconds('+03:00:00')",
        &json!({}),
        json!(10_800),
    );
    assert_sel(
        "timezone_to_second('-03:00:00')",
        &json!({}),
        json!(-10_800),
    );
    assert_sel(
        "timezone_to_offset_seconds('+00:02:15')",
        &json!({}),
        json!(135),
    );
    assert_sel(
        "timezone_to_offset_seconds(payload.zone)",
        &json!({"zone": "Mars/Olympus"}),
        Value::Null,
    );

    let local_off = i64::from(chrono::Local::now().offset().local_minus_utc());
    assert_sel(
        "timezone_to_offset_seconds('local')",
        &json!({}),
        json!(local_off),
    );

    let sql = r#"SELECT timezone_to_offset_seconds(payload.tz) AS a, timezone_to_second(payload.miss) AS b FROM "t/#""#;
    let got = dispatch_single("tr113-r2", sql, "t/tz", br#"{"tz":"+03:00:00"}"#).await;
    assert_eq!(got, json!({"a": 10_800, "b": 0}));
}
