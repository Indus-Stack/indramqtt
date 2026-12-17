//! Rule-engine tests for hexadecimal round-trips and prefix checks,
//! value type predicates, null-variable predicates, and list joining.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// Highest single-byte ASCII code point exercised in UTF-8 hex round-trips.
const ASCII_BYTE_MAX: u8 = 0x7f;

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
                topic: Topic::new("out/tr110").expect("out/tr110 topic"),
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
    assert_eq!(rows[0].0, "out/tr110");
    rows.into_iter().next().expect("single row").1
}

// hexstr2bin(bin2hexstr(s)) restores every UTF-8 byte sequence verbatim.

#[tokio::test]
async fn tr_110_hex_convert_round_trips_utf8_bytes() {
    let sql = r#"SELECT hexstr2bin(bin2hexstr(payload.raw)) AS rt, bin2hexstr(payload.raw) AS hex FROM "t/#""#;

    let all_ascii: String = (0u8..=ASCII_BYTE_MAX).map(char::from).collect();
    let samples = [
        "",
        "alpha-42",
        "\u{0000}\u{0001}\u{0006}\u{000a}\u{000f}\u{0011}\u{0021}\u{007f}",
        all_ascii.as_str(),
        "\u{03B1}\u{03B2}\u{2605}\u{1F680}",
    ];
    for sample in samples {
        let row = eval_match(sql, "t/1", &json!({"raw": sample}));
        assert_eq!(row["rt"], json!(sample), "round-trip for {sample:?}");
        assert_eq!(
            row["hex"].as_str().expect("hex string").len(),
            sample.len() * 2,
            "hex width for {sample:?}"
        );
    }
    assert_t(sql, &json!({"raw": null}), json!({"rt": null, "hex": null}));

    let wire_sample = "\u{0001}\u{007f}\u{03B1}\u{2605}";
    let body = serde_json::to_vec(&json!({"raw": wire_sample})).expect("payload serializes");
    let got = dispatch_single("hex-rt", sql, "t/1", &body).await;
    assert_eq!(got, json!({"rt": wire_sample, "hex": "017FCEB1E29885"}));
}

// hexstr2bin(s, prefix) rejects mismatched ASCII and UTF-8 prefixes fail-closed.

#[tokio::test]
async fn tr_110_hexstr2bin_rejects_mismatched_ascii_and_utf8_prefix() {
    let sql = r#"SELECT hexstr2bin(payload.hex, payload.pfx) AS out FROM "t/#""#;

    // Matching prefixes decode cleanly.
    assert_t(
        sql,
        &json!({"hex": "0x4142", "pfx": "0x"}),
        json!({"out": "AB"}),
    );
    assert_t(
        sql,
        &json!({"hex": "0X0304", "pfx": "0X"}),
        json!({"out": "\u{0003}\u{0004}"}),
    );
    assert_t(
        sql,
        &json!({"hex": "\u{2605}4344", "pfx": "\u{2605}"}),
        json!({"out": "CD"}),
    );

    // Mismatched prefixes fail closed on valid even-length hex and prefixed inputs.
    let bad_cases = [
        ("4142", "0x"),
        ("4142", "\u{2605}"),
        ("0x4142", "cd"),
        ("0X4142", "gh"),
        ("0b4142", "\u{03B1}\u{03B2}"),
        ("0B4142", "\u{1F680}"),
        ("0x5152d", "cd"),
        ("0Xc", "gh"),
    ];
    for (hex, pfx) in bad_cases {
        assert_t(sql, &json!({"hex": hex, "pfx": pfx}), json!({"out": null}));
    }
    assert_t(
        sql,
        &json!({"hex": "0x4142", "pfx": null}),
        json!({"out": null}),
    );

    let bad_body =
        serde_json::to_vec(&json!({"hex": "4142", "pfx": "\u{1F680}"})).expect("bad payload");
    let got_bad = dispatch_single("hex-bad-pfx", sql, "t/1", &bad_body).await;
    assert_eq!(got_bad, json!({"out": null}));

    let got_ok = dispatch_single(
        "hex-good-pfx",
        sql,
        "t/1",
        br#"{"hex":"0x4142","pfx":"0x"}"#,
    )
    .await;
    assert_eq!(got_ok, json!({"out": "AB"}));
}

// is_array(v) returns true for arrays only and fails closed on wrong arity.

#[tokio::test]
async fn tr_110_is_array_matches_arrays_only() {
    let sql = r#"SELECT is_array(payload.v) AS ok FROM "t/#""#;

    for val in [json!([]), json!([1, 2]), json!(["x"])] {
        assert_t(sql, &json!({"v": val}), json!({"ok": true}));
    }
    for val in [
        json!(""),
        json!("txt"),
        json!({}),
        json!({"k": 1}),
        json!(1),
        json!(true),
        Value::Null,
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_array()", &json!({}), Value::Null);

    let got_true = dispatch_single("is-array-yes", sql, "t/1", br#"{"v":[]}"#).await;
    assert_eq!(got_true, json!({"ok": true}));

    let got_false = dispatch_single("is-array-no", sql, "t/1", br#"{"v":""}"#).await;
    assert_eq!(got_false, json!({"ok": false}));
}

// is_bool(v) returns true for booleans only and fails closed on wrong arity.

#[tokio::test]
async fn tr_110_is_bool_matches_booleans_only() {
    let sql = r#"SELECT is_bool(payload.v) AS ok FROM "t/#""#;

    for val in [json!(true), json!(false)] {
        assert_t(sql, &json!({"v": val}), json!({"ok": true}));
    }
    for val in [
        json!("true"),
        json!("k"),
        json!(""),
        json!(0),
        json!(2),
        json!(1.5),
        json!([]),
        json!({}),
        Value::Null,
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_bool()", &json!({}), Value::Null);

    let got_true = dispatch_single("is-bool-yes", sql, "t/1", br#"{"v":false}"#).await;
    assert_eq!(got_true, json!({"ok": true}));

    let got_false = dispatch_single("is-bool-no", sql, "t/1", br#"{"v":2}"#).await;
    assert_eq!(got_false, json!({"ok": false}));
}

// is_float(v) returns true for floating-point numbers only and rejects integers and non-numbers.

#[tokio::test]
async fn tr_110_is_float_matches_floats_only() {
    let sql = r#"SELECT is_float(payload.v) AS ok FROM "t/#""#;

    for val in [json!(1.25), json!(2.0), json!(-3.5)] {
        assert_t(sql, &json!({"v": val}), json!({"ok": true}));
    }
    for val in [
        json!(1),
        json!(-2),
        json!(0),
        json!("1.25"),
        json!("k"),
        json!(""),
        json!(true),
        json!([]),
        json!({}),
        Value::Null,
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_float()", &json!({}), Value::Null);

    let got_true = dispatch_single("is-float-yes", sql, "t/1", br#"{"v":2.0}"#).await;
    assert_eq!(got_true, json!({"ok": true}));

    let got_false = dispatch_single("is-float-no", sql, "t/1", br#"{"v":2}"#).await;
    assert_eq!(got_false, json!({"ok": false}));
}

// is_int(v) returns true for integers only and rejects floats and non-numbers.

#[tokio::test]
async fn tr_110_is_int_matches_integers_only() {
    let sql = r#"SELECT is_int(payload.v) AS ok FROM "t/#""#;

    for val in [json!(1), json!(2), json!(-1), json!(0)] {
        assert_t(sql, &json!({"v": val}), json!({"ok": true}));
    }
    for val in [
        json!(1.25),
        json!(2.0),
        json!("1"),
        json!("k"),
        json!(""),
        json!(true),
        json!([]),
        json!({}),
        Value::Null,
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_int()", &json!({}), Value::Null);

    let got_true = dispatch_single("is-int-yes", sql, "t/1", br#"{"v":-1}"#).await;
    assert_eq!(got_true, json!({"ok": true}));

    let got_false = dispatch_single("is-int-no", sql, "t/1", br#"{"v":1.25}"#).await;
    assert_eq!(got_false, json!({"ok": false}));
}

// is_map(v) returns true for JSON objects only and fails closed on wrong arity.

#[tokio::test]
async fn tr_110_is_map_matches_objects_only() {
    let sql = r#"SELECT is_map(payload.v) AS ok FROM "t/#""#;

    for val in [json!({}), json!({"k": 1})] {
        assert_t(sql, &json!({"v": val}), json!({"ok": true}));
    }
    for val in [
        json!("k"),
        json!(""),
        json!([]),
        json!([1]),
        json!(1),
        json!(true),
        Value::Null,
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_map()", &json!({}), Value::Null);

    let got_true = dispatch_single("is-map-yes", sql, "t/1", br#"{"v":{}}"#).await;
    assert_eq!(got_true, json!({"ok": true}));

    let got_false = dispatch_single("is-map-no", sql, "t/1", br#"{"v":""}"#).await;
    assert_eq!(got_false, json!({"ok": false}));
}

// is_not_null_var(v) is the exact negation of is_null_var(v) for absent, null, and present values.

#[tokio::test]
async fn tr_110_is_not_null_var_negates_is_null_var() {
    let sql = r#"SELECT is_not_null_var(payload.v) AS nn, is_null_var(payload.v) AS n FROM "t/#""#;

    assert_t(sql, &json!({}), json!({"nn": false, "n": true}));
    assert_t(sql, &json!({"v": null}), json!({"nn": false, "n": true}));
    for val in [
        json!("undefined"),
        json!("null"),
        json!(""),
        json!("val"),
        json!(0),
        json!(false),
    ] {
        assert_t(sql, &json!({"v": val}), json!({"nn": true, "n": false}));
    }
    assert_sel("is_not_null_var()", &json!({}), Value::Null);

    let got_null = dispatch_single("is-nnv-null", sql, "t/1", br#"{"v":null}"#).await;
    assert_eq!(got_null, json!({"nn": false, "n": true}));

    let got_str = dispatch_single("is-nnv-str", sql, "t/1", br#"{"v":"null"}"#).await;
    assert_eq!(got_str, json!({"nn": true, "n": false}));
}

// is_null_var(v) returns true for absent fields and JSON null, and false for all other values.

#[tokio::test]
async fn tr_110_is_null_var_matches_absent_and_json_null() {
    let sql = r#"SELECT is_null_var(payload.v) AS ok FROM "t/#""#;

    assert_t(sql, &json!({}), json!({"ok": true}));
    assert_t(sql, &json!({"v": null}), json!({"ok": true}));
    for val in [
        json!("null"),
        json!("undefined"),
        json!(""),
        json!("val"),
        json!(0),
        json!(false),
        json!([]),
        json!({}),
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_null_var()", &json!({}), Value::Null);

    let got_absent = dispatch_single("is-nv-absent", sql, "t/1", br#"{}"#).await;
    assert_eq!(got_absent, json!({"ok": true}));

    let got_null = dispatch_single("is-nv-null", sql, "t/1", br#"{"v":null}"#).await;
    assert_eq!(got_null, json!({"ok": true}));

    let got_text = dispatch_single("is-nv-text", sql, "t/1", br#"{"v":"undefined"}"#).await;
    assert_eq!(got_text, json!({"ok": false}));
}

// is_num(v) returns true for integers and floats and false for non-numeric values.

#[tokio::test]
async fn tr_110_is_num_matches_integers_and_floats() {
    let sql = r#"SELECT is_num(payload.v) AS ok FROM "t/#""#;

    for val in [
        json!(1.25),
        json!(2.0),
        json!(-3.5),
        json!(1),
        json!(-4),
        json!(0),
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": true}));
    }
    for val in [
        json!("1"),
        json!("k"),
        json!(""),
        json!(true),
        json!([]),
        json!({}),
        Value::Null,
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_num()", &json!({}), Value::Null);

    let got_true = dispatch_single("is-num-yes", sql, "t/1", br#"{"v":-3.5}"#).await;
    assert_eq!(got_true, json!({"ok": true}));

    let got_false = dispatch_single("is-num-no", sql, "t/1", br#"{"v":"k"}"#).await;
    assert_eq!(got_false, json!({"ok": false}));
}

// is_str(v) returns true for strings only and fails closed on wrong arity.

#[tokio::test]
async fn tr_110_is_str_matches_strings_only() {
    let sql = r#"SELECT is_str(payload.v) AS ok FROM "t/#""#;

    for val in [json!("p"), json!(""), json!("pqr")] {
        assert_t(sql, &json!({"v": val}), json!({"ok": true}));
    }
    for val in [
        json!(1),
        json!(1.5),
        json!(true),
        json!([]),
        json!({}),
        Value::Null,
    ] {
        assert_t(sql, &json!({"v": val}), json!({"ok": false}));
    }
    assert_sel("is_str()", &json!({}), Value::Null);

    let got_true = dispatch_single("is-str-yes", sql, "t/1", br#"{"v":""}"#).await;
    assert_eq!(got_true, json!({"ok": true}));

    let got_false = dispatch_single("is-str-no", sql, "t/1", br#"{"v":1}"#).await;
    assert_eq!(got_false, json!({"ok": false}));
}

// join_to_string joins stringified lists with explicit or default separators and map_keys/map_values output.

#[tokio::test]
async fn tr_110_join_to_string_formats_lists_maps_and_json() {
    let sep_sql = r#"SELECT join_to_string(payload.sep, payload.items) AS out FROM "t/#""#;

    assert_t(
        sep_sql,
        &json!({"sep": ",", "items": ["p", "q", "r"]}),
        json!({"out": "p,q,r"}),
    );
    assert_t(
        sep_sql,
        &json!({"sep": " ", "items": ["p", "q", "r"]}),
        json!({"out": "p q r"}),
    );
    assert_t(
        sep_sql,
        &json!({"sep": ", ", "items": ["p", "q", "r"]}),
        json!({"out": "p, q, r"}),
    );
    assert_t(
        sep_sql,
        &json!({
            "sep": ", ",
            "items": [7, "p", "r", {"k": 1}, [4, 5, 6], [{"k": 1, "v": 2}]]
        }),
        json!({"out": r#"7, p, r, {"k":1}, [4,5,6], [{"k":1,"v":2}]"#}),
    );
    assert_t(
        sep_sql,
        &json!({"sep": ",", "items": ["p"]}),
        json!({"out": "p"}),
    );
    assert_t(
        sep_sql,
        &json!({"sep": ",", "items": []}),
        json!({"out": ""}),
    );
    assert_t(
        sep_sql,
        &json!({"sep": 1, "items": ["p"]}),
        json!({"out": null}),
    );
    assert_t(
        sep_sql,
        &json!({"sep": ",", "items": "p"}),
        json!({"out": null}),
    );

    let map_sql = concat!(
        "SELECT join_to_string(map_keys(payload.m)) AS k, ",
        "join_to_string(map_values(payload.m)) AS v ",
        r#"FROM "t/#""#,
    );
    assert_t(
        map_sql,
        &json!({"m": {"x": "px", "y": 9, "z": "rz"}}),
        json!({"k": "x, y, z", "v": "px, 9, rz"}),
    );
    assert_t(
        map_sql,
        &json!({"m": r#"{"x":"px","y":9,"z":"rz"}"#}),
        json!({"k": "x, y, z", "v": "px, 9, rz"}),
    );
    assert_sel("join_to_string()", &json!({}), Value::Null);

    let got = dispatch_single(
        "join-map-kv",
        map_sql,
        "t/1",
        br#"{"m":{"x":"px","y":9,"z":"rz"}}"#,
    )
    .await;
    assert_eq!(got, json!({"k": "x, y, z", "v": "px, 9, rz"}));
}

#[tokio::test]
async fn tr_110_row_2_hexstr2bin_odd_length() {
    assert_sel(
        "hexstr2bin('5152d')",
        &json!({}),
        json!("\u{0005}\u{0015}\u{002d}"),
    );
    assert_sel("hexstr2bin('a')", &json!({}), json!("\u{000a}"));
    assert_sel("hexstr2bin(0)", &json!({}), Value::Null);
    let sql = r#"SELECT hexstr2bin(payload.h) AS out FROM "t/#""#;
    let got = dispatch_single("tr110-r2", sql, "t/hex", br#"{"h":"5152d"}"#).await;
    assert_eq!(got, json!({"out": "\u{0005}\u{0015}\u{002d}"}));
}

#[tokio::test]
async fn tr_110_row_4_int_float_strings() {
    assert_sel("int('1.0')", &json!({}), json!(1));
    assert_sel("int(' -42.9 ')", &json!({}), json!(-42));
    assert_sel("int('NaN')", &json!({}), Value::Null);
    assert_sel("int('Inf')", &json!({}), Value::Null);
    assert_sel("int('1e30')", &json!({}), Value::Null);
    assert_sel("int('abc')", &json!({}), Value::Null);
    assert_sel("int(payload.obj)", &json!({"obj": {"a": 1}}), Value::Null);
    let sql = r#"SELECT int(payload.s) AS out FROM "t/#""#;
    let got = dispatch_single("tr110-r4", sql, "t/int", br#"{"s":"1.0"}"#).await;
    assert_eq!(got, json!({"out": 1}));
}

#[tokio::test]
async fn tr_110_row_5_hexstr2bin_prefixes() {
    assert_sel(
        "hexstr2bin('0x5152d', '0x')",
        &json!({}),
        json!("\u{0005}\u{0015}\u{002d}"),
    );
    assert_sel("hexstr2bin('0Xa', '0X')", &json!({}), json!("\u{000a}"));
    assert_sel("hexstr2bin('0bf', '0b')", &json!({}), json!("\u{000f}"));
    assert_sel("hexstr2bin('0B5', '0B')", &json!({}), json!("\u{0005}"));
    assert_sel("hexstr2bin('0x51', '0b')", &json!({}), Value::Null);
    assert_sel("hexstr2bin('zz')", &json!({}), Value::Null);
    let sql = r#"SELECT hexstr2bin(payload.h, '0x') AS out FROM "t/#""#;
    let got = dispatch_single("tr110-r5", sql, "t/hexp", br#"{"h":"0x5152d"}"#).await;
    assert_eq!(got, json!({"out": "\u{0005}\u{0015}\u{002d}"}));
}

#[tokio::test]
async fn tr_110_row_8_map_size_variants() {
    assert_sel(
        "map_size(payload.a)",
        &json!({"a": {"x": 1, "y": 2}}),
        json!(2),
    );
    assert_sel("map_size(payload.s)", &json!({"s": "{\"x\":1}"}), json!(1));
    assert_sel("map_size(payload.e)", &json!({"e": []}), json!(0));
    assert_sel("map_size(payload.p)", &json!({"p": [["k", "v"]]}), json!(1));
    let sql = r#"SELECT map_size(payload.p) AS sz FROM "t/#""#;
    let got = dispatch_single("tr110-r8", sql, "t/msz", br#"{"p":[["k","v"]]}"#).await;
    assert_eq!(got, json!({"sz": 1}));
}

#[tokio::test]
async fn tr_110_row_18_join_to_sql_values_string_nested_arrays() {
    let sql = r#"SELECT join_to_sql_values_string(payload.items) AS out FROM "t/#""#;
    let input = json!({"items": [[4, 5, 6], [{"k": 1, "v": 2}]]});
    assert_t(
        sql,
        &input,
        json!({"out": "'[4,5,6]', '[{\"k\":1,\"v\":2}]'"}),
    );
    let got = dispatch_single(
        "tr110-r18",
        sql,
        "t/sqlv",
        br#"{"items":[[4,5,6],[{"k":1,"v":2}]]}"#,
    )
    .await;
    assert_eq!(got, json!({"out": "'[4,5,6]', '[{\"k\":1,\"v\":2}]'"}));
}

#[tokio::test]
async fn tr_110_row_12_sql_is_null_undefined_vs_null() {
    let sql = concat!(
        "SELECT is_null(payload.missing) AS miss, is_null(payload.v) AS expl, ",
        "is_null(null) AS lit, is_null_var(payload.v) AS var_expl ",
        r#"FROM "t/#""#,
    );
    let input = json!({"v": null});
    let expected = json!({"miss": true, "expl": false, "lit": false, "var_expl": true});
    assert_t(sql, &input, expected.clone());
    let got = dispatch_single("tr110-r12", sql, "t/isnull", br#"{"v":null}"#).await;
    assert_eq!(got, expected);
}

#[tokio::test]
async fn tr_110_row_14_sql_is_not_null_undefined_vs_null() {
    let sql = concat!(
        "SELECT is_not_null(payload.missing) AS miss, is_not_null(payload.v) AS expl, ",
        "is_not_null(null) AS lit, is_not_null_var(payload.v) AS var_expl ",
        r#"FROM "t/#""#,
    );
    let input = json!({"v": null});
    let expected = json!({"miss": false, "expl": true, "lit": true, "var_expl": false});
    assert_t(sql, &input, expected.clone());
    let got = dispatch_single("tr110-r14", sql, "t/isnotnull", br#"{"v":null}"#).await;
    assert_eq!(got, expected);
}
