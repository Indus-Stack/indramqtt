//! Rule-engine tests for split modes, SQL-server hex encoding, string and UTF-16LE
//! conversions, character length, bit-slice extraction, and zero-based substrings.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use base64::Engine as _;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// Relative tolerance for IEEE-754 f64 comparisons across bit-slice float decodes.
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

fn utf8_from_bytes(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("test fixture bytes are valid UTF-8")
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
                topic: Topic::new("out/tr112").expect("out/tr112 topic"),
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
    assert_eq!(rows[0].0, "out/tr112");
    rows.into_iter().next().expect("single row").1
}

// split with 'leading' splits once at the first separator and drops empty segments.

#[tokio::test]
async fn tr_112_split_leading_drops_empty_segments() {
    let sql = r#"SELECT split(payload.s, payload.sep, 'leading') AS out FROM "t/#""#;
    let cases = [
        ("", "/", json!([])),
        ("/", "/", json!([])),
        ("/p/q/r", "/", json!(["p/q/r"])),
        ("p/q//r/", "/", json!(["p", "q//r/"])),
        ("p,q,r\n", ",", json!(["p", "q,r\n"])),
        ("p q,r\r\n", ",", json!(["p q", "r\r\n"])),
        (
            "\u{661F}\u{8FB0}, \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n",
            ",",
            json!([
                "\u{661F}\u{8FB0}",
                " \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n"
            ]),
        ),
    ];
    for (s, sep, want) in cases {
        assert_t(sql, &json!({"s": s, "sep": sep}), json!({"out": want}));
    }
    assert_sel("split('p,q', ',', 'unknown')", &json!({}), Value::Null);

    let got = dispatch_single("split-leading", sql, "t/1", br#"{"s":"p/q//r/","sep":"/"}"#).await;
    assert_eq!(got, json!({"out": ["p", "q//r/"]}));
}

// split with 'leading_notrim' splits once at the first separator and keeps empty segments.

#[tokio::test]
async fn tr_112_split_leading_notrim_keeps_empty_segments() {
    let sql = r#"SELECT split(payload.s, payload.sep, 'leading_notrim') AS out FROM "t/#""#;
    let cases = [
        ("", "/", json!([""])),
        ("/", "/", json!(["", ""])),
        ("/p/q/r", "/", json!(["", "p/q/r"])),
        ("p/q//r/", "/", json!(["p", "q//r/"])),
        ("p,q,r\n", ",", json!(["p", "q,r\n"])),
        ("p q,r\r\n", ",", json!(["p q", "r\r\n"])),
        (
            "\u{661F}\u{8FB0}, \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n",
            ",",
            json!([
                "\u{661F}\u{8FB0}",
                " \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n"
            ]),
        ),
    ];
    for (s, sep, want) in cases {
        assert_t(sql, &json!({"s": s, "sep": sep}), json!({"out": want}));
    }

    let got = dispatch_single(
        "split-leading-notrim",
        sql,
        "t/1",
        br#"{"s":"/p/q/r","sep":"/"}"#,
    )
    .await;
    assert_eq!(got, json!({"out": ["", "p/q/r"]}));
}

// split with 'notrim' splits on every separator and keeps all empty segments.

#[tokio::test]
async fn tr_112_split_notrim_keeps_all_empty_segments() {
    let sql = r#"SELECT split(payload.s, payload.sep, 'notrim') AS out FROM "t/#""#;
    let cases = [
        ("", "/", json!([""])),
        ("/", "/", json!(["", ""])),
        ("/p/q/r", "/", json!(["", "p", "q", "r"])),
        ("/p/q//r/", "/", json!(["", "p", "q", "", "r", ""])),
        (",p,q,r\n", ",", json!(["", "p", "q", "r\n"])),
        ("p, q,r\r\n", ",", json!(["p", " q", "r\r\n"])),
        (
            "\u{661F}\u{8FB0}, \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n",
            ",",
            json!([
                "\u{661F}\u{8FB0}",
                " \u{5927}\u{6D77}",
                " \u{5C71}\u{5DDD}\r\n"
            ]),
        ),
    ];
    for (s, sep, want) in cases {
        assert_t(sql, &json!({"s": s, "sep": sep}), json!({"out": want}));
    }

    let got = dispatch_single("split-notrim", sql, "t/1", br#"{"s":"/p/q//r/","sep":"/"}"#).await;
    assert_eq!(got, json!({"out": ["", "p", "q", "", "r", ""]}));
}

// split with 'trailing' splits once at the last separator and drops empty segments.

#[tokio::test]
async fn tr_112_split_trailing_drops_empty_segments() {
    let sql = r#"SELECT split(payload.s, payload.sep, 'trailing') AS out FROM "t/#""#;
    let cases = [
        ("", "/", json!([])),
        ("/", "/", json!([])),
        ("/p/q/r", "/", json!(["/p/q", "r"])),
        ("p/q//r/", "/", json!(["p/q//r"])),
        ("p,q,r\n", ",", json!(["p,q", "r\n"])),
        ("p q,r\r\n", ",", json!(["p q", "r\r\n"])),
        (
            "\u{661F}\u{8FB0}, \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n",
            ",",
            json!([
                "\u{661F}\u{8FB0}, \u{5927}\u{6D77}",
                " \u{5C71}\u{5DDD}\r\n"
            ]),
        ),
    ];
    for (s, sep, want) in cases {
        assert_t(sql, &json!({"s": s, "sep": sep}), json!({"out": want}));
    }

    let got = dispatch_single(
        "split-trailing",
        sql,
        "t/1",
        br#"{"s":"p/q//r/","sep":"/"}"#,
    )
    .await;
    assert_eq!(got, json!({"out": ["p/q//r"]}));
}

// split with 'trailing_notrim' splits once at the last separator and keeps empty segments.

#[tokio::test]
async fn tr_112_split_trailing_notrim_keeps_empty_segments() {
    let sql = r#"SELECT split(payload.s, payload.sep, 'trailing_notrim') AS out FROM "t/#""#;
    let cases = [
        ("", "/", json!([""])),
        ("/", "/", json!(["", ""])),
        ("/p/q/r", "/", json!(["/p/q", "r"])),
        ("p/q//r/", "/", json!(["p/q//r", ""])),
        ("p,q,r\n", ",", json!(["p,q", "r\n"])),
        ("p q,r\r\n", ",", json!(["p q", "r\r\n"])),
        (
            "\u{661F}\u{8FB0}, \u{5927}\u{6D77}, \u{5C71}\u{5DDD}\r\n",
            ",",
            json!([
                "\u{661F}\u{8FB0}, \u{5927}\u{6D77}",
                " \u{5C71}\u{5DDD}\r\n"
            ]),
        ),
    ];
    for (s, sep, want) in cases {
        assert_t(sql, &json!({"s": s, "sep": sep}), json!({"out": want}));
    }

    let got = dispatch_single(
        "split-trailing-notrim",
        sql,
        "t/1",
        br#"{"s":"p/q//r/","sep":"/"}"#,
    )
    .await;
    assert_eq!(got, json!({"out": ["p/q//r", ""]}));
}

// sqlserver_bin2hexstr encodes whole UTF-8 byte strings with a 0x prefix and uppercase hex.

#[tokio::test]
async fn tr_112_sqlserver_bin2hexstr_encodes_bytes_with_0x_prefix() {
    let sql = r#"SELECT sqlserver_bin2hexstr(payload.raw) AS out FROM "t/#""#;
    let cases = [
        (json!("\u{03}\u{04}"), json!("0x0304")),
        (json!("\u{12}\u{2A}"), json!("0x122A")),
        (json!("\u{10}\u{02}"), json!("0x1002")),
        (json!("\u{05}"), json!("0x05")),
        (json!(""), json!("0x")),
        (Value::Null, Value::Null),
    ];
    for (raw, want) in cases {
        assert_t(sql, &json!({"raw": raw}), json!({"out": want}));
    }
    assert_sel("sqlserver_bin2hexstr()", &json!({}), Value::Null);

    let got = dispatch_single("sqlserver-hex", sql, "t/1", br#"{"raw":"\u0012\u002a"}"#).await;
    assert_eq!(got, json!({"out": "0x122A"}));
}

// str converts strings, UTF-8 text, containers, numbers, and booleans to strings.

#[tokio::test]
async fn tr_112_str_converts_scalars_utf8_and_json_containers() {
    let sql = r#"SELECT str(payload.v) AS out FROM "t/#""#;
    let cases = [
        (json!("xyz"), json!("xyz")),
        (json!("\u{1F680}"), json!("\u{1F680}")),
        (
            json!("\u{4E16}\u{754C}\u{1F98A}"),
            json!("\u{4E16}\u{754C}\u{1F98A}"),
        ),
        (json!({"k": 9}), json!(r#"{"k":9}"#)),
        (json!([{"k": 1}, {"m": 2}]), json!(r#"[{"k":1},{"m":2}]"#)),
        (json!(7), json!("7")),
        (json!(4.0), json!("4.0")),
        (json!(true), json!("true")),
        (Value::Null, Value::Null),
    ];
    for (v, want) in cases {
        assert_t(sql, &json!({"v": v}), json!({"out": want}));
    }
    assert_sel("str()", &json!({}), Value::Null);

    let got = dispatch_single("str-float", sql, "t/1", br#"{"v":4.0}"#).await;
    assert_eq!(got, json!({"out": "4.0"}));
}

// str_utf16_le encodes strings, UTF-8 text, containers, and scalars as base64 UTF-16LE bytes.

#[tokio::test]
async fn tr_112_str_utf16_le_encodes_values_as_base64_utf16le() {
    let sql = r#"SELECT str_utf16_le(payload.v) AS out FROM "t/#""#;
    let cases = [
        (json!("xyz"), "eAB5AHoA", "xyz"),
        (
            json!("hi \u{4E16}\u{754C}"),
            "aABpACAAFk5MdQ==",
            "hi \u{4E16}\u{754C}",
        ),
        (json!("\u{1F680}"), "PdiA3g==", "\u{1F680}"),
        (
            json!("\u{4E16}\u{754C}\u{1F98A}"),
            "Fk5MdT7Yit0=",
            "\u{4E16}\u{754C}\u{1F98A}",
        ),
        (json!({"k": 9}), "ewAiAGsAIgA6ADkAfQA=", r#"{"k":9}"#),
        (
            json!({"k": "hi \u{4E16}\u{754C}"}),
            "ewAiAGsAIgA6ACIAaABpACAAFk5MdSIAfQA=",
            "{\"k\":\"hi \u{4E16}\u{754C}\"}",
        ),
        (
            json!([{"k": 1}, {"\u{4E16}\u{754C}\u{1F680}": 2}]),
            "WwB7ACIAawAiADoAMQB9ACwAewAiABZOTHU92IDeIgA6ADIAfQBdAA==",
            "[{\"k\":1},{\"\u{4E16}\u{754C}\u{1F680}\":2}]",
        ),
        (json!(7), "NwA=", "7"),
        (json!(4.0), "NAAuADAA", "4.0"),
        (json!(true), "dAByAHUAZQA=", "true"),
    ];
    for (v, expected_b64, expected_text) in cases {
        let row = eval_match(sql, "t/1", &json!({"v": v}));
        let got_b64 = row
            .get("out")
            .and_then(Value::as_str)
            .expect("str_utf16_le returns base64 string");
        assert_eq!(got_b64, expected_b64);
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(got_b64)
            .expect("base64 decodes");
        let expected_le: Vec<u8> = expected_text
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        assert_eq!(decoded, expected_le);
    }
    assert_t(sql, &json!({"v": null}), json!({"out": null}));
    assert_sel("str_utf16_le()", &json!({}), Value::Null);

    let body =
        serde_json::to_vec(&json!({"v": "hi \u{4E16}\u{754C}"})).expect("payload serializes");
    let got = dispatch_single("str-utf16le", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": "aABpACAAFk5MdQ=="}));
}

// str_utf8 converts UTF-8 strings, containers, and scalars to UTF-8 strings.

#[tokio::test]
async fn tr_112_str_utf8_converts_scalars_utf8_and_json_containers() {
    let sql = r#"SELECT str_utf8(payload.v) AS out FROM "t/#""#;
    let cases = [
        (json!("xyz"), json!("xyz")),
        (json!("hi \u{4E16}\u{754C}"), json!("hi \u{4E16}\u{754C}")),
        (json!("\u{1F680}"), json!("\u{1F680}")),
        (
            json!("\u{4E16}\u{754C}\u{1F98A}"),
            json!("\u{4E16}\u{754C}\u{1F98A}"),
        ),
        (
            json!({"k": "hi \u{4E16}\u{754C}"}),
            json!("{\"k\":\"hi \u{4E16}\u{754C}\"}"),
        ),
        (
            json!([{"k": 1}, {"\u{4E16}\u{754C}\u{1F680}": 2}]),
            json!("[{\"k\":1},{\"\u{4E16}\u{754C}\u{1F680}\":2}]"),
        ),
        (json!(7), json!("7")),
        (json!(4.0), json!("4.0")),
        (json!(true), json!("true")),
        (Value::Null, Value::Null),
    ];
    for (v, want) in cases {
        assert_t(sql, &json!({"v": v}), json!({"out": want}));
    }
    assert_sel("str_utf8()", &json!({}), Value::Null);

    let body = serde_json::to_vec(&json!({"v": {"k": "hi \u{4E16}\u{754C}"}}))
        .expect("payload serializes");
    let got = dispatch_single("str-utf8", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": "{\"k\":\"hi \u{4E16}\u{754C}\"}"}));
}

// strlen returns the Unicode character count for ASCII and multi-byte UTF-8 strings.

#[tokio::test]
async fn tr_112_strlen_counts_unicode_characters() {
    let sql = r#"SELECT strlen(payload.s) AS out FROM "t/#""#;
    assert_t(sql, &json!({"s": "wxyz"}), json!({"out": 4}));
    assert_t(sql, &json!({"s": "\u{4E16}\u{754C}"}), json!({"out": 2}));
    assert_t(sql, &json!({"s": "\u{1F680}\u{1F98A}"}), json!({"out": 2}));
    assert_t(sql, &json!({"s": ""}), json!({"out": 0}));
    assert_t(sql, &json!({"s": 42}), json!({"out": null}));
    assert_t(sql, &json!({"s": null}), json!({"out": null}));
    assert_sel("strlen()", &json!({}), Value::Null);

    let body = serde_json::to_vec(&json!({"s": "\u{4E16}\u{754C}"})).expect("payload serializes");
    let got = dispatch_single("strlen-utf8", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": 2}));
}

// Two-argument subbits extracts the first N bits as an unsigned big-endian integer.

#[tokio::test]
async fn tr_112_subbits_two_arg_extracts_prefix_bits() {
    let sql = r#"SELECT subbits(payload.b, payload.len) AS out FROM "t/#""#;
    let lead_high = [1, 3, 6, 12, 25, 51, 103, 207];
    for (len, want) in (1i64..=8).zip(lead_high) {
        assert_t(
            sql,
            &json!({"b": "\u{03FF}", "len": len}),
            json!({"out": want}),
        );
    }
    let del_bits = [0, 1, 3, 7, 15, 31, 63, 127];
    for (len, want) in (1i64..=8).zip(del_bits) {
        assert_t(
            sql,
            &json!({"b": "\u{7F}", "len": len}),
            json!({"out": want}),
        );
    }
    assert_sel("subbits('A', -1)", &json!({}), Value::Null);

    let body = serde_json::to_vec(&json!({"b": "\u{03FF}", "len": 8})).expect("payload serializes");
    let got = dispatch_single("subbits-2arg", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": 207}));
}

// Three-argument subbits starting at bit 1 extracts 1..=8 prefix bits as an unsigned integer.

#[tokio::test]
async fn tr_112_subbits_three_arg_starts_at_bit_one() {
    let sql = r#"SELECT subbits(payload.b, 1, payload.len) AS out FROM "t/#""#;
    let lead_high = [1, 3, 6, 12, 25, 51, 103, 207];
    for (len, want) in (1i64..=8).zip(lead_high) {
        assert_t(
            sql,
            &json!({"b": "\u{03FF}", "len": len}),
            json!({"out": want}),
        );
    }
    let del_bits = [0, 1, 3, 7, 15, 31, 63, 127];
    for (len, want) in (1i64..=8).zip(del_bits) {
        assert_t(
            sql,
            &json!({"b": "\u{7F}", "len": len}),
            json!({"out": want}),
        );
    }
    assert_sel("subbits('A', 0, 4)", &json!({}), Value::Null);

    let body = serde_json::to_vec(&json!({"b": "\u{7F}", "len": 8})).expect("payload serializes");
    let got = dispatch_single("subbits-start1", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": 127}));
}

// subbits starting at bit 2 extracts bits 2..=8 and clamps length past the remaining bits.

#[tokio::test]
async fn tr_112_subbits_start_two_clamps_remaining_bits() {
    let sql = r#"SELECT subbits(payload.b, 2, payload.len) AS out FROM "t/#""#;
    let del_tail = [1, 3, 7, 15, 31, 63, 127, 127];
    for (len, want) in (1i64..=8).zip(del_tail) {
        assert_t(
            sql,
            &json!({"b": "\u{7F}", "len": len}),
            json!({"out": want}),
        );
    }
    let alt_tail = [1, 2, 5, 10, 21, 42, 85, 85];
    for (len, want) in (1i64..=8).zip(alt_tail) {
        assert_t(sql, &json!({"b": "U", "len": len}), json!({"out": want}));
    }

    let body = serde_json::to_vec(&json!({"b": "\u{7F}", "len": 8})).expect("payload serializes");
    let got = dispatch_single("subbits-clamp", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": 127}));
}

// Six-argument subbits with type 'float' decodes positive and negative 64-bit IEEE-754 floats.

#[tokio::test]
async fn tr_112_subbits_six_arg_decodes_ieee754_floats() {
    let sql = r#"SELECT subbits(payload.b, 1, 64, 'float', payload.sign, 'big') AS out FROM "t/#""#;
    let pos_val: f64 = 6.3;
    let pos_raw = utf8_from_bytes(&pos_val.to_be_bytes());
    let pos_row = eval_match(sql, "t/1", &json!({"b": pos_raw, "sign": "unsigned"}));
    assert_close(&pos_row, "out", pos_val, "positive f64");

    let neg_val: f64 = -2_913_705_813_606.4;
    let neg_raw = utf8_from_bytes(&neg_val.to_be_bytes());
    let neg_row = eval_match(sql, "t/1", &json!({"b": neg_raw, "sign": "signed"}));
    assert_close(&neg_row, "out", neg_val, "negative f64");

    assert_sel(
        "subbits('ABCD', 1, 16, 'float', 'unsigned', 'big')",
        &json!({}),
        Value::Null,
    );

    let body =
        serde_json::to_vec(&json!({"b": neg_raw, "sign": "signed"})).expect("payload serializes");
    let got = dispatch_single("subbits-float", sql, "t/1", &body).await;
    assert_close(&got, "out", neg_val, "dispatched negative f64");
}

// Six-argument subbits with type 'integer' and 'signed' decodes positive and negative i32 values.

#[tokio::test]
async fn tr_112_subbits_six_arg_decodes_signed_integers() {
    let sql = r#"SELECT subbits(payload.b, 1, 32, 'integer', 'signed', 'big') AS out FROM "t/#""#;
    let pos_val: i32 = 517;
    let pos_raw = utf8_from_bytes(&pos_val.to_be_bytes());
    assert_t(sql, &json!({"b": pos_raw}), json!({"out": 517}));

    let neg_bytes = [0xC2u8, 0x80, 0x01, 0x02];
    let neg_val = i32::from_be_bytes(neg_bytes);
    let neg_raw = utf8_from_bytes(&neg_bytes);
    assert_t(
        sql,
        &json!({"b": neg_raw}),
        json!({"out": i64::from(neg_val)}),
    );

    let body = serde_json::to_vec(&json!({"b": neg_raw})).expect("payload serializes");
    let got = dispatch_single("subbits-sint", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": i64::from(neg_val)}));
}

// Four-argument subbits defaults signedness to unsigned and endianness to big.

#[tokio::test]
async fn tr_112_subbits_four_arg_defaults_float_options() {
    let sql = r#"SELECT subbits(payload.b, 1, 64, 'float') AS out FROM "t/#""#;
    let val: f64 = 7.3;
    let raw = utf8_from_bytes(&val.to_be_bytes());
    let row = eval_match(sql, "t/1", &json!({"b": raw}));
    assert_close(&row, "out", val, "4-arg f64");

    assert_sel(
        "subbits('ABCDEFGH', 1, 64, 'badtype')",
        &json!({}),
        Value::Null,
    );

    let body = serde_json::to_vec(&json!({"b": raw})).expect("payload serializes");
    let got = dispatch_single("subbits-4arg", sql, "t/1", &body).await;
    assert_close(&got, "out", val, "dispatched 4-arg f64");
}

// Five-argument subbits defaults endianness to big and honors unsigned integer decoding.

#[tokio::test]
async fn tr_112_subbits_five_arg_defaults_endianness() {
    let sql = r#"SELECT subbits(payload.b, 1, 32, 'integer', 'unsigned') AS out FROM "t/#""#;
    let pos_raw = utf8_from_bytes(&1029i32.to_be_bytes());
    assert_t(sql, &json!({"b": pos_raw}), json!({"out": 1029}));

    let hi_bytes = [0xC3u8, 0x90, 0x04, 0x05];
    let hi_val = i64::from(u32::from_be_bytes(hi_bytes));
    let hi_raw = utf8_from_bytes(&hi_bytes);
    assert_t(sql, &json!({"b": hi_raw}), json!({"out": hi_val}));

    assert_sel(
        "subbits('ABCD', 1, 32, 'integer', 'badsign')",
        &json!({}),
        Value::Null,
    );

    let body = serde_json::to_vec(&json!({"b": hi_raw})).expect("payload serializes");
    let got = dispatch_single("subbits-5arg", sql, "t/1", &body).await;
    assert_eq!(got, json!({"out": hi_val}));
}

// substr slices strings with zero-based character indices and optional length.

#[tokio::test]
async fn tr_112_substr_extracts_zero_based_slices() {
    let sql2 = r#"SELECT substr(payload.s, payload.start) AS out FROM "t/#""#;
    let sql3 = r#"SELECT substr(payload.s, payload.start, payload.len) AS out FROM "t/#""#;

    assert_t(sql2, &json!({"s": "", "start": 1}), json!({"out": ""}));
    assert_t(sql2, &json!({"s": "xyz", "start": 1}), json!({"out": "yz"}));
    assert_t(
        sql3,
        &json!({"s": "wxyz", "start": 1, "len": 2}),
        json!({"out": "xy"}),
    );
    assert_t(
        sql3,
        &json!({"s": "\u{03B1}\u{03B2}\u{03B3}\u{03B4}", "start": 1, "len": 2}),
        json!({"out": "\u{03B2}\u{03B3}"}),
    );
    assert_t(
        sql2,
        &json!({"s": "wxyz", "start": -2}),
        json!({"out": "yz"}),
    );
    assert_t(sql2, &json!({"s": "wxyz", "start": 9}), json!({"out": ""}));
    assert_sel("substr('wxyz', 1, -1)", &json!({}), Value::Null);
    assert_sel("substr(99, 1)", &json!({}), Value::Null);

    let got = dispatch_single(
        "substr-3arg",
        sql3,
        "t/1",
        br#"{"s":"wxyz","start":1,"len":2}"#,
    )
    .await;
    assert_eq!(got, json!({"out": "xy"}));
}

#[tokio::test]
async fn tr_112_row_6_unescape_bell_and_multidigit_hex() {
    assert_sel(
        r#"unescape('\\a\\x41\\x1f600')"#,
        &json!({}),
        json!("\u{0007}A\u{1f600}"),
    );
    assert_sel(r#"unescape('\\xG1')"#, &json!({}), Value::Null);
    assert_sel(r#"unescape('\\x11000000')"#, &json!({}), Value::Null);
    assert_sel(r#"unescape('\\x000000041')"#, &json!({}), Value::Null);

    let sql = r#"SELECT unescape(payload.s) AS out FROM "t/#""#;
    let got = dispatch_single("tr112-r6", sql, "t/un", br#"{"s":"\\a\\x41\\x1f600"}"#).await;
    assert_eq!(got, json!({"out": "\u{0007}A\u{1f600}"}));
}
