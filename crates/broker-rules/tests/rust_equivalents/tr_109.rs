//! Rule-engine tests for ASCII lookup, hex conversion, bitwise operations,
//! bit and byte length, boolean and float conversion, array helpers, and
//! client/flag context accessors.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::stdlib::{ensure_stdlib_registered, RuleContext, RuleContextGuard};
use broker_rules::{
    BackpressurePolicy, BrokerSink, ClientConnectedEvent, RuleAction, RuleEngine, RuleEngineError,
};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// MQTT keepalive interval in seconds for synthetic client-connected events.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// MQTT protocol version 5 wire constant for synthetic client-connected events.
const MQTT_PROTO_V5: u8 = 5;
/// Sample Unix epoch milliseconds timestamp for synthetic connect events.
const TEST_CONNECTED_AT_MS: i64 = 1_700_000_000_000;
/// ASCII code of lowercase 'm'.
const ASCII_LOWER_M: i64 = 109;
/// ASCII code of uppercase 'Z'.
const ASCII_UPPER_Z: i64 = 90;
/// Bit width of one byte for bitsize assertions.
const BITS_PER_BYTE: i64 = 8;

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

fn new_engine() -> RuleEngine {
    RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest)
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

fn assert_ctx(ctx: &RuleContext, name: &str, args: &[Value], want: Value) {
    ensure_stdlib_registered();
    let registry = rekuiper_core::plugin::get_global_udf_registry();
    let _guard = RuleContextGuard::enter(ctx.clone());
    assert_eq!(
        registry.call_udf(name, args),
        Some(want),
        "{name}({args:?})"
    );
}

async fn dispatch_single(rule_id: &str, sql: &str, topic: &str, payload: &[u8]) -> Value {
    let engine = new_engine();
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
                topic: Topic::new("out/tr109").expect("out/tr109 topic"),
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
    assert_eq!(rows[0].0, "out/tr109");
    rows.into_iter().next().expect("single row").1
}

async fn dispatch_connected(
    rule_id: &str,
    sql: &str,
    client_id: &str,
    peerhost: Option<&str>,
) -> Value {
    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            rule_id.to_string(),
            rule_id.to_string(),
            TopicFilter::new("#").expect("wildcard filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/ev").expect("out/ev topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("event rule creates");
    engine.fire_client_connected(ClientConnectedEvent {
        client_id: client_id.to_string(),
        username: None,
        peerhost: peerhost.map(str::to_string),
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    let trigger = Topic::new("drain/trigger").expect("drain trigger topic");
    let matched = engine
        .dispatch_ingress(
            &trigger,
            &Bytes::from_static(b"{}"),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 0, "drain trigger topic never matches event rules");
    let rows = sink.drain_json();
    assert_eq!(rows.len(), 1, "event rule {rule_id} emits one row");
    assert_eq!(rows[0].0, "out/ev");
    rows.into_iter().next().expect("single event row").1
}

// ascii() returns the byte code of the first character and fails closed on empty or non-string input.

#[tokio::test]
async fn tr_109_ascii_returns_first_byte_code() {
    let sql = r#"SELECT ascii(payload.s) AS code FROM "t/#""#;
    assert_t(sql, &json!({"s": "m"}), json!({"code": ASCII_LOWER_M}));
    assert_t(sql, &json!({"s": "mn"}), json!({"code": ASCII_LOWER_M}));
    assert_t(sql, &json!({"s": "Zy"}), json!({"code": ASCII_UPPER_Z}));
    assert_t(sql, &json!({"s": ""}), json!({"code": null}));
    assert_t(sql, &json!({"s": 42}), json!({"code": null}));
    assert_sel("ascii('m')", &json!({}), json!(ASCII_LOWER_M));
    assert_sel("ascii('mn')", &json!({}), json!(ASCII_LOWER_M));

    let got = dispatch_single("ascii-rule", sql, "t/1", br#"{"s":"mn"}"#).await;
    assert_eq!(got, json!({"code": ASCII_LOWER_M}));
}

// bin2hexstr() encodes whole UTF-8 bytes into uppercase hexadecimal digits with leading zeros.

#[tokio::test]
async fn tr_109_bin2hexstr_encodes_bytes_uppercase_hex() {
    let sql = r#"SELECT bin2hexstr(payload.raw) AS hex FROM "t/#""#;
    assert_t(sql, &json!({"raw": "\u{03}\u{04}"}), json!({"hex": "0304"}));
    assert_t(sql, &json!({"raw": "\u{12}\u{2A}"}), json!({"hex": "122A"}));
    assert_t(sql, &json!({"raw": "CD"}), json!({"hex": "4344"}));
    assert_t(sql, &json!({"raw": ""}), json!({"hex": ""}));
    assert_t(sql, &json!({"raw": null}), json!({"hex": null}));

    let got_low = dispatch_single("hex-low", sql, "t/1", br#"{"raw":"\u0003\u0004"}"#).await;
    assert_eq!(got_low, json!({"hex": "0304"}));

    let got_hi = dispatch_single("hex-hi", sql, "t/1", br#"{"raw":"\u0012\u002a"}"#).await;
    assert_eq!(got_hi, json!({"hex": "122A"}));
}

// bin2hexstr(bytes, prefix) prepends ASCII and UTF-8 prefixes verbatim before uppercase hex digits.

#[tokio::test]
async fn tr_109_bin2hexstr_prepends_ascii_and_utf8_prefix() {
    let sql = r#"SELECT bin2hexstr(payload.raw, payload.pfx) AS hex FROM "t/#""#;
    let cases = [
        ("\u{03}\u{04}", "0x", "0x0304"),
        ("\u{03}\u{04}", "0X", "0X0304"),
        ("\u{12}\u{2A}", "0b", "0b122A"),
        ("\u{12}\u{2A}", "0B", "0B122A"),
        ("\u{03}\u{04}", "\u{2605}", "\u{2605}0304"),
    ];
    for (raw, pfx, expected) in cases {
        assert_t(
            sql,
            &json!({"raw": raw, "pfx": pfx}),
            json!({"hex": expected}),
        );
    }
    assert_t(
        sql,
        &json!({"raw": "\u{03}\u{04}", "pfx": null}),
        json!({"hex": null}),
    );

    let body = serde_json::to_vec(&json!({"raw": "\u{03}\u{04}", "pfx": "\u{2605}"}))
        .expect("payload serializes");
    let got = dispatch_single("hex-pfx", sql, "t/1", &body).await;
    assert_eq!(got, json!({"hex": "\u{2605}0304"}));
}

// Bitwise functions match 64-bit integer operations and fail closed on out-of-range shift counts.

#[tokio::test]
async fn tr_109_bitwise_operators_and_shifts() {
    let sql = concat!(
        "SELECT bitnot(payload.x) AS bn, ",
        "bitand(payload.x, payload.y) AS ba, ",
        "bitor(payload.x, payload.y) AS bo, ",
        "bitxor(payload.x, payload.y) AS bx, ",
        "bitsl(payload.x, payload.s) AS sl, ",
        "bitsr(payload.x, payload.s) AS sr ",
        r#"FROM "t/#""#,
    );
    let cases: [(i64, i64, u32); 5] = [
        (0, 0, 0),
        (42, 15, 3),
        (-42, 15, 2),
        (0x00FF_00AA, 0x0F0F_5555, 8),
        (-1, 0x5555, 4),
    ];
    for (x, y, s) in cases {
        let want = json!({
            "bn": !x,
            "ba": x & y,
            "bo": x | y,
            "bx": x ^ y,
            "sl": x.checked_shl(s).expect("shift in 0..=63"),
            "sr": x >> s,
        });
        assert_t(sql, &json!({"x": x, "y": y, "s": s}), want);
    }

    assert_sel("bitsl(8, -1)", &json!({}), Value::Null);
    assert_sel("bitsl(8, 64)", &json!({}), Value::Null);
    assert_sel("bitsr(8, -1)", &json!({}), Value::Null);
    assert_sel("bitsr(8, 64)", &json!({}), Value::Null);

    let got = dispatch_single("bits-rule", sql, "t/1", br#"{"x":-42,"y":15,"s":2}"#).await;
    assert_eq!(
        got,
        json!({
            "bn": !(-42_i64),
            "ba": (-42_i64) & 15_i64,
            "bo": (-42_i64) | 15_i64,
            "bx": (-42_i64) ^ 15_i64,
            "sl": (-42_i64) << 2,
            "sr": (-42_i64) >> 2,
        })
    );
}

// bitsize() returns byte length times 8 for UTF-8 strings and null for non-strings.

#[tokio::test]
async fn tr_109_bitsize_returns_utf8_bit_length() {
    let sql = r#"SELECT bitsize(payload.s) AS bits FROM "t/#""#;
    assert_t(sql, &json!({"s": "m"}), json!({"bits": BITS_PER_BYTE}));
    assert_t(sql, &json!({"s": ""}), json!({"bits": 0}));
    assert_t(sql, &json!({"s": "hi"}), json!({"bits": 2 * BITS_PER_BYTE}));
    assert_t(
        sql,
        &json!({"s": "\u{03B1}\u{03B2}"}),
        json!({"bits": 4 * BITS_PER_BYTE}),
    );
    assert_t(sql, &json!({"s": 9}), json!({"bits": null}));
    assert_t(sql, &json!({"s": [1, 2]}), json!({"bits": null}));

    let body = serde_json::to_vec(&json!({"s": "\u{03B1}\u{03B2}"})).expect("payload serializes");
    let got = dispatch_single("bitsize-rule", sql, "t/1", &body).await;
    assert_eq!(got, json!({"bits": 4 * BITS_PER_BYTE}));
}

// bool() converts 0/1 ints and floats, booleans, and true/false strings, and fails closed otherwise.

#[tokio::test]
async fn tr_109_bool_converts_ints_floats_bools_and_strings() {
    let sql = r#"SELECT bool(payload.v) AS b FROM "t/#""#;
    let cases = [
        (json!(1), json!(true)),
        (json!(1.0), json!(true)),
        (json!(0), json!(false)),
        (json!(0.0), json!(false)),
        (json!(true), json!(true)),
        (json!("true"), json!(true)),
        (json!(false), json!(false)),
        (json!("false"), json!(false)),
        (json!(7), Value::Null),
        (json!(2.5), Value::Null),
        (json!("maybe"), Value::Null),
        (json!({"k": 1}), Value::Null),
    ];
    for (input, expected) in cases {
        assert_t(sql, &json!({"v": input}), json!({"b": expected}));
    }

    let got_f_one = dispatch_single("bool-f1", sql, "t/1", br#"{"v":1.0}"#).await;
    assert_eq!(got_f_one, json!({"b": true}));

    let got_bad = dispatch_single("bool-bad", sql, "t/1", br#"{"v":7}"#).await;
    assert_eq!(got_bad, json!({"b": null}));
}

// bytesize() returns UTF-8 byte length for strings and null for non-strings.

#[tokio::test]
async fn tr_109_bytesize_returns_utf8_byte_length() {
    let sql = r#"SELECT bytesize(payload.s) AS sz FROM "t/#""#;
    assert_t(sql, &json!({"s": "m"}), json!({"sz": 1}));
    assert_t(sql, &json!({"s": ""}), json!({"sz": 0}));
    assert_t(sql, &json!({"s": "\u{03B1}\u{03B2}"}), json!({"sz": 4}));
    assert_t(sql, &json!({"s": 7}), json!({"sz": null}));
    assert_t(sql, &json!({"s": [1, 2]}), json!({"sz": null}));

    let body = serde_json::to_vec(&json!({"s": "\u{03B1}\u{03B2}"})).expect("payload serializes");
    let got = dispatch_single("bytesize-rule", sql, "t/1", &body).await;
    assert_eq!(got, json!({"sz": 4}));
}

// clientip() returns null when absent and returns the peer address when present.

#[tokio::test]
async fn tr_109_clientip_accessor_absent_and_present() {
    let empty = RuleContext::default();
    let populated = RuleContext {
        peerhost: Some("192.0.2.42".to_string()),
        ..Default::default()
    };
    assert_ctx(&empty, "clientip", &[], Value::Null);
    assert_ctx(&populated, "clientip", &[], json!("192.0.2.42"));

    let with_peer = json!({"peerhost": "192.0.2.42"});
    assert_sel("clientip()", &json!({"x": 1}), Value::Null);
    assert_sel("clientip()", &with_peer, json!("192.0.2.42"));
    assert_sel("clientip('extra')", &with_peer, Value::Null);

    let sql = r#"SELECT clientip() AS ip FROM "$events/client_connected""#;
    let got_set = dispatch_connected("clientip-set", sql, "cid-ip-1", Some("192.0.2.42")).await;
    assert_eq!(got_set, json!({"ip": "192.0.2.42"}));

    let got_none = dispatch_connected("clientip-none", sql, "cid-ip-2", None).await;
    assert_eq!(got_none, json!({"ip": null}));
}

// contains(elem, list) checks membership for numbers, strings, and nested maps.

#[tokio::test]
async fn tr_109_contains_checks_primitives_strings_and_maps() {
    let sql = r#"SELECT contains(payload.needle, payload.list) AS hit FROM "t/#""#;
    let cases = [
        (json!(10), json!([10, 20, 30, 40]), json!(true)),
        (json!(30), json!([10, 20, 30, 40]), json!(true)),
        (json!("p"), json!(["", "pq", 9, "p"]), json!(true)),
        (
            json!({"k": "v"}),
            json!([{"k": 1}, {"k": "v"}]),
            json!(true),
        ),
        (json!({"k": "v"}), json!([{"k": 1}]), json!(false)),
        (json!(30), json!([10, 20]), json!(false)),
        (json!("z"), json!(["", "pq", 9, "p"]), json!(false)),
        (json!(10), json!([]), json!(false)),
        (json!(10), json!("not_list"), Value::Null),
    ];
    for (needle, list, expected) in cases {
        assert_t(
            sql,
            &json!({"needle": needle, "list": list}),
            json!({"hit": expected}),
        );
    }

    let body = serde_json::to_vec(&json!({
        "needle": {"k": "v"},
        "list": [{"k": 1}, {"k": "v"}],
    }))
    .expect("payload serializes");
    let got = dispatch_single("contains-rule", sql, "t/1", &body).await;
    assert_eq!(got, json!({"hit": true}));
}

// first() and last() return the head and tail elements of a list and null for empty or non-list input.

#[tokio::test]
async fn tr_109_first_and_last_extract_array_ends() {
    let sql = r#"SELECT first(payload.items) AS head, last(payload.items) AS tail FROM "t/#""#;
    assert_t(
        sql,
        &json!({"items": [10, 20, 30, 40]}),
        json!({"head": 10, "tail": 40}),
    );
    assert_t(
        sql,
        &json!({"items": ["solo"]}),
        json!({"head": "solo", "tail": "solo"}),
    );
    assert_t(
        sql,
        &json!({"items": []}),
        json!({"head": null, "tail": null}),
    );
    assert_t(
        sql,
        &json!({"items": 7}),
        json!({"head": null, "tail": null}),
    );

    let got = dispatch_single("first-last-rule", sql, "t/1", br#"{"items":[10,20,30,40]}"#).await;
    assert_eq!(got, json!({"head": 10, "tail": 40}));
}

// flag(name) returns the named flag value from message flags and null when absent or invalid.

#[tokio::test]
async fn tr_109_flag_reads_named_message_flag() {
    let empty = RuleContext::default();
    assert_ctx(&empty, "flag", &[json!("dup")], Value::Null);

    let mut dup_record = serde_json::Map::new();
    dup_record.insert("flags".to_string(), json!({"dup": false}));
    let dup_ctx = RuleContext {
        record: dup_record,
        ..Default::default()
    };
    assert_ctx(&dup_ctx, "flag", &[json!("dup")], json!(false));
    assert_ctx(&dup_ctx, "flag", &[json!("retain")], Value::Null);

    let mut retain_record = serde_json::Map::new();
    retain_record.insert("flags".to_string(), json!({"dup": false, "retain": true}));
    let retain_ctx = RuleContext {
        record: retain_record,
        ..Default::default()
    };
    assert_ctx(&retain_ctx, "flag", &[json!("dup")], json!(false));
    assert_ctx(&retain_ctx, "flag", &[json!("retain")], json!(true));

    let sql = r#"SELECT flag('dup') AS d, flag('retain') AS r FROM "t/#""#;
    assert_t(
        sql,
        &json!({"flags": {"dup": false}}),
        json!({"d": false, "r": null}),
    );
    assert_t(
        sql,
        &json!({"flags": {"dup": false, "retain": true}}),
        json!({"d": false, "r": true}),
    );
    assert_t(sql, &json!({"x": 1}), json!({"d": null, "r": null}));
    assert_sel("flag()", &json!({"flags": {"dup": false}}), Value::Null);
    assert_sel("flag(1)", &json!({"flags": {"dup": false}}), Value::Null);

    let got = dispatch_single(
        "flag-rule",
        sql,
        "t/1",
        br#"{"flags":{"dup":false,"retain":true}}"#,
    )
    .await;
    assert_eq!(got, json!({"d": false, "r": true}));
}

// flags() returns the message flags object when present and an empty object when absent.

#[tokio::test]
async fn tr_109_flags_returns_message_flags_map() {
    let empty = RuleContext::default();
    assert_ctx(&empty, "flags", &[], json!({}));

    let mut record = serde_json::Map::new();
    record.insert("flags".to_string(), json!({"dup": false}));
    let ctx = RuleContext {
        record,
        ..Default::default()
    };
    assert_ctx(&ctx, "flags", &[], json!({"dup": false}));

    let sql = r#"SELECT flags() AS f FROM "t/#""#;
    assert_t(
        sql,
        &json!({"flags": {"dup": false}}),
        json!({"f": {"dup": false}}),
    );
    assert_t(sql, &json!({"x": 1}), json!({"f": {}}));
    assert_sel(
        "flags('extra')",
        &json!({"flags": {"dup": false}}),
        Value::Null,
    );

    let got = dispatch_single("flags-rule", sql, "t/1", br#"{"flags":{"dup":false}}"#).await;
    assert_eq!(got, json!({"f": {"dup": false}}));
}

// float() converts numeric strings, integers, and floats to f64 and fails closed on invalid input.

#[tokio::test]
async fn tr_109_float_converts_strings_ints_and_floats() {
    let sql = r#"SELECT float(payload.v) AS f FROM "t/#""#;
    let cases = [
        (json!("2.0"), json!(2.0)),
        (json!(2), json!(2.0)),
        (json!(2.0), json!(2.0)),
        (json!(2.7), json!(2.7)),
        (json!(2.0003), json!(2.0003)),
        (json!(2.0000000003), json!(2.0000000003)),
        (json!({"k": "v"}), Value::Null),
        (json!("not_num"), Value::Null),
    ];
    for (input, expected) in cases {
        assert_t(sql, &json!({"v": input}), json!({"f": expected}));
    }

    let round_sql = r#"SELECT float(payload.v, payload.d) AS f FROM "t/#""#;
    assert_t(round_sql, &json!({"v": 2.746, "d": 2}), json!({"f": 2.75}));
    assert_t(round_sql, &json!({"v": 2.0, "d": -1}), json!({"f": null}));
    assert_t(round_sql, &json!({"v": 2.0, "d": 21}), json!({"f": null}));

    let got = dispatch_single("float-rule", sql, "t/1", br#"{"v":"2.0003"}"#).await;
    assert_eq!(got, json!({"f": 2.0003}));
}

#[tokio::test]
async fn tr_109_row_10_map_get_json_string_intermediate() {
    let sql =
        r#"SELECT map_get('a.b', payload.m) AS nested, map_get('a', payload.m) AS leaf FROM "t/#""#;
    let input = json!({"m": {"a": "{\"b\":42}"}});
    assert_t(sql, &input, json!({"nested": 42, "leaf": "{\"b\":42}"}));

    let got = dispatch_single("tr109-r10", sql, "t/mg", br#"{"m":{"a":"{\"b\":42}"}}"#).await;
    assert_eq!(got, json!({"nested": 42, "leaf": "{\"b\":42}"}));
}

#[tokio::test]
async fn tr_109_row_11_map_put_non_map_and_json_intermediate() {
    let sql = r#"SELECT map_put('a.c', 99, payload.m) AS out, map_put('k', 1, 'not-a-map') AS fresh FROM "t/#""#;
    assert_t(
        sql,
        &json!({"m": {"a": "{\"b\":1}"}}),
        json!({"out": {"a": {"b": 1, "c": 99}}, "fresh": {"k": 1}}),
    );

    let got = dispatch_single("tr109-r11", sql, "t/mp", br#"{"m":{"a":"{\"b\":1}"}}"#).await;
    assert_eq!(
        got,
        json!({"out": {"a": {"b": 1, "c": 99}}, "fresh": {"k": 1}})
    );
}

#[tokio::test]
async fn tr_109_row_14_find_empty_pattern() {
    let sql = r#"SELECT find('abc', '') AS a, find('abc', '', 'leading') AS b, find('abc', '', 'trailing') AS c FROM "t/#""#;
    assert_t(sql, &json!({}), json!({"a": "", "b": "", "c": ""}));
    let got = dispatch_single("tr109-r14", sql, "t/f", b"{}").await;
    assert_eq!(got, json!({"a": "", "b": "", "c": ""}));
}

#[tokio::test]
async fn tr_109_row_15_sprintf_variadic_and_ts_p() {
    let sql = r#"SELECT sprintf('Status: ~ts, Count: ~p', payload.st, payload.cnt) AS v, sprintf_s('~ts:~p', payload.arr) AS s FROM "t/#""#;
    assert_t(
        sql,
        &json!({"st": "running", "cnt": 3, "arr": ["ok", 7]}),
        json!({"v": "Status: running, Count: 3", "s": "ok:7"}),
    );
    assert_sel("sprintf('~s ~s', 'only_one')", &json!({}), Value::Null);
    let got = dispatch_single(
        "tr109-r15",
        sql,
        "t/sp",
        br#"{"st":"running","cnt":3,"arr":["ok",7]}"#,
    )
    .await;
    assert_eq!(got, json!({"v": "Status: running, Count: 3", "s": "ok:7"}));
}

#[tokio::test]
async fn tr_109_row_20_float2str_trim_zeros() {
    let sql = concat!(
        "SELECT float2str(30.4, 1) AS a, float2str(30.4, 10) AS b, ",
        "float2str(30.4, 15) AS c, float2str(30.4, 16) AS d, ",
        "float2str(3.1, 2) AS e, float2str(0, 2) AS f, ",
        r#"float2str(-0.0, 2) AS g, float2str(3.6, 0) AS h FROM "t/#""#,
    );
    let expected = json!({
        "a": "30.4",
        "b": "30.4",
        "c": "30.399999999999999",
        "d": "30.3999999999999986",
        "e": "3.1",
        "f": "0",
        "g": "0",
        "h": "4"
    });
    assert_t(sql, &json!({}), expected.clone());
    let got = dispatch_single("tr109-r20", sql, "t/f2s", b"{}").await;
    assert_eq!(got, expected);
}

#[tokio::test]
async fn tr_109_row_12_binary_plus_string_concat() {
    let sql = concat!(
        "SELECT 'hello ' + 'world' AS s, 'ä' + 'ö' AS utf8, '' + 'x' AS empty, ",
        "1 + 2 AS num, 'a' + 1 AS mixed, payload.missing + 'a' AS undef ",
        r#"FROM "t/#""#,
    );
    let expected = json!({
        "s": "hello world",
        "utf8": "äö",
        "empty": "x",
        "num": 3,
        "mixed": null,
        "undef": null
    });
    assert_t(sql, &json!({}), expected.clone());
    let got = dispatch_single("tr109-r12", sql, "t/plus", b"{}").await;
    assert_eq!(got, expected);

    let big = "a".repeat(600_000);
    let big_sql = r#"SELECT payload.a + payload.b AS s FROM "t/#""#;
    let err = broker_rules::try_evaluate(Some(big_sql), None, "t/1", &json!({"a": big, "b": big}));
    assert!(err.is_err());

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            "tr109-r12-big".to_string(),
            "tr109-r12-big".to_string(),
            TopicFilter::new("t/#").expect("valid filter"),
            Some(big_sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/tr109").expect("valid out"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");
    let big_body = serde_json::to_vec(&json!({"a": big, "b": big})).expect("json");
    let matched = engine
        .dispatch_ingress(
            &Topic::new("t/1").expect("topic"),
            &Bytes::from(big_body),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);
    assert!(sink.drain_json().is_empty());
}
