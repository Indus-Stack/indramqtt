//! Rule-engine tests for timestamps, RFC 3339 conversion, context accessors,
//! regex matching, zlib compression, and nested map/index lookups.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::stdlib::{ensure_stdlib_registered, RuleContext, RuleContextGuard};
use broker_rules::{
    BackpressurePolicy, BrokerSink, ClientConnectedEvent, RuleAction, RuleEngine, RuleEngineError,
};
use bytes::Bytes;
use chrono::DateTime;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// MQTT keepalive interval in seconds for synthetic client-connected events.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// MQTT protocol version 5 wire constant for synthetic client-connected events.
const MQTT_PROTO_V5: u8 = 5;
/// Sample Unix epoch milliseconds timestamp for synthetic connect events.
const TEST_CONNECTED_AT_MS: i64 = 1_700_000_000_000;
/// Milliseconds in one second for wall-clock bracket calculations.
const MILLIS_PER_SEC: i64 = 1_000;
/// Microseconds in one second for wall-clock bracket calculations.
const MICROS_PER_SEC: i64 = 1_000_000;
/// Nanoseconds in one second for wall-clock bracket calculations.
const NANOS_PER_SEC: i64 = 1_000_000_000;
/// Known Unix epoch seconds for 2024-03-01T02:30:38Z (10:30:38+08:00).
const SAMPLE_EPOCH_SECS: i64 = 1_709_260_238;
/// Known Unix epoch milliseconds for 2024-03-01T10:30:38.123+08:00.
const SAMPLE_EPOCH_MILLIS: i64 = 1_709_260_238_123;
/// Repetition count for multi-kilobyte compression roundtrip probes.
const LARGE_REPEAT_COUNT: usize = 1_000;
/// Minimum RFC 1950 zlib stream length (2-byte header plus 4-byte Adler-32).
const ZLIB_MIN_BYTES: usize = 6;
/// RFC 1950 compression method mask (low 4 bits of CMF byte).
const ZLIB_CM_MASK: u8 = 0x0f;
/// RFC 1950 deflate compression method identifier (CM = 8).
const ZLIB_CM_DEFLATE: u8 = 8;
/// RFC 1950 zlib header checksum modulus (FCHECK).
const ZLIB_FCHECK_MOD: u16 = 31;
/// All supported sub-second and second timestamp units.
const TIME_UNITS: [&str; 4] = ["second", "millisecond", "microsecond", "nanosecond"];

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

async fn dispatch_single_qos(
    rule_id: &str,
    filter: &str,
    sql: &str,
    topic: &str,
    payload: &[u8],
    qos: QoS,
) -> Value {
    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            rule_id.to_string(),
            rule_id.to_string(),
            TopicFilter::new(filter).expect("rule filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/tr106").expect("out/tr106 topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");
    let matched = engine
        .dispatch_ingress(
            &Topic::new(topic).expect("publish topic"),
            &Bytes::copy_from_slice(payload),
            qos,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1, "rule {rule_id} matches one ingress message");
    let rows = sink.drain_json();
    assert_eq!(rows.len(), 1, "rule {rule_id} republishes one row");
    assert_eq!(rows[0].0, "out/tr106");
    rows.into_iter().next().expect("single row").1
}

async fn dispatch_single(rule_id: &str, sql: &str, topic: &str, payload: &[u8]) -> Value {
    dispatch_single_qos(rule_id, "t/#", sql, topic, payload, QoS::AtMostOnce).await
}

async fn dispatch_connected(
    rule_id: &str,
    sql: &str,
    client_id: &str,
    username: Option<&str>,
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
        username: username.map(str::to_string),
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
    assert_eq!(matched, 0, "drain trigger topic never matches test rules");
    let rows = sink.drain_json();
    assert_eq!(rows.len(), 1, "event rule {rule_id} emits one row");
    assert_eq!(rows[0].0, "out/ev");
    rows.into_iter().next().expect("single event row").1
}

fn duration_in_unit(d: Duration, unit: &str) -> i64 {
    let secs = d.as_secs() as i64;
    match unit {
        "second" => secs,
        "millisecond" => secs * MILLIS_PER_SEC + i64::from(d.subsec_millis()),
        "microsecond" => secs * MICROS_PER_SEC + i64::from(d.subsec_micros()),
        "nanosecond" => secs * NANOS_PER_SEC + i64::from(d.subsec_nanos()),
        _ => unreachable!("fixed unit list"),
    }
}

async fn check_zlib_roundtrip(enc_fn: &str, dec_fn: &str, rule_id: &str, stream_text: &str) {
    let repeated = format!("{enc_fn}-").repeat(LARGE_REPEAT_COUNT);
    let samples = [
        "",
        "a",
        "hello world",
        r#"{"temp":22.5,"ok":true}"#,
        "caf\u{00e9}-\u{4e2d}\u{6587}",
        repeated.as_str(),
    ];
    let sql = format!(
        r#"SELECT {enc_fn}(payload.s) AS z, {dec_fn}({enc_fn}(payload.s)) AS rt FROM "t/#""#
    );
    for sample in samples {
        let row = eval_match(&sql, "t/z", &json!({"s": sample}));
        let z = row["z"].as_str().expect("zlib base64 string");
        let raw = STANDARD.decode(z).expect("zlib wire form is base64");
        assert!(raw.len() >= ZLIB_MIN_BYTES);
        assert_eq!(raw[0] & ZLIB_CM_MASK, ZLIB_CM_DEFLATE);
        let header = u16::from_be_bytes([raw[0], raw[1]]);
        assert_eq!(header % ZLIB_FCHECK_MOD, 0);
        assert_eq!(row["rt"], json!(sample));
    }
    let bad_sql = format!(r#"SELECT {dec_fn}(payload.z) AS rt FROM "t/#""#);
    assert_t(
        &bad_sql,
        &json!({"z": "!!!not-zlib!!!"}),
        json!({"rt": null}),
    );

    let rt_sql = format!(r#"SELECT {dec_fn}({enc_fn}(payload.s)) AS rt FROM "t/#""#);
    let body = serde_json::to_vec(&json!({"s": stream_text})).expect("serialize probe");
    let got = dispatch_single(rule_id, &rt_sql, "t/z", &body).await;
    assert_eq!(got, json!({"rt": stream_text}));
}

// now_timestamp() returns the current Unix epoch in seconds.

#[tokio::test]
async fn tr_106_now_timestamp_default_seconds() {
    let sql = r#"SELECT now_timestamp() AS ts FROM "t/#""#;
    let before = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock");
    let row = eval_match(sql, "t/time", &json!({}));
    let after = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock");

    let ts = row["ts"].as_i64().expect("integer epoch seconds");
    let lo = before.as_secs() as i64;
    let hi = after.as_secs() as i64;
    assert!((lo..=hi).contains(&ts), "epoch {ts} outside [{lo}, {hi}]");
    assert_sel("now_timestamp('second', 'x')", &json!({}), Value::Null);

    let got = dispatch_single("now-ts-sec", sql, "t/time", b"{}").await;
    let d_ts = got["ts"].as_i64().expect("dispatched epoch seconds");
    assert!(d_ts >= lo, "dispatched epoch {d_ts} predates start {lo}");
}

// now_timestamp(unit) returns the current Unix epoch for all four time units.

#[tokio::test]
async fn tr_106_now_timestamp_explicit_time_units() {
    let sql = r#"SELECT now_timestamp(payload.unit) AS ts FROM "t/#""#;

    for unit in TIME_UNITS {
        let before = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock");
        let row = eval_match(sql, "t/time", &json!({"unit": unit}));
        let after = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock");

        let ts = row["ts"].as_i64().expect("integer timestamp for unit");
        let lo = duration_in_unit(before, unit);
        let hi = duration_in_unit(after, unit);
        assert!((lo..=hi).contains(&ts), "{unit} {ts} outside [{lo}, {hi}]");
    }

    assert_t(sql, &json!({"unit": "minute"}), json!({"ts": null}));
    assert_t(sql, &json!({"unit": "bogus"}), json!({"ts": null}));

    let got = dispatch_single(
        "now-ts-units",
        r#"SELECT now_timestamp('millisecond') AS ms, now_timestamp('nanosecond') AS ns FROM "t/#""#,
        "t/time",
        b"{}",
    )
    .await;
    let ms = got["ms"].as_i64().expect("dispatched millisecond ts");
    let ns = got["ns"].as_i64().expect("dispatched nanosecond ts");
    assert!(ms > SAMPLE_EPOCH_MILLIS);
    assert!(ns >= ms * (NANOS_PER_SEC / MILLIS_PER_SEC));
}

// payload() returns the raw payload and payload(path) extracts a nested JSON value.

#[tokio::test]
async fn tr_106_payload_accessor_raw_and_nested_path() {
    let empty = RuleContext::default();
    let raw_ctx = RuleContext {
        payload_raw: Some("hello".to_string()),
        ..Default::default()
    };
    let json_ctx = RuleContext {
        payload_raw: Some(r#"{"a":{"b":{"c":"c"}}}"#.to_string()),
        ..Default::default()
    };
    assert_ctx(&empty, "payload", &[], Value::Null);
    assert_ctx(&raw_ctx, "payload", &[], json!("hello"));
    assert_ctx(&json_ctx, "payload", &[json!("a.b.c")], json!("c"));
    assert_ctx(&json_ctx, "payload", &[json!("a.b.missing")], Value::Null);
    assert_ctx(&json_ctx, "payload", &[json!("")], Value::Null);

    let obj = json!({"a": {"b": {"c": "c"}}});
    assert_sel("payload()", &json!("hello"), json!("hello"));
    assert_sel("payload('a.b.c')", &obj, json!("c"));
    assert_sel(
        "payload('a.b.c')",
        &json!(r#"{"a":{"b":{"c":"c"}}}"#),
        json!("c"),
    );
    assert_sel("payload('a.b.missing')", &obj, Value::Null);

    let raw_got = dispatch_single(
        "p-raw",
        r#"SELECT payload() AS p FROM "t/#""#,
        "t/1",
        b"hello",
    )
    .await;
    assert_eq!(raw_got, json!({"p": "hello"}));
    let nested_got = dispatch_single(
        "p-nest",
        r#"SELECT payload('a.b.c') AS v FROM "t/#""#,
        "t/1",
        br#"{"a":{"b":{"c":"c"}}}"#,
    )
    .await;
    assert_eq!(nested_got, json!({"v": "c"}));
}

// peerhost() returns null when absent and the peer address when present.

#[tokio::test]
async fn tr_106_peerhost_accessor_absent_and_present() {
    let empty = RuleContext::default();
    let ctx = RuleContext {
        peerhost: Some("127.0.0.1".to_string()),
        ..Default::default()
    };
    assert_ctx(&empty, "peerhost", &[], Value::Null);
    assert_ctx(&ctx, "peerhost", &[], json!("127.0.0.1"));

    let ph = json!({"peerhost": "127.0.0.1"});
    assert_sel("peerhost()", &json!({"x": 1}), Value::Null);
    assert_sel("peerhost()", &ph, json!("127.0.0.1"));
    assert_sel("peerhost('x')", &ph, Value::Null);

    let got = dispatch_connected(
        "peerhost-ev",
        r#"SELECT peerhost() AS ph FROM "$events/client_connected""#,
        "cid-ph-01",
        Some("u1"),
        Some("127.0.0.1"),
    )
    .await;
    assert_eq!(got, json!({"ph": "127.0.0.1"}));
}

// qos() returns null when absent and the ingress QoS level when present.

#[tokio::test]
async fn tr_106_qos_accessor_absent_and_present() {
    let empty = RuleContext::default();
    let ctx = RuleContext {
        qos: Some(1),
        ..Default::default()
    };
    assert_ctx(&empty, "qos", &[], Value::Null);
    assert_ctx(&ctx, "qos", &[], json!(1));

    let q1 = json!({"qos": 1});
    assert_sel("qos()", &json!({"x": 1}), Value::Null);
    assert_sel("qos()", &q1, json!(1));
    assert_sel("qos(1)", &q1, Value::Null);

    let sql = r#"SELECT qos() AS q FROM "t/#""#;
    for (qos, expected) in [
        (QoS::AtMostOnce, 0),
        (QoS::AtLeastOnce, 1),
        (QoS::ExactlyOnce, 2),
    ] {
        let got = dispatch_single_qos("qos-in", "t/#", sql, "t/1", b"{}", qos).await;
        assert_eq!(got, json!({"q": expected}));
    }
}

// regex_match matches substring, grouped, empty, and anchored regular expressions.

#[tokio::test]
async fn tr_106_regex_match_patterns_and_anchors() {
    let sql = r#"SELECT regex_match(payload.s, payload.re) AS ok FROM "t/#""#;
    for (input, pattern, expected) in [
        ("sensor-ok", "^[a-z]+-[a-z]+$", true),
        ("sensor-99", "^[a-z]+-[a-z]+$", false),
        ("telemetry", "met", true),
        ("alpha-beta", "gamma", false),
        ("abab-end", "(ab)+", true),
        ("xyz-end", "(ab)+", false),
        ("", ".*", true),
        ("", "[0-9]+", false),
    ] {
        assert_t(
            sql,
            &json!({"s": input, "re": pattern}),
            json!({"ok": expected}),
        );
    }
    assert_t(sql, &json!({"s": "abc", "re": "["}), json!({"ok": null}));
    assert_t(sql, &json!({"s": 123, "re": "123"}), json!({"ok": null}));

    let got = dispatch_single(
        "re-match",
        sql,
        "t/re",
        br#"{"s":"sensor-ok","re":"^[a-z]+-[a-z]+$"}"#,
    )
    .await;
    assert_eq!(got, json!({"ok": true}));
}

// rfc3339_to_unix_ts recovers the exact epoch for all four timestamp units.

#[tokio::test]
async fn tr_106_rfc3339_to_unix_ts_all_units() {
    let now_sql = r#"SELECT now_timestamp(payload.unit) AS ts FROM "t/#""#;
    let fmt_sql = r#"SELECT unix_ts_to_rfc3339(payload.ts, payload.unit) AS dt FROM "t/#""#;
    let parse_sql = r#"SELECT rfc3339_to_unix_ts(payload.dt, payload.unit) AS ts FROM "t/#""#;

    for unit in TIME_UNITS {
        let epoch = eval_match(now_sql, "t/time", &json!({"unit": unit}))["ts"]
            .as_i64()
            .expect("current epoch");
        let dt = eval_match(fmt_sql, "t/time", &json!({"ts": epoch, "unit": unit}))["dt"]
            .as_str()
            .expect("formatted RFC 3339 string")
            .to_string();
        assert_t(
            parse_sql,
            &json!({"dt": dt, "unit": unit}),
            json!({"ts": epoch}),
        );
    }

    assert_sel(
        "rfc3339_to_unix_ts(payload.dt)",
        &json!({"dt": "2024-03-01T02:30:38Z"}),
        json!(SAMPLE_EPOCH_SECS),
    );
    assert_t(
        parse_sql,
        &json!({"dt": "2024-03-01T10:30:38.123+08:00", "unit": "millisecond"}),
        json!({"ts": SAMPLE_EPOCH_MILLIS}),
    );
    assert_t(
        parse_sql,
        &json!({"dt": "not-a-timestamp", "unit": "second"}),
        json!({"ts": null}),
    );
    assert_t(
        parse_sql,
        &json!({"dt": "2024-03-01T02:30:38Z", "unit": "bogus"}),
        json!({"ts": null}),
    );

    let got = dispatch_single(
        "rfc3339-to-ts",
        parse_sql,
        "t/time",
        br#"{"dt":"2024-03-01T10:30:38.123+08:00","unit":"millisecond"}"#,
    )
    .await;
    assert_eq!(got, json!({"ts": SAMPLE_EPOCH_MILLIS}));
}

// topic() returns the full topic and topic(n) returns the 1-based level.

#[tokio::test]
async fn tr_106_topic_accessor_full_and_level() {
    let empty = RuleContext::default();
    let ctx = RuleContext {
        topic: Some("topic/#".to_string()),
        ..Default::default()
    };
    assert_ctx(&empty, "topic", &[], Value::Null);
    assert_ctx(&empty, "topic", &[json!(1)], Value::Null);
    assert_ctx(&ctx, "topic", &[], json!("topic/#"));
    assert_ctx(&ctx, "topic", &[json!(1)], json!("topic"));
    assert_ctx(&ctx, "topic", &[json!(2)], json!("#"));
    assert_ctx(&ctx, "topic", &[json!(0)], Value::Null);
    assert_ctx(&ctx, "topic", &[json!(3)], Value::Null);

    let sql = concat!(
        "SELECT topic() AS full, topic(1) AS l1, topic(2) AS l2, ",
        r#"topic(0) AS zero, topic(4) AS oob FROM "topic/#""#,
    );
    assert_eq!(
        eval_match(sql, "topic/sub/leaf", &json!({})),
        json!({"full": "topic/sub/leaf", "l1": "topic", "l2": "sub", "zero": null, "oob": null})
    );

    let got = dispatch_single_qos(
        "topic-acc",
        "topic/#",
        r#"SELECT topic() AS full, topic(1) AS l1 FROM "topic/#""#,
        "topic/sub",
        b"{}",
        QoS::AtMostOnce,
    )
    .await;
    assert_eq!(got, json!({"full": "topic/sub", "l1": "topic"}));
}

// unix_ts_to_rfc3339 formats epoch timestamps for all four units and parses back identically.

#[tokio::test]
async fn tr_106_unix_ts_to_rfc3339_all_units() {
    let now_sql = r#"SELECT now_timestamp(payload.unit) AS ts FROM "t/#""#;
    let fmt_sql = r#"SELECT unix_ts_to_rfc3339(payload.ts, payload.unit) AS dt FROM "t/#""#;

    for unit in TIME_UNITS {
        let epoch = eval_match(now_sql, "t/time", &json!({"unit": unit}))["ts"]
            .as_i64()
            .expect("current epoch");
        let dt_text = eval_match(fmt_sql, "t/time", &json!({"ts": epoch, "unit": unit}))["dt"]
            .as_str()
            .expect("RFC 3339 output")
            .to_string();
        let parsed = DateTime::parse_from_rfc3339(&dt_text).expect("valid RFC 3339 output");
        let back = match unit {
            "second" => parsed.timestamp(),
            "millisecond" => parsed.timestamp_millis(),
            "microsecond" => parsed.timestamp_micros(),
            "nanosecond" => parsed.timestamp_nanos_opt().expect("nanos in range"),
            _ => unreachable!("fixed unit list"),
        };
        assert_eq!(back, epoch, "unix_ts_to_rfc3339 mismatch for {unit}");
    }

    assert_sel(
        "unix_ts_to_rfc3339(payload.ts)",
        &json!({"ts": SAMPLE_EPOCH_SECS}),
        json!("2024-03-01T02:30:38Z"),
    );
    assert_t(
        fmt_sql,
        &json!({"ts": 0, "unit": "bogus"}),
        json!({"dt": null}),
    );

    let got = dispatch_single(
        "ts-to-rfc3339",
        r#"SELECT unix_ts_to_rfc3339(payload.ts, 'millisecond') AS dt FROM "t/#""#,
        "t/time",
        br#"{"ts":1709260238123}"#,
    )
    .await;
    assert_eq!(got, json!({"dt": "2024-03-01T02:30:38.123Z"}));
}

// username() returns null when absent and the client username when present.

#[tokio::test]
async fn tr_106_username_accessor_absent_and_present() {
    let empty = RuleContext::default();
    let ctx = RuleContext {
        username: Some("device_ops".to_string()),
        ..Default::default()
    };
    assert_ctx(&empty, "username", &[], Value::Null);
    assert_ctx(&ctx, "username", &[], json!("device_ops"));

    let u = json!({"username": "device_ops"});
    assert_sel("username()", &json!({"x": 1}), Value::Null);
    assert_sel("username()", &u, json!("device_ops"));
    assert_sel("username('x')", &u, Value::Null);

    let got = dispatch_connected(
        "username-ev",
        r#"SELECT username() AS u FROM "$events/client_connected""#,
        "cid-u-01",
        Some("device_ops"),
        None,
    )
    .await;
    assert_eq!(got, json!({"u": "device_ops"}));
}

// zip_compress and zip_uncompress roundtrip across empty, short, repeated, JSON, and UTF-8 inputs.

#[tokio::test]
async fn tr_106_zip_compress_and_uncompress_roundtrip() {
    check_zlib_roundtrip(
        "zip_compress",
        "zip_uncompress",
        "zip-compress-rt",
        "stream-zlib-compress-payload",
    )
    .await;
}

// Single and chained 1-based array index lookups return elements or null/default out of range.

#[tokio::test]
async fn tr_106_nested_index_get_single_and_chained() {
    let a3 = json!({"items": [10, 20, 30]});
    let a2 = json!({"items": [10, ["x", "y", "z"], 30]});
    let a_deep = json!({"items": [10, ["x", "y", ["north", "south", "east"]], 30]});
    for (expr, input, want) in [
        ("payload.items[1]", &a3, json!(10)),
        ("payload.items[2]", &a3, json!(20)),
        ("payload.items[3]", &a3, json!(30)),
        ("payload.items[0]", &a3, Value::Null),
        ("coalesce(payload.items[0], 'nf')", &a3, json!("nf")),
        ("payload.items[4]", &a3, Value::Null),
        ("coalesce(payload.items[4], 'nf')", &a3, json!("nf")),
        ("payload.items[2][3]", &a2, json!("z")),
        ("payload.items[2][3][1]", &a_deep, json!("north")),
        ("payload.items[2][1][1]", &a_deep, Value::Null),
        (
            "coalesce(payload.items[2][1][1], 'fb')",
            &a_deep,
            json!("fb"),
        ),
    ] {
        assert_sel(expr, input, want);
    }

    let got = dispatch_single(
        "nested-idx",
        r#"SELECT payload[2][3] AS v FROM "t/#""#,
        "t/idx",
        br#"[10,["x","y","z"],30]"#,
    )
    .await;
    assert_eq!(got, json!({"v": "z"}));
}

// Nested map lookups resolve dotted keys, preserve nested objects, and return null when missing.

#[tokio::test]
async fn tr_106_nested_map_get_paths() {
    let scalar = json!("plain_scalar");
    let deep = json!({"site": {"tier": {"rack": "r4"}}});
    let (empty, flat, one_empty, two_empty, two_val, cfg) = (
        json!({}),
        json!({"site": 7}),
        json!({"site": {}}),
        json!({"site": {"tier": {}}}),
        json!({"site": {"tier": "r4"}}),
        json!({"cfg": {"tag": "active"}}),
    );

    for (expr, input, want) in [
        ("payload.site", &scalar, Value::Null),
        ("payload", &flat, json!({"site": 7})),
        ("payload.site", &two_val, json!({"tier": "r4"})),
        ("payload.site.tier.rack", &scalar, Value::Null),
        ("payload.site.tier.rack", &empty, Value::Null),
        ("payload.site.tier.rack", &one_empty, Value::Null),
        ("payload.site.tier.rack", &two_empty, Value::Null),
        ("payload.cfg.tag", &cfg, json!("active")),
        ("payload.site.tier.rack", &deep, json!("r4")),
        ("map_get('site.tier.rack', payload)", &deep, json!("r4")),
        (
            "map_get('site.tier.other', payload, 'alt')",
            &deep,
            json!("alt"),
        ),
    ] {
        assert_sel(expr, input, want);
    }

    let got = dispatch_single(
        "nested-map",
        r#"SELECT payload.site.tier.rack AS v FROM "t/#""#,
        "t/m",
        br#"{"site":{"tier":{"rack":"r4"}}}"#,
    )
    .await;
    assert_eq!(got, json!({"v": "r4"}));
}

// Mixed map and index paths resolve constant, variable, and nested-path indices.

#[tokio::test]
async fn tr_106_nested_mix_map_and_index_paths() {
    let nums = json!({"nums": [10, 20, 30]});
    let list_obj = json!({"list": [10, {"val": 25}, 30]});
    let list4 = json!({"list": [10, 20, 30, 40]});
    let nums_nested = json!({"nums": [10, ["p", "q", "r"], 30]});
    let list_sub_arr =
        json!({"list": [10, {"k1": "p", "k2": "q", "sub": ["east", "west", "north"]}, 30]});
    let list_sub_map = json!({"list": [10, {"k1": "p", "k2": "q", "sub": {"leaf": "east"}}, 30]});
    let dyn_ok = json!({"nums": [10, 20, 30], "pos": 1});
    let dyn_oob = json!({"nums": [10, 20, 30], "pos": 4});
    let list_self = json!({"list": [10, {"k1": "p", "k2": "q", "sub": {"leaf": "east"}}, 2]});
    let idx_hit = json!({"nums": [10, 20, 30], "refs": [{"pick": 3}]});
    let idx_oob = json!({"nums": [10, 20, 30], "refs": [{"pick": 4}]});

    for (expr, input, want) in [
        ("payload.nums[1]", &nums, json!(10)),
        ("payload.list[2].val", &list_obj, json!(25)),
        ("payload.nums[0]", &nums, Value::Null),
        (
            "coalesce(payload.nums[0], 'absent')",
            &nums,
            json!("absent"),
        ),
        ("coalesce(payload.pos[1], 'absent')", &nums, json!("absent")),
        ("payload.list[4].val", &list4, Value::Null),
        (
            "coalesce(payload.list[4].val, 'absent')",
            &list4,
            json!("absent"),
        ),
        ("payload.nums[2][3]", &nums_nested, json!("r")),
        ("payload.list[2].sub[1]", &list_sub_arr, json!("east")),
        ("payload.list[2].sub.leaf", &list_sub_map, json!("east")),
        ("payload.list[2].sub.other", &list_sub_map, Value::Null),
        (
            "coalesce(payload.list[2].sub.other, 'fb')",
            &list_sub_map,
            json!("fb"),
        ),
        ("payload.nums[payload.pos]", &dyn_ok, json!(10)),
        ("payload.nums[payload.miss]", &dyn_ok, Value::Null),
        ("payload.nums[payload.pos]", &dyn_oob, Value::Null),
        (
            "coalesce(payload.list[payload.list[3]].sub.leaf, 'fb')",
            &list_self,
            json!("east"),
        ),
        ("payload.nums[payload.refs[1].pick]", &idx_hit, json!(30)),
        (
            "coalesce(payload.nums[payload.refs[1].pick], 'fb')",
            &idx_hit,
            json!(30),
        ),
        (
            "coalesce(payload.nums[payload.refs[1].pick], 'fb')",
            &idx_oob,
            json!("fb"),
        ),
        (
            "coalesce(payload.nums[payload.refs[2].pick], 'fb')",
            &idx_hit,
            json!("fb"),
        ),
    ] {
        assert_sel(expr, input, want);
    }

    let got = dispatch_single(
        "nested-mix",
        r#"SELECT payload.nums[payload.refs[1].pick] AS v FROM "t/#""#,
        "t/mix",
        br#"{"nums":[10,20,30],"refs":[{"pick":3}]}"#,
    )
    .await;
    assert_eq!(got, json!({"v": 30}));
}

#[tokio::test]
async fn tr_106_row_3_date_to_unix_ts_validation() {
    assert_sel(
        "date_to_unix_ts('second', '%H:%M:%S', '12:00:00')",
        &json!({}),
        Value::Null,
    );
    assert_sel(
        "date_to_unix_ts('second', '%Y-%m-%d', '24-01-01')",
        &json!({}),
        Value::Null,
    );
    let sql = r#"SELECT date_to_unix_ts('second', '%Y-%m-%d', payload.s) AS ts FROM "t/#""#;
    let got = dispatch_single("tr106-r3", sql, "t/d", br#"{"s":"2024-02-29"}"#).await;
    assert_eq!(got, json!({"ts": 1_709_164_800}));
}

#[tokio::test]
async fn tr_106_row_8_find_empty_pattern() {
    assert_sel("find('hello', '')", &json!({}), json!(""));
    assert_sel("find('hello', '', 'leading')", &json!({}), json!(""));
    assert_sel("find('hello', '', 'trailing')", &json!({}), json!(""));
    let sql = r#"SELECT find(payload.s, '') AS a, find(payload.s, '', 'trailing') AS b FROM "t/#""#;
    let got = dispatch_single("tr106-r8", sql, "t/f", br#"{"s":"abc"}"#).await;
    assert_eq!(got, json!({"a": "", "b": ""}));
}

#[tokio::test]
async fn tr_106_row_11_coalesce_ne_list() {
    assert_sel(
        "coalesce_ne(payload.items)",
        &json!({"items": [null, "", "ok", "later"]}),
        json!("ok"),
    );
    assert_sel(
        "coalesce_ne(payload.items)",
        &json!({"items": [null, ""]}),
        Value::Null,
    );
    assert_sel(
        "coalesce_ne(payload.items)",
        &json!({"items": []}),
        Value::Null,
    );
    let sql = r#"SELECT coalesce_ne(payload.items) AS out FROM "t/#""#;
    let got = dispatch_single("tr106-r11", sql, "t/cne", br#"{"items":[null,"","hit"]}"#).await;
    assert_eq!(got, json!({"out": "hit"}));
}

#[tokio::test]
async fn tr_106_row_12_coalesce_list() {
    assert_sel(
        "coalesce(payload.items)",
        &json!({"items": [null, "ok", "later"]}),
        json!("ok"),
    );
    assert_sel(
        "coalesce(payload.items)",
        &json!({"items": [null, null]}),
        Value::Null,
    );
    assert_sel(
        "coalesce(payload.items)",
        &json!({"items": []}),
        Value::Null,
    );
    assert_sel("coalesce(null, 'fallback')", &json!({}), json!("fallback"));
    let sql = r#"SELECT coalesce(payload.items) AS out FROM "t/#""#;
    let got = dispatch_single("tr106-r12", sql, "t/coal", br#"{"items":[null,42]}"#).await;
    assert_eq!(got, json!({"out": 42}));
}

#[tokio::test]
async fn tr_106_row_16_lz4_uncompress_rejects_truncation() {
    use base64::Engine as _;
    use std::io::Write as _;

    let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
    enc.write_all(b"lz4-frame-check").expect("write lz4");
    let full = enc.finish().expect("finish lz4");
    let full_b64 = base64::engine::general_purpose::STANDARD.encode(&full);
    let trunc_b64 = base64::engine::general_purpose::STANDARD.encode(&full[..full.len() - 1]);

    assert_sel(
        "lz4_uncompress(payload.b)",
        &json!({"b": trunc_b64}),
        Value::Null,
    );

    let mut enc_nul = lz4_flex::frame::FrameEncoder::new(Vec::new());
    enc_nul.write_all(b"hello\0").expect("write lz4 nul");
    let full_nul = enc_nul.finish().expect("finish lz4 nul");
    let full_nul_b64 = base64::engine::general_purpose::STANDARD.encode(&full_nul);
    let trunc_nul_b64 =
        base64::engine::general_purpose::STANDARD.encode(&full_nul[..full_nul.len() - 1]);
    assert_sel(
        "lz4_uncompress(payload.b)",
        &json!({"b": trunc_nul_b64}),
        Value::Null,
    );
    assert_sel(
        "lz4_uncompress(payload.b)",
        &json!({"b": full_nul_b64}),
        json!("hello\0"),
    );

    let frame_info = lz4_flex::frame::FrameInfo::new().content_checksum(true);
    let mut enc_ck = lz4_flex::frame::FrameEncoder::with_frame_info(frame_info, Vec::new());
    enc_ck.write_all(b"lz4-frame-check").expect("write lz4");
    let full_ck = enc_ck.finish().expect("finish lz4");
    let full_ck_b64 = base64::engine::general_purpose::STANDARD.encode(&full_ck);
    let trunc_ck_b64 =
        base64::engine::general_purpose::STANDARD.encode(&full_ck[..full_ck.len() - 1]);
    let mut bad_ck = full_ck.clone();
    if let Some(last) = bad_ck.last_mut() {
        *last ^= 0x01;
    }
    let bad_ck_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_ck);
    assert_sel(
        "lz4_uncompress(payload.b)",
        &json!({"b": trunc_ck_b64}),
        Value::Null,
    );
    assert_sel(
        "lz4_uncompress(payload.b)",
        &json!({"b": bad_ck_b64}),
        Value::Null,
    );
    assert_sel(
        "lz4_uncompress(payload.b)",
        &json!({"b": full_ck_b64}),
        json!("lz4-frame-check"),
    );
    let sql = r#"SELECT lz4_uncompress(payload.b) AS out FROM "t/#""#;
    let got = dispatch_single(
        "tr106-r16",
        sql,
        "t/lz4",
        serde_json::to_vec(&json!({"b": full_b64}))
            .expect("json")
            .as_slice(),
    )
    .await;
    assert_eq!(got, json!({"out": "lz4-frame-check"}));
}

#[tokio::test]
async fn tr_106_row_19_is_empty_json_object_string() {
    assert_sel("is_empty(' {} ')", &json!({}), json!(true));
    assert_sel("is_empty('{\"k\" : \"v\"}')", &json!({}), json!(false));
    assert_sel("is_empty([])", &json!({}), json!(true));
    assert_sel("is_empty('')", &json!({}), json!(true));
    assert_sel("is_empty(null)", &json!({}), json!(true));
    let sql = r#"SELECT is_empty(payload.a) AS a, is_empty(payload.b) AS b FROM "t/#""#;
    let got = dispatch_single(
        "tr106-r19",
        sql,
        "t/empty",
        br#"{"a":"{}","b":"{\"k\":\"v\"}"}"#,
    )
    .await;
    assert_eq!(got, json!({"a": true, "b": false}));
}
