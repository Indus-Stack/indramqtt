//! Rule-engine standard library tests for base64 encoding, compression,
//! hashing, context accessors, and RFC 3339 timestamps.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use base64::engine::GeneralPurpose;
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
/// MD5 lowercase hexadecimal digest length in bytes (128 bits = 32 hex digits).
const MD5_HEX_LEN: usize = 32;
/// SHA-1 lowercase hexadecimal digest length in bytes (160 bits = 40 hex digits).
const SHA1_HEX_LEN: usize = 40;
/// SHA-256 lowercase hexadecimal digest length in bytes (256 bits = 64 hex digits).
const SHA256_HEX_LEN: usize = 64;
/// RFC 1952 gzip header magic bytes.
const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];
/// Standard LZ4 frame format four-byte magic prefix.
const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];
/// Probe size in bytes for the invalid all-zero LZ4 frame check (152 bits).
const INVALID_LZ4_FRAME_BYTES: usize = 19;
/// Key count used to verify shard spread across four hash buckets.
const HASH_RANGE_SAMPLE_COUNT: u32 = 100;
/// Inclusive lower bound for the four-bucket shard check.
const HASH_RANGE_MIN: i64 = 0;
/// Inclusive upper bound for the four-bucket shard check.
const HASH_RANGE_MAX: i64 = 3;
/// Repetition count for multi-kilobyte compression roundtrip probes.
const LARGE_REPEAT_COUNT: usize = 1_000;
/// Nanoseconds in one millisecond for RFC 3339 precision checks.
const NANOS_PER_MILLI: u32 = 1_000_000;
/// Nanoseconds in one microsecond for RFC 3339 precision checks.
const NANOS_PER_MICRO: u32 = 1_000;
/// Milliseconds in one second for wall-clock bracket calculations.
const MILLIS_PER_SEC: i64 = 1_000;
/// Microseconds in one second for wall-clock bracket calculations.
const MICROS_PER_SEC: i64 = 1_000_000;
/// Nanoseconds in one second for wall-clock bracket calculations.
const NANOS_PER_SEC: i64 = 1_000_000_000;
/// UTF-8 inputs spanning all padding residues, '+'/'/' triggers, and multibyte text.
const B64_SAMPLES: &[&str] = &[
    "",
    "a",
    "ab",
    "abc",
    "abcd",
    "hello",
    ">?>",
    "???",
    "???!",
    "test+data/line=1",
    "caf\u{00e9}",
    "\u{4e2d}\u{6587}",
];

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

async fn drain_events(engine: &RuleEngine, sink: &Arc<dyn BrokerSink>) {
    let trigger = Topic::new("drain/trigger").expect("drain trigger topic");
    let matched = engine
        .dispatch_ingress(&trigger, &Bytes::from_static(b"{}"), QoS::AtMostOnce, sink)
        .await;
    assert_eq!(matched, 0, "drain trigger topic never matches test rules");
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
    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            rule_id.to_string(),
            rule_id.to_string(),
            TopicFilter::new("t/#").expect("t/# filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/tr105").expect("out/tr105 topic"),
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
    assert_eq!(rows[0].0, "out/tr105");
    rows.into_iter().next().expect("single row").1
}

fn check_b64_encode_mode(sql: &str, codec: &GeneralPurpose, forbid_pad: bool, forbid_std: bool) {
    for &sample in B64_SAMPLES {
        let row = eval_match(sql, "t/b64", &json!({"s": sample}));
        let encoded = row["out"].as_str().expect("encoded base64 string");
        if forbid_pad {
            assert!(!encoded.contains('='));
        }
        if forbid_std {
            assert!(!encoded.contains('+') && !encoded.contains('/'));
        }
        assert_eq!(encoded, codec.encode(sample.as_bytes()));
        let decoded = codec.decode(encoded).expect("valid encoded base64");
        assert_eq!(decoded, sample.as_bytes());
    }
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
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

// Standard padded base64_encode roundtrips through standard base64 decode.

#[tokio::test]
async fn tr_105_base64_encode_standard_roundtrip() {
    let sql = r#"SELECT base64_encode(payload.s) AS out FROM "t/#""#;
    check_b64_encode_mode(sql, &STANDARD, false, false);
    assert_eq!(
        eval_match(sql, "t/b64", &json!({"s": null})),
        json!({"out": null})
    );
    let got = dispatch_single("b64-std", sql, "t/b64", br#"{"s":"???!"}"#).await;
    assert_eq!(got, json!({"out": STANDARD.encode(b"???!")}));
}

// Nested base64_decode(base64_encode(...)) roundtrips across all four option modes.

#[tokio::test]
async fn tr_105_base64_roundtrip_all_option_modes() {
    let samples = [
        "hello",
        "test data",
        "a",
        "ab",
        "abc",
        "abcd",
        "test+data",
        "test/data",
        "test=data",
    ];
    let sql = concat!(
        "SELECT ",
        "base64_decode(base64_encode(payload.s)) AS std, ",
        "base64_decode(base64_encode(payload.s, 'no_padding'), 'no_padding') AS nopad, ",
        "base64_decode(base64_encode(payload.s, 'urlsafe'), 'urlsafe') AS url, ",
        "base64_decode(base64_encode(payload.s, 'no_padding', 'urlsafe'), 'urlsafe', 'no_padding') AS both ",
        r#"FROM "t/#""#,
    );

    for sample in samples {
        let row = eval_match(sql, "t/b64", &json!({"s": sample}));
        assert_eq!(
            row,
            json!({"std": sample, "nopad": sample, "url": sample, "both": sample})
        );
    }

    let got = dispatch_single("b64-rt", sql, "t/b64", br#"{"s":"test+data/="}"#).await;
    assert_eq!(
        got,
        json!({"std": "test+data/=", "nopad": "test+data/=", "url": "test+data/=", "both": "test+data/="})
    );
}

// base64_encode emits '=' padding by default, omits '=' with 'no_padding',
// and maps '+'/'/' to '-'/'_' with 'urlsafe'.

#[tokio::test]
async fn tr_105_base64_padding_and_urlsafe_alphabet() {
    let sql_pad = concat!(
        "SELECT base64_encode(payload.s) AS std, ",
        "base64_encode(payload.s, 'no_padding') AS nopad ",
        r#"FROM "t/#""#,
    );
    let pad_row = eval_match(sql_pad, "t/b64", &json!({"s": "a"}));
    let std_a = pad_row["std"].as_str().expect("standard base64 string");
    let nopad_a = pad_row["nopad"].as_str().expect("unpadded base64 string");
    assert_eq!(std_a, "YQ==");
    assert!(std_a.contains('='));
    assert_eq!(nopad_a, "YQ");
    assert!(!nopad_a.contains('='));

    let sql_url = concat!(
        "SELECT base64_encode(payload.slash) AS std_slash, ",
        "base64_encode(payload.plus) AS std_plus, ",
        "base64_encode(payload.slash, 'urlsafe') AS url_slash, ",
        "base64_encode(payload.plus, 'urlsafe') AS url_plus ",
        r#"FROM "t/#""#,
    );
    let body = json!({"slash": "???", "plus": ">?>"});
    let url_row = eval_match(sql_url, "t/b64", &body);
    let std_slash = url_row["std_slash"].as_str().expect("std_slash string");
    let std_plus = url_row["std_plus"].as_str().expect("std_plus string");
    let url_slash = url_row["url_slash"].as_str().expect("url_slash string");
    let url_plus = url_row["url_plus"].as_str().expect("url_plus string");

    assert_eq!(std_slash, "Pz8/");
    assert!(std_slash.contains('/'));
    assert_eq!(std_plus, "Pj8+");
    assert!(std_plus.contains('+'));
    assert_eq!(url_slash, "Pz8_");
    assert!(!url_slash.contains('+') && !url_slash.contains('/') && url_slash.contains('_'));
    assert_eq!(url_plus, "Pj8-");
    assert!(!url_plus.contains('+') && !url_plus.contains('/') && url_plus.contains('-'));

    let bytes = serde_json::to_vec(&body).expect("serialize JSON body");
    let got = dispatch_single("b64-fmt", sql_url, "t/b64", &bytes).await;
    assert_eq!(
        got,
        json!({"std_slash": "Pz8/", "std_plus": "Pj8+", "url_slash": "Pz8_", "url_plus": "Pj8-"})
    );
}

// base64_encode with 'no_padding' omits '=' and decodes with unpadded standard base64.

#[tokio::test]
async fn tr_105_base64_encode_omits_padding() {
    let sql = r#"SELECT base64_encode(payload.s, 'no_padding') AS out FROM "t/#""#;
    check_b64_encode_mode(sql, &STANDARD_NO_PAD, true, false);
    let got = dispatch_single("b64-nopad", sql, "t/b64", br#"{"s":"a"}"#).await;
    assert_eq!(got, json!({"out": "YQ"}));
}

// base64_encode with 'no_padding' and 'urlsafe' omits '+', '/', and '='.

#[tokio::test]
async fn tr_105_base64_encode_unpadded_urlsafe_alphabet() {
    let sql_a = r#"SELECT base64_encode(payload.s, 'no_padding', 'urlsafe') AS out FROM "t/#""#;
    let sql_b = r#"SELECT base64_encode(payload.s, 'urlsafe', 'no_padding') AS out FROM "t/#""#;
    check_b64_encode_mode(sql_a, &URL_SAFE_NO_PAD, true, true);
    check_b64_encode_mode(sql_b, &URL_SAFE_NO_PAD, true, true);
    let got = dispatch_single("b64-url-np", sql_a, "t/b64", br#"{"s":"???!"}"#).await;
    assert_eq!(got, json!({"out": "Pz8_IQ"}));
}

// base64_encode with 'urlsafe' avoids '+' and '/' and decodes with padded urlsafe base64.

#[tokio::test]
async fn tr_105_base64_encode_urlsafe_alphabet() {
    let sql = r#"SELECT base64_encode(payload.s, 'urlsafe') AS out FROM "t/#""#;
    check_b64_encode_mode(sql, &URL_SAFE, false, true);
    let got = dispatch_single("b64-url", sql, "t/b64", br#"{"s":"???!"}"#).await;
    assert_eq!(got, json!({"out": "Pz8_IQ=="}));
}

// clientid() returns null when absent and returns the client identifier when present.

#[tokio::test]
async fn tr_105_clientid_accessor_absent_and_present() {
    ensure_stdlib_registered();
    let registry = rekuiper_core::plugin::get_global_udf_registry();

    {
        let _guard = RuleContextGuard::enter(RuleContext::default());
        assert_eq!(registry.call_udf("clientid", &[]), Some(Value::Null));
    }
    {
        let _guard = RuleContextGuard::enter(RuleContext {
            client_id: Some("cid-ctx-01".to_string()),
            ..Default::default()
        });
        assert_eq!(
            registry.call_udf("clientid", &[]),
            Some(Value::String("cid-ctx-01".to_string()))
        );
    }

    let sql = r#"SELECT clientid() AS cid FROM "t/#""#;
    assert_eq!(
        eval_match(sql, "t/1", &json!({"x": 1})),
        json!({"cid": null})
    );
    assert_eq!(
        eval_match(sql, "t/1", &json!({"clientid": "cid-rec-02"})),
        json!({"cid": "cid-rec-02"})
    );
    assert_eq!(
        eval_match(
            r#"SELECT clientid('extra') AS cid FROM "t/#""#,
            "t/1",
            &json!({"clientid": "cid-rec-02"})
        ),
        json!({"cid": null})
    );

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            "cid-event".to_string(),
            "cid-event".to_string(),
            TopicFilter::new("#").expect("wildcard filter"),
            Some(r#"SELECT clientid() AS cid FROM "$events/client_connected""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/cid").expect("out/cid topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("event rule creates");

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "cid-event-03".to_string(),
        username: Some("u1".to_string()),
        peerhost: None,
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(
        sink.drain_json(),
        vec![("out/cid".to_string(), json!({"cid": "cid-event-03"}))]
    );
}

// gzip and gunzip roundtrip across empty, short, repeated, JSON, and UTF-8 inputs.

#[tokio::test]
async fn tr_105_gzip_and_gunzip_roundtrip() {
    let repeated = "repeat-".repeat(LARGE_REPEAT_COUNT);
    let samples = [
        "",
        "a",
        "hello world",
        r#"{"temp":22.5,"ok":true}"#,
        "caf\u{00e9}-\u{4e2d}\u{6587}",
        repeated.as_str(),
    ];
    let sql = r#"SELECT gzip(payload.s) AS gz, gunzip(gzip(payload.s)) AS rt FROM "t/#""#;

    for sample in samples {
        let row = eval_match(sql, "t/gz", &json!({"s": sample}));
        let gz = row["gz"].as_str().expect("gzip base64 string");
        let raw_gz = STANDARD.decode(gz).expect("gzip wire form is valid base64");
        assert!(raw_gz.starts_with(&GZIP_MAGIC));
        assert_eq!(row["rt"], json!(sample));
    }

    let got = dispatch_single(
        "gz-rt",
        r#"SELECT gunzip(gzip(payload.s)) AS rt FROM "t/#""#,
        "t/gz",
        br#"{"s":"stream-gzip-payload"}"#,
    )
    .await;
    assert_eq!(got, json!({"rt": "stream-gzip-payload"}));
}

// md5, sha, and sha256 emit 32-, 40-, and 64-byte lowercase hexadecimal digests.

#[tokio::test]
async fn tr_105_md5_sha_sha256_hex_digests() {
    let samples = ["", "abc", "hello world", "caf\u{00e9}", "\u{4e2d}\u{6587}"];
    let sql =
        r#"SELECT md5(payload.s) AS m, sha(payload.s) AS s1, sha256(payload.s) AS s256 FROM "t/#""#;

    for sample in samples {
        let row = eval_match(sql, "t/hash", &json!({"s": sample}));
        let m = row["m"].as_str().expect("md5 string");
        let s1 = row["s1"].as_str().expect("sha string");
        let s256 = row["s256"].as_str().expect("sha256 string");
        assert_eq!(m.len(), MD5_HEX_LEN);
        assert_eq!(s1.len(), SHA1_HEX_LEN);
        assert_eq!(s256.len(), SHA256_HEX_LEN);
        assert!(is_lower_hex(m) && is_lower_hex(s1) && is_lower_hex(s256));
    }

    assert_eq!(
        eval_match(sql, "t/hash", &json!({"s": ""})),
        json!({
            "m": "d41d8cd98f00b204e9800998ecf8427e",
            "s1": "da39a3ee5e6b4b0d3255bfef95601890afd80709",
            "s256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        })
    );

    let abc_row = dispatch_single("hash-abc", sql, "t/hash", br#"{"s":"abc"}"#).await;
    assert_eq!(
        abc_row,
        json!({
            "m": "900150983cd24fb0d6963f7d28e17f72",
            "s1": "a9993e364706816aba3e25717850c26c9cd0d89d",
            "s256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        })
    );
}

// hash_to_range maps keys stably into [min, max], covers all buckets, and
// returns null on inverted ranges or empty keys.

#[tokio::test]
async fn tr_105_hash_to_range_stability_and_spread() {
    let sql = r#"SELECT hash_to_range(payload.k, payload.lo, payload.hi) AS shard FROM "t/#""#;
    let probe = json!({"k": "A_C001", "lo": HASH_RANGE_MIN, "hi": HASH_RANGE_MAX});
    let shard = eval_match(sql, "t/shard", &probe)["shard"]
        .as_i64()
        .expect("integer shard");
    assert!((HASH_RANGE_MIN..=HASH_RANGE_MAX).contains(&shard));
    assert_eq!(eval_match(sql, "t/shard", &probe)["shard"], json!(shard));

    let mut buckets = BTreeSet::new();
    for n in 1..=HASH_RANGE_SAMPLE_COUNT {
        let row = eval_match(
            sql,
            "t/shard",
            &json!({"k": n.to_string(), "lo": HASH_RANGE_MIN, "hi": HASH_RANGE_MAX}),
        );
        buckets.insert(row["shard"].as_i64().expect("integer bucket"));
    }
    let expected: BTreeSet<i64> = (HASH_RANGE_MIN..=HASH_RANGE_MAX).collect();
    assert_eq!(buckets, expected);

    // Inverted range and empty key fail closed to null.
    assert_eq!(
        eval_match(
            sql,
            "t/shard",
            &json!({"k": "x", "lo": HASH_RANGE_MAX, "hi": HASH_RANGE_MIN})
        ),
        json!({"shard": null})
    );
    assert_eq!(
        eval_match(
            sql,
            "t/shard",
            &json!({"k": "", "lo": HASH_RANGE_MIN, "hi": HASH_RANGE_MAX})
        ),
        json!({"shard": null})
    );

    let got = dispatch_single(
        "hash-range",
        sql,
        "t/shard",
        br#"{"k":"A_C001","lo":0,"hi":3}"#,
    )
    .await;
    assert_eq!(got, json!({"shard": shard}));
}

// lz4_compress emits a frame starting with the standard LZ4 magic bytes and
// lz4_uncompress recovers the original text.

#[tokio::test]
async fn tr_105_lz4_frame_roundtrip_and_magic() {
    let repeated = "hello".repeat(LARGE_REPEAT_COUNT);
    let samples = [
        "",
        "a",
        "hello LZ4",
        "caf\u{00e9}-\u{4e2d}\u{6587}",
        repeated.as_str(),
    ];
    let sql = r#"SELECT lz4_compress(payload.s) AS enc, lz4_uncompress(lz4_compress(payload.s)) AS dec FROM "t/#""#;

    for sample in samples {
        let row = eval_match(sql, "t/lz4", &json!({"s": sample}));
        let enc = row["enc"].as_str().expect("lz4 base64 string");
        let raw_frame = STANDARD.decode(enc).expect("lz4 wire form is valid base64");
        assert!(raw_frame.starts_with(&LZ4_FRAME_MAGIC));
        assert_eq!(row["dec"], json!(sample));
    }

    let got = dispatch_single("lz4-rt", sql, "t/lz4", br#"{"s":"frame-roundtrip"}"#).await;
    let raw_frame = STANDARD
        .decode(got["enc"].as_str().expect("dispatched lz4 string"))
        .expect("dispatched lz4 wire form is valid base64");
    assert!(raw_frame.starts_with(&LZ4_FRAME_MAGIC));
    assert_eq!(got["dec"], json!("frame-roundtrip"));
}

// SELECT lz4_uncompress(payload) AS decoded recovers compressed text payloads.

#[tokio::test]
async fn tr_105_lz4_uncompress_payload_query() {
    let data = "hello LZ4";
    let enc_row = eval_match(
        r#"SELECT lz4_compress(payload.s) AS enc FROM "t/#""#,
        "t/1",
        &json!({"s": data}),
    );
    let compressed = enc_row["enc"]
        .as_str()
        .expect("compressed string")
        .to_string();

    let sql = r#"SELECT lz4_uncompress(payload) AS decoded FROM "t/#""#;
    assert_eq!(
        eval_match(sql, "t/1", &Value::String(compressed.clone())),
        json!({"decoded": data})
    );
    let got = dispatch_single("lz4-sql", sql, "t/1", compressed.as_bytes()).await;
    assert_eq!(got, json!({"decoded": data}));
}

// lz4_uncompress returns null on an invalid 19-zero-byte frame while decoding valid frames.

#[tokio::test]
async fn tr_105_lz4_uncompress_rejects_invalid_frame() {
    let sql = r#"SELECT lz4_uncompress(payload) AS decoded FROM "t/#""#;

    // Positive control proves lz4_uncompress decodes a valid frame.
    let enc_row = eval_match(
        r#"SELECT lz4_compress(payload.s) AS enc FROM "t/#""#,
        "t/1",
        &json!({"s": "valid-lz4"}),
    );
    let valid_b64 = enc_row["enc"].as_str().expect("valid lz4 base64");
    assert_eq!(
        eval_match(sql, "t/1", &Value::String(valid_b64.to_string())),
        json!({"decoded": "valid-lz4"})
    );

    let zero_frame_b64 = STANDARD.encode([0u8; INVALID_LZ4_FRAME_BYTES]);
    assert_eq!(
        eval_match(sql, "t/1", &Value::String(zero_frame_b64.clone())),
        json!({"decoded": null})
    );
    assert_eq!(
        eval_match(
            sql,
            "t/1",
            &Value::String("\0".repeat(INVALID_LZ4_FRAME_BYTES))
        ),
        json!({"decoded": null})
    );
    let got = dispatch_single("lz4-invalid", sql, "t/1", zero_frame_b64.as_bytes()).await;
    assert_eq!(got, json!({"decoded": null}));
}

// msgid() returns null when absent and returns the message identifier when present.

#[tokio::test]
async fn tr_105_msgid_accessor_absent_and_present() {
    ensure_stdlib_registered();
    let registry = rekuiper_core::plugin::get_global_udf_registry();

    {
        let _guard = RuleContextGuard::enter(RuleContext::default());
        assert_eq!(registry.call_udf("msgid", &[]), Some(Value::Null));
    }
    {
        let _guard = RuleContextGuard::enter(RuleContext {
            msg_id: Some("00060f4b8c3b1e92a4c1000000000001".to_string()),
            ..Default::default()
        });
        assert_eq!(
            registry.call_udf("msgid", &[]),
            Some(Value::String(
                "00060f4b8c3b1e92a4c1000000000001".to_string()
            ))
        );
    }

    let sql = r#"SELECT msgid() AS mid FROM "t/#""#;
    assert_eq!(
        eval_match(sql, "t/1", &json!({"x": 1})),
        json!({"mid": null})
    );
    assert_eq!(
        eval_match(
            sql,
            "t/1",
            &json!({"id": "00060f4b8c3b1e92a4c1000000000002"})
        ),
        json!({"mid": "00060f4b8c3b1e92a4c1000000000002"})
    );
    assert_eq!(
        eval_match(
            sql,
            "t/1",
            &json!({"msgid": "00060f4b8c3b1e92a4c1000000000003"})
        ),
        json!({"mid": "00060f4b8c3b1e92a4c1000000000003"})
    );
    assert_eq!(
        eval_match(
            r#"SELECT msgid('extra') AS mid FROM "t/#""#,
            "t/1",
            &json!({"id": "00060f4b8c3b1e92a4c1000000000002"})
        ),
        json!({"mid": null})
    );

    let got = dispatch_single(
        "msgid-ingress",
        sql,
        "t/1",
        br#"{"id":"00060f4b8c3b1e92a4c1000000000004"}"#,
    )
    .await;
    assert_eq!(got, json!({"mid": "00060f4b8c3b1e92a4c1000000000004"}));
}

// now_rfc3339() returns a valid UTC RFC 3339 string at second precision.

#[tokio::test]
async fn tr_105_now_rfc3339_second_precision() {
    let sql = r#"SELECT now_rfc3339() AS ts FROM "t/#""#;
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch");
    let row = eval_match(sql, "t/time", &json!({}));
    let after = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch");

    let ts = row["ts"].as_str().expect("RFC 3339 string");
    assert!(ts.ends_with('Z') && !ts.contains('.'));
    let dt = DateTime::parse_from_rfc3339(ts).expect("valid RFC 3339 timestamp");
    assert_eq!(dt.offset().local_minus_utc(), 0);
    assert_eq!(dt.timestamp_subsec_nanos(), 0);
    assert!((before.as_secs() as i64..=after.as_secs() as i64).contains(&dt.timestamp()));

    let parsed = eval_match(
        r#"SELECT rfc3339_to_unix_ts(payload.ts) AS epoch FROM "t/#""#,
        "t/time",
        &json!({"ts": ts}),
    );
    assert_eq!(parsed, json!({"epoch": dt.timestamp()}));

    let got = dispatch_single("now-rfc3339", sql, "t/time", b"{}").await;
    let d_ts = got["ts"].as_str().expect("dispatched RFC 3339 string");
    assert!(d_ts.ends_with('Z') && !d_ts.contains('.'));
    DateTime::parse_from_rfc3339(d_ts).expect("dispatched timestamp parses as RFC 3339");
}

// now_rfc3339(unit) formats valid UTC RFC 3339 strings for all four time units.

#[tokio::test]
async fn tr_105_now_rfc3339_explicit_time_units() {
    let sql = r#"SELECT now_rfc3339(payload.unit) AS ts FROM "t/#""#;
    let parse_sql = r#"SELECT rfc3339_to_unix_ts(payload.ts, payload.unit) AS epoch FROM "t/#""#;

    for unit in ["second", "millisecond", "microsecond", "nanosecond"] {
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch");
        let row = eval_match(sql, "t/time", &json!({"unit": unit}));
        let after = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch");

        let ts = row["ts"].as_str().expect("RFC 3339 string");
        assert!(ts.ends_with('Z'));
        let dt = DateTime::parse_from_rfc3339(ts).expect("valid RFC 3339 timestamp");
        assert_eq!(dt.offset().local_minus_utc(), 0);

        let got = match unit {
            "second" => {
                assert_eq!(dt.timestamp_subsec_nanos(), 0);
                dt.timestamp()
            }
            "millisecond" => {
                assert_eq!(dt.timestamp_subsec_nanos() % NANOS_PER_MILLI, 0);
                dt.timestamp_millis()
            }
            "microsecond" => {
                assert_eq!(dt.timestamp_subsec_nanos() % NANOS_PER_MICRO, 0);
                dt.timestamp_micros()
            }
            "nanosecond" => dt.timestamp_nanos_opt().expect("nanosecond epoch in range"),
            _ => unreachable!("fixed unit list"),
        };
        let lo = duration_in_unit(before, unit);
        let hi = duration_in_unit(after, unit);
        assert!((lo..=hi).contains(&got));

        let parsed = eval_match(parse_sql, "t/time", &json!({"ts": ts, "unit": unit}));
        assert_eq!(parsed, json!({"epoch": got}));
    }

    assert_eq!(
        eval_match(sql, "t/time", &json!({"unit": "bogus"})),
        json!({"ts": null})
    );
    assert_eq!(
        eval_match(sql, "t/time", &json!({"unit": "minute"})),
        json!({"ts": null})
    );

    let got = dispatch_single(
        "now-rfc3339-units",
        r#"SELECT now_rfc3339('millisecond') AS ms, now_rfc3339('nanosecond') AS ns FROM "t/#""#,
        "t/time",
        b"{}",
    )
    .await;
    DateTime::parse_from_rfc3339(got["ms"].as_str().expect("millisecond timestamp"))
        .expect("dispatched millisecond timestamp parses");
    DateTime::parse_from_rfc3339(got["ns"].as_str().expect("nanosecond timestamp"))
        .expect("dispatched nanosecond timestamp parses");
}

#[tokio::test]
async fn tr_105_row_2_base64_multi_options() {
    let sql_enc = r#"SELECT base64_encode(payload.s, 'urlsafe', 'unknown_a', 'urlsafe', 'no_padding', 'unknown_b') AS enc FROM "t/#""#;
    assert_t(sql_enc, &json!({"s": "???!"}), json!({"enc": "Pz8_IQ"}));

    let sql_dec = r#"SELECT base64_decode(payload.b, 'unknown_a', 'no_padding', 'urlsafe', 'unknown_b') AS dec FROM "t/#""#;
    assert_t(sql_dec, &json!({"b": "Pz8_IQ"}), json!({"dec": "???!"}));

    assert_sel("base64_encode('hello', 123)", &json!({}), Value::Null);
    assert_sel(
        "base64_encode('a', 'o1', 'o2', 'o3', 'o4', 'o5', 'o6', 'o7', 'o8', 'o9', 'o10', 'o11', 'o12', 'o13', 'o14', 'o15', 'o16')",
        &json!({}),
        json!("YQ=="),
    );
    assert_sel(
        "base64_encode('a', 'o1', 'o2', 'o3', 'o4', 'o5', 'o6', 'o7', 'o8', 'o9', 'o10', 'o11', 'o12', 'o13', 'o14', 'o15', 'o16', 'o17')",
        &json!({}),
        Value::Null,
    );

    let got = dispatch_single("tr105-r2", sql_dec, "t/b64", br#"{"b":"Pz8_IQ"}"#).await;
    assert_eq!(got, json!({"dec": "???!"}));
}

#[tokio::test]
async fn tr_105_row_9_date_to_unix_ts_strftime() {
    assert_sel(
        "date_to_unix_ts('second', '%Y-%m-%d %H:%M:%S', '2024-02-29 12:34:56')",
        &json!({}),
        json!(1_709_210_096),
    );
    assert_sel(
        "date_to_unix_ts('millisecond', '%Y-%m-%d %H:%M:%S.%3N', '2024-01-01 00:00:00.123')",
        &json!({}),
        json!(1_704_067_200_123i64),
    );
    assert_sel(
        "date_to_unix_ts('second', '%y-%m-%d', '68-01-01')",
        &json!({}),
        json!(3_092_601_600i64),
    );
    assert_sel(
        "date_to_unix_ts('second', '%y-%m-%d', '69-01-01')",
        &json!({}),
        json!(-31_536_000i64),
    );
    assert_sel(
        "date_to_unix_ts('second', '+02:00', '%Y-%m-%d %H:%M:%S%:z', '2024-01-01 08:00:00+08:00')",
        &json!({}),
        json!(1_704_067_200),
    );
    assert_sel(
        "date_to_unix_ts('second', '%Y-%m-%d', '2023-02-29')",
        &json!({}),
        Value::Null,
    );
    assert_sel(
        "date_to_unix_ts('second', '%Y-%m-%d', '2024-02-30')",
        &json!({}),
        Value::Null,
    );
    assert_sel(
        "date_to_unix_ts('second', '%Y-%m-%d', '2022-05-32')",
        &json!({}),
        Value::Null,
    );

    let sql =
        r#"SELECT date_to_unix_ts('second', '%Y-%m-%d %H:%M:%S%z', payload.s) AS ts FROM "t/#""#;
    let got = dispatch_single(
        "tr105-r9",
        sql,
        "t/ts",
        br#"{"s":"2024-01-01 08:00:00+0800"}"#,
    )
    .await;
    assert_eq!(got, json!({"ts": 1_704_067_200}));
}

#[tokio::test]
async fn tr_105_row_10_format_date_offsets_and_strftime() {
    assert_sel(
        "format_date('second', '+08:00', '%Y-%m-%d %H:%M:%S %:z', 1704067200)",
        &json!({}),
        json!("2024-01-01 08:00:00 +08:00"),
    );
    assert_sel(
        "format_date('millisecond', '+04:00', '%Y-%m-%d %H:%M:%S.%3N %z', 1704067200123)",
        &json!({}),
        json!("2024-01-01 04:00:00.123 +0400"),
    );
    assert_sel(
        "format_date('second', '+00:02:15', 'yyyy-MM-dd HH:mm:ss', 0)",
        &json!({}),
        json!("1970-01-01 00:02:15"),
    );
    let sql = r#"SELECT format_date('second', payload.tz, '%Y-%m-%d %H:%M:%S', 0) AS d FROM "t/#""#;
    let got = dispatch_single("tr105-r10", sql, "t/fmt", br#"{"tz":"+07:00"}"#).await;
    assert_eq!(got, json!({"d": "1970-01-01 07:00:00"}));
}

#[tokio::test]
async fn tr_105_row_17_zip_unzip_roundtrip() {
    let sql = r#"SELECT unzip(zip(payload.s)) AS out FROM "t/#""#;
    assert_t(
        sql,
        &json!({"s": "hello rule engine"}),
        json!({"out": "hello rule engine"}),
    );

    let got = dispatch_single("tr105-r17", sql, "t/zip", br#"{"s":"roundtrip-payload"}"#).await;
    assert_eq!(got, json!({"out": "roundtrip-payload"}));
}
