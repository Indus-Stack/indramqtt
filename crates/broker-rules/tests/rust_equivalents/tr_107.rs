//! Template parsing and rendering tests for hyphenated accessors, scalar and
//! structured values, custom binding lookups, and missing bindings.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_connectors::{render_template, render_template_with};
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{
    parse_function_action, render_republish, republish_args_from_json, validate_republish_args,
    BackpressurePolicy, BrokerSink, InputMessage, RepublishMessage, RuleAction, RuleEngine,
    RuleEngineError,
};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;

struct RecordingSink {
    published: Mutex<Vec<(String, Bytes)>>,
}

impl RecordingSink {
    fn new() -> Self {
        Self {
            published: Mutex::new(Vec::new()),
        }
    }

    fn drain_raw(&self) -> Vec<(String, Bytes)> {
        let mut guard = self.published.lock().expect("recording sink lock");
        std::mem::take(&mut *guard)
    }

    fn drain_json(&self) -> Vec<(String, Value)> {
        self.drain_raw()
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

fn render_republish_row(
    topic_tmpl: &str,
    payload_tmpl: &str,
    row: &[u8],
) -> Result<RepublishMessage, String> {
    let args = republish_args_from_json(&json!({
        "topic": topic_tmpl,
        "payload": payload_tmpl,
    }))
    .expect("republish args parse");
    validate_republish_args(&args).expect("republish args validate");
    let topic = Topic::new("in/tmpl").expect("input topic");
    render_republish(
        &args,
        &Bytes::copy_from_slice(row),
        InputMessage {
            topic: &topic,
            qos: QoS::AtMostOnce,
            retain: false,
            payload: None,
        },
    )
}

async fn dispatch_republish(
    rule_name: &str,
    topic_tmpl: &str,
    payload_tmpl: &str,
    body: &[u8],
) -> (Vec<(String, Bytes)>, u64) {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": topic_tmpl,
            "payload": payload_tmpl,
        })),
    )
    .expect("republish action parses");
    let rule = engine
        .create_rule(
            rule_name.to_string(),
            TopicFilter::new("in/+").expect("input filter"),
            None,
            true,
            vec![action],
        )
        .expect("rule creates");
    let topic = Topic::new("in/event").expect("input topic");
    let matched = engine
        .dispatch_ingress(
            &topic,
            &Bytes::copy_from_slice(body),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1, "rule {rule_name} matches ingress topic");
    let failed = engine
        .get_rule(&rule.id)
        .expect("rule exists")
        .actions_failed_cnt
        .load(Ordering::SeqCst);
    (sink.drain_raw(), failed)
}

fn lookup_custom(store: &BTreeMap<&str, Value>, name: &str) -> Option<String> {
    let mut segments = name.split('.');
    let first = segments.next()?;
    let mut current = store.get(first)?;
    for segment in segments {
        current = current.as_object()?.get(segment)?;
    }
    Some(match current {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    })
}

// A hyphenated placeholder accessor splits on dots only and keeps hyphens inside the segment.

#[tokio::test]
async fn tr_107_template_accessor_hyphen_splits_on_dots_only() {
    let mut seen = Vec::new();
    let scanned = render_template_with("${zone.rack-id}", |name| {
        seen.push(name.to_string());
        Some("r9".to_string())
    })
    .expect("hyphenated accessor scans");
    assert_eq!(seen, ["zone.rack-id"]);
    assert_eq!(scanned, "r9");

    let hit_row = br#"{"zone":{"rack-id":"r9","rack":{"id":"wrong"}}}"#;
    let rendered = render_republish_row("out/${zone.rack-id}", "${zone.rack-id}", hit_row)
        .expect("hyphenated accessor renders");
    assert_eq!(rendered.topic.as_str(), "out/r9");
    assert_eq!(rendered.payload, Bytes::from_static(b"r9"));

    let split_row = br#"{"zone":{"rack":{"id":"wrong"}}}"#;
    let miss = render_republish_row("out/miss", "${zone.rack-id}", split_row)
        .expect("missing hyphenated key renders undefined");
    assert_eq!(miss.payload, Bytes::from_static(b"undefined"));

    let (rows, failed) = dispatch_republish(
        "hyphen-accessor",
        "out/${zone.rack-id}",
        "${zone.rack-id}",
        hit_row,
    )
    .await;
    assert_eq!(failed, 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/r9");
    assert_eq!(rows[0].1, Bytes::from_static(b"r9"));
}

// Template rendering formats strings, numbers, nested objects, subfields, arrays, and UTF-8.

#[tokio::test]
async fn tr_107_template_renders_scalars_nested_array_and_utf8() {
    let tmpl =
        "s:${str_val},i:${int_val},f:${flt_val},o:${obj},leaf:${obj.leaf},arr:${nums},u:${label}";
    let row = serde_json::to_vec(&json!({
        "str_val": "ok",
        "int_val": 42,
        "flt_val": 2.5,
        "obj": {"leaf": "hi-leaf"},
        "nums": [4, 8, 500],
        "label": "caf\u{e9} \u{6771}\u{4eac}",
    }))
    .expect("row encodes to JSON");
    let expected =
        "s:ok,i:42,f:2.5,o:{\"leaf\":\"hi-leaf\"},leaf:hi-leaf,arr:[4,8,500],u:caf\u{e9} \u{6771}\u{4eac}";

    let rendered = render_republish_row("out/render", tmpl, &row).expect("template renders");
    assert_eq!(rendered.payload, Bytes::from(expected.as_bytes().to_vec()));

    let (rows, failed) = dispatch_republish("render-types", "out/render", tmpl, &row).await;
    assert_eq!(failed, 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/render");
    assert_eq!(rows[0].1, Bytes::from(expected.as_bytes().to_vec()));
}

// Custom binding lookup resolves flat and nested keys and reports missing or non-map paths.

#[test]
fn tr_107_template_renders_with_custom_binding_lookup() {
    let mut store = BTreeMap::new();
    store.insert("host", json!("edge-1"));
    store.insert("metric", json!({"cpu": {"pct": 64}}));

    let mut seen = Vec::new();
    let fallback_out = render_template_with(
        "h:${host},c:${metric.cpu.pct},m:${absent},x:${metric.cpu.pct.extra}",
        |name| {
            seen.push(name.to_string());
            Some(lookup_custom(&store, name).unwrap_or_else(|| "undefined".to_string()))
        },
    )
    .expect("fallback custom lookup renders");
    assert_eq!(
        seen,
        ["host", "metric.cpu.pct", "absent", "metric.cpu.pct.extra"]
    );
    assert_eq!(fallback_out, "h:edge-1,c:64,m:undefined,x:undefined");

    let strict_ok = render_template_with("h:${host},c:${metric.cpu.pct}", |name| {
        lookup_custom(&store, name)
    })
    .expect("strict custom lookup succeeds when keys exist");
    assert_eq!(strict_ok, "h:edge-1,c:64");

    let missing_err = render_template_with("m:${absent}", |name| lookup_custom(&store, name))
        .expect_err("strict custom lookup fails on missing key")
        .to_string();
    assert!(
        missing_err.contains("unknown template variable \"absent\""),
        "unexpected error: {missing_err}"
    );

    let non_map_err = render_template_with("x:${metric.cpu.pct.extra}", |name| {
        lookup_custom(&store, name)
    })
    .expect_err("strict custom lookup fails on non-map traversal")
    .to_string();
    assert!(
        non_map_err.contains("unknown template variable \"metric.cpu.pct.extra\""),
        "unexpected error: {non_map_err}"
    );
}

// Adjacent placeholders separated by a literal hyphen parse as two distinct variables.

#[tokio::test]
async fn tr_107_template_renders_hyphen_between_placeholders() {
    let mut seen = Vec::new();
    let out = render_template_with("${first}-${second}", |name| {
        seen.push(name.to_string());
        match name {
            "first" => Some("west".to_string()),
            "second" => Some("east".to_string()),
            _ => None,
        }
    })
    .expect("adjacent placeholders render");
    assert_eq!(seen, ["first", "second"]);
    assert_eq!(out, "west-east");

    let flat = render_template(
        "${first}-${second}",
        &[
            ("first", "west".to_string()),
            ("second", "east".to_string()),
        ],
    )
    .expect("flat template renders");
    assert_eq!(flat, "west-east");

    let (rows, failed) = dispatch_republish(
        "hyphen-between",
        "out/${first}-${second}",
        "${first}-${second}",
        br#"{"first":"west","second":"east"}"#,
    )
    .await;
    assert_eq!(failed, 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/west-east");
    assert_eq!(rows[0].1, Bytes::from_static(b"west-east"));
}

// Leading, trailing, and bare hyphen variable names render bound values or undefined.

#[tokio::test]
async fn tr_107_template_renders_hyphen_edge_names() {
    let tmpl = "${-lead},${trail-},${-}";
    let mut seen = Vec::new();
    let out = render_template_with(tmpl, |name| {
        seen.push(name.to_string());
        match name {
            "-lead" => Some("north".to_string()),
            "trail-" => Some("south".to_string()),
            "-" => Some("center".to_string()),
            _ => None,
        }
    })
    .expect("edge hyphen names render");
    assert_eq!(seen, ["-lead", "trail-", "-"]);
    assert_eq!(out, "north,south,center");

    let bound_row = br#"{"-lead":"north","trail-":"south","-":"center"}"#;
    let (bound_rows, bound_failed) = dispatch_republish(
        "hyphen-edges-bound",
        "out/${-lead}/${trail-}/${-}",
        tmpl,
        bound_row,
    )
    .await;
    assert_eq!(bound_failed, 0);
    assert_eq!(bound_rows.len(), 1);
    assert_eq!(bound_rows[0].0, "out/north/south/center");
    assert_eq!(bound_rows[0].1, Bytes::from_static(b"north,south,center"));

    let (empty_rows, empty_failed) =
        dispatch_republish("hyphen-edges-missing", "out/edges", tmpl, b"{}").await;
    assert_eq!(empty_failed, 0);
    assert_eq!(empty_rows.len(), 1);
    assert_eq!(empty_rows[0].0, "out/edges");
    assert_eq!(
        empty_rows[0].1,
        Bytes::from_static(b"undefined,undefined,undefined")
    );

    let strict_err = render_republish_row("out/${-}", "ok", b"{}")
        .expect_err("strict topic fails on missing bare hyphen variable");
    assert!(
        strict_err.contains("unknown template variable \"-\""),
        "unexpected error: {strict_err}"
    );
}

// Hyphenated top-level and dotted-nested variable names parse and render bound values.

#[tokio::test]
async fn tr_107_template_renders_hyphenated_top_and_nested_names() {
    let tmpl = "key:${req-id},auth:${session.auth-token}";
    let mut seen = Vec::new();
    let out = render_template_with(tmpl, |name| {
        seen.push(name.to_string());
        match name {
            "req-id" => Some("req7".to_string()),
            "session.auth-token" => Some("tok9".to_string()),
            _ => None,
        }
    })
    .expect("hyphenated names render");
    assert_eq!(seen, ["req-id", "session.auth-token"]);
    assert_eq!(out, "key:req7,auth:tok9");

    let row = br#"{"req-id":"req7","session":{"auth-token":"tok9"}}"#;
    let (rows, failed) = dispatch_republish(
        "hyphen-names",
        "out/${req-id}/${session.auth-token}",
        tmpl,
        row,
    )
    .await;
    assert_eq!(failed, 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/req7/tok9");
    assert_eq!(rows[0].1, Bytes::from_static(b"key:req7,auth:tok9"));
}

// Missing top-level, nested, empty-map, and non-map paths render undefined or fail strictly.

#[tokio::test]
async fn tr_107_template_missing_bindings_undefined_and_strict_error() {
    let row = br#"{"empty":{},"branch":{"count":77}}"#;
    let tmpl = "p1:${p1},p2:${p2},p3:${branch.count.deeper},p4:${absent.child},p5:${empty.missing}";
    let expected =
        Bytes::from_static(b"p1:undefined,p2:undefined,p3:undefined,p4:undefined,p5:undefined");

    let rendered =
        render_republish_row("out/missing", tmpl, row).expect("non-strict payload renders");
    assert_eq!(rendered.payload, expected);

    let (rows, failed) = dispatch_republish("missing-payload", "out/missing", tmpl, row).await;
    assert_eq!(failed, 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/missing");
    assert_eq!(rows[0].1, expected);

    for var in [
        "p1",
        "p2",
        "branch.count.deeper",
        "absent.child",
        "empty.missing",
    ] {
        let topic_tmpl = format!("out/${{{var}}}");
        let err = render_republish_row(&topic_tmpl, "ok", row)
            .expect_err("strict topic fails on missing binding");
        assert!(
            err.contains(&format!("unknown template variable {var:?}")),
            "unexpected error for {var}: {err}"
        );
    }

    let (strict_rows, strict_failed) =
        dispatch_republish("missing-topic", "out/${branch.count.deeper}", "ok", row).await;
    assert!(strict_rows.is_empty());
    assert_eq!(strict_failed, 1);

    let flat_err = render_template("out/${p1}", &[])
        .expect_err("strict flat template fails on missing binding")
        .to_string();
    assert!(
        flat_err.contains("unknown template variable \"p1\""),
        "unexpected error: {flat_err}"
    );
}

#[tokio::test]
async fn tr_107_row_3_join_to_sql_values_string_arrays() {
    let sql = r#"SELECT join_to_sql_values_string(payload.items) AS out FROM "t/#""#;
    let payload = json!({
        "items": [
            "a'b",
            [4, 5, 6],
            [{"k": 1, "v": "x'y"}]
        ]
    });
    let (matched, projected) =
        broker_rules::try_evaluate(Some(sql), None, "t/sqlv", &payload).expect("SQL evaluates");
    assert!(matched);
    assert_eq!(
        projected,
        Some(json!({"out": "'a''b', '[4,5,6]', '[{\"k\":1,\"v\":\"x''y\"}]'"}))
    );

    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropNewest);
    engine
        .create_rule_with_id(
            "tr107-r3".to_string(),
            "tr107-r3".to_string(),
            TopicFilter::new("t/#").expect("valid filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/sqlv").expect("valid topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("create rule");
    let raw = serde_json::to_vec(&payload).expect("serialize payload");
    engine
        .dispatch_ingress(
            &Topic::new("t/sqlv").expect("valid topic"),
            &Bytes::from(raw),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let rows = sink.drain_json();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].1,
        json!({"out": "'a''b', '[4,5,6]', '[{\"k\":1,\"v\":\"x''y\"}]'"})
    );
}

#[tokio::test]
async fn tr_107_row_01_negative_one_based_array_indexing() {
    let sql = concat!(
        "SELECT payload.arr[-1] AS last, payload.arr[-2] AS second_last, ",
        "payload.arr[-4] AS oob, payload.arr[0] AS zero, ",
        r#"payload.x[-2].y AS nested FROM "t/#""#,
    );
    let payload = json!({"arr": [10, 20, 30], "x": [1, {"y": 3}, 4]});
    let expected = json!({"last": 30, "second_last": 20, "oob": null, "zero": null, "nested": 3});
    let (m, p) = broker_rules::try_evaluate(Some(sql), None, "t/1", &payload).expect("eval");
    assert!(m);
    assert_eq!(p, Some(expected.clone()));

    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            "tr107-r1".to_string(),
            "tr107-r1".to_string(),
            TopicFilter::new("t/#").expect("valid filter"),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/tr107").expect("valid out topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");
    let matched = engine
        .dispatch_ingress(
            &Topic::new("t/1").expect("valid topic"),
            &Bytes::from_static(br#"{"arr":[10,20,30],"x":[1,{"y":3},4]}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);
    assert_eq!(sink.drain_json(), vec![("out/tr107".to_string(), expected)]);
}

#[test]
fn tr_107_template_dollar_escape_renders_literal_dollar() {
    let tmpl = "k1:${k1},k2:${$}{k2},k3:${$}{${k3}},lit:${$}{$}";
    let strict = broker_connectors::render_template(
        tmpl,
        &[("k1", "7".to_string()), ("k3", "TOKEN".to_string())],
    )
    .expect("strict template renders");
    assert_eq!(strict, "k1:7,k2:${k2},k3:${TOKEN},lit:${$}");

    let RuleAction::RepublishFn { args } = broker_rules::parse_function_action(
        "republish",
        Some(&json!({"topic": "out/esc", "payload": tmpl})),
    )
    .expect("republish parses") else {
        panic!("expected RepublishFn");
    };
    let topic = Topic::new("in/esc").expect("in/esc");
    let input = broker_rules::InputMessage {
        topic: &topic,
        qos: QoS::AtMostOnce,
        retain: false,
        payload: None,
    };
    let row = Bytes::from_static(br#"{"k1":7,"k3":"TOKEN"}"#);
    let rendered = broker_rules::render_republish(&args, &row, input).expect("republish renders");
    assert_eq!(
        rendered.payload,
        Bytes::from_static(b"k1:7,k2:${k2},k3:${TOKEN},lit:${$}")
    );
}
