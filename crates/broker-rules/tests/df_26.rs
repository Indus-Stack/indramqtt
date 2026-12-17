//! Regression tests for rule template placeholders, plain-payload `SELECT *`,
//! `FOREACH` variable binding, function `badarg` propagation, exception metrics,
//! and nested `payload.*` / dotted-alias SQL projection.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{
    parse_function_action, try_evaluate, BackpressurePolicy, BrokerSink, RuleEngine,
    RuleEngineError,
};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 32;

struct RecordingBrokerSink {
    published: Mutex<Vec<(String, Bytes, bool)>>,
}

impl RecordingBrokerSink {
    fn new() -> Self {
        Self {
            published: Mutex::new(Vec::new()),
        }
    }

    fn rows(&self) -> Vec<(String, Bytes, bool)> {
        self.published.lock().expect("sink lock").clone()
    }
}

#[async_trait]
impl BrokerSink for RecordingBrokerSink {
    async fn publish(
        &self,
        topic: Topic,
        payload: Bytes,
        _qos: QoS,
        retain: bool,
    ) -> Result<(), RuleEngineError> {
        self.published.lock().expect("sink lock").push((
            topic.as_str().to_string(),
            payload,
            retain,
        ));
        Ok(())
    }
}

fn new_engine() -> RuleEngine {
    RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest)
}

#[tokio::test]
async fn df_26_unclosed_placeholders_pass_through_literally() {
    let rendered =
        broker_connectors::render_template_with("a:$a,b:b},c:{c},d:${d", |_| Some("X".to_string()))
            .expect("unclosed placeholder must pass through literally");
    assert_eq!(rendered, "a:$a,b:b},c:{c},d:${d");

    let rendered_empty = broker_connectors::render_template_with("prefix:${}:suffix", |name| {
        name.is_empty().then(|| "ROOT".to_string())
    })
    .expect("empty placeholder delegates to lookup");
    assert_eq!(rendered_empty, "prefix:ROOT:suffix");

    let engine = new_engine();
    let sink = Arc::new(RecordingBrokerSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/unclosed",
            "payload": "a:$a,b:b},c:{c},d:${d",
        })),
    )
    .expect("republish with unclosed placeholder parses");

    engine
        .create_rule(
            "unclosed-placeholder".to_string(),
            TopicFilter::new("tmpl/unclosed").expect("valid filter"),
            None,
            true,
            vec![action],
        )
        .expect("rule creates");

    let body = Bytes::from_static(br#"{"a":"1","b":1,"c":1.0,"d":{"d1":"hi"}}"#);
    let matched = engine
        .dispatch_ingress(
            &Topic::new("tmpl/unclosed").expect("valid topic"),
            &body,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);

    let rows = sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/unclosed");
    assert_eq!(rows[0].1, Bytes::from_static(b"a:$a,b:b},c:{c},d:${d"));
}

#[tokio::test]
async fn df_26_arbitrary_placeholder_variable_names() {
    let engine = new_engine();
    let sink = Arc::new(RecordingBrokerSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let template = concat!(
        "a:${中},a:${中-1},b:${-_+=<>,/?:;\"'\\[]|},",
        "b:${-_+=<>,./?:;\"'\\[]|},c:${!@#$%^&*()},d:${d.$ff},d1:${d.${f}}"
    );
    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/arb",
            "payload": template,
        })),
    )
    .expect("arbitrary placeholder template parses");

    engine
        .create_rule(
            "arbitrary-vars".to_string(),
            TopicFilter::new("tmpl/arb").expect("valid filter"),
            None,
            true,
            vec![action],
        )
        .expect("rule creates");

    let payload_val = json!({
        "中": "1",
        "中-1": "1-1",
        "-_+=<>,/?:;\"'\\[]|": 1,
        "-_+=<>,": {"/?:;\"'\\[]|": 2},
        "!@#$%^&*()": 1.0,
        "d": {
            "$ff": "oo",
            "${f": "hi",
            "${f}": "qq"
        }
    });
    let body = Bytes::from(serde_json::to_vec(&payload_val).expect("serialize"));
    let matched = engine
        .dispatch_ingress(
            &Topic::new("tmpl/arb").expect("valid topic"),
            &body,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);

    let rows = sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/arb");
    assert_eq!(
        String::from_utf8(rows[0].1.to_vec()).expect("utf8"),
        "a:1,a:1-1,b:1,b:2,c:1.0,d:oo,d1:hi}"
    );
}

#[tokio::test]
async fn df_26_root_and_leading_dot_placeholders() {
    let engine = new_engine();
    let sink = Arc::new(RecordingBrokerSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let root_action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/root",
            "payload": "${.}",
        })),
    )
    .expect("root placeholder parses");
    engine
        .create_rule(
            "root-placeholder".to_string(),
            TopicFilter::new("tmpl/root").expect("valid filter"),
            None,
            true,
            vec![root_action],
        )
        .expect("rule creates");

    let nested_action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/leading",
            "payload": "${.a.b.c}",
        })),
    )
    .expect("leading-dot placeholder parses");
    engine
        .create_rule(
            "leading-dot-placeholder".to_string(),
            TopicFilter::new("tmpl/leading").expect("valid filter"),
            None,
            true,
            vec![nested_action],
        )
        .expect("rule creates");

    let non_map = Bytes::from_static(b"not-a-map");
    engine
        .dispatch_ingress(
            &Topic::new("tmpl/root").expect("valid topic"),
            &non_map,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;

    for sample in [
        Bytes::from_static(br#"{"a":{"b":{"c":"ok"}}}"#),
        Bytes::from_static(br#"{"a":{"b":"not-a-map"}}"#),
        Bytes::from_static(br#"{"a":"not-a-map"}"#),
        Bytes::from_static(b"not-a-map"),
    ] {
        engine
            .dispatch_ingress(
                &Topic::new("tmpl/leading").expect("valid topic"),
                &sample,
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
    }

    let rows = sink.rows();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0].1, Bytes::from_static(b"not-a-map"));
    assert_eq!(rows[1].1, Bytes::from_static(b"ok"));
    assert_eq!(rows[2].1, Bytes::from_static(b"undefined"));
    assert_eq!(rows[3].1, Bytes::from_static(b"undefined"));
    assert_eq!(rows[4].1, Bytes::from_static(b"undefined"));
}

#[tokio::test]
async fn df_26_json_encoded_string_payload_placeholder_traversal() {
    let engine = new_engine();
    let sink = Arc::new(RecordingBrokerSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/encoded",
            "payload": "payload.d1.d2:${payload.d1.d2}",
        })),
    )
    .expect("republish parses");

    engine
        .create_rule(
            "encoded-json-payload".to_string(),
            TopicFilter::new("tmpl/encoded").expect("valid filter"),
            None,
            true,
            vec![action],
        )
        .expect("rule creates");

    let encoded_inner = serde_json::to_string(&json!({"d1": {"d2": "hi"}})).expect("encode");
    let row = Bytes::from(serde_json::to_vec(&json!({"payload": encoded_inner})).expect("encode"));
    let matched = engine
        .dispatch_ingress(
            &Topic::new("tmpl/encoded").expect("valid topic"),
            &row,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);

    let invalid = Bytes::from_static(br#"{"payload":"not-json"}"#);
    engine
        .dispatch_ingress(
            &Topic::new("tmpl/encoded").expect("valid topic"),
            &invalid,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;

    let rows = sink.rows();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].1, Bytes::from_static(b"payload.d1.d2:hi"));
    assert_eq!(rows[1].1, Bytes::from_static(b"payload.d1.d2:undefined"));
}

#[tokio::test]
async fn df_26_select_star_preserves_plain_payload_with_direct_dispatch() {
    let engine = new_engine();
    let sink = Arc::new(RecordingBrokerSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let action = parse_function_action(
        "republish",
        Some(&json!({
            "topic": "out/direct",
            "payload": "republished: ${payload}",
            "user_properties": "${user_properties}",
            "mqtt_properties": {},
            "direct_dispatch": true,
        })),
    )
    .expect("republish parses");

    engine
        .create_rule(
            "direct-dispatch-plain".to_string(),
            TopicFilter::new("t/1").expect("valid filter"),
            Some(r#"SELECT * FROM "t/1""#.to_string()),
            true,
            vec![action],
        )
        .expect("rule creates");

    let plain = Bytes::from_static(b"SGVsbG8td29ybGQ=");
    let matched = engine
        .dispatch_ingress(
            &Topic::new("t/1").expect("valid topic"),
            &plain,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);

    let rows = sink.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "out/direct");
    assert_eq!(
        rows[0].1,
        Bytes::from_static(b"republished: SGVsbG8td29ybGQ=")
    );
    assert!(!rows[0].2, "direct_dispatch must not retain");
}

#[tokio::test]
async fn df_26_failed_rule_metrics_separate_no_result_and_exception() {
    let engine = new_engine();
    let sink: Arc<dyn BrokerSink> = Arc::new(RecordingBrokerSink::new());

    let no_res_rule = engine
        .create_rule(
            "metrics-no-result".to_string(),
            TopicFilter::new("t/nores").expect("valid filter"),
            Some(r#"SELECT 1 FROM "t/nores" WHERE false"#.to_string()),
            true,
            vec![],
        )
        .expect("no-result rule creates");

    let exc_rule = engine
        .create_rule(
            "metrics-exception".to_string(),
            TopicFilter::new("t/exc").expect("valid filter"),
            Some(r#"SELECT map_get(1, 1) FROM "t/exc""#.to_string()),
            true,
            vec![],
        )
        .expect("exception rule creates");

    engine
        .dispatch_ingress(
            &Topic::new("t/nores").expect("valid topic"),
            &Bytes::from_static(b"hi"),
            QoS::ExactlyOnce,
            &sink,
        )
        .await;
    engine
        .dispatch_ingress(
            &Topic::new("t/exc").expect("valid topic"),
            &Bytes::from_static(b"hi"),
            QoS::ExactlyOnce,
            &sink,
        )
        .await;

    let r1 = engine.get_rule(&no_res_rule.id).expect("rule 1 exists");
    assert_eq!(r1.matched_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(r1.passed_cnt.load(Ordering::Relaxed), 0);
    assert_eq!(r1.failed_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(r1.no_result_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(r1.exception_cnt.load(Ordering::Relaxed), 0);

    let r2 = engine.get_rule(&exc_rule.id).expect("rule 2 exists");
    assert_eq!(r2.matched_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(r2.passed_cnt.load(Ordering::Relaxed), 0);
    assert_eq!(r2.failed_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(r2.no_result_cnt.load(Ordering::Relaxed), 0);
    assert_eq!(r2.exception_cnt.load(Ordering::Relaxed), 1);
}

#[test]
fn df_26_function_badarg_errors_and_foreach_as_variable() {
    let err0 = try_evaluate(
        Some(r#"SELECT upper(xxxx) FROM "t/a""#),
        None,
        "t/a",
        &json!({}),
    )
    .expect_err("upper on unbound identifier must error");
    assert!(
        err0.contains("badarg") && err0.contains("upper"),
        "expected badarg naming upper, got {err0:?}"
    );

    let err1 = try_evaluate(
        Some(r#"FOREACH xs AS x DO upper(xxxx) FROM "t/a""#),
        None,
        "t/a",
        &json!({"payload": "{}", "xs": [1, 2, 3]}),
    )
    .expect_err("FOREACH DO upper on unbound identifier must error");
    assert!(
        err1.contains("badarg") && err1.contains("upper"),
        "expected badarg naming upper, got {err1:?}"
    );

    let err2 = try_evaluate(
        Some(r#"FOREACH upper(xxxx) AS x FROM "t/a""#),
        None,
        "t/a",
        &json!({}),
    )
    .expect_err("FOREACH collection upper on unbound identifier must error");
    assert!(
        err2.contains("badarg") && err2.contains("upper"),
        "expected badarg naming upper, got {err2:?}"
    );

    let (matched, rows) = try_evaluate(
        Some(r#"FOREACH xs AS x DO x + 1 AS y FROM "t/a""#),
        None,
        "t/a",
        &json!({"xs": [10, 20]}),
    )
    .expect("FOREACH AS variable must evaluate");
    assert!(matched);
    assert_eq!(rows, Some(json!([{"y": 11}, {"y": 21}])));

    let (matched, rows) = try_evaluate(
        Some(r#"FOREACH xs AS x FROM "t/a""#),
        None,
        "t/a",
        &json!({"xs": ["a", "b"]}),
    )
    .expect("FOREACH AS without DO must bind variable name");
    assert!(matched);
    let rows = rows
        .expect("FOREACH AS without DO rows")
        .as_array()
        .cloned()
        .expect("FOREACH AS without DO array");
    assert_eq!(rows.len(), 2);
    for (idx, expected_x) in ["a", "b"].into_iter().enumerate() {
        let obj = rows[idx].as_object().expect("row object");
        assert_eq!(obj.get("x"), Some(&json!(expected_x)));
        assert_eq!(obj.get("xs"), Some(&json!(["a", "b"])));
        assert_eq!(obj.get("payload"), Some(&json!({"xs": ["a", "b"]})));
        assert_eq!(obj.get("topic"), Some(&json!("t/a")));
        assert_eq!(obj.get("metadata"), Some(&json!({"rule_id": "dry-run"})));
        assert_eq!(obj.get("user_properties"), Some(&json!({})));
        assert!(obj.get("timestamp").and_then(|v| v.as_i64()).is_some());
        assert!(!obj.contains_key("clientid"));
    }
}

#[tokio::test]
async fn df_26_nested_payload_projection_and_dotted_aliases() {
    let cases: Vec<(&str, Value, Value)> = vec![
        (
            r#"SELECT payload.measurement, payload.data_type, payload.value, payload.device_id FROM "some/topic""#,
            json!({
                "measurement": "temp",
                "data_type": "FLOAT",
                "value": "32.12",
                "device_id": "devid"
            }),
            json!({
                "payload": {
                    "measurement": "temp",
                    "data_type": "FLOAT",
                    "value": "32.12",
                    "device_id": "devid"
                }
            }),
        ),
        (
            r#"SELECT payload AS p, payload.f AS p.answer FROM "some/topic""#,
            json!({"f": 42, "keep": "that?"}),
            json!({"p": {"answer": 42}}),
        ),
        (
            r#"SELECT payload AS p, payload.f AS p.jsonlike.f FROM "some/topic""#,
            json!({"jsonlike": r#"{"a":0}"#, "f": "huh"}),
            json!({"p": {"jsonlike": {"f": "huh"}}}),
        ),
        (
            r#"SELECT payload AS p, 42 AS p, payload.measurement AS p.measurement, 51 AS p FROM "some/topic""#,
            json!({
                "measurement": "temp",
                "data_type": "FLOAT",
                "value": "32.12",
                "device_id": "devid"
            }),
            json!({"p": 51}),
        ),
        (
            r#"SELECT json_decode(payload) AS p, payload.a AS p.z FROM "some/topic""#,
            json!({"a": 1, "b": "2"}),
            json!({"p": {"a": 1, "b": "2", "z": 1}}),
        ),
    ];

    // 1. Verify every case through try_evaluate (both object and JSON-string payload forms).
    for (sql, payload_obj, expected) in &cases {
        let (matched, projected) =
            try_evaluate(Some(sql), None, "some/topic", payload_obj).expect("object eval");
        assert!(matched, "expected match for {sql}");
        assert_eq!(
            projected.as_ref(),
            Some(expected),
            "object mismatch for {sql}"
        );

        let encoded = Value::String(serde_json::to_string(payload_obj).expect("encode"));
        let (matched_str, projected_str) =
            try_evaluate(Some(sql), None, "some/topic", &encoded).expect("string eval");
        assert!(matched_str, "expected match for string payload {sql}");
        assert_eq!(
            projected_str.as_ref(),
            Some(expected),
            "string payload mismatch for {sql}"
        );
    }

    // 2. Verify every case through live RuleEngine::dispatch_ingress.
    for (idx, (sql, payload_obj, expected)) in cases.iter().enumerate() {
        let engine = new_engine();
        let sink = Arc::new(RecordingBrokerSink::new());
        let sink_obj: Arc<dyn BrokerSink> = sink.clone();
        engine
            .create_rule(
                format!("dotted-case-{idx}"),
                TopicFilter::new("some/topic").expect("valid filter"),
                Some((*sql).to_string()),
                true,
                vec![broker_rules::RuleAction::Republish {
                    topic: Topic::new("out/dotted").expect("valid topic"),
                    qos: QoS::AtMostOnce,
                }],
            )
            .expect("rule creates");

        let body = Bytes::from(serde_json::to_vec(payload_obj).expect("encode"));
        let matched = engine
            .dispatch_ingress(
                &Topic::new("some/topic").expect("valid topic"),
                &body,
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(matched, 1);

        let rows = sink.rows();
        assert_eq!(rows.len(), 1);
        let actual: Value = serde_json::from_slice(&rows[0].1).expect("valid json row");
        assert_eq!(&actual, expected, "dispatch mismatch for {sql}");
    }
}
