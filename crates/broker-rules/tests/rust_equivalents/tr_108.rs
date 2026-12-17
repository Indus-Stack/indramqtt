//! Template variable transform callbacks, client lifecycle event context fields,
//! rule key-value store lifecycle, and SQL arithmetic operators.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_connectors::render_template_with;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::tenant_kv::{kv_store_del, kv_store_get, kv_store_put};
use broker_rules::{
    BackpressurePolicy, BrokerSink, ClientConnackEvent, ClientConnectedEvent,
    ClientDisconnectedEvent, RuleAction, RuleEngine, RuleEngineError,
};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// Sample Unix epoch milliseconds timestamp for synthetic connect events.
const TEST_CONNECTED_AT_MS: i64 = 1_700_000_000_000;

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

fn lookup_binding(store: &BTreeMap<&str, Value>, name: &str) -> Option<String> {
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

fn add_event_select_all_rule(engine: &RuleEngine, source: &str, out_topic: &str) {
    let sql = format!(r#"SELECT * FROM "{source}""#);
    engine
        .create_rule(
            format!("rule-{}", out_topic.replace('/', "-")),
            TopicFilter::new("#").expect("wildcard filter"),
            Some(sql),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new(out_topic).expect("output topic"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("event rule creates");
}

async fn drain_events(engine: &RuleEngine, sink: &Arc<RecordingSink>) -> Vec<(String, Value)> {
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let probe = Topic::new("probe/event-drain").expect("probe topic");
    let _ = engine
        .dispatch_ingress(&probe, &Bytes::new(), QoS::AtMostOnce, &sink_obj)
        .await;
    sink.drain_rows()
}

// Variable transform callbacks map resolved placeholder names and values into output text.

#[test]
fn tr_108_template_renders_with_variable_transform_callback() {
    let mut bindings = BTreeMap::new();
    bindings.insert("alpha", json!("one"));
    bindings.insert("count", json!(7));
    bindings.insert("node", json!({"load": 1.5}));

    let template = "alpha:${alpha},count:${count},load:${node.load}";
    let mut seen = Vec::new();
    let wrapped = render_template_with(template, |name| {
        seen.push(name.to_string());
        lookup_binding(&bindings, name).map(|_| format!("<{name}>"))
    })
    .expect("name transform renders");
    assert_eq!(seen, ["alpha", "count", "node.load"]);
    assert_eq!(wrapped, "alpha:<alpha>,count:<count>,load:<node.load>");

    let annotated = render_template_with(template, |name| {
        lookup_binding(&bindings, name).map(|val| format!("[{name}={val}]"))
    })
    .expect("name and value transform renders");
    assert_eq!(
        annotated,
        "alpha:[alpha=one],count:[count=7],load:[node.load=1.5]"
    );

    let err = render_template_with("bad:${node.absent}", |name| {
        lookup_binding(&bindings, name).map(|_| format!("<{name}>"))
    })
    .expect_err("missing key fails strict variable transform")
    .to_string();
    assert!(
        err.contains("unknown template variable \"node.absent\""),
        "unexpected error: {err}"
    );
}

// Client connack events include required identity fields and omit unset optional fields.

#[tokio::test]
async fn tr_108_client_connack_event_context_fields() {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    add_event_select_all_rule(&engine, "$events/client_connack", "out/connack");

    engine.fire_client_connack(ClientConnackEvent {
        client_id: "ack-full".to_string(),
        username: Some("operator".to_string()),
        peerhost: Some("10.1.0.4".to_string()),
        return_code: 0,
        session_present: true,
    });
    let full_rows = drain_events(&engine, &sink).await;
    assert_eq!(
        full_rows,
        vec![(
            "out/connack".to_string(),
            json!({
                "clientid": "ack-full",
                "username": "operator",
                "peerhost": "10.1.0.4",
                "return_code": 0,
                "session_present": true,
            })
        )]
    );

    engine.fire_client_connack(ClientConnackEvent {
        client_id: "ack-min".to_string(),
        username: None,
        peerhost: None,
        return_code: 0,
        session_present: false,
    });
    let min_rows = drain_events(&engine, &sink).await;
    assert_eq!(
        min_rows,
        vec![(
            "out/connack".to_string(),
            json!({
                "clientid": "ack-min",
                "return_code": 0,
                "session_present": false,
            })
        )]
    );
}

// Client disconnect events omit unset optional fields and carry set optional fields.

#[tokio::test]
async fn tr_108_client_disconnected_event_optional_and_set_fields() {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    add_event_select_all_rule(&engine, "$events/client_disconnected", "out/disconnected");

    engine.fire_client_disconnected(ClientDisconnectedEvent {
        client_id: "disc-ungraceful".to_string(),
        username: None,
        peerhost: None,
        reason: "tcp_close".to_string(),
        disconnect_code: None,
    });
    let ungraceful_rows = drain_events(&engine, &sink).await;
    assert_eq!(
        ungraceful_rows,
        vec![(
            "out/disconnected".to_string(),
            json!({
                "clientid": "disc-ungraceful",
                "reason": "tcp_close",
            })
        )]
    );

    engine.fire_client_disconnected(ClientDisconnectedEvent {
        client_id: "disc-clean".to_string(),
        username: Some("device-op".to_string()),
        peerhost: Some("10.1.0.8".to_string()),
        reason: "normal".to_string(),
        disconnect_code: Some(0),
    });
    let clean_rows = drain_events(&engine, &sink).await;
    assert_eq!(
        clean_rows,
        vec![(
            "out/disconnected".to_string(),
            json!({
                "clientid": "disc-clean",
                "username": "device-op",
                "peerhost": "10.1.0.8",
                "reason": "normal",
                "disconnect_code": 0,
            })
        )]
    );
}

// Client connected events carry connection attributes and omit unset optional fields.

#[tokio::test]
async fn tr_108_client_connected_event_context_fields() {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    add_event_select_all_rule(&engine, "$events/client_connected", "out/connected");

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "conn-full".to_string(),
        username: Some("sensor-a".to_string()),
        peerhost: Some("10.1.0.12".to_string()),
        keepalive: 90,
        proto_ver: 5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    let full_rows = drain_events(&engine, &sink).await;
    assert_eq!(
        full_rows,
        vec![(
            "out/connected".to_string(),
            json!({
                "clientid": "conn-full",
                "username": "sensor-a",
                "peerhost": "10.1.0.12",
                "keepalive": 90,
                "proto_ver": 5,
                "clean_start": true,
                "conn_ack_code": 0,
                "connected_at": TEST_CONNECTED_AT_MS,
            })
        )]
    );

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "conn-min".to_string(),
        username: None,
        peerhost: None,
        keepalive: 30,
        proto_ver: 4,
        clean_start: false,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    let min_rows = drain_events(&engine, &sink).await;
    assert_eq!(
        min_rows,
        vec![(
            "out/connected".to_string(),
            json!({
                "clientid": "conn-min",
                "keepalive": 30,
                "proto_ver": 4,
                "clean_start": false,
                "conn_ack_code": 0,
                "connected_at": TEST_CONNECTED_AT_MS,
            })
        )]
    );
}

// Key-value store functions return null or defaults when absent, store values, and clear on delete.

#[tokio::test]
async fn tr_108_kv_store_get_default_put_del_lifecycle() {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let rules = [
        (
            "kv-get1",
            "kv/get1",
            r#"SELECT kv_store_get('tr108_kv_broker_slot') AS v FROM "kv/get1""#,
            "out/kv-get1",
        ),
        (
            "kv-get2",
            "kv/get2",
            r#"SELECT kv_store_get('tr108_kv_broker_slot', 'fallback') AS v FROM "kv/get2""#,
            "out/kv-get2",
        ),
        (
            "kv-put",
            "kv/put",
            r#"SELECT kv_store_put('tr108_kv_broker_slot', val) AS v FROM "kv/put""#,
            "out/kv-put",
        ),
        (
            "kv-del",
            "kv/del",
            r#"SELECT kv_store_del('tr108_kv_broker_slot') AS v FROM "kv/del""#,
            "out/kv-del",
        ),
    ];
    for (name, filter, sql, out_topic) in rules {
        engine
            .create_rule(
                name.to_string(),
                TopicFilter::new(filter).expect("kv rule filter"),
                Some(sql.to_string()),
                true,
                vec![RuleAction::Republish {
                    topic: Topic::new(out_topic).expect("kv out topic"),
                    qos: QoS::AtMostOnce,
                }],
            )
            .expect("kv rule creates");
    }

    let steps = [
        ("kv/get1", b"{}".as_slice(), "out/kv-get1", Value::Null),
        (
            "kv/get2",
            b"{}".as_slice(),
            "out/kv-get2",
            json!("fallback"),
        ),
        (
            "kv/put",
            br#"{"val":42}"#.as_slice(),
            "out/kv-put",
            json!(42),
        ),
        ("kv/get1", b"{}".as_slice(), "out/kv-get1", json!(42)),
        ("kv/get2", b"{}".as_slice(), "out/kv-get2", json!(42)),
        ("kv/del", b"{}".as_slice(), "out/kv-del", json!(42)),
        ("kv/get1", b"{}".as_slice(), "out/kv-get1", Value::Null),
        (
            "kv/get2",
            b"{}".as_slice(),
            "out/kv-get2",
            json!("fallback"),
        ),
    ];
    for (topic_str, body, out_topic, want) in steps {
        let matched = engine
            .dispatch_ingress(
                &Topic::new(topic_str).expect("kv ingress topic"),
                &Bytes::copy_from_slice(body),
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(matched, 1, "rule for {topic_str} matches once");
        assert_eq!(
            sink.drain_rows(),
            vec![(out_topic.to_string(), json!({"v": want}))],
            "unexpected kv output on {topic_str}"
        );
    }

    let direct_key = json!("tr108_kv_direct_slot");
    assert_eq!(kv_store_get(std::slice::from_ref(&direct_key)), Value::Null);
    assert_eq!(
        kv_store_get(&[direct_key.clone(), json!("absent")]),
        json!("absent")
    );
    assert_eq!(kv_store_put(&[direct_key.clone(), json!(1)]), json!(1));
    assert_eq!(kv_store_get(std::slice::from_ref(&direct_key)), json!(1));
    assert_eq!(
        kv_store_get(&[direct_key.clone(), json!("absent")]),
        json!(1)
    );
    assert_eq!(kv_store_del(std::slice::from_ref(&direct_key)), json!(1));
    assert_eq!(kv_store_get(std::slice::from_ref(&direct_key)), Value::Null);
    assert_eq!(
        kv_store_get(&[direct_key, json!("absent")]),
        json!("absent")
    );
}

// SQL arithmetic operators evaluate add, subtract, multiply, divide, and modulo across numbers.

#[tokio::test]
async fn tr_108_arithmetic_operators_add_sub_mul_div_mod() {
    let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();

    let int_sql = concat!(
        r#"SELECT x + y AS add_v, x - y AS sub_v, x * y AS mul_v, "#,
        r#"x / y AS div_v, x % y AS rem_op, mod(x, y) AS rem_fn FROM "arith/int""#
    );
    let num_sql = concat!(
        r#"SELECT x + y AS add_v, x - y AS sub_v, x * y AS mul_v, "#,
        r#"x / y AS div_v FROM "arith/num""#
    );
    let zero_sql = r#"SELECT x + y AS add_v, x - y AS sub_v, x * y AS mul_v FROM "arith/zero""#;
    let divzero_sql = r#"SELECT x / y AS div_v FROM "arith/divzero""#;

    for (name, filter, sql, out_topic) in [
        ("arith-int", "arith/int", int_sql, "out/arith-int"),
        ("arith-num", "arith/num", num_sql, "out/arith-num"),
        ("arith-zero", "arith/zero", zero_sql, "out/arith-zero"),
        (
            "arith-divzero",
            "arith/divzero",
            divzero_sql,
            "out/arith-divzero",
        ),
    ] {
        engine
            .create_rule(
                name.to_string(),
                TopicFilter::new(filter).expect("arith filter"),
                Some(sql.to_string()),
                true,
                vec![RuleAction::Republish {
                    topic: Topic::new(out_topic).expect("arith out topic"),
                    qos: QoS::AtMostOnce,
                }],
            )
            .expect("arith rule creates");
    }

    let int_cases = [
        (
            json!({"x": 7, "y": 2}),
            json!({"add_v": 9, "sub_v": 5, "mul_v": 14, "div_v": 3.5, "rem_op": 1, "rem_fn": 1}),
        ),
        (
            json!({"x": -7, "y": 4}),
            json!({"add_v": -3, "sub_v": -11, "mul_v": -28, "div_v": -1.75, "rem_op": -3, "rem_fn": -3}),
        ),
        (
            json!({"x": 6, "y": 2}),
            json!({"add_v": 8, "sub_v": 4, "mul_v": 12, "div_v": 3.0, "rem_op": 0, "rem_fn": 0}),
        ),
        (
            json!({"x": 0, "y": 5}),
            json!({"add_v": 5, "sub_v": -5, "mul_v": 0, "div_v": 0.0, "rem_op": 0, "rem_fn": 0}),
        ),
    ];
    for (input, want) in int_cases {
        let (matched, projected) =
            broker_rules::try_evaluate(Some(int_sql), None, "arith/int", &input)
                .expect("int arithmetic evaluates");
        assert!(matched);
        assert_eq!(projected, Some(want.clone()), "input {input}");

        let body = Bytes::from(serde_json::to_vec(&input).expect("input encodes"));
        let count = engine
            .dispatch_ingress(
                &Topic::new("arith/int").expect("arith/int topic"),
                &body,
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(count, 1);
        assert_eq!(
            sink.drain_rows(),
            vec![("out/arith-int".to_string(), want)],
            "ingress mismatch for {input}"
        );
    }

    let num_cases = [
        (
            json!({"x": 7.5, "y": 2.5}),
            json!({"add_v": 10.0, "sub_v": 5.0, "mul_v": 18.75, "div_v": 3.0}),
        ),
        (
            json!({"x": 5, "y": 2.5}),
            json!({"add_v": 7.5, "sub_v": 2.5, "mul_v": 12.5, "div_v": 2.0}),
        ),
        (
            json!({"x": -3.5, "y": -2.0}),
            json!({"add_v": -5.5, "sub_v": -1.5, "mul_v": 7.0, "div_v": 1.75}),
        ),
    ];
    for (input, want) in num_cases {
        let (matched, projected) =
            broker_rules::try_evaluate(Some(num_sql), None, "arith/num", &input)
                .expect("float arithmetic evaluates");
        assert!(matched);
        assert_eq!(projected, Some(want.clone()), "input {input}");

        let body = Bytes::from(serde_json::to_vec(&input).expect("input encodes"));
        let count = engine
            .dispatch_ingress(
                &Topic::new("arith/num").expect("arith/num topic"),
                &body,
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(count, 1);
        assert_eq!(
            sink.drain_rows(),
            vec![("out/arith-num".to_string(), want)],
            "ingress mismatch for {input}"
        );
    }

    let zero_input = json!({"x": 9, "y": 0});
    let zero_want = json!({"add_v": 9, "sub_v": 9, "mul_v": 0});
    let (zero_matched, zero_projected) =
        broker_rules::try_evaluate(Some(zero_sql), None, "arith/zero", &zero_input)
            .expect("zero-operand add/sub/mul evaluates");
    assert!(zero_matched);
    assert_eq!(zero_projected, Some(zero_want.clone()));
    let zero_body = Bytes::from(serde_json::to_vec(&zero_input).expect("zero input encodes"));
    let zero_count = engine
        .dispatch_ingress(
            &Topic::new("arith/zero").expect("arith/zero topic"),
            &zero_body,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(zero_count, 1);
    assert_eq!(
        sink.drain_rows(),
        vec![("out/arith-zero".to_string(), zero_want)]
    );

    let (dz_matched, dz_projected) =
        broker_rules::try_evaluate(Some(divzero_sql), None, "arith/divzero", &zero_input)
            .expect("divide by zero does not error at parse time");
    assert!(!dz_matched);
    assert_eq!(dz_projected, None);
    let dz_count = engine
        .dispatch_ingress(
            &Topic::new("arith/divzero").expect("arith/divzero topic"),
            &zero_body,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(dz_count, 1);
    assert!(sink.drain_rows().is_empty());
}

#[test]
fn tr_108_empty_placeholder_renders_root_context_like_dot() {
    let RuleAction::RepublishFn { args: root_empty } = broker_rules::parse_function_action(
        "republish",
        Some(&json!({"topic": "out/root", "payload": "${}"})),
    )
    .expect("republish ${} parses") else {
        panic!("expected RepublishFn");
    };
    let RuleAction::RepublishFn { args: root_dot } = broker_rules::parse_function_action(
        "republish",
        Some(&json!({"topic": "out/root", "payload": "${.}"})),
    )
    .expect("republish ${.} parses") else {
        panic!("expected RepublishFn");
    };

    let topic = Topic::new("in/root").expect("in/root");
    let input = broker_rules::InputMessage {
        topic: &topic,
        qos: QoS::AtMostOnce,
        retain: false,
        payload: None,
    };
    let row = Bytes::from_static(br#"{"a":1,"b":"ok"}"#);
    let rendered_empty =
        broker_rules::render_republish(&root_empty, &row, input).expect("render ${}");
    let rendered_dot = broker_rules::render_republish(&root_dot, &row, input).expect("render ${.}");
    assert_eq!(rendered_empty.payload, rendered_dot.payload);
    assert_eq!(
        serde_json::from_slice::<Value>(&rendered_empty.payload).expect("json"),
        json!({"a": 1, "b": "ok"})
    );

    // Strict template rendering with fixed variables still errors when "" is absent.
    let err = broker_connectors::render_template("a/${}", &[("topic", "t".to_string())])
        .expect_err("strict ${} without empty key errors");
    assert!(err.to_string().contains("unknown template variable"));
}
