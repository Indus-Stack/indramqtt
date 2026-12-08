//! Standard rule SQL selection, event-source republish templating, and
//! `base64_decode` option tests.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{
    parse_function_action, BackpressurePolicy, BrokerSink, ClientConnectedEvent, RuleAction,
    RuleEngine, RuleEngineError,
};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;
/// MQTT keepalive interval (seconds) used in synthetic client-connected events.
const TEST_KEEPALIVE_SECS: u16 = 60;
/// MQTT protocol version 5 wire constant for synthetic client-connected events.
const MQTT_PROTO_V5: u8 = 5;
/// Sample Unix epoch milliseconds timestamp for synthetic connect events.
const TEST_CONNECTED_AT_MS: i64 = 1_700_000_000_000;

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
                    serde_json::from_slice(&bytes).expect("republished payload is JSON");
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
    assert_eq!(matched, 0, "drain trigger topic must not match test rules");
}

// Multi-source SELECT * with WHERE filter republishing matching payloads (row 3).

#[tokio::test]
async fn tr_104_multi_topic_from_where_republish() {
    let sql = r#"SELECT * FROM "t3/#", "t1" WHERE payload.x = 1"#;

    let (m1, p1) = broker_rules::try_evaluate(Some(sql), None, "t1", &json!({"x": 1}))
        .expect("t1 matching payload evaluates");
    assert!(m1);
    assert_eq!(p1, Some(json!({"x": 1})));

    let (m2, p2) = broker_rules::try_evaluate(Some(sql), None, "t1", &json!({"x": 2}))
        .expect("t1 filtered payload evaluates");
    assert!(!m2);
    assert_eq!(p2, None);

    let (m3, p3) = broker_rules::try_evaluate(Some(sql), None, "t3/a", &json!({"x": 1}))
        .expect("t3/a matching payload evaluates");
    assert!(m3);
    assert_eq!(p3, Some(json!({"x": 1})));

    let (m4, p4) = broker_rules::try_evaluate(Some(sql), None, "t4", &json!({"x": 1}))
        .expect("unmatched topic evaluates");
    assert!(!m4);
    assert_eq!(p4, None);

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let republish =
        parse_function_action("republish", Some(&json!({"topic": "t2"}))).expect("republish args");
    engine
        .create_rule_with_id(
            "multi-from-where".to_string(),
            "multi-from-where".to_string(),
            TopicFilter::new("#").expect("wildcard filter"),
            Some(sql.to_string()),
            true,
            vec![republish],
        )
        .expect("rule creates");

    let c1 = engine
        .dispatch_ingress(
            &Topic::new("t1").expect("t1"),
            &Bytes::from_static(br#"{"x":1}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(c1, 1);
    assert_eq!(
        sink.drain_raw(),
        vec![("t2".to_string(), Bytes::from_static(br#"{"x":1}"#))]
    );

    let c2 = engine
        .dispatch_ingress(
            &Topic::new("t1").expect("t1"),
            &Bytes::from_static(br#"{"x":2}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(c2, 1);
    assert_eq!(sink.drain_raw(), Vec::<(String, Bytes)>::new());

    let c3 = engine
        .dispatch_ingress(
            &Topic::new("t3/a").expect("t3/a"),
            &Bytes::from_static(br#"{"x":1}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(c3, 1);
    assert_eq!(
        sink.drain_raw(),
        vec![("t2".to_string(), Bytes::from_static(br#"{"x":1}"#))]
    );

    let c4 = engine
        .dispatch_ingress(
            &Topic::new("t4").expect("t4"),
            &Bytes::from_static(br#"{"x":1}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(c4, 0);
    assert_eq!(sink.drain_raw(), Vec::<(String, Bytes)>::new());

    let rule = engine.get_rule("multi-from-where").expect("rule exists");
    assert_eq!(rule.matched_cnt.load(Ordering::Relaxed), 3);
    assert_eq!(rule.passed_cnt.load(Ordering::Relaxed), 2);
    assert_eq!(rule.no_result_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(rule.actions_success_cnt.load(Ordering::Relaxed), 2);
    assert_eq!(rule.actions_failed_cnt.load(Ordering::Relaxed), 0);
}

// Client-connected event rule with WHERE username filter and templated republish (row 7).

#[tokio::test]
async fn tr_104_client_connected_username_filter_republish() {
    let sql = r#"SELECT * FROM "$events/client_connected" WHERE username = 'user1'"#;

    let (m_hit, p_hit) = broker_rules::try_evaluate(
        Some(sql),
        None,
        "$events/client_connected",
        &json!({"clientid": "c_user1", "username": "user1"}),
    )
    .expect("matching client_connected evaluates");
    assert!(m_hit);
    assert_eq!(
        p_hit,
        Some(json!({"clientid": "c_user1", "username": "user1"}))
    );

    let (m_miss, p_miss) = broker_rules::try_evaluate(
        Some(sql),
        None,
        "$events/client_connected",
        &json!({"clientid": "user0", "username": "user0"}),
    )
    .expect("non-matching username evaluates");
    assert!(!m_miss);
    assert_eq!(p_miss, None);

    let (m_topic, p_topic) = broker_rules::try_evaluate(
        Some(sql),
        None,
        "t1",
        &json!({"clientid": "c_user1", "username": "user1"}),
    )
    .expect("plain topic does not match event rule");
    assert!(!m_topic);
    assert_eq!(p_topic, None);

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let republish = parse_function_action(
        "republish",
        Some(&json!({"topic": "t2", "payload": "clientid=${clientid}"})),
    )
    .expect("republish args");
    engine
        .create_rule_with_id(
            "conn-user-filter".to_string(),
            "conn-user-filter".to_string(),
            TopicFilter::new("#").expect("wildcard filter"),
            Some(sql.to_string()),
            true,
            vec![republish],
        )
        .expect("rule creates");

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "user0".to_string(),
        username: Some("user0".to_string()),
        peerhost: None,
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(sink.drain_raw(), Vec::<(String, Bytes)>::new());

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "c_user1".to_string(),
        username: Some("user1".to_string()),
        peerhost: None,
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    drain_events(&engine, &sink_obj).await;
    assert_eq!(
        sink.drain_raw(),
        vec![("t2".to_string(), Bytes::from_static(b"clientid=c_user1"))]
    );

    let plain_matched = engine
        .dispatch_ingress(
            &Topic::new("t1").expect("t1"),
            &Bytes::from_static(br#"{"x":1,"y":1}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(plain_matched, 0);
    assert_eq!(sink.drain_raw(), Vec::<(String, Bytes)>::new());

    let rule = engine.get_rule("conn-user-filter").expect("rule exists");
    assert_eq!(rule.matched_cnt.load(Ordering::Relaxed), 2);
    assert_eq!(rule.passed_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(rule.no_result_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(rule.actions_success_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(rule.actions_failed_cnt.load(Ordering::Relaxed), 0);
}

// Missing nested template variables in republish payload render as "undefined" (row 13).

#[tokio::test]
async fn tr_104_republish_unresolved_placeholder_outputs_undefined() {
    let sql = r#"SELECT * FROM "$events/client_connected""#;

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let republish = parse_function_action(
        "republish",
        Some(&json!({"topic": "t2", "payload": "${clientid}:${missing.var}"})),
    )
    .expect("republish args");
    engine
        .create_rule_with_id(
            "missing-tmpl-var".to_string(),
            "missing-tmpl-var".to_string(),
            TopicFilter::new("#").expect("wildcard filter"),
            Some(sql.to_string()),
            true,
            vec![republish],
        )
        .expect("rule creates");

    engine.fire_client_connected(ClientConnectedEvent {
        client_id: "pub-02".to_string(),
        username: None,
        peerhost: None,
        keepalive: TEST_KEEPALIVE_SECS,
        proto_ver: MQTT_PROTO_V5,
        clean_start: true,
        conn_ack_code: 0,
        connected_at: TEST_CONNECTED_AT_MS,
    });
    let publish_matched = engine
        .dispatch_ingress(
            &Topic::new("foo/bar/1").expect("foo/bar/1"),
            &Bytes::new(),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(publish_matched, 0);
    assert_eq!(
        sink.drain_raw(),
        vec![("t2".to_string(), Bytes::from_static(b"pub-02:undefined"))]
    );

    let rule = engine.get_rule("missing-tmpl-var").expect("rule exists");
    assert_eq!(rule.matched_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(rule.passed_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(rule.actions_success_cnt.load(Ordering::Relaxed), 1);
    assert_eq!(rule.actions_failed_cnt.load(Ordering::Relaxed), 0);
}

// base64_decode with default standard padding and with 'no_padding' option (row 19).

#[tokio::test]
async fn tr_104_base64_decode_with_and_without_padding() {
    let samples = [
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
    let sql_padded = r#"SELECT base64_decode(payload.b64) AS out FROM "t/#""#;
    let sql_no_pad = r#"SELECT base64_decode(payload.b64, 'no_padding') AS out FROM "t/#""#;

    for sample in samples {
        let padded = STANDARD.encode(sample.as_bytes());
        let unpadded = STANDARD_NO_PAD.encode(sample.as_bytes());

        let (m1, p1) =
            broker_rules::try_evaluate(Some(sql_padded), None, "t/b64", &json!({"b64": padded}))
                .expect("padded base64_decode evaluates");
        assert!(m1);
        assert_eq!(
            p1,
            Some(json!({"out": sample})),
            "padded decode failed for {sample:?}"
        );

        let (m2, p2) =
            broker_rules::try_evaluate(Some(sql_no_pad), None, "t/b64", &json!({"b64": unpadded}))
                .expect("no_padding base64_decode evaluates");
        assert!(m2);
        assert_eq!(
            p2,
            Some(json!({"out": sample})),
            "no_padding decode failed for {sample:?}"
        );

        if padded != unpadded {
            let (m3, p3) = broker_rules::try_evaluate(
                Some(sql_padded),
                None,
                "t/b64",
                &json!({"b64": unpadded}),
            )
            .expect("missing padding evaluates");
            assert!(m3);
            assert_eq!(
                p3,
                Some(json!({"out": null})),
                "unpadded input must fail default padded decode for {sample:?}"
            );
        }
    }

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            "b64-pad".to_string(),
            "b64-pad".to_string(),
            TopicFilter::new("t/#").expect("t/# filter"),
            Some(
                r#"SELECT base64_decode(payload.padded) AS p, base64_decode(payload.unpadded, 'no_padding') AS u FROM "t/#""#
                    .to_string(),
            ),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/b64").expect("out/b64"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");

    let payload = serde_json::to_vec(&json!({
        "padded": STANDARD.encode(b"???!"),
        "unpadded": STANDARD_NO_PAD.encode(b"???!"),
    }))
    .expect("json payload");
    let matched = engine
        .dispatch_ingress(
            &Topic::new("t/b64").expect("t/b64"),
            &Bytes::from(payload),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);
    assert_eq!(
        sink.drain_json(),
        vec![("out/b64".to_string(), json!({"p": "???!", "u": "???!"}))]
    );
}

// base64_decode with 'urlsafe', 'no_padding', and combined options (row 20).

#[tokio::test]
async fn tr_104_base64_decode_with_options() {
    let samples = [
        "",
        "a",
        "ab",
        "abc",
        ">?>",
        "???",
        ">?>!",
        "???!",
        "???!!",
        "test+data/line=1",
        "caf\u{00e9}",
    ];
    let sql_urlsafe = r#"SELECT base64_decode(payload.b64, 'urlsafe') AS out FROM "t/#""#;
    let sql_no_pad = r#"SELECT base64_decode(payload.b64, 'no_padding') AS out FROM "t/#""#;
    let sql_both =
        r#"SELECT base64_decode(payload.b64, 'urlsafe', 'no_padding') AS out FROM "t/#""#;
    let sql_both_rev =
        r#"SELECT base64_decode(payload.b64, 'no_padding', 'urlsafe') AS out FROM "t/#""#;

    for sample in samples {
        let enc_urlsafe = URL_SAFE.encode(sample.as_bytes());
        let enc_no_pad = STANDARD_NO_PAD.encode(sample.as_bytes());
        let enc_both = URL_SAFE_NO_PAD.encode(sample.as_bytes());

        let (m1, p1) = broker_rules::try_evaluate(
            Some(sql_urlsafe),
            None,
            "t/b64",
            &json!({"b64": enc_urlsafe}),
        )
        .expect("urlsafe base64_decode evaluates");
        assert!(m1);
        assert_eq!(p1, Some(json!({"out": sample})));

        let (m2, p2) = broker_rules::try_evaluate(
            Some(sql_no_pad),
            None,
            "t/b64",
            &json!({"b64": enc_no_pad}),
        )
        .expect("no_padding base64_decode evaluates");
        assert!(m2);
        assert_eq!(p2, Some(json!({"out": sample})));

        let (m3, p3) =
            broker_rules::try_evaluate(Some(sql_both), None, "t/b64", &json!({"b64": enc_both}))
                .expect("urlsafe + no_padding base64_decode evaluates");
        assert!(m3);
        assert_eq!(p3, Some(json!({"out": sample})));

        let (m4, p4) = broker_rules::try_evaluate(
            Some(sql_both_rev),
            None,
            "t/b64",
            &json!({"b64": enc_both}),
        )
        .expect("no_padding + urlsafe base64_decode evaluates");
        assert!(m4);
        assert_eq!(p4, Some(json!({"out": sample})));
    }

    // Reject standard '+'/'/' when the query requests 'urlsafe'.
    let std_with_slash = STANDARD.encode(b"???");
    assert_eq!(std_with_slash, "Pz8/");
    let (_, bad_slash) = broker_rules::try_evaluate(
        Some(sql_urlsafe),
        None,
        "t/b64",
        &json!({"b64": std_with_slash}),
    )
    .expect("urlsafe rejects standard slash");
    assert_eq!(bad_slash, Some(json!({"out": null})));

    // Reject unpadded urlsafe input when the query omits 'no_padding'.
    let unpadded_urlsafe = URL_SAFE_NO_PAD.encode(b"???!");
    assert_eq!(unpadded_urlsafe, "Pz8_IQ");
    let (_, bad_unpadded) = broker_rules::try_evaluate(
        Some(sql_urlsafe),
        None,
        "t/b64",
        &json!({"b64": unpadded_urlsafe}),
    )
    .expect("urlsafe without no_padding rejects unpadded input");
    assert_eq!(bad_unpadded, Some(json!({"out": null})));

    // Unknown option returns null.
    let (_, bad_opt) = broker_rules::try_evaluate(
        Some(r#"SELECT base64_decode(payload.b64, 'invalid_opt') AS out FROM "t/#""#),
        None,
        "t/b64",
        &json!({"b64": "aGVsbG8="}),
    )
    .expect("unknown option evaluates");
    assert_eq!(bad_opt, Some(json!({"out": null})));

    let engine = new_engine();
    let sink = Arc::new(RecordingSink::new());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .create_rule_with_id(
            "b64-opts".to_string(),
            "b64-opts".to_string(),
            TopicFilter::new("t/#").expect("t/# filter"),
            Some(
                r#"SELECT base64_decode(payload.u, 'urlsafe') AS u, base64_decode(payload.n, 'no_padding') AS n, base64_decode(payload.un, 'urlsafe', 'no_padding') AS un FROM "t/#""#
                    .to_string(),
            ),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/b64-opts").expect("out/b64-opts"),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("rule creates");

    let payload = serde_json::to_vec(&json!({
        "u": URL_SAFE.encode(b"???!"),
        "n": STANDARD_NO_PAD.encode(b"???!"),
        "un": URL_SAFE_NO_PAD.encode(b"???!"),
    }))
    .expect("json payload");
    let matched = engine
        .dispatch_ingress(
            &Topic::new("t/b64").expect("t/b64"),
            &Bytes::from(payload),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(matched, 1);
    assert_eq!(
        sink.drain_json(),
        vec![(
            "out/b64-opts".to_string(),
            json!({"u": "???!", "n": "???!", "un": "???!"})
        )]
    );
}
