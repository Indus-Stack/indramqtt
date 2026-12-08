//! Standard rule SQL tests for binary and unary addition and subtraction
//! expressions.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::{BackpressurePolicy, BrokerSink, RuleAction, RuleEngine, RuleEngineError};
use bytes::Bytes;
use serde_json::{json, Value};

/// Ingress queue capacity for test RuleEngine instances; keeps memory small.
const TEST_QUEUE_CAPACITY: usize = 64;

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

// Binary addition/subtraction and unary +/- over empty payload (row 19).

#[tokio::test]
async fn tr_103_select_binary_and_unary_add_subtract() {
    let cases = [
        ("sub-no-spaces", r#"select 1-1 as a from "t/#""#, 0_i64),
        ("unary-neg-add", r#"select -1 + 1 as a from "t/#""#, 0_i64),
        ("binary-add", r#"select 1 + 1 as a from "t/#""#, 2_i64),
        ("unary-pos", r#"select +1 as a from "t/#""#, 1_i64),
    ];

    for (label, sql, expected) in cases {
        let (matched, projected) = broker_rules::try_evaluate(Some(sql), None, "t/a", &json!(""))
            .expect("arithmetic SELECT evaluates");
        assert!(matched, "{label}: matching topic must match");
        assert_eq!(
            projected,
            Some(json!({"a": expected})),
            "{label}: wrong projected value"
        );

        let (miss_matched, miss_projected) =
            broker_rules::try_evaluate(Some(sql), None, "other/a", &json!(""))
                .expect("non-matching topic evaluates");
        assert!(!miss_matched, "{label}: non-matching topic must not match");
        assert_eq!(
            miss_projected, None,
            "{label}: non-matching row must be None"
        );

        let engine = RuleEngine::new(TEST_QUEUE_CAPACITY, BackpressurePolicy::DropOldest);
        let sink = Arc::new(RecordingSink::new());
        let sink_obj: Arc<dyn BrokerSink> = sink.clone();
        let out_topic = format!("out/{label}");
        engine
            .create_rule_with_id(
                label.to_string(),
                label.to_string(),
                TopicFilter::new("t/#").expect("valid topic filter"),
                Some(sql.to_string()),
                true,
                vec![RuleAction::Republish {
                    topic: Topic::new(out_topic.as_str()).expect("valid output topic"),
                    qos: QoS::AtMostOnce,
                }],
            )
            .expect("rule creates");

        let matched_count = engine
            .dispatch_ingress(
                &Topic::new("t/a").expect("t/a topic"),
                &Bytes::new(),
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
        assert_eq!(
            matched_count, 1,
            "{label}: ingress dispatch must match once"
        );
        assert_eq!(
            sink.drain_rows(),
            vec![(out_topic, json!({"a": expected}))],
            "{label}: wrong republished row"
        );
    }
}
