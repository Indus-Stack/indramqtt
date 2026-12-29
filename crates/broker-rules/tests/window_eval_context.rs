use std::sync::{Arc, Mutex};

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_rules::stdlib::{RuleContext, RuleContextGuard};
use broker_rules::tenant_kv;
use broker_rules::{
    try_evaluate_in_tenant, BackpressurePolicy, BrokerSink, RuleAction, RuleEngine,
    RuleEngineError, RuleTenant,
};
use bytes::Bytes;
use serde_json::{json, Value};

type PublishedRow = (String, Topic, Bytes, QoS, bool);

#[derive(Debug, Default)]
struct RecordingSink {
    published: Mutex<Vec<PublishedRow>>,
}

#[async_trait::async_trait]
impl BrokerSink for RecordingSink {
    async fn publish(
        &self,
        topic: Topic,
        payload: Bytes,
        qos: QoS,
        retain: bool,
    ) -> Result<(), RuleEngineError> {
        self.published
            .lock()
            .unwrap()
            .push(("default".to_string(), topic, payload, qos, retain));
        Ok(())
    }

    async fn publish_in_tenant(
        &self,
        tenant: &str,
        topic: Topic,
        payload: Bytes,
        qos: QoS,
        retain: bool,
    ) -> Result<(), RuleEngineError> {
        self.published
            .lock()
            .unwrap()
            .push((tenant.to_string(), topic, payload, qos, retain));
        Ok(())
    }
}

fn republish_action(topic: &str) -> Vec<RuleAction> {
    vec![RuleAction::Republish {
        topic: Topic::new(topic).unwrap(),
        qos: QoS::AtMostOnce,
    }]
}

fn tenant_rows(sink: &Arc<RecordingSink>, tenant: &str) -> Vec<Value> {
    sink.published
        .lock()
        .unwrap()
        .iter()
        .filter(|(t, _, _, _, _)| t == tenant)
        .map(|(_, _, payload, _, _)| serde_json::from_slice(payload).expect("row is JSON"))
        .collect()
}

async fn wait_tenant_rows(sink: &Arc<RecordingSink>, tenant: &str, min_rows: usize) -> Vec<Value> {
    for _ in 0..80 {
        let rows = tenant_rows(sink, tenant);
        if rows.len() >= min_rows {
            return rows;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!(
        "timed out waiting for {min_rows} rows for tenant {tenant:?} (got {:?})",
        tenant_rows(sink, tenant)
    );
}

fn kv_get_in(tenant: &str, key: &str) -> Value {
    let _guard = RuleContextGuard::enter(RuleContext {
        tenant: tenant.to_string(),
        ..Default::default()
    });
    tenant_kv::kv_store_get(&[Value::String(key.to_string())])
}

fn kv_put_in(tenant: &str, key: &str, val: Value) -> Value {
    let _guard = RuleContextGuard::enter(RuleContext {
        tenant: tenant.to_string(),
        ..Default::default()
    });
    tenant_kv::kv_store_put(&[Value::String(key.to_string()), val])
}

fn kv_del_in(tenant: &str, key: &str) -> Value {
    let _guard = RuleContextGuard::enter(RuleContext {
        tenant: tenant.to_string(),
        ..Default::default()
    });
    tenant_kv::kv_store_del(&[Value::String(key.to_string())])
}

/// Helper: run tenant A put + tenant B get isolation check for a given window clause.
async fn assert_window_put_get_isolation(
    tag: &str,
    group_by_clause: &str,
    messages_to_flush: usize,
) {
    let tenant_a = format!("wt01-{tag}-a");
    let tenant_b = format!("wt01-{tag}-b");
    let key = format!("wt01-{tag}-put-key");
    tenant_kv::clear_tenant(&tenant_a);
    tenant_kv::clear_tenant(&tenant_b);
    let _ = kv_del_in("default", &key);

    let engine = RuleEngine::new(32, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let sql_a = format!(
        r#"SELECT count(*) AS c, kv_store_put('{key}', 'secret-a') AS stored FROM "sensors/+" {group_by_clause}"#
    );
    let sql_b = format!(
        r#"SELECT count(*) AS c, kv_store_get('{key}') AS leaked FROM "sensors/+" {group_by_clause}"#
    );

    engine
        .create_rule_in_tenant(
            tenant_a.clone(),
            format!("put-{tag}"),
            TopicFilter::new("sensors/+").unwrap(),
            Some(sql_a),
            true,
            republish_action("out/a"),
        )
        .expect("tenant A rule creates");
    engine
        .create_rule_in_tenant(
            tenant_b.clone(),
            format!("get-{tag}"),
            TopicFilter::new("sensors/+").unwrap(),
            Some(sql_b),
            true,
            republish_action("out/b"),
        )
        .expect("tenant B rule creates");

    let topic = Topic::new("sensors/1").unwrap();
    for i in 0..messages_to_flush {
        let body = Bytes::from(format!(r#"{{"grp":"g1","v":{i}}}"#));
        engine
            .dispatch_ingress_in_tenant(&tenant_a, &topic, &body, QoS::AtMostOnce, &sink_obj)
            .await;
    }
    let rows_a = wait_tenant_rows(&sink, &tenant_a, 1).await;
    assert_eq!(
        rows_a[0].get("stored"),
        Some(&Value::String("secret-a".to_string())),
        "[{tag}] tenant A should store its own value"
    );

    for i in 0..messages_to_flush {
        let body = Bytes::from(format!(r#"{{"grp":"g1","v":{i}}}"#));
        engine
            .dispatch_ingress_in_tenant(&tenant_b, &topic, &body, QoS::AtMostOnce, &sink_obj)
            .await;
    }
    let rows_b = wait_tenant_rows(&sink, &tenant_b, 1).await;
    assert_eq!(
        rows_b[0].get("leaked"),
        Some(&Value::Null),
        "[{tag}] tenant B must read null, not tenant A's value"
    );
    assert_eq!(
        kv_get_in("default", &key),
        Value::Null,
        "[{tag}] default store must remain empty for key {key}"
    );
    assert_eq!(
        kv_get_in(&tenant_a, &key),
        Value::String("secret-a".to_string()),
        "[{tag}] tenant A's store must hold the written key"
    );

    tenant_kv::clear_tenant(&tenant_a);
    tenant_kv::clear_tenant(&tenant_b);
    let _ = kv_del_in("default", &key);
}

/// Helper: run tenant A put + tenant B del isolation check for a given window clause.
async fn assert_window_del_isolation(tag: &str, group_by_clause: &str, messages_to_flush: usize) {
    let tenant_a = format!("wt01-{tag}-del-a");
    let tenant_b = format!("wt01-{tag}-del-b");
    let key = format!("wt01-{tag}-del-key");
    tenant_kv::clear_tenant(&tenant_a);
    tenant_kv::clear_tenant(&tenant_b);
    let _ = kv_del_in("default", &key);

    let engine = RuleEngine::new(32, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    let sql_a = format!(
        r#"SELECT count(*) AS c, kv_store_put('{key}', 'keep-a') AS stored FROM "sensors/+" {group_by_clause}"#
    );
    let sql_b = format!(
        r#"SELECT count(*) AS c, kv_store_del('{key}') AS deleted FROM "sensors/+" {group_by_clause}"#
    );

    engine
        .create_rule_in_tenant(
            tenant_a.clone(),
            format!("put-del-{tag}"),
            TopicFilter::new("sensors/+").unwrap(),
            Some(sql_a),
            true,
            republish_action("out/a"),
        )
        .expect("tenant A rule creates");
    engine
        .create_rule_in_tenant(
            tenant_b.clone(),
            format!("del-{tag}"),
            TopicFilter::new("sensors/+").unwrap(),
            Some(sql_b),
            true,
            republish_action("out/b"),
        )
        .expect("tenant B rule creates");

    let topic = Topic::new("sensors/1").unwrap();
    for i in 0..messages_to_flush {
        let body = Bytes::from(format!(r#"{{"grp":"g1","v":{i}}}"#));
        engine
            .dispatch_ingress_in_tenant(&tenant_a, &topic, &body, QoS::AtMostOnce, &sink_obj)
            .await;
    }
    let rows_a = wait_tenant_rows(&sink, &tenant_a, 1).await;
    assert_eq!(
        rows_a[0].get("stored"),
        Some(&Value::String("keep-a".to_string())),
        "[{tag}] tenant A should store its value"
    );

    for i in 0..messages_to_flush {
        let body = Bytes::from(format!(r#"{{"grp":"g1","v":{i}}}"#));
        engine
            .dispatch_ingress_in_tenant(&tenant_b, &topic, &body, QoS::AtMostOnce, &sink_obj)
            .await;
    }
    let rows_b = wait_tenant_rows(&sink, &tenant_b, 1).await;
    assert_eq!(
        rows_b[0].get("deleted"),
        Some(&Value::Null),
        "[{tag}] tenant B kv_store_del must return null"
    );
    assert_eq!(
        kv_get_in(&tenant_a, &key),
        Value::String("keep-a".to_string()),
        "[{tag}] tenant B must not delete tenant A's value"
    );
    assert_eq!(
        kv_get_in("default", &key),
        Value::Null,
        "[{tag}] default store must stay empty"
    );

    tenant_kv::clear_tenant(&tenant_a);
    tenant_kv::clear_tenant(&tenant_b);
    let _ = kv_del_in("default", &key);
}

#[tokio::test]
async fn wt01_case1_window_kv_store_put_get_isolated_per_tenant() {
    assert_window_put_get_isolation("case1-count", "GROUP BY COUNTWINDOW(1)", 1).await;
}

#[tokio::test]
async fn wt01_case2_window_kv_store_del_isolated_per_tenant() {
    assert_window_del_isolation("case2-count", "GROUP BY COUNTWINDOW(1)", 1).await;
}

#[tokio::test]
async fn wt01_case3_all_window_types_and_plain_group_by_isolated() {
    let cases = [
        ("tumbling", "GROUP BY TUMBLINGWINDOW(ms, 80)", 1),
        ("hopping", "GROUP BY HOPPINGWINDOW(ms, 120, 60)", 1),
        ("sliding", "GROUP BY SLIDINGWINDOW(ms, 200)", 1),
        ("session", "GROUP BY SESSIONWINDOW(ms, 500, 80)", 1),
        ("count-tumbling", "GROUP BY COUNTWINDOW(1)", 1),
        ("count-sliding", "GROUP BY COUNTWINDOW(2, 1)", 2),
        ("plain-group-by", "GROUP BY grp", 1),
    ];
    for (tag, clause, msgs) in cases {
        assert_window_put_get_isolation(tag, clause, msgs).await;
        assert_window_del_isolation(tag, clause, msgs).await;
    }
}

#[test]
fn wt01_case3_state_window_refused_at_creation() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let err = engine
        .create_rule_in_tenant(
            "wt01-state-a".to_string(),
            "state-win".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(
                r#"SELECT count(*) AS c FROM "sensors/+" GROUP BY STATEWINDOW(v > 0)"#.to_string(),
            ),
            true,
            vec![RuleAction::Log],
        )
        .expect_err("STATEWINDOW must be refused");
    let msg = err.to_string();
    assert!(
        msg.contains("state window"),
        "expected state window refusal, got: {msg}"
    );
}

#[tokio::test]
async fn wt01_case4_group_by_kv_store_uses_rule_tenant() {
    let tenant_a = "wt01-case4-a";
    let key_put = "wt01-case4-gb-put";
    let key_get = "wt01-case4-gb-get";
    tenant_kv::clear_tenant(tenant_a);
    let _ = kv_del_in("default", key_put);
    let _ = kv_del_in("default", key_get);

    // Seed tenant A and default with distinct values.
    kv_put_in(tenant_a, key_get, Value::String("tenant-a-val".to_string()));
    kv_put_in("default", key_get, Value::String("default-val".to_string()));

    let engine = RuleEngine::new(32, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    // Put inside GROUP BY must write to tenant A, never default.
    engine
        .create_rule_in_tenant(
            tenant_a.to_string(),
            "gb-put".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(format!(
                r#"SELECT count(*) AS c FROM "sensors/+" GROUP BY kv_store_put('{key_put}', 'from-gb'), COUNTWINDOW(1)"#
            )),
            true,
            republish_action("out/gb-put"),
        )
        .expect("gb-put rule creates");

    let topic = Topic::new("sensors/1").unwrap();
    engine
        .dispatch_ingress_in_tenant(
            tenant_a,
            &topic,
            &Bytes::from_static(br#"{"v":1}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let _ = wait_tenant_rows(&sink, tenant_a, 1).await;

    assert_eq!(
        kv_get_in(tenant_a, key_put),
        Value::String("from-gb".to_string()),
        "kv_store_put in GROUP BY must write to the rule tenant"
    );
    assert_eq!(
        kv_get_in("default", key_put),
        Value::Null,
        "kv_store_put in GROUP BY must not write to default tenant"
    );

    // Get inside GROUP BY must read tenant A's store, not default.
    let engine2 = RuleEngine::new(32, BackpressurePolicy::DropOldest);
    let sink2 = Arc::new(RecordingSink::default());
    let sink2_obj: Arc<dyn BrokerSink> = sink2.clone();
    engine2.set_broker_sink(sink2_obj.clone());

    engine2
        .create_rule_in_tenant(
            tenant_a.to_string(),
            "gb-get".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(format!(
                r#"SELECT count(*) AS c, first(tag) AS tag FROM "sensors/+" GROUP BY kv_store_get('{key_get}') = tag, COUNTWINDOW(2)"#
            )),
            true,
            republish_action("out/gb-get"),
        )
        .expect("gb-get rule creates");

    engine2
        .dispatch_ingress_in_tenant(
            tenant_a,
            &topic,
            &Bytes::from_static(br#"{"tag":"tenant-a-val"}"#),
            QoS::AtMostOnce,
            &sink2_obj,
        )
        .await;
    engine2
        .dispatch_ingress_in_tenant(
            tenant_a,
            &topic,
            &Bytes::from_static(br#"{"tag":"other"}"#),
            QoS::AtMostOnce,
            &sink2_obj,
        )
        .await;
    let rows = wait_tenant_rows(&sink2, tenant_a, 2).await;
    assert_eq!(
        rows.len(),
        2,
        "kv_store_get in GROUP BY must distinguish tenant-a-val from other (got {rows:?})"
    );

    tenant_kv::clear_tenant(tenant_a);
    let _ = kv_del_in("default", key_put);
    let _ = kv_del_in("default", key_get);
}

#[test]
fn wt01_case5_sql_tester_group_by_kv_store_is_dry_run() {
    let tenant_a = "wt01-case5-a";
    let key_existing = "wt01-case5-existing";
    let key_new = "wt01-case5-new";
    tenant_kv::clear_tenant(tenant_a);
    let _ = kv_del_in("default", key_existing);
    let _ = kv_del_in("default", key_new);

    kv_put_in(
        tenant_a,
        key_existing,
        Value::String("original-value".to_string()),
    );

    let batch = json!([{"v": 1}, {"v": 2}]);

    // 1) kv_store_put on a new key in GROUP BY must NOT write anywhere.
    let sql_put_new = format!(
        r#"SELECT count(*) AS c FROM "sensors/+" GROUP BY kv_store_put('{key_new}', 'mutated')"#
    );
    let res = try_evaluate_in_tenant(tenant_a, Some(&sql_put_new), None, "sensors/1", &batch)
        .expect("dry-run eval succeeds");
    assert!(res.0, "tester should match");
    assert_eq!(
        kv_get_in(tenant_a, key_new),
        Value::Null,
        "dry-run GROUP BY kv_store_put must not write to caller tenant"
    );
    assert_eq!(
        kv_get_in("default", key_new),
        Value::Null,
        "dry-run GROUP BY kv_store_put must not write to default tenant"
    );

    // 2) kv_store_put overwriting an existing key in GROUP BY must NOT change it.
    let sql_put_overwrite = format!(
        r#"SELECT count(*) AS c FROM "sensors/+" GROUP BY kv_store_put('{key_existing}', 'overwritten')"#
    );
    let _ = try_evaluate_in_tenant(
        tenant_a,
        Some(&sql_put_overwrite),
        None,
        "sensors/1",
        &batch,
    )
    .expect("dry-run eval succeeds");
    assert_eq!(
        kv_get_in(tenant_a, key_existing),
        Value::String("original-value".to_string()),
        "dry-run GROUP BY kv_store_put must not overwrite existing tenant value"
    );

    // 3) kv_store_del on an existing key in GROUP BY must NOT delete it.
    let sql_del =
        format!(r#"SELECT count(*) AS c FROM "sensors/+" GROUP BY kv_store_del('{key_existing}')"#);
    let _ = try_evaluate_in_tenant(tenant_a, Some(&sql_del), None, "sensors/1", &batch)
        .expect("dry-run eval succeeds");
    assert_eq!(
        kv_get_in(tenant_a, key_existing),
        Value::String("original-value".to_string()),
        "dry-run GROUP BY kv_store_del must not delete existing tenant value"
    );

    tenant_kv::clear_tenant(tenant_a);
    let _ = kv_del_in("default", key_existing);
    let _ = kv_del_in("default", key_new);
}

#[tokio::test]
async fn wt01_case6_group_by_topic_and_proc_dict_use_record_context() {
    let tenant_a = "wt01-case6-a";
    let engine = RuleEngine::new(32, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.set_broker_sink(sink_obj.clone());

    // 6a: topic() in GROUP BY must partition records by their own topic.
    engine
        .create_rule_in_tenant(
            tenant_a.to_string(),
            "gb-topic".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(
                r#"SELECT count(*) AS c, topic() AS t FROM "sensors/+" GROUP BY topic(), COUNTWINDOW(2)"#
                    .to_string(),
            ),
            true,
            republish_action("out/topic"),
        )
        .expect("gb-topic rule creates");

    engine
        .dispatch_ingress_in_tenant(
            tenant_a,
            &Topic::new("sensors/alpha").unwrap(),
            &Bytes::from_static(br#"{"v":1}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    engine
        .dispatch_ingress_in_tenant(
            tenant_a,
            &Topic::new("sensors/beta").unwrap(),
            &Bytes::from_static(br#"{"v":2}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;

    let rows = wait_tenant_rows(&sink, tenant_a, 2).await;
    assert_eq!(
        rows.len(),
        2,
        "GROUP BY topic() must emit one group per distinct topic (got {rows:?})"
    );
    let mut topics: Vec<String> = rows
        .iter()
        .filter_map(|r| r.get("t").and_then(|v| v.as_str()).map(str::to_string))
        .collect();
    topics.sort();
    assert_eq!(topics, vec!["sensors/alpha", "sensors/beta"]);

    // 6b: proc_dict_get/put (rule_id-scoped) in GROUP BY must use the rule's own rule_id.
    let engine2 = RuleEngine::new(32, BackpressurePolicy::DropOldest);
    let sink2 = Arc::new(RecordingSink::default());
    let sink2_obj: Arc<dyn BrokerSink> = sink2.clone();
    engine2.set_broker_sink(sink2_obj.clone());

    let pd_key = "wt01-case6-pd";
    let rule = engine2
        .create_rule_in_tenant(
            tenant_a.to_string(),
            "gb-proc-dict".to_string(),
            TopicFilter::new("pd/+").unwrap(),
            Some(format!(
                r#"SELECT count(*) AS c, proc_dict_get('{pd_key}') AS got FROM "pd/+" GROUP BY proc_dict_put('{pd_key}', tag), COUNTWINDOW(1)"#
            )),
            true,
            republish_action("out/pd"),
        )
        .expect("gb-proc-dict rule creates");

    engine2
        .dispatch_ingress_in_tenant(
            tenant_a,
            &Topic::new("pd/1").unwrap(),
            &Bytes::from_static(br#"{"tag":"rule-owned"}"#),
            QoS::AtMostOnce,
            &sink2_obj,
        )
        .await;

    let pd_rows = wait_tenant_rows(&sink2, tenant_a, 1).await;
    assert_eq!(
        pd_rows[0].get("got"),
        Some(&Value::String("rule-owned".to_string())),
        "proc_dict_put in GROUP BY must write under rule_id {:?} so proc_dict_get in SELECT sees it (got {:?})",
        rule.id,
        pd_rows[0]
    );
}

#[test]
fn wt02_rule_tenant_rejects_empty_and_whitespace() {
    assert!(RuleTenant::new("").is_none());
    assert!(RuleTenant::new("   ").is_none());
    assert_eq!(
        RuleTenant::new(" tenant-a ").map(|t| t.as_str().to_string()),
        Some("tenant-a".to_string())
    );
}
