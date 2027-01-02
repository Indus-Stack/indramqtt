use super::*;

fn sql_rule(
    engine: &RuleEngine,
    sql: &str,
    topic: &str,
) -> (Arc<RecordingSink>, Arc<dyn BrokerSink>) {
    engine
        .create_rule(
            "sql-rule".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new(topic).unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("SQL rule creates");
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    (sink, sink_obj)
}

fn published_json(sink: &RecordingSink) -> Vec<serde_json::Value> {
    sink.published
        .lock()
        .unwrap()
        .iter()
        .map(|(_, payload, _, _)| serde_json::from_slice(payload).expect("sink payload is JSON"))
        .collect()
}

#[tokio::test]
async fn test_sql_where_filters_non_matching_messages() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let (sink, sink_obj) = sql_rule(
        &engine,
        r#"SELECT * FROM "sensors/+" WHERE temperature > 50.0"#,
        "alerts/hot",
    );
    let topic = Topic::new("sensors/temperature").unwrap();

    // Below threshold: predicate false, no action fires.
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{ "temperature": 25.0 }"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(sink.published.lock().unwrap().is_empty());

    // Above threshold: full record passes through SELECT *.
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{ "temperature": 65.0, "unit": "C" }"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert_eq!(
        published_json(&sink),
        vec![serde_json::json!({ "temperature": 65.0, "unit": "C" })]
    );
}

#[tokio::test]
async fn test_sql_select_projects_fields() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let (sink, sink_obj) = sql_rule(
        &engine,
        r#"SELECT temperature FROM "sensors/+" WHERE temperature > 0"#,
        "alerts/projected",
    );

    engine
        .dispatch_ingress(
            &Topic::new("sensors/temperature").unwrap(),
            &Bytes::from_static(
                br#"{ "temperature": 72.5, "sensor_id": "temp_1", "raw_adc": 1024 }"#,
            ),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;

    // Only the projected field survives; secrets never reach the sink.
    assert_eq!(
        published_json(&sink),
        vec![serde_json::json!({ "temperature": 72.5 })]
    );
}

#[tokio::test]
async fn test_sql_skips_non_json_payloads() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let (sink, sink_obj) = sql_rule(
        &engine,
        r#"SELECT * FROM "sensors/+" WHERE temperature > 0"#,
        "alerts/x",
    );
    let topic = Topic::new("sensors/temperature").unwrap();

    for payload in [
        Bytes::from_static(b"not json at all"),
        Bytes::from_static(br#"[1, 2, 3]"#),
        Bytes::from_static(br#"42"#),
    ] {
        engine
            .dispatch_ingress(&topic, &payload, QoS::AtMostOnce, &sink_obj)
            .await;
    }
    assert!(sink.published.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_invalid_sql_rejected_at_creation() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let err = engine
        .create_rule(
            "broken".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some("SELECT WHERE WHERE".to_string()),
            true,
            vec![RuleAction::Log],
        )
        .expect_err("invalid SQL must fail creation");
    assert!(matches!(err, RuleEngineError::InvalidRule(_)));
    assert!(engine.list_rules().is_empty());
}

// ------------------------------------------------------------------
// INDRA-210: scalar function catalog validation (Community tier).
// Every rule below is stateless: it must classify Community, spawn
// no worker, and evaluate inline on the ingress hot path.
// ------------------------------------------------------------------

/// Run one stateless SELECT through the real ingress path and return
/// the projected row.
async fn project_one(sql: &str, payload: &'static [u8]) -> serde_json::Value {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let rule = engine
        .create_rule(
            "probe".to_string(),
            TopicFilter::new("t").unwrap(),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .expect("probe rule creates");
    assert_eq!(rule.tier, RuleTier::Community);
    assert_eq!(engine.rule_task_count(), 0);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .dispatch_ingress(
            &Topic::new("t").unwrap(),
            &Bytes::from_static(payload),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let published = sink.published.lock().unwrap();
    assert_eq!(published.len(), 1, "stateless rule must fire inline");
    serde_json::from_slice(&published[0].1).expect("projected JSON")
}

fn num(value: &serde_json::Value, field: &str) -> f64 {
    value
        .get(field)
        .and_then(|v| v.as_f64())
        .unwrap_or_else(|| panic!("numeric field {field}: {value}"))
}

#[test]
fn test_function_catalog_has_185_entries() {
    let catalog = rekuiper_sql::builtin_function_metadata();
    assert!(catalog.len() >= 185, "catalog len: {}", catalog.len());
    // Spot-check categories and aggregate flags the engine honors.
    let by_name = |name: &str| {
        catalog
            .iter()
            .find(|meta| meta.name == name)
            .unwrap_or_else(|| panic!("catalog missing {name}"))
    };
    assert!(!by_name("sin").aggregate);
    assert!(!by_name("concat").aggregate);
    assert!(!by_name("coalesce").aggregate);
    assert!(!by_name("window_start").aggregate);
    assert_eq!(by_name("window_start").category, "system");
    assert!(by_name("avg").aggregate);
    assert!(by_name("count").aggregate);
}

#[tokio::test]
async fn test_scalar_trig_identities() {
    let row = project_one(
        r#"SELECT sin(0.0) AS s, cos(0.0) AS c, tan(0.0) AS t FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "s"), 0.0);
    assert_eq!(num(&row, "c"), 1.0);
    assert_eq!(num(&row, "t"), 0.0);

    let row = project_one(
        r#"SELECT asin(0.0) AS a, acos(1.0) AS b, atan(0.0) AS c, atan2(0.0, 1.0) AS d FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "a"), 0.0);
    assert_eq!(num(&row, "b"), 0.0);
    assert_eq!(num(&row, "c"), 0.0);
    assert_eq!(num(&row, "d"), 0.0);

    let row = project_one(
        r#"SELECT sinh(0.0) AS a, cosh(0.0) AS b, tanh(0.0) AS c FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "a"), 0.0);
    assert_eq!(num(&row, "b"), 1.0);
    assert_eq!(num(&row, "c"), 0.0);
}

#[tokio::test]
async fn test_scalar_math_functions() {
    let row = project_one(
        r#"SELECT sqrt(16.0) AS a, power(2.0, 10.0) AS b, pow(3.0, 2.0) AS c, exp(0.0) AS d FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "a"), 4.0);
    assert_eq!(num(&row, "b"), 1024.0);
    assert_eq!(num(&row, "c"), 9.0);
    assert_eq!(num(&row, "d"), 1.0);

    let row = project_one(
        r#"SELECT ln(1.0) AS a, log(10.0, 100.0) AS b, log2(8.0) AS c, log10(1000.0) AS d FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "a"), 0.0);
    assert_eq!(num(&row, "b"), 2.0);
    assert_eq!(num(&row, "c"), 3.0);
    assert_eq!(num(&row, "d"), 3.0);

    let row = project_one(
        r#"SELECT round(2.4) AS a, round(2.567, 2) AS b, ceil(2.1) AS c, floor(2.9) AS d FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "a"), 2.0);
    assert_eq!(num(&row, "b"), 2.57);
    assert_eq!(num(&row, "c"), 3.0);
    assert_eq!(num(&row, "d"), 2.0);

    let row = project_one(
        r#"SELECT abs(-3) AS a, abs(-2.5) AS b, sign(-5) AS c, sign(0) AS d, mod(10, 3) AS e FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "a"), 3.0);
    assert_eq!(num(&row, "b"), 2.5);
    assert_eq!(num(&row, "c"), -1.0);
    assert_eq!(num(&row, "d"), 0.0);
    assert_eq!(num(&row, "e"), 1.0);
}

#[tokio::test]
async fn test_scalar_bitwise_functions() {
    let row = project_one(
        r#"SELECT bitand(6, 3) AS a, bitor(6, 3) AS b, bitxor(6, 3) AS c, bitnot(0) AS d FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "a"), 2.0);
    assert_eq!(num(&row, "b"), 7.0);
    assert_eq!(num(&row, "c"), 5.0);
    assert_eq!(num(&row, "d"), -1.0);
}

#[tokio::test]
async fn test_scalar_string_functions() {
    // Colliding names use the standard-dialect semantics via the SQL
    // rewriter (0-based substr, 1/2-arg concat): concat('a','b') is
    // "ab" and substr('hello',2,3) starts at 0-based offset 2 ("llo").
    let row = project_one(
        r#"SELECT concat('a', 'b') AS a, lower('AbC') AS b, upper('AbC') AS c, length('hello') AS d FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(row["a"], serde_json::json!("ab"));
    assert_eq!(row["b"], serde_json::json!("abc"));
    assert_eq!(row["c"], serde_json::json!("ABC"));
    assert_eq!(num(&row, "d"), 5.0);

    let row = project_one(
        r#"SELECT trim('  x  ') AS a, ltrim('  x  ') AS b, rtrim('  x  ') AS c FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(row["a"], serde_json::json!("x"));
    assert_eq!(row["b"], serde_json::json!("x  "));
    assert_eq!(row["c"], serde_json::json!("  x"));

    let row = project_one(
        r#"SELECT lpad('7', 3, '0') AS a, rpad('7', 3, '0') AS b, replace('aaa', 'a', 'b') AS c FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(row["a"], serde_json::json!("007"));
    assert_eq!(row["b"], serde_json::json!("700"));
    assert_eq!(row["c"], serde_json::json!("bbb"));

    // Default pad character is a space.
    let row = project_one(
        r#"SELECT lpad('7', 3) AS a, rpad('7', 3) AS b FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert!(row["a"] == serde_json::json!("  7") || row["a"] == serde_json::json!("   7"));
    assert!(row["b"] == serde_json::json!("7  ") || row["b"] == serde_json::json!("7   "));

    let row = project_one(
        r#"SELECT split('a,b,c', ',') AS a, reverse('abc') AS b FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(row["a"], serde_json::json!(["a", "b", "c"]));
    assert_eq!(row["b"], serde_json::json!("cba"));

    let row = project_one(
        r#"SELECT substr('hello', 2, 3) AS a, substring('hello', 2) AS b FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(row["a"], serde_json::json!("llo"));
    assert_eq!(row["b"], serde_json::json!("ello"));

    let row = project_one(
        r#"SELECT startswith('hello', 'he') AS a, endswith('hello', 'lo') AS b FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(row["a"], serde_json::json!(true));
    assert_eq!(row["b"], serde_json::json!(true));
}

#[tokio::test]
async fn test_scalar_datetime_functions() {
    let row = project_one(r#"SELECT now() AS ts FROM s"#, br#"{ "v": 1 }"#).await;
    assert!(
        row["ts"].as_str().is_some() || row["ts"].as_f64().is_some(),
        "now() must return a timestamp"
    );

    let row = project_one(
        r#"SELECT format_date(0, '%Y') AS year FROM s"#,
        br#"{ "v": 1 }"#,
    )
    .await;
    assert_eq!(row["year"], serde_json::json!("1970"));
}

#[tokio::test]
async fn test_scalar_case_and_coalesce() {
    let row = project_one(
        r#"SELECT CASE WHEN temperature > 40 THEN 'hot' ELSE 'ok' END AS state FROM s"#,
        br#"{ "temperature": 72.5 }"#,
    )
    .await;
    assert_eq!(row["state"], serde_json::json!("hot"));

    let row = project_one(
        r#"SELECT CASE WHEN temperature > 40 THEN 'hot' ELSE 'ok' END AS state FROM s"#,
        br#"{ "temperature": 20.0 }"#,
    )
    .await;
    assert_eq!(row["state"], serde_json::json!("ok"));

    let row = project_one(
        r#"SELECT coalesce(missing, 42) AS v FROM s"#,
        br#"{ "other": 1 }"#,
    )
    .await;
    assert_eq!(num(&row, "v"), 42.0);
}

#[test]
fn test_normalize_from_target_vectors() {
    assert_eq!(
        normalize_from_target(r#"SELECT * FROM "sensors/+" WHERE temperature > 50.0"#),
        "SELECT * FROM stream WHERE temperature > 50.0"
    );
    assert_eq!(
        normalize_from_target("SELECT temperature FROM telemetry WHERE temperature > 0"),
        "SELECT temperature FROM stream WHERE temperature > 0"
    );
    assert_eq!(
        normalize_from_target("select a from s"),
        "select a from stream"
    );
    // No FROM at all: untouched (the parser then reports it).
    assert_eq!(normalize_from_target("SELECT 1"), "SELECT 1");
    // Bare topic-style target.
    assert_eq!(
        normalize_from_target("SELECT * FROM a/#"),
        "SELECT * FROM stream"
    );
}

#[test]
fn test_fallback_sql_depth_bound_rejects_unquoted_and_union_nesting() {
    let deep_parens = format!("{}1{}", "(".repeat(512), ")".repeat(512));
    let bare_topic_sql = format!("SELECT 1 FROM bare_topic WHERE {deep_parens}");
    let union_sql = format!(r#"SELECT 1 FROM "sensors/+" UNION SELECT {deep_parens}"#);
    let not_chain_sql = format!("SELECT 1 FROM bare_topic WHERE {}true", "NOT ".repeat(512));

    for sql in [&bare_topic_sql, &union_sql, &not_chain_sql] {
        assert!(
            parse_rule_sql(sql).is_err(),
            "parse_rule_sql should reject deep nesting: {sql}"
        );
        assert!(
            rule_sql_sources(sql).is_err(),
            "rule_sql_sources should reject deep nesting: {sql}"
        );
        assert!(
            parse_rule_sql_for_tester(sql).is_err(),
            "parse_rule_sql_for_tester should reject deep nesting: {sql}"
        );
    }
}

#[test]
fn test_fallback_sql_depth_bound_rejects_objects_lexer_tricks_and_unions() {
    let deep_parens = format!("{}1{}", "(".repeat(512), ")".repeat(512));
    let obj_sql = format!(
        "SELECT {}1{} FROM bare_topic",
        "{a:".repeat(256),
        "}".repeat(256)
    );
    let dash_comment_sql = format!("SELECT 1 FROM bare_topic WHERE 1--{deep_parens}");
    let quote_escape_sql = format!("SELECT 1 FROM bare_topic WHERE '\\' + {deep_parens}");
    let union_chain_sql = format!(
        "SELECT 1 FROM bare_topic{}",
        " UNION SELECT 1 FROM bare_topic".repeat(256)
    );

    for sql in [
        &obj_sql,
        &dash_comment_sql,
        &quote_escape_sql,
        &union_chain_sql,
    ] {
        assert!(
            parse_rule_sql(sql).is_err(),
            "parse_rule_sql should reject deep nesting: {sql}"
        );
        assert!(
            rule_sql_sources(sql).is_err(),
            "rule_sql_sources should reject deep nesting: {sql}"
        );
        assert!(
            parse_rule_sql_for_tester(sql).is_err(),
            "parse_rule_sql_for_tester should reject deep nesting: {sql}"
        );
    }
}

async fn run_seq(sql: &str, payloads: &[&str]) -> Vec<serde_json::Value> {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let (sink, sink_obj) = sql_rule(&engine, sql, "out/stateful");
    let topic = Topic::new("sensors/s1").unwrap();
    for p in payloads {
        engine
            .dispatch_ingress(
                &topic,
                &Bytes::from(p.to_string()),
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
    }
    published_json(&sink)
}

#[tokio::test]
async fn test_stateful_all_15_functions_persist_across_messages() {
    let seq = [
        r#"{"v":5,"k":"a","ts":1}"#,
        r#"{"v":5,"k":"b","ts":3}"#,
        r#"{"v":8,"k":"a","ts":2}"#,
        r#"{"v":8,"k":"c","ts":5}"#,
        r#"{"v":3,"k":"b","ts":4}"#,
    ];

    // 1. acc_sum
    let rows = run_seq(r#"SELECT acc_sum(payload.v) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<i64> = rows.iter().map(|r| r["r"].as_i64().unwrap()).collect();
    assert_eq!(got, vec![5, 10, 18, 26, 29], "acc_sum");

    // 2. acc_count
    let rows = run_seq(r#"SELECT acc_count(v) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<i64> = rows.iter().map(|r| r["r"].as_i64().unwrap()).collect();
    assert_eq!(got, vec![1, 2, 3, 4, 5], "acc_count");

    // 3. acc_avg
    let rows = run_seq(r#"SELECT acc_avg(v) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<f64> = rows.iter().map(|r| r["r"].as_f64().unwrap()).collect();
    assert_eq!(got, vec![5.0, 5.0, 6.0, 6.5, 5.8], "acc_avg");

    // 4. acc_min
    let rows = run_seq(r#"SELECT acc_min(v) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<i64> = rows.iter().map(|r| r["r"].as_i64().unwrap()).collect();
    assert_eq!(got, vec![5, 5, 5, 5, 3], "acc_min");

    // 5. acc_max
    let rows = run_seq(r#"SELECT acc_max(v) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<i64> = rows.iter().map(|r| r["r"].as_i64().unwrap()).collect();
    assert_eq!(got, vec![5, 5, 8, 8, 8], "acc_max");

    // 6. acc_min_by
    let rows = run_seq(r#"SELECT acc_min_by(v, ts) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<i64> = rows.iter().map(|r| r["r"].as_i64().unwrap()).collect();
    assert_eq!(got, vec![5, 5, 5, 5, 5], "acc_min_by");

    // 7. acc_max_by
    let rows = run_seq(r#"SELECT acc_max_by(v, ts) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<i64> = rows.iter().map(|r| r["r"].as_i64().unwrap()).collect();
    assert_eq!(got, vec![5, 5, 5, 8, 8], "acc_max_by");

    // 8. acc_map_agg
    let rows = run_seq(r#"SELECT acc_map_agg(k, v) AS r FROM "sensors/+""#, &seq).await;
    assert_eq!(rows.len(), 5);
    assert_eq!(
        rows[4]["r"],
        serde_json::json!([
            {"key": "a", "value": 8},
            {"key": "b", "value": 3},
            {"key": "c", "value": 8}
        ]),
        "acc_map_agg"
    );

    // 9. acc_collect
    let rows = run_seq(r#"SELECT acc_collect(v) AS r FROM "sensors/+""#, &seq).await;
    assert_eq!(
        rows[4]["r"],
        serde_json::json!([5, 5, 8, 8, 3]),
        "acc_collect"
    );

    // 10. acc_distinct_collect
    let rows = run_seq(
        r#"SELECT acc_distinct_collect(v) AS r FROM "sensors/+""#,
        &seq,
    )
    .await;
    assert_eq!(
        rows[4]["r"],
        serde_json::json!([5, 8, 3]),
        "acc_distinct_collect"
    );

    // 11. distinct_acc (alias)
    let rows = run_seq(r#"SELECT distinct_acc(v) AS r FROM "sensors/+""#, &seq).await;
    assert_eq!(rows[4]["r"], serde_json::json!([5, 8, 3]), "distinct_acc");

    // 12. lag
    let rows = run_seq(r#"SELECT lag(payload.v, 1) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<serde_json::Value> = rows.iter().map(|r| r["r"].clone()).collect();
    assert_eq!(
        got,
        vec![
            serde_json::Value::Null,
            serde_json::json!(5),
            serde_json::json!(5),
            serde_json::json!(8),
            serde_json::json!(8),
        ],
        "lag"
    );

    // 13. had_changed (in WHERE)
    let rows = run_seq(
        r#"SELECT payload.v AS v FROM "sensors/+" WHERE had_changed(payload.v)"#,
        &seq,
    )
    .await;
    let got: Vec<i64> = rows.iter().map(|r| r["v"].as_i64().unwrap()).collect();
    assert_eq!(got, vec![5, 8, 3], "had_changed");

    // 14. changed_col
    let rows = run_seq(r#"SELECT changed_col(v) AS r FROM "sensors/+""#, &seq).await;
    let got: Vec<serde_json::Value> = rows.iter().map(|r| r["r"].clone()).collect();
    assert_eq!(
        got,
        vec![
            serde_json::json!(5),
            serde_json::Value::Null,
            serde_json::json!(8),
            serde_json::Value::Null,
            serde_json::json!(3),
        ],
        "changed_col"
    );

    // 15. changed_cols
    let rows = run_seq(r#"SELECT changed_cols('', true, v) FROM "sensors/+""#, &seq).await;
    assert_eq!(rows.len(), 5, "changed_cols emits one row per message");
    assert_eq!(rows[0], serde_json::json!({"v": 5}));
    assert_eq!(rows[1], serde_json::json!({}));
    assert_eq!(rows[2], serde_json::json!({"v": 8}));
    assert_eq!(rows[3], serde_json::json!({}));
    assert_eq!(rows[4], serde_json::json!({"v": 3}));
}

#[tokio::test]
async fn test_stateful_state_isolated_per_rule_and_cleared_on_remove() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let rule_a = engine
        .create_rule(
            "r-a".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_sum(v) AS r FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/a").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    engine
        .create_rule(
            "r-b".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_sum(v) AS r FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/b").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let topic = Topic::new("sensors/s1").unwrap();

    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"v":10}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"v":20}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;

    let outs = sink.published.lock().unwrap().clone();
    let a_vals: Vec<i64> = outs
        .iter()
        .filter(|(t, _, _, _)| t.as_str() == "out/a")
        .map(|(_, p, _, _)| {
            serde_json::from_slice::<serde_json::Value>(p).unwrap()["r"]
                .as_i64()
                .unwrap()
        })
        .collect();
    let b_vals: Vec<i64> = outs
        .iter()
        .filter(|(t, _, _, _)| t.as_str() == "out/b")
        .map(|(_, p, _, _)| {
            serde_json::from_slice::<serde_json::Value>(p).unwrap()["r"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(a_vals, vec![10, 30]);
    assert_eq!(b_vals, vec![10, 30]);

    assert!(engine.remove_rule(&rule_a.id).unwrap());
    assert!(
        engine.get_rule(&rule_a.id).is_none(),
        "removing rule must drop the rule and its analytic state"
    );
}

#[test]
fn test_enforce_state_bound_caps_keys_fails_loudly() {
    let mut state = std_eval::BoundedAnalyticState::new_isolated();
    {
        let mut guard = state.inner.state.write();
        for i in 0..=std_eval::MAX_STATE_KEYS {
            guard.insert(format!("changed_cols:0:k{i}:"), serde_json::json!(i));
        }
    }
    let err = state
        .check_and_latch(0)
        .expect_err("key cap must fail loudly");
    assert!(err.contains("key cap"), "unexpected err: {err}");
    assert!(state.inner.state.read().is_empty(), "state cleared on cap");
    assert!(state.check_and_latch(0).is_err(), "error stays latched");
}

#[tokio::test]
async fn test_stateful_memory_cap_fails_loudly_for_collect_distinct_and_map_agg() {
    let big = "x".repeat(128 * 1024); // 128 KiB per message -> hits 4 MiB in ~33 msgs
    for (name, sql, mk_payload) in [
        (
            "acc_collect",
            r#"SELECT acc_collect(v) AS r FROM "sensors/+""#,
            Box::new(|i: usize, b: &str| serde_json::json!({"v": format!("{i}:{b}")}))
                as Box<dyn Fn(usize, &str) -> serde_json::Value>,
        ),
        (
            "acc_distinct_collect",
            r#"SELECT acc_distinct_collect(v) AS r FROM "sensors/+""#,
            Box::new(|i: usize, b: &str| serde_json::json!({"v": format!("{i}:{b}")})),
        ),
        (
            "acc_map_agg",
            r#"SELECT acc_map_agg(k, v) AS r FROM "sensors/+""#,
            Box::new(|i: usize, b: &str| serde_json::json!({"k": format!("k{i}"), "v": b})),
        ),
    ] {
        let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
        let rule = engine
            .create_rule(
                format!("cap-{name}"),
                TopicFilter::new("sensors/+").unwrap(),
                Some(sql.to_string()),
                true,
                vec![RuleAction::Republish {
                    topic: Topic::new("out/cap").unwrap(),
                    qos: QoS::AtMostOnce,
                }],
            )
            .unwrap();
        let sink = Arc::new(RecordingSink::default());
        let sink_obj: Arc<dyn BrokerSink> = sink.clone();
        let topic = Topic::new("sensors/s1").unwrap();
        for i in 0..40 {
            let p = serde_json::to_vec(&mk_payload(i, &big)).unwrap();
            engine
                .dispatch_ingress(&topic, &Bytes::from(p), QoS::AtMostOnce, &sink_obj)
                .await;
        }
        let stored = engine.get_rule(&rule.id).unwrap();
        assert!(
            stored.exception_cnt.load(Ordering::Relaxed) >= 1,
            "{name} must record exception when hitting memory cap"
        );
        assert!(
            stored.failed_cnt.load(Ordering::Relaxed) >= 1,
            "{name} must record failure when hitting memory cap"
        );
        let state = stored.analytic_state.as_ref().unwrap().clone();
        let guard = state.lock();
        assert!(
            guard
                .cap_error
                .as_deref()
                .is_some_and(|e| e.contains("memory cap")),
            "{name} must latch memory cap error"
        );
        assert!(
            guard.inner.state.read().is_empty(),
            "{name} must clear state on cap"
        );
    }
}

#[tokio::test]
async fn test_stateful_state_cleared_on_sql_change_delete_and_tenant_delete() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let rule = engine
        .create_rule_in_tenant(
            "tenant-life".to_string(),
            "life-rule".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_sum(v) AS r FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/life").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let topic = Topic::new("sensors/s1").unwrap();

    engine
        .dispatch_ingress_in_tenant(
            "tenant-life",
            &topic,
            &Bytes::from_static(br#"{"v":10}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let before_state = engine.get_rule(&rule.id).unwrap().analytic_state.unwrap();
    assert!(before_state.lock().tracked_bytes > 0);

    // (0) Changing only metadata/name preserves live analytic state.
    engine
        .replace_rule(
            &rule.id,
            "life-rule-renamed".to_string(),
            "desc".to_string(),
            serde_json::json!({}),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_sum(v) AS r FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/life").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap()
        .expect("metadata replace succeeds");
    let after_meta_replace = engine.get_rule(&rule.id).unwrap().analytic_state.unwrap();
    assert!(
        Arc::ptr_eq(&before_state, &after_meta_replace),
        "changing only name/description must preserve analytic state"
    );
    drop(after_meta_replace);

    // (a) SQL change replaces the Rule and drops its old state (reclaiming bytes)
    engine
        .replace_rule(
            &rule.id,
            "life-rule".to_string(),
            String::new(),
            serde_json::json!({}),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_sum(v) AS total FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/life").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap()
        .expect("replace succeeds");
    let after_replace = engine.get_rule(&rule.id).unwrap().analytic_state.unwrap();
    assert!(
        !Arc::ptr_eq(&before_state, &after_replace),
        "SQL change must allocate fresh analytic state"
    );
    assert_eq!(after_replace.lock().tracked_bytes, 0);

    // Re-populate state, then (b) rule delete drops the Rule and reclaims bytes
    drop(before_state);
    drop(after_replace);
    engine
        .dispatch_ingress_in_tenant(
            "tenant-life",
            &topic,
            &Bytes::from_static(br#"{"v":3}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let rule_id = rule.id.clone();
    drop(rule);
    assert!(engine.stateful_tenant_bytes("tenant-life") > 0);
    assert!(engine.remove_rule(&rule_id).unwrap());
    assert_eq!(
        engine.stateful_tenant_bytes("tenant-life"),
        0,
        "rule delete must reclaim tenant bytes on Drop"
    );
    assert_eq!(
        engine.stateful_global_bytes(),
        0,
        "rule delete must reclaim global bytes on Drop"
    );
}

#[tokio::test]
async fn test_stateful_tenant_memory_cap_across_multiple_rules_and_drop_reclaims() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let topic = Topic::new("sensors/s1").unwrap();
    // 9 rules each holding ~950 KiB (under the 1 MiB rule cap) exceed 8 MiB tenant cap.
    let big = "x".repeat(950 * 1024);
    let payload = Bytes::from(serde_json::to_vec(&serde_json::json!({"v": big})).unwrap());
    let mut ids = Vec::new();
    for i in 0..9 {
        let r = engine
            .create_rule_in_tenant(
                "tenant-cap".to_string(),
                format!("tenant-cap-{i}"),
                TopicFilter::new("sensors/+").unwrap(),
                Some(r#"SELECT acc_collect(v) AS r FROM "sensors/+""#.to_string()),
                true,
                vec![RuleAction::Republish {
                    topic: Topic::new("out/tcap").unwrap(),
                    qos: QoS::AtMostOnce,
                }],
            )
            .unwrap();
        ids.push(r.id);
    }
    engine
        .dispatch_ingress_in_tenant("tenant-cap", &topic, &payload, QoS::AtMostOnce, &sink_obj)
        .await;

    // A small rule (< 64 KiB) in the same tenant must keep working uninterrupted.
    let small_rule = engine
        .create_rule_in_tenant(
            "tenant-cap".to_string(),
            "tenant-cap-small".to_string(),
            TopicFilter::new("small/+").unwrap(),
            Some(r#"SELECT acc_sum(v) AS r FROM "small/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/small").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    engine
        .dispatch_ingress_in_tenant(
            "tenant-cap",
            &Topic::new("small/s1").unwrap(),
            &Bytes::from_static(br#"{"v":5}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    engine
        .dispatch_ingress_in_tenant(
            "tenant-cap",
            &Topic::new("small/s1").unwrap(),
            &Bytes::from_static(br#"{"v":7}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let small_vals: Vec<i64> = sink
        .published
        .lock()
        .unwrap()
        .iter()
        .filter(|(t, _, _, _)| t.as_str() == "out/small")
        .map(|(_, p, _, _)| {
            serde_json::from_slice::<serde_json::Value>(p).unwrap()["r"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(
        small_vals,
        vec![5, 12],
        "small rule must not be poisoned by tenant memory pressure"
    );

    // Tenant pressure must NOT permanently latch `cap_error` on any rule.
    let permanently_latched = ids
        .iter()
        .filter(|id| {
            engine
                .get_rule(id)
                .unwrap()
                .analytic_state
                .as_ref()
                .unwrap()
                .lock()
                .cap_error
                .is_some()
        })
        .count();
    assert_eq!(
        permanently_latched, 0,
        "tenant memory pressure must not permanently latch rules"
    );
    let tenant_pressure_failures: u64 = ids
        .iter()
        .map(|id| {
            engine
                .get_rule(id)
                .unwrap()
                .exception_cnt
                .load(Ordering::Relaxed)
        })
        .sum();
    assert!(
        tenant_pressure_failures >= 1,
        "at least one large rule must temporarily reset under tenant memory cap"
    );
    assert!(engine.stateful_tenant_bytes("tenant-cap") <= std_eval::MAX_TENANT_STATE_BYTES);

    // Free memory by removing the other large rules; the remaining rule resumes cleanly.
    let survivor = ids.pop().unwrap();
    for id in &ids {
        assert!(engine.remove_rule(id).unwrap());
    }
    assert!(engine.remove_rule(&small_rule.id).unwrap());
    drop(small_rule);
    let small_recovery = Bytes::from_static(br#"{"v":"recovered"}"#);
    engine
        .dispatch_ingress_in_tenant(
            "tenant-cap",
            &topic,
            &small_recovery,
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(
        engine
            .get_rule(&survivor)
            .unwrap()
            .passed_cnt
            .load(Ordering::Relaxed)
            >= 1,
        "large rule must resume once tenant memory is freed"
    );
    assert!(engine.remove_rule(&survivor).unwrap());
    assert_eq!(engine.stateful_tenant_bytes("tenant-cap"), 0);
    assert_eq!(engine.stateful_global_bytes(), 0);
}

#[tokio::test]
async fn test_stateful_50_columns_bounded_under_2x_rule_cap() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let cols: Vec<String> = (1..=50)
        .map(|i| format!("acc_collect(concat(v, '{i}')) AS c{i}"))
        .collect();
    let sql = format!(r#"SELECT {} FROM "sensors/+""#, cols.join(", "));
    let rule = engine
        .create_rule(
            "fifty-cols".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(sql),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/50").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    let fn_count = rule
        .analytic_state
        .as_ref()
        .unwrap()
        .lock()
        .stateful_fn_count;
    assert_eq!(fn_count, 50);

    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let topic = Topic::new("sensors/s1").unwrap();
    let big = "a".repeat(32 * 1024);
    let payload = Bytes::from(serde_json::to_vec(&serde_json::json!({"v": big})).unwrap());
    engine
        .dispatch_ingress(&topic, &payload, QoS::AtMostOnce, &sink_obj)
        .await;
    let tracked = rule.analytic_state.as_ref().unwrap().lock().tracked_bytes;
    assert!(
        tracked < 2 * std_eval::MAX_RULE_STATE_BYTES,
        "50-column rule retained {tracked} bytes (>= 2x rule cap)"
    );
    assert!(
        rule.exception_cnt.load(Ordering::Relaxed) >= 1,
        "50-column rule must trip rule memory cap on first oversized message"
    );
}

#[tokio::test]
async fn test_concurrent_event_drain_slow_tenant_does_not_block_other_tenant() {
    struct BlockingAThenPassBSink {
        a_entered: Arc<tokio::sync::Notify>,
        a_release: Arc<tokio::sync::Notify>,
        b_seen: Arc<std::sync::Mutex<Vec<String>>>,
        b_done: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl BrokerSink for BlockingAThenPassBSink {
        async fn publish(
            &self,
            _topic: Topic,
            _payload: Bytes,
            _qos: QoS,
            _retain: bool,
        ) -> Result<(), RuleEngineError> {
            Ok(())
        }

        async fn publish_in_tenant(
            &self,
            tenant: &str,
            _topic: Topic,
            payload: Bytes,
            _qos: QoS,
            _retain: bool,
        ) -> Result<(), RuleEngineError> {
            if tenant == "tenant-slow" {
                self.a_entered.notify_one();
                self.a_release.notified().await;
            } else if tenant == "tenant-fast" {
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&payload) {
                    if let Some(cid) = v["clientid"].as_str() {
                        self.b_seen.lock().unwrap().push(cid.to_string());
                        self.b_done.notify_one();
                    }
                }
            }
            Ok(())
        }
    }

    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let a_entered = Arc::new(tokio::sync::Notify::new());
    let a_release = Arc::new(tokio::sync::Notify::new());
    let b_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let b_done = Arc::new(tokio::sync::Notify::new());
    let sink: Arc<dyn BrokerSink> = Arc::new(BlockingAThenPassBSink {
        a_entered: a_entered.clone(),
        a_release: a_release.clone(),
        b_seen: b_seen.clone(),
        b_done: b_done.clone(),
    });
    engine.set_broker_sink(sink);
    engine.start_event_drain_task();

    let evt_filter = TopicFilter::new("$events/client_disconnected").unwrap();
    let sql = Some(r#"SELECT clientid FROM "$events/client_disconnected""#.to_string());
    engine
        .create_rule_in_tenant(
            "tenant-slow".to_string(),
            "slow-a".to_string(),
            evt_filter.clone(),
            sql.clone(),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/a").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    engine
        .create_rule_in_tenant(
            "tenant-fast".to_string(),
            "fast-b".to_string(),
            evt_filter,
            sql,
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/b").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();

    engine.fire_client_disconnected_in_tenant(
        "tenant-slow",
        ClientDisconnectedEvent {
            client_id: "slow-cid".to_string(),
            username: None,
            peerhost: None,
            reason: "tcp_close".to_string(),
            disconnect_code: None,
        },
    );
    tokio::time::timeout(std::time::Duration::from_secs(1), a_entered.notified())
        .await
        .expect("tenant-slow event must start");

    engine.fire_client_disconnected_in_tenant(
        "tenant-fast",
        ClientDisconnectedEvent {
            client_id: "fast-cid".to_string(),
            username: None,
            peerhost: None,
            reason: "normal".to_string(),
            disconnect_code: None,
        },
    );
    tokio::time::timeout(std::time::Duration::from_secs(1), b_done.notified())
        .await
        .expect("tenant-fast alert must arrive while tenant-slow is blocked");
    assert_eq!(*b_seen.lock().unwrap(), vec!["fast-cid".to_string()]);
    a_release.notify_one();
}

#[test]
fn test_per_tenant_event_selection_skips_unselected_tenants() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    engine
        .create_rule_in_tenant(
            "tenant-a".to_string(),
            "deliv-a".to_string(),
            TopicFilter::new("$events/message_delivered").unwrap(),
            Some(r#"SELECT clientid FROM "$events/message_delivered""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/a").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    assert!(engine.is_event_source_selected_for_tenant("tenant-a", EventSource::MessageDelivered));
    assert!(!engine.is_event_source_selected_for_tenant("tenant-b", EventSource::MessageDelivered));

    engine.fire_message_delivered_in_tenant(
        "tenant-b",
        MessageDeliveredEvent {
            client_id: "cid-b".to_string(),
            username: None,
            peerhost: None,
            topic: "t/b".to_string(),
            qos: 0,
            retain: false,
            payload: Bytes::from_static(b"hi"),
            msg_id: None,
        },
    );
    assert!(
        engine.event_queue.lock().try_dequeue().is_none(),
        "tenant-b event must not be enqueued when only tenant-a selects message_delivered"
    );
}

#[tokio::test]
async fn test_rule_test_try_evaluate_does_not_read_or_mutate_live_state() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sql = r#"SELECT acc_sum(v) AS r FROM "sensors/+""#;
    let (sink, sink_obj) = sql_rule(&engine, sql, "out/dry");
    let topic = Topic::new("sensors/s1").unwrap();

    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"v":10}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let (matched, row) = try_evaluate(
        Some(sql),
        Some("sensors/+"),
        "sensors/s1",
        &serde_json::json!({"v": 5}),
    )
    .expect("try_evaluate succeeds");
    assert!(matched);
    assert_eq!(
        row.unwrap()["r"],
        serde_json::json!(5),
        "dry-run must not read live state"
    );

    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"v":20}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let vals: Vec<i64> = published_json(&sink)
        .iter()
        .map(|r| r["r"].as_i64().unwrap())
        .collect();
    assert_eq!(vals, vec![10, 30], "dry-run must not mutate live state");
}

#[tokio::test]
async fn test_stateful_concurrent_senders_exact_count_and_sum() {
    let engine = Arc::new(RuleEngine::new(64, BackpressurePolicy::DropOldest));
    let (sink, sink_obj) = sql_rule(
        &engine,
        r#"SELECT acc_count(v) AS c, acc_sum(v) AS s FROM "sensors/+""#,
        "out/conc",
    );
    let topic = Topic::new("sensors/s1").unwrap();

    let mut handles = Vec::new();
    for _ in 0..16 {
        let eng = engine.clone();
        let t = topic.clone();
        let s = sink_obj.clone();
        handles.push(tokio::spawn(async move {
            for _ in 0..20 {
                eng.dispatch_ingress(&t, &Bytes::from_static(br#"{"v":1}"#), QoS::AtMostOnce, &s)
                    .await;
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    let rows = published_json(&sink);
    assert_eq!(rows.len(), 320);
    let max_c = rows.iter().map(|r| r["c"].as_i64().unwrap()).max().unwrap();
    let max_s = rows.iter().map(|r| r["s"].as_i64().unwrap()).max().unwrap();
    assert_eq!(max_c, 320);
    assert_eq!(max_s, 320);
}

#[tokio::test]
async fn test_stateless_rule_leaves_analytic_states_empty() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let rule = engine
        .create_rule(
            "stateless-rule".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT v FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/stateless").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    assert!(!rule.has_stateful_fn);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine
        .dispatch_ingress(
            &Topic::new("sensors/s1").unwrap(),
            &Bytes::from_static(br#"{"v":42}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(
        rule.analytic_state.is_none(),
        "stateless rules must never allocate analytic_state"
    );
}

#[tokio::test]
async fn test_event_rules_reconnect_storm_in_tenant_a_does_not_drop_tenant_b() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let evt_filter = TopicFilter::new("$events/client_disconnected").unwrap();
    let sql = Some(r#"SELECT clientid FROM "$events/client_disconnected""#.to_string());
    engine
        .create_rule_in_tenant(
            "tenant-a".to_string(),
            "storm-a".to_string(),
            evt_filter.clone(),
            sql.clone(),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/a").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    engine
        .create_rule_in_tenant(
            "tenant-b".to_string(),
            "storm-b".to_string(),
            evt_filter,
            sql,
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/b").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();

    for i in 0..200 {
        engine.fire_client_disconnected_in_tenant(
            "tenant-a",
            ClientDisconnectedEvent {
                client_id: format!("a-{i}"),
                username: None,
                peerhost: None,
                reason: "tcp_close".to_string(),
                disconnect_code: None,
            },
        );
    }
    assert!(engine.event_queue_dropped() >= 72);

    engine.fire_client_disconnected_in_tenant(
        "tenant-b",
        ClientDisconnectedEvent {
            client_id: "b-1".to_string(),
            username: None,
            peerhost: None,
            reason: "normal".to_string(),
            disconnect_code: None,
        },
    );
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.drain_events_with_sink(&sink_obj).await;
    let b_seen: Vec<String> = sink
        .published
        .lock()
        .unwrap()
        .iter()
        .filter(|(t, _, _, _)| t.as_str() == "evt/b")
        .map(|(_, p, _, _)| {
            serde_json::from_slice::<serde_json::Value>(p).unwrap()["clientid"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert_eq!(
        b_seen,
        vec!["b-1"],
        "tenant-b event must survive tenant-a storm"
    );
}

#[tokio::test]
async fn test_event_rules_scoped_per_tenant_and_global_rule_gets_both() {
    #[derive(Default)]
    struct TenantSink {
        published: std::sync::Mutex<Vec<(String, Topic, Bytes)>>,
    }

    #[async_trait]
    impl BrokerSink for TenantSink {
        async fn publish(
            &self,
            topic: Topic,
            payload: Bytes,
            _qos: QoS,
            _retain: bool,
        ) -> Result<(), RuleEngineError> {
            self.published
                .lock()
                .unwrap()
                .push(("default".to_string(), topic, payload));
            Ok(())
        }

        async fn publish_in_tenant(
            &self,
            tenant: &str,
            topic: Topic,
            payload: Bytes,
            _qos: QoS,
            _retain: bool,
        ) -> Result<(), RuleEngineError> {
            self.published
                .lock()
                .unwrap()
                .push((tenant.to_string(), topic, payload));
            Ok(())
        }
    }

    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let evt_filter = TopicFilter::new("$events/client_disconnected").unwrap();
    let sql = Some(r#"SELECT clientid, reason FROM "$events/client_disconnected""#.to_string());

    engine
        .create_rule_in_tenant(
            "tenant-a".to_string(),
            "disc-a".to_string(),
            evt_filter.clone(),
            sql.clone(),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/disc-a").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    engine
        .create_rule_in_tenant(
            "tenant-b".to_string(),
            "disc-b".to_string(),
            evt_filter.clone(),
            sql.clone(),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/disc-b").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    engine
        .create_rule_in_tenant(
            "default".to_string(),
            "disc-global".to_string(),
            evt_filter,
            sql,
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/disc-global").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();

    engine.fire_client_disconnected_in_tenant(
        "tenant-a",
        ClientDisconnectedEvent {
            client_id: "cid-a".to_string(),
            username: Some("user-a".to_string()),
            peerhost: Some("10.0.0.1".to_string()),
            reason: "normal".to_string(),
            disconnect_code: None,
        },
    );
    engine.fire_client_disconnected_in_tenant(
        "tenant-b",
        ClientDisconnectedEvent {
            client_id: "cid-b".to_string(),
            username: Some("user-b".to_string()),
            peerhost: Some("10.0.0.2".to_string()),
            reason: "tcp_close".to_string(),
            disconnect_code: None,
        },
    );

    let sink = Arc::new(TenantSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    engine.drain_events_with_sink(&sink_obj).await;

    let outs = sink.published.lock().unwrap().clone();
    let for_topic = |want: &str| -> Vec<(String, serde_json::Value)> {
        outs.iter()
            .filter(|(_, t, _)| t.as_str() == want)
            .map(|(tenant, _, p)| {
                (
                    tenant.clone(),
                    serde_json::from_slice::<serde_json::Value>(p).unwrap(),
                )
            })
            .collect()
    };

    let a_rows = for_topic("evt/disc-a");
    assert_eq!(a_rows.len(), 1);
    assert_eq!(a_rows[0].0, "tenant-a");
    assert_eq!(a_rows[0].1["clientid"], "cid-a");
    assert_eq!(a_rows[0].1["reason"], "normal");

    let b_rows = for_topic("evt/disc-b");
    assert_eq!(b_rows.len(), 1);
    assert_eq!(b_rows[0].0, "tenant-b");
    assert_eq!(b_rows[0].1["clientid"], "cid-b");
    assert_eq!(b_rows[0].1["reason"], "tcp_close");

    let g_rows = for_topic("evt/disc-global");
    assert_eq!(g_rows.len(), 2);
    assert!(g_rows.iter().all(|(t, _)| t == "default"));
    let mut g_cids: Vec<&str> = g_rows
        .iter()
        .map(|(_, v)| v["clientid"].as_str().unwrap())
        .collect();
    g_cids.sort();
    assert_eq!(g_cids, vec!["cid-a", "cid-b"]);
}

#[test]
fn test_event_queue_fairness_and_per_tenant_cap() {
    let mut q = PerTenantEventQueue::default();
    let topic = Topic::new("$events/client_disconnected").unwrap();
    let mut dropped_a = 0usize;
    for i in 0..(EVENT_QUEUE_PER_TENANT_CAP + 50) {
        let mut ev = StreamEvent::new(topic.clone(), Bytes::from(format!("{{\"i\":{i}}}")));
        ev.client_id = Some(format!("a-{i}"));
        if !q.try_push("tenant-a", ev) {
            dropped_a += 1;
        }
    }
    assert_eq!(
        dropped_a, 50,
        "tenant-a excess events must be dropped at cap"
    );

    for i in 0..2 {
        let mut ev = StreamEvent::new(topic.clone(), Bytes::from(format!("{{\"i\":{i}}}")));
        ev.client_id = Some(format!("b-{i}"));
        assert!(
            q.try_push("tenant-b", ev),
            "tenant-b must not be starved by tenant-a"
        );
    }

    // Round-robin: first dequeue tenant-a, second dequeue tenant-b.
    let first = q.try_dequeue().unwrap();
    let second = q.try_dequeue().unwrap();
    assert_eq!(first.tenant.as_deref(), Some("tenant-a"));
    assert_eq!(second.tenant.as_deref(), Some("tenant-b"));
    assert_eq!(second.client_id.as_deref(), Some("b-0"));
}

#[tokio::test]
async fn test_foreach_preserves_all_reserved_do_field_names() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sql = r#"FOREACH payload.list DO item.id AS id, item.clientid AS clientid, item.username AS username, item.topic AS topic, item.qos AS qos, item.payload AS payload, item.peerhost AS peerhost FROM "l/a""#;
    engine
        .create_rule(
            "foreach-reserved".to_string(),
            TopicFilter::new("l/a").unwrap(),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/foreach").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();

    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let sender = IngressSenderMeta {
        clientid: Some("sender-cid".to_string()),
        username: Some("sender-user".to_string()),
        id: Some("sender-msg-id".to_string()),
        peerhost: Some("192.0.2.1".to_string()),
    };
    let payload = serde_json::json!({
        "list": [{
            "id": "item-1",
            "clientid": "item-cid",
            "username": "item-user",
            "topic": "item/topic",
            "qos": 2,
            "payload": "item-body",
            "peerhost": "198.51.100.7"
        }]
    });
    engine
        .dispatch_ingress_message_with_sender(
            "default",
            &Topic::new("l/a").unwrap(),
            &Bytes::from(serde_json::to_vec(&payload).unwrap()),
            QoS::AtLeastOnce,
            false,
            &sender,
            &sink_obj,
        )
        .await;

    let rows = published_json(&sink);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "item-1");
    assert_eq!(rows[0]["clientid"], "item-cid");
    assert_eq!(rows[0]["username"], "item-user");
    assert_eq!(rows[0]["topic"], "item/topic");
    assert_eq!(rows[0]["qos"], 2);
    assert_eq!(rows[0]["payload"], "item-body");
    assert_eq!(rows[0]["peerhost"], "198.51.100.7");
}

#[tokio::test]
async fn test_foreach_without_do_still_strips_injected_sender_metadata() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sql = r#"FOREACH payload.list FROM "l/b""#;
    engine
        .create_rule(
            "foreach-no-do".to_string(),
            TopicFilter::new("l/b").unwrap(),
            Some(sql.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/foreach-no-do").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();

    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let sender = IngressSenderMeta {
        clientid: Some("sender-cid".to_string()),
        username: Some("sender-user".to_string()),
        id: Some("sender-msg-id".to_string()),
        peerhost: Some("192.0.2.1".to_string()),
    };
    let payload = serde_json::json!({
        "list": [{"t": 20}]
    });
    engine
        .dispatch_ingress_message_with_sender(
            "default",
            &Topic::new("l/b").unwrap(),
            &Bytes::from(serde_json::to_vec(&payload).unwrap()),
            QoS::AtMostOnce,
            false,
            &sender,
            &sink_obj,
        )
        .await;

    let rows = published_json(&sink);
    assert_eq!(rows.len(), 1);
    let obj = rows[0].as_object().unwrap();
    for key in ["clientid", "username", "id", "peerhost"] {
        assert!(
            !obj.contains_key(key),
            "expected {key} stripped when DO is omitted"
        );
    }
}

#[test]
fn test_doc_examples_match_broker_behavior() {
    let empty = serde_json::json!({});
    let eval = |expr: &str| -> serde_json::Value {
        let sql = format!(r#"SELECT {expr} AS r FROM "t/a""#);
        let (matched, row) =
            try_evaluate(Some(&sql), Some("t/a"), "t/a", &empty).expect("doc example evaluates");
        assert!(matched, "doc example did not match: {expr}");
        row.unwrap()["r"].clone()
    };

    assert_eq!(eval("substr('abcdef', 1, 3)"), serde_json::json!("bcd"));
    assert_eq!(eval("substring('abcdef', 1, 3)"), serde_json::json!("abc"));
    assert_eq!(eval("array_position([1, 2], 2)"), serde_json::json!(1));
    assert_eq!(
        eval("array_last_position([1, 2, 1], 1)"),
        serde_json::json!(2)
    );
    assert_eq!(
        eval("date_parse('2024-01-02', '%Y-%m-%d')"),
        serde_json::json!(1_704_153_600_000_i64)
    );
    assert_eq!(eval("meta('id')"), serde_json::Value::Null);
    assert_eq!(eval("mqtt('topic')"), serde_json::Value::Null);
    assert_eq!(
        eval("decompress('eJxLTEoGAAJNASc=', 'zlib')"),
        serde_json::json!("abc")
    );

    // Ensure docs/rules/functions.md has no duplicate `substr` entry and
    // docs/cloud/integration/sql-rules-and-live-tester.md matches every fixed row.
    let functions_md = include_str!("../../../../docs/rules/functions.md");
    let substr_rows = functions_md
        .lines()
        .filter(|line| line.starts_with("| `substr` |"))
        .count();
    assert_eq!(
        substr_rows, 1,
        "docs/rules/functions.md must list substr once"
    );
    let cloud_md = include_str!("../../../../docs/cloud/integration/sql-rules-and-live-tester.md");
    for expected in [
        "substr('abcdef', 1, 3)",
        "substring('abcdef', 1, 3)",
        "array_position([1, 2], 2)",
        "array_last_position([1, 2, 1], 1)",
        "date_parse('2024-01-02', '%Y-%m-%d')",
        "decompress('eJxLTEoGAAJNASc=', 'zlib')",
        "9,999 state keys per rule, 1 MiB per rule, 8 MiB per tenant, and 64 MiB for the broker",
    ] {
        assert!(
            cloud_md.contains(expected),
            "cloud SQL docs missing synced entry: {expected}"
        );
    }
}

#[tokio::test]
async fn test_stateful_budget_enforced_on_repeated_eval_errors_std_and_raw() {
    let big = "x".repeat(256 * 1024); // 256 KiB per message -> trips 1 MiB rule cap in ~5 msgs

    // (a) Standard-dialect path (`std_eval::eval_std_select`):
    // `acc_collect(v)` grows state before `upper(1)` sets `stdlib::current_eval_failed()`.
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let std_rule = engine
        .create_rule(
            "err-cap-std".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_collect(v) AS r, upper(1) AS bad FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/err-std").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let topic = Topic::new("sensors/s1").unwrap();
    for i in 0..8 {
        let p = serde_json::to_vec(&serde_json::json!({"v": format!("{i}:{big}")})).unwrap();
        engine
            .dispatch_ingress(&topic, &Bytes::from(p), QoS::AtMostOnce, &sink_obj)
            .await;
    }
    let std_state = engine
        .get_rule(&std_rule.id)
        .unwrap()
        .analytic_state
        .unwrap();
    {
        let guard = std_state.lock();
        assert!(
            guard
                .cap_error
                .as_deref()
                .is_some_and(|e| e.contains("memory cap")),
            "std_eval must latch memory cap even when eval errors: {:?}",
            guard.cap_error
        );
        assert!(
            guard.inner.state.read().is_empty(),
            "std_eval must clear state when cap trips on error path"
        );
    }
    assert!(
        engine
            .get_rule(&std_rule.id)
            .unwrap()
            .exception_cnt
            .load(Ordering::Relaxed)
            >= 8
    );

    // (b) Raw-record path (`apply_sql`, no FROM clause / empty std_sources):
    let engine2 = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let raw_rule = engine2
        .create_rule(
            "err-cap-raw".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some("SELECT acc_collect(v) AS r, upper(1) AS bad FROM sensors".to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/err-raw").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    for i in 0..8 {
        let p = serde_json::to_vec(&serde_json::json!({"v": format!("{i}:{big}")})).unwrap();
        engine2
            .dispatch_ingress(&topic, &Bytes::from(p), QoS::AtMostOnce, &sink_obj)
            .await;
    }
    let raw_state = engine2
        .get_rule(&raw_rule.id)
        .unwrap()
        .analytic_state
        .unwrap();
    {
        let guard = raw_state.lock();
        assert!(
            guard
                .cap_error
                .as_deref()
                .is_some_and(|e| e.contains("memory cap")),
            "apply_sql must latch memory cap even when eval errors: {:?}",
            guard.cap_error
        );
        assert!(
            guard.inner.state.read().is_empty(),
            "apply_sql must clear state when cap trips on error path"
        );
    }
    assert!(
        engine2
            .get_rule(&raw_rule.id)
            .unwrap()
            .exception_cnt
            .load(Ordering::Relaxed)
            >= 8
    );
}

#[tokio::test]
async fn test_stateful_key_cap_catches_overflow_through_real_sql() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let rule = engine
        .create_rule(
            "key-cap-sql".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_sum(v) OVER (PARTITION BY k) AS s FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/kcap").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let topic = Topic::new("sensors/s1").unwrap();

    // Emit 10,000 distinct partition keys through real SQL evaluation.
    // MAX_STATE_KEYS is 9,999 so the 10,000th key is caught before
    // rekuiper-sql's insert_bounded(10,000) silently evicts an older key.
    for i in 0..=std_eval::MAX_STATE_KEYS {
        let p = format!(r#"{{"k":"p{i}","v":1}}"#);
        engine
            .dispatch_ingress(&topic, &Bytes::from(p), QoS::AtMostOnce, &sink_obj)
            .await;
    }

    let state = engine.get_rule(&rule.id).unwrap().analytic_state.unwrap();
    let guard = state.lock();
    assert!(
        guard
            .cap_error
            .as_deref()
            .is_some_and(|e| e.contains("key cap") || e.contains("memory cap")),
        "expected cap latch via real SQL, got: {:?}",
        guard.cap_error
    );
    assert!(guard.inner.state.read().is_empty());
    assert!(
        engine
            .get_rule(&rule.id)
            .unwrap()
            .exception_cnt
            .load(Ordering::Relaxed)
            >= 1
    );
}

#[tokio::test]
async fn test_stateful_broker_memory_cap_small_rule_survives_and_large_recovers() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let topic = Topic::new("sensors/s1").unwrap();
    // Fill broker above (64 MiB - payload.len()) using 8 full tenants (8x8x950 KiB)
    // plus a 9th tenant with 6 rules so the next message in tenant `tb-9` is guaranteed
    // to exceed MAX_BROKER_STATE_BYTES (64 MiB) without hitting tb-9's 8 MiB tenant cap.
    let big = "x".repeat(950 * 1024);
    let payload = Bytes::from(serde_json::to_vec(&serde_json::json!({"v": big})).unwrap());
    let mut created: Vec<(String, String)> = Vec::new();
    for t in 0..9 {
        let tenant = format!("tb-{t}");
        let rules_in_tenant = if t < 8 { 8 } else { 6 };
        for r in 0..rules_in_tenant {
            let rule = engine
                .create_rule_in_tenant(
                    tenant.clone(),
                    format!("tb-{t}-r-{r}"),
                    TopicFilter::new("sensors/+").unwrap(),
                    Some(r#"SELECT acc_collect(v) AS r FROM "sensors/+""#.to_string()),
                    true,
                    vec![RuleAction::Republish {
                        topic: Topic::new("out/bcap").unwrap(),
                        qos: QoS::AtMostOnce,
                    }],
                )
                .unwrap();
            created.push((tenant.clone(), rule.id));
        }
        engine
            .dispatch_ingress_in_tenant(&tenant, &topic, &payload, QoS::AtMostOnce, &sink_obj)
            .await;
    }

    assert!(
        engine.stateful_global_bytes() + payload.len() > std_eval::MAX_BROKER_STATE_BYTES,
        "filler tenants must push broker global bytes + next payload past 64 MiB (current={})",
        engine.stateful_global_bytes()
    );

    // Tenant `tb-9` creates a large rule (hits broker cap) + small rule (<= 64 KiB).
    let large_9 = engine
        .create_rule_in_tenant(
            "tb-9".to_string(),
            "tb-9-large".to_string(),
            TopicFilter::new("sensors/+").unwrap(),
            Some(r#"SELECT acc_collect(v) AS r FROM "sensors/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/bcap9").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    let small_9 = engine
        .create_rule_in_tenant(
            "tb-9".to_string(),
            "tb-9-small".to_string(),
            TopicFilter::new("small/+").unwrap(),
            Some(r#"SELECT acc_sum(v) AS r FROM "small/+""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/small9").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();

    // Large rule in tenant 9 hits broker cap without permanently latching.
    engine
        .dispatch_ingress_in_tenant("tb-9", &topic, &payload, QoS::AtMostOnce, &sink_obj)
        .await;
    assert!(
        large_9.exception_cnt.load(Ordering::Relaxed) >= 1,
        "large_9 must report an exception when broker cap is exceeded"
    );
    assert!(
        large_9
            .analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .cap_error
            .is_none(),
        "broker pressure must not permanently latch large_9"
    );
    assert!(engine.stateful_global_bytes() <= std_eval::MAX_BROKER_STATE_BYTES);

    // Small rule continues working uninterrupted even after the broker cap was hit.
    let small_topic = Topic::new("small/s1").unwrap();
    engine
        .dispatch_ingress_in_tenant(
            "tb-9",
            &small_topic,
            &Bytes::from_static(br#"{"v":11}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    engine
        .dispatch_ingress_in_tenant(
            "tb-9",
            &small_topic,
            &Bytes::from_static(br#"{"v":19}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    let small_vals: Vec<i64> = sink
        .published
        .lock()
        .unwrap()
        .iter()
        .filter(|(t, _, _, _)| t.as_str() == "out/small9")
        .map(|(_, p, _, _)| {
            serde_json::from_slice::<serde_json::Value>(p).unwrap()["r"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(small_vals, vec![11, 30]);

    // Free all filler tenants; large_9 recovers automatically.
    let passed_before = large_9.passed_cnt.load(Ordering::Relaxed);
    for (_, id) in created {
        assert!(engine.remove_rule(&id).unwrap());
    }
    engine
        .dispatch_ingress_in_tenant(
            "tb-9",
            &topic,
            &Bytes::from_static(br#"{"v":"ok"}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(
        large_9.passed_cnt.load(Ordering::Relaxed) > passed_before,
        "large_9 passed_cnt must increase after broker memory is freed"
    );

    let l9 = large_9.id.clone();
    let s9 = small_9.id.clone();
    drop(large_9);
    drop(small_9);
    assert!(engine.remove_rule(&l9).unwrap());
    assert!(engine.remove_rule(&s9).unwrap());
    assert_eq!(engine.stateful_global_bytes(), 0);
}

#[tokio::test]
async fn test_stateful_replace_rule_resets_cap_error() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let filter = TopicFilter::new("cap/r").unwrap();
    let sql = Some(r#"SELECT acc_collect(v) AS r FROM "cap/r""#.to_string());
    let actions = vec![RuleAction::Republish {
        topic: Topic::new("out/cap-reset").unwrap(),
        qos: QoS::AtMostOnce,
    }];
    let rule = engine
        .create_rule(
            "cap-reset".to_string(),
            filter.clone(),
            sql.clone(),
            true,
            actions.clone(),
        )
        .unwrap();

    // Exceed the 1 MiB per-rule cap so cap_error latches permanently.
    let huge = "z".repeat(1200 * 1024);
    let topic = Topic::new("cap/r").unwrap();
    let payload = Bytes::from(serde_json::to_vec(&serde_json::json!({"v": huge})).unwrap());
    engine
        .dispatch_ingress(&topic, &payload, QoS::AtMostOnce, &sink_obj)
        .await;
    assert!(
        rule.analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .cap_error
            .is_some(),
        "per-rule cap must latch cap_error"
    );
    let passed_before = rule.passed_cnt.load(Ordering::Relaxed);

    // Replace rule with identical sql_query and topic_filter: must clear cap_error.
    let replaced = engine
        .replace_rule(
            &rule.id,
            "cap-reset".to_string(),
            String::new(),
            serde_json::json!({}),
            filter,
            sql,
            true,
            actions,
        )
        .unwrap()
        .unwrap();
    assert!(
        replaced
            .analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .cap_error
            .is_none(),
        "replace_rule must reset capped state even with identical sql and topic_filter"
    );
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"v":"ok"}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(
        replaced.passed_cnt.load(Ordering::Relaxed) > passed_before,
        "rule must resume passing after replace_rule clears cap_error"
    );
}

#[tokio::test]
async fn test_event_drain_refreshes_action_disabled_snapshot_between_events() {
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let conn_mgr = engine.connectors();
    let sent_b = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    struct CountingConnector {
        sent: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl broker_connectors::Sink for CountingConnector {
        async fn send(
            &self,
            _topic: &Topic,
            _payload: &Bytes,
            _qos: QoS,
        ) -> broker_connectors::Result<()> {
            self.sent.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn kind(&self) -> &'static str {
            "counting"
        }
    }

    struct BlockingFirstSink {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl BrokerSink for BlockingFirstSink {
        async fn publish(
            &self,
            _topic: Topic,
            _payload: Bytes,
            _qos: QoS,
            _retain: bool,
        ) -> Result<(), RuleEngineError> {
            Ok(())
        }

        async fn publish_in_tenant(
            &self,
            tenant: &str,
            _topic: Topic,
            _payload: Bytes,
            _qos: QoS,
            _retain: bool,
        ) -> Result<(), RuleEngineError> {
            if tenant == "t-block" {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(())
        }
    }

    conn_mgr.register(
        "action-b".to_string(),
        Arc::new(CountingConnector {
            sent: sent_b.clone(),
        }),
    );
    conn_mgr.set_tenant("action-b", "t-b");

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let sink: Arc<dyn BrokerSink> = Arc::new(BlockingFirstSink {
        entered: entered.clone(),
        release: release.clone(),
    });
    engine.set_broker_sink(sink);
    engine.start_event_drain_task();

    let evt_filter = TopicFilter::new("$events/client_disconnected").unwrap();
    let sql = Some(r#"SELECT clientid FROM "$events/client_disconnected""#.to_string());
    engine
        .create_rule_in_tenant(
            "t-block".to_string(),
            "block-a".to_string(),
            evt_filter.clone(),
            sql.clone(),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("evt/a").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    engine
        .create_rule_in_tenant(
            "t-b".to_string(),
            "rule-b".to_string(),
            evt_filter,
            sql,
            true,
            vec![RuleAction::ForwardConnector {
                connector_id: "action-b".to_string(),
            }],
        )
        .unwrap();

    // Case 1: Block event 1 in t-block, disable action-b, then fire event for t-b.
    engine.fire_client_disconnected_in_tenant(
        "t-block",
        ClientDisconnectedEvent {
            client_id: "a-1".to_string(),
            username: None,
            peerhost: None,
            reason: "normal".to_string(),
            disconnect_code: None,
        },
    );
    tokio::time::timeout(std::time::Duration::from_secs(1), entered.notified())
        .await
        .expect("event 1 entered blocking sink");

    engine.set_action_enabled("action-b", false);
    engine.fire_client_disconnected_in_tenant(
        "t-b",
        ClientDisconnectedEvent {
            client_id: "b-disabled".to_string(),
            username: None,
            peerhost: None,
            reason: "normal".to_string(),
            disconnect_code: None,
        },
    );
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    assert_eq!(
        sent_b.load(Ordering::Relaxed),
        0,
        "disabled action-b must not receive send while event 1 is blocked"
    );

    // Case 2: Re-enable action-b while event 1 is still blocked, then fire event for t-b.
    engine.set_action_enabled("action-b", true);
    engine.fire_client_disconnected_in_tenant(
        "t-b",
        ClientDisconnectedEvent {
            client_id: "b-enabled".to_string(),
            username: None,
            peerhost: None,
            reason: "normal".to_string(),
            disconnect_code: None,
        },
    );
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    while sent_b.load(Ordering::Relaxed) < 1 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        sent_b.load(Ordering::Relaxed),
        1,
        "re-enabled action-b must receive send once enabled"
    );
    release.notify_one();
}

#[tokio::test]
async fn test_stateful_derived_arg_enforces_memory_cap_immediately() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let rule = engine
        .create_rule(
            "derived-pad".to_string(),
            TopicFilter::new("input").unwrap(),
            Some(r#"SELECT acc_collect(pad(v, width)) AS history FROM "input""#.to_string()),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/derived").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    assert!(
        rule.analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg,
        "pad(v, width) inside acc_collect must set has_derived_stateful_arg"
    );
    let rule_json = serde_json::to_value(&rule).expect("rule serializes");
    assert!(
        rule_json.get("has_derived_stateful_arg").is_none(),
        "internal flag has_derived_stateful_arg must not leak into Rule JSON"
    );

    let topic = Topic::new("input").unwrap();
    // Small seed message so tracked_bytes > 0 before the large derived values arrive.
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"v":"a","width":4}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(rule
        .analytic_state
        .as_ref()
        .unwrap()
        .lock()
        .cap_error
        .is_none());

    // Send 4 tiny JSON messages whose derived pad(...) output exceeds 1 MiB each.
    // Exact recount must run on every message and latch cap_error immediately
    // (well before the 64-message amortized reconcile interval).
    for _ in 0..4 {
        engine
            .dispatch_ingress(
                &topic,
                &Bytes::from_static(br#"{"v":"a","width":1048576}"#),
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
    }

    assert!(
        rule.analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .cap_error
            .is_some(),
        "derived accumulator argument must trip the 1 MiB cap immediately"
    );
    assert_eq!(engine.stateful_global_bytes(), 0);
    assert_eq!(engine.stateful_tenant_bytes("default"), 0);
    assert!(rule.exception_cnt.load(Ordering::Relaxed) >= 1);

    // Confirm plain column arguments keep has_derived_stateful_arg = false.
    let plain = engine
        .create_rule(
            "plain-collect".to_string(),
            TopicFilter::new("plain").unwrap(),
            Some(r#"SELECT acc_collect(v) AS history FROM "plain""#.to_string()),
            true,
            vec![],
        )
        .unwrap();
    assert!(
        !plain
            .analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg
    );
}

#[tokio::test]
async fn test_stateful_safe_arithmetic_keeps_fast_path() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let lag_rule = engine
        .create_rule(
            "lag-arith".to_string(),
            TopicFilter::new("t/lag").unwrap(),
            Some(
                r#"SELECT lag(value / 10) OVER (PARTITION BY device) AS prev FROM "t/lag""#
                    .to_string(),
            ),
            true,
            vec![],
        )
        .unwrap();
    assert!(
        !lag_rule
            .analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg,
        "lag(value / 10) OVER (PARTITION BY device) must keep fast path"
    );

    let avg_rule = engine
        .create_rule(
            "avg-arith".to_string(),
            TopicFilter::new("t/avg").unwrap(),
            Some(r#"SELECT acc_avg(temp * 1.8 - 32) AS c FROM "t/avg""#.to_string()),
            true,
            vec![],
        )
        .unwrap();
    assert!(
        !avg_rule
            .analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg,
        "acc_avg(temp * 1.8 - 32) must keep fast path"
    );

    let add_rule = engine
        .create_rule(
            "add-non-trivial".to_string(),
            TopicFilter::new("t/add").unwrap(),
            Some(r#"SELECT acc_sum(a + b) AS s FROM "t/add""#.to_string()),
            true,
            vec![],
        )
        .unwrap();
    assert!(
        add_rule
            .analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg,
        "acc_sum(a + b) must remain non-trivial (Add can concat strings)"
    );

    let pad_rule = engine
        .create_rule(
            "pad-derived".to_string(),
            TopicFilter::new("t/pad").unwrap(),
            Some(r#"SELECT acc_collect(pad(v, width)) AS h FROM "t/pad""#.to_string()),
            true,
            vec![],
        )
        .unwrap();
    assert!(
        pad_rule
            .analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg,
        "pad(v, width) must force full recount"
    );
}

#[tokio::test]
async fn test_stateful_large_literal_enforces_memory_cap_immediately() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let big_lit = "a".repeat(32 * 1024);
    let sql = format!(r#"SELECT acc_collect('{big_lit}') AS history FROM "input""#);
    let rule = engine
        .create_rule(
            "large-lit".to_string(),
            TopicFilter::new("input").unwrap(),
            Some(sql),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/lit").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    assert!(
        rule.analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg,
        "32 KiB string literal must force exact byte recount on every message"
    );

    let topic = Topic::new("input").unwrap();
    for _ in 0..40 {
        engine
            .dispatch_ingress(
                &topic,
                &Bytes::from_static(br#"{"v":1}"#),
                QoS::AtMostOnce,
                &sink_obj,
            )
            .await;
    }

    assert!(
        rule.analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .cap_error
            .is_some(),
        "repeated 32 KiB literal accumulation must trip the 1 MiB cap before 64 messages"
    );
    assert_eq!(engine.stateful_global_bytes(), 0);
    assert_eq!(engine.stateful_tenant_bytes("default"), 0);
    assert!(rule.exception_cnt.load(Ordering::Relaxed) >= 1);
}

#[tokio::test]
async fn test_stateful_over_derived_partition_key_enforces_memory_cap_immediately() {
    let engine = RuleEngine::new(16, BackpressurePolicy::DropOldest);
    let sink = Arc::new(RecordingSink::default());
    let sink_obj: Arc<dyn BrokerSink> = sink.clone();
    let rule = engine
        .create_rule(
            "over-derived-part".to_string(),
            TopicFilter::new("input").unwrap(),
            Some(
                r#"SELECT acc_count(k) OVER (PARTITION BY pad(k, width)) AS n FROM "input""#
                    .to_string(),
            ),
            true,
            vec![RuleAction::Republish {
                topic: Topic::new("out/over").unwrap(),
                qos: QoS::AtMostOnce,
            }],
        )
        .unwrap();
    assert!(
        rule.analytic_state
            .as_ref()
            .unwrap()
            .lock()
            .has_derived_stateful_arg,
        "OVER (PARTITION BY pad(k, width)) must force exact byte recount on every message"
    );

    let topic = Topic::new("input").unwrap();
    // Small seed so tracked_bytes > 0 before the large padded partition keys arrive.
    engine
        .dispatch_ingress(
            &topic,
            &Bytes::from_static(br#"{"k":"0","width":4}"#),
            QoS::AtMostOnce,
            &sink_obj,
        )
        .await;
    assert!(rule
        .analytic_state
        .as_ref()
        .unwrap()
        .lock()
        .cap_error
        .is_none());

    for i in 1..=9 {
        let payload = Bytes::from(
            serde_json::to_vec(&serde_json::json!({"k": format!("k{i}"), "width": 1048576}))
                .unwrap(),
        );
        engine
            .dispatch_ingress(&topic, &payload, QoS::AtMostOnce, &sink_obj)
            .await;
    }

    let (state_keys, tracked, cap_err) = {
        let st = rule.analytic_state.as_ref().unwrap().lock();
        let keys = st.inner.state.read().len();
        (keys, st.tracked_bytes, st.cap_error.clone())
    };
    assert!(
        cap_err.is_some(),
        "derived OVER PARTITION BY keys must trip the 1 MiB cap immediately (keys={state_keys}, tracked={tracked}, passed={}, exc={})",
        rule.passed_cnt.load(Ordering::Relaxed),
        rule.exception_cnt.load(Ordering::Relaxed),
    );
    assert_eq!(engine.stateful_global_bytes(), 0);
    assert_eq!(engine.stateful_tenant_bytes("default"), 0);
    assert!(rule.exception_cnt.load(Ordering::Relaxed) >= 1);
}
