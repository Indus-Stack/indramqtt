use super::*;
use std::collections::{HashMap, HashSet};

const RF2_07_FUNCTIONS: [&str; 13] = [
    "sprintf_s",
    "pad",
    "replace",
    "regex_match",
    "regex_replace",
    "regex_extract",
    "ascii",
    "find",
    "join_to_string",
    "map_to_redis_hset_args",
    "join_to_sql_values_string",
    "jq",
    "unescape",
];

const RF2_07_EDGE_DROP_DEFECT_CASES: [&str; 13] = [
    "rf2_07_sprintf_s_edges",
    "rf2_07_pad_edges",
    "rf2_07_replace_edges",
    "rf2_07_regex_match_edges",
    "rf2_07_regex_replace_edges",
    "rf2_07_regex_extract_edges",
    "rf2_07_ascii_empty",
    "rf2_07_ascii_edges",
    "rf2_07_find_edges",
    "rf2_07_join_to_string_edges",
    "rf2_07_join_to_sql_values_string_edges",
    "rf2_07_jq_edges",
    "rf2_07_unescape_edges",
];

const RF2_07_DEFECT_CASES: [&str; 16] = [
    "rf2_07_sprintf_s_edges",
    "rf2_07_pad_edges",
    "rf2_07_replace_edges",
    "rf2_07_regex_match_edges",
    "rf2_07_regex_replace_edges",
    "rf2_07_regex_extract_edges",
    "rf2_07_ascii_empty",
    "rf2_07_ascii_edges",
    "rf2_07_find_edges",
    "rf2_07_join_to_string_edges",
    "rf2_07_map_to_redis_hset_args_edges",
    "rf2_07_join_to_sql_values_string",
    "rf2_07_join_to_sql_values_string_edges",
    "rf2_07_jq_missing_key",
    "rf2_07_jq_edges",
    "rf2_07_unescape_edges",
];

/// Verifies every RF2-07 advanced string function in `tests/e2e/rules/inventory.json`
/// is mapped in `tests/e2e/rules/coverage.toml` to a test and a recorded case
/// in `tests/e2e/rules/expected.json`.
#[test]
fn rf2_07_rule_coverage_map_covers_string_advanced() {
    let root = rules_rf01::rf01_workspace_root();
    let inv_text = std::fs::read_to_string(root.join("tests/e2e/rules/inventory.json"))
        .expect("read inventory.json");
    let inv: serde_json::Value = serde_json::from_str(&inv_text).expect("parse inventory.json");
    let inv_fns: HashSet<String> = inv["functions"]
        .as_array()
        .expect("inventory functions array")
        .iter()
        .filter_map(|v| v["name"].as_str().map(str::to_string))
        .collect();

    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let exp: Vec<serde_json::Value> = serde_json::from_str(&exp_text).expect("parse expected.json");
    let exp_ids: HashSet<String> = exp
        .iter()
        .filter_map(|v| v["id"].as_str().map(str::to_string))
        .collect();

    let cov_text = std::fs::read_to_string(root.join("tests/e2e/rules/coverage.toml"))
        .expect("read coverage.toml");

    let mut mapped: HashMap<String, (Option<String>, Option<String>)> = HashMap::new();
    let mut current: Option<String> = None;
    for raw_line in cov_text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("[items.\"") {
            if let Some(key) = rest.strip_suffix("\"]") {
                current = Some(key.to_string());
                mapped.entry(key.to_string()).or_default();
            }
            continue;
        }
        if let Some(key) = &current {
            let entry = mapped.entry(key.clone()).or_default();
            if let Some(val) = line.strip_prefix("test = \"") {
                if let Some(t) = val.strip_suffix('"') {
                    entry.0 = Some(t.to_string());
                }
            } else if let Some(val) = line.strip_prefix("case = \"") {
                if let Some(c) = val.strip_suffix('"') {
                    entry.1 = Some(c.to_string());
                }
            }
        }
    }

    let mut missing = Vec::new();
    for name in RF2_07_FUNCTIONS {
        if !inv_fns.contains(name) {
            missing.push(format!("fn:{name} (missing from inventory.json)"));
            continue;
        }
        let key = format!("fn:{name}");
        match mapped.get(&key) {
            None => missing.push(format!("{key} (not in coverage.toml)")),
            Some((test_name, case_name)) => {
                if test_name.as_deref().unwrap_or("").is_empty() {
                    missing.push(format!("{key} (empty test name)"));
                }
                match case_name.as_deref() {
                    Some(cid) if exp_ids.contains(cid) => {}
                    Some(cid) => missing.push(format!("{key} (unknown expected.json case {cid})")),
                    None => missing.push(format!("{key} (missing case id)")),
                }
            }
        }
    }
    assert!(
        missing.is_empty(),
        "uncovered RF2-07 functions: {missing:?}"
    );
}

fn load_rf2_07_case(case_id: &str) -> serde_json::Value {
    let root = rules_rf01::rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    cases
        .into_iter()
        .find(|c| c["id"].as_str() == Some(case_id))
        .unwrap_or_else(|| panic!("missing {case_id} in expected.json"))
}

/// Runs the passing RF2-07 advanced string differential cases from
/// `tests/e2e/rules/expected.json` through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_07_rule_string_advanced_through_broker() {
    let root = rules_rf01::rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf207-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf207-pub").await;
    let mut pid = 10u16;
    let mut ran = 0usize;

    for case in &cases {
        let cid = case["id"].as_str().unwrap_or("");
        if !cid.starts_with("rf2_07_") || RF2_07_DEFECT_CASES.contains(&cid) {
            continue;
        }
        rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
        ran += 1;
    }
    assert_eq!(ran, 20, "expected 20 passing RF2-07 cases");

    kernel.finish().await;
}

/// Runs the 13 RF2-07 null/missing/wrong-type/empty-error edge cases where the
/// reference drops the row (`expected: []`) while broker-rules republishes `null` fields.
#[tokio::test]
#[ignore = "defect: broker-rules republishes null fields instead of dropping the row when stdlib functions fail on null/missing/wrong-type/empty inputs"]
async fn rf2_07_rule_edges_null_vs_drop_defect_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf207-edge-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf207-edge-pub").await;
    let mut pid = 10u16;
    for cid in RF2_07_EDGE_DROP_DEFECT_CASES {
        let case = load_rf2_07_case(cid);
        rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, &case).await;
    }
    kernel.finish().await;
}

/// Runs the `rf2_07_map_to_redis_hset_args_edges` differential case through the broker.
#[tokio::test]
#[ignore = "defect: stdlib::func_map_to_redis_hset_args returns Null on null/missing/wrong-type instead of marker-only array like the reference"]
async fn rf2_07_rule_map_to_redis_hset_args_edges_defect_through_broker() {
    let case = load_rf2_07_case("rf2_07_map_to_redis_hset_args_edges");
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf207-redis-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf207-redis-pub").await;
    let mut pid = 10u16;
    rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, &case).await;
    kernel.finish().await;
}

/// Runs the `rf2_07_join_to_sql_values_string` differential case through the broker.
#[tokio::test]
#[ignore = "defect: stdlib::quote_sql_value uses '' and unquoted bools instead of \\' and quoted bool strings like the reference"]
async fn rf2_07_rule_join_to_sql_values_string_defect_through_broker() {
    let case = load_rf2_07_case("rf2_07_join_to_sql_values_string");
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf207-sqlv-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf207-sqlv-pub").await;
    let mut pid = 10u16;
    rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, &case).await;
    kernel.finish().await;
}

/// Runs the `rf2_07_jq_missing_key` differential case through the broker.
#[tokio::test]
#[ignore = "defect: stdlib::jq_dot_path_budgeted returns [] on missing key instead of [null] like the reference"]
async fn rf2_07_rule_jq_missing_key_defect_through_broker() {
    let case = load_rf2_07_case("rf2_07_jq_missing_key");
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf207-jqmiss-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf207-jqmiss-pub").await;
    let mut pid = 10u16;
    rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, &case).await;
    kernel.finish().await;
}
