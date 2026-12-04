use super::*;
use std::collections::{HashMap, HashSet};

const RF2_05_FUNCTIONS: [&str; 12] = [
    "is_null",
    "is_null_var",
    "is_not_null",
    "is_not_null_var",
    "is_str",
    "is_bool",
    "is_int",
    "is_float",
    "is_num",
    "is_map",
    "is_array",
    "is_empty",
];

const RF2_05_DEFECT_CASES: [&str; 3] = [
    "rf2_05_is_null",
    "rf2_05_is_not_null",
    "rf2_05_is_empty_edges",
];

/// Verifies every RF2-05 type-check function in `tests/e2e/rules/inventory.json`
/// is mapped in `tests/e2e/rules/coverage.toml` to a test and a recorded case
/// in `tests/e2e/rules/expected.json`.
#[test]
fn rf2_05_rule_coverage_map_covers_type_checks() {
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
    for name in RF2_05_FUNCTIONS {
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
        "uncovered RF2-05 functions: {missing:?}"
    );
}

fn load_rf2_05_case(case_id: &str) -> serde_json::Value {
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

/// Runs the passing RF2-05 type-check differential cases from
/// `tests/e2e/rules/expected.json` through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_05_rule_type_checks_through_broker() {
    let root = rules_rf01::rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf205-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf205-pub").await;
    let mut pid = 10u16;
    let mut ran = 0usize;

    for case in &cases {
        let cid = case["id"].as_str().unwrap_or("");
        if !cid.starts_with("rf2_05_") || RF2_05_DEFECT_CASES.contains(&cid) {
            continue;
        }
        rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
        ran += 1;
    }
    assert_eq!(ran, 10, "expected 10 passing RF2-05 cases");

    kernel.finish().await;
}

/// Runs the `rf2_05_is_null` differential case through the broker.
#[tokio::test]
#[ignore = "defect: stdlib::func_is_null treats JSON null as missing/undefined (returns true instead of false)"]
async fn rf2_05_rule_type_checks_is_null_defect_through_broker() {
    let case = load_rf2_05_case("rf2_05_is_null");
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf205-isnull-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf205-isnull-pub").await;
    let mut pid = 10u16;
    rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, &case).await;
    kernel.finish().await;
}

/// Runs the `rf2_05_is_not_null` differential case through the broker.
#[tokio::test]
#[ignore = "defect: stdlib::func_is_not_null treats JSON null as missing/undefined (returns false instead of true)"]
async fn rf2_05_rule_type_checks_is_not_null_defect_through_broker() {
    let case = load_rf2_05_case("rf2_05_is_not_null");
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf205-isnotnull-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf205-isnotnull-pub").await;
    let mut pid = 10u16;
    rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, &case).await;
    kernel.finish().await;
}

/// Runs the `rf2_05_is_empty_edges` differential case through the broker.
#[tokio::test]
#[ignore = "defect: stdlib::func_is_empty accepts non-empty strings, null, numbers, and bools instead of failing evaluation like the reference"]
async fn rf2_05_rule_type_checks_is_empty_edges_defect_through_broker() {
    let case = load_rf2_05_case("rf2_05_is_empty_edges");
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf205-isempty-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf205-isempty-pub").await;
    let mut pid = 10u16;
    rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, &case).await;
    kernel.finish().await;
}
