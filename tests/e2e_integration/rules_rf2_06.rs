use super::*;
use std::collections::{HashMap, HashSet};

const RF2_06_FUNCTIONS: [&str; 12] = [
    "lower",
    "ltrim",
    "reverse",
    "rtrim",
    "rm_prefix",
    "strlen",
    "substr",
    "trim",
    "upper",
    "split",
    "concat",
    "tokens",
];

const RF2_06_CORE_CASES: [&str; 17] = [
    "rf2_06_lower",
    "rf2_06_ltrim",
    "rf2_06_reverse",
    "rf2_06_rtrim_1",
    "rf2_06_rtrim_2",
    "rf2_06_rm_prefix",
    "rf2_06_strlen",
    "rf2_06_substr_2",
    "rf2_06_substr_3",
    "rf2_06_trim",
    "rf2_06_upper",
    "rf2_06_split_2",
    "rf2_06_split_3",
    "rf2_06_concat_2",
    "rf2_06_concat_1",
    "rf2_06_tokens_2",
    "rf2_06_tokens_3",
];

const RF2_06_REVERSE_UNICODE_DEFECT: [&str; 1] = ["rf2_06_reverse_unicode"];

const RF2_06_SUBSTR_NEG_DEFECT: [&str; 3] = [
    "rf2_06_substr_2_neg",
    "rf2_06_substr_3_neg_start",
    "rf2_06_substr_3_neg_len",
];

const RF2_06_EMPTY_SEP_DEFECT: [&str; 2] =
    ["rf2_06_split_2_empty_sep", "rf2_06_tokens_2_empty_sep"];

const RF2_06_CONCAT_EDGES_DEFECT: [&str; 1] = ["rf2_06_concat_2_edges"];

const RF2_06_RM_PREFIX_WRONG_TYPE_DEFECT: [&str; 1] = ["rf2_06_rm_prefix_wrong_type"];

const RF2_06_NULL_MISSING_WRONG_TYPE_DEFECT: [&str; 18] = [
    "rf2_06_concat_1_null",
    "rf2_06_concat_1_missing",
    "rf2_06_concat_1_wrong_type",
    "rf2_06_lower_null",
    "rf2_06_lower_missing",
    "rf2_06_lower_wrong_type",
    "rf2_06_strlen_null",
    "rf2_06_strlen_missing",
    "rf2_06_strlen_wrong_type",
    "rf2_06_substr_2_null",
    "rf2_06_substr_2_wrong_type",
    "rf2_06_split_2_null",
    "rf2_06_split_2_wrong_type",
    "rf2_06_tokens_2_null",
    "rf2_06_tokens_2_wrong_type",
    "rf2_06_rm_prefix_null",
    "rf2_06_rtrim_2_null",
    "rf2_06_rtrim_2_wrong_type",
];

async fn run_rf2_06_case_list(ids: &[&str], client_prefix: &str) {
    let root = rules_rf01::rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, &format!("{client_prefix}-sub")).await;
    let mut pub_sock = mv00_connect(&kernel, &format!("{client_prefix}-pub")).await;
    let mut pid = 10u16;

    for id in ids {
        let case = cases
            .iter()
            .find(|c| c["id"].as_str() == Some(*id))
            .unwrap_or_else(|| panic!("missing expected.json case {id}"));
        rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
    }

    kernel.finish().await;
}

/// Verifies every RF2-06 string-basic function in `tests/e2e/rules/inventory.json`
/// is mapped in `tests/e2e/rules/coverage.toml` to a test and a recorded case
/// in `tests/e2e/rules/expected.json`, and all 43 RF2-06 cases exist.
#[test]
fn rf2_06_rule_coverage_map_covers_strings() {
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
    for name in RF2_06_FUNCTIONS {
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

    for cid in RF2_06_CORE_CASES
        .iter()
        .chain(RF2_06_REVERSE_UNICODE_DEFECT.iter())
        .chain(RF2_06_SUBSTR_NEG_DEFECT.iter())
        .chain(RF2_06_EMPTY_SEP_DEFECT.iter())
        .chain(RF2_06_CONCAT_EDGES_DEFECT.iter())
        .chain(RF2_06_RM_PREFIX_WRONG_TYPE_DEFECT.iter())
        .chain(RF2_06_NULL_MISSING_WRONG_TYPE_DEFECT.iter())
    {
        if !exp_ids.contains(*cid) {
            missing.push(format!("expected.json missing case {cid}"));
        }
    }

    assert!(
        missing.is_empty(),
        "uncovered RF2-06 string items: {missing:?}"
    );
}

/// Runs all 17 core RF2-06 string-basic differential cases (normal, Unicode,
/// empty, and valid boundary inputs) through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_06_rule_strings_through_broker() {
    run_rf2_06_case_list(&RF2_06_CORE_CASES, "rf2-06-core").await;
}

/// Differential defect: the reference reverses UTF-8 bytes (failing JSON encoding
/// on 4-byte emoji), whereas our broker reverses Unicode scalar values (`b🌍a`).
#[tokio::test]
#[ignore = "defect: reference reverses raw bytes and drops 4-byte Unicode while ours reverses chars"]
async fn rf2_06_rule_reverse_unicode_defect_through_broker() {
    run_rf2_06_case_list(&RF2_06_REVERSE_UNICODE_DEFECT, "rf2-06-revu").await;
}

/// Differential defect: the reference fails rule evaluation on negative `substr`
/// start/len, whereas `func_substr` treats negative `start` as from-end and
/// returns `Null` for negative `len`.
#[tokio::test]
#[ignore = "defect: stdlib::func_substr accepts negative start and returns null for negative len instead of failing evaluation"]
async fn rf2_06_rule_substr_negative_defect_through_broker() {
    run_rf2_06_case_list(&RF2_06_SUBSTR_NEG_DEFECT, "rf2-06-subneg").await;
}

/// Differential defect: the reference returns `[s]` for `split(s, '')` and
/// `tokens(s, '')`, whereas `func_split`/`func_tokens` return `Value::Null`.
#[tokio::test]
#[ignore = "defect: stdlib::func_split and func_tokens return Null on empty separator instead of [s]"]
async fn rf2_06_rule_split_tokens_empty_sep_defect_through_broker() {
    run_rf2_06_case_list(&RF2_06_EMPTY_SEP_DEFECT, "rf2-06-empsep").await;
}

/// Differential defect: `concat(null, 'x')` and `concat(missing, 'x')` return
/// `"nullx"` and `"undefinedx"` on the reference, whereas `func_concat` returns `Null`.
#[tokio::test]
#[ignore = "defect: stdlib::func_concat returns Null when either 2-arg input is null/missing instead of coercing"]
async fn rf2_06_rule_concat_edges_defect_through_broker() {
    run_rf2_06_case_list(&RF2_06_CONCAT_EDGES_DEFECT, "rf2-06-concedge").await;
}

/// Differential defect: `rm_prefix(42, '4')` returns `42` unchanged on the
/// reference, whereas `func_rm_prefix` coerces `42` via `str_arg` and strips `'4'`.
#[tokio::test]
#[ignore = "defect: stdlib::func_rm_prefix coerces non-string input via str_arg instead of leaving it unchanged"]
async fn rf2_06_rule_rm_prefix_wrong_type_defect_through_broker() {
    run_rf2_06_case_list(&RF2_06_RM_PREFIX_WRONG_TYPE_DEFECT, "rf2-06-rmpwt").await;
}

/// Differential defect: the reference drops the rule evaluation (`expected: []`)
/// when string functions receive `null`, missing fields, or wrong types, whereas
/// our rule engine evaluates the SELECT expression to `Null` and republishes.
#[tokio::test]
#[ignore = "defect: rule engine evaluates null/missing/wrong-type string args to Null and republishes instead of dropping evaluation"]
async fn rf2_06_rule_string_null_missing_wrong_type_defect_through_broker() {
    run_rf2_06_case_list(&RF2_06_NULL_MISSING_WRONG_TYPE_DEFECT, "rf2-06-nullwt").await;
}
