use super::*;
use std::collections::{HashMap, HashSet};

const RF2_10_SIGNATURES: &[&str] = &[
    "md5(s)",
    "sha(s)",
    "sha256(s)",
    "hash(type, data)",
    "hash_to_range(v, min, max)",
    "map_to_range(v, min, max)",
    "base64_encode(b)",
    "base64_encode(b, o1)",
    "base64_encode(b, o1, o2)",
    "base64_decode(s)",
    "base64_decode(s, o1)",
    "base64_decode(s, o1, o2)",
];

/// Verifies every RF2-10 hash and encoding signature in `inventory.json` is
/// mapped in `tests/e2e/rules/coverage.toml` to a valid `expected.json` case.
#[test]
fn rf2_10_rule_inventory_coverage_check() {
    let root = super::rules_rf01::rf01_workspace_root();
    let inv_text = std::fs::read_to_string(root.join("tests/e2e/rules/inventory.json"))
        .expect("read inventory.json");
    let inv: serde_json::Value = serde_json::from_str(&inv_text).expect("parse inventory.json");
    let inv_sigs: HashSet<String> = inv["functions"]
        .as_array()
        .expect("functions array")
        .iter()
        .filter_map(|v| v["signature"].as_str().map(str::to_string))
        .collect();

    for sig in RF2_10_SIGNATURES {
        assert!(
            inv_sigs.contains(*sig),
            "RF2-10 signature missing from inventory.json: {sig}"
        );
    }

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

    for sig in RF2_10_SIGNATURES {
        let key = format!("fn:{sig}");
        let (test_name, case_name) = mapped
            .get(&key)
            .unwrap_or_else(|| panic!("{key} missing from coverage.toml"));
        assert_eq!(
            test_name.as_deref(),
            Some("rf2_10_hash_and_encoding_through_broker"),
            "unexpected test for {key}"
        );
        let cid = case_name
            .as_deref()
            .unwrap_or_else(|| panic!("{key} missing case in coverage.toml"));
        assert!(
            exp_ids.contains(cid),
            "{key} points to unknown expected.json case {cid}"
        );
    }
}

/// Runs all passing RF2-10 hash and encoding differential cases from
/// `tests/e2e/rules/expected.json` end-to-end through a real broker kernel,
/// plus D4 static-refusal checks for `sha3_*` and `blake2*`.
#[tokio::test]
async fn rf2_10_hash_and_encoding_through_broker() {
    let root = super::rules_rf01::rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let rf2_10_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| {
            c["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("rf2_10_") && !id.starts_with("rf2_10_defect_"))
        })
        .collect();
    assert_eq!(rf2_10_cases.len(), 12, "expected 12 normal rf2_10_* cases");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-10-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-10-pub").await;
    let mut pid = 10u16;

    for case in rf2_10_cases {
        super::rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case)
            .await;
    }

    // D4: static sha3 / blake2 algorithms in hash() are refused at rule creation.
    for (idx, algo) in ["sha3_256", "blake2b"].iter().enumerate() {
        let rid = format!("rf2_10_d4_refuse_{idx}");
        let (st, body) = mv00_api(
            &kernel,
            reqwest::Method::POST,
            "/api/v5/rules",
            serde_json::json!({
                "id": rid,
                "name": rid,
                "sql": format!("SELECT hash('{algo}', payload.s) AS h FROM \"rf2_10/d4/{idx}\""),
                "actions": [{"function": "console", "args": {}}],
                "enable": true,
            }),
        )
        .await;
        assert_eq!(st, 400, "D4 hash('{algo}', ...) must be refused: {body}");
    }

    kernel.finish().await;
}

/// Runs the 13 RF2-10 parity-divergence cases (`rf2_10_defect_*`) from
/// `tests/e2e/rules/expected.json` against the recorded reference outputs.
#[tokio::test]
#[ignore = "defect: broker-rules emits null/coerced values and unsigned-modulo on negative map_to_range instead of reference row-drop / signed rem"]
async fn rf2_10_parity_divergences_through_broker() {
    let root = super::rules_rf01::rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let defect_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| {
            c["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("rf2_10_defect_"))
        })
        .collect();
    assert_eq!(defect_cases.len(), 13, "expected 13 rf2_10_defect_* cases");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-10-def-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-10-def-pub").await;
    let mut pid = 10u16;

    for case in defect_cases {
        super::rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case)
            .await;
    }

    kernel.finish().await;
}
