use super::rules_rf01::{
    next_republish, pub_and_ack, rf01_workspace_root, run_expected_case, sub_and_wait,
};
use super::*;
use std::collections::{HashMap, HashSet};

/// Coverage check: every `9. Arrays` function in `tests/e2e/rules/inventory.json`
/// must have an `[items."fn:<signature>"]` entry in `tests/e2e/rules/coverage.toml`
/// pointing to an existing `rf2_09_*` expectation in `tests/e2e/rules/expected.json`.
#[test]
fn rf2_09_array_coverage_check() {
    let root = rf01_workspace_root();
    let inv_text = std::fs::read_to_string(root.join("tests/e2e/rules/inventory.json"))
        .expect("read inventory.json");
    let inv: serde_json::Value = serde_json::from_str(&inv_text).expect("parse inventory.json");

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

    let arr_fns: Vec<String> = inv["functions"]
        .as_array()
        .expect("functions array")
        .iter()
        .filter(|f| f["category"].as_str() == Some("9. Arrays"))
        .filter_map(|f| f["signature"].as_str().map(|s| format!("fn:{s}")))
        .collect();
    assert_eq!(arr_fns.len(), 7, "expected 7 array functions in inventory");

    let mut missing = Vec::new();
    for key in &arr_fns {
        match mapped.get(key) {
            None => missing.push(format!("{key} (not in coverage.toml)")),
            Some((None, _)) => missing.push(format!("{key} (missing test name)")),
            Some((_, None)) => missing.push(format!("{key} (missing expected.json case)")),
            Some((Some(test_name), Some(case_id))) => {
                if test_name.is_empty() {
                    missing.push(format!("{key} (empty test name)"));
                }
                if !case_id.starts_with("rf2_09_") || !exp_ids.contains(case_id) {
                    missing.push(format!("{key} (invalid expected.json case {case_id})"));
                }
            }
        }
    }

    assert!(
        missing.is_empty(),
        "uncovered RF2-09 array functions: {missing:?}"
    );
}

/// Runs the matching `rf2_09_*` differential cases (normal + valid edge inputs)
/// from `tests/e2e/rules/expected.json` through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_09_array_functions_differential_through_broker() {
    let root = rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let matching: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| {
            c["id"].as_str().is_some_and(|id| id.starts_with("rf2_09_"))
                && !c["expected"].as_array().is_some_and(Vec::is_empty)
        })
        .collect();
    assert_eq!(matching.len(), 15, "expected 15 matching rf2_09_* cases");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-09-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-09-pub").await;
    let mut pid = 10u16;

    for case in matching {
        run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
    }

    kernel.finish().await;
}

/// Runs the 19 `rf2_09_*` edge and wrong-type cases where the reference aborts
/// row evaluation and emits no message, whereas `broker-rules` returns `""`
/// (for out-of-range `nth`) or `Null` and still emits a row.
#[tokio::test]
#[ignore = "defect: broker-rules returns empty string (nth out-of-range) or null (empty first/last, negative sublist, null/missing/wrong-type) and emits a row whereas the reference aborts row evaluation and emits no message"]
async fn rf2_09_array_edges_defect_through_broker() {
    let root = rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let defect_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| {
            c["id"].as_str().is_some_and(|id| id.starts_with("rf2_09_"))
                && c["expected"].as_array().is_some_and(Vec::is_empty)
        })
        .collect();
    assert_eq!(
        defect_cases.len(),
        19,
        "expected 19 edge/wrong-type rf2_09_* cases"
    );

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-09-edge-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-09-edge-pub").await;
    let mut pid = 10u16;

    for case in defect_cases {
        let cid = case["id"].as_str().expect("case id");
        let sql = case["sql"].as_str().expect("case sql");
        let in_topic = case["input"]["topic"].as_str().expect("input topic");
        let in_payload = serde_json::to_vec(&case["input"]["payload"]).expect("input payload");
        let rep_topic = case["republish"]["topic"].as_str().expect("rep topic");

        let rid = format!("rf2_09_edge_{cid}");
        let (st, body) = mv00_api(
            &kernel,
            reqwest::Method::POST,
            "/api/v5/rules",
            serde_json::json!({
                "id": rid,
                "name": rid,
                "sql": sql,
                "actions": [{
                    "function": "republish",
                    "args": {
                        "topic": rep_topic,
                        "payload": "${.}",
                        "qos": 0,
                        "retain": false,
                    }
                }],
                "enable": true,
            }),
        )
        .await;
        assert_eq!(st, 201, "create rule {cid}: {body}");

        pid += 1;
        sub_and_wait(&mut sub, pid, rep_topic, 1).await;
        pid += 1;
        pub_and_ack(&mut pub_sock, in_topic, pid, 0, false, &in_payload).await;

        if let Some(extra) = next_republish(&mut sub, std::time::Duration::from_millis(600)).await {
            panic!(
                "case {cid}: expected 0 messages (reference aborts), got topic={} payload={}",
                extra.topic,
                String::from_utf8_lossy(&extra.payload)
            );
        }

        let (del_st, _) = mv00_api(
            &kernel,
            reqwest::Method::DELETE,
            &format!("/api/v5/rules/{rid}"),
            serde_json::Value::Null,
        )
        .await;
        assert!(
            del_st == 200 || del_st == 204,
            "delete rule {cid}: {del_st}"
        );
    }

    kernel.finish().await;
}
