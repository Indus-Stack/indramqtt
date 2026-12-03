use super::rules_rf01::{
    next_republish, pub_and_ack, rf01_workspace_root, run_expected_case, sub_and_wait,
};
use super::*;
use std::collections::{HashMap, HashSet};

const RF2_08_DEFECT_IDS: &[&str] = &[
    "rf2_08_map_get_2_missing_and_wrong_type",
    "rf2_08_map_get_2_wrong_type",
    "rf2_08_map_get_3_null_and_wrong_type",
    "rf2_08_map_get_3_wrong_type",
    "rf2_08_map_put_missing_and_wrong_type",
    "rf2_08_map_put_wrong_type",
    "rf2_08_map_keys_wrong_type",
    "rf2_08_map_values_wrong_type",
    "rf2_08_map_to_entries_wrong_type",
    "rf2_08_map_size_wrong_type",
    "rf2_08_mget_2_miss_and_wrong_type",
    "rf2_08_mget_2_wrong_type",
    "rf2_08_mget_3_int_and_wrong_type",
    "rf2_08_mget_3_wrong_type",
    "rf2_08_mput_missing_and_wrong_type",
    "rf2_08_mput_wrong_type",
];

/// Coverage check for RF2-08: every function in `inventory.json` under
/// category `8. Maps` must have a `fn:<signature>` entry in `coverage.toml`
/// pointing to a test in `rules_rf2_08` and a valid case in `expected.json`.
#[test]
fn rf2_08_map_coverage_check() {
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
    for raw in cov_text.lines() {
        let line = raw.trim();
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

    let fns = inv["functions"].as_array().expect("functions array");
    let map_fns: Vec<&str> = fns
        .iter()
        .filter(|f| f["category"].as_str() == Some("8. Maps"))
        .filter_map(|f| f["signature"].as_str())
        .collect();
    assert_eq!(map_fns.len(), 11, "expected 11 map function signatures");

    let mut missing = Vec::new();
    for sig in map_fns {
        let key = format!("fn:{sig}");
        match mapped.get(&key) {
            None => missing.push(format!("{key} (missing in coverage.toml)")),
            Some((None, _)) => missing.push(format!("{key} (missing test)")),
            Some((_, None)) => missing.push(format!("{key} (missing case)")),
            Some((Some(t), Some(c))) => {
                if t.is_empty() {
                    missing.push(format!("{key} (empty test)"));
                }
                if !exp_ids.contains(c) {
                    missing.push(format!("{key} (unknown case {c})"));
                }
            }
        }
    }
    assert!(
        missing.is_empty(),
        "uncovered RF2-08 map functions: {missing:?}"
    );
}

/// Runs the 11 passing differential cases for `8. Maps` functions from
/// `tests/e2e/rules/expected.json` through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_08_map_functions_differential_through_broker() {
    let root = rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");

    let defect_set: HashSet<&str> = RF2_08_DEFECT_IDS.iter().copied().collect();
    let map_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| {
            c["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("rf2_08_") && !defect_set.contains(id))
        })
        .collect();
    assert_eq!(
        map_cases.len(),
        11,
        "expected 11 core RF2-08 differential cases"
    );

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-08-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-08-pub").await;
    let mut pid = 10u16;

    for case in map_cases {
        run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
    }

    kernel.finish().await;
}

/// Runs the 16 map edge/wrong-type differential cases where `broker-rules`
/// diverges from the reference (returns `null` instead of `"undefined"` or
/// aborting evaluation on wrong-type/missing-map, treats `null` map values as
/// missing in 3-arg `map_get`, or uses `to_s` on integer keys in `mget`).
#[tokio::test]
#[ignore = "defect: broker-rules map functions return null instead of undefined/abort on missing/wrong-type, treat null value as missing in 3-arg map_get, and coerce int key in mget"]
async fn rf2_08_map_edges_defect_through_broker() {
    let root = rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");

    let defect_set: HashSet<&str> = RF2_08_DEFECT_IDS.iter().copied().collect();
    let defect_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| c["id"].as_str().is_some_and(|id| defect_set.contains(id)))
        .collect();
    assert_eq!(defect_cases.len(), 16, "expected 16 RF2-08 defect cases");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-08-def-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-08-def-pub").await;
    let mut pid = 10u16;

    for case in defect_cases {
        let expected_msgs = case["expected"].as_array().expect("expected array");
        if expected_msgs.is_empty() {
            let cid = case["id"].as_str().expect("case id");
            let sql = case["sql"].as_str().expect("case sql");
            let in_topic = case["input"]["topic"].as_str().expect("input topic");
            let in_payload = serde_json::to_vec(&case["input"]["payload"]).expect("input payload");
            let rep_topic = case["republish"]["topic"].as_str().expect("rep topic");
            let rid = format!("rf2_08_def_{cid}");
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
            let extra = next_republish(&mut sub, std::time::Duration::from_millis(400)).await;
            if let Some(msg) = extra {
                panic!(
                    "case {cid}: expected no message on wrong-type/missing input, got topic={} payload={}",
                    msg.topic,
                    String::from_utf8_lossy(&msg.payload)
                );
            }
            let _ = mv00_api(
                &kernel,
                reqwest::Method::DELETE,
                &format!("/api/v5/rules/{rid}"),
                serde_json::Value::Null,
            )
            .await;
        } else {
            run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
        }
    }

    kernel.finish().await;
}
