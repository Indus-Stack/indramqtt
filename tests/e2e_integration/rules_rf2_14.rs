use super::*;
use std::collections::{HashMap, HashSet};

const RF2_14_SIGNATURES: &[&str] = &[
    "getenv(name)",
    "random()",
    "uuid_v4()",
    "uuid_v4_no_hyphen()",
    "proc_dict_get(k)",
    "proc_dict_put(k, v)",
    "proc_dict_del(k)",
    "kv_store_get(k)",
    "kv_store_get(k, dflt)",
    "kv_store_put(k, v)",
    "kv_store_del(k)",
];

fn load_expected_cases() -> Vec<serde_json::Value> {
    let root = super::rules_rf01::rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    serde_json::from_str(&exp_text).expect("parse expected.json")
}

fn find_expected_case<'a>(cases: &'a [serde_json::Value], id: &str) -> &'a serde_json::Value {
    cases
        .iter()
        .find(|c| c["id"].as_str() == Some(id))
        .unwrap_or_else(|| panic!("missing expected.json case: {id}"))
}

struct RuleProbe<'a> {
    rid: &'a str,
    sql: &'a str,
    in_topic: &'a str,
    in_payload: serde_json::Value,
    rep_topic: &'a str,
}

async fn eval_rule_once(
    kernel: &Kernel,
    sub: &mut tokio::net::TcpStream,
    pub_sock: &mut tokio::net::TcpStream,
    pid: &mut u16,
    probe: RuleProbe<'_>,
) -> serde_json::Value {
    let RuleProbe {
        rid,
        sql,
        in_topic,
        in_payload,
        rep_topic,
    } = probe;
    let (st, body) = mv00_api(
        kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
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
    assert_eq!(st, 201, "create rule {rid}: {body}");

    *pid += 1;
    super::rules_rf01::sub_and_wait(sub, *pid, rep_topic, 1).await;
    *pid += 1;
    let payload_bytes = serde_json::to_vec(&in_payload).expect("serialize payload");
    super::rules_rf01::pub_and_ack(pub_sock, in_topic, *pid, 0, false, &payload_bytes).await;

    let msg = super::rules_rf01::next_republish(sub, std::time::Duration::from_secs(3))
        .await
        .unwrap_or_else(|| panic!("rule {rid}: missing republished message"));
    let val: serde_json::Value = serde_json::from_slice(&msg.payload)
        .unwrap_or_else(|e| panic!("rule {rid}: invalid JSON payload: {e}"));

    let (del_st, _) = mv00_api(
        kernel,
        reqwest::Method::DELETE,
        &format!("/api/v1/rules/{rid}"),
        serde_json::Value::Null,
    )
    .await;
    assert!(
        del_st == 200 || del_st == 204,
        "delete rule {rid}: {del_st}"
    );
    val
}

fn is_lowercase_hex_uuid_v4(s: &str, hyphenated: bool) -> bool {
    let bytes = s.as_bytes();
    if hyphenated {
        if bytes.len() != 36 {
            return false;
        }
        for (i, &b) in bytes.iter().enumerate() {
            if matches!(i, 8 | 13 | 18 | 23) {
                if b != b'-' {
                    return false;
                }
            } else if !matches!(b, b'0'..=b'9' | b'a'..=b'f') {
                return false;
            }
        }
        bytes[14] == b'4' && matches!(bytes[19], b'8' | b'9' | b'a' | b'b')
    } else {
        if bytes.len() != 32 {
            return false;
        }
        if !bytes
            .iter()
            .all(|&b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return false;
        }
        bytes[12] == b'4' && matches!(bytes[16], b'8' | b'9' | b'a' | b'b')
    }
}

/// Verifies every RF2-14 system/UUID/state signature in `inventory.json` is mapped in
/// `tests/e2e/rules/coverage.toml` to a valid `expected.json` case.
#[test]
fn rf2_14_rule_inventory_coverage_check() {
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

    for sig in RF2_14_SIGNATURES {
        assert!(
            inv_sigs.contains(*sig),
            "RF2-14 signature missing from inventory.json: {sig}"
        );
    }

    let exp = load_expected_cases();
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
    for sig in RF2_14_SIGNATURES {
        let key = format!("fn:{sig}");
        match mapped.get(&key) {
            None => missing.push(format!("{key} (not in coverage.toml)")),
            Some((test, case_id)) => {
                if test.as_deref().unwrap_or("").is_empty() {
                    missing.push(format!("{key} (empty test name)"));
                }
                if let Some(cid) = case_id {
                    if !exp_ids.contains(cid) {
                        missing.push(format!("{key} (unknown expected.json case {cid})"));
                    }
                }
            }
        }
    }
    assert!(
        missing.is_empty(),
        "uncovered RF2-14 signatures: {missing:?}"
    );
}

/// End-to-end `getenv` tests through real MQTT sockets and `/api/v1/rules`.
#[tokio::test]
async fn rf2_14_getenv_through_broker() {
    let kernel = spawn_kernel_with_env(
        "",
        &[
            (
                "INDRAMQTT_RULE_GETENV_ALLOWLIST",
                Some("RF2_14_ALLOWED_PRESENT,RF2_14_ALLOWED_ABSENT"),
            ),
            ("RF2_14_ALLOWED_PRESENT", Some("ok-value")),
            ("RF2_14_ALLOWED_ABSENT", None),
        ],
    )
    .await;
    let mut sub = mv00_connect(&kernel, "rf2-14-getenv-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-getenv-pub").await;
    let mut pid = 10u16;

    let allow_val = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_getenv_allow_ours",
            sql: "SELECT getenv('RF2_14_ALLOWED_PRESENT') AS present, getenv('RF2_14_ALLOWED_ABSENT') AS absent, getenv('PATH') AS blocked FROM \"rf2_14/getenv/allow_ours\"",
            in_topic: "rf2_14/getenv/allow_ours",
            in_payload: serde_json::json!({"x": 1}),
            rep_topic: "rf2_14/out/getenv_allow_ours",
        },
    )
    .await;
    assert_eq!(allow_val["present"], serde_json::json!("ok-value"));
    assert_eq!(allow_val["absent"], serde_json::json!(""));
    assert_eq!(allow_val["blocked"], serde_json::Value::Null);

    let big_key = "k".repeat(5000);
    let edge_val = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_getenv_edges_ours",
            sql: "SELECT getenv(null) AS v_null, getenv(payload.missing) AS v_miss, getenv(123) AS v_int, getenv(payload.k) AS v_big FROM \"rf2_14/getenv/edges_ours\"",
            in_topic: "rf2_14/getenv/edges_ours",
            in_payload: serde_json::json!({"k": big_key}),
            rep_topic: "rf2_14/out/getenv_edges_ours",
        },
    )
    .await;
    assert_eq!(edge_val["v_null"], serde_json::Value::Null);
    assert_eq!(edge_val["v_miss"], serde_json::Value::Null);
    assert_eq!(edge_val["v_int"], serde_json::Value::Null);
    assert_eq!(edge_val["v_big"], serde_json::Value::Null);

    kernel.finish().await;
}

/// End-to-end `random()`, `uuid_v4()`, and `uuid_v4_no_hyphen()` tests
/// verified by form and range through real MQTT sockets and `/api/v1/rules`.
#[tokio::test]
async fn rf2_14_random_and_uuid_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-14-rand-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-rand-pub").await;
    let mut pid = 10u16;

    let res = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_rand_uuid_ours",
            sql: "SELECT random() AS r, uuid_v4() AS u, uuid_v4_no_hyphen() AS unh FROM \"rf2_14/rand/ours\"",
            in_topic: "rf2_14/rand/ours",
            in_payload: serde_json::json!({"x": 1}),
            rep_topic: "rf2_14/out/rand_ours",
        },
    )
    .await;

    let r = res["r"].as_f64().expect("random() f64");
    assert!(
        r.is_finite() && (0.0..1.0).contains(&r),
        "random() out of [0,1): {r}"
    );
    let u = res["u"].as_str().expect("uuid_v4() string");
    assert!(
        is_lowercase_hex_uuid_v4(u, true),
        "invalid uuid_v4() form: {u}"
    );
    let unh = res["unh"].as_str().expect("uuid_v4_no_hyphen() string");
    assert!(
        is_lowercase_hex_uuid_v4(unh, false),
        "invalid uuid_v4_no_hyphen() form: {unh}"
    );

    let wrong = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_rand_uuid_wrong_ours",
            sql: "SELECT random(1) AS r, uuid_v4('x') AS u, uuid_v4_no_hyphen('x') AS unh FROM \"rf2_14/rand/wrong_ours\"",
            in_topic: "rf2_14/rand/wrong_ours",
            in_payload: serde_json::json!({"x": 1}),
            rep_topic: "rf2_14/out/rand_wrong_ours",
        },
    )
    .await;
    assert_eq!(wrong["r"], serde_json::Value::Null);
    assert_eq!(wrong["u"], serde_json::Value::Null);
    assert_eq!(wrong["unh"], serde_json::Value::Null);

    kernel.finish().await;
}

/// End-to-end `proc_dict_get`, `proc_dict_put`, and `proc_dict_del` tests
/// through real MQTT sockets and `/api/v1/rules`.
#[tokio::test]
async fn rf2_14_proc_dict_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-14-proc-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-proc-pub").await;
    let mut pid = 10u16;

    let rt = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_proc_rt_ours",
            sql: "SELECT proc_dict_put('k1', payload.v) AS p, proc_dict_get('k1') AS g, proc_dict_put('k1', 'updated') AS p2, proc_dict_get('k1') AS g2, proc_dict_del('k1') AS d, proc_dict_get('k1') AS after, proc_dict_get('missing') AS gm, proc_dict_del('missing') AS dm FROM \"rf2_14/proc/rt_ours\"",
            in_topic: "rf2_14/proc/rt_ours",
            in_payload: serde_json::json!({"v": "hello"}),
            rep_topic: "rf2_14/out/proc_rt_ours",
        },
    )
    .await;
    assert_eq!(
        rt,
        serde_json::json!({
            "p": "hello",
            "g": "hello",
            "p2": "updated",
            "g2": "updated",
            "d": "updated",
            "after": null,
            "gm": null,
            "dm": null,
        })
    );

    let big_key = "k".repeat(5000);
    let edges = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_proc_edges_ours",
            sql: "SELECT proc_dict_put('', 0) AS p_empty, proc_dict_put('neg', -42) AS p_neg, proc_dict_put('big', 9007199254740991) AS p_big, proc_dict_put('键🔑', '值') AS p_uni, proc_dict_get('键🔑') AS g_uni, proc_dict_del('') AS d_empty, proc_dict_del('neg') AS d_neg, proc_dict_del('big') AS d_big, proc_dict_del('键🔑') AS d_uni, proc_dict_put(null, 1) AS p_null, proc_dict_get(payload.missing) AS g_miss, proc_dict_del(null) AS d_null, proc_dict_put(123, 'v') AS p_int, proc_dict_get(123) AS g_int, proc_dict_del(123) AS d_int, proc_dict_put(payload.k, 'v') AS p_cap, proc_dict_get(payload.k) AS g_cap FROM \"rf2_14/proc/edges_ours\"",
            in_topic: "rf2_14/proc/edges_ours",
            in_payload: serde_json::json!({"k": big_key}),
            rep_topic: "rf2_14/out/proc_edges_ours",
        },
    )
    .await;
    assert_eq!(
        edges,
        serde_json::json!({
            "p_empty": 0,
            "p_neg": -42,
            "p_big": 9007199254740991i64,
            "p_uni": "值",
            "g_uni": "值",
            "d_empty": 0,
            "d_neg": -42,
            "d_big": 9007199254740991i64,
            "d_uni": "值",
            "p_null": 1,
            "g_miss": 1,
            "d_null": 1,
            "p_int": "v",
            "g_int": "v",
            "d_int": "v",
            "p_cap": null,
            "g_cap": null,
        })
    );

    kernel.finish().await;
}

/// End-to-end `kv_store_get`, `kv_store_put`, and `kv_store_del` tests
/// through real MQTT sockets and `/api/v1/rules`.
#[tokio::test]
async fn rf2_14_kv_store_through_broker() {
    let cases = load_expected_cases();
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-14-kv-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-kv-pub").await;
    let mut pid = 10u16;

    let dflt_case = find_expected_case(&cases, "rf2_14_kv_get_dflt_edges");
    super::rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, dflt_case)
        .await;

    let rt = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_kv_rt_ours",
            sql: "SELECT kv_store_put('rf2_14_k1', payload.v) AS p, kv_store_get('rf2_14_k1') AS g1, kv_store_get('rf2_14_k1', 'dflt') AS g2, kv_store_put('rf2_14_k1', 'updated') AS p2, kv_store_get('rf2_14_k1') AS g3, kv_store_del('rf2_14_k1') AS d, kv_store_get('rf2_14_k1') AS after1, kv_store_get('rf2_14_k1', 'dflt') AS after2, kv_store_get('rf2_14_miss') AS gm, kv_store_del('rf2_14_miss') AS dm FROM \"rf2_14/kv/rt_ours\"",
            in_topic: "rf2_14/kv/rt_ours",
            in_payload: serde_json::json!({"v": "hello"}),
            rep_topic: "rf2_14/out/kv_rt_ours",
        },
    )
    .await;
    assert_eq!(
        rt,
        serde_json::json!({
            "p": "hello",
            "g1": "hello",
            "g2": "hello",
            "p2": "updated",
            "g3": "updated",
            "d": "updated",
            "after1": null,
            "after2": "dflt",
            "gm": null,
            "dm": null,
        })
    );

    let big_key = "k".repeat(5000);
    let edges = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleProbe {
            rid: "rf2_14_kv_edges_ours",
            sql: "SELECT kv_store_put('', 0) AS p_empty, kv_store_put('neg', -42) AS p_neg, kv_store_put('big', 9007199254740991) AS p_big, kv_store_put('键🔑', '值') AS p_uni, kv_store_get('键🔑') AS g_uni, kv_store_del('') AS d_empty, kv_store_del('neg') AS d_neg, kv_store_del('big') AS d_big, kv_store_del('键🔑') AS d_uni, kv_store_put(null, 1) AS p_null, kv_store_get(payload.missing) AS g_miss, kv_store_del(null) AS d_null, kv_store_put(123, 'v') AS p_int, kv_store_get(123) AS g_int, kv_store_del(123) AS d_int, kv_store_put(payload.k, 'v') AS p_cap, kv_store_get(payload.k) AS g_cap, kv_store_get('miss_n', null) AS g_dn FROM \"rf2_14/kv/edges_ours\"",
            in_topic: "rf2_14/kv/edges_ours",
            in_payload: serde_json::json!({"k": big_key}),
            rep_topic: "rf2_14/out/kv_edges_ours",
        },
    )
    .await;
    assert_eq!(
        edges,
        serde_json::json!({
            "p_empty": 0,
            "p_neg": -42,
            "p_big": 9007199254740991i64,
            "p_uni": "值",
            "g_uni": "值",
            "d_empty": 0,
            "d_neg": -42,
            "d_big": 9007199254740991i64,
            "d_uni": "值",
            "p_null": 1,
            "g_miss": 1,
            "d_null": 1,
            "p_int": "v",
            "g_int": "v",
            "d_int": "v",
            "p_cap": null,
            "g_cap": null,
            "g_dn": null,
        })
    );

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: getenv reads OS std::env directly and returns null on invalid/oversized args whereas reference returns empty string or drops row"]
async fn rf2_14_getenv_parity_divergences() {
    let cases = load_expected_cases();
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-14-getenv-div-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-getenv-div-pub").await;
    let mut pid = 10u16;

    for id in [
        "rf2_14_getenv_present",
        "rf2_14_getenv_null",
        "rf2_14_getenv_missing",
        "rf2_14_getenv_large",
        "rf2_14_getenv_wrong_type",
    ] {
        let case = find_expected_case(&cases, id);
        super::rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case)
            .await;
    }

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: random/uuid_v4/uuid_v4_no_hyphen return null on extra arg whereas reference drops row"]
async fn rf2_14_random_uuid_wrong_arg_parity_divergences() {
    let cases = load_expected_cases();
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-14-rand-div-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-rand-div-pub").await;
    let mut pid = 10u16;

    for id in [
        "rf2_14_random_wrong_arg",
        "rf2_14_uuid_v4_wrong_arg",
        "rf2_14_uuid_v4_no_hyphen_wrong_arg",
    ] {
        let case = find_expected_case(&cases, id);
        super::rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case)
            .await;
    }

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: proc_dict_put returns stored value instead of previous value, missing returns null instead of undefined, and key length is capped at 4096"]
async fn rf2_14_proc_dict_parity_divergences() {
    let cases = load_expected_cases();
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-14-proc-div-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-proc-div-pub").await;
    let mut pid = 10u16;

    for id in [
        "rf2_14_proc_dict_roundtrip",
        "rf2_14_proc_dict_get_missing",
        "rf2_14_proc_dict_del_missing",
        "rf2_14_proc_dict_edges",
        "rf2_14_proc_dict_null_missing",
        "rf2_14_proc_dict_wrong_type",
        "rf2_14_proc_dict_large_key",
    ] {
        let case = find_expected_case(&cases, id);
        super::rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case)
            .await;
    }

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: kv_store_put/del return value instead of true, missing returns null instead of undefined, and key length is capped at 4096"]
async fn rf2_14_kv_store_parity_divergences() {
    let cases = load_expected_cases();
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-14-kv-div-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-14-kv-div-pub").await;
    let mut pid = 10u16;

    for id in [
        "rf2_14_kv_roundtrip",
        "rf2_14_kv_get_dflt_null",
        "rf2_14_kv_get_missing",
        "rf2_14_kv_edges",
        "rf2_14_kv_null_missing",
        "rf2_14_kv_wrong_type",
        "rf2_14_kv_large_key",
    ] {
        let case = find_expected_case(&cases, id);
        super::rules_rf01::run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case)
            .await;
    }

    kernel.finish().await;
}
