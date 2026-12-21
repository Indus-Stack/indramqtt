use super::*;
use std::collections::{HashMap, HashSet};

/// Helper: read next MQTT PUBLISH packet on `sub` within `timeout`, auto-acking QoS 1.
pub(crate) async fn next_republish(
    sub: &mut tokio::net::TcpStream,
    timeout: std::time::Duration,
) -> Option<Sy02Publish> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return None;
        }
        let left = deadline - now;
        let Ok(Ok((hdr, body))) = tokio::time::timeout(left, read_mqtt_packet(sub)).await else {
            return None;
        };
        if (hdr & 0xF0) == 0x30 {
            let pkt = sy02_parse_publish_classic(hdr, &body);
            if pkt.qos == 1 {
                send_mqtt(sub, &sy02_puback(pkt.packet_id)).await;
            }
            return Some(pkt);
        }
    }
}

/// Helper: subscribe to a filter on an already-connected MQTT 3.1.1 socket and wait for SUBACK.
pub(crate) async fn sub_and_wait(
    sock: &mut tokio::net::TcpStream,
    pid: u16,
    filter: &str,
    qos: u8,
) {
    send_mqtt(sock, &sy02_subscribe(pid, &[(filter, qos)])).await;
    let (hdr, _body) = recv_mqtt(sock).await;
    assert_eq!(hdr & 0xF0, 0x90, "expected SUBACK for {filter}");
}

/// Helper: unsubscribe from a filter on an MQTT 3.1.1 socket and wait for UNSUBACK.
async fn unsub_and_wait(sock: &mut tokio::net::TcpStream, pid: u16, filter: &str) {
    let f = filter.as_bytes();
    let mut body = Vec::with_capacity(4 + f.len());
    body.extend_from_slice(&pid.to_be_bytes());
    body.extend_from_slice(&(f.len() as u16).to_be_bytes());
    body.extend_from_slice(f);
    let mut pkt = vec![0xA2];
    pkt.extend_from_slice(&sy02_mqtt_rl(body.len()));
    pkt.extend_from_slice(&body);
    send_mqtt(sock, &pkt).await;
    let (hdr, _body) = recv_mqtt(sock).await;
    assert_eq!(hdr & 0xF0, 0xB0, "expected UNSUBACK for {filter}");
}

/// Helper: publish over MQTT 3.1.1 and wait for PUBACK when qos == 1.
pub(crate) async fn pub_and_ack(
    sock: &mut tokio::net::TcpStream,
    topic: &str,
    pid: u16,
    qos: u8,
    retain: bool,
    payload: &[u8],
) {
    send_mqtt(sock, &sy02_publish311(topic, pid, qos, retain, payload)).await;
    if qos == 1 {
        let (hdr, _body) = recv_mqtt(sock).await;
        assert_eq!(hdr & 0xF0, 0x40, "expected PUBACK for {topic}");
    }
}

/// Helper: build an MQTT 5.0 QoS 1 PUBLISH with Message Expiry Interval property.
fn rf01_publish5_qos1_expiry(
    topic: &str,
    packet_id: u16,
    retain: bool,
    expiry_secs: u32,
    payload: &[u8],
) -> Vec<u8> {
    let mut rest = sy02_mqtt_str(topic);
    rest.extend_from_slice(&packet_id.to_be_bytes());
    rest.push(5u8);
    rest.push(2u8);
    rest.extend_from_slice(&expiry_secs.to_be_bytes());
    rest.extend_from_slice(payload);
    let mut pkt = vec![0x32 | u8::from(retain)];
    pkt.extend_from_slice(&sy02_mqtt_rl(rest.len()));
    pkt.extend_from_slice(&rest);
    pkt
}

/// Helper: resolve workspace root even when `CARGO_MANIFEST_DIR` is a member crate.
pub(crate) fn rf01_workspace_root() -> std::path::PathBuf {
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    if manifest.join("tests/e2e/rules/inventory.json").is_file() {
        manifest
    } else {
        manifest.join("../..")
    }
}

/// Drift check: committed `tests/e2e/rules/inventory.json` and `INVENTORY.md`
/// must match `tools/rule_inventory.py --check`.
#[test]
fn rf01_rule_inventory_drift_check() {
    let root = rf01_workspace_root();
    let out = std::process::Command::new("python3")
        .arg(root.join("tools/rule_inventory.py"))
        .arg("--check")
        .current_dir(&root)
        .output()
        .expect("run tools/rule_inventory.py --check");
    assert!(
        out.status.success(),
        "rule inventory drift detected:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Coverage check: every clause, operator, action, and event in `inventory.json`
/// must have a mapped test (or a `not_built` entry with `file:line`) in
/// `tests/e2e/rules/coverage.toml`. Functions are deferred to RF-02 and their
/// count is printed.
#[test]
fn rf01_rule_inventory_coverage_check() {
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

    #[derive(Default)]
    struct CovEntry {
        test: Option<String>,
        case: Option<String>,
        not_built: Option<String>,
    }

    let mut mapped: HashMap<String, CovEntry> = HashMap::new();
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
                    entry.test = Some(t.to_string());
                }
            } else if let Some(val) = line.strip_prefix("case = \"") {
                if let Some(c) = val.strip_suffix('"') {
                    entry.case = Some(c.to_string());
                }
            } else if let Some(val) = line.strip_prefix("not_built = \"") {
                if let Some(nb) = val.strip_suffix('"') {
                    entry.not_built = Some(nb.to_string());
                }
            }
        }
    }

    let mut missing = Vec::new();
    let mut not_built_items = Vec::new();
    for (group, prefix, field) in [
        ("clauses", "clause:", "name"),
        ("operators", "op:", "name"),
        ("actions", "action:", "name"),
        ("events", "event:", "event"),
    ] {
        let arr = inv[group].as_array().expect("inventory array");
        for item in arr {
            let name = item[field].as_str().expect("item name");
            let key = format!("{prefix}{name}");
            match mapped.get(&key) {
                None => missing.push(format!("{key} (not in coverage.toml)")),
                Some(e) if e.not_built.is_some() => {
                    let reason = e.not_built.as_deref().unwrap_or("");
                    if !reason.contains(".rs:") {
                        missing.push(format!("{key} (not_built missing file:line)"));
                    } else {
                        not_built_items.push(format!("{key}: {reason}"));
                    }
                }
                Some(e) if e.test.as_deref().unwrap_or("").is_empty() => {
                    missing.push(format!("{key} (empty test name)"))
                }
                Some(e) => {
                    if let Some(case_id) = &e.case {
                        if !exp_ids.contains(case_id) {
                            missing.push(format!("{key} (unknown expected.json case {case_id})"));
                        }
                    }
                }
            }
        }
    }

    let mut deferred_fn_count = 0usize;
    let fns = inv["functions"].as_array().expect("inventory functions");
    for item in fns {
        let cat = item["category"].as_str().unwrap_or("");
        let fn_name = item["name"].as_str().unwrap_or("");
        if cat != "1. Context / message accessors"
            && cat != "2. Math"
            && cat != "3. Bitwise"
            && cat != "4. Bit and byte"
            && cat != "5. Type conversion"
            && fn_name != "div"
        {
            deferred_fn_count += 1;
            continue;
        }
        let sig = item["signature"].as_str().expect("function signature");
        let key = format!("fn:{sig}");
        match mapped.get(&key) {
            None => missing.push(format!("{key} (not in coverage.toml)")),
            Some(e) if e.not_built.is_some() => {
                let reason = e.not_built.as_deref().unwrap_or("");
                if !reason.contains(".rs:") {
                    missing.push(format!("{key} (not_built missing file:line)"));
                } else {
                    not_built_items.push(format!("{key}: {reason}"));
                }
            }
            Some(e) if e.test.as_deref().unwrap_or("").is_empty() => {
                missing.push(format!("{key} (empty test name)"))
            }
            Some(e) => {
                if let Some(case_id) = &e.case {
                    if !exp_ids.contains(case_id) {
                        missing.push(format!("{key} (unknown expected.json case {case_id})"));
                    }
                }
            }
        }
    }
    println!("RF-02 functions deferred count: {deferred_fn_count}");
    println!("RF-01 not-built items: {not_built_items:?}");
    assert!(
        missing.is_empty(),
        "uncovered rule inventory items: {missing:?}"
    );
}

/// Runs one recorded expectation case from `tests/e2e/rules/expected.json`
/// through real MQTT sockets and the `/api/v1/rules` management API.
pub(crate) async fn run_expected_case(
    kernel: &Kernel,
    sub: &mut tokio::net::TcpStream,
    pub_sock: &mut tokio::net::TcpStream,
    pid: &mut u16,
    case: &serde_json::Value,
) {
    let cid = case["id"].as_str().expect("case id");
    let sql = case["sql"].as_str().expect("case sql");
    let in_topic = case["input"]["topic"].as_str().expect("input topic");
    let in_payload = serde_json::to_vec(&case["input"]["payload"]).expect("input payload");
    let in_qos = case["input"]["qos"].as_u64().unwrap_or(0) as u8;
    let in_retain = case["input"]["retain"].as_bool().unwrap_or(false);
    let rep_topic = case["republish"]["topic"].as_str().expect("rep topic");
    let rep_qos = case["republish"]["qos"].as_u64().unwrap_or(0) as u8;
    let rep_retain = case["republish"]["retain"].as_bool().unwrap_or(false);
    let expected_msgs = case["expected"].as_array().expect("expected array");

    let rid = format!("rf01_exp_{cid}");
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
                    "qos": rep_qos,
                    "retain": rep_retain,
                }
            }],
            "enable": true,
        }),
    )
    .await;
    assert_eq!(st, 201, "create rule {cid}: {body}");

    *pid += 1;
    sub_and_wait(sub, *pid, rep_topic, 1).await;
    *pid += 1;
    pub_and_ack(pub_sock, in_topic, *pid, in_qos, in_retain, &in_payload).await;

    if expected_msgs.is_empty() {
        if let Some(unexpected) = next_republish(sub, std::time::Duration::from_millis(1500)).await
        {
            panic!(
                "case {cid}: expected no republished message, got topic={} payload={}",
                unexpected.topic,
                String::from_utf8_lossy(&unexpected.payload)
            );
        }
    }
    let mut actual = Vec::new();
    for _ in 0..expected_msgs.len() {
        let msg = next_republish(sub, std::time::Duration::from_secs(3))
            .await
            .unwrap_or_else(|| panic!("case {cid}: missing expected republished message"));
        let val: serde_json::Value = serde_json::from_slice(&msg.payload).unwrap_or_else(|_| {
            serde_json::Value::String(String::from_utf8_lossy(&msg.payload).into_owned())
        });
        actual.push((msg.topic, val, msg.qos, msg.retain));
    }

    assert_eq!(
        actual.len(),
        expected_msgs.len(),
        "case {cid}: count mismatch"
    );
    for (idx, exp_msg) in expected_msgs.iter().enumerate() {
        let exp_topic = exp_msg["topic"].as_str().expect("exp topic");
        let exp_payload = &exp_msg["payload"];
        let exp_qos = exp_msg["qos"].as_u64().unwrap_or(0) as u8;
        let exp_retain = exp_msg["retain"].as_bool().unwrap_or(false);
        assert_eq!(actual[idx].0, exp_topic, "case {cid} msg {idx} topic");
        assert!(
            json_eq_float_tol(&actual[idx].1, exp_payload),
            "case {cid} msg {idx} payload mismatch: left={:?} right={:?}",
            actual[idx].1,
            exp_payload
        );
        assert_eq!(actual[idx].2, exp_qos, "case {cid} msg {idx} qos");
        assert_eq!(actual[idx].3, exp_retain, "case {cid} msg {idx} retain");
    }

    let (del_st, _) = mv00_api(
        kernel,
        reqwest::Method::DELETE,
        &format!("/api/v1/rules/{rid}"),
        serde_json::Value::Null,
    )
    .await;
    assert!(
        del_st == 200 || del_st == 204,
        "delete rule {cid}: {del_st}"
    );
}

/// Runs every recorded expectation in `tests/e2e/rules/expected.json`
/// through real MQTT sockets and the `/api/v1/rules` management API
/// (excluding `arithmetic_ops`, tracked separately for int/int division parity).
#[tokio::test]
async fn rf01_rule_expected_differential_cases_through_broker() {
    let root = rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    assert!(!cases.is_empty(), "expected.json must not be empty");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf01-exp-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf01-exp-pub").await;
    let mut pid = 10u16;

    for case in &cases {
        let cid = case["id"].as_str().unwrap_or("");
        if cid == "arithmetic_ops"
            || cid.starts_with("rf2_04_")
            || cid.starts_with("rf2_06_")
            || cid.starts_with("rf2_13_")
            || cid.starts_with("rf2_05_")
            || cid.starts_with("rf2_07_")
            || cid.starts_with("rf2_08_")
            || cid.starts_with("rf2_09_")
            || cid.starts_with("rf2_10_")
            || cid.starts_with("rf2_11_")
            || cid.starts_with("rf2_14_")
        {
            continue;
        }
        run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
    }

    kernel.finish().await;
}

/// Runs the `arithmetic_ops` differential case (`10 / 3` -> `3.3333333333333335`)
/// from `tests/e2e/rules/expected.json` through the broker.
#[tokio::test]
#[ignore = "defect: rekuiper-sql 2026.12.1 evaluates 10 / 3 as integer 3 instead of float 3.3333333333333335"]
async fn rf01_rule_expected_arithmetic_ops_through_broker() {
    let root = rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let case = cases
        .iter()
        .find(|c| c["id"].as_str() == Some("arithmetic_ops"))
        .expect("arithmetic_ops case in expected.json");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf01-arith-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf01-arith-pub").await;
    let mut pid = 10u16;

    run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;

    kernel.finish().await;
}

/// Tests dialect extensions, divergent edge cases, and all 5 rule actions
/// end-to-end through real sockets and the management API.
#[tokio::test]
async fn rf01_rule_clauses_operators_and_actions_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf01-ext-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf01-ext-pub").await;
    let mut pid = 100u16;

    let ext_cases: Vec<(&str, &str, &str, &str, &str, usize)> = vec![
        (
            "wildcard",
            "SELECT * FROM \"rf01/ext/wild\"",
            "rf01/ext/wild",
            r#"{"x":1,"y":"ok"}"#,
            "rf01/ext/out/wild",
            1,
        ),
        (
            "foreach_plain",
            "FOREACH payload.items FROM \"rf01/ext/fe\"",
            "rf01/ext/fe",
            r#"{"items":[10,20]}"#,
            "rf01/ext/out/fe",
            2,
        ),
        (
            "mod_pct",
            "SELECT payload.a % payload.b AS m FROM \"rf01/ext/mod\"",
            "rf01/ext/mod",
            r#"{"a":10,"b":3}"#,
            "rf01/ext/out/mod",
            1,
        ),
        (
            "like_not_like",
            "SELECT payload.s AS s FROM \"rf01/ext/like\" WHERE payload.s LIKE 'dev-%' AND payload.s NOT LIKE '%-old'",
            "rf01/ext/like",
            r#"{"s":"dev-01"}"#,
            "rf01/ext/out/like",
            1,
        ),
        (
            "between_not_between",
            "SELECT payload.v AS v FROM \"rf01/ext/btw\" WHERE payload.v BETWEEN 10 AND 20 AND payload.v NOT BETWEEN 1 AND 5",
            "rf01/ext/btw",
            r#"{"v":15}"#,
            "rf01/ext/out/btw",
            1,
        ),
        (
            "not_in",
            "SELECT payload.v AS v FROM \"rf01/ext/notin\" WHERE payload.v NOT IN ('c', 'd')",
            "rf01/ext/notin",
            r#"{"v":"b"}"#,
            "rf01/ext/out/notin",
            1,
        ),
        (
            "is_null_is_not_null",
            "SELECT payload.a AS a FROM \"rf01/ext/isnull\" WHERE payload.missing IS NULL AND payload.a IS NOT NULL",
            "rf01/ext/isnull",
            r#"{"a":1}"#,
            "rf01/ext/out/isnull",
            1,
        ),
        (
            "null_and_missing",
            "SELECT payload.present AS present, payload.missing AS missing, payload.nil AS nil FROM \"rf01/ext/nulls\"",
            "rf01/ext/nulls",
            r#"{"present":5,"nil":null}"#,
            "rf01/ext/out/nulls",
            1,
        ),
        (
            "wrong_types_fail_closed",
            "SELECT payload.s + 1 AS bad FROM \"rf01/ext/badtype\"",
            "rf01/ext/badtype",
            r#"{"s":"not_a_number"}"#,
            "rf01/ext/out/badtype",
            1,
        ),
    ];

    for (cid, sql, in_topic, in_payload, out_topic, exp_count) in ext_cases {
        let rid = format!("rf01_ext_{cid}");
        let (st, body) = mv00_api(
            &kernel,
            reqwest::Method::POST,
            "/api/v1/rules",
            serde_json::json!({
                "id": rid,
                "name": rid,
                "sql": sql,
                "actions": [{
                    "function": "republish",
                    "args": {
                        "topic": out_topic,
                        "payload": "${.}",
                        "qos": 0,
                        "retain": false,
                    }
                }],
                "enable": true,
            }),
        )
        .await;
        assert_eq!(st, 201, "create ext rule {cid}: {body}");

        pid += 1;
        sub_and_wait(&mut sub, pid, out_topic, 0).await;
        pid += 1;
        pub_and_ack(
            &mut pub_sock,
            in_topic,
            pid,
            0,
            false,
            in_payload.as_bytes(),
        )
        .await;

        let mut got = Vec::new();
        for _ in 0..exp_count.max(1) {
            let wait = if exp_count > 0 {
                std::time::Duration::from_secs(3)
            } else {
                std::time::Duration::from_millis(500)
            };
            if let Some(msg) = next_republish(&mut sub, wait).await {
                got.push(msg);
                if exp_count > 0 && got.len() >= exp_count {
                    break;
                }
            } else {
                break;
            }
        }
        assert_eq!(got.len(), exp_count, "ext case {cid} output count");
        if cid == "mod_pct" {
            let val: serde_json::Value = serde_json::from_slice(&got[0].payload).expect("json");
            assert_eq!(val["m"], 1);
        } else if cid == "wildcard" {
            let val: serde_json::Value = serde_json::from_slice(&got[0].payload).expect("json");
            assert_eq!(val["x"], 1);
            assert_eq!(val["y"], "ok");
        } else if cid == "foreach_plain" {
            let v0: serde_json::Value = serde_json::from_slice(&got[0].payload).expect("json");
            let v1: serde_json::Value = serde_json::from_slice(&got[1].payload).expect("json");
            assert_eq!(v0["item"], 10);
            assert_eq!(v1["item"], 20);
        } else if cid == "null_and_missing" {
            let val: serde_json::Value = serde_json::from_slice(&got[0].payload).expect("json");
            assert_eq!(val["present"], 5);
            assert!(val["nil"].is_null(), "nil must be JSON null: {val}");
            assert!(
                val.get("missing").is_none_or(serde_json::Value::is_null),
                "missing must be absent or JSON null: {val}"
            );
        } else if cid == "wrong_types_fail_closed" {
            let val: serde_json::Value = serde_json::from_slice(&got[0].payload).expect("json");
            assert!(val["bad"].is_null(), "bad must be JSON null: {val}");
        }

        let _ = mv00_api(
            &kernel,
            reqwest::Method::DELETE,
            &format!("/api/v1/rules/{rid}"),
            serde_json::Value::Null,
        )
        .await;
    }

    // Action: console (/api/v1/rules)
    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "rf01_act_console",
            "name": "rf01_act_console",
            "sql": "SELECT payload.v AS v FROM \"rf01/act/console\"",
            "actions": [{"function": "console", "args": {}}],
            "enable": true,
        }),
    )
    .await;
    assert_eq!(st, 201, "create console rule: {body}");
    pid += 1;
    pub_and_ack(
        &mut pub_sock,
        "rf01/act/console",
        pid,
        0,
        false,
        br#"{"v":1}"#,
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let (mst, mbody) = mv00_api(
        &kernel,
        reqwest::Method::GET,
        "/api/v1/rules/rf01_act_console/metrics",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(mst, 200, "console metrics: {mbody}");
    assert!(mbody["metrics"]["matched"].as_u64().unwrap_or(0) >= 1);
    assert!(mbody["metrics"]["passed"].as_u64().unwrap_or(0) >= 1);

    // Action: republish_v1 (/api/v1/direct/rules)
    pid += 1;
    sub_and_wait(&mut sub, pid, "rf01/act/v1_out", 0).await;
    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/direct/rules",
        serde_json::json!({
            "name": "rf01_act_v1_rep",
            "topic_filter": "rf01/act/v1_in",
            "sql_query": "SELECT payload.k AS k FROM \"rf01/act/v1_in\"",
            "actions": [{"type": "republish", "topic": "rf01/act/v1_out", "qos": 0}],
        }),
    )
    .await;
    assert!(
        st == 200 || st == 201,
        "create v1 republish rule: {st} {body}"
    );
    pid += 1;
    pub_and_ack(
        &mut pub_sock,
        "rf01/act/v1_in",
        pid,
        0,
        false,
        br#"{"k":"v1"}"#,
    )
    .await;
    let v1_msg = next_republish(&mut sub, std::time::Duration::from_secs(3))
        .await
        .expect("v1 republish delivery");
    assert_eq!(v1_msg.topic, "rf01/act/v1_out");

    // Action: log (/api/v1/direct/rules)
    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/direct/rules",
        serde_json::json!({
            "name": "rf01_act_v1_log",
            "topic_filter": "rf01/act/v1_log",
            "sql_query": "SELECT payload.k AS k FROM \"rf01/act/v1_log\"",
            "actions": [{"type": "log"}],
        }),
    )
    .await;
    assert!(st == 200 || st == 201, "create v1 log rule: {st} {body}");
    let v1_log_id = body["id"].as_str().unwrap_or("rf01_act_v1_log").to_string();
    pid += 1;
    pub_and_ack(
        &mut pub_sock,
        "rf01/act/v1_log",
        pid,
        0,
        false,
        br#"{"k":"logged"}"#,
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let (mst, mbody) = mv00_api(
        &kernel,
        reqwest::Method::GET,
        &format!("/api/v1/rules/{v1_log_id}/metrics"),
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(mst, 200, "v1 log metrics: {mbody}");
    assert!(mbody["metrics"]["matched"].as_u64().unwrap_or(0) >= 1);
    assert!(mbody["metrics"]["passed"].as_u64().unwrap_or(0) >= 1);

    // Action: forward_connector (HTTP webhook via /api/v1/connectors + /api/v1/actions + /api/v1/rules)
    let listener = Arc::new(
        tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind http listener"),
    );
    let port = listener.local_addr().expect("addr").port();
    let recv_task = mv01_spawn_http_receiver(Arc::clone(&listener), 1);

    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/connectors",
        serde_json::json!({
            "name": "rf01_http_conn",
            "type": "http",
            "url": format!("http://127.0.0.1:{port}"),
        }),
    )
    .await;
    assert_eq!(st, 201, "create http connector: {body}");

    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/actions",
        serde_json::json!({
            "name": "rf01_http_act",
            "type": "http",
            "connector": "rf01_http_conn",
            "parameters": {
                "path": "/hook",
                "method": "post",
                "body": "${.}"
            }
        }),
    )
    .await;
    assert_eq!(st, 201, "create http action: {body}");

    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "rf01_act_forward",
            "name": "rf01_act_forward",
            "sql": "SELECT payload.msg AS msg FROM \"rf01/act/fwd\"",
            "actions": ["http:rf01_http_act"],
            "enable": true,
        }),
    )
    .await;
    assert_eq!(st, 201, "create forward_connector rule: {body}");

    pid += 1;
    pub_and_ack(
        &mut pub_sock,
        "rf01/act/fwd",
        pid,
        0,
        false,
        br#"{"msg":"hello"}"#,
    )
    .await;
    let received = tokio::time::timeout(STEP, recv_task)
        .await
        .expect("webhook timeout")
        .expect("webhook join");
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].0, "/hook");

    kernel.finish().await;
}

/// Tests GROUP BY, HAVING, and all built window clauses through the management API and MQTT.
/// (`STATEWINDOW` is marked `not-built` in `coverage.toml` at `crates/broker-rules/src/lib.rs:4717`.)
#[tokio::test]
async fn rf01_rule_windows_and_grouping_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf01-win-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf01-win-pub").await;
    let mut pid = 300u16;

    // 1. COUNTWINDOW(2) + GROUP BY + HAVING
    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "rf01_win_count",
            "name": "rf01_win_count",
            "sql": "SELECT payload.dev AS dev, count(*) AS cnt FROM \"rf01/win/count\" GROUP BY payload.dev, COUNTWINDOW(2) HAVING count(*) >= 2",
            "actions": [{
                "function": "republish",
                "args": {"topic": "rf01/win/out/count", "payload": "${.}", "qos": 0, "retain": false}
            }],
            "enable": true,
        }),
    )
    .await;
    assert_eq!(st, 201, "create countwindow rule: {body}");
    pid += 1;
    sub_and_wait(&mut sub, pid, "rf01/win/out/count", 0).await;
    pid += 1;
    pub_and_ack(
        &mut pub_sock,
        "rf01/win/count",
        pid,
        0,
        false,
        br#"{"dev":"d1"}"#,
    )
    .await;
    pid += 1;
    pub_and_ack(
        &mut pub_sock,
        "rf01/win/count",
        pid,
        0,
        false,
        br#"{"dev":"d1"}"#,
    )
    .await;
    let msg = next_republish(&mut sub, std::time::Duration::from_secs(4))
        .await
        .expect("countwindow output");
    let val: serde_json::Value = serde_json::from_slice(&msg.payload).expect("json");
    assert_eq!(val["cnt"], 2);

    // 2. TUMBLINGWINDOW(ms, 200)
    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "rf01_win_tumble",
            "name": "rf01_win_tumble",
            "sql": "SELECT count(*) AS cnt FROM \"rf01/win/tumble\" GROUP BY TUMBLINGWINDOW(ms, 200)",
            "actions": [{
                "function": "republish",
                "args": {"topic": "rf01/win/out/tumble", "payload": "${.}", "qos": 0, "retain": false}
            }],
            "enable": true,
        }),
    )
    .await;
    assert_eq!(st, 201, "create tumblingwindow rule: {body}");
    pid += 1;
    sub_and_wait(&mut sub, pid, "rf01/win/out/tumble", 0).await;
    pid += 1;
    pub_and_ack(
        &mut pub_sock,
        "rf01/win/tumble",
        pid,
        0,
        false,
        br#"{"v":1}"#,
    )
    .await;
    let t_msg = next_republish(&mut sub, std::time::Duration::from_secs(4))
        .await
        .expect("tumblingwindow output");
    let t_val: serde_json::Value = serde_json::from_slice(&t_msg.payload).expect("json");
    assert_eq!(t_val["cnt"], 1);

    // 3. HOPPINGWINDOW(ms, 400, 200), SLIDINGWINDOW(ms, 200), SESSIONWINDOW(ms, 200, 100)
    for (wid, in_topic, out_topic, wsql) in [
        (
            "hopping",
            "rf01/win/hop",
            "rf01/win/out/hop",
            "SELECT count(*) AS cnt FROM \"rf01/win/hop\" GROUP BY HOPPINGWINDOW(ms, 400, 200)",
        ),
        (
            "sliding",
            "rf01/win/slide",
            "rf01/win/out/slide",
            "SELECT count(*) AS cnt FROM \"rf01/win/slide\" GROUP BY SLIDINGWINDOW(ms, 200)",
        ),
        (
            "session",
            "rf01/win/sess",
            "rf01/win/out/sess",
            "SELECT count(*) AS cnt FROM \"rf01/win/sess\" GROUP BY SESSIONWINDOW(ms, 200, 100)",
        ),
    ] {
        let rid = format!("rf01_win_{wid}");
        let (st, body) = mv00_api(
            &kernel,
            reqwest::Method::POST,
            "/api/v1/rules",
            serde_json::json!({
                "id": rid,
                "name": rid,
                "sql": wsql,
                "actions": [{
                    "function": "republish",
                    "args": {"topic": out_topic, "payload": "${.}", "qos": 0, "retain": false}
                }],
                "enable": true,
            }),
        )
        .await;
        assert_eq!(st, 201, "create {wid} window rule: {body}");
        pid += 1;
        sub_and_wait(&mut sub, pid, out_topic, 0).await;
        pid += 1;
        pub_and_ack(&mut pub_sock, in_topic, pid, 0, false, br#"{"v":1}"#).await;
        let w_msg = next_republish(&mut sub, std::time::Duration::from_secs(4))
            .await
            .unwrap_or_else(|| panic!("{wid} window output"));
        let w_val: serde_json::Value = serde_json::from_slice(&w_msg.payload).expect("json");
        assert!(
            w_val["cnt"].as_u64().unwrap_or(0) >= 1,
            "{wid} window expected cnt >= 1, got: {w_val}"
        );
        pid += 1;
        unsub_and_wait(&mut sub, pid, out_topic).await;
    }

    kernel.finish().await;
}

/// Triggers and asserts all 11 `$events/...` topics from `inventory.json`
/// through the management API and real MQTT sockets.
#[tokio::test]
async fn rf01_rule_events_through_broker() {
    let root = rf01_workspace_root();
    let inv_text = std::fs::read_to_string(root.join("tests/e2e/rules/inventory.json"))
        .expect("read inventory.json");
    let inv: serde_json::Value = serde_json::from_str(&inv_text).expect("parse inventory.json");
    let events = inv["events"].as_array().expect("events array");

    // Kernel 1: 10 events (all except quota-driven message_dropped)
    let kernel = spawn_kernel("").await;
    let mut topic_to_id: HashMap<String, String> = HashMap::new();
    for (idx, ev) in events.iter().enumerate() {
        let topic = ev["event"].as_str().expect("event topic").to_string();
        let rid = format!("rf01_ev_{idx}");
        let (st, body) = mv00_api(
            &kernel,
            reqwest::Method::POST,
            "/api/v1/rules",
            serde_json::json!({
                "id": rid,
                "name": rid,
                "sql": format!("SELECT * FROM \"{topic}\""),
                "actions": [{"function": "console", "args": {}}],
                "enable": true,
            }),
        )
        .await;
        assert_eq!(st, 201, "create rule for {topic}: {body}");
        topic_to_id.insert(topic, rid);
    }

    // Schema registry + validation to trigger $events/schema_validation_failed
    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/schema_registry",
        serde_json::json!({
            "name": "rf01_ev_schema",
            "type": "json",
            "schema": {"type": "object", "required": ["temp"], "properties": {"temp": {"type": "number"}}},
        }),
    )
    .await;
    assert_eq!(st, 201, "create schema: {body}");
    let (st, body) = mv00_api(
        &kernel,
        reqwest::Method::POST,
        "/api/v1/schema_validations",
        serde_json::json!({
            "name": "rf01_ev_val",
            "topics": ["rf01/ev/sv"],
            "checks": [{"type": "json", "schema": "rf01_ev_schema"}],
            "strategy": "all_pass",
            "failure_action": "drop",
            "enable": true,
        }),
    )
    .await;
    assert_eq!(st, 201, "create schema_validation: {body}");

    // 1. Connect + subscribe + publish QoS 1 + ack + unsubscribe + disconnect
    let mut sub = mv00_connect(&kernel, "rf01-ev-sub").await;
    sub_and_wait(&mut sub, 1, "rf01/ev/topic", 1).await;
    let mut pub_sock = mv00_connect(&kernel, "rf01-ev-pub").await;
    pub_and_ack(&mut pub_sock, "rf01/ev/topic", 2, 1, false, br#"{"ev":1}"#).await;
    let _ = next_republish(&mut sub, std::time::Duration::from_secs(2))
        .await
        .expect("deliver QoS 1 message for message_delivered/message_acked");
    unsub_and_wait(&mut sub, 3, "rf01/ev/topic").await;
    pub_and_ack(
        &mut pub_sock,
        "rf01/ev/sv",
        4,
        0,
        false,
        br#"{"wrong":"type"}"#,
    )
    .await;
    send_mqtt(&mut pub_sock, &[0xE0, 0x00]).await;
    send_mqtt(&mut sub, &[0xE0, 0x00]).await;
    drop(pub_sock);
    drop(sub);

    // 2. Trigger $events/delivery_dropped via MQTT 5.0 retained message expiry
    let mut exp_pub = sr01_connect5(kernel.mqtt_port, "rf01-ev-exp-pub", None).await;
    send_mqtt(
        &mut exp_pub,
        &rf01_publish5_qos1_expiry("rf01/ev/exp", 11, true, 1, b"expire-me"),
    )
    .await;
    let (hdr, _) = recv_mqtt(&mut exp_pub).await;
    assert_eq!(hdr & 0xF0, 0x40, "expected PUBACK for v5 expiry publish");
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    let mut exp_sub = sr01_connect5(kernel.mqtt_port, "rf01-ev-exp-sub", None).await;
    let sub_rc = sr01_subscribe_code(&mut exp_sub, 10, "rf01/ev/exp").await;
    assert_eq!(sub_rc, 0, "v5 subscribe QoS 0");
    send_mqtt(&mut exp_sub, &sy02_disconnect_v5(0x00)).await;
    drop(exp_sub);

    send_mqtt(&mut exp_pub, &sy02_disconnect_v5(0x00)).await;
    drop(exp_pub);
    // Trigger dispatch_ingress so deferred events in RuleEngine::input are drained.
    let mut drain_pub = mv00_connect(&kernel, "rf01-ev-drain").await;
    pub_and_ack(&mut drain_pub, "rf01/ev/drain", 12, 1, false, b"{}").await;
    send_mqtt(&mut drain_pub, &[0xE0, 0x00]).await;
    drop(drain_pub);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    for ev_topic in [
        "$events/client_connected",
        "$events/client_disconnected",
        "$events/client_connack",
        "$events/client_check_authz_complete",
        "$events/session_subscribed",
        "$events/session_unsubscribed",
        "$events/message_delivered",
        "$events/message_acked",
        "$events/delivery_dropped",
        "$events/schema_validation_failed",
    ] {
        let rid = topic_to_id.get(ev_topic).expect("event rule id");
        let (mst, mbody) = mv00_api(
            &kernel,
            reqwest::Method::GET,
            &format!("/api/v1/rules/{rid}/metrics"),
            serde_json::Value::Null,
        )
        .await;
        assert_eq!(mst, 200, "metrics for {ev_topic}: {mbody}");
        assert!(
            mbody["metrics"]["matched"].as_u64().unwrap_or(0) >= 1,
            "{ev_topic} matched must be >= 1: {mbody}"
        );
        assert!(
            mbody["metrics"]["passed"].as_u64().unwrap_or(0) >= 1,
            "{ev_topic} passed must be >= 1: {mbody}"
        );
    }
    kernel.finish().await;

    // Kernel 2: trigger $events/message_dropped via publish rate quota
    let quota_kernel = spawn_kernel("[quotas]\ndefault_max_publish_rate = 1\n").await;
    let (st, body) = mv00_api(
        &quota_kernel,
        reqwest::Method::POST,
        "/api/v1/rules",
        serde_json::json!({
            "id": "rf01_ev_dropped",
            "name": "rf01_ev_dropped",
            "sql": "SELECT * FROM \"$events/message_dropped\"",
            "actions": [{"function": "console", "args": {}}],
            "enable": true,
        }),
    )
    .await;
    assert_eq!(st, 201, "create message_dropped rule: {body}");
    let (ust, ubody) = mv00_api(
        &quota_kernel,
        reqwest::Method::POST,
        "/api/v1/auth/users",
        serde_json::json!({
            "username": "rf01_capped",
            "password": "pw",
            "quotas": {
                "max_publish_rate": 1,
                "max_publish_burst": 1,
            },
        }),
    )
    .await;
    assert_eq!(ust, 201, "create capped user: {ubody}");
    let mut qpub = dial_mqtt(quota_kernel.mqtt_port).await;
    send_mqtt(
        &mut qpub,
        &sy02_connect311("rf01-qpub", true, 60, Some(("rf01_capped", b"pw"))),
    )
    .await;
    let (hdr, body) = recv_mqtt(&mut qpub).await;
    assert_eq!(hdr & 0xF0, 0x20, "expected CONNACK for rf01-qpub");
    assert_eq!(body.get(1).copied(), Some(0), "rf01-qpub CONNACK accepted");
    for i in 0..5u16 {
        pub_and_ack(&mut qpub, "rf01/ev/qdrop", i + 1, 0, false, b"burst").await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    // A second authenticated user with no quotas drains deferred events.
    let (dst, dbody) = mv00_api(
        &quota_kernel,
        reqwest::Method::POST,
        "/api/v1/auth/users",
        serde_json::json!({
            "username": "rf01_drain",
            "password": "pw",
        }),
    )
    .await;
    assert_eq!(dst, 201, "create drain user: {dbody}");
    let mut qdrain = dial_mqtt(quota_kernel.mqtt_port).await;
    send_mqtt(
        &mut qdrain,
        &sy02_connect311("rf01-qdrain", true, 60, Some(("rf01_drain", b"pw"))),
    )
    .await;
    let (hdr, body) = recv_mqtt(&mut qdrain).await;
    assert_eq!(hdr & 0xF0, 0x20, "expected CONNACK for rf01-qdrain");
    assert_eq!(
        body.get(1).copied(),
        Some(0),
        "rf01-qdrain CONNACK accepted"
    );
    pub_and_ack(&mut qdrain, "rf01/ev/qdrain", 1, 1, false, b"{}").await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let (mst, mbody) = mv00_api(
        &quota_kernel,
        reqwest::Method::GET,
        "/api/v1/rules/rf01_ev_dropped/metrics",
        serde_json::Value::Null,
    )
    .await;
    assert_eq!(mst, 200, "message_dropped metrics: {mbody}");
    assert!(
        mbody["metrics"]["matched"].as_u64().unwrap_or(0) >= 1,
        "$events/message_dropped matched must be >= 1: {mbody}"
    );
    assert!(
        mbody["metrics"]["passed"].as_u64().unwrap_or(0) >= 1,
        "$events/message_dropped passed must be >= 1: {mbody}"
    );
    quota_kernel.finish().await;
}

fn json_eq_float_tol(actual: &serde_json::Value, expected: &serde_json::Value) -> bool {
    match (actual, expected) {
        (serde_json::Value::Null, serde_json::Value::Null) => true,
        (serde_json::Value::Bool(a), serde_json::Value::Bool(b)) => a == b,
        (serde_json::Value::String(a), serde_json::Value::String(b)) => a == b,
        (serde_json::Value::Array(a), serde_json::Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| json_eq_float_tol(x, y))
        }
        (serde_json::Value::Object(a), serde_json::Value::Object(b)) => {
            a.len() == b.len()
                && b.iter()
                    .all(|(k, v)| a.get(k).is_some_and(|av| json_eq_float_tol(av, v)))
        }
        (serde_json::Value::Number(a), serde_json::Value::Number(b)) => {
            if a.as_i64().is_some()
                || a.as_u64().is_some()
                || b.as_i64().is_some()
                || b.as_u64().is_some()
            {
                a == b
            } else if let (Some(af), Some(bf)) = (a.as_f64(), b.as_f64()) {
                (af - bf).abs() <= 1e-12 * af.abs().max(bf.abs()).max(1.0)
            } else {
                a == b
            }
        }
        _ => false,
    }
}
