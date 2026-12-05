use super::rules_rf01::{next_republish, pub_and_ack, sub_and_wait};
use super::*;

struct RuleCase<'a> {
    rid: &'a str,
    sql: &'a str,
    in_topic: &'a str,
    in_payload: &'a [u8],
    qos: u8,
    retain: bool,
    rep_topic: &'a str,
}

/// Helper: create one republish rule, publish one MQTT message, and return the
/// decoded JSON payload of the republished message.
async fn eval_rule_once(
    kernel: &Kernel,
    sub: &mut tokio::net::TcpStream,
    pub_sock: &mut tokio::net::TcpStream,
    pid: &mut u16,
    case: RuleCase<'_>,
) -> serde_json::Value {
    let RuleCase {
        rid,
        sql,
        in_topic,
        in_payload,
        qos,
        retain,
        rep_topic,
    } = case;
    let (st, body) = mv00_api(
        kernel,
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
    assert_eq!(st, 201, "create rule {rid}: {body}");

    *pid += 1;
    sub_and_wait(sub, *pid, rep_topic, 1).await;
    *pid += 1;
    pub_and_ack(pub_sock, in_topic, *pid, qos, retain, in_payload).await;

    let msg = next_republish(sub, std::time::Duration::from_secs(3))
        .await
        .unwrap_or_else(|| panic!("rule {rid}: missing republished message"));
    let val: serde_json::Value = serde_json::from_slice(&msg.payload)
        .unwrap_or_else(|e| panic!("rule {rid}: invalid JSON output: {e}"));

    let (del_st, _) = mv00_api(
        kernel,
        reqwest::Method::DELETE,
        &format!("/api/v5/rules/{rid}"),
        serde_json::Value::Null,
    )
    .await;
    assert!(
        del_st == 200 || del_st == 204,
        "delete rule {rid}: {del_st}"
    );

    val
}

/// Tests `payload()`, `payload(path)`, `topic(n)`, `qos()`, `null()`,
/// `coalesce(...)`, and `coalesce_ne(...)` edge and wrong-type inputs
/// end-to-end through real MQTT sockets.
#[tokio::test]
async fn rf2_01_payload_and_null_functions_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-pn").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-pn").await;
    let mut pid = 10u16;

    // payload() on JSON object (D-010: decoded JSON object)
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_p_json",
            sql: "SELECT payload() AS v FROM \"rf2/e/p_json\"",
            in_topic: "rf2/e/p_json",
            in_payload: br#"{"a":1,"big":9007199254740993}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/p_json",
        },
    )
    .await;
    assert_eq!(out["v"]["a"], 1);
    assert_eq!(out["v"]["big"], 9007199254740993_i64);

    // payload() on empty and Unicode raw payloads
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_p_emp",
            sql: "SELECT payload() AS v FROM \"rf2/e/p_emp\"",
            in_topic: "rf2/e/p_emp",
            in_payload: b"",
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/p_emp",
        },
    )
    .await;
    assert_eq!(out["v"], "");

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_p_uni",
            sql: "SELECT payload() AS v FROM \"rf2/e/p_uni\"",
            in_topic: "rf2/e/p_uni",
            in_payload: "héllo 🌍".as_bytes(),
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/p_uni",
        },
    )
    .await;
    assert_eq!(out["v"], "héllo 🌍");

    // payload(path) edges: missing, empty path, null arg, wrong type, non-JSON
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_pp_edges",
            sql: "SELECT payload('a.miss') AS miss, payload('') AS emp, payload(null) AS narg, payload(123) AS wt FROM \"rf2/e/pp_edges\"",
            in_topic: "rf2/e/pp_edges",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/pp_edges",
        },
    )
    .await;
    assert_eq!(out["miss"], serde_json::Value::Null);
    assert_eq!(out["emp"], serde_json::Value::Null);
    assert_eq!(out["narg"], serde_json::Value::Null);
    assert_eq!(out["wt"], serde_json::Value::Null);

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_pp_nj",
            sql: "SELECT payload('a') AS v FROM \"rf2/e/pp_nj\"",
            in_topic: "rf2/e/pp_nj",
            in_payload: b"plain text",
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/pp_nj",
        },
    )
    .await;
    assert_eq!(out["v"], serde_json::Value::Null);

    // topic(n) edges: 0, negative, out-of-range, very large, null, wrong type
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_tn_edges",
            sql: "SELECT topic(0) AS z, topic(-1) AS neg, topic(99) AS oor, topic(999999999) AS big, topic(null) AS n, topic('abc') AS wt FROM \"rf2/e/tn_edges\"",
            in_topic: "rf2/e/tn_edges",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/tn_edges",
        },
    )
    .await;
    assert_eq!(out["z"], serde_json::Value::Null);
    assert_eq!(out["neg"], serde_json::Value::Null);
    assert_eq!(out["oor"], serde_json::Value::Null);
    assert_eq!(out["big"], serde_json::Value::Null);
    assert_eq!(out["n"], serde_json::Value::Null);
    assert_eq!(out["wt"], serde_json::Value::Null);

    // qos(1) wrong arity, null(), null(1)
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_null_qos",
            sql: "SELECT qos(1) AS qb, null() AS nv, null(1) AS nb FROM \"rf2/e/nq\"",
            in_topic: "rf2/e/nq",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/nq",
        },
    )
    .await;
    assert_eq!(out["qb"], serde_json::Value::Null);
    assert_eq!(out["nv"], serde_json::Value::Null);
    assert_eq!(out["nb"], serde_json::Value::Null);

    // coalesce(...) and coalesce_ne(...) edges (variadic, single, all-null)
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_coal_edges",
            sql: "SELECT coalesce(null(), null()) AS an, coalesce(payload.miss, payload.a, 'd') AS var, coalesce(42) AS one, coalesce_ne('', null(), 'ok') AS ne_var, coalesce_ne('', null()) AS ne_all, coalesce_ne('') AS ne_emp, coalesce_ne(42) AS ne_one FROM \"rf2/e/coal\"",
            in_topic: "rf2/e/coal",
            in_payload: br#"{"a":7}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/coal",
        },
    )
    .await;
    assert_eq!(out["an"], serde_json::Value::Null);
    assert_eq!(out["var"], 7);
    assert_eq!(out["one"], 42);
    assert_eq!(out["ne_var"], "ok");
    assert_eq!(out["ne_all"], serde_json::Value::Null);
    assert_eq!(out["ne_emp"], serde_json::Value::Null);
    assert_eq!(out["ne_one"], 42);

    kernel.finish().await;
}

/// Tests `contains_topic` (2-arg and 3-arg) and `contains_topic_match`
/// (2-arg and 3-arg) end-to-end through real MQTT sockets (D-011).
#[tokio::test]
async fn rf2_01_contains_topic_functions_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-ct").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-ct").await;
    let mut pid = 100u16;

    // contains_topic(filters, topic)
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_ct2",
            sql: "SELECT contains_topic(payload.f, 'a/b') AS hit, contains_topic(payload.f, 'c/x') AS nowild, contains_topic(payload.empty, 'a/b') AS earr, contains_topic(payload.es, '') AS estr, contains_topic(payload.uni, '传感/温度') AS uni, contains_topic(null, 'a/b') AS n1, contains_topic(payload.f, null) AS n2, contains_topic(123, 'a/b') AS wt1, contains_topic(payload.f, 123) AS wt2 FROM \"rf2/e/ct2\"",
            in_topic: "rf2/e/ct2",
            in_payload: r#"{"f":["a/b","c/+"],"empty":[],"es":[""],"uni":["传感/温度"]}"#.as_bytes(),
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/ct2",
        },
    )
    .await;
    assert_eq!(out["hit"], true);
    assert_eq!(out["nowild"], false);
    assert_eq!(out["earr"], false);
    assert_eq!(out["estr"], true);
    assert_eq!(out["uni"], true);
    assert_eq!(out["n1"], serde_json::Value::Null);
    assert_eq!(out["n2"], serde_json::Value::Null);
    assert_eq!(out["wt1"], serde_json::Value::Null);
    assert_eq!(out["wt2"], serde_json::Value::Null);

    // contains_topic(filters, topic, qos)
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_ct3",
            sql: "SELECT contains_topic(payload.f, 'a/b', 1) AS hit, contains_topic(payload.f, 'a/b', 0) AS qmiss, contains_topic(payload.f0, 'a/b', 0) AS q0, contains_topic(payload.f, 'a/b', -1) AS qneg, contains_topic(payload.f, 'a/b', 99) AS qbig, contains_topic(payload.empty, 'a/b', 1) AS earr, contains_topic(payload.f, 'a/b', null) AS n3, contains_topic(payload.f, 'a/b', 'bad') AS wt3 FROM \"rf2/e/ct3\"",
            in_topic: "rf2/e/ct3",
            in_payload: br#"{"f":[{"topic":"a/b","qos":1}],"f0":[{"topic":"a/b","qos":0}],"empty":[]}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/ct3",
        },
    )
    .await;
    assert_eq!(out["hit"], true);
    assert_eq!(out["qmiss"], false);
    assert_eq!(out["q0"], true);
    assert_eq!(out["qneg"], false);
    assert_eq!(out["qbig"], false);
    assert_eq!(out["earr"], false);
    assert_eq!(out["n3"], serde_json::Value::Null);
    assert_eq!(out["wt3"], serde_json::Value::Null);

    // contains_topic_match(filters, topic)
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_ctm2",
            sql: "SELECT contains_topic_match(payload.f, 'a/x') AS hit1, contains_topic_match(payload.f, 'b/x/y') AS hit2, contains_topic_match(payload.f1, 'a/x/y') AS miss, contains_topic_match(payload.empty, 'a/b') AS earr, contains_topic_match(payload.es, '') AS estr, contains_topic_match(payload.uni, '传感/温度') AS uni, contains_topic_match(null, 'a/b') AS n1, contains_topic_match(123, 'a/b') AS wt1, contains_topic_match(payload.f, 123) AS wt2 FROM \"rf2/e/ctm2\"",
            in_topic: "rf2/e/ctm2",
            in_payload: r#"{"f":["a/+","b/#"],"f1":["a/+"],"empty":[],"es":[""],"uni":["传感/+"]}"#.as_bytes(),
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/ctm2",
        },
    )
    .await;
    assert_eq!(out["hit1"], true);
    assert_eq!(out["hit2"], true);
    assert_eq!(out["miss"], false);
    assert_eq!(out["earr"], false);
    assert_eq!(out["estr"], true);
    assert_eq!(out["uni"], true);
    assert_eq!(out["n1"], serde_json::Value::Null);
    assert_eq!(out["wt1"], serde_json::Value::Null);
    assert_eq!(out["wt2"], serde_json::Value::Null);

    // contains_topic_match(filters, topic, qos)
    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_ctm3",
            sql: "SELECT contains_topic_match(payload.f, 'a/x', 1) AS hit, contains_topic_match(payload.f, 'a/x', 2) AS qmiss, contains_topic_match(payload.f0, 'a/x', 0) AS q0, contains_topic_match(payload.f, 'a/x', -1) AS qneg, contains_topic_match(payload.f, 'a/x', 99) AS qbig, contains_topic_match(payload.f, 'a/x', null) AS n3, contains_topic_match(payload.f, 'a/x', 'bad') AS wt3 FROM \"rf2/e/ctm3\"",
            in_topic: "rf2/e/ctm3",
            in_payload: br#"{"f":[{"topic":"a/+","qos":1}],"f0":[{"topic":"a/+","qos":0}]}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/ctm3",
        },
    )
    .await;
    assert_eq!(out["hit"], true);
    assert_eq!(out["qmiss"], false);
    assert_eq!(out["q0"], true);
    assert_eq!(out["qneg"], false);
    assert_eq!(out["qbig"], false);
    assert_eq!(out["n3"], serde_json::Value::Null);
    assert_eq!(out["wt3"], serde_json::Value::Null);

    kernel.finish().await;
}

/// Form/range check for `msgid()` on QoS 1 publish.
#[tokio::test]
#[ignore = "defect: apply_rule does not receive msg_id on MQTT publish path"]
async fn rf2_01_msgid_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-mid").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-mid").await;
    let mut pid = 200u16;

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_msgid",
            sql: "SELECT msgid() AS v FROM \"rf2/e/msgid\"",
            in_topic: "rf2/e/msgid",
            in_payload: br#"{"a":1}"#,
            qos: 1,
            retain: false,
            rep_topic: "rf2/o/msgid",
        },
    )
    .await;
    let id = out["v"].as_str().expect("msgid() must return string");
    assert!(!id.is_empty() && id.chars().all(|c| c.is_ascii_hexdigit()));

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: apply_rule does not receive flags/retain/dup on MQTT publish path"]
async fn rf2_01_flags_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-flags").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-flags").await;
    let mut pid = 210u16;

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_flags",
            sql: "SELECT flags() AS v FROM \"rf2/e/flags\"",
            in_topic: "rf2/e/flags",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: true,
            rep_topic: "rf2/o/flags",
        },
    )
    .await;
    assert_eq!(out["v"]["retain"], true);
    assert_eq!(out["v"]["dup"], false);

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: apply_rule does not receive flags/retain/dup on MQTT publish path"]
async fn rf2_01_flag_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-flag").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-flag").await;
    let mut pid = 220u16;

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_flag",
            sql: "SELECT flag('retain') AS r, flag('dup') AS d FROM \"rf2/e/flag\"",
            in_topic: "rf2/e/flag",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: true,
            rep_topic: "rf2/o/flag",
        },
    )
    .await;
    assert_eq!(out["r"], true);
    assert_eq!(out["d"], false);

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: apply_rule does not receive client_id on MQTT publish path"]
async fn rf2_01_clientid_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-cid").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-cid").await;
    let mut pid = 230u16;

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_cid",
            sql: "SELECT clientid() AS v FROM \"rf2/e/cid\"",
            in_topic: "rf2/e/cid",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/cid",
        },
    )
    .await;
    assert_eq!(out["v"], "rf2-pub-cid");

    kernel.finish().await;
}

/// Form/range check for `clientip()`.
#[tokio::test]
#[ignore = "defect: apply_rule does not receive peerhost on MQTT publish path"]
async fn rf2_01_clientip_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-cip").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-cip").await;
    let mut pid = 240u16;

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_cip",
            sql: "SELECT clientip() AS v FROM \"rf2/e/cip\"",
            in_topic: "rf2/e/cip",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/cip",
        },
    )
    .await;
    let ip = out["v"].as_str().expect("clientip() must return string");
    assert!(ip.parse::<std::net::IpAddr>().is_ok(), "invalid IP: {ip}");

    kernel.finish().await;
}

/// Form/range check for `peerhost()`.
#[tokio::test]
#[ignore = "defect: apply_rule does not receive peerhost on MQTT publish path"]
async fn rf2_01_peerhost_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-ph").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-pub-ph").await;
    let mut pid = 250u16;

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_ph",
            sql: "SELECT peerhost() AS v FROM \"rf2/e/ph\"",
            in_topic: "rf2/e/ph",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/ph",
        },
    )
    .await;
    let ip = out["v"].as_str().expect("peerhost() must return string");
    assert!(ip.parse::<std::net::IpAddr>().is_ok(), "invalid IP: {ip}");

    kernel.finish().await;
}

#[tokio::test]
#[ignore = "defect: apply_rule does not receive username on MQTT publish path"]
async fn rf2_01_username_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-sub-un").await;
    let mut pub_sock = tokio::net::TcpStream::connect(("127.0.0.1", kernel.mqtt_port))
        .await
        .expect("connect");
    send_mqtt(
        &mut pub_sock,
        &sy02_connect311("rf2-pub-un", true, 60, Some(("rf2user", b"rf2pass"))),
    )
    .await;
    let (hdr, _body) = recv_mqtt(&mut pub_sock).await;
    assert_eq!(hdr & 0xF0, 0x20, "CONNACK");
    let mut pid = 260u16;

    let out = eval_rule_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        RuleCase {
            rid: "rf2_un",
            sql: "SELECT username() AS v FROM \"rf2/e/un\"",
            in_topic: "rf2/e/un",
            in_payload: br#"{"a":1}"#,
            qos: 0,
            retain: false,
            rep_topic: "rf2/o/un",
        },
    )
    .await;
    assert_eq!(out["v"], "rf2user");

    kernel.finish().await;
}

/// Runs all RF2-01 recorded expectations (`fn_*`) in `tests/e2e/rules/expected.json`
/// through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_01_expected_differential_cases_through_broker() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root")
        .to_path_buf();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let fn_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| c["id"].as_str().unwrap_or("").starts_with("fn_"))
        .collect();
    assert!(!fn_cases.is_empty(), "expected fn_* cases in expected.json");

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-exp-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-exp-pub").await;
    let mut pid = 300u16;

    for case in fn_cases {
        let cid = case["id"].as_str().expect("case id");
        let sql = case["sql"].as_str().expect("case sql");
        let in_topic = case["input"]["topic"].as_str().expect("input topic");
        let in_payload = serde_json::to_vec(&case["input"]["payload"]).expect("input payload");
        let in_qos = case["input"]["qos"].as_u64().unwrap_or(0) as u8;
        let in_retain = case["input"]["retain"].as_bool().unwrap_or(false);
        let rep_topic = case["republish"]["topic"].as_str().expect("rep topic");
        let expected_msgs = case["expected"].as_array().expect("expected array");
        assert_eq!(expected_msgs.len(), 1, "case {cid}: expected 1 message");

        let out = eval_rule_once(
            &kernel,
            &mut sub,
            &mut pub_sock,
            &mut pid,
            RuleCase {
                rid: &format!("rf2_exp_{cid}"),
                sql,
                in_topic,
                in_payload: &in_payload,
                qos: in_qos,
                retain: in_retain,
                rep_topic,
            },
        )
        .await;
        assert_eq!(
            &out, &expected_msgs[0]["payload"],
            "case {cid} payload mismatch"
        );
    }

    kernel.finish().await;
}
