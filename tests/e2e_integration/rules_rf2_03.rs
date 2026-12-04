use super::*;
use crate::rules_rf01::{
    next_republish, pub_and_ack, rf01_workspace_root, run_expected_case, sub_and_wait,
};

struct BitCase<'a> {
    rid: &'a str,
    sql: &'a str,
    in_topic: &'a str,
    in_payload: &'a [u8],
    rep_topic: &'a str,
}

async fn eval_bit_maybe(
    kernel: &Kernel,
    sub: &mut tokio::net::TcpStream,
    pub_sock: &mut tokio::net::TcpStream,
    pid: &mut u16,
    case: BitCase<'_>,
) -> Option<serde_json::Value> {
    let BitCase {
        rid,
        sql,
        in_topic,
        in_payload,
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
    pub_and_ack(pub_sock, in_topic, *pid, 0, false, in_payload).await;

    let out = next_republish(sub, std::time::Duration::from_millis(900))
        .await
        .map(|msg| {
            serde_json::from_slice(&msg.payload).unwrap_or_else(|_| {
                serde_json::Value::String(String::from_utf8_lossy(&msg.payload).into_owned())
            })
        });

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

    out
}

async fn eval_bit_once(
    kernel: &Kernel,
    sub: &mut tokio::net::TcpStream,
    pub_sock: &mut tokio::net::TcpStream,
    pid: &mut u16,
    case: BitCase<'_>,
) -> serde_json::Value {
    let rid = case.rid.to_string();
    eval_bit_maybe(kernel, sub, pub_sock, pid, case)
        .await
        .unwrap_or_else(|| panic!("expected republish for {rid}"))
}

/// Runs all RF2-03 recorded expectations (`rf2_03_*`) in `tests/e2e/rules/expected.json`
/// through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_03_expected_differential_cases_through_broker() {
    let root = rf01_workspace_root();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let rf2_03_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| c["id"].as_str().unwrap_or("").starts_with("rf2_03_"))
        .collect();
    assert!(
        !rf2_03_cases.is_empty(),
        "expected rf2_03_* cases in expected.json"
    );

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-03-exp-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-03-exp-pub").await;
    let mut pid = 100u16;

    for case in rf2_03_cases {
        run_expected_case(&kernel, &mut sub, &mut pub_sock, &mut pid, case).await;
    }

    kernel.finish().await;
}

/// Verifies null, missing-field, wrong-type, and out-of-range edge inputs for
/// all 13 bitwise and bit/byte functions through real MQTT sockets.
#[tokio::test]
async fn rf2_03_bit_edges_null_and_wrong_type_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-03-edge-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-03-edge-pub").await;
    let mut pid = 500u16;

    // Engine builtin bitwise functions: null, missing field, and wrong type
    // either fail evaluation (no republish) or return Null.
    let builtin_null_or_drop: [(&str, &str, &str); 12] = [
        (
            "bitnot_null",
            "SELECT bitnot(payload.i) AS v FROM \"rf2_03/e/bitnot_null\"",
            r#"{"i":null}"#,
        ),
        (
            "bitnot_miss",
            "SELECT bitnot(payload.m) AS v FROM \"rf2_03/e/bitnot_miss\"",
            r#"{"i":1}"#,
        ),
        (
            "bitnot_wrong",
            "SELECT bitnot(payload.i) AS v FROM \"rf2_03/e/bitnot_wrong\"",
            r#"{"i":"abc"}"#,
        ),
        (
            "bitand_null",
            "SELECT bitand(payload.x, payload.y) AS v FROM \"rf2_03/e/bitand_null\"",
            r#"{"x":null,"y":1}"#,
        ),
        (
            "bitand_miss",
            "SELECT bitand(payload.x, payload.m) AS v FROM \"rf2_03/e/bitand_miss\"",
            r#"{"x":1}"#,
        ),
        (
            "bitand_wrong",
            "SELECT bitand(payload.x, payload.y) AS v FROM \"rf2_03/e/bitand_wrong\"",
            r#"{"x":"a","y":1}"#,
        ),
        (
            "bitor_null",
            "SELECT bitor(payload.x, payload.y) AS v FROM \"rf2_03/e/bitor_null\"",
            r#"{"x":1,"y":null}"#,
        ),
        (
            "bitor_miss",
            "SELECT bitor(payload.m, payload.y) AS v FROM \"rf2_03/e/bitor_miss\"",
            r#"{"y":1}"#,
        ),
        (
            "bitor_wrong",
            "SELECT bitor(payload.x, payload.y) AS v FROM \"rf2_03/e/bitor_wrong\"",
            r#"{"x":1,"y":"b"}"#,
        ),
        (
            "bitxor_null",
            "SELECT bitxor(payload.x, payload.y) AS v FROM \"rf2_03/e/bitxor_null\"",
            r#"{"x":null,"y":null}"#,
        ),
        (
            "bitxor_miss",
            "SELECT bitxor(payload.x, payload.m) AS v FROM \"rf2_03/e/bitxor_miss\"",
            r#"{"x":1}"#,
        ),
        (
            "bitxor_wrong",
            "SELECT bitxor(payload.x, payload.y) AS v FROM \"rf2_03/e/bitxor_wrong\"",
            r#"{"x":"abc","y":1}"#,
        ),
    ];

    for (idx, (tag, sql, payload)) in builtin_null_or_drop.iter().enumerate() {
        let in_topic = format!("rf2_03/e/{tag}");
        let rep_topic = format!("rf2_03/eout/{tag}");
        let out = eval_bit_maybe(
            &kernel,
            &mut sub,
            &mut pub_sock,
            &mut pid,
            BitCase {
                rid: &format!("rf2_03_edge_{idx}_{tag}"),
                sql,
                in_topic: &in_topic,
                in_payload: payload.as_bytes(),
                rep_topic: &rep_topic,
            },
        )
        .await;
        if let Some(val) = out {
            assert_eq!(
                val["v"],
                serde_json::Value::Null,
                "case {tag} must yield Null when republished: {val}"
            );
        }
    }

    // Stdlib bit and byte functions: fail closed to Null on null, missing,
    // wrong-type, negative shift, overshift, or invalid subbits arguments.
    let stdlib_null_cases: [(&str, &str, &str, &str); 25] = [
        ("bitsl_neg_shift", "SELECT bitsl(payload.x, payload.n) AS v FROM \"rf2_03/s/bsl_ns\"", "rf2_03/s/bsl_ns", r#"{"x":8,"n":-1}"#),
        ("bitsl_overshift", "SELECT bitsl(payload.x, payload.n) AS v FROM \"rf2_03/s/bsl_os\"", "rf2_03/s/bsl_os", r#"{"x":1,"n":100}"#),
        ("bitsl_null", "SELECT bitsl(payload.x, payload.n) AS v FROM \"rf2_03/s/bsl_null\"", "rf2_03/s/bsl_null", r#"{"x":1,"n":null}"#),
        ("bitsl_miss", "SELECT bitsl(payload.x, payload.m) AS v FROM \"rf2_03/s/bsl_miss\"", "rf2_03/s/bsl_miss", r#"{"x":1}"#),
        ("bitsl_wrong", "SELECT bitsl(payload.x, payload.n) AS v FROM \"rf2_03/s/bsl_wrong\"", "rf2_03/s/bsl_wrong", r#"{"x":"a","n":2}"#),
        ("bitsr_neg_shift", "SELECT bitsr(payload.x, payload.n) AS v FROM \"rf2_03/s/bsr_ns\"", "rf2_03/s/bsr_ns", r#"{"x":16,"n":-1}"#),
        ("bitsr_overshift", "SELECT bitsr(payload.x, payload.n) AS v FROM \"rf2_03/s/bsr_os\"", "rf2_03/s/bsr_os", r#"{"x":16,"n":100}"#),
        ("bitsr_null", "SELECT bitsr(payload.x, payload.n) AS v FROM \"rf2_03/s/bsr_null\"", "rf2_03/s/bsr_null", r#"{"x":null,"n":2}"#),
        ("bitsr_miss", "SELECT bitsr(payload.m, payload.n) AS v FROM \"rf2_03/s/bsr_miss\"", "rf2_03/s/bsr_miss", r#"{"n":2}"#),
        ("bitsr_wrong", "SELECT bitsr(payload.x, payload.n) AS v FROM \"rf2_03/s/bsr_wrong\"", "rf2_03/s/bsr_wrong", r#"{"x":16,"n":"x"}"#),
        ("bitsize_null", "SELECT bitsize(payload.b) AS v FROM \"rf2_03/s/bsz_null\"", "rf2_03/s/bsz_null", r#"{"b":null}"#),
        ("bitsize_miss", "SELECT bitsize(payload.m) AS v FROM \"rf2_03/s/bsz_miss\"", "rf2_03/s/bsz_miss", r#"{"b":"a"}"#),
        ("bitsize_wrong", "SELECT bitsize(payload.b) AS v FROM \"rf2_03/s/bsz_wrong\"", "rf2_03/s/bsz_wrong", r#"{"b":123}"#),
        ("bytesize_null", "SELECT bytesize(payload.b) AS v FROM \"rf2_03/s/ysz_null\"", "rf2_03/s/ysz_null", r#"{"b":null}"#),
        ("bytesize_miss", "SELECT bytesize(payload.m) AS v FROM \"rf2_03/s/ysz_miss\"", "rf2_03/s/ysz_miss", r#"{"b":"a"}"#),
        ("bytesize_wrong", "SELECT bytesize(payload.b) AS v FROM \"rf2_03/s/ysz_wrong\"", "rf2_03/s/ysz_wrong", r#"{"b":123}"#),
        ("subbits2_neg_len", "SELECT subbits(payload.b, -1) AS v FROM \"rf2_03/s/sb2_nl\"", "rf2_03/s/sb2_nl", r#"{"b":"AB"}"#),
        ("subbits2_wrong", "SELECT subbits(payload.b, 8) AS v FROM \"rf2_03/s/sb2_wr\"", "rf2_03/s/sb2_wr", r#"{"b":123}"#),
        ("subbits3_zero_start", "SELECT subbits(payload.b, 0, 8) AS v FROM \"rf2_03/s/sb3_zs\"", "rf2_03/s/sb3_zs", r#"{"b":"AB"}"#),
        ("subbits3_oob", "SELECT subbits(payload.b, 100, 8) AS v FROM \"rf2_03/s/sb3_oob\"", "rf2_03/s/sb3_oob", r#"{"b":"AB"}"#),
        ("subbits3_null", "SELECT subbits(payload.b, 1, 8) AS v FROM \"rf2_03/s/sb3_null\"", "rf2_03/s/sb3_null", r#"{"b":null}"#),
        ("subbits4_bad_type", "SELECT subbits(payload.b, 1, 8, 'bad') AS v FROM \"rf2_03/s/sb4_bt\"", "rf2_03/s/sb4_bt", r#"{"b":"AB"}"#),
        ("subbits4_bad_float_w", "SELECT subbits(payload.b, 1, 16, 'float') AS v FROM \"rf2_03/s/sb4_bf\"", "rf2_03/s/sb4_bf", r#"{"b":"AB"}"#),
        ("subbits5_bad_sign", "SELECT subbits(payload.b, 1, 8, 'integer', 'bad') AS v FROM \"rf2_03/s/sb5_bs\"", "rf2_03/s/sb5_bs", r#"{"b":"AB"}"#),
        ("subbits6_bad_end", "SELECT subbits(payload.b, 1, 16, 'integer', 'unsigned', 'mid') AS v FROM \"rf2_03/s/sb6_be\"", "rf2_03/s/sb6_be", r#"{"b":"AB"}"#),
    ];

    for (idx, (tag, sql, in_topic, payload)) in stdlib_null_cases.iter().enumerate() {
        let rep_topic = format!("rf2_03/sout/{tag}");
        let out = eval_bit_once(
            &kernel,
            &mut sub,
            &mut pub_sock,
            &mut pid,
            BitCase {
                rid: &format!("rf2_03_std_{idx}_{tag}"),
                sql,
                in_topic,
                in_payload: payload.as_bytes(),
                rep_topic: &rep_topic,
            },
        )
        .await;
        assert_eq!(
            out["v"],
            serde_json::Value::Null,
            "case {tag} must return Null, got {out}"
        );
    }

    // subbits(..., 'bits') returns base64-encoded bytes (JSON-safe) per FUNCTIONS.md.
    let bits_out = eval_bit_once(
        &kernel,
        &mut sub,
        &mut pub_sock,
        &mut pid,
        BitCase {
            rid: "rf2_03_subbits4_bits_b64",
            sql: "SELECT subbits(payload.b, 1, 16, 'bits') AS v FROM \"rf2_03/s/sb4_bits\"",
            in_topic: "rf2_03/s/sb4_bits",
            in_payload: br#"{"b":"AB"}"#,
            rep_topic: "rf2_03/sout/sb4_bits",
        },
    )
    .await;
    assert_eq!(bits_out["v"], serde_json::json!("QUI="));

    kernel.finish().await;
}
