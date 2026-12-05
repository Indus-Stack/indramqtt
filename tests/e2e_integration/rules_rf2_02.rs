use super::*;
use crate::rules_rf01::{next_republish, pub_and_ack, sub_and_wait};

struct MathCase<'a> {
    rid: &'a str,
    sql: &'a str,
    in_topic: &'a str,
    in_payload: &'a [u8],
    rep_topic: &'a str,
}

async fn eval_math_maybe(
    kernel: &Kernel,
    sub: &mut tokio::net::TcpStream,
    pub_sock: &mut tokio::net::TcpStream,
    pid: &mut u16,
    case: MathCase<'_>,
    wait: std::time::Duration,
) -> Option<serde_json::Value> {
    let MathCase {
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

    let out = next_republish(sub, wait).await.map(|msg| {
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

async fn eval_math_once(
    kernel: &Kernel,
    sub: &mut tokio::net::TcpStream,
    pub_sock: &mut tokio::net::TcpStream,
    pid: &mut u16,
    case: MathCase<'_>,
) -> serde_json::Value {
    let rid = case.rid.to_string();
    eval_math_maybe(
        kernel,
        sub,
        pub_sock,
        pid,
        case,
        std::time::Duration::from_secs(3),
    )
    .await
    .unwrap_or_else(|| panic!("rule {rid}: missing republished message"))
}

/// Tests all 24 numeric/math functions end-to-end through MQTT sockets and
/// `/api/v5/rules` on null, missing field, empty string, Unicode string,
/// wrong-type string, and domain-error inputs.
///
/// `abs`, `log` (`ln`), and `sqrt` drop the row on wrong-type or domain errors.
/// They return `Null` on null or missing inputs.
/// The other 21 functions return `Null` on all error inputs per `FUNCTIONS.md`.
#[tokio::test]
async fn rf2_02_math_edges_null_and_wrong_type_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-02-edge-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-02-edge-pub").await;
    let mut pid = 10u16;

    let unary = [
        "abs", "acos", "acosh", "asin", "asinh", "atan", "atanh", "ceil", "cos", "cosh", "exp",
        "floor", "log", "log10", "log2", "round", "sin", "sinh", "sqrt", "tan", "tanh",
    ];
    for fn_name in unary {
        let fallible_type_err = matches!(fn_name, "abs" | "log" | "sqrt");
        for (kind, expr, payload) in [
            ("null", format!("{fn_name}(payload.n)"), r#"{"n":null}"#),
            (
                "missing",
                format!("{fn_name}(payload.missing)"),
                r#"{"n":1}"#,
            ),
            ("empty", format!("{fn_name}('')"), r#"{"n":1}"#),
            ("uni", format!("{fn_name}('αβγ')"), r#"{"n":1}"#),
            ("wrongtype", format!("{fn_name}('abc')"), r#"{"n":1}"#),
        ] {
            let rid = format!("rf2_02_edge_{fn_name}_{kind}");
            let in_topic = format!("rf2_02/edge/{fn_name}/{kind}");
            let rep_topic = format!("rf2_02/edge/out/{fn_name}/{kind}");
            let sql = format!("SELECT {expr} AS v FROM \"{in_topic}\"");
            let expect_drop = fallible_type_err && matches!(kind, "empty" | "uni" | "wrongtype");
            if expect_drop {
                let out = eval_math_maybe(
                    &kernel,
                    &mut sub,
                    &mut pub_sock,
                    &mut pid,
                    MathCase {
                        rid: &rid,
                        sql: &sql,
                        in_topic: &in_topic,
                        in_payload: payload.as_bytes(),
                        rep_topic: &rep_topic,
                    },
                    std::time::Duration::from_millis(400),
                )
                .await;
                assert!(out.is_none(), "{rid} expected dropped row, got {out:?}");
            } else {
                let out = eval_math_once(
                    &kernel,
                    &mut sub,
                    &mut pub_sock,
                    &mut pid,
                    MathCase {
                        rid: &rid,
                        sql: &sql,
                        in_topic: &in_topic,
                        in_payload: payload.as_bytes(),
                        rep_topic: &rep_topic,
                    },
                )
                .await;
                assert_eq!(out["v"], serde_json::Value::Null, "{rid} got {out}");
            }
        }
    }

    let binary = ["fmod", "div", "power"];
    for fn_name in binary {
        for (kind, expr, payload) in [
            ("null", format!("{fn_name}(payload.n, 2)"), r#"{"n":null}"#),
            (
                "missing",
                format!("{fn_name}(payload.missing, 2)"),
                r#"{"n":1}"#,
            ),
            ("empty", format!("{fn_name}('', 2)"), r#"{"n":1}"#),
            ("uni", format!("{fn_name}('αβγ', 2)"), r#"{"n":1}"#),
            ("wrongtype", format!("{fn_name}('abc', 2)"), r#"{"n":1}"#),
        ] {
            let rid = format!("rf2_02_edge_{fn_name}_{kind}");
            let in_topic = format!("rf2_02/edge/{fn_name}/{kind}");
            let rep_topic = format!("rf2_02/edge/out/{fn_name}/{kind}");
            let sql = format!("SELECT {expr} AS v FROM \"{in_topic}\"");
            let out = eval_math_once(
                &kernel,
                &mut sub,
                &mut pub_sock,
                &mut pid,
                MathCase {
                    rid: &rid,
                    sql: &sql,
                    in_topic: &in_topic,
                    in_payload: payload.as_bytes(),
                    rep_topic: &rep_topic,
                },
            )
            .await;
            assert_eq!(out["v"], serde_json::Value::Null, "{rid} got {out}");
        }
    }

    let domain_errors = [
        ("acos_gt1", "acos(2)", false),
        ("acosh_neg", "acosh(-1)", false),
        ("acosh_zero", "acosh(0)", false),
        ("asin_gt1", "asin(2)", false),
        ("atanh_neg", "atanh(-2)", false),
        ("atanh_one", "atanh(1)", false),
        ("fmod_zero", "fmod(5.5, 0)", false),
        ("div_zero", "div(7, 0)", false),
        ("log_neg", "log(-1)", true),
        ("log_zero", "log(0)", true),
        ("log10_neg", "log10(-1)", false),
        ("log10_zero", "log10(0)", false),
        ("log2_neg", "log2(-1)", false),
        ("log2_zero", "log2(0)", false),
        ("sqrt_neg", "sqrt(-1)", true),
    ];
    for (tag, expr, expect_drop) in domain_errors {
        let rid = format!("rf2_02_dom_{tag}");
        let in_topic = format!("rf2_02/dom/{tag}");
        let rep_topic = format!("rf2_02/dom/out/{tag}");
        let sql = format!("SELECT {expr} AS v FROM \"{in_topic}\"");
        if expect_drop {
            let out = eval_math_maybe(
                &kernel,
                &mut sub,
                &mut pub_sock,
                &mut pid,
                MathCase {
                    rid: &rid,
                    sql: &sql,
                    in_topic: &in_topic,
                    in_payload: br#"{"n":1}"#,
                    rep_topic: &rep_topic,
                },
                std::time::Duration::from_millis(400),
            )
            .await;
            assert!(out.is_none(), "{rid} expected dropped row, got {out:?}");
        } else {
            let out = eval_math_once(
                &kernel,
                &mut sub,
                &mut pub_sock,
                &mut pid,
                MathCase {
                    rid: &rid,
                    sql: &sql,
                    in_topic: &in_topic,
                    in_payload: br#"{"n":1}"#,
                    rep_topic: &rep_topic,
                },
            )
            .await;
            assert_eq!(out["v"], serde_json::Value::Null, "{rid} got {out}");
        }
    }

    kernel.finish().await;
}

/// Reference returns JSON integer for `ceil`, `floor`, `round` whereas
/// `rekuiper-sql` returns JSON float (e.g. `2.0` instead of `2`).
#[tokio::test]
#[ignore = "defect: rekuiper-sql ceil/floor/round return float instead of reference integer"]
async fn rf2_02_ceil_floor_round_integer_parity_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-02-cfr-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-02-cfr-pub").await;
    let mut pid = 300u16;

    for (tag, expr, expected) in [
        ("ceil_pos", "ceil(1.2)", serde_json::json!(2)),
        ("ceil_neg", "ceil(-1.2)", serde_json::json!(-1)),
        ("ceil_zero", "ceil(0)", serde_json::json!(0)),
        ("floor_pos", "floor(1.8)", serde_json::json!(1)),
        ("floor_neg", "floor(-1.8)", serde_json::json!(-2)),
        ("floor_zero", "floor(0)", serde_json::json!(0)),
        ("round_pos", "round(1.6)", serde_json::json!(2)),
        ("round_neg", "round(-1.6)", serde_json::json!(-2)),
        ("round_zero", "round(0)", serde_json::json!(0)),
    ] {
        let rid = format!("rf2_02_cfr_{tag}");
        let in_topic = format!("rf2_02/cfr/{tag}");
        let rep_topic = format!("rf2_02/cfr/out/{tag}");
        let sql = format!("SELECT {expr} AS v FROM \"{in_topic}\"");
        let out = eval_math_once(
            &kernel,
            &mut sub,
            &mut pub_sock,
            &mut pid,
            MathCase {
                rid: &rid,
                sql: &sql,
                in_topic: &in_topic,
                in_payload: br#"{"n":1}"#,
                rep_topic: &rep_topic,
            },
        )
        .await;
        assert_eq!(out["v"], expected, "{rid} got {out}");
    }

    kernel.finish().await;
}

/// Reference returns JSON float (`8.0`) for `power(2, 3)` whereas
/// `rekuiper-sql` integer fast path returns JSON integer (`8`).
#[tokio::test]
#[ignore = "defect: rekuiper-sql power with integer args returns int instead of reference float"]
async fn rf2_02_power_integer_parity_through_broker() {
    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-02-pwr-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-02-pwr-pub").await;
    let mut pid = 350u16;

    for (tag, expr, expected) in [
        ("power_norm", "power(2, 3)", serde_json::json!(8.0)),
        ("power_neg", "power(-2, 3)", serde_json::json!(-8.0)),
        ("power_zero", "power(0, 0)", serde_json::json!(1.0)),
        (
            "power_large",
            "power(10, 12)",
            serde_json::json!(1000000000000.0),
        ),
    ] {
        let rid = format!("rf2_02_pwr_{tag}");
        let in_topic = format!("rf2_02/pwr/{tag}");
        let rep_topic = format!("rf2_02/pwr/out/{tag}");
        let sql = format!("SELECT {expr} AS v FROM \"{in_topic}\"");
        let out = eval_math_once(
            &kernel,
            &mut sub,
            &mut pub_sock,
            &mut pid,
            MathCase {
                rid: &rid,
                sql: &sql,
                in_topic: &in_topic,
                in_payload: br#"{"n":1}"#,
                rep_topic: &rep_topic,
            },
        )
        .await;
        assert_eq!(out["v"], expected, "{rid} got {out}");
    }

    kernel.finish().await;
}

/// Runs all RF2-02 recorded expectations (`rf2_02_*`) in `tests/e2e/rules/expected.json`
/// through real MQTT sockets and `/api/v5/rules`.
#[tokio::test]
async fn rf2_02_expected_differential_cases_through_broker() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root")
        .to_path_buf();
    let exp_text = std::fs::read_to_string(root.join("tests/e2e/rules/expected.json"))
        .expect("read expected.json");
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(&exp_text).expect("parse expected.json");
    let rf2_02_cases: Vec<&serde_json::Value> = cases
        .iter()
        .filter(|c| c["id"].as_str().unwrap_or("").starts_with("rf2_02_"))
        .collect();
    assert!(
        !rf2_02_cases.is_empty(),
        "expected rf2_02_* cases in expected.json"
    );

    let kernel = spawn_kernel("").await;
    let mut sub = mv00_connect(&kernel, "rf2-02-exp-sub").await;
    let mut pub_sock = mv00_connect(&kernel, "rf2-02-exp-pub").await;
    let mut pid = 400u16;

    for case in rf2_02_cases {
        let cid = case["id"].as_str().expect("case id");
        let sql = case["sql"].as_str().expect("case sql");
        let in_topic = case["input"]["topic"].as_str().expect("input topic");
        let in_payload = serde_json::to_vec(&case["input"]["payload"]).expect("input payload");
        let rep_topic = case["republish"]["topic"].as_str().expect("rep topic");
        let expected_msgs = case["expected"].as_array().expect("expected array");
        assert_eq!(expected_msgs.len(), 1, "case {cid}: expected 1 message");

        let out = eval_math_once(
            &kernel,
            &mut sub,
            &mut pub_sock,
            &mut pid,
            MathCase {
                rid: &format!("rf2_02_exp_{cid}"),
                sql,
                in_topic,
                in_payload: &in_payload,
                rep_topic,
            },
        )
        .await;
        assert!(
            json_eq_float_tol(&out, &expected_msgs[0]["payload"]),
            "case {cid} payload mismatch: left={:?} right={:?}",
            out,
            expected_msgs[0]["payload"]
        );
    }

    kernel.finish().await;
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
