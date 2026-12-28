mod ma1_support;

use axum::http::{Method, StatusCode};
use ma1_support::Ma1Harness;
use serde_json::{json, Value};

fn rule_payload(id: &str, topic: &str) -> Value {
    json!({
        "id": id,
        "name": id,
        "sql": format!("SELECT * FROM \"{topic}\""),
        "enable": true,
    })
}

async fn create_rule(harness: &Ma1Harness, token: &str, id: &str, topic: &str) -> Value {
    let (status, body) = harness
        .post("/api/v1/rules", token, rule_payload(id, topic))
        .await;
    assert_eq!(status, StatusCode::CREATED, "create rule {id}: {body}");
    body
}

#[tokio::test]
async fn tenant_rules_are_isolated_for_list_read_update_and_delete() {
    let harness = Ma1Harness::new();
    create_rule(&harness, &harness.tenant_a_token, "ma1_rule_a", "a/#").await;
    create_rule(&harness, &harness.tenant_b_token, "ma1_rule_b", "b/#").await;
    create_rule(&harness, &harness.admin_token, "ma1_rule_def", "def/#").await;

    let (status, list_a) = harness.get("/api/v1/rules", &harness.tenant_a_token).await;
    assert_eq!(status, StatusCode::OK, "list rules as tenant a: {list_a}");
    let ids_a: Vec<&str> = list_a["data"]
        .as_array()
        .expect("rules data array")
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect();
    assert_eq!(ids_a, vec!["ma1_rule_a"]);

    let (status, own) = harness
        .get("/api/v1/rules/ma1_rule_a", &harness.tenant_a_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(own["tenant"], "a");

    for foreign_id in ["ma1_rule_b", "ma1_rule_def"] {
        let uri = format!("/api/v1/rules/{foreign_id}");
        let (get_status, _) = harness.get(&uri, &harness.tenant_a_token).await;
        assert_eq!(get_status, StatusCode::NOT_FOUND, "GET {uri} as tenant a");

        let (put_status, _) = harness
            .put(&uri, &harness.tenant_a_token, json!({"description": "x"}))
            .await;
        assert_eq!(put_status, StatusCode::NOT_FOUND, "PUT {uri} as tenant a");

        let (del_status, _) = harness.delete(&uri, &harness.tenant_a_token).await;
        assert_eq!(
            del_status,
            StatusCode::NOT_FOUND,
            "DELETE {uri} as tenant a"
        );
    }

    assert!(harness.state.engine.get_rule("ma1_rule_b").is_some());
    assert!(harness.state.engine.get_rule("ma1_rule_def").is_some());
}

#[tokio::test]
async fn update_rule_rejects_cross_tenant_default_and_empty_moves_for_tenants() {
    let harness = Ma1Harness::new();
    create_rule(&harness, &harness.tenant_a_token, "ma1_move_a", "a/move").await;

    for target_tenant in ["b", "default", ""] {
        let (status, body) = harness
            .put(
                "/api/v1/rules/ma1_move_a",
                &harness.tenant_a_token,
                json!({
                    "tenant": target_tenant,
                    "description": format!("moved-to-{target_tenant}"),
                }),
            )
            .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "expected 403 moving rule to {target_tenant:?}: {body}"
        );
        assert_eq!(body["code"], "FORBIDDEN");

        let stored = harness
            .state
            .engine
            .get_rule("ma1_move_a")
            .expect("rule remains stored");
        assert_eq!(stored.tenant, "a");
        assert_eq!(stored.description, "");
    }

    let (status, updated) = harness
        .put(
            "/api/v1/rules/ma1_move_a",
            &harness.tenant_a_token,
            json!({
                "tenant": "a",
                "description": "kept-in-a",
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "same-tenant update: {updated}");
    assert_eq!(updated["tenant"], "a");
    assert_eq!(updated["description"], "kept-in-a");
}

#[tokio::test]
async fn cross_tenant_rule_metrics_and_stored_test_return_uniform_403() {
    let harness = Ma1Harness::new();
    create_rule(&harness, &harness.tenant_a_token, "ma1_met_a", "a/m").await;
    create_rule(&harness, &harness.tenant_b_token, "ma1_met_b", "b/m").await;
    create_rule(&harness, &harness.admin_token, "ma1_met_def", "def/m").await;

    // Middleware denies these 3-segment routes uniformly (no rule-ID oracle).
    // Handler-level checks in rules.rs / rule_test.rs also return 404.
    for target_id in ["ma1_met_b", "ma1_met_def", "ma1_missing"] {
        let (status, _body) = harness
            .get(
                &format!("/api/v1/rules/{target_id}/metrics"),
                &harness.tenant_a_token,
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "GET metrics for {target_id}");

        let (status, _body) = harness
            .put(
                &format!("/api/v1/rules/{target_id}/metrics/reset"),
                &harness.tenant_a_token,
                json!({}),
            )
            .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "PUT metrics/reset for {target_id}"
        );

        let (status, _body) = harness
            .post(
                &format!("/api/v1/rules/{target_id}/test"),
                &harness.tenant_a_token,
                json!({
                    "topic": "b/m",
                    "payload": {"v": 1},
                }),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "POST test for {target_id}");
    }

    let (status, _) = harness
        .get("/api/v1/rules/ma1_met_a/metrics", &harness.admin_token)
        .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = harness
        .put(
            "/api/v1/rules/ma1_met_a/metrics/reset",
            &harness.admin_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _) = harness
        .post(
            "/api/v1/rules/ma1_met_a/test",
            &harness.admin_token,
            json!({
                "topic": "a/m",
                "payload": {"v": 1},
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn rule_helper_routes_return_403_for_tenant_callers() {
    let harness = Ma1Harness::new();
    for (method, path, body) in [
        (
            Method::POST,
            "/api/v1/rules/test",
            Some(json!({"sql": "SELECT * FROM \"a/#\""})),
        ),
        (Method::GET, "/api/v1/rules/functions", None),
        (Method::GET, "/api/v1/rules/sources", None),
        (Method::GET, "/api/v1/rule_engine", None),
        (Method::PUT, "/api/v1/rule_engine", Some(json!({}))),
        (Method::GET, "/api/v1/rule_events", None),
        (
            Method::POST,
            "/api/v1/rule_test",
            Some(json!({
                "sql": "SELECT * FROM \"a/#\"",
                "topic": "a/1",
                "payload": {"ok": true},
            })),
        ),
    ] {
        let (status, resp) = harness
            .request(method.clone(), path, Some(&harness.tenant_a_token), body)
            .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "expected 403 for {method} {path}: {resp}"
        );
        assert_eq!(resp["code"], "FORBIDDEN");
    }
}
