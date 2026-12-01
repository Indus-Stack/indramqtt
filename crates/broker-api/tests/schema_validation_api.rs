//! Tests for `/api/v5/schema_validations` HTTP API.

use std::sync::Arc;

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

async fn start_server() -> (String, ApiState, String) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    state
        .admin_users
        .create(
            "admin-user",
            "Adm1n-test-pass!",
            AdminRole::Administrator,
            "test admin",
        )
        .expect("create admin user");
    let token = state.tokens.issue("admin-user", AdminRole::Administrator);

    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), state, token)
}

#[tokio::test]
async fn test_schema_validations_feature_enabled() {
    let (base, _state, token) = start_server().await;
    let client = reqwest::Client::new();
    let res = client
        .get(format!("{base}/api/v5/features"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get features");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("json");
    let enabled = body["enabled"].as_array().expect("enabled array");
    assert!(enabled.iter().any(|f| f == "schema_validation"));
}

#[tokio::test]
async fn test_schema_validations_api_lifecycle() {
    let (base, _state, token) = start_server().await;
    let client = reqwest::Client::new();
    let url = format!("{base}/api/v5/schema_validations");

    // Clear state
    broker_api::v5::schema_validation::SchemaValidationStore::global().clear();

    // 1. Initial list is empty
    let res = client
        .get(&url)
        .bearer_auth(&token)
        .send()
        .await
        .expect("list validations");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body, json!([]));

    // 2. POST with invalid body returns 400 BAD_REQUEST
    let bad_res = client
        .post(&url)
        .bearer_auth(&token)
        .json(&json!({
            "name": "val-bad",
            "topics": [],
            "checks": [],
            "strategy": "invalid",
            "failure_action": "drop"
        }))
        .send()
        .await
        .expect("post bad");
    assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);

    // 3. POST valid creates new validation
    let create_body = json!({
        "name": "val-1",
        "topics": ["sensors/#"],
        "checks": [
            {
                "type": "sql",
                "sql": "select * where true"
            }
        ],
        "strategy": "all_pass",
        "failure_action": "drop",
        "enable": true,
        "description": "first validation",
        "tags": ["sensor"]
    });
    let res = client
        .post(&url)
        .bearer_auth(&token)
        .json(&create_body)
        .send()
        .await
        .expect("create validation");
    assert_eq!(res.status(), StatusCode::CREATED);
    let created: serde_json::Value = res.json().await.expect("json");
    assert_eq!(created["name"], "val-1");
    assert_eq!(created["enable"], true);

    // 4. Duplicate name returns 400 ALREADY_EXISTS
    let dup_res = client
        .post(&url)
        .bearer_auth(&token)
        .json(&create_body)
        .send()
        .await
        .expect("create duplicate");
    assert_eq!(dup_res.status(), StatusCode::BAD_REQUEST);
    let dup_body: serde_json::Value = dup_res.json().await.expect("json");
    assert_eq!(dup_body["code"], "ALREADY_EXISTS");

    // 5. GET single returns array with validation
    let get_res = client
        .get(format!("{url}/validation/val-1"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get validation");
    assert_eq!(get_res.status(), StatusCode::OK);
    let get_body: serde_json::Value = get_res.json().await.expect("json");
    assert!(get_body.is_array());
    assert_eq!(get_body[0]["name"], "val-1");

    // 6. GET unknown returns 404 NOT_FOUND
    let miss_res = client
        .get(format!("{url}/validation/unknown"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get unknown");
    assert_eq!(miss_res.status(), StatusCode::NOT_FOUND);
    let miss_body: serde_json::Value = miss_res.json().await.expect("json");
    assert_eq!(miss_body["code"], "NOT_FOUND");

    // 7. PUT updates validation
    let update_body = json!({
        "name": "val-1",
        "topics": ["sensors/+"],
        "checks": [
            {
                "type": "sql",
                "sql": "select * where false"
            }
        ],
        "strategy": "all_pass",
        "failure_action": "disconnect",
        "enable": true
    });
    let put_res = client
        .put(&url)
        .bearer_auth(&token)
        .json(&update_body)
        .send()
        .await
        .expect("put validation");
    assert_eq!(put_res.status(), StatusCode::OK);
    let put_body: serde_json::Value = put_res.json().await.expect("json");
    assert_eq!(put_body["failure_action"], "disconnect");

    // 8. PUT unknown returns 404 NOT_FOUND
    let put_miss = client
        .put(&url)
        .bearer_auth(&token)
        .json(&json!({
            "name": "val-unknown",
            "topics": ["a"],
            "checks": [{"type": "sql", "sql": "select *"}],
            "strategy": "all_pass",
            "failure_action": "drop"
        }))
        .send()
        .await
        .expect("put unknown");
    assert_eq!(put_miss.status(), StatusCode::NOT_FOUND);

    // 9. Enable/disable endpoints
    let dis_res = client
        .post(format!("{url}/validation/val-1/enable/false"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("disable");
    assert_eq!(dis_res.status(), StatusCode::NO_CONTENT);

    let en_check = client
        .get(format!("{url}/validation/val-1"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get validation after disable");
    let en_body: serde_json::Value = en_check.json().await.expect("json");
    assert_eq!(en_body[0]["enable"], false);

    let en_res = client
        .post(format!("{url}/validation/val-1/enable/true"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("enable");
    assert_eq!(en_res.status(), StatusCode::NO_CONTENT);

    // Bad enable bool text returns 400 BAD_REQUEST
    let bad_en = client
        .post(format!("{url}/validation/val-1/enable/notabool"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("bad enable");
    assert_eq!(bad_en.status(), StatusCode::BAD_REQUEST);

    // Enable on unknown returns 404 NOT_FOUND
    let miss_en = client
        .post(format!("{url}/validation/unknown/enable/true"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("miss enable");
    assert_eq!(miss_en.status(), StatusCode::NOT_FOUND);

    // 10. Metrics and reset
    let m_res = client
        .get(format!("{url}/validation/val-1/metrics"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get metrics");
    assert_eq!(m_res.status(), StatusCode::OK);
    let m_body: serde_json::Value = m_res.json().await.expect("json");
    assert_eq!(m_body["metrics"]["matched"], 0);
    assert_eq!(m_body["metrics"]["succeeded"], 0);
    assert_eq!(m_body["metrics"]["failed"], 0);

    let reset_res = client
        .post(format!("{url}/validation/val-1/metrics/reset"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("reset metrics");
    assert_eq!(reset_res.status(), StatusCode::NO_CONTENT);

    // 11. Reorder
    let create_body2 = json!({
        "name": "val-2",
        "topics": ["devices/#"],
        "checks": [{"type": "sql", "sql": "select * where true"}],
        "strategy": "all_pass",
        "failure_action": "drop"
    });
    let _ = client
        .post(&url)
        .bearer_auth(&token)
        .json(&create_body2)
        .send()
        .await
        .expect("create second");

    let reorder_res = client
        .post(format!("{url}/reorder"))
        .bearer_auth(&token)
        .json(&json!({"order": ["val-2", "val-1"]}))
        .send()
        .await
        .expect("reorder");
    assert_eq!(reorder_res.status(), StatusCode::NO_CONTENT);

    let list_res = client
        .get(&url)
        .bearer_auth(&token)
        .send()
        .await
        .expect("list after reorder");
    let list_body: serde_json::Value = list_res.json().await.expect("json");
    assert_eq!(list_body[0]["name"], "val-2");
    assert_eq!(list_body[1]["name"], "val-1");

    // Reorder with unknown name returns 400 BAD_REQUEST
    let bad_reorder = client
        .post(format!("{url}/reorder"))
        .bearer_auth(&token)
        .json(&json!({"order": ["val-2", "val-unknown"]}))
        .send()
        .await
        .expect("bad reorder");
    assert_eq!(bad_reorder.status(), StatusCode::BAD_REQUEST);

    // 12. Delete
    let del_res = client
        .delete(format!("{url}/validation/val-1"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete validation");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    let del_miss = client
        .delete(format!("{url}/validation/val-1"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete already deleted");
    assert_eq!(del_miss.status(), StatusCode::NOT_FOUND);
}
