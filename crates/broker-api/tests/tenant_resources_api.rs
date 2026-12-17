//! HTTP API integration tests for tenant-scoped rules, actions, connectors, and MT lifecycle.

use std::sync::Arc;

use broker_api::admin_users::AdminRole;
use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), state)
}

fn create_global_admin_token(state: &ApiState) -> String {
    state
        .admin_users
        .create("global_admin", "GlobalPass1!", AdminRole::Administrator, "")
        .expect("create global admin");
    state.tokens.issue("global_admin", AdminRole::Administrator)
}

fn create_tenant_api_key(state: &ApiState, name: &str, tenant: &str) -> (String, String) {
    let (record, secret) = state
        .api_keys
        .create(NewApiKey {
            name: name.to_string(),
            description: String::new(),
            enable: true,
            expired_at: None,
            role: KeyRole::Administrator,
            scopes: None,
            namespace: Some(tenant.to_string()),
        })
        .expect("create tenant api key");
    let api_key = record.to_json()["api_key"]
        .as_str()
        .expect("api_key string")
        .to_string();
    (api_key, secret)
}

#[tokio::test]
async fn tenant_rules_actions_connectors_crud_and_isolation() {
    let (base, state) = start_server().await;
    let admin_token = create_global_admin_token(&state);
    let client = reqwest::Client::new();
    let res = client
        .put(format!("{base}/api/v5/rule_engine"))
        .bearer_auth(&admin_token)
        .json(&json!({"ssrf": {"enable": true, "allow_cidrs": ["127.0.0.1/32"]}}))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    // Create two tenants.
    for ns in ["tenant-alpha", "tenant-beta"] {
        let res = client
            .post(format!("{base}/api/v5/mt/ns/{ns}"))
            .bearer_auth(&admin_token)
            .json(&json!({}))
            .send()
            .await
            .expect("create ns");
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
    }

    // Create global connector, action, and rule.
    let res = client
        .post(format!("{base}/api/v5/connectors"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "type": "http",
            "name": "conn-global",
            "url": "http://127.0.0.1:19999/global"
        }))
        .send()
        .await
        .expect("create global connector");
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["namespace"], serde_json::Value::Null);

    let res = client
        .post(format!("{base}/api/v5/actions"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "type": "http",
            "name": "act-global",
            "connector": "conn-global",
            "parameters": {"path": "/global"}
        }))
        .send()
        .await
        .expect("create global action");
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["namespace"], serde_json::Value::Null);

    let res = client
        .post(format!("{base}/api/v5/rules"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "id": "rule-global",
            "sql": "SELECT * FROM \"global/#\"",
            "actions": ["http:act-global"]
        }))
        .send()
        .await
        .expect("create global rule");
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["namespace"], serde_json::Value::Null);

    // Create tenant-alpha connector, action, and rule.
    let res = client
        .post(format!("{base}/api/v5/connectors?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "type": "http",
            "name": "conn-alpha",
            "url": "http://127.0.0.1:19999/alpha"
        }))
        .send()
        .await
        .expect("create alpha connector");
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["namespace"], json!("tenant-alpha"));

    let res = client
        .post(format!("{base}/api/v5/actions?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "type": "http",
            "name": "act-alpha",
            "connector": "conn-alpha",
            "parameters": {"path": "/alpha"}
        }))
        .send()
        .await
        .expect("create alpha action");
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["namespace"], json!("tenant-alpha"));

    let res = client
        .post(format!("{base}/api/v5/rules?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "id": "rule-alpha",
            "sql": "SELECT * FROM \"sensors/#\"",
            "actions": ["http:act-alpha"]
        }))
        .send()
        .await
        .expect("create alpha rule");
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["namespace"], json!("tenant-alpha"));

    // List all, only_global, and ns filters for rules, actions, connectors.
    let all_rules: serde_json::Value = client
        .get(format!("{base}/api/v5/rules"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list rules")
        .json()
        .await
        .expect("json");
    assert_eq!(all_rules["data"].as_array().expect("data").len(), 2);

    let global_rules: serde_json::Value = client
        .get(format!("{base}/api/v5/rules?only_global=true"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list global rules")
        .json()
        .await
        .expect("json");
    let global_arr = global_rules["data"].as_array().expect("data");
    assert_eq!(global_arr.len(), 1);
    assert_eq!(global_arr[0]["id"], json!("rule-global"));
    assert_eq!(global_arr[0]["namespace"], serde_json::Value::Null);

    let alpha_rules: serde_json::Value = client
        .get(format!("{base}/api/v5/rules?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list alpha rules")
        .json()
        .await
        .expect("json");
    let alpha_arr = alpha_rules["data"].as_array().expect("data");
    assert_eq!(alpha_arr.len(), 1);
    assert_eq!(alpha_arr[0]["id"], json!("rule-alpha"));

    let beta_rules: serde_json::Value = client
        .get(format!("{base}/api/v5/rules?ns=tenant-beta"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list beta rules")
        .json()
        .await
        .expect("json");
    assert!(beta_rules["data"].as_array().expect("data").is_empty());

    // Cross-tenant GET returns 404 NOT_FOUND.
    let res = client
        .get(format!("{base}/api/v5/rules/rule-alpha?ns=tenant-beta"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("cross-tenant get rule");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let err: serde_json::Value = res.json().await.expect("json");
    assert_eq!(err["code"], json!("NOT_FOUND"));

    let res = client
        .get(format!("{base}/api/v5/actions/act-alpha?ns=tenant-beta"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("cross-tenant get action");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    let res = client
        .get(format!(
            "{base}/api/v5/connectors/conn-alpha?ns=tenant-beta"
        ))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("cross-tenant get connector");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // Tenant admin API key sees only tenant-alpha resources and gets 404 for global.
    let (key_id, key_secret) = create_tenant_api_key(&state, "alpha-key", "tenant-alpha");
    let t_rules: serde_json::Value = client
        .get(format!("{base}/api/v5/rules"))
        .basic_auth(&key_id, Some(&key_secret))
        .send()
        .await
        .expect("tenant admin list rules")
        .json()
        .await
        .expect("json");
    assert_eq!(t_rules["data"].as_array().expect("data").len(), 1);
    assert_eq!(t_rules["data"][0]["id"], json!("rule-alpha"));

    let t_actions: serde_json::Value = client
        .get(format!("{base}/api/v5/actions"))
        .basic_auth(&key_id, Some(&key_secret))
        .send()
        .await
        .expect("tenant admin list actions")
        .json()
        .await
        .expect("json");
    assert_eq!(t_actions.as_array().expect("arr").len(), 1);
    assert_eq!(t_actions[0]["name"], json!("act-alpha"));

    let t_conns: serde_json::Value = client
        .get(format!("{base}/api/v5/connectors"))
        .basic_auth(&key_id, Some(&key_secret))
        .send()
        .await
        .expect("tenant admin list connectors")
        .json()
        .await
        .expect("json");
    assert_eq!(t_conns.as_array().expect("arr").len(), 1);
    assert_eq!(t_conns[0]["name"], json!("conn-alpha"));

    let res = client
        .get(format!("{base}/api/v5/rules/rule-global"))
        .basic_auth(&key_id, Some(&key_secret))
        .send()
        .await
        .expect("tenant admin get global rule");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let err: serde_json::Value = res.json().await.expect("json");
    assert_eq!(err["code"], json!("NOT_FOUND"));

    // Audit entry for rule creation records http_request.namespace.
    let audit: serde_json::Value = client
        .get(format!("{base}/api/v5/audit?operation_type=rules"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("audit")
        .json()
        .await
        .expect("json");
    let audit_rows = audit[0]["data"].as_array().expect("audit data");
    assert!(
        audit_rows
            .iter()
            .any(|row| row["http_request"]["namespace"] == json!("tenant-alpha")),
        "expected http_request.namespace=tenant-alpha in audit: {audit_rows:?}"
    );

    // Bulk export includes connectors, actions, and rules.
    let res = client
        .post(format!("{base}/api/v5/mt/bulk_export_ns_configs"))
        .bearer_auth(&admin_token)
        .json(&json!({"namespaces": ["tenant-alpha"]}))
        .send()
        .await
        .expect("bulk export");
    assert_eq!(res.status(), StatusCode::OK);
    let exported: serde_json::Value = res.json().await.expect("json");
    assert_eq!(
        exported["tenant-alpha"]["connectors"]
            .as_array()
            .expect("connectors")
            .len(),
        1
    );
    assert_eq!(
        exported["tenant-alpha"]["actions"]
            .as_array()
            .expect("actions")
            .len(),
        1
    );
    assert_eq!(
        exported["tenant-alpha"]["rules"]
            .as_array()
            .expect("rules")
            .len(),
        1
    );

    // Purge tenant-alpha removes all its rules, actions, and connectors.
    let res = client
        .delete(format!("{base}/api/v5/mt/ns/tenant-alpha"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("purge tenant-alpha");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    let after_rules: serde_json::Value = client
        .get(format!("{base}/api/v5/rules?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list rules after purge")
        .json()
        .await
        .expect("json");
    assert!(after_rules["data"].as_array().expect("data").is_empty());

    let after_actions: serde_json::Value = client
        .get(format!("{base}/api/v5/actions?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list actions after purge")
        .json()
        .await
        .expect("json");
    assert!(after_actions.as_array().expect("arr").is_empty());

    let after_conns: serde_json::Value = client
        .get(format!("{base}/api/v5/connectors?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list connectors after purge")
        .json()
        .await
        .expect("json");
    assert!(after_conns.as_array().expect("arr").is_empty());

    // Bulk import restores connectors, actions, and rules in dependency order.
    let res = client
        .post(format!("{base}/api/v5/mt/bulk_import_ns_configs"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "dry_run": false,
            "configs": exported
        }))
        .send()
        .await
        .expect("bulk import");
    assert_eq!(res.status(), StatusCode::OK);

    let restored_rules: serde_json::Value = client
        .get(format!("{base}/api/v5/rules?ns=tenant-alpha"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("list rules after import")
        .json()
        .await
        .expect("json");
    assert_eq!(restored_rules["data"].as_array().expect("data").len(), 1);
    assert_eq!(restored_rules["data"][0]["id"], json!("rule-alpha"));
}
