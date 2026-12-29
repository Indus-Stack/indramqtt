mod ma1_support;

use std::sync::Arc;

use axum::http::StatusCode;
use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_config::ConfigRegistry;
use broker_rules::{BackpressurePolicy, RuleEngine};
use ma1_support::Ma1Harness;
use serde_json::json;

#[tokio::test]
async fn rule_engine_and_sql_tester_are_open_and_tenant_isolated() {
    let harness = Ma1Harness::new();

    // Closed routes remain 403 for tenants.
    for (method, path) in [
        (axum::http::Method::PUT, "/api/v1/rule_engine"),
        (axum::http::Method::GET, "/api/v1/sources"),
        (axum::http::Method::GET, "/api/v1/transformations"),
        (axum::http::Method::GET, "/api/v1/schemas"),
    ] {
        let (status, _) = harness
            .request(method, path, Some(&harness.tenant_a_token), None)
            .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "tenant must get 403 on {path}"
        );
    }

    // Read-only rule engine catalogue routes succeed for tenant A.
    for path in [
        "/api/v1/rule_engine",
        "/api/v1/rule_events",
        "/api/v1/rules/functions",
        "/api/v1/rules/sources",
    ] {
        let (status, _) = harness.get(path, &harness.tenant_a_token).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "tenant A must get 200 on GET {path}"
        );
    }

    // Offline SQL tester works for tenant A.
    let (status, body) = harness
        .post(
            "/api/v1/rule_test",
            &harness.tenant_a_token,
            json!({
                "sql": "SELECT payload.temp as temp FROM \"sensors/+\"",
                "topic": "sensors/1",
                "payload": { "temp": 22 }
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "POST /rule_test failed: {body}");
    assert_eq!(body["matched"], true);

    // Tenant A creates a rule.
    let (status, rule_body) = harness
        .post(
            "/api/v1/rules",
            &harness.tenant_a_token,
            json!({
                "id": "rule_a",
                "sql": "SELECT payload.temp as temp FROM \"a/sensors/+\"",
                "actions": []
            }),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "create rule_a failed: {rule_body}"
    );

    // Owner can test, view metrics, and reset metrics.
    let sample = json!({
        "topic": "a/sensors/1",
        "payload": { "temp": 30 }
    });
    let (status, body) = harness
        .post(
            "/api/v1/rules/rule_a/test",
            &harness.tenant_a_token,
            sample.clone(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "owner test failed: {body}");
    assert_eq!(body["matched"], true);

    let (status, _) = harness
        .get("/api/v1/rules/rule_a/metrics", &harness.tenant_a_token)
        .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = harness
        .put(
            "/api/v1/rules/rule_a/metrics/reset",
            &harness.tenant_a_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Tenant B gets 404 on tenant A's rule test, metrics, and reset.
    let (status, _) = harness
        .post("/api/v1/rules/rule_a/test", &harness.tenant_b_token, sample)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = harness
        .get("/api/v1/rules/rule_a/metrics", &harness.tenant_b_token)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = harness
        .put(
            "/api/v1/rules/rule_a/metrics/reset",
            &harness.tenant_b_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Seed an action belonging to tenant "a" and verify all 4 sub-routes.
    harness
        .state
        .actions
        .insert(broker_api::v5::actions::ActionRecord {
            id: "act_a".to_string(),
            name: "act_a".to_string(),
            action_type: "webhook".to_string(),
            enable: true,
            tenant: "a".to_string(),
            connector: String::new(),
            parameters: json!({}),
            resource_opts: json!({}),
            params: json!({}),
        })
        .expect("insert act_a");

    let (status, _) = harness
        .put(
            "/api/v1/actions/act_a/enable/false",
            &harness.tenant_a_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = harness
        .get("/api/v1/actions/act_a/metrics", &harness.tenant_a_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = harness
        .put(
            "/api/v1/actions/act_a/metrics/reset",
            &harness.tenant_a_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = harness
        .post(
            "/api/v1/actions/act_a/start",
            &harness.tenant_a_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Tenant B gets 404 on every action sub-route.
    let (status, _) = harness
        .put(
            "/api/v1/actions/act_a/enable/true",
            &harness.tenant_b_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = harness
        .get("/api/v1/actions/act_a/metrics", &harness.tenant_b_token)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = harness
        .put(
            "/api/v1/actions/act_a/metrics/reset",
            &harness.tenant_b_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = harness
        .post(
            "/api/v1/actions/act_a/stop",
            &harness.tenant_b_token,
            json!({}),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn live_max_rules_enforced_and_persisted_without_restart() {
    let dir = std::env::temp_dir().join(format!(
        "indramqtt-brk1-max-rules-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let registry = Arc::new(ConfigRegistry::load_for_boot(&dir).expect("boot"));
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let mut state = ApiState::standalone(engine);
    state.config = registry.clone();
    state.namespaces.seed_from_registry(&registry);
    state.namespaces.create("alpha").expect("create alpha");

    state
        .admin_users
        .create("g_admin", "GlobalPass1!", AdminRole::Administrator, "test")
        .expect("admin user");
    let admin_token = state.tokens.issue("g_admin", AdminRole::Administrator);
    state
        .admin_users
        .create(
            "alpha_admin",
            "AlphaPass1!",
            AdminRole::TenantAdministrator("alpha".to_string()),
            "test",
        )
        .expect("alpha user");
    let alpha_token = state.tokens.issue(
        "alpha_admin",
        AdminRole::TenantAdministrator("alpha".to_string()),
    );

    let harness = Ma1Harness {
        state: state.clone(),
        tenant_a_token: alpha_token.clone(),
        tenant_b_token: alpha_token.clone(),
        admin_token: admin_token.clone(),
    };

    // Set max_rules = 1 live via PUT /limits.
    let (status, body) = harness
        .put(
            "/api/v1/tenants/alpha/limits",
            &admin_token,
            json!({ "max_rules": 1 }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "put limits failed: {body}");
    assert_eq!(body["max_rules"], 1);

    // 1st rule succeeds.
    let (status, body) = harness
        .post(
            "/api/v1/rules",
            &alpha_token,
            json!({
                "id": "r1",
                "sql": "SELECT payload FROM \"alpha/1\"",
                "actions": []
            }),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "rule 1 failed: {body}");

    // 2nd rule is rejected by live max_rules quota.
    let (status, body) = harness
        .post(
            "/api/v1/rules",
            &alpha_token,
            json!({
                "id": "r2",
                "sql": "SELECT payload FROM \"alpha/2\"",
                "actions": []
            }),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "rule 2 should be blocked: {body}"
    );
    assert!(
        body.to_string().contains("rule quota exceeded"),
        "expected clear quota error, got: {body}"
    );

    // Bump max_rules = 2 live without restart -> 2nd rule now succeeds.
    let (status, body) = harness
        .put(
            "/api/v1/tenants/alpha/limits",
            &admin_token,
            json!({ "max_rules": 2 }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "bump limits failed: {body}");
    assert_eq!(body["max_rules"], 2);

    let (status, body) = harness
        .post(
            "/api/v1/rules",
            &alpha_token,
            json!({
                "id": "r2",
                "sql": "SELECT payload FROM \"alpha/2\"",
                "actions": []
            }),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "rule 2 should now succeed: {body}"
    );

    // Verify persistence across registry reload (state.toml).
    let reloaded_reg = ConfigRegistry::load_for_boot(&dir).expect("reload registry");
    let reloaded_ns = broker_api::v5::mt::NamespaceStore::new();
    reloaded_ns.seed_from_registry(&Arc::new(reloaded_reg));
    let reloaded_quotas = broker_session::tenant_limits::TenantQuotaStore::default();
    broker_api::v5::tenants::restore_tenant_quotas_from_namespaces(&reloaded_ns, &reloaded_quotas);
    assert_eq!(
        reloaded_quotas.get_quota("alpha").and_then(|q| q.max_rules),
        Some(2),
        "max_rules must persist in state.toml across restart"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sql_tester_cannot_read_default_or_other_tenant_kv_store() {
    let harness = Ma1Harness::new();
    let key = "brk1-kv-isolation-secret";

    // Seed live KV entries in both "default" and tenant "b".
    broker_rules::stdlib::ensure_stdlib_registered();
    {
        let ctx = broker_rules::stdlib::RuleContext {
            tenant: "default".to_string(),
            dry_run: false,
            ..Default::default()
        };
        let _guard = broker_rules::stdlib::RuleContextGuard::enter(ctx);
        let res = broker_rules::tenant_kv::kv_store_put(&[
            serde_json::Value::String(key.to_string()),
            serde_json::Value::String("default-secret".to_string()),
        ]);
        assert!(!res.is_null(), "seed default kv");
    }
    {
        let ctx = broker_rules::stdlib::RuleContext {
            tenant: "b".to_string(),
            dry_run: false,
            ..Default::default()
        };
        let _guard = broker_rules::stdlib::RuleContextGuard::enter(ctx);
        let res = broker_rules::tenant_kv::kv_store_put(&[
            serde_json::Value::String(key.to_string()),
            serde_json::Value::String("beta-secret".to_string()),
        ]);
        assert!(!res.is_null(), "seed tenant b kv");
    }

    let sql = format!("SELECT kv_store_get('{key}') AS v FROM \"a/t\"");

    // 1. Stateless POST /rule_test as tenant "a" must return null.
    let (status, body) = harness
        .post(
            "/api/v1/rule_test",
            &harness.tenant_a_token,
            json!({
                "sql": sql,
                "topic": "a/t",
                "payload": {}
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "rule_test failed: {body}");
    assert!(
        body["projected"]["v"].is_null(),
        "tenant a leaked kv value via /rule_test: {body}"
    );

    // 2. Stored POST /rules/:id/test as tenant "a" must also return null.
    let (status, created) = harness
        .post(
            "/api/v1/rules",
            &harness.tenant_a_token,
            json!({
                "id": "alpha-kv-rule",
                "sql": sql,
                "actions": []
            }),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "create rule failed: {created}");

    let (status, body) = harness
        .post(
            "/api/v1/rules/alpha-kv-rule/test",
            &harness.tenant_a_token,
            json!({
                "topic": "a/t",
                "payload": {}
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "stored rule test failed: {body}");
    assert!(
        body["projected"]["v"].is_null(),
        "tenant a leaked kv value via /rules/:id/test: {body}"
    );

    broker_rules::tenant_kv::clear_tenant("default");
    broker_rules::tenant_kv::clear_tenant("b");
    broker_rules::tenant_kv::clear_tenant("a");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_rule_creates_cannot_exceed_max_rules() {
    let harness = Arc::new(Ma1Harness::new());

    let (status, body) = harness
        .put(
            "/api/v1/tenants/a/limits",
            &harness.admin_token,
            json!({ "max_rules": 1 }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "set max_rules failed: {body}");

    let mut handles = Vec::new();
    for i in 0..4 {
        let h = Arc::clone(&harness);
        handles.push(tokio::spawn(async move {
            h.post(
                "/api/v1/rules",
                &h.tenant_a_token,
                json!({
                    "id": format!("race-rule-{i}"),
                    "sql": format!("SELECT payload FROM \"a/{i}\""),
                    "actions": []
                }),
            )
            .await
        }));
    }

    let mut created = 0usize;
    let mut rejected = 0usize;
    for handle in handles {
        let (status, body) = handle.await.expect("join");
        if status == StatusCode::CREATED {
            created += 1;
        } else if status == StatusCode::BAD_REQUEST
            && body.to_string().contains("rule quota exceeded")
        {
            rejected += 1;
        } else {
            panic!("unexpected response {status}: {body}");
        }
    }
    assert_eq!(
        created, 1,
        "exactly one parallel create may succeed with max_rules=1"
    );
    assert_eq!(
        rejected, 3,
        "other parallel creates must hit rule quota exceeded"
    );
}

#[tokio::test]
async fn max_rules_accepts_1024_and_rejects_1025() {
    let harness = Ma1Harness::new();

    let (status, body) = harness
        .put(
            "/api/v1/tenants/a/limits",
            &harness.admin_token,
            json!({ "max_rules": 1024 }),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "max_rules=1024 must succeed: {body}"
    );
    assert_eq!(body["max_rules"], 1024);

    let (status, body) = harness
        .put(
            "/api/v1/tenants/a/limits",
            &harness.admin_token,
            json!({ "max_rules": 1025 }),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "max_rules=1025 must be rejected: {body}"
    );
    assert!(
        body.to_string().contains("1024"),
        "expected upper bound 1024 in error, got: {body}"
    );
}
