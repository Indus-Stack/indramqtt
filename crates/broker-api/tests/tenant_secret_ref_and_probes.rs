//! Integration tests for tenant secret-reference validation, runtime gating,
//! and tenant API key access to probe and catalogue routes.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_auth::MemoryAuth;
use broker_config::ConfigRegistry;
use broker_observability::Metrics;
use broker_router::{ConnTable, Router as SubscriptionRouter};
use broker_rules::{BackpressurePolicy, RuleEngine};
use broker_session::SessionManager;
use brokerlink::BrokerFrame;
use reqwest::StatusCode;
use serde_json::{json, Value};
use tokio::net::TcpListener;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "indramqtt-tenant-ref-{label}-{}-{nanos}-{seq}",
        std::process::id()
    ))
}

async fn start_api_with_dir(dir: &std::path::Path) -> (String, ApiState, Arc<ConfigRegistry>) {
    let registry = Arc::new(ConfigRegistry::load(dir).expect("load config registry"));
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let sessions = Arc::new(SessionManager::new());
    let sub_router = Arc::new(SubscriptionRouter::new());
    let metrics = Arc::new(Metrics::new());
    let auth = Arc::new(MemoryAuth::new());
    let conns = Arc::new(ConnTable::default());
    let (edge_tx, _edge_rx) = tokio::sync::mpsc::unbounded_channel::<BrokerFrame>();
    let state = ApiState::new(
        engine,
        sessions,
        sub_router,
        metrics,
        auth,
        conns,
        Arc::clone(&registry),
        "indra-node-tenant-ref".to_string(),
        edge_tx,
    );
    let app = broker_api::router(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind api listener");
    let port = listener.local_addr().expect("api addr").port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://127.0.0.1:{port}"), state, registry)
}

fn issue_admin_token(state: &ApiState) -> String {
    state
        .admin_users
        .create("ref_admin", "AdminPass1!", AdminRole::Administrator, "")
        .expect("create admin");
    state.tokens.issue("ref_admin", AdminRole::Administrator)
}

async fn create_namespace(client: &reqwest::Client, base: &str, admin_token: &str, ns: &str) {
    let res = client
        .post(format!("{base}/api/v1/mt/ns/{ns}"))
        .bearer_auth(admin_token)
        .send()
        .await
        .expect("create namespace");
    assert!(
        res.status().is_success(),
        "namespace {ns} create failed: {}",
        res.status()
    );
}

async fn create_customer_api_key(
    client: &reqwest::Client,
    base: &str,
    admin_token: &str,
    name: &str,
    ns: &str,
) -> (String, String) {
    let res = client
        .post(format!("{base}/api/v1/api_key"))
        .bearer_auth(admin_token)
        .json(&json!({
            "name": name,
            "namespace": ns,
            "role": "administrator"
        }))
        .send()
        .await
        .expect("create api key");
    assert_eq!(res.status(), StatusCode::OK, "create api key {name}");
    let body: Value = res.json().await.expect("api key json");
    let key = body["api_key"].as_str().expect("api_key").to_string();
    let secret = body["api_secret"].as_str().expect("api_secret").to_string();
    (key, secret)
}

async fn read_json(res: reqwest::Response) -> (StatusCode, Value) {
    let status = res.status();
    let body: Value = res.json().await.unwrap_or(Value::Null);
    (status, body)
}

#[tokio::test]
async fn customer_api_key_secret_refs_rejected_on_all_write_and_probe_paths() {
    let dir = unique_dir("write-paths");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let existing_file = dir.join("public_sample.txt");
    std::fs::write(&existing_file, "http://example.com/hook").expect("write sample file");
    let missing_file = dir.join("does_not_exist.txt");

    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let admin = issue_admin_token(&state);
    let client = reqwest::Client::new();

    create_namespace(&client, &base, &admin, "acme").await;
    let (acme_key, acme_secret) =
        create_customer_api_key(&client, &base, &admin, "acme-key", "acme").await;

    // Seed valid resources so PUT update routes hit validation rather than 404.
    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "name": "acme_hook",
                "url": "http://example.com/hook"
            }))
            .send()
            .await
            .expect("seed connector"),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "seed connector: {body}");

    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/actions"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "name": "acme_action",
                "connector": "acme_hook",
                "parameters": { "path": "/events" }
            }))
            .send()
            .await
            .expect("seed action"),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "seed action: {body}");

    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/rules"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "id": "acme_rule",
                "sql": "SELECT payload FROM \"acme/t/#\"",
                "actions": []
            }))
            .send()
            .await
            .expect("seed rule"),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "seed rule: {body}");

    let existing_ref = format!("file:{}", existing_file.display());
    let missing_ref = format!("file:{}", missing_file.display());

    // Existing and missing file paths must return the exact same 400 body.
    let (st_exist, body_exist) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "name": "ref_exist",
                "url": existing_ref
            }))
            .send()
            .await
            .expect("connector existing ref"),
    )
    .await;
    let (st_miss, body_miss) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "name": "ref_miss",
                "url": missing_ref
            }))
            .send()
            .await
            .expect("connector missing ref"),
    )
    .await;
    assert_eq!(st_exist, StatusCode::BAD_REQUEST);
    assert_eq!(st_miss, StatusCode::BAD_REQUEST);
    assert_eq!(body_exist["code"], "BAD_REQUEST");
    assert_eq!(body_exist, body_miss);
    assert!(body_exist["message"].as_str().unwrap_or("").contains("url"));

    // Same parity on POST /api/v1/connectors_probe.
    let (st_pe, body_pe) = read_json(
        client
            .post(format!("{base}/api/v1/connectors_probe"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "url": format!("file:{}", existing_file.display())
            }))
            .send()
            .await
            .expect("probe existing ref"),
    )
    .await;
    let (st_pm, body_pm) = read_json(
        client
            .post(format!("{base}/api/v1/connectors_probe"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "url": format!("file:{}", missing_file.display())
            }))
            .send()
            .await
            .expect("probe missing ref"),
    )
    .await;
    assert_eq!(st_pe, StatusCode::BAD_REQUEST);
    assert_eq!(st_pm, StatusCode::BAD_REQUEST);
    assert_eq!(body_pe, body_pm);

    // Reject top-level, nested object, array element, leading whitespace, and env: refs.
    let cases = [
        (
            "POST",
            "/api/v1/connectors",
            json!({"type": "webhook", "name": "c_nested", "url": "http://example.com", "headers": {"Authorization": "  env:SECRET_TOKEN"}}),
            "headers.Authorization",
        ),
        (
            "PUT",
            "/api/v1/connectors/acme_hook",
            json!({"type": "webhook", "name": "acme_hook", "url": "http://example.com", "tags": ["ok", "  file:/etc/hosts"]}),
            "tags[1]",
        ),
        (
            "POST",
            "/api/v1/actions",
            json!({"type": "webhook", "name": "a_ref", "connector": "acme_hook", "parameters": {"headers": {"x-key": "env:API_KEY"}}}),
            "parameters.headers.x-key",
        ),
        (
            "PUT",
            "/api/v1/actions/acme_action",
            json!({"type": "webhook", "name": "acme_action", "connector": "acme_hook", "parameters": {"path": "  file:/etc/hosts"}}),
            "parameters.path",
        ),
        (
            "POST",
            "/api/v1/rules",
            json!({"id": "r_ref", "sql": "SELECT payload FROM \"acme/t/#\"", "actions": [{"function": "republish", "args": {"topic": "acme/out", "payload": "env:MY_VAR"}}]}),
            "actions[0].args.payload",
        ),
        (
            "PUT",
            "/api/v1/rules/acme_rule",
            json!({"sql": "SELECT payload FROM \"acme/t/#\"", "actions": [{"function": "republish", "args": {"topic": "acme/out", "payload": "  file:/etc/hosts"}}]}),
            "actions[0].args.payload",
        ),
        (
            "POST",
            "/api/v1/actions_probe",
            json!({"type": "webhook", "url": "http://example.com", "parameters": {"body": "env:MY_VAR"}}),
            "parameters.body",
        ),
    ];

    for (method, path, payload, expected_field) in cases {
        let req = match method {
            "POST" => client.post(format!("{base}{path}")),
            "PUT" => client.put(format!("{base}{path}")),
            _ => unreachable!(),
        };
        let (st, body) = read_json(
            req.basic_auth(&acme_key, Some(&acme_secret))
                .json(&payload)
                .send()
                .await
                .expect("send ref case"),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "{method} {path} should refuse secret ref: {body}"
        );
        assert_eq!(body["code"], "BAD_REQUEST");
        let msg = body["message"].as_str().unwrap_or("");
        assert!(
            msg.contains(expected_field),
            "{method} {path} message {msg:?} should name {expected_field:?}"
        );
    }

    // Operator on default tenant may still use file: references.
    let (st_op, body_op) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .bearer_auth(&admin)
            .json(&json!({
                "type": "webhook",
                "name": "op_hook",
                "url": format!("file:{}", existing_file.display())
            }))
            .send()
            .await
            .expect("operator file ref"),
    )
    .await;
    assert_eq!(
        st_op,
        StatusCode::CREATED,
        "operator default tenant should keep file: ref: {body_op}"
    );
}

#[tokio::test]
async fn customer_api_key_probe_and_catalogue_routes_enforced() {
    let dir = unique_dir("probes-catalogue");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let (base, state, registry) = start_api_with_dir(&dir).await;
    let admin = issue_admin_token(&state);
    let client = reqwest::Client::new();

    create_namespace(&client, &base, &admin, "tenant_a").await;
    create_namespace(&client, &base, &admin, "tenant_b").await;
    let (key_a, sec_a) = create_customer_api_key(&client, &base, &admin, "key-a", "tenant_a").await;
    let (key_b, sec_b) = create_customer_api_key(&client, &base, &admin, "key-b", "tenant_b").await;

    // Catalogue routes are readable by customer API keys.
    for path in [
        "/api/v1/schemas/connectors",
        "/api/v1/schemas/actions",
        "/api/v1/action_types",
    ] {
        let res = client
            .get(format!("{base}{path}"))
            .basic_auth(&key_a, Some(&sec_a))
            .send()
            .await
            .expect("get catalogue");
        assert_eq!(res.status(), StatusCode::OK, "GET {path}");
    }

    // Operator-only schema remains forbidden for customer API keys.
    let res = client
        .get(format!("{base}/api/v1/schemas/hotconf"))
        .basic_auth(&key_a, Some(&sec_a))
        .send()
        .await
        .expect("get hotconf");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // Seed a connector owned by tenant_b.
    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .basic_auth(&key_b, Some(&sec_b))
            .json(&json!({
                "type": "webhook",
                "name": "b_secret_hook",
                "url": "http://example.com/hook"
            }))
            .send()
            .await
            .expect("seed tenant_b connector"),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "seed tenant_b: {body}");

    // Tenant A probing tenant B's connector must match probing a missing connector.
    let (st_cross, body_cross) = read_json(
        client
            .post(format!("{base}/api/v1/actions_probe"))
            .basic_auth(&key_a, Some(&sec_a))
            .json(&json!({
                "type": "webhook",
                "connector": "b_secret_hook"
            }))
            .send()
            .await
            .expect("cross tenant probe"),
    )
    .await;
    let (st_miss, body_miss) = read_json(
        client
            .post(format!("{base}/api/v1/actions_probe"))
            .basic_auth(&key_a, Some(&sec_a))
            .json(&json!({
                "type": "webhook",
                "connector": "missing_hook"
            }))
            .send()
            .await
            .expect("missing connector probe"),
    )
    .await;
    assert_eq!(st_cross, StatusCode::BAD_REQUEST);
    assert_eq!(st_miss, StatusCode::BAD_REQUEST);
    assert_eq!(body_cross["code"], body_miss["code"]);

    // Pre-existing stored connector for tenant_a containing a file: ref is refused on probe.
    let existing_file = dir.join("preexisting.txt");
    std::fs::write(&existing_file, "http://127.0.0.1:19999/hook").expect("write file");
    let mut legacy_snapshot = (*registry.snapshot()).clone();
    legacy_snapshot
        .connectors
        .connectors
        .push(broker_config::ConnectorEntry {
            id: "a_legacy_ref".to_string(),
            connector_type: "webhook".to_string(),
            enable: true,
            tenant: "tenant_a".to_string(),
            config: json!({
                "type": "webhook",
                "name": "a_legacy_ref",
                "url": format!("file:{}", existing_file.display())
            })
            .to_string(),
        });
    registry
        .commit_whole(legacy_snapshot, "test", "seed legacy tenant connector")
        .expect("commit legacy connector");
    state
        .connectors
        .seed_from_registry(&registry, &state.engine);

    let (st_legacy, body_legacy) = read_json(
        client
            .post(format!("{base}/api/v1/actions_probe"))
            .basic_auth(&key_a, Some(&sec_a))
            .json(&json!({
                "type": "webhook",
                "connector": "a_legacy_ref"
            }))
            .send()
            .await
            .expect("probe legacy connector"),
    )
    .await;
    assert_eq!(st_legacy, StatusCode::BAD_REQUEST, "{body_legacy}");
    assert_eq!(body_legacy["code"], "BAD_REQUEST");

    // Own valid connector probe reaches validation/probe handler (not 403).
    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .basic_auth(&key_a, Some(&sec_a))
        .json(&json!({
            "type": "console"
        }))
        .send()
        .await
        .expect("console connector probe");
    assert_ne!(res.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn restore_and_import_reject_tenant_secret_refs() {
    let dir = unique_dir("restore-import");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let (base, state, registry) = start_api_with_dir(&dir).await;
    let admin = issue_admin_token(&state);
    let client = reqwest::Client::new();

    create_namespace(&client, &base, &admin, "acme").await;

    // Build a snapshot containing a customer-tenant connector with a secret ref.
    let mut bad_snapshot = (*registry.snapshot()).clone();
    bad_snapshot
        .connectors
        .connectors
        .push(broker_config::ConnectorEntry {
            id: "legacy_bad".to_string(),
            connector_type: "webhook".to_string(),
            enable: true,
            tenant: "acme".to_string(),
            config: json!({
                "type": "webhook",
                "name": "legacy_bad",
                "url": "file:/etc/hosts"
            })
            .to_string(),
        });
    let version = registry
        .commit_whole(bad_snapshot, "test", "seed legacy ref snapshot")
        .expect("commit snapshot");

    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/config/history/{version}/restore"))
            .bearer_auth(&admin)
            .json(&json!({}))
            .send()
            .await
            .expect("restore history"),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "restore must refuse tenant secret ref: {body}"
    );
}
