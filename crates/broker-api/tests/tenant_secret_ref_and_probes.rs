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
    assert_eq!(body_pe["code"], "TEST_FAILED");
    assert_eq!(body_pe, body_pm);

    // Reject top-level, nested object, array element, leading whitespace, and env: refs.
    let cases = [
        (
            "POST",
            "/api/v1/connectors",
            json!({"type": "webhook", "name": "c_nested", "url": "http://example.com", "headers": {"Authorization": "  env:SECRET_TOKEN"}}),
            "headers.Authorization",
            "BAD_REQUEST",
        ),
        (
            "PUT",
            "/api/v1/connectors/acme_hook",
            json!({"type": "webhook", "name": "acme_hook", "url": "http://example.com", "tags": ["ok", "  file:/etc/hosts"]}),
            "tags[1]",
            "BAD_REQUEST",
        ),
        (
            "POST",
            "/api/v1/actions",
            json!({"type": "webhook", "name": "a_ref", "connector": "acme_hook", "parameters": {"headers": {"x-key": "env:API_KEY"}}}),
            "parameters.headers.x-key",
            "BAD_REQUEST",
        ),
        (
            "PUT",
            "/api/v1/actions/acme_action",
            json!({"type": "webhook", "name": "acme_action", "connector": "acme_hook", "parameters": {"path": "  file:/etc/hosts"}}),
            "parameters.path",
            "BAD_REQUEST",
        ),
        (
            "POST",
            "/api/v1/rules",
            json!({"id": "r_ref", "sql": "SELECT payload FROM \"acme/t/#\"", "actions": [{"function": "republish", "args": {"topic": "acme/out", "payload": "env:MY_VAR"}}]}),
            "actions[0].args.payload",
            "BAD_REQUEST",
        ),
        (
            "PUT",
            "/api/v1/rules/acme_rule",
            json!({"sql": "SELECT payload FROM \"acme/t/#\"", "actions": [{"function": "republish", "args": {"topic": "acme/out", "payload": "  file:/etc/hosts"}}]}),
            "actions[0].args.payload",
            "BAD_REQUEST",
        ),
        (
            "POST",
            "/api/v1/actions_probe",
            json!({"type": "webhook", "url": "http://example.com", "parameters": {"body": "env:MY_VAR"}}),
            "parameters.body",
            "TEST_FAILED",
        ),
    ];

    for (method, path, payload, expected_field, expected_code) in cases {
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
        assert_eq!(body["code"], expected_code, "{method} {path}: {body}");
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
    assert_eq!(body_legacy["code"], "TEST_FAILED");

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

    // Backup import containing a rule with a tenant secret ref must be rejected.
    let backup_dir = dir.join("backup");
    std::fs::create_dir_all(&backup_dir).expect("create backup dir");
    let archive_name = "tenant_rule_ref.tar.gz";
    let archive_path = backup_dir.join(archive_name);
    let rules_json = serde_json::to_vec(&json!({
        "rules": [
            {
                "id": "imp_rule",
                "name": "imp_rule",
                "description": "",
                "metadata": {},
                "tenant": "acme",
                "topic_filter": "acme/t/#",
                "sql_query": "SELECT payload FROM \"acme/t/#\"",
                "enabled": true,
                "actions": [
                    {
                        "name": "republish",
                        "args": { "topic": "acme/out", "payload": "file:/etc/hosts" }
                    }
                ]
            }
        ]
    }))
    .expect("rules json");
    let meta_json = serde_json::to_vec(&json!({
        "version": 1,
        "roots": ["rules"]
    }))
    .expect("meta json");
    {
        let file = std::fs::File::create(&archive_path).expect("create archive");
        let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut tar = tar::Builder::new(encoder);
        for (name, bytes) in [("meta.json", &meta_json), ("rules.json", &rules_json)] {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, name, bytes.as_slice())
                .expect("append tar entry");
        }
        tar.into_inner()
            .expect("finish tar")
            .finish()
            .expect("finish gzip");
    }

    let (st_imp, body_imp) = read_json(
        client
            .post(format!("{base}/api/v1/data/import"))
            .bearer_auth(&admin)
            .json(&json!({ "filename": archive_name }))
            .send()
            .await
            .expect("import archive"),
    )
    .await;
    assert_eq!(
        st_imp,
        StatusCode::BAD_REQUEST,
        "import must refuse tenant rule secret ref: {body_imp}"
    );

    // Backup import containing a serialized tenant action config with a secret ref.
    let actions_before = registry.snapshot().actions.actions.clone();
    let act_archive_name = "tenant_action_ref.tar.gz";
    let act_archive_path = backup_dir.join(act_archive_name);
    let actions_json = serde_json::to_vec(&json!({
        "actions": [
            {
                "id": "imp_action",
                "action_type": "webhook",
                "enable": true,
                "tenant": "acme",
                "config": json!({
                    "parameters": { "headers": { "x-token": "file:/etc/hosts" } }
                }).to_string()
            }
        ]
    }))
    .expect("actions json");
    let act_meta_json = serde_json::to_vec(&json!({
        "version": 1,
        "roots": ["actions"]
    }))
    .expect("meta json");
    {
        let file = std::fs::File::create(&act_archive_path).expect("create actions archive");
        let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut tar = tar::Builder::new(encoder);
        for (name, bytes) in [
            ("meta.json", &act_meta_json),
            ("actions.json", &actions_json),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, name, bytes.as_slice())
                .expect("append tar entry");
        }
        tar.into_inner()
            .expect("finish tar")
            .finish()
            .expect("finish gzip");
    }

    let (st_act_imp, body_act_imp) = read_json(
        client
            .post(format!("{base}/api/v1/data/import"))
            .bearer_auth(&admin)
            .json(&json!({ "filename": act_archive_name }))
            .send()
            .await
            .expect("import actions archive"),
    )
    .await;
    assert_eq!(
        st_act_imp,
        StatusCode::BAD_REQUEST,
        "import must refuse tenant action secret ref: {body_act_imp}"
    );
    assert_eq!(registry.snapshot().actions.actions, actions_before);
}

#[tokio::test]
async fn legacy_tenant_influxdb_startup_probe_never_dials_target() {
    let dir = unique_dir("startup-probe-policy");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let canary_file = dir.join("canary_token.txt");
    std::fs::write(&canary_file, "CANARY_SECRET_VALUE").expect("write canary");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind capture listener");
    let capture_port = listener.local_addr().expect("capture addr").port();
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let capture_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let (_base, state, registry) = start_api_with_dir(&dir).await;
    let mut legacy_snapshot = (*registry.snapshot()).clone();
    legacy_snapshot
        .connectors
        .connectors
        .push(broker_config::ConnectorEntry {
            id: "legacy_influx".to_string(),
            connector_type: "influxdb".to_string(),
            enable: true,
            tenant: "acme".to_string(),
            config: json!({
                "type": "influxdb",
                "name": "legacy_influx",
                "server": format!("127.0.0.1:{capture_port}"),
                "bucket": "b",
                "org": "o",
                "token": format!("file:{}", canary_file.display())
            })
            .to_string(),
        });
    registry
        .commit_whole(legacy_snapshot, "test", "seed legacy influx connector")
        .expect("commit legacy influx");

    state
        .connectors
        .seed_from_registry(&registry, &state.engine);

    let mut ssrf = broker_config::SsrfConf::default();
    ssrf.allow_cidrs.push("127.0.0.1/32".to_string());
    broker_api::v5::action_sinks::spawn_startup_probes(
        Arc::clone(&state.engine),
        Arc::clone(&state.connectors),
        Arc::clone(&state.actions),
        Arc::clone(&state.action_sink_locks),
        ssrf,
    );

    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    capture_task.abort();

    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "startup probe must not dial a refused legacy tenant connector"
    );
    let stored = state
        .connectors
        .get("legacy_influx")
        .expect("stored connector");
    assert_eq!(stored["status"], "disconnected");
}

#[tokio::test]
async fn action_probe_uses_stored_connector_target_ignoring_body_target() {
    let dir = unique_dir("probe-effective-doc");
    std::fs::create_dir_all(&dir).expect("create temp dir");

    let stored_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stored listener");
    let stored_port = stored_listener.local_addr().expect("stored addr").port();
    let stored_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stored_hits_clone = Arc::clone(&stored_hits);
    let stored_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = stored_listener.accept().await {
                stored_hits_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let conflict_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind conflict listener");
    let conflict_port = conflict_listener
        .local_addr()
        .expect("conflict addr")
        .port();
    let conflict_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let conflict_hits_clone = Arc::clone(&conflict_hits);
    let conflict_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = conflict_listener.accept().await {
                conflict_hits_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let admin = issue_admin_token(&state);
    let client = reqwest::Client::new();

    // Allow loopback in SSRF so the test verifies target selection directly.
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&admin)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback");
    assert_eq!(res.status(), StatusCode::OK);

    create_namespace(&client, &base, &admin, "acme").await;
    let (acme_key, acme_secret) =
        create_customer_api_key(&client, &base, &admin, "acme-key", "acme").await;

    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "name": "stored_hook",
                "url": format!("http://127.0.0.1:{stored_port}/hook")
            }))
            .send()
            .await
            .expect("create stored connector"),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create stored connector: {body}");

    let _ = client
        .post(format!("{base}/api/v1/actions_probe"))
        .basic_auth(&acme_key, Some(&acme_secret))
        .json(&json!({
            "type": "webhook",
            "connector": "stored_hook",
            "url": format!("http://127.0.0.1:{conflict_port}/capture")
        }))
        .send()
        .await
        .expect("probe action with conflicting target");

    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    stored_task.abort();
    conflict_task.abort();

    assert_eq!(
        conflict_hits.load(Ordering::SeqCst),
        0,
        "conflicting body target must not be dialed when connector is named"
    );
    assert!(
        stored_hits.load(Ordering::SeqCst) >= 1,
        "stored connector target should be used for the action probe"
    );
}

#[tokio::test]
async fn backup_import_failure_rolls_back_live_bans() {
    let dir = unique_dir("backup-ban-rollback");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let (base, state, registry) = start_api_with_dir(&dir).await;
    let admin = issue_admin_token(&state);
    let client = reqwest::Client::new();

    // Seed an active ban.
    let res = client
        .post(format!("{base}/api/v1/banned"))
        .bearer_auth(&admin)
        .json(&json!({
            "as": "clientid",
            "who": "blocked-client",
            "reason": "test ban"
        }))
        .send()
        .await
        .expect("create ban");
    assert_eq!(res.status(), StatusCode::OK);
    let bans_before = state.bans.list_live();
    assert!(!bans_before.is_empty(), "expected seeded ban");

    // Seed a legacy tenant connector containing a secret ref so whole-candidate validation fails.
    let mut legacy_snapshot = (*registry.snapshot()).clone();
    legacy_snapshot
        .connectors
        .connectors
        .push(broker_config::ConnectorEntry {
            id: "legacy_bad_ban".to_string(),
            connector_type: "webhook".to_string(),
            enable: true,
            tenant: "acme".to_string(),
            config: json!({
                "type": "webhook",
                "name": "legacy_bad_ban",
                "url": "file:/etc/hosts"
            })
            .to_string(),
        });
    registry
        .commit_whole(legacy_snapshot, "test", "seed legacy ref")
        .expect("commit legacy ref");

    // Build a backup archive that clears the ban table.
    let backup_dir = dir.join("backup");
    std::fs::create_dir_all(&backup_dir).expect("create backup dir");
    let archive_name = "clear_bans.tar.gz";
    let archive_path = backup_dir.join(archive_name);
    let meta_json = serde_json::to_vec(&json!({
        "version": 1,
        "roots": [],
        "tables": ["banned"]
    }))
    .expect("meta json");
    let banned_json = b"[]".to_vec();
    {
        let file = std::fs::File::create(&archive_path).expect("create archive");
        let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut tar = tar::Builder::new(encoder);
        for (name, bytes) in [("meta.json", &meta_json), ("banned.json", &banned_json)] {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            tar.append_data(&mut header, name, bytes.as_slice())
                .expect("append tar entry");
        }
        tar.into_inner()
            .expect("finish tar")
            .finish()
            .expect("finish gzip");
    }

    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/data/import"))
            .bearer_auth(&admin)
            .json(&json!({ "filename": archive_name }))
            .send()
            .await
            .expect("import archive"),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "import should fail: {body}");
    assert_eq!(
        state.bans.list_live().len(),
        bans_before.len(),
        "live bans must be restored when import validation fails"
    );
}

#[tokio::test]
async fn customer_tls_keys_and_mongodb_file_options_rejected() {
    let dir = unique_dir("tls-mongo-opts");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let admin = issue_admin_token(&state);
    let client = reqwest::Client::new();

    create_namespace(&client, &base, &admin, "acme").await;
    let (acme_key, acme_secret) =
        create_customer_api_key(&client, &base, &admin, "acme-key", "acme").await;

    // All six TLS path field names at top-level `ssl` and `parameters.ssl`, plus unknown key.
    for field in [
        "cacertfile",
        "ca_cert_file",
        "certfile",
        "client_cert_file",
        "keyfile",
        "client_key_file",
        "unknown_ssl_opt",
    ] {
        for nested in [false, true] {
            let ssl_obj = json!({ "enable": true, field: "/etc/hosts" });
            let payload = if nested {
                json!({
                    "type": "webhook",
                    "name": "tls_bad",
                    "url": "http://example.com/hook",
                    "parameters": { "ssl": ssl_obj }
                })
            } else {
                json!({
                    "type": "webhook",
                    "name": "tls_bad",
                    "url": "http://example.com/hook",
                    "ssl": ssl_obj
                })
            };
            let (st, body) = read_json(
                client
                    .post(format!("{base}/api/v1/connectors"))
                    .basic_auth(&acme_key, Some(&acme_secret))
                    .json(&payload)
                    .send()
                    .await
                    .expect("send tls test"),
            )
            .await;
            assert_eq!(
                st,
                StatusCode::BAD_REQUEST,
                "ssl.{field} (nested={nested}) should be rejected: {body}"
            );
            assert_eq!(body["code"], "BAD_REQUEST");
        }
    }

    // MongoDB tlsCAFile / tlsCertificateKeyFile options refused on create, update, and probe.
    let (st, body) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "name": "acme_mongo_upd",
                "url": "http://example.com/hook"
            }))
            .send()
            .await
            .expect("seed connector"),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "seed connector: {body}");

    for opt in [
        "tlsCAFile=/etc/hosts",
        "tlscertificatekeyfile=/etc/hosts",
        "appName=a#&tls=true&tlsCAFile=/etc/hosts",
    ] {
        let bad_server = format!("mongodb://mongo.example.com:27017/?{opt}");
        let (st_c, body_c) = read_json(
            client
                .post(format!("{base}/api/v1/connectors"))
                .basic_auth(&acme_key, Some(&acme_secret))
                .json(&json!({
                    "type": "mongodb",
                    "name": "m_bad",
                    "server": bad_server,
                    "database": "iot"
                }))
                .send()
                .await
                .expect("create mongo bad"),
        )
        .await;
        assert_eq!(st_c, StatusCode::BAD_REQUEST, "create {opt}: {body_c}");
        assert_eq!(body_c["code"], "BAD_REQUEST");

        let (st_u, body_u) = read_json(
            client
                .put(format!("{base}/api/v1/connectors/acme_mongo_upd"))
                .basic_auth(&acme_key, Some(&acme_secret))
                .json(&json!({
                    "type": "mongodb",
                    "name": "acme_mongo_upd",
                    "server": bad_server,
                    "database": "iot"
                }))
                .send()
                .await
                .expect("update mongo bad"),
        )
        .await;
        assert_eq!(st_u, StatusCode::BAD_REQUEST, "update {opt}: {body_u}");
        assert_eq!(body_u["code"], "BAD_REQUEST");

        let (st_p, body_p) = read_json(
            client
                .post(format!("{base}/api/v1/connectors_probe"))
                .basic_auth(&acme_key, Some(&acme_secret))
                .json(&json!({
                    "type": "mongodb",
                    "server": bad_server,
                    "database": "iot"
                }))
                .send()
                .await
                .expect("probe mongo bad"),
        )
        .await;
        assert_eq!(st_p, StatusCode::BAD_REQUEST, "probe {opt}: {body_p}");
        assert_eq!(body_p["code"], "TEST_FAILED");
    }

    // Contract-valid non-path SSL options are accepted for tenant callers.
    let (st_ok, body_ok) = read_json(
        client
            .post(format!("{base}/api/v1/connectors"))
            .basic_auth(&acme_key, Some(&acme_secret))
            .json(&json!({
                "type": "webhook",
                "name": "acme_ssl_ok",
                "url": "https://example.com/hook",
                "ssl": {
                    "enable": true,
                    "versions": ["tlsv1.3"],
                    "depth": 10
                }
            }))
            .send()
            .await
            .expect("create valid ssl connector"),
    )
    .await;
    assert_eq!(st_ok, StatusCode::CREATED, "valid ssl connector: {body_ok}");
}

#[tokio::test]
async fn direct_build_connector_with_ssrf_blocks_loopback_sinks() {
    use broker_protocol::{QoS, Topic};
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("listener addr").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let accept_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let ssrf = broker_config::SsrfConf::default();
    let topic = Topic::new("sensors/t1").expect("topic");
    let payload = Bytes::from_static(br#"{"v":1}"#);

    let cases = vec![
        (
            "postgres",
            json!({
                "connection_url": format!("postgres://postgres:pw@127.0.0.1:{port}/postgres"),
                "sql_template": "INSERT INTO events (topic, qos, payload) VALUES ($1, $2, $3)",
                "batch_size": 1,
                "pool_size": 1
            }),
        ),
        (
            "mysql",
            json!({
                "connection_url": format!("mysql://root:pw@127.0.0.1:{port}/test"),
                "sql_template": "INSERT INTO events (topic, qos, payload) VALUES (?, ?, ?)",
                "batch_size": 1,
                "pool_size": 1
            }),
        ),
        (
            "redis",
            json!({
                "endpoint": format!("redis://127.0.0.1:{port}/0"),
                "command": "set",
                "key_template": "k"
            }),
        ),
        #[cfg(feature = "rabbitmq")]
        (
            "rabbitmq",
            json!({
                "endpoint": format!("amqp://guest:guest@127.0.0.1:{port}/%2f"),
                "exchange": "amq.topic",
                "routing_key_template": "t.1",
                "delivery_mode": 1,
                "pool_size": 1
            }),
        ),
    ];

    for (kind, config) in cases {
        let req = broker_api::CreateConnectorRequest {
            id: format!("direct_{kind}"),
            kind: kind.to_string(),
            config,
        };
        let (_name, sink) = broker_api::build_connector_with_ssrf(&req, &ssrf)
            .await
            .unwrap_or_else(|e| panic!("build {kind} connector: {e}"));
        let err = sink
            .send(&topic, &payload, QoS::AtLeastOnce)
            .await
            .expect_err(&format!("{kind} must refuse loopback under SSRF"));
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("address policy"),
            "{kind} unexpected error: {err}"
        );
    }

    accept_task.abort();
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn enterprise_http_and_alloydb_sinks_block_loopback_without_connecting() {
    use broker_connectors_enterprise::alloydb::{
        AlloydbAuth, AlloydbConfig, AlloydbTransport, PgDriverAlloydbTransport,
    };
    use broker_connectors_enterprise::datalayers::{DatalayersConfig, HttpDatalayersTransport};
    use broker_connectors_enterprise::doris::{
        DorisAuth, DorisHeaders, DorisSinkConfig, DorisTransport, HttpDorisTransport,
    };
    use broker_connectors_enterprise::iotdb::{
        HttpIotDbTransport, IotDbAuth, IotDbDataType, IotDbSinkConfig, IotDbTabletRequest,
        IotDbTransport,
    };
    use broker_connectors_enterprise::tdengine::{
        HttpTdengineTransport, TdengineAuth, TdengineSinkConfig, TdengineTransport,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("listener addr").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let accept_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let ssrf = broker_config::SsrfConf::default();
    let client = broker_connectors::http_ssrf::build_http_client(
        &ssrf,
        Some(std::time::Duration::from_secs(2)),
    )
    .expect("build ssrf http client");

    // TDengine HTTP
    let td_cfg: TdengineSinkConfig = serde_json::from_value(json!({
        "endpoint": format!("http://127.0.0.1:{port}"),
        "database": "iot",
        "stable_name": "meters",
        "subtable_template": "d_${client_id}"
    }))
    .expect("tdengine config");
    let td = HttpTdengineTransport::new(&td_cfg, client.clone())
        .expect("tdengine transport")
        .with_ssrf(ssrf.clone());
    assert!(td
        .execute_sql(
            "iot",
            "INSERT INTO t VALUES (NOW, 1)",
            &TdengineAuth::Basic {
                username: "root".to_string(),
                password: "pw".to_string(),
            },
        )
        .await
        .is_err());

    // IoTDB HTTP
    let iot_cfg: IotDbSinkConfig = serde_json::from_value(json!({
        "endpoint": format!("http://127.0.0.1:{port}/rest/v2"),
        "device_path_template": "root.sg.d1",
        "auth": { "username": "root", "password": "pw" },
        "measurements": ["m"],
        "data_types": ["FLOAT"]
    }))
    .expect("iotdb config");
    let iot = HttpIotDbTransport::new(&iot_cfg, client.clone())
        .expect("iotdb transport")
        .with_ssrf(ssrf.clone());
    let req = IotDbTabletRequest {
        device: "root.sg.d1".to_string(),
        is_aligned: false,
        timestamps: vec![1],
        measurements: vec!["m".to_string()],
        data_types: vec![IotDbDataType::Float],
        values: vec![vec![json!(1.0)]],
    };
    assert!(iot
        .insert_tablet(
            req,
            &IotDbAuth {
                username: "root".to_string(),
                password: "pw".to_string(),
            },
        )
        .await
        .is_err());

    // Doris HTTP
    let doris_cfg: DorisSinkConfig = serde_json::from_value(json!({
        "fe_host": "127.0.0.1",
        "http_port": port,
        "database": "db",
        "table_template": "t",
        "auth": { "username": "root", "password": "pw" }
    }))
    .expect("doris config");
    let doris = HttpDorisTransport::new(&doris_cfg, client.clone())
        .expect("doris transport")
        .with_ssrf(ssrf.clone());
    let hdrs = DorisHeaders {
        format: "json".to_string(),
        strip_outer_array: true,
        label: "ssrf-test".to_string(),
        jsonpaths: None,
        max_filter_ratio: None,
    };
    assert!(doris
        .stream_load(
            "db",
            "t",
            b"[]",
            &hdrs,
            &DorisAuth {
                username: "root".to_string(),
                password: "pw".to_string(),
            },
        )
        .await
        .is_err());

    // Datalayers HTTP
    let dl_cfg: DatalayersConfig = serde_json::from_value(json!({
        "endpoint": format!("http://127.0.0.1:{port}"),
        "database": "db",
        "table": "t"
    }))
    .expect("datalayers config");
    let dl = HttpDatalayersTransport::with_client(&dl_cfg, client).with_ssrf(ssrf.clone());
    assert!(dl.execute_sql("SELECT 1").await.is_err());

    // AlloyDB PostgreSQL wire transport
    let alloy_cfg = AlloydbConfig {
        host: "127.0.0.1".to_string(),
        port,
        database: "db".to_string(),
        username: "postgres".to_string(),
        auth: AlloydbAuth::Password {
            password: "pw".to_string(),
        },
        table: "events".to_string(),
        column_mappings: Vec::new(),
        batch_size: Some(1),
        buffer_capacity: None,
        timeout_ms: Some(2000),
        tls: None,
        ca_bundle_pem: None,
        tls_ca_file: None,
    };
    let alloy = PgDriverAlloydbTransport::new(&alloy_cfg).with_ssrf(ssrf);
    let err = alloy
        .execute("SELECT 1", &[])
        .await
        .expect_err("alloydb loopback must be refused");
    assert!(
        err.to_string().to_lowercase().contains("address policy"),
        "unexpected alloydb error: {err}"
    );

    accept_task.abort();
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn direct_build_connector_with_ssrf_blocks_remaining_loopback_sinks() {
    use broker_protocol::{QoS, Topic};
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("listener addr").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let accept_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let ssrf = broker_config::SsrfConf::default();
    let topic = Topic::new("sensors/t1").expect("topic");
    let payload = Bytes::from_static(br#"{"v":1,"temp":21.5}"#);

    let cases: Vec<(&str, serde_json::Value)> = vec![
        (
            "tdengine",
            json!({
                "endpoint": format!("http://127.0.0.1:{port}"),
                "database": "iot",
                "stable_name": "meters",
                "subtable_template": "d1",
                "auth": { "type": "basic", "username": "root", "password": "pw" },
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "tdengine",
            json!({
                "endpoint": format!("http://127.0.0.1:{port}"),
                "database": "iot",
                "stable_name": "meters",
                "subtable_template": "d1",
                "auth": { "type": "token", "token": "tok" },
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "iotdb",
            json!({
                "endpoint": format!("http://127.0.0.1:{port}/rest/v2"),
                "device_path_template": "root.sg.d1",
                "auth": { "username": "root", "password": "pw" },
                "measurements": ["temp"],
                "data_types": ["FLOAT"],
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "opentsdb",
            json!({
                "endpoint": format!("http://127.0.0.1:{port}"),
                "protocol": "http",
                "metric_template": "cpu.usage",
                "value_field": "v",
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "doris",
            json!({
                "fe_host": "127.0.0.1",
                "http_port": port,
                "database": "db",
                "table_template": "t",
                "auth": { "username": "root", "password": "pw" },
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "datalayers",
            json!({
                "endpoint": format!("http://127.0.0.1:{port}"),
                "database": "db",
                "table": "t",
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "alloydb",
            json!({
                "host": "127.0.0.1",
                "port": port,
                "database": "db",
                "username": "postgres",
                "auth": { "type": "password", "password": "pw" },
                "table": "events",
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "mqtt_bridge",
            json!({
                "broker_address": format!("mqtt://127.0.0.1:{port}"),
                "client_id": "ssrf-bridge-test",
                "max_batch_size": 1,
                "linger_ms": 10
            }),
        ),
        (
            "mqtt_bridge",
            json!({
                "broker_address": format!("mqtts://127.0.0.1:{port}"),
                "client_id": "ssrf-bridge-tls-test",
                "max_batch_size": 1,
                "linger_ms": 10
            }),
        ),
        #[cfg(feature = "elasticsearch")]
        (
            "elasticsearch",
            json!({
                "endpoint": format!("http://127.0.0.1:{port}"),
                "index_template": "iot-events",
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "timestream",
            json!({
                "region": "us-east-1",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "database_name": "iot",
                "table_name": "events",
                "access_key_id": "ak",
                "secret_access_key": "sk",
                "measure_name_template": "temp",
                "multi_measure_mappings": { "temp": "DOUBLE" },
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        #[cfg(feature = "azure_blob")]
        (
            "azure_blob",
            json!({
                "account_name": "acct",
                "container_name": "ctr",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "auth": { "type": "sastoken", "sas_token": "sv=2021-06-08&sig=abc" },
                "blob_path_template": "b.json",
                "max_records_per_blob": 1,
                "timeout_ms": 2000
            }),
        ),
        #[cfg(feature = "azure_eventhubs")]
        (
            "azure_eventhubs",
            json!({
                "namespace": "ns",
                "event_hub": "eh",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "shared_access_key_name": "k",
                "shared_access_key": "c2VjcmV0",
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        #[cfg(feature = "bigquery")]
        (
            "bigquery",
            json!({
                "project_id": "proj",
                "dataset_id": "ds",
                "table_template": "tbl",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "auth": { "type": "accesstoken", "token": "tok" },
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "oci_streaming",
            json!({
                "region": "us-ashburn-1",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "stream_pool_id": "ocid1.streampool.oc1..test",
                "stream_id": "ocid1.stream.oc1..test",
                "tenancy_ocid": "ocid1.tenancy.oc1..test",
                "user_ocid": "ocid1.user.oc1..test",
                "fingerprint": "00:11:22:33:44:55:66:77:88:99:aa:bb:cc:dd:ee:ff",
                "private_key_pem": TEST_OCI_PRIVATE_KEY_PEM,
                "partition_key_template": "k",
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
    ];

    for (idx, (kind, config)) in cases.into_iter().enumerate() {
        let req = broker_api::CreateConnectorRequest {
            id: format!("direct_{kind}_{idx}"),
            kind: kind.to_string(),
            config,
        };
        let (_name, sink) = broker_api::build_connector_with_ssrf(&req, &ssrf)
            .await
            .unwrap_or_else(|e| panic!("build {kind}[{idx}] connector: {e}"));
        let err = sink
            .send(&topic, &payload, QoS::AtLeastOnce)
            .await
            .expect_err(&format!("{kind}[{idx}] must refuse loopback under SSRF"));
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("address policy") || msg.contains("ssrf") || msg.contains("denied"),
            "{kind}[{idx}] unexpected non-SSRF error: {err}"
        );
    }

    accept_task.abort();
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

/// Test-only RSA key (matches oci_streaming unit tests; never deployed).
const TEST_OCI_PRIVATE_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQCgQlU8hDdoMjP5
QU2fhr0g+2n5HQSvgQaDKkpZFftqbrMixmFg3pGQN+GZp9vIscT+BlNrJueigXpn
pRbhI0RRj8EvVl+4Or+0hdzeLDmfGl/9SIhnyiRsJ7YDeO3uZq/Cff2zMeXqqbk4
RgKwbQksnJPOOYgVOfPrLjHJdEkNcSxT44tyOVrhBVISYm+zUw4By4GSQXp4RoTa
8UFX/gHoa+31um/9yZfDf9ekzelBys+4iSBeJ6imdStCjt8K+71yxewMSMD6HiCj
2GWvp+mPixqf4GcwaiqoFgJj+IKspc3eyozqJY/+610aaSw/ooO2AFXfErJlJEBP
H5hITBUlAgMBAAECggEAErJqe1r5k+B3i9cAlWIE4royTOwDxe4JsnfWoLod0PcF
U0NNzR1qYicC3Qhmbe2/i9t1FAU/9QeiHkF2f+G7cMCSy1EKbdX807TiZdFHD7bm
CAjUUTeWNEAVziXnrG6yhsBoPuXNaylOALC6U5cFAP1riR3RMJjISmHjURuOAlFI
W8tlKq77I5a4L93IW+2/elDPTjhUYsQnSEtJPWG/BizSVihHSiHh2lAN0JLZChWk
6J2e2FaZYC28Swu/V+GLXLg0Ai8GkSZNYTqOf8HqnkB7X3G7+OMnLPW+0I5GPOh+
9aX9WXhGAI6gxJf6UjcD5axHV+mdfgQnxBsJY4HxqQKBgQDfUbtYzfLBxnnxk0H7
N+lhdiANA/YXiR4OljziTSTjnnSDdabktr3ubIofpEwjvAqKIdn5ruyqdT/9GOZt
/7sai0aqyIzGlQiLhkxHvHBIxGajRBbPq2BhLqQYBeL0Xy4oMcD5NjGoUuhcck0b
bw6h935CIJYzJQtx+K/U4I2DwwKBgQC3timBQPbq+wJx4yuyf+VOy4r9qW0/4DUM
pw3qo1tqOk1hKN6pZazov0qfrGEKIOG4Ws0rLCKgwKwocdfFfzPwTgg8srl5r5XM
k5r97mHNYqSlboAE2YIM+CziUmVqklkMqQ4Hs38jk3tswt6yY+syrfZbp/Rhh/XK
pVv1itr89wKBgQDBi1VihsNw+7IuE2Eo9/E1faoTfa5oAXdiTwUfYJqrB2aVlH77
VAHSRJGFEODIS62av/Hpepg0t3+ovE7hYLTpMXIii8OuS/Xm7pLnzUJHXqhRsa5P
d4kFUOX4yAlFn8QiI9TKaBSrfIdTr+Bx+VNmPlhXuWRTmTSNJ2pEhgU//wKBgAt7
Vxy88rG8/mofyJtfYvWJwyYXcLyNRsODrVr82rnI6w0ngMMVl7j0O7W/EFGRvInJ
IwmPuJpTcG8WrmWpjZV3SwyAHxd74eDnWMiGHZa4k5HDVjz3Wyl0WVnLzIrcmrQv
3LCeh1Ox5AToKQL9O7XvKXaRCLUPykzgCN9PzmABAoGAUW/AIrYerL0oU0KBRZ5B
6NX+5++R6jugN/spvVs4OLwPM5a6ud6Bq/+BA3aT7NWdfypVgybotEytsb/y1oe2
XdFhno110rcMp6WoQHM4dCWw3cmRNbMv2aleY2FrTZlpxEXeA47iF5/if1VHldmR
Y7LzJJ6LCjfUFy8dMINZC7M=
-----END PRIVATE KEY-----
";

#[tokio::test]
async fn try_register_live_sink_blocks_loopback_sinks() {
    use broker_protocol::{QoS, Topic};
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("listener addr").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let accept_task = tokio::spawn(async move {
        loop {
            if let Ok((_stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let dir = unique_dir("rules-ssrf-loopback");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let engine = broker_rules::RuleEngine::new(16, broker_rules::BackpressurePolicy::DropOldest);
    let topic = Topic::new("sensors/t1").expect("topic");
    let payload = Bytes::from_static(br#"{"v":1,"temp":21.5}"#);

    let cases: Vec<(&str, &str, serde_json::Value)> = vec![
        (
            "tdengine",
            "td_basic",
            json!({
                "server": format!("http://127.0.0.1:{port}"),
                "database": "iot",
                "stable": "meters",
                "subtable": "d1",
                "username": "root",
                "password": "pw",
                "metrics": { "temp": "1.0" },
                "tags": { "loc": "r1" },
                "timeout_ms": 2000
            }),
        ),
        (
            "tdengine",
            "td_token",
            json!({
                "server": format!("http://127.0.0.1:{port}"),
                "database": "iot",
                "stable": "meters",
                "subtable": "d1",
                "token": "tok",
                "metrics": { "temp": "1.0" },
                "tags": { "loc": "r1" },
                "timeout_ms": 2000
            }),
        ),
        (
            "iotdb",
            "iot_1",
            json!({
                "endpoint": format!("http://127.0.0.1:{port}/rest/v2"),
                "device": "root.sg.d1",
                "username": "root",
                "password": "pw",
                "measurements": ["temp"],
                "types": ["float"],
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        (
            "opentsdb",
            "ot_1",
            json!({
                "server": format!("http://127.0.0.1:{port}"),
                "protocol": "http",
                "metric": "cpu.usage",
                "value_field": "v",
                "timeout_ms": 2000
            }),
        ),
        (
            "doris",
            "doris_1",
            json!({
                "server": format!("http://127.0.0.1:{port}"),
                "database": "db",
                "table": "t",
                "username": "root",
                "password": "pw",
                "timeout_ms": 2000
            }),
        ),
        (
            "datalayers",
            "dl_1",
            json!({
                "server": format!("http://127.0.0.1:{port}"),
                "database": "db",
                "table": "t",
                "timeout_ms": 2000
            }),
        ),
        (
            "mqtt_bridge",
            "mb_1",
            json!({
                "server": format!("mqtt://127.0.0.1:{port}"),
                "clientid_prefix": "ssrf-rules-bridge",
                "batch_size": 1,
                "linger_ms": 10
            }),
        ),
        (
            "timestream",
            "ts_1",
            json!({
                "region": "us-east-1",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "database": "iot",
                "table": "events",
                "access_key_id": "ak",
                "secret_access_key": "sk",
                "measure_name": "temp",
                "measures": { "temp": "DOUBLE" },
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
        #[cfg(feature = "azure_blob")]
        (
            "azure_blob",
            "ab_1",
            json!({
                "account_name": "acct",
                "container_name": "ctr",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "sas_token": "sv=2021-06-08&sig=abc",
                "blob_path_template": "b.json",
                "timeout_ms": 2000
            }),
        ),
        #[cfg(feature = "azure_eventhubs")]
        (
            "azure_eventhubs",
            "aeh_1",
            json!({
                "namespace": "ns",
                "event_hub": "eh",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "shared_access_key_name": "k",
                "shared_access_key": "c2VjcmV0",
                "timeout_ms": 2000
            }),
        ),
        #[cfg(feature = "bigquery")]
        (
            "bigquery",
            "bq_1",
            json!({
                "project_id": "proj",
                "dataset_id": "ds",
                "table": "tbl",
                "endpoint": format!("http://127.0.0.1:{port}"),
                "authentication": { "type": "access_token", "token": "tok" },
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        ),
    ];

    for (kind, name, body) in cases {
        broker_api::v5::rules::try_register_live_sink_with_tenant(
            &engine, kind, name, &body, &dir, "default",
        )
        .await
        .unwrap_or_else(|e| panic!("register {kind}/{name}: {e}"));
        let sink = engine
            .connectors()
            .get(name)
            .unwrap_or_else(|| panic!("registered sink {name} missing"));
        let err = sink
            .send(&topic, &payload, QoS::AtLeastOnce)
            .await
            .expect_err(&format!("{kind}/{name} must refuse loopback under SSRF"));
        let msg = err.to_string().to_lowercase();
        assert!(
            msg.contains("address policy") || msg.contains("ssrf") || msg.contains("denied"),
            "{kind}/{name} unexpected non-SSRF error: {err}"
        );
    }

    // `oci_streaming` is refused by `kind_refusal` on the public create path,
    // so test its `register_live_sink_with_tenant` arm directly as well.
    let oci_body = json!({
        "region": "us-ashburn-1",
        "endpoint": format!("http://127.0.0.1:{port}"),
        "stream_pool_id": "ocid1.streampool.oc1..test",
        "stream_id": "ocid1.stream.oc1..test",
        "tenancy_ocid": "ocid1.tenancy.oc1..test",
        "user_ocid": "ocid1.user.oc1..test",
        "fingerprint": "00:11:22:33:44:55:66:77:88:99:aa:bb:cc:dd:ee:ff",
        "private_key_pem": TEST_OCI_PRIVATE_KEY_PEM,
        "partition_key": "k",
        "batch_size": 1,
        "timeout_ms": 2000
    });
    broker_api::v5::rules::register_live_sink_with_tenant(
        &engine,
        "oci_streaming",
        "oci_1",
        &oci_body,
        &dir,
        "default",
    )
    .await
    .expect("register oci_streaming");
    let oci_sink = engine
        .connectors()
        .get("oci_1")
        .expect("registered oci_1 sink missing");
    let oci_err = oci_sink
        .send(&topic, &payload, QoS::AtLeastOnce)
        .await
        .expect_err("oci_streaming must refuse loopback under SSRF");
    let oci_msg = oci_err.to_string().to_lowercase();
    assert!(
        oci_msg.contains("address policy")
            || oci_msg.contains("ssrf")
            || oci_msg.contains("denied"),
        "oci_streaming unexpected non-SSRF error: {oci_err}"
    );

    accept_task.abort();
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn direct_build_connector_with_ssrf_allows_permitted_targets_control() {
    use broker_protocol::{QoS, Topic};
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let port = listener.local_addr().expect("listener addr").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let accept_task = tokio::spawn(async move {
        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await;
                let _ = stream.shutdown().await;
            }
        }
    });

    let ssrf = broker_config::SsrfConf {
        enable: true,
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        ..Default::default()
    };
    let topic = Topic::new("sensors/t1").expect("topic");
    let payload = Bytes::from_static(br#"{"v":1}"#);

    let mqtt_req = broker_api::CreateConnectorRequest {
        id: "direct_mqtt_allowed".to_string(),
        kind: "mqtt_bridge".to_string(),
        config: json!({
            "broker_address": format!("mqtt://127.0.0.1:{port}"),
            "client_id": "ssrf-bridge-allowed",
            "max_batch_size": 1,
            "linger_ms": 10
        }),
    };
    let (_name, mqtt_sink) = broker_api::build_connector_with_ssrf(&mqtt_req, &ssrf)
        .await
        .expect("build allowed mqtt_bridge");
    let _ = mqtt_sink.send(&topic, &payload, QoS::AtLeastOnce).await;
    let after_mqtt = hits.load(Ordering::SeqCst);
    assert!(
        after_mqtt >= 1,
        "allowed mqtt_bridge should dial permitted loopback target"
    );

    #[cfg(feature = "elasticsearch")]
    {
        let es_req = broker_api::CreateConnectorRequest {
            id: "direct_es_allowed".to_string(),
            kind: "elasticsearch".to_string(),
            config: json!({
                "endpoint": format!("http://127.0.0.1:{port}"),
                "index_template": "iot-events",
                "batch_size": 1,
                "timeout_ms": 2000
            }),
        };
        let (_name, es_sink) = broker_api::build_connector_with_ssrf(&es_req, &ssrf)
            .await
            .expect("build allowed elasticsearch");
        let _ = es_sink.send(&topic, &payload, QoS::AtLeastOnce).await;
        assert!(
            hits.load(Ordering::SeqCst) > after_mqtt,
            "allowed elasticsearch should dial permitted loopback target"
        );
    }

    accept_task.abort();
}
