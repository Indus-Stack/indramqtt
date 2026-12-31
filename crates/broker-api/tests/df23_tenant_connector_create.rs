//! HTTP API tests for atomic tenant connector creation and connect-time SSRF enforcement.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::{
    http::{header, StatusCode as AxumStatusCode},
    response::IntoResponse,
    routing::{get, post},
    Router,
};
use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_auth::MemoryAuth;
use broker_config::{ConfigRegistry, STATE_FILE_NAME};
use broker_observability::Metrics;
use broker_router::{ConnTable, Router as SubscriptionRouter};
use broker_rules::{BackpressurePolicy, RuleEngine};
use broker_session::SessionManager;
use brokerlink::BrokerFrame;
use reqwest::StatusCode;
use serde_json::json;
use tokio::net::TcpListener;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "indramqtt-df23-api-{label}-{}-{nanos}-{seq}",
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
        "indra-node-df23".to_string(),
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
        .create("df23_admin", "AdminPass1!", AdminRole::Administrator, "")
        .expect("create admin");
    state.tokens.issue("df23_admin", AdminRole::Administrator)
}

#[tokio::test]
async fn tenant_connector_create_persists_tenant_atomically_in_single_save() {
    let dir = unique_dir("atomic-tenant");
    let (base, state, registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    // Create namespace `acme` through the HTTP API.
    let res = client
        .post(format!("{base}/api/v1/mt/ns/acme"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("create namespace");
    assert!(
        res.status().is_success(),
        "namespace create failed: {}",
        res.status()
    );

    // Allow loopback webhook target under default-enabled SSRF before measuring history delta.
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    let history_before = registry.history_list().len();

    // Create a tenant-scoped connector via POST /api/v1/connectors?ns=acme.
    let res = client
        .post(format!("{base}/api/v1/connectors?ns=acme"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "webhook",
            "name": "acme_hook",
            "url": "http://127.0.0.1:19999/hook"
        }))
        .send()
        .await
        .expect("create tenant connector");
    assert_eq!(res.status(), StatusCode::CREATED);
    let created: serde_json::Value = res.json().await.expect("parse created connector");
    assert_eq!(created["namespace"], json!("acme"));

    // Only one history version must be appended (no initial "default" save + second save).
    let history_after = registry.history_list();
    assert_eq!(
        history_after.len(),
        history_before + 1,
        "tenant connector create must commit in one single save"
    );
    let latest_version = history_after
        .iter()
        .max_by_key(|v| v.id)
        .expect("latest history version");
    let entry = latest_version
        .snapshot
        .connectors
        .connectors
        .iter()
        .find(|c| c.id == "acme_hook")
        .expect("acme_hook in latest history version");
    assert_eq!(
        entry.tenant, "acme",
        "the single saved version must already carry tenant `acme`"
    );

    // Reload state.toml from disk and verify tenant ownership and Unix file permissions.
    let reloaded = ConfigRegistry::load(&dir).expect("reload state.toml");
    let disk_snapshot = reloaded.snapshot();
    let disk_entry = disk_snapshot
        .connectors
        .connectors
        .iter()
        .find(|c| c.id == "acme_hook")
        .expect("acme_hook persisted to state.toml");
    assert_eq!(disk_entry.tenant, "acme");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let dir_mode = std::fs::metadata(&dir)
            .expect("dir meta")
            .permissions()
            .mode()
            & 0o777;
        let state_mode = std::fs::metadata(dir.join(STATE_FILE_NAME))
            .expect("state meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700, "data_dir must be 0700");
        assert_eq!(state_mode, 0o600, "state.toml must be 0600");
    }

    // Tenant isolation via HTTP GET.
    let acme_list: Vec<serde_json::Value> = client
        .get(format!("{base}/api/v1/connectors?ns=acme"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list acme connectors")
        .json()
        .await
        .expect("parse acme list");
    assert_eq!(acme_list.len(), 1);
    assert_eq!(acme_list[0]["name"], json!("acme_hook"));

    let default_list: Vec<serde_json::Value> = client
        .get(format!("{base}/api/v1/connectors?ns=default"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list default connectors")
        .json()
        .await
        .expect("parse default list");
    assert!(
        default_list.is_empty(),
        "tenant connector must not leak into default namespace"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tenant_connector_create_returns_500_internal_error_on_persist_failure() {
    let dir = unique_dir("persist-fail");
    std::fs::create_dir_all(&dir).expect("pre-create data dir");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    let res = client
        .post(format!("{base}/api/v1/mt/ns/acme"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("create namespace");
    assert!(res.status().is_success());

    // Allow loopback webhook target under default-enabled SSRF before forcing persist failure.
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    // Remove the loaded data directory so connector persistence fails closed.
    std::fs::remove_dir_all(&dir).expect("remove data dir");

    let res = client
        .post(format!("{base}/api/v1/connectors?ns=acme"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "webhook",
            "name": "failing_hook",
            "url": "http://127.0.0.1:19998/hook"
        }))
        .send()
        .await
        .expect("send connector create");
    assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body: serde_json::Value = res.json().await.expect("parse 500 body");
    assert_eq!(body["code"], json!("INTERNAL_ERROR"));

    // Verify rollback: connector must not appear in GET /api/v1/connectors?ns=acme.
    let list: Vec<serde_json::Value> = client
        .get(format!("{base}/api/v1/connectors?ns=acme"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list connectors after failure")
        .json()
        .await
        .expect("parse connector list");
    assert!(
        list.is_empty(),
        "failed create must roll back in-memory connector store"
    );
}

async fn wait_for_hits(counter: &AtomicUsize, min: usize, label: &str) {
    for _ in 0..300 {
        if counter.load(Ordering::Relaxed) >= min {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "{label}: expected at least {min} hits on redirect server, observed {}",
        counter.load(Ordering::Relaxed)
    );
}

async fn publish_v5(client: &reqwest::Client, base: &str, token: &str, topic: &str) {
    let pub_res = client
        .post(format!("{base}/api/v1/publish"))
        .bearer_auth(token)
        .json(&json!({
            "topic": topic,
            "payload": "{\"v\":1}",
            "qos": 0
        }))
        .send()
        .await
        .expect("publish through HTTP API");
    assert!(
        pub_res.status().is_success(),
        "HTTP publish to {topic} failed: {}",
        pub_res.status()
    );
}

fn counted_redirect(
    hits: Arc<AtomicUsize>,
    location: String,
) -> impl Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = axum::response::Response> + Send>>
       + Clone
       + Send
       + 'static {
    move || {
        let hits = Arc::clone(&hits);
        let loc = location.clone();
        Box::pin(async move {
            hits.fetch_add(1, Ordering::Relaxed);
            (
                AxumStatusCode::TEMPORARY_REDIRECT,
                [(header::LOCATION, loc)],
            )
                .into_response()
        })
    }
}

#[tokio::test]
async fn http_api_connectors_actions_and_probes_block_ssrf_redirects() {
    let dir = unique_dir("api-ssrf");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    // Trap server on 127.0.0.2 (denied when allow_cidrs only allows 127.0.0.1/32).
    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_state = Arc::clone(&trap_hits);
    let trap_app = Router::new().fallback(move || {
        let hits = Arc::clone(&trap_state);
        async move {
            hits.fetch_add(1, Ordering::Relaxed);
            AxumStatusCode::OK
        }
    });
    let trap_listener = TcpListener::bind("127.0.0.2:0")
        .await
        .expect("bind trap on 127.0.0.2");
    let trap_port = trap_listener.local_addr().expect("trap addr").port();
    let trap_handle = tokio::spawn(async move {
        let _ = axum::serve(trap_listener, trap_app).await;
    });

    // Redirect server on allowed 127.0.0.1 pointing to blocked 127.0.0.2 with per-route counters.
    let probe_redir_hits = Arc::new(AtomicUsize::new(0));
    let v5_wh_redir_hits = Arc::new(AtomicUsize::new(0));
    let v5_inf_redir_hits = Arc::new(AtomicUsize::new(0));
    let v5_gt_redir_hits = Arc::new(AtomicUsize::new(0));
    #[cfg(feature = "clickhouse")]
    let v5_ch_redir_hits = Arc::new(AtomicUsize::new(0));
    let v1_wh_redir_hits = Arc::new(AtomicUsize::new(0));
    let v1_inf_redir_hits = Arc::new(AtomicUsize::new(0));
    let v1_gt_redir_hits = Arc::new(AtomicUsize::new(0));

    let loc_secret = format!("http://127.0.0.2:{trap_port}/secret");
    let loc_influx = format!("http://127.0.0.2:{trap_port}/api/v2/write");
    let loc_gt = format!("http://127.0.0.2:{trap_port}/v1/sql");
    #[cfg(feature = "clickhouse")]
    let loc_ch = format!("http://127.0.0.2:{trap_port}/");

    let redir_app = Router::new()
        .route(
            "/",
            get(counted_redirect(
                Arc::clone(&probe_redir_hits),
                loc_secret.clone(),
            )),
        )
        .route(
            "/v5-hook",
            post(counted_redirect(
                Arc::clone(&v5_wh_redir_hits),
                loc_secret.clone(),
            )),
        )
        .route(
            "/v5-influx/api/v2/write",
            post(counted_redirect(
                Arc::clone(&v5_inf_redir_hits),
                loc_influx.clone(),
            )),
        )
        .route(
            "/v5-gt/v1/sql",
            post(counted_redirect(
                Arc::clone(&v5_gt_redir_hits),
                loc_gt.clone(),
            )),
        )
        .route(
            "/v1-hook",
            post(counted_redirect(Arc::clone(&v1_wh_redir_hits), loc_secret)),
        )
        .route(
            "/v1-influx/api/v2/write",
            post(counted_redirect(Arc::clone(&v1_inf_redir_hits), loc_influx)),
        )
        .route(
            "/v1-gt/v1/sql",
            post(counted_redirect(Arc::clone(&v1_gt_redir_hits), loc_gt)),
        );
    #[cfg(feature = "clickhouse")]
    let redir_app = redir_app.route(
        "/v5-ch/",
        post(counted_redirect(Arc::clone(&v5_ch_redir_hits), loc_ch)),
    );

    let redir_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redirect on 127.0.0.1");
    let redir_port = redir_listener.local_addr().expect("redir addr").port();
    let redir_handle = tokio::spawn(async move {
        let _ = axum::serve(redir_listener, redir_app).await;
    });

    // Enable SSRF via HTTP API allowing only 127.0.0.1/32.
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({
            "ssrf": {
                "enable": true,
                "allow_cidrs": ["127.0.0.1/32"]
            }
        }))
        .send()
        .await
        .expect("enable ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    // 1. HTTP probe rejects redirect to 127.0.0.2 with explicit SSRF refusal text.
    let probe_res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "elasticsearch",
            "url": format!("http://127.0.0.1:{redir_port}")
        }))
        .send()
        .await
        .expect("probe redirect");
    assert_eq!(probe_res.status(), StatusCode::BAD_REQUEST);
    let probe_body: serde_json::Value = probe_res.json().await.expect("probe json");
    assert_eq!(probe_body["code"], json!("TEST_FAILED"));
    let probe_msg = probe_body["message"].as_str().unwrap_or("");
    assert!(
        probe_msg.contains("SSRF policy denied") && probe_msg.contains("127.0.0.2"),
        "probe refusal must come from SSRF redirect policy, got: {probe_body}"
    );
    assert!(
        probe_redir_hits.load(Ordering::Relaxed) > 0,
        "HTTP probe must hit redirect endpoint"
    );

    // 2. v5 webhook connector + action + rule (URL without /v5-hook, path adds /v5-hook).
    let conn_res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "webhook",
            "name": "redir_wh",
            "url": format!("http://127.0.0.1:{redir_port}")
        }))
        .send()
        .await
        .expect("create v5 webhook");
    assert_eq!(conn_res.status(), StatusCode::CREATED);
    let act_res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "redir_wh_act",
            "type": "webhook",
            "connector": "redir_wh",
            "parameters": { "path": "/v5-hook" }
        }))
        .send()
        .await
        .expect("create v5 webhook action");
    assert_eq!(act_res.status(), StatusCode::CREATED);
    let rule_res = client
        .post(format!("{base}/api/v1/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_redir_wh",
            "sql": "SELECT * FROM \"ssrf/v5/webhook\"",
            "actions": ["redir_wh_act"]
        }))
        .send()
        .await
        .expect("create v5 webhook rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    // 3. v5 InfluxDB connector + action + rule.
    let conn_res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "redir_v5_inf",
            "server": format!("http://127.0.0.1:{redir_port}/v5-influx"),
            "bucket": "b",
            "org": "o",
            "token": "t",
            "measurement": "m"
        }))
        .send()
        .await
        .expect("create v5 influxdb");
    assert_eq!(conn_res.status(), StatusCode::CREATED);
    let act_res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "redir_v5_inf_act",
            "type": "influxdb",
            "connector": "redir_v5_inf",
            "parameters": { "measurement": "m" }
        }))
        .send()
        .await
        .expect("create v5 influxdb action");
    assert_eq!(act_res.status(), StatusCode::CREATED);
    let rule_res = client
        .post(format!("{base}/api/v1/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_redir_v5_inf",
            "sql": "SELECT * FROM \"ssrf/v5/influx\"",
            "actions": ["redir_v5_inf_act"]
        }))
        .send()
        .await
        .expect("create v5 influxdb rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    // 4. v5 GreptimeDB connector + action + rule.
    let conn_res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "greptimedb",
            "name": "redir_v5_gt",
            "server": format!("http://127.0.0.1:{redir_port}/v5-gt"),
            "database": "public",
            "table": "telemetry"
        }))
        .send()
        .await
        .expect("create v5 greptimedb");
    assert_eq!(conn_res.status(), StatusCode::CREATED);
    let act_res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "redir_v5_gt_act",
            "type": "greptimedb",
            "connector": "redir_v5_gt",
            "parameters": { "table": "telemetry", "format": "sql" }
        }))
        .send()
        .await
        .expect("create v5 greptimedb action");
    assert_eq!(act_res.status(), StatusCode::CREATED);
    let rule_res = client
        .post(format!("{base}/api/v1/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_redir_v5_gt",
            "sql": "SELECT * FROM \"ssrf/v5/greptime\"",
            "actions": ["redir_v5_gt_act"]
        }))
        .send()
        .await
        .expect("create v5 greptimedb rule");
    assert_eq!(rule_res.status(), StatusCode::CREATED);

    // 5. v5 ClickHouse connector + action + rule (when clickhouse feature is enabled).
    #[cfg(feature = "clickhouse")]
    {
        let conn_res = client
            .post(format!("{base}/api/v1/connectors"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "clickhouse",
                "name": "redir_v5_ch",
                "url": format!("http://127.0.0.1:{redir_port}/v5-ch"),
                "database": "default",
                "table": "events"
            }))
            .send()
            .await
            .expect("create v5 clickhouse");
        assert_eq!(conn_res.status(), StatusCode::CREATED);
        let act_res = client
            .post(format!("{base}/api/v1/actions"))
            .bearer_auth(&token)
            .json(&json!({
                "name": "redir_v5_ch_act",
                "type": "clickhouse",
                "connector": "redir_v5_ch",
                "parameters": { "table": "events" }
            }))
            .send()
            .await
            .expect("create v5 clickhouse action");
        assert_eq!(act_res.status(), StatusCode::CREATED);
        let rule_res = client
            .post(format!("{base}/api/v1/rules"))
            .bearer_auth(&token)
            .json(&json!({
                "name": "r_redir_v5_ch",
                "sql": "SELECT * FROM \"ssrf/v5/clickhouse\"",
                "actions": ["redir_v5_ch_act"]
            }))
            .send()
            .await
            .expect("create v5 clickhouse rule");
        assert_eq!(rule_res.status(), StatusCode::CREATED);
    }

    // 6. v1 webhook, v1 InfluxDB, and v1 GreptimeDB connectors dispatched via v1 rules + POST /api/v1/publish.
    let v1_wh = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1_wh_redir",
            "kind": "webhook",
            "config": {
                "url": format!("http://127.0.0.1:{redir_port}/v1-hook"),
                "batch_size": 1,
                "linger_ms": 0,
                "max_retries": 0
            }
        }))
        .send()
        .await
        .expect("create v1 webhook");
    assert_eq!(v1_wh.status(), StatusCode::CREATED);
    let v1_wh_rule = client
        .post(format!("{base}/api/v1/direct/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_v1_wh",
            "topic_filter": "ssrf/v1/webhook",
            "actions": [{ "type": "forwardconnector", "connector_id": "v1_wh_redir" }]
        }))
        .send()
        .await
        .expect("create v1 webhook rule");
    assert_eq!(v1_wh_rule.status(), StatusCode::CREATED);

    let v1_inf = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1_inf_redir",
            "kind": "influxdb",
            "config": {
                "endpoint": format!("http://127.0.0.1:{redir_port}/v1-influx"),
                "bucket": "b",
                "org": "o",
                "token": "t",
                "measurement_template": "m",
                "precision": "ms",
                "batch_size": 1,
                "batch_timeout_ms": 0
            }
        }))
        .send()
        .await
        .expect("create v1 influxdb");
    assert_eq!(v1_inf.status(), StatusCode::CREATED);
    let v1_inf_rule = client
        .post(format!("{base}/api/v1/direct/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_v1_inf",
            "topic_filter": "ssrf/v1/influx",
            "actions": [{ "type": "forwardconnector", "connector_id": "v1_inf_redir" }]
        }))
        .send()
        .await
        .expect("create v1 influxdb rule");
    assert_eq!(v1_inf_rule.status(), StatusCode::CREATED);

    let v1_gt = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1_gt_redir",
            "kind": "greptimedb",
            "config": {
                "endpoint": format!("http://127.0.0.1:{redir_port}/v1-gt"),
                "database": "public",
                "format": "sql_insert",
                "table_template": "telemetry",
                "timestamp_precision": "millisecond",
                "batch_size": 1
            }
        }))
        .send()
        .await
        .expect("create v1 greptimedb");
    assert_eq!(v1_gt.status(), StatusCode::CREATED);
    let v1_gt_rule = client
        .post(format!("{base}/api/v1/direct/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_v1_gt",
            "topic_filter": "ssrf/v1/greptime",
            "actions": [{ "type": "forwardconnector", "connector_id": "v1_gt_redir" }]
        }))
        .send()
        .await
        .expect("create v1 greptimedb rule");
    assert_eq!(v1_gt_rule.status(), StatusCode::CREATED);

    // Dispatch every sink through the real HTTP publish + rule engine entry.
    publish_v5(&client, &base, &token, "ssrf/v5/webhook").await;
    publish_v5(&client, &base, &token, "ssrf/v5/influx").await;
    publish_v5(&client, &base, &token, "ssrf/v5/greptime").await;
    #[cfg(feature = "clickhouse")]
    publish_v5(&client, &base, &token, "ssrf/v5/clickhouse").await;
    publish_v5(&client, &base, &token, "ssrf/v1/webhook").await;
    publish_v5(&client, &base, &token, "ssrf/v1/influx").await;
    publish_v5(&client, &base, &token, "ssrf/v1/greptime").await;

    wait_for_hits(&v5_wh_redir_hits, 1, "v5 webhook").await;
    wait_for_hits(&v5_inf_redir_hits, 1, "v5 influxdb").await;
    wait_for_hits(&v5_gt_redir_hits, 1, "v5 greptimedb").await;
    #[cfg(feature = "clickhouse")]
    wait_for_hits(&v5_ch_redir_hits, 1, "v5 clickhouse").await;
    wait_for_hits(&v1_wh_redir_hits, 1, "v1 webhook").await;
    wait_for_hits(&v1_inf_redir_hits, 1, "v1 influxdb").await;
    wait_for_hits(&v1_gt_redir_hits, 1, "v1 greptimedb").await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        trap_hits.load(Ordering::Relaxed),
        0,
        "blocked redirect trap on 127.0.0.2 must never be hit"
    );

    redir_handle.abort();
    trap_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn webhooks_refuse_redirects_even_when_ssrf_is_disabled() {
    let dir = unique_dir("webhook-no-redir");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    // Explicitly disable SSRF so this test exercises redirect refusal with ssrf.enable = false.
    assert!(state.rule_engine_config.get().ssrf.enable);
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "enable": false } }))
        .send()
        .await
        .expect("disable ssrf");
    assert_eq!(res.status(), StatusCode::OK);
    assert!(!state.rule_engine_config.get().ssrf.enable);

    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_state = Arc::clone(&trap_hits);
    let trap_app = Router::new().fallback(move || {
        let hits = Arc::clone(&trap_state);
        async move {
            hits.fetch_add(1, Ordering::Relaxed);
            AxumStatusCode::OK
        }
    });
    let trap_listener = TcpListener::bind("127.0.0.2:0")
        .await
        .expect("bind trap on 127.0.0.2");
    let trap_port = trap_listener.local_addr().expect("trap addr").port();
    let trap_handle = tokio::spawn(async move {
        let _ = axum::serve(trap_listener, trap_app).await;
    });

    let v5_act_hits = Arc::new(AtomicUsize::new(0));
    let v5_conn_hits = Arc::new(AtomicUsize::new(0));
    let v1_wh_hits = Arc::new(AtomicUsize::new(0));
    let loc = format!("http://127.0.0.2:{trap_port}/secret");
    let redir_app = Router::new()
        .route(
            "/v5-act",
            post(counted_redirect(Arc::clone(&v5_act_hits), loc.clone())),
        )
        .route(
            "/v5-conn",
            post(counted_redirect(Arc::clone(&v5_conn_hits), loc.clone())),
        )
        .route(
            "/v1-wh",
            post(counted_redirect(Arc::clone(&v1_wh_hits), loc)),
        );
    let redir_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redirect server");
    let redir_port = redir_listener.local_addr().expect("redir addr").port();
    let redir_handle = tokio::spawn(async move {
        let _ = axum::serve(redir_listener, redir_app).await;
    });

    // 1. v5 webhook action (ssrf.enable = false).
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "webhook",
            "name": "nossrf_act_wh",
            "url": format!("http://127.0.0.1:{redir_port}")
        }))
        .send()
        .await
        .expect("create v5 webhook connector for action");
    assert_eq!(res.status(), StatusCode::CREATED);
    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "nossrf_act",
            "type": "webhook",
            "connector": "nossrf_act_wh",
            "parameters": { "path": "/v5-act" }
        }))
        .send()
        .await
        .expect("create v5 webhook action");
    assert_eq!(res.status(), StatusCode::CREATED);
    let res = client
        .post(format!("{base}/api/v1/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_nossrf_act",
            "sql": "SELECT * FROM \"nossrf/v5/act\"",
            "actions": ["nossrf_act"]
        }))
        .send()
        .await
        .expect("create v5 action rule");
    assert_eq!(res.status(), StatusCode::CREATED);

    // 2. v5 webhook connector direct dispatch (ssrf.enable = false).
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "webhook",
            "name": "nossrf_conn_wh",
            "url": format!("http://127.0.0.1:{redir_port}/v5-conn")
        }))
        .send()
        .await
        .expect("create direct v5 webhook connector");
    assert_eq!(res.status(), StatusCode::CREATED);
    let res = client
        .post(format!("{base}/api/v1/direct/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_nossrf_conn",
            "topic_filter": "nossrf/v5/conn",
            "actions": [{ "type": "forwardconnector", "connector_id": "webhook:nossrf_conn_wh" }]
        }))
        .send()
        .await
        .expect("create v5 connector rule");
    assert_eq!(res.status(), StatusCode::CREATED);

    // 3. v1 webhook connector (ssrf.enable = false).
    let res = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "nossrf_v1_wh",
            "kind": "webhook",
            "config": {
                "url": format!("http://127.0.0.1:{redir_port}/v1-wh"),
                "batch_size": 1,
                "linger_ms": 0,
                "max_retries": 0
            }
        }))
        .send()
        .await
        .expect("create v1 webhook connector");
    assert_eq!(res.status(), StatusCode::CREATED);
    let res = client
        .post(format!("{base}/api/v1/direct/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "r_nossrf_v1",
            "topic_filter": "nossrf/v1/wh",
            "actions": [{ "type": "forwardconnector", "connector_id": "nossrf_v1_wh" }]
        }))
        .send()
        .await
        .expect("create v1 webhook rule");
    assert_eq!(res.status(), StatusCode::CREATED);

    publish_v5(&client, &base, &token, "nossrf/v5/act").await;
    publish_v5(&client, &base, &token, "nossrf/v5/conn").await;
    publish_v5(&client, &base, &token, "nossrf/v1/wh").await;

    wait_for_hits(&v5_act_hits, 1, "v5 webhook action (ssrf disabled)").await;
    wait_for_hits(&v5_conn_hits, 1, "v5 webhook connector (ssrf disabled)").await;
    wait_for_hits(&v1_wh_hits, 1, "v1 webhook (ssrf disabled)").await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        trap_hits.load(Ordering::Relaxed),
        0,
        "webhooks must never follow redirects when ssrf.enable is false"
    );

    redir_handle.abort();
    trap_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn boot_replay_enforces_persisted_ssrf_before_connector_replay_and_probe() {
    let dir = unique_dir("boot-ssrf-replay");

    // Raw TCP trap on 127.0.0.2 counts every accepted connection (including boot TCP probes).
    let trap_tcp_accepts = Arc::new(AtomicUsize::new(0));
    let trap_listener = TcpListener::bind("127.0.0.2:0")
        .await
        .expect("bind tcp trap on 127.0.0.2");
    let trap_port = trap_listener.local_addr().expect("trap addr").port();
    let trap_accepts_bg = Arc::clone(&trap_tcp_accepts);
    let trap_handle = tokio::spawn(async move {
        while let Ok((stream, _)) = trap_listener.accept().await {
            trap_accepts_bg.fetch_add(1, Ordering::Relaxed);
            drop(stream);
        }
    });

    let boot_wh_redir_hits = Arc::new(AtomicUsize::new(0));
    let boot_inf_redir_hits = Arc::new(AtomicUsize::new(0));
    let loc_secret = format!("http://127.0.0.2:{trap_port}/secret");
    let loc_inf = format!("http://127.0.0.2:{trap_port}/api/v2/write");
    let redir_app = Router::new()
        .route(
            "/boot-hook",
            post(counted_redirect(
                Arc::clone(&boot_wh_redir_hits),
                loc_secret,
            )),
        )
        .route(
            "/boot-inf/api/v2/write",
            post(counted_redirect(Arc::clone(&boot_inf_redir_hits), loc_inf)),
        );
    let redir_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redirect server");
    let redir_port = redir_listener.local_addr().expect("redir addr").port();
    let redir_handle = tokio::spawn(async move {
        let _ = axum::serve(redir_listener, redir_app).await;
    });

    let client = reqwest::Client::new();

    // Boot #1: persist connectors, actions, rules, and rule_engine.ssrf.enable = true.
    {
        let (base1, state1, _reg1) = start_api_with_dir(&dir).await;
        let token1 = issue_admin_token(&state1);

        // Disable SSRF first so connectors pointing at 127.0.0.2 and 127.0.0.1 can be persisted.
        let res = client
            .put(format!("{base1}/api/v1/rule_engine"))
            .bearer_auth(&token1)
            .json(&json!({ "ssrf": { "enable": false } }))
            .send()
            .await
            .expect("disable ssrf before seeding connectors");
        assert_eq!(res.status(), StatusCode::OK);

        // Persist a webhook connector pointing directly at 127.0.0.2 while ssrf is still disabled.
        let res = client
            .post(format!("{base1}/api/v1/connectors"))
            .bearer_auth(&token1)
            .json(&json!({
                "type": "webhook",
                "name": "boot_blocked_wh",
                "url": format!("http://127.0.0.2:{trap_port}/boot-blocked")
            }))
            .send()
            .await
            .expect("create boot_blocked_wh");
        assert_eq!(res.status(), StatusCode::CREATED);

        // Persist a webhook action + InfluxDB action pointing at the allowed redirector.
        let res = client
            .post(format!("{base1}/api/v1/connectors"))
            .bearer_auth(&token1)
            .json(&json!({
                "type": "webhook",
                "name": "boot_redir_wh",
                "url": format!("http://127.0.0.1:{redir_port}")
            }))
            .send()
            .await
            .expect("create boot_redir_wh");
        assert_eq!(res.status(), StatusCode::CREATED);
        let res = client
            .post(format!("{base1}/api/v1/actions"))
            .bearer_auth(&token1)
            .json(&json!({
                "name": "boot_redir_wh_act",
                "type": "webhook",
                "connector": "boot_redir_wh",
                "parameters": { "path": "/boot-hook" }
            }))
            .send()
            .await
            .expect("create boot_redir_wh_act");
        assert_eq!(res.status(), StatusCode::CREATED);
        let res = client
            .post(format!("{base1}/api/v1/rules"))
            .bearer_auth(&token1)
            .json(&json!({
                "name": "r_boot_wh",
                "sql": "SELECT * FROM \"ssrf/boot/wh\"",
                "actions": ["boot_redir_wh_act"]
            }))
            .send()
            .await
            .expect("create r_boot_wh");
        assert_eq!(res.status(), StatusCode::CREATED);

        let res = client
            .post(format!("{base1}/api/v1/connectors"))
            .bearer_auth(&token1)
            .json(&json!({
                "type": "influxdb",
                "name": "boot_redir_inf",
                "server": format!("http://127.0.0.1:{redir_port}/boot-inf"),
                "bucket": "b",
                "org": "o",
                "token": "t",
                "measurement": "m"
            }))
            .send()
            .await
            .expect("create boot_redir_inf");
        assert_eq!(res.status(), StatusCode::CREATED);
        let res = client
            .post(format!("{base1}/api/v1/actions"))
            .bearer_auth(&token1)
            .json(&json!({
                "name": "boot_redir_inf_act",
                "type": "influxdb",
                "connector": "boot_redir_inf",
                "parameters": { "measurement": "m" }
            }))
            .send()
            .await
            .expect("create boot_redir_inf_act");
        assert_eq!(res.status(), StatusCode::CREATED);
        let res = client
            .post(format!("{base1}/api/v1/rules"))
            .bearer_auth(&token1)
            .json(&json!({
                "name": "r_boot_inf",
                "sql": "SELECT * FROM \"ssrf/boot/inf\"",
                "actions": ["boot_redir_inf_act"]
            }))
            .send()
            .await
            .expect("create r_boot_inf");
        assert_eq!(res.status(), StatusCode::CREATED);

        // Now enable and persist rule_engine.ssrf allowing only 127.0.0.1/32.
        let res = client
            .put(format!("{base1}/api/v1/rule_engine"))
            .bearer_auth(&token1)
            .json(&json!({
                "ssrf": {
                    "enable": true,
                    "allow_cidrs": ["127.0.0.1/32"]
                }
            }))
            .send()
            .await
            .expect("persist rule_engine.ssrf");
        assert_eq!(res.status(), StatusCode::OK);
    }

    // Reset trap counter before restart.
    trap_tcp_accepts.store(0, Ordering::Relaxed);

    // Boot #2: reload persisted state from disk and spawn startup probes with
    // the persisted SSRF settings, matching broker-node startup.
    let (base2, state2, reg2) = start_api_with_dir(&dir).await;
    let boot_ssrf = reg2.snapshot().rule_engine.ssrf.clone();
    broker_api::v5::action_sinks::spawn_startup_probes(
        Arc::clone(&state2.engine),
        Arc::clone(&state2.connectors),
        Arc::clone(&state2.actions),
        Arc::clone(&state2.action_sink_locks),
        boot_ssrf,
    );
    let boot_sink = state2
        .engine
        .connectors()
        .get("boot_blocked_wh")
        .expect("boot_blocked_wh must be replayed on restart");
    let mut health = boot_sink.health();
    for _ in 0..150 {
        if health
            .as_ref()
            .is_some_and(|h| h.reason.as_deref() != Some("health check pending"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        health = boot_sink.health();
    }
    let health = health.expect("boot_blocked_wh must record boot probe health");
    assert_eq!(
        trap_tcp_accepts.load(Ordering::Relaxed),
        0,
        "boot sink.probe() on persisted boot_blocked_wh must enforce persisted SSRF and never dial 127.0.0.2"
    );
    assert!(
        !health.healthy,
        "boot_blocked_wh must fail its boot probe under persisted SSRF"
    );
    assert!(
        health.reason.as_deref().unwrap_or("").contains("SSRF"),
        "boot probe error must cite SSRF policy, got: {:?}",
        health.reason
    );

    // Trigger boot-replayed webhook and InfluxDB action sinks via HTTP publish.
    let token2 = state2.tokens.issue("df23_admin", AdminRole::Administrator);
    publish_v5(&client, &base2, &token2, "ssrf/boot/wh").await;
    publish_v5(&client, &base2, &token2, "ssrf/boot/inf").await;
    wait_for_hits(&boot_wh_redir_hits, 1, "boot-replayed v5 webhook").await;
    wait_for_hits(&boot_inf_redir_hits, 1, "boot-replayed v5 influxdb").await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        trap_tcp_accepts.load(Ordering::Relaxed),
        0,
        "boot-replayed sinks must enforce persisted SSRF and never dial 127.0.0.2"
    );

    redir_handle.abort();
    trap_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
