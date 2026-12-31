//! HTTP API tests for DF-39: InfluxDB authenticated probing and PostgreSQL batch SQL validation.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::{
    extract::State,
    http::{header, StatusCode as AxumStatusCode},
    routing::post,
    Router,
};
use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_auth::MemoryAuth;
use broker_config::{ConfigRegistry, ConnectorEntry};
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
        "indramqtt-df39-api-{label}-{}-{nanos}-{seq}",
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
        "indra-node-df39".to_string(),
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
        .create("df39_admin", "AdminPass1!", AdminRole::Administrator, "")
        .expect("create admin");
    state.tokens.issue("df39_admin", AdminRole::Administrator)
}

async fn allow_loopback_ssrf(client: &reqwest::Client, base: &str, token: &str) {
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(token)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);
}

async fn start_influx_mock(
    initial_status: u16,
) -> (u16, Arc<AtomicU16>, tokio::task::JoinHandle<()>) {
    let status = Arc::new(AtomicU16::new(initial_status));
    let app = Router::new()
        .route(
            "/api/v2/write",
            post(|State(st): State<Arc<AtomicU16>>| async move {
                let code = st.load(Ordering::Relaxed);
                if (300..400).contains(&code) {
                    (
                        AxumStatusCode::from_u16(code).unwrap_or(AxumStatusCode::FOUND),
                        [(header::LOCATION, "http://127.0.0.1:9/redirect")],
                    )
                } else {
                    (
                        AxumStatusCode::from_u16(code)
                            .unwrap_or(AxumStatusCode::INTERNAL_SERVER_ERROR),
                        [(header::CONTENT_TYPE, "application/json")],
                    )
                }
            }),
        )
        .with_state(Arc::clone(&status));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind influx mock");
    let port = listener.local_addr().expect("influx addr").port();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (port, status, handle)
}

#[tokio::test]
async fn df39_connectors_probe_influxdb_cases() {
    let dir = unique_dir("probe");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();
    let (port, mock_status, mock_handle) = start_influx_mock(204).await;

    // SSRF refusal before allowlist -> 400 TEST_FAILED
    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "probe-ssrf",
            "server": format!("127.0.0.1:{port}"),
            "org": "o",
            "bucket": "b",
            "token": "t"
        }))
        .send()
        .await
        .expect("probe ssrf");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], json!("TEST_FAILED"));

    allow_loopback_ssrf(&client, &base, &token).await;

    // 401, 403, 302 -> 400 TEST_FAILED
    for code in [401u16, 403, 302] {
        mock_status.store(code, Ordering::Relaxed);
        let res = client
            .post(format!("{base}/api/v1/connectors_probe"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "influxdb",
                "name": format!("probe-{code}"),
                "server": format!("127.0.0.1:{port}"),
                "org": "o",
                "bucket": "b",
                "token": "t"
            }))
            .send()
            .await
            .expect("probe failure");
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "status {code}");
        let body: serde_json::Value = res.json().await.expect("json");
        assert_eq!(body["code"], json!("TEST_FAILED"), "body {body}");
    }

    // Empty resolved endpoint -> 400 TEST_FAILED
    let empty_file = dir.join("empty_endpoint.txt");
    std::fs::write(&empty_file, "   ").expect("write empty");
    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "probe-empty",
            "endpoint": format!("file:{}", empty_file.display()),
            "org": "o",
            "bucket": "b",
            "token": "t"
        }))
        .send()
        .await
        .expect("probe empty");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], json!("TEST_FAILED"));

    // 204 without measurement, schemeless server, and secret refs -> 204
    mock_status.store(204, Ordering::Relaxed);
    let server_file = dir.join("server.txt");
    let token_file = dir.join("token.txt");
    std::fs::write(&server_file, format!("127.0.0.1:{port}")).expect("write server");
    std::fs::write(&token_file, "secret-tok").expect("write token");
    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "probe-ok",
            "server": format!("file:{}", server_file.display()),
            "org": "o",
            "bucket": "b",
            "token": format!("file:{}", token_file.display())
        }))
        .send()
        .await
        .expect("probe ok");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    mock_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn df39_influxdb_live_status_and_periodic_probe_without_webhook_traffic() {
    let dir = unique_dir("live-status");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();
    allow_loopback_ssrf(&client, &base, &token).await;

    let (influx_port, influx_status, influx_handle) = start_influx_mock(401).await;

    // 401 on create -> connector and action report disconnected + auth status_reason
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "influx_unauth",
            "server": format!("127.0.0.1:{influx_port}"),
            "org": "o",
            "bucket": "b",
            "token": "bad",
            "measurement": "m"
        }))
        .send()
        .await
        .expect("create unauth connector");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .get(format!("{base}/api/v1/connectors/influxdb:influx_unauth"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get unauth connector");
    assert_eq!(res.status(), StatusCode::OK);
    let conn_doc: serde_json::Value = res.json().await.expect("conn json");
    assert_eq!(conn_doc["status"], json!("disconnected"));
    assert!(
        conn_doc["status_reason"]
            .as_str()
            .unwrap_or("")
            .contains("authentication failed"),
        "conn_doc: {conn_doc}"
    );

    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "act_unauth",
            "connector": "influx_unauth",
            "parameters": {}
        }))
        .send()
        .await
        .expect("create unauth action");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .get(format!("{base}/api/v1/actions/influxdb:act_unauth"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get unauth action");
    assert_eq!(res.status(), StatusCode::OK);
    let act_doc: serde_json::Value = res.json().await.expect("act json");
    assert_eq!(act_doc["status"], json!("disconnected"));
    assert!(
        act_doc["status_reason"]
            .as_str()
            .unwrap_or("")
            .contains("authentication failed"),
        "act_doc: {act_doc}"
    );

    // Webhook listener counting any HTTP requests during periodic probes.
    let webhook_hits = Arc::new(AtomicUsize::new(0));
    let webhook_app = Router::new()
        .route(
            "/hook",
            post(|State(hits): State<Arc<AtomicUsize>>| async move {
                hits.fetch_add(1, Ordering::Relaxed);
                AxumStatusCode::NO_CONTENT
            }),
        )
        .with_state(Arc::clone(&webhook_hits));
    let webhook_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind webhook");
    let webhook_port = webhook_listener.local_addr().expect("webhook addr").port();
    let webhook_handle = tokio::spawn(async move {
        let _ = axum::serve(webhook_listener, webhook_app).await;
    });

    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "webhook",
            "name": "wh_conn",
            "url": format!("http://127.0.0.1:{webhook_port}/hook")
        }))
        .send()
        .await
        .expect("create webhook connector");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "webhook",
            "name": "wh_act",
            "connector": "wh_conn",
            "parameters": {"path": "/hook"},
            "resource_opts": {"health_check_interval": "50ms"}
        }))
        .send()
        .await
        .expect("create webhook action");
    assert_eq!(res.status(), StatusCode::CREATED);

    // Healthy InfluxDB connector and periodic action probe detecting later 401
    influx_status.store(204, Ordering::Relaxed);
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "influx_ok",
            "server": format!("127.0.0.1:{influx_port}"),
            "org": "o",
            "bucket": "b",
            "token": "good",
            "measurement": "m"
        }))
        .send()
        .await
        .expect("create ok connector");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .get(format!("{base}/api/v1/connectors/influxdb:influx_ok"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get ok connector");
    let ok_doc: serde_json::Value = res.json().await.expect("json");
    assert_eq!(ok_doc["status"], json!("connected"), "ok_doc: {ok_doc}");

    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "act_periodic",
            "connector": "influx_ok",
            "parameters": {},
            "resource_opts": {"health_check_interval": "50ms"}
        }))
        .send()
        .await
        .expect("create periodic action");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .get(format!("{base}/api/v1/actions/influxdb:act_periodic"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get periodic action");
    let act_ok: serde_json::Value = res.json().await.expect("json");
    assert_eq!(act_ok["status"], json!("connected"), "act_ok: {act_ok}");

    // Flip InfluxDB mock to 401 and wait for periodic probe to detect it
    influx_status.store(401, Ordering::Relaxed);
    let mut detected = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let res = client
            .get(format!("{base}/api/v1/actions/influxdb:act_periodic"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("poll action");
        let doc: serde_json::Value = res.json().await.expect("json");
        if doc["status"] == json!("disconnected") {
            detected = true;
            break;
        }
    }
    assert!(
        detected,
        "periodic probe did not detect 401 on InfluxDB action"
    );
    assert_eq!(
        webhook_hits.load(Ordering::Relaxed),
        0,
        "periodic health checks must send zero HTTP requests to webhook actions"
    );

    influx_handle.abort();
    webhook_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn df39_config_reload_probes_influxdb_under_ssrf_allowlist() {
    let dir = unique_dir("reload");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();
    let (influx_port, _status, influx_handle) = start_influx_mock(204).await;

    let mut snap = (*state.config.snapshot()).clone();
    snap.rule_engine.ssrf.allow_cidrs = vec!["127.0.0.1/32".to_string()];
    snap.connectors.connectors.push(ConnectorEntry {
        id: "influxdb:reload_influx".to_string(),
        connector_type: "influxdb".to_string(),
        enable: true,
        tenant: "default".to_string(),
        config: json!({
            "type": "influxdb",
            "name": "reload_influx",
            "server": format!("127.0.0.1:{influx_port}"),
            "org": "o",
            "bucket": "b",
            "token": "t",
            "measurement": "m"
        })
        .to_string(),
    });

    let res = client
        .post(format!("{base}/api/v1/config/reload"))
        .bearer_auth(&token)
        .json(&json!({ "snapshot": snap }))
        .send()
        .await
        .expect("config reload");
    assert_eq!(res.status(), StatusCode::OK);

    let res = client
        .get(format!("{base}/api/v1/connectors/influxdb:reload_influx"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get reloaded connector");
    assert_eq!(res.status(), StatusCode::OK);
    let doc: serde_json::Value = res.json().await.expect("json");
    assert_eq!(doc["status"], json!("connected"), "doc: {doc}");

    influx_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn df39_postgres_action_batch_sql_validation() {
    let dir = unique_dir("pgsql-batch");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();
    allow_loopback_ssrf(&client, &base, &token).await;

    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "pgsql",
            "name": "pg_conn",
            "server": "127.0.0.1:5432",
            "database": "db",
            "username": "u",
            "password": "p"
        }))
        .send()
        .await
        .expect("create pgsql connector");
    assert_eq!(res.status(), StatusCode::CREATED);

    let invalid_sqls = [
        "SELECT * FROM t",
        "(SELECT 1)",
        "((VALUES (1)))",
        "INSERT INTO t (a) VALUES ($1) RETURNING id",
    ];
    for (idx, sql) in invalid_sqls.iter().enumerate() {
        let res = client
            .post(format!("{base}/api/v1/actions"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "pgsql",
                "name": format!("pg_bad_{idx}"),
                "connector": "pg_conn",
                "parameters": {"sql": sql},
                "resource_opts": {"batch_size": 2}
            }))
            .send()
            .await
            .expect("create bad pgsql action");
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "sql: {sql}");
    }

    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "pgsql",
            "name": "pg_good",
            "connector": "pg_conn",
            "parameters": {"sql": "INSERT INTO t VALUES ((SELECT 1))"},
            "resource_opts": {"batch_size": 2}
        }))
        .send()
        .await
        .expect("create good pgsql action");
    assert_eq!(res.status(), StatusCode::CREATED);

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn disabled_connector_create_and_update_do_not_probe() {
    let dir = unique_dir("disabled-no-probe");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local listener");
    let port = listener.local_addr().unwrap().port();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let accepted_bg = Arc::clone(&accepted);
    let accept_task = tokio::spawn(async move {
        while let Ok((_sock, _addr)) = listener.accept().await {
            accepted_bg.fetch_add(1, Ordering::SeqCst);
        }
    });

    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "mqtt",
            "name": "disabled_probe_conn",
            "server": format!("127.0.0.1:{port}"),
            "enable": false
        }))
        .send()
        .await
        .expect("create disabled connector");
    assert_eq!(res.status(), StatusCode::CREATED);
    let created: serde_json::Value = res.json().await.expect("create json");
    assert_eq!(
        created["status"],
        json!("disconnected"),
        "created: {created}"
    );

    let res = client
        .put(format!("{base}/api/v1/connectors/disabled_probe_conn"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "mqtt",
            "name": "disabled_probe_conn",
            "server": format!("127.0.0.1:{port}"),
            "enable": false
        }))
        .send()
        .await
        .expect("update disabled connector");
    assert_eq!(res.status(), StatusCode::OK);
    let updated: serde_json::Value = res.json().await.expect("update json");
    assert_eq!(
        updated["status"],
        json!("disconnected"),
        "updated: {updated}"
    );

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "disabled connector must not open a probe connection"
    );

    accept_task.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn enabled_connector_unreachable_target_does_not_block_five_seconds() {
    let dir = unique_dir("enabled-probe-cap");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    // Hold accepted sockets open without sending an HTTP response so the
    // influxdb probe genuinely hangs until PROBE_TIMEOUT unless create/update
    // caps its inline wait.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind silent listener");
    let port = listener.local_addr().unwrap().port();
    let held = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let held_bg = Arc::clone(&held);
    let accept_task = tokio::spawn(async move {
        while let Ok((sock, _addr)) = listener.accept().await {
            held_bg.lock().await.push(sock);
        }
    });

    let start = std::time::Instant::now();
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "slow_probe_conn",
            "server": format!("127.0.0.1:{port}"),
            "org": "o",
            "bucket": "b",
            "token": "t",
            "measurement": "m",
            "enable": true
        }))
        .send()
        .await
        .expect("create enabled connector");
    let create_elapsed = start.elapsed();
    assert_eq!(res.status(), StatusCode::CREATED);
    assert!(
        create_elapsed >= Duration::from_millis(200) && create_elapsed < Duration::from_secs(2),
        "POST /api/v1/connectors elapsed {create_elapsed:?} (expected 200ms..2s against silent listener)"
    );

    let start = std::time::Instant::now();
    let res = client
        .put(format!("{base}/api/v1/connectors/slow_probe_conn"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "slow_probe_conn",
            "server": format!("127.0.0.1:{port}"),
            "org": "o",
            "bucket": "b",
            "token": "t",
            "measurement": "m",
            "enable": true
        }))
        .send()
        .await
        .expect("update enabled connector");
    let update_elapsed = start.elapsed();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(
        update_elapsed >= Duration::from_millis(200) && update_elapsed < Duration::from_secs(2),
        "PUT /api/v1/connectors/:id elapsed {update_elapsed:?} (expected 200ms..2s against silent listener)"
    );

    accept_task.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn stopped_connector_reads_disconnected_with_reason_and_recovers_on_start() {
    let dir = unique_dir("stop-start-status");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    let (influx_port, _status, influx_handle) = start_influx_mock(204).await;
    let res = client
        .post(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "stop_start_conn",
            "server": format!("127.0.0.1:{influx_port}"),
            "org": "o",
            "bucket": "b",
            "token": "good",
            "measurement": "m"
        }))
        .send()
        .await
        .expect("create connector");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .post(format!("{base}/api/v1/actions"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "influxdb",
            "name": "stop_start_act",
            "connector": "stop_start_conn",
            "parameters": {},
            "resource_opts": {"health_check_interval": "50ms"}
        }))
        .send()
        .await
        .expect("create action");
    assert_eq!(res.status(), StatusCode::CREATED);

    let res = client
        .get(format!("{base}/api/v1/connectors/influxdb:stop_start_conn"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get connected");
    let doc: serde_json::Value = res.json().await.expect("json");
    assert_eq!(doc["status"], json!("connected"), "initial: {doc}");

    // Stop the connector: even while the action health worker continues probing
    // the healthy target, the disabled connector must read `disconnected`.
    let res = client
        .post(format!(
            "{base}/api/v1/connectors/influxdb:stop_start_conn/stop"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("stop connector");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    let res = client
        .get(format!("{base}/api/v1/connectors/influxdb:stop_start_conn"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get stopped");
    let doc: serde_json::Value = res.json().await.expect("json");
    assert_eq!(doc["status"], json!("disconnected"), "stopped: {doc}");
    assert_eq!(
        doc["status_reason"],
        json!("connector is disabled"),
        "stopped reason: {doc}"
    );

    // Start the connector again: it returns to `connected` after the next probe.
    let res = client
        .post(format!(
            "{base}/api/v1/connectors/influxdb:stop_start_conn/start"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("start connector");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    let mut recovered = false;
    for _ in 0..40 {
        let res = client
            .get(format!("{base}/api/v1/connectors/influxdb:stop_start_conn"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("poll restarted");
        let doc: serde_json::Value = res.json().await.expect("json");
        if doc["status"] == json!("connected") {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(recovered, "restarted connector must return to connected");

    influx_handle.abort();
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn connector_list_health_is_tenant_scoped() {
    let dir = unique_dir("list-tenant-health");
    let (base, state, _registry) = start_api_with_dir(&dir).await;
    let token = issue_admin_token(&state);
    let client = reqwest::Client::new();

    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    let (ok_port, _ok_s, ok_h) = start_influx_mock(204).await;
    let (bad_port, _bad_s, bad_h) = start_influx_mock(401).await;

    let res = client
        .post(format!("{base}/api/v1/mt/ns/ns_list_b"))
        .bearer_auth(&token)
        .json(&json!({}))
        .send()
        .await
        .expect("create ns_list_b");
    assert!(res.status().is_success());

    // Create 12 healthy connectors + actions in default tenant.
    for i in 0..12 {
        let name = format!("list_ok_{i}");
        let res = client
            .post(format!("{base}/api/v1/connectors"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "influxdb",
                "name": name,
                "server": format!("127.0.0.1:{ok_port}"),
                "org": "o",
                "bucket": "b",
                "token": "good",
                "measurement": "m"
            }))
            .send()
            .await
            .expect("create ok connector");
        assert_eq!(res.status(), StatusCode::CREATED);
        let res = client
            .post(format!("{base}/api/v1/actions"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "influxdb",
                "name": format!("act_ok_{i}"),
                "connector": name,
                "parameters": {},
                "resource_opts": {"health_check_interval": "50ms"}
            }))
            .send()
            .await
            .expect("create ok action");
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    // Create 12 failing connectors + actions in ns_list_b.
    for i in 0..12 {
        let name = format!("list_bad_{i}");
        let res = client
            .post(format!("{base}/api/v1/connectors?ns=ns_list_b"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "influxdb",
                "name": name,
                "server": format!("127.0.0.1:{bad_port}"),
                "org": "o",
                "bucket": "b",
                "token": "bad",
                "measurement": "m"
            }))
            .send()
            .await
            .expect("create bad connector");
        assert_eq!(res.status(), StatusCode::CREATED);
        let res = client
            .post(format!("{base}/api/v1/actions?ns=ns_list_b"))
            .bearer_auth(&token)
            .json(&json!({
                "type": "influxdb",
                "name": format!("act_bad_{i}"),
                "connector": name,
                "parameters": {},
                "resource_opts": {"health_check_interval": "50ms"}
            }))
            .send()
            .await
            .expect("create bad action");
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    let res = client
        .get(format!("{base}/api/v1/connectors"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list connectors");
    assert_eq!(res.status(), StatusCode::OK);
    let rows: Vec<serde_json::Value> = res.json().await.expect("list json");
    assert_eq!(rows.len(), 24);
    for row in &rows {
        let name = row["name"].as_str().unwrap_or("");
        if name.starts_with("list_ok_") {
            assert_eq!(row["status"], json!("connected"), "row: {row}");
        } else if name.starts_with("list_bad_") {
            assert_eq!(row["status"], json!("disconnected"), "row: {row}");
        } else {
            panic!("unexpected connector row: {row}");
        }
    }

    ok_h.abort();
    bad_h.abort();
    std::fs::remove_dir_all(&dir).ok();
}
