//! HTTP API integration tests for SSRF probe, v1 connector, and redirect guards (BH-03).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::{
    http::{header, StatusCode as AxumStatusCode},
    response::IntoResponse,
    routing::get,
    Router,
};
use broker_api::admin_users::AdminRole;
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
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://127.0.0.1:{port}"), state)
}

fn create_admin_token(state: &ApiState) -> String {
    state
        .admin_users
        .create("ssrf_admin", "AdminPass1!", AdminRole::Administrator, "")
        .expect("create admin");
    state.tokens.issue("ssrf_admin", AdminRole::Administrator)
}

async fn spawn_tcp_counter() -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tcp counter");
    let port = listener.local_addr().expect("local addr").port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    let handle = tokio::spawn(async move {
        while let Ok((_stream, _)) = listener.accept().await {
            hits_clone.fetch_add(1, Ordering::Relaxed);
        }
    });
    (port, hits, handle)
}

#[tokio::test]
async fn probes_reject_link_local_metadata_even_when_ssrf_disabled() {
    let (base, state) = start_server().await;
    let token = create_admin_token(&state);
    let client = reqwest::Client::new();

    // Explicitly disable SSRF so the test exercises the link-local floor with ssrf.enable == false.
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "enable": false } }))
        .send()
        .await
        .expect("disable ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    for (path, body) in [
        (
            "/api/v1/connectors_probe",
            json!({ "type": "http", "url": "http://169.254.169.254:80/latest/meta-data" }),
        ),
        (
            "/api/v1/connectors_probe",
            json!({ "type": "http", "url": "http://[fe80::1]:80/" }),
        ),
        (
            "/api/v1/connectors_probe",
            json!({ "type": "http", "url": "http://[::ffff:169.254.169.254]:80/" }),
        ),
        (
            "/api/v1/actions_probe",
            json!({ "type": "webhook", "url": "http://169.254.169.254:80/hook" }),
        ),
        (
            "/api/v1/sources_probe",
            json!({ "type": "mqtt", "server": "169.254.169.254:80" }),
        ),
    ] {
        let res = client
            .post(format!("{base}{path}"))
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .expect("send probe");
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "path={path} body={body}"
        );
        let payload: serde_json::Value = res.json().await.expect("probe error json");
        assert_eq!(payload["code"], "TEST_FAILED", "payload={payload}");
    }
}

#[tokio::test]
async fn probes_reject_denied_cidrs_without_dialing_and_honor_allow_cidrs() {
    let (base, state) = start_server().await;
    let token = create_admin_token(&state);
    let client = reqwest::Client::new();
    let (port, hits, tcp_handle) = spawn_tcp_counter().await;

    // Enable SSRF filtering (default deny_cidrs blocks 127.0.0.0/8).
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "enable": true } }))
        .send()
        .await
        .expect("put rule_engine");
    assert_eq!(res.status(), StatusCode::OK);

    for (path, body) in [
        (
            "/api/v1/connectors_probe",
            json!({ "type": "http", "url": format!("http://127.0.0.1:{port}/") }),
        ),
        (
            "/api/v1/actions_probe",
            json!({ "type": "webhook", "url": format!("http://127.0.0.1:{port}/hook") }),
        ),
        (
            "/api/v1/sources_probe",
            json!({ "type": "mqtt", "server": format!("127.0.0.1:{port}") }),
        ),
    ] {
        let res = client
            .post(format!("{base}{path}"))
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .expect("send denied probe");
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "path={path}");
        let payload: serde_json::Value = res.json().await.expect("probe error json");
        assert_eq!(payload["code"], "TEST_FAILED", "payload={payload}");
    }
    assert_eq!(
        hits.load(Ordering::Relaxed),
        0,
        "denied probes must not initiate a TCP dial"
    );

    // Explicitly permit 127.0.0.1/32 in allow_cidrs: probe now dials and succeeds.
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
        .expect("put rule_engine allow_cidrs");
    assert_eq!(res.status(), StatusCode::OK);

    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({ "type": "http", "url": format!("http://127.0.0.1:{port}/") }))
        .send()
        .await
        .expect("send allowed probe");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(hits.load(Ordering::Relaxed), 1);

    tcp_handle.abort();
}

#[tokio::test]
async fn v1_connectors_reject_denied_targets_when_ssrf_enabled() {
    let (base, state) = start_server().await;
    let token = create_admin_token(&state);
    let client = reqwest::Client::new();

    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "enable": true } }))
        .send()
        .await
        .expect("put rule_engine");
    assert_eq!(res.status(), StatusCode::OK);

    let res = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1-wh-denied",
            "kind": "webhook",
            "config": { "url": "http://127.0.0.1:18080/hook" }
        }))
        .send()
        .await
        .expect("v1 webhook create");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let res = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1-bridge-denied",
            "kind": "mqtt_bridge",
            "config": { "broker_address": "127.0.0.1:1883", "client_id": "v1-b1" }
        }))
        .send()
        .await
        .expect("v1 mqtt_bridge create");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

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
        .expect("put rule_engine allow_cidrs");
    assert_eq!(res.status(), StatusCode::OK);

    let res = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1-wh-allowed",
            "kind": "webhook",
            "config": { "url": "http://127.0.0.1:18080/hook" }
        }))
        .send()
        .await
        .expect("v1 webhook allowed create");
    assert_eq!(res.status(), StatusCode::CREATED);
}

#[tokio::test]
async fn probe_http_root_does_not_follow_302_redirect() {
    let (base, state) = start_server().await;
    let token = create_admin_token(&state);
    let client = reqwest::Client::new();

    // Allow loopback so the probe actually dials the local 302 server instead of failing SSRF pre-check.
    let res = client
        .put(format!("{base}/api/v1/rule_engine"))
        .bearer_auth(&token)
        .json(&json!({ "ssrf": { "enable": true, "allow_cidrs": ["127.0.0.1/32"] } }))
        .send()
        .await
        .expect("allow loopback ssrf");
    assert_eq!(res.status(), StatusCode::OK);

    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_state = Arc::clone(&trap_hits);
    let trap_app = Router::new()
        .route(
            "/secret",
            get(
                |axum::extract::State(hits): axum::extract::State<Arc<AtomicUsize>>| async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    AxumStatusCode::OK
                },
            ),
        )
        .with_state(trap_state);
    let trap_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind trap listener");
    let trap_port = trap_listener.local_addr().expect("trap addr").port();
    let trap_handle = tokio::spawn(async move {
        let _ = axum::serve(trap_listener, trap_app).await;
    });

    let location = format!("http://127.0.0.1:{trap_port}/secret");
    let redirect_app = Router::new().route(
        "/",
        get(move || {
            let loc = location.clone();
            async move { (AxumStatusCode::FOUND, [(header::LOCATION, loc)]).into_response() }
        }),
    );
    let redirect_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redirect listener");
    let redirect_port = redirect_listener
        .local_addr()
        .expect("redirect addr")
        .port();
    let redirect_handle = tokio::spawn(async move {
        let _ = axum::serve(redirect_listener, redirect_app).await;
    });

    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({
            "type": "elasticsearch",
            "url": format!("http://127.0.0.1:{redirect_port}")
        }))
        .send()
        .await
        .expect("send elasticsearch probe");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let payload: serde_json::Value = res.json().await.expect("probe error json");
    assert_eq!(payload["code"], "TEST_FAILED", "payload={payload}");
    assert_eq!(
        trap_hits.load(Ordering::Relaxed),
        0,
        "probe_http_client must not follow 302 redirects"
    );

    redirect_handle.abort();
    trap_handle.abort();
}

#[tokio::test]
async fn configs_merge_updates_rule_engine_ssrf_live_guard_and_rejects_invalid_cidr() {
    let (base, state) = start_server().await;
    let dir = std::env::temp_dir().join(format!(
        "indramqtt-configs-merge-ssrf-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let registry =
        Arc::new(broker_config::ConfigRegistry::load(&dir).expect("load fresh config registry"));
    state.rule_engine_config.seed_from_registry(&registry);

    let token = create_admin_token(&state);
    let client = reqwest::Client::new();
    let (port, hits, tcp_handle) = spawn_tcp_counter().await;
    let ssrf_reader = state.engine.ssrf_reader();

    // GET /api/v1/configs includes `rule_engine` and matches the keyed read.
    let res = client
        .get(format!("{base}/api/v1/configs"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get configs");
    assert_eq!(res.status(), StatusCode::OK);
    let all_configs: serde_json::Value = res.json().await.expect("parse all configs");
    assert_eq!(all_configs["rule_engine"]["ssrf"]["enable"], json!(true));

    // By default SSRF is enabled, so a loopback probe is denied without dialing.
    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({ "type": "http", "url": format!("http://127.0.0.1:{port}/") }))
        .send()
        .await
        .expect("send default-denied probe");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(hits.load(Ordering::Relaxed), 0);

    // Disable SSRF via PUT /api/v1/configs?mode=merge and verify a loopback probe dials.
    let res = client
        .put(format!("{base}/api/v1/configs?mode=merge"))
        .bearer_auth(&token)
        .json(&json!({ "rule_engine": { "ssrf": { "enable": false } } }))
        .send()
        .await
        .expect("merge rule_engine.ssrf disable");
    assert_eq!(res.status(), StatusCode::OK);
    assert!(!ssrf_reader().enable);

    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({ "type": "http", "url": format!("http://127.0.0.1:{port}/") }))
        .send()
        .await
        .expect("send initial probe");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(hits.load(Ordering::Relaxed), 1);

    // Merge a non-SSRF rule_engine field first to verify nested merge preservation.
    let res = client
        .put(format!("{base}/api/v1/configs?mode=merge"))
        .bearer_auth(&token)
        .json(&json!({ "rule_engine": { "ignore_sys_message": false } }))
        .send()
        .await
        .expect("merge ignore_sys_message");
    assert_eq!(res.status(), StatusCode::OK);

    // Enable SSRF via PUT /api/v1/configs?mode=merge.
    let res = client
        .put(format!("{base}/api/v1/configs?mode=merge"))
        .bearer_auth(&token)
        .json(&json!({ "rule_engine": { "ssrf": { "enable": true } } }))
        .send()
        .await
        .expect("merge rule_engine.ssrf enable");
    assert_eq!(res.status(), StatusCode::OK);
    assert!(ssrf_reader().enable);

    // Merged read retains `ignore_sys_message: false` alongside `ssrf.enable: true`.
    let res = client
        .get(format!("{base}/api/v1/configs?key=rule_engine"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get keyed rule_engine");
    assert_eq!(res.status(), StatusCode::OK);
    let merged: serde_json::Value = res.json().await.expect("parse keyed rule_engine");
    assert_eq!(merged["ignore_sys_message"], json!(false));
    assert_eq!(merged["ssrf"]["enable"], json!(true));

    // Live SSRF guard now blocks loopback probes without dialing and blocks v1 connector creation.
    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({ "type": "http", "url": format!("http://127.0.0.1:{port}/") }))
        .send()
        .await
        .expect("send denied probe");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let err: serde_json::Value = res.json().await.expect("parse denied probe json");
    assert_eq!(err["code"], json!("TEST_FAILED"));
    assert_eq!(hits.load(Ordering::Relaxed), 1);

    let res = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1-wh-merge-denied",
            "kind": "webhook",
            "config": { "url": "http://127.0.0.1:18080/hook" }
        }))
        .send()
        .await
        .expect("v1 connector create denied");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    // Persisted config on disk matches the merged settings.
    let reloaded = broker_config::ConfigRegistry::load(&dir).expect("reload config registry");
    assert!(reloaded.snapshot().rule_engine.ssrf.enable);
    assert!(!reloaded.snapshot().rule_engine.ignore_sys_message);

    // Invalid CIDRs fail closed with HTTP 400 and leave the live SSRF guard unchanged.
    for bad in [
        json!({ "rule_engine": { "ssrf": { "enable": false, "allow_cidrs": ["not-a-cidr"] } } }),
        json!({ "rule_engine": { "ssrf": { "deny_cidrs": ["10.0.0.0/33"] } } }),
    ] {
        let res = client
            .put(format!("{base}/api/v1/configs?mode=merge"))
            .bearer_auth(&token)
            .json(&bad)
            .send()
            .await
            .expect("send invalid cidr merge");
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "bad={bad}");
        let body: serde_json::Value = res.json().await.expect("parse invalid cidr error");
        assert_eq!(body["code"], json!("UPDATE_FAILED"));
    }

    assert!(ssrf_reader().enable);
    assert!(ssrf_reader().allow_cidrs.is_empty());
    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({ "type": "http", "url": format!("http://127.0.0.1:{port}/") }))
        .send()
        .await
        .expect("probe still denied after invalid merge");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(hits.load(Ordering::Relaxed), 1);

    // Partial merge adding `allow_cidrs` refreshes the live SSRF guard while keeping `enable: true`.
    let res = client
        .put(format!("{base}/api/v1/configs?mode=merge"))
        .bearer_auth(&token)
        .json(&json!({ "rule_engine": { "ssrf": { "allow_cidrs": ["127.0.0.1/32"] } } }))
        .send()
        .await
        .expect("merge allow_cidrs");
    assert_eq!(res.status(), StatusCode::OK);
    let live_ssrf = ssrf_reader();
    assert!(live_ssrf.enable);
    assert_eq!(live_ssrf.allow_cidrs, vec!["127.0.0.1/32".to_string()]);

    let res = client
        .post(format!("{base}/api/v1/connectors_probe"))
        .bearer_auth(&token)
        .json(&json!({ "type": "http", "url": format!("http://127.0.0.1:{port}/") }))
        .send()
        .await
        .expect("send allowed probe after merge");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    assert_eq!(hits.load(Ordering::Relaxed), 2);

    let res = client
        .post(format!("{base}/api/v1/direct/connectors"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "v1-wh-merge-allowed",
            "kind": "webhook",
            "config": { "url": "http://127.0.0.1:18080/hook" }
        }))
        .send()
        .await
        .expect("v1 connector create allowed");
    assert_eq!(res.status(), StatusCode::CREATED);

    let reloaded = broker_config::ConfigRegistry::load(&dir).expect("reload final config registry");
    assert!(reloaded.snapshot().rule_engine.ssrf.enable);
    assert_eq!(
        reloaded.snapshot().rule_engine.ssrf.allow_cidrs,
        vec!["127.0.0.1/32".to_string()]
    );

    tcp_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
