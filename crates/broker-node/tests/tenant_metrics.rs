//! Integration tests for PV-10 per-tenant metrics.
//!
//! Exercises `GET /api/v5/prometheus/namespaced_stats` (Prometheus text
//! exposition with `namespace` labels, basic-auth enforcement, namespace
//! isolation) and `GET /api/v5/mt/ns/{ns}/metrics` (JSON per-tenant
//! counters). Spins the management API in-process with `ApiState::standalone`.

use std::sync::Arc;

use base64::engine::{general_purpose::STANDARD, Engine as _};
use broker_api::admin_users::AdminRole;
use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use broker_rules::{BackpressurePolicy, RuleEngine};
use reqwest::StatusCode;

async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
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

fn basic_auth_header(username: &str, secret: &str) -> String {
    let creds = format!("{username}:{secret}");
    let encoded = STANDARD.encode(creds);
    format!("Basic {encoded}")
}

fn create_global_admin_key(state: &ApiState) -> (String, String) {
    let (record, secret) = state
        .api_keys
        .create(NewApiKey {
            name: "global-admin-key".to_string(),
            description: String::new(),
            enable: true,
            expired_at: None,
            role: KeyRole::Administrator,
            scopes: None,
            namespace: None,
        })
        .expect("create global admin key");
    let api_key = record.to_json()["api_key"]
        .as_str()
        .expect("api_key string")
        .to_string();
    (api_key, secret)
}

fn create_namespaced_admin_key(state: &ApiState, name: &str, ns: &str) -> (String, String) {
    let (record, secret) = state
        .api_keys
        .create(NewApiKey {
            name: name.to_string(),
            description: String::new(),
            enable: true,
            expired_at: None,
            role: KeyRole::Administrator,
            scopes: None,
            namespace: Some(ns.to_string()),
        })
        .expect("create namespaced admin key");
    let api_key = record.to_json()["api_key"]
        .as_str()
        .expect("api_key string")
        .to_string();
    (api_key, secret)
}

fn seed_namespaces(state: &ApiState, namespaces: &[&str]) {
    for ns in namespaces {
        state.namespaces.create(ns).expect("seed namespace");
    }
}

#[tokio::test]
async fn namespaced_stats_no_auth_returns_401() {
    let (base, _state) = start_server().await;
    let client = reqwest::Client::new();

    let res = client
        .get(format!("{base}/api/v5/prometheus/namespaced_stats"))
        .send()
        .await
        .expect("get namespaced stats");
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn namespaced_stats_no_namespaces_returns_200_empty() {
    let (base, state) = start_server().await;
    let (key, secret) = create_global_admin_key(&state);
    let client = reqwest::Client::new();

    let res = client
        .get(format!("{base}/api/v5/prometheus/namespaced_stats"))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&key, &secret),
        )
        .send()
        .await
        .expect("get namespaced stats");
    assert_eq!(res.status(), StatusCode::OK);
    let ct = res
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .expect("content type");
    assert_eq!(ct, "text/plain; version=0.0.4");
    let text = res.text().await.expect("text body");
    // No managed namespaces: header comment only, no series lines.
    assert!(!text.contains("namespace=\""));
}

#[tokio::test]
async fn namespaced_stats_global_admin_sees_all_namespaces() {
    let (base, state) = start_server().await;
    let (key, secret) = create_global_admin_key(&state);
    let client = reqwest::Client::new();

    seed_namespaces(&state, &["alpha", "beta"]);

    let res = client
        .get(format!("{base}/api/v5/prometheus/namespaced_stats"))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&key, &secret),
        )
        .send()
        .await
        .expect("get namespaced stats");
    assert_eq!(res.status(), StatusCode::OK);
    let text = res.text().await.expect("text body");
    assert!(text.contains("namespace=\"alpha\""));
    assert!(text.contains("namespace=\"beta\""));
    assert!(text.contains("indramqtt_bytes_received_total"));
    assert!(text.contains("indramqtt_bytes_sent_total"));
    assert!(text.contains("indramqtt_messages_received_total"));
    assert!(text.contains("indramqtt_messages_sent_total"));
    assert!(text.contains("indramqtt_sessions_count"));
}

#[tokio::test]
async fn namespaced_stats_namespaced_admin_own_ns_only() {
    let (base, state) = start_server().await;
    let (key, secret) = create_namespaced_admin_key(&state, "ns-admin-alpha", "alpha");
    let client = reqwest::Client::new();

    seed_namespaces(&state, &["alpha", "beta"]);

    let res = client
        .get(format!("{base}/api/v5/prometheus/namespaced_stats"))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&key, &secret),
        )
        .send()
        .await
        .expect("get namespaced stats");
    assert_eq!(res.status(), StatusCode::OK);
    let text = res.text().await.expect("text body");
    assert!(text.contains("namespace=\"alpha\""));
    assert!(!text.contains("namespace=\"beta\""));
}

#[tokio::test]
async fn namespaced_stats_tenant_scope_enforced_when_basic_auth_disabled() {
    let (base, state) = start_server().await;
    let (global_key, global_secret) = create_global_admin_key(&state);
    let (tenant_key, tenant_secret) =
        create_namespaced_admin_key(&state, "ns-admin-alpha", "alpha");
    let client = reqwest::Client::new();

    seed_namespaces(&state, &["alpha", "beta"]);

    let put_res = client
        .put(format!("{base}/api/v5/prometheus"))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&global_key, &global_secret),
        )
        .json(&serde_json::json!({"enable_basic_auth": false}))
        .send()
        .await
        .expect("disable prometheus basic auth");
    assert_eq!(put_res.status(), StatusCode::OK);
    assert!(!state.prometheus.get().enable_basic_auth);

    // Tenant caller with enable_basic_auth == false must still only see own namespace.
    let res = client
        .get(format!("{base}/api/v5/prometheus/namespaced_stats"))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&tenant_key, &tenant_secret),
        )
        .send()
        .await
        .expect("get namespaced stats as tenant");
    assert_eq!(res.status(), StatusCode::OK);
    let text = res.text().await.expect("text body");
    assert!(text.contains("namespace=\"alpha\""));
    assert!(!text.contains("namespace=\"beta\""));

    // Tenant caller requesting another tenant's ?ns= must be denied with 403.
    let foreign_res = client
        .get(format!("{base}/api/v5/prometheus/namespaced_stats?ns=beta"))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&tenant_key, &tenant_secret),
        )
        .send()
        .await
        .expect("get foreign namespaced stats as tenant");
    assert_eq!(foreign_res.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn namespaced_stats_foreign_ns_returns_403() {
    let (base, state) = start_server().await;
    let (key, secret) = create_namespaced_admin_key(&state, "ns-admin-alpha", "alpha");
    let client = reqwest::Client::new();

    seed_namespaces(&state, &["alpha", "beta"]);

    let res = client
        .get(format!("{base}/api/v5/prometheus/namespaced_stats?ns=beta"))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&key, &secret),
        )
        .send()
        .await
        .expect("get namespaced stats foreign ns");
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn namespaced_stats_filter_by_ns_query() {
    let (base, state) = start_server().await;
    let (key, secret) = create_global_admin_key(&state);
    let client = reqwest::Client::new();

    seed_namespaces(&state, &["alpha", "beta"]);

    let res = client
        .get(format!(
            "{base}/api/v5/prometheus/namespaced_stats?ns=alpha"
        ))
        .header(
            reqwest::header::AUTHORIZATION,
            basic_auth_header(&key, &secret),
        )
        .send()
        .await
        .expect("get namespaced stats filtered");
    assert_eq!(res.status(), StatusCode::OK);
    let text = res.text().await.expect("text body");
    assert!(text.contains("namespace=\"alpha\""));
    assert!(!text.contains("namespace=\"beta\""));
}

#[tokio::test]
async fn mt_ns_metrics_json_shape() {
    let (base, state) = start_server().await;
    let client = reqwest::Client::new();

    seed_namespaces(&state, &["alpha"]);

    // Record some per-tenant counters directly.
    state.metrics.inc_tenant_bytes_received_by("alpha", 1234);
    state.metrics.inc_tenant_messages_received("alpha");
    state.metrics.inc_tenant_bytes_sent_by("alpha", 5678);
    state.metrics.inc_tenant_messages_sent_by("alpha", 1);

    // Need a bearer token for the protected mt route.
    state
        .admin_users
        .create("mt-admin", "Adm1n-test-pass!", AdminRole::Administrator, "")
        .expect("create admin user");
    let token = state.tokens.issue("mt-admin", AdminRole::Administrator);

    let res = client
        .get(format!("{base}/api/v5/mt/ns/alpha/metrics"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get mt ns metrics");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("json body");
    let metrics = &body["metrics"];
    assert_eq!(metrics["bytes.received"], 1234);
    assert_eq!(metrics["messages.received"], 1);
    assert_eq!(metrics["bytes.sent"], 5678);
    assert_eq!(metrics["messages.sent"], 1);
}

#[tokio::test]
async fn mt_ns_metrics_unknown_ns_returns_404() {
    let (base, state) = start_server().await;
    let client = reqwest::Client::new();

    state
        .admin_users
        .create("mt-admin", "Adm1n-test-pass!", AdminRole::Administrator, "")
        .expect("create admin user");
    let token = state.tokens.issue("mt-admin", AdminRole::Administrator);

    let res = client
        .get(format!("{base}/api/v5/mt/ns/nope/metrics"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get mt ns metrics unknown");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}
