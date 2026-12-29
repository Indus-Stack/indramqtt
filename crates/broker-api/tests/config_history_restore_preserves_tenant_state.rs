//! HTTP regression test proving that `POST /api/v1/config/history/{id}/restore`
//! preserves live tenant MQTT users, ACL rules, API keys, and namespaces across
//! both newest-version and older-version restores and across a broker restart.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_auth::MemoryAuth;
use broker_config::ConfigRegistry;
use broker_observability::Metrics;
use broker_protocol::Topic;
use broker_router::{ConnTable, Router as SubscriptionRouter};
use broker_rules::{BackpressurePolicy, RuleEngine};
use broker_session::SessionManager;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tower::ServiceExt;

fn unique_data_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "indra-restore-preserve-{tag}-{}-{nanos}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp data dir");
    dir
}

fn boot_state(dir: &Path) -> ApiState {
    let registry = Arc::new(ConfigRegistry::load_for_boot(dir).expect("load config registry"));
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let sessions = Arc::new(SessionManager::new());
    let router = Arc::new(SubscriptionRouter::new());
    let metrics = Arc::new(Metrics::new());
    let auth = Arc::new(MemoryAuth::new());
    let conns = Arc::new(ConnTable::default());
    let (edge_tx, _edge_rx) = mpsc::unbounded_channel();
    ApiState::new(
        engine,
        sessions,
        router,
        metrics,
        auth,
        conns,
        registry,
        "restore-test-node".to_string(),
        edge_tx,
    )
}

async fn send_json(
    state: &ApiState,
    method: Method,
    uri: &str,
    bearer: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {bearer}"));
    let req_body = match body {
        Some(payload) => {
            builder = builder.header("content-type", "application/json");
            Body::from(payload.to_string())
        }
        None => Body::empty(),
    };
    let req = builder.body(req_body).expect("build HTTP request");
    let resp = broker_api::router(state.clone())
        .oneshot(req)
        .await
        .expect("router response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .expect("read body");
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn assert_tenant_state_works(
    state: &ApiState,
    admin_token: &str,
    api_key_secret: &str,
    expected_max_awaiting_rel: u32,
    phase: &str,
) {
    // Operator-scoped setting reflects the restored version.
    assert_eq!(
        state.config.snapshot().global_zone.max_awaiting_rel,
        expected_max_awaiting_rel,
        "{phase}: global_zone.max_awaiting_rel mismatch"
    );

    // Tenant namespace still exists.
    let (status, ns_body) = send_json(
        state,
        Method::GET,
        "/api/v1/mt/ns/acme/config",
        admin_token,
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{phase}: tenant namespace must remain: {ns_body}"
    );

    // Tenant MQTT user still exists via HTTP and authenticates.
    let (status, users_body) = send_json(
        state,
        Method::GET,
        "/api/v1/auth/users?tenant=acme",
        admin_token,
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{phase}: list tenant users: {users_body}"
    );
    let has_user = users_body
        .as_array()
        .into_iter()
        .flatten()
        .any(|row| row["username"] == "acme-dev1");
    assert!(
        has_user,
        "{phase}: tenant MQTT user must remain in list: {users_body}"
    );
    state
        .auth
        .authenticate_in_tenant("acme", "cid-acme-1", Some("acme-dev1"), Some(b"DevPass1!"))
        .await
        .unwrap_or_else(|err| panic!("{phase}: tenant MQTT user must authenticate: {err}"));

    // Tenant ACL rule still exists via HTTP and authorizes publish.
    let (status, acls_body) = send_json(
        state,
        Method::GET,
        "/api/v1/auth/acls?tenant=acme",
        admin_token,
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{phase}: list tenant acls: {acls_body}"
    );
    let has_acl = acls_body
        .as_array()
        .into_iter()
        .flatten()
        .any(|row| row["topic_pattern"] == "acme/sensors/#");
    assert!(
        has_acl,
        "{phase}: tenant ACL rule must remain in list: {acls_body}"
    );
    let allowed_topic = Topic::new("acme/sensors/temp").expect("valid topic");
    state
        .auth
        .authorize_publish_in_tenant_as("acme", "cid-acme-1", Some("acme-dev1"), &allowed_topic)
        .await
        .unwrap_or_else(|err| panic!("{phase}: tenant ACL rule must allow publish: {err}"));

    // Tenant API key still authenticates HTTP requests.
    let (status, key_body) = send_json(
        state,
        Method::GET,
        "/api/v1/rules?tenant=acme",
        api_key_secret,
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{phase}: tenant API key must still authenticate: {key_body}"
    );
}

#[tokio::test]
async fn config_history_restore_preserves_tenant_user_acl_and_api_key_across_restart() {
    let dir = unique_data_dir("tenant-state");
    let state = boot_state(&dir);

    state
        .admin_users
        .create(
            "ops-admin",
            "OpsAdminPass1!",
            AdminRole::Administrator,
            "restore test admin",
        )
        .expect("create full admin");
    let admin_token = state.tokens.issue("ops-admin", AdminRole::Administrator);

    // 1. Create two operator history versions (older = 111, newest = 222).
    let mut snap_old = (*state.config.snapshot()).clone();
    snap_old.global_zone.max_awaiting_rel = 111;
    let (status, body_old) = send_json(
        &state,
        Method::POST,
        "/api/v1/config/reload",
        &admin_token,
        Some(json!({
            "snapshot": snap_old,
            "actor": "ops-admin",
            "summary": "operator version old"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "seed old version: {body_old}");
    let version_old = body_old["version"].as_u64().expect("old version id");

    let mut snap_new = (*state.config.snapshot()).clone();
    snap_new.global_zone.max_awaiting_rel = 222;
    let (status, body_new) = send_json(
        &state,
        Method::POST,
        "/api/v1/config/reload",
        &admin_token,
        Some(json!({
            "snapshot": snap_new,
            "actor": "ops-admin",
            "summary": "operator version new"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "seed new version: {body_new}");
    let version_new = body_new["version"].as_u64().expect("new version id");
    assert!(version_new > version_old);

    // 2. Create tenant namespace, tenant MQTT user, tenant ACL rule, and tenant API key.
    let (status, body) = send_json(
        &state,
        Method::POST,
        "/api/v1/mt/ns/acme",
        &admin_token,
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "create namespace: {body}");

    let (status, body) = send_json(
        &state,
        Method::POST,
        "/api/v1/auth/users?tenant=acme",
        &admin_token,
        Some(json!({
            "username": "acme-dev1",
            "password": "DevPass1!"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create tenant user: {body}");

    let (status, body) = send_json(
        &state,
        Method::POST,
        "/api/v1/auth/acls?tenant=acme",
        &admin_token,
        Some(json!({
            "client_pattern": "cid-acme-1",
            "action": "publish",
            "topic_pattern": "acme/sensors/#",
            "allow": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create tenant ACL: {body}");

    let (status, key_body) = send_json(
        &state,
        Method::POST,
        "/api/v1/api_key",
        &admin_token,
        Some(json!({
            "name": "acme-ops-key",
            "namespace": "acme",
            "role": "administrator"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create tenant API key: {key_body}");
    let api_key_secret = key_body["api_secret"]
        .as_str()
        .expect("api_secret returned")
        .to_string();

    assert_tenant_state_works(&state, &admin_token, &api_key_secret, 222, "before restore").await;

    // 3. Restore the NEWEST history version: tenant state must remain intact.
    let (status, body) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/config/history/{version_new}/restore"),
        &admin_token,
        Some(json!({"actor": "ops-admin"})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "restore newest history version: {body}"
    );
    assert_tenant_state_works(
        &state,
        &admin_token,
        &api_key_secret,
        222,
        "after newest restore",
    )
    .await;

    // 4. Restore the OLDER history version: operator config rolls back to 111,
    // while tenant user, ACL rule, API key, and namespace remain intact.
    let (status, body) = send_json(
        &state,
        Method::POST,
        &format!("/api/v1/config/history/{version_old}/restore"),
        &admin_token,
        Some(json!({"actor": "ops-admin"})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "restore older history version: {body}"
    );
    assert_tenant_state_works(
        &state,
        &admin_token,
        &api_key_secret,
        111,
        "after older restore",
    )
    .await;

    // 5. Simulate a full broker restart from persisted `state.toml` on disk.
    drop(state);
    let restarted = boot_state(&dir);
    let restarted_admin_token = restarted
        .tokens
        .issue("ops-admin", AdminRole::Administrator);
    assert_tenant_state_works(
        &restarted,
        &restarted_admin_token,
        &api_key_secret,
        111,
        "after restart",
    )
    .await;

    let _ = std::fs::remove_dir_all(&dir);
}
