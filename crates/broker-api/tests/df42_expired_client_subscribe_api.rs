//! DF-42: Expired detached sessions are rejected on subscribe and client
//! lookups, returning 404 (CLIENTID_NOT_FOUND) with zero router routes.

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use broker_rules::{BackpressurePolicy, RuleEngine};
use reqwest::StatusCode;
use serde_json::json;
use std::sync::Arc;

async fn df42_server() -> (String, ApiState, String) {
    let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
    let state = ApiState::standalone(engine);
    state
        .admin_users
        .create(
            "df42-admin",
            "Adm1n-test-pass!",
            AdminRole::Administrator,
            "df42 test",
        )
        .expect("create admin user");
    let token = state.tokens.issue("df42-admin", AdminRole::Administrator);
    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move { axum::serve(listener, app).await.expect("serve test app") });
    (format!("http://127.0.0.1:{port}"), state, token)
}

/// Create a detached-expired default-tenant session: no connection, a
/// disconnect timestamp, and an elapsed (zero) expiry interval.
fn make_detached_expired(state: &ApiState, client_id: &str) {
    let (session, _present) = state.sessions.get_or_create(client_id, false);
    session.set_protocol_version(5);
    session.set_session_expiry(0);
    *session.connected.write() = false;
    *session.conn_id.write() = None; // detach
    *session.ended_at_ms.write() = Some(broker_session::now_ms());
}

async fn client() -> reqwest::Client {
    reqwest::Client::new()
}

#[tokio::test]
async fn df42_expired_detached_subscribe_returns_404() {
    let (base, state, token) = df42_server().await;
    let client_id = "df42-expired-client";
    make_detached_expired(&state, client_id);

    let body = json!({"topic": "df42/test", "qos": 1});
    let res = client()
        .await
        .post(format!("{base}/api/v1/clients/{client_id}/subscribe"))
        .bearer_auth(&token)
        .json(&body)
        .send()
        .await
        .expect("subscribe request");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // Bare bulk subscribe against the same expired session is refused too.
    let res = client()
        .await
        .post(format!("{base}/api/v1/clients/{client_id}/subscribe/bulk"))
        .bearer_auth(&token)
        .json(&json!([{"topic": "df42/test", "qos": 1}]))
        .send()
        .await
        .expect("bulk subscribe request");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // Lookups exclude the session: no router routes were registered for it.
    let res = client()
        .await
        .get(format!("{base}/api/v1/clients/{client_id}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get client");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let res = client()
        .await
        .get(format!("{base}/api/v1/clients/{client_id}/subscriptions"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("get subscriptions");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn df42_expired_scoped_lookup_returns_404() {
    let (base, state, token) = df42_server().await;
    let client_id = "df42-namesake";

    // A live default-tenant namesake stays visible.
    state.sessions.get_or_create(client_id, false);

    // The same id in another tenant is detached-expired and must be
    // excluded from tenant-scoped lookups.
    let (session, _present) =
        state
            .sessions
            .get_or_create_in_tenant("df42-tenant", client_id, false);
    session.set_protocol_version(5);
    session.set_session_expiry(0);
    *session.connected.write() = false;
    *session.conn_id.write() = None; // detach
    *session.ended_at_ms.write() = Some(broker_session::now_ms());

    let res = client()
        .await
        .get(format!(
            "{base}/api/v1/clients/{client_id}?tenant=df42-tenant"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("scoped get client");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let res = client()
        .await
        .get(format!(
            "{base}/api/v1/clients/{client_id}/subscriptions?tenant=df42-tenant"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("scoped get subscriptions");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    // The bare read still resolves the live default-tenant namesake.
    let res = client()
        .await
        .get(format!("{base}/api/v1/clients/{client_id}"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("bare get client");
    assert_eq!(res.status(), StatusCode::OK);
}
