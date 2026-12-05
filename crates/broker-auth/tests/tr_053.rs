//! Integration tests for TR-053 behaviours in `broker-auth`.

use axum::extract::State;
use broker_auth::{
    AclAction, AclRule, AuthError, Authenticator, Authorizer, MemoryAuth, WebhookAuth,
    WebhookConfig,
};
use broker_protocol::{Topic, TopicFilter};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

const BOUNDED_WAIT: Duration = Duration::from_secs(5);

struct VerdictServer {
    allow: AtomicBool,
    hits: AtomicUsize,
}

async fn verdict_handler(
    State(server): State<Arc<VerdictServer>>,
) -> (axum::http::StatusCode, String) {
    server.hits.fetch_add(1, Ordering::SeqCst);
    let allow = server.allow.load(Ordering::SeqCst);
    (
        axum::http::StatusCode::OK,
        serde_json::json!({ "allow": allow }).to_string(),
    )
}

async fn start_verdict_server(server: Arc<VerdictServer>) -> (tokio::task::JoinHandle<()>, String) {
    let app = axum::Router::new()
        .route("/", axum::routing::post(verdict_handler))
        .with_state(server);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let url = format!("http://{}", listener.local_addr().expect("local addr"));
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve verdicts");
    });
    (handle, url)
}

#[tokio::test]
async fn tr_053_acl_rejects_non_terminal_hash_wildcard() {
    assert!(
        TopicFilter::new("#/+").is_err(),
        "non-terminal hash wildcard must fail filter validation"
    );

    let auth = MemoryAuth::new();
    auth.add_rule(AclRule::new("*", AclAction::Publish, "#/+", true))
        .expect("memory-only add_rule stores pattern");
    auth.add_rule(AclRule::new("*", AclAction::All, "#", false))
        .expect("memory-only add_rule stores catch-all deny");

    let topic = Topic::new("sensors/temp").expect("valid topic");
    let result = tokio::time::timeout(BOUNDED_WAIT, auth.authorize_publish("client-1", &topic))
        .await
        .expect("authorize_publish completes within timeout");
    assert!(
        matches!(result, Err(AuthError::PublishDenied(_))),
        "invalid wildcard rule must deny publish, got {result:?}"
    );
}

#[tokio::test]
async fn tr_053_cache_disabled_reasks_backend() {
    let server = Arc::new(VerdictServer {
        allow: AtomicBool::new(true),
        hits: AtomicUsize::new(0),
    });
    let (handle, url) = start_verdict_server(Arc::clone(&server)).await;

    let auth = WebhookAuth::new(WebhookConfig {
        endpoint_url: url,
        pool_size: 4,
        request_timeout_ms: 2_000,
        breaker_failure_threshold: 5,
        breaker_reset_timeout_ms: 30_000,
        cache_max_entries: 128,
        cache_ttl_secs: 0,
    });

    let first = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("client-1", Some("user-1"), Some(b"pass-1")),
    )
    .await
    .expect("first auth completes within timeout");
    assert!(
        matches!(first, Ok(())),
        "first verdict must allow: {first:?}"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    assert_eq!(auth.cache_len(), 0, "disabled cache must store no entries");

    // Flip the backend verdict; without cache, the next check sees the change immediately.
    server.allow.store(false, Ordering::SeqCst);
    let second = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("client-1", Some("user-1"), Some(b"pass-1")),
    )
    .await
    .expect("second auth completes within timeout");
    assert!(
        matches!(second, Err(AuthError::AuthenticationFailed(_))),
        "disabled cache must re-ask backend and deny, got {second:?}"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    assert_eq!(auth.cache_len(), 0);

    handle.abort();
}

#[tokio::test]
async fn tr_053_cache_key_varies_by_username_password_clientid() {
    let server = Arc::new(VerdictServer {
        allow: AtomicBool::new(true),
        hits: AtomicUsize::new(0),
    });
    let (handle, url) = start_verdict_server(Arc::clone(&server)).await;

    let auth = WebhookAuth::new(WebhookConfig {
        endpoint_url: url,
        pool_size: 4,
        request_timeout_ms: 2_000,
        breaker_failure_threshold: 5,
        breaker_reset_timeout_ms: 30_000,
        cache_max_entries: 128,
        cache_ttl_secs: 60,
    });

    let first = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("client1", Some("user1"), Some(b"pass1")),
    )
    .await
    .expect("initial auth completes within timeout");
    assert!(
        matches!(first, Ok(())),
        "initial auth must succeed: {first:?}"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    assert_eq!(auth.cache_len(), 1);

    // Identical tuple hits the cache without contacting the backend.
    let repeat = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("client1", Some("user1"), Some(b"pass1")),
    )
    .await
    .expect("repeat auth completes within timeout");
    assert!(
        matches!(repeat, Ok(())),
        "cached auth must succeed: {repeat:?}"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    assert_eq!(auth.cache_len(), 1);

    // Changing username misses the cache.
    let diff_user = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("client1", Some("user2"), Some(b"pass1")),
    )
    .await
    .expect("username change completes within timeout");
    assert!(matches!(diff_user, Ok(())));
    assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    assert_eq!(auth.cache_len(), 2);

    // Changing password misses the cache.
    let diff_pass = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("client1", Some("user1"), Some(b"pass2")),
    )
    .await
    .expect("password change completes within timeout");
    assert!(matches!(diff_pass, Ok(())));
    assert_eq!(server.hits.load(Ordering::SeqCst), 3);
    assert_eq!(auth.cache_len(), 3);

    // Changing client_id misses the cache.
    let diff_client = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("client2", Some("user1"), Some(b"pass1")),
    )
    .await
    .expect("client_id change completes within timeout");
    assert!(matches!(diff_client, Ok(())));
    assert_eq!(server.hits.load(Ordering::SeqCst), 4);
    assert_eq!(auth.cache_len(), 4);

    handle.abort();
}
