//! Integration tests for TR-052 reference behaviours in `broker-auth`.

use axum::extract::State;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use broker_auth::{
    AclAction, AclRule, AuthError, Authenticator, AuthnChain, AuthnEntry, Authorizer,
    AuthzSettingsStore, AuthzSourceEntry, AuthzSourceRegistry, ChainMoveError, ChainRemoveError,
    MemoryAuth, WebhookAuth, WebhookConfig,
};
use broker_config::AuthzSettingsConf;
use broker_protocol::Topic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

const BOUNDED_WAIT: Duration = Duration::from_secs(5);

struct BoundaryVerdictServer {
    hits: AtomicUsize,
}

async fn boundary_verdict_handler(
    State(server): State<Arc<BoundaryVerdictServer>>,
    body: axum::body::Bytes,
) -> (axum::http::StatusCode, String) {
    server.hits.fetch_add(1, Ordering::SeqCst);
    let parsed: serde_json::Value =
        serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    let client_ok = parsed.get("client_id").and_then(|v| v.as_str()) == Some("ab");
    let user_ok = parsed.get("username").and_then(|v| v.as_str()) == Some("c");
    let pass_ok = parsed
        .get("password_b64")
        .and_then(|v| v.as_str())
        .and_then(|s| B64.decode(s).ok())
        .as_deref()
        == Some(b"pw");
    let allow = client_ok && user_ok && pass_ok;
    (
        axum::http::StatusCode::OK,
        serde_json::json!({ "allow": allow }).to_string(),
    )
}

async fn start_boundary_server(
    server: Arc<BoundaryVerdictServer>,
) -> (tokio::task::JoinHandle<()>, String) {
    let app = axum::Router::new()
        .route("/", axum::routing::post(boundary_verdict_handler))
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

fn chain_entry(id: &str, backend: &str) -> AuthnEntry {
    AuthnEntry {
        id: id.to_string(),
        mechanism: "password_based".to_string(),
        backend: backend.to_string(),
        enable: true,
        config: serde_json::Value::Null,
    }
}

#[tokio::test]
async fn tr_052_cache_key_boundary_shift() {
    let server = Arc::new(BoundaryVerdictServer {
        hits: AtomicUsize::new(0),
    });
    let (handle, url) = start_boundary_server(Arc::clone(&server)).await;

    let auth = WebhookAuth::new(WebhookConfig {
        endpoint_url: url,
        pool_size: 4,
        request_timeout_ms: 2_000,
        breaker_failure_threshold: 5,
        breaker_reset_timeout_ms: 30_000,
        cache_max_entries: 128,
        cache_ttl_secs: 60,
    });

    // Empty username fails closed before reaching the endpoint.
    let empty_user =
        tokio::time::timeout(BOUNDED_WAIT, auth.authenticate("ab", Some(""), Some(b"pw")))
            .await
            .expect("empty username check completes within timeout");
    assert!(
        matches!(empty_user, Err(AuthError::AuthenticationFailed(_))),
        "empty username must fail closed, got {empty_user:?}"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), 0);

    // First valid call hits the endpoint and caches the allow verdict.
    let first = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("ab", Some("c"), Some(b"pw")),
    )
    .await
    .expect("first auth completes within timeout");
    assert!(matches!(first, Ok(())), "valid tuple must pass: {first:?}");
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);

    // Identical tuple uses the cached verdict without contacting the server.
    let cached = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("ab", Some("c"), Some(b"pw")),
    )
    .await
    .expect("cached auth completes within timeout");
    assert!(
        matches!(cached, Ok(())),
        "cached tuple must pass: {cached:?}"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), 1);

    // Shifted boundary ("a", "bc") must miss the cache and fail at the endpoint.
    let shifted = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("a", Some("bc"), Some(b"pw")),
    )
    .await
    .expect("shifted boundary auth completes within timeout");
    assert!(
        matches!(shifted, Err(AuthError::AuthenticationFailed(_))),
        "shifted credential boundary must not collide in cache, got {shifted:?}"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), 2);

    handle.abort();
}

#[test]
fn tr_052_chain_position_comparison_and_relocation() {
    let chain = AuthnChain::new();
    chain
        .insert(chain_entry(
            "password_based:built_in_database",
            "built_in_database",
        ))
        .expect("insert built_in_database");
    chain
        .insert(chain_entry("password_based:mysql", "mysql"))
        .expect("insert mysql");
    chain
        .insert(chain_entry("password_based:postgresql", "postgresql"))
        .expect("insert postgresql");

    let initial_ids: Vec<String> = chain.list().into_iter().map(|e| e.id).collect();
    assert_eq!(
        initial_ids,
        vec![
            "password_based:built_in_database",
            "password_based:mysql",
            "password_based:postgresql",
        ]
    );

    // Move the last entry to position 0.
    let moved = chain
        .move_to_position("password_based:postgresql", 0)
        .expect("move to position 0 succeeds");
    let moved_ids: Vec<String> = moved.into_iter().map(|e| e.id).collect();
    assert_eq!(
        moved_ids,
        vec![
            "password_based:postgresql",
            "password_based:built_in_database",
            "password_based:mysql",
        ]
    );

    // Moving to the current position is a deterministic no-op.
    let noop = chain
        .move_to_position("password_based:built_in_database", 1)
        .expect("no-op move succeeds");
    let noop_ids: Vec<String> = noop.into_iter().map(|e| e.id).collect();
    assert_eq!(noop_ids, moved_ids);

    // Out-of-range position fails without changing order.
    let out_of_range = chain.move_to_position("password_based:mysql", 3);
    assert!(
        matches!(out_of_range, Err(ChainMoveError::OutOfRange(_))),
        "out-of-range move must fail, got {out_of_range:?}"
    );

    // Unknown id fails without changing order.
    let not_found = chain.move_to_position("password_based:unknown", 0);
    assert_eq!(not_found, Err(ChainMoveError::NotFound));

    let final_ids: Vec<String> = chain.list().into_iter().map(|e| e.id).collect();
    assert_eq!(final_ids, moved_ids);
}

#[test]
fn tr_052_chain_sorted_order_across_insert_and_remove() {
    let chain = AuthnChain::new();
    chain
        .insert(chain_entry(
            "password_based:built_in_database",
            "built_in_database",
        ))
        .expect("insert built_in_database");
    chain
        .insert(chain_entry("password_based:mysql", "mysql"))
        .expect("insert mysql");
    chain
        .insert(chain_entry("password_based:postgresql", "postgresql"))
        .expect("insert postgresql");

    assert_eq!(
        chain.get("password_based:mysql").map(|e| e.id),
        Some("password_based:mysql".to_string())
    );
    assert_eq!(chain.get("password_based:missing"), None);

    // Remove the middle entry and verify order and lookup.
    let removed = chain
        .remove("password_based:mysql")
        .expect("remove middle entry");
    assert_eq!(removed.id, "password_based:mysql");
    assert_eq!(chain.get("password_based:mysql"), None);
    let after_remove: Vec<String> = chain.list().into_iter().map(|e| e.id).collect();
    assert_eq!(
        after_remove,
        vec![
            "password_based:built_in_database",
            "password_based:postgresql",
        ]
    );

    // Insert another entry and verify it appends in order.
    chain
        .insert(chain_entry("password_based:redis", "redis"))
        .expect("insert redis");
    let after_insert: Vec<String> = chain.list().into_iter().map(|e| e.id).collect();
    assert_eq!(
        after_insert,
        vec![
            "password_based:built_in_database",
            "password_based:postgresql",
            "password_based:redis",
        ]
    );

    // Remove down to the last entry, then verify last-entry deletion is refused.
    chain
        .remove("password_based:built_in_database")
        .expect("remove built_in_database");
    chain
        .remove("password_based:postgresql")
        .expect("remove postgresql");
    let last_err = chain.remove("password_based:redis");
    assert!(
        matches!(last_err, Err(ChainRemoveError::Last(_))),
        "deleting last entry must be refused, got {last_err:?}"
    );
    assert_eq!(
        chain.remove("password_based:unknown"),
        Err(ChainRemoveError::NotFound)
    );
    let remaining: Vec<String> = chain.list().into_iter().map(|e| e.id).collect();
    assert_eq!(remaining, vec!["password_based:redis"]);
}

#[tokio::test]
async fn tr_052_authorizer_abstain_and_chain_continuation() {
    let auth = MemoryAuth::new();
    let registry = Arc::new(AuthzSourceRegistry::new());
    auth.set_authz_sources(Arc::clone(&registry));

    let settings = Arc::new(AuthzSettingsStore::from_conf(&AuthzSettingsConf {
        no_match: "allow".to_string(),
        ..AuthzSettingsConf::default()
    }));
    auth.set_authz_settings(Arc::clone(&settings));

    auth.add_rule(AclRule::new(
        "client-1",
        AclAction::Publish,
        "sensors/#",
        true,
    ))
    .expect("add built-in rule");

    let matched_topic = Topic::new("sensors/temp").expect("valid topic");
    let unmatched_topic = Topic::new("other/topic").expect("valid topic");

    // Unmatched topic abstains in built_in_database and continues to no_match=allow.
    let allow_fallback = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authorize_publish("client-1", &unmatched_topic),
    )
    .await
    .expect("authorize_publish completes");
    assert!(
        matches!(allow_fallback, Ok(())),
        "abstain must continue to no_match=allow, got {allow_fallback:?}"
    );

    // Flipping no_match to deny causes abstain to fall through to deny.
    settings
        .replace(AuthzSettingsConf {
            no_match: "deny".to_string(),
            ..AuthzSettingsConf::default()
        })
        .expect("update no_match to deny");
    let deny_fallback = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authorize_publish("client-1", &unmatched_topic),
    )
    .await
    .expect("authorize_publish completes");
    assert!(
        matches!(deny_fallback, Err(AuthError::PublishDenied(_))),
        "abstain must continue to no_match=deny, got {deny_fallback:?}"
    );

    // Adding a subsequent enabled source evaluates it only when built_in_database abstains.
    settings
        .replace(AuthzSettingsConf {
            no_match: "allow".to_string(),
            ..AuthzSettingsConf::default()
        })
        .expect("restore no_match to allow");
    registry
        .insert(AuthzSourceEntry {
            source_type: "http".to_string(),
            enable: true,
            config: serde_json::Value::Null,
        })
        .expect("insert subsequent http source");

    let matched = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authorize_publish("client-1", &matched_topic),
    )
    .await
    .expect("authorize_publish completes");
    assert!(
        matches!(matched, Ok(())),
        "matched built-in rule must allow before subsequent source, got {matched:?}"
    );

    let continued = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authorize_publish("client-1", &unmatched_topic),
    )
    .await
    .expect("authorize_publish completes");
    assert!(
        matches!(continued, Err(AuthError::PublishDenied(_))),
        "abstain must continue to subsequent source in chain, got {continued:?}"
    );
}
