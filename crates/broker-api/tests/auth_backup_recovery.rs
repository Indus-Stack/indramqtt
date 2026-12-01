//! Integration tests for authentication token, backup restore, and boot recovery in broker-api.
//!
//! Verifies that poisoned locks recover when accessed through HTTP API routes
//! or store operations, corrupt registry files fall back cleanly, boot helpers handle
//! errors and thread panics safely, and archive validation rejects missing META.json.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broker_api::admin_users::AdminRole;
use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::v5::auth::ScramChallengeState;
use broker_api::ApiState;
use serde_json::json;

#[derive(Clone, Debug)]
struct CapturedLog {
    level: tracing::Level,
    lock: Option<String>,
    message: String,
    raw: String,
}

struct TestLogVisitor {
    lock: Option<String>,
    message: String,
    raw: String,
}

impl tracing::field::Visit for TestLogVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        let _ = write!(self.raw, " {}={value:?}", field.name());
        let val_str = format!("{value:?}");
        if field.name() == "lock" {
            self.lock = Some(val_str.trim_matches('"').to_string());
        } else if field.name() == "message" {
            self.message = val_str.trim_matches('"').to_string();
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write;
        let _ = write!(self.raw, " {}={value}", field.name());
        if field.name() == "lock" {
            self.lock = Some(value.to_string());
        } else if field.name() == "message" {
            self.message = value.to_string();
        }
    }
}

struct TestSubscriber {
    logs: Mutex<Vec<CapturedLog>>,
}

impl TestSubscriber {
    fn new() -> Self {
        Self {
            logs: Mutex::new(Vec::new()),
        }
    }

    fn has_recovery_warn(&self, lock_name: &str) -> bool {
        let logs = self.logs.lock().expect("lock logs mutex");
        logs.iter().any(|entry| {
            entry.level == tracing::Level::WARN
                && entry.lock.as_deref() == Some(lock_name)
                && (entry.message == "auth lock was poisoned; recovering the guard"
                    || entry
                        .raw
                        .contains("auth lock was poisoned; recovering the guard"))
        })
    }
}

impl tracing::Subscriber for TestSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn register_callsite(
        &self,
        _meta: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = TestLogVisitor {
            lock: None,
            message: String::new(),
            raw: String::new(),
        };
        event.record(&mut visitor);
        let metadata = event.metadata();
        let entry = CapturedLog {
            level: *metadata.level(),
            lock: visitor.lock,
            message: visitor.message,
            raw: visitor.raw,
        };
        if let Ok(mut logs) = self.logs.lock() {
            logs.push(entry);
        }
    }

    fn enter(&self, _id: &tracing::span::Id) {}

    fn exit(&self, _id: &tracing::span::Id) {}
}

static TEST_SUBSCRIBER: OnceLock<Arc<TestSubscriber>> = OnceLock::new();

fn init_test_subscriber() -> Arc<TestSubscriber> {
    let sub = TEST_SUBSCRIBER.get_or_init(|| {
        let subscriber = Arc::new(TestSubscriber::new());
        let _ = tracing::subscriber::set_global_default(subscriber.clone());
        subscriber
    });
    tracing::callsite::rebuild_interest_cache();
    sub.clone()
}

async fn start_server() -> (String, String, ApiState, Arc<TestSubscriber>) {
    let subscriber = init_test_subscriber();
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);

    let mut admin_new = NewApiKey::new("test-admin");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");

    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });

    (
        format!("http://127.0.0.1:{port}"),
        admin_secret,
        state,
        subscriber,
    )
}

#[tokio::test]
async fn test_login_and_logout_recover_when_tokens_lock_poisoned() {
    let (base, _admin_secret, state, subscriber) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    state
        .admin_users
        .create("test_admin", "AdminPass123!", AdminRole::Administrator, "")
        .expect("create admin user");

    let poison_thread = std::thread::spawn({
        let tokens = Arc::clone(&state.tokens);
        move || tokens.poison_tokens_for_test()
    });
    let poison_res = poison_thread.join();
    assert!(
        poison_res.is_err(),
        "poison thread must panic holding poison_tokens_for_test"
    );

    // POST /api/v5/login recovers the tokens lock guard and returns 200 OK with token
    let login_resp = client
        .post(format!("{base}/api/v5/login"))
        .json(&json!({
            "username": "test_admin",
            "password": "AdminPass123!"
        }))
        .send()
        .await
        .expect("send login request");
    assert_eq!(login_resp.status(), reqwest::StatusCode::OK);
    let login_body: serde_json::Value = login_resp.json().await.expect("parse login body");
    let token = login_body["token"]
        .as_str()
        .expect("valid token in login response")
        .to_string();
    assert!(!token.is_empty());

    // Token lookup recovers tokens lock and succeeds on authenticated endpoint
    let users_resp = client
        .get(format!("{base}/api/v5/users"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send users request");
    assert_eq!(users_resp.status(), reqwest::StatusCode::OK);

    // POST /api/v5/logout recovers tokens lock and returns 204 No Content with empty body
    let logout_resp = client
        .post(format!("{base}/api/v5/logout"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send logout request");
    assert_eq!(logout_resp.status(), reqwest::StatusCode::NO_CONTENT);
    let logout_bytes = logout_resp.bytes().await.expect("read logout bytes");
    assert!(logout_bytes.is_empty(), "logout body must be empty");

    // Revoked token no longer authorizes requests
    let retry_resp = client
        .get(format!("{base}/api/v5/users"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send users request after logout");
    assert_eq!(retry_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    assert!(
        subscriber.has_recovery_warn("tokens lock"),
        "recovering tokens lock must emit warning log"
    );
}

#[tokio::test]
async fn test_delete_user_recovers_when_tokens_lock_poisoned() {
    let (base, admin_secret, state, subscriber) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    state
        .admin_users
        .create("targetuser", "TargetPass123!", AdminRole::Administrator, "")
        .expect("create administrator user");

    let login_resp = client
        .post(format!("{base}/api/v5/login"))
        .json(&json!({
            "username": "targetuser",
            "password": "TargetPass123!"
        }))
        .send()
        .await
        .expect("send target user login");
    assert_eq!(login_resp.status(), reqwest::StatusCode::OK);
    let target_token = login_resp.json::<serde_json::Value>().await.expect("json")["token"]
        .as_str()
        .expect("target token")
        .to_string();

    // Verify target token works
    let user_resp = client
        .get(format!("{base}/api/v5/users"))
        .bearer_auth(&target_token)
        .send()
        .await
        .expect("send user call");
    assert_eq!(user_resp.status(), reqwest::StatusCode::OK);

    // Poison tokens lock
    let poison_thread = std::thread::spawn({
        let tokens = Arc::clone(&state.tokens);
        move || tokens.poison_tokens_for_test()
    });
    assert!(poison_thread.join().is_err());

    // DELETE /api/v5/users/{username} recovers guard, revokes user token, returns 204 No Content
    let del_resp = client
        .delete(format!("{base}/api/v5/users/targetuser"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send delete user");
    assert_eq!(del_resp.status(), reqwest::StatusCode::NO_CONTENT);
    let del_bytes = del_resp.bytes().await.expect("read delete bytes");
    assert!(del_bytes.is_empty(), "delete user body must be empty");

    // Deleted user's token is revoked and fails with 401
    let revoked_resp = client
        .get(format!("{base}/api/v5/users"))
        .bearer_auth(&target_token)
        .send()
        .await
        .expect("send revoked user call");
    assert_eq!(revoked_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    assert!(
        subscriber.has_recovery_warn("tokens lock"),
        "recovering tokens lock must emit warning log"
    );
}

#[tokio::test]
async fn test_scram_challenges_recover_when_lock_poisoned() {
    let (_base, _admin_secret, state, subscriber) = start_server().await;

    let poison_thread = std::thread::spawn({
        let tokens = Arc::clone(&state.tokens);
        move || tokens.poison_challenges_for_test()
    });
    assert!(poison_thread.join().is_err());

    let inserted = state.tokens.insert_challenge(
        "challenge-key-1".to_string(),
        ScramChallengeState::for_test("admin"),
    );
    assert!(inserted, "insert_challenge recovers guard and succeeds");

    let taken = state.tokens.take_challenge("challenge-key-1");
    assert!(
        taken.is_some(),
        "take_challenge recovers guard and succeeds"
    );
    assert_eq!(taken.expect("challenge present").username, "admin");

    assert!(
        subscriber.has_recovery_warn("challenges lock"),
        "recovering challenges lock must emit warning log"
    );
}

#[tokio::test]
async fn test_load_defaults_registry_at_falls_back_on_corrupt_file() {
    let scratch_dir = std::env::temp_dir().join(format!(
        "test-corrupt-registry-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&scratch_dir).expect("create test scratch dir");
    let state_file = scratch_dir.join("state.toml");
    std::fs::write(&state_file, b"corrupt [[ toml file content").expect("write corrupt state file");

    let registry = broker_api::load_defaults_registry_at(&scratch_dir);
    assert!(registry.snapshot().connectors.connectors.is_empty());

    let _ = std::fs::remove_dir_all(&scratch_dir);
}

#[test]
fn test_connector_boot_runtime_and_scope_thread_join_helpers() {
    let runtime = broker_api::v5::rules::build_connector_boot_runtime_or_log();
    assert!(
        runtime.is_some(),
        "runtime build helper must return Some(runtime)"
    );
    std::thread::spawn(move || drop(runtime))
        .join()
        .expect("runtime drop joins");

    let mut executed = false;
    broker_api::v5::rules::run_connector_boot_scope(|| {
        executed = true;
        panic!("simulated boot worker panic");
    });
    assert!(executed, "scope runner must execute the worker closure");
}

#[tokio::test]
async fn test_import_backup_missing_meta_json_returns_400() {
    let (base, admin_secret, state, _subscriber) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    let backup_dir = state.config.dir().join("backup");
    std::fs::create_dir_all(&backup_dir).expect("create backup dir");
    let filename = "missing_meta.tar.gz";
    let file_path = backup_dir.join(filename);

    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    {
        let mut tar = tar::Builder::new(&mut enc);
        let data = b"{}";
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, "test_base/snapshot/auth.json", &data[..])
            .expect("tar append");
        tar.finish().expect("tar finish");
    }
    let gz_bytes = enc.finish().expect("gzip finish");
    std::fs::write(&file_path, gz_bytes).expect("write backup archive");

    let resp = client
        .post(format!("{base}/api/v5/data/import"))
        .bearer_auth(&admin_secret)
        .json(&json!({ "filename": filename }))
        .send()
        .await
        .expect("send import request");
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let err_body: serde_json::Value = resp.json().await.expect("json error response");
    assert_eq!(err_body["code"], json!("BAD_REQUEST"));
    assert_eq!(err_body["message"], json!("backup misses META.json"));
}

#[tokio::test]
async fn test_static_schema_and_backup_files_endpoints() {
    let (base, admin_secret, _state, _subscriber) = start_server().await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("client builds");

    // Verify GET /api/v5/schemas/{name} operates without panic
    let schema_resp = client
        .get(format!("{base}/api/v5/schemas/connectors"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send schema request");
    assert_eq!(schema_resp.status(), reqwest::StatusCode::OK);

    // Verify GET /api/v5/data/files operates without panic
    let files_resp = client
        .get(format!("{base}/api/v5/data/files"))
        .bearer_auth(&admin_secret)
        .send()
        .await
        .expect("send files request");
    assert_eq!(files_resp.status(), reqwest::StatusCode::OK);
}
