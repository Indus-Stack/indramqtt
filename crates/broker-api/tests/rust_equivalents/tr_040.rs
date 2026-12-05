use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::v5::trace::MAX_TRACES;
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Bounded capacity for the standalone rule engine in API tests.
const TEST_RULE_ENGINE_CAPACITY: usize = 16;

/// Loopback HTTP timeout plus test runner margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Bounded wait for a short trace window to advance from waiting to running.
const WINDOW_ADVANCE_WAIT: Duration = Duration::from_millis(3500);

/// Start the management API on a loopback socket.
///
/// Sets up `ApiState::standalone`, binds a loopback listener, and serves
/// requests with Axum. Returns the base URL and the state.
async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        TEST_RULE_ENGINE_CAPACITY,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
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

/// Mint an administrator API key for test requests.
///
/// Returns the secret key string for Bearer authentication.
fn mint_admin_key(state: &ApiState) -> String {
    let mut admin_new = NewApiKey::new("test-admin-key");
    admin_new.role = KeyRole::Administrator;
    let (_, admin_secret) = state.api_keys.create(admin_new).expect("mint admin key");
    admin_secret
}

/// Build an HTTP client with the standard loopback timeout.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("build reqwest client")
}

/// Prove that creating traces enforces `MAX_TRACES` and allows a new trace after deletion.
#[tokio::test]
async fn tr_040_trace_create_size_max() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    for i in 0..MAX_TRACES {
        let res = client
            .post(format!("{base_url}/api/v5/trace"))
            .bearer_auth(&token)
            .json(&json!({
                "name": format!("tr040-cap-{i}"),
                "type": "topic",
                "topic": format!("tr040/cap/{i}"),
            }))
            .send()
            .await
            .expect("send trace create within limit");
        assert_eq!(res.status(), StatusCode::OK, "create {i} must succeed");
    }

    let over_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr040-cap-extra",
            "type": "topic",
            "topic": "tr040/cap/extra",
        }))
        .send()
        .await
        .expect("send trace create past limit");
    assert_eq!(over_res.status(), StatusCode::BAD_REQUEST);
    let over_body: Value = over_res.json().await.expect("parse over-limit error");
    assert_eq!(over_body["code"], "INVALID_PARAMS");

    let del_res = client
        .delete(format!("{base_url}/api/v5/trace/tr040-cap-0"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send trace delete");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    let retry_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr040-cap-extra",
            "type": "topic",
            "topic": "tr040/cap/extra",
        }))
        .send()
        .await
        .expect("send trace create after delete");
    assert_eq!(retry_res.status(), StatusCode::OK);

    let list_res = client
        .get(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send trace list");
    assert_eq!(list_res.status(), StatusCode::OK);
    let list_body: Value = list_res.json().await.expect("parse trace list");
    assert_eq!(
        list_body.as_array().expect("list is array").len(),
        MAX_TRACES
    );
}

/// Prove that invalid trace create requests are rejected without storing any session.
#[tokio::test]
async fn tr_040_trace_create_failed() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let invalid_bodies = [
        json!({"name": "tr040-bad", "unknown": 12}),
        json!({"name": "tr040-bad", "type": "topic", "topic": "#/#//"}),
        json!({"name": "/tr040-bad", "type": "clientid", "clientid": "t"}),
        json!({"name": "tr040-bad", "type": "ip_address", "ip_address": "test-name"}),
    ];

    for body in invalid_bodies {
        let res = client
            .post(format!("{base_url}/api/v5/trace"))
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .expect("send invalid trace create");
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "invalid body {body} must return 400"
        );
        let err: Value = res.json().await.expect("parse error body");
        assert_eq!(err["code"], "INVALID_PARAMS");
    }

    let list_res = client
        .get(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send trace list");
    assert_eq!(list_res.status(), StatusCode::OK);
    let list_body: Value = list_res.json().await.expect("parse trace list");
    assert_eq!(list_body, json!([]));
}

/// Prove that extra filter fields on trace creation are ignored for the selected type.
#[tokio::test]
async fn tr_040_trace_create_with_extra_fields() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let create_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr040-extra",
            "type": "topic",
            "topic": "/x/y/z",
            "clientid": "dev001",
            "ip_address": "127.0.0.1",
        }))
        .send()
        .await
        .expect("send trace create with extra fields");
    assert_eq!(create_res.status(), StatusCode::OK);

    let list_res = client
        .get(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send trace list");
    assert_eq!(list_res.status(), StatusCode::OK);
    let items: Value = list_res.json().await.expect("parse trace list");
    let arr = items.as_array().expect("list is array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["name"], "tr040-extra");
    assert_eq!(arr[0]["type"], "topic");
    assert_eq!(arr[0]["topic"], "/x/y/z");
    assert!(arr[0].get("clientid").is_none());
    assert!(arr[0].get("ip_address").is_none());
}

/// Prove that an uncaptured trace reports zero bytes before and after stopping.
#[tokio::test]
async fn tr_040_empty_trace_log_file() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let create_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr040-empty",
            "type": "clientid",
            "clientid": "tr040-no-such-client",
        }))
        .send()
        .await
        .expect("send trace create");
    assert_eq!(create_res.status(), StatusCode::OK);

    let detail_before = client
        .get(format!("{base_url}/api/v5/trace/tr040-empty/log_detail"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send log_detail before stop");
    assert_eq!(detail_before.status(), StatusCode::OK);
    let rows_before: Value = detail_before.json().await.expect("parse log_detail");
    assert_eq!(rows_before.as_array().expect("array").len(), 1);
    assert_eq!(rows_before[0]["size"], 0);

    let stop_res = client
        .put(format!("{base_url}/api/v5/trace/tr040-empty/stop"))
        .bearer_auth(&token)
        .json(&json!(null))
        .send()
        .await
        .expect("send trace stop");
    assert_eq!(stop_res.status(), StatusCode::OK);
    let stop_body: Value = stop_res.json().await.expect("parse stop response");
    assert_eq!(stop_body["status"], "stopped");

    let detail_after = client
        .get(format!("{base_url}/api/v5/trace/tr040-empty/log_detail"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send log_detail after stop");
    assert_eq!(detail_after.status(), StatusCode::OK);
    let rows_after: Value = detail_after.json().await.expect("parse log_detail");
    assert_eq!(rows_after.as_array().expect("array").len(), 1);
    assert_eq!(rows_after[0]["size"], 0);

    let del_res = client
        .delete(format!("{base_url}/api/v5/trace/tr040-empty"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send trace delete");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
}

/// Prove that trace status reflects start/end time windows and rejects already-ended traces.
#[tokio::test]
async fn tr_040_trace_load_state() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_secs();

    let running_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr040-running",
            "type": "topic",
            "topic": "/x/y/1",
            "start_at": now.saturating_sub(1),
            "end_at": now + 2,
        }))
        .send()
        .await
        .expect("send running trace create");
    assert_eq!(running_res.status(), StatusCode::OK);

    let waiting_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr040-waiting",
            "type": "topic",
            "topic": "/x/y/2",
            "start_at": now + 3,
            "end_at": now + 20,
        }))
        .send()
        .await
        .expect("send waiting trace create");
    assert_eq!(waiting_res.status(), StatusCode::OK);

    let finished_res = client
        .post(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .json(&json!({
            "name": "tr040-finished",
            "type": "topic",
            "topic": "/x/y/3",
            "start_at": now.saturating_sub(5),
            "end_at": now,
        }))
        .send()
        .await
        .expect("send finished trace create");
    assert_eq!(finished_res.status(), StatusCode::BAD_REQUEST);
    let finished_err: Value = finished_res.json().await.expect("parse finished error");
    assert_eq!(finished_err["code"], "INVALID_PARAMS");

    let list_before: Value = client
        .get(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send trace list before")
        .json()
        .await
        .expect("parse trace list before");
    let rows_before = list_before.as_array().expect("list is array");
    assert_eq!(rows_before.len(), 2);
    let running_before = rows_before
        .iter()
        .find(|r| r["name"] == "tr040-running")
        .expect("running trace present");
    let waiting_before = rows_before
        .iter()
        .find(|r| r["name"] == "tr040-waiting")
        .expect("waiting trace present");
    assert_eq!(running_before["status"], "running");
    assert_eq!(waiting_before["status"], "waiting");

    tokio::time::sleep(WINDOW_ADVANCE_WAIT).await;

    let list_after: Value = client
        .get(format!("{base_url}/api/v5/trace"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send trace list after")
        .json()
        .await
        .expect("parse trace list after");
    let rows_after = list_after.as_array().expect("list is array");
    assert_eq!(rows_after.len(), 2);
    let running_after = rows_after
        .iter()
        .find(|r| r["name"] == "tr040-running")
        .expect("running trace present");
    let waiting_after = rows_after
        .iter()
        .find(|r| r["name"] == "tr040-waiting")
        .expect("waiting trace present");
    assert_eq!(running_after["status"], "stopped");
    assert_eq!(waiting_after["status"], "running");
}
