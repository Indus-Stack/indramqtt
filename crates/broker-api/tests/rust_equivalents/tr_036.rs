use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Bounded capacity for the standalone rule engine in API tests.
const TEST_RULE_ENGINE_CAPACITY: usize = 16;

/// Loopback HTTP timeout plus test runner margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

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

/// Prove that creating a rule rejects a null id and accepts a string or omitted id.
#[tokio::test]
async fn tr_036_create_rule_with_null_id() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let null_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": null,
            "sql": "SELECT * FROM \"sensors/+\"",
        }))
        .send()
        .await
        .expect("send POST /api/v5/rules with null id");
    assert_eq!(null_res.status(), StatusCode::BAD_REQUEST);
    let null_body: Value = null_res.json().await.expect("parse null id error");
    assert_eq!(null_body["code"], json!("BAD_REQUEST"));

    let str_null_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "null",
            "sql": "SELECT * FROM \"sensors/+\"",
        }))
        .send()
        .await
        .expect("send POST /api/v5/rules with string null id");
    assert_eq!(str_null_res.status(), StatusCode::CREATED);
    let str_null_body: Value = str_null_res.json().await.expect("parse string null id");
    assert_eq!(str_null_body["id"], json!("null"));

    let omitted_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "sql": "SELECT * FROM \"sensors/+\"",
        }))
        .send()
        .await
        .expect("send POST /api/v5/rules with omitted id");
    assert_eq!(omitted_res.status(), StatusCode::CREATED);
    let omitted_body: Value = omitted_res.json().await.expect("parse omitted id");
    let generated_id = omitted_body["id"]
        .as_str()
        .expect("generated id is a string");
    assert!(!generated_id.is_empty());
    assert_ne!(generated_id, "null");
}

/// Prove that rule simulation rejects a non-JSON request body with 400.
#[tokio::test]
async fn tr_036_rule_test_with_non_json_body() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let res = client
        .post(format!("{base_url}/api/v5/rule_test"))
        .bearer_auth(&token)
        .header("content-type", "text/plain")
        .body("not valid json")
        .send()
        .await
        .expect("send POST /api/v5/rule_test with non-JSON body");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("parse error response");
    assert_eq!(body["code"], json!("BAD_REQUEST"));
}

/// Prove that listing rules with `enable=false` returns only disabled rules.
#[tokio::test]
async fn tr_036_list_rules_filtered_by_enable() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let enabled_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "rule-enabled",
            "sql": "SELECT * FROM \"a/+\"",
            "enable": true,
        }))
        .send()
        .await
        .expect("create enabled rule");
    assert_eq!(enabled_res.status(), StatusCode::CREATED);

    let disabled_res = client
        .post(format!("{base_url}/api/v5/rules"))
        .bearer_auth(&token)
        .json(&json!({
            "id": "rule-disabled",
            "sql": "SELECT * FROM \"b/+\"",
            "enable": false,
        }))
        .send()
        .await
        .expect("create disabled rule");
    assert_eq!(disabled_res.status(), StatusCode::CREATED);

    let list_disabled = client
        .get(format!("{base_url}/api/v5/rules?enable=false"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list disabled rules");
    assert_eq!(list_disabled.status(), StatusCode::OK);
    let disabled_body: Value = list_disabled.json().await.expect("parse disabled list");
    assert_eq!(disabled_body["meta"]["count"], json!(1));
    let disabled_rows = disabled_body["data"]
        .as_array()
        .expect("disabled data is array");
    assert_eq!(disabled_rows.len(), 1);
    assert_eq!(disabled_rows[0]["id"], json!("rule-disabled"));
    assert_eq!(disabled_rows[0]["enable"], json!(false));

    let list_enabled = client
        .get(format!("{base_url}/api/v5/rules?enable=true"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("list enabled rules");
    assert_eq!(list_enabled.status(), StatusCode::OK);
    let enabled_body: Value = list_enabled.json().await.expect("parse enabled list");
    assert_eq!(enabled_body["meta"]["count"], json!(1));
    let enabled_rows = enabled_body["data"]
        .as_array()
        .expect("enabled data is array");
    assert_eq!(enabled_rows.len(), 1);
    assert_eq!(enabled_rows[0]["id"], json!("rule-enabled"));
    assert_eq!(enabled_rows[0]["enable"], json!(true));
}
