use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use broker_protocol::{QoS, Topic};
use broker_session::InflightMessage;
use bytes::Bytes;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Bounded capacity for the standalone rule engine in API tests.
const TEST_RULE_ENGINE_CAPACITY: usize = 16;

/// Loopback HTTP timeout plus test runner margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum schema name length enforced by the schema registry.
const MAX_SCHEMA_NAME_LEN: usize = 256;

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

/// Prove that creating a schema rejects names longer than 256 characters with 400 BAD_REQUEST.
#[tokio::test]
async fn tr_037_schema_name_too_long() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let too_long_name = "a".repeat(MAX_SCHEMA_NAME_LEN + 1);
    let bad_res = client
        .post(format!("{base_url}/api/v1/schema_registry"))
        .bearer_auth(&token)
        .json(&json!({
            "name": too_long_name,
            "type": "json",
            "source": "{\"type\":\"object\"}"
        }))
        .send()
        .await
        .expect("send oversized schema create");

    assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);
    let bad_body: Value = bad_res.json().await.expect("parse error json");
    assert_eq!(bad_body["code"], "BAD_REQUEST");

    let max_name = "b".repeat(MAX_SCHEMA_NAME_LEN);
    let ok_res = client
        .post(format!("{base_url}/api/v1/schema_registry"))
        .bearer_auth(&token)
        .json(&json!({
            "name": max_name,
            "type": "json",
            "source": "{\"type\":\"object\"}"
        }))
        .send()
        .await
        .expect("send max-length schema create");

    assert_eq!(ok_res.status(), StatusCode::CREATED);
    let ok_body: Value = ok_res.json().await.expect("parse created json");
    assert_eq!(ok_body["name"], max_name);
}

/// Prove that querying inflight messages traverses paginated results with `position` and `limit`.
#[tokio::test]
async fn tr_037_session_inflight_query_pagination() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let client_id = "tr-037-inflight-client";
    state.sessions.get_or_create(client_id, true);
    let session = state.sessions.get(client_id).expect("known session");
    for pid in [101u16, 102, 103, 104] {
        assert!(session.track_inflight(InflightMessage {
            packet_id: pid,
            topic: Topic::new("tr037/inflight").expect("valid topic"),
            qos: QoS::AtLeastOnce,
            retain: false,
            payload: Bytes::from_static(b"msg"),
            enqueued_at: std::time::Instant::now(),
            publish_at_ms: None,
            message_expiry_interval: None,
            v5_props: broker_session::StoredV5Props::default(),
            from_rule: false,
        }));
    }

    let first_res = client
        .get(format!(
            "{base_url}/api/v1/clients/{client_id}/inflight_messages?position=none&limit=2"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send first inflight page");

    assert_eq!(first_res.status(), StatusCode::OK);
    let first_body: Value = first_res.json().await.expect("parse first page json");
    let first_data = first_body["data"].as_array().expect("first data array");
    assert_eq!(first_data.len(), 2);
    assert_eq!(first_data[0]["msgid"], "101");
    assert_eq!(first_data[1]["msgid"], "102");
    assert_eq!(first_body["meta"]["count"], 4);
    assert_eq!(first_body["meta"]["start"], "0");
    assert_eq!(first_body["meta"]["position"], "2");
    assert_eq!(first_body["meta"]["hasnext"], true);

    let second_res = client
        .get(format!(
            "{base_url}/api/v1/clients/{client_id}/inflight_messages?position=2&limit=2"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send second inflight page");

    assert_eq!(second_res.status(), StatusCode::OK);
    let second_body: Value = second_res.json().await.expect("parse second page json");
    let second_data = second_body["data"].as_array().expect("second data array");
    assert_eq!(second_data.len(), 2);
    assert_eq!(second_data[0]["msgid"], "103");
    assert_eq!(second_data[1]["msgid"], "104");
    assert_eq!(second_body["meta"]["count"], 4);
    assert_eq!(second_body["meta"]["start"], "2");
    assert_eq!(second_body["meta"]["position"], "end_of_data");
}
