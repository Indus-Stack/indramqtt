//! HTTP API tests for wildcard topic filtering and filtered pagination on
//! `GET /api/v1/mqtt/retainer/messages`.
//!
//! Every request goes through a real socket: login, password rotation,
//! publish and the retainer list are all driven over HTTP against the
//! mounted axum router. No store is touched directly.

use std::sync::Arc;
use std::time::Duration;

use broker_api::ApiState;
use broker_rules::{BackpressurePolicy, RuleEngine};
use reqwest::StatusCode;
use serde_json::json;

/// Five seconds covers loopback latency plus test runner margin.
const HTTP_TIMEOUT_SECS: u64 = 5;

/// Start the management API on a loopback socket and return its base URL.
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

/// Build an HTTP client with the bounded loopback timeout.
fn test_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
        .build()
        .expect("build client")
}

/// First-boot login as `admin` / `public`, rotate the password, then log in
/// again with the rotated password. Returns a fully-privileged bearer token.
async fn admin_token(client: &reqwest::Client, base: &str) -> String {
    // First-boot login returns a token with must_change_password == true.
    let res = client
        .post(format!("{base}/api/v1/login"))
        .json(&json!({"username": "admin", "password": "public"}))
        .send()
        .await
        .expect("send first-boot login");
    assert_eq!(res.status(), StatusCode::OK, "first-boot login");
    let body: serde_json::Value = res.json().await.expect("parse first-boot login");
    assert_eq!(
        body["must_change_password"],
        json!(true),
        "first-boot token"
    );
    let fresh = body["token"]
        .as_str()
        .expect("first-boot token")
        .to_string();

    // Rotate the default password so the token opens the API.
    let res = client
        .put(format!("{base}/api/v1/users/admin/change_pwd"))
        .bearer_auth(&fresh)
        .json(&json!({"old_pwd": "public", "new_pwd": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("send password change");
    assert_eq!(
        res.status(),
        StatusCode::NO_CONTENT,
        "password change must be accepted"
    );

    // Log in again with the rotated password.
    let res = client
        .post(format!("{base}/api/v1/login"))
        .json(&json!({"username": "admin", "password": "Adm1n-test-pass!"}))
        .send()
        .await
        .expect("send rotated login");
    assert_eq!(res.status(), StatusCode::OK, "rotated login");
    let body: serde_json::Value = res.json().await.expect("parse rotated login");
    assert_eq!(
        body["must_change_password"],
        json!(false),
        "rotated token must be fully privileged"
    );
    body["token"].as_str().expect("rotated token").to_string()
}

/// Publish one retained message through `POST /api/v1/publish`.
async fn publish_retained(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    topic: &str,
    payload: &str,
) {
    let res = client
        .post(format!("{base}/api/v1/publish"))
        .bearer_auth(token)
        .json(&json!({
            "topic": topic,
            "payload": payload,
            "qos": 1,
            "retain": true,
        }))
        .send()
        .await
        .expect("send publish");
    assert!(
        res.status() == StatusCode::OK || res.status() == StatusCode::ACCEPTED,
        "publish to {topic} failed: {}",
        res.status()
    );
}

/// Seed 2 `alerts/d1..d2`, 9 `telemetry/s1..s9` and one `room 1` retained
/// message. The `room 1` message is what `?topic=room+1` decodes to.
async fn seed_retained(client: &reqwest::Client, base: &str, token: &str) {
    for i in 1..=9 {
        publish_retained(
            client,
            base,
            token,
            &format!("telemetry/s{i}"),
            &format!("payload-s{i}"),
        )
        .await;
    }
    for i in 1..=2 {
        publish_retained(
            client,
            base,
            token,
            &format!("alerts/d{i}"),
            &format!("payload-d{i}"),
        )
        .await;
    }
    publish_retained(client, base, token, "room 1", "payload-room-1").await;
}

/// Fetch one page of the retainer list and return `(status, body)`.
/// `extra_query` is appended verbatim after `?page=&limit=`, so the caller
/// controls the exact query bytes (including `%XX` and `+` encoding).
async fn get_page(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    page: u64,
    limit: u64,
    extra_query: &str,
) -> (StatusCode, serde_json::Value) {
    let mut url = format!("{base}/api/v1/mqtt/retainer/messages?page={page}&limit={limit}");
    if !extra_query.is_empty() {
        url.push_str(extra_query);
    }
    let res = client
        .get(url)
        .bearer_auth(token)
        .send()
        .await
        .expect("send retainer list request");
    let status = res.status();
    let body: serde_json::Value = res.json().await.expect("parse retainer list body");
    (status, body)
}

/// Collect the `topic` field of every row in `data`, in array order.
fn topics_of(body: &serde_json::Value) -> Vec<String> {
    body["data"]
        .as_array()
        .expect("data is an array")
        .iter()
        .map(|row| {
            row["topic"]
                .as_str()
                .expect("topic is a string")
                .to_string()
        })
        .collect()
}

#[tokio::test]
async fn single_level_wildcard_pages_before_pagination() {
    let (base, _state) = start_server().await;
    let client = test_client();
    let token = admin_token(&client, &base).await;
    seed_retained(&client, &base, &token).await;

    // Page 1: s1..s5, count 9, more follows.
    let (status, body) = get_page(&client, &base, &token, 1, 5, "&topic=telemetry%2F%2B").await;
    assert_eq!(status, StatusCode::OK, "telemetry/+ page 1");
    assert_eq!(body["meta"]["count"], json!(9), "telemetry/+ page 1 count");
    assert_eq!(
        body["meta"]["hasnext"],
        json!(true),
        "telemetry/+ page 1 hasnext"
    );
    assert_eq!(
        topics_of(&body),
        vec![
            "telemetry/s1",
            "telemetry/s2",
            "telemetry/s3",
            "telemetry/s4",
            "telemetry/s5",
        ],
        "telemetry/+ page 1 topics"
    );

    // Page 2: s6..s9, count 9, no more follows.
    let (status, body) = get_page(&client, &base, &token, 2, 5, "&topic=telemetry%2F%2B").await;
    assert_eq!(status, StatusCode::OK, "telemetry/+ page 2");
    assert_eq!(body["meta"]["count"], json!(9), "telemetry/+ page 2 count");
    assert_eq!(
        body["meta"]["hasnext"],
        json!(false),
        "telemetry/+ page 2 hasnext"
    );
    assert_eq!(
        topics_of(&body),
        vec![
            "telemetry/s6",
            "telemetry/s7",
            "telemetry/s8",
            "telemetry/s9"
        ],
        "telemetry/+ page 2 topics"
    );
}

#[tokio::test]
async fn multi_level_wildcard_exact_and_space_filtering() {
    let (base, _state) = start_server().await;
    let client = test_client();
    let token = admin_token(&client, &base).await;
    seed_retained(&client, &base, &token).await;

    // Multi-level wildcard: alerts/d1 and alerts/d2.
    let (status, body) = get_page(&client, &base, &token, 1, 100, "&topic=alerts%2F%23").await;
    assert_eq!(status, StatusCode::OK, "alerts/#");
    assert_eq!(body["meta"]["count"], json!(2), "alerts/# count");
    assert_eq!(body["meta"]["hasnext"], json!(false), "alerts/# hasnext");
    assert_eq!(
        topics_of(&body),
        vec!["alerts/d1", "alerts/d2"],
        "alerts/# topics"
    );

    // Exact match.
    let (status, body) = get_page(&client, &base, &token, 1, 100, "&topic=telemetry/s3").await;
    assert_eq!(status, StatusCode::OK, "telemetry/s3");
    assert_eq!(body["meta"]["count"], json!(1), "telemetry/s3 count");
    assert_eq!(
        body["meta"]["hasnext"],
        json!(false),
        "telemetry/s3 hasnext"
    );
    assert_eq!(
        topics_of(&body),
        vec!["telemetry/s3"],
        "telemetry/s3 topics"
    );

    // Form-decoded space: ?topic=room+1 decodes to "room 1".
    let (status, body) = get_page(&client, &base, &token, 1, 100, "&topic=room+1").await;
    assert_eq!(status, StatusCode::OK, "room+1");
    assert_eq!(body["meta"]["count"], json!(1), "room+1 count");
    assert_eq!(body["meta"]["hasnext"], json!(false), "room+1 hasnext");
    assert_eq!(topics_of(&body), vec!["room 1"], "room+1 topics");
}

#[tokio::test]
async fn omitted_empty_and_bare_topic_list_all() {
    let (base, _state) = start_server().await;
    let client = test_client();
    let token = admin_token(&client, &base).await;
    seed_retained(&client, &base, &token).await;

    let all_topics = [
        "alerts/d1",
        "alerts/d2",
        "room 1",
        "telemetry/s1",
        "telemetry/s2",
        "telemetry/s3",
        "telemetry/s4",
        "telemetry/s5",
        "telemetry/s6",
        "telemetry/s7",
        "telemetry/s8",
        "telemetry/s9",
    ];

    // Omitted topic matches all retained messages.
    let (status, body) = get_page(&client, &base, &token, 1, 100, "").await;
    assert_eq!(status, StatusCode::OK, "omitted topic");
    assert_eq!(body["meta"]["count"], json!(12), "omitted topic count");
    assert_eq!(
        body["meta"]["hasnext"],
        json!(false),
        "omitted topic hasnext"
    );
    assert_eq!(
        topics_of(&body).as_slice(),
        all_topics,
        "omitted topic topics"
    );

    // Empty topic= matches all retained messages.
    let (status, body) = get_page(&client, &base, &token, 1, 100, "&topic=").await;
    assert_eq!(status, StatusCode::OK, "empty topic");
    assert_eq!(body["meta"]["count"], json!(12), "empty topic count");
    assert_eq!(
        topics_of(&body).as_slice(),
        all_topics,
        "empty topic topics"
    );

    // Bare ?topic matches all retained messages.
    let (status, body) = get_page(&client, &base, &token, 1, 100, "&topic").await;
    assert_eq!(status, StatusCode::OK, "bare topic");
    assert_eq!(body["meta"]["count"], json!(12), "bare topic count");
    assert_eq!(topics_of(&body).as_slice(), all_topics, "bare topic topics");
}

#[tokio::test]
async fn invalid_topic_filters_return_400() {
    let (base, _state) = start_server().await;
    let client = test_client();
    let token = admin_token(&client, &base).await;
    seed_retained(&client, &base, &token).await;

    for extra in ["&topic=a%2F%23%2Fb", "&topic=a%2B/b", "&topic=%23a"] {
        let (status, body) = get_page(&client, &base, &token, 1, 100, extra).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "invalid filter {extra} status"
        );
        assert_eq!(
            body["code"],
            json!("BAD_REQUEST"),
            "invalid filter {extra} code"
        );
    }
}

#[tokio::test]
async fn duplicate_keys_and_bad_escapes_return_400() {
    let (base, _state) = start_server().await;
    let client = test_client();
    let token = admin_token(&client, &base).await;
    seed_retained(&client, &base, &token).await;

    for extra in [
        "&topic=a&topic=b",
        "&topic&topic=a",
        "&topic=%ZZ",
        "&topic=%FF",
    ] {
        let (status, body) = get_page(&client, &base, &token, 1, 100, extra).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "bad query {extra} status");
        assert_eq!(body["code"], json!("BAD_REQUEST"), "bad query {extra} code");
    }
}
