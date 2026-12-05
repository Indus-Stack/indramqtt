use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

/// Start the management API on a loopback socket.
///
/// Sets up the server with `ApiState::standalone`, binds a loopback
/// listener, and serves requests with Axum. Returns the base URL and
/// the state.
async fn start_server() -> (String, ApiState) {
    let engine = std::sync::Arc::new(broker_rules::RuleEngine::new(
        16,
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

/// Create a viewer dashboard user and return a session token via login.
async fn create_viewer_and_login(
    state: &ApiState,
    base_url: &str,
    client: &reqwest::Client,
    username: &str,
) -> String {
    state
        .admin_users
        .create(
            username,
            "Viewer-pass-1!",
            broker_api::admin_users::AdminRole::Viewer,
            "",
        )
        .expect("create viewer user");

    let login_res = client
        .post(format!("{base_url}/api/v5/login"))
        .json(&json!({"username": username, "password": "Viewer-pass-1!"}))
        .send()
        .await
        .expect("send login");
    assert_eq!(login_res.status(), StatusCode::OK);
    let body: serde_json::Value = login_res.json().await.expect("parse login response");
    body["token"].as_str().expect("token present").to_string()
}

#[tokio::test]
async fn tr_027_viewer_cannot_reset_other_users_mfa() {
    // Behaviour 5: Reference behaviour prevents a viewer user without scope
    // mfa_management from resetting multi-factor authentication for another
    // user via DELETE /api/v5/users/{username}/mfa.
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Create two viewer users
    let viewer1_token = create_viewer_and_login(&state, &base_url, &client, "tr027-viewer1").await;
    let _viewer2_token = create_viewer_and_login(&state, &base_url, &client, "tr027-viewer2").await;

    // Enrol MFA for viewer1 using admin key
    let enrol_res = client
        .post(format!("{base_url}/api/v5/users/tr027-viewer1/mfa"))
        .bearer_auth(&admin_token)
        .json(&json!({"mechanism": "totp"}))
        .send()
        .await
        .expect("send enrol mfa");
    assert_eq!(enrol_res.status(), StatusCode::NO_CONTENT);

    // Viewer1 tries to disable MFA for viewer2 (different user, no mfa_management scope)
    let disable_res = client
        .delete(format!("{base_url}/api/v5/users/tr027-viewer2/mfa"))
        .bearer_auth(&viewer1_token)
        .send()
        .await
        .expect("send disable mfa");
    assert_eq!(disable_res.status(), StatusCode::FORBIDDEN);
    let err_body: serde_json::Value = disable_res.json().await.expect("parse error");
    assert_eq!(err_body["code"], "FORBIDDEN");
}

#[tokio::test]
async fn tr_027_delete_delayed_message_unreachable_node() {
    // Behaviour 6: Deleting a delayed message on an unreachable node via
    // DELETE /api/v5/mqtt/delayed/messages/{node}/{msgid} returns HTTP status
    // 400 with error code INVALID_NODE.
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Enable delayed messages and schedule one
    let config_res = client
        .put(format!("{base_url}/api/v5/mqtt/delayed"))
        .bearer_auth(&admin_token)
        .json(&json!({"enable": true, "max_delayed_messages": 100}))
        .send()
        .await
        .expect("send config");
    assert_eq!(config_res.status(), StatusCode::OK);

    // Schedule a delayed message via the internal scheduler
    let scheduler = std::sync::Arc::clone(&state.delayed);
    let now = broker_api::v5::retainer::now_ms();
    let entry = broker_delayed::DelayedEntry {
        id: scheduler.next_id(),
        deliver_at_ms: now + 600_000,
        publish_at_ms: now,
        topic: "tr027/delayed/test".to_string(),
        qos: 1,
        retain: false,
        payload: b"test-payload".to_vec(),
        publisher: Some("tr027-pub".to_string()),
        username: Some("alice".to_string()),
        publisher_tenant: "default".to_string(),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    };
    scheduler
        .persist_and_schedule(entry.clone(), 600)
        .expect("schedule entry");

    // Try to delete with an unknown node name
    let del_res = client
        .delete(format!(
            "{base_url}/api/v5/mqtt/delayed/messages/unknown-node/{}",
            entry.id
        ))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send delete");
    assert_eq!(del_res.status(), StatusCode::BAD_REQUEST);
    let err_body: serde_json::Value = del_res.json().await.expect("parse error");
    assert_eq!(err_body["code"], "INVALID_NODE");
}

#[tokio::test]
async fn tr_027_delete_delayed_messages_via_topic() {
    // Behaviour 7: Deleting delayed messages for a topic via
    // DELETE /api/v5/mqtt/delayed/messages/{topic} clears all matching
    // waiting entries and returns HTTP status 204.
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Enable delayed messages
    let config_res = client
        .put(format!("{base_url}/api/v5/mqtt/delayed"))
        .bearer_auth(&admin_token)
        .json(&json!({"enable": true, "max_delayed_messages": 100}))
        .send()
        .await
        .expect("send config");
    assert_eq!(config_res.status(), StatusCode::OK);

    // Schedule two delayed messages for different topics
    let scheduler = std::sync::Arc::clone(&state.delayed);
    let now = broker_api::v5::retainer::now_ms();
    let entry1 = broker_delayed::DelayedEntry {
        id: scheduler.next_id(),
        deliver_at_ms: now + 600_000,
        publish_at_ms: now,
        topic: "tr027/delayed/topic-a".to_string(),
        qos: 1,
        retain: false,
        payload: b"payload-a".to_vec(),
        publisher: Some("tr027-pub".to_string()),
        username: Some("alice".to_string()),
        publisher_tenant: "default".to_string(),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    };
    let entry2 = broker_delayed::DelayedEntry {
        id: scheduler.next_id(),
        deliver_at_ms: now + 600_000,
        publish_at_ms: now,
        topic: "tr027/delayed/topic-b".to_string(),
        qos: 1,
        retain: false,
        payload: b"payload-b".to_vec(),
        publisher: Some("tr027-pub".to_string()),
        username: Some("alice".to_string()),
        publisher_tenant: "default".to_string(),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    };
    scheduler
        .persist_and_schedule(entry1.clone(), 600)
        .expect("schedule entry1");
    scheduler
        .persist_and_schedule(entry2.clone(), 600)
        .expect("schedule entry2");

    // Delete messages for topic-a (URL-encoded topic segment)
    let del_res = client
        .delete(format!(
            "{base_url}/api/v5/mqtt/delayed/messages/tr027%2Fdelayed%2Ftopic-a"
        ))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send delete by topic");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    // Verify only topic-b remains
    let list_res = client
        .get(format!("{base_url}/api/v5/mqtt/delayed/messages"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send list");
    assert_eq!(list_res.status(), StatusCode::OK);
    let body: serde_json::Value = list_res.json().await.expect("parse list");
    assert_eq!(body["meta"]["count"], 1);
    assert_eq!(body["data"][0]["topic"], "tr027/delayed/topic-b");

    // Delete again for same topic returns 404 MESSAGE_NOT_FOUND
    let del_res2 = client
        .delete(format!(
            "{base_url}/api/v5/mqtt/delayed/messages/tr027%2Fdelayed%2Ftopic-a"
        ))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send delete again");
    assert_eq!(del_res2.status(), StatusCode::NOT_FOUND);
    let err_body: serde_json::Value = del_res2.json().await.expect("parse error");
    assert_eq!(err_body["code"], "MESSAGE_NOT_FOUND");
}

#[tokio::test]
async fn tr_027_large_payload_renders_marker() {
    // Behaviour 8: Listing delayed messages via GET /api/v5/mqtt/delayed/messages
    // with payload exceeding 2048 bytes renders payload string sentinel
    // "PAYLOAD_TO_LARGE".
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Enable delayed messages
    let config_res = client
        .put(format!("{base_url}/api/v5/mqtt/delayed"))
        .bearer_auth(&admin_token)
        .json(&json!({"enable": true, "max_delayed_messages": 100}))
        .send()
        .await
        .expect("send config");
    assert_eq!(config_res.status(), StatusCode::OK);

    // Schedule a delayed message with payload > 2048 bytes
    let scheduler = std::sync::Arc::clone(&state.delayed);
    let now = broker_api::v5::retainer::now_ms();
    let entry = broker_delayed::DelayedEntry {
        id: scheduler.next_id(),
        deliver_at_ms: now + 600_000,
        publish_at_ms: now,
        topic: "tr027/delayed/large".to_string(),
        qos: 0,
        retain: false,
        payload: vec![b'x'; 3000],
        publisher: None,
        username: None,
        publisher_tenant: "default".to_string(),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    };
    scheduler
        .persist_and_schedule(entry, 600)
        .expect("schedule entry");

    let list_res = client
        .get(format!("{base_url}/api/v5/mqtt/delayed/messages"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send list");
    assert_eq!(list_res.status(), StatusCode::OK);
    let body: serde_json::Value = list_res.json().await.expect("parse list");
    assert_eq!(body["data"][0]["payload"], "PAYLOAD_TO_LARGE");
}

#[tokio::test]
async fn tr_027_list_delayed_messages_returns_data_and_meta() {
    // Behaviour 9: Listing delayed messages via GET /api/v5/mqtt/delayed/messages
    // returns HTTP status 200 with message array in data and pagination object meta.
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Enable delayed messages
    let config_res = client
        .put(format!("{base_url}/api/v5/mqtt/delayed"))
        .bearer_auth(&admin_token)
        .json(&json!({"enable": true, "max_delayed_messages": 100}))
        .send()
        .await
        .expect("send config");
    assert_eq!(config_res.status(), StatusCode::OK);

    // Schedule a delayed message
    let scheduler = std::sync::Arc::clone(&state.delayed);
    let now = broker_api::v5::retainer::now_ms();
    let entry = broker_delayed::DelayedEntry {
        id: scheduler.next_id(),
        deliver_at_ms: now + 600_000,
        publish_at_ms: now,
        topic: "tr027/delayed/list".to_string(),
        qos: 1,
        retain: false,
        payload: b"test-payload".to_vec(),
        publisher: Some("tr027-pub".to_string()),
        username: Some("alice".to_string()),
        publisher_tenant: "default".to_string(),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    };
    scheduler
        .persist_and_schedule(entry.clone(), 600)
        .expect("schedule entry");

    let list_res = client
        .get(format!("{base_url}/api/v5/mqtt/delayed/messages"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send list");
    assert_eq!(list_res.status(), StatusCode::OK);
    let body: serde_json::Value = list_res.json().await.expect("parse list");
    assert!(body["data"].is_array());
    assert_eq!(body["data"].as_array().unwrap().len(), 1);
    assert!(body["meta"].is_object());
    assert_eq!(body["meta"]["count"], 1);
    assert!(body["meta"]["page"].is_number());
    assert!(body["meta"]["limit"].is_number());
    assert!(body["meta"]["hasnext"].is_boolean());
}

#[tokio::test]
async fn tr_027_delayed_config_read_write() {
    // Behaviour 11: Reading delayed configuration via GET /api/v5/mqtt/delayed
    // returns HTTP status 200. Updating configuration via PUT /api/v5/mqtt/delayed
    // modifies settings and returns HTTP status 200.
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Read default config
    let get_res = client
        .get(format!("{base_url}/api/v5/mqtt/delayed"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send get config");
    assert_eq!(get_res.status(), StatusCode::OK);
    let before: serde_json::Value = get_res.json().await.expect("parse config");
    assert_eq!(before["enable"], true);
    assert_eq!(
        before["max_delayed_messages"],
        broker_delayed::MAX_DELAYED_PENDING as u64
    );

    // Update config
    let put_res = client
        .put(format!("{base_url}/api/v5/mqtt/delayed"))
        .bearer_auth(&admin_token)
        .json(&json!({"enable": false, "max_delayed_messages": 42}))
        .send()
        .await
        .expect("send put config");
    assert_eq!(put_res.status(), StatusCode::OK);
    let after: serde_json::Value = put_res.json().await.expect("parse config");
    assert_eq!(after["enable"], false);
    assert_eq!(after["max_delayed_messages"], 42);

    // Verify persisted
    assert!(!state.delayed.is_enabled());
    assert_eq!(state.delayed.max_messages(), 42);

    // Read back
    let get_res2 = client
        .get(format!("{base_url}/api/v5/mqtt/delayed"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send get config again");
    assert_eq!(get_res2.status(), StatusCode::OK);
    let reread: serde_json::Value = get_res2.json().await.expect("parse config");
    assert_eq!(reread, after);
}

#[tokio::test]
async fn tr_027_license_info_returns_open_source_document() {
    // Behaviour 12: Reading license information via GET /api/v5/license returns
    // HTTP status 200 with an open-source license document.
    let (base_url, _state) = start_server().await;
    let admin_token = mint_admin_key(&_state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    let res = client
        .get(format!("{base_url}/api/v5/license"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send get license");
    assert_eq!(res.status(), StatusCode::OK);
    let doc: serde_json::Value = res.json().await.expect("parse license");
    assert_eq!(doc["customer"], "Open Source");
    assert_eq!(doc["customer_type"], 0);
    assert_eq!(doc["deployment"], "open-source");
    assert_eq!(doc["expiry"], false);
    assert_eq!(doc["expiry_at"], "9999-12-31");
    assert_eq!(doc["max_sessions"], 10_000_000_000u64);
    assert_eq!(doc["max_connections"], 10_000_000_000u64);
    assert_eq!(doc["max_tps"], 10_000_000_000u64);
    assert_eq!(doc["start_at"], "2026-10-05");
    assert_eq!(doc["type"], "official");
}

#[tokio::test]
async fn tr_027_license_setting_read_write() {
    // Behaviour 13: Reading license settings via GET /api/v5/license/setting
    // returns HTTP status 200. Updating settings via PUT /api/v5/license/setting
    // returns HTTP status 200.
    let (base_url, state) = start_server().await;
    let admin_token = mint_admin_key(&state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Read default settings
    let get_res = client
        .get(format!("{base_url}/api/v5/license/setting"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .expect("send get setting");
    assert_eq!(get_res.status(), StatusCode::OK);
    let before: serde_json::Value = get_res.json().await.expect("parse setting");
    assert_eq!(before["connection_low_watermark"], "75%");
    assert_eq!(before["connection_high_watermark"], "80%");
    assert_eq!(before["high_watermark_timezone"], "system");

    // Update settings
    let put_res = client
        .put(format!("{base_url}/api/v5/license/setting"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "connection_low_watermark": "50%",
            "connection_high_watermark": "60%",
            "high_watermark_timezone": "UTC"
        }))
        .send()
        .await
        .expect("send put setting");
    assert_eq!(put_res.status(), StatusCode::OK);
    let after: serde_json::Value = put_res.json().await.expect("parse setting");
    assert_eq!(after["connection_low_watermark"], "50%");
    assert_eq!(after["connection_high_watermark"], "60%");
    assert_eq!(after["high_watermark_timezone"], "UTC");

    // Verify persisted
    let stored = state.license.setting();
    assert_eq!(stored.connection_low_watermark, "50%");
    assert_eq!(stored.connection_high_watermark, "60%");
    assert_eq!(stored.high_watermark_timezone, "UTC");
}

#[tokio::test]
async fn tr_027_license_upload_invalid_json_returns_bad_request() {
    // Behaviour 17: Uploading license data via POST /api/v5/license without a
    // valid JSON body returns HTTP status 400 with error code BAD_REQUEST.
    let (base_url, _state) = start_server().await;
    let admin_token = mint_admin_key(&_state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    // Send non-JSON body
    let res = client
        .post(format!("{base_url}/api/v5/license"))
        .bearer_auth(&admin_token)
        .header("Content-Type", "application/json")
        .body("not json")
        .send()
        .await
        .expect("send bad json");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let err: serde_json::Value = res.json().await.expect("parse error");
    assert_eq!(err["code"], "BAD_REQUEST");

    // Send JSON without required key field
    let res2 = client
        .post(format!("{base_url}/api/v5/license"))
        .bearer_auth(&admin_token)
        .json(&json!({"not_key": "value"}))
        .send()
        .await
        .expect("send missing key");
    assert_eq!(res2.status(), StatusCode::BAD_REQUEST);
    let err2: serde_json::Value = res2.json().await.expect("parse error");
    assert_eq!(err2["code"], "BAD_REQUEST");
}

#[tokio::test]
async fn tr_027_license_upload_default_key_succeeds() {
    // Behaviour 19: Uploading default license key "default" via
    // POST /api/v5/license succeeds and returns HTTP status 200 with the
    // active license document.
    let (base_url, _state) = start_server().await;
    let admin_token = mint_admin_key(&_state);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client");

    let res = client
        .post(format!("{base_url}/api/v5/license"))
        .bearer_auth(&admin_token)
        .json(&json!({"key": "default"}))
        .send()
        .await
        .expect("send default key");
    assert_eq!(res.status(), StatusCode::OK);
    let doc: serde_json::Value = res.json().await.expect("parse license");
    assert_eq!(doc["customer"], "Open Source");
    assert_eq!(doc["type"], "official");
    assert_eq!(doc["max_sessions"], 10_000_000_000u64);
}
