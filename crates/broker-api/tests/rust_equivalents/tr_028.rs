use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

/// Loopback HTTP timeout plus test runner margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Number of transformations created for insertion-order verification.
const MANY_TRANSFORMATIONS_COUNT: usize = 50;

/// Start the management API on a loopback socket.
///
/// Sets up `ApiState::standalone`, binds a loopback listener, and serves
/// requests with Axum. Returns the base URL and the state.
async fn start_server() -> (String, ApiState) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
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

/// Build an HTTP client with the standard loopback timeout.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .build()
        .expect("build reqwest client")
}

/// Build a valid message transformation JSON payload.
fn transformation_body(
    name: &str,
    topic: &str,
    enable: bool,
    payload_template: &str,
) -> serde_json::Value {
    json!({
        "name": name,
        "topics": [topic],
        "failure_action": "drop",
        "enable": enable,
        "operations": [
            {
                "key": "payload",
                "value": payload_template
            }
        ]
    })
}

/// Prove CRUD operations and duplicate rejection on `/api/v5/message_transformations`.
#[tokio::test]
async fn tr_028_t_crud() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let create_body = transformation_body("tr-028-crud", "sensors/#", true, "v1:${payload}");
    let create_res = client
        .post(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&create_body)
        .send()
        .await
        .expect("send create transformation");
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created: serde_json::Value = create_res.json().await.expect("parse created json");
    assert_eq!(created["name"], "tr-028-crud");
    assert_eq!(created["enable"], true);
    assert_eq!(created["operations"][0]["value"], "v1:${payload}");

    let dup_res = client
        .post(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&create_body)
        .send()
        .await
        .expect("send duplicate transformation");
    assert_eq!(dup_res.status(), StatusCode::BAD_REQUEST);
    let dup_err: serde_json::Value = dup_res.json().await.expect("parse duplicate error");
    assert_eq!(dup_err["code"], "ALREADY_EXISTS");

    let list_res = client
        .get(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send list transformations");
    assert_eq!(list_res.status(), StatusCode::OK);
    let listed: serde_json::Value = list_res.json().await.expect("parse list json");
    let list_arr = listed.as_array().expect("list is array");
    assert_eq!(list_arr.len(), 1);
    assert_eq!(list_arr[0]["name"], "tr-028-crud");

    let update_body = transformation_body("tr-028-crud", "sensors/+", true, "v2:${payload}");
    let update_res = client
        .put(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&update_body)
        .send()
        .await
        .expect("send update transformation");
    assert_eq!(update_res.status(), StatusCode::OK);
    let updated: serde_json::Value = update_res.json().await.expect("parse updated json");
    assert_eq!(updated["operations"][0]["value"], "v2:${payload}");
    assert_eq!(updated["topics"][0], "sensors/+");

    let get_res = client
        .get(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-crud"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send get transformation");
    assert_eq!(get_res.status(), StatusCode::OK);
    let fetched: serde_json::Value = get_res.json().await.expect("parse fetched json");
    assert_eq!(fetched["operations"][0]["value"], "v2:${payload}");

    let del_res = client
        .delete(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-crud"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send delete transformation");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
}

/// Prove deleting one transformation and disabling the next via the enable endpoint.
#[tokio::test]
async fn tr_028_t_delete_then_disable() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    for name in ["tr-028-del-first", "tr-028-del-second"] {
        let body = transformation_body(name, "events/#", true, "${payload}");
        let res = client
            .post(format!("{base_url}/api/v5/message_transformations"))
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .expect("send create transformation");
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    let del_res = client
        .delete(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-del-first"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send delete first");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    let disable_res = client
        .post(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-del-second/enable/false"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send disable second");
    assert_eq!(disable_res.status(), StatusCode::NO_CONTENT);

    let list_res = client
        .get(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send list transformations");
    assert_eq!(list_res.status(), StatusCode::OK);
    let listed: serde_json::Value = list_res.json().await.expect("parse list json");
    let list_arr = listed.as_array().expect("list is array");
    assert_eq!(list_arr.len(), 1);
    assert_eq!(list_arr[0]["name"], "tr-028-del-second");
    assert_eq!(list_arr[0]["enable"], false);

    let missing_res = client
        .get(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-del-first"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send get deleted transformation");
    assert_eq!(missing_res.status(), StatusCode::NOT_FOUND);
}

/// Prove disabling and re-enabling a transformation via the enable endpoint.
#[tokio::test]
async fn tr_028_t_enable_disable_via_api_endpoint() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let body = transformation_body("tr-028-flip", "devices/#", true, "${payload}");
    let create_res = client
        .post(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&body)
        .send()
        .await
        .expect("send create transformation");
    assert_eq!(create_res.status(), StatusCode::CREATED);

    let disable_res = client
        .post(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-flip/enable/false"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send disable transformation");
    assert_eq!(disable_res.status(), StatusCode::NO_CONTENT);

    let after_disable: serde_json::Value = client
        .get(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-flip"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send get after disable")
        .json()
        .await
        .expect("parse json");
    assert_eq!(after_disable["enable"], false);

    let enable_res = client
        .post(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-flip/enable/true"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send enable transformation");
    assert_eq!(enable_res.status(), StatusCode::NO_CONTENT);

    let after_enable: serde_json::Value = client
        .get(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-flip"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send get after enable")
        .json()
        .await
        .expect("parse json");
    assert_eq!(after_enable["enable"], true);

    let unknown_res = client
        .post(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-unknown/enable/false"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send enable unknown");
    assert_eq!(unknown_res.status(), StatusCode::NOT_FOUND);
    let unknown_err: serde_json::Value = unknown_res.json().await.expect("parse unknown error");
    assert_eq!(unknown_err["code"], "NOT_FOUND");
}

/// Prove disabling and re-enabling a transformation via PUT update.
#[tokio::test]
async fn tr_028_t_enable_disable_via_update() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let create_body = transformation_body("tr-028-upd", "alerts/#", true, "${payload}");
    let create_res = client
        .post(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&create_body)
        .send()
        .await
        .expect("send create transformation");
    assert_eq!(create_res.status(), StatusCode::CREATED);

    let disable_body = transformation_body("tr-028-upd", "alerts/#", false, "${payload}");
    let disable_res = client
        .put(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&disable_body)
        .send()
        .await
        .expect("send update disable");
    assert_eq!(disable_res.status(), StatusCode::OK);
    let disabled_json: serde_json::Value = disable_res.json().await.expect("parse disable json");
    assert_eq!(disabled_json["enable"], false);

    let enable_body = transformation_body("tr-028-upd", "alerts/#", true, "${payload}");
    let enable_res = client
        .put(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&enable_body)
        .send()
        .await
        .expect("send update enable");
    assert_eq!(enable_res.status(), StatusCode::OK);
    let enabled_json: serde_json::Value = enable_res.json().await.expect("parse enable json");
    assert_eq!(enabled_json["enable"], true);
}

/// Prove creating 50 transformations preserves insertion order in listing.
#[tokio::test]
async fn tr_028_t_many_transformations_order() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    for i in 0..MANY_TRANSFORMATIONS_COUNT {
        let name = format!("tr-028-many-{i:02}");
        let body = transformation_body(&name, "many/#", true, "${payload}");
        let res = client
            .post(format!("{base_url}/api/v5/message_transformations"))
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .expect("send create transformation");
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    let list_res = client
        .get(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send list transformations");
    assert_eq!(list_res.status(), StatusCode::OK);
    let listed: serde_json::Value = list_res.json().await.expect("parse list json");
    let list_arr = listed.as_array().expect("list is array");
    assert_eq!(list_arr.len(), MANY_TRANSFORMATIONS_COUNT);

    for (i, item) in list_arr.iter().enumerate() {
        assert_eq!(item["name"], format!("tr-028-many-{i:02}"));
    }
}

/// Prove transformation metrics read, reset, and 404 on unknown name.
#[tokio::test]
async fn tr_028_t_metrics() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let body = transformation_body("tr-028-metrics", "telemetry/#", true, "${payload}");
    let create_res = client
        .post(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .json(&body)
        .send()
        .await
        .expect("send create transformation");
    assert_eq!(create_res.status(), StatusCode::CREATED);

    let metrics_res = client
        .get(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-metrics/metrics"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send get metrics");
    assert_eq!(metrics_res.status(), StatusCode::OK);
    let metrics_json: serde_json::Value = metrics_res.json().await.expect("parse metrics json");
    assert_eq!(metrics_json["name"], "tr-028-metrics");
    assert_eq!(metrics_json["metrics"]["matched"], 0);
    assert_eq!(metrics_json["metrics"]["succeeded"], 0);
    assert_eq!(metrics_json["metrics"]["failed"], 0);

    let reset_res = client
        .post(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-metrics/metrics/reset"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send reset metrics");
    assert_eq!(reset_res.status(), StatusCode::NO_CONTENT);

    let unknown_res = client
        .get(format!(
            "{base_url}/api/v5/message_transformations/transformation/tr-028-missing/metrics"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send get unknown metrics");
    assert_eq!(unknown_res.status(), StatusCode::NOT_FOUND);
    let unknown_err: serde_json::Value = unknown_res.json().await.expect("parse unknown error");
    assert_eq!(unknown_err["code"], "NOT_FOUND");
}

/// Prove reordering transformations and rejecting unknown or duplicate names.
#[tokio::test]
async fn tr_028_t_reorder() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    for name in ["tr-028-ord-a", "tr-028-ord-b", "tr-028-ord-c"] {
        let body = transformation_body(name, "order/#", true, "${payload}");
        let res = client
            .post(format!("{base_url}/api/v5/message_transformations"))
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .expect("send create transformation");
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    let reorder_res = client
        .post(format!("{base_url}/api/v5/message_transformations/reorder"))
        .bearer_auth(&token)
        .json(&json!({ "order": ["tr-028-ord-c", "tr-028-ord-a", "tr-028-ord-b"] }))
        .send()
        .await
        .expect("send reorder");
    assert_eq!(reorder_res.status(), StatusCode::NO_CONTENT);

    let list_res = client
        .get(format!("{base_url}/api/v5/message_transformations"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send list after reorder");
    assert_eq!(list_res.status(), StatusCode::OK);
    let listed: serde_json::Value = list_res.json().await.expect("parse list json");
    let names: Vec<&str> = listed
        .as_array()
        .expect("list is array")
        .iter()
        .map(|entry| entry["name"].as_str().expect("name string"))
        .collect();
    assert_eq!(names, vec!["tr-028-ord-c", "tr-028-ord-a", "tr-028-ord-b"]);

    let unknown_res = client
        .post(format!("{base_url}/api/v5/message_transformations/reorder"))
        .bearer_auth(&token)
        .json(&json!({ "order": ["tr-028-ord-c", "tr-028-ord-a", "tr-028-unknown"] }))
        .send()
        .await
        .expect("send reorder unknown");
    assert_eq!(unknown_res.status(), StatusCode::BAD_REQUEST);
    let unknown_err: serde_json::Value = unknown_res.json().await.expect("parse unknown error");
    assert_eq!(unknown_err["code"], "BAD_REQUEST");

    let dup_res = client
        .post(format!("{base_url}/api/v5/message_transformations/reorder"))
        .bearer_auth(&token)
        .json(&json!({ "order": ["tr-028-ord-c", "tr-028-ord-c", "tr-028-ord-a"] }))
        .send()
        .await
        .expect("send reorder duplicate");
    assert_eq!(dup_res.status(), StatusCode::BAD_REQUEST);
    let dup_err: serde_json::Value = dup_res.json().await.expect("parse duplicate error");
    assert_eq!(dup_err["code"], "BAD_REQUEST");
}
