use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::{json, Value};

/// Loopback HTTP timeout plus test runner margin.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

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

/// Prove that `first_ns` returns managed namespaces starting at the cursor.
#[tokio::test]
async fn tr_034_list_pagination_first_cursor() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    for ns in ["tr-034-ns-a", "tr-034-ns-b", "tr-034-ns-c"] {
        let res = client
            .post(format!("{base_url}/api/v5/mt/ns/{ns}"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("send POST /api/v5/mt/ns");
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
    }

    let res = client
        .get(format!(
            "{base_url}/api/v5/mt/managed_ns_list?first_ns=tr-034-ns-b"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send GET /api/v5/mt/managed_ns_list");

    assert_eq!(res.status(), StatusCode::OK);
    let body: Value = res.json().await.expect("parse managed_ns_list response");
    assert_eq!(body, json!(["tr-034-ns-b", "tr-034-ns-c"]));
}

/// Prove that a smaller `limit` returns a `Link` header with `rel="next"`.
#[tokio::test]
async fn tr_034_list_pagination_link_header() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    for ns in ["tr-034-page-a", "tr-034-page-b"] {
        let res = client
            .post(format!("{base_url}/api/v5/mt/ns/{ns}"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("send POST /api/v5/mt/ns");
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
    }

    let res = client
        .get(format!("{base_url}/api/v5/mt/managed_ns_list?limit=1"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send GET /api/v5/mt/managed_ns_list");

    assert_eq!(res.status(), StatusCode::OK);
    let link = res
        .headers()
        .get("link")
        .expect("missing Link response header")
        .to_str()
        .expect("Link header must be valid ASCII");
    assert_eq!(
        link,
        "</api/v5/mt/managed_ns_list?last_ns=tr-034-page-a&limit=1>; rel=\"next\""
    );
    let body: Value = res.json().await.expect("parse managed_ns_list response");
    assert_eq!(body, json!(["tr-034-page-a"]));
}

/// Prove that `managed_ns_list_details` returns the stored `config` object.
#[tokio::test]
async fn tr_034_managed_ns_list_details_includes_config() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let create_res = client
        .post(format!("{base_url}/api/v5/mt/ns/tr-034-details-ns"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send POST /api/v5/mt/ns");
    assert_eq!(create_res.status(), StatusCode::NO_CONTENT);

    let stored_config = json!({
        "limits": {
            "max_sessions": 5
        }
    });
    let put_res = client
        .put(format!("{base_url}/api/v5/mt/ns/tr-034-details-ns/config"))
        .bearer_auth(&token)
        .json(&stored_config)
        .send()
        .await
        .expect("send PUT /api/v5/mt/ns/tr-034-details-ns/config");
    assert_eq!(put_res.status(), StatusCode::OK);

    let list_res = client
        .get(format!("{base_url}/api/v5/mt/managed_ns_list_details"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send GET /api/v5/mt/managed_ns_list_details");
    assert_eq!(list_res.status(), StatusCode::OK);

    let items: Vec<Value> = list_res
        .json()
        .await
        .expect("parse managed_ns_list_details response");
    let entry = items
        .iter()
        .find(|item| item["name"] == json!("tr-034-details-ns"))
        .expect("managed namespace record must be present");
    assert_eq!(entry["config"], stored_config);
    assert!(entry["created_at"].is_u64());
}

/// Prove that a namespace name with control characters returns HTTP 400.
#[tokio::test]
async fn tr_034_managed_ns_name_validation() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let res = client
        .post(format!("{base_url}/api/v5/mt/ns/bad%0Ans"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send POST /api/v5/mt/ns with control char");

    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: Value = res.json().await.expect("parse error response");
    assert_eq!(body["code"], json!("BAD_REQUEST"));
}

/// Prove that reserved namespace names return HTTP 400 with `BAD_REQUEST`.
#[tokio::test]
async fn tr_034_reserved_namespaces() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    for reserved in ["global", "undefined", "null", "none"] {
        let res = client
            .post(format!("{base_url}/api/v5/mt/ns/{reserved}"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("send POST /api/v5/mt/ns with reserved name");

        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body: Value = res.json().await.expect("parse error response");
        assert_eq!(body["code"], json!("BAD_REQUEST"));
    }
}
