use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::Value;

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

/// Prove that reading all configuration groups matches each keyed query.
#[tokio::test]
async fn tr_030_get_configs_all_roots_match_key_queries() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let all_res = client
        .get(format!("{base_url}/api/v5/configs"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send GET /api/v5/configs");

    assert_eq!(all_res.status(), StatusCode::OK);
    let all_body: Value = all_res.json().await.expect("parse all configs json");
    let all_map = all_body
        .as_object()
        .expect("GET /api/v5/configs returns a JSON object");

    let expected_roots = [
        "broker",
        "log",
        "sysmon",
        "sys_topics",
        "alarm",
        "dashboard",
        "global_zone",
        "rule_engine",
    ];
    assert_eq!(
        all_map.len(),
        expected_roots.len(),
        "GET /api/v5/configs must return all expected configuration groups"
    );

    for root in expected_roots {
        let group_value = all_map
            .get(root)
            .unwrap_or_else(|| panic!("missing root group `{root}` in GET /api/v5/configs"));

        let key_res = client
            .get(format!("{base_url}/api/v5/configs?key={root}"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap_or_else(|err| panic!("send GET /api/v5/configs?key={root}: {err}"));

        assert_eq!(
            key_res.status(),
            StatusCode::OK,
            "GET /api/v5/configs?key={root} must return 200 OK"
        );
        let key_body: Value = key_res
            .json()
            .await
            .unwrap_or_else(|err| panic!("parse json for key={root}: {err}"));

        assert_eq!(
            &key_body, group_value,
            "GET /api/v5/configs?key={root} must match group `{root}` from GET /api/v5/configs"
        );
    }
}
