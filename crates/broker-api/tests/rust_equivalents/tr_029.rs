use std::sync::Arc;
use std::time::Duration;

use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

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

/// Create one ban entry through `POST /api/v5/banned`.
async fn create_ban(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    as_type: &str,
    who: &str,
) {
    let res = client
        .post(format!("{base_url}/api/v5/banned"))
        .bearer_auth(token)
        .json(&json!({
            "as": as_type,
            "who": who,
            "reason": "filter test"
        }))
        .send()
        .await
        .expect("send create ban");
    assert_eq!(res.status(), StatusCode::OK, "create ban {as_type}:{who}");
}

/// Query `GET /api/v5/banned` and return the sorted `who` values and `meta.count`.
async fn list_ban_whos(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    query: &str,
) -> (Vec<String>, u64) {
    let url = if query.is_empty() {
        format!("{base_url}/api/v5/banned")
    } else {
        format!("{base_url}/api/v5/banned?{query}")
    };
    let res = client
        .get(url)
        .bearer_auth(token)
        .send()
        .await
        .expect("send list banned");
    assert_eq!(res.status(), StatusCode::OK, "query {query}");
    let body: serde_json::Value = res.json().await.expect("parse banned list json");
    let count = body["meta"]["count"].as_u64().expect("meta.count is u64");
    let mut whos: Vec<String> = body["data"]
        .as_array()
        .expect("data is array")
        .iter()
        .map(|entry| entry["who"].as_str().expect("who is string").to_string())
        .collect();
    whos.sort();
    (whos, count)
}

/// Prove that `GET /api/v5/banned` filters entries, paginates results, and rejects multiple filters.
#[tokio::test]
async fn tr_029_banned_list_with_filters() {
    let (base_url, state) = start_server().await;
    let token = mint_admin_key(&state);
    let client = http_client();

    let entries = [
        ("clientid", "c1"),
        ("clientid", "c2"),
        ("username", "u1"),
        ("username", "u2"),
        ("peerhost", "192.168.1.1"),
        ("peerhost", "192.168.1.2"),
        ("clientid_re", "c[0-9]"),
        ("username_re", "u[0-9]"),
        ("peerhost_net", "192.168.0.0/16"),
    ];
    for (as_type, who) in entries {
        create_ban(&client, &base_url, &token, as_type, who).await;
    }

    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "clientid=c1").await,
        (vec!["c1".to_string()], 1)
    );
    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "clientid=c3").await,
        (vec![], 0)
    );

    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "username=u1").await,
        (vec!["u1".to_string()], 1)
    );
    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "username=u3").await,
        (vec![], 0)
    );

    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "peerhost=192.168.1.1").await,
        (vec!["192.168.1.1".to_string()], 1)
    );
    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "peerhost=192.168.1.3").await,
        (vec![], 0)
    );

    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_clientid=c").await,
        (
            vec!["c1".to_string(), "c2".to_string(), "c[0-9]".to_string()],
            3
        )
    );
    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_clientid=c3").await,
        (vec![], 0)
    );

    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_username=u").await,
        (
            vec!["u1".to_string(), "u2".to_string(), "u[0-9]".to_string()],
            3
        )
    );
    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_username=u3").await,
        (vec![], 0)
    );

    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_peerhost=192.168").await,
        (
            vec!["192.168.1.1".to_string(), "192.168.1.2".to_string()],
            2
        )
    );
    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_peerhost=192.168.1.3").await,
        (vec![], 0)
    );

    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_peerhost_net=192.168").await,
        (vec!["192.168.0.0/16".to_string()], 1)
    );
    assert_eq!(
        list_ban_whos(&client, &base_url, &token, "like_peerhost_net=192.166").await,
        (vec![], 0)
    );

    let (all_whos, all_count) = list_ban_whos(&client, &base_url, &token, "").await;
    assert_eq!(all_count, 9);
    assert_eq!(all_whos.len(), 9);

    let (p1, c1) =
        list_ban_whos(&client, &base_url, &token, "like_clientid=c&page=1&limit=1").await;
    let (p2, c2) =
        list_ban_whos(&client, &base_url, &token, "like_clientid=c&page=2&limit=1").await;
    let (p3, c3) =
        list_ban_whos(&client, &base_url, &token, "like_clientid=c&page=3&limit=1").await;
    assert_eq!((c1, c2, c3), (3, 3, 3));
    assert_eq!((p1.len(), p2.len(), p3.len()), (1, 1, 1));
    let mut combined = [p1, p2, p3].concat();
    combined.sort();
    assert_eq!(
        combined,
        vec!["c1".to_string(), "c2".to_string(), "c[0-9]".to_string()]
    );

    let conflict_res = client
        .get(format!("{base_url}/api/v5/banned?clientid=c1&username=u1"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("send conflicting filters");
    assert_eq!(conflict_res.status(), StatusCode::BAD_REQUEST);
    let conflict_body: serde_json::Value = conflict_res.json().await.expect("parse conflict json");
    assert_eq!(conflict_body["code"], "BAD_REQUEST");
}
