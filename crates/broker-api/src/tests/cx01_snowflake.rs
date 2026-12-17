use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{post, put};
use axum::Router;
use serde_json::json;
use tokio::net::TcpListener;

use super::support::allow_loopback_ssrf;
use super::TestServer;

type PutRecord = (String, Option<String>, Option<String>);

#[derive(Default)]
struct LoopbackCapture {
    puts: Mutex<Vec<PutRecord>>,
    posts: Mutex<Vec<(String, String)>>,
}

async fn put_channel(
    State(cap): State<Arc<LoopbackCapture>>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    headers: HeaderMap,
) -> (StatusCode, String) {
    let role = headers
        .get("x-snowflake-role")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let tok_type = headers
        .get("x-snowflake-authorization-token-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    cap.puts
        .lock()
        .unwrap()
        .push((uri.path().to_string(), role, tok_type));
    (
        StatusCode::OK,
        r#"{"next_continuation_token":"api-cont-1"}"#.to_string(),
    )
}

async fn post_rows(
    State(cap): State<Arc<LoopbackCapture>>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    body: axum::body::Bytes,
) -> (StatusCode, String) {
    cap.posts
        .lock()
        .unwrap()
        .push((uri.to_string(), String::from_utf8_lossy(&body).to_string()));
    (
        StatusCode::OK,
        r#"{"next_continuation_token":"api-cont-2"}"#.to_string(),
    )
}

#[tokio::test]
async fn cx01_snowflake_v2_operator_api_end_to_end_and_validation() {
    let cap = Arc::new(LoopbackCapture::default());
    let app = Router::new()
        .route(
            "/v2/streaming/databases/:db/schemas/:schema/pipes/:pipe/channels/:channel",
            put(put_channel),
        )
        .route(
            "/v2/streaming/data/databases/:db/schemas/:schema/pipes/:pipe/channels/:channel/rows",
            post(post_rows),
        )
        .with_state(cap.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let srv = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    let endpoint = format!("http://{addr}");

    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    allow_loopback_ssrf(&server, &token).await;

    // 1. Create connector with pre-minted jwt and verify masking on GET.
    let (status, body) = server
        .post_auth(
            "/api/v5/connectors",
            json!({
                "name": "sf-jwt",
                "type": "snowflake",
                "account": "xy12345.us-east-1",
                "pipe_user": "indra_loader",
                "jwt": "eyJhbGciOiJSUzI1NiJ9.eyJpc3MiOiJhIn0.sig",
                "role": "LOADER",
                "server": endpoint
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "create sf-jwt: {body}");

    let (status, listed) = server.get_auth("/api/v5/connectors", &token).await;
    assert_eq!(status, 200);
    let sf_doc = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "sf-jwt")
        .expect("sf-jwt listed");
    assert_eq!(sf_doc["jwt"], json!("******"), "jwt masked on GET");

    // 2. Create action (channel omitted -> defaults to indra-sf-jwt) and rule, then publish.
    let (status, body) = server
        .post_auth(
            "/api/v5/actions",
            json!({
                "name": "sf-act",
                "type": "snowflake",
                "connector": "sf-jwt",
                "parameters": {
                    "database": "IOT",
                    "schema": "PUBLIC",
                    "pipe": "EVENTS_PIPE"
                }
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "create sf-act: {body}");

    let (status, body) = server
        .post_auth(
            "/api/v5/rules",
            json!({
                "name": "sf-rule",
                "sql": "SELECT temp FROM \"cx01/in\"",
                "actions": ["sf-act"]
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "create sf-rule: {body}");

    let (status, body) = server
        .post_auth(
            "/api/v5/publish",
            json!({"topic": "cx01/in", "payload": "{\"temp\":42}", "qos": 0, "retain": false}),
            &token,
        )
        .await;
    assert_eq!(status, 202, "publish: {body}");

    // Wait briefly for async sink flush.
    for _ in 0..40 {
        if !cap.posts.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    {
        let puts = cap.puts.lock().unwrap();
        assert_eq!(puts.len(), 1, "PUT channel open called");
        assert_eq!(
            puts[0].0,
            "/v2/streaming/databases/IOT/schemas/PUBLIC/pipes/EVENTS_PIPE/channels/indra-sf-jwt"
        );
        assert_eq!(puts[0].1.as_deref(), Some("LOADER"));
        assert_eq!(puts[0].2.as_deref(), Some("KEYPAIR_JWT"));
    }
    {
        let posts = cap.posts.lock().unwrap();
        assert_eq!(posts.len(), 1, "POST rows called");
        assert!(
            posts[0].0.starts_with(
                "/v2/streaming/data/databases/IOT/schemas/PUBLIC/pipes/EVENTS_PIPE/channels/indra-sf-jwt/rows?continuationToken=api-cont-1&offsetToken=1"
            ),
            "unexpected POST uri: {}",
            posts[0].0
        );
        let line: serde_json::Value = serde_json::from_str(posts[0].1.trim()).expect("NDJSON line");
        assert_eq!(line["TEMP"], 42);
    }

    // 3. Rejections (400 BAD_REQUEST): aggregated fields, private_key_password, missing pipe, both/neither auth.
    for (label, bad_conn) in [
        (
            "stage",
            json!({"name": "bad-stage", "type": "snowflake", "account": "a", "pipe_user": "u", "jwt": "j", "server": endpoint, "stage": "@s"}),
        ),
        (
            "aggregation",
            json!({"name": "bad-agg", "type": "snowflake", "account": "a", "pipe_user": "u", "jwt": "j", "server": endpoint, "aggregation": {}}),
        ),
        (
            "dsn",
            json!({"name": "bad-dsn", "type": "snowflake", "account": "a", "pipe_user": "u", "jwt": "j", "server": endpoint, "dsn": "sf://"}),
        ),
        (
            "proxy",
            json!({"name": "bad-proxy", "type": "snowflake", "account": "a", "pipe_user": "u", "jwt": "j", "server": endpoint, "proxy": "http://p"}),
        ),
        (
            "mode-agg",
            json!({"name": "bad-mode", "type": "snowflake", "account": "a", "pipe_user": "u", "jwt": "j", "server": endpoint, "mode": "aggregated"}),
        ),
        (
            "pk-pass",
            json!({"name": "bad-pkp", "type": "snowflake", "account": "a", "pipe_user": "u", "jwt": "j", "server": endpoint, "private_key_password": "secret"}),
        ),
        (
            "both-auth",
            json!({"name": "bad-both", "type": "snowflake", "account": "a", "pipe_user": "u", "jwt": "j", "private_key": "k", "server": endpoint}),
        ),
        (
            "neither-auth",
            json!({"name": "bad-none", "type": "snowflake", "account": "a", "pipe_user": "u", "server": endpoint}),
        ),
    ] {
        let (st, resp) = server
            .post_auth("/api/v5/connectors", bad_conn, &token)
            .await;
        assert_eq!(st, 400, "{label} must return 400: {resp}");
    }

    // Missing pipe on action -> 400.
    let (st, resp) = server
        .post_auth(
            "/api/v5/actions",
            json!({
                "name": "bad-no-pipe",
                "type": "snowflake",
                "connector": "sf-jwt",
                "parameters": {"database": "IOT", "schema": "PUBLIC"}
            }),
            &token,
        )
        .await;
    assert_eq!(st, 400, "missing pipe must return 400: {resp}");

    srv.abort();
}
