//! Tests for `GET` and `PUT` on `/api/v5/listeners/{id}` WebSocket options.

use std::sync::Arc;

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

async fn start_server() -> (String, String) {
    let engine = Arc::new(broker_rules::RuleEngine::new(
        16,
        broker_rules::BackpressurePolicy::DropOldest,
    ));
    let state = ApiState::standalone(engine);
    state
        .admin_users
        .create(
            "admin-user",
            "Adm1n-test-pass!",
            AdminRole::Administrator,
            "test admin",
        )
        .expect("create admin user");
    let token = state.tokens.issue("admin-user", AdminRole::Administrator);

    let app = broker_api::router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), token)
}

#[tokio::test]
async fn get_ws_and_wss_listeners_return_default_websocket_options() {
    let (base, token) = start_server().await;
    let client = reqwest::Client::new();

    for id in ["ws:default", "wss:default"] {
        let res = client
            .get(format!("{base}/api/v5/listeners/{id}"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("get listener");
        assert_eq!(res.status(), StatusCode::OK, "GET {id} returns 200");
        let body: serde_json::Value = res.json().await.expect("json");
        let ws = body["websocket"]
            .as_object()
            .expect("websocket object present");
        assert_eq!(ws["check_origin_enable"], json!(false));
        assert_eq!(ws["allow_origin_absence"], json!(true));
        assert_eq!(
            ws["check_origins"],
            json!("http://localhost:18083, http://127.0.0.1:18083")
        );
        assert_eq!(ws["proxy_address_header"], json!(""));
        // No peer is a trusted proxy until the operator lists its CIDRs
        // (PR #124 review, finding 7).
        assert_eq!(ws["proxy_address_allow"], json!([]));
    }
}

#[tokio::test]
async fn put_ws_and_wss_listeners_update_and_validate_websocket_options() {
    let (base, token) = start_server().await;
    let client = reqwest::Client::new();

    for id in ["ws:default", "wss:default"] {
        let put_res = client
            .put(format!("{base}/api/v5/listeners/{id}"))
            .bearer_auth(&token)
            .json(&json!({
                "websocket": {
                    "check_origin_enable": true,
                    "allow_origin_absence": false,
                    "check_origins": "https://app.example, https://admin.example:8443",
                    "proxy_address_header": "x-forwarded-for",
                    "proxy_address_allow": ["127.0.0.1/32", "10.0.0.0/8"]
                }
            }))
            .send()
            .await
            .expect("put listener");
        assert_eq!(put_res.status(), StatusCode::OK, "PUT {id} returns 200");

        let get_res = client
            .get(format!("{base}/api/v5/listeners/{id}"))
            .bearer_auth(&token)
            .send()
            .await
            .expect("get listener");
        assert_eq!(get_res.status(), StatusCode::OK);
        let body: serde_json::Value = get_res.json().await.expect("json");
        assert_eq!(body["websocket"]["check_origin_enable"], json!(true));
        assert_eq!(body["websocket"]["allow_origin_absence"], json!(false));
        assert_eq!(
            body["websocket"]["check_origins"],
            json!("https://app.example, https://admin.example:8443")
        );
        assert_eq!(
            body["websocket"]["proxy_address_header"],
            json!("x-forwarded-for")
        );
        assert_eq!(
            body["websocket"]["proxy_address_allow"],
            json!(["127.0.0.1/32", "10.0.0.0/8"])
        );

        // Partial PUT preserves untouched keys.
        let partial_res = client
            .put(format!("{base}/api/v5/listeners/{id}"))
            .bearer_auth(&token)
            .json(&json!({
                "websocket": {
                    "proxy_address_allow": []
                }
            }))
            .send()
            .await
            .expect("partial put listener");
        assert_eq!(partial_res.status(), StatusCode::OK);
        let partial_body: serde_json::Value = partial_res.json().await.expect("json");
        assert_eq!(
            partial_body["websocket"]["check_origin_enable"],
            json!(true)
        );
        assert_eq!(partial_body["websocket"]["proxy_address_allow"], json!([]));
    }

    // Invalid CIDR in proxy_address_allow is refused with 400.
    let bad_cidr = client
        .put(format!("{base}/api/v5/listeners/ws:default"))
        .bearer_auth(&token)
        .json(&json!({
            "websocket": {
                "proxy_address_allow": ["10.0.0.0/33"]
            }
        }))
        .send()
        .await
        .expect("put invalid cidr");
    assert_eq!(bad_cidr.status(), StatusCode::BAD_REQUEST);

    // Invalid proxy_address_header with whitespace is refused with 400.
    let bad_hdr = client
        .put(format!("{base}/api/v5/listeners/ws:default"))
        .bearer_auth(&token)
        .json(&json!({
            "websocket": {
                "proxy_address_header": "x forwarded for"
            }
        }))
        .send()
        .await
        .expect("put invalid header");
    assert_eq!(bad_hdr.status(), StatusCode::BAD_REQUEST);
}
