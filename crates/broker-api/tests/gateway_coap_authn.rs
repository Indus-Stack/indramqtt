//! Tests for `/api/v5/gateways/:name/authentication` HTTP API.

use std::sync::Arc;

use broker_api::admin_users::AdminRole;
use broker_api::ApiState;
use reqwest::StatusCode;
use serde_json::json;

async fn start_server() -> (String, ApiState, String) {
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

    let app = broker_api::router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let port = listener.local_addr().expect("local addr").port();
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve test app");
    });
    (format!("http://127.0.0.1:{port}"), state, token)
}

#[tokio::test]
async fn test_gateway_coap_authn_crud_lifecycle() {
    let (base, _state, token) = start_server().await;
    let client = reqwest::Client::new();
    let url = format!("{base}/api/v5/gateways/coap/authentication");

    // Clean any previous test state via DELETE endpoint
    let _ = client.delete(&url).bearer_auth(&token).send().await;

    // 1. GET returns 404 NOT_FOUND when authentication is not configured
    let res = client
        .get(&url)
        .bearer_auth(&token)
        .send()
        .await
        .expect("get authn");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");

    // 2. PUT returns 404 NOT_FOUND when authentication is not configured
    let update_body = json!({
        "mechanism": "password_based",
        "backend": "built_in_database",
        "user_id_type": "username"
    });
    let res = client
        .put(&url)
        .bearer_auth(&token)
        .json(&update_body)
        .send()
        .await
        .expect("put authn");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");

    // 3. DELETE returns 404 NOT_FOUND when authentication is not configured
    let res = client
        .delete(&url)
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete authn");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");

    // POST with invalid configuration returns 400 BAD_REQUEST
    let invalid_config = json!({
        "mechanism": "unsupported",
        "backend": "invalid_backend"
    });
    let res = client
        .post(&url)
        .bearer_auth(&token)
        .json(&invalid_config)
        .send()
        .await
        .expect("post invalid authn");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // 4. POST enables authentication and returns 201 CREATED
    let create_body = json!({
        "mechanism": "password_based",
        "backend": "built_in_database",
        "user_id_type": "username"
    });
    let res = client
        .post(&url)
        .bearer_auth(&token)
        .json(&create_body)
        .send()
        .await
        .expect("post authn");
    assert_eq!(res.status(), StatusCode::CREATED);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["backend"], "built_in_database");
    assert_eq!(body["mechanism"], "password_based");
    assert_eq!(body["user_id_type"], "username");

    // 5. POST when already configured returns 400 BAD_REQUEST
    let res = client
        .post(&url)
        .bearer_auth(&token)
        .json(&create_body)
        .send()
        .await
        .expect("duplicate post");
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "BAD_REQUEST");

    // 6. GET returns 200 with active authenticator configuration
    let res = client
        .get(&url)
        .bearer_auth(&token)
        .send()
        .await
        .expect("get active authn");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["backend"], "built_in_database");

    // 7. PUT updates authenticator configuration and returns 200 OK
    let updated_config = json!({
        "mechanism": "password_based",
        "backend": "built_in_database",
        "user_id_type": "clientid"
    });
    let res = client
        .put(&url)
        .bearer_auth(&token)
        .json(&updated_config)
        .send()
        .await
        .expect("put update");
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["user_id_type"], "clientid");

    // 8. DELETE disables authentication and returns 204 NO_CONTENT
    let res = client
        .delete(&url)
        .bearer_auth(&token)
        .send()
        .await
        .expect("delete active authn");
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // 9. Subsequent GET returns 404 NOT_FOUND
    let res = client
        .get(&url)
        .bearer_auth(&token)
        .send()
        .await
        .expect("get after delete");
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = res.json().await.expect("json");
    assert_eq!(body["code"], "NOT_FOUND");
}
