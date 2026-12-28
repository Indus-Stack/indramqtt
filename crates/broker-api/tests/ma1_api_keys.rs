mod ma1_support;

use axum::http::StatusCode;
use broker_api::v5::api_keys::{KeyRole, NewApiKey};
use ma1_support::Ma1Harness;
use serde_json::{json, Value};

fn create_key(
    harness: &Ma1Harness,
    name: &str,
    namespace: Option<&str>,
    role: KeyRole,
    scopes: Option<Vec<&str>>,
) -> String {
    let mut new = NewApiKey::new(name);
    new.namespace = namespace.map(str::to_string);
    new.role = role;
    new.scopes = scopes.map(|items| items.into_iter().map(str::to_string).collect());
    let (_record, secret) = harness.state.api_keys.create(new).expect("create api key");
    secret
}

#[tokio::test]
async fn tenant_admin_api_key_is_login_only_on_collection_and_scopes_routes() {
    let harness = Ma1Harness::new();
    let admin_a_key_secret = create_key(
        &harness,
        "ma1_key_admin_a",
        Some("a"),
        KeyRole::Administrator,
        None,
    );

    let cases: [(&str, Option<Value>); 3] = [
        ("GET", None),
        ("POST", Some(json!({ "name": "ma1_should_fail" }))),
        ("GET", None),
    ];
    let uris = [
        "/api/v1/api_key",
        "/api/v1/api_key",
        "/api/v1/api_key_scopes",
    ];

    for ((method, body), uri) in cases.into_iter().zip(uris) {
        let (status, payload) = match (method, body) {
            ("GET", _) => harness.get(uri, &admin_a_key_secret).await,
            ("POST", Some(json_body)) => harness.post(uri, &admin_a_key_secret, json_body).await,
            _ => unreachable!(),
        };
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}");
        assert_eq!(payload["code"], "FORBIDDEN", "{method} {uri}");
        assert_eq!(
            payload["message"], "this operation needs the token of a user who logged in",
            "{method} {uri}"
        );
    }
}

#[tokio::test]
async fn role_only_access_stays_intact_on_api_key_item_routes() {
    let harness = Ma1Harness::new();
    let admin_a_key_secret = create_key(
        &harness,
        "ma1_item_admin_a",
        Some("a"),
        KeyRole::Administrator,
        None,
    );
    let scoped_admin_a_secret = create_key(
        &harness,
        "ma1_item_scoped_admin_a",
        Some("a"),
        KeyRole::Administrator,
        Some(vec!["connections"]),
    );
    let viewer_a_secret = create_key(
        &harness,
        "ma1_item_viewer_a",
        Some("a"),
        KeyRole::Viewer,
        None,
    );
    let publisher_a_secret = create_key(
        &harness,
        "ma1_item_publisher_a",
        Some("a"),
        KeyRole::Publisher,
        None,
    );
    let _target = create_key(
        &harness,
        "ma1_item_target_a",
        Some("a"),
        KeyRole::Viewer,
        None,
    );

    let item_uri = "/api/v1/api_key/ma1_item_target_a";

    for (label, secret) in [
        ("scoped_admin", &scoped_admin_a_secret),
        ("viewer", &viewer_a_secret),
        ("publisher", &publisher_a_secret),
    ] {
        let (status, _) = harness.get(item_uri, secret).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{label} GET");
        let (status, _) = harness
            .put(item_uri, secret, json!({ "description": "denied" }))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{label} PUT");
        let (status, _) = harness.delete(item_uri, secret).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{label} DELETE");
    }

    let (status, payload) = harness.get(item_uri, &admin_a_key_secret).await;
    assert_eq!(status, StatusCode::OK, "unscoped admin key GET");
    assert_eq!(payload["name"], "ma1_item_target_a");

    let (status, payload) = harness
        .put(
            item_uri,
            &admin_a_key_secret,
            json!({ "description": "updated by admin key" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "unscoped admin key PUT");
    assert_eq!(payload["desc"], "updated by admin key");

    let (status, _) = harness.delete(item_uri, &admin_a_key_secret).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "unscoped admin key DELETE");
}

#[tokio::test]
async fn tenant_dashboard_user_can_update_own_role_without_resending_namespace() {
    let harness = Ma1Harness::new();
    let _target = create_key(
        &harness,
        "ma1_escalate_target_a",
        Some("a"),
        KeyRole::Viewer,
        None,
    );
    let uri = "/api/v1/api_key/ma1_escalate_target_a";

    for body in [
        json!({ "role": "administrator", "namespace": "" }),
        json!({ "role": "administrator", "namespace": "b" }),
        json!({ "role": "ns:b::administrator" }),
    ] {
        let (status, payload) = harness
            .put(uri, &harness.tenant_a_token, body.clone())
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for {body}");
        assert_eq!(
            payload["code"], "FORBIDDEN",
            "expected FORBIDDEN for {body}"
        );
    }

    // Existing namespaced publisher rejection stays 400.
    let (status, payload) = harness
        .put(
            uri,
            &harness.tenant_a_token,
            json!({ "role": "ns:a::publisher" }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(payload["code"], "BAD_REQUEST");

    let (status, payload) = harness.get(uri, &harness.tenant_a_token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(payload["role"], "ns:a::viewer");
    assert_eq!(payload["namespace"], "a");

    // Role updates keep the key's bound namespace whether omitted or explicit.
    for (body, expected_role) in [
        (json!({ "role": "administrator" }), "ns:a::administrator"),
        (json!({ "role": "publisher" }), "ns:a::publisher"),
        (
            json!({ "role": "administrator", "namespace": "a" }),
            "ns:a::administrator",
        ),
        (
            json!({ "role": "publisher", "namespace": "a" }),
            "ns:a::publisher",
        ),
        (
            json!({ "role": "ns:a::administrator" }),
            "ns:a::administrator",
        ),
        (json!({ "role": "ns:a::viewer" }), "ns:a::viewer"),
    ] {
        let (status, payload) = harness
            .put(uri, &harness.tenant_a_token, body.clone())
            .await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {body}");
        assert_eq!(payload["role"], expected_role, "unexpected role for {body}");
        assert_eq!(payload["namespace"], "a", "unexpected namespace for {body}");
    }
}

#[tokio::test]
async fn tenant_dashboard_user_cannot_access_other_tenant_or_global_keys() {
    let harness = Ma1Harness::new();
    let _key_b = create_key(
        &harness,
        "ma1_other_tenant_b",
        Some("b"),
        KeyRole::Viewer,
        None,
    );
    let _key_global = create_key(
        &harness,
        "ma1_global_key",
        None,
        KeyRole::Administrator,
        None,
    );

    for name in ["ma1_other_tenant_b", "ma1_global_key"] {
        let uri = format!("/api/v1/api_key/{name}");

        let (status, _) = harness.get(&uri, &harness.tenant_a_token).await;
        assert!(
            matches!(status, StatusCode::FORBIDDEN | StatusCode::NOT_FOUND),
            "GET {name}: got {status}"
        );

        let (status, _) = harness
            .put(
                &uri,
                &harness.tenant_a_token,
                json!({ "description": "cross-tenant write" }),
            )
            .await;
        assert!(
            matches!(status, StatusCode::FORBIDDEN | StatusCode::NOT_FOUND),
            "PUT {name}: got {status}"
        );

        let (status, _) = harness.delete(&uri, &harness.tenant_a_token).await;
        assert!(
            matches!(status, StatusCode::FORBIDDEN | StatusCode::NOT_FOUND),
            "DELETE {name}: got {status}"
        );

        let (status, payload) = harness.get(&uri, &harness.admin_token).await;
        assert_eq!(status, StatusCode::OK, "global admin GET {name}");
        assert_eq!(payload["name"], name);
        assert_eq!(payload["desc"], "");
    }
}
