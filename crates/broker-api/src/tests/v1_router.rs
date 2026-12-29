use super::*;
use crate::admin_users::AdminRole;
use crate::v5::api_keys::{
    access_for_path, key_decision, KeyDecision, KeyGrant, KeyRole, PathAccess,
};

#[test]
fn access_for_path_has_v1_and_v5_parity() {
    let cases = [
        ("mt/ns/t1", PathAccess::AdminScope("system")),
        ("certs/ns/t1/list", PathAccess::Scope("system")),
        ("publish", PathAccess::Scope("publish")),
        ("logout", PathAccess::BearerOnly),
        ("api_key", PathAccess::BearerOnly),
        ("auth/users", PathAccess::Scope("access_control")),
        ("config/validate", PathAccess::Scope("system")),
        ("licence/status", PathAccess::Closed),
        ("prometheus/node", PathAccess::Scope("monitoring")),
    ];
    for (suffix, expected) in cases {
        let v1 = format!("/api/v1/{suffix}");
        assert_eq!(access_for_path(&v1), expected, "v1 path {v1}");
    }
}

#[test]
fn key_decision_enforces_publisher_scope_on_v1_paths() {
    let publisher = KeyGrant {
        role: KeyRole::Publisher,
        scopes: None,
    };
    assert_eq!(
        key_decision(&publisher, "/api/v1/publish"),
        KeyDecision::Allowed
    );
    assert_eq!(
        key_decision(&publisher, "/api/v1/mt/ns/t1"),
        KeyDecision::Forbidden
    );
}

#[tokio::test]
async fn v1_router_scaffold_preserves_existing_routes() {
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let (health_status, health_body) = server
        .request_raw("GET /healthz HTTP/1.0\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await;
    assert_eq!(
        health_status, 200,
        "unexpected /healthz body: {health_body}"
    );

    let (nodes_status, _nodes_body) = server.get_auth("/api/v1/nodes", &token).await;
    assert_eq!(nodes_status, 200);

    let (status_code, status_body) = server.get_auth("/api/v1/status?format=json", &token).await;
    assert_eq!(status_code, 200);
    assert!(
        status_body.is_object() || status_body.is_string(),
        "unexpected /api/v1/status body: {status_body}"
    );
}

#[tokio::test]
async fn v1_mt_and_certs_lifecycle_and_auth() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    let (status, _body) = server
        .post_auth("/api/v1/mt/ns/acme", json!({}), &admin)
        .await;
    assert_eq!(status, 204);

    let (status, _body) = server
        .post_auth("/api/v1/mt/ns/acme", json!({}), &admin)
        .await;
    assert_eq!(status, 409);

    let (status, list_body) = server.get_auth("/api/v1/mt/managed_ns_list", &admin).await;
    assert_eq!(status, 200);
    let ids = list_body.as_array().expect("managed_ns_list array");
    assert!(
        ids.iter().any(|item| item.as_str() == Some("acme")),
        "expected acme in managed_ns_list: {list_body}"
    );

    for path in [
        "/api/v1/mt/ns/acme/config",
        "/api/v1/mt/ns/acme/client_count",
        "/api/v1/mt/ns/acme/metrics",
    ] {
        let (status, _body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path}");
    }

    let (status, _body) = server.get_auth("/api/v1/certs/global/list", &admin).await;
    assert_eq!(status, 200);

    let (status, _body) = server.get_auth("/api/v1/certs/ns/acme/list", &admin).await;
    assert_eq!(status, 200);

    let (status, _body) = server.get("/api/v1/certs/global/list").await;
    assert_eq!(status, 401);

    let (status, _body) = server.delete_auth("/api/v1/mt/ns/acme", &admin).await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn v1_mt_create_rejects_reserved_namespace_names() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for reserved in ["global", "default"] {
        let path = format!("/api/v1/mt/ns/{reserved}");
        let (status, _body) = server.post_auth(&path, json!({}), &admin).await;
        assert_eq!(status, 400, "reserved namespace {reserved} must return 400");
    }
}

#[tokio::test]
async fn v1_mqtt_reads_publish_and_auth() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in ["/api/v1/clients_v2", "/api/v1/topics"] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
        assert!(
            body.get("data").and_then(Value::as_array).is_some(),
            "GET {path} data array: {body}"
        );
        assert!(body.get("meta").is_some(), "GET {path} meta: {body}");
    }

    let (status, subs_body) = server.get_auth("/api/v1/subscriptions", &admin).await;
    assert_eq!(status, 200, "GET /api/v1/subscriptions body={subs_body}");
    assert!(
        subs_body.as_array().is_some(),
        "GET /api/v1/subscriptions bare array: {subs_body}"
    );

    let (status, count_body) = server.get_auth("/api/v1/sessions_count", &admin).await;
    assert_eq!(status, 200, "GET /api/v1/sessions_count body={count_body}");
    assert_eq!(
        count_body.as_str(),
        Some("0"),
        "unexpected sessions_count: {count_body}"
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/publish",
            json!({"topic": "v1/test", "payload": "hi", "qos": 0}),
            &admin,
        )
        .await;
    assert_eq!(status, 202, "POST /api/v1/publish body={body}");
    assert_eq!(body.get("reason_code").and_then(Value::as_u64), Some(16));
    assert_eq!(
        body.get("message").and_then(Value::as_str),
        Some("no_matching_subscribers")
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/publish/bulk",
            json!([{"topic": "v1/test", "payload": "hi", "qos": 0}]),
            &admin,
        )
        .await;
    assert_eq!(status, 202, "POST /api/v1/publish/bulk body={body}");

    let (status, _body) = server
        .post(
            "/api/v1/publish",
            json!({"topic": "v1/test", "payload": "hi", "qos": 0}),
        )
        .await;
    assert_eq!(status, 401);

    let (status, body) = server
        .get_auth("/api/v1/nodes/indra@127.0.0.1/clients/missing", &admin)
        .await;
    assert_eq!(status, 404, "GET node client body={body}");
    assert_eq!(
        body.get("code").and_then(Value::as_str),
        Some("CLIENTID_NOT_FOUND")
    );

    let (status, body) = server.get_auth("/api/v1/clients", &admin).await;
    assert_eq!(status, 200, "native GET /api/v1/clients body={body}");
}

#[tokio::test]
async fn v1_mqtt_parameterized_and_mutating_routes_reach_handlers() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    let (status, body) = server
        .post_auth("/api/v1/clients/kickout/bulk", json!(["missing"]), &admin)
        .await;
    assert_eq!(status, 204, "POST kickout/bulk body={body}");

    let (status, body) = server
        .get_auth("/api/v1/clients/missing/subscriptions", &admin)
        .await;
    assert_eq!(status, 404, "GET client subscriptions body={body}");
    assert_eq!(
        body.get("code").and_then(Value::as_str),
        Some("CLIENTID_NOT_FOUND")
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/clients/missing/subscribe",
            json!({"topic": "v1/sub", "qos": 0}),
            &admin,
        )
        .await;
    assert_eq!(status, 404, "POST client subscribe body={body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/clients/missing/subscribe/bulk",
            json!([{"topic": "v1/sub", "qos": 0}]),
            &admin,
        )
        .await;
    assert_eq!(status, 404, "POST client subscribe/bulk body={body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/clients/missing/unsubscribe",
            json!({"topic": "v1/sub"}),
            &admin,
        )
        .await;
    assert_eq!(status, 404, "POST client unsubscribe body={body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/clients/missing/unsubscribe/bulk",
            json!([{"topic": "v1/sub"}]),
            &admin,
        )
        .await;
    assert_eq!(status, 404, "POST client unsubscribe/bulk body={body}");

    for path in [
        "/api/v1/clients/missing/mqueue_messages",
        "/api/v1/clients/missing/authorization/cache",
        "/api/v1/clients/missing/inflight_messages",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 404, "GET {path} body={body}");
    }

    let (status, body) = server
        .delete_auth("/api/v1/clients/missing/authorization/cache", &admin)
        .await;
    assert_eq!(status, 404, "DELETE authz cache body={body}");

    let (status, body) = server
        .put_auth(
            "/api/v1/clients/missing/keepalive",
            json!({"interval": 60}),
            &admin,
        )
        .await;
    assert_eq!(status, 404, "PUT keepalive body={body}");

    let (status, body) = server.get_auth("/api/v1/topics/missing", &admin).await;
    assert_eq!(status, 404, "GET topic body={body}");
    assert_eq!(
        body.get("code").and_then(Value::as_str),
        Some("TOPIC_NOT_FOUND")
    );
}

#[tokio::test]
async fn v1_mqtt_retainer_delayed_rewrite_and_metrics_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    let (status, body) = server
        .post_auth(
            "/api/v1/publish",
            json!({
                "topic": "sensors/lab/temp",
                "payload": "22.5",
                "qos": 0,
                "retain": true
            }),
            &admin,
        )
        .await;
    assert_eq!(status, 202, "POST retained /api/v1/publish body={body}");

    let (status, body) = server
        .get_auth(
            "/api/v1/mqtt/retainer/messages?topic=sensors/%2B/temp",
            &admin,
        )
        .await;
    assert_eq!(status, 200, "GET retainer wildcard body={body}");
    let topics: Vec<&str> = body
        .get("data")
        .and_then(Value::as_array)
        .expect("retainer data array")
        .iter()
        .filter_map(|item| item.get("topic").and_then(Value::as_str))
        .collect();
    assert!(
        topics.contains(&"sensors/lab/temp"),
        "expected sensors/lab/temp in {topics:?}"
    );

    let (status, body) = server
        .get_auth(
            "/api/v1/mqtt/retainer/messages?topic=sensors/%23/bad",
            &admin,
        )
        .await;
    assert_eq!(status, 400, "invalid wildcard filter body={body}");

    let (status, body) = server
        .delete_auth("/api/v1/mqtt/retainer/message/sensors%2Flab%2Ftemp", &admin)
        .await;
    assert_eq!(status, 204, "DELETE retainer message body={body}");

    let (status, body) = server
        .delete_auth("/api/v1/mqtt/retainer/message/sensors%2Flab%2Ftemp", &admin)
        .await;
    assert_eq!(status, 404, "DELETE missing retainer message body={body}");

    for path in [
        "/api/v1/mqtt/delayed",
        "/api/v1/mqtt/delayed/messages",
        "/api/v1/mqtt/auto_subscribe",
        "/api/v1/mqtt/topic_rewrite",
        "/api/v1/mqtt/topic_metrics2",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }
}

#[tokio::test]
async fn v1_listeners_banned_and_slow_subscriptions_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in ["/api/v1/listeners", "/api/v1/listeners_status"] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }

    let (status, body) = server
        .post_auth(
            "/api/v1/listeners",
            json!({"name": "extra", "type": "tcp", "bind": "127.0.0.1:1889"}),
            &admin,
        )
        .await;
    assert_eq!(
        status, 400,
        "POST /api/v1/listeners must refuse runtime creation: {body}"
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/banned",
            json!({"as": "clientid", "who": "bad-cli"}),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "POST /api/v1/banned body={body}");

    let (status, body) = server.get_auth("/api/v1/banned", &admin).await;
    assert_eq!(status, 200, "GET /api/v1/banned body={body}");
    let banned_ids: Vec<&str> = body
        .get("data")
        .and_then(Value::as_array)
        .expect("banned data array")
        .iter()
        .filter_map(|item| item.get("who").and_then(Value::as_str))
        .collect();
    assert!(
        banned_ids.contains(&"bad-cli"),
        "expected bad-cli in {banned_ids:?}"
    );

    let (status, body) = server
        .delete_auth("/api/v1/banned/clientid/bad-cli", &admin)
        .await;
    assert_eq!(
        status, 204,
        "DELETE /api/v1/banned/clientid/bad-cli body={body}"
    );

    for path in [
        "/api/v1/slow_subscriptions",
        "/api/v1/slow_subscriptions/settings",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }
}

#[tokio::test]
async fn tenant_rules_and_connectors_isolation_and_native_helpers_denied() {
    let (server, state) = TestServer::start().await;
    state
        .admin_users
        .create(
            "tenant-a",
            "Tenant-a-pass!",
            AdminRole::TenantAdministrator("t1".to_string()),
            "tenant a admin",
        )
        .expect("create tenant a admin");
    state
        .admin_users
        .create(
            "tenant-b",
            "Tenant-b-pass!",
            AdminRole::TenantAdministrator("t2".to_string()),
            "tenant b admin",
        )
        .expect("create tenant b admin");
    let token_a = state
        .tokens
        .issue("tenant-a", AdminRole::TenantAdministrator("t1".to_string()));
    let token_b = state
        .tokens
        .issue("tenant-b", AdminRole::TenantAdministrator("t2".to_string()));

    // Read-only rule engine catalogue routes are open to tenants.
    for path in ["/api/v1/rules/functions", "/api/v1/rules/sources"] {
        let (status, _body) = server.get_auth(path, &token_a).await;
        assert_eq!(status, 200, "tenant must reach GET {path}");
    }
    // Native global rule helpers and direct-sink routes stay denied to tenants.
    for path in ["/api/v1/direct/connectors"] {
        let (status, _body) = server.get_auth(path, &token_a).await;
        assert_eq!(status, 403, "tenant must be denied GET {path}");
    }
    let (test_status, _body) = server
        .post_auth("/api/v1/rules/test", json!({}), &token_a)
        .await;
    assert_eq!(
        test_status, 403,
        "tenant must be denied POST /api/v1/rules/test"
    );

    let (conn_status, _conn_body) = server.get_auth("/api/v1/connectors", &token_a).await;
    assert_eq!(conn_status, 200, "tenant must reach GET /api/v1/connectors");

    // Tenant A and Tenant B create rules via /api/v1/rules and only see their own.
    let (status_a, body_a) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "id": "rule-t1",
                "name": "rule-t1",
                "sql": "SELECT * FROM \"t/1\"",
                "actions": []
            }),
            &token_a,
        )
        .await;
    assert_eq!(status_a, 201, "tenant A create rule body={body_a}");

    let (status_b, body_b) = server
        .post_auth(
            "/api/v1/rules",
            json!({
                "id": "rule-t2",
                "name": "rule-t2",
                "sql": "SELECT * FROM \"t/2\"",
                "actions": []
            }),
            &token_b,
        )
        .await;
    assert_eq!(status_b, 201, "tenant B create rule body={body_b}");

    let (list_status_a, list_a) = server.get_auth("/api/v1/rules", &token_a).await;
    assert_eq!(list_status_a, 200, "tenant A list rules body={list_a}");
    let items_a = list_a["data"]
        .as_array()
        .expect("tenant A rules data array");
    assert!(
        items_a.iter().any(|r| r["id"] == "rule-t1"),
        "tenant A should see rule-t1: {list_a}"
    );
    assert!(
        !items_a.iter().any(|r| r["id"] == "rule-t2"),
        "tenant A must not see tenant B rule-t2: {list_a}"
    );
}

#[tokio::test]
async fn v1_mt_pagination_link_headers_use_v1_prefix() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for ns in ["page-ns-a", "page-ns-b"] {
        let (status, _) = server
            .post_auth(&format!("/api/v1/mt/ns/{ns}"), json!({}), &admin)
            .await;
        assert_eq!(status, 204, "create {ns}");
    }

    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", server.port))
        .await
        .expect("connect test server");
    let req = format!(
        "GET /api/v1/mt/managed_ns_list?limit=1 HTTP/1.0\r\nHost: test\r\nAuthorization: Bearer {admin}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write request");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read response");
    let raw = String::from_utf8(buf).expect("UTF-8 response");
    let (head, _body) = raw.split_once("\r\n\r\n").expect("header/body split");
    let link_line = head
        .lines()
        .find(|line| line.to_ascii_lowercase().starts_with("link:"))
        .expect("Link header must be present");
    assert!(
        link_line.contains("/api/v1/mt/managed_ns_list?"),
        "expected /api/v1/mt/ Link header, got: {link_line}"
    );
    assert!(
        !link_line.contains(concat!("/api/", "v5")),
        "Link header must not contain legacy v5 prefix: {link_line}"
    );
}

#[tokio::test]
async fn native_v1_auth_config_licence_and_nodes_keep_access_rules() {
    let (server, state) = TestServer::start().await;
    let admin = server.login_as_admin().await;
    let valid_snapshot = json!({"snapshot": (*state.config.snapshot()).clone()});

    let (status, _body) = server.get_auth("/api/v1/nodes", &admin).await;
    assert_eq!(status, 200);

    let (status, _body) = server.get_auth("/api/v1/auth/users", &admin).await;
    assert_eq!(status, 200);

    let (status, _body) = server
        .post_auth("/api/v1/config/validate", valid_snapshot.clone(), &admin)
        .await;
    assert_ne!(status, 403);

    let (status, _body) = server.get_auth("/api/v1/licence/status", &admin).await;
    assert_eq!(status, 200);

    let (key_id, key_secret) = make_key(
        &server,
        &admin,
        json!({
            "name": "v1-access-check",
            "role": "administrator",
            "scopes": ["cluster_operations", "access_control", "system"]
        }),
    )
    .await;

    let (status, _body) = server
        .get_basic("/api/v1/nodes", &key_id, &key_secret)
        .await;
    assert_eq!(status, 200);

    let (status, _body) = server
        .get_basic("/api/v1/auth/users", &key_id, &key_secret)
        .await;
    assert_eq!(status, 200);

    let (status, _body) = server
        .post_basic(
            "/api/v1/config/validate",
            valid_snapshot,
            &key_id,
            &key_secret,
        )
        .await;
    assert_ne!(status, 403);

    let (status, _body) = server
        .get_basic("/api/v1/licence/status", &key_id, &key_secret)
        .await;
    assert_eq!(status, 403);
}

#[tokio::test]
async fn v1_integration_rule_engine_events_test_and_metrics_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    let (status, body) = server.get_auth("/api/v1/rule_engine", &admin).await;
    assert_eq!(status, 200, "GET /api/v1/rule_engine body={body}");

    let (status, body) = server.get_auth("/api/v1/rule_events", &admin).await;
    assert_eq!(status, 200, "GET /api/v1/rule_events body={body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/rule_test",
            json!({
                "sql": "SELECT payload FROM \"t/#\"",
                "topic": "t/1",
                "payload": "{\"temp\":1}",
            }),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "POST /api/v1/rule_test body={body}");
    assert_eq!(body["matched"], json!(true), "rule_test body={body}");

    let (status, body) = server
        .get_auth("/api/v1/rules/nonexistent/metrics", &admin)
        .await;
    assert_eq!(
        status, 404,
        "GET /api/v1/rules/nonexistent/metrics body={body}"
    );
}

#[tokio::test]
async fn v1_login_password_rotation_authn_authz_and_logout() {
    let (server, _state) = TestServer::start().await;

    let (status, login_body) = server
        .post(
            "/api/v1/login",
            json!({"username": "admin", "password": "public"}),
        )
        .await;
    assert_eq!(status, 200, "POST /api/v1/login body={login_body}");
    assert_eq!(login_body["must_change_password"], json!(true));
    let token = login_body["token"]
        .as_str()
        .expect("login token")
        .to_string();

    let (status, body) = server.get_auth("/api/v1/current_user", &token).await;
    assert_eq!(status, 200, "GET /api/v1/current_user body={body}");

    let (status, body) = server.get_auth("/api/v1/users", &token).await;
    assert_eq!(
        status, 403,
        "GET /api/v1/users before change_pwd body={body}"
    );
    assert_eq!(body["code"], json!("PASSWORD_CHANGE_REQUIRED"));

    let (status, body) = server
        .put_auth(
            "/api/v1/users/admin/change_pwd",
            json!({"old_pwd": "public", "new_pwd": "Adm1n-test-pass!"}),
            &token,
        )
        .await;
    assert_eq!(
        status, 204,
        "PUT /api/v1/users/admin/change_pwd body={body}"
    );

    for path in [
        "/api/v1/users",
        "/api/v1/user_scopes",
        "/api/v1/authentication",
        "/api/v1/authorization/sources",
    ] {
        let (status, body) = server.get_auth(path, &token).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }

    let (status, body) = server.post_auth("/api/v1/logout", json!({}), &token).await;
    assert!(
        status == 200 || status == 204,
        "POST /api/v1/logout status={status} body={body}"
    );
}

#[tokio::test]
async fn v1_sso_mfa_api_keys_and_audit_routes() {
    let (server, state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    // Public SSO discovery route works unauthenticated.
    let (status, body) = server.get("/api/v1/sso/running").await;
    assert_eq!(status, 200, "GET /api/v1/sso/running body={body}");

    // Remaining 5 public SSO routes dispatch to v5::sso handlers (never bare 404).
    let (status, body) = server
        .post("/api/v1/sso/login/missing-backend", json!({}))
        .await;
    assert_eq!(status, 404, "POST /api/v1/sso/login/:backend body={body}");
    assert_eq!(
        body["code"],
        json!("BACKEND_NOT_FOUND"),
        "expected handler JSON on /sso/login/:backend: {body}"
    );

    let (status, body) = server
        .get("/api/v1/sso/oidc/callback?backend=missing-backend")
        .await;
    assert!(
        status == 400 || status == 404,
        "GET /api/v1/sso/oidc/callback status={status} body={body}"
    );
    assert!(
        body.get("code").and_then(Value::as_str).is_some(),
        "expected handler JSON on /sso/oidc/callback: {body}"
    );

    let (status, body) = server.post("/api/v1/sso/saml/acs", json!({})).await;
    assert!(
        status == 400 || status == 404,
        "POST /api/v1/sso/saml/acs status={status} body={body}"
    );
    assert!(
        body.get("code").and_then(Value::as_str).is_some(),
        "expected handler JSON on /sso/saml/acs: {body}"
    );

    let (status, body) = server
        .get("/api/v1/sso/saml/metadata?backend=missing-backend")
        .await;
    assert!(
        status == 400 || status == 404,
        "GET /api/v1/sso/saml/metadata status={status} body={body}"
    );
    assert!(
        body.get("code").and_then(Value::as_str).is_some(),
        "expected handler JSON on /sso/saml/metadata: {body}"
    );

    let (status, body) = server.post("/api/v1/sso/token_exchange", json!({})).await;
    assert_eq!(status, 400, "POST /api/v1/sso/token_exchange body={body}");
    assert_eq!(body["code"], json!("BAD_REQUEST"));

    // Protected collection reads.
    for path in ["/api/v1/sso", "/api/v1/api_key_scopes", "/api/v1/audit"] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }

    // SSO backend CRUD lifecycle.
    let (status, body) = server
        .put_auth(
            "/api/v1/sso/v1-test-oidc",
            json!({
                "enable": false,
                "config": {
                    "issuer": "https://idp.example.invalid",
                    "client_secret": "v1-test-secret",
                },
            }),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "PUT /api/v1/sso/v1-test-oidc body={body}");
    assert_eq!(body["backend"], json!("v1-test-oidc"));

    let (status, body) = server.get_auth("/api/v1/sso/v1-test-oidc", &admin).await;
    assert_eq!(status, 200, "GET /api/v1/sso/v1-test-oidc body={body}");

    let (status, body) = server.delete_auth("/api/v1/sso/v1-test-oidc", &admin).await;
    assert_eq!(status, 204, "DELETE /api/v1/sso/v1-test-oidc body={body}");

    let (status, body) = server.get_auth("/api/v1/sso/v1-test-oidc", &admin).await;
    assert_eq!(
        status, 404,
        "GET deleted /api/v1/sso/v1-test-oidc body={body}"
    );
    assert_eq!(body["code"], json!("BACKEND_NOT_FOUND"));

    // Protected MFA self-service routes: 401 unauthenticated, handler dispatch authenticated.
    for path in [
        "/api/v1/sso/mfa/setup",
        "/api/v1/sso/mfa/setup_info",
        "/api/v1/sso/mfa/verify",
    ] {
        let (status, body) = server.post(path, json!({"username": "admin"})).await;
        assert_eq!(status, 401, "unauthenticated POST {path} body={body}");
    }

    let (status, setup) = server
        .post_auth(
            "/api/v1/sso/mfa/setup",
            json!({"username": "admin"}),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "POST /api/v1/sso/mfa/setup body={setup}");
    let secret = crate::mfa_totp::base32_decode(setup["secret"].as_str().expect("mfa secret"))
        .expect("base32 secret");

    let (status, info) = server
        .post_auth(
            "/api/v1/sso/mfa/setup_info",
            json!({"username": "admin"}),
            &admin,
        )
        .await;
    assert_eq!(status, 400, "POST /api/v1/sso/mfa/setup_info body={info}");
    assert_eq!(info["code"], json!("BAD_REQUEST"));

    let (status, info) = server
        .post_auth(
            "/api/v1/sso/mfa/setup_info",
            json!({
                "backend": "oidc",
                "setup_token": "v1-token",
                "username": "admin",
            }),
            &admin,
        )
        .await;
    assert_eq!(status, 401, "POST /api/v1/sso/mfa/setup_info body={info}");
    assert_eq!(info["code"], json!("UNAUTHORIZED"));

    let step = crate::mfa_totp::totp_counter(crate::mfa_totp::unix_now_secs());
    let (status, verify_body) = server
        .post_auth(
            "/api/v1/sso/mfa/verify",
            json!({
                "username": "admin",
                "code": crate::mfa_totp::totp_code(&secret, step),
            }),
            &admin,
        )
        .await;
    assert_eq!(
        status, 200,
        "POST /api/v1/sso/mfa/verify body={verify_body}"
    );
    assert!(
        state
            .admin_users
            .mfa_status("admin")
            .expect("admin mfa")
            .enabled
    );

    // API key mint, read, use, bearer-only guard, update, and revoke.
    let (status, created) = server
        .post_auth(
            "/api/v1/api_key",
            json!({
                "name": "v1-api-key-test",
                "role": "administrator",
                "scopes": ["system"],
            }),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "POST /api/v1/api_key body={created}");
    let api_key = created["api_key"]
        .as_str()
        .expect("api_key field")
        .to_string();
    let api_secret = created["api_secret"]
        .as_str()
        .expect("api_secret field")
        .to_string();

    let (status, body) = server
        .get_auth("/api/v1/api_key/v1-api-key-test", &admin)
        .await;
    assert_eq!(status, 200, "GET /api/v1/api_key/:name body={body}");

    let (status, body) = server
        .get_basic("/api/v1/mt/managed_ns_list", &api_key, &api_secret)
        .await;
    assert_eq!(
        status, 200,
        "GET /api/v1/mt/managed_ns_list with API key body={body}"
    );

    let (status, body) = server
        .get_basic("/api/v1/api_key", &api_key, &api_secret)
        .await;
    assert_eq!(
        status, 403,
        "GET /api/v1/api_key must refuse API key auth: {body}"
    );

    let (status, body) = server
        .put_auth(
            "/api/v1/api_key/v1-api-key-test",
            json!({"desc": "updated description", "enable": true}),
            &admin,
        )
        .await;
    assert_eq!(status, 200, "PUT /api/v1/api_key/:name body={body}");
    assert_eq!(body["desc"], json!("updated description"));

    let (status, body) = server
        .delete_auth("/api/v1/api_key/v1-api-key-test", &admin)
        .await;
    assert_eq!(status, 204, "DELETE /api/v1/api_key/:name body={body}");
}

#[tokio::test]
async fn v1_integration_connectors_actions_and_sources_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in [
        "/api/v1/actions",
        "/api/v1/actions_summary",
        "/api/v1/action_types",
        "/api/v1/sources",
        "/api/v1/sources_summary",
        "/api/v1/source_types",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }

    for path in ["/api/v1/connectors_probe", "/api/v1/actions_probe"] {
        let (status, body) = server
            .post_auth(path, json!({"type": "console"}), &admin)
            .await;
        assert_eq!(status, 204, "POST {path} body={body}");
    }

    let (status, body) = server
        .get_auth("/api/v1/connectors/missing-id", &admin)
        .await;
    assert_eq!(status, 404, "GET /api/v1/connectors/missing-id body={body}");
}

#[tokio::test]
async fn v1_integration_transformations_schemas_and_validations_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in [
        "/api/v1/message_transformations",
        "/api/v1/schemas",
        "/api/v1/schema_registry",
        "/api/v1/schema_validations",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }

    for path in [
        "/api/v1/schema_registry/no-such-schema",
        "/api/v1/message_transformations/transformation/no-such-tx",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 404, "GET {path} body={body}");
    }
}

#[tokio::test]
async fn v1_integration_ai_queues_streams_and_gateways_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in [
        "/api/v1/ai/providers",
        "/api/v1/ai/completion_profiles",
        "/api/v1/queues",
        "/api/v1/queues/config",
        "/api/v1/streams",
        "/api/v1/streams/config",
        "/api/v1/gateways",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }

    for path in [
        "/api/v1/queue/missing",
        "/api/v1/stream/missing",
        "/api/v1/gateways/missing",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 404, "GET {path} body={body}");
    }
}

#[tokio::test]
async fn v1_ops_public_status_and_rebalance_availability_routes() {
    let (server, _state) = TestServer::start().await;

    let (status, body) = server
        .request_raw("GET /api/v1/status HTTP/1.0\r\nHost: test\r\nConnection: close\r\n\r\n")
        .await;
    assert_eq!(status, 200, "GET /api/v1/status raw body={body}");

    let (status, body) = server.get("/api/v1/status?format=json").await;
    assert_eq!(status, 200, "GET /api/v1/status?format=json body={body}");

    let (status, body) = server
        .get("/api/v1/load_rebalance/availability_check")
        .await;
    assert_eq!(
        status, 200,
        "GET /api/v1/load_rebalance/availability_check body={body}"
    );
}

#[tokio::test]
async fn v1_ops_protected_cluster_configs_license_and_system_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in [
        "/api/v1/cluster",
        "/api/v1/configs",
        "/api/v1/configs/global_zone",
        "/api/v1/license",
        "/api/v1/error_codes",
        "/api/v1/features",
        "/api/v1/telemetry/status",
        "/api/v1/opentelemetry",
        "/api/v1/node_eviction/status",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }
}

#[tokio::test]
async fn v1_ops_prometheus_node_exposition_and_tenant_guard() {
    let (server, state) = TestServer::start().await;
    let admin = server.login_as_admin().await;
    let client = reqwest::Client::new();

    let node_url = format!("http://127.0.0.1:{}/api/v1/prometheus/node", server.port);
    let resp = client
        .get(&node_url)
        .bearer_auth(&admin)
        .send()
        .await
        .expect("GET /api/v1/prometheus/node");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert_eq!(content_type, "text/plain; version=0.0.4");
    let body = resp.text().await.expect("prometheus/node body");
    assert!(
        body.contains("indramqtt_"),
        "expected indramqtt_ metrics in body, got: {body}"
    );

    state
        .admin_users
        .create(
            "tenant-prom",
            "Tenant-prom-pass!",
            AdminRole::TenantAdministrator("t1".to_string()),
            "tenant admin",
        )
        .expect("create tenant admin");
    let tenant_token = state.tokens.issue(
        "tenant-prom",
        AdminRole::TenantAdministrator("t1".to_string()),
    );

    let tenant_node_resp = client
        .get(&node_url)
        .bearer_auth(&tenant_token)
        .send()
        .await
        .expect("tenant GET /api/v1/prometheus/node");
    assert_eq!(tenant_node_resp.status(), reqwest::StatusCode::FORBIDDEN);

    let ns_url = format!(
        "http://127.0.0.1:{}/api/v1/prometheus/namespaced_stats",
        server.port
    );
    let tenant_ns_resp = client
        .get(&ns_url)
        .bearer_auth(&tenant_token)
        .send()
        .await
        .expect("tenant GET /api/v1/prometheus/namespaced_stats");
    assert_eq!(tenant_ns_resp.status(), reqwest::StatusCode::OK);
}

#[tokio::test]
async fn v1_ops_monitoring_trace_and_backup_routes() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in [
        "/api/v1/alarms",
        "/api/v1/monitor",
        "/api/v1/monitor_current",
        "/api/v1/stats",
        "/api/v1/prometheus",
        "/api/v1/tracing",
        "/api/v1/trace",
        "/api/v1/data/files",
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 200, "GET {path} body={body}");
    }

    let (export_status, export_body) = server
        .post_auth("/api/v1/data/export", json!({}), &admin)
        .await;
    assert_eq!(
        export_status, 200,
        "POST /api/v1/data/export body={export_body}"
    );

    let (files_status, files_body) = server.get_auth("/api/v1/data/files", &admin).await;
    assert_eq!(
        files_status, 200,
        "GET /api/v1/data/files body={files_body}"
    );
    let filename = files_body["data"]
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|item| item["filename"].as_str())
        .expect("exported backup filename in /api/v1/data/files");

    let client = reqwest::Client::new();
    let download_url = format!(
        "http://127.0.0.1:{}/api/v1/data/files/{filename}",
        server.port
    );
    let download_resp = client
        .get(&download_url)
        .bearer_auth(&admin)
        .send()
        .await
        .expect("GET /api/v1/data/files/:filename");
    assert_eq!(download_resp.status(), reqwest::StatusCode::OK);
    let bytes = download_resp.bytes().await.expect("backup file bytes");
    assert!(
        bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b,
        "expected gzip magic header [0x1f, 0x8b], got len={}",
        bytes.len()
    );
}

#[tokio::test]
async fn v1_direct_sink_routes_allow_super_admin_and_deny_tenant() {
    let (server, state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    let (conn_status, conn_body) = server.get_auth("/api/v1/direct/connectors", &admin).await;
    assert_eq!(
        conn_status, 200,
        "GET /api/v1/direct/connectors body={conn_body}"
    );

    let (create_status, create_body) = server
        .post_auth(
            "/api/v1/direct/rules",
            json!({
                "name": "direct-rule-test",
                "topic_filter": "sensors/#"
            }),
            &admin,
        )
        .await;
    assert_eq!(
        create_status, 201,
        "POST /api/v1/direct/rules body={create_body}"
    );
    let rule_id = create_body["id"]
        .as_str()
        .expect("created direct rule id")
        .to_string();

    let (list_status, list_body) = server.get_auth("/api/v1/direct/rules", &admin).await;
    assert_eq!(
        list_status, 200,
        "GET /api/v1/direct/rules body={list_body}"
    );

    let rule_path = format!("/api/v1/direct/rules/{rule_id}");
    let (get_status, get_body) = server.get_auth(&rule_path, &admin).await;
    assert_eq!(get_status, 200, "GET {rule_path} body={get_body}");

    state
        .admin_users
        .create(
            "tenant-direct",
            "Tenant-direct-pass!",
            AdminRole::TenantAdministrator("t1".to_string()),
            "tenant admin",
        )
        .expect("create tenant admin");
    let tenant_token = state.tokens.issue(
        "tenant-direct",
        AdminRole::TenantAdministrator("t1".to_string()),
    );

    for path in [
        "/api/v1/direct/connectors",
        "/api/v1/direct/rules",
        rule_path.as_str(),
    ] {
        let (status, body) = server.get_auth(path, &tenant_token).await;
        assert_eq!(status, 403, "tenant GET {path} body={body}");
    }
}

#[tokio::test]
async fn removed_v5_routes_return_404() {
    let (server, _state) = TestServer::start().await;
    let admin = server.login_as_admin().await;

    for path in [
        concat!("/api/", "v5/status"),
        concat!("/api/", "v5/clients"),
        concat!("/api/", "v5/rules"),
    ] {
        let (status, body) = server.get_auth(path, &admin).await;
        assert_eq!(status, 404, "GET {path} body={body}");
    }
}
