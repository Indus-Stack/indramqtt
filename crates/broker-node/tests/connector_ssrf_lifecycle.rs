//! Connector SSRF lifecycle over the real management HTTP API.
//!
//! Boots a real kernel and drives `PUT /api/v5/rule_engine` plus
//! `POST`/`PUT`/`DELETE /api/v5/connectors` to prove the SSRF request-filter
//! policy is enforced on create, guarded on update by target change,
//! toggled by `ssrf.enable`, and bypassed for non-HTTP/MQTT kinds.

#[path = "connector_e2e/e2e_support/mod.rs"]
#[allow(dead_code)]
mod e2e_support;

use e2e_support::TestBroker;
use reqwest::Method;
use serde_json::json;

fn ssrf_on(deny_hosts: Vec<&str>) -> serde_json::Value {
    json!({
        "ssrf": {
            "enable": true,
            "deny_hosts": deny_hosts,
        }
    })
}

async fn put_rule_engine(broker: &TestBroker, body: serde_json::Value) {
    let (status, body) = broker.api(Method::PUT, "/api/v5/rule_engine", body).await;
    assert_eq!(status, 200, "PUT /api/v5/rule_engine: {body}");
}

async fn post_connector(broker: &TestBroker, body: serde_json::Value) -> (u16, serde_json::Value) {
    broker.api(Method::POST, "/api/v5/connectors", body).await
}

async fn put_connector(
    broker: &TestBroker,
    name: &str,
    body: serde_json::Value,
) -> (u16, serde_json::Value) {
    broker
        .api(Method::PUT, &format!("/api/v5/connectors/{name}"), body)
        .await
}

async fn delete_connector(broker: &TestBroker, name: &str) -> (u16, serde_json::Value) {
    broker
        .api(
            Method::DELETE,
            &format!("/api/v5/connectors/{name}"),
            json!(null),
        )
        .await
}

async fn assert_refused(broker: &TestBroker, body: serde_json::Value, denied_host: &str) {
    let (status, resp) = post_connector(broker, body).await;
    assert_eq!(status, 400, "create must be refused: {resp}");
    assert_eq!(resp["code"], "BAD_REQUEST");
    assert!(
        resp["message"]
            .as_str()
            .unwrap_or_default()
            .contains(denied_host),
        "message must name the denied target, got: {resp}"
    );
}

async fn assert_allowed(broker: &TestBroker, body: serde_json::Value) {
    let (status, resp) = post_connector(broker, body).await;
    assert_eq!(status, 201, "create must be allowed: {resp}");
}

#[tokio::test]
async fn connector_ssrf_create_deny_and_toggle() {
    let broker = TestBroker::start("").await;

    // SSRF on: deny_hosts blocks blocked.internal for HTTP and MQTT while allowed loopback passes fast.
    put_rule_engine(
        &broker,
        json!({
            "ssrf": {
                "enable": true,
                "deny_hosts": ["blocked.internal"],
                "allow_cidrs": ["127.0.0.2/32"],
            }
        }),
    )
    .await;

    assert_refused(
        &broker,
        json!({"type": "http", "name": "conn-http-deny", "url": "http://blocked.internal/x"}),
        "blocked.internal",
    )
    .await;
    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-http-ok", "url": "http://127.0.0.2:18083/x"}),
    )
    .await;
    assert_refused(
        &broker,
        json!({"type": "mqtt", "name": "conn-mqtt-deny", "server": "blocked.internal:1883"}),
        "blocked.internal",
    )
    .await;
    assert_allowed(
        &broker,
        json!({"type": "mqtt", "name": "conn-mqtt-ok", "server": "127.0.0.2:1883"}),
    )
    .await;

    // Non-HTTP/MQTT kinds bypass the SSRF target check entirely.
    let (status, resp) = broker
        .api(
            Method::POST,
            "/api/v5/connectors",
            json!({"type": "logger", "name": "conn-logger"}),
        )
        .await;
    assert_eq!(status, 201, "logger bypasses SSRF: {resp}");

    // SSRF off: the previously denied target is now allowed.
    put_rule_engine(&broker, json!({"ssrf": {"enable": false}})).await;
    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-http-unlocked", "url": "http://blocked.internal/x"}),
    )
    .await;

    // allow_cidrs wins over deny_cidrs.
    put_rule_engine(
        &broker,
        json!({
            "ssrf": {
                "enable": true,
                "allow_cidrs": ["127.0.0.2/32"],
                "deny_cidrs": ["127.0.0.0/8"],
            }
        }),
    )
    .await;
    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-allow-cidr", "url": "http://127.0.0.2:18083/x"}),
    )
    .await;
    assert_refused(
        &broker,
        json!({"type": "http", "name": "conn-deny-cidr", "url": "http://127.0.0.1/x"}),
        "127.0.0.1",
    )
    .await;
}

#[tokio::test]
async fn connector_ssrf_update_target_changed_guard() {
    let broker = TestBroker::start("").await;

    // A connector to 127.0.0.2 while allow_cidrs permits it.
    put_rule_engine(
        &broker,
        json!({
            "ssrf": {
                "enable": true,
                "deny_hosts": ["blocked.internal"],
                "allow_cidrs": ["127.0.0.2/32"],
            }
        }),
    )
    .await;
    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-update", "url": "http://127.0.0.2:18083/x"}),
    )
    .await;

    // Tighten policy so the stored target (127.0.0.2) is now denied. An
    // unchanged-target PUT must still answer 200 (target unchanged -> skip).
    put_rule_engine(&broker, ssrf_on(vec!["127.0.0.2", "blocked.internal"])).await;
    let (status, resp) = broker
        .api(
            Method::PUT,
            "/api/v5/connectors/conn-update",
            json!({"type": "http", "name": "conn-update", "url": "http://127.0.0.2:18083/x"}),
        )
        .await;
    assert_eq!(
        status, 200,
        "unchanged target update must skip SSRF: {resp}"
    );

    // A changed target to a denied host is refused.
    let (status, resp) = broker
        .api(
            Method::PUT,
            "/api/v5/connectors/conn-update",
            json!({"type": "http", "name": "conn-update", "url": "http://blocked.internal/x"}),
        )
        .await;
    assert_eq!(
        status, 400,
        "changed target to denied host must be refused: {resp}"
    );
    assert_eq!(resp["code"], "BAD_REQUEST");
    assert!(
        resp["message"]
            .as_str()
            .unwrap_or_default()
            .contains("blocked.internal"),
        "message must name the denied target, got: {resp}"
    );
}

// name resolving to a denied address is denied (400).
#[tokio::test]
async fn connector_ssrf_create_dns_name_resolving_to_denied_address() {
    let broker = TestBroker::start("").await;
    put_rule_engine(&broker, ssrf_on(vec![])).await;
    assert_refused(
        &broker,
        json!({"type": "http", "name": "conn-dns", "url": "http://localhost/x"}),
        "localhost",
    )
    .await;
}

// `.invalid` (reserved, unresolvable) fails closed and is denied (400).
#[tokio::test]
async fn connector_ssrf_create_invalid_fail_closed() {
    let broker = TestBroker::start("").await;
    put_rule_engine(&broker, ssrf_on(vec![])).await;
    assert_refused(
        &broker,
        json!({"type": "http", "name": "conn-invalid", "url": "http://example.invalid/x"}),
        "example.invalid",
    )
    .await;
}

// deny_hosts match is case-insensitive (400).
#[tokio::test]
async fn connector_ssrf_create_uppercase_deny_hosts() {
    let broker = TestBroker::start("").await;
    put_rule_engine(&broker, ssrf_on(vec!["BLOCKED.INTERNAL"])).await;
    assert_refused(
        &broker,
        json!({"type": "http", "name": "conn-upper", "url": "http://blocked.internal/x"}),
        "blocked.internal",
    )
    .await;
}

// `*.name` matches subdomains but not the bare name (400 for subdomain).
#[tokio::test]
async fn connector_ssrf_create_wildcard_subdomain() {
    let broker = TestBroker::start("").await;
    put_rule_engine(
        &broker,
        json!({
            "ssrf": {
                "enable": true,
                "deny_hosts": ["*.blocked.internal"],
                "deny_cidrs": ["127.0.0.1/32"],
            }
        }),
    )
    .await;
    assert_refused(
        &broker,
        json!({"type": "http", "name": "conn-wildcard", "url": "http://sub.blocked.internal/x"}),
        "sub.blocked.internal",
    )
    .await;
    // An IP literal is not a deny_hosts name and is allowed when not in
    // deny_cidrs and allow_cidrs is empty.
    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-wildcard-ok", "url": "http://127.0.0.2:18083/x"}),
    )
    .await;
}

// deny_hosts is checked before allow_cidrs: a denied host name is refused
// even when its resolved address is in allow_cidrs (400).
#[tokio::test]
async fn connector_ssrf_create_deny_hosts_wins_over_allow_cidrs() {
    let broker = TestBroker::start("").await;
    put_rule_engine(
        &broker,
        json!({
            "ssrf": {
                "enable": true,
                "deny_hosts": ["localhost"],
                "allow_cidrs": ["127.0.0.1/32"],
            }
        }),
    )
    .await;
    assert_refused(
        &broker,
        json!({"type": "http", "name": "conn-override", "url": "http://localhost/x"}),
        "localhost",
    )
    .await;
}

// Toggling `enable` on an existing connector whose target is now denied
// answers 200 because the target is unchanged (SSRF check skipped).
#[tokio::test]
async fn connector_ssrf_update_enable_toggle_on_denied_target() {
    let broker = TestBroker::start("").await;

    put_rule_engine(
        &broker,
        json!({
            "ssrf": {
                "enable": true,
                "deny_hosts": ["blocked.internal"],
                "allow_cidrs": ["127.0.0.2/32"],
            }
        }),
    )
    .await;
    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-toggle", "url": "http://127.0.0.2:18083/x"}),
    )
    .await;

    // Tighten policy so the stored target (127.0.0.2) is now denied.
    put_rule_engine(&broker, ssrf_on(vec!["127.0.0.2", "blocked.internal"])).await;

    // Same target, toggling enable: target unchanged -> skip SSRF -> 200.
    let (status, resp) = put_connector(
        &broker,
        "conn-toggle",
        json!({"type": "http", "name": "conn-toggle", "url": "http://127.0.0.2:18083/x", "enable": false}),
    )
    .await;
    assert_eq!(
        status, 200,
        "enable toggle on same target must skip SSRF: {resp}"
    );

    let (status, resp) = put_connector(
        &broker,
        "conn-toggle",
        json!({"type": "http", "name": "conn-toggle", "url": "http://127.0.0.2:18083/x", "enable": true}),
    )
    .await;
    assert_eq!(
        status, 200,
        "enable toggle back on same target must skip SSRF: {resp}"
    );
}

// Sibling create/delete are independent of SSRF on other connectors.
#[tokio::test]
async fn connector_ssrf_sibling_create_delete() {
    let broker = TestBroker::start("").await;
    put_rule_engine(
        &broker,
        json!({
            "ssrf": {
                "enable": true,
                "deny_hosts": ["blocked.internal"],
                "allow_cidrs": ["127.0.0.2/32", "127.0.0.3/32"],
            }
        }),
    )
    .await;

    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-sibling-1", "url": "http://127.0.0.2:18083/x"}),
    )
    .await;
    assert_allowed(
        &broker,
        json!({"type": "http", "name": "conn-sibling-2", "url": "http://127.0.0.3:18083/x"}),
    )
    .await;

    let (status, _) = delete_connector(&broker, "conn-sibling-1").await;
    assert_eq!(status, 204, "delete sibling-1: {status}");
    let (status, _) = delete_connector(&broker, "conn-sibling-2").await;
    assert_eq!(status, 204, "delete sibling-2: {status}");
}

// greptimedb is not HTTP/MQTT, so it bypasses SSRF: create 201, delete 204.
#[tokio::test]
async fn connector_ssrf_greptimedb_bypass_create_delete() {
    let broker = TestBroker::start("").await;
    put_rule_engine(&broker, ssrf_on(vec!["blocked.internal"])).await;

    let (status, resp) = post_connector(
        &broker,
        json!({
            "type": "greptimedb",
            "name": "conn-greptime",
            "server": "blocked.internal:4001",
            "database": "db",
            "table": "table",
        }),
    )
    .await;
    assert_eq!(status, 201, "greptimedb bypasses SSRF: {resp}");

    let (status, _) = delete_connector(&broker, "conn-greptime").await;
    assert_eq!(status, 204, "delete greptimedb: {status}");
}
