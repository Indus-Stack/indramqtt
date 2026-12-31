//! Integration tests for non-blocking startup probes, per-tenant lock isolation,
//! generation fencing, `pgsql` missing-server validation, and per-tenant quotas.

#[path = "connector_e2e/e2e_support/mod.rs"]
#[allow(dead_code)]
mod e2e_support;

use std::time::{Duration, Instant};

use e2e_support::TestBroker;
use reqwest::Method;
use serde_json::json;

async fn allow_loopback_ssrf(broker: &TestBroker) {
    let (status, body) = broker
        .api(
            Method::PUT,
            "/api/v1/rule_engine",
            json!({
                "ssrf": {
                    "enable": true,
                    "allow_cidrs": ["127.0.0.1/32", "192.0.2.0/24"],
                }
            }),
        )
        .await;
    assert_eq!(status, 200, "PUT /api/v1/rule_engine failed: {body}");
}

async fn create_namespace(broker: &TestBroker, ns: &str) {
    let (status, body) = broker
        .api(Method::POST, &format!("/api/v1/mt/ns/{ns}"), json!({}))
        .await;
    assert!(
        status == 200 || status == 201 || status == 204,
        "create namespace {ns} failed ({status}): {body}"
    );
}

#[tokio::test]
async fn startup_binds_mqtt_and_http_within_2s_with_unreachable_persisted_sinks() {
    let mut broker = TestBroker::start("").await;
    allow_loopback_ssrf(&broker).await;

    // Persist 2 unreachable connectors (HTTP + MySQL) and 2 dependent actions.
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors",
            json!({
                "type": "http",
                "name": "boot-http-blackhole",
                "url": "http://192.0.2.1:8080/ingest",
            }),
        )
        .await;
    assert_eq!(st, 201, "create http connector: {body}");

    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors",
            json!({
                "type": "mysql",
                "name": "boot-mysql-blackhole",
                "server": "192.0.2.1:3306",
                "database": "iot",
                "username": "root",
            }),
        )
        .await;
    assert_eq!(st, 201, "create mysql connector: {body}");

    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/actions",
            json!({
                "type": "http",
                "name": "boot-act-http",
                "connector": "boot-http-blackhole",
                "parameters": {
                    "path": "/ingest",
                    "method": "post",
                },
            }),
        )
        .await;
    assert_eq!(st, 201, "create http action: {body}");

    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/actions",
            json!({
                "type": "mysql",
                "name": "boot-act-mysql",
                "connector": "boot-mysql-blackhole",
                "parameters": {
                    "sql": "INSERT INTO t(topic, qos, payload) VALUES (?, ?, ?)",
                },
            }),
        )
        .await;
    assert_eq!(st, 201, "create mysql action: {body}");

    broker.stop_orderly().await;

    let started = Instant::now();
    broker.start_again().await;
    let (st, _) = broker.api(Method::GET, "/api/v1/status", json!(null)).await;
    assert_eq!(st, 200, "management API must respond 200 after restart");
    let client = broker.connect("boot-check-client").await;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(2),
        "broker restart with unreachable persisted sinks took {:?}, expected < 2s",
        elapsed
    );

    client.disconnect().await;
    broker.finish().await;
}

#[tokio::test]
async fn cross_tenant_crud_and_probe_isolation_and_generation_fencing() {
    let broker = TestBroker::start("").await;
    allow_loopback_ssrf(&broker).await;

    create_namespace(&broker, "tenant-a").await;
    create_namespace(&broker, "tenant-b").await;

    // Seed Tenant A's connector pointing at the blackhole TCP listener, then launch
    // Tenant A's action create (whose HTTP health probe stalls on the blackhole socket
    // for the bounded 5s probe timeout, outside all locks).
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors?ns=tenant-a",
            json!({
                "type": "http",
                "name": "ta-slow-http",
                "url": "http://192.0.2.1:8080/slow",
            }),
        )
        .await;
    assert_eq!(st, 201, "tenant-a seed connector failed: {body}");

    let base_a = broker.base();
    let ta_started = Instant::now();
    let tenant_a_create = tokio::spawn(async move {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .expect("http client");
        let status = client
            .post(format!("{base_a}/api/v1/actions?ns=tenant-a"))
            .bearer_auth(e2e_support::API_KEY)
            .json(&json!({
                "type": "http",
                "name": "ta-slow-act",
                "connector": "ta-slow-http",
                "parameters": {
                    "path": "/slow",
                    "method": "post",
                },
            }))
            .send()
            .await
            .expect("tenant-a action create request")
            .status()
            .as_u16();
        (status, ta_started.elapsed())
    });

    // Give Tenant A's request a brief moment to persist and enter its lock-free probe.
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Tenant B must complete create, update, probe, and delete in < 1s while
    // Tenant A's unreachable probe is still in flight.
    let b_started = Instant::now();
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors?ns=tenant-b",
            json!({
                "type": "console",
                "name": "tb-fast-console",
            }),
        )
        .await;
    assert_eq!(st, 201, "tenant-b create failed: {body}");

    let (st, body) = broker
        .api(
            Method::PUT,
            "/api/v1/connectors/tb-fast-console?ns=tenant-b",
            json!({
                "type": "console",
                "name": "tb-fast-console",
                "description": "updated-fast",
            }),
        )
        .await;
    assert_eq!(st, 200, "tenant-b update failed: {body}");

    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors_probe",
            json!({
                "type": "console",
                "name": "tb-fast-console",
            }),
        )
        .await;
    assert_eq!(st, 204, "tenant-b probe failed: {body}");

    let (st, body) = broker
        .api(
            Method::DELETE,
            "/api/v1/connectors/tb-fast-console?ns=tenant-b",
            json!(null),
        )
        .await;
    assert_eq!(st, 204, "tenant-b delete failed: {body}");

    let b_elapsed = b_started.elapsed();
    assert!(
        b_elapsed < Duration::from_secs(1),
        "tenant-b CRUD + probe took {:?} while tenant-a probed blackhole, expected < 1s",
        b_elapsed
    );

    // Delete Tenant A's action while its probe is still in flight to verify
    // generation fencing discards the stale probe result without resurrection.
    let (del_st, del_body) = broker
        .api(
            Method::DELETE,
            "/api/v1/actions/ta-slow-act?ns=tenant-a",
            json!(null),
        )
        .await;
    assert_eq!(
        del_st, 204,
        "tenant-a action delete during in-flight probe must succeed: {del_body}"
    );

    let (ta_status, ta_elapsed) = tenant_a_create.await.expect("tenant-a join");
    assert_eq!(ta_status, 201, "tenant-a action create response status");
    assert!(
        ta_elapsed >= Duration::from_secs(1),
        "tenant-a blackhole probe must genuinely stall on the wire (took {:?})",
        ta_elapsed
    );

    // Deleted action must remain absent (404), never resurrected by the stale probe.
    let (get_st, _) = broker
        .api(
            Method::GET,
            "/api/v1/actions/ta-slow-act?ns=tenant-a",
            json!(null),
        )
        .await;
    assert_eq!(get_st, 404, "stale probe must not resurrect deleted action");

    broker.finish().await;
}

#[tokio::test]
async fn pgsql_missing_server_returns_400_on_create_update_and_probe() {
    let broker = TestBroker::start("").await;
    allow_loopback_ssrf(&broker).await;

    // Create without `server` -> 400 BAD_REQUEST.
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors",
            json!({
                "type": "pgsql",
                "name": "pg-missing-server",
                "database": "iot",
                "username": "postgres",
            }),
        )
        .await;
    assert_eq!(
        st, 400,
        "pgsql create without server must return 400: {body}"
    );
    assert_eq!(body["code"], "BAD_REQUEST");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("server"),
        "error message must mention server: {body}"
    );

    // Probe without `server` -> 400.
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors_probe",
            json!({
                "type": "pgsql",
                "database": "iot",
                "username": "postgres",
            }),
        )
        .await;
    assert_eq!(
        st, 400,
        "pgsql probe without server must return 400: {body}"
    );
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("server"),
        "probe error message must mention server: {body}"
    );

    // Create with a valid server, then update omitting `server` -> 400 BAD_REQUEST.
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors",
            json!({
                "type": "pgsql",
                "name": "pg-with-server",
                "server": "127.0.0.1:1",
                "database": "iot",
                "username": "postgres",
            }),
        )
        .await;
    assert_eq!(st, 201, "pgsql create with server must succeed: {body}");

    let (st, body) = broker
        .api(
            Method::PUT,
            "/api/v1/connectors/pg-with-server",
            json!({
                "type": "pgsql",
                "name": "pg-with-server",
                "database": "iot",
                "username": "postgres",
            }),
        )
        .await;
    assert_eq!(
        st, 400,
        "pgsql update without server must return 400: {body}"
    );
    assert_eq!(body["code"], "BAD_REQUEST");

    broker.finish().await;
}

#[tokio::test]
async fn tenant_quota_returns_429_quota_exceeded_and_allows_existing_above_cap_on_boot() {
    let mut broker = TestBroker::start("").await;
    create_namespace(&broker, "quota-t").await;

    // Create 3 connectors and 3 actions while default caps (50/100) apply.
    for i in 1..=3 {
        let (st, body) = broker
            .api(
                Method::POST,
                "/api/v1/connectors?ns=quota-t",
                json!({
                    "type": "console",
                    "name": format!("qt-conn-{i}"),
                }),
            )
            .await;
        assert_eq!(st, 201, "seed connector {i}: {body}");

        let (st, body) = broker
            .api(
                Method::POST,
                "/api/v1/actions?ns=quota-t",
                json!({
                    "type": "console",
                    "name": format!("qt-act-{i}"),
                    "connector": format!("qt-conn-{i}"),
                }),
            )
            .await;
        assert_eq!(st, 201, "seed action {i}: {body}");
    }

    // Lower per-tenant cap to 2 connectors and 2 actions via limits API.
    let (st, body) = broker
        .api(
            Method::PUT,
            "/api/v1/tenants/quota-t/limits",
            json!({
                "max_connectors_per_tenant": 2,
                "max_actions_per_tenant": 2,
            }),
        )
        .await;
    assert_eq!(st, 200, "set tenant limits: {body}");

    // Restart broker: existing 3 connectors and 3 actions above cap must survive boot cleanly.
    broker.stop_and_restart_orderly().await;

    let (st, conns) = broker
        .api(Method::GET, "/api/v1/connectors?ns=quota-t", json!(null))
        .await;
    assert_eq!(st, 200);
    assert_eq!(
        conns.as_array().map(|a| a.len()),
        Some(3),
        "all 3 existing connectors above cap must survive restart: {conns}"
    );

    // 4th connector create must return 429 QUOTA_EXCEEDED and leave store unchanged.
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/connectors?ns=quota-t",
            json!({
                "type": "console",
                "name": "qt-conn-4",
            }),
        )
        .await;
    assert_eq!(st, 429, "connector over quota must return 429: {body}");
    assert_eq!(body["code"], "QUOTA_EXCEEDED");

    // 4th action create must return 429 QUOTA_EXCEEDED and leave store unchanged.
    let (st, body) = broker
        .api(
            Method::POST,
            "/api/v1/actions?ns=quota-t",
            json!({
                "type": "console",
                "name": "qt-act-4",
                "connector": "qt-conn-1",
            }),
        )
        .await;
    assert_eq!(st, 429, "action over quota must return 429: {body}");
    assert_eq!(body["code"], "QUOTA_EXCEEDED");

    let (st, conns_after) = broker
        .api(Method::GET, "/api/v1/connectors?ns=quota-t", json!(null))
        .await;
    assert_eq!(st, 200);
    assert_eq!(
        conns_after.as_array().map(|a| a.len()),
        Some(3),
        "store must remain unchanged after 429"
    );

    broker.finish().await;
}
