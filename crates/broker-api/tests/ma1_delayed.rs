mod ma1_support;

use axum::http::StatusCode;
use broker_api::node_scope::local_node_name;
use broker_api::v5::retainer::now_ms;
use broker_delayed::DelayedEntry;
use ma1_support::Ma1Harness;
use serde_json::{json, Value};

fn seed_delayed(harness: &Ma1Harness, tenant: &str, topic: &str, payload: &[u8]) -> DelayedEntry {
    let scheduler = &harness.state.delayed;
    let now = now_ms();
    let entry = DelayedEntry {
        id: scheduler.next_id(),
        deliver_at_ms: now + 600_000,
        publish_at_ms: now,
        topic: topic.to_string(),
        qos: 1,
        retain: false,
        payload: payload.to_vec(),
        publisher: Some(format!("pub-{tenant}")),
        username: Some(format!("user-{tenant}")),
        publisher_tenant: tenant.to_string(),
        v5_format: 0,
        v5_expiry: None,
        v5_users: Vec::new(),
    };
    scheduler
        .persist_and_schedule(entry.clone(), 600)
        .expect("schedule delayed entry");
    entry
}

fn data_rows(body: &Value) -> &[Value] {
    body["data"]
        .as_array()
        .expect("delayed list response must contain a data array")
        .as_slice()
}

fn assert_forbidden(status: StatusCode, body: &Value, context: &str) {
    assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for {context}");
    assert_eq!(
        body["code"], "FORBIDDEN",
        "expected error code for {context}"
    );
    assert_eq!(
        body["message"], "insufficient permissions",
        "expected error message for {context}"
    );
}

#[tokio::test]
async fn tenant_list_and_get_filter_by_publisher_tenant_on_unprefixed_topics() {
    let harness = Ma1Harness::new();
    let node = local_node_name().to_string();
    let entry_a = seed_delayed(&harness, "a", "sensors/temp", b"from-a");
    let entry_b = seed_delayed(&harness, "b", "sensors/temp", b"from-b");
    let entry_default = seed_delayed(
        &harness,
        broker_session::tenant::DEFAULT_TENANT_ID,
        "sensors/temp",
        b"from-default",
    );

    for uri in [
        "/api/v1/mqtt/delayed/messages",
        "/api/v1/mqtt/delayed/messages?tenant=a",
        "/api/v1/mqtt/delayed/messages?ns=a",
    ] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {uri}");
        let rows = data_rows(&body);
        assert_eq!(rows.len(), 1, "expected one entry for {uri}");
        assert_eq!(rows[0]["msgid"], json!(entry_a.id));
        assert_eq!(rows[0]["topic"], json!("sensors/temp"));
        assert_eq!(body["meta"]["count"], json!(1));
    }

    let (status, mismatch) = harness
        .get(
            "/api/v1/mqtt/delayed/messages?tenant=b",
            &harness.tenant_a_token,
        )
        .await;
    assert_forbidden(status, &mismatch, "mismatched tenant query");

    let (status, all_body) = harness
        .get("/api/v1/mqtt/delayed/messages", &harness.admin_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(all_body["meta"]["count"], json!(3));

    let (status, own_detail) = harness
        .get(
            &format!("/api/v1/mqtt/delayed/messages/{node}/{}", entry_a.id),
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(own_detail["msgid"], json!(entry_a.id));
    assert_eq!(own_detail["topic"], json!("sensors/temp"));
    assert!(own_detail.get("payload").is_none());

    for foreign_id in [entry_b.id, entry_default.id] {
        let (status, err) = harness
            .get(
                &format!("/api/v1/mqtt/delayed/messages/{node}/{foreign_id}"),
                &harness.tenant_a_token,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(err["code"], json!("MESSAGE_ID_NOT_FOUND"));
    }
}

#[tokio::test]
async fn tenant_delete_by_id_and_encoded_topic_preserve_other_tenants() {
    let harness = Ma1Harness::new();
    let node = local_node_name().to_string();
    let a_one = seed_delayed(&harness, "a", "sensors/temp", b"a-1");
    let a_two = seed_delayed(&harness, "a", "sensors/temp", b"a-2");
    let b_one = seed_delayed(&harness, "b", "sensors/temp", b"b-1");
    let default_one = seed_delayed(
        &harness,
        broker_session::tenant::DEFAULT_TENANT_ID,
        "sensors/temp",
        b"d-1",
    );

    // Cross-tenant delete by id fails with 404 and keeps entries intact.
    for foreign_id in [b_one.id, default_one.id] {
        let (status, err) = harness
            .delete(
                &format!("/api/v1/mqtt/delayed/messages/{node}/{foreign_id}"),
                &harness.tenant_a_token,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(err["code"], json!("MESSAGE_ID_NOT_FOUND"));
    }
    assert!(harness.state.delayed.get(b_one.id).is_some());
    assert!(harness.state.delayed.get(default_one.id).is_some());

    // Own delete by id succeeds once and misses on retry.
    let (status, _) = harness
        .delete(
            &format!("/api/v1/mqtt/delayed/messages/{node}/{}", a_one.id),
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(harness.state.delayed.get(a_one.id).is_none());

    let (status, err) = harness
        .delete(
            &format!("/api/v1/mqtt/delayed/messages/{node}/{}", a_one.id),
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(err["code"], json!("MESSAGE_ID_NOT_FOUND"));

    // Encoded %2F topic delete drops tenant a's remaining entry only.
    let (status, _) = harness
        .delete(
            "/api/v1/mqtt/delayed/messages/sensors%2Ftemp",
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(harness.state.delayed.get(a_two.id).is_none());
    assert!(harness.state.delayed.get(b_one.id).is_some());
    assert!(harness.state.delayed.get(default_one.id).is_some());

    let (status, err) = harness
        .delete(
            "/api/v1/mqtt/delayed/messages/sensors%2Ftemp",
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(err["code"], json!("MESSAGE_NOT_FOUND"));
}

#[tokio::test]
async fn global_delayed_config_returns_403_to_tenant_callers() {
    let harness = Ma1Harness::new();
    let (status, body) = harness
        .get("/api/v1/mqtt/delayed", &harness.tenant_a_token)
        .await;
    assert_forbidden(status, &body, "GET /api/v1/mqtt/delayed as tenant a");

    let (status, body) = harness
        .put(
            "/api/v1/mqtt/delayed",
            &harness.tenant_a_token,
            json!({ "enable": false }),
        )
        .await;
    assert_forbidden(status, &body, "PUT /api/v1/mqtt/delayed as tenant a");
    assert!(harness.state.delayed.is_enabled());

    let (status, cfg) = harness
        .get("/api/v1/mqtt/delayed", &harness.admin_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cfg["enable"], json!(true));
}
