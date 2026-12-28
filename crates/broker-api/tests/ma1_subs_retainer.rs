mod ma1_support;

use axum::http::StatusCode;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::tenant::DEFAULT_TENANT_ID;
use broker_storage::RetainedWriteOutcome;
use bytes::Bytes;
use ma1_support::Ma1Harness;
use serde_json::{json, Value};

fn seed_subscription(harness: &Ma1Harness, tenant: &str, client_id: &str, filter: &str) {
    let _ = harness
        .state
        .sessions
        .get_or_create_in_tenant(tenant, client_id, true);
    harness.state.sessions.add_subscription_in_tenant(
        tenant,
        client_id,
        TopicFilter::new(filter).expect("valid topic filter"),
        QoS::AtLeastOnce,
    );
}

async fn seed_retained(
    harness: &Ma1Harness,
    tenant: &str,
    topic: &str,
    payload: &[u8],
) -> RetainedWriteOutcome {
    harness
        .state
        .retained
        .set_retained_in_tenant_checked(
            Topic::new(topic).expect("valid topic"),
            QoS::AtLeastOnce,
            Bytes::copy_from_slice(payload),
            None,
            tenant,
        )
        .await
        .expect("store retained message")
}

fn decode_payload(row: &Value) -> Vec<u8> {
    let encoded = row["payload"]
        .as_str()
        .expect("retained payload must be a base64 string");
    STANDARD
        .decode(encoded)
        .expect("retained payload must be valid base64")
}

fn assert_forbidden(status: StatusCode, body: &Value, context: &str) {
    assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for {context}");
    assert_eq!(
        body["code"], "FORBIDDEN",
        "expected FORBIDDEN code for {context}"
    );
    assert_eq!(
        body["message"], "insufficient permissions",
        "expected insufficient permissions message for {context}"
    );
}

#[tokio::test]
async fn tenant_subscriptions_list_is_scoped_to_caller_tenant() {
    let harness = Ma1Harness::new();
    seed_subscription(&harness, "a", "sub-a", "sensors/temp");
    seed_subscription(&harness, "b", "sub-b", "sensors/temp");
    seed_subscription(&harness, DEFAULT_TENANT_ID, "sub-default", "sensors/temp");

    for uri in [
        "/api/v1/subscriptions",
        "/api/v1/subscriptions?tenant=a",
        "/api/v1/subscriptions?ns=a",
    ] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {uri}");
        let rows = body
            .as_array()
            .expect("subscriptions response must be a JSON array");
        assert_eq!(rows.len(), 1, "expected only tenant a row for {uri}");
        assert_eq!(rows[0]["clientid"], json!("sub-a"));
        assert_eq!(rows[0]["topic"], json!("sensors/temp"));
    }

    let (status, body_b) = harness
        .get("/api/v1/subscriptions", &harness.tenant_b_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    let rows_b = body_b
        .as_array()
        .expect("subscriptions response must be a JSON array");
    assert_eq!(rows_b.len(), 1);
    assert_eq!(rows_b[0]["clientid"], json!("sub-b"));

    let (status, mismatch) = harness
        .get("/api/v1/subscriptions?tenant=b", &harness.tenant_a_token)
        .await;
    assert_forbidden(status, &mismatch, "tenant a listing tenant b subscriptions");

    let (status, mismatch_default) = harness
        .get("/api/v1/subscriptions?ns=default", &harness.tenant_a_token)
        .await;
    assert_forbidden(
        status,
        &mismatch_default,
        "tenant a listing default subscriptions",
    );

    let (status, admin_body) = harness
        .get("/api/v1/subscriptions", &harness.admin_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    let admin_rows = admin_body
        .as_array()
        .expect("admin subscriptions response must be a JSON array");
    assert_eq!(admin_rows.len(), 3);
}

#[tokio::test]
async fn tenant_retainer_list_get_and_delete_are_scoped_and_sync_global_count() {
    let harness = Ma1Harness::new();
    assert_eq!(
        seed_retained(&harness, "a", "sensors/temp", b"from-a").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(&harness, "a", "sensors/humidity", b"hum-a").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(&harness, "b", "sensors/temp", b"from-b").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(&harness, "b", "only-b", b"secret-b").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(&harness, DEFAULT_TENANT_ID, "sensors/temp", b"from-default").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(
            &harness,
            DEFAULT_TENANT_ID,
            "only-default",
            b"secret-default"
        )
        .await,
        RetainedWriteOutcome::Stored
    );

    for uri in [
        "/api/v1/mqtt/retainer/messages",
        "/api/v1/mqtt/retainer/messages?tenant=a",
        "/api/v1/mqtt/retainer/messages?ns=a",
    ] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {uri}");
        let rows = body["data"]
            .as_array()
            .expect("retainer list response must contain data array");
        assert_eq!(rows.len(), 2, "expected only tenant a messages for {uri}");
        assert_eq!(body["meta"]["count"], json!(2));
        let temp_row = rows
            .iter()
            .find(|r| r["topic"] == "sensors/temp")
            .expect("tenant a must see sensors/temp");
        assert_eq!(decode_payload(temp_row), b"from-a");
    }

    let (status, detail_a) = harness
        .get(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail_a["topic"], json!("sensors/temp"));
    assert_eq!(decode_payload(&detail_a), b"from-a");

    let (status, detail_b) = harness
        .get(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.tenant_b_token,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decode_payload(&detail_b), b"from-b");

    for missing in [
        "/api/v1/mqtt/retainer/message/only-b",
        "/api/v1/mqtt/retainer/message/only-default",
    ] {
        let (status, err) = harness.get(missing, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "expected 404 for {missing}");
        assert_eq!(err["code"], json!("NOT_FOUND"));

        let (status, err) = harness.delete(missing, &harness.tenant_a_token).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "expected 404 on delete for {missing}"
        );
        assert_eq!(err["code"], json!("NOT_FOUND"));
    }

    let (status, mismatch) = harness
        .get(
            "/api/v1/mqtt/retainer/messages?tenant=b",
            &harness.tenant_a_token,
        )
        .await;
    assert_forbidden(status, &mismatch, "tenant a listing tenant b retained");

    let (status, _) = harness
        .delete(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Total across all tenants: 6 seeded - 1 deleted in tenant a = 5.
    assert_eq!(harness.state.stats.retained(), 5);

    let (status, _) = harness
        .get(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, still_b) = harness
        .get(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.tenant_b_token,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decode_payload(&still_b), b"from-b");

    let (status, still_default) = harness
        .get(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.admin_token,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decode_payload(&still_default), b"from-default");
}

#[tokio::test]
async fn retained_store_max_retained_quota_is_isolated_per_tenant() {
    let harness = Ma1Harness::new();
    harness.state.retained.set_retained_per_tenant_cap("a", 1);
    harness.state.retained.set_retained_per_tenant_cap("b", 2);

    assert_eq!(
        seed_retained(&harness, "a", "sensors/temp", b"a1").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(&harness, "a", "sensors/humidity", b"a2").await,
        RetainedWriteOutcome::DroppedPerTenantLimit
    );
    assert_eq!(
        seed_retained(&harness, "b", "sensors/temp", b"b1").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(&harness, "b", "sensors/humidity", b"b2").await,
        RetainedWriteOutcome::Stored
    );

    let (status, list_a) = harness
        .get("/api/v1/mqtt/retainer/messages", &harness.tenant_a_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list_a["meta"]["count"], json!(1));

    let (status, list_b) = harness
        .get("/api/v1/mqtt/retainer/messages", &harness.tenant_b_token)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list_b["meta"]["count"], json!(2));
}

#[tokio::test]
async fn tenant_cannot_call_global_retainer_clear_topics_publish_or_topic_metrics2() {
    let harness = Ma1Harness::new();
    assert_eq!(
        seed_retained(&harness, "a", "sensors/temp", b"keep-a").await,
        RetainedWriteOutcome::Stored
    );
    assert_eq!(
        seed_retained(&harness, "b", "sensors/temp", b"keep-b").await,
        RetainedWriteOutcome::Stored
    );

    for uri in [
        "/api/v1/mqtt/retainer",
        "/api/v1/topics",
        "/api/v1/topics/sensors%2Ftemp",
        "/api/v1/mqtt/topic_metrics2",
    ] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_forbidden(status, &body, uri);
    }

    let (status, body) = harness
        .put(
            "/api/v1/mqtt/retainer",
            &harness.tenant_a_token,
            json!({"enable": false}),
        )
        .await;
    assert_forbidden(status, &body, "PUT /api/v1/mqtt/retainer");

    let (status, body) = harness
        .delete("/api/v1/mqtt/retainer/messages", &harness.tenant_a_token)
        .await;
    assert_forbidden(status, &body, "DELETE /api/v1/mqtt/retainer/messages");

    for uri in [
        "/api/v1/publish",
        "/api/v1/publish/bulk",
        "/api/v1/mqtt/topic_metrics2",
    ] {
        let (status, body) = harness.post(uri, &harness.tenant_a_token, json!({})).await;
        assert_forbidden(status, &body, uri);
    }

    let (status, body) = harness
        .delete(
            "/api/v1/mqtt/topic_metrics2/sensors%2Ftemp",
            &harness.tenant_a_token,
        )
        .await;
    assert_forbidden(status, &body, "DELETE /api/v1/mqtt/topic_metrics2/{topic}");

    // Both tenants' retained messages survived the denied clear call.
    let (status, a_still) = harness
        .get(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.tenant_a_token,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decode_payload(&a_still), b"keep-a");

    let (status, b_still) = harness
        .get(
            "/api/v1/mqtt/retainer/message/sensors%2Ftemp",
            &harness.tenant_b_token,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decode_payload(&b_still), b"keep-b");
}
