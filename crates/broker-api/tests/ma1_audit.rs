mod ma1_support;

use axum::http::StatusCode;
use broker_api::v5::audit::{operation_type_for_path, AuditRecordInput, AUDIT_FROM};
use ma1_support::Ma1Harness;
use serde_json::{json, Value};

fn seed_audit_entry(harness: &Ma1Harness, tenant: &str, operation_id: &str, created_at_us: u64) {
    harness.state.audit.record(AuditRecordInput {
        created_at_us,
        node: "node-1".to_string(),
        from: AUDIT_FROM.to_string(),
        source: format!("actor-{tenant}"),
        source_ip: "127.0.0.1".to_string(),
        operation_id: operation_id.to_string(),
        operation_type: operation_type_for_path(operation_id),
        operation_result: "success".to_string(),
        http_method: "post".to_string(),
        http_status_code: 200,
        duration_ms: 1,
        tenant: tenant.to_string(),
        http_request: None,
    });
}

fn seed_three_tenants(harness: &Ma1Harness) {
    seed_audit_entry(harness, "a", "/api/v1/rules/a-rule", 1_700_000_000_100_000);
    seed_audit_entry(harness, "b", "/api/v1/rules/b-rule", 1_700_000_000_200_000);
    seed_audit_entry(
        harness,
        "default",
        "/api/v1/rules/default-rule",
        1_700_000_000_300_000,
    );
}

fn assert_envelope(body: &Value) -> (&[Value], &Value) {
    let pages = body
        .as_array()
        .expect("audit response must be a JSON array envelope");
    assert_eq!(pages.len(), 1, "audit envelope must contain one page");
    let page = &pages[0];
    let data = page["data"]
        .as_array()
        .expect("audit page must contain a data array");
    let meta = &page["meta"];
    assert!(meta.is_object(), "audit page must contain a meta object");
    (data.as_slice(), meta)
}

#[tokio::test]
async fn tenant_caller_sees_only_own_audit_events_with_envelope() {
    let harness = Ma1Harness::new();
    seed_three_tenants(&harness);

    for uri in [
        "/api/v1/audit",
        "/api/v1/audit?tenant=a",
        "/api/v1/audit?ns=a",
    ] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {uri}");
        let (data, meta) = assert_envelope(&body);
        assert_eq!(meta["count"], 1, "expected count 1 for {uri}");
        assert_eq!(meta["page"], 1, "expected page 1 for {uri}");
        assert_eq!(data.len(), 1, "expected one entry for {uri}");
        assert_eq!(data[0]["tenant"], "a", "unexpected tenant for {uri}");
        assert_eq!(
            data[0]["operation_id"], "/api/v1/rules/a-rule",
            "unexpected operation_id for {uri}"
        );
    }

    let (status, body) = harness.get("/api/v1/audit", &harness.tenant_b_token).await;
    assert_eq!(status, StatusCode::OK);
    let (data, meta) = assert_envelope(&body);
    assert_eq!(meta["count"], 1);
    assert_eq!(data.len(), 1);
    assert_eq!(data[0]["tenant"], "b");
    assert_eq!(data[0]["operation_id"], "/api/v1/rules/b-rule");

    let (status, body) = harness.get("/api/v1/audit", &harness.admin_token).await;
    assert_eq!(status, StatusCode::OK);
    let (data, meta) = assert_envelope(&body);
    assert_eq!(meta["count"], 3);
    assert_eq!(data.len(), 3);
    let tenants: Vec<&str> = data
        .iter()
        .filter_map(|item| item["tenant"].as_str())
        .collect();
    assert_eq!(tenants, vec!["a", "b", "default"]);
}

#[tokio::test]
async fn tenant_caller_mismatched_query_tenant_or_ns_returns_403() {
    let harness = Ma1Harness::new();
    seed_three_tenants(&harness);

    for uri in ["/api/v1/audit?tenant=b", "/api/v1/audit?ns=b"] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for {uri}");
        assert_eq!(body["code"], "FORBIDDEN", "expected error code for {uri}");
        assert_eq!(
            body["message"], "insufficient permissions",
            "expected error message for {uri}"
        );
    }
}

#[tokio::test]
async fn tenant_caller_write_methods_on_audit_return_403() {
    let harness = Ma1Harness::new();
    seed_three_tenants(&harness);

    let (status, body) = harness
        .post("/api/v1/audit", &harness.tenant_a_token, json!({}))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for POST");
    assert_eq!(body["code"], "FORBIDDEN");
    assert_eq!(body["message"], "insufficient permissions");

    let (status, body) = harness
        .put("/api/v1/audit", &harness.tenant_a_token, json!({}))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for PUT");
    assert_eq!(body["code"], "FORBIDDEN");
    assert_eq!(body["message"], "insufficient permissions");

    let (status, body) = harness
        .delete("/api/v1/audit", &harness.tenant_a_token)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "expected 403 for DELETE");
    assert_eq!(body["code"], "FORBIDDEN");
    assert_eq!(body["message"], "insufficient permissions");
}
