mod ma1_support;

use axum::http::StatusCode;
use broker_api::v5::banned::{BanEntry, MAX_BANS_PER_TENANT};
use ma1_support::Ma1Harness;
use serde_json::{json, Value};

fn seed_ban(harness: &Ma1Harness, tenant: &str, client_id: &str) {
    harness
        .state
        .bans
        .insert(BanEntry {
            as_type: "clientid".to_string(),
            who: client_id.to_string(),
            by: "seed".to_string(),
            reason: "seed".to_string(),
            at: "2026-01-01T00:00:00+00:00".to_string(),
            until: "infinity".to_string(),
            tenant: tenant.to_string(),
        })
        .expect("seed ban insert");
}

fn seed_expired_ban(harness: &Ma1Harness, tenant: &str, client_id: &str) {
    harness
        .state
        .bans
        .insert(BanEntry {
            as_type: "clientid".to_string(),
            who: client_id.to_string(),
            by: "seed".to_string(),
            reason: "expired".to_string(),
            at: "2020-01-01T00:00:00+00:00".to_string(),
            until: "2020-01-02T00:00:00+00:00".to_string(),
            tenant: tenant.to_string(),
        })
        .expect("seed expired ban insert");
}

fn data_rows(body: &Value) -> &[Value] {
    body["data"]
        .as_array()
        .expect("banned response must contain a data array")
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
async fn tenant_list_returns_only_own_live_bans() {
    let harness = Ma1Harness::new();
    seed_ban(&harness, "a", "client-a");
    seed_expired_ban(&harness, "a", "expired-a");
    seed_ban(&harness, "b", "client-b");
    seed_ban(&harness, "default", "client-default");

    for uri in [
        "/api/v1/banned",
        "/api/v1/banned?tenant=a",
        "/api/v1/banned?ns=a",
    ] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_eq!(status, StatusCode::OK, "expected 200 for {uri}");
        let rows = data_rows(&body);
        assert_eq!(rows.len(), 1, "expected one live ban for {uri}");
        assert_eq!(rows[0]["tenant"], "a", "unexpected tenant for {uri}");
        assert_eq!(rows[0]["who"], "client-a", "unexpected who for {uri}");
        assert_eq!(body["meta"]["count"], 1, "unexpected count for {uri}");
    }

    let (status, body) = harness.get("/api/v1/banned", &harness.admin_token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(data_rows(&body).len(), 3);
    assert_eq!(body["meta"]["count"], 3);
}

#[tokio::test]
async fn tenant_create_assigns_caller_tenant_and_rejects_spoofed_tenant() {
    let harness = Ma1Harness::new();

    let (status, body) = harness
        .post(
            "/api/v1/banned",
            &harness.tenant_a_token,
            json!({ "as": "clientid", "who": "omitted-tenant" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let rows = data_rows(&body);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["tenant"], "a");
    assert_eq!(rows[0]["who"], "omitted-tenant");

    let (status, body) = harness
        .post(
            "/api/v1/banned",
            &harness.tenant_a_token,
            json!({ "as": "clientid", "who": "explicit-tenant", "tenant": "a" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(data_rows(&body)[0]["tenant"], "a");

    for bad_tenant in [json!("default"), json!(""), json!("b"), Value::Null] {
        let (status, body) = harness
            .post(
                "/api/v1/banned",
                &harness.tenant_a_token,
                json!({ "as": "clientid", "who": "spoof-target", "tenant": bad_tenant }),
            )
            .await;
        assert_forbidden(status, &body, &format!("tenant={bad_tenant}"));
    }

    let (status, body) = harness.get("/api/v1/banned", &harness.tenant_a_token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(data_rows(&body).len(), 2);

    let (status, body) = harness.get("/api/v1/banned", &harness.tenant_b_token).await;
    assert_eq!(status, StatusCode::OK);
    assert!(data_rows(&body).is_empty());
}

#[tokio::test]
async fn tenants_can_ban_same_clientid_and_delete_independently() {
    let harness = Ma1Harness::new();
    seed_ban(&harness, "b", "only-b");

    let (status, body) = harness
        .post(
            "/api/v1/banned",
            &harness.tenant_a_token,
            json!({ "as": "clientid", "who": "shared-id" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(data_rows(&body)[0]["tenant"], "a");

    let (status, body) = harness
        .post(
            "/api/v1/banned",
            &harness.tenant_b_token,
            json!({ "as": "clientid", "who": "shared-id" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(data_rows(&body)[0]["tenant"], "b");

    // Cross-tenant delete of a ban that exists only in tenant b returns 404.
    let (status, body) = harness
        .delete("/api/v1/banned/clientid/only-b", &harness.tenant_a_token)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["code"], "NOT_FOUND");

    // Deleting the shared client id as tenant a removes only tenant a's entry.
    let (status, _body) = harness
        .delete("/api/v1/banned/clientid/shared-id", &harness.tenant_a_token)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, body) = harness.get("/api/v1/banned", &harness.tenant_a_token).await;
    assert_eq!(status, StatusCode::OK);
    assert!(data_rows(&body).is_empty());

    let (status, body) = harness.get("/api/v1/banned", &harness.tenant_b_token).await;
    assert_eq!(status, StatusCode::OK);
    let b_who: Vec<&str> = data_rows(&body)
        .iter()
        .filter_map(|item| item["who"].as_str())
        .collect();
    assert_eq!(b_who, vec!["only-b", "shared-id"]);
}

#[tokio::test]
async fn tenant_mismatched_query_and_global_clear_return_403() {
    let harness = Ma1Harness::new();
    seed_ban(&harness, "a", "client-a");
    seed_ban(&harness, "b", "client-b");

    for uri in ["/api/v1/banned?tenant=b", "/api/v1/banned?ns=b"] {
        let (status, body) = harness.get(uri, &harness.tenant_a_token).await;
        assert_forbidden(status, &body, uri);
    }

    let (status, body) = harness
        .delete("/api/v1/banned", &harness.tenant_a_token)
        .await;
    assert_forbidden(status, &body, "DELETE /api/v1/banned");

    // Both bans remain intact after the rejected global clear.
    let (status, body) = harness.get("/api/v1/banned", &harness.admin_token).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(data_rows(&body).len(), 2);

    // Global admin retains global clear behavior.
    let (status, _body) = harness.delete("/api/v1/banned", &harness.admin_token).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, body) = harness.get("/api/v1/banned", &harness.admin_token).await;
    assert_eq!(status, StatusCode::OK);
    assert!(data_rows(&body).is_empty());
}

#[tokio::test]
async fn tenant_ban_cap_and_tenant_bucket_isolation() {
    let harness = Ma1Harness::new();
    for i in 0..MAX_BANS_PER_TENANT {
        let (status, body) = harness
            .post(
                "/api/v1/banned",
                &harness.tenant_a_token,
                json!({ "as": "clientid", "who": format!("cap-{i}") }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "ban {i} in tenant a: {body}");
    }

    let (status, body) = harness
        .post(
            "/api/v1/banned",
            &harness.tenant_a_token,
            json!({ "as": "clientid", "who": "cap-overflow" }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "ban #101: {body}");
    assert_eq!(body["code"], "BAD_REQUEST");
    assert!(
        body["message"]
            .as_str()
            .unwrap_or_default()
            .contains("tenant ban limit reached"),
        "unexpected error message: {body}"
    );

    // Global administrator can store past MAX_BANS_PER_TENANT in the same tenant.
    for i in MAX_BANS_PER_TENANT..(MAX_BANS_PER_TENANT + 5) {
        let (status, body) = harness
            .post(
                "/api/v1/banned",
                &harness.admin_token,
                json!({ "as": "clientid", "who": format!("cap-{i}"), "tenant": "a" }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "admin ban {i} in tenant a: {body}");
    }
    assert_eq!(
        harness.state.bans.list_live_in_tenant("a").len(),
        MAX_BANS_PER_TENANT + 5
    );

    // Direct BanStore::insert (used by backup restore) also bypasses the per-tenant cap.
    for i in 0..(MAX_BANS_PER_TENANT + 5) {
        seed_ban(&harness, "d", &format!("restore-{i}"));
    }
    assert_eq!(
        harness.state.bans.list_live_in_tenant("d").len(),
        MAX_BANS_PER_TENANT + 5
    );

    // Tenant b can still create a ban after tenant a reaches its cap.
    let (status, body) = harness
        .post(
            "/api/v1/banned",
            &harness.tenant_b_token,
            json!({ "as": "clientid", "who": "b-allowed" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "tenant b ban: {body}");
    assert_eq!(data_rows(&body)[0]["tenant"], "b");

    // 105 bans in tenant a do not affect lookups in tenant b.
    assert!(harness
        .state
        .bans
        .is_banned_in_tenant("a", "cap-0", None, None));
    assert!(harness
        .state
        .bans
        .is_banned_in_tenant("a", "cap-104", None, None));
    assert!(!harness
        .state
        .bans
        .is_banned_in_tenant("b", "cap-0", None, None));
    assert!(!harness
        .state
        .bans
        .is_banned_in_tenant("a", "b-allowed", None, None));
    assert!(harness
        .state
        .bans
        .is_banned_in_tenant("b", "b-allowed", None, None));
    assert!(!harness
        .state
        .bans
        .is_banned_in_tenant("c", "cap-0", None, None));
}

#[tokio::test]
async fn pattern_bans_require_global_admin_and_validate_regex() {
    let harness = Ma1Harness::new();

    for kind in ["clientid_re", "username_re"] {
        let (status, body) = harness
            .post(
                "/api/v1/banned",
                &harness.tenant_a_token,
                json!({ "as": kind, "who": "^spam-" }),
            )
            .await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "tenant {kind} must return 403: {body}"
        );
        assert_eq!(body["code"], "FORBIDDEN");
        assert_eq!(
            body["message"],
            "pattern bans require global administrator role"
        );
    }

    let (status, body) = harness.get("/api/v1/banned", &harness.tenant_a_token).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        data_rows(&body).is_empty(),
        "tenant pattern bans were stored: {body}"
    );

    for kind in ["clientid_re", "username_re"] {
        let (status, body) = harness
            .post(
                "/api/v1/banned",
                &harness.admin_token,
                json!({ "as": kind, "who": "[unclosed", "tenant": "a" }),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "invalid {kind}: {body}");
        assert_eq!(body["code"], "BAD_REQUEST");

        let (status, body) = harness
            .post(
                "/api/v1/banned",
                &harness.admin_token,
                json!({ "as": kind, "who": "(?:a{100}){100}", "tenant": "a" }),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "oversized {kind}: {body}");
        assert_eq!(body["code"], "BAD_REQUEST");
    }

    let (status, body) = harness.get("/api/v1/banned", &harness.admin_token).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        data_rows(&body).is_empty(),
        "bad patterns were stored: {body}"
    );

    let (status, body) = harness
        .post(
            "/api/v1/banned",
            &harness.admin_token,
            json!({ "as": "clientid_re", "who": "^spam-", "tenant": "a" }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "valid regex: {body}");
    assert!(harness
        .state
        .bans
        .is_banned_in_tenant("a", "spam-1", None, None));
    assert!(!harness
        .state
        .bans
        .is_banned_in_tenant("a", "ham-1", None, None));
}
