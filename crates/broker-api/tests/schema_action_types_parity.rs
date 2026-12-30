//! Contract test asserting 100% 41-type parity across `openapi.json`,
//! `SPEC_ACTION_TYPES`, `GET /api/v1/action_types`, `GET /api/v1/schemas/connectors`,
//! and `GET /api/v1/schemas/actions` (`CN0-02`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use axum::extract::{Path, Query};
use axum::http::StatusCode;
use broker_api::v5::rules::get_action_types;
use broker_api::v5::schemas::get_schema;
use broker_api::v5::typed::SPEC_ACTION_TYPES;
use serde_json::Value;

async fn response_json(response: axum::response::Response) -> (StatusCode, Value) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .expect("read response body");
    let value: Value = serde_json::from_slice(&bytes).expect("parse response JSON");
    (status, value)
}

fn openapi_canonical_41() -> BTreeSet<String> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let openapi_path = manifest_dir.join("../../docs/_inventory/openapi.json");
    let raw = std::fs::read_to_string(&openapi_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", openapi_path.display()));
    let spec: Value = serde_json::from_str(&raw).expect("valid openapi.json");
    let items = spec["paths"]["/api/v1/action_types"]["get"]["responses"]["200"]["content"]
        ["application/json"]["schema"]["items"]["enum"]
        .as_array()
        .expect("openapi /api/v1/action_types enum array");
    let set: BTreeSet<String> = items
        .iter()
        .map(|v| v.as_str().expect("enum string").to_string())
        .collect();
    assert_eq!(
        set.len(),
        41,
        "openapi.json must list exactly 41 canonical types"
    );
    set
}

fn schema_types_map(schema_str_json: &Value) -> BTreeMap<String, Value> {
    let raw = schema_str_json
        .as_str()
        .expect("schema endpoint must return a JSON string (C05-10)");
    let parsed: Value = serde_json::from_str(raw).expect("schema string must parse as JSON");
    let obj = parsed.as_object().expect("schema root must be an object");
    let mut by_type = BTreeMap::new();
    for (_key, entry) in obj {
        if let Some(t) = entry
            .get("properties")
            .and_then(|p| p.get("type"))
            .and_then(|t| t.get("default"))
            .and_then(|d| d.as_str())
        {
            by_type.insert(t.to_string(), entry.clone());
        }
    }
    by_type
}

#[tokio::test]
async fn all_41_canonical_types_match_across_openapi_action_types_and_schemas() {
    let canonical = openapi_canonical_41();

    // 1. SPEC_ACTION_TYPES matches all 41 canonical OpenAPI types exactly.
    let spec_set: BTreeSet<String> = SPEC_ACTION_TYPES.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(
        spec_set, canonical,
        "SPEC_ACTION_TYPES must match all 41 canonical OpenAPI types"
    );

    // 2. GET /api/v1/action_types returns all 41 canonical types.
    let (status, action_types_body) =
        response_json(get_action_types(Query(std::collections::HashMap::new())).await).await;
    assert_eq!(status, StatusCode::OK);
    let api_action_types: BTreeSet<String> = action_types_body
        .as_array()
        .expect("action_types array")
        .iter()
        .map(|v| v.as_str().expect("string").to_string())
        .collect();
    assert_eq!(
        api_action_types, canonical,
        "GET /api/v1/action_types must return all 41 canonical OpenAPI types"
    );

    // 3. GET /api/v1/schemas/connectors covers all 41 canonical types with canonical names.
    let (status, conn_schema_body) =
        response_json(get_schema(Path("connectors".to_string())).await).await;
    assert_eq!(status, StatusCode::OK);
    let conn_by_type = schema_types_map(&conn_schema_body);
    for t in &canonical {
        assert!(
            conn_by_type.contains_key(t),
            "GET /api/v1/schemas/connectors is missing canonical type {t:?}"
        );
    }
    assert!(
        !conn_by_type.contains_key("azure_blob_storage"),
        "legacy connector type azure_blob_storage must be renamed to azure_blob"
    );
    assert!(
        !conn_by_type.contains_key("mqtt"),
        "legacy connector type mqtt must be renamed to mqtt_bridge"
    );

    // 4. GET /api/v1/schemas/actions covers all 41 canonical types with canonical names.
    let (status, act_schema_body) =
        response_json(get_schema(Path("actions".to_string())).await).await;
    assert_eq!(status, StatusCode::OK);
    let act_by_type = schema_types_map(&act_schema_body);
    for t in &canonical {
        assert!(
            act_by_type.contains_key(t),
            "GET /api/v1/schemas/actions is missing canonical type {t:?}"
        );
    }
    for legacy in ["mqtt", "opents", "aws_timestream"] {
        assert!(
            !act_by_type.contains_key(legacy),
            "legacy action type {legacy:?} must be renamed to its canonical type"
        );
    }

    // 5. Verify required lists for key newly-added action schemas match handler validation.
    let check_required = |kind: &str, expected: &[&str]| {
        let entry = &act_by_type[kind];
        let actual: BTreeSet<String> = entry["required"]
            .as_array()
            .unwrap_or_else(|| panic!("action schema {kind:?} missing required array"))
            .iter()
            .map(|v| v.as_str().expect("string").to_string())
            .collect();
        let exp: BTreeSet<String> = expected.iter().map(|s| (*s).to_string()).collect();
        assert_eq!(actual, exp, "required fields mismatch for action {kind:?}");
    };
    check_required("s3", &["name", "connector", "bucket", "key"]);
    check_required("azure_blob", &["name", "connector", "container", "blob"]);
    check_required("bigquery", &["name", "connector", "dataset", "table"]);
    check_required("dynamodb", &["name", "connector", "table", "hash_key"]);
    check_required(
        "snowflake",
        &["name", "connector", "database", "schema", "pipe"],
    );
    check_required("tablestore", &["name", "connector", "table_name"]);
    check_required("timescaledb", &["name", "connector", "sql"]);
    check_required("webhook", &["name", "connector"]);
    check_required("console", &["name", "connector"]);
    check_required("disk_log", &["name", "connector"]);
}
