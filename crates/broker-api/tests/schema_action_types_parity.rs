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

fn openapi_published_40() -> BTreeSet<String> {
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
        40,
        "openapi.json must list exactly 40 published action types"
    );
    assert!(
        !set.contains("webhook"),
        "webhook alias must not appear alongside http in /api/v1/action_types"
    );
    set
}

fn schema_kind_for_published(name: &str) -> &str {
    match name {
        "mqtt" => "mqtt_bridge",
        "kafka_producer" => "kafka",
        "confluent_producer" => "confluent",
        "sqlserver" => "mssql",
        "timescale" => "timescaledb",
        "opents" => "opentsdb",
        "aws_timestream" => "timestream",
        "azure_blob_storage" => "azure_blob",
        "azure_event_hub_producer" => "azure_eventhubs",
        "gcp_pubsub_producer" => "gcp_pubsub",
        "dynamo" => "dynamodb",
        other => other,
    }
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
async fn all_40_published_action_types_match_across_openapi_action_types_and_schemas() {
    let published = openapi_published_40();

    // 1. SPEC_ACTION_TYPES matches all 40 published OpenAPI types exactly.
    let spec_set: BTreeSet<String> = SPEC_ACTION_TYPES.iter().map(|s| (*s).to_string()).collect();
    assert_eq!(
        spec_set, published,
        "SPEC_ACTION_TYPES must match all 40 published OpenAPI types"
    );

    // 2. GET /api/v1/action_types returns all 40 published types.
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
        api_action_types, published,
        "GET /api/v1/action_types must return all 40 published OpenAPI types"
    );

    // 3. GET /api/v1/schemas/connectors covers every published type mapped to its runtime schema key.
    let (status, conn_schema_body) =
        response_json(get_schema(Path("connectors".to_string())).await).await;
    assert_eq!(status, StatusCode::OK);
    let conn_by_type = schema_types_map(&conn_schema_body);
    for t in &published {
        let mapped = schema_kind_for_published(t);
        assert!(
            conn_by_type.contains_key(mapped),
            "GET /api/v1/schemas/connectors is missing schema type {mapped:?} (published {t:?})"
        );
    }
    assert!(
        !conn_by_type.contains_key("azure_blob_storage"),
        "legacy connector schema azure_blob_storage must stay mapped to azure_blob"
    );
    assert!(
        !conn_by_type.contains_key("mqtt"),
        "legacy connector schema mqtt must stay mapped to mqtt_bridge"
    );

    // 4. GET /api/v1/schemas/actions covers every published type mapped to its runtime schema key.
    let (status, act_schema_body) =
        response_json(get_schema(Path("actions".to_string())).await).await;
    assert_eq!(status, StatusCode::OK);
    let act_by_type = schema_types_map(&act_schema_body);
    for t in &published {
        let mapped = schema_kind_for_published(t);
        assert!(
            act_by_type.contains_key(mapped),
            "GET /api/v1/schemas/actions is missing schema type {mapped:?} (published {t:?})"
        );
    }
    for legacy in ["mqtt", "opents", "aws_timestream"] {
        assert!(
            !act_by_type.contains_key(legacy),
            "legacy action schema {legacy:?} must stay mapped to its canonical schema key"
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

#[test]
fn every_listed_action_type_is_ready_and_recognized() {
    for name in SPEC_ACTION_TYPES {
        assert!(
            broker_config::is_kind_ready(name),
            "listed action type {name:?} must be recognized as ready"
        );
    }
}
