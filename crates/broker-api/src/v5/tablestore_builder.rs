//! v5 Tablestore action sink builder.
//!
//! Aligns the `/api/v5/actions` schema with Alibaba Cloud OTS
//! `storage_model_type` (`"timeseries"` or `"wide_column"`).

use std::collections::BTreeMap;
use std::sync::Arc;

use broker_connectors_enterprise::tablestore::{
    AttributeColumnMapping, AttributeColumnType, HttpTablestoreTransport, PrimaryKeyMapping,
    TablestoreSink, TablestoreSinkConfig,
};
use broker_connectors_enterprise::tablestore_ots::{
    MetaUpdateMode, TimeseriesConfig, TimeseriesFieldMapping, TimeseriesFieldType,
};

use super::action_sinks::ActionResourceOpts;
use super::actions::ActionRecord;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageModelType {
    Timeseries,
    WideColumn,
}

fn non_empty_str(val: Option<&serde_json::Value>) -> Option<String> {
    val.and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn first_connector_str(doc: &serde_json::Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(s) = non_empty_str(doc.get(key)) {
            return Some(s);
        }
    }
    None
}

fn required_connector_field(
    doc: &serde_json::Value,
    connector: &str,
    action_id: &str,
    keys: &[&str],
    field: &str,
) -> Result<String, String> {
    first_connector_str(doc, keys).ok_or_else(|| {
        format!("connector {connector:?} is missing required field: {field} (action {action_id:?})")
    })
}

fn connector_timeout_ms(doc: &serde_json::Value) -> Option<u64> {
    doc.get("timeout_ms")
        .or_else(|| doc.get("timeout"))
        .and_then(|v| v.as_u64())
}

fn param_str(record: &ActionRecord, key: &str) -> Option<String> {
    non_empty_str(record.parameters.get(key))
}

fn parse_storage_model_type(record: &ActionRecord) -> Result<StorageModelType, String> {
    if let Some(raw) = param_str(record, "storage_model_type") {
        return match raw.as_str() {
            "timeseries" => Ok(StorageModelType::Timeseries),
            "wide_column" => Ok(StorageModelType::WideColumn),
            other => Err(format!(
                "action {:?} has unknown storage_model_type {other:?}: expected \"timeseries\" or \"wide_column\"",
                record.id
            )),
        };
    }
    if param_str(record, "measurement").is_some() {
        return Ok(StorageModelType::Timeseries);
    }
    if record
        .parameters
        .get("primary_keys")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| !arr.is_empty())
    {
        return Ok(StorageModelType::WideColumn);
    }
    Err(format!(
        "action {:?} requires storage_model_type (\"timeseries\" or \"wide_column\"), measurement, or primary_keys",
        record.id
    ))
}

fn parse_meta_update_mode(record: &ActionRecord) -> Result<MetaUpdateMode, String> {
    match param_str(record, "meta_update_model").as_deref() {
        None | Some("MUM_NORMAL") => Ok(MetaUpdateMode::MumNormal),
        Some("MUM_IGNORE") => Ok(MetaUpdateMode::MumIgnore),
        Some(other) => Err(format!(
            "action {:?} has unknown meta_update_model {other:?}: expected \"MUM_NORMAL\" or \"MUM_IGNORE\"",
            record.id
        )),
    }
}

fn parse_timeseries_tags(record: &ActionRecord) -> Result<BTreeMap<String, String>, String> {
    let mut tags = BTreeMap::new();
    let Some(raw) = record.parameters.get("tags") else {
        return Ok(tags);
    };
    if raw.is_null() {
        return Ok(tags);
    }
    let Some(obj) = raw.as_object() else {
        return Err(format!(
            "action {:?} field `parameters.tags` must be an object",
            record.id
        ));
    };
    for (k, v) in obj {
        let val = v
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| format!("action {:?} tag {k:?} must be a string template", record.id))?;
        tags.insert(k.clone(), val);
    }
    Ok(tags)
}

fn parse_timeseries_fields(record: &ActionRecord) -> Result<Vec<TimeseriesFieldMapping>, String> {
    let items = record
        .parameters
        .get("fields")
        .and_then(|v| v.as_array())
        .filter(|arr| !arr.is_empty())
        .ok_or_else(|| format!("action {:?} is missing required field: fields", record.id))?;
    let mut fields = Vec::with_capacity(items.len());
    for item in items {
        let column = item
            .get("column")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                format!(
                    "action {:?} field `parameters.fields` entry is missing column",
                    record.id
                )
            })?;
        let value = item
            .get("value")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                format!(
                    "action {:?} field `parameters.fields` entry {column:?} is missing a string value template",
                    record.id
                )
            })?;
        let is_binary = item
            .get("isbinary")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let is_int = item.get("isint").and_then(|v| v.as_bool()).unwrap_or(false);
        let field_type = if is_binary {
            TimeseriesFieldType::Binary
        } else if is_int {
            TimeseriesFieldType::Integer
        } else {
            TimeseriesFieldType::Auto
        };
        fields.push(TimeseriesFieldMapping {
            column: column.to_string(),
            value: value.to_string(),
            field_type,
        });
    }
    Ok(fields)
}

fn parse_timestamp_param(record: &ActionRecord) -> Option<String> {
    let val = record.parameters.get("timestamp")?;
    if let Some(s) = non_empty_str(Some(val)) {
        return Some(s);
    }
    val.as_i64().map(|n| n.to_string())
}

fn parse_attribute_columns(record: &ActionRecord) -> Result<Vec<AttributeColumnMapping>, String> {
    if let Some(raw_attrs) = record.parameters.get("attribute_columns") {
        return serde_json::from_value(raw_attrs.clone()).map_err(|e| {
            format!(
                "action {:?} has invalid `parameters.attribute_columns`: {e}",
                record.id
            )
        });
    }
    let Some(items) = record.parameters.get("fields").and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    let mut attrs = Vec::with_capacity(items.len());
    for item in items {
        let column = item
            .get("column")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                format!(
                    "action {:?} field `parameters.fields` entry is missing column",
                    record.id
                )
            })?;
        let value = item
            .get("value")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                format!(
                    "action {:?} field `parameters.fields` entry {column:?} is missing a string value template",
                    record.id
                )
            })?;
        let data_type = if item
            .get("isbinary")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            AttributeColumnType::Binary
        } else if item.get("isint").and_then(|v| v.as_bool()).unwrap_or(false) {
            AttributeColumnType::Integer
        } else {
            AttributeColumnType::String
        };
        attrs.push(AttributeColumnMapping {
            name: column.to_string(),
            source: value.to_string(),
            data_type,
        });
    }
    Ok(attrs)
}

/// Validate required parameters for a v5 Tablestore action before sink build.
pub(crate) fn validate_tablestore_parameters(record: &ActionRecord) -> Result<(), String> {
    if param_str(record, "table_name").is_none() {
        return Err(format!(
            "action {:?} is missing required field: table_name (field `parameters.table_name`)",
            record.id
        ));
    }
    let storage_model = parse_storage_model_type(record)?;
    parse_meta_update_mode(record)?;
    match storage_model {
        StorageModelType::Timeseries => {
            if param_str(record, "measurement").is_none() {
                return Err(format!(
                    "action {:?} is missing required field: measurement (field `parameters.measurement`)",
                    record.id
                ));
            }
            match record.parameters.get("fields") {
                Some(fields) if fields.as_array().is_some_and(|items| !items.is_empty()) => {}
                Some(_) => {
                    return Err(format!(
                        "action {:?} has invalid field `parameters.fields`: must be a non-empty list of {{column, value}} objects",
                        record.id
                    ));
                }
                None => {
                    return Err(format!(
                        "action {:?} is missing required field: fields (field `parameters.fields`)",
                        record.id
                    ));
                }
            }
        }
        StorageModelType::WideColumn => match record.parameters.get("primary_keys") {
            Some(pks) if pks.as_array().is_some_and(|items| !items.is_empty()) => {}
            Some(_) => {
                return Err(format!(
                    "action {:?} has invalid field `parameters.primary_keys`: must be a non-empty list of primary key mappings",
                    record.id
                ));
            }
            None => {
                return Err(format!(
                    "action {:?} is missing required field: primary_keys (field `parameters.primary_keys`)",
                    record.id
                ));
            }
        },
    }
    Ok(())
}

/// Build a v5 Tablestore sink (`timeseries` or `wide_column`).
pub(crate) fn build_tablestore_sink(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
    _opts: &ActionResourceOpts,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    let connector = record.connector.trim();
    let endpoint = required_connector_field(
        connector_doc,
        connector,
        &record.id,
        &["endpoint", "url"],
        "endpoint",
    )?;
    let instance_name = required_connector_field(
        connector_doc,
        connector,
        &record.id,
        &["instance_name", "instance"],
        "instance_name",
    )?;
    let access_key_id = required_connector_field(
        connector_doc,
        connector,
        &record.id,
        &["access_key_id", "ak"],
        "access_key_id",
    )?;
    let access_key_secret = required_connector_field(
        connector_doc,
        connector,
        &record.id,
        &["access_key_secret", "sk"],
        "access_key_secret",
    )?;
    let sts_token = first_connector_str(connector_doc, &["sts_token", "security_token"]);

    let table_name = param_str(record, "table_name").ok_or_else(|| {
        format!(
            "action {:?} is missing required field: table_name",
            record.id
        )
    })?;
    let storage_model = parse_storage_model_type(record)?;
    let timeout_ms = connector_timeout_ms(connector_doc);

    match storage_model {
        StorageModelType::Timeseries => {
            let measurement = param_str(record, "measurement").ok_or_else(|| {
                format!(
                    "action {:?} is missing required field: measurement",
                    record.id
                )
            })?;
            let meta_update_model = parse_meta_update_mode(record)?;
            let tags = parse_timeseries_tags(record)?;
            let fields = parse_timeseries_fields(record)?;
            let ts_cfg = TimeseriesConfig {
                measurement: measurement.clone(),
                data_source: param_str(record, "data_source"),
                tags,
                fields,
                timestamp: parse_timestamp_param(record),
                meta_update_model,
            };
            let config = TablestoreSinkConfig {
                endpoint,
                instance_name,
                table_name,
                access_key_id,
                access_key_secret,
                primary_keys: Vec::new(),
                attribute_columns: Vec::new(),
                measurement,
                batch_size: Some(1),
                buffer_capacity: Some(10_000),
                linger_ms: Some(0),
                timeout_ms,
            };
            let client = reqwest::Client::builder()
                .timeout(config.timeout())
                .build()
                .unwrap_or_default();
            let transport = HttpTablestoreTransport::new_timeseries(&config, client, sts_token)
                .map_err(|error| {
                    format!(
                        "action {:?} cannot build its tablestore transport: {error}",
                        record.id
                    )
                })?;
            let sink = TablestoreSink::new_timeseries(config, ts_cfg, Arc::new(transport))
                .map_err(|error| {
                    format!(
                        "action {:?} cannot build its tablestore sink: {error}",
                        record.id
                    )
                })?;
            Ok(Arc::new(sink))
        }
        StorageModelType::WideColumn => {
            let raw_pks = record.parameters.get("primary_keys").ok_or_else(|| {
                format!(
                    "action {:?} is missing required field: primary_keys",
                    record.id
                )
            })?;
            let primary_keys: Vec<PrimaryKeyMapping> = serde_json::from_value(raw_pks.clone())
                .map_err(|e| {
                    format!(
                        "action {:?} has invalid `parameters.primary_keys`: {e}",
                        record.id
                    )
                })?;
            if primary_keys.is_empty() {
                return Err(format!(
                    "action {:?} `parameters.primary_keys` must not be empty",
                    record.id
                ));
            }
            let attribute_columns = parse_attribute_columns(record)?;
            let measurement =
                param_str(record, "measurement").unwrap_or_else(|| table_name.clone());
            let config = TablestoreSinkConfig {
                endpoint,
                instance_name,
                table_name,
                access_key_id,
                access_key_secret,
                primary_keys,
                attribute_columns,
                measurement,
                batch_size: Some(1),
                buffer_capacity: Some(10_000),
                linger_ms: Some(0),
                timeout_ms,
            };
            let client = reqwest::Client::builder()
                .timeout(config.timeout())
                .build()
                .unwrap_or_default();
            let transport = HttpTablestoreTransport::new(&config, client)
                .map(|t| t.with_sts_token(sts_token))
                .map_err(|error| {
                    format!(
                        "action {:?} cannot build its tablestore transport: {error}",
                        record.id
                    )
                })?;
            let sink = TablestoreSink::new(config, Arc::new(transport)).map_err(|error| {
                format!(
                    "action {:?} cannot build its tablestore sink: {error}",
                    record.id
                )
            })?;
            Ok(Arc::new(sink))
        }
    }
}
