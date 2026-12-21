//! v5 Snowflake Snowpipe Streaming REST API v2 sink builder (CX-01).
//!
//! Validates connector and action parameters, resolves `file:` / `env:` secret
//! references fail-closed, rejects `snowflake_aggregated` / aggregated-only
//! fields and `private_key_password`, and wires `HttpSnowflakeTransport` with
//! redirects disabled.

use std::sync::Arc;

use broker_connectors_enterprise::snowflake::{
    HttpSnowflakeTransport, SnowflakeSink, SnowflakeSinkConfig,
};

use super::action_sinks::ActionResourceOpts;
use super::actions::ActionRecord;

const AGGREGATED_FIELDS: &[&str] = &["stage", "aggregation", "dsn", "proxy"];

fn non_empty_str(val: Option<&serde_json::Value>) -> Option<String> {
    val.and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn lookup_str(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
    keys: &[&str],
) -> Option<String> {
    let params = connector_doc.get("parameters");
    for key in keys {
        if let Some(v) = non_empty_str(record.parameters.get(key)) {
            return Some(v);
        }
        if let Some(v) = non_empty_str(connector_doc.get(key)) {
            return Some(v);
        }
        if let Some(v) = params.and_then(|p| non_empty_str(p.get(key))) {
            return Some(v);
        }
    }
    None
}

fn doc_has_field(doc: &serde_json::Value, key: &str) -> bool {
    let top = doc.get(key).is_some_and(|v| !v.is_null());
    let nested = doc
        .get("parameters")
        .and_then(|p| p.get(key))
        .is_some_and(|v| !v.is_null());
    top || nested
}

fn resolve_secret_value(raw: &str, field: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.starts_with("file:") || trimmed.starts_with("env:") {
        let bytes = broker_config::secrets::resolve_secret(trimmed)
            .map_err(|e| format!("snowflake {field} secret resolution failed: {e}"))?;
        let text = String::from_utf8(bytes)
            .map_err(|_| format!("snowflake {field} secret is not valid UTF-8"))?;
        let resolved = text.trim().to_string();
        if resolved.is_empty() {
            return Err(format!("snowflake {field} secret resolved empty"));
        }
        return Ok(resolved);
    }
    Ok(trimmed.to_string())
}

fn normalize_http_endpoint(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("https://{trimmed}")
    }
}

/// Connector-level field validation used by `/api/v1/connectors` create/update.
pub(crate) fn validate_snowflake_connector_doc(body: &serde_json::Value) -> Option<&'static str> {
    let params = body.get("parameters");
    let mode_agg = non_empty_str(body.get("mode"))
        .or_else(|| params.and_then(|p| non_empty_str(p.get("mode"))))
        .is_some_and(|m| m.eq_ignore_ascii_case("aggregated"));
    if mode_agg {
        return Some("mode");
    }
    for field in AGGREGATED_FIELDS {
        if doc_has_field(body, field) {
            return Some(field);
        }
    }
    if non_empty_str(body.get("private_key_password"))
        .or_else(|| params.and_then(|p| non_empty_str(p.get("private_key_password"))))
        .is_some()
    {
        return Some("private_key_password");
    }
    let has_field = |keys: &[&str]| {
        keys.iter().any(|k| {
            non_empty_str(body.get(k))
                .or_else(|| params.and_then(|p| non_empty_str(p.get(k))))
                .is_some()
        })
    };
    if !has_field(&["account"]) {
        return Some("account");
    }
    if !has_field(&["pipe_user", "user", "username"]) {
        return Some("pipe_user");
    }
    let has_key = has_field(&["private_key_pem", "private_key"]);
    let has_jwt = has_field(&["jwt"]);
    if !has_key && !has_jwt {
        return Some("private_key_pem");
    }
    if has_key && has_jwt {
        return Some("jwt");
    }
    if !has_field(&["server", "endpoint", "url"]) {
        return Some("server");
    }
    None
}

/// Build the action's `snowflake` Snowpipe Streaming REST API v2 sink.
pub(crate) fn build_snowflake_sink(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
    _opts: &ActionResourceOpts,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    let connector = record.connector.trim().to_string();
    if let Some(mode) = lookup_str(record, connector_doc, &["mode"]) {
        if mode.eq_ignore_ascii_case("aggregated") {
            return Err(format!(
                "action {:?} cannot use snowflake mode \"aggregated\" in MVP",
                record.id
            ));
        }
    }
    for field in AGGREGATED_FIELDS {
        let in_action = record.parameters.get(field).is_some_and(|v| !v.is_null());
        if in_action || doc_has_field(connector_doc, field) {
            return Err(format!(
                "action {:?} uses unsupported aggregated snowflake field: {field}",
                record.id
            ));
        }
    }
    if lookup_str(record, connector_doc, &["private_key_password"]).is_some() {
        return Err("encrypted PKCS#8 private_key_password is not supported".to_string());
    }

    let account = lookup_str(record, connector_doc, &["account"]).ok_or_else(|| {
        format!(
            "connector {connector:?} is missing required field: account (action {:?})",
            record.id
        )
    })?;
    let user =
        lookup_str(record, connector_doc, &["pipe_user", "user", "username"]).ok_or_else(|| {
            format!(
                "connector {connector:?} is missing required field: pipe_user (action {:?})",
                record.id
            )
        })?;
    let raw_key = lookup_str(record, connector_doc, &["private_key", "private_key_pem"]);
    let raw_jwt = lookup_str(record, connector_doc, &["jwt"]);
    let (private_key_pem, jwt) = match (raw_key, raw_jwt) {
        (Some(_), Some(_)) => {
            return Err(format!(
                "connector {connector:?} must supply exactly one of private_key or jwt, not both"
            ));
        }
        (None, None) => {
            return Err(format!(
                "connector {connector:?} is missing required field: private_key or jwt (action {:?})",
                record.id
            ));
        }
        (Some(k), None) => (resolve_secret_value(&k, "private_key")?, None),
        (None, Some(j)) => (String::new(), Some(resolve_secret_value(&j, "jwt")?)),
    };

    let database = non_empty_str(record.parameters.get("database"))
        .ok_or_else(|| format!("action {:?} is missing required field: database", record.id))?;
    let schema = non_empty_str(record.parameters.get("schema"))
        .ok_or_else(|| format!("action {:?} is missing required field: schema", record.id))?;
    let pipe = non_empty_str(record.parameters.get("pipe"))
        .ok_or_else(|| format!("action {:?} is missing required field: pipe", record.id))?;
    let channel = lookup_str(record, connector_doc, &["channel"])
        .unwrap_or_else(|| format!("indra-{connector}"));
    let role = lookup_str(record, connector_doc, &["role"]);
    let endpoint = lookup_str(record, connector_doc, &["server", "endpoint", "url"])
        .map(|v| normalize_http_endpoint(&v));
    let timeout_ms = connector_doc
        .get("timeout_ms")
        .or_else(|| connector_doc.get("timeout"))
        .and_then(|v| v.as_u64());

    let config = SnowflakeSinkConfig {
        account,
        user,
        database,
        schema,
        pipe: pipe.clone(),
        table_template: pipe,
        private_key_pem,
        jwt,
        endpoint,
        role,
        channel,
        column_mappings: std::collections::HashMap::new(),
        batch_size: Some(1),
        batch_bytes: Some(4_194_304),
        linger_ms: Some(0),
        max_retries: Some(3),
        initial_backoff_ms: Some(100),
        max_backoff_ms: Some(2_000),
        timeout_ms,
    };
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(config.timeout())
        .build()
        .map_err(|e| {
            format!(
                "action {:?} cannot build snowflake HTTP client: {e}",
                record.id
            )
        })?;
    let transport = HttpSnowflakeTransport::new(&config, client).map_err(|error| {
        format!(
            "action {:?} cannot build its snowflake transport: {error}",
            record.id
        )
    })?;
    let sink = SnowflakeSink::new(config, Arc::new(transport)).map_err(|error| {
        format!(
            "action {:?} cannot build its snowflake sink: {error}",
            record.id
        )
    })?;
    Ok(Arc::new(sink))
}
