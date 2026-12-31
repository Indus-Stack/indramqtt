//! Shared validation and parsing helpers for v5 actions and connectors.
//!
//! Keeps `actions.rs`, `action_sinks.rs`, and `rules.rs` small while
//! failing closed on unsupported or malformed operator inputs.

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use std::time::Duration;

use crate::v5::actions::ActionRecord;
use crate::v5::rules::{
    extract_target_host_port, probe_health_check_timeout, probe_kind_needs_target,
};

const MS_PER_SECOND: u64 = 1_000;
const MS_PER_MINUTE: u64 = 60 * MS_PER_SECOND;
const MS_PER_HOUR: u64 = 60 * MS_PER_MINUTE;
const MS_PER_DAY: u64 = 24 * MS_PER_HOUR;

/// Reject `fallback_actions` on `POST /api/v1/actions` and
/// `PUT /api/v1/actions/{id}` when present and non-empty or non-array.
///
/// Omitted or `[]` is accepted.
pub(crate) fn reject_non_empty_fallback_actions(body: &serde_json::Value) -> Result<(), String> {
    let Some(value) = body.get("fallback_actions") else {
        return Ok(());
    };
    match value {
        serde_json::Value::Array(items) if items.is_empty() => Ok(()),
        serde_json::Value::Array(_) => {
            Err("field `fallback_actions` is not supported yet; omit it or pass []".to_string())
        }
        _ => Err("field `fallback_actions` must be an empty array []".to_string()),
    }
}

/// Parsed DynamoDB partition and sort key types (`"S"`, `"N"`, or `"B"`).
#[cfg(feature = "dynamodb")]
pub(crate) struct DynamoKeyTypes {
    pub(crate) partition_key_type: String,
    pub(crate) sort_key_type: String,
}

fn param_value<'a>(record: &'a ActionRecord, key: &str) -> Option<&'a serde_json::Value> {
    record
        .parameters
        .get(key)
        .or_else(|| record.params.get(key))
}

#[cfg(feature = "dynamodb")]
fn normalize_dynamo_key_type(
    action_id: &str,
    field: &str,
    value: &serde_json::Value,
) -> Result<String, String> {
    let Some(text) = value.as_str() else {
        return Err(format!(
            "action {action_id:?} field `parameters.{field}` must be \"S\", \"N\", or \"B\""
        ));
    };
    match text.trim().to_ascii_uppercase().as_str() {
        "S" => Ok("S".to_string()),
        "N" => Ok("N".to_string()),
        "B" => Ok("B".to_string()),
        _ => Err(format!(
            "action {action_id:?} field `parameters.{field}` must be \"S\", \"N\", or \"B\": {text:?}"
        )),
    }
}

#[cfg(feature = "dynamodb")]
fn resolve_dynamo_key_pair(
    record: &ActionRecord,
    primary: &str,
    alias: &str,
) -> Result<String, String> {
    let primary_val = match param_value(record, primary) {
        Some(v) if !v.is_null() => Some(normalize_dynamo_key_type(&record.id, primary, v)?),
        _ => None,
    };
    let alias_val = match param_value(record, alias) {
        Some(v) if !v.is_null() => Some(normalize_dynamo_key_type(&record.id, alias, v)?),
        _ => None,
    };
    match (primary_val, alias_val) {
        (Some(p), Some(a)) if p != a => Err(format!(
            "action {:?} has conflicting `{primary}` ({p:?}) and `{alias}` ({a:?})",
            record.id
        )),
        (Some(p), _) => Ok(p),
        (None, Some(a)) => Ok(a),
        (None, None) => Ok("S".to_string()),
    }
}

/// Parse `partition_key_type`/`hash_key_type` and `sort_key_type`/`range_key_type`.
///
/// Accepts `"S"`, `"N"`, `"B"` case-insensitively and defaults to `"S"`.
/// Rejects invalid values or conflicting aliases.
#[cfg(feature = "dynamodb")]
pub(crate) fn parse_dynamodb_key_config(record: &ActionRecord) -> Result<DynamoKeyTypes, String> {
    let partition_key_type =
        resolve_dynamo_key_pair(record, "partition_key_type", "hash_key_type")?;
    let sort_key_type = resolve_dynamo_key_pair(record, "sort_key_type", "range_key_type")?;
    Ok(DynamoKeyTypes {
        partition_key_type,
        sort_key_type,
    })
}

/// Parse `rotation.retention_period` into milliseconds.
///
/// Accepts `"infinity"` (`None`), bare positive integer days (`7` or `"7"`),
/// or duration strings (`"7d"`, `"24h"`, `"30m"`, `"3600s"`, `"500ms"`).
/// Rejects `<= 0` or invalid strings.
pub(crate) fn parse_disk_log_retention_ms(
    action_id: &str,
    connector: &str,
    connector_doc: &serde_json::Value,
) -> Result<Option<u64>, String> {
    let Some(rotation) = connector_doc.get("rotation") else {
        return Ok(None);
    };
    let Some(value) = rotation.get("retention_period") else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    let bad = |detail: &str| {
        format!(
            "connector {connector:?} field `rotation.retention_period` {detail} (action {action_id:?})"
        )
    };
    match value {
        serde_json::Value::Number(num) => {
            let Some(days) = num.as_u64().filter(|d| *d > 0) else {
                return Err(bad("must be > 0"));
            };
            days.checked_mul(MS_PER_DAY)
                .map(Some)
                .ok_or_else(|| bad("overflows u64 milliseconds"))
        }
        serde_json::Value::String(raw) => {
            let text = raw.trim();
            if text.eq_ignore_ascii_case("infinity") {
                return Ok(None);
            }
            if text.is_empty() {
                return Err(bad("must not be empty"));
            }
            if text.bytes().all(|b| b.is_ascii_digit()) {
                let days = text
                    .parse::<u64>()
                    .map_err(|_| bad(&format!("is invalid: {raw:?}")))?;
                if days == 0 {
                    return Err(bad("must be > 0"));
                }
                return days
                    .checked_mul(MS_PER_DAY)
                    .map(Some)
                    .ok_or_else(|| bad("overflows u64 milliseconds"));
            }
            let lower = text.to_ascii_lowercase();
            let (num_part, unit_ms) = if let Some(n) = lower.strip_suffix("ms") {
                (n, 1_u64)
            } else if let Some(n) = lower.strip_suffix('d') {
                (n, MS_PER_DAY)
            } else if let Some(n) = lower.strip_suffix('h') {
                (n, MS_PER_HOUR)
            } else if let Some(n) = lower.strip_suffix('m') {
                (n, MS_PER_MINUTE)
            } else if let Some(n) = lower.strip_suffix('s') {
                (n, MS_PER_SECOND)
            } else {
                return Err(bad(&format!("is invalid: {raw:?}")));
            };
            if num_part.is_empty() || !num_part.bytes().all(|b| b.is_ascii_digit()) {
                return Err(bad(&format!("is invalid: {raw:?}")));
            }
            let count = num_part
                .parse::<u64>()
                .map_err(|_| bad(&format!("is invalid: {raw:?}")))?;
            if count == 0 {
                return Err(bad("must be > 0"));
            }
            count
                .checked_mul(unit_ms)
                .map(Some)
                .ok_or_else(|| bad("overflows u64 milliseconds"))
        }
        _ => Err(bad("must be a positive integer or duration string")),
    }
}

/// Reject unsupported `parameters.template` and non-UTC `rotation.timezone` on `disk_log`.
pub(crate) fn reject_disk_log_unsupported(
    record: &ActionRecord,
    connector: &str,
    connector_doc: &serde_json::Value,
) -> Result<(), String> {
    if let Some(tpl) = param_value(record, "template") {
        if !tpl.is_null() {
            return Err(format!(
                "action {:?} field `parameters.template` is not supported on disk_log",
                record.id
            ));
        }
    }
    if let Some(tz_val) = connector_doc
        .get("rotation")
        .and_then(|r| r.get("timezone"))
    {
        if !tz_val.is_null() {
            let is_utc = tz_val.as_str().is_some_and(|tz| {
                let t = tz.trim();
                t.eq_ignore_ascii_case("utc") || t.eq_ignore_ascii_case("z") || t == "+00:00"
            });
            if !is_utc {
                return Err(format!(
                    "connector {connector:?} field `rotation.timezone` only supports UTC (action {:?})",
                    record.id
                ));
            }
        }
    }
    Ok(())
}

/// Reject `application_name` and `disable_prepared_statements: true` on `pgsql`.
pub(crate) fn reject_pgsql_unimplemented_fields(
    action_id: &str,
    connector: &str,
    connector_doc: &serde_json::Value,
) -> Result<(), String> {
    if let Some(val) = connector_doc.get("disable_prepared_statements") {
        if !val.is_null() && !val.as_bool().is_some_and(|b| !b) {
            return Err(format!(
                "connector {connector:?} field `disable_prepared_statements` is not supported (action {action_id:?})"
            ));
        }
    }
    if let Some(val) = connector_doc.get("application_name") {
        if !val.is_null() {
            return Err(format!(
                "connector {connector:?} field `application_name` is not supported (action {action_id:?})"
            ));
        }
    }
    Ok(())
}

/// Reject Timestream-for-InfluxDB keys on `aws_timestream` with a clear recommendation.
pub(crate) fn reject_timestream_influxdb_fields(
    kind: &str,
    doc: &serde_json::Value,
) -> Result<(), String> {
    if !kind.trim().eq_ignore_ascii_case("aws_timestream") {
        return Ok(());
    }
    const INFLUX_KEYS: &[&str] = &["bucket", "org", "token", "write_syntax"];
    let check_obj = |obj: &serde_json::Map<String, serde_json::Value>| -> Option<&'static str> {
        INFLUX_KEYS
            .iter()
            .copied()
            .find(|key| obj.get(*key).is_some_and(|v| !v.is_null()))
    };
    let found = doc.as_object().and_then(check_obj).or_else(|| {
        doc.get("parameters")
            .and_then(|p| p.as_object())
            .and_then(check_obj)
    });
    if let Some(key) = found {
        return Err(format!(
            "`aws_timestream` targets AWS Timestream for LiveAnalytics and does not support `{key}`; use connector type `influxdb` for Timestream for InfluxDB"
        ));
    }
    Ok(())
}

/// Parse Timestream precision (`"s"`, `"ms"`, `"us"`, `"ns"` and uppercase names).
pub(crate) fn parse_timestream_precision(
    param_prec: Option<&str>,
    connector_doc: &serde_json::Value,
    action_id: &str,
) -> Result<broker_connectors_enterprise::timestream::TimestreamTimeUnit, String> {
    use broker_connectors_enterprise::timestream::TimestreamTimeUnit;
    let conn_prec = connector_doc
        .get("precision")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let raw = param_prec.or(conn_prec).unwrap_or("ms");
    match raw {
        "s" | "SECONDS" => Ok(TimestreamTimeUnit::Seconds),
        "ms" | "MILLISECONDS" => Ok(TimestreamTimeUnit::Milliseconds),
        "us" | "MICROSECONDS" => Ok(TimestreamTimeUnit::Microseconds),
        "ns" | "NANOSECONDS" => Ok(TimestreamTimeUnit::Nanoseconds),
        other => {
            let target = if param_prec.is_some() {
                "field `parameters.precision`"
            } else {
                "connector setting `precision`"
            };
            Err(format!(
                "action {action_id:?} {target} must be one of s, ms, us, ns: ({other:?})"
            ))
        }
    }
}

/// True when `value` is a supported Timestream precision (`s`, `ms`, `us`, `ns` or uppercase names).
pub(crate) fn is_valid_timestream_precision(value: &str) -> bool {
    matches!(
        value,
        "s" | "SECONDS" | "ms" | "MILLISECONDS" | "us" | "MICROSECONDS" | "ns" | "NANOSECONDS"
    )
}

/// Validate action and connector inputs on `POST /api/v1/actions` so invalid
/// `disk_log`, `dynamodb`, `pgsql`, and `pulsar` inputs return HTTP 400
/// (`BAD_REQUEST`) before `stage_action_sink`.
pub(crate) fn validate_action_create(
    connectors: &crate::v5::rules::ConnectorStore,
    entry: &ActionRecord,
) -> Result<(), String> {
    let kind = crate::v5::action_sinks::canonical_action_kind(&entry.action_type);
    let connector_doc = if entry.connector.is_empty() {
        None
    } else {
        super::rules::resolve_action_connector(connectors, &entry.connector).map(|(_, doc)| doc)
    };
    match kind {
        "disk_log" => {
            let doc = connector_doc.as_ref().unwrap_or(&serde_json::Value::Null);
            reject_disk_log_unsupported(entry, &entry.connector, doc)?;
            parse_disk_log_retention_ms(&entry.id, &entry.connector, doc)?;
        }
        #[cfg(feature = "dynamodb")]
        "dynamodb" => {
            parse_dynamodb_key_config(entry)?;
        }
        "pgsql" => {
            if let Some(doc) = connector_doc.as_ref() {
                reject_pgsql_unimplemented_fields(&entry.id, &entry.connector, doc)?;
            }
        }
        "pulsar" => {
            if let Some(doc) = connector_doc.as_ref() {
                super::pulsar_auth::parse_pulsar_action_auth(
                    doc,
                    entry.connector.trim(),
                    &entry.id,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// InfluxDB authenticated probe for `POST /api/v1/connectors_probe`:
/// HTTP 204 on a successful probe, HTTP 400 (`TEST_FAILED`) on any probe
/// failure, `None` for every non-influxdb kind. The probe is bounded by
/// `timeout` and never follows redirects.
pub(crate) async fn maybe_probe_influxdb_response(
    kind: &str,
    body: &serde_json::Value,
    ssrf: &broker_config::SsrfConf,
    timeout: Duration,
) -> Option<Response> {
    if kind != "influxdb" {
        return None;
    }
    let result = broker_connectors::influxdb::probe_influxdb_doc_bounded(body, ssrf, timeout).await;
    match result {
        Ok(()) => Some(StatusCode::NO_CONTENT.into_response()),
        Err(reason) => Some(influxdb_probe_failed(reason)),
    }
}

/// Run a bounded authenticated `SELECT 1` HTTP probe for ClickHouse connectors.
pub(crate) async fn maybe_probe_clickhouse_response(
    kind: &str,
    body: &serde_json::Value,
    ssrf: &broker_config::SsrfConf,
    timeout: Duration,
) -> Option<Response> {
    if crate::v5::action_sinks::canonical_action_kind(kind) != "clickhouse" {
        return None;
    }
    let field = |keys: &[&str]| -> Option<String> {
        keys.iter().find_map(|k| {
            body.get(*k)
                .or_else(|| body.get("parameters").and_then(|p| p.get(*k)))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
    };
    let Some(raw_url) = field(&["url", "endpoint", "server"]) else {
        return Some(influxdb_probe_failed(
            "missing required field: url for connector type clickhouse",
        ));
    };
    let base = if raw_url.starts_with("http://") || raw_url.starts_with("https://") {
        raw_url
    } else {
        format!("http://{raw_url}")
    };
    let probe_url = format!("{}/", base.trim_end_matches('/'));
    if let Err(reason) = broker_connectors::http_ssrf::validate_http_url(&probe_url, ssrf) {
        return Some(influxdb_probe_failed(format!(
            "clickhouse probe refused: {reason}"
        )));
    }
    let username = field(&["username", "user"]).unwrap_or_else(|| "default".to_string());
    let password = field(&["password"])
        .map(|raw| broker_connectors::resolve_field_secret(&raw))
        .unwrap_or_default();
    let database = field(&["database"]);
    let client = match broker_connectors::http_ssrf::client_builder(ssrf, Some(timeout), 0).build()
    {
        Ok(c) => c,
        Err(err) => {
            return Some(influxdb_probe_failed(format!(
                "clickhouse probe client error: {err}"
            )))
        }
    };
    let mut req = client
        .get(&probe_url)
        .query(&[("query", "SELECT 1")])
        .basic_auth(username, Some(password));
    if let Some(db) = database {
        req = req.query(&[("database", db)]);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => Some(StatusCode::NO_CONTENT.into_response()),
        Ok(resp) => Some(influxdb_probe_failed(format!(
            "clickhouse probe failed with HTTP {}",
            resp.status()
        ))),
        Err(err) => Some(influxdb_probe_failed(format!(
            "clickhouse probe request failed: {err}"
        ))),
    }
}

/// Resolve S3/MinIO `(endpoint, region, access_key_id, secret_access_key)`
/// from a connector or action document, honoring `access_key`/`secret_key`
/// aliases and combining `host` with a separate `port` when present.
pub(crate) fn s3_connection_from_doc(
    doc: &serde_json::Value,
) -> Result<(String, String, String, String), String> {
    let field = |keys: &[&str]| -> Option<String> {
        keys.iter().find_map(|k| {
            doc.get(*k)
                .or_else(|| doc.get("parameters").and_then(|p| p.get(*k)))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
    };
    let port_opt = doc
        .get("port")
        .or_else(|| doc.get("parameters").and_then(|p| p.get("port")))
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
        })
        .filter(|&p| p > 0 && p <= u16::MAX as u64);
    let Some(raw_url) = field(&["endpoint", "url", "server", "host"]) else {
        return Err("missing required field: endpoint for connector type s3".to_string());
    };
    let ssl_disabled = doc
        .get("ssl")
        .or_else(|| doc.get("parameters").and_then(|p| p.get("ssl")))
        .and_then(|ssl| ssl.get("enable"))
        .and_then(|v| v.as_bool())
        == Some(false);
    let scheme = if ssl_disabled { "http" } else { "https" };
    let base = if raw_url.starts_with("http://") || raw_url.starts_with("https://") {
        raw_url
    } else if let Some(port) = port_opt {
        let has_port = if raw_url.starts_with('[') {
            raw_url.contains("]:")
        } else {
            raw_url.matches(':').count() == 1
        };
        if has_port {
            format!("{scheme}://{raw_url}")
        } else {
            format!("{scheme}://{raw_url}:{port}")
        }
    } else {
        format!("{scheme}://{raw_url}")
    };
    let region = field(&["region"]).unwrap_or_else(|| "us-east-1".to_string());
    let access_key_id = field(&["access_key_id", "access_key"]).unwrap_or_default();
    let secret_access_key = field(&["secret_access_key", "secret_key"])
        .map(|raw| broker_connectors::resolve_field_secret(&raw))
        .unwrap_or_default();
    Ok((base, region, access_key_id, secret_access_key))
}

/// Bounded SigV4-authenticated `GET /` HTTP probe for S3/MinIO connectors.
/// Streams at most 16 KiB on HTTP 403 when signed to accept `AccessDenied`
/// without `InvalidAccessKeyId`/`SignatureDoesNotMatch`; rejects all other
/// non-2xx statuses immediately without consuming the body.
pub(crate) async fn probe_s3_doc_bounded(
    body: &serde_json::Value,
    ssrf: &broker_config::SsrfConf,
    timeout: Duration,
) -> Result<(), String> {
    const MAX_S3_PROBE_ERR_BYTES: usize = 16 * 1024;
    let (base, region, access_key_id, secret_access_key) = s3_connection_from_doc(body)?;
    let probe_url = format!("{}/", base.trim_end_matches('/'));
    broker_connectors::http_ssrf::validate_http_url(&probe_url, ssrf)
        .map_err(|reason| format!("s3 probe refused: {reason}"))?;
    let parsed =
        reqwest::Url::parse(&probe_url).map_err(|err| format!("s3 probe invalid url: {err}"))?;
    let host_str = parsed
        .host_str()
        .ok_or_else(|| "s3 probe url missing host".to_string())?;
    let host_header = match parsed.port() {
        Some(port) => format!("{host_str}:{port}"),
        None => host_str.to_string(),
    };
    let client = broker_connectors::http_ssrf::client_builder(ssrf, Some(timeout), 0)
        .build()
        .map_err(|err| format!("s3 probe client error: {err}"))?;
    let signed = !access_key_id.is_empty() && !secret_access_key.is_empty();
    let mut req = client.get(&probe_url);
    if signed {
        const EMPTY_SHA256: &str =
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let millis = broker_connectors::now_millis();
        let amz_date = broker_connectors::amz_date(millis);
        let auth = broker_connectors::sigv4_authorization(&broker_connectors::SigV4Signing {
            method: "GET",
            canonical_uri: "/".to_string(),
            canonical_query: String::new(),
            headers: vec![
                ("host".to_string(), host_header.clone()),
                ("x-amz-content-sha256".to_string(), EMPTY_SHA256.to_string()),
                ("x-amz-date".to_string(), amz_date.clone()),
            ],
            payload_hash: EMPTY_SHA256.to_string(),
            access_key_id: &access_key_id,
            secret_access_key: &secret_access_key,
            region: &region,
            service: "s3",
            millis,
        });
        req = req
            .header("host", host_header)
            .header("x-amz-content-sha256", EMPTY_SHA256)
            .header("x-amz-date", amz_date)
            .header("authorization", auth);
    }
    let mut resp = req
        .send()
        .await
        .map_err(|err| format!("s3 probe request failed: {err}"))?;
    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    if status == reqwest::StatusCode::FORBIDDEN && signed {
        let mut buf = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|err| format!("s3 probe read failed: {err}"))?
        {
            if buf.len() + chunk.len() > MAX_S3_PROBE_ERR_BYTES {
                return Err("s3 probe 403 body exceeded 16 KiB limit".to_string());
            }
            buf.extend_from_slice(&chunk);
        }
        let text = String::from_utf8_lossy(&buf);
        if text.contains("<Code>AccessDenied</Code>")
            && !text.contains("InvalidAccessKeyId")
            && !text.contains("SignatureDoesNotMatch")
        {
            return Ok(());
        }
    }
    Err(format!("s3 probe failed with HTTP {status}"))
}

/// Run a bounded SigV4-authenticated `GET /` HTTP probe for S3/MinIO connectors.
pub(crate) async fn maybe_probe_s3_response(
    kind: &str,
    body: &serde_json::Value,
    ssrf: &broker_config::SsrfConf,
    timeout: Duration,
) -> Option<Response> {
    let canonical = crate::v5::action_sinks::canonical_action_kind(kind);
    if canonical != "s3" && canonical != "minio" {
        return None;
    }
    match probe_s3_doc_bounded(body, ssrf, timeout).await {
        Ok(()) => Some(StatusCode::NO_CONTENT.into_response()),
        Err(reason) => Some(influxdb_probe_failed(reason)),
    }
}

fn influxdb_probe_failed(message: impl ToString) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({
            "code": "TEST_FAILED",
            "message": message.to_string()
        })),
    )
        .into_response()
}

/// Probe connector reachability with SSRF validation: validates the
/// target through the SSRF guard before dialing, then does a TCP
/// reachability check. For InfluxDB, runs the authenticated HTTP
/// probe. Returns true when the target is reachable (or no network
/// target is needed for this kind), false otherwise.
pub(crate) async fn probe_connector_reachable_with_ssrf(
    body: &serde_json::Value,
    ssrf: &broker_config::SsrfConf,
) -> bool {
    let kind = body.get("type").and_then(|v| v.as_str()).unwrap_or("");
    if kind == "kafka_consumer" && body.get("authentication").is_some_and(|a| a.is_object()) {
        return super::sources::probe_kafka_connector_doc(body)
            .await
            .is_ok();
    }
    if kind == "influxdb" {
        return broker_connectors::influxdb::probe_influxdb_doc_bounded(
            body,
            ssrf,
            probe_health_check_timeout(body),
        )
        .await
        .is_ok();
    }
    if crate::v5::action_sinks::canonical_action_kind(kind) == "rabbitmq" {
        return super::rules::probe_rabbitmq_endpoint_ssrf(
            body,
            ssrf,
            probe_health_check_timeout(body),
        )
        .await
        .is_ok();
    }
    let canonical = crate::v5::action_sinks::canonical_action_kind(kind);
    if canonical == "s3" || canonical == "minio" {
        return probe_s3_doc_bounded(body, ssrf, probe_health_check_timeout(body))
            .await
            .is_ok();
    }
    match extract_target_host_port(body) {
        Some(target) => {
            if broker_rules::ssrf_guard::validate_probe_target(&target, ssrf).is_err() {
                return false;
            }
            let dial_target = broker_rules::ssrf_guard::probe_dial_target(&target);
            let timeout = probe_health_check_timeout(body);
            broker_connectors::http_ssrf::probe_tcp_reachable(&dial_target, timeout, ssrf)
                .await
                .is_ok()
        }
        None => !probe_kind_needs_target(kind),
    }
}

/// True when secret references (`file:` / `env:`) are allowed for this caller and tenant.
///
/// Only global operator callers (`caller_tenant == None`) operating on the `default`
/// tenant may use secret references.
pub(crate) fn secret_refs_allowed_for_tenant(caller_tenant: Option<&str>, tenant: &str) -> bool {
    caller_tenant.is_none() && broker_config::canonical_rule_tenant(tenant) == "default"
}

fn find_secret_ref_path(value: &serde_json::Value, path: &str) -> Option<String> {
    match value {
        serde_json::Value::String(text) => {
            if broker_config::secrets::is_secret_ref(text.trim()) {
                Some(if path.is_empty() {
                    "body".to_string()
                } else {
                    path.to_string()
                })
            } else {
                None
            }
        }
        serde_json::Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                let next = if path.is_empty() {
                    format!("[{index}]")
                } else {
                    format!("{path}[{index}]")
                };
                if let Some(found) = find_secret_ref_path(item, &next) {
                    return Some(found);
                }
            }
            None
        }
        serde_json::Value::Object(map) => {
            for (key, item) in map {
                let next = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                if let Some(found) = find_secret_ref_path(item, &next) {
                    return Some(found);
                }
            }
            None
        }
        _ => None,
    }
}

/// Refuse any `file:` or `env:` string anywhere inside `value` for scoped callers
/// or non-`default` tenants without attempting to read or resolve the reference.
pub(crate) fn validate_no_secret_refs(
    value: &serde_json::Value,
    caller_tenant: Option<&str>,
    tenant: &str,
) -> Result<(), String> {
    if secret_refs_allowed_for_tenant(caller_tenant, tenant) {
        return Ok(());
    }
    if let Some(field) = find_secret_ref_path(value, "") {
        return Err(format!(
            "field `{field}` must not use a secret reference for this tenant"
        ));
    }
    Ok(())
}

/// Refuse any `file:` or `env:` string inside a raw serialized config string for a
/// non-`default` tenant without attempting to read or resolve the reference.
pub(crate) fn validate_raw_config_no_secret_refs(
    raw: &str,
    tenant: &str,
    field_prefix: &str,
) -> Result<(), String> {
    if secret_refs_allowed_for_tenant(None, tenant) {
        return Ok(());
    }
    if broker_config::secrets::is_secret_ref(raw.trim()) {
        return Err(format!(
            "field `{field_prefix}` must not use a secret reference for this tenant"
        ));
    }
    if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) {
        if let Some(field) = find_secret_ref_path(&parsed, field_prefix) {
            return Err(format!(
                "field `{field}` must not use a secret reference for this tenant"
            ));
        }
    }
    Ok(())
}

/// Validate a connector or action document against the tenant secret-reference,
/// MongoDB TLS file-option, and TLS source policies without resolving references.
pub(crate) fn validate_tenant_connector_doc(
    doc: &serde_json::Value,
    caller_tenant: Option<&str>,
    tenant: &str,
) -> Result<(), String> {
    validate_no_secret_refs(doc, caller_tenant, tenant)?;
    validate_no_mongodb_file_options(doc, caller_tenant, tenant)?;
    let tls_policy = tls_source_policy_for_tenant(caller_tenant, tenant);
    validate_connector_tls_policy(doc, tls_policy)
}

/// Determine the [`broker_connectors::TlsSourcePolicy`] for a connector request.
///
/// Mode A / non-admin tenants (any scoped caller tenant or non-default tenant)
/// are strictly restricted to inline PEM strings (`<= 64 KiB`).
pub(crate) fn tls_source_policy_for_tenant(
    caller_tenant: Option<&str>,
    tenant: &str,
) -> broker_connectors::TlsSourcePolicy {
    let canonical = broker_config::canonical_rule_tenant(tenant);
    if caller_tenant.is_some() || canonical != "default" {
        broker_connectors::TlsSourcePolicy::InlinePemOnly
    } else {
        broker_connectors::TlsSourcePolicy::AllowInlineOrPath
    }
}

/// Check whether a URL/connection string sets MongoDB file-path TLS options
/// (`tlsCAFile` or `tlsCertificateKeyFile`) in its query string.
/// Reads all text after the first `?` (without truncating at `#`) to match
/// the MongoDB connection string parser.
fn contains_mongodb_file_option(raw: &str) -> bool {
    let Some((_, query)) = raw.split_once('?') else {
        return false;
    };
    for pair in query.split('&') {
        let key = pair.split('=').next().unwrap_or(pair);
        let lower = key.to_ascii_lowercase();
        if matches!(lower.as_str(), "tlscafile" | "tlscertificatekeyfile") {
            return true;
        }
    }
    false
}

/// Refuse MongoDB file-path TLS options (`tlsCAFile`, `tlsCertificateKeyFile`),
/// `#`, or ASCII control characters inside connection string fields for scoped
/// callers or non-`default` tenants.
pub(crate) fn validate_no_mongodb_file_options(
    value: &serde_json::Value,
    caller_tenant: Option<&str>,
    tenant: &str,
) -> Result<(), String> {
    if secret_refs_allowed_for_tenant(caller_tenant, tenant) {
        return Ok(());
    }
    for key in ["server", "servers", "url", "endpoint", "connection_string"] {
        for (prefix, container) in [("", Some(value)), ("parameters.", value.get("parameters"))] {
            let Some(text) = container
                .and_then(|obj| obj.get(key))
                .and_then(|v| v.as_str())
            else {
                continue;
            };
            if text.contains('#') || text.chars().any(|c| c.is_ascii_control()) {
                return Err(format!(
                    "field `{prefix}{key}` must not contain `#` or control characters for this tenant"
                ));
            }
            if contains_mongodb_file_option(text) {
                return Err(format!(
                    "field `{prefix}{key}` must not include tlsCAFile or tlsCertificateKeyFile for this tenant"
                ));
            }
        }
    }
    Ok(())
}

/// Allowed keys inside `ssl` / `parameters.ssl` for `InlinePemOnly` callers.
const ALLOWED_TENANT_SSL_KEYS: &[&str] = &[
    "enable",
    "verify",
    "verify_hostname",
    "server_name_indication",
    "versions",
    "ciphers",
    "depth",
    "reuse_sessions",
    "secure_renegotiate",
    "hibernate_after",
    "log_level",
    "middlebox_comp_mode",
    "password",
    "cacertfile",
    "ca_cert_file",
    "ca_cert",
    "certfile",
    "client_cert_file",
    "client_cert",
    "keyfile",
    "client_key_file",
    "client_key",
];

/// Validate certificate and key fields in `ssl` and `parameters.ssl` against
/// `policy` BEFORE persistence and before sink construction.
pub(crate) fn validate_connector_tls_policy(
    body: &serde_json::Value,
    policy: broker_connectors::TlsSourcePolicy,
) -> Result<(), String> {
    let ssl_blocks = [
        body.get("ssl"),
        body.get("parameters").and_then(|p| p.get("ssl")),
    ];
    for ssl in ssl_blocks.into_iter().flatten() {
        let Some(map) = ssl.as_object() else {
            continue;
        };
        if matches!(policy, broker_connectors::TlsSourcePolicy::InlinePemOnly) {
            for key in map.keys() {
                if !ALLOWED_TENANT_SSL_KEYS.contains(&key.as_str()) {
                    return Err(format!("field `ssl.{key}` is not allowed for this tenant"));
                }
            }
        }
        for (field, is_private_key) in [
            ("cacertfile", false),
            ("ca_cert_file", false),
            ("ca_cert", false),
            ("certfile", false),
            ("client_cert_file", false),
            ("client_cert", false),
            ("keyfile", true),
            ("client_key_file", true),
            ("client_key", true),
        ] {
            let Some(val) = map.get(field).filter(|v| !v.is_null()) else {
                continue;
            };
            let Some(text) = val.as_str() else {
                return Err(format!("field `ssl.{field}` must be a string"));
            };
            policy.validate_field(field, text, is_private_key)?;
        }
    }
    Ok(())
}

/// Mutually exclusive credential groups. If an update supplies any member of a
/// group with a real (non-empty, non-mask) value—at top level or inside `auth`
/// / `authentication`—omitted sibling members from the stored document are NOT
/// re-injected, so switching credential types retires the previous credential.
const EXCLUSIVE_SECRET_GROUPS: &[&[&str]] = &[
    &[
        "account_key",
        "accountKey",
        "sas_token",
        "sas",
        "token",
        "bearer_token",
    ],
    &["auth_token", "bearer_token", "token", "password"],
    &["shared_access_key", "key"],
];

fn is_redacted_secret_ref_marker(s: &str) -> bool {
    let trimmed = s.trim();
    trimmed
        .strip_prefix("<redacted:")
        .and_then(|r| r.strip_suffix('>'))
        .is_some_and(|inner| broker_config::secrets::SecretRef::parse(inner).is_some())
}

fn is_echoed_mask_or_ref(incoming: &serde_json::Value, stored: &serde_json::Value) -> bool {
    let Some(sent) = incoming.as_str() else {
        return false;
    };
    if sent == broker_config::secrets::SECRET_MASK {
        return true;
    }
    stored.as_str().is_some_and(|old| {
        let old = old.trim();
        broker_config::secrets::is_secret_ref(old)
            && sent == broker_config::secrets::redact_value(old)
    })
}

fn has_real_secret_value(val: &serde_json::Value) -> bool {
    match val {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            !trimmed.is_empty()
                && trimmed != broker_config::secrets::SECRET_MASK
                && !is_redacted_secret_ref_marker(trimmed)
        }
        _ => false,
    }
}

fn incoming_provides_group_member(
    doc: &serde_json::Value,
    key: &str,
    current_container: Option<&str>,
) -> bool {
    let Some(obj) = doc.as_object() else {
        return false;
    };
    let containers = [
        (None, Some(obj)),
        (Some("auth"), obj.get("auth").and_then(|v| v.as_object())),
        (
            Some("authentication"),
            obj.get("authentication").and_then(|v| v.as_object()),
        ),
    ];
    for group in EXCLUSIVE_SECRET_GROUPS {
        if !group.contains(&key) {
            continue;
        }
        for (container_name, container_opt) in containers {
            let Some(container) = container_opt else {
                continue;
            };
            let same_container = container_name == current_container;
            for &member in *group {
                if same_container && member == key {
                    continue;
                }
                if container.get(member).is_some_and(has_real_secret_value) {
                    return true;
                }
            }
            // Supplying a non-empty username alongside basic auth retires bearer/token secrets.
            if (key == "auth_token" || key == "bearer_token" || key == "token")
                && container.get("username").is_some_and(has_real_secret_value)
            {
                return true;
            }
        }
    }
    false
}

/// Preserve stored secret fields (top-level and nested, matching
/// [`broker_config::secrets::SECRET_FIELD_NAMES`]) on `PUT` when the incoming
/// update omits the field or sends the masked sentinel (`******`). Explicit
/// `null` is left unchanged so a caller can clear a stored secret, and explicit
/// `""` stays empty so required-secret validators can reject empty values.
pub(crate) fn preserve_omitted_secrets(body: &mut serde_json::Value, stored: &serde_json::Value) {
    let body_snapshot = body.clone();
    preserve_omitted_secrets_inner(body, stored, &body_snapshot, None);
}

fn preserve_omitted_secrets_inner(
    body: &mut serde_json::Value,
    stored: &serde_json::Value,
    root_incoming: &serde_json::Value,
    current_container: Option<&str>,
) {
    match (body, stored) {
        (serde_json::Value::Object(dst), serde_json::Value::Object(src)) => {
            let src_has_username = src
                .get("username")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty());
            let dst_has_username = dst
                .get("username")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.trim().is_empty());
            for (key, stored_val) in src {
                let child_container = match (current_container, key.as_str()) {
                    (None, "auth") => Some("auth"),
                    (None, "authentication") => Some("authentication"),
                    _ => current_container,
                };
                if broker_config::secrets::is_secret_key(key) {
                    if key == "password" && src_has_username && !dst_has_username {
                        if dst
                            .get(key)
                            .is_some_and(|v| is_echoed_mask_or_ref(v, stored_val))
                        {
                            dst.remove(key);
                        }
                        continue;
                    }
                    if incoming_provides_group_member(root_incoming, key, current_container) {
                        // Drop a masked or redacted-ref echo of the retired credential
                        // so a subsequent `restore_masked_secrets` cannot put OLD back.
                        if dst
                            .get(key)
                            .is_some_and(|v| is_echoed_mask_or_ref(v, stored_val))
                        {
                            dst.remove(key);
                        }
                        continue;
                    }
                    match stored_val {
                        serde_json::Value::String(s) if !s.trim().is_empty() => {
                            let preserve = match dst.get(key) {
                                None => true,
                                Some(incoming) if is_echoed_mask_or_ref(incoming, stored_val) => {
                                    true
                                }
                                Some(serde_json::Value::Null) => false,
                                _ => false,
                            };
                            if preserve {
                                dst.insert(key.clone(), stored_val.clone());
                            }
                        }
                        serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
                            if let Some(dst_val) = dst.get_mut(key) {
                                preserve_omitted_secrets_inner(
                                    dst_val,
                                    stored_val,
                                    root_incoming,
                                    child_container,
                                );
                            }
                        }
                        _ => {}
                    }
                } else if let Some(dst_val) = dst.get_mut(key) {
                    preserve_omitted_secrets_inner(
                        dst_val,
                        stored_val,
                        root_incoming,
                        child_container,
                    );
                }
            }
        }
        (serde_json::Value::Array(dst), serde_json::Value::Array(src)) => {
            for (dst_item, src_item) in dst.iter_mut().zip(src.iter()) {
                preserve_omitted_secrets_inner(
                    dst_item,
                    src_item,
                    root_incoming,
                    current_container,
                );
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod cn0_02_action_validation_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tls_source_policy_enforces_inline_pem_and_64kib_cap_for_tenants() {
        let tenant_policy = tls_source_policy_for_tenant(Some("tenant-a"), "tenant-a");
        assert_eq!(
            tenant_policy,
            broker_connectors::TlsSourcePolicy::InlinePemOnly
        );
        let admin_policy = tls_source_policy_for_tenant(None, "default");
        assert_eq!(
            admin_policy,
            broker_connectors::TlsSourcePolicy::AllowInlineOrPath
        );

        let local_path_doc = json!({
            "ssl": {
                "enable": true,
                "cacertfile": "/etc/ssl/certs/ca.pem"
            }
        });
        let err = validate_connector_tls_policy(&local_path_doc, tenant_policy)
            .expect_err("local path must be rejected for tenant");
        assert!(err.contains("inline PEM required for tenant TLS fields"));
        validate_connector_tls_policy(&local_path_doc, admin_policy)
            .expect("admin allows local path");

        let valid_pem_doc = json!({
            "ssl": {
                "enable": true,
                "cacertfile": "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----",
                "certfile": "-----BEGIN CERTIFICATE-----\nMIIC\n-----END CERTIFICATE-----",
                "keyfile": "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----"
            }
        });
        validate_connector_tls_policy(&valid_pem_doc, tenant_policy)
            .expect("valid inline PEM accepted for tenant");

        let huge = format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----",
            "A".repeat(broker_connectors::MAX_INLINE_PEM_BYTES + 1)
        );
        let oversized_doc = json!({ "ssl": { "cacertfile": huge } });
        assert!(validate_connector_tls_policy(&oversized_doc, tenant_policy).is_err());
        assert!(validate_connector_tls_policy(&oversized_doc, admin_policy).is_err());
    }

    #[test]
    fn preserve_omitted_ssl_keyfile_and_mask_redaction() {
        let stored = json!({
            "ssl": {
                "enable": true,
                "keyfile": "-----BEGIN PRIVATE KEY-----\nSECRET\n-----END PRIVATE KEY-----"
            }
        });
        let masked = broker_config::secrets::masked_secrets(&stored);
        assert_eq!(
            masked["ssl"]["keyfile"],
            broker_config::secrets::SECRET_MASK
        );

        let mut omitted_put = json!({
            "ssl": { "enable": true }
        });
        preserve_omitted_secrets(&mut omitted_put, &stored);
        assert_eq!(omitted_put["ssl"]["keyfile"], stored["ssl"]["keyfile"]);

        let mut masked_put = json!({
            "ssl": { "enable": true, "keyfile": broker_config::secrets::SECRET_MASK }
        });
        broker_config::secrets::restore_masked_secrets(&mut masked_put, &stored);
        assert_eq!(masked_put["ssl"]["keyfile"], stored["ssl"]["keyfile"]);
    }

    #[test]
    fn preserve_omitted_secrets_handles_top_level_nested_and_null_clear() {
        let pgsql_stored = json!({
            "type": "pgsql",
            "server": "127.0.0.1:5432",
            "username": "postgres",
            "password": "pg-secret-value",
            "ssl": {
                "enable": true,
                "keyfile": "-----BEGIN PRIVATE KEY-----
KEY
-----END PRIVATE KEY-----"
            }
        });

        let mut omitted = json!({
            "type": "pgsql",
            "server": "127.0.0.1:5432",
            "username": "postgres",
            "ssl": { "enable": true }
        });
        preserve_omitted_secrets(&mut omitted, &pgsql_stored);
        assert_eq!(omitted["password"], "pg-secret-value");
        assert_eq!(omitted["ssl"]["keyfile"], pgsql_stored["ssl"]["keyfile"]);

        let mut empty_str = json!({
            "type": "pgsql",
            "server": "127.0.0.1:5432",
            "username": "postgres",
            "password": ""
        });
        preserve_omitted_secrets(&mut empty_str, &pgsql_stored);
        assert_eq!(empty_str["password"], "");

        let mut masked = json!({
            "type": "pgsql",
            "server": "127.0.0.1:5432",
            "username": "postgres",
            "password": broker_config::secrets::SECRET_MASK
        });
        preserve_omitted_secrets(&mut masked, &pgsql_stored);
        assert_eq!(masked["password"], "pg-secret-value");

        let mut cleared = json!({
            "type": "pgsql",
            "server": "127.0.0.1:5432",
            "username": "postgres",
            "password": null
        });
        preserve_omitted_secrets(&mut cleared, &pgsql_stored);
        assert!(
            cleared["password"].is_null(),
            "explicit null must clear secret"
        );

        let nested_stored = json!({
            "type": "kafka_producer",
            "authentication": {
                "mechanism": "scram-sha-256",
                "username": "alice",
                "password": "nested-secret-value"
            }
        });
        let mut nested_omitted = json!({
            "type": "kafka_producer",
            "authentication": {
                "mechanism": "scram-sha-256",
                "username": "alice"
            }
        });
        preserve_omitted_secrets(&mut nested_omitted, &nested_stored);
        assert_eq!(
            nested_omitted["authentication"]["password"],
            "nested-secret-value"
        );

        let mut nested_cleared = json!({
            "type": "kafka_producer",
            "authentication": {
                "mechanism": "scram-sha-256",
                "username": "alice",
                "password": null
            }
        });
        preserve_omitted_secrets(&mut nested_cleared, &nested_stored);
        assert!(
            nested_cleared["authentication"]["password"].is_null(),
            "explicit null must clear nested secret"
        );
    }

    #[test]
    fn preserve_omitted_secrets_does_not_reinject_cleared_auth_mode_fields() {
        let bearer_stored = json!({
            "type": "datalayers",
            "endpoint": "http://127.0.0.1:8360",
            "auth_token": "bearer-secret"
        });
        let mut switched_to_basic = json!({
            "type": "datalayers",
            "endpoint": "http://127.0.0.1:8360",
            "username": "audit_user",
            "password": "basic-password"
        });
        preserve_omitted_secrets(&mut switched_to_basic, &bearer_stored);
        assert!(
            switched_to_basic.get("auth_token").is_none(),
            "switching to username+password must not re-inject auth_token"
        );

        let basic_stored = json!({
            "type": "greptimedb",
            "endpoint": "http://127.0.0.1:4000",
            "username": "audit_user",
            "password": "basic-password"
        });
        let mut removed_basic = json!({
            "type": "greptimedb",
            "endpoint": "http://127.0.0.1:4000"
        });
        preserve_omitted_secrets(&mut removed_basic, &basic_stored);
        assert!(
            removed_basic.get("password").is_none(),
            "removing username must not re-inject password"
        );
    }

    #[test]
    fn preserve_omitted_secrets_retires_previous_azure_blob_credential_type() {
        let key_stored = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "account_key": "old-shared-key",
            "container": "data"
        });
        let mut switched_to_sas = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "sas_token": "sv=2024-01-01&sig=new",
            "container": "data"
        });
        preserve_omitted_secrets(&mut switched_to_sas, &key_stored);
        assert!(
            switched_to_sas.get("account_key").is_none(),
            "switching from account_key to sas_token must not re-inject account_key"
        );

        let sas_stored = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "sas_token": "sv=2024-01-01&sig=old",
            "container": "data"
        });
        let mut switched_to_token = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "token": "new-bearer-token",
            "container": "data"
        });
        preserve_omitted_secrets(&mut switched_to_token, &sas_stored);
        assert!(
            switched_to_token.get("sas_token").is_none(),
            "switching from sas_token to token must not re-inject sas_token"
        );

        let mut switched_to_nested_auth = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "auth": { "sas_token": "sv=2024-01-01&sig=nested" },
            "container": "data"
        });
        preserve_omitted_secrets(&mut switched_to_nested_auth, &key_stored);
        assert!(
            switched_to_nested_auth.get("account_key").is_none(),
            "switching from top-level account_key to nested auth.sas_token must not re-inject account_key"
        );

        let mut moved_same_key_to_auth = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "auth": { "account_key": "new-shared-key" },
            "container": "data"
        });
        preserve_omitted_secrets(&mut moved_same_key_to_auth, &key_stored);
        assert!(
            moved_same_key_to_auth.get("account_key").is_none(),
            "moving account_key into auth.account_key must not re-inject old top-level account_key"
        );
        assert_eq!(
            moved_same_key_to_auth["auth"]["account_key"],
            "new-shared-key"
        );

        let eventhub_stored = json!({
            "type": "azure_eventhubs",
            "namespace": "ns-1",
            "shared_access_key": "old-eh-key"
        });
        let mut eventhub_switched = json!({
            "type": "azure_eventhubs",
            "namespace": "ns-1",
            "key": "new-eh-key"
        });
        preserve_omitted_secrets(&mut eventhub_switched, &eventhub_stored);
        assert!(
            eventhub_switched.get("shared_access_key").is_none(),
            "switching from shared_access_key to key must not re-inject old shared_access_key"
        );
        assert_eq!(eventhub_switched["key"], "new-eh-key");

        let mut masked_old_with_new_sas = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "account_key": broker_config::secrets::SECRET_MASK,
            "sas_token": "sv=2024-01-01&sig=new-sas",
            "container": "data"
        });
        preserve_omitted_secrets(&mut masked_old_with_new_sas, &key_stored);
        broker_config::secrets::restore_masked_secrets(&mut masked_old_with_new_sas, &key_stored);
        assert!(
            masked_old_with_new_sas.get("account_key").is_none(),
            "masked echo of old account_key alongside new sas_token must be retired"
        );
        assert_eq!(
            masked_old_with_new_sas["sas_token"],
            "sv=2024-01-01&sig=new-sas"
        );
    }

    #[test]
    fn preserve_omitted_secrets_retires_and_retains_redacted_secret_references() {
        let env_stored = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "account_key": "env:OLD_BLOB_KEY",
            "container": "data"
        });
        let mut env_switch_to_sas = broker_config::secrets::masked_secrets(&env_stored);
        assert_eq!(
            env_switch_to_sas["account_key"],
            "<redacted:env:OLD_BLOB_KEY>"
        );
        env_switch_to_sas["sas_token"] = json!("sv=2024-01-01&sig=new-sas");
        preserve_omitted_secrets(&mut env_switch_to_sas, &env_stored);
        broker_config::secrets::restore_masked_secrets(&mut env_switch_to_sas, &env_stored);
        assert!(
            env_switch_to_sas.get("account_key").is_none(),
            "echoed env redacted ref alongside new sas_token must be retired"
        );
        assert_eq!(env_switch_to_sas["sas_token"], "sv=2024-01-01&sig=new-sas");

        let file_stored = json!({
            "type": "azure_blob",
            "account_name": "acct",
            "account_key": "file:/run/secrets/old_blob_key",
            "container": "data"
        });
        let mut file_switch_to_token = broker_config::secrets::masked_secrets(&file_stored);
        assert_eq!(
            file_switch_to_token["account_key"],
            "<redacted:file:/run/secrets/old_blob_key>"
        );
        file_switch_to_token["token"] = json!("new-bearer-token");
        preserve_omitted_secrets(&mut file_switch_to_token, &file_stored);
        broker_config::secrets::restore_masked_secrets(&mut file_switch_to_token, &file_stored);
        assert!(
            file_switch_to_token.get("account_key").is_none(),
            "echoed file redacted ref alongside new token must be retired"
        );
        assert_eq!(file_switch_to_token["token"], "new-bearer-token");

        let mut env_switch_to_env_sas = broker_config::secrets::masked_secrets(&env_stored);
        env_switch_to_env_sas["sas_token"] = json!("env:NEW_SAS_TOKEN");
        preserve_omitted_secrets(&mut env_switch_to_env_sas, &env_stored);
        broker_config::secrets::restore_masked_secrets(&mut env_switch_to_env_sas, &env_stored);
        assert!(
            env_switch_to_env_sas.get("account_key").is_none(),
            "echoed env redacted ref alongside new env: sas_token must be retired"
        );
        assert_eq!(env_switch_to_env_sas["sas_token"], "env:NEW_SAS_TOKEN");

        let mut env_ordinary_edit = broker_config::secrets::masked_secrets(&env_stored);
        env_ordinary_edit["container"] = json!("data-2");
        preserve_omitted_secrets(&mut env_ordinary_edit, &env_stored);
        broker_config::secrets::restore_masked_secrets(&mut env_ordinary_edit, &env_stored);
        assert_eq!(env_ordinary_edit["account_key"], "env:OLD_BLOB_KEY");
        assert_eq!(env_ordinary_edit["container"], "data-2");

        let mut file_ordinary_edit = broker_config::secrets::masked_secrets(&file_stored);
        file_ordinary_edit["container"] = json!("data-2");
        preserve_omitted_secrets(&mut file_ordinary_edit, &file_stored);
        broker_config::secrets::restore_masked_secrets(&mut file_ordinary_edit, &file_stored);
        assert_eq!(
            file_ordinary_edit["account_key"],
            "file:/run/secrets/old_blob_key"
        );
        assert_eq!(file_ordinary_edit["container"], "data-2");
    }

    #[test]
    fn s3_connection_from_doc_defaults_to_https_unless_http_or_ssl_false() {
        let (ep, _, _, _) =
            s3_connection_from_doc(&serde_json::json!({"host": "example.com", "port": 443}))
                .expect("port 443");
        assert_eq!(ep, "https://example.com:443");

        let (ep, _, _, _) =
            s3_connection_from_doc(&serde_json::json!({"host": "example.com", "port": 9000}))
                .expect("port 9000 default");
        assert_eq!(ep, "https://example.com:9000");

        let (ep, _, _, _) = s3_connection_from_doc(&serde_json::json!({
            "host": "example.com",
            "port": 9000,
            "ssl": {"enable": true}
        }))
        .expect("ssl enable true");
        assert_eq!(ep, "https://example.com:9000");

        let (ep, _, _, _) = s3_connection_from_doc(&serde_json::json!({
            "host": "example.com",
            "port": 9000,
            "ssl": {"enable": false}
        }))
        .expect("ssl enable false");
        assert_eq!(ep, "http://example.com:9000");

        let (ep, _, _, _) = s3_connection_from_doc(&serde_json::json!({
            "endpoint": "http://127.0.0.1:9000"
        }))
        .expect("explicit http scheme");
        assert_eq!(ep, "http://127.0.0.1:9000");
    }
}
