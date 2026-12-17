//! Object-storage NDJSON batching and RabbitMQ pool/properties helpers.

#[cfg(any(feature = "s3", feature = "azure_blob"))]
use super::action_sinks::ActionResourceOpts;

pub(crate) use broker_connectors::{DEFAULT_RABBITMQ_POOL_SIZE, MAX_RABBITMQ_POOL_SIZE};
/// Default S3 linger in ms when `batch_size > 1` and `batch_time` is zero.
/// Matches `S3SinkConfig::default_batch_timeout_ms` in `broker_connectors::s3`.
/// 60s caps the wait for a partial batch so rows are not held indefinitely
/// while still allowing bursty traffic to batch into one object.
#[cfg(feature = "s3")]
const S3_BATCH_LINGER_MS: u64 = 60_000;

/// Validated S3 batching parameters derived from action `resource_opts`.
#[cfg(feature = "s3")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct S3BatchParams {
    pub batch_size: usize,
    pub batch_timeout_ms: u64,
}

/// Extract S3 batching parameters from `ActionResourceOpts`.
#[cfg(feature = "s3")]
pub(crate) fn s3_batch_params(opts: &ActionResourceOpts) -> S3BatchParams {
    let batch_size = opts.batch_size.max(1);
    let batch_timeout_ms = if opts.batch_time.is_zero() {
        if batch_size > 1 {
            S3_BATCH_LINGER_MS
        } else {
            0
        }
    } else {
        u64::try_from(opts.batch_time.as_millis())
            .unwrap_or(u64::MAX)
            .max(1)
    };
    S3BatchParams {
        batch_size,
        batch_timeout_ms,
    }
}

/// Validated Azure Blob batching parameters derived from action `resource_opts`.
#[cfg(feature = "azure_blob")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AzureBlobBatchParams {
    pub max_records_per_blob: Option<usize>,
    pub flush_interval_secs: u64,
    pub buffer_capacity: Option<usize>,
}

/// Default Azure Blob flush interval in seconds when `batch_size > 1` and
/// `batch_time` is zero.
/// Reason: `AzureBlobSinkConfig::linger` maps `0` and `60` to `100 ms`, which
/// flushes partial batches early; `5` seconds holds partial batches without
/// matching either sentinel value.
#[cfg(feature = "azure_blob")]
const AZURE_BLOB_BATCH_LINGER_SECS: u64 = 5;

/// Extract Azure Blob batching parameters from ActionResourceOpts.
/// Convert non-zero batch_time to whole seconds, minimum 1 second.
#[cfg(feature = "azure_blob")]
pub(crate) fn azure_blob_batch_params(opts: &ActionResourceOpts) -> AzureBlobBatchParams {
    let batch_size = opts.batch_size.max(1);
    let flush_interval_secs = if opts.batch_time.is_zero() {
        if batch_size > 1 {
            AZURE_BLOB_BATCH_LINGER_SECS
        } else {
            0
        }
    } else {
        opts.batch_time
            .as_secs()
            .saturating_add(u64::from(opts.batch_time.subsec_nanos() > 0))
            .max(1)
    };
    AzureBlobBatchParams {
        max_records_per_blob: Some(batch_size),
        flush_interval_secs,
        // Cap the sink buffer at one batch (`batch_size`) instead of the
        // 10_000 default in `AzureBlobSinkConfig::effective_buffer` so
        // backpressure and failed-flush retries stay bounded to one batch.
        buffer_capacity: Some(batch_size),
    }
}

/// Validate RabbitMQ connector `pool_size` (1..=64, default 8) and refuse
/// unsupported pipelining/ssl fields.
pub(crate) fn validate_rabbitmq_connector(
    connector_doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Result<usize, String> {
    let params = connector_doc.get("parameters");
    for key in ["pipelining", "enable_pipelining", "max_inactive", "ssl"] {
        let present = connector_doc
            .get(key)
            .or_else(|| params.and_then(|p| p.get(key)));
        if present.is_some_and(|v| !v.is_null()) {
            return Err(format!(
                "connector {connector:?} field `{key}` is not supported; remove it ({context})"
            ));
        }
    }
    let raw_pool = connector_doc
        .get("pool_size")
        .or_else(|| params.and_then(|p| p.get("pool_size")));
    match raw_pool {
        None | Some(serde_json::Value::Null) => Ok(DEFAULT_RABBITMQ_POOL_SIZE),
        Some(value) => {
            let Some(number) = value.as_u64() else {
                return Err(format!(
                    "connector {connector:?} field `pool_size` must be an integer between 1 and {MAX_RABBITMQ_POOL_SIZE} ({context})"
                ));
            };
            let size = usize::try_from(number).unwrap_or(usize::MAX);
            if size == 0 || size > MAX_RABBITMQ_POOL_SIZE {
                return Err(format!(
                    "connector {connector:?} field `pool_size` must be between 1 and {MAX_RABBITMQ_POOL_SIZE} ({context})"
                ));
            }
            Ok(size)
        }
    }
}

pub(crate) fn validate_connector_io_bounds_for_kind(
    canonical_kind: &str,
    connector_doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Result<(), String> {
    if canonical_kind == "rabbitmq" {
        validate_rabbitmq_connector(connector_doc, connector, context)?;
        return Ok(());
    }
    if matches!(
        canonical_kind,
        "mongodb" | "couchbase" | "elasticsearch" | "pulsar" | "rocketmq"
    ) {
        crate::v5::action_sinks::validate_connector_io_bounds(connector_doc, connector, context)?;
    }
    Ok(())
}

/// Supported AMQP BasicProperties keys in `properties_template`.
const RABBITMQ_PROPERTY_KEYS: &[&str] = &[
    "content_type",
    "content_encoding",
    "correlation_id",
    "reply_to",
    "message_id",
    "expiration",
    "app_id",
    "kind",
    "type",
    "user_id",
];

/// Parse and validate RabbitMQ `properties_template` as an array of `{key, value}` objects.
pub(crate) fn parse_rabbitmq_properties_template(
    value: &serde_json::Value,
    context: &str,
) -> Result<Vec<(String, String)>, String> {
    let items = value.as_array().ok_or_else(|| {
        format!(
            "{context} field `properties_template` must be an array of {{key, value}} templates"
        )
    })?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let key = item
            .get("key")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!("{context} field `properties_template` needs a non-empty `key`")
            })?;
        if !RABBITMQ_PROPERTY_KEYS.contains(&key) {
            return Err(format!(
                "{context} field `properties_template` has unsupported key {key:?}"
            ));
        }
        let val = item.get("value").and_then(|v| v.as_str()).ok_or_else(|| {
            format!("{context} field `properties_template` needs a string `value`")
        })?;
        out.push((key.to_string(), val.to_string()));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(any(feature = "s3", feature = "azure_blob"))]
    use std::time::Duration;

    #[test]
    fn rabbitmq_pool_size_validation_bounds() {
        let empty = serde_json::json!({"servers": "127.0.0.1:5672"});
        assert_eq!(
            validate_rabbitmq_connector(&empty, "rmq", "test").unwrap(),
            8
        );
        let ok = serde_json::json!({"pool_size": 64});
        assert_eq!(validate_rabbitmq_connector(&ok, "rmq", "test").unwrap(), 64);
        assert!(
            validate_rabbitmq_connector(&serde_json::json!({"pool_size": 0}), "rmq", "test")
                .is_err()
        );
        assert!(
            validate_rabbitmq_connector(&serde_json::json!({"pool_size": 65}), "rmq", "test")
                .is_err()
        );
        assert!(
            validate_rabbitmq_connector(&serde_json::json!({"pool_size": "8"}), "rmq", "test")
                .is_err()
        );
    }

    #[test]
    fn rabbitmq_properties_template_validation() {
        let valid = serde_json::json!([
            {"key": "content_type", "value": "text/plain"},
            {"key": "correlation_id", "value": "${topic}"}
        ]);
        let parsed = parse_rabbitmq_properties_template(&valid, "act").unwrap();
        assert_eq!(parsed.len(), 2);

        let bad_key = serde_json::json!([{"key": "unknown_prop", "value": "x"}]);
        assert!(parse_rabbitmq_properties_template(&bad_key, "act").is_err());

        let bad_shape = serde_json::json!({"key": "content_type"});
        assert!(parse_rabbitmq_properties_template(&bad_shape, "act").is_err());
    }

    #[cfg(feature = "s3")]
    #[test]
    fn s3_batch_params_defaults_and_linger() {
        let def = ActionResourceOpts::default();
        let p = s3_batch_params(&def);
        assert_eq!(p.batch_size, 1);
        assert_eq!(p.batch_timeout_ms, 0);

        let batched = ActionResourceOpts {
            batch_size: 10,
            ..Default::default()
        };
        let p = s3_batch_params(&batched);
        assert_eq!(p.batch_size, 10);
        assert_eq!(p.batch_timeout_ms, S3_BATCH_LINGER_MS);

        let batched_linger = ActionResourceOpts {
            batch_size: 10,
            batch_time: Duration::from_millis(250),
            ..Default::default()
        };
        let p = s3_batch_params(&batched_linger);
        assert_eq!(p.batch_timeout_ms, 250);
    }

    #[cfg(feature = "azure_blob")]
    #[test]
    fn azure_blob_batch_params_ceiling_secs() {
        let mut opts = ActionResourceOpts::default();
        assert_eq!(
            azure_blob_batch_params(&opts),
            AzureBlobBatchParams {
                max_records_per_blob: Some(1),
                flush_interval_secs: 0,
                buffer_capacity: Some(1),
            }
        );

        opts.batch_size = 10;
        assert_eq!(
            azure_blob_batch_params(&opts),
            AzureBlobBatchParams {
                max_records_per_blob: Some(10),
                flush_interval_secs: AZURE_BLOB_BATCH_LINGER_SECS,
                buffer_capacity: Some(10),
            }
        );

        opts.batch_time = Duration::from_millis(250);
        assert_eq!(
            azure_blob_batch_params(&opts),
            AzureBlobBatchParams {
                max_records_per_blob: Some(10),
                flush_interval_secs: 1,
                buffer_capacity: Some(10),
            }
        );
    }
}
