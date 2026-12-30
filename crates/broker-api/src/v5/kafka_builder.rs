//! v5 Kafka and Confluent connector/action validation and sink builders.
//!
//! Parses SASL, TLS/mTLS, compression, and optional partition count from
//! `/api/v1/connectors` and `/api/v1/actions` payloads, failing closed with
//! descriptive 400 errors on invalid or half-configured settings.

use std::sync::Arc;

#[cfg(any(feature = "kafka", feature = "confluent"))]
use broker_connectors::KafkaCompression;
use broker_connectors::{KafkaSaslConfig, KafkaSaslMechanism, KafkaTlsConfig};

#[cfg(feature = "kafka")]
use super::action_sinks::MV03A_BATCH_MAX_BYTES;
#[cfg(feature = "confluent")]
use super::action_sinks::{connector_timeout_ms, nested_field, MV03A_PROXY_BUFFER_ROWS};
#[cfg(any(feature = "kafka", feature = "confluent"))]
use super::action_sinks::{param_message_field, required_nested_field, MV03A_BATCH_SIZE_ONE};
#[cfg(any(feature = "kafka", feature = "confluent"))]
use super::action_sinks::{param_string, param_value};
use super::actions::ActionRecord;

/// Rejects unsupported pool/pipelining knobs on Kafka and Confluent connectors
/// while allowing `ssl` and `authentication`.
pub(crate) fn validate_kafka_pool_knobs(
    connector_doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Result<(), String> {
    let params = connector_doc.get("parameters");
    for key in [
        "pool_size",
        "pipelining",
        "enable_pipelining",
        "max_inactive",
    ] {
        let present = connector_doc
            .get(key)
            .or_else(|| params.and_then(|p| p.get(key)));
        if present.is_some_and(|v| !v.is_null()) {
            return Err(format!(
                "connector {connector:?} field `{key}` is not supported; remove it ({context})"
            ));
        }
    }
    Ok(())
}

fn non_empty_str(val: Option<&serde_json::Value>) -> Option<String> {
    val.and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Parses and validates `authentication` (SASL) and `ssl` (TLS/mTLS) from a
/// Kafka connector document.
pub(crate) fn parse_kafka_sasl_and_tls(
    connector_doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Result<(Option<KafkaSaslConfig>, KafkaTlsConfig), String> {
    let params = connector_doc.get("parameters");
    let auth = connector_doc
        .get("authentication")
        .or_else(|| params.and_then(|p| p.get("authentication")));
    let sasl = match auth {
        None => None,
        Some(v) if v.is_null() => None,
        Some(serde_json::Value::String(s))
            if s.trim().is_empty() || s.trim().eq_ignore_ascii_case("none") =>
        {
            None
        }
        Some(serde_json::Value::Object(map)) if map.is_empty() => None,
        Some(serde_json::Value::Object(map)) => {
            let mech_raw = non_empty_str(map.get("mechanism")).ok_or_else(|| {
                format!(
                    "connector {connector:?} field `authentication.mechanism` is required when `authentication` is set ({context})"
                )
            })?;
            let mechanism = KafkaSaslMechanism::parse(&mech_raw).map_err(|err| {
                format!(
                    "connector {connector:?} field `authentication.mechanism`: {err} ({context})"
                )
            })?;
            let username = non_empty_str(map.get("username")).ok_or_else(|| {
                format!(
                    "connector {connector:?} field `authentication.username` is required when `authentication` is set ({context})"
                )
            })?;
            let password = map
                .get("password")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    format!(
                        "connector {connector:?} field `authentication.password` is required when `authentication` is set ({context})"
                    )
                })?;
            let cfg = KafkaSaslConfig {
                mechanism,
                username,
                password,
            };
            cfg.validate().map_err(|err| {
                format!("connector {connector:?} `authentication`: {err} ({context})")
            })?;
            Some(cfg)
        }
        Some(_) => {
            return Err(format!(
                "connector {connector:?} field `authentication` must be `none` or an object with `mechanism`, `username`, and `password` ({context})"
            ));
        }
    };

    let ssl_val = connector_doc
        .get("ssl")
        .or_else(|| params.and_then(|p| p.get("ssl")));
    let tls = match ssl_val {
        None => KafkaTlsConfig::default(),
        Some(v) if v.is_null() => KafkaTlsConfig::default(),
        Some(serde_json::Value::Object(map)) => {
            let enable = map.get("enable").and_then(|v| v.as_bool()).unwrap_or(false);
            let ca_cert_file = map
                .get("cacertfile")
                .or_else(|| map.get("ca_cert_file"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string());
            let client_cert_file = map
                .get("certfile")
                .or_else(|| map.get("client_cert_file"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string());
            let client_key_file = map
                .get("keyfile")
                .or_else(|| map.get("client_key_file"))
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string());
            let verify_hostname = map
                .get("verify")
                .or_else(|| map.get("verify_hostname"))
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let tls = KafkaTlsConfig {
                enable,
                ca_cert_file,
                client_cert_file,
                client_key_file,
                verify_hostname,
            };
            tls.validate()
                .map_err(|err| format!("connector {connector:?} `ssl`: {err} ({context})"))?;
            tls
        }
        Some(_) => {
            return Err(format!(
                "connector {connector:?} field `ssl` must be an object ({context})"
            ));
        }
    };

    Ok((sasl, tls))
}

/// Validates a Kafka connector body at `/api/v1/connectors` create/update.
pub(crate) fn validate_kafka_connector_doc(
    connector_doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Result<(), String> {
    validate_kafka_pool_knobs(connector_doc, connector, context)?;
    let _ = parse_kafka_sasl_and_tls(connector_doc, connector, context)?;
    Ok(())
}

#[cfg(any(feature = "kafka", feature = "confluent"))]
fn parse_action_partitions(record: &ActionRecord) -> Result<Option<u32>, String> {
    let Some(val) = param_value(record, "partitions") else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let Some(n) = val.as_u64() else {
        return Err(format!(
            "action {:?} field `parameters.partitions` must be a positive integer",
            record.id
        ));
    };
    if n == 0 || n > u64::from(u32::MAX) {
        return Err(format!(
            "action {:?} field `parameters.partitions` must be >= 1",
            record.id
        ));
    }
    Ok(Some(n as u32))
}

#[cfg(any(feature = "kafka", feature = "confluent"))]
fn parse_action_compression(record: &ActionRecord) -> Result<KafkaCompression, String> {
    let val =
        param_value(record, "compression").or_else(|| param_value(record, "compression_type"));
    let Some(val) = val else {
        return Ok(KafkaCompression::None);
    };
    if val.is_null() {
        return Ok(KafkaCompression::None);
    }
    let Some(raw) = val.as_str() else {
        return Err(format!(
            "action {:?} field `parameters.compression` must be a string",
            record.id
        ));
    };
    KafkaCompression::parse(raw).map_err(|err| {
        format!(
            "action {:?} field `parameters.compression`: {err}",
            record.id
        )
    })
}

#[cfg(any(feature = "kafka", feature = "confluent"))]
fn parse_partition_strategy(record: &ActionRecord) -> Result<bool, String> {
    let strategy =
        param_string(record, "partition_strategy").unwrap_or_else(|| "random".to_string());
    match strategy.as_str() {
        "random" => Ok(true),
        "key_dispatch" => Ok(false),
        other => Err(format!(
            "action {:?} field `parameters.partition_strategy` must be one of random, key_dispatch: {other:?}",
            record.id
        )),
    }
}

#[cfg(any(feature = "kafka", feature = "confluent"))]
fn parse_required_acks(record: &ActionRecord) -> Result<&'static str, String> {
    match param_string(record, "required_acks")
        .unwrap_or_else(|| "all_isr".to_string())
        .as_str()
    {
        "all_isr" => Ok("all"),
        "leader_only" => Ok("1"),
        "none" => Ok("0"),
        other => Err(format!(
            "action {:?} field `parameters.required_acks` must be one of all_isr, leader_only, none: {other:?}",
            record.id
        )),
    }
}

#[cfg(any(feature = "kafka", feature = "confluent"))]
fn parse_ext_headers(record: &ActionRecord) -> Result<Vec<(String, String)>, String> {
    let mut ext_headers = Vec::new();
    if let Some(items) = param_value(record, "kafka_ext_headers") {
        let items = items.as_array().ok_or_else(|| {
            format!(
                "action {:?} field `parameters.kafka_ext_headers` must be an array",
                record.id
            )
        })?;
        for item in items {
            let key = item
                .get("kafka_ext_header_key")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    format!(
                        "action {:?} field `parameters.kafka_ext_headers` needs a non-empty `kafka_ext_header_key`",
                        record.id
                    )
                })?;
            let value = item
                .get("kafka_ext_header_value")
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    format!(
                        "action {:?} field `parameters.kafka_ext_headers` needs a string `kafka_ext_header_value`",
                        record.id
                    )
                })?;
            ext_headers.push((key.to_string(), value.to_string()));
        }
    }
    Ok(ext_headers)
}

#[cfg(feature = "kafka")]
pub(crate) fn kafka_sink_config(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
) -> Result<broker_connectors::kafka::KafkaSinkConfig, String> {
    use broker_connectors::kafka::{KafkaHeaderEncodeMode, KafkaSinkConfig};
    let connector = record.connector.trim().to_string();
    let context = format!("action {:?}", record.id);
    validate_kafka_pool_knobs(connector_doc, &connector, &context)?;
    let bootstrap = required_nested_field(
        connector_doc,
        &connector,
        &record.id,
        &["bootstrap_hosts", "bootstrap_servers", "servers"],
        "bootstrap_hosts",
    )?;
    let (sasl, tls) = parse_kafka_sasl_and_tls(connector_doc, &connector, &context)?;
    let topic = param_string(record, "topic").ok_or_else(|| {
        format!(
            "action {:?} is missing required field: topic (field `parameters.topic`)",
            record.id
        )
    })?;
    let random_partition = parse_partition_strategy(record)?;
    let acks = parse_required_acks(record)?;
    let encode_mode = match param_string(record, "kafka_header_value_encode_mode")
        .unwrap_or_else(|| "none".to_string())
        .as_str()
    {
        "none" => KafkaHeaderEncodeMode::None,
        "json" => KafkaHeaderEncodeMode::Json,
        other => {
            return Err(format!(
                "action {:?} field `parameters.kafka_header_value_encode_mode` must be one of none, json: {other:?}",
                record.id
            ));
        }
    };
    let ext_headers = parse_ext_headers(record)?;
    let partitions = parse_action_partitions(record)?;
    let compression = parse_action_compression(record)?;
    Ok(KafkaSinkConfig {
        bootstrap_servers: bootstrap,
        topic_template: topic,
        partition_key_field: None,
        key_template: param_message_field(record, "key")
            .or_else(|| Some("${.clientid}".to_string())),
        value_template: param_message_field(record, "value"),
        partitions,
        client_id: format!("indramqtt-{}", record.id),
        acks: acks.to_string(),
        batch_max_records: MV03A_BATCH_SIZE_ONE,
        batch_max_bytes: MV03A_BATCH_MAX_BYTES,
        random_partition,
        headers_template: param_string(record, "kafka_headers"),
        extra_headers: ext_headers,
        header_encode_mode: encode_mode,
        sasl,
        tls,
        compression,
    })
}

/// Builds the action's `kafka` sink from its config.
#[cfg(feature = "kafka")]
pub(crate) fn build_kafka_sink(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    use broker_connectors::kafka::{KafkaSink, RdkafkaKafkaTransport};
    let config = kafka_sink_config(record, connector_doc)?;
    let transport = RdkafkaKafkaTransport::new(&config).map_err(|error| {
        format!(
            "action {:?} cannot build its kafka transport: {error}",
            record.id
        )
    })?;
    let sink = KafkaSink::new(config, Arc::new(transport)).map_err(|error| {
        format!(
            "action {:?} cannot build its kafka sink: {error}",
            record.id
        )
    })?;
    Ok(Arc::new(sink))
}

#[cfg(not(feature = "kafka"))]
pub(crate) fn build_kafka_sink(
    record: &ActionRecord,
    _connector_doc: &serde_json::Value,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    Err(format!(
        "action {:?} needs cargo feature `kafka` (disabled in this build)",
        record.id
    ))
}

#[cfg(feature = "confluent")]
pub(crate) fn confluent_sink_config(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
) -> Result<broker_connectors_enterprise::confluent::ConfluentKafkaConfig, String> {
    use broker_connectors_enterprise::confluent::{
        ConfluentHeaderEncodeMode, ConfluentKafkaConfig, ConfluentSecurityProtocol,
    };
    let connector = record.connector.trim().to_string();
    validate_kafka_pool_knobs(
        connector_doc,
        &connector,
        &format!("action {:?}", record.id),
    )?;
    let bootstrap = required_nested_field(
        connector_doc,
        &connector,
        &record.id,
        &["bootstrap_hosts", "bootstrap_servers", "servers"],
        "bootstrap_hosts",
    )?;
    let nested_auth = connector_doc
        .get("authentication")
        .or_else(|| {
            connector_doc
                .get("parameters")
                .and_then(|params| params.get("authentication"))
        })
        .and_then(|auth| auth.as_object());
    let api_key = nested_field(connector_doc, &["api_key", "username"])
        .map(|value| value.into_owned())
        .or_else(|| {
            nested_auth
                .and_then(|auth| auth.get("username"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .ok_or_else(|| {
            format!(
                "connector {connector:?} is missing required field: api_key (action {:?})",
                record.id
            )
        })?;
    let api_secret = nested_field(connector_doc, &["api_secret", "password"])
        .map(|value| value.into_owned())
        .or_else(|| {
            nested_auth
                .and_then(|auth| auth.get("password"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .ok_or_else(|| {
            format!(
                "connector {connector:?} is missing required field: api_secret (action {:?})",
                record.id
            )
        })?;
    let tls_on = connector_doc
        .get("ssl")
        .or_else(|| {
            connector_doc
                .get("parameters")
                .and_then(|params| params.get("ssl"))
        })
        .and_then(|ssl| ssl.get("enable"))
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let topic = param_string(record, "topic").ok_or_else(|| {
        format!(
            "action {:?} is missing required field: topic (field `parameters.topic`)",
            record.id
        )
    })?;
    let random_partition = parse_partition_strategy(record)?;
    let acks = parse_required_acks(record)?;
    let encode_mode = match param_string(record, "kafka_header_value_encode_mode")
        .unwrap_or_else(|| "none".to_string())
        .as_str()
    {
        "none" => ConfluentHeaderEncodeMode::None,
        "json" => ConfluentHeaderEncodeMode::Json,
        other => {
            return Err(format!(
                "action {:?} field `parameters.kafka_header_value_encode_mode` must be one of none, json: {other:?}",
                record.id
            ));
        }
    };
    let ext_headers = parse_ext_headers(record)?;
    let partitions = parse_action_partitions(record)?;
    let compression = parse_action_compression(record)?;
    Ok(ConfluentKafkaConfig {
        bootstrap_servers: bootstrap
            .split(',')
            .map(|part| part.trim().to_string())
            .filter(|part| !part.is_empty())
            .collect(),
        api_key,
        api_secret,
        auth_mechanism: broker_connectors_enterprise::confluent::SaslMechanism::Plain,
        security_protocol: if tls_on {
            ConfluentSecurityProtocol::SaslSsl
        } else {
            ConfluentSecurityProtocol::SaslPlaintext
        },
        topic_template: topic,
        partition_key_template: param_message_field(record, "key")
            .or_else(|| Some("${.clientid}".to_string())),
        schema_registry: None,
        partitions,
        acks: acks.to_string(),
        random_partition,
        headers_template: param_string(record, "kafka_headers"),
        extra_headers: ext_headers,
        header_encode_mode: encode_mode,
        batch_size: Some(MV03A_BATCH_SIZE_ONE),
        buffer_capacity: Some(MV03A_PROXY_BUFFER_ROWS),
        timeout_ms: connector_timeout_ms(connector_doc),
        compression,
    })
}

/// Builds the action's `confluent` sink from its config.
#[cfg(feature = "confluent")]
pub(crate) fn build_confluent_sink(
    record: &ActionRecord,
    connector_doc: &serde_json::Value,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    use broker_connectors_enterprise::confluent::{ConfluentKafkaSink, RdkafkaConfluentTransport};
    let config = confluent_sink_config(record, connector_doc)?;
    if config.bootstrap_servers.is_empty() {
        return Err(format!(
            "action {:?} is missing required field: bootstrap_hosts (connector {:?})",
            record.id, record.connector
        ));
    }
    let transport = RdkafkaConfluentTransport::new(&config).map_err(|error| {
        format!(
            "action {:?} cannot build its confluent transport: {error}",
            record.id
        )
    })?;
    let sink = ConfluentKafkaSink::new(config, Arc::new(transport)).map_err(|error| {
        format!(
            "action {:?} cannot build its confluent sink: {error}",
            record.id
        )
    })?;
    Ok(Arc::new(sink))
}

#[cfg(not(feature = "confluent"))]
pub(crate) fn build_confluent_sink(
    record: &ActionRecord,
    _connector_doc: &serde_json::Value,
) -> Result<Arc<dyn broker_connectors::Sink>, String> {
    Err(format!(
        "action {:?} needs cargo feature `confluent` (disabled in this build)",
        record.id
    ))
}
