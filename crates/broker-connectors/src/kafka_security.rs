//! Shared Kafka SASL, TLS/mTLS, compression, and error classification helpers.
//!
//! Keeps security configuration, secret resolution, and `rdkafka` error
//! taxonomy in one place so the Kafka sink, Kafka source, and Confluent
//! sink share identical validation and driver wiring. All `rdkafka`
//! methods are gated behind `#[cfg(feature = "kafka")]` so default
//! builds compile without the native driver.

use super::{ConnectorError, Result};
use serde::{Deserialize, Serialize};
use std::fmt;

fn default_true() -> bool {
    true
}

/// Supported SASL mechanisms for Kafka and Confluent clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum KafkaSaslMechanism {
    #[default]
    Plain,
    ScramSha256,
    ScramSha512,
}

impl KafkaSaslMechanism {
    /// Parses a SASL mechanism string (case-insensitive, `-` or `_`).
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "plain" => Ok(Self::Plain),
            "scram_sha_256" | "scram-sha-256" | "scram_sha256" | "scram-sha256" => {
                Ok(Self::ScramSha256)
            }
            "scram_sha_512" | "scram-sha-512" | "scram_sha512" | "scram-sha512" => {
                Ok(Self::ScramSha512)
            }
            other => Err(ConnectorError::Dispatch(format!(
                "unsupported kafka sasl mechanism {other:?}; expected plain, scram_sha_256, or scram_sha_512"
            ))),
        }
    }

    /// Returns the `librdkafka` `sasl.mechanisms` value.
    pub fn as_rdkafka_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

impl<'de> Deserialize<'de> for KafkaSaslMechanism {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// SASL credentials for Kafka authentication.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaSaslConfig {
    pub mechanism: KafkaSaslMechanism,
    pub username: String,
    pub password: String,
}

impl fmt::Debug for KafkaSaslConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSaslConfig")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .finish()
    }
}

impl KafkaSaslConfig {
    /// Resolves `file:`/`env:` secret references on `password`, failing closed.
    pub fn resolved_password(&self) -> Result<String> {
        let trimmed = self.password.trim();
        let resolved = if broker_config::secrets::is_secret_ref(trimmed) {
            let bytes = broker_config::secrets::resolve_maybe_secret(trimmed).map_err(|err| {
                ConnectorError::Dispatch(format!("kafka sasl password secret failed: {err}"))
            })?;
            String::from_utf8(bytes).map_err(|_| {
                ConnectorError::Dispatch(
                    "kafka sasl password secret is not valid UTF-8".to_string(),
                )
            })?
        } else {
            self.password.clone()
        };
        if resolved.is_empty() {
            return Err(ConnectorError::Dispatch(
                "kafka sasl password must not be empty".to_string(),
            ));
        }
        Ok(resolved)
    }

    /// Validates SASL credentials and resolves any secret reference fail-closed.
    pub fn validate(&self) -> Result<()> {
        if self.username.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "kafka sasl username must not be empty".to_string(),
            ));
        }
        let _ = self.resolved_password()?;
        Ok(())
    }
}

/// TLS / mTLS configuration for Kafka clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaTlsConfig {
    #[serde(default)]
    pub enable: bool,
    #[serde(default)]
    pub ca_cert_file: Option<String>,
    #[serde(default)]
    pub client_cert_file: Option<String>,
    #[serde(default)]
    pub client_key_file: Option<String>,
    #[serde(default = "default_true")]
    pub verify_hostname: bool,
}

impl Default for KafkaTlsConfig {
    fn default() -> Self {
        Self {
            enable: false,
            ca_cert_file: None,
            client_cert_file: None,
            client_key_file: None,
            verify_hostname: true,
        }
    }
}

impl KafkaTlsConfig {
    /// Validates TLS and mTLS pairing (rejects half-configured mTLS).
    pub fn validate(&self) -> Result<()> {
        if let Some(ca) = &self.ca_cert_file {
            if ca.trim().is_empty() {
                return Err(ConnectorError::Dispatch(
                    "kafka ssl.ca_cert_file must not be empty".to_string(),
                ));
            }
        }
        if let Some(cert) = &self.client_cert_file {
            if cert.trim().is_empty() {
                return Err(ConnectorError::Dispatch(
                    "kafka ssl.client_cert_file must not be empty".to_string(),
                ));
            }
        }
        if let Some(key) = &self.client_key_file {
            if key.trim().is_empty() {
                return Err(ConnectorError::Dispatch(
                    "kafka ssl.client_key_file must not be empty".to_string(),
                ));
            }
        }
        if self.client_cert_file.is_some() != self.client_key_file.is_some() {
            return Err(ConnectorError::Dispatch(
                "kafka mTLS requires both client_cert_file and client_key_file".to_string(),
            ));
        }
        Ok(())
    }
}

/// Kafka record batch compression codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum KafkaCompression {
    #[default]
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl KafkaCompression {
    /// Parses a compression codec name (case-insensitive).
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "gzip" => Ok(Self::Gzip),
            "snappy" => Ok(Self::Snappy),
            "lz4" => Ok(Self::Lz4),
            "zstd" => Ok(Self::Zstd),
            other => Err(ConnectorError::Dispatch(format!(
                "unsupported kafka compression {other:?}; expected none, gzip, snappy, lz4, or zstd"
            ))),
        }
    }

    /// Returns the `librdkafka` `compression.type` value.
    pub fn as_rdkafka_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }
}

impl<'de> Deserialize<'de> for KafkaCompression {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// Applies SASL and TLS/mTLS settings to a `rdkafka::config::ClientConfig`.
#[cfg(feature = "kafka")]
pub fn apply_rdkafka_auth_and_tls(
    client: &mut rdkafka::config::ClientConfig,
    sasl: Option<&KafkaSaslConfig>,
    tls: &KafkaTlsConfig,
) -> Result<()> {
    tls.validate()?;
    if let Some(sasl) = sasl {
        sasl.validate()?;
    }
    let protocol = match (sasl.is_some(), tls.enable) {
        (true, true) => "sasl_ssl",
        (true, false) => "sasl_plaintext",
        (false, true) => "ssl",
        (false, false) => "plaintext",
    };
    client.set("security.protocol", protocol);
    if let Some(sasl) = sasl {
        let password = sasl.resolved_password()?;
        client
            .set("sasl.mechanisms", sasl.mechanism.as_rdkafka_str())
            .set("sasl.username", sasl.username.clone())
            .set("sasl.password", password);
    }
    if tls.enable {
        if let Some(ca) = &tls.ca_cert_file {
            client.set("ssl.ca.location", ca.clone());
        }
        if let Some(cert) = &tls.client_cert_file {
            client.set("ssl.certificate.location", cert.clone());
        }
        if let Some(key) = &tls.client_key_file {
            client.set("ssl.key.location", key.clone());
        }
        client.set(
            "enable.ssl.certificate.verification",
            if tls.verify_hostname { "true" } else { "false" },
        );
    }
    Ok(())
}

/// Applies SASL, TLS/mTLS, and compression settings to a `rdkafka::config::ClientConfig`.
#[cfg(feature = "kafka")]
pub fn apply_rdkafka_security(
    client: &mut rdkafka::config::ClientConfig,
    sasl: Option<&KafkaSaslConfig>,
    tls: &KafkaTlsConfig,
    compression: KafkaCompression,
) -> Result<()> {
    apply_rdkafka_auth_and_tls(client, sasl, tls)?;
    client.set("compression.type", compression.as_rdkafka_str());
    Ok(())
}

/// Builds a `FutureRecord`, omitting `.partition(...)` when `partition < 0`
/// so `librdkafka` routes via real broker metadata, and preserving `.key(...)`
/// when provided (random partition selection is handled via `partitioner=random`
/// on the producer config).
#[cfg(feature = "kafka")]
pub fn build_future_record<'a>(
    topic: &'a str,
    partition: i32,
    payload: &'a [u8],
    key: Option<&'a [u8]>,
    headers: rdkafka::message::OwnedHeaders,
    _random_partition: bool,
) -> rdkafka::producer::FutureRecord<'a, [u8], [u8]> {
    let mut wire: rdkafka::producer::FutureRecord<'_, [u8], [u8]> =
        rdkafka::producer::FutureRecord::to(topic)
            .payload(payload)
            .headers(headers);
    if partition >= 0 {
        wire = wire.partition(partition);
    }
    if let Some(key_bytes) = key {
        wire = wire.key(key_bytes);
    }
    wire
}

/// Returns `true` when `code` is a terminal `librdkafka` error that cannot
/// succeed on retry (partition/topic invalid, auth/authz failure, oversize).
#[cfg(feature = "kafka")]
pub fn is_terminal_rdkafka_code(code: rdkafka::types::RDKafkaErrorCode) -> bool {
    use rdkafka::types::RDKafkaErrorCode;
    matches!(
        code,
        RDKafkaErrorCode::UnknownPartition
            | RDKafkaErrorCode::Authentication
            | RDKafkaErrorCode::SaslAuthenticationFailed
            | RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::GroupAuthorizationFailed
            | RDKafkaErrorCode::ClusterAuthorizationFailed
            | RDKafkaErrorCode::MessageSizeTooLarge
            | RDKafkaErrorCode::UnknownTopicOrPartition
    )
}

/// Classifies a `KafkaError` using its typed `RDKafkaErrorCode` first, falling
/// back to string matching only when no typed code is present.
#[cfg(feature = "kafka")]
pub fn is_terminal_kafka_error(
    error: &rdkafka::error::KafkaError,
    fallback: fn(&str) -> bool,
) -> bool {
    if let Some(code) = error.rdkafka_error_code() {
        return is_terminal_rdkafka_code(code);
    }
    fallback(&format!("{error:?}"))
}

#[cfg(all(test, feature = "kafka"))]
mod tests {
    use super::*;

    #[test]
    fn build_future_record_keeps_key_under_random_partition() {
        let wire = build_future_record(
            "indra-e2e-cn02",
            -1,
            br#"{"temp":20.5}"#,
            Some(b"cn02-pub"),
            rdkafka::message::OwnedHeaders::new(),
            true,
        );
        assert_eq!(wire.key, Some(b"cn02-pub".as_slice()));
        assert_eq!(wire.partition, None);
    }
}
