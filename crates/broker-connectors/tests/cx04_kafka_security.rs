#![cfg(feature = "kafka")]

use broker_connectors::kafka::{
    classify_driver_error, rdkafka_client_config, KafkaHeaderEncodeMode, KafkaRecord, KafkaSink,
    KafkaSinkConfig, MemoryKafkaTransport,
};
use broker_connectors::kafka_security::{
    build_future_record, is_terminal_rdkafka_code, KafkaCompression, KafkaSaslConfig,
    KafkaSaslMechanism, KafkaTlsConfig,
};
use broker_connectors::{ConnectorError, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use rdkafka::error::KafkaError;
use rdkafka::message::OwnedHeaders;
use rdkafka::types::RDKafkaErrorCode;
use std::sync::Arc;

fn base_config() -> KafkaSinkConfig {
    KafkaSinkConfig {
        bootstrap_servers: "127.0.0.1:9092".to_string(),
        topic_template: "events".to_string(),
        partition_key_field: Some("device_id".to_string()),
        key_template: None,
        value_template: None,
        partitions: None,
        client_id: "cx04-test".to_string(),
        acks: "all".to_string(),
        batch_max_records: 100,
        batch_max_bytes: 64 * 1024,
        random_partition: false,
        headers_template: None,
        extra_headers: Vec::new(),
        header_encode_mode: KafkaHeaderEncodeMode::None,
        sasl: None,
        tls: KafkaTlsConfig::default(),
        compression: KafkaCompression::None,
    }
}

#[tokio::test]
async fn default_partitions_none_omits_future_record_partition() {
    let transport = Arc::new(MemoryKafkaTransport::new());
    let sink = KafkaSink::new(base_config(), transport.clone()).expect("valid sink");
    let topic = Topic::new("sensors/temp").expect("valid topic");
    let payload = Bytes::from_static(br#"{"device_id":"dev-1","v":42}"#);
    sink.send(&topic, &payload, QoS::AtLeastOnce)
        .await
        .expect("send buffers");
    sink.flush().await.expect("flush succeeds");

    let records: Vec<KafkaRecord> = transport.records_flat();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].partition, -1);

    let key_wire = build_future_record(
        records[0].topic.as_str(),
        records[0].partition,
        records[0].value.as_ref(),
        records[0].key.as_deref(),
        OwnedHeaders::new(),
        false,
    );
    assert_eq!(key_wire.partition, None);
    assert_eq!(key_wire.key, Some(b"dev-1".as_slice()));

    let rand_wire = build_future_record(
        records[0].topic.as_str(),
        records[0].partition,
        records[0].value.as_ref(),
        records[0].key.as_deref(),
        OwnedHeaders::new(),
        true,
    );
    assert_eq!(rand_wire.partition, None);
    assert_eq!(rand_wire.key, Some(b"dev-1".as_slice()));

    let explicit_wire =
        build_future_record("events", 2, b"p", Some(b"k"), OwnedHeaders::new(), false);
    assert_eq!(explicit_wire.partition, Some(2));
    assert_eq!(explicit_wire.key, Some(b"k".as_slice()));
}

#[test]
fn rdkafka_client_config_emits_sasl_ssl_mtls_and_snappy() {
    let mut cfg = base_config();
    cfg.sasl = Some(KafkaSaslConfig {
        mechanism: KafkaSaslMechanism::ScramSha256,
        username: "alice".to_string(),
        password: "super-secret-password".to_string(),
    });
    cfg.tls = KafkaTlsConfig {
        enable: true,
        ca_cert_file: Some("/etc/ssl/ca.pem".to_string()),
        client_cert_file: Some("/etc/ssl/client.pem".to_string()),
        client_key_file: Some("/etc/ssl/client.key".to_string()),
        verify_hostname: true,
    };
    cfg.compression = KafkaCompression::Snappy;
    cfg.validate().expect("valid sasl+tls config");

    let debug_str = format!("{:?}", cfg.sasl);
    assert!(
        !debug_str.contains("super-secret-password"),
        "Debug must redact password: {debug_str}"
    );
    assert!(debug_str.contains("[REDACTED]"));

    let client = rdkafka_client_config(&cfg);
    assert_eq!(client.get("security.protocol"), Some("sasl_ssl"));
    assert_eq!(client.get("sasl.mechanisms"), Some("SCRAM-SHA-256"));
    assert_eq!(client.get("sasl.username"), Some("alice"));
    assert_eq!(client.get("sasl.password"), Some("super-secret-password"));
    assert_eq!(client.get("ssl.ca.location"), Some("/etc/ssl/ca.pem"));
    assert_eq!(
        client.get("ssl.certificate.location"),
        Some("/etc/ssl/client.pem")
    );
    assert_eq!(client.get("ssl.key.location"), Some("/etc/ssl/client.key"));
    assert_eq!(
        client.get("enable.ssl.certificate.verification"),
        Some("true")
    );
    assert_eq!(client.get("compression.type"), Some("snappy"));
}

#[test]
fn validation_rejects_zero_partitions_half_mtls_and_missing_secret() {
    let mut zero = base_config();
    zero.partitions = Some(0);
    assert!(zero.validate().is_err());

    let mut half_mtls = base_config();
    half_mtls.tls = KafkaTlsConfig {
        enable: true,
        ca_cert_file: None,
        client_cert_file: Some("/etc/ssl/client.pem".to_string()),
        client_key_file: None,
        verify_hostname: true,
    };
    assert!(half_mtls.validate().is_err());

    let mut missing_secret = base_config();
    missing_secret.sasl = Some(KafkaSaslConfig {
        mechanism: KafkaSaslMechanism::Plain,
        username: "alice".to_string(),
        password: "env:CX04_NONEXISTENT_SECRET_VAR".to_string(),
    });
    assert!(missing_secret.validate().is_err());
}

#[test]
fn typed_rdkafka_error_codes_classify_terminal_without_substrings() {
    for code in [
        RDKafkaErrorCode::Authentication,
        RDKafkaErrorCode::SaslAuthenticationFailed,
        RDKafkaErrorCode::TopicAuthorizationFailed,
        RDKafkaErrorCode::MessageSizeTooLarge,
        RDKafkaErrorCode::UnknownPartition,
        RDKafkaErrorCode::UnknownTopicOrPartition,
    ] {
        assert!(is_terminal_rdkafka_code(code), "{code:?} must be terminal");
        let err = KafkaError::MessageProduction(code);
        assert!(
            matches!(classify_driver_error(&err), ConnectorError::Dispatch(_)),
            "{code:?} must classify as Dispatch"
        );
    }

    let retryable = KafkaError::MessageProduction(RDKafkaErrorCode::RequestTimedOut);
    assert!(
        matches!(
            classify_driver_error(&retryable),
            ConnectorError::Connection(_)
        ),
        "RequestTimedOut must classify as retryable Connection"
    );
}

#[test]
fn rdkafka_client_config_emits_all_compression_variants() {
    for (compression, expected) in [
        (KafkaCompression::None, "none"),
        (KafkaCompression::Gzip, "gzip"),
        (KafkaCompression::Snappy, "snappy"),
        (KafkaCompression::Lz4, "lz4"),
        (KafkaCompression::Zstd, "zstd"),
    ] {
        let mut cfg = base_config();
        cfg.compression = compression;
        let client = rdkafka_client_config(&cfg);
        assert_eq!(client.get("compression.type"), Some(expected));
    }
}

#[tokio::test]
async fn kafka_value_template_sends_rendered_payload() {
    let mut cfg = base_config();
    cfg.value_template = Some(r#"{"device":"${clientid}","temp":${temp}}"#.to_string());
    cfg.batch_max_records = 1;
    let transport = Arc::new(MemoryKafkaTransport::new());
    let sink = KafkaSink::new(cfg, transport.clone()).expect("valid sink");
    let topic = Topic::new("sensors/t1").expect("valid topic");
    let payload = Bytes::from_static(br#"{"clientid":"dev-1","temp":20.5}"#);
    sink.send(&topic, &payload, QoS::AtLeastOnce)
        .await
        .expect("send succeeds");
    sink.flush().await.expect("flush succeeds");

    let records: Vec<KafkaRecord> = transport.records_flat();
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].value.as_ref(),
        br#"{"device":"dev-1","temp":20.5}"#
    );
}
