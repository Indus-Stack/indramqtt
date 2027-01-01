use super::*;

#[test]
fn canonical_action_kind_maps_every_mv03b_alias() {
    assert_eq!(canonical_action_kind("aws_kinesis"), "kinesis");
    assert_eq!(canonical_action_kind("gcp"), "gcp_pubsub");
    assert_eq!(canonical_action_kind("pubsub"), "gcp_pubsub");
    assert_eq!(canonical_action_kind("gcp_pubsub_producer"), "gcp_pubsub");
    assert_eq!(canonical_action_kind("gcp_pubsub_consumer"), "gcp_pubsub");
    assert_eq!(canonical_action_kind("azure_event_hubs"), "azure_eventhubs");
    assert_eq!(canonical_action_kind("azure"), "azure_eventhubs");
    assert_eq!(canonical_action_kind("eventhubs"), "azure_eventhubs");
    assert_eq!(
        canonical_action_kind("azure_event_hub_producer"),
        "azure_eventhubs"
    );
    assert_eq!(canonical_action_kind("oci"), "oci_streaming");
    assert_eq!(canonical_action_kind("aws_iot_core"), "aws_iot");
    assert_eq!(canonical_action_kind("azure_iot_hub"), "azure_iot");
    assert_eq!(canonical_action_kind("azure_iothub"), "azure_iot");
    assert_eq!(canonical_action_kind("iothub"), "azure_iot");
    assert_eq!(canonical_action_kind("gcp_iot_core"), "gcp_iot");
    assert_eq!(canonical_action_kind("cloud_iot"), "gcp_iot");
}

#[test]
fn action_owned_kind_covers_the_mv03b_kinds() {
    for kind in [
        "kinesis",
        "aws_kinesis",
        "gcp_pubsub",
        "gcp",
        "pubsub",
        "gcp_pubsub_producer",
        "gcp_pubsub_consumer",
        "azure_eventhubs",
        "azure_event_hubs",
        "azure",
        "eventhubs",
        "azure_event_hub_producer",
        "aws_iot",
        "aws_iot_core",
        "azure_iot",
        "azure_iot_hub",
        "azure_iothub",
        "iothub",
        "oci_streaming",
        "oci",
    ] {
        assert!(action_owned_kind(kind), "{kind} owns a runtime");
    }
    assert!(!action_owned_kind("gcp_iot"));
    assert!(!action_owned_kind("gcp_iot_core"));
}

#[cfg(feature = "kinesis")]
#[tokio::test]
async fn kinesis_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let doc = serde_json::json!({
        "endpoint": "http://127.0.0.1:9",
        "region": "us-east-1",
        "aws_access_key_id": "AKID",
        "aws_secret_access_key": "secret",
    });
    let rec = mv02d_record("act", "aws_kinesis", "k:up", serde_json::json!({}));
    let error = build_kinesis_sink(&rec, &doc)
        .err()
        .expect("a missing stream refuses");
    assert!(error.contains("stream_name"), "{error}");
    let rec = mv02d_record(
        "act",
        "kinesis",
        "k:up",
        serde_json::json!({"stream_name": "telemetry", "partition_key": "${client_id}"}),
    );
    let sink = build_kinesis_sink(&rec, &doc).expect("a full kinesis pair builds");
    assert_eq!(sink.kind(), "kinesis");
}

#[cfg(feature = "gcp_pubsub")]
#[tokio::test]
async fn gcp_pubsub_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let doc = serde_json::json!({"project_id": "demo-proj"});
    let rec = mv02d_record("act", "gcp", "g:up", serde_json::json!({}));
    let error = build_gcp_pubsub_sink(&rec, &doc)
        .err()
        .expect("a missing topic refuses");
    assert!(error.contains("pubsub_topic"), "{error}");
    let rec = mv02d_record(
        "act",
        "gcp_pubsub_producer",
        "g:up",
        serde_json::json!({"pubsub_topic": "events"}),
    );
    let sink = build_gcp_pubsub_sink(&rec, &doc).expect("a full pubsub pair builds");
    assert_eq!(sink.kind(), "gcp_pubsub");
}

#[cfg(feature = "azure_eventhubs")]
#[tokio::test]
async fn azure_eventhubs_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let doc = serde_json::json!({
        "namespace": "ns-1",
        "shared_access_key_name": "send",
        "shared_access_key": "secret",
    });
    let rec = mv02d_record("act", "azure", "e:up", serde_json::json!({}));
    let error = build_azure_eventhubs_sink(&rec, &doc, &broker_config::SsrfConf::default())
        .err()
        .expect("a missing hub refuses");
    assert!(error.contains("event_hub"), "{error}");
    let rec = mv02d_record(
        "act",
        "azure_event_hub_producer",
        "e:up",
        serde_json::json!({"event_hub": "hub-a"}),
    );
    let sink = build_azure_eventhubs_sink(&rec, &doc, &broker_config::SsrfConf::default())
        .expect("a full hub pair builds");
    assert_eq!(sink.kind(), "azure_eventhubs");
}

#[cfg(feature = "aws_iot")]
#[tokio::test]
async fn aws_iot_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let doc = serde_json::json!({"endpoint": "127.0.0.1:8883"});
    let rec = mv02d_record(
        "act",
        "aws_iot",
        "a:up",
        serde_json::json!({"remote_topic": "t/${client_id}"}),
    );
    let error = build_aws_iot_sink(&rec, &doc)
        .err()
        .expect("a missing cert refuses");
    assert!(error.contains("client_cert_pem"), "{error}");
}

#[cfg(feature = "azure_iot")]
#[tokio::test]
async fn azure_iot_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let doc = serde_json::json!({"device_id": "edge-1", "shared_access_key": "s"});
    let rec = mv02d_record("act", "azure_iot", "z:up", serde_json::json!({}));
    let error = build_azure_iot_sink(&rec, &doc)
        .err()
        .expect("a missing hub refuses");
    assert!(error.contains("iot_hub_name"), "{error}");
}

#[tokio::test]
async fn oci_streaming_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let doc = serde_json::json!({
        "endpoint": "https://cell-1.streaming.us-east-1.oraclecloud.com",
        "stream_pool_id": "ocid1.streampool.oc1.phx.aaa",
        "tenancy_ocid": "ocid1.tenancy.oc1..aaa",
        "user_ocid": "ocid1.user.oc1..aaa",
        "fingerprint": "aa:bb:cc:dd:ee:ff:00:11:22:33:44:55:66:77:88:99",
        "private_key_pem": "k",
    });
    let rec = mv02d_record("act", "oci", "o:up", serde_json::json!({}));
    let error = build_oci_streaming_sink(&rec, &doc, &broker_config::SsrfConf::default())
        .err()
        .expect("a missing stream refuses");
    assert!(error.contains("stream_id"), "{error}");
}

#[cfg(feature = "rabbitmq")]
#[tokio::test]
async fn rabbitmq_sink_builds_with_empty_exchange_for_default_exchange() {
    // Empty exchange selects the default exchange.
    // See #components/schemas/bridge_rabbitmq.action_parameters.
    let rec = mv02b_record(
        "act",
        "rabbitmq",
        "rabbitmq:up",
        serde_json::json!({"routing_key": "queue.${topic}"}),
    );
    let doc = serde_json::json!({
        "servers": "127.0.0.1:5672",
        "username": "u",
        "password": "p",
    });
    let config = rabbitmq_sink_config(&rec, &doc).expect("empty exchange builds a config");
    assert_eq!(config.exchange, "");
    assert_eq!(config.routing_key_template, "queue.${topic}");
    let sink = build_rabbitmq_sink(&rec, &doc, &broker_config::SsrfConf::default())
        .expect("empty exchange builds a sink");
    assert_eq!(sink.kind(), "rabbitmq");
    let bare = mv02b_record("act", "rabbitmq", "rabbitmq:up", serde_json::json!({}));
    let error = build_rabbitmq_sink(&bare, &doc, &broker_config::SsrfConf::default())
        .err()
        .expect("a missing routing key refuses");
    assert!(error.contains("routing_key"), "{error}");
}

#[test]
fn canonical_action_kind_maps_every_mv03a_alias() {
    assert_eq!(canonical_action_kind("mqtt"), "mqtt_bridge");
    assert_eq!(canonical_action_kind("kafka_producer"), "kafka");
    assert_eq!(canonical_action_kind("kafka_consumer"), "kafka");
    assert_eq!(canonical_action_kind("confluent_producer"), "confluent");
    assert_eq!(canonical_action_kind("confluent_kafka"), "confluent");
    assert_eq!(canonical_action_kind("confluent_cloud"), "confluent");
    assert_eq!(canonical_action_kind("rabbit"), "rabbitmq");
    assert_eq!(canonical_action_kind("amqp"), "rabbitmq");
    for kind in [
        "kafka",
        "confluent",
        "rabbitmq",
        "pulsar",
        "rocketmq",
        "mqtt_bridge",
        "redis",
    ] {
        assert_eq!(canonical_action_kind(kind), kind);
    }
}

#[test]
fn canonical_action_kind_maps_every_remaining_alias() {
    assert_eq!(canonical_action_kind("sqlserver"), "mssql");
    assert_eq!(canonical_action_kind("mariadb"), "mysql");
    assert_eq!(canonical_action_kind("cockroach"), "cockroachdb");
    assert_eq!(canonical_action_kind("postgres"), "pgsql");
    assert_eq!(canonical_action_kind("postgresql"), "pgsql");
    assert_eq!(canonical_action_kind("google_alloydb"), "alloydb");
    assert_eq!(canonical_action_kind("alloy_db"), "alloydb");
    assert_eq!(canonical_action_kind("opcua"), "opc_ua");
    assert_eq!(canonical_action_kind("sparkplug"), "sparkplug_b");
    assert_eq!(canonical_action_kind("spb"), "sparkplug_b");
    assert_eq!(canonical_action_kind("rest"), "http");
    assert_eq!(canonical_action_kind("logger"), "console");
}

#[test]
fn action_owned_kind_covers_the_mv03a_kinds() {
    for kind in [
        "kafka",
        "kafka_producer",
        "kafka_consumer",
        "confluent",
        "confluent_producer",
        "confluent_kafka",
        "confluent_cloud",
        "rabbitmq",
        "rabbit",
        "amqp",
        "pulsar",
        "rocketmq",
        "mqtt_bridge",
        "mqtt",
        "redis",
    ] {
        assert!(action_owned_kind(kind), "{kind} owns a runtime");
    }
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "kafka",
        "kafka:up",
        serde_json::json!({"topic": "events"}),
    );
    let error = build_kafka_sink(&rec, &serde_json::json!({}))
        .err()
        .expect("a missing bootstrap host refuses");
    assert!(error.contains("bootstrap_hosts"), "{error}");
    let sasl = mv02b_record(
        "act",
        "kafka",
        "kafka:up",
        serde_json::json!({"topic": "events"}),
    );
    let sink = build_kafka_sink(
        &sasl,
        &serde_json::json!({
            "bootstrap_hosts": "h:9092",
            "authentication": {"mechanism": "plain", "username": "u", "password": "p"},
        }),
    )
    .expect("a valid SASL connector builds");
    assert_eq!(sink.kind(), "kafka");
    let error = build_kafka_sink(
        &sasl,
        &serde_json::json!({
            "bootstrap_hosts": "h:9092",
            "authentication": {"mechanism": "plain", "username": "u"},
        }),
    )
    .err()
    .expect("a half-configured SASL connector refuses");
    assert!(error.contains("authentication"), "{error}");
    let cfg = kafka_sink_config(
        &mv02b_record(
            "act",
            "kafka",
            "kafka:up",
            serde_json::json!({
                "topic": "events",
                "message": {"key": "${payload.k}"},
                "partition_strategy": "key_dispatch",
                "required_acks": "leader_only",
            }),
        ),
        &serde_json::json!({"bootstrap_hosts": "h:9092"}),
    )
    .expect("a full kafka config builds");
    assert_eq!(cfg.bootstrap_servers, "h:9092");
    assert_eq!(cfg.topic_template, "events");
    assert_eq!(cfg.key_template.as_deref(), Some("${payload.k}"));
    assert!(!cfg.random_partition);
    assert_eq!(cfg.acks, "1");
    let sink = build_kafka_sink(
        &mv02b_record(
            "act",
            "kafka",
            "kafka:up",
            serde_json::json!({"topic": "events"}),
        ),
        &serde_json::json!({"bootstrap_hosts": "h:9092"}),
    )
    .expect("a full kafka pair builds");
    assert_eq!(sink.kind(), "kafka");
    // Defaults: random strategy spreads, acks wait for all replicas.
    let cfg = kafka_sink_config(
        &mv02b_record(
            "act",
            "kafka",
            "kafka:up",
            serde_json::json!({"topic": "events"}),
        ),
        &serde_json::json!({"bootstrap_hosts": "h:9092"}),
    )
    .expect("defaults build");
    assert!(cfg.random_partition);
    assert_eq!(cfg.partitions, None);
    assert_eq!(cfg.acks, "all");
    assert_eq!(cfg.key_template.as_deref(), Some("${.clientid}"));
}

#[cfg(feature = "confluent")]
#[test]
fn confluent_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "confluent",
        "confluent:up",
        serde_json::json!({"topic": "events"}),
    );
    let error = build_confluent_sink(&rec, &serde_json::json!({"bootstrap_hosts": "h:9092"}))
        .err()
        .expect("a missing API key refuses");
    assert!(error.contains("api_key"), "{error}");
    let error = build_confluent_sink(
        &rec,
        &serde_json::json!({"bootstrap_hosts": "h:9092", "api_key": "k"}),
    )
    .err()
    .expect("a missing API secret refuses");
    assert!(error.contains("api_secret"), "{error}");
    // The reference `authentication` object supplies the same pair.
    let cfg = confluent_sink_config(
        &rec,
        &serde_json::json!({
            "bootstrap_hosts": "h:9092",
            "authentication": {"username": "k", "password": "s"},
            "ssl": {"enable": false},
        }),
    )
    .expect("a nested credentials pair builds");
    assert_eq!(cfg.api_key, "k");
    assert_eq!(cfg.api_secret, "s");
    assert_eq!(
        cfg.security_protocol,
        broker_connectors_enterprise::confluent::ConfluentSecurityProtocol::SaslPlaintext
    );
    assert_eq!(cfg.bootstrap_servers, vec!["h:9092".to_string()]);
    assert_eq!(
        cfg.partition_key_template.as_deref(),
        Some("${.clientid}"),
        "absent key defaults to the reference client id"
    );
    let sink = build_confluent_sink(
        &rec,
        &serde_json::json!({"bootstrap_hosts": "h:9092", "api_key": "k", "api_secret": "s"}),
    )
    .expect("a full confluent pair builds");
    assert_eq!(sink.kind(), "confluent");
}

#[cfg(feature = "rabbitmq")]
#[test]
fn rabbitmq_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "rabbitmq",
        "rabbitmq:up",
        serde_json::json!({"routing_key": "sensor.${topic}"}),
    );
    let error = build_rabbitmq_sink(
        &rec,
        &serde_json::json!({"servers": "h:5672"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing username refuses");
    assert!(error.contains("username"), "{error}");
    let error = build_rabbitmq_sink(
        &rec,
        &serde_json::json!({"username": "u", "password": "p"}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing target refuses");
    assert!(error.contains("servers"), "{error}");
    let cfg = rabbitmq_sink_config(
        &rec,
        &serde_json::json!({"servers": "h:5672", "username": "u", "password": "p"}),
    )
    .expect("a full rabbitmq config builds");
    assert_eq!(cfg.endpoint, "amqp://u:p@h:5672/%2f");
    assert_eq!(cfg.exchange, "");
    assert_eq!(cfg.routing_key_template, "sensor.${topic}");
    assert_eq!(cfg.delivery_mode, 1);
    let sink = build_rabbitmq_sink(
        &mv02b_record(
            "act",
            "rabbitmq",
            "rabbitmq:up",
            serde_json::json!({"routing_key": "k", "exchange": "e", "delivery_mode": "persistent"}),
        ),
        &serde_json::json!({"servers": "h:5672", "username": "u", "password": "p"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full rabbitmq pair builds");
    assert_eq!(sink.kind(), "rabbitmq");
}

#[test]
fn redis_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "redis",
        "redis:up",
        serde_json::json!({"command_template": ["HSET", "s:${topic}", "f", "${payload}"]}),
    );
    let error = build_redis_sink(
        &rec,
        &serde_json::json!({}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing server refuses");
    assert!(error.contains("servers"), "{error}");
    let cfg = redis_sink_config(
        &rec,
        &serde_json::json!({"servers": "h:6380", "password": "pw", "database": 2}),
    )
    .expect("a full redis config builds");
    assert_eq!(cfg.endpoint, "redis://:pw@h:6380/2");
    match &cfg.command {
        broker_connectors::redis::RedisCommandKind::Raw { argv_templates } => {
            assert_eq!(argv_templates.len(), 4);
            assert_eq!(argv_templates[0], "HSET");
        }
        other => panic!("the action builds a raw command, got {other:?}"),
    }
    let sink = build_redis_sink(
        &rec,
        &serde_json::json!({"servers": "h:6379"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full redis pair builds");
    assert_eq!(sink.kind(), "redis");
}

#[test]
fn mqtt_bridge_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "mqtt_bridge",
        "mqtt_bridge:up",
        serde_json::json!({"topic": "remote/${topic}", "qos": 1, "retain": true}),
    );
    let error = build_mqtt_bridge_sink(
        &rec,
        &serde_json::json!({}),
        &broker_config::SsrfConf::default(),
    )
    .err()
    .expect("a missing server refuses");
    assert!(error.contains("server"), "{error}");
    let cfg = mqtt_bridge_sink_config(
        &rec,
        &serde_json::json!({"server": "h:1883", "proto_ver": "v5"}),
    )
    .expect("a full bridge config builds");
    assert_eq!(cfg.broker_address, "h:1883");
    assert_eq!(cfg.topic_template.as_deref(), Some("remote/${topic}"));
    assert_eq!(cfg.qos_override, Some(1));
    assert_eq!(cfg.retain_override, Some(true));
    assert_eq!(cfg.protocol, broker_connectors::MqttBridgeProtocol::V50);
    assert_eq!(cfg.max_batch_size, Some(1));
    let sink = build_mqtt_bridge_sink(
        &rec,
        &serde_json::json!({"server": "h:1883"}),
        &broker_config::SsrfConf::default(),
    )
    .expect("a full bridge pair builds");
    assert_eq!(sink.kind(), "mqtt_bridge");
}

#[test]
fn pulsar_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "pulsar",
        "pulsar:up",
        serde_json::json!({"pulsar_topic": "events", "message": {"key": "${client_id}"}}),
    );
    let error = build_pulsar_sink(&rec, &serde_json::json!({}))
        .err()
        .expect("a missing service URL refuses");
    assert!(error.contains("servers"), "{error}");
    let error = build_pulsar_sink(&rec, &serde_json::json!({"servers": "http://h:8080"}))
        .err()
        .expect("an admin URL refuses");
    assert!(error.contains("pulsar://"), "{error}");

    // Accept a token auth object.
    let cfg = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": "my-jwt-token"}
        }),
    )
    .expect("token auth object builds");
    assert!(matches!(
        cfg.auth,
        broker_connectors_enterprise::pulsar::PulsarAuth::Token { .. }
    ));

    // Refuse a bare "token" string.
    let error = build_pulsar_sink(
        &rec,
        &serde_json::json!({"servers": "pulsar://h:6650", "authentication": "token"}),
    )
    .err()
    .expect("a bare string token auth refuses");
    assert!(error.contains("authentication"), "{error}");

    // Refuse basic authentication.
    let error = build_pulsar_sink(
        &rec,
        &serde_json::json!({"servers": "pulsar://h:6650", "authentication": {"type": "basic"}}),
    )
    .err()
    .expect("basic auth refuses");
    assert!(error.contains("authentication"), "{error}");

    let cfg = pulsar_sink_config(
        &rec,
        &serde_json::json!({"servers": "pulsar://h:6650", "tenant": "t", "namespace": "n"}),
    )
    .expect("a full pulsar config builds");
    assert_eq!(cfg.service_url, "pulsar://h:6650");
    assert_eq!(cfg.tenant, "t");
    assert_eq!(cfg.topic, "events");
    assert_eq!(cfg.batch_size, Some(1));
    assert_eq!(cfg.max_retries, Some(3));
    let sink = build_pulsar_sink(&rec, &serde_json::json!({"servers": "pulsar://h:6650"}))
        .expect("a full pulsar pair builds");
    assert_eq!(sink.kind(), "pulsar");
}

#[test]
fn pulsar_sink_token_auth_file_env_secret_refs() {
    let rec = mv02b_record(
        "act",
        "pulsar",
        "pulsar:up",
        serde_json::json!({"pulsar_topic": "events"}),
    );

    // Keep raw file: reference intact after validation (no double resolution).
    let dir = std::env::temp_dir().join(format!("pulsar-token-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("token.txt");
    std::fs::write(&path, "env:UNSET_NOT_DOUBLE_RESOLVED\r\n").unwrap();
    let file_ref = format!("file:{}", path.display());

    let cfg = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": file_ref}
        }),
    )
    .expect("file: secret ref builds");
    assert!(
        matches!(cfg.auth, broker_connectors_enterprise::pulsar::PulsarAuth::Token { ref token } if token == &file_ref),
        "raw file: reference must stay intact, got {:?}",
        cfg.auth
    );
    std::fs::remove_dir_all(&dir).ok();

    // Keep raw env: reference intact after validation and keep trailing LF verbatim.
    std::env::set_var("PULSAR_TEST_TOKEN_ENV", "env-token-value\n");
    let cfg = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": "env:PULSAR_TEST_TOKEN_ENV"}
        }),
    )
    .expect("env: secret ref builds");
    assert!(
        matches!(cfg.auth, broker_connectors_enterprise::pulsar::PulsarAuth::Token { ref token } if token == "env:PULSAR_TEST_TOKEN_ENV"),
        "raw env: reference must stay intact, got {:?}",
        cfg.auth
    );
    std::env::remove_var("PULSAR_TEST_TOKEN_ENV");

    // Keep trailing CR/LF verbatim on plain tokens.
    let cfg = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": "plain-token\n"}
        }),
    )
    .expect("plain token with trailing LF builds");
    assert!(
        matches!(cfg.auth, broker_connectors_enterprise::pulsar::PulsarAuth::Token { ref token } if token == "plain-token\n"),
        "plain token must stay verbatim, got {:?}",
        cfg.auth
    );
}

#[test]
fn pulsar_sink_token_auth_fail_closed() {
    let rec = mv02b_record(
        "act",
        "pulsar",
        "pulsar:up",
        serde_json::json!({"pulsar_topic": "events"}),
    );

    let error = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": "file:/definitely/not/here"}
        }),
    )
    .expect_err("missing file: ref fails closed");
    assert!(error.contains("file:"), "{error}");

    let dir = std::env::temp_dir().join(format!("pulsar-token-fail-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let error = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": format!("file:{}", dir.display())}
        }),
    )
    .expect_err("directory file: ref fails closed");
    assert!(error.contains("file:"), "{error}");

    let bad_utf8 = dir.join("bad.bin");
    std::fs::write(&bad_utf8, [0xFF, 0xFE, 0xFD]).unwrap();
    let error = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": format!("file:{}", bad_utf8.display())}
        }),
    )
    .expect_err("non-UTF-8 file: ref fails closed");
    assert!(error.contains("UTF-8"), "{error}");

    let empty_file = dir.join("empty.txt");
    std::fs::write(&empty_file, "  \r\n").unwrap();
    let error = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": format!("file:{}", empty_file.display())}
        }),
    )
    .expect_err("whitespace file: ref fails closed");
    assert!(error.contains("empty"), "{error}");
    std::fs::remove_dir_all(&dir).ok();

    let error = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": "env:PULSAR_DEFINITELY_UNSET_VAR_9F3A"}
        }),
    )
    .expect_err("missing env: ref fails closed");
    assert!(
        error.contains("PULSAR_DEFINITELY_UNSET_VAR_9F3A"),
        "{error}"
    );

    std::env::set_var("PULSAR_TEST_TOKEN_ENV_EMPTY", "  \t\n");
    let error = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token", "token": "env:PULSAR_TEST_TOKEN_ENV_EMPTY"}
        }),
    )
    .expect_err("whitespace env: ref fails closed");
    std::env::remove_var("PULSAR_TEST_TOKEN_ENV_EMPTY");
    assert!(error.contains("empty"), "{error}");

    for auth in [
        serde_json::json!({"type": "token", "token": ""}),
        serde_json::json!({"type": "token", "token": "   "}),
    ] {
        let error = pulsar_sink_config(
            &rec,
            &serde_json::json!({"servers": "pulsar://h:6650", "authentication": auth}),
        )
        .expect_err("empty or whitespace token fails closed");
        assert!(error.contains("empty"), "{error}");
    }

    let error = pulsar_sink_config(
        &rec,
        &serde_json::json!({
            "servers": "pulsar://h:6650",
            "authentication": {"type": "token"}
        }),
    )
    .expect_err("missing token field fails closed");
    assert!(error.contains("token"), "{error}");
}

#[test]
fn rocketmq_sink_uses_the_connector_settings_and_refuses_the_missing_fields() {
    let rec = mv02b_record(
        "act",
        "rocketmq",
        "rocketmq:up",
        serde_json::json!({"tag": "t", "key": "${client_id}"}),
    );
    let error = build_rocketmq_sink(&rec, &serde_json::json!({}))
        .err()
        .expect("a missing server refuses");
    assert!(error.contains("servers"), "{error}");
    let error = build_rocketmq_sink(
        &rec,
        &serde_json::json!({"servers": "h:9876", "access_key": "k"}),
    )
    .err()
    .expect("a half ACL pair refuses");
    assert!(error.contains("secret_key"), "{error}");
    let cfg = rocketmq_sink_config(
        &rec,
        &serde_json::json!({"servers": "h:9876", "access_key": "k", "secret_key": "s"}),
    )
    .expect("a full rocketmq config builds");
    assert_eq!(cfg.endpoints, vec!["h:9876".to_string()]);
    assert_eq!(cfg.topic, "TopicTest");
    assert_eq!(cfg.tag_template.as_deref(), Some("t"));
    let sink = build_rocketmq_sink(&rec, &serde_json::json!({"servers": "h:9876"}))
        .expect("a full rocketmq pair builds");
    assert_eq!(sink.kind(), "rocketmq");
}

#[tokio::test]
async fn mv03c_canonical_maps_every_alias() {
    assert_eq!(canonical_action_kind("opcua"), "opc_ua");
    assert_eq!(canonical_action_kind("sparkplug"), "sparkplug_b");
    assert_eq!(canonical_action_kind("spb"), "sparkplug_b");
    assert_eq!(canonical_action_kind("rest"), "http");
    assert_eq!(canonical_action_kind("http"), "http");
}

#[tokio::test]
async fn mv03c_owned_kind_covers_device_and_http() {
    assert!(action_owned_kind("http"));
    assert!(action_owned_kind("rest"));
    assert!(action_owned_kind("opc_ua"));
    assert!(action_owned_kind("opcua"));
    assert!(action_owned_kind("sparkplug_b"));
    assert!(action_owned_kind("sparkplug"));
    assert!(action_owned_kind("spb"));
}

#[tokio::test]
async fn mv03c_opc_ua_sink_uses_connector_and_action_fields() {
    let doc = serde_json::json!({"endpoint_url": "opc.tcp://127.0.0.1:4840"});
    let rec = record("act", "opc_ua", "opc_ua:up");
    let error = build_opc_ua_sink(&rec, &doc)
        .err()
        .expect("a missing node id refuses");
    assert!(error.contains("node_id"), "{error}");
    let mut full = record("act", "opc_ua", "opc_ua:up");
    full.parameters = serde_json::json!({"node_id": "ns=1;i=1001"});
    let sink = build_opc_ua_sink(&full, &doc).expect("a full pair builds");
    assert_eq!(sink.kind(), "opc_ua");
    let bad_doc = serde_json::json!({"server": "127.0.0.1:4840"});
    let error = build_opc_ua_sink(&full, &bad_doc)
        .err()
        .expect("a missing endpoint refuses");
    assert!(error.contains("endpoint_url"), "{error}");
}

#[tokio::test]
async fn mv03c_sparkplug_b_sink_uses_connector_and_action_fields() {
    let doc = serde_json::json!({"mqtt_url": "mqtt://127.0.0.1:1883"});
    let mut rec = record("act", "sparkplug_b", "sparkplug_b:up");
    rec.parameters = serde_json::json!({"topic_prefix": "spBv1.0/plant1"});
    let sink = build_sparkplug_b_sink(&rec, &doc).expect("a full pair builds");
    assert_eq!(sink.kind(), "sparkplug_b");
    let bare = record("act", "sparkplug_b", "sparkplug_b:up");
    let error = build_sparkplug_b_sink(&bare, &serde_json::json!({}))
        .err()
        .expect("a missing mqtt url refuses");
    assert!(error.contains("mqtt_url"), "{error}");
    let mut bad_prefix = record("act", "sparkplug_b", "sparkplug_b:up");
    bad_prefix.parameters = serde_json::json!({"topic_prefix": "spBv1.0/a/#/x"});
    let error = required_action_parameters(&bad_prefix).expect_err("a wildcard prefix refuses");
    assert!(error.contains("topic_prefix"), "{error}");
}

#[cfg(feature = "kafka")]
#[tokio::test]
async fn cx04_operator_http_api_kafka_sasl_tls_compression_and_partitions() {
    let (server, _state) = crate::tests::support::TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .put_auth(
            "/api/v1/rule_engine",
            serde_json::json!({"ssrf": {"enable": false}}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "disable ssrf for synthetic fqdn: {body}");

    // Half-configured SASL (mechanism without username/password) -> HTTP 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "kafka",
                "name": "cx04-half-sasl",
                "bootstrap_hosts": "kafka.corp:9092",
                "authentication": {"mechanism": "scram_sha_256"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "half-configured SASL must 400: {body}");

    // Half-configured mTLS (certfile without keyfile) -> HTTP 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "kafka",
                "name": "cx04-half-mtls",
                "bootstrap_hosts": "kafka.corp:9092",
                "ssl": {"enable": true, "certfile": "/etc/ssl/client.pem"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "half-configured mTLS must 400: {body}");

    // Valid SASL + TLS/mTLS connector -> HTTP 201.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "kafka",
                "name": "cx04-kafka-sec",
                "bootstrap_hosts": "kafka.corp:9093",
                "authentication": {
                    "mechanism": "scram_sha_256",
                    "username": "alice",
                    "password": "secret"
                },
                "ssl": {
                    "enable": true,
                    "cacertfile": "/etc/ssl/ca.pem",
                    "certfile": "/etc/ssl/client.pem",
                    "keyfile": "/etc/ssl/client.key",
                    "verify": true
                }
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "valid SASL+TLS kafka connector must 201: {body}"
    );

    // Reject partitions: 0 -> HTTP 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "kafka",
                "name": "cx04-bad-part",
                "connector": "cx04-kafka-sec",
                "parameters": {"topic": "events", "partitions": 0}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "partitions: 0 must 400: {body}");

    // Reject unknown compression -> HTTP 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "kafka",
                "name": "cx04-bad-comp",
                "connector": "cx04-kafka-sec",
                "parameters": {"topic": "events", "compression": "brotli"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "unknown compression must 400: {body}");

    // Valid action with compression=snappy and default partitions (None) -> HTTP 201.
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "kafka",
                "name": "cx04-good-act",
                "connector": "cx04-kafka-sec",
                "parameters": {
                    "topic": "events",
                    "compression": "snappy",
                    "partition_strategy": "key_dispatch"
                }
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "valid kafka action with snappy must 201: {body}"
    );
}

#[cfg(feature = "confluent")]
#[tokio::test]
async fn cx04_operator_http_api_confluent_compression_and_partitions() {
    let (server, _state) = crate::tests::support::TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .put_auth(
            "/api/v1/rule_engine",
            serde_json::json!({"ssrf": {"enable": false}}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "disable ssrf for synthetic fqdn: {body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "confluent",
                "name": "cx04-cf-conn",
                "bootstrap_hosts": "pkc-test.confluent.cloud:9092",
                "api_key": "cf-key",
                "api_secret": "cf-secret"
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "valid confluent connector must 201: {body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "confluent",
                "name": "cx04-cf-bad-part",
                "connector": "cx04-cf-conn",
                "parameters": {"topic": "events", "partitions": 0}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "confluent partitions: 0 must 400: {body}");

    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "confluent",
                "name": "cx04-cf-bad-comp",
                "connector": "cx04-cf-conn",
                "parameters": {"topic": "events", "compression": "bzip2"}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "confluent unknown compression must 400: {body}"
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "confluent",
                "name": "cx04-cf-good",
                "connector": "cx04-cf-conn",
                "parameters": {"topic": "events", "compression": "zstd"}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "valid confluent action with zstd must 201: {body}"
    );
}

#[test]
fn cx05_redis_tls_and_password_escaping() {
    let rec = mv02b_record(
        "act",
        "redis",
        "redis:up",
        serde_json::json!({"command_template": ["SET", "k:${topic}", "${payload}"]}),
    );

    // ssl.enable: true selects rediss://
    let cfg = redis_sink_config(
        &rec,
        &serde_json::json!({"servers": "cache.internal:6379", "ssl": {"enable": true}}),
    )
    .expect("ssl.enable=true must build rediss:// endpoint");
    assert!(
        cfg.endpoint.starts_with("rediss://cache.internal:6379/"),
        "expected rediss://, got {}",
        cfg.endpoint
    );

    // Conflicting scheme + ssl.enable fails closed.
    assert!(redis_sink_config(
        &rec,
        &serde_json::json!({"servers": "redis://cache.internal:6379", "ssl": {"enable": true}}),
    )
    .is_err());
    assert!(redis_sink_config(
        &rec,
        &serde_json::json!({"servers": "rediss://cache.internal:6379", "ssl": {"enable": false}}),
    )
    .is_err());

    // Unsupported custom PEM fields fail closed.
    for field in ["cacertfile", "certfile", "keyfile"] {
        assert!(
            redis_sink_config(
                &rec,
                &serde_json::json!({"servers": "rediss://cache.internal:6379", "ssl": {"enable": true, field: "/etc/ssl/test.pem"}}),
            )
            .is_err(),
            "custom ssl.{field} must fail closed"
        );
    }

    // Comma-separated multi-server string fails closed.
    assert!(
        redis_sink_config(&rec, &serde_json::json!({"servers": "h1:6379,h2:6379"})).is_err(),
        "multi-server string must fail closed"
    );

    // Passwords and usernames containing @:/#?% round-trip intact.
    let doc = serde_json::json!({
        "servers": "cache.internal:6379",
        "username": "u@:/#?%n",
        "password": "p@:/#?%w",
        "ssl": {"enable": true}
    });
    let cfg = redis_sink_config(&rec, &doc).expect("special chars in credentials must encode");
    let parsed = reqwest::Url::parse(&cfg.endpoint).expect("encoded redis URL must parse");
    assert_eq!(parsed.scheme(), "rediss");
    assert_eq!(parsed.username(), "u%40%3A%2F%23%3F%25n");
    assert_eq!(parsed.password(), Some("p%40%3A%2F%23%3F%25w"));
    let sink = build_redis_sink(&rec, &doc, &broker_config::SsrfConf::default())
        .expect("build_redis_sink with encoded creds succeeds");
    assert_eq!(sink.kind(), "redis");
}

#[tokio::test]
async fn cx05_operator_http_api_redis_tls_and_multi_server() {
    let (server, _state) = crate::tests::support::TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .put_auth(
            "/api/v1/rule_engine",
            serde_json::json!({"ssrf": {"enable": false}}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "disable ssrf for synthetic fqdn: {body}");

    // Valid ssl.enable: true -> 201.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "redis",
                "name": "cx05-redis-tls",
                "servers": "redis.corp:6379",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201, "valid redis ssl.enable=true must 201: {body}");

    // Conflicting redis:// + ssl.enable: true -> 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "redis",
                "name": "cx05-redis-conflict",
                "servers": "redis://redis.corp:6379",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "conflicting redis:// + ssl.enable=true must 400: {body}"
    );

    // Conflicting rediss:// + ssl.enable: false -> 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "redis",
                "name": "cx05-rediss-conflict",
                "servers": "rediss://redis.corp:6379",
                "ssl": {"enable": false}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "conflicting rediss:// + ssl.enable=false must 400: {body}"
    );

    // Custom PEM field -> 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "redis",
                "name": "cx05-redis-pem",
                "servers": "rediss://redis.corp:6379",
                "ssl": {"enable": true, "cacertfile": "/etc/ssl/ca.pem"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "custom ssl.cacertfile must 400: {body}");

    // Multi-server string -> 400.
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "redis",
                "name": "cx05-redis-multi",
                "servers": "h1:6379,h2:6379"
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "multi-server redis must 400: {body}");
}

#[tokio::test]
async fn cx06_operator_http_api_mqtt_tls_connectors_actions_and_sources() {
    let (server, _state) = crate::tests::support::TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server
        .put_auth(
            "/api/v1/rule_engine",
            serde_json::json!({"ssrf": {"enable": false}}),
            &token,
        )
        .await;
    assert_eq!(status, 200, "disable ssrf for synthetic fqdn: {body}");

    let tmp_ca = std::env::temp_dir().join(format!("cx06-api-ca-{}.pem", std::process::id()));
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_pem = ca_params.self_signed(&ca_key).unwrap().pem();
    std::fs::write(&tmp_ca, ca_pem).unwrap();
    let ca_ref = format!("file:{}", tmp_ca.display());

    // 1. Valid mqtts:// + ssl on mqtt_bridge -> 201
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "mqtt_bridge",
                "name": "cx06-mb-tls",
                "server": "mqtts://broker.corp:8883",
                "ssl": {
                    "enable": true,
                    "verify": "verify_peer",
                    "cacertfile": ca_ref
                }
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "valid mqtt_bridge mqtts + ssl must 201: {body}"
    );

    // 2. Valid mqtts:// + ssl on sparkplug_b -> 201
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "sparkplug_b",
                "name": "cx06-spb-tls",
                "mqtt_url": "mqtts://spb.corp:8883",
                "ssl": {
                    "enable": true,
                    "verify": "verify_none"
                }
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "valid sparkplug_b mqtts + ssl must 201: {body}"
    );

    // 3. Conflicting mqtt:// + ssl.enable: true -> 400 BAD_REQUEST
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "mqtt_bridge",
                "name": "cx06-mb-conflict1",
                "server": "mqtt://broker.corp:1883",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "mqtt:// + ssl.enable=true must 400: {body}");
    assert_eq!(body["code"], "BAD_REQUEST");

    // 4. Conflicting mqtts:// + ssl.enable: false -> 400 BAD_REQUEST
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "mqtt_bridge",
                "name": "cx06-mb-conflict2",
                "server": "mqtts://broker.corp:8883",
                "ssl": {"enable": false}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "mqtts:// + ssl.enable=false must 400: {body}");
    assert_eq!(body["code"], "BAD_REQUEST");

    // 5. Half-configured mTLS (certfile without keyfile) -> 400 BAD_REQUEST
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "mqtt_bridge",
                "name": "cx06-mb-half-mtls",
                "server": "mqtts://broker.corp:8883",
                "ssl": {"enable": true, "certfile": "/etc/ssl/client.pem"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "half-configured mTLS must 400: {body}");
    assert_eq!(body["code"], "BAD_REQUEST");

    // 6. Conflicting mqtt:// + ssl.enable: true on sparkplug_b -> 400 BAD_REQUEST
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "sparkplug_b",
                "name": "cx06-spb-conflict",
                "mqtt_url": "mqtt://spb.corp:1883",
                "ssl": {"enable": true}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "sparkplug_b mqtt:// + ssl.enable=true must 400: {body}"
    );
    assert_eq!(body["code"], "BAD_REQUEST");

    // 7. Missing file: secret ref -> 400 BAD_REQUEST
    let (status, body) = server
        .post_auth(
            "/api/v1/connectors",
            serde_json::json!({
                "type": "mqtt_bridge",
                "name": "cx06-mb-bad-secret",
                "server": "mqtts://broker.corp:8883",
                "ssl": {"enable": true, "cacertfile": "file:/nonexistent/cx06_ca.pem"}
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400, "missing file: secret ref must 400: {body}");
    assert_eq!(body["code"], "BAD_REQUEST");

    // 8. POST /api/v1/actions for mqtt_bridge and sparkplug_b with mqtts:// connectors -> 201
    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "mqtt_bridge",
                "name": "cx06-act-mb",
                "connector": "mqtt_bridge:cx06-mb-tls",
                "parameters": {"topic": "fwd/${topic}", "qos": 1}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "mqtt_bridge action with mqtts connector must 201: {body}"
    );

    let (status, body) = server
        .post_auth(
            "/api/v1/actions",
            serde_json::json!({
                "type": "sparkplug_b",
                "name": "cx06-act-spb",
                "connector": "sparkplug_b:cx06-spb-tls",
                "parameters": {"topic_prefix": "spBv1.0/plant1"}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "sparkplug_b action with mqtts connector must 201: {body}"
    );

    // 9. POST /api/v1/sources for mqtt with mqtts:// connector -> 201
    let (status, body) = server
        .post_auth(
            "/api/v1/sources",
            serde_json::json!({
                "type": "mqtt",
                "name": "cx06-src-tls",
                "connector": "mqtt_bridge:cx06-mb-tls",
                "parameters": {"topic": "sensors/#", "qos": 1}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 201,
        "mqtt source with mqtts connector must 201: {body}"
    );

    // 10. POST /api/v1/sources with half-configured mTLS -> 400 BAD_REQUEST
    let (status, body) = server
        .post_auth(
            "/api/v1/sources",
            serde_json::json!({
                "type": "mqtt",
                "name": "cx06-src-bad-mtls",
                "connector": "mqtt_bridge:cx06-mb-tls",
                "ssl": {"enable": true, "certfile": "/etc/ssl/client.pem"},
                "parameters": {"topic": "sensors/#", "qos": 1}
            }),
            &token,
        )
        .await;
    assert_eq!(
        status, 400,
        "mqtt source with half-configured mTLS must 400: {body}"
    );
    assert_eq!(body["code"], "BAD_REQUEST");

    let _ = std::fs::remove_file(&tmp_ca);
}

#[cfg(feature = "rabbitmq")]
#[test]
fn cn10_rabbitmq_accepts_separate_and_combined_port() {
    let rec = mv02d_record(
        "rmq-act",
        "rabbitmq",
        "rabbitmq:rmq1",
        serde_json::json!({"routing_key": "telemetry"}),
    );
    let separate = serde_json::json!({
        "server": "127.0.0.1",
        "port": 15672,
        "username": "u",
        "password": "p",
        "virtual_host": "/"
    });
    let cfg = rabbitmq_sink_config(&rec, &separate).expect("separate server + port succeeds");
    assert!(
        cfg.endpoint.contains("@127.0.0.1:15672/"),
        "{}",
        cfg.endpoint
    );

    let combined = serde_json::json!({
        "server": "127.0.0.1:15672",
        "port": 15672,
        "username": "u",
        "password": "p",
        "virtual_host": "/"
    });
    let cfg = rabbitmq_sink_config(&rec, &combined).expect("combined server:port + port succeeds");
    assert!(
        cfg.endpoint.contains("@127.0.0.1:15672/"),
        "{}",
        cfg.endpoint
    );
    assert!(!cfg.endpoint.contains("15672:15672"), "{}", cfg.endpoint);

    let bad_port = serde_json::json!({
        "server": "127.0.0.1",
        "port": 0,
        "username": "u",
        "password": "p"
    });
    let err = rabbitmq_sink_config(&rec, &bad_port).expect_err("port 0 must fail");
    assert!(err.contains("port"), "{err}");
}

#[test]
fn cn02_kafka_accepts_templated_message_value() {
    let ok = mv02d_record(
        "kafka-tpl",
        "kafka",
        "kafka:k1",
        serde_json::json!({
            "topic": "events",
            "message": {
                "key": "${clientid}",
                "value": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#
            }
        }),
    );
    required_action_parameters(&ok).expect("templated kafka message.value should pass");

    let bad = mv02d_record(
        "kafka-tpl-bad",
        "kafka",
        "kafka:k1",
        serde_json::json!({
            "topic": "events",
            "message": {
                "value": "bad-${clientid"
            }
        }),
    );
    let err = required_action_parameters(&bad).expect_err("unclosed template must fail");
    assert!(err.contains("message.value"), "{err}");
    assert!(err.contains("unclosed"), "{err}");

    let non_string = mv02d_record(
        "kafka-tpl-num",
        "kafka",
        "kafka:k1",
        serde_json::json!({
            "topic": "events",
            "message": {
                "value": 123
            }
        }),
    );
    let err =
        required_action_parameters(&non_string).expect_err("non-string message.value must fail");
    assert!(err.contains("must be a string"), "{err}");
}
