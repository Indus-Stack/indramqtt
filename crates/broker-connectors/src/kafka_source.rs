//! Apache Kafka consumer ingress source.
//!
//! One task polls configured Kafka topics through a bounded internal
//! dispatch channel and delivers each record to the local broker ingress.
//! Polling pauses when the channel is full so memory stays bounded and
//! uncommitted offsets remain safe. Offsets commit only after local
//! ingress accepts each record.

use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
#[cfg(feature = "kafka")]
use tokio::sync::mpsc;
use tokio::sync::watch;

/// Maximum number of in-flight records buffered between the Kafka poll
/// loop and local MQTT delivery.
/// Reason: bounds per-source memory under backpressure without dropping
/// uncommitted Kafka records (PV-06 requirement).
pub const MAX_KAFKA_INFLIGHT: usize = 1024;

/// Initial delay before retrying a failed Kafka consumer connection.
/// Reason: matches `MQTT_SOURCE_RETRY` so a downed broker does not spin.
pub const DEFAULT_KAFKA_SOURCE_RETRY: Duration = Duration::from_secs(1);

/// Maximum backoff delay between consecutive consumer retries.
/// Reason: bounds exponential backoff while keeping recovery responsive.
pub const KAFKA_SOURCE_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Default Kafka consumer session timeout in milliseconds.
/// Reason: matches the 30 s single-broker restart window used by the sink.
pub const DEFAULT_KAFKA_SESSION_TIMEOUT_MS: u64 = 30_000;

/// Default periodic offset commit interval.
/// Reason: matches the 5 s consumer group commit interval default.
pub const DEFAULT_OFFSET_COMMIT_INTERVAL: Duration = Duration::from_secs(5);

/// Default maximum fetch wait time in milliseconds.
/// Reason: matches the 1 s consumer fetch wait default.
pub const DEFAULT_MAX_WAIT_TIME_MS: u64 = 1_000;

/// Default maximum bytes fetched per partition per request (1 MiB).
/// Reason: bounds single-partition fetch memory per poll cycle.
pub const DEFAULT_MAX_BATCH_BYTES: usize = 1_048_576;

/// Default probe timeout for Kafka metadata and partition checks.
/// Reason: matches `SOURCE_PROBE_TIMEOUT` (5 s) on the management plane.
pub const KAFKA_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Encoding applied to Kafka record keys or values when forwarding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KafkaEncodingMode {
    #[default]
    None,
    Base64,
}

/// Initial offset policy when no committed offset exists for a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KafkaOffsetResetPolicy {
    #[default]
    Latest,
    Earliest,
}

impl KafkaOffsetResetPolicy {
    /// Returns the librdkafka `auto.offset.reset` setting string.
    pub fn as_rdkafka_str(self) -> &'static str {
        match self {
            Self::Latest => "latest",
            Self::Earliest => "earliest",
        }
    }
}

/// Authentication configuration for the Kafka consumer connector.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum KafkaSourceAuth {
    #[default]
    None,
    Sasl {
        mechanism: String,
        username: String,
        password: String,
    },
}

/// Configuration for one Kafka consumer ingress source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSourceConfig {
    pub source_id: String,
    pub bootstrap_servers: String,
    pub topic: String,
    pub mqtt_topic: String,
    pub group_id: String,
    pub qos: u8,
    pub key_encoding_mode: KafkaEncodingMode,
    pub value_encoding_mode: KafkaEncodingMode,
    pub offset_reset_policy: KafkaOffsetResetPolicy,
    pub offset_commit_interval: Duration,
    pub max_wait_time_ms: u64,
    pub max_batch_bytes: usize,
    pub max_inflight: usize,
    pub auth: KafkaSourceAuth,
    pub tls_enable: bool,
    pub retry_delay: Duration,
    pub connection_timeout: Option<Duration>,
}

impl KafkaSourceConfig {
    /// Returns true if all configuration fields match.
    pub fn same_config(&self, other: &Self) -> bool {
        self == other
    }
}

/// One decoded Kafka record ready for local MQTT delivery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSourceMessage {
    pub mqtt_topic: String,
    pub payload: Bytes,
    pub qos: u8,
    pub key: Option<String>,
    pub headers: Vec<(String, String)>,
    pub kafka_topic: String,
    pub partition: i32,
    pub offset: i64,
}

/// Lifecycle and record events emitted by the Kafka consumer runner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KafkaSourceEvent {
    Connected,
    Message(KafkaSourceMessage),
    Disconnected(String),
}

/// Receiver of Kafka source events and messages.
#[async_trait]
pub trait KafkaSourceHandler: Send + Sync {
    async fn on_event(&self, event: KafkaSourceEvent);

    /// Deliver one message and return `true` when local ingress accepts
    /// it so the consumer can commit its Kafka offset.
    async fn on_message(&self, message: KafkaSourceMessage) -> bool {
        self.on_event(KafkaSourceEvent::Message(message)).await;
        true
    }
}

/// Generate a deterministic consumer group ID from a source name.
pub fn default_kafka_group_id(source_name: &str) -> String {
    format!("indramqtt-{source_name}")
}

/// Encode raw Kafka key or value bytes using the selected mode.
pub fn encode_kafka_bytes(raw: &[u8], mode: KafkaEncodingMode) -> String {
    match mode {
        KafkaEncodingMode::None => String::from_utf8_lossy(raw).into_owned(),
        KafkaEncodingMode::Base64 => base64::engine::general_purpose::STANDARD.encode(raw),
    }
}

/// Render an MQTT target topic template using Kafka record fields.
///
/// Supports `${topic}`, `${key}`, `${partition}`, `${offset}`,
/// `${headers.<name>}`, and `${payload.<field>}`.
pub fn render_mqtt_topic_template(
    template: &str,
    kafka_topic: &str,
    key: Option<&str>,
    partition: i32,
    offset: i64,
    headers: &[(String, String)],
    payload: &[u8],
) -> String {
    let mut out = template
        .replace("${topic}", kafka_topic)
        .replace("${key}", key.unwrap_or(""))
        .replace("${partition}", &partition.to_string())
        .replace("${offset}", &offset.to_string());

    for (h_key, h_val) in headers {
        let placeholder = format!("${{headers.{h_key}}}");
        if out.contains(&placeholder) {
            out = out.replace(&placeholder, h_val);
        }
    }

    if out.contains("${payload.") {
        if let Ok(serde_json::Value::Object(map)) =
            serde_json::from_slice::<serde_json::Value>(payload)
        {
            for (field, val) in map {
                let placeholder = format!("${{payload.{field}}}");
                if out.contains(&placeholder) {
                    let replacement = match val {
                        serde_json::Value::String(s) => s,
                        other => other.to_string(),
                    };
                    out = out.replace(&placeholder, &replacement);
                }
            }
        }
    }
    out
}

#[cfg(feature = "kafka")]
fn apply_kafka_auth_and_tls(
    client: &mut rdkafka::config::ClientConfig,
    auth: &KafkaSourceAuth,
    tls_enable: bool,
) {
    match (auth, tls_enable) {
        (KafkaSourceAuth::None, false) => {}
        (KafkaSourceAuth::None, true) => {
            client.set("security.protocol", "ssl");
        }
        (
            KafkaSourceAuth::Sasl {
                mechanism,
                username,
                password,
            },
            tls,
        ) => {
            let protocol = if tls { "sasl_ssl" } else { "sasl_plaintext" };
            let mech = match mechanism.to_ascii_lowercase().as_str() {
                "scram_sha_256" | "scram-sha-256" => "SCRAM-SHA-256",
                "scram_sha_512" | "scram-sha-512" => "SCRAM-SHA-512",
                _ => "PLAIN",
            };
            client
                .set("security.protocol", protocol)
                .set("sasl.mechanism", mech)
                .set("sasl.username", username.clone())
                .set("sasl.password", password.clone());
        }
    }
}

#[cfg(feature = "kafka")]
fn build_consumer_client_config(config: &KafkaSourceConfig) -> rdkafka::config::ClientConfig {
    let mut client = rdkafka::config::ClientConfig::new();
    client
        .set("bootstrap.servers", config.bootstrap_servers.clone())
        .set("group.id", config.group_id.clone())
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set(
            "auto.offset.reset",
            config.offset_reset_policy.as_rdkafka_str(),
        )
        .set(
            "session.timeout.ms",
            DEFAULT_KAFKA_SESSION_TIMEOUT_MS.to_string(),
        )
        .set("fetch.wait.max.ms", config.max_wait_time_ms.to_string())
        .set(
            "max.partition.fetch.bytes",
            config.max_batch_bytes.to_string(),
        );
    apply_kafka_auth_and_tls(&mut client, &config.auth, config.tls_enable);
    client
}

/// Probe Kafka broker connectivity and credentials for a connector.
#[cfg(feature = "kafka")]
pub async fn probe_kafka_connector(
    bootstrap_servers: &str,
    auth: &KafkaSourceAuth,
    tls_enable: bool,
    timeout: Duration,
) -> std::result::Result<(), String> {
    use rdkafka::consumer::{BaseConsumer, Consumer};

    let mut client = rdkafka::config::ClientConfig::new();
    client
        .set("bootstrap.servers", bootstrap_servers.to_string())
        .set("group.id", "indramqtt-connector-probe")
        .set(
            "socket.timeout.ms",
            timeout.as_millis().max(1000).to_string(),
        );
    apply_kafka_auth_and_tls(&mut client, auth, tls_enable);

    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = client
            .create()
            .map_err(|err| format!("kafka probe init failed: {err}"))?;
        consumer
            .fetch_metadata(None, timeout)
            .map(|_| ())
            .map_err(|err| format!("kafka probe metadata failed: {err}"))
    })
    .await
    .map_err(|err| format!("kafka probe task failed: {err}"))?
}

/// Probe Kafka broker connectivity when the `kafka` feature is disabled.
#[cfg(not(feature = "kafka"))]
pub async fn probe_kafka_connector(
    _bootstrap_servers: &str,
    _auth: &KafkaSourceAuth,
    _tls_enable: bool,
    _timeout: Duration,
) -> std::result::Result<(), String> {
    Err("kafka feature is not enabled in this build".to_string())
}

/// Probe partition 0 leader reachability for a `kafka_consumer` source.
#[cfg(feature = "kafka")]
pub async fn probe_kafka_source_partition0(
    bootstrap_servers: &str,
    topic: &str,
    auth: &KafkaSourceAuth,
    tls_enable: bool,
    timeout: Duration,
) -> std::result::Result<(), String> {
    use rdkafka::consumer::{BaseConsumer, Consumer};

    let mut client = rdkafka::config::ClientConfig::new();
    client
        .set("bootstrap.servers", bootstrap_servers.to_string())
        .set("group.id", "indramqtt-source-probe")
        .set(
            "socket.timeout.ms",
            timeout.as_millis().max(1000).to_string(),
        );
    apply_kafka_auth_and_tls(&mut client, auth, tls_enable);

    let topic_owned = topic.to_string();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = client.create().map_err(|err| {
            format!("Failed to connect partition 0; topic={topic_owned}; error={err}")
        })?;
        let metadata = consumer
            .fetch_metadata(Some(&topic_owned), timeout)
            .map_err(|err| {
                format!("Failed to connect partition 0; topic={topic_owned}; error={err}")
            })?;
        let topic_meta = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic_owned)
            .ok_or_else(|| {
                format!("Failed to connect partition 0; topic={topic_owned}; error=topic not found")
            })?;
        if let Some(err) = topic_meta.error() {
            return Err(format!(
                "Failed to connect partition 0; topic={topic_owned}; error={err:?}"
            ));
        }
        let part0 = topic_meta
            .partitions()
            .iter()
            .find(|p| p.id() == 0)
            .ok_or_else(|| {
                format!(
                    "Failed to connect partition 0; topic={topic_owned}; error=partition 0 missing"
                )
            })?;
        if let Some(err) = part0.error() {
            return Err(format!(
                "Failed to connect partition 0; topic={topic_owned}; error={err:?}"
            ));
        }
        if part0.leader() < 0 {
            return Err(format!(
                "Failed to connect partition 0; topic={topic_owned}; error=leader_not_available"
            ));
        }
        Ok(())
    })
    .await
    .map_err(|err| format!("Failed to connect partition 0; topic={topic}; error={err}"))?
}

/// Probe partition 0 when the `kafka` feature is disabled.
#[cfg(not(feature = "kafka"))]
pub async fn probe_kafka_source_partition0(
    _bootstrap_servers: &str,
    topic: &str,
    _auth: &KafkaSourceAuth,
    _tls_enable: bool,
    _timeout: Duration,
) -> std::result::Result<(), String> {
    Err(format!(
        "Failed to connect partition 0; topic={topic}; error=kafka feature is disabled"
    ))
}

/// Run the Kafka consumer source until stopped, retrying failures with
/// bounded exponential backoff.
pub async fn run_kafka_source(
    config: KafkaSourceConfig,
    handler: Arc<dyn KafkaSourceHandler>,
    mut stop: watch::Receiver<bool>,
) {
    let base_delay = config.retry_delay.max(Duration::from_millis(100));
    let mut backoff = base_delay;
    loop {
        if *stop.borrow_and_update() {
            return;
        }
        let result = run_once(&config, handler.as_ref(), stop.clone()).await;
        if *stop.borrow() {
            return;
        }
        match result {
            Ok(()) => {
                backoff = base_delay;
            }
            Err(reason) => {
                handler
                    .on_event(KafkaSourceEvent::Disconnected(reason))
                    .await;
            }
        }
        tokio::select! {
            _ = stop.changed() => {
                if *stop.borrow() {
                    return;
                }
            }
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(KAFKA_SOURCE_MAX_BACKOFF);
    }
}

#[cfg(not(feature = "kafka"))]
async fn run_once(
    _config: &KafkaSourceConfig,
    _handler: &dyn KafkaSourceHandler,
    _stop: watch::Receiver<bool>,
) -> std::result::Result<(), String> {
    Err("kafka feature is not enabled in this build".to_string())
}

#[cfg(feature = "kafka")]
async fn run_once(
    config: &KafkaSourceConfig,
    handler: &dyn KafkaSourceHandler,
    mut stop: watch::Receiver<bool>,
) -> std::result::Result<(), String> {
    use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
    use rdkafka::message::{Headers, Message};

    let client_cfg = build_consumer_client_config(config);
    let consumer: Arc<StreamConsumer> = Arc::new(
        client_cfg
            .create()
            .map_err(|err| format!("kafka consumer init failed: {err}"))?,
    );
    consumer
        .subscribe(&[config.topic.as_str()])
        .map_err(|err| format!("kafka subscribe failed: {err}"))?;

    let probe_timeout = config.connection_timeout.unwrap_or(KAFKA_PROBE_TIMEOUT);
    let topic_check = config.topic.clone();
    let meta_consumer = Arc::clone(&consumer);
    let meta_res = tokio::task::spawn_blocking(move || {
        meta_consumer.fetch_metadata(Some(&topic_check), probe_timeout)
    })
    .await
    .map_err(|err| format!("kafka metadata task failed: {err}"))?;
    match meta_res {
        Ok(meta) => {
            if let Some(t) = meta.topics().iter().find(|t| t.name() == config.topic) {
                if let Some(err) = t.error() {
                    return Err(format!("kafka topic error: {err:?}"));
                }
            }
        }
        Err(err) => {
            return Err(format!("kafka metadata check failed: {err}"));
        }
    }

    handler.on_event(KafkaSourceEvent::Connected).await;

    let inflight_cap = config.max_inflight.max(1);
    let (tx, mut rx) = mpsc::channel::<KafkaSourceMessage>(inflight_cap);

    let delivery_consumer = Arc::clone(&consumer);
    let commit_interval = config
        .offset_commit_interval
        .max(Duration::from_millis(100));

    // Poll loop: reserves a bounded channel permit BEFORE calling recv()
    // so full backpressure pauses Kafka polling without losing records.
    let poll_consumer = Arc::clone(&consumer);
    let poll_fut = async move {
        let res = loop {
            let permit = tokio::select! {
                _ = stop.changed() => {
                    if *stop.borrow() {
                        break Ok(());
                    }
                    continue;
                }
                res = tx.reserve() => {
                    match res {
                        Ok(p) => p,
                        Err(_) => break Err("internal dispatch channel closed".to_string()),
                    }
                }
            };

            let recv_res = tokio::select! {
                _ = stop.changed() => {
                    if *stop.borrow() {
                        drop(permit);
                        break Ok(());
                    }
                    continue;
                }
                msg = poll_consumer.recv() => msg,
            };

            match recv_res {
                Ok(borrowed) => {
                    let key_str = borrowed
                        .key()
                        .map(|k| encode_kafka_bytes(k, config.key_encoding_mode));
                    let payload_bytes = match borrowed.payload() {
                        Some(raw) => match config.value_encoding_mode {
                            KafkaEncodingMode::None => Bytes::copy_from_slice(raw),
                            KafkaEncodingMode::Base64 => {
                                Bytes::from(encode_kafka_bytes(raw, KafkaEncodingMode::Base64))
                            }
                        },
                        None => Bytes::new(),
                    };
                    let mut headers = Vec::new();
                    if let Some(hdrs) = borrowed.headers() {
                        for header in hdrs.iter() {
                            let val = header
                                .value
                                .map(|v| String::from_utf8_lossy(v).into_owned())
                                .unwrap_or_default();
                            headers.push((header.key.to_string(), val));
                        }
                    }
                    let mqtt_topic = render_mqtt_topic_template(
                        &config.mqtt_topic,
                        borrowed.topic(),
                        key_str.as_deref(),
                        borrowed.partition(),
                        borrowed.offset(),
                        &headers,
                        borrowed.payload().unwrap_or(&[]),
                    );
                    let item = KafkaSourceMessage {
                        mqtt_topic,
                        payload: payload_bytes,
                        qos: config.qos,
                        key: key_str,
                        headers,
                        kafka_topic: borrowed.topic().to_string(),
                        partition: borrowed.partition(),
                        offset: borrowed.offset(),
                    };
                    permit.send(item);
                }
                Err(err) => {
                    drop(permit);
                    break Err(format!("kafka consumer recv error: {err}"));
                }
            }
        };
        drop(tx);
        res
    };

    let deliver_fut = async {
        let mut last_commit = tokio::time::Instant::now();
        let mut uncommitted = false;
        while let Some(msg) = rx.recv().await {
            let kafka_topic = msg.kafka_topic.clone();
            let partition = msg.partition;
            let offset = msg.offset;
            if !handler.on_message(msg).await {
                // A later offset on this partition must never pass a failed
                // record. Recreate the consumer from its last committed
                // offset instead of continuing the delivery queue.
                return Err(format!(
                    "kafka delivery failed at {kafka_topic}[{partition}] offset {offset}"
                ));
            }
            delivery_consumer
                .store_offset(&kafka_topic, partition, offset)
                .map_err(|error| format!(
                    "kafka offset store failed at {kafka_topic}[{partition}] offset {offset}: {error}"
                ))?;
            uncommitted = true;
            if last_commit.elapsed() >= commit_interval {
                delivery_consumer
                    .commit_consumer_state(CommitMode::Async)
                    .map_err(|error| format!("kafka offset commit failed: {error}"))?;
                last_commit = tokio::time::Instant::now();
                uncommitted = false;
            }
        }
        if uncommitted {
            let c = Arc::clone(&delivery_consumer);
            tokio::task::spawn_blocking(move || c.commit_consumer_state(CommitMode::Sync))
                .await
                .map_err(|error| format!("kafka final commit task failed: {error}"))?
                .map_err(|error| format!("kafka final commit failed: {error}"))?;
        }
        Ok::<(), String>(())
    };

    tokio::pin!(poll_fut);
    tokio::pin!(deliver_fut);
    tokio::select! {
        poll_res = &mut poll_fut => {
            deliver_fut.await?;
            poll_res
        }
        delivery_res = &mut deliver_fut => delivery_res,
    }
}
