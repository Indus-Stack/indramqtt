//! Bounded RabbitMQ AMQP channel pool and BasicProperties mapping.

use super::rabbitmq::{endpoint_without_credentials, parse_endpoint, AmqpPublish, FieldValue};
use super::{ConnectorError, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};

pub use super::{DEFAULT_RABBITMQ_POOL_SIZE, MAX_RABBITMQ_POOL_SIZE};

/// Connect and channel handshake timeout.
/// Bounds the initial AMQP connection setup so a dead broker cannot block
/// a publish indefinitely.
const LAPIN_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Publisher-confirm wait timeout.
/// Bounds the wait for a broker confirm before a publish is treated as failed.
const LAPIN_CONFIRM_TIMEOUT: Duration = Duration::from_secs(10);

/// Validate RabbitMQ `pool_size` within `1..=64`.
pub fn validate_pool_size(pool_size: usize) -> Result<usize> {
    if pool_size == 0 || pool_size > MAX_RABBITMQ_POOL_SIZE {
        return Err(ConnectorError::Dispatch(format!(
            "rabbitmq pool_size must be between 1 and {MAX_RABBITMQ_POOL_SIZE}, got {pool_size}"
        )));
    }
    Ok(pool_size)
}

/// Supported AMQP BasicProperties keys accepted by `lapin_properties`.
/// Covers the 9 configurable BasicProperties fields (`type` aliases `kind`).
pub const RABBITMQ_PROPERTY_KEYS: &[&str] = &[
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

/// Validate every `(key, _)` entry in `properties_template`.
/// Rejects empty, whitespace-padded, and unsupported keys.
pub fn validate_properties_template(properties: &[(String, String)]) -> Result<()> {
    for (key, _) in properties {
        if key.is_empty() {
            return Err(ConnectorError::Dispatch(
                "rabbitmq properties_template key must not be empty".to_string(),
            ));
        }
        if !RABBITMQ_PROPERTY_KEYS.contains(&key.as_str()) {
            return Err(ConnectorError::Dispatch(format!(
                "rabbitmq properties_template has unsupported key {key:?}"
            )));
        }
    }
    Ok(())
}

/// Convert sink headers into a `lapin::types::FieldTable`.
pub fn lapin_field_table(headers: &[(String, FieldValue)]) -> lapin::types::FieldTable {
    let mut table = lapin::types::FieldTable::default();
    for (name, value) in headers {
        let amqp_value = match value {
            FieldValue::Str(text) => lapin::types::AMQPValue::LongString(text.clone().into()),
            FieldValue::Bool(flag) => lapin::types::AMQPValue::Boolean(*flag),
            FieldValue::I32(number) => lapin::types::AMQPValue::LongInt(*number),
            FieldValue::Timestamp(ts) => lapin::types::AMQPValue::Timestamp(*ts),
        };
        table.insert(name.clone().into(), amqp_value);
    }
    table
}

/// Build `lapin::BasicProperties` from headers, delivery mode, timestamp,
/// and rendered `properties_template` entries.
pub fn lapin_properties(publish: &AmqpPublish) -> lapin::BasicProperties {
    let mut props = lapin::BasicProperties::default()
        .with_content_type("application/json".into())
        .with_headers(lapin_field_table(&publish.headers))
        .with_delivery_mode(publish.delivery_mode)
        .with_timestamp(publish.timestamp_secs);
    for (key, value) in &publish.properties {
        props = match key.as_str() {
            "content_type" => props.with_content_type(value.clone().into()),
            "content_encoding" => props.with_content_encoding(value.clone().into()),
            "correlation_id" => props.with_correlation_id(value.clone().into()),
            "reply_to" => props.with_reply_to(value.clone().into()),
            "message_id" => props.with_message_id(value.clone().into()),
            "expiration" => props.with_expiration(value.clone().into()),
            "app_id" => props.with_app_id(value.clone().into()),
            "kind" | "type" => props.with_type(value.clone().into()),
            "user_id" => props.with_user_id(value.clone().into()),
            _ => props,
        };
    }
    props
}

/// Bounded pool of `lapin::Channel` instances on a shared `lapin::Connection`.
/// Concurrency is bounded by `semaphore` (`pool_size` permits); idle channels
/// are popped and returned without holding any lock across `.await`.
pub struct LapinChannelPool {
    amqp_url: String,
    pool_size: usize,
    ssrf: Option<broker_config::SsrfConf>,
    semaphore: Arc<Semaphore>,
    connection: AsyncMutex<Option<Arc<lapin::Connection>>>,
    idle_channels: parking_lot::Mutex<Vec<lapin::Channel>>,
}

impl LapinChannelPool {
    /// Create a new channel pool after validating the AMQP URL and `pool_size`.
    pub fn new(endpoint: &str, pool_size: usize) -> Result<Self> {
        parse_endpoint(endpoint)?;
        let pool_size = validate_pool_size(pool_size)?;
        Ok(Self {
            amqp_url: endpoint.to_string(),
            pool_size,
            ssrf: None,
            semaphore: Arc::new(Semaphore::new(pool_size)),
            connection: AsyncMutex::new(None),
            idle_channels: parking_lot::Mutex::new(Vec::with_capacity(pool_size)),
        })
    }

    /// Enforce connect-time address policy and pin the resolved IP on connect.
    #[must_use]
    pub fn with_ssrf(mut self, ssrf: broker_config::SsrfConf) -> Self {
        self.ssrf = Some(ssrf);
        self
    }

    /// Configured maximum pooled channel count.
    pub fn pool_size(&self) -> usize {
        self.pool_size
    }

    async fn ensure_connection(&self) -> Result<Arc<lapin::Connection>> {
        let mut guard = self.connection.lock().await;
        if let Some(conn) = guard.as_ref() {
            if conn.status().connected() {
                return Ok(Arc::clone(conn));
            }
        }
        self.idle_channels.lock().clear();
        let conn = if let Some(ssrf) = self.ssrf.as_ref().filter(|s| s.enable) {
            let (host, port) = super::rabbitmq::parse_endpoint_host_port(&self.amqp_url)?;
            let addrs = crate::http_ssrf::resolve_and_validate_ssrf(&host, port, ssrf)
                .await
                .map_err(ConnectorError::Connection)?;
            let mut last_err = None;
            let mut connected = None;
            for addr in addrs {
                let connect_url = super::rabbitmq::rewrite_endpoint_ip(&self.amqp_url, addr.ip())?;
                match tokio::time::timeout(
                    LAPIN_CONNECT_TIMEOUT,
                    lapin::Connection::connect(
                        &connect_url,
                        lapin::ConnectionProperties::default(),
                    ),
                )
                .await
                {
                    Ok(Ok(conn)) => {
                        connected = Some(conn);
                        break;
                    }
                    Ok(Err(e)) => {
                        last_err = Some(ConnectorError::Connection(format!(
                            "rabbitmq driver connect failed: {e}"
                        )));
                    }
                    Err(_) => {
                        last_err = Some(ConnectorError::Connection(format!(
                            "rabbitmq driver connect timeout: {}",
                            endpoint_without_credentials(&self.amqp_url)
                        )));
                    }
                }
            }
            match connected {
                Some(conn) => conn,
                None => {
                    return Err(last_err.unwrap_or_else(|| {
                        ConnectorError::Connection("rabbitmq driver connect failed".to_string())
                    }));
                }
            }
        } else {
            tokio::time::timeout(
                LAPIN_CONNECT_TIMEOUT,
                lapin::Connection::connect(&self.amqp_url, lapin::ConnectionProperties::default()),
            )
            .await
            .map_err(|_| {
                ConnectorError::Connection(format!(
                    "rabbitmq driver connect timeout: {}",
                    endpoint_without_credentials(&self.amqp_url)
                ))
            })?
            .map_err(|e| {
                ConnectorError::Connection(format!("rabbitmq driver connect failed: {e}"))
            })?
        };
        let conn = Arc::new(conn);
        *guard = Some(Arc::clone(&conn));
        Ok(conn)
    }

    async fn create_confirm_channel(&self) -> Result<lapin::Channel> {
        let connection = self.ensure_connection().await?;
        let channel = tokio::time::timeout(LAPIN_CONNECT_TIMEOUT, connection.create_channel())
            .await
            .map_err(|_| {
                ConnectorError::Connection(format!(
                    "rabbitmq driver channel timeout: {}",
                    endpoint_without_credentials(&self.amqp_url)
                ))
            })?
            .map_err(|e| {
                ConnectorError::Connection(format!("rabbitmq driver channel failed: {e}"))
            })?;
        tokio::time::timeout(
            LAPIN_CONNECT_TIMEOUT,
            channel.confirm_select(lapin::options::ConfirmSelectOptions::default()),
        )
        .await
        .map_err(|_| {
            ConnectorError::Connection(format!(
                "rabbitmq driver confirm mode timeout: {}",
                endpoint_without_credentials(&self.amqp_url)
            ))
        })?
        .map_err(|e| {
            ConnectorError::Connection(format!("rabbitmq driver confirm mode failed: {e}"))
        })?;
        Ok(channel)
    }

    async fn checkout(&self) -> Result<(OwnedSemaphorePermit, lapin::Channel)> {
        let permit = Arc::clone(&self.semaphore)
            .acquire_owned()
            .await
            .map_err(|_| ConnectorError::Connection("rabbitmq pool closed".to_string()))?;
        loop {
            let candidate = self.idle_channels.lock().pop();
            match candidate {
                Some(ch) if ch.status().connected() => return Ok((permit, ch)),
                Some(_) => continue,
                None => break,
            }
        }
        let channel = self.create_confirm_channel().await?;
        Ok((permit, channel))
    }

    fn checkin(&self, channel: lapin::Channel) {
        if !channel.status().connected() {
            return;
        }
        let mut idle = self.idle_channels.lock();
        if idle.len() < self.pool_size {
            idle.push(channel);
        }
    }

    async fn publish_once(&self, publish: &AmqpPublish) -> Result<()> {
        let (_permit, channel) = self.checkout().await?;
        let confirm = match channel
            .basic_publish(
                publish.exchange.clone().into(),
                publish.routing_key.clone().into(),
                lapin::options::BasicPublishOptions::default(),
                publish.body.as_ref(),
                lapin_properties(publish),
            )
            .await
        {
            Ok(confirm) => confirm,
            Err(e) => {
                return Err(ConnectorError::Connection(format!(
                    "rabbitmq driver publish failed: {e}"
                )));
            }
        };
        let confirm = tokio::time::timeout(LAPIN_CONFIRM_TIMEOUT, confirm)
            .await
            .map_err(|_| ConnectorError::Connection("rabbitmq driver confirm timeout".to_string()))?
            .map_err(|e| {
                ConnectorError::Connection(format!("rabbitmq driver publish not confirmed: {e}"))
            })?;
        if confirm.is_nack() {
            return Err(ConnectorError::Connection(
                "rabbitmq driver publish not confirmed: nack".to_string(),
            ));
        }
        self.checkin(channel);
        Ok(())
    }

    /// Publish one message using a pooled channel, retrying once on a
    /// fresh connection if the first attempt fails.
    pub async fn publish(&self, publish: &AmqpPublish) -> Result<()> {
        match self.publish_once(publish).await {
            Ok(()) => Ok(()),
            Err(first_err) => {
                if first_err.to_string().contains("nack") {
                    return Err(first_err);
                }
                *self.connection.lock().await = None;
                self.idle_channels.lock().clear();
                self.publish_once(publish).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::atomic::Ordering;

    use crate::amqp_test_server::{
        start_loopback_amqp, LoopbackAmqpOptions, AMQP_FRAME_END, AMQP_PROTOCOL_HEADER,
    };

    #[test]
    fn test_pool_size_bounds() {
        assert!(validate_pool_size(0).is_err());
        assert_eq!(validate_pool_size(1).expect("pool 1"), 1);
        assert_eq!(validate_pool_size(8).expect("pool 8"), 8);
        assert_eq!(validate_pool_size(64).expect("pool 64"), 64);
        assert!(validate_pool_size(65).is_err());
        assert!(LapinChannelPool::new("amqp://guest:guest@127.0.0.1:5672/%2f", 0).is_err());
        assert!(LapinChannelPool::new("amqp://guest:guest@127.0.0.1:5672/%2f", 65).is_err());
        let pool = LapinChannelPool::new("amqp://guest:guest@127.0.0.1:5672/%2f", 4).expect("pool");
        assert_eq!(pool.pool_size(), 4);
    }

    #[test]
    fn test_validate_properties_template_keys() {
        let all_valid: Vec<(String, String)> = RABBITMQ_PROPERTY_KEYS
            .iter()
            .map(|k| ((*k).to_string(), "val".to_string()))
            .collect();
        validate_properties_template(&all_valid).expect("all supported keys must pass");
        for bad_key in [
            "",
            " ",
            " content_type ",
            "content_type ",
            "unsupported_prop",
        ] {
            let err = validate_properties_template(&[(bad_key.to_string(), "v".to_string())])
                .expect_err("invalid property key must fail");
            assert!(matches!(err, ConnectorError::Dispatch(_)));
            let cfg = crate::rabbitmq::RabbitMqSinkConfig {
                endpoint: "amqp://guest:guest@127.0.0.1:5672/%2f".to_string(),
                exchange: "telemetry".to_string(),
                routing_key_template: "rk.${topic}".to_string(),
                delivery_mode: 2,
                extra_headers: Vec::new(),
                payload_template: None,
                pool_size: DEFAULT_RABBITMQ_POOL_SIZE,
                properties_template: vec![(bad_key.to_string(), "v".to_string())],
            };
            assert!(matches!(cfg.validate(), Err(ConnectorError::Dispatch(_))));
        }
    }

    #[test]
    fn test_lapin_properties_populates_all_template_fields() {
        let publish = AmqpPublish {
            exchange: "ex".to_string(),
            routing_key: "rk".to_string(),
            delivery_mode: 2,
            timestamp_secs: 1_700_000_000,
            headers: vec![("mqtt.topic".to_string(), FieldValue::Str("a/b".to_string()))],
            properties: vec![
                ("content_type".to_string(), "text/plain".to_string()),
                ("content_encoding".to_string(), "utf-8".to_string()),
                ("correlation_id".to_string(), "corr-a/b".to_string()),
                ("reply_to".to_string(), "reply.q".to_string()),
                ("message_id".to_string(), "msg-1".to_string()),
                ("expiration".to_string(), "60000".to_string()),
                ("app_id".to_string(), "indramqtt".to_string()),
                ("kind".to_string(), "telemetry".to_string()),
                ("user_id".to_string(), "guest".to_string()),
            ],
            body: Bytes::from_static(b"{}"),
        };
        let props = lapin_properties(&publish);
        fn s(v: &Option<lapin::types::ShortString>) -> Option<&str> {
            v.as_ref().map(|x| x.as_str())
        }
        assert_eq!(s(props.content_type()), Some("text/plain"));
        assert_eq!(s(props.content_encoding()), Some("utf-8"));
        assert_eq!(s(props.correlation_id()), Some("corr-a/b"));
        assert_eq!(s(props.reply_to()), Some("reply.q"));
        assert_eq!(s(props.message_id()), Some("msg-1"));
        assert_eq!(s(props.expiration()), Some("60000"));
        assert_eq!(s(props.app_id()), Some("indramqtt"));
        assert_eq!(s(props.kind()), Some("telemetry"));
        assert_eq!(s(props.user_id()), Some("guest"));
        assert_eq!(*props.delivery_mode(), Some(2));
        assert_eq!(*props.timestamp(), Some(1_700_000_000));
    }

    fn sample_publish(i: usize) -> AmqpPublish {
        AmqpPublish {
            exchange: "telemetry".to_string(),
            routing_key: format!("sensor.ch.{i}"),
            delivery_mode: 2,
            timestamp_secs: 1_700_000_000,
            headers: Vec::new(),
            properties: Vec::new(),
            body: Bytes::from(format!(r#"{{"i":{i}}}"#)),
        }
    }

    #[tokio::test]
    async fn test_pool_concurrent_checkout_checkin_and_nack() {
        let (_port, url, state) = start_loopback_amqp(LoopbackAmqpOptions {
            barrier_count: 4,
            ..Default::default()
        })
        .await;
        let pool = Arc::new(LapinChannelPool::new(&url, 4).expect("build pool"));

        // Round 1: 4 concurrent publishes MUST check out 4 pooled channels in
        // parallel to release the server's 4-way publisher-confirm barrier.
        let mut handles = Vec::new();
        for i in 0..4 {
            let pool = Arc::clone(&pool);
            handles.push(tokio::spawn(async move {
                pool.publish(&sample_publish(i))
                    .await
                    .expect("publish round 1");
            }));
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            for handle in handles {
                handle.await.expect("join round 1");
            }
        })
        .await
        .expect("4 concurrent publishes must not serialize on one mutex");
        assert_eq!(state.peak_in_flight.load(Ordering::SeqCst), 4);
        assert_eq!(
            state.opened_channels.lock().expect("channels lock").len(),
            4
        );
        assert_eq!(state.connections.load(Ordering::SeqCst), 1);

        // Round 2: 8 more publishes must reuse the 4 checked-in channels.
        let mut handles = Vec::new();
        for i in 4..12 {
            let pool = Arc::clone(&pool);
            handles.push(tokio::spawn(async move {
                pool.publish(&sample_publish(i))
                    .await
                    .expect("publish round 2");
            }));
        }
        for handle in handles {
            handle.await.expect("join round 2");
        }
        assert_eq!(state.publishes.load(Ordering::SeqCst), 12);
        assert_eq!(
            state.opened_channels.lock().expect("channels lock").len(),
            4
        );
        assert_eq!(state.connections.load(Ordering::SeqCst), 1);

        // NACK must return ConnectorError::Connection without retrying.
        let (_nack_port, nack_url, nack_state) = start_loopback_amqp(LoopbackAmqpOptions {
            nack: true,
            ..Default::default()
        })
        .await;
        let nack_pool = LapinChannelPool::new(&nack_url, 2).expect("build nack pool");
        let err = nack_pool
            .publish(&sample_publish(99))
            .await
            .expect_err("nack must fail publish");
        assert!(matches!(err, ConnectorError::Connection(ref m) if m.contains("nack")));
        assert_eq!(nack_state.publishes.load(Ordering::SeqCst), 1);
        assert_eq!(state.protocol_violations.load(Ordering::SeqCst), 0);
        assert_eq!(nack_state.protocol_violations.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_loopback_amqp_rejects_unconfirmed_and_oversized_frames() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let (port, _url, state) = start_loopback_amqp(LoopbackAmqpOptions::default()).await;
        // Rejects Basic.Publish before authentication and records a protocol violation.
        let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect");
        s.write_all(AMQP_PROTOCOL_HEADER).await.expect("hdr");
        let mut buf = [0u8; 64];
        let _ = s.read(&mut buf).await.expect("start");
        let pub_frame = [
            1u8,
            0,
            1,
            0,
            0,
            0,
            8,
            0,
            60,
            0,
            40,
            0,
            0,
            0,
            0,
            AMQP_FRAME_END,
        ];
        s.write_all(&pub_frame).await.expect("unauth publish");
        let _ = s.read(&mut buf).await;
        assert!(state.protocol_violations.load(Ordering::SeqCst) >= 1);
        // Rejects an oversized frame header before payload allocation.
        let mut s2 = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("connect 2");
        s2.write_all(AMQP_PROTOCOL_HEADER).await.expect("hdr 2");
        let _ = s2.read(&mut buf).await.expect("start 2");
        s2.write_all(&[1u8, 0, 0, 0x01, 0x00, 0x00, 0x00])
            .await
            .expect("oversized hdr");
        let _ = s2.read(&mut buf).await;
        assert!(state.protocol_violations.load(Ordering::SeqCst) >= 2);
        assert_eq!(state.publishes.load(Ordering::SeqCst), 0);
    }
}
