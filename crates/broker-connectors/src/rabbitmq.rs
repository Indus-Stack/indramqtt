//! RabbitMQ AMQP 0-9-1 publisher sink.
//!
//! MQTT events become `Basic.Publish` method + content-header + body
//! frames: MQTT topic slashes translate to AMQP routing-key dots,
//! delivery mode / timestamp / content type ride the content header, and
//! MQTT topic, QoS, and timestamp repeat inside the headers table for
//! downstream consumers. The [`RabbitMqTransport`] boundary keeps unit
//! tests broker-free ([`MemoryAmqpTransport`]).

use super::{ConnectorError, Result, Sink};
use async_trait::async_trait;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RabbitMqSinkConfig {
    pub endpoint: String,
    pub exchange: String,
    pub routing_key_template: String,
    pub delivery_mode: u8,
    /// Extra message headers: each pair is a header name plus a value
    /// template (`${topic}`, `${payload}`). Reason: the reference
    /// `headers_template` action field.
    #[serde(default)]
    pub extra_headers: Vec<(String, String)>,
    /// Body template (`${topic}`, `${payload}`); `None` forwards the
    /// raw event bytes. Reason: the reference `payload_template`
    /// action field (empty means the whole message).
    #[serde(default)]
    pub payload_template: Option<String>,
    /// AMQP channel pool size (`1..=64`, default `8`).
    #[serde(default = "default_pool_size")]
    pub pool_size: usize,
    /// AMQP BasicProperties templates (`{key, value}` pairs).
    #[serde(default)]
    pub properties_template: Vec<(String, String)>,
}

fn default_pool_size() -> usize {
    super::rabbitmq_pool::DEFAULT_RABBITMQ_POOL_SIZE
}

/// Longest accepted exchange name in bytes. Reason: AMQP shortstr holds at most 255 bytes.
const MAX_EXCHANGE_LEN: usize = 255;

impl RabbitMqSinkConfig {
    pub fn validate(&self) -> Result<()> {
        if self.endpoint.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "rabbitmq endpoint must not be empty".to_string(),
            ));
        }
        // Empty exchange selects the default exchange. The schema sets
        // the default to empty. See #components/schemas/bridge_rabbitmq.action_parameters.
        if self.exchange.len() > MAX_EXCHANGE_LEN {
            return Err(ConnectorError::Dispatch(
                "rabbitmq exchange must be 0..=255 bytes".to_string(),
            ));
        }
        if self.routing_key_template.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "rabbitmq routing_key_template must not be empty".to_string(),
            ));
        }
        if self.delivery_mode != 1 && self.delivery_mode != 2 {
            return Err(ConnectorError::Dispatch(format!(
                "rabbitmq delivery_mode must be 1 or 2, got {}",
                self.delivery_mode
            )));
        }
        super::rabbitmq_pool::validate_pool_size(self.pool_size)?;
        super::rabbitmq_pool::validate_properties_template(&self.properties_template)?;
        Ok(())
    }
}

/// Render one template string via `render_event_template` (supporting
/// `${topic}`, `${payload}`, `${clientid}`, `${payload.<field>}`, and
/// top-level rule-projected fields like `${temp}` / `${note}`). Returns an
/// error on non-UTF-8 payloads when `${payload}` is used, or on unresolved
/// placeholders.
pub fn render_template_checked(template: &str, topic: &str, payload: &[u8]) -> Result<String> {
    if std::str::from_utf8(payload).is_err() && template.contains("${payload}") {
        return Err(ConnectorError::Dispatch(
            "rabbitmq payload template needs UTF-8 bytes".to_string(),
        ));
    }
    let vars = [("topic", topic.to_string())];
    let raw = super::current_raw_payload();
    super::render_event_template(template, &vars, payload, raw.as_deref())
        .map_err(|err| ConnectorError::Dispatch(format!("rabbitmq template error: {err}")))
}

/// Render `${topic}` then translate MQTT slashes to AMQP dots:
/// `sensor.${topic}` with `a/b` becomes `sensor.a.b`.
pub fn render_routing_key(template: &str, topic: &str) -> String {
    template.replace("${topic}", topic).replace('/', ".")
}

/// Render one body or header value template via `render_event_template`
/// (supporting `${topic}`, `${payload}`, `${clientid}`, `${payload.<field>}`,
/// and top-level rule-projected fields like `${temp}` / `${note}`). Falls back
/// to literal `${topic}` / `${payload}` replacement if a template contains an
/// unresolved placeholder.
pub fn render_body_template_string(template: &str, topic: &str, payload: &[u8]) -> String {
    let vars = [("topic", topic.to_string())];
    let raw = super::current_raw_payload();
    super::render_event_template(template, &vars, payload, raw.as_deref()).unwrap_or_else(|_| {
        template
            .replace("${topic}", topic)
            .replace("${payload}", &String::from_utf8_lossy(payload))
    })
}

/// Render one body template, returning `None` on non-UTF-8 `${payload}` or
/// unresolved placeholders.
pub fn render_body_template(template: &str, topic: &str, payload: &[u8]) -> Option<String> {
    render_template_checked(template, topic, payload).ok()
}

// ---------------------------------------------------------------------------
// AMQP 0-9-1 frame encoding (big-endian throughout, 0xCE frame end).
// ---------------------------------------------------------------------------

pub const FRAME_END: u8 = 0xCE;
pub const FRAME_METHOD: u8 = 1;
pub const FRAME_HEADER: u8 = 2;
pub const FRAME_BODY: u8 = 3;

/// Field-table value subset used for message headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldValue {
    Str(String),
    Bool(bool),
    I32(i32),
    Timestamp(u64),
}

fn encode_shortstr(s: &str, out: &mut Vec<u8>) -> Result<()> {
    if s.len() > 255 {
        return Err(ConnectorError::Dispatch(format!(
            "AMQP short string too long ({} bytes)",
            s.len()
        )));
    }
    out.push(s.len() as u8);
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn encode_longstr(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Encode an AMQP field table: u32 length + entries of
/// `shortstr-name + type-octet + value`. Types: `S` shortstr, `t`
/// boolean, `I` int32, `T` u64 timestamp.
pub fn encode_field_table(entries: &[(String, FieldValue)]) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    for (name, value) in entries {
        encode_shortstr(name, &mut body)?;
        match value {
            FieldValue::Str(text) => {
                body.push(b'S');
                encode_longstr(text.as_bytes(), &mut body);
            }
            FieldValue::Bool(flag) => {
                body.push(b't');
                body.push(u8::from(*flag));
            }
            FieldValue::I32(number) => {
                body.push(b'I');
                body.extend_from_slice(&number.to_be_bytes());
            }
            FieldValue::Timestamp(ts) => {
                body.push(b'T');
                body.extend_from_slice(&ts.to_be_bytes());
            }
        }
    }
    let mut out = (body.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(&body);
    Ok(out)
}

/// One AMQP frame (method, content header, or body chunk).
#[derive(Debug, Clone)]
pub struct AmqpFrame {
    pub frame_type: u8,
    pub channel: u16,
    pub payload: Vec<u8>,
}

impl AmqpFrame {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(7 + self.payload.len() + 1);
        out.push(self.frame_type);
        out.extend_from_slice(&self.channel.to_be_bytes());
        out.extend_from_slice(&(self.payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&self.payload);
        out.push(FRAME_END);
        out
    }
}

fn method_frame(channel: u16, class_id: u16, method_id: u16, args: &[u8]) -> AmqpFrame {
    let mut payload = Vec::with_capacity(4 + args.len());
    payload.extend_from_slice(&class_id.to_be_bytes());
    payload.extend_from_slice(&method_id.to_be_bytes());
    payload.extend_from_slice(args);
    AmqpFrame {
        frame_type: FRAME_METHOD,
        channel,
        payload,
    }
}

/// A publish ready for the wire: method + header + single body frame.
#[derive(Debug, Clone)]
pub struct AmqpPublish {
    pub exchange: String,
    pub routing_key: String,
    pub delivery_mode: u8,
    pub timestamp_secs: u64,
    pub headers: Vec<(String, FieldValue)>,
    pub properties: Vec<(String, String)>,
    pub body: Bytes,
}

/// Encode `Basic.Publish` (60,40) + content header + body. Property
/// flags `0xB040` carry content-type, headers table, delivery-mode, and
/// timestamp in flag order.
pub fn encode_basic_publish(publish: &AmqpPublish) -> Result<Vec<AmqpFrame>> {
    let mut method_args = Vec::new();
    method_args.extend_from_slice(&0u16.to_be_bytes()); // reserved-1
    encode_shortstr(&publish.exchange, &mut method_args)?;
    encode_shortstr(&publish.routing_key, &mut method_args)?;
    // In AMQP 0-9-1, consecutive bit fields (mandatory, immediate) are packed into a single octet.
    method_args.push(0u8);
    let method = method_frame(1, 60, 40, &method_args);

    let mut header_payload = Vec::new();
    header_payload.extend_from_slice(&60u16.to_be_bytes()); // class
    header_payload.extend_from_slice(&0u16.to_be_bytes()); // weight
    header_payload.extend_from_slice(&(publish.body.len() as u64).to_be_bytes());
    header_payload.extend_from_slice(&0xB040u16.to_be_bytes());
    encode_shortstr("application/json", &mut header_payload)?;
    let table_entries: Vec<(String, FieldValue)> = publish
        .headers
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    header_payload.extend_from_slice(&encode_field_table(&table_entries)?);
    header_payload.push(publish.delivery_mode);
    header_payload.extend_from_slice(&publish.timestamp_secs.to_be_bytes());
    let header = AmqpFrame {
        frame_type: FRAME_HEADER,
        channel: 1,
        payload: header_payload,
    };

    let body = AmqpFrame {
        frame_type: FRAME_BODY,
        channel: 1,
        payload: publish.body.to_vec(),
    };
    Ok(vec![method, header, body])
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Transports.
// ---------------------------------------------------------------------------

#[async_trait]
pub trait RabbitMqTransport: Send + Sync {
    async fn publish(&self, publish: AmqpPublish) -> Result<()>;
}

/// In-memory transport recording every publish (tests, dry runs).
#[derive(Debug, Default)]
pub struct MemoryAmqpTransport {
    publishes: parking_lot::Mutex<Vec<AmqpPublish>>,
}

impl MemoryAmqpTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn publishes(&self) -> Vec<AmqpPublish> {
        self.publishes.lock().clone()
    }
}

#[async_trait]
impl RabbitMqTransport for MemoryAmqpTransport {
    async fn publish(&self, publish: AmqpPublish) -> Result<()> {
        self.publishes.lock().push(publish);
        Ok(())
    }
}

/// The endpoint without its user and password, for messages. An
/// error text never holds a credential.
pub(crate) fn endpoint_without_credentials(endpoint: &str) -> String {
    match endpoint.strip_prefix("amqp://") {
        Some(rest) => match rest.rsplit_once('@') {
            Some((_, host)) => format!("amqp://{host}"),
            None => endpoint.to_string(),
        },
        None => "amqp endpoint".to_string(),
    }
}

/// Percent-encode a URL userinfo or path component so special characters
/// (`/`, `#`, `%`, `@`, `:`, `?`, spaces) round-trip safely in AMQP URLs.
pub fn percent_encode_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Percent-decode a URL userinfo or path component. Invalid escapes pass through.
fn percent_decode_component(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse `amqp://[user[:pass]@]host[:port][/vhost]` (defaults guest /
/// guest, 5672, `/`; percent-encoded userinfo and vhost are decoded) into
/// `(host, port, username, password, vhost)`.
pub(crate) fn parse_endpoint(endpoint: &str) -> Result<(String, u16, String, String, String)> {
    let rest = endpoint.strip_prefix("amqp://").ok_or_else(|| {
        ConnectorError::Dispatch(format!(
            "rabbitmq endpoint must start with amqp://: {:?}",
            endpoint_without_credentials(endpoint)
        ))
    })?;
    let (authority, vhost_raw) = match rest.split_once('/') {
        Some((authority, vhost)) => (authority, vhost),
        None => (rest, ""),
    };
    let vhost = percent_decode_component(vhost_raw);
    let vhost = if vhost.is_empty() {
        "/".to_string()
    } else {
        vhost
    };
    let (credentials, hostport) = match authority.rsplit_once('@') {
        Some((credentials, hostport)) => (credentials, hostport),
        None => ("guest:guest", authority),
    };
    let (raw_user, raw_pass) = match credentials.split_once(':') {
        Some((user, pass)) => (user, pass),
        None => (credentials, ""),
    };
    let username = percent_decode_component(raw_user);
    let password = percent_decode_component(raw_pass);
    if username.is_empty() {
        return Err(ConnectorError::Dispatch(
            "rabbitmq endpoint needs a username".to_string(),
        ));
    }
    let (host, port) = if let Some(rest) = hostport.strip_prefix('[') {
        let Some((ipv6, after)) = rest.split_once(']') else {
            return Err(ConnectorError::Dispatch(format!(
                "rabbitmq unclosed IPv6 literal in {:?}",
                endpoint_without_credentials(endpoint)
            )));
        };
        let port = if after.is_empty() {
            5672
        } else if let Some(port_str) = after.strip_prefix(':') {
            port_str.parse::<u16>().map_err(|_| {
                ConnectorError::Dispatch(format!(
                    "rabbitmq bad port in {:?}",
                    endpoint_without_credentials(endpoint)
                ))
            })?
        } else {
            return Err(ConnectorError::Dispatch(format!(
                "rabbitmq bad hostport in {:?}",
                endpoint_without_credentials(endpoint)
            )));
        };
        (ipv6.to_string(), port)
    } else if hostport.matches(':').count() > 1 {
        (hostport.to_string(), 5672)
    } else {
        match hostport.rsplit_once(':') {
            Some((host, port)) => (
                host.to_string(),
                port.parse::<u16>().map_err(|_| {
                    ConnectorError::Dispatch(format!(
                        "rabbitmq bad port in {:?}",
                        endpoint_without_credentials(endpoint)
                    ))
                })?,
            ),
            None => (hostport.to_string(), 5672),
        }
    };
    if host.is_empty() {
        return Err(ConnectorError::Dispatch(format!(
            "rabbitmq endpoint needs a host: {:?}",
            endpoint_without_credentials(endpoint)
        )));
    }
    Ok((host, port, username, password, vhost))
}

// ---------------------------------------------------------------------------
// Production transport on the maintained `lapin` driver.
// ---------------------------------------------------------------------------

/// Production RabbitMQ transport on the maintained `lapin` driver
/// with a bounded pool of AMQP channels on one shared connection.
pub struct LapinRabbitTransport {
    pool: super::rabbitmq_pool::LapinChannelPool,
}

impl LapinRabbitTransport {
    pub fn new(endpoint: &str) -> Result<Self> {
        Self::with_pool_size(endpoint, super::rabbitmq_pool::DEFAULT_RABBITMQ_POOL_SIZE)
    }

    pub fn with_pool_size(endpoint: &str, pool_size: usize) -> Result<Self> {
        Ok(Self {
            pool: super::rabbitmq_pool::LapinChannelPool::new(endpoint, pool_size)?,
        })
    }

    /// Enforce connect-time address policy and pin the resolved IP on connect.
    #[must_use]
    pub fn with_ssrf(mut self, ssrf: broker_config::SsrfConf) -> Self {
        self.pool = self.pool.with_ssrf(ssrf);
        self
    }

    pub fn pool_size(&self) -> usize {
        self.pool.pool_size()
    }
}

#[async_trait]
impl RabbitMqTransport for LapinRabbitTransport {
    async fn publish(&self, publish: AmqpPublish) -> Result<()> {
        self.pool.publish(&publish).await
    }
}

/// Extract `(host, port)` from an `amqp://` endpoint URL.
pub fn parse_endpoint_host_port(endpoint: &str) -> Result<(String, u16)> {
    let (host, port, _, _, _) = parse_endpoint(endpoint)?;
    Ok((host, port))
}

/// Replace the host in an `amqp://` endpoint URL with a pre-resolved literal
/// IP address so `lapin` connects to the exact SSRF-validated socket address.
pub fn rewrite_endpoint_ip(endpoint: &str, ip: std::net::IpAddr) -> Result<String> {
    let (_, port, username, password, vhost) = parse_endpoint(endpoint)?;
    let enc_user = percent_encode_component(&username);
    let enc_pass = percent_encode_component(&password);
    let enc_vhost = if vhost == "/" {
        "%2f".to_string()
    } else {
        percent_encode_component(&vhost)
    };
    let host_literal = match ip {
        std::net::IpAddr::V4(v4) => v4.to_string(),
        std::net::IpAddr::V6(v6) => format!("[{v6}]"),
    };
    Ok(format!(
        "amqp://{enc_user}:{enc_pass}@{host_literal}:{port}/{enc_vhost}"
    ))
}

/// Probe an AMQP 0-9-1 endpoint by opening a real authenticated connection
/// (verifying username, password, and virtual host) within `timeout`, then
/// sending a bounded best-effort `Connection.Close`. Error messages redact
/// credentials.
pub async fn probe_amqp_endpoint(endpoint: &str, timeout: std::time::Duration) -> Result<()> {
    parse_endpoint(endpoint)?;
    let safe = endpoint_without_credentials(endpoint);
    let deadline = tokio::time::Instant::now() + timeout;
    let conn = tokio::time::timeout_at(
        deadline,
        lapin::Connection::connect(endpoint, lapin::ConnectionProperties::default()),
    )
    .await
    .map_err(|_| {
        ConnectorError::Connection(format!(
            "rabbitmq probe to {safe} timed out after {}ms",
            timeout.as_millis()
        ))
    })?
    .map_err(|err| ConnectorError::Connection(format!("rabbitmq probe to {safe} failed: {err}")))?;
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let close_timeout = remaining.min(std::time::Duration::from_millis(250));
    if !close_timeout.is_zero() {
        let _ = tokio::time::timeout(close_timeout, conn.close(200, "probe".into())).await;
    }
    drop(conn);
    Ok(())
}

// ---------------------------------------------------------------------------
// Sink.
// ---------------------------------------------------------------------------

/// RabbitMQ publisher sink: renders routing keys, encodes
/// `Basic.Publish` frames, and dispatches through the transport.
pub struct RabbitMqSink {
    config: RabbitMqSinkConfig,
    transport: Arc<dyn RabbitMqTransport>,
    sent: AtomicU64,
}

impl RabbitMqSink {
    pub fn new(config: RabbitMqSinkConfig, transport: Arc<dyn RabbitMqTransport>) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            transport,
            sent: AtomicU64::new(0),
        })
    }

    pub fn config(&self) -> &RabbitMqSinkConfig {
        &self.config
    }

    pub fn sent_count(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl Sink for RabbitMqSink {
    async fn send(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> super::Result<()> {
        let body = match &self.config.payload_template {
            Some(template) => {
                Bytes::from(render_template_checked(template, topic.as_str(), payload)?)
            }
            None => payload.clone(),
        };
        let mut headers = vec![
            (
                "mqtt.topic".to_string(),
                FieldValue::Str(topic.as_str().to_string()),
            ),
            (
                "mqtt.qos".to_string(),
                FieldValue::I32(u8::from(qos) as i32),
            ),
            (
                "mqtt.timestamp".to_string(),
                FieldValue::Timestamp(now_secs()),
            ),
        ];
        for (name, template) in &self.config.extra_headers {
            headers.push((
                name.clone(),
                FieldValue::Str(render_template_checked(template, topic.as_str(), payload)?),
            ));
        }
        let mut properties = Vec::with_capacity(self.config.properties_template.len());
        for (k, tmpl) in &self.config.properties_template {
            properties.push((
                k.clone(),
                render_template_checked(tmpl, topic.as_str(), payload)?,
            ));
        }
        let routing_key =
            render_template_checked(&self.config.routing_key_template, topic.as_str(), payload)?
                .replace('/', ".");
        let publish = AmqpPublish {
            exchange: self.config.exchange.clone(),
            routing_key,
            delivery_mode: self.config.delivery_mode,
            timestamp_secs: now_secs(),
            headers,
            properties,
            body,
        };
        if publish.routing_key.len() > 255 {
            return Err(ConnectorError::Dispatch(format!(
                "rendered routing key too long ({} bytes)",
                publish.routing_key.len()
            )));
        }
        self.transport.publish(publish).await?;
        self.sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn kind(&self) -> &'static str {
        "rabbitmq"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> RabbitMqSinkConfig {
        RabbitMqSinkConfig {
            endpoint: "amqp://guest:guest@127.0.0.1:5672/%2f".to_string(),
            exchange: "telemetry".to_string(),
            routing_key_template: "sensor.${topic}".to_string(),
            delivery_mode: 2,
            extra_headers: Vec::new(),
            payload_template: None,
            pool_size: 8,
            properties_template: Vec::new(),
        }
    }

    #[test]
    fn test_config_validation() {
        let mut config = test_config();
        assert!(config.validate().is_ok());

        config.endpoint.clear();
        assert!(config.validate().is_err());
        config.endpoint = "amqp://h".to_string();

        // Empty exchange is valid. It selects the default exchange.
        // See #components/schemas/bridge_rabbitmq.action_parameters.
        // Old code refused empty. New code accepts empty.
        config.exchange.clear();
        assert!(config.validate().is_ok());
        config.exchange = "e".repeat(256);
        assert!(config.validate().is_err());
        config.exchange = "telemetry".to_string();

        config.delivery_mode = 3;
        assert!(config.validate().is_err());
        config.delivery_mode = 1;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_endpoint_parsing() {
        let (host, port, username, password, vhost) =
            parse_endpoint("amqp://guest:guest@127.0.0.1:5672/%2f").expect("parses");
        assert_eq!(host, "127.0.0.1");
        assert_eq!(port, 5672);
        assert_eq!(username, "guest");
        assert_eq!(password, "guest");
        assert_eq!(vhost, "/");

        let (_host, port, username, _password, vhost) =
            parse_endpoint("amqp://broker").expect("defaults");
        assert_eq!(port, 5672);
        assert_eq!(username, "guest");
        assert_eq!(vhost, "/");

        assert!(parse_endpoint("http://x").is_err());
        assert!(parse_endpoint("amqp://:nopass@h").is_err());
        assert!(parse_endpoint("amqp://h:notaport").is_err());

        let enc_user = percent_encode_component("u/a#b%c@d");
        let enc_pass = percent_encode_component("p/a#b%c@d");
        let enc_vhost = percent_encode_component("v/a#b%c");
        let special = format!("amqp://{enc_user}:{enc_pass}@127.0.0.1:5672/{enc_vhost}");
        let (host, port, user, pass, vhost) = parse_endpoint(&special).expect("special chars");
        assert_eq!(host, "127.0.0.1");
        assert_eq!(port, 5672);
        assert_eq!(user, "u/a#b%c@d");
        assert_eq!(pass, "p/a#b%c@d");
        assert_eq!(vhost, "v/a#b%c");

        let (h, p, _, _, _) =
            parse_endpoint("amqp://guest:guest@[2001:db8::1]:5673/%2f").expect("ipv6 with port");
        assert_eq!((h.as_str(), p), ("2001:db8::1", 5673));
        let (h, p, _, _, _) =
            parse_endpoint("amqp://guest:guest@[2001:db8::1]/%2f").expect("bracketed ipv6");
        assert_eq!((h.as_str(), p), ("2001:db8::1", 5672));
        let (h, p, _, _, _) =
            parse_endpoint("amqp://guest:guest@2001:db8::1/%2f").expect("unbracketed ipv6");
        assert_eq!((h.as_str(), p), ("2001:db8::1", 5672));
    }

    #[test]
    fn test_routing_key_translation() {
        assert_eq!(
            render_routing_key("sensor.${topic}", "a/b/c"),
            "sensor.a.b.c"
        );
        assert_eq!(render_routing_key("${topic}", "a/b"), "a.b");
        assert_eq!(render_routing_key("plain", "a/b"), "plain");

        let rendered = render_body_template(
            r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
            "e2e/cn10/0",
            br#"{"clientid":"cn10-pub","temp":20.5,"note":"O'Reilly"}"#,
        )
        .expect("renders rule-projected template");
        assert_eq!(
            rendered,
            r#"{"clientid":"cn10-pub","temp":20.5,"note":"O'Reilly"}"#
        );
    }

    #[test]
    fn test_field_table_encoding() {
        let table = encode_field_table(&[
            ("mqtt.topic".to_string(), FieldValue::Str("a/b".to_string())),
            ("mqtt.qos".to_string(), FieldValue::I32(1)),
            ("flag".to_string(), FieldValue::Bool(true)),
            ("at".to_string(), FieldValue::Timestamp(1700000000)),
        ])
        .expect("encodes");
        // u32 length prefix, then entries.
        let len = u32::from_be_bytes([table[0], table[1], table[2], table[3]]) as usize;
        assert_eq!(4 + len, table.len());
        let body = &table[4..];
        assert!(body.windows(10).any(|w| w == b"mqtt.topic"));
        assert!(body.contains(&b'S'));
        assert!(body.contains(&b't'));
        assert!(body.contains(&b'I'));
        assert!(body.contains(&b'T'));
    }

    #[test]
    fn test_basic_publish_frame_structure() {
        let publish = AmqpPublish {
            exchange: "telemetry".to_string(),
            routing_key: "sensor.a.b".to_string(),
            delivery_mode: 2,
            timestamp_secs: 1700000000,
            headers: vec![("mqtt.topic".to_string(), FieldValue::Str("a/b".to_string()))],
            properties: Vec::new(),
            body: Bytes::from_static(b"{}"),
        };
        let frames = encode_basic_publish(&publish).expect("encodes");
        assert_eq!(frames.len(), 3);

        // Method frame: type 1, channel 1, class 60 method 40, end marker.
        let method = frames[0].encode();
        assert_eq!(method[0], FRAME_METHOD);
        assert_eq!(&method[1..3], &[0, 1]);
        assert_eq!(&method[7..11], &[0, 60, 0, 40]);
        assert!(method.windows(10).any(|w| w == b"sensor.a.b"));
        assert_eq!(*method.last().unwrap(), FRAME_END);

        // Header frame carries flags 0xB040, delivery mode, timestamp.
        let header = frames[1].encode();
        assert_eq!(header[0], FRAME_HEADER);
        let body_size = u64::from_be_bytes(header[7 + 2 + 2..7 + 2 + 2 + 8].try_into().unwrap());
        assert_eq!(body_size, 2);
        assert!(header.windows(2).any(|w| w == [0xB0, 0x40]));
        assert!(header.contains(&2u8));

        // Body frame carries the payload verbatim, then the frame end.
        let body = frames[2].encode();
        assert_eq!(body[0], FRAME_BODY);
        assert!(body.ends_with(&[b'}', FRAME_END]));
    }

    #[tokio::test]
    async fn test_sink_routes_through_memory_transport() {
        let transport = Arc::new(MemoryAmqpTransport::new());
        let sink = RabbitMqSink::new(test_config(), transport.clone()).expect("valid sink");
        sink.send(
            &Topic::new("a/b").unwrap(),
            &Bytes::from_static(b"{}"),
            QoS::AtLeastOnce,
        )
        .await
        .expect("delivers");
        assert_eq!(sink.sent_count(), 1);

        let publishes = transport.publishes();
        assert_eq!(publishes.len(), 1);
        assert_eq!(publishes[0].exchange, "telemetry");
        assert_eq!(publishes[0].routing_key, "sensor.a.b");
        assert_eq!(publishes[0].delivery_mode, 2);
    }

    #[tokio::test]
    async fn test_sink_renders_rule_fields_across_body_headers_properties_and_routing_key() {
        let transport = Arc::new(MemoryAmqpTransport::new());
        let mut cfg = test_config();
        cfg.routing_key_template = "sensor.${clientid}.${topic}".to_string();
        cfg.payload_template =
            Some(r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#.to_string());
        cfg.extra_headers = vec![("x-client".to_string(), "${clientid}".to_string())];
        cfg.properties_template = vec![("correlation_id".to_string(), "${note}".to_string())];
        let sink = RabbitMqSink::new(cfg, transport.clone()).expect("valid sink");
        let payload =
            Bytes::from_static(br#"{"clientid":"cn10-pub","temp":20.5,"note":"O'Reilly"}"#);
        sink.send(
            &Topic::new("e2e/cn10/0").unwrap(),
            &payload,
            QoS::AtLeastOnce,
        )
        .await
        .expect("delivers");
        let publishes = transport.publishes();
        assert_eq!(publishes.len(), 1);
        assert_eq!(publishes[0].routing_key, "sensor.cn10-pub.e2e.cn10.0");
        assert_eq!(
            std::str::from_utf8(&publishes[0].body).unwrap(),
            r#"{"clientid":"cn10-pub","temp":20.5,"note":"O'Reilly"}"#
        );
        assert!(publishes[0]
            .headers
            .iter()
            .any(|(k, v)| k == "x-client" && *v == FieldValue::Str("cn10-pub".to_string())));
        assert!(publishes[0]
            .properties
            .iter()
            .any(|(k, v)| k == "correlation_id" && v == "O'Reilly"));
    }

    #[tokio::test]
    async fn test_sink_rejects_unknown_placeholder_in_any_template() {
        let payload = Bytes::from_static(br#"{"clientid":"cn10-pub"}"#);
        for (name, cfg) in [
            ("body", {
                let mut c = test_config();
                c.payload_template = Some("${missing_field}".to_string());
                c
            }),
            ("header", {
                let mut c = test_config();
                c.extra_headers = vec![("x-bad".to_string(), "${missing_field}".to_string())];
                c
            }),
            ("property", {
                let mut c = test_config();
                c.properties_template =
                    vec![("correlation_id".to_string(), "${missing_field}".to_string())];
                c
            }),
            ("routing_key", {
                let mut c = test_config();
                c.routing_key_template = "sensor.${missing_field}".to_string();
                c
            }),
        ] {
            let transport = Arc::new(MemoryAmqpTransport::new());
            let sink = RabbitMqSink::new(cfg, transport.clone()).expect("valid sink");
            let err = sink
                .send(&Topic::new("a/b").unwrap(), &payload, QoS::AtLeastOnce)
                .await
                .expect_err(&format!("{name} should reject unknown placeholder"));
            assert!(matches!(err, ConnectorError::Dispatch(_)));
            assert!(transport.publishes().is_empty());
        }
    }

    #[test]
    fn test_driver_transport_rejects_bad_endpoint() {
        assert!(LapinRabbitTransport::new("http://x").is_err());
        assert!(LapinRabbitTransport::new("").is_err());
        assert!(LapinRabbitTransport::new("amqp://guest:guest@127.0.0.1:5672/%2f").is_ok());
    }

    #[tokio::test]
    async fn probe_amqp_endpoint_bounds_shutdown_when_close_ok_withheld() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn method_frame(class_id: u16, method_id: u16, args: &[u8]) -> Vec<u8> {
            let mut payload = Vec::with_capacity(4 + args.len());
            payload.extend_from_slice(&class_id.to_be_bytes());
            payload.extend_from_slice(&method_id.to_be_bytes());
            payload.extend_from_slice(args);
            let mut out = Vec::with_capacity(8 + payload.len());
            out.push(FRAME_METHOD);
            out.extend_from_slice(&0u16.to_be_bytes());
            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            out.extend_from_slice(&payload);
            out.push(FRAME_END);
            out
        }

        async fn read_frame(stream: &mut tokio::net::TcpStream) {
            let mut hdr = [0u8; 7];
            stream.read_exact(&mut hdr).await.expect("read frame hdr");
            let size = u32::from_be_bytes([hdr[3], hdr[4], hdr[5], hdr[6]]) as usize;
            let mut body = vec![0u8; size + 1];
            stream.read_exact(&mut body).await.expect("read frame body");
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake amqp");
        let addr = listener.local_addr().expect("local addr");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut proto = [0u8; 8];
            stream.read_exact(&mut proto).await.expect("proto header");
            let mut start = vec![0, 9];
            start.extend_from_slice(&0u32.to_be_bytes());
            start.extend_from_slice(&(5u32).to_be_bytes());
            start.extend_from_slice(b"PLAIN");
            start.extend_from_slice(&(5u32).to_be_bytes());
            start.extend_from_slice(b"en_US");
            stream
                .write_all(&method_frame(10, 10, &start))
                .await
                .expect("send start");
            read_frame(&mut stream).await; // StartOk
            let mut tune = Vec::new();
            tune.extend_from_slice(&0u16.to_be_bytes());
            tune.extend_from_slice(&131072u32.to_be_bytes());
            tune.extend_from_slice(&0u16.to_be_bytes());
            stream
                .write_all(&method_frame(10, 30, &tune))
                .await
                .expect("send tune");
            read_frame(&mut stream).await; // TuneOk
            read_frame(&mut stream).await; // Open
            stream
                .write_all(&method_frame(10, 41, &[0u8]))
                .await
                .expect("send open-ok");
            read_frame(&mut stream).await; // Close — withhold CloseOk and hold socket open
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        });

        let endpoint = format!("amqp://guest:guest@127.0.0.1:{}/%2f", addr.port());
        let started = std::time::Instant::now();
        let res = probe_amqp_endpoint(&endpoint, std::time::Duration::from_millis(1500)).await;
        let elapsed = started.elapsed();
        server.abort();

        assert!(res.is_ok(), "probe should succeed on OpenOk: {res:?}");
        assert!(
            elapsed < std::time::Duration::from_millis(1200),
            "probe must bound CloseOk wait, took {elapsed:?}"
        );
    }

    #[test]
    fn test_driver_properties_carry_headers_mode_and_timestamp() {
        let publish = AmqpPublish {
            exchange: "telemetry".to_string(),
            routing_key: "sensor.a.b".to_string(),
            delivery_mode: 2,
            timestamp_secs: 1_700_000_000,
            headers: vec![
                ("mqtt.topic".to_string(), FieldValue::Str("a/b".to_string())),
                ("mqtt.qos".to_string(), FieldValue::I32(1)),
                ("flag".to_string(), FieldValue::Bool(true)),
                ("at".to_string(), FieldValue::Timestamp(1_700_000_000)),
            ],
            properties: Vec::new(),
            body: Bytes::from_static(b"{}"),
        };
        let table = super::super::rabbitmq_pool::lapin_field_table(&publish.headers);
        assert_eq!(table.inner().len(), 4);
        let props = super::super::rabbitmq_pool::lapin_properties(&publish);
        assert_eq!(*props.delivery_mode(), Some(2));
        assert_eq!(*props.timestamp(), Some(1_700_000_000));
        assert!(props.headers().is_some());
    }

    fn qual_env(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }

    /// Qualification against a real RabbitMQ server through the
    /// maintained `lapin` driver write path.
    ///
    /// Run with e.g.:
    /// `RABBITMQ_HOST=127.0.0.1 RABBITMQ_PORT=5672 RABBITMQ_USERNAME=qual \
    ///  RABBITMQ_PASSWORD=qualpass1 RABBITMQ_EXCHANGE=qual-b336 RABBITMQ_QUEUE=qual-b336 \
    ///  cargo test -p broker-connectors --lib rabbitmq::tests::test_qualify_driver_write_path -- --ignored --nocapture --test-threads=1`
    ///
    /// Declares the exchange (topic) and queue, binds with `#`, then
    /// streams 2000 routed messages through [`RabbitMqSink`] on
    /// [`LapinRabbitTransport`] via the shared
    /// [`crate::ConnectorManager`] path the broker uses (never
    /// `sink.send` directly), and asserts the bound queue delivers
    /// every payload exactly (duplicates tolerated, loss is not).
    /// A closed channel is then shown to surface an error. Panics
    /// when its environment is missing (fail closed, never skips).
    #[tokio::test]
    #[ignore = "needs a real RabbitMQ server (see RABBITMQ_* env)"]
    async fn test_qualify_driver_write_path() {
        use crate::ConnectorManager;
        use futures::StreamExt as _;
        use std::collections::HashSet;
        use std::time::{Duration, SystemTime, UNIX_EPOCH};

        const PUBLISHES: usize = 2000;

        let host = qual_env("RABBITMQ_HOST").unwrap_or_else(|| {
            panic!(
                "RABBITMQ_HOST must point at a real RabbitMQ server for qualification; \
                 failing closed instead of passing vacuously \
                 (e.g. RABBITMQ_HOST=127.0.0.1)"
            )
        });
        let port = qual_env("RABBITMQ_PORT").unwrap_or_else(|| {
            panic!("RABBITMQ_PORT must be set for qualification; failing closed")
        });
        let username = qual_env("RABBITMQ_USERNAME").unwrap_or_else(|| {
            panic!("RABBITMQ_USERNAME must be set for qualification; failing closed")
        });
        let password = qual_env("RABBITMQ_PASSWORD").unwrap_or_else(|| {
            panic!("RABBITMQ_PASSWORD must be set for qualification; failing closed")
        });
        let exchange = qual_env("RABBITMQ_EXCHANGE").unwrap_or_else(|| {
            panic!("RABBITMQ_EXCHANGE must be set for qualification; failing closed")
        });
        let queue = qual_env("RABBITMQ_QUEUE").unwrap_or_else(|| {
            panic!("RABBITMQ_QUEUE must be set for qualification; failing closed")
        });
        // Server version for the report comes from the qualification
        // image the gates start (rabbitmq:3.13.2-management); the
        // driver exposes no broker-version RPC here, so the endpoint
        // line below is the measured endpoint, never a substitute
        // version string.
        eprintln!(
            "qual server: image rabbitmq:3.13.2-management host={host} port={port} exchange={exchange} queue={queue}"
        );

        let amqp_url = format!("amqp://{username}:{password}@{host}:{port}/%2f");
        // 30s connect wait: the protocol requirement is a bounded
        // handshake, not a specific value; 30s tolerates a slow
        // container start while failing fast on a dead broker.
        let connection = tokio::time::timeout(
            Duration::from_secs(30),
            lapin::Connection::connect(&amqp_url, lapin::ConnectionProperties::default()),
        )
        .await
        .expect("qual connect timeout")
        .unwrap_or_else(|e| panic!("qual connect failed: {e:?}"));
        let admin = connection
            .create_channel()
            .await
            .unwrap_or_else(|e| panic!("qual admin channel failed: {e:?}"));

        admin
            .exchange_declare(
                exchange.as_str().into(),
                lapin::ExchangeKind::Topic,
                lapin::options::ExchangeDeclareOptions::default(),
                lapin::types::FieldTable::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("qual exchange declare failed: {e:?}"));
        admin
            .queue_declare(
                queue.as_str().into(),
                lapin::options::QueueDeclareOptions::default(),
                lapin::types::FieldTable::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("qual queue declare failed: {e:?}"));
        admin
            .queue_bind(
                queue.as_str().into(),
                exchange.as_str().into(),
                "#".into(),
                lapin::options::QueueBindOptions::default(),
                lapin::types::FieldTable::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("qual queue bind failed: {e:?}"));
        admin
            .queue_purge(
                queue.as_str().into(),
                lapin::options::QueuePurgeOptions::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("qual queue purge failed: {e:?}"));
        eprintln!("qual declared: exchange={exchange} (topic) queue={queue} binding=#");

        let config = RabbitMqSinkConfig {
            endpoint: amqp_url.clone(),
            exchange: exchange.clone(),
            routing_key_template: "${topic}".to_string(),
            delivery_mode: 2,
            extra_headers: Vec::new(),
            payload_template: None,
            pool_size: 8,
            properties_template: Vec::new(),
        };
        config.validate().expect("qual config validates");
        let transport = Arc::new(LapinRabbitTransport::new(&amqp_url).expect("qual transport"));
        let sink = Arc::new(RabbitMqSink::new(config, transport).expect("qual sink"));
        assert_eq!(sink.kind(), "rabbitmq");
        // The broker's path: rule actions deliver through the shared
        // connector manager (this is what `register_live_sink` fills
        // and what the rule engine's `ForwardConnector` action sends
        // through), so the qualification sends through it and never
        // `sink.send` directly.
        let manager = ConnectorManager::new();
        manager.register("qual-rabbit", sink.clone());
        manager.register("rabbitmq:qual-rabbit", sink.clone());

        for seq in 0..PUBLISHES {
            // Ingress slashes become routing-key dots
            // (`qual/3` -> `qual.3`), matched by the `#` binding.
            let ingress =
                Topic::new(format!("qual/{seq}")).unwrap_or_else(|e| panic!("qual topic: {e:?}"));
            let payload = Bytes::from(format!("qual-{seq:06}"));
            manager
                .send("qual-rabbit", &ingress, &payload, QoS::AtLeastOnce)
                .await
                .unwrap_or_else(|e| panic!("qual send seq={seq} failed: {e:?}"));
        }
        assert_eq!(sink.sent_count(), PUBLISHES as u64);
        eprintln!("qual rows sent: count={PUBLISHES} exchange={exchange}");

        // Bound-queue delivery assertion: at-least-once permits
        // duplicates, never loss, so every key must be present.
        let run_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let consumer_tag = format!("qual-b336-{run_nanos}");
        let mut consumer = admin
            .basic_consume(
                queue.as_str().into(),
                consumer_tag.as_str().into(),
                lapin::options::BasicConsumeOptions::default(),
                lapin::types::FieldTable::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("qual consume failed: {e:?}"));
        let mut seen: HashSet<String> = HashSet::new();
        // 180s receive window for 2000 publishes: generous against
        // the 1800s gate timeout so a slow broker still converges,
        // while a stuck bridge fails instead of hanging the gate.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
        while seen.len() < PUBLISHES {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                panic!(
                    "qual receive timeout: got {} of {PUBLISHES} distinct payloads",
                    seen.len()
                );
            }
            let delivery = tokio::time::timeout(remaining, consumer.next())
                .await
                .expect("qual recv timeout")
                .unwrap_or_else(|| panic!("qual consumer stream ended early"))
                .unwrap_or_else(|e| panic!("qual delivery failed: {e:?}"));
            let payload = String::from_utf8_lossy(&delivery.data).into_owned();
            seen.insert(payload);
            delivery
                .ack(lapin::options::BasicAckOptions::default())
                .await
                .unwrap_or_else(|e| panic!("qual ack failed: {e:?}"));
        }
        assert_eq!(seen.len(), PUBLISHES, "qual must receive all publishes");
        for seq in 0..PUBLISHES {
            let key = format!("qual-{seq:06}");
            assert!(seen.contains(&key), "qual missing payload {key}");
        }
        eprintln!("qual rows asserted: distinct={} binding=#", seen.len());

        // Channel close surfaces an error: publishing on a closed
        // channel must fail instead of silently dropping, whether the
        // driver reports it at publish time or at confirm time.
        let probe = connection
            .create_channel()
            .await
            .unwrap_or_else(|e| panic!("qual probe channel failed: {e:?}"));
        probe
            .close(200, "qual probe close".into())
            .await
            .unwrap_or_else(|e| panic!("qual probe close failed: {e:?}"));
        match probe
            .basic_publish(
                exchange.as_str().into(),
                "qual.probe".into(),
                lapin::options::BasicPublishOptions::default(),
                b"probe",
                lapin::BasicProperties::default(),
            )
            .await
        {
            Err(_) => {}
            Ok(confirm) => {
                let settled = tokio::time::timeout(Duration::from_secs(10), confirm).await;
                assert!(
                    settled.is_err() || settled.expect("confirm polled").is_err(),
                    "qual publishing on a closed channel must surface an error"
                );
            }
        }
        eprintln!("qual channel-close: publish on closed channel errored as required");

        // Cleanup: delete the queue and exchange created above, then
        // close the connection. The sink's shared connection closes
        // with the test process.
        let _ = admin
            .queue_delete(
                queue.as_str().into(),
                lapin::options::QueueDeleteOptions::default(),
            )
            .await;
        let _ = admin
            .exchange_delete(
                exchange.as_str().into(),
                lapin::options::ExchangeDeleteOptions::default(),
            )
            .await;
        let _ = connection.close(200, "qual done".into()).await;
        eprintln!("qual cleanup: deleted queue={queue} exchange={exchange}; connection closed");
    }
}
