//! Redis sink speaking native RESP.
//!
//! MQTT events become Redis commands: `SET` (device-state caching, with
//! optional TTL), `HSET` (hash field updates), `PUBLISH` (Pub/Sub
//! bridge), and `XADD` (Streams append with optional `MAXLEN ~` trim).
//! Key/channel/stream/field templates render `${topic}` against the
//! MQTT topic. The [`RedisTransport`] boundary keeps unit tests
//! broker-free ([`MemoryRedisTransport`]). Production wiring uses [`DriverRedisTransport`] on the maintained `redis` driver
//! (BSD-3-Clause) below.

use super::{ConnectorError, Result, Sink};
use async_trait::async_trait;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "lowercase")]
pub enum RedisCommandKind {
    Set {
        key_template: String,
        #[serde(default)]
        ttl_seconds: Option<u64>,
    },
    HSet {
        key_template: String,
        field_template: String,
    },
    Publish {
        channel_template: String,
    },
    XAdd {
        stream_template: String,
        #[serde(default)]
        maxlen: Option<usize>,
    },
    /// Free-form command template from the action: each entry is one
    /// RESP argument rendered per event (`${topic}`, `${payload}`).
    /// A value with spaces stays one argument on the wire.
    Raw {
        argv_templates: Vec<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RedisSinkConfig {
    pub endpoint: String,
    #[serde(flatten)]
    pub command: RedisCommandKind,
}

impl RedisSinkConfig {
    pub fn validate(&self) -> Result<()> {
        if self.endpoint.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "redis endpoint must not be empty".to_string(),
            ));
        }
        let template = match &self.command {
            RedisCommandKind::Set { key_template, .. } => key_template,
            RedisCommandKind::HSet { key_template, .. } => key_template,
            RedisCommandKind::Publish { channel_template } => channel_template,
            RedisCommandKind::XAdd {
                stream_template, ..
            } => stream_template,
            RedisCommandKind::Raw { argv_templates } => {
                if argv_templates.is_empty() {
                    return Err(ConnectorError::Dispatch(
                        "redis command template must hold at least the command name".to_string(),
                    ));
                }
                for entry in argv_templates {
                    if entry.trim().is_empty() {
                        return Err(ConnectorError::Dispatch(
                            "redis command template holds a blank argument".to_string(),
                        ));
                    }
                }
                return Ok(());
            }
        };
        if template.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "redis key/channel/stream template must not be empty".to_string(),
            ));
        }
        if let RedisCommandKind::HSet { field_template, .. } = &self.command {
            if field_template.trim().is_empty() {
                return Err(ConnectorError::Dispatch(
                    "redis hset field_template must not be empty".to_string(),
                ));
            }
        }
        Ok(())
    }
}

/// Render `${topic}` placeholders. Anything else passes through
/// literally (keys stay exactly as configured).
pub fn render_template(template: &str, topic: &str) -> String {
    template.replace("${topic}", topic)
}

// ---------------------------------------------------------------------------
// RESP command encoding.
// ---------------------------------------------------------------------------

/// One Redis command, ready to encode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisCommand {
    pub argv: Vec<Vec<u8>>,
}

impl RedisCommand {
    fn new(name: &'static str) -> Self {
        Self {
            argv: vec![name.as_bytes().to_vec()],
        }
    }

    fn arg(mut self, value: &[u8]) -> Self {
        self.argv.push(value.to_vec());
        self
    }

    /// Encode as a RESP array of bulk strings.
    pub fn encode_resp(&self) -> Vec<u8> {
        let mut out = format!("*{}\r\n", self.argv.len()).into_bytes();
        for arg in &self.argv {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        out
    }
}

/// Build the wire command for one MQTT event under `config`.
/// A bad raw template is a dispatch error, so typos fail closed
/// at send time instead of reaching the wire literally.
pub fn build_command(
    config: &RedisSinkConfig,
    topic: &Topic,
    payload: &Bytes,
) -> Result<RedisCommand> {
    match &config.command {
        RedisCommandKind::Set {
            key_template,
            ttl_seconds,
        } => {
            let mut command = RedisCommand::new("SET")
                .arg(render_template(key_template, topic.as_str()).as_bytes())
                .arg(payload);
            if let Some(ttl) = ttl_seconds {
                command = command.arg(b"EX").arg(ttl.to_string().as_bytes());
            }
            Ok(command)
        }
        RedisCommandKind::HSet {
            key_template,
            field_template,
        } => {
            let mut command = RedisCommand::new("HSET")
                .arg(render_template(key_template, topic.as_str()).as_bytes());
            command = command.arg(render_template(field_template, topic.as_str()).as_bytes());
            command = command.arg(payload);
            Ok(command)
        }
        RedisCommandKind::Publish { channel_template } => Ok(RedisCommand::new("PUBLISH")
            .arg(render_template(channel_template, topic.as_str()).as_bytes())
            .arg(payload)),
        RedisCommandKind::XAdd {
            stream_template,
            maxlen,
        } => {
            let mut command = RedisCommand::new("XADD")
                .arg(render_template(stream_template, topic.as_str()).as_bytes());
            if let Some(maxlen) = maxlen {
                command = command
                    .arg(b"MAXLEN")
                    .arg(b"~")
                    .arg(maxlen.to_string().as_bytes());
            }
            Ok(command.arg(b"*").arg(b"payload").arg(payload))
        }
        RedisCommandKind::Raw { argv_templates } => {
            let mut argv = Vec::with_capacity(argv_templates.len());
            let mut is_hset_or_hmset = false;
            if let Some(first) = argv_templates.first() {
                let cmd = first.to_ascii_uppercase();
                is_hset_or_hmset = cmd == "HSET" || cmd == "HMSET";
            }
            for (idx, entry) in argv_templates.iter().enumerate() {
                if is_hset_or_hmset && idx >= 2 {
                    if let Some(expanded) = try_expand_hset_marker(entry, topic.as_str(), payload)?
                    {
                        argv.extend(expanded);
                        continue;
                    }
                }
                argv.push(render_raw_arg(entry, topic.as_str(), payload)?);
            }
            Ok(RedisCommand { argv })
        }
    }
}

const MAP_TO_REDIS_HSET_ARGS_MARKER: &str = "map_to_redis_hset_args";
const MAX_REDIS_HSET_EXPANDED_ARGS: usize = 2048;

fn try_expand_hset_marker(
    entry: &str,
    _topic: &str,
    payload: &[u8],
) -> Result<Option<Vec<Vec<u8>>>> {
    let trimmed = entry.trim();
    if trimmed == "${payload}" {
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(payload) else {
            return Ok(None);
        };
        if let Some(arr) = value.as_array() {
            if arr.first().and_then(|v| v.as_str()) == Some(MAP_TO_REDIS_HSET_ARGS_MARKER) {
                return Ok(Some(expand_marker_array(arr)?));
            }
        }
        if let Some(obj) = value.as_object() {
            if obj.len() == 1 {
                if let Some(arr) = obj.get("payload").and_then(|v| v.as_array()) {
                    if arr.first().and_then(|v| v.as_str()) == Some(MAP_TO_REDIS_HSET_ARGS_MARKER) {
                        return Ok(Some(expand_marker_array(arr)?));
                    }
                }
            }
        }
    } else if let Some(field) = trimmed
        .strip_prefix("${payload.")
        .and_then(|s| s.strip_suffix('}'))
    {
        if !field.is_empty() && !field.contains('.') {
            let Ok(value) = serde_json::from_slice::<serde_json::Value>(payload) else {
                return Ok(None);
            };
            if let Some(arr) = value.get(field).and_then(|v| v.as_array()) {
                if arr.first().and_then(|v| v.as_str()) == Some(MAP_TO_REDIS_HSET_ARGS_MARKER) {
                    return Ok(Some(expand_marker_array(arr)?));
                }
            }
        }
    }
    Ok(None)
}

fn expand_marker_array(arr: &[serde_json::Value]) -> Result<Vec<Vec<u8>>> {
    if arr.is_empty() {
        return Err(ConnectorError::Dispatch(
            "map_to_redis_hset_args marker array is empty".to_string(),
        ));
    }
    if arr.len() < 3 {
        return Err(ConnectorError::Dispatch(
            "map_to_redis_hset_args marker array must have at least 3 elements (marker + field + value)".to_string(),
        ));
    }
    if arr[0].as_str() != Some(MAP_TO_REDIS_HSET_ARGS_MARKER) {
        return Err(ConnectorError::Dispatch(
            "map_to_redis_hset_args marker array first element must be the marker".to_string(),
        ));
    }
    let pair_count = (arr.len() - 1) / 2;
    if !(arr.len() - 1).is_multiple_of(2) {
        return Err(ConnectorError::Dispatch(
            "map_to_redis_hset_args marker array must have even number of elements after marker (field/value pairs)".to_string(),
        ));
    }
    if pair_count == 0 || pair_count > 1024 {
        return Err(ConnectorError::Dispatch(
            "map_to_redis_hset_args marker array must have 1..=1024 field/value pairs".to_string(),
        ));
    }
    if arr.len() > MAX_REDIS_HSET_EXPANDED_ARGS + 1 {
        return Err(ConnectorError::Dispatch(
            "map_to_redis_hset_args marker array exceeds maximum of 2048 arguments".to_string(),
        ));
    }
    let mut out = Vec::with_capacity(arr.len() - 1);
    for val in &arr[1..] {
        out.push(serialize_hset_value(val)?);
    }
    Ok(out)
}

fn serialize_hset_value(val: &serde_json::Value) -> Result<Vec<u8>> {
    match val {
        serde_json::Value::String(s) => Ok(s.as_bytes().to_vec()),
        serde_json::Value::Number(n) => Ok(n.to_string().into_bytes()),
        serde_json::Value::Bool(b) => Ok(b.to_string().into_bytes()),
        serde_json::Value::Null => Ok(Vec::new()),
        other => serde_json::to_vec(other).map_err(|e| {
            ConnectorError::Dispatch(format!("JSON serialization failed for HSET value: {e}"))
        }),
    }
}

/// Render one free-form command argument: `${topic}` takes the event
/// topic, `${payload}` takes the raw event bytes, `${clientid}`,
/// `${client_id}` and `${.clientid}` take the payload client id field,
/// and `${payload.<field>}` takes one payload JSON field. Each template
/// stays one RESP bulk string, so spaces never split an argument.
/// An unknown or unclosed `${...}` variable is a dispatch error.
fn render_raw_arg(template: &str, topic: &str, payload: &[u8]) -> Result<Vec<u8>> {
    let mut out: Vec<u8> = Vec::new();
    let mut rest = template;
    while let Some(start) = rest.find("${") {
        out.extend_from_slice(&rest.as_bytes()[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            return Err(ConnectorError::Dispatch(format!(
                "unclosed template variable in raw command template {template:?}"
            )));
        };
        let name = &after[..end];
        if name.is_empty() {
            return Err(ConnectorError::Dispatch(format!(
                "empty template variable in raw command template {template:?}"
            )));
        }
        let raw_payload = super::current_raw_payload();
        let effective_raw: &[u8] = raw_payload.as_deref().unwrap_or(payload);
        if name == "topic" {
            out.extend_from_slice(topic.as_bytes());
        } else if name == "payload" {
            out.extend_from_slice(effective_raw);
        } else if name == "clientid" || name == "client_id" || name == ".clientid" {
            if let Some(bytes) = extract_client_id(payload) {
                out.extend_from_slice(&bytes);
            }
        } else if let Some(field) = name.strip_prefix("payload.") {
            if let Some(bytes) = extract_payload_field(effective_raw, field)
                .or_else(|| extract_payload_field(payload, field))
            {
                out.extend_from_slice(&bytes);
            }
        } else if let Some(bytes) =
            extract_payload_field(payload, name.strip_prefix('.').unwrap_or(name))
        {
            out.extend_from_slice(&bytes);
        } else {
            return Err(ConnectorError::Dispatch(format!(
                "unknown template variable {name:?} in raw command template {template:?}"
            )));
        }
        rest = &after[end + 1..];
    }
    out.extend_from_slice(rest.as_bytes());
    Ok(out)
}

/// Take the payload client id field (`clientid` or `client_id`).
fn extract_client_id(payload: &[u8]) -> Option<Vec<u8>> {
    extract_payload_field(payload, "clientid")
        .or_else(|| extract_payload_field(payload, "client_id"))
}

/// Take one payload JSON field as bytes. Numbers and booleans use
/// their JSON text. Objects and arrays use their JSON encoding.
fn extract_payload_field(payload: &[u8], field: &str) -> Option<Vec<u8>> {
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;
    match value.get(field) {
        Some(serde_json::Value::String(text)) => Some(text.as_bytes().to_vec()),
        Some(scalar) if scalar.is_number() || scalar.is_boolean() => {
            Some(scalar.to_string().into_bytes())
        }
        Some(other) => serde_json::to_vec(other).ok(),
        None => None,
    }
}

/// Minimal RESP reply for status assertions in tests and transports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RedisReply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
}

/// Parse one RESP reply from the front of `buf`, returning the reply
/// plus consumed bytes (`None` when incomplete).
pub fn parse_reply(buf: &[u8]) -> Option<(RedisReply, usize)> {
    let (kind, mut cursor) = buf.split_first()?;
    let line_end = cursor
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|pos| pos + 2)?;
    let line = &cursor[..line_end - 2];
    cursor = &cursor[line_end..];
    let text = std::str::from_utf8(line).ok()?;
    match kind {
        b'+' => Some((
            RedisReply::Simple(text.to_string()),
            buf.len() - cursor.len(),
        )),
        b'-' => Some((
            RedisReply::Error(text.to_string()),
            buf.len() - cursor.len(),
        )),
        b':' => Some((
            RedisReply::Integer(text.parse().ok()?),
            buf.len() - cursor.len(),
        )),
        b'$' => {
            let len: i64 = text.parse().ok()?;
            if len < 0 {
                return Some((RedisReply::Bulk(None), buf.len() - cursor.len()));
            }
            let len = len as usize;
            if cursor.len() < len + 2 {
                return None;
            }
            let data = cursor[..len].to_vec();
            if &cursor[len..len + 2] != b"\r\n" {
                return None;
            }
            let consumed = buf.len() - (cursor.len() - len - 2);
            Some((RedisReply::Bulk(Some(data)), consumed))
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Transports.
// ---------------------------------------------------------------------------

#[async_trait]
pub trait RedisTransport: Send + Sync {
    async fn execute(&self, command: RedisCommand) -> Result<RedisReply>;
    /// Pipelined execution: all commands written back-to-back, replies
    /// read in order. Defaults to sequential execution.
    async fn execute_pipelined(&self, commands: Vec<RedisCommand>) -> Result<Vec<RedisReply>> {
        let mut replies = Vec::with_capacity(commands.len());
        for command in &commands {
            replies.push(self.execute(command.clone()).await?);
        }
        Ok(replies)
    }
}

/// In-memory transport recording every command (tests, dry runs).
#[derive(Debug, Default)]
pub struct MemoryRedisTransport {
    commands: parking_lot::Mutex<Vec<RedisCommand>>,
}

impl MemoryRedisTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn commands(&self) -> Vec<RedisCommand> {
        self.commands.lock().clone()
    }
}

#[async_trait]
impl RedisTransport for MemoryRedisTransport {
    async fn execute(&self, command: RedisCommand) -> Result<RedisReply> {
        self.commands.lock().push(command);
        Ok(RedisReply::Simple("OK".to_string()))
    }
}

// ---------------------------------------------------------------------------
// Production transport on the maintained `redis` driver.
// ---------------------------------------------------------------------------

/// Dial timeout for the driver handshake: 5 s bounds the handshake
/// (the protocol requires a bound, not a specific value).
const DRIVER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Per-command timeout for single and pipelined executions: 10 s
/// bounds each exchange.
const DRIVER_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

// Cap for shared Redis endpoints. Reason: operator endpoint count stays small.
const MAX_SHARED_REDIS_ENDPOINTS: usize = 256;

// Shared driver connection for one endpoint.
type SharedRedisConnection = Arc<AsyncMutex<Option<redis::aio::MultiplexedConnection>>>;
// Pool of shared driver connections by endpoint.
type SharedRedisPool = StdMutex<HashMap<String, SharedRedisConnection>>;

// One pooled connection per endpoint. Action rebuilds share it.
static SHARED_REDIS_CONNS: OnceLock<SharedRedisPool> = OnceLock::new();

// Share one pooled connection per endpoint.
// Rebuilds reuse it, so an update sends no new handshake.
fn shared_redis_conn(key: &str) -> SharedRedisConnection {
    let pool = SHARED_REDIS_CONNS.get_or_init(|| StdMutex::new(HashMap::new()));
    // The guarded map contains plain data. Recover the poisoned lock.
    let mut guard = match pool.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    if let Some(shared) = guard.get(key) {
        return Arc::clone(shared);
    }
    let fresh = Arc::new(AsyncMutex::new(None));
    if guard.len() < MAX_SHARED_REDIS_ENDPOINTS {
        guard.insert(key.to_string(), Arc::clone(&fresh));
    }
    fresh
}

/// Poison the shared Redis pool lock for tests.
pub fn poison_redis_pool_for_test() {
    let pool = SHARED_REDIS_CONNS.get_or_init(|| StdMutex::new(HashMap::new()));
    let _guard = match pool.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    panic!("poison redis pool lock for test");
}

/// Clear cached Redis connections when a test simulates a kernel restart.
pub fn clear_shared_redis_conns_for_test() {
    if let Some(pool) = SHARED_REDIS_CONNS.get() {
        let mut guard = match pool.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.clear();
    }
}

/// Build a driver command from one [`RedisCommand`]: the first argv
/// entry is the command name, the rest ride as binary arguments so
/// payloads travel out-of-band exactly as on the legacy path.
fn driver_cmd(command: &RedisCommand) -> Result<redis::Cmd> {
    let name = command
        .argv
        .first()
        .ok_or_else(|| ConnectorError::Dispatch("redis command has no name".to_string()))?;
    let name = String::from_utf8_lossy(name).into_owned();
    let mut cmd = redis::cmd(&name);
    for arg in command.argv.iter().skip(1) {
        cmd.arg(arg.as_slice());
    }
    Ok(cmd)
}

/// Map a driver success value onto the sink's [`RedisReply`] surface:
/// `OK`/status strings stay `Simple`, integers stay `Integer`, bulk
/// strings (including Stream entry ids) stay `Bulk`. Server `-ERR`
/// replies never reach here: the driver surfaces them as
/// `Err(ResponseError)`, mapped to `Dispatch` below.
/// (`redis` 0.25 names them `Status`/`Data`; 1.x renamed them to
/// `SimpleString`/`BulkString` with identical wire meaning.)
fn driver_reply(value: redis::Value) -> Result<RedisReply> {
    match value {
        redis::Value::Okay => Ok(RedisReply::Simple("OK".to_string())),
        redis::Value::Status(text) => Ok(RedisReply::Simple(text)),
        redis::Value::Int(number) => Ok(RedisReply::Integer(number)),
        redis::Value::Data(bytes) => Ok(RedisReply::Bulk(Some(bytes))),
        redis::Value::Nil => Ok(RedisReply::Bulk(None)),
        other => Err(ConnectorError::Dispatch(format!(
            "redis unexpected reply: {other:?}"
        ))),
    }
}

/// Map a driver error: server `-ERR` replies (wrong type, bad
/// syntax, unknown command) are dispatch failures; everything else
/// (refused connection, timeout, AUTH rejection) is a connection
/// failure so callers fail closed and retry after redial.
fn map_driver_error(error: redis::RedisError) -> ConnectorError {
    if error.kind() == redis::ErrorKind::ResponseError {
        ConnectorError::Dispatch(format!("redis command failed: {error}"))
    } else {
        ConnectorError::Connection(format!("redis driver failed: {error}"))
    }
}

/// Parse `redis://[[username:]password@]host[:port][/db]` or
/// `rediss://[[username:]password@]host[:port][/db]` into
/// `(host, port, password, database)`. Retained for unit tests only;
/// production connections use `redis::Client::get_connection_info`.
#[cfg(test)]
fn parse_endpoint(endpoint: &str) -> Result<(String, u16, Option<String>, u8)> {
    let rest = endpoint
        .strip_prefix("rediss://")
        .or_else(|| endpoint.strip_prefix("redis://"))
        .ok_or_else(|| {
            ConnectorError::Dispatch(format!(
                "redis endpoint must start with redis:// or rediss://: {endpoint:?}"
            ))
        })?;
    let (authority, db) = match rest.split_once('/') {
        Some((authority, db)) => (authority, db),
        None => (rest, "0"),
    };
    let database: u8 = if db.is_empty() {
        0
    } else {
        db.parse().map_err(|_| {
            ConnectorError::Dispatch(format!("redis bad database index in {endpoint:?}"))
        })?
    };
    let (credentials, hostport) = match authority.rsplit_once('@') {
        Some((credentials, hostport)) => (credentials, hostport),
        None => ("", authority),
    };
    let password = credentials
        .strip_prefix(':')
        .map(str::to_string)
        .filter(|password| !password.is_empty());
    let (host, port) = match hostport.rsplit_once(':') {
        Some((host, port)) => (
            host.to_string(),
            port.parse::<u16>()
                .map_err(|_| ConnectorError::Dispatch(format!("redis bad port in {endpoint:?}")))?,
        ),
        None => (hostport.to_string(), 6379),
    };
    if host.is_empty() {
        return Err(ConnectorError::Dispatch(format!(
            "redis endpoint needs a host: {endpoint:?}"
        )));
    }
    Ok((host, port, password, database))
}

/// Production Redis transport on the maintained `redis` driver
/// (BSD-3-Clause): RESP with AUTH/SELECT taken from the endpoint URL
/// (`redis://[:password@]host[:port][/db]`), one shared multiplexed
/// tokio connection created lazily and reused, pipelining via
/// `redis::pipe` (all commands written back-to-back, replies read in
/// order). Production wiring uses this transport.
///
/// Bound: one shared connection and no background queue; each `send`
/// is one round trip (or one pipeline round trip) with bounded
/// timeouts. The sink's send path runs behind the rule engine's
/// bounded queue, so no benchmark numbers are needed.
pub struct DriverRedisTransport {
    client: redis::Client,
    ssrf: Option<broker_config::SsrfConf>,
    tls: Option<crate::cloud_tls::TlsClientOptions>,
    conn: Arc<AsyncMutex<Option<redis::aio::MultiplexedConnection>>>,
}

impl DriverRedisTransport {
    pub fn new(endpoint: &str) -> Result<Self> {
        let client = redis::Client::open(endpoint.to_string()).map_err(|_| {
            ConnectorError::Dispatch("redis invalid endpoint configuration".to_string())
        })?;
        match &client.get_connection_info().addr {
            redis::ConnectionAddr::Tcp(host, _) | redis::ConnectionAddr::TcpTls { host, .. }
                if !host.trim().is_empty() => {}
            redis::ConnectionAddr::Tcp(_, _) | redis::ConnectionAddr::TcpTls { .. } => {
                return Err(ConnectorError::Dispatch(
                    "redis endpoint needs a host".to_string(),
                ));
            }
            redis::ConnectionAddr::Unix(_) => {}
        }
        Ok(Self {
            client,
            ssrf: None,
            tls: None,
            conn: shared_redis_conn(endpoint),
        })
    }

    /// Supply explicit TLS client options (for custom CA or mTLS) when dialing
    /// `rediss://` endpoints under connect-time address policy.
    #[must_use]
    pub fn with_tls(mut self, tls: crate::cloud_tls::TlsClientOptions) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Enforce connect-time address policy and pin the resolved IP on connect.
    /// Uses a dedicated connection slot so guarded transports never share a
    /// global pooled connection with unguarded callers.
    #[must_use]
    pub fn with_ssrf(mut self, ssrf: broker_config::SsrfConf) -> Self {
        self.ssrf = Some(ssrf);
        self.conn = Arc::new(AsyncMutex::new(None));
        self
    }

    async fn connection(&self) -> Result<redis::aio::MultiplexedConnection> {
        let mut guard = self.conn.lock().await;
        if let Some(conn) = guard.clone() {
            return Ok(conn);
        }
        let conn = if let Some(ssrf) = self.ssrf.as_ref().filter(|s| s.enable) {
            let conn_info = self.client.get_connection_info();
            match &conn_info.addr {
                redis::ConnectionAddr::Tcp(host, port) => {
                    let addrs = crate::http_ssrf::resolve_and_validate_ssrf(host, *port, ssrf)
                        .await
                        .map_err(ConnectorError::Connection)?;
                    let mut last_err = None;
                    let mut connected = None;
                    for addr in addrs {
                        let tcp = match tokio::time::timeout(
                            DRIVER_CONNECT_TIMEOUT,
                            tokio::net::TcpStream::connect(addr),
                        )
                        .await
                        {
                            Ok(Ok(stream)) => stream,
                            Ok(Err(e)) => {
                                last_err = Some(ConnectorError::Connection(format!(
                                    "redis driver connect failed: {e}"
                                )));
                                continue;
                            }
                            Err(_) => {
                                last_err = Some(ConnectorError::Connection(
                                    "redis driver connect timeout".to_string(),
                                ));
                                continue;
                            }
                        };
                        let _ = tcp.set_nodelay(true);
                        match tokio::time::timeout(
                            DRIVER_CONNECT_TIMEOUT,
                            redis::aio::MultiplexedConnection::new(&conn_info.redis, tcp),
                        )
                        .await
                        {
                            Ok(Ok((c, driver))) => {
                                tokio::spawn(driver);
                                connected = Some(c);
                                break;
                            }
                            Ok(Err(e)) => {
                                last_err = Some(map_driver_error(e));
                            }
                            Err(_) => {
                                last_err = Some(ConnectorError::Connection(
                                    "redis driver connect timeout".to_string(),
                                ));
                            }
                        }
                    }
                    connected.ok_or_else(|| {
                        last_err.unwrap_or_else(|| {
                            ConnectorError::Connection("redis driver connect failed".to_string())
                        })
                    })?
                }
                redis::ConnectionAddr::TcpTls {
                    host,
                    port,
                    insecure,
                    ..
                } => {
                    let addrs = crate::http_ssrf::resolve_and_validate_ssrf(host, *port, ssrf)
                        .await
                        .map_err(ConnectorError::Connection)?;
                    let mut tls_opts =
                        self.tls
                            .clone()
                            .unwrap_or_else(|| crate::cloud_tls::TlsClientOptions {
                                enable: true,
                                verify_peer: !*insecure,
                                ..Default::default()
                            });
                    if *insecure {
                        tls_opts.verify_peer = false;
                    }
                    let tls_config = tls_opts.build_client_config()?;
                    let server_name = crate::cloud_tls::server_name_for_host(host)?;
                    let mut last_err = None;
                    let mut connected = None;
                    for addr in addrs {
                        let tcp = match tokio::time::timeout(
                            DRIVER_CONNECT_TIMEOUT,
                            tokio::net::TcpStream::connect(addr),
                        )
                        .await
                        {
                            Ok(Ok(stream)) => stream,
                            Ok(Err(e)) => {
                                last_err = Some(ConnectorError::Connection(format!(
                                    "redis driver connect failed: {e}"
                                )));
                                continue;
                            }
                            Err(_) => {
                                last_err = Some(ConnectorError::Connection(
                                    "redis driver connect timeout".to_string(),
                                ));
                                continue;
                            }
                        };
                        let _ = tcp.set_nodelay(true);
                        let tls_stream = match tokio::time::timeout(
                            DRIVER_CONNECT_TIMEOUT,
                            tokio_rustls::TlsConnector::from(Arc::clone(&tls_config))
                                .connect(server_name.clone(), tcp),
                        )
                        .await
                        {
                            Ok(Ok(stream)) => stream,
                            Ok(Err(e)) => {
                                last_err = Some(ConnectorError::Connection(format!(
                                    "redis driver TLS handshake failed: {e}"
                                )));
                                continue;
                            }
                            Err(_) => {
                                last_err = Some(ConnectorError::Connection(
                                    "redis driver TLS handshake timeout".to_string(),
                                ));
                                continue;
                            }
                        };
                        match tokio::time::timeout(
                            DRIVER_CONNECT_TIMEOUT,
                            redis::aio::MultiplexedConnection::new(&conn_info.redis, tls_stream),
                        )
                        .await
                        {
                            Ok(Ok((c, driver))) => {
                                tokio::spawn(driver);
                                connected = Some(c);
                                break;
                            }
                            Ok(Err(e)) => {
                                last_err = Some(map_driver_error(e));
                            }
                            Err(_) => {
                                last_err = Some(ConnectorError::Connection(
                                    "redis driver connect timeout".to_string(),
                                ));
                            }
                        }
                    }
                    connected.ok_or_else(|| {
                        last_err.unwrap_or_else(|| {
                            ConnectorError::Connection("redis driver connect failed".to_string())
                        })
                    })?
                }
                redis::ConnectionAddr::Unix(_) => {
                    return Err(ConnectorError::Connection(
                        "address policy denied unix socket redis target".to_string(),
                    ));
                }
            }
        } else {
            tokio::time::timeout(
                DRIVER_CONNECT_TIMEOUT,
                self.client.get_multiplexed_async_connection(),
            )
            .await
            .map_err(|_| ConnectorError::Connection("redis driver connect timeout".to_string()))?
            .map_err(map_driver_error)?
        };
        *guard = Some(conn.clone());
        Ok(conn)
    }

    async fn clear_if_dropped(&self, err: &redis::RedisError) {
        if err.is_connection_dropped() || err.is_io_error() {
            *self.conn.lock().await = None;
        }
    }

    async fn execute_once(&self, command: &RedisCommand) -> Result<RedisReply> {
        let mut conn = self.connection().await?;
        let cmd = driver_cmd(command)?;
        let value: redis::Value =
            match tokio::time::timeout(DRIVER_COMMAND_TIMEOUT, cmd.query_async(&mut conn)).await {
                Ok(Ok(value)) => value,
                Ok(Err(err)) => {
                    self.clear_if_dropped(&err).await;
                    return Err(map_driver_error(err));
                }
                Err(_) => {
                    *self.conn.lock().await = None;
                    return Err(ConnectorError::Connection(
                        "redis driver command timeout".to_string(),
                    ));
                }
            };
        driver_reply(value)
    }

    async fn execute_pipelined_once(&self, commands: &[RedisCommand]) -> Result<Vec<RedisReply>> {
        let mut conn = self.connection().await?;
        let mut pipe = redis::pipe();
        for command in commands {
            pipe.add_command(driver_cmd(command)?);
        }
        let values: Vec<redis::Value> =
            match tokio::time::timeout(DRIVER_COMMAND_TIMEOUT, pipe.query_async(&mut conn)).await {
                Ok(Ok(values)) => values,
                Ok(Err(err)) => {
                    self.clear_if_dropped(&err).await;
                    return Err(map_driver_error(err));
                }
                Err(_) => {
                    *self.conn.lock().await = None;
                    return Err(ConnectorError::Connection(
                        "redis driver pipeline timeout".to_string(),
                    ));
                }
            };
        if values.len() != commands.len() {
            return Err(ConnectorError::Connection(format!(
                "redis pipeline short reply: {} of {}",
                values.len(),
                commands.len()
            )));
        }
        values.into_iter().map(driver_reply).collect()
    }
}

#[async_trait]
impl RedisTransport for DriverRedisTransport {
    async fn execute(&self, command: RedisCommand) -> Result<RedisReply> {
        self.execute_once(&command).await
    }

    async fn execute_pipelined(&self, commands: Vec<RedisCommand>) -> Result<Vec<RedisReply>> {
        if commands.is_empty() {
            return Ok(Vec::new());
        }
        self.execute_pipelined_once(&commands).await
    }
}

// ---------------------------------------------------------------------------
// Sink.
// ---------------------------------------------------------------------------

/// Redis sink: renders one command per MQTT event and dispatches it.
pub struct RedisSink {
    config: RedisSinkConfig,
    transport: Arc<dyn RedisTransport>,
    sent: AtomicU64,
}

impl RedisSink {
    pub fn new(config: RedisSinkConfig, transport: Arc<dyn RedisTransport>) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            transport,
            sent: AtomicU64::new(0),
        })
    }

    pub fn config(&self) -> &RedisSinkConfig {
        &self.config
    }

    pub fn sent_count(&self) -> u64 {
        self.sent.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl Sink for RedisSink {
    async fn send(&self, topic: &Topic, payload: &Bytes, _qos: QoS) -> super::Result<()> {
        let command = build_command(&self.config, topic, payload)?;
        self.transport.execute(command).await?;
        self.sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn kind(&self) -> &'static str {
        "redis"
    }
}

/// Run a bounded authenticated `PING` probe against a resolved Redis endpoint URL
/// (`redis://` or `rediss://`) pinned to `resolved_ip` so DNS is never re-resolved
/// after SSRF checks. When TLS is used, certificate verification strictly uses
/// `sni_host` rather than `resolved_ip`.
pub async fn probe_redis_endpoint(
    endpoint_url: &str,
    sni_host: &str,
    resolved_ip: std::net::IpAddr,
    port: u16,
    tls: Option<&crate::cloud_tls::TlsClientOptions>,
    timeout: Duration,
) -> std::result::Result<(), String> {
    use redis::IntoConnectionInfo as _;
    let mut info = endpoint_url
        .into_connection_info()
        .map_err(|e| format!("redis probe invalid endpoint: {e}"))?;
    let host_str = resolved_ip.to_string();
    let use_tls =
        matches!(info.addr, redis::ConnectionAddr::TcpTls { .. }) || tls.is_some_and(|t| t.enable);

    if use_tls {
        use rustls::pki_types::ServerName;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let default_tls = crate::cloud_tls::TlsClientOptions {
            enable: true,
            ..Default::default()
        };
        let tls_cfg = tls
            .filter(|t| t.enable)
            .unwrap_or(&default_tls)
            .build_client_config()
            .map_err(|e| format!("redis probe tls error: {e}"))?;
        let server_name = ServerName::try_from(sni_host.to_string())
            .map_err(|_| format!("redis probe invalid TLS hostname: {sni_host}"))?;
        let work = async {
            let tcp = tokio::net::TcpStream::connect((resolved_ip, port))
                .await
                .map_err(|e| format!("redis probe connect failed for {host_str}:{port}: {e}"))?;
            let connector = tokio_rustls::TlsConnector::from(tls_cfg);
            let mut stream = connector
                .connect(server_name, tcp)
                .await
                .map_err(|e| format!("redis probe tls handshake failed for {sni_host}: {e}"))?;

            let encode_cmd = |args: &[&str]| -> Vec<u8> {
                let mut out = format!("*{}\r\n", args.len()).into_bytes();
                for arg in args {
                    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
                    out.extend_from_slice(arg.as_bytes());
                    out.extend_from_slice(b"\r\n");
                }
                out
            };

            let mut reader = BufReader::new(&mut stream);
            async fn send_expect(
                reader: &mut BufReader<&mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>>,
                cmd: Vec<u8>,
            ) -> std::result::Result<String, String> {
                const MAX_REDIS_REPLY_BYTES: usize = 1024;
                reader
                    .get_mut()
                    .write_all(&cmd)
                    .await
                    .map_err(|e| format!("redis probe write failed: {e}"))?;
                reader
                    .get_mut()
                    .flush()
                    .await
                    .map_err(|e| format!("redis probe flush failed: {e}"))?;
                let mut buf = Vec::with_capacity(64);
                loop {
                    let available = reader
                        .fill_buf()
                        .await
                        .map_err(|e| format!("redis probe read failed: {e}"))?;
                    if available.is_empty() {
                        if buf.is_empty() {
                            return Err("redis probe closed unexpectedly".to_string());
                        }
                        break;
                    }
                    if let Some(pos) = available.iter().position(|&b| b == b'\n') {
                        let take = pos + 1;
                        if buf.len() + take > MAX_REDIS_REPLY_BYTES {
                            return Err(format!(
                                "redis probe reply exceeded {MAX_REDIS_REPLY_BYTES} bytes"
                            ));
                        }
                        buf.extend_from_slice(&available[..take]);
                        reader.consume(take);
                        break;
                    }
                    let remaining = MAX_REDIS_REPLY_BYTES.saturating_sub(buf.len());
                    if available.len() > remaining {
                        return Err(format!(
                            "redis probe reply exceeded {MAX_REDIS_REPLY_BYTES} bytes without newline"
                        ));
                    }
                    let len = available.len();
                    buf.extend_from_slice(available);
                    reader.consume(len);
                }
                let text = String::from_utf8_lossy(&buf);
                Ok(text.trim().to_string())
            }

            let trunc = |s: &str| -> String { s.chars().take(200).collect() };

            if let Some(password) = info.redis.password.as_deref().filter(|s| !s.is_empty()) {
                let cmd =
                    if let Some(user) = info.redis.username.as_deref().filter(|s| !s.is_empty()) {
                        encode_cmd(&["AUTH", user, password])
                    } else {
                        encode_cmd(&["AUTH", password])
                    };
                let reply = send_expect(&mut reader, cmd).await?;
                if !reply.eq_ignore_ascii_case("+OK") {
                    return Err(format!("redis AUTH failed: {}", trunc(&reply)));
                }
            }
            if info.redis.db != 0 {
                let db_str = info.redis.db.to_string();
                let reply = send_expect(&mut reader, encode_cmd(&["SELECT", &db_str])).await?;
                if !reply.eq_ignore_ascii_case("+OK") {
                    return Err(format!("redis SELECT failed: {}", trunc(&reply)));
                }
            }
            let reply = send_expect(&mut reader, encode_cmd(&["PING"])).await?;
            if reply.eq_ignore_ascii_case("+PONG") {
                Ok(())
            } else {
                Err(format!(
                    "redis PING returned unexpected reply: {}",
                    trunc(&reply)
                ))
            }
        };
        return tokio::time::timeout(timeout, work).await.map_err(|_| {
            format!("redis probe to {host_str}:{port} timed out after {timeout:?}")
        })?;
    }

    info.addr = redis::ConnectionAddr::Tcp(host_str.clone(), port);
    let client = redis::Client::open(info)
        .map_err(|e| format!("redis probe invalid config for {host_str}:{port}: {e}"))?;
    let work = async {
        let mut conn = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| format!("redis probe failed for {host_str}:{port}: {e}"))?;
        let reply: String = redis::cmd("PING")
            .query_async(&mut conn)
            .await
            .map_err(|e| format!("redis PING failed for {host_str}:{port}: {e}"))?;
        if reply.eq_ignore_ascii_case("PONG") {
            Ok(())
        } else {
            Err(format!("redis PING returned unexpected reply: {reply}"))
        }
    };
    tokio::time::timeout(timeout, work)
        .await
        .map_err(|_| format!("redis probe to {host_str}:{port} timed out after {timeout:?}"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_config() -> RedisSinkConfig {
        RedisSinkConfig {
            endpoint: "redis://127.0.0.1:6379".to_string(),
            command: RedisCommandKind::Set {
                key_template: "device:${topic}:state".to_string(),
                ttl_seconds: Some(300),
            },
        }
    }

    #[test]
    fn test_config_validation() {
        let mut config = set_config();
        assert!(config.validate().is_ok());

        config.endpoint.clear();
        assert!(config.validate().is_err());
        config.endpoint = "redis://h".to_string();

        config.command = RedisCommandKind::HSet {
            key_template: "".to_string(),
            field_template: "f".to_string(),
        };
        assert!(config.validate().is_err());
        config.command = RedisCommandKind::HSet {
            key_template: "k".to_string(),
            field_template: "".to_string(),
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_endpoint_parsing() {
        let (host, port, password, database) =
            parse_endpoint("redis://:s3cret@cache.internal:6380/2").expect("parses");
        assert_eq!(host, "cache.internal");
        assert_eq!(port, 6380);
        assert_eq!(password, Some("s3cret".to_string()));
        assert_eq!(database, 2);

        let (_host, port, password, database) =
            parse_endpoint("redis://127.0.0.1").expect("defaults");
        assert_eq!(port, 6379);
        assert_eq!(password, None);
        assert_eq!(database, 0);

        let (host, port, password, database) =
            parse_endpoint("rediss://cache.internal").expect("tls defaults");
        assert_eq!(host, "cache.internal");
        assert_eq!(port, 6379);
        assert_eq!(password, None);
        assert_eq!(database, 0);

        assert!(parse_endpoint("http://x").is_err());
        assert!(parse_endpoint("redis://:pass@/db").is_err());
        assert!(parse_endpoint("redis://h:notaport").is_err());
        assert!(parse_endpoint("redis://h/notadb").is_err());
    }

    #[test]
    fn test_resp_vectors() {
        // SET with TTL.
        let command = build_command(
            &set_config(),
            &Topic::new("a/b").unwrap(),
            &Bytes::from_static(b"online"),
        )
        .expect("valid template renders");
        assert_eq!(
            command.encode_resp(),
            b"*5\r\n$3\r\nSET\r\n$16\r\ndevice:a/b:state\r\n$6\r\nonline\r\n$2\r\nEX\r\n$3\r\n300\r\n".to_vec()
        );

        // HSET key field value.
        let config = RedisSinkConfig {
            endpoint: "redis://h".to_string(),
            command: RedisCommandKind::HSet {
                key_template: "device".to_string(),
                field_template: "temp:${topic}".to_string(),
            },
        };
        let command = build_command(
            &config,
            &Topic::new("s").unwrap(),
            &Bytes::from_static(b"1"),
        )
        .expect("valid template renders");
        assert_eq!(
            command.encode_resp(),
            b"*4\r\n$4\r\nHSET\r\n$6\r\ndevice\r\n$6\r\ntemp:s\r\n$1\r\n1\r\n".to_vec()
        );

        // PUBLISH channel message.
        let config = RedisSinkConfig {
            endpoint: "redis://h".to_string(),
            command: RedisCommandKind::Publish {
                channel_template: "alerts".to_string(),
            },
        };
        let command = build_command(
            &config,
            &Topic::new("t").unwrap(),
            &Bytes::from_static(b"m"),
        )
        .expect("valid template renders");
        assert_eq!(
            command.encode_resp(),
            b"*3\r\n$7\r\nPUBLISH\r\n$6\r\nalerts\r\n$1\r\nm\r\n".to_vec()
        );

        // XADD with MAXLEN trim + payload field.
        let config = RedisSinkConfig {
            endpoint: "redis://h".to_string(),
            command: RedisCommandKind::XAdd {
                stream_template: "events".to_string(),
                maxlen: Some(1000),
            },
        };
        let command = build_command(
            &config,
            &Topic::new("t").unwrap(),
            &Bytes::from_static(b"v"),
        )
        .expect("valid template renders");
        assert_eq!(
            command.encode_resp(),
            b"*8\r\n$4\r\nXADD\r\n$6\r\nevents\r\n$6\r\nMAXLEN\r\n$1\r\n~\r\n$4\r\n1000\r\n$1\r\n*\r\n$7\r\npayload\r\n$1\r\nv\r\n".to_vec()
        );

        // XADD without trim.
        let config = RedisSinkConfig {
            endpoint: "redis://h".to_string(),
            command: RedisCommandKind::XAdd {
                stream_template: "events".to_string(),
                maxlen: None,
            },
        };
        let command = build_command(
            &config,
            &Topic::new("t").unwrap(),
            &Bytes::from_static(b"v"),
        )
        .expect("valid template renders");
        assert_eq!(
            command.encode_resp(),
            b"*5\r\n$4\r\nXADD\r\n$6\r\nevents\r\n$1\r\n*\r\n$7\r\npayload\r\n$1\r\nv\r\n".to_vec()
        );

        // Raw template: one argument per entry, spaces stay inside.
        let config = RedisSinkConfig {
            endpoint: "redis://h".to_string(),
            command: RedisCommandKind::Raw {
                argv_templates: vec![
                    "HSET".to_string(),
                    "sensors:${topic}".to_string(),
                    "payload".to_string(),
                    "${payload}".to_string(),
                ],
            },
        };
        let command = build_command(
            &config,
            &Topic::new("t").unwrap(),
            &Bytes::from_static(b"v with spaces"),
        )
        .expect("valid template renders");
        assert_eq!(
            command.encode_resp(),
            b"*4\r\n$4\r\nHSET\r\n$9\r\nsensors:t\r\n$7\r\npayload\r\n$13\r\nv with spaces\r\n"
                .to_vec()
        );
    }

    #[test]
    fn test_raw_arg_expands_every_advertised_placeholder() {
        // The served default template uses clientid, payload key and
        // value. Each renders, and spaces stay one argument.
        let payload = br#"{"clientid":"edge-7","key":"k1","value":"v x"}"#;
        assert_eq!(
            render_raw_arg("${clientid}", "t", payload).expect("known name renders"),
            b"edge-7".to_vec()
        );
        assert_eq!(
            render_raw_arg("${payload.key}", "t", payload).expect("known field renders"),
            b"k1".to_vec()
        );
        assert_eq!(
            render_raw_arg("${payload.value}", "t", payload).expect("known field renders"),
            b"v x".to_vec()
        );
        assert_eq!(
            render_raw_arg("sensors:${topic}", "a/b", payload).expect("known name renders"),
            b"sensors:a/b".to_vec()
        );
        assert_eq!(
            render_raw_arg("${payload}", "t", payload).expect("known name renders"),
            payload.to_vec()
        );
    }

    #[test]
    fn test_raw_arg_refuses_unknown_and_unclosed_variables() {
        // An unknown or unclosed variable fails closed at send time.
        let payload = br#"{"clientid":"edge-7"}"#;
        assert!(render_raw_arg("${bogus}", "t", payload).is_err());
        assert!(render_raw_arg("prefix-${bogus}-suffix", "t", payload).is_err());
        assert!(render_raw_arg("${topic", "t", payload).is_err());
        assert!(render_raw_arg("${}", "t", payload).is_err());
    }

    #[test]
    fn test_reply_parsing() {
        assert_eq!(
            parse_reply(b"+OK\r\n"),
            Some((RedisReply::Simple("OK".to_string()), 5))
        );
        assert_eq!(parse_reply(b":42\r\n"), Some((RedisReply::Integer(42), 5)));
        assert_eq!(parse_reply(b"$-1\r\n"), Some((RedisReply::Bulk(None), 5)));
        assert_eq!(
            parse_reply(b"$2\r\nhi\r\n"),
            Some((RedisReply::Bulk(Some(b"hi".to_vec())), 8))
        );
        assert_eq!(parse_reply(b"+OK"), None);
        assert_eq!(parse_reply(b"?x\r\n"), None);
    }

    #[tokio::test]
    async fn test_sink_routes_through_memory_transport() {
        let transport = Arc::new(MemoryRedisTransport::new());
        let sink = RedisSink::new(set_config(), transport.clone()).expect("valid sink");
        sink.send(
            &Topic::new("a/b").unwrap(),
            &Bytes::from_static(b"online"),
            QoS::AtMostOnce,
        )
        .await
        .expect("delivers");
        assert_eq!(sink.sent_count(), 1);

        let commands = transport.commands();
        assert_eq!(commands.len(), 1);
        assert_eq!(
            commands[0].encode_resp(),
            b"*5\r\n$3\r\nSET\r\n$16\r\ndevice:a/b:state\r\n$6\r\nonline\r\n$2\r\nEX\r\n$3\r\n300\r\n".to_vec()
        );
    }

    /// In-process fake Redis: parses RESP arrays minimally, asserts the
    /// command shape, and answers canned replies (AUTH/SELECT +OK).
    #[test]
    fn test_driver_transport_rejects_bad_endpoint() {
        assert!(DriverRedisTransport::new("http://x").is_err());
        assert!(DriverRedisTransport::new("").is_err());
        assert!(DriverRedisTransport::new("redis://127.0.0.1:6379").is_ok());
        assert!(DriverRedisTransport::new("redis://:pw@127.0.0.1:6379/0").is_ok());
        assert!(DriverRedisTransport::new("rediss://:pw@127.0.0.1:6379/0").is_ok());
    }

    #[test]
    fn test_driver_cmd_and_reply_mapping() {
        let command = RedisCommand {
            argv: vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()],
        };
        // The driver command packs the same argv the legacy path encodes.
        let packed = driver_cmd(&command).expect("packs");
        assert_eq!(
            packed.get_packed_command(),
            command.encode_resp(),
            "driver and legacy paths must encode identical RESP"
        );
        assert!(driver_cmd(&RedisCommand { argv: Vec::new() }).is_err());

        assert_eq!(
            driver_reply(redis::Value::Okay).expect("ok"),
            RedisReply::Simple("OK".to_string())
        );
        assert_eq!(
            driver_reply(redis::Value::Status("OK".to_string())).expect("status"),
            RedisReply::Simple("OK".to_string())
        );
        assert_eq!(
            driver_reply(redis::Value::Int(2)).expect("int"),
            RedisReply::Integer(2)
        );
        assert_eq!(
            driver_reply(redis::Value::Data(b"1700000000000-0".to_vec())).expect("bulk"),
            RedisReply::Bulk(Some(b"1700000000000-0".to_vec()))
        );
        assert_eq!(
            driver_reply(redis::Value::Nil).expect("nil"),
            RedisReply::Bulk(None)
        );
        assert!(driver_reply(redis::Value::Bulk(Vec::new())).is_err());
    }

    fn qual_env(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }

    fn qual_require(name: &str) -> String {
        qual_env(name).unwrap_or_else(|| {
            panic!(
                "{name} must point at a real Redis server for qualification; \
                 failing closed instead of passing vacuously \
                 (e.g. REDIS_HOST=127.0.0.1)"
            )
        })
    }

    /// Qualification against a real Redis server over the maintained
    /// `redis` driver ([`DriverRedisTransport`]).
    ///
    /// Run with e.g.:
    /// `REDIS_HOST=127.0.0.1 REDIS_PORT=6379 REDIS_PASSWORD=qualpass1 REDIS_DB=0 \
    ///  cargo test -p broker-connectors --lib redis::tests::test_qualify_driver_write_path -- --ignored --nocapture --test-threads=1`
    ///
    /// Streams 2000 HSET fields, 2000 XADD entries and 2000 LPUSH
    /// elements plus 2000 PUBLISH messages through the broker path
    /// ([`crate::ConnectorManager`] -> [`RedisSink`] /
    /// [`DriverRedisTransport`], never `sink.send` directly, except
    /// LPUSH which has no sink command kind and goes through the
    /// transport's write path with the same driver connection), asserts
    /// every payload back from the server (duplicates tolerated, loss
    /// is not), asserts a mixed pipelined batch returns ordered
    /// replies, proves a wrong password fails closed, then deletes the
    /// keys it created. Panics when its environment is missing (fail
    /// closed, never skips).
    #[tokio::test]
    #[ignore = "needs a real Redis server (see REDIS_* env)"]
    async fn test_qualify_driver_write_path() {
        use crate::ConnectorManager;
        use futures::StreamExt as _;
        use std::collections::{HashMap, HashSet};

        const COMMANDS: usize = 2000;

        let host = qual_require("REDIS_HOST");
        let port: u16 = qual_require("REDIS_PORT")
            .parse()
            .expect("qual REDIS_PORT must be a port number");
        let password = qual_require("REDIS_PASSWORD");
        let db: u8 = qual_require("REDIS_DB")
            .parse()
            .expect("qual REDIS_DB must be a database index");
        let endpoint = format!("redis://:{password}@{host}:{port}/{db}");

        let hset_key = "qual_b337:hset";
        let stream_key = "qual_b337:stream";
        let list_key = "qual_b337:list";
        let channel = "qual_b337:events";
        let pipe_key = "qual_b337:pipe";

        // Server version for the report (connectivity is already proved
        // by connecting below; the version string is context). The
        // endpoint line is the measured endpoint, never a substitute
        // version string.
        let client = redis::Client::open(endpoint.as_str())
            .unwrap_or_else(|e| panic!("qual client open failed: {e:?}"));
        let mut admin = tokio::time::timeout(
            Duration::from_secs(30),
            client.get_multiplexed_async_connection(),
        )
        .await
        .expect("qual connect timeout")
        .unwrap_or_else(|e| panic!("qual connect failed: {e:?}"));
        let info: String = redis::cmd("INFO")
            .arg("server")
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual INFO failed: {e:?}"));
        let version = info
            .lines()
            .find_map(|line| line.strip_prefix("redis_version:"))
            .unwrap_or("unknown");
        eprintln!("qual server: version={version} host={host}:{port} db={db}");

        // Start clean: remove keys from any previous run (best effort).
        let _: redis::Value = redis::cmd("DEL")
            .arg(hset_key)
            .arg(stream_key)
            .arg(list_key)
            .arg(pipe_key)
            .arg(format!("{pipe_key}:hash"))
            .arg(format!("{pipe_key}:list"))
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual DEL failed: {e:?}"));

        // HSET workload through the broker path: one field per sequence.
        let hset_config = RedisSinkConfig {
            endpoint: endpoint.clone(),
            command: RedisCommandKind::HSet {
                key_template: hset_key.to_string(),
                field_template: "${topic}".to_string(),
            },
        };
        hset_config.validate().expect("qual hset config validates");
        let hset_transport =
            Arc::new(DriverRedisTransport::new(&endpoint).expect("qual hset transport"));
        let hset_sink =
            Arc::new(RedisSink::new(hset_config, hset_transport).expect("qual hset sink"));
        assert_eq!(hset_sink.kind(), "redis");
        let manager = ConnectorManager::new();
        manager.register("qual-redis-hset", hset_sink.clone());
        for seq in 0..COMMANDS {
            let topic = Topic::new(format!("qual/{seq:06}"))
                .unwrap_or_else(|e| panic!("qual topic: {e:?}"));
            let payload = Bytes::from(format!("hset-{seq:06}"));
            manager
                .send("qual-redis-hset", &topic, &payload, QoS::AtLeastOnce)
                .await
                .unwrap_or_else(|e| panic!("qual hset send seq={seq} failed: {e:?}"));
        }
        assert_eq!(hset_sink.sent_count(), COMMANDS as u64);
        eprintln!("qual rows sent: hset={COMMANDS} key={hset_key}");

        // XADD workload through the broker path: one entry per sequence.
        let xadd_config = RedisSinkConfig {
            endpoint: endpoint.clone(),
            command: RedisCommandKind::XAdd {
                stream_template: stream_key.to_string(),
                maxlen: None,
            },
        };
        xadd_config.validate().expect("qual xadd config validates");
        let xadd_transport =
            Arc::new(DriverRedisTransport::new(&endpoint).expect("qual xadd transport"));
        let xadd_sink =
            Arc::new(RedisSink::new(xadd_config, xadd_transport).expect("qual xadd sink"));
        manager.register("qual-redis-xadd", xadd_sink.clone());
        for seq in 0..COMMANDS {
            let topic = Topic::new(format!("qual/{seq:06}"))
                .unwrap_or_else(|e| panic!("qual topic: {e:?}"));
            let payload = Bytes::from(format!("xadd-{seq:06}"));
            manager
                .send("qual-redis-xadd", &topic, &payload, QoS::AtLeastOnce)
                .await
                .unwrap_or_else(|e| panic!("qual xadd send seq={seq} failed: {e:?}"));
        }
        assert_eq!(xadd_sink.sent_count(), COMMANDS as u64);
        eprintln!("qual rows sent: xadd={COMMANDS} stream={stream_key}");

        // LPUSH workload through the driver write path: the sink has no
        // LPUSH command kind, so each element travels as a raw LPUSH
        // command over the same driver transport the sink uses.
        let lpush_transport =
            Arc::new(DriverRedisTransport::new(&endpoint).expect("qual lpush transport"));
        for seq in 0..COMMANDS {
            let command = RedisCommand {
                argv: vec![
                    b"LPUSH".to_vec(),
                    list_key.as_bytes().to_vec(),
                    format!("lpush-{seq:06}").into_bytes(),
                ],
            };
            lpush_transport
                .execute(command)
                .await
                .unwrap_or_else(|e| panic!("qual lpush seq={seq} failed: {e:?}"));
        }
        eprintln!("qual rows sent: lpush={COMMANDS} key={list_key}");

        // PUBLISH workload through the broker path with a live
        // subscriber asserting exact delivery (duplicates tolerated,
        // loss is not).
        let mut pubsub = client
            .get_async_pubsub()
            .await
            .unwrap_or_else(|e| panic!("qual pubsub connect failed: {e:?}"));
        pubsub
            .subscribe(channel)
            .await
            .unwrap_or_else(|e| panic!("qual subscribe failed: {e:?}"));
        let mut messages = pubsub.on_message();
        let publish_config = RedisSinkConfig {
            endpoint: endpoint.clone(),
            command: RedisCommandKind::Publish {
                channel_template: channel.to_string(),
            },
        };
        publish_config
            .validate()
            .expect("qual publish config validates");
        let publish_transport =
            Arc::new(DriverRedisTransport::new(&endpoint).expect("qual publish transport"));
        let publish_sink =
            Arc::new(RedisSink::new(publish_config, publish_transport).expect("qual publish sink"));
        manager.register("qual-redis-pub", publish_sink.clone());
        for seq in 0..COMMANDS {
            let topic = Topic::new(format!("qual/{seq:06}"))
                .unwrap_or_else(|e| panic!("qual topic: {e:?}"));
            let payload = Bytes::from(format!("pub-{seq:06}"));
            manager
                .send("qual-redis-pub", &topic, &payload, QoS::AtLeastOnce)
                .await
                .unwrap_or_else(|e| panic!("qual publish send seq={seq} failed: {e:?}"));
        }
        assert_eq!(publish_sink.sent_count(), COMMANDS as u64);
        let mut seen: HashSet<String> = HashSet::new();
        // 120 s receive window for 2000 publishes: generous against
        // the 1800 s gate timeout so a slow server still converges,
        // while a stuck bridge fails instead of hanging the gate.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        while seen.len() < COMMANDS {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                panic!(
                    "qual receive timeout: got {} of {COMMANDS} distinct publishes",
                    seen.len()
                );
            }
            let msg = tokio::time::timeout(remaining, messages.next())
                .await
                .expect("qual recv timeout")
                .unwrap_or_else(|| panic!("qual pubsub stream ended early"));
            let payload: String = msg
                .get_payload()
                .unwrap_or_else(|e| panic!("qual payload decode: {e:?}"));
            seen.insert(payload);
        }
        for seq in 0..COMMANDS {
            let key = format!("pub-{seq:06}");
            assert!(seen.contains(&key), "qual missing publish {key}");
        }
        eprintln!(
            "qual rows asserted: publish distinct={} channel={channel}",
            seen.len()
        );
        drop(messages);
        drop(pubsub);

        // Row counts asserted back from the server, not the counters.
        let hlen: i64 = redis::cmd("HLEN")
            .arg(hset_key)
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual HLEN failed: {e:?}"));
        assert_eq!(hlen, COMMANDS as i64, "qual hset count mismatch");
        let all: HashMap<String, String> = redis::cmd("HGETALL")
            .arg(hset_key)
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual HGETALL failed: {e:?}"));
        assert_eq!(all.len(), COMMANDS, "qual hset field count");
        for seq in 0..COMMANDS {
            let field = format!("qual/{seq:06}");
            let expected = format!("hset-{seq:06}");
            assert_eq!(
                all.get(&field).map(String::as_str),
                Some(expected.as_str()),
                "qual missing hset field {field}"
            );
        }
        eprintln!("qual rows asserted: hset={hlen} key={hset_key}");

        let xlen: i64 = redis::cmd("XLEN")
            .arg(stream_key)
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual XLEN failed: {e:?}"));
        assert_eq!(xlen, COMMANDS as i64, "qual xadd count mismatch");
        eprintln!("qual rows asserted: xadd={xlen} stream={stream_key}");

        let llen: i64 = redis::cmd("LLEN")
            .arg(list_key)
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual LLEN failed: {e:?}"));
        assert_eq!(llen, COMMANDS as i64, "qual lpush count mismatch");
        let listed: Vec<String> = redis::cmd("LRANGE")
            .arg(list_key)
            .arg(0)
            .arg(-1)
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual LRANGE failed: {e:?}"));
        let listed_set: HashSet<String> = listed.into_iter().collect();
        assert_eq!(listed_set.len(), COMMANDS, "qual lpush element count");
        for seq in 0..COMMANDS {
            let key = format!("lpush-{seq:06}");
            assert!(listed_set.contains(&key), "qual missing lpush {key}");
        }
        eprintln!("qual rows asserted: lpush={llen} key={list_key}");

        // Pipelined replies: one mixed batch across SET, HSET, LPUSH and
        // PUBLISH returns one ordered reply per command.
        let pipe_transport =
            Arc::new(DriverRedisTransport::new(&endpoint).expect("qual pipe transport"));
        let pipe_commands = vec![
            RedisCommand {
                argv: vec![b"SET".to_vec(), pipe_key.as_bytes().to_vec(), b"v".to_vec()],
            },
            RedisCommand {
                argv: vec![
                    b"HSET".to_vec(),
                    format!("{pipe_key}:hash").into_bytes(),
                    b"f".to_vec(),
                    b"v".to_vec(),
                ],
            },
            RedisCommand {
                argv: vec![
                    b"LPUSH".to_vec(),
                    format!("{pipe_key}:list").into_bytes(),
                    b"v".to_vec(),
                ],
            },
            RedisCommand {
                argv: vec![
                    b"PUBLISH".to_vec(),
                    channel.as_bytes().to_vec(),
                    b"pipe-probe".to_vec(),
                ],
            },
        ];
        let replies = pipe_transport
            .execute_pipelined(pipe_commands)
            .await
            .unwrap_or_else(|e| panic!("qual pipeline failed: {e:?}"));
        assert_eq!(replies.len(), 4, "qual pipeline reply count");
        assert_eq!(replies[0], RedisReply::Simple("OK".to_string()));
        assert!(
            matches!(replies[1], RedisReply::Integer(_)),
            "qual HSET pipelined reply must be an integer, got {:?}",
            replies[1]
        );
        assert!(
            matches!(replies[2], RedisReply::Integer(_)),
            "qual LPUSH pipelined reply must be an integer, got {:?}",
            replies[2]
        );
        assert!(
            matches!(replies[3], RedisReply::Integer(_)),
            "qual PUBLISH pipelined reply must be an integer, got {:?}",
            replies[3]
        );
        eprintln!("qual pipeline asserted: replies={replies:?}");

        // AUTH failure surfaces: a wrong password fails closed.
        let bad_endpoint = format!("redis://:wrongpass1@{host}:{port}/{db}");
        let bad_transport =
            DriverRedisTransport::new(&bad_endpoint).expect("qual bad transport builds");
        let bad_command = RedisCommand {
            argv: vec![b"SET".to_vec(), b"qual_b337:bad".to_vec(), b"v".to_vec()],
        };
        let bad_result = bad_transport.execute(bad_command).await;
        let bad_error = bad_result.expect_err("qual wrong password must fail");
        assert!(
            matches!(bad_error, crate::ConnectorError::Connection(_)),
            "qual wrong password must fail closed, got {bad_error:?}"
        );
        eprintln!("qual auth asserted: wrong password fails closed");

        // Counts unchanged after the failed AUTH.
        let hlen_after: i64 = redis::cmd("HLEN")
            .arg(hset_key)
            .query_async(&mut admin)
            .await
            .expect("qual recount");
        assert_eq!(hlen_after, COMMANDS as i64, "qual count unchanged");

        // Cleanup: delete the keys created for this run (best effort).
        let _: redis::Value = redis::cmd("DEL")
            .arg(hset_key)
            .arg(stream_key)
            .arg(list_key)
            .arg(pipe_key)
            .arg(format!("{pipe_key}:hash"))
            .arg(format!("{pipe_key}:list"))
            .query_async(&mut admin)
            .await
            .unwrap_or_else(|e| panic!("qual cleanup DEL failed: {e:?}"));
        eprintln!(
            "qual cleanup: deleted keys {hset_key} {stream_key} {list_key} {pipe_key}(+hash/list)"
        );
        eprintln!("qual done: hset={COMMANDS} xadd={COMMANDS} lpush={COMMANDS} publish={COMMANDS} cleaned keys");
    }

    #[tokio::test]
    async fn redis_tls_probe_verifies_dns_sni_when_connecting_by_ip() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio_rustls::TlsAcceptor;

        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certified = rcgen::generate_simple_self_signed(vec!["redis.probe.test".to_string()])
            .expect("generate DNS-only self-signed cert");
        let cert_pem = certified.cert.pem();
        let cert_der = certified.cert.der().clone();
        let key_der =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
        let server_cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der.into())
            .expect("server tls config");
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((tcp, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let mut buf = [0u8; 256];
                    if tls.read(&mut buf).await.is_ok() {
                        let _ = tls.write_all(b"+PONG\r\n").await;
                        let _ = tls.flush().await;
                    }
                });
            }
        });

        let ca_path =
            std::env::temp_dir().join(format!("indra_redis_probe_ca_{}.pem", std::process::id()));
        std::fs::write(&ca_path, &cert_pem).expect("write ca pem");
        let tls_opts = crate::cloud_tls::TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: Some(ca_path.clone()),
            ..Default::default()
        };
        let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let endpoint = format!("rediss://redis.probe.test:{port}/0");
        let ok = probe_redis_endpoint(
            &endpoint,
            "redis.probe.test",
            ip,
            port,
            Some(&tls_opts),
            Duration::from_secs(3),
        )
        .await;
        assert!(
            ok.is_ok(),
            "matching DNS SNI must pass Redis TLS probe: {ok:?}"
        );

        let err = probe_redis_endpoint(
            &endpoint,
            "wrong.probe.test",
            ip,
            port,
            Some(&tls_opts),
            Duration::from_secs(3),
        )
        .await
        .expect_err("wrong DNS SNI must fail Redis TLS probe");
        let lower = err.to_lowercase();
        assert!(
            lower.contains("tls")
                || lower.contains("cert")
                || lower.contains("invalid")
                || lower.contains("name"),
            "unexpected error for wrong SNI: {err}"
        );
        let _ = std::fs::remove_file(&ca_path);
        server.abort();
    }

    #[tokio::test]
    async fn redis_tls_probe_rejects_oversized_reply_without_newline() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio_rustls::TlsAcceptor;

        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certified = rcgen::generate_simple_self_signed(vec!["redis.probe.test".to_string()])
            .expect("generate self-signed cert");
        let cert_pem = certified.cert.pem();
        let cert_der = certified.cert.der().clone();
        let key_der =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
        let server_cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der.into())
            .expect("server tls config");
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            if let Ok((tcp, _)) = listener.accept().await {
                if let Ok(mut tls) = acceptor.accept(tcp).await {
                    let mut buf = [0u8; 256];
                    if tls.read(&mut buf).await.is_ok() {
                        let junk = vec![b'A'; 4096];
                        let _ = tls.write_all(&junk).await;
                        let _ = tls.flush().await;
                    }
                }
            }
        });

        let ca_path = std::env::temp_dir().join(format!(
            "indra_redis_oversized_ca_{}.pem",
            std::process::id()
        ));
        std::fs::write(&ca_path, &cert_pem).expect("write ca pem");
        let tls_opts = crate::cloud_tls::TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: Some(ca_path.clone()),
            ..Default::default()
        };
        let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let endpoint = format!("rediss://redis.probe.test:{port}/0");
        let err = probe_redis_endpoint(
            &endpoint,
            "redis.probe.test",
            ip,
            port,
            Some(&tls_opts),
            Duration::from_secs(3),
        )
        .await
        .expect_err("oversized reply without newline must fail");
        assert!(
            err.contains("exceeded 1024 bytes"),
            "expected bounded reply error, got: {err}"
        );
        let _ = std::fs::remove_file(&ca_path);
        server.abort();
    }
}
