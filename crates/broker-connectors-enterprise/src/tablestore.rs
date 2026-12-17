//! Alibaba Cloud Tablestore (OTS) wide-column sink (INDRA-190).
//!
//! Buffers MQTT events and writes them with `POST /BatchWriteRow`
//! as `RowChange` put-rows: primary-key columns plus attribute columns
//! with millisecond timestamps. Field sources (`${client_id}`,
//! `${topic}`, `${timestamp}`, `${payload.<dotted>}`) coerce into the
//! declared OTS types (String, Integer, Double, Boolean, Binary).
//!
//! Authentication is the clean-room OTS HTTP signature below
//! (HMAC-SHA1 over the canonicalized `x-ots-*` headers plus the body
//! Content-MD5). Partial failures isolate per row: only entries whose
//! `is_ok` is false (e.g. `OTSRowOperationFailed`, `OTSTimeout`)
//! requeue; the rest commit. Batching, restore-on-failure and backoff
//! reuse the shared [`broker_connectors::BatchQueue`] / [`broker_connectors::BackoffState`]
//! helpers.

use async_trait::async_trait;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::tablestore_ots::{
    execute_batch_write, execute_timeseries_write, resolve_timeseries_row,
    validate_timeseries_config, MetaUpdateMode, OtsTimeseriesRow, TimeseriesConfig,
};
use broker_connectors::{now_millis, BackoffState, BatchQueue, ConnectorError, Result, Sink};

pub use crate::tablestore_ots::{content_md5_b64, BATCH_WRITE_ROW_PATH, OTS_API_VERSION};

/// Primary-key column type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PrimaryKeyType {
    String,
    Integer,
    Binary,
}

/// Attribute column type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttributeColumnType {
    String,
    Integer,
    Double,
    Boolean,
    Binary,
}

/// One primary-key column mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrimaryKeyMapping {
    /// Column name.
    pub name: String,
    /// Field source (`${client_id}`, `${topic}`, `${payload.a.b}`).
    pub source: String,
    /// OTS primary-key type.
    pub data_type: PrimaryKeyType,
}

/// One attribute column mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributeColumnMapping {
    /// Column name.
    pub name: String,
    /// Field source (`${payload.temperature}`, ...).
    pub source: String,
    /// OTS attribute type.
    pub data_type: AttributeColumnType,
}

fn default_batch_size() -> Option<usize> {
    Some(200)
}

/// Default outer backlog ceiling: 10_000 rows (fifty 200-row
/// BatchWriteRow flushes) so a burst or a stalled endpoint cannot grow
/// the queue without bound, while steady throughput still fits in
/// memory (10_000 small JSON records stay well under tens of MiB).
fn default_buffer_capacity_10k() -> Option<usize> {
    Some(10_000)
}

/// Tablestore sink configuration. Every limit is optional with a
/// finite default; `None` on the batch knob below is an explicit
/// operator opt-in to unbounded (the code never chooses it), with zero
/// clamped ceilings. The outer backlog (`buffer_capacity`) is always
/// bounded: `None` means the finite default below, never unlimited.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablestoreSinkConfig {
    /// OTS instance endpoint, e.g.
    /// `https://myinstance.cn-hangzhou.ots.aliyuncs.com`.
    pub endpoint: String,
    /// Tablestore instance identifier.
    pub instance_name: String,
    /// Target wide-column table name.
    pub table_name: String,
    /// Alibaba Cloud Access Key ID.
    pub access_key_id: String,
    /// Alibaba Cloud Access Key Secret.
    pub access_key_secret: String,
    /// Primary-key column mappings (non-empty).
    pub primary_keys: Vec<PrimaryKeyMapping>,
    /// Attribute column mappings.
    #[serde(default)]
    pub attribute_columns: Vec<AttributeColumnMapping>,
    /// Measurement name from the action. It is stored on every row as
    /// the `measurement` attribute, so the accepted value reaches the
    /// BatchWriteRow body instead of being ignored.
    pub measurement: String,
    /// Flush trigger row count (default 200: the BatchWriteRow
    /// per-call ceiling; `None` is an explicit operator opt-in to
    /// unbounded, never the code's choice).
    #[serde(default = "default_batch_size")]
    pub batch_size: Option<usize>,
    /// In-memory row backlog ceiling (`None` = default 10_000 rows:
    /// fifty 200-row flushes, bounding worst-case backlog memory while
    /// absorbing bursts; an old stored configuration without this field
    /// parses to the same default, so stored configuration keeps
    /// working. When full the sink fails closed with a connection error
    /// instead of growing without bound or shedding rows silently).
    #[serde(default = "default_buffer_capacity_10k")]
    pub buffer_capacity: Option<usize>,
    /// Linger flush window in ms (default 100: enough for a 200-row
    /// BatchWriteRow batch to fill under burst while keeping
    /// interactive flush latency far below one MQTT keep-alive tick
    /// without busy-looping the rule worker).
    #[serde(default = "default_linger_ms")]
    pub linger_ms: Option<u64>,
    /// Request timeout in ms (default 5000: per-request ceiling so an
    /// unreachable endpoint fails closed instead of stalling the rule
    /// worker).
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

fn default_linger_ms() -> Option<u64> {
    // Reason: 100 ms lets a 200-row BatchWriteRow batch fill under
    // burst while keeping interactive flush latency far below one
    // MQTT keep-alive tick without busy-looping the rule worker.
    Some(100)
}

/// Selective-retry bound: at most 4 re-attempts of failed rows per
/// flush. Reason: 4 retries ride out transient OTSTimeout /
/// OTSRowOperationFailed / throttle bursts without retrying forever
/// against a persistently failing row set.
const MAX_SELECTIVE_RETRIES: usize = 4;

/// First selective-retry delay in ms. Reason: 100 ms floor keeps a
/// hot row-set retry interactive while giving the service a chance
/// to shed the throttle.
const RETRY_BASE_DELAY_MS: u64 = 100;

/// Selective-retry delay ceiling in ms. Reason: 2 s ceiling keeps
/// the retry loop interactive while the fail-fast breaker covers
/// longer outages.
const RETRY_MAX_DELAY_MS: u64 = 2_000;

/// Exponential backoff for selective-row retries: 100 ms doubling
/// per attempt capped at 2 s (see `RETRY_BASE_DELAY_MS` /
/// `RETRY_MAX_DELAY_MS` for reasons).
fn selective_retry_delay(attempt: usize) -> Duration {
    let grown = RETRY_BASE_DELAY_MS
        .saturating_mul(2u64.saturating_pow(attempt.min(10) as u32))
        .min(RETRY_MAX_DELAY_MS);
    Duration::from_millis(grown.max(1))
}

impl TablestoreSinkConfig {
    pub fn timeout(&self) -> Duration {
        // Reason: 5 s per-request ceiling so an unreachable endpoint
        // fails closed instead of stalling the rule worker.
        Duration::from_millis(self.timeout_ms.unwrap_or(5000).max(1))
    }

    /// Validate common endpoint, credentials, table, and queue bounds.
    pub fn validate_base(&self) -> Result<()> {
        if !self.endpoint.starts_with("http://") && !self.endpoint.starts_with("https://") {
            return Err(ConnectorError::Dispatch(format!(
                "tablestore endpoint must be http(s): {:?}",
                self.endpoint
            )));
        }
        for (name, val, trim) in [
            ("instance_name", self.instance_name.as_str(), true),
            ("table_name", self.table_name.as_str(), true),
            ("access_key_id", self.access_key_id.as_str(), true),
            ("access_key_secret", self.access_key_secret.as_str(), false),
        ] {
            let empty = if trim {
                val.trim().is_empty()
            } else {
                val.is_empty()
            };
            if empty {
                return Err(ConnectorError::Dispatch(format!(
                    "tablestore {name} must not be empty"
                )));
            }
        }
        if self.batch_size == Some(0) {
            return Err(ConnectorError::Dispatch(
                "tablestore batch_size must be >= 1".to_string(),
            ));
        }
        if self.buffer_capacity == Some(0) {
            return Err(ConnectorError::Dispatch(
                "tablestore buffer_capacity must be >= 1".to_string(),
            ));
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_base()?;
        if self.measurement.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "tablestore measurement must not be empty".to_string(),
            ));
        }
        if self.primary_keys.is_empty() {
            return Err(ConnectorError::Dispatch(
                "tablestore primary_keys must not be empty".to_string(),
            ));
        }
        for pk in &self.primary_keys {
            validate_mapping(&pk.name, &pk.source, "primary_keys")?;
        }
        for attr in &self.attribute_columns {
            validate_mapping(&attr.name, &attr.source, "attribute_columns")?;
        }
        Ok(())
    }

    pub(crate) fn effective_batch_size(&self) -> usize {
        self.batch_size.unwrap_or(usize::MAX).max(1)
    }

    /// Outer backlog ceiling (default 10_000 rows: fifty 200-row
    /// flushes, bounding worst-case backlog memory while absorbing
    /// bursts; `None` means this finite default, never unlimited).
    pub(crate) fn effective_buffer(&self) -> usize {
        self.buffer_capacity.unwrap_or(10_000).max(1)
    }

    pub(crate) fn linger(&self) -> Duration {
        // Reason: same 100 ms batching window as `default_linger_ms`
        // above — fills a 200-row BatchWriteRow under burst without
        // busy-looping the rule worker.
        Duration::from_millis(self.linger_ms.unwrap_or(100).max(1))
    }
}

fn validate_mapping(name: &str, source: &str, what: &str) -> Result<()> {
    if name.trim().is_empty() {
        return Err(ConnectorError::Dispatch(format!(
            "tablestore {what} name must not be empty"
        )));
    }
    parse_source(source)
        .map(|_| ())
        .map_err(|e| ConnectorError::Dispatch(format!("tablestore {what} {name:?}: {e}")))
}

// ---------------------------------------------------------------------------
// Field sources + type coercion.
// ---------------------------------------------------------------------------

/// Parsed `${...}` field source.
#[derive(Debug, Clone, PartialEq, Eq)]
enum FieldSource {
    ClientId,
    Topic,
    Timestamp,
    Payload(Vec<String>),
}

/// Parse a mapping source: `${client_id}`, `${topic}`,
/// `${timestamp}`, or `${payload.<dotted.path>}`. Anything else is a
/// dispatch error so typos fail loudly at buffer time.
fn parse_source(source: &str) -> std::result::Result<FieldSource, String> {
    let inner = source
        .strip_prefix("${")
        .and_then(|s| s.strip_suffix('}'))
        .ok_or_else(|| format!("source must be a ${{...}} reference: {source:?}"))?;
    if inner.is_empty() {
        return Err(format!("empty source reference: {source:?}"));
    }
    match inner {
        "client_id" => Ok(FieldSource::ClientId),
        "topic" => Ok(FieldSource::Topic),
        "timestamp" => Ok(FieldSource::Timestamp),
        _ => match inner.strip_prefix("payload.") {
            Some(path) if !path.is_empty() => Ok(FieldSource::Payload(
                path.split('.').map(str::to_string).collect(),
            )),
            _ => Err(format!("unknown source reference: {source:?}")),
        },
    }
}

/// Extract `client_id` from a JSON payload object (empty when absent,
/// mirroring the SQL projection convention).
fn payload_client_id(payload: &serde_json::Value) -> String {
    payload
        .get("client_id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string()
}

/// Resolve a parsed source against the event.
fn resolve_source(
    source: &FieldSource,
    topic: &str,
    payload: &serde_json::Value,
    millis: i64,
) -> serde_json::Value {
    match source {
        FieldSource::ClientId => serde_json::Value::String(payload_client_id(payload)),
        FieldSource::Topic => serde_json::Value::String(topic.to_string()),
        FieldSource::Timestamp => serde_json::Value::Number(millis.into()),
        FieldSource::Payload(path) => {
            let mut current = payload;
            for segment in path {
                match current.get(segment) {
                    Some(next) => current = next,
                    None => return serde_json::Value::Null,
                }
            }
            current.clone()
        }
    }
}

/// Coerced OTS column value.
#[derive(Debug, Clone, PartialEq)]
pub enum OtsValue {
    String(String),
    Integer(i64),
    Double(f64),
    Boolean(bool),
    Binary(Vec<u8>),
}

impl OtsValue {
    /// OTS type tag used in the wire encoding.
    pub fn type_tag(&self) -> &'static str {
        match self {
            OtsValue::String(_) => "string",
            OtsValue::Integer(_) => "integer",
            OtsValue::Double(_) => "double",
            OtsValue::Boolean(_) => "boolean",
            OtsValue::Binary(_) => "binary",
        }
    }

    /// JSON-safe rendering (binary rides base64).
    pub fn wire_value(&self) -> serde_json::Value {
        match self {
            OtsValue::String(s) => serde_json::Value::String(s.clone()),
            OtsValue::Integer(i) => serde_json::json!(*i),
            OtsValue::Double(f) => serde_json::json!(*f),
            OtsValue::Boolean(b) => serde_json::Value::Bool(*b),
            OtsValue::Binary(bytes) => {
                use base64::Engine;
                serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
            }
        }
    }
}

fn coerce_pk(value: &serde_json::Value, data_type: PrimaryKeyType, name: &str) -> Result<OtsValue> {
    match data_type {
        PrimaryKeyType::String => value
            .as_str()
            .map(|s| OtsValue::String(s.to_string()))
            .ok_or_else(|| {
                ConnectorError::Dispatch(format!(
                    "tablestore primary key {name:?} needs a JSON string"
                ))
            }),
        PrimaryKeyType::Integer => as_integer(value).map(OtsValue::Integer).ok_or_else(|| {
            ConnectorError::Dispatch(format!(
                "tablestore primary key {name:?} needs a JSON integer"
            ))
        }),
        PrimaryKeyType::Binary => value
            .as_str()
            .map(decode_binary)
            .transpose()?
            .ok_or_else(|| {
                ConnectorError::Dispatch(format!(
                    "tablestore primary key {name:?} needs a base64 JSON string"
                ))
            })
            .map(OtsValue::Binary),
    }
}

fn coerce_attr(
    value: &serde_json::Value,
    data_type: AttributeColumnType,
    name: &str,
) -> Result<OtsValue> {
    match data_type {
        // A string column renders JSON scalars as text, so a numeric
        // payload value travels instead of failing the batch.
        AttributeColumnType::String => match value {
            serde_json::Value::String(text) => Ok(OtsValue::String(text.clone())),
            serde_json::Value::Number(number) => Ok(OtsValue::String(number.to_string())),
            serde_json::Value::Bool(flag) => Ok(OtsValue::String(flag.to_string())),
            _ => Err(ConnectorError::Dispatch(format!(
                "tablestore attribute {name:?} needs a JSON string"
            ))),
        },
        AttributeColumnType::Integer => as_integer(value).map(OtsValue::Integer).ok_or_else(|| {
            ConnectorError::Dispatch(format!(
                "tablestore attribute {name:?} needs a JSON integer"
            ))
        }),
        AttributeColumnType::Double => value.as_f64().map(OtsValue::Double).ok_or_else(|| {
            ConnectorError::Dispatch(format!("tablestore attribute {name:?} needs a JSON number"))
        }),
        AttributeColumnType::Boolean => value.as_bool().map(OtsValue::Boolean).ok_or_else(|| {
            ConnectorError::Dispatch(format!(
                "tablestore attribute {name:?} needs a JSON boolean"
            ))
        }),
        AttributeColumnType::Binary => value
            .as_str()
            .map(decode_binary)
            .transpose()?
            .ok_or_else(|| {
                ConnectorError::Dispatch(format!(
                    "tablestore attribute {name:?} needs a base64 JSON string"
                ))
            })
            .map(OtsValue::Binary),
    }
}

/// Integers accept whole-valued floats (1.0 -> 1); anything else fails.
fn as_integer(value: &serde_json::Value) -> Option<i64> {
    match value {
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(i)
            } else if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 {
                    Some(f as i64)
                } else {
                    None
                }
            } else {
                None
            }
        }
        _ => None,
    }
}

fn decode_binary(text: &str) -> Result<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .map_err(|e| ConnectorError::Dispatch(format!("tablestore binary is not base64: {e}")))
}

// ---------------------------------------------------------------------------
// BatchWriteRow row model.
// ---------------------------------------------------------------------------

/// One resolved put-row: coerced primary keys + attributes.
#[derive(Debug, Clone)]
pub struct OtsRow {
    pub primary_keys: Vec<(String, OtsValue)>,
    pub attributes: Vec<(String, OtsValue)>,
    pub timestamp_ms: i64,
}

// ---------------------------------------------------------------------------
// Transport.
// ---------------------------------------------------------------------------

/// Scripted outcome for the mock transport.
#[derive(Debug, Clone)]
pub enum MockTablestoreOutcome {
    Accepted,
    /// Rows failing transiently (requeued selectively).
    PartialFailed(Vec<usize>),
    /// Whole-batch throttle (retries everything).
    Throttled,
    /// Terminal dispatch failure.
    Terminal(String),
    /// Transport failure (retries in-loop).
    ConnectionError(String),
}

#[async_trait]
pub trait TablestoreTransport: Send + Sync {
    /// Write one wide-column batch; returns the positions of failed rows.
    async fn batch_write(&self, table: &str, rows: Vec<OtsRow>) -> Result<Vec<usize>>;

    /// Write one timeseries batch; returns the positions of failed rows.
    async fn timeseries_write(
        &self,
        table: &str,
        rows: Vec<OtsTimeseriesRow>,
        meta_update_mode: MetaUpdateMode,
    ) -> Result<Vec<usize>>;
}

/// In-memory transport with scripted outcomes (tests, dry runs).
#[derive(Debug, Default)]
pub struct MockTablestoreTransport {
    scripted: parking_lot::Mutex<std::collections::VecDeque<MockTablestoreOutcome>>,
    captured: parking_lot::Mutex<Vec<Vec<OtsRow>>>,
    calls: AtomicU64,
}

impl MockTablestoreTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_outcome(&self, outcome: MockTablestoreOutcome) {
        self.scripted.lock().push_back(outcome);
    }

    pub fn captured(&self) -> Vec<Vec<OtsRow>> {
        self.captured.lock().clone()
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl TablestoreTransport for MockTablestoreTransport {
    async fn batch_write(&self, _table: &str, rows: Vec<OtsRow>) -> Result<Vec<usize>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.captured.lock().push(rows);
        match self.scripted.lock().pop_front() {
            None | Some(MockTablestoreOutcome::Accepted) => Ok(Vec::new()),
            Some(MockTablestoreOutcome::PartialFailed(failed)) => Ok(failed),
            Some(MockTablestoreOutcome::Throttled) => Err(ConnectorError::Connection(
                "mock tablestore throttled".to_string(),
            )),
            Some(MockTablestoreOutcome::Terminal(message)) => {
                Err(ConnectorError::Dispatch(message))
            }
            Some(MockTablestoreOutcome::ConnectionError(message)) => {
                Err(ConnectorError::Connection(message))
            }
        }
    }

    async fn timeseries_write(
        &self,
        _table: &str,
        _rows: Vec<OtsTimeseriesRow>,
        _meta_update_mode: MetaUpdateMode,
    ) -> Result<Vec<usize>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.scripted.lock().pop_front() {
            None | Some(MockTablestoreOutcome::Accepted) => Ok(Vec::new()),
            Some(MockTablestoreOutcome::PartialFailed(failed)) => Ok(failed),
            Some(MockTablestoreOutcome::Throttled) => Err(ConnectorError::Connection(
                "mock tablestore throttled".to_string(),
            )),
            Some(MockTablestoreOutcome::Terminal(message)) => {
                Err(ConnectorError::Dispatch(message))
            }
            Some(MockTablestoreOutcome::ConnectionError(message)) => {
                Err(ConnectorError::Connection(message))
            }
        }
    }
}

/// HTTP transport: OTS Protobuf & PlainBuffer over HTTP POST with
/// `x-ots-*` canonical HMAC-SHA1 signing.
pub struct HttpTablestoreTransport {
    config: TablestoreSinkConfig,
    client: reqwest::Client,
    timeout: Duration,
    sts_token: Option<String>,
}

impl HttpTablestoreTransport {
    pub fn new(config: &TablestoreSinkConfig, client: reqwest::Client) -> Result<Self> {
        config.validate()?;
        let timeout = config.timeout();
        Ok(Self {
            config: config.clone(),
            client,
            timeout,
            sts_token: None,
        })
    }

    /// Build an HTTP transport for timeseries mode without requiring wide-column PKs.
    pub fn new_timeseries(
        config: &TablestoreSinkConfig,
        client: reqwest::Client,
        sts_token: Option<String>,
    ) -> Result<Self> {
        config.validate_base()?;
        let timeout = config.timeout();
        Ok(Self {
            config: config.clone(),
            client,
            timeout,
            sts_token,
        })
    }

    /// Attach an optional STS security token for wide-column or timeseries requests.
    pub fn with_sts_token(mut self, sts_token: Option<String>) -> Self {
        self.sts_token = sts_token;
        self
    }

    /// Per-request timeout wired from `TablestoreSinkConfig::timeout`.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }
}

#[async_trait]
impl TablestoreTransport for HttpTablestoreTransport {
    async fn batch_write(&self, table: &str, rows: Vec<OtsRow>) -> Result<Vec<usize>> {
        execute_batch_write(
            &self.client,
            &self.config,
            self.sts_token.as_deref(),
            self.timeout,
            table,
            &rows,
        )
        .await
    }

    async fn timeseries_write(
        &self,
        table: &str,
        rows: Vec<OtsTimeseriesRow>,
        meta_update_mode: MetaUpdateMode,
    ) -> Result<Vec<usize>> {
        execute_timeseries_write(
            &self.client,
            &self.config,
            self.sts_token.as_deref(),
            self.timeout,
            table,
            &rows,
            meta_update_mode,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// Sink.
// ---------------------------------------------------------------------------

/// One buffered event: raw topic + parsed JSON payload.
#[derive(Debug, Clone)]
struct TablestoreRow {
    topic: String,
    payload: serde_json::Value,
}

/// Tablestore sink: buffers events, writes typed batches with
/// selective failed-row requeue.
pub struct TablestoreSink {
    config: TablestoreSinkConfig,
    timeseries: Option<TimeseriesConfig>,
    transport: Arc<dyn TablestoreTransport>,
    buffer: parking_lot::Mutex<BatchQueue<TablestoreRow>>,
    backoff: parking_lot::Mutex<BackoffState>,
    sent_batches: AtomicU64,
    sent_records: AtomicU64,
}

impl TablestoreSink {
    pub fn new(
        config: TablestoreSinkConfig,
        transport: Arc<dyn TablestoreTransport>,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            buffer: parking_lot::Mutex::new(BatchQueue::with_capacity(
                config.effective_batch_size(),
                config.linger(),
                config.effective_buffer(),
            )),
            config,
            timeseries: None,
            transport,
            backoff: parking_lot::Mutex::new(BackoffState::default()),
            sent_batches: AtomicU64::new(0),
            sent_records: AtomicU64::new(0),
        })
    }

    /// Build a Tablestore sink configured for timeseries (`PutTimeseriesData`).
    pub fn new_timeseries(
        config: TablestoreSinkConfig,
        timeseries: TimeseriesConfig,
        transport: Arc<dyn TablestoreTransport>,
    ) -> Result<Self> {
        config.validate_base()?;
        validate_timeseries_config(&timeseries)?;
        Ok(Self {
            buffer: parking_lot::Mutex::new(BatchQueue::with_capacity(
                config.effective_batch_size(),
                config.linger(),
                config.effective_buffer(),
            )),
            config,
            timeseries: Some(timeseries),
            transport,
            backoff: parking_lot::Mutex::new(BackoffState::default()),
            sent_batches: AtomicU64::new(0),
            sent_records: AtomicU64::new(0),
        })
    }

    pub fn config(&self) -> &TablestoreSinkConfig {
        &self.config
    }

    pub fn sent_batches(&self) -> u64 {
        self.sent_batches.load(Ordering::Relaxed)
    }

    pub fn sent_records(&self) -> u64 {
        self.sent_records.load(Ordering::Relaxed)
    }

    pub fn buffered_rows(&self) -> usize {
        self.buffer.lock().len()
    }

    /// Resolve one buffered event into a typed put-row.
    fn resolve_row(&self, event: &TablestoreRow, millis: i64) -> Result<OtsRow> {
        let mut primary_keys = Vec::with_capacity(self.config.primary_keys.len());
        for mapping in &self.config.primary_keys {
            let source = parse_source(&mapping.source).map_err(ConnectorError::Dispatch)?;
            let value = resolve_source(&source, &event.topic, &event.payload, millis);
            primary_keys.push((
                mapping.name.clone(),
                coerce_pk(&value, mapping.data_type, &mapping.name)?,
            ));
        }
        let mut attributes = Vec::with_capacity(self.config.attribute_columns.len() + 1);
        for mapping in &self.config.attribute_columns {
            let source = parse_source(&mapping.source).map_err(ConnectorError::Dispatch)?;
            let value = resolve_source(&source, &event.topic, &event.payload, millis);
            attributes.push((
                mapping.name.clone(),
                coerce_attr(&value, mapping.data_type, &mapping.name)?,
            ));
        }
        // The accepted action `measurement` travels as an attribute, so
        // the BatchWriteRow body carries the configured value.
        attributes.push((
            "measurement".to_string(),
            OtsValue::String(self.config.measurement.clone()),
        ));
        Ok(OtsRow {
            primary_keys,
            attributes,
            timestamp_ms: millis,
        })
    }

    /// Flush buffered events (no-op when empty). Failed rows requeue
    /// selectively; throttles retry everything; terminal outcomes
    /// restore the pending set and propagate.
    pub async fn flush(&self) -> Result<()> {
        self.backoff.lock().check()?;
        let (events, oldest) = {
            let mut buffer = self.buffer.lock();
            buffer.take_batch()
        };
        if events.is_empty() {
            return Ok(());
        }
        let mut guard = broker_connectors::BatchGuard::new(events, {
            let buffer = &self.buffer;
            move |rows| {
                let mut buffer = buffer.lock();
                buffer.restore(rows, oldest);
            }
        });
        let millis = now_millis();
        let mut wide_pending = Vec::new();
        let mut ts_pending = Vec::new();
        if let Some(ts_cfg) = &self.timeseries {
            ts_pending.reserve(guard.len());
            for event in guard.rows() {
                match resolve_timeseries_row(ts_cfg, &event.topic, &event.payload, millis) {
                    Ok(row) => ts_pending.push((event.clone(), row)),
                    Err(error) => {
                        self.backoff.lock().failure();
                        return Err(error);
                    }
                }
            }
        } else {
            wide_pending.reserve(guard.len());
            for event in guard.rows() {
                match self.resolve_row(event, millis) {
                    Ok(row) => wide_pending.push((event.clone(), row)),
                    Err(error) => {
                        self.backoff.lock().failure();
                        return Err(error);
                    }
                }
            }
        }
        let total = (wide_pending.len() + ts_pending.len()) as u64;
        let mut attempt = 0usize;
        loop {
            let outcome = if let Some(ts_cfg) = &self.timeseries {
                let rows: Vec<OtsTimeseriesRow> =
                    ts_pending.iter().map(|(_, r)| r.clone()).collect();
                self.transport
                    .timeseries_write(&self.config.table_name, rows, ts_cfg.meta_update_model)
                    .await
            } else {
                let rows: Vec<OtsRow> = wide_pending.iter().map(|(_, r)| r.clone()).collect();
                self.transport
                    .batch_write(&self.config.table_name, rows)
                    .await
            };
            match outcome {
                Ok(failed) if failed.is_empty() => {
                    guard.complete();
                    self.backoff.lock().success();
                    self.sent_batches.fetch_add(1, Ordering::Relaxed);
                    self.sent_records.fetch_add(total, Ordering::Relaxed);
                    return Ok(());
                }
                Ok(failed) => {
                    if attempt >= MAX_SELECTIVE_RETRIES {
                        self.backoff.lock().failure();
                        return Err(ConnectorError::Connection(format!(
                            "tablestore {} rows still failing after {attempt} selective retries",
                            failed.len()
                        )));
                    }
                    attempt += 1;
                    tokio::time::sleep(selective_retry_delay(attempt)).await;
                    if self.timeseries.is_some() {
                        ts_pending = failed
                            .into_iter()
                            .filter_map(|i| ts_pending.get(i).cloned())
                            .collect();
                        guard.update_rows(ts_pending.iter().map(|(e, _)| e.clone()).collect());
                    } else {
                        wide_pending = failed
                            .into_iter()
                            .filter_map(|i| wide_pending.get(i).cloned())
                            .collect();
                        guard.update_rows(wide_pending.iter().map(|(e, _)| e.clone()).collect());
                    }
                }
                Err(ConnectorError::Connection(message)) => {
                    self.backoff.lock().failure();
                    return Err(ConnectorError::Connection(message));
                }
                Err(e) => {
                    self.backoff.lock().failure();
                    return Err(e);
                }
            }
        }
    }

    /// Validate + buffer one event. Returns true when the batch is
    /// full or stale (caller flushes).
    fn buffer_row(&self, topic: &Topic, payload: &Bytes, _qos: QoS) -> Result<bool> {
        if topic.as_str().is_empty() {
            return Err(ConnectorError::Dispatch(
                "tablestore row requires a non-empty topic".to_string(),
            ));
        }
        if self.buffer.lock().len() >= self.config.effective_buffer() {
            return Err(ConnectorError::Connection(
                "tablestore buffer limit reached".to_string(),
            ));
        }
        let text = std::str::from_utf8(payload).map_err(|_| {
            ConnectorError::Dispatch("tablestore payload must be UTF-8".to_string())
        })?;
        let parsed: serde_json::Value = serde_json::from_str(text)
            .map_err(|_| ConnectorError::Dispatch("tablestore payload must be JSON".to_string()))?;
        let mut buffer = self.buffer.lock();
        Ok(buffer.push(TablestoreRow {
            topic: topic.as_str().to_string(),
            payload: parsed,
        }))
    }
}

#[async_trait]
impl Sink for TablestoreSink {
    async fn flush(&self) -> Result<()> {
        TablestoreSink::flush(self).await
    }

    fn pending_rows(&self) -> usize {
        self.buffer.lock().len()
    }

    async fn send(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> Result<()> {
        if self.buffer_row(topic, payload, qos)? {
            self.flush().await?;
        }
        Ok(())
    }

    fn kind(&self) -> &'static str {
        "tablestore"
    }
}

/// Management connector handle pairing an id with a Tablestore sink.
pub struct TablestoreConnector {
    id: String,
    sink: Arc<TablestoreSink>,
}

impl TablestoreConnector {
    pub fn new(id: impl Into<String>, sink: Arc<TablestoreSink>) -> Self {
        Self {
            id: id.into(),
            sink,
        }
    }
}

impl broker_connectors::Connector for TablestoreConnector {
    fn connector_id(&self) -> &str {
        &self.id
    }

    fn kind(&self) -> &'static str {
        self.sink.kind()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_connectors::Sink;

    fn test_config() -> TablestoreSinkConfig {
        TablestoreSinkConfig {
            endpoint: "https://test-instance.cn-hangzhou.ots.aliyuncs.com".to_string(),
            instance_name: "test-instance".to_string(),
            table_name: "telemetry".to_string(),
            access_key_id: "test-key-id".to_string(),
            access_key_secret: "ots-secret-key".to_string(),
            primary_keys: vec![
                PrimaryKeyMapping {
                    name: "device_id".to_string(),
                    source: "${client_id}".to_string(),
                    data_type: PrimaryKeyType::String,
                },
                PrimaryKeyMapping {
                    name: "ts".to_string(),
                    source: "${timestamp}".to_string(),
                    data_type: PrimaryKeyType::Integer,
                },
            ],
            attribute_columns: vec![
                AttributeColumnMapping {
                    name: "temperature".to_string(),
                    source: "${payload.temperature}".to_string(),
                    data_type: AttributeColumnType::Double,
                },
                AttributeColumnMapping {
                    name: "online".to_string(),
                    source: "${payload.online}".to_string(),
                    data_type: AttributeColumnType::Boolean,
                },
            ],
            measurement: "telemetry".to_string(),
            batch_size: Some(200),
            buffer_capacity: None,
            linger_ms: Some(100),
            timeout_ms: None,
        }
    }

    #[test]
    fn test_config_validation() {
        let mut config = test_config();
        assert!(config.validate().is_ok());

        config.endpoint = "test-instance.cn-hangzhou.ots.aliyuncs.com".to_string();
        assert!(config.validate().is_err());
        config.endpoint = test_config().endpoint;

        config.primary_keys.clear();
        assert!(config.validate().is_err());
        config.primary_keys = test_config().primary_keys;

        config.primary_keys[0].source = "${bogus}".to_string();
        assert!(config.validate().is_err());
        config.primary_keys[0].source = "bare-literal".to_string();
        assert!(config.validate().is_err());
        config.primary_keys = test_config().primary_keys;

        config.attribute_columns[0].name = String::new();
        assert!(config.validate().is_err());
        config.attribute_columns = test_config().attribute_columns;

        config.batch_size = Some(0);
        assert!(config.validate().is_err());
        // Explicit unbounded opt-in on the batch knob stays accepted
        // (the code never chooses it); the outer backlog stays
        // always-bounded with its finite default.
        config.batch_size = None;
        assert!(config.validate().is_ok());
        config.batch_size = Some(10_000_000);
        assert!(config.validate().is_ok());
        config.buffer_capacity = Some(0);
        assert!(config.validate().is_err());
        config.buffer_capacity = None;
        assert_eq!(config.effective_buffer(), 10_000);
    }

    #[test]
    fn test_source_parsing_and_coercion() {
        assert_eq!(parse_source("${client_id}").unwrap(), FieldSource::ClientId);
        assert_eq!(parse_source("${topic}").unwrap(), FieldSource::Topic);
        assert_eq!(
            parse_source("${timestamp}").unwrap(),
            FieldSource::Timestamp
        );
        assert_eq!(
            parse_source("${payload.a.b}").unwrap(),
            FieldSource::Payload(vec!["a".to_string(), "b".to_string()])
        );
        assert!(parse_source("client_id").is_err());
        assert!(parse_source("${bogus}").is_err());
        assert!(parse_source("${}").is_err());
        assert!(parse_source("${payload.}").is_err());

        // Integer coercion accepts whole floats, rejects fractions.
        assert_eq!(as_integer(&serde_json::json!(7)), Some(7));
        assert_eq!(as_integer(&serde_json::json!(7.0)), Some(7));
        assert_eq!(as_integer(&serde_json::json!(7.5)), None);
        assert_eq!(as_integer(&serde_json::json!("7")), None);

        // Binary is strict base64.
        assert_eq!(decode_binary("aGk=").unwrap(), b"hi");
        assert!(decode_binary("***").is_err());

        // Full mapping coercion errors name the column.
        assert!(coerce_pk(&serde_json::json!(1), PrimaryKeyType::String, "k").is_err());
        assert_eq!(
            coerce_attr(&serde_json::json!(1), AttributeColumnType::Double, "t").unwrap(),
            OtsValue::Double(1.0)
        );
        assert!(coerce_attr(&serde_json::json!("x"), AttributeColumnType::Boolean, "b").is_err());
    }

    #[tokio::test]
    async fn test_selective_requeue_flow() {
        let transport = Arc::new(MockTablestoreTransport::new());
        transport.push_outcome(MockTablestoreOutcome::PartialFailed(vec![1]));
        let mut config = test_config();
        config.batch_size = Some(10);
        let sink = TablestoreSink::new(config, transport.clone()).unwrap();

        let topic = Topic::new("sensors/kitchen").unwrap();
        for i in 0..3 {
            let payload = Bytes::from(format!(
                r#"{{"client_id":"d{i}","temperature":{},"online":true}}"#,
                20.0 + i as f64
            ));
            sink.send(&topic, &payload, QoS::AtMostOnce).await.unwrap();
        }
        sink.flush().await.unwrap();
        // First call wrote 3 rows, second call retried only row 1.
        let captured = transport.captured();
        assert_eq!(captured.len(), 2);
        assert_eq!(captured[0].len(), 3);
        assert_eq!(captured[1].len(), 1);
        assert_eq!(
            captured[1][0].primary_keys[0].1,
            OtsValue::String("d1".to_string())
        );
        assert_eq!(sink.sent_batches(), 1);
        assert_eq!(sink.sent_records(), 3);
        // The mock records calls (per-attempt signing lives in the
        // HTTP transport and is covered by the loopback test).
        assert_eq!(transport.calls(), 2);

        // Throttle restores the whole batch and backs off.
        transport.push_outcome(MockTablestoreOutcome::Throttled);
        sink.send(
            &topic,
            &Bytes::from(r#"{"client_id":"dx","temperature":21.0,"online":false}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        let err = sink.flush().await.expect_err("throttle must fail");
        assert!(matches!(err, ConnectorError::Connection(_)));
        assert_eq!(sink.buffered_rows(), 1);
    }

    #[tokio::test]
    async fn test_thousand_rows_batched_at_vendor_limit() {
        let transport = Arc::new(MockTablestoreTransport::new());
        let mut config = test_config();
        // Default batch depth (200 = BatchWriteRow per-call ceiling)
        // with a linger window far above the loop below so batches
        // split on fullness only, never on timing.
        config.batch_size = Some(200);
        config.linger_ms = Some(3_600_000);
        let sink = TablestoreSink::new(config, transport.clone()).unwrap();

        let topic = Topic::new("sensors/fleet").unwrap();
        for i in 0..1000 {
            let payload = Bytes::from(format!(
                r#"{{"client_id":"d{i:04}","temperature":20.5,"online":true}}"#
            ));
            sink.send(&topic, &payload, QoS::AtMostOnce).await.unwrap();
        }
        assert_eq!(sink.buffered_rows(), 0);
        // 1000 rows at 200 per call: exactly five vendor-sized
        // batches, nothing lost, nothing split short.
        let captured = transport.captured();
        assert_eq!(captured.len(), 5);
        for batch in &captured {
            assert_eq!(batch.len(), 200);
        }
        assert_eq!(
            captured[0][0].primary_keys[0].1,
            OtsValue::String("d0000".to_string())
        );
        assert_eq!(
            captured[4][199].primary_keys[0].1,
            OtsValue::String("d0999".to_string())
        );
        assert_eq!(sink.sent_batches(), 5);
        assert_eq!(sink.sent_records(), 1000);
        assert_eq!(transport.calls(), 5);
    }

    /// Broker-path proof: the sink delivers through the rule engine
    /// (publish ingress, rule projection, connector forward), never
    /// through a direct store call.
    #[tokio::test]
    async fn test_tablestore_through_rule_engine() {
        use broker_protocol::TopicFilter;
        use broker_rules::{BackpressurePolicy, RuleEngine};

        struct NullBrokerSink;

        #[async_trait::async_trait]
        impl broker_rules::BrokerSink for NullBrokerSink {
            async fn publish(
                &self,
                _topic: Topic,
                _payload: Bytes,
                _qos: QoS,
                _retain: bool,
            ) -> std::result::Result<(), broker_rules::RuleEngineError> {
                Ok(())
            }
        }

        let engine = RuleEngine::new(65_536, BackpressurePolicy::DropOldest);
        let mut config = test_config();
        config.batch_size = Some(1);
        let transport = Arc::new(MockTablestoreTransport::new());
        let sink = Arc::new(TablestoreSink::new(config, transport.clone()).expect("sink"));
        assert_eq!(sink.kind(), "tablestore");
        engine.connectors().register("ts-rule", sink.clone());
        engine
            .create_rule(
                "ts-rule".to_string(),
                TopicFilter::new("sensors/+").unwrap(),
                Some(
                    r#"SELECT client_id, temperature, online FROM "sensors/+" WHERE temperature > 20.0 INTO connector("ts-rule")"#.to_string(),
                ),
                true,
                vec![],
            )
            .expect("rule creates");
        let egress: Arc<dyn broker_rules::BrokerSink> = Arc::new(NullBrokerSink);
        engine
            .dispatch_ingress(
                &Topic::new("sensors/kitchen").unwrap(),
                &Bytes::from_static(
                    br#"{ "client_id": "device-42", "temperature": 22.5, "online": true }"#,
                ),
                QoS::AtMostOnce,
                &egress,
            )
            .await;

        let captured = transport.captured();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].len(), 1);
        assert_eq!(
            captured[0][0].primary_keys[0].1,
            OtsValue::String("device-42".to_string())
        );
        assert_eq!(captured[0][0].attributes[0].1, OtsValue::Double(22.5));
        assert_eq!(sink.sent_records(), 1);

        // WHERE-false payloads never reach the connector.
        engine
            .dispatch_ingress(
                &Topic::new("sensors/kitchen").unwrap(),
                &Bytes::from_static(
                    br#"{ "client_id": "device-42", "temperature": 18.0, "online": true }"#,
                ),
                QoS::AtMostOnce,
                &egress,
            )
            .await;
        assert_eq!(transport.captured().len(), 1);
        assert_eq!(sink.sent_records(), 1);
    }

    #[tokio::test]
    async fn test_loopback_headers_and_body() {
        use crate::tablestore_ots::{
            format_ots_date, sign_ots_request, BatchWriteRowResponse, RowInBatchWriteRowResponse,
            TableInBatchWriteRowResponse,
        };
        use axum::{extract::State, http::StatusCode, routing::post, Router};
        use prost::Message;

        #[derive(Debug, Default)]
        struct Captured {
            inner: parking_lot::Mutex<Vec<CapturedCall>>,
        }
        #[derive(Debug)]
        struct CapturedCall {
            path: String,
            date: Option<String>,
            version: Option<String>,
            instance: Option<String>,
            md5: Option<String>,
            sig: Option<String>,
            body: Vec<u8>,
        }

        async fn handler(
            headers: axum::http::HeaderMap,
            uri: axum::http::Uri,
            State(state): State<Arc<Captured>>,
            body: Bytes,
        ) -> (StatusCode, Vec<u8>) {
            let get = |name: &str| {
                headers
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
            };
            state.inner.lock().push(CapturedCall {
                path: uri.path().to_string(),
                date: get("x-ots-date"),
                version: get("x-ots-apiversion"),
                instance: get("x-ots-instancename"),
                md5: get("x-ots-contentmd5"),
                sig: get("x-ots-signature"),
                body: body.to_vec(),
            });
            let resp = BatchWriteRowResponse {
                tables: vec![TableInBatchWriteRowResponse {
                    table_name: "telemetry".to_string(),
                    rows: vec![RowInBatchWriteRowResponse {
                        is_ok: true,
                        error: None,
                    }],
                }],
            };
            (StatusCode::OK, resp.encode_to_vec())
        }
        let captured = Arc::new(Captured::default());
        let app = Router::new().route(
            "/BatchWriteRow",
            post({
                let captured = captured.clone();
                move |headers: axum::http::HeaderMap, uri: axum::http::Uri, body: Bytes| {
                    let captured = captured.clone();
                    async move { handler(headers, uri, State(captured), body).await }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });

        let mut config = test_config();
        config.endpoint = format!("http://127.0.0.1:{port}");
        config.batch_size = Some(1);
        let transport =
            Arc::new(HttpTablestoreTransport::new(&config, reqwest::Client::new()).unwrap());
        let sink = TablestoreSink::new(config.clone(), transport).unwrap();
        let before_ms = now_millis();
        sink.send(
            &Topic::new("sensors/t1").unwrap(),
            &Bytes::from(r#"{"client_id":"sensor-42","temperature":22.5,"online":false}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        let after_ms = now_millis();
        assert_eq!(sink.sent_batches(), 1);

        let calls = captured.inner.lock();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].path, "/BatchWriteRow");
        assert_eq!(calls[0].version.as_deref(), Some("2015-12-31"));
        assert_eq!(calls[0].instance.as_deref(), Some("test-instance"));
        let date = calls[0].date.clone().expect("x-ots-date");
        assert!(
            date.ends_with('Z'),
            "expected ISO-8601 UTC date, got {date}"
        );
        assert_eq!(
            calls[0].md5.as_deref(),
            Some(content_md5_b64(&calls[0].body).as_str())
        );
        let decoded: crate::tablestore_ots::BatchWriteRowRequest =
            prost::Message::decode(calls[0].body.as_slice()).expect("valid protobuf");
        assert_eq!(decoded.tables.len(), 1);
        assert_eq!(decoded.tables[0].table_name, "telemetry");
        assert_eq!(decoded.tables[0].rows.len(), 1);
        assert!(decoded.tables[0].rows[0]
            .row_change
            .starts_with(&[0x75, 0x00, 0x00, 0x00]));
        let md5 = calls[0].md5.clone().expect("x-ots-contentmd5");
        let expected = sign_ots_request(
            "/BatchWriteRow",
            &config.access_key_id,
            &config.access_key_secret,
            &config.instance_name,
            &date,
            &md5,
            None,
        );
        assert_eq!(calls[0].sig.as_deref(), Some(expected.signature.as_str()));
        assert!(
            date >= format_ots_date(before_ms - 1_000) && date <= format_ots_date(after_ms + 1_000)
        );
        server.abort();
    }

    #[test]
    fn test_tablestore_default_bound() {
        let config = test_config();
        assert_eq!(config.linger(), Duration::from_millis(100));
        assert_eq!(config.effective_buffer(), 10_000);
        let transport = Arc::new(MockTablestoreTransport::default());
        let sink = TablestoreSink::new(config, transport).unwrap();
        assert_eq!(sink.buffer.lock().capacity(), 10_000);
    }
}
