//! Elasticsearch / OpenSearch bulk sink (INDRA-184).
//!
//! Buffers MQTT events and flushes full or stale batches with one
//! `POST /_bulk` carrying newline-delimited action/source pairs:
//! `{"index":{"_index":"<index>","_id":"<id>"}}` + the document.
//! Production writes go through the maintained official
//! `elasticsearch` driver ([`DriverElasticsearchTransport`]): the
//! driver holds the HTTP pool and TLS, and each flush sends the
//! sink-rendered NDJSON with the configured Basic/ApiKey
//! `Authorization` value.
//! Index names resolve `${YYYY}`/`${MM}`/`${DD}`/`${topic}` at flush
//! time (`iot-telemetry-${YYYY.MM.dd}` works: each variable
//! substitutes independently). Document ids come from an optional
//! template (`${timestamp}`, `${seq}`, `${topic}`, date variables, or
//! `${field:<name>}` JSON extraction with `${client_id}` /
//! `${device_id}` aliases); without a template the id is omitted and
//! Elasticsearch auto-generates one.
//!
//! HTTP 429/503 responses retry in place with exponential backoff
//! (preserving the in-flight rows); other failures restore the buffer
//! and engage backoff. A transport failure drops the batch and clears
//! the backoff, so the next event dials the target again.

use async_trait::async_trait;
use base64::Engine;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::{
    now_millis, render_template, rfc3339_millis, ymd_from_millis, BackoffState, BatchQueue,
    ConnectorError, Result, Sink,
};

/// Elasticsearch authentication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase", tag = "type")]
pub enum ElasticsearchAuth {
    /// No `Authorization` header.
    #[default]
    None,
    /// `Authorization: Basic base64(username:password)`.
    Basic { username: String, password: String },
    /// `Authorization: ApiKey <key>` (caller supplies the encoded key).
    ApiKey { key: String },
}
impl ElasticsearchAuth {
    /// Render the `Authorization` header value, if any.
    pub fn header_value(&self) -> Result<Option<String>> {
        match self {
            Self::None => Ok(None),
            Self::Basic { username, password } => {
                if username.is_empty() {
                    return Err(ConnectorError::Dispatch(
                        "elasticsearch basic auth needs a username".to_string(),
                    ));
                }
                let credentials = base64::engine::general_purpose::STANDARD
                    .encode(format!("{username}:{password}"));
                Ok(Some(format!("Basic {credentials}")))
            }
            Self::ApiKey { key } => {
                if key.trim().is_empty() {
                    return Err(ConnectorError::Dispatch(
                        "elasticsearch api key must not be empty".to_string(),
                    ));
                }
                Ok(Some(format!("ApiKey {key}")))
            }
        }
    }
}

fn default_batch_size() -> usize {
    500
}

fn default_batch_timeout_ms() -> u64 {
    100
}

fn default_max_retries() -> usize {
    5
}

fn default_true() -> bool {
    true
}

/// Bulk write operation of one Elasticsearch action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ElasticsearchOperation {
    /// Insert or overwrite a document (the connector default).
    #[default]
    Index,
    /// Insert a document and fail when the id exists.
    Create,
    /// Update an existing document.
    Update,
    /// Delete a document.
    Delete,
}

/// Elasticsearch sink configuration. Every depth is user-configurable
/// with no clamped ceiling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticsearchSinkConfig {
    /// Base endpoint, e.g. `http://127.0.0.1:9200`.
    pub endpoint: String,
    /// Index template, e.g. `iot-telemetry-${YYYY.MM.dd}` or `device-logs`.
    pub index_template: String,
    /// Optional document id template; omitted ids auto-generate.
    #[serde(default)]
    pub doc_id_template: Option<String>,
    /// Write operation (default index).
    #[serde(default)]
    pub operation: ElasticsearchOperation,
    /// Optional document template. The rendered JSON object is the
    /// document source; without it the sink writes the event envelope.
    #[serde(default)]
    pub doc_template: Option<String>,
    /// Create action: overwrite an existing id (default true).
    #[serde(default = "default_true")]
    pub overwrite: bool,
    /// Update action: insert when the id is absent (default false).
    #[serde(default)]
    pub doc_as_upsert: bool,
    /// Require the index to be an alias (default false).
    #[serde(default)]
    pub require_alias: bool,
    /// Optional custom routing value.
    #[serde(default)]
    pub routing: Option<String>,
    /// Authentication (default none).
    #[serde(default)]
    pub auth: ElasticsearchAuth,
    /// Bulk action buffer size (default 500).
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Linger flush window (default 100 ms).
    #[serde(default = "default_batch_timeout_ms")]
    pub batch_timeout_ms: u64,
    /// In-place retries on 429/503 before restoring (default 5).
    #[serde(default = "default_max_retries")]
    pub max_retries: usize,
    /// Network request timeout in ms (default 5000).
    #[serde(default)]
    pub request_timeout_ms: Option<u64>,
}

impl ElasticsearchSinkConfig {
    pub fn timeout(&self) -> Duration {
        Duration::from_millis(self.request_timeout_ms.unwrap_or(5000).max(1))
    }

    pub fn validate(&self) -> Result<()> {
        if !self.endpoint.starts_with("http://") && !self.endpoint.starts_with("https://") {
            return Err(ConnectorError::Dispatch(format!(
                "elasticsearch endpoint must be http(s): {:?}",
                self.endpoint
            )));
        }
        if self.index_template.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "elasticsearch index_template must not be empty".to_string(),
            ));
        }
        // Strict template checks with sample values covering any referenced
        // variables so syntax and JSON-object shape are checked at creation
        // without rejecting rule-projected fields like `${clientid}` or `${seq}`.
        if !self.index_template.contains("${payload.") {
            self.resolve_index("dummy", 0)?;
        }
        if let Some(template) = &self.doc_id_template {
            let sample_bytes =
                Self::validation_sample_for_template(template, "elasticsearch doc_id_template")?;
            self.resolve_doc_id(template, "dummy", &sample_bytes, 0)?;
        }
        if let Some(template) = &self.doc_template {
            if template.trim().is_empty() {
                return Err(ConnectorError::Dispatch(
                    "elasticsearch doc_template must not be empty".to_string(),
                ));
            }
            let sample_bytes =
                Self::validation_sample_for_template(template, "elasticsearch doc_template")?;
            self.render_doc(template, "dummy", &sample_bytes, 0, 0)?;
        }
        self.auth.header_value().map(|_| ())?;
        if self.batch_size == 0 {
            return Err(ConnectorError::Dispatch(
                "elasticsearch batch_size must be >= 1".to_string(),
            ));
        }
        Ok(())
    }

    /// Build a JSON sample object supplying dummy values for every variable
    /// referenced by `template` so creation-time validation checks syntax and
    /// JSON-object shape without rejecting rule-projected fields.
    fn validation_sample_for_template(template: &str, label: &str) -> Result<Vec<u8>> {
        let mut sample = serde_json::Map::new();
        sample.insert("id".to_string(), serde_json::json!("dummy-id"));
        sample.insert("v".to_string(), serde_json::json!(1));
        sample.insert("clientid".to_string(), serde_json::json!("dummy-client"));
        sample.insert("client_id".to_string(), serde_json::json!("dummy-client"));
        let normalized = template.replace("${.}", "${payload}").replace("${.", "${");
        let mut rest = normalized.as_str();
        while let Some(pos) = rest.find("${") {
            let after = &rest[pos + 2..];
            let Some(close) = after.find('}') else {
                return Err(ConnectorError::Dispatch(format!(
                    "unclosed template variable in {label} {template:?}"
                )));
            };
            let var = &after[..close];
            if var.is_empty() {
                return Err(ConnectorError::Dispatch(format!(
                    "empty template variable in {label} {template:?}"
                )));
            }
            let (is_payload_prefixed, raw_path) = if let Some(inner) = var.strip_prefix("payload.")
            {
                (true, inner)
            } else if let Some(inner) = var.strip_prefix("field:") {
                (false, inner)
            } else {
                (false, var)
            };
            let skip_builtin = !is_payload_prefixed
                && matches!(
                    raw_path,
                    "topic" | "client_id" | "clientid" | "qos" | "timestamp" | "payload"
                );
            if !skip_builtin && !raw_path.is_empty() {
                Self::insert_sample_path(&mut sample, raw_path, serde_json::json!(1));
            }
            rest = &after[close + 1..];
        }
        Ok(serde_json::to_vec(&sample).unwrap_or_else(|_| b"{}".to_vec()))
    }

    /// Insert a dot-separated field path into `root` as nested JSON objects.
    fn insert_sample_path(
        root: &mut serde_json::Map<String, serde_json::Value>,
        path: &str,
        leaf: serde_json::Value,
    ) {
        let mut segments = path.split('.').filter(|s| !s.is_empty()).peekable();
        let mut current = root;
        while let Some(segment) = segments.next() {
            if segments.peek().is_none() {
                current.entry(segment.to_string()).or_insert(leaf);
                return;
            }
            let entry = current
                .entry(segment.to_string())
                .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
            if !entry.is_object() {
                *entry = serde_json::Value::Object(serde_json::Map::new());
            }
            let Some(next) = entry.as_object_mut() else {
                return;
            };
            current = next;
        }
    }

    /// Render + sanitize the index name for one flush. Elasticsearch
    /// indices must be lowercase without `\/*?"<>| ,#:` — anything
    /// illegal becomes `-`. Date parts are separate variables, so both
    /// `logs-${YYYY}.${MM}.${DD}` and the `logs-${YYYY.MM.dd}`
    /// shorthand resolve (likewise `-` and `/` separators).
    pub fn resolve_index(&self, topic: &str, millis: i64) -> Result<String> {
        self.resolve_index_with_payload(topic, b"{}", millis)
    }

    /// Resolve the index with payload field variables for one event.
    fn resolve_index_with_payload(
        &self,
        topic: &str,
        payload: &[u8],
        millis: i64,
    ) -> Result<String> {
        let (year, month, day) = ymd_from_millis(millis);
        let doc: serde_json::Value = serde_json::from_slice(payload).unwrap_or_default();
        let mut vars: Vec<(String, String)> = vec![
            ("topic".to_string(), topic.to_string()),
            ("YYYY".to_string(), format!("{year:04}")),
            ("MM".to_string(), format!("{month:02}")),
            ("DD".to_string(), format!("{day:02}")),
        ];
        for (name, value) in doc.as_object().into_iter().flatten() {
            let text = match value {
                serde_json::Value::String(text) => text.clone(),
                scalar if scalar.is_number() || scalar.is_boolean() => scalar.to_string(),
                _ => continue,
            };
            vars.push((format!("payload.{name}"), text));
        }
        let borrowed: Vec<(&str, String)> = vars
            .iter()
            .map(|(key, value)| (key.as_str(), value.clone()))
            .collect();
        let expanded = expand_date_shorthands(&self.index_template);
        let raw = render_template(&expanded, &borrowed)?;
        let sanitized: String = raw
            .chars()
            .map(|c| {
                if c.is_ascii_lowercase()
                    || c.is_ascii_digit()
                    || matches!(c, '-' | '_' | '+' | '.')
                {
                    c
                } else if c.is_ascii_uppercase() {
                    c.to_ascii_lowercase()
                } else {
                    '-'
                }
            })
            .collect();
        if sanitized.is_empty() || sanitized.starts_with(['-', '_', '+', '.']) {
            return Err(ConnectorError::Dispatch(format!(
                "elasticsearch index_template resolved to an invalid index: {sanitized:?}"
            )));
        }
        Ok(sanitized)
    }

    /// Render one document id. Supported variables: `${timestamp}`
    /// (millis), `${seq}`, `${topic}`, `${YYYY}`/`${MM}`/`${DD}`, and
    /// `${field:<name>}` JSON extraction (`${client_id}` and
    /// `${device_id}` alias their payload fields).
    pub fn resolve_doc_id(
        &self,
        template: &str,
        topic: &str,
        payload: &[u8],
        seq: u64,
    ) -> Result<String> {
        let millis = now_millis();
        let (year, month, day) = ymd_from_millis(millis);
        let raw = super::current_raw_payload();
        let raw_doc: serde_json::Value = raw
            .as_deref()
            .and_then(|bytes| serde_json::from_slice(bytes).ok())
            .unwrap_or_default();
        let doc: serde_json::Value = serde_json::from_slice(payload).unwrap_or_default();
        let scalar_string = |value: Option<&serde_json::Value>| match value {
            Some(serde_json::Value::String(text)) => Some(text.clone()),
            Some(scalar) if scalar.is_number() || scalar.is_boolean() => Some(scalar.to_string()),
            _ => None,
        };
        let field = |name: &str| {
            let clean = name.strip_prefix('.').unwrap_or(name);
            scalar_string(doc.get(clean))
                .or_else(|| scalar_string(raw_doc.get(clean)))
                .unwrap_or_default()
        };
        let raw_field = |name: &str| {
            let clean = name.strip_prefix('.').unwrap_or(name);
            scalar_string(raw_doc.get(clean))
                .or_else(|| scalar_string(doc.get(clean)))
                .unwrap_or_default()
        };
        // Built-in template variables.
        let mut vars: Vec<(String, String)> = vec![
            ("timestamp".to_string(), millis.to_string()),
            ("seq".to_string(), seq.to_string()),
            ("topic".to_string(), topic.to_string()),
            ("YYYY".to_string(), format!("{year:04}")),
            ("MM".to_string(), format!("{month:02}")),
            ("DD".to_string(), format!("{day:02}")),
        ];
        // Scan every `${...}` placeholder so `${id}`, `${clientid}`,
        // `${.clientid}`, `${temp}`, `${field:x}`, and `${payload.x}`
        // resolve deterministically without rejecting template field names.
        let mut rest = template;
        while let Some(start) = rest.find("${") {
            let after = &rest[start + 2..];
            let Some(close) = after.find('}') else {
                return Err(ConnectorError::Dispatch(format!(
                    "unclosed template variable in elasticsearch doc_id_template {template:?}"
                )));
            };
            let name = &after[..close];
            let already_present = vars.iter().any(|(k, _)| k == name);
            if !already_present {
                let value = if let Some(inner) = name.strip_prefix("field:") {
                    field(inner)
                } else if let Some(inner) = name.strip_prefix("payload.") {
                    raw_field(inner)
                } else if name == "client_id" || name == "clientid" || name == ".clientid" {
                    scalar_string(doc.get("client_id"))
                        .or_else(|| scalar_string(doc.get("clientid")))
                        .or_else(|| scalar_string(raw_doc.get("client_id")))
                        .or_else(|| scalar_string(raw_doc.get("clientid")))
                        .unwrap_or_default()
                } else {
                    field(name)
                };
                vars.push((name.to_string(), value));
            }
            rest = &after[close + 1..];
        }
        let borrowed: Vec<(&str, String)> =
            vars.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
        let id = render_template(template, &borrowed)?;
        if id.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "elasticsearch doc_id_template resolved to an empty id".to_string(),
            ));
        }
        Ok(id)
    }

    /// Render one document source from an action template. The result
    /// must be a JSON object; anything else is a failed forward. The
    /// reference `${.field}` syntax reads as `${field}`; every payload
    /// field is visible both as `${payload.<field>}` and as `${field}`.
    fn render_doc(
        &self,
        template: &str,
        topic: &str,
        payload: &[u8],
        qos: u8,
        millis: i64,
    ) -> Result<serde_json::Value> {
        self.render_doc_with_raw(template, topic, payload, None, qos, millis)
    }

    fn render_doc_with_raw(
        &self,
        template: &str,
        topic: &str,
        payload: &[u8],
        raw_payload: Option<&[u8]>,
        qos: u8,
        millis: i64,
    ) -> Result<serde_json::Value> {
        let normalized = template.replace("${.}", "${payload}").replace("${.", "${");
        let vars = [
            ("topic", topic.to_string()),
            ("qos", qos.to_string()),
            ("timestamp", millis.to_string()),
        ];
        let rendered =
            super::render_event_template(normalized.as_str(), &vars, payload, raw_payload)?;
        let parsed: serde_json::Value = serde_json::from_str(&rendered).map_err(|e| {
            ConnectorError::Dispatch(format!(
                "elasticsearch doc_template must render a JSON document: {e}"
            ))
        })?;
        if !parsed.is_object() {
            return Err(ConnectorError::Dispatch(
                "elasticsearch doc_template must render a JSON object".to_string(),
            ));
        }
        Ok(parsed)
    }

    /// Render one routing value from its template. A failure is
    /// permanent for the row; the caller counts it as rejected.
    pub fn resolve_routing(
        &self,
        template: &str,
        topic: &str,
        payload: &[u8],
        qos: u8,
        millis: i64,
    ) -> Result<String> {
        let normalized = template.replace("${.}", "${payload}").replace("${.", "${");
        let template = normalized.as_str();
        let doc: serde_json::Value = serde_json::from_slice(payload).unwrap_or_default();
        let mut vars: Vec<(String, String)> = vec![
            ("topic".to_string(), topic.to_string()),
            ("qos".to_string(), qos.to_string()),
            ("timestamp".to_string(), millis.to_string()),
            (
                "payload".to_string(),
                String::from_utf8_lossy(payload).into_owned(),
            ),
        ];
        for (name, value) in doc.as_object().into_iter().flatten() {
            let text = match value {
                serde_json::Value::String(text) => text.clone(),
                scalar if scalar.is_number() || scalar.is_boolean() => scalar.to_string(),
                _ => continue,
            };
            vars.push((format!("payload.{name}"), text.clone()));
            if !vars.iter().any(|(key, _)| key == name) {
                vars.push((name.clone(), text));
            }
        }
        let borrowed: Vec<(&str, String)> = vars
            .iter()
            .map(|(key, value)| (key.as_str(), value.clone()))
            .collect();
        let routing = render_template(template, &borrowed)?;
        if routing.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "elasticsearch routing resolved empty".to_string(),
            ));
        }
        Ok(routing)
    }
}

/// Expand `${YYYY.MM.dd}`-style date shorthands (`.`, `-`, `/`
/// separators) into individual `${YYYY}`/`${MM}`/`${DD}` variables so
/// the strict renderer accepts common datemath shapes.
fn expand_date_shorthands(template: &str) -> String {
    template
        .replace("${YYYY.MM.dd}", "${YYYY}.${MM}.${DD}")
        .replace("${YYYY-MM-dd}", "${YYYY}-${MM}-${DD}")
        .replace("${YYYY/MM/dd}", "${YYYY}/${MM}/${DD}")
}

/// One buffered event plus its flush sequence number.
#[derive(Debug, Clone)]
struct EsRow {
    topic: String,
    payload: Vec<u8>,
    raw_payload: Option<Vec<u8>>,
    qos: u8,
    seq: u64,
}

/// Bulk outcome from the transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BulkOutcome {
    /// 2xx: rows reached Elasticsearch; the body carries the `_bulk`
    /// response so per-item failures can be counted. Empty bodies are
    /// treated as full success (legacy scripted transports).
    Indexed { body: Vec<u8> },
    /// 2xx status, but the response body could not be read, so the
    /// batch cannot be verified. The batch reached Elasticsearch, so
    /// the caller must not restore or retry it.
    IndexedUnverified(String),
    /// 429/503: retry in place with backoff, rows preserved.
    Retryable(u16),
    /// Any other non-2xx: dispatch failure, no retry.
    Failed(u16),
}

#[async_trait]
pub trait ElasticsearchTransport: Send + Sync {
    async fn bulk_post(&self, body: Vec<u8>, auth: Option<String>) -> Result<BulkOutcome>;
}

/// One captured `_bulk` request.
#[derive(Debug, Clone)]
pub struct CapturedBulk {
    pub body: Vec<u8>,
    pub auth: Option<String>,
}

/// In-memory transport with a scripted response queue (tests, dry runs).
/// Each `bulk_post` consumes the next scripted response (default 200 with
/// an empty body); every request is captured regardless of outcome.
#[derive(Debug)]
pub struct MockElasticsearchTransport {
    scripted: parking_lot::Mutex<std::collections::VecDeque<MockScripted>>,
    captured: parking_lot::Mutex<Vec<CapturedBulk>>,
    calls: AtomicU64,
}

#[derive(Debug, Clone)]
enum MockScripted {
    Response(u16, Vec<u8>),
    Unverified(String),
}

impl Default for MockElasticsearchTransport {
    fn default() -> Self {
        Self {
            scripted: parking_lot::Mutex::new(std::collections::VecDeque::new()),
            captured: parking_lot::Mutex::new(Vec::new()),
            calls: AtomicU64::new(0),
        }
    }
}

impl MockElasticsearchTransport {
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue response statuses consumed in order (e.g. `[429, 200]`).
    /// Scripted statuses carry an empty `_bulk` body, which counts as
    /// full success on 2xx.
    pub fn script_statuses(&self, statuses: Vec<u16>) {
        self.scripted.lock().extend(
            statuses
                .into_iter()
                .map(|status| MockScripted::Response(status, Vec::new())),
        );
    }

    /// Queue full `(status, body)` responses consumed in order. Use this
    /// to script `_bulk` response bodies with per-item results.
    pub fn script_responses(&self, responses: Vec<(u16, Vec<u8>)>) {
        self.scripted.lock().extend(
            responses
                .into_iter()
                .map(|(status, body)| MockScripted::Response(status, body)),
        );
    }

    /// Queue a 2xx response whose body could not be read (e.g. a
    /// truncated stream). The next `bulk_post` reports it as
    /// [`BulkOutcome::IndexedUnverified`].
    pub fn script_unverified(&self, reason: impl Into<String>) {
        self.scripted
            .lock()
            .push_back(MockScripted::Unverified(reason.into()));
    }

    pub fn captured(&self) -> Vec<CapturedBulk> {
        self.captured.lock().clone()
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ElasticsearchTransport for MockElasticsearchTransport {
    async fn bulk_post(&self, body: Vec<u8>, auth: Option<String>) -> Result<BulkOutcome> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.captured.lock().push(CapturedBulk { body, auth });
        let next = self
            .scripted
            .lock()
            .pop_front()
            .unwrap_or(MockScripted::Response(200, Vec::new()));
        Ok(match next {
            MockScripted::Unverified(reason) => BulkOutcome::IndexedUnverified(reason),
            MockScripted::Response(status, response_body) => match status {
                200..=299 => BulkOutcome::Indexed {
                    body: response_body,
                },
                429 | 503 => BulkOutcome::Retryable(status),
                other => BulkOutcome::Failed(other),
            },
        })
    }
}

/// Production transport on the official `elasticsearch` driver.
///
/// The driver owns the connection pool, keep-alive and TLS; each
/// `_bulk` ships as one `POST /_bulk` of the sink-rendered NDJSON
/// (per-document indices preserved) with the configured
/// `Authorization` value attached per request, so Basic and ApiKey
/// both travel through the driver. Status mapping follows
/// [`BulkOutcome`] (429/503 retryable, other non-2xx fatal);
/// driver errors are connection failures.
///
/// Bound: one in-flight `_bulk` per `flush` (the batch itself is
/// bounded by `batch_size`, default 500); no background queue.
pub struct DriverElasticsearchTransport {
    client: elasticsearch::Elasticsearch,
    ssrf_client: Option<(reqwest::Client, String, broker_config::SsrfConf)>,
    timeout: Duration,
}

impl DriverElasticsearchTransport {
    pub fn new(config: &ElasticsearchSinkConfig) -> Result<Self> {
        config.validate()?;
        let endpoint = config.endpoint.trim_end_matches('/').to_string();
        let transport = elasticsearch::http::transport::Transport::single_node(endpoint.as_str())
            .map_err(|e| {
            ConnectorError::Connection(format!("elasticsearch driver transport: {e}"))
        })?;
        Ok(Self {
            client: elasticsearch::Elasticsearch::new(transport),
            ssrf_client: None,
            timeout: config.timeout(),
        })
    }

    /// Build a transport that routes bulk writes through a connect-time
    /// SSRF-guarded HTTP client when `ssrf.enable` is true.
    pub fn new_with_ssrf(
        config: &ElasticsearchSinkConfig,
        ssrf: &broker_config::SsrfConf,
    ) -> Result<Self> {
        config.validate()?;
        let endpoint = config.endpoint.trim_end_matches('/').to_string();
        let transport = elasticsearch::http::transport::Transport::single_node(endpoint.as_str())
            .map_err(|e| {
            ConnectorError::Connection(format!("elasticsearch driver transport: {e}"))
        })?;
        let ssrf_client = if ssrf.enable {
            let client = crate::http_ssrf::build_http_client(ssrf, Some(config.timeout()))
                .map_err(|e| ConnectorError::Connection(e.to_string()))?;
            Some((client, format!("{endpoint}/_bulk"), ssrf.clone()))
        } else {
            None
        };
        Ok(Self {
            client: elasticsearch::Elasticsearch::new(transport),
            ssrf_client,
            timeout: config.timeout(),
        })
    }

    /// Borrow the driver client (index setup and query-back for
    /// qualification; the write path stays behind the trait).
    pub fn client(&self) -> &elasticsearch::Elasticsearch {
        &self.client
    }
}

#[async_trait]
impl ElasticsearchTransport for DriverElasticsearchTransport {
    async fn bulk_post(&self, body: Vec<u8>, auth: Option<String>) -> Result<BulkOutcome> {
        if let Some((client, bulk_url, ssrf)) = &self.ssrf_client {
            crate::http_ssrf::validate_http_url(bulk_url, ssrf)
                .map_err(ConnectorError::Connection)?;
            let mut req = client
                .post(bulk_url)
                .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
                .timeout(self.timeout)
                .body(body);
            if let Some(value) = auth {
                let header_value: reqwest::header::HeaderValue = value.parse().map_err(|_| {
                    ConnectorError::Dispatch(
                        "elasticsearch authorization header is not ASCII".to_string(),
                    )
                })?;
                req = req.header(reqwest::header::AUTHORIZATION, header_value);
            }
            let response = req.send().await.map_err(|e| {
                ConnectorError::Connection(format!("elasticsearch bulk failed: {e}"))
            })?;
            let status = response.status().as_u16();
            return Ok(match status {
                200..=299 => match response.text().await {
                    Ok(text) => BulkOutcome::Indexed {
                        body: text.into_bytes(),
                    },
                    Err(e) => BulkOutcome::IndexedUnverified(e.to_string()),
                },
                429 | 503 => BulkOutcome::Retryable(status),
                _ => BulkOutcome::Failed(status),
            });
        }
        use elasticsearch::http::Method;
        let mut headers = http::HeaderMap::new();
        if let Some(value) = auth {
            let header_value: http::HeaderValue = value.parse().map_err(|_| {
                ConnectorError::Dispatch(
                    "elasticsearch authorization header is not ASCII".to_string(),
                )
            })?;
            headers.insert(http::header::AUTHORIZATION, header_value);
        }
        let response = self
            .client
            .send(
                Method::Post,
                "/_bulk",
                headers,
                Option::<&serde_json::Value>::None,
                Some(body.as_slice()),
                Some(self.timeout),
            )
            .await
            .map_err(|e| ConnectorError::Connection(format!("elasticsearch bulk failed: {e}")))?;
        let status = response.status_code().as_u16();
        Ok(match status {
            200..=299 => match response.text().await {
                Ok(text) => BulkOutcome::Indexed {
                    body: text.into_bytes(),
                },
                Err(e) => BulkOutcome::IndexedUnverified(e.to_string()),
            },
            429 | 503 => BulkOutcome::Retryable(status),
            _ => BulkOutcome::Failed(status),
        })
    }
}

// ---------------------------------------------------------------------------
// Sink.
// ---------------------------------------------------------------------------

/// Elasticsearch sink: buffers events, POSTs `_bulk` batches.
pub struct ElasticsearchSink {
    config: ElasticsearchSinkConfig,
    transport: Arc<dyn ElasticsearchTransport>,
    buffer: parking_lot::Mutex<BatchQueue<EsRow>>,
    backoff: parking_lot::Mutex<BackoffState>,
    seq: AtomicU64,
    sent_batches: AtomicU64,
    sent_records: AtomicU64,
    inserted_docs: AtomicU64,
    rejected_docs: AtomicU64,
    external_outage_buffer: std::sync::atomic::AtomicBool,
}

impl ElasticsearchSink {
    pub fn new(
        config: ElasticsearchSinkConfig,
        transport: Arc<dyn ElasticsearchTransport>,
    ) -> Result<Self> {
        config.validate()?;
        let linger = Duration::from_millis(config.batch_timeout_ms);
        Ok(Self {
            buffer: parking_lot::Mutex::new(BatchQueue::new(config.batch_size, linger)),
            config,
            transport,
            backoff: parking_lot::Mutex::new(BackoffState::default()),
            seq: AtomicU64::new(0),
            sent_batches: AtomicU64::new(0),
            sent_records: AtomicU64::new(0),
            inserted_docs: AtomicU64::new(0),
            rejected_docs: AtomicU64::new(0),
            external_outage_buffer: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Control whether an outer outage buffer owns retryable failures.
    pub fn with_external_outage_buffer(self, enabled: bool) -> Self {
        self.external_outage_buffer
            .store(enabled, Ordering::Release);
        self
    }

    pub fn config(&self) -> &ElasticsearchSinkConfig {
        &self.config
    }

    pub fn sent_batches(&self) -> u64 {
        self.sent_batches.load(Ordering::Relaxed)
    }

    pub fn sent_records(&self) -> u64 {
        self.sent_records.load(Ordering::Relaxed)
    }

    /// Documents the `_bulk` response acknowledged as indexed.
    pub fn inserted_docs(&self) -> u64 {
        self.inserted_docs.load(Ordering::Relaxed)
    }

    /// Documents the `_bulk` response reported as failed per item.
    pub fn rejected_docs(&self) -> u64 {
        self.rejected_docs.load(Ordering::Relaxed)
    }

    pub fn buffered_rows(&self) -> usize {
        self.buffer.lock().len()
    }

    /// Render one `_bulk` action/source pair for a single row with its
    /// own already-resolved index. Any failure is permanent for that
    /// row (caller counts it as rejected and never retries it).
    fn render_row(&self, row: &EsRow, index: &str, now: i64) -> Result<Vec<u8>> {
        let mut body = Vec::new();
        let id = match &self.config.doc_id_template {
            Some(template) => {
                Some(
                    self.config
                        .resolve_doc_id(template, &row.topic, &row.payload, row.seq)?,
                )
            }
            None => None,
        };
        let operation = match self.config.operation {
            ElasticsearchOperation::Index if self.config.overwrite => "index",
            ElasticsearchOperation::Index | ElasticsearchOperation::Create => "create",
            ElasticsearchOperation::Update => "update",
            ElasticsearchOperation::Delete => "delete",
        };
        if matches!(
            self.config.operation,
            ElasticsearchOperation::Update | ElasticsearchOperation::Delete
        ) && id.is_none()
        {
            return Err(ConnectorError::Dispatch(
                "elasticsearch update/delete needs an id template".to_string(),
            ));
        }
        let mut meta = serde_json::Map::new();
        meta.insert("_index".to_string(), serde_json::json!(index));
        if let Some(id) = &id {
            meta.insert("_id".to_string(), serde_json::json!(id));
        }
        if let Some(template) = &self.config.routing {
            let routing =
                self.config
                    .resolve_routing(template, &row.topic, &row.payload, row.qos, now)?;
            meta.insert("routing".to_string(), serde_json::json!(routing));
        }
        if self.config.require_alias {
            meta.insert("require_alias".to_string(), serde_json::json!(true));
        }
        if self.config.operation == ElasticsearchOperation::Update && self.config.doc_as_upsert {
            meta.insert("doc_as_upsert".to_string(), serde_json::json!(true));
        }
        let mut action_object = serde_json::Map::new();
        action_object.insert(operation.to_string(), serde_json::Value::Object(meta));
        let action = serde_json::Value::Object(action_object);
        body.extend_from_slice(
            serde_json::to_vec(&action)
                .map_err(|e| {
                    ConnectorError::Dispatch(format!("elasticsearch action encode failed: {e}"))
                })?
                .as_slice(),
        );
        body.push(b'\n');
        if self.config.operation == ElasticsearchOperation::Delete {
            return Ok(body);
        }
        let doc = match &self.config.doc_template {
            Some(template) => self.config.render_doc_with_raw(
                template,
                &row.topic,
                &row.payload,
                row.raw_payload.as_deref(),
                row.qos,
                now,
            )?,
            None => {
                let payload: serde_json::Value = serde_json::from_slice(&row.payload)
                    .unwrap_or_else(|_| {
                        serde_json::Value::String(
                            String::from_utf8_lossy(&row.payload).into_owned(),
                        )
                    });
                serde_json::json!({
                    "topic": row.topic,
                    "qos": row.qos,
                    "payload": payload,
                    "timestamp": rfc3339_millis(now),
                })
            }
        };
        let source = if self.config.operation == ElasticsearchOperation::Update {
            serde_json::json!({ "doc": doc })
        } else {
            doc
        };
        body.extend_from_slice(
            serde_json::to_vec(&source)
                .map_err(|e| {
                    ConnectorError::Dispatch(format!("elasticsearch doc encode failed: {e}"))
                })?
                .as_slice(),
        );
        body.push(b'\n');
        Ok(body)
    }
}

/// Truncate an error reason to about 200 characters for logs.
fn truncate_reason(reason: &str) -> String {
    const LIMIT: usize = 200;
    if reason.chars().count() <= LIMIT {
        reason.to_string()
    } else {
        let truncated: String = reason.chars().take(LIMIT).collect();
        format!("{truncated}...")
    }
}

/// Inspect one `_bulk` item result object (the value behind `index` /
/// `create` / `update` / `delete`). Returns `(status, error_type,
/// reason)` when the item failed (status >= 300 or an `error` field
/// is present).
fn bulk_item_failure(result: &serde_json::Value) -> Option<(Option<u64>, String, String)> {
    let failed_status = result
        .get("status")
        .and_then(serde_json::Value::as_u64)
        .is_some_and(|status| status >= 300);
    let error = result.get("error");
    if !failed_status && error.is_none() {
        return None;
    }
    let status = result.get("status").and_then(serde_json::Value::as_u64);
    let (error_type, reason) = match error {
        Some(serde_json::Value::Object(map)) => {
            let error_type = map
                .get("type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            let reason = map
                .get("reason")
                .and_then(serde_json::Value::as_str)
                .map_or_else(
                    || {
                        result
                            .get("error")
                            .map(|value| value.to_string())
                            .unwrap_or_else(|| "unknown bulk item error".to_string())
                    },
                    std::string::ToString::to_string,
                );
            (error_type, reason)
        }
        Some(serde_json::Value::String(reason)) => ("unknown".to_string(), reason.clone()),
        Some(other) => ("unknown".to_string(), other.to_string()),
        None => (
            "unknown".to_string(),
            "bulk item status indicates failure".to_string(),
        ),
    };
    Some((status, error_type, reason))
}

/// Count per-item `_bulk` failures. Returns `(inserted, rejected)`.
/// Logs each failed item at `warn` with its batch position, status,
/// error type and (truncated) reason; document bodies are never logged.
fn count_bulk_item_outcome(items: &[serde_json::Value]) -> (u64, u64) {
    let mut inserted = 0u64;
    let mut rejected = 0u64;
    for (position, item) in items.iter().enumerate() {
        let result = item.as_object().and_then(|map| map.values().next());
        match result.and_then(bulk_item_failure) {
            Some((status, error_type, reason)) => {
                rejected += 1;
                tracing::warn!(
                    position,
                    ?status,
                    error_type = error_type.as_str(),
                    reason = truncate_reason(&reason).as_str(),
                    "elasticsearch bulk item failed"
                );
            }
            None => {
                inserted += 1;
            }
        }
    }
    (inserted, rejected)
}

impl ElasticsearchSink {
    /// Account for a 2xx `_bulk` response body. Empty bodies count the
    /// whole batch as inserted for legacy scripted transports. A body
    /// with data must carry the per-row `items` array that a real
    /// `_bulk` answer returns; each item decides its row result.
    fn account_bulk_body(&self, response_body: &[u8], record_count: u64) -> Result<()> {
        if response_body.iter().all(u8::is_ascii_whitespace) {
            self.inserted_docs
                .fetch_add(record_count, Ordering::Relaxed);
            return Ok(());
        }
        let parsed: serde_json::Value = serde_json::from_slice(response_body).map_err(|e| {
            ConnectorError::Dispatch(format!(
                "elasticsearch bulk response was not valid JSON: {e}"
            ))
        })?;
        let items = parsed.get("items").and_then(serde_json::Value::as_array);
        match items {
            None => Err(ConnectorError::Dispatch(
                "elasticsearch bulk response contained no `items` array".to_string(),
            )),
            Some(items) => {
                let (inserted, rejected) = count_bulk_item_outcome(items);
                self.inserted_docs.fetch_add(inserted, Ordering::Relaxed);
                self.rejected_docs.fetch_add(rejected, Ordering::Relaxed);
                if items.len() as u64 != record_count {
                    tracing::warn!(
                        items = items.len(),
                        documents = record_count,
                        inserted,
                        rejected,
                        "elasticsearch bulk response item count mismatch"
                    );
                    return Err(ConnectorError::Dispatch(format!(
                        "elasticsearch bulk response has {} items for {} documents",
                        items.len(),
                        record_count
                    )));
                }
                if rejected > 0 {
                    let total = items.len() as u64;
                    return Err(ConnectorError::Dispatch(format!(
                        "elasticsearch bulk partially failed: {rejected} of {total} documents rejected"
                    )));
                }
                Ok(())
            }
        }
    }

    /// Flush buffered rows as one `_bulk` (no-op when empty). While
    /// backing off, fails fast without touching the transport. 429/503
    /// retries in place up to `max_retries` with exponential backoff
    /// (2s, 4s, ... capped by [`BackoffState`]); terminal failures
    /// restore the buffer and engage backoff. A transport failure drops
    /// the batch and clears the backoff, so the next event dials again.
    ///
    /// 2xx responses are additionally inspected per item: documents
    /// Elasticsearch rejected inside an otherwise successful `_bulk`
    /// are counted via [`Self::rejected_docs`] and reported as a
    /// [`ConnectorError::Dispatch`] without restoring the buffer (the
    /// successful documents are already stored).
    pub async fn flush(&self) -> Result<()> {
        if let Err(err) = self.backoff.lock().check() {
            if self.external_outage_buffer.load(Ordering::Acquire) {
                let _ = self.buffer.lock().take_batch();
            }
            return Err(err);
        }
        let auth = self.config.auth.header_value()?;
        let (rows, oldest) = self.buffer.lock().take_batch();
        if rows.is_empty() {
            return Ok(());
        }
        let now = now_millis();
        let total = rows.len() as u64;
        let mut sendable: Vec<EsRow> = Vec::with_capacity(rows.len());
        let mut body = Vec::new();
        let mut rejected: u64 = 0;
        let mut first_reason: Option<String> = None;
        for (position, row) in rows.into_iter().enumerate() {
            let index = match self
                .config
                .resolve_index_with_payload(&row.topic, &row.payload, now)
            {
                Ok(index) => index,
                Err(e) => {
                    let reason = e.to_string();
                    tracing::warn!(
                        position,
                        topic = row.topic.as_str(),
                        reason = truncate_reason(&reason).as_str(),
                        "elasticsearch document could not be rendered"
                    );
                    rejected += 1;
                    if first_reason.is_none() {
                        first_reason = Some(reason);
                    }
                    continue;
                }
            };
            match self.render_row(&row, &index, now) {
                Ok(pair) => {
                    body.extend_from_slice(&pair);
                    sendable.push(row);
                }
                Err(e) => {
                    let reason = e.to_string();
                    tracing::warn!(
                        position,
                        topic = row.topic.as_str(),
                        reason = truncate_reason(&reason).as_str(),
                        "elasticsearch document could not be rendered"
                    );
                    rejected += 1;
                    if first_reason.is_none() {
                        first_reason = Some(reason);
                    }
                }
            }
        }
        if rejected > 0 {
            self.rejected_docs.fetch_add(rejected, Ordering::Relaxed);
        }
        if sendable.is_empty() {
            let reason = first_reason.unwrap_or_else(|| "no documents".to_string());
            return Err(ConnectorError::Dispatch(format!(
                "elasticsearch: {rejected} of {total} documents could not be rendered: {reason}"
            )));
        }
        let render_error = first_reason.map(|reason| {
            ConnectorError::Dispatch(format!(
                "elasticsearch: {rejected} of {total} documents could not be rendered: {reason}"
            ))
        });
        let mut guard = crate::BatchGuard::new(sendable, {
            let buffer = &self.buffer;
            let external = self.external_outage_buffer.load(Ordering::Acquire);
            move |rows| {
                if !external {
                    buffer.lock().restore(rows, oldest);
                }
            }
        });
        let record_count = guard.len() as u64;
        let mut attempt = 0usize;
        loop {
            match self.transport.bulk_post(body.clone(), auth.clone()).await {
                Ok(BulkOutcome::Indexed {
                    body: response_body,
                }) => {
                    match self.account_bulk_body(&response_body, record_count) {
                        Ok(()) => {
                            guard.complete();
                            self.backoff.lock().success();
                            self.sent_batches.fetch_add(1, Ordering::Relaxed);
                            self.sent_records.fetch_add(record_count, Ordering::Relaxed);
                            if let Some(render_error) = render_error {
                                return Err(render_error);
                            }
                            return Ok(());
                        }
                        Err(e) => {
                            // The HTTP batch landed: successes are stored,
                            // so never restore or retry; just report.
                            guard.complete();
                            self.backoff.lock().success();
                            return Err(e);
                        }
                    }
                }
                Ok(BulkOutcome::IndexedUnverified(reason)) => {
                    // The batch reached Elasticsearch (2xx) but the body
                    // could not be read, so nothing is verified: never
                    // restore or retry, and count nothing as inserted.
                    guard.complete();
                    self.backoff.lock().success();
                    tracing::warn!(
                        reason = truncate_reason(&reason).as_str(),
                        "elasticsearch bulk response body could not be read"
                    );
                    return Err(ConnectorError::Dispatch(format!(
                        "elasticsearch bulk response body could not be read: {reason}"
                    )));
                }
                Ok(BulkOutcome::Retryable(status)) if attempt < self.config.max_retries => {
                    attempt += 1;
                    self.backoff.lock().failure();
                    // Sleep the backoff window inline: rows stay in hand.
                    let wait =
                        Duration::from_secs(2u64.saturating_pow(attempt.min(5) as u32).min(30));
                    tokio::time::sleep(wait).await;
                    tracing::warn!(
                        status,
                        attempt,
                        "elasticsearch bulk backpressure; retrying in place"
                    );
                }
                Ok(BulkOutcome::Retryable(status)) => {
                    self.backoff.lock().failure();
                    return Err(ConnectorError::Connection(format!(
                        "elasticsearch bulk backpressure ({status}) after {attempt} retries"
                    )));
                }
                Ok(BulkOutcome::Failed(status)) => {
                    self.backoff.lock().failure();
                    return Err(ConnectorError::Dispatch(format!(
                        "elasticsearch bulk failed with {status}"
                    )));
                }
                Err(e) => {
                    // The batch did not reach the target. Drop it and
                    // clear the backoff so the next event dials again.
                    guard.complete();
                    self.backoff.lock().success();
                    return Err(e);
                }
            }
        }
    }

    fn build_row(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> Result<EsRow> {
        if topic.as_str().is_empty() {
            return Err(ConnectorError::Dispatch(
                "elasticsearch row requires a non-empty topic".to_string(),
            ));
        }
        std::str::from_utf8(payload).map_err(|_| {
            ConnectorError::Dispatch("elasticsearch payload must be UTF-8".to_string())
        })?;
        Ok(EsRow {
            topic: topic.as_str().to_string(),
            payload: payload.to_vec(),
            raw_payload: super::current_raw_payload().map(|b| b.to_vec()),
            qos: u8::from(qos),
            seq: self.seq.fetch_add(1, Ordering::SeqCst),
        })
    }

    async fn send_entries_direct(&self, rows: Vec<EsRow>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let auth = self.config.auth.header_value()?;
        let now = now_millis();
        let total = rows.len() as u64;
        let mut sendable: Vec<EsRow> = Vec::with_capacity(rows.len());
        let mut sendable_indices: Vec<usize> = Vec::with_capacity(rows.len());
        let mut rejected_indices: Vec<usize> = Vec::new();
        let mut body = Vec::new();
        let mut rejected: u64 = 0;
        let mut first_reason: Option<String> = None;
        for (position, row) in rows.into_iter().enumerate() {
            let index = match self
                .config
                .resolve_index_with_payload(&row.topic, &row.payload, now)
            {
                Ok(index) => index,
                Err(e) => {
                    let reason = e.to_string();
                    tracing::warn!(
                        position,
                        topic = row.topic.as_str(),
                        reason = truncate_reason(&reason).as_str(),
                        "elasticsearch document could not be rendered"
                    );
                    rejected += 1;
                    rejected_indices.push(position);
                    if first_reason.is_none() {
                        first_reason = Some(reason);
                    }
                    continue;
                }
            };
            match self.render_row(&row, &index, now) {
                Ok(pair) => {
                    body.extend_from_slice(&pair);
                    sendable.push(row);
                    sendable_indices.push(position);
                }
                Err(e) => {
                    let reason = e.to_string();
                    tracing::warn!(
                        position,
                        topic = row.topic.as_str(),
                        reason = truncate_reason(&reason).as_str(),
                        "elasticsearch document could not be rendered"
                    );
                    rejected += 1;
                    rejected_indices.push(position);
                    if first_reason.is_none() {
                        first_reason = Some(reason);
                    }
                }
            }
        }
        if rejected > 0 {
            self.rejected_docs.fetch_add(rejected, Ordering::Relaxed);
        }
        if sendable.is_empty() {
            let reason = first_reason.unwrap_or_else(|| "no documents".to_string());
            return Err(ConnectorError::Dispatch(format!(
                "elasticsearch: {rejected} of {total} documents could not be rendered: {reason}"
            )));
        }
        let render_error = first_reason.map(|reason| {
            ConnectorError::Dispatch(format!(
                "elasticsearch: {rejected} of {total} documents could not be rendered: {reason}"
            ))
        });
        let record_count = sendable.len() as u64;
        let mut attempt = 0usize;
        loop {
            match self.transport.bulk_post(body.clone(), auth.clone()).await {
                Ok(BulkOutcome::Indexed {
                    body: response_body,
                }) => match self.account_bulk_body(&response_body, record_count) {
                    Ok(()) => {
                        self.backoff.lock().success();
                        self.sent_batches.fetch_add(1, Ordering::Relaxed);
                        self.sent_records.fetch_add(record_count, Ordering::Relaxed);
                        if let Some(render_error) = render_error {
                            return Err(ConnectorError::BatchPartialOutcome {
                                succeeded: sendable_indices,
                                failed: rejected_indices,
                                retryable: Vec::new(),
                                source: Box::new(render_error),
                            });
                        }
                        return Ok(());
                    }
                    Err(e) => {
                        self.backoff.lock().success();
                        return Err(e);
                    }
                },
                Ok(BulkOutcome::IndexedUnverified(reason)) => {
                    self.backoff.lock().success();
                    tracing::warn!(
                        reason = truncate_reason(&reason).as_str(),
                        "elasticsearch bulk response body could not be read"
                    );
                    return Err(ConnectorError::Dispatch(format!(
                        "elasticsearch bulk response body could not be read: {reason}"
                    )));
                }
                Ok(BulkOutcome::Retryable(status)) if attempt < self.config.max_retries => {
                    attempt += 1;
                    let wait =
                        Duration::from_secs(2u64.saturating_pow(attempt.min(5) as u32).min(30));
                    tokio::time::sleep(wait).await;
                    tracing::warn!(
                        status,
                        attempt,
                        "elasticsearch bulk backpressure; retrying in place"
                    );
                }
                Ok(BulkOutcome::Retryable(status)) => {
                    return Err(ConnectorError::Connection(format!(
                        "elasticsearch bulk backpressure ({status}) after {attempt} retries"
                    )));
                }
                Ok(BulkOutcome::Failed(status)) => {
                    return Err(ConnectorError::Dispatch(format!(
                        "elasticsearch bulk failed with {status}"
                    )));
                }
                Err(e) => {
                    self.backoff.lock().success();
                    return Err(e);
                }
            }
        }
    }

    /// Validate + buffer one event. Returns true when the batch is
    /// full or stale (caller flushes).
    fn buffer_row(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> Result<bool> {
        let row = self.build_row(topic, payload, qos)?;
        Ok(self.buffer.lock().push(row))
    }
}

#[async_trait]
impl Sink for ElasticsearchSink {
    async fn send(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> Result<()> {
        if self.external_outage_buffer.load(Ordering::Acquire) {
            let row = self.build_row(topic, payload, qos)?;
            return self.send_entries_direct(vec![row]).await;
        }
        if self.buffer_row(topic, payload, qos)? {
            self.flush().await?;
        }
        Ok(())
    }

    async fn send_batch(&self, items: &[super::SinkBatchItem]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        if self.external_outage_buffer.load(Ordering::Acquire) {
            let mut rows = Vec::with_capacity(items.len());
            let mut valid_indices = Vec::with_capacity(items.len());
            let mut failed_indices = Vec::new();
            let mut first_invalid: Option<ConnectorError> = None;
            for (index, item) in items.iter().enumerate() {
                let built = super::with_raw_payload_sync(item.raw_payload.as_ref(), || {
                    self.build_row(&item.topic, &item.payload, item.qos)
                });
                match built {
                    Ok(row) => {
                        rows.push(row);
                        valid_indices.push(index);
                    }
                    Err(err) => {
                        failed_indices.push(index);
                        if first_invalid.is_none() {
                            first_invalid = Some(err);
                        }
                    }
                }
            }
            if rows.is_empty() {
                return Err(first_invalid
                    .unwrap_or_else(|| ConnectorError::Dispatch("no valid rows".to_string())));
            }
            return match self.send_entries_direct(rows).await {
                Ok(()) => {
                    if let Some(err) = first_invalid {
                        Err(ConnectorError::BatchPartialOutcome {
                            succeeded: valid_indices,
                            failed: failed_indices,
                            retryable: Vec::new(),
                            source: Box::new(err),
                        })
                    } else {
                        Ok(())
                    }
                }
                Err(ConnectorError::BatchPartialOutcome {
                    succeeded: inner_ok,
                    failed: inner_fail,
                    retryable: inner_retry,
                    source,
                }) => {
                    let succeeded: Vec<usize> = inner_ok
                        .into_iter()
                        .filter_map(|i| valid_indices.get(i).copied())
                        .collect();
                    let mut failed = failed_indices;
                    failed.extend(
                        inner_fail
                            .into_iter()
                            .filter_map(|i| valid_indices.get(i).copied()),
                    );
                    let retryable: Vec<usize> = inner_retry
                        .into_iter()
                        .filter_map(|i| valid_indices.get(i).copied())
                        .collect();
                    Err(ConnectorError::BatchPartialOutcome {
                        succeeded,
                        failed,
                        retryable,
                        source,
                    })
                }
                Err(send_err) => {
                    let (processed, root_err) = send_err.into_partial();
                    let p = processed.min(valid_indices.len());
                    let succeeded = valid_indices[..p].to_vec();
                    let retryable = valid_indices[p..].to_vec();
                    if succeeded.is_empty() && failed_indices.is_empty() {
                        Err(root_err)
                    } else {
                        Err(ConnectorError::BatchPartialOutcome {
                            succeeded,
                            failed: failed_indices,
                            retryable,
                            source: Box::new(root_err),
                        })
                    }
                }
            };
        }
        let mut valid_indices = Vec::with_capacity(items.len());
        let mut failed_indices = Vec::new();
        let mut first_invalid: Option<ConnectorError> = None;
        for (index, item) in items.iter().enumerate() {
            let res = if let Some(raw) = item.raw_payload.clone() {
                super::with_raw_payload(raw, self.send(&item.topic, &item.payload, item.qos)).await
            } else {
                self.send(&item.topic, &item.payload, item.qos).await
            };
            match res {
                Ok(()) => valid_indices.push(index),
                Err(err) => {
                    failed_indices.push(index);
                    if first_invalid.is_none() {
                        first_invalid = Some(err);
                    }
                }
            }
        }
        if let Some(err) = first_invalid {
            Err(ConnectorError::BatchPartialOutcome {
                succeeded: valid_indices,
                failed: failed_indices,
                retryable: Vec::new(),
                source: Box::new(err),
            })
        } else {
            Ok(())
        }
    }

    async fn flush(&self) -> Result<()> {
        ElasticsearchSink::flush(self).await
    }

    fn pending_rows(&self) -> usize {
        self.buffer.lock().len()
    }

    fn set_external_outage_buffer(&self, enabled: bool) {
        self.external_outage_buffer
            .store(enabled, Ordering::Release);
    }

    fn kind(&self) -> &'static str {
        "elasticsearch"
    }
}

/// Management connector handle pairing an id with an Elasticsearch sink.
pub struct ElasticsearchConnector {
    id: String,
    sink: Arc<ElasticsearchSink>,
}

impl ElasticsearchConnector {
    pub fn new(id: impl Into<String>, sink: Arc<ElasticsearchSink>) -> Self {
        Self {
            id: id.into(),
            sink,
        }
    }
}

impl super::Connector for ElasticsearchConnector {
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
    use crate::Sink;

    fn test_config() -> ElasticsearchSinkConfig {
        ElasticsearchSinkConfig {
            endpoint: "http://127.0.0.1:9200".to_string(),
            index_template: "iot-telemetry-${YYYY.MM.dd}".to_string(),
            doc_id_template: None,
            operation: ElasticsearchOperation::Index,
            doc_template: None,
            overwrite: true,
            doc_as_upsert: false,
            require_alias: false,
            routing: None,
            auth: ElasticsearchAuth::None,
            batch_size: 500,
            batch_timeout_ms: 100,
            max_retries: 5,
            request_timeout_ms: None,
        }
    }

    fn test_sink(
        config: ElasticsearchSinkConfig,
    ) -> (Arc<ElasticsearchSink>, Arc<MockElasticsearchTransport>) {
        let transport = Arc::new(MockElasticsearchTransport::new());
        let sink = Arc::new(ElasticsearchSink::new(config, transport.clone()).unwrap());
        (sink, transport)
    }

    #[test]
    fn test_elasticsearch_default_bound() {
        let (sink, _) = test_sink(test_config());
        assert_eq!(sink.buffer.lock().capacity(), 10_000);
    }

    #[test]
    fn test_config_validation() {
        let mut config = test_config();
        assert!(config.validate().is_ok());
        // 2026-09-12T11:18:09.123Z.
        assert_eq!(
            config
                .resolve_index("sensors/t1", 1_789_211_889_123)
                .unwrap(),
            "iot-telemetry-2026.09.12"
        );

        config.endpoint = "127.0.0.1:9200".to_string();
        assert!(config.validate().is_err());
        config.endpoint = "http://127.0.0.1:9200".to_string();

        config.index_template = "UPPER/${YYYY}".to_string();
        assert!(config.validate().is_ok());
        // Uppercase folds down; `/` is illegal in indices and becomes `-`.
        assert_eq!(config.resolve_index("t", 0).unwrap(), "upper-1970");

        config.index_template = "-leading".to_string();
        assert!(config.validate().is_err());
        config.index_template = test_config().index_template;

        config.doc_id_template = Some("${unclosed".to_string());
        assert!(config.validate().is_err());
        config.doc_id_template = Some("${client_id}_${timestamp}".to_string());
        assert!(config.validate().is_ok());

        config.auth = ElasticsearchAuth::Basic {
            username: String::new(),
            password: "p".to_string(),
        };
        assert!(config.validate().is_err());
        config.auth = ElasticsearchAuth::ApiKey {
            key: "  ".to_string(),
        };
        assert!(config.validate().is_err());
        config.auth = ElasticsearchAuth::None;

        config.batch_size = 0;
        assert!(config.validate().is_err());
        // Zero clamped ceilings: huge depths are accepted.
        config.batch_size = 10_000_000;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_auth_headers() {
        assert_eq!(ElasticsearchAuth::None.header_value().unwrap(), None);
        assert_eq!(
            ElasticsearchAuth::Basic {
                username: "elastic".to_string(),
                password: "changeme".to_string(),
            }
            .header_value()
            .unwrap(),
            Some("Basic ZWxhc3RpYzpjaGFuZ2VtZQ==".to_string())
        );
        assert_eq!(
            ElasticsearchAuth::ApiKey {
                key: "abc123".to_string()
            }
            .header_value()
            .unwrap(),
            Some("ApiKey abc123".to_string())
        );
    }

    #[test]
    fn test_doc_id_templates() {
        let config = test_config();
        let payload = br#"{"client_id":"d7","n":3}"#;
        let id = config
            .resolve_doc_id("${client_id}_${timestamp}", "t", payload, 9)
            .unwrap();
        assert!(id.starts_with("d7_"));
        assert_ne!(id, "d7_");
        let id = config
            .resolve_doc_id("${field:n}-${seq}", "t", payload, 9)
            .unwrap();
        assert_eq!(id, "3-9");
        let id = config
            .resolve_doc_id("auto-${seq}", "t", b"not json", 4)
            .unwrap();
        assert_eq!(id, "auto-4");
    }

    #[test]
    fn test_doc_id_accepts_id_clientid_and_rule_fields() {
        let config = test_config();
        let payload = br#"{"id":"abc-123","clientid":"dev-42","temp":23.5}"#;
        assert_eq!(
            config
                .resolve_doc_id("${id}", "sensors/1", payload, 1)
                .unwrap(),
            "abc-123"
        );
        assert_eq!(
            config
                .resolve_doc_id("${clientid}-${temp}", "sensors/1", payload, 1)
                .unwrap(),
            "dev-42-23.5"
        );
        assert_eq!(
            config
                .resolve_doc_id("${.clientid}", "sensors/1", payload, 1)
                .unwrap(),
            "dev-42"
        );
        assert_eq!(
            config
                .resolve_doc_id("prefix-${missing_var}", "sensors/1", payload, 1)
                .unwrap(),
            "prefix-"
        );
    }

    #[tokio::test]
    async fn test_bulk_framing() {
        let mut config = test_config();
        config.batch_size = 2;
        config.doc_id_template = Some("evt-${seq}".to_string());
        let (sink, transport) = test_sink(config);

        sink.send(
            &Topic::new("logs/a").unwrap(),
            &Bytes::from(r#"{"m":"x"}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        sink.send(
            &Topic::new("logs/b").unwrap(),
            &Bytes::from("plain"),
            QoS::AtLeastOnce,
        )
        .await
        .unwrap();
        assert_eq!(sink.sent_batches(), 1);

        let captured = transport.captured();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].auth, None);
        let body = String::from_utf8(captured[0].body.clone()).unwrap();
        assert!(body.ends_with('\n'));
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 4);
        let action: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(action["index"]["_id"], "evt-0");
        assert!(action["index"]["_index"]
            .as_str()
            .unwrap()
            .starts_with("iot-telemetry-"));
        let doc: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(doc["topic"], "logs/a");
        assert_eq!(doc["payload"], serde_json::json!({"m": "x"}));
        // Non-JSON payloads ride as strings.
        let doc: serde_json::Value = serde_json::from_str(lines[3]).unwrap();
        assert_eq!(doc["payload"], "plain");
    }

    #[tokio::test]
    async fn test_doc_template_and_routing_render_payload_fields() {
        let mut config = test_config();
        config.batch_size = 10;
        config.doc_template = Some(r#"{"topic":"${topic}","v":${payload.v}}"#.to_string());
        config.routing = Some("route-${.v}".to_string());
        let (sink, transport) = test_sink(config);

        sink.send(
            &Topic::new("sensors/t1").unwrap(),
            &Bytes::from(r#"{"v":21}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        sink.flush().await.unwrap();

        let captured = transport.captured();
        assert_eq!(captured.len(), 1);
        let body = String::from_utf8(captured[0].body.clone()).unwrap();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 2);
        let action: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(action["index"]["routing"], "route-21");
        let doc: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(doc["v"], 21);
        assert_eq!(doc["topic"], "sensors/t1");
    }

    #[tokio::test]
    async fn test_retry_on_429_then_success() {
        let mut config = test_config();
        config.batch_size = 10;
        config.max_retries = 5;
        // A single scripted 429 exercises the 2s in-place retry sleep.
        let (sink, transport) = test_sink(config);
        transport.script_statuses(vec![429, 200]);

        let topic = Topic::new("t").unwrap();
        sink.send(&topic, &Bytes::from("{}"), QoS::AtMostOnce)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        sink.flush().await.unwrap();
        assert!(started.elapsed() >= Duration::from_secs(2));
        assert_eq!(transport.calls(), 2);
        assert_eq!(sink.sent_batches(), 1);
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_retry_exhaustion_restores_buffer() {
        let mut config = test_config();
        config.batch_size = 10;
        config.max_retries = 0;
        let (sink, transport) = test_sink(config);
        transport.script_statuses(vec![503]);

        let topic = Topic::new("t").unwrap();
        sink.send(&topic, &Bytes::from("{}"), QoS::AtMostOnce)
            .await
            .unwrap();
        let err = sink.flush().await.expect_err("503 must fail");
        assert!(matches!(err, ConnectorError::Connection(_)));
        assert_eq!(sink.buffered_rows(), 1);
        assert_eq!(transport.calls(), 1);
        // The failure must engage real backoff from the broker.
        assert!(
            sink.backoff.lock().retry_after.is_some(),
            "503 must engage backoff"
        );
        // Backoff engaged: immediate retry fails fast, no new call.
        assert!(sink.flush().await.is_err());
        assert_eq!(transport.calls(), 1);
    }

    #[tokio::test]
    async fn test_fatal_status_restores_buffer() {
        let mut config = test_config();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        transport.script_statuses(vec![400]);

        let topic = Topic::new("t").unwrap();
        sink.send(&topic, &Bytes::from("{}"), QoS::AtMostOnce)
            .await
            .unwrap();
        let err = sink.flush().await.expect_err("400 must fail");
        assert!(matches!(err, ConnectorError::Dispatch(_)));
        assert_eq!(sink.buffered_rows(), 1);
    }

    #[tokio::test]
    async fn test_bulk_all_items_succeed_counts_inserted() {
        let mut config = test_config();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        let response = serde_json::json!({
            "took": 5,
            "errors": false,
            "items": [
                {"index": {"_index": "iot", "status": 201}},
                {"index": {"_index": "iot", "status": 201}},
                {"index": {"_index": "iot", "status": 201}}
            ]
        });
        transport.script_responses(vec![(200, serde_json::to_vec(&response).unwrap())]);

        let topic = Topic::new("sensors/a").unwrap();
        for _ in 0..3 {
            sink.send(&topic, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
                .await
                .unwrap();
        }
        sink.flush().await.unwrap();
        assert_eq!(sink.inserted_docs(), 3);
        assert_eq!(sink.rejected_docs(), 0);
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_bulk_partial_item_failures_are_counted_and_reported() {
        let mut config = test_config();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        let response = serde_json::json!({
            "took": 5,
            "errors": true,
            "items": [
                {"index": {"_index": "iot", "status": 201}},
                {"index": {
                    "_index": "iot",
                    "status": 400,
                    "error": {
                        "type": "mapper_parsing_exception",
                        "reason": "failed to parse field [v]"
                    }
                }},
                {"index": {"_index": "iot", "status": 201}}
            ]
        });
        transport.script_responses(vec![(200, serde_json::to_vec(&response).unwrap())]);

        let topic = Topic::new("sensors/a").unwrap();
        for _ in 0..3 {
            sink.send(&topic, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
                .await
                .unwrap();
        }
        let err = sink.flush().await.expect_err("partial failure must err");
        match &err {
            ConnectorError::Dispatch(message) => assert!(
                message.contains("1 of 3"),
                "dispatch must state 1 of 3, got: {message}"
            ),
            other => panic!("expected Dispatch, got: {other:?}"),
        }
        assert_eq!(sink.inserted_docs(), 2);
        assert_eq!(sink.rejected_docs(), 1);
        // Successful documents are already stored: nothing is restored.
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_bulk_malformed_error_body_is_a_clear_error() {
        let mut config = test_config();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        transport.script_responses(vec![(200, br#"{"took":5,"errors":true}"#.to_vec())]);

        let topic = Topic::new("sensors/a").unwrap();
        sink.send(&topic, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
            .await
            .unwrap();
        let err = sink.flush().await.expect_err("malformed body must err");
        assert!(
            matches!(err, ConnectorError::Dispatch(_)),
            "expected Dispatch, got: {err:?}"
        );
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_bulk_body_without_items_is_not_counted_as_success() {
        let mut config = test_config();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        transport.script_responses(vec![(200, br#"{"took":5,"errors":false}"#.to_vec())]);

        let topic = Topic::new("sensors/a").unwrap();
        sink.send(&topic, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
            .await
            .unwrap();
        let err = sink
            .flush()
            .await
            .expect_err("a body without items must err");
        assert!(
            matches!(err, ConnectorError::Dispatch(_)),
            "expected Dispatch, got: {err:?}"
        );
        assert_eq!(sink.inserted_docs(), 0);
        assert_eq!(sink.rejected_docs(), 0);
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_bulk_unreadable_body_is_not_counted_as_success() {
        let mut config = test_config();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        transport.script_unverified("connection reset");

        let topic = Topic::new("sensors/a").unwrap();
        sink.send(&topic, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
            .await
            .unwrap();
        let err = sink.flush().await.expect_err("unreadable body must err");
        match &err {
            ConnectorError::Dispatch(message) => assert!(
                message.contains("elasticsearch bulk response body could not be read")
                    && message.contains("connection reset"),
                "dispatch must report unreadable body, got: {message}"
            ),
            other => panic!("expected Dispatch, got: {other:?}"),
        }
        assert_eq!(sink.inserted_docs(), 0);
        assert_eq!(sink.rejected_docs(), 0);
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_bulk_item_count_mismatch_is_reported() {
        let mut config = test_config();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        let response = serde_json::json!({
            "took": 5,
            "errors": false,
            "items": [
                {"index": {"_index": "iot", "status": 201}},
                {"index": {"_index": "iot", "status": 201}}
            ]
        });
        transport.script_responses(vec![(200, serde_json::to_vec(&response).unwrap())]);

        let topic = Topic::new("sensors/a").unwrap();
        for _ in 0..3 {
            sink.send(&topic, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
                .await
                .unwrap();
        }
        let err = sink.flush().await.expect_err("item mismatch must err");
        match &err {
            ConnectorError::Dispatch(message) => assert!(
                message.contains("has 2 items for 3 documents"),
                "dispatch must state 2 items for 3 documents, got: {message}"
            ),
            other => panic!("expected Dispatch, got: {other:?}"),
        }
        assert_eq!(sink.inserted_docs(), 2);
        assert_eq!(sink.rejected_docs(), 0);
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_mixed_topic_batch_uses_index_per_document() {
        let mut config = test_config();
        config.index_template = "iot-${topic}".to_string();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config.clone());

        sink.send(
            &Topic::new("sensors/a").unwrap(),
            &Bytes::from(r#"{"v":1}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        sink.send(
            &Topic::new("sensors/b").unwrap(),
            &Bytes::from(r#"{"v":2}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        sink.flush().await.unwrap();

        let captured = transport.captured();
        assert_eq!(captured.len(), 1);
        let body = String::from_utf8(captured[0].body.clone()).unwrap();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 4);
        let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        let second: serde_json::Value = serde_json::from_str(lines[2]).unwrap();
        let first_index = first["index"]["_index"].as_str().unwrap().to_string();
        let second_index = second["index"]["_index"].as_str().unwrap().to_string();
        assert_ne!(first_index, second_index);
        assert_eq!(
            first_index,
            config.resolve_index("sensors/a", now_millis()).unwrap()
        );
        assert_eq!(
            second_index,
            config.resolve_index("sensors/b", now_millis()).unwrap()
        );
    }

    #[tokio::test]
    async fn test_unrenderable_row_is_rejected_and_rest_is_sent() {
        let mut config = test_config();
        config.index_template = "${topic}".to_string();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);
        let response = serde_json::json!({
            "took": 5,
            "errors": false,
            "items": [
                {"index": {"_index": "sensors-a", "status": 201}},
                {"index": {"_index": "sensors-b", "status": 201}}
            ]
        });
        transport.script_responses(vec![(200, serde_json::to_vec(&response).unwrap())]);

        sink.send(
            &Topic::new("sensors/a").unwrap(),
            &Bytes::from(r#"{"v":1}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        // Resolves to `_bad`, which `resolve_index` rejects as an invalid index.
        sink.send(
            &Topic::new("_bad").unwrap(),
            &Bytes::from(r#"{"v":2}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        sink.send(
            &Topic::new("sensors/b").unwrap(),
            &Bytes::from(r#"{"v":3}"#),
            QoS::AtMostOnce,
        )
        .await
        .unwrap();
        let err = sink.flush().await.expect_err("one bad row must err");
        match &err {
            ConnectorError::Dispatch(message) => assert!(
                message.contains("1 of 3"),
                "dispatch must state 1 of 3, got: {message}"
            ),
            other => panic!("expected Dispatch, got: {other:?}"),
        }
        assert_eq!(transport.calls(), 1);
        let body = String::from_utf8(transport.captured()[0].body.clone()).unwrap();
        assert_eq!(body.lines().count(), 4);
        assert_eq!(sink.rejected_docs(), 1);
        assert_eq!(sink.inserted_docs(), 2);
        assert_eq!(sink.buffered_rows(), 0);
    }

    #[tokio::test]
    async fn test_all_rows_unrenderable_skips_transport() {
        let mut config = test_config();
        config.index_template = "${topic}".to_string();
        config.batch_size = 10;
        let (sink, transport) = test_sink(config);

        for topic in ["_bad-a", "_bad-b"] {
            sink.send(
                &Topic::new(topic).unwrap(),
                &Bytes::from(r#"{"v":1}"#),
                QoS::AtMostOnce,
            )
            .await
            .unwrap();
        }
        let err = sink.flush().await.expect_err("all bad rows must err");
        assert!(
            matches!(err, ConnectorError::Dispatch(_)),
            "expected Dispatch, got: {err:?}"
        );
        assert_eq!(transport.calls(), 0);
        assert_eq!(sink.rejected_docs(), 2);
        assert_eq!(sink.buffered_rows(), 0);
    }

    fn qual_env(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }

    /// Require a non-empty qualification variable; panics (fail closed)
    /// when it is missing instead of passing vacuously.
    fn qual_require(name: &str) -> String {
        qual_env(name).unwrap_or_else(|| {
            panic!(
                "{name} must be set for qualification; failing closed instead of passing vacuously"
            )
        })
    }

    /// Raw admin call through the official driver client (index setup,
    /// refresh and query-back). Auth rides the same `Authorization`
    /// value the sink attaches to its `_bulk` posts.
    async fn qual_send(
        client: &elasticsearch::Elasticsearch,
        method: elasticsearch::http::Method,
        path: &str,
        auth: &Option<String>,
        body: &[u8],
    ) -> (u16, String) {
        let mut headers = http::HeaderMap::new();
        if let Some(value) = auth {
            headers.insert(
                http::header::AUTHORIZATION,
                value
                    .parse::<http::HeaderValue>()
                    .expect("qual auth header"),
            );
        }
        let response = client
            .send(
                method,
                path,
                headers,
                Option::<&serde_json::Value>::None,
                Some(body),
                Some(Duration::from_secs(15)),
            )
            .await
            .expect("qual admin request");
        let status = response.status_code().as_u16();
        let text = response.text().await.expect("qual admin body");
        (status, text)
    }

    /// Qualification against a real Elasticsearch / OpenSearch server
    /// via the official `elasticsearch` driver.
    ///
    /// Run with e.g.:
    /// `ELASTICSEARCH_URL=http://127.0.0.1:9200 ELASTICSEARCH_INDEX=qual-es-b317-docs \
    ///  ELASTICSEARCH_TEMPLATE=qual-es-b317-tpl \
    ///  cargo test -p broker-connectors --lib elasticsearch::tests::test_qualify_driver_write_path -- --ignored --nocapture --test-threads=1`
    ///
    /// Creates an index template + index, streams 2000 docs (10 keys x
    /// 200 rows) through the broker's rule path
    /// ([`crate::ConnectorManager`] -> [`ElasticsearchSink`] on
    /// [`DriverElasticsearchTransport`], which is exactly what the rule
    /// engine's `ForwardConnector` action calls; never `sink.send`
    /// directly), refreshes, asserts `_count` returns 2000 and every
    /// key reads back exactly 200 rows, proves a scripted 429 backs
    /// off without loss, then deletes the index + template it created.
    /// Panics when its environment is missing (fail closed, never
    /// skips).
    #[tokio::test]
    #[ignore = "needs a real Elasticsearch/OpenSearch server (see ELASTICSEARCH_* env)"]
    async fn test_qualify_driver_write_path() {
        use crate::ConnectorManager;
        use elasticsearch::http::Method;

        let endpoint = qual_require("ELASTICSEARCH_URL");
        let index = qual_require("ELASTICSEARCH_INDEX");
        let template = qual_require("ELASTICSEARCH_TEMPLATE");
        let auth = match (
            qual_env("ELASTICSEARCH_USERNAME"),
            qual_env("ELASTICSEARCH_PASSWORD"),
        ) {
            (Some(username), Some(password)) => ElasticsearchAuth::Basic { username, password },
            _ => match qual_env("ELASTICSEARCH_API_KEY") {
                Some(key) => ElasticsearchAuth::ApiKey { key },
                None => ElasticsearchAuth::None,
            },
        };
        let auth_header = auth.header_value().expect("qual auth header");

        let config = ElasticsearchSinkConfig {
            endpoint: endpoint.clone(),
            index_template: index.clone(),
            doc_id_template: None,
            operation: ElasticsearchOperation::Index,
            doc_template: None,
            overwrite: true,
            doc_as_upsert: false,
            require_alias: false,
            routing: None,
            auth,
            batch_size: 500,
            batch_timeout_ms: 50,
            max_retries: 5,
            request_timeout_ms: Some(15_000),
        };
        config.validate().expect("qual config validates");

        let transport =
            Arc::new(DriverElasticsearchTransport::new(&config).expect("qual transport"));
        let client = transport.client();

        // Server version for the report when the server reports one;
        // otherwise it is omitted (never a constant standing in for a
        // measurement).
        let (status, info) = qual_send(client, Method::Get, "/", &auth_header, b"").await;
        assert!(
            (200..300).contains(&status),
            "server info must succeed, got {status}: {info}"
        );
        let version: Option<String> = serde_json::from_str::<serde_json::Value>(&info)
            .ok()
            .and_then(|info| {
                info.get("version")
                    .and_then(|version| version.get("number"))
                    .and_then(|number| number.as_str())
                    .map(str::to_string)
            });
        match version {
            Some(version) => {
                eprintln!("qual server: version={version} endpoint={endpoint} index={index}");
            }
            None => {
                eprintln!("qual server: version unavailable endpoint={endpoint} index={index}");
            }
        }

        // Fresh index (delete stale, create) plus a composable index
        // template covering it; legacy `_template` is the fallback for
        // servers without composable templates.
        let (status, _) = qual_send(
            client,
            Method::Delete,
            format!("/{index}").as_str(),
            &auth_header,
            b"",
        )
        .await;
        assert!(
            (200..300).contains(&status) || status == 404,
            "stale delete must succeed or 404, got {status}"
        );
        let template_body = serde_json::json!({
            "index_patterns": [index.as_str()],
            "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0}},
        })
        .to_string();
        let (status, body) = qual_send(
            client,
            Method::Put,
            format!("/_index_template/{template}").as_str(),
            &auth_header,
            template_body.as_bytes(),
        )
        .await;
        if !(200..300).contains(&status) {
            let (legacy_status, legacy_body) = qual_send(
                client,
                Method::Put,
                format!("/_template/{template}").as_str(),
                &auth_header,
                template_body.as_bytes(),
            )
            .await;
            assert!(
                (200..300).contains(&legacy_status),
                "index template must be accepted, got {status}: {body} / legacy {legacy_status}: {legacy_body}"
            );
        }
        let (status, body) = qual_send(
            client,
            Method::Put,
            format!("/{index}").as_str(),
            &auth_header,
            b"{}".as_slice(),
        )
        .await;
        assert!(
            (200..300).contains(&status),
            "index create must succeed, got {status}: {body}"
        );

        let sink = Arc::new(ElasticsearchSink::new(config, transport.clone()).expect("qual sink"));
        assert_eq!(sink.kind(), "elasticsearch");
        // The broker's path: rule actions deliver through the shared
        // connector manager, so the qualification sends through it and
        // never `sink.send` directly.
        const KEYS: u32 = 10;
        const ROWS_PER_KEY: u32 = 200;
        const ROWS_TOTAL: u32 = KEYS * ROWS_PER_KEY;
        let manager = ConnectorManager::new();
        manager.register("qual-es", sink.clone());

        for seq in 0..ROWS_TOTAL {
            let key = seq % KEYS;
            let topic = Topic::new(format!("qual/es/{key:02}")).expect("qual topic");
            let payload = Bytes::from(format!(
                r#"{{"client_id":"qual-{seq:04}","seq":{seq},"temperature":{:.2}}}"#,
                20.0 + f64::from(seq) * 0.01
            ));
            manager
                .send("qual-es", &topic, &payload, QoS::AtLeastOnce)
                .await
                .expect("qual send");
        }
        sink.flush().await.expect("qual flush");
        assert_eq!(sink.sent_records(), u64::from(ROWS_TOTAL));
        eprintln!("qual rows sent: records={ROWS_TOTAL} keys={KEYS} index={index}");

        // Row count asserted back from the server, not the counters.
        let (status, body) = qual_send(
            client,
            Method::Post,
            format!("/{index}/_refresh").as_str(),
            &auth_header,
            b"",
        )
        .await;
        assert!(
            (200..300).contains(&status),
            "refresh must succeed, got {status}: {body}"
        );
        let (status, body) = qual_send(
            client,
            Method::Get,
            format!("/{index}/_count").as_str(),
            &auth_header,
            b"",
        )
        .await;
        assert!(
            (200..300).contains(&status),
            "count must succeed, got {status}: {body}"
        );
        let count: u64 = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|count| count.get("count")?.as_u64())
            .expect("count body carries a count");
        assert_eq!(count, u64::from(ROWS_TOTAL));

        // Exact counts by key: every key present with exactly its share.
        // At-least-once permits duplicates, never loss, and the bulk
        // write path is synchronous, so each key must read back whole.
        // The per-document `topic` field is read back from `_source`
        // (no mapping assumption beyond the stored source).
        let search_body = serde_json::json!({"size": ROWS_TOTAL, "query": {"match_all": {}}})
            .to_string()
            .into_bytes();
        let (status, body) = qual_send(
            client,
            Method::Post,
            format!("/{index}/_search").as_str(),
            &auth_header,
            &search_body,
        )
        .await;
        assert!(
            (200..300).contains(&status),
            "search must succeed, got {status}: {body}"
        );
        let search: serde_json::Value =
            serde_json::from_str(&body).expect("search body carries hits");
        let hits = search
            .get("hits")
            .and_then(|hits| hits.get("hits"))
            .and_then(serde_json::Value::as_array)
            .expect("search body carries hits.hits");
        assert_eq!(hits.len(), ROWS_TOTAL as usize, "qual hits: {body}");
        let mut per_key = std::collections::HashMap::<String, u64>::new();
        for hit in hits {
            let topic = hit
                .get("_source")
                .and_then(|source| source.get("topic"))
                .and_then(serde_json::Value::as_str)
                .expect("search hit carries _source.topic");
            *per_key.entry(topic.to_string()).or_default() += 1;
        }
        assert_eq!(per_key.len(), KEYS as usize, "qual keys: {per_key:?}");
        for key in 0..KEYS {
            let expected = format!("qual/es/{key:02}");
            assert_eq!(
                per_key.get(&expected),
                Some(&u64::from(ROWS_PER_KEY)),
                "qual key {expected:?} count mismatch: {per_key:?}"
            );
        }
        eprintln!(
            "qual rows asserted: count={ROWS_TOTAL} each of {KEYS} keys={ROWS_PER_KEY} index={index}"
        );

        // A 429 engages backoff and restores the buffer: nothing is
        // lost (mock path through the same manager, no sleep with
        // max_retries=0).
        let mut throttle_config = test_config();
        throttle_config.batch_size = 10;
        throttle_config.max_retries = 0;
        let (throttle_sink, throttle_transport) = test_sink(throttle_config);
        throttle_transport.script_statuses(vec![429]);
        let throttle_manager = ConnectorManager::new();
        throttle_manager.register("qual-es-throttle", throttle_sink.clone());
        let throttle_topic = Topic::new("qual/es/throttle").unwrap();
        throttle_manager
            .send(
                "qual-es-throttle",
                &throttle_topic,
                &Bytes::from(r#"{"v":1}"#),
                QoS::AtMostOnce,
            )
            .await
            .unwrap();
        let err = throttle_sink.flush().await.expect_err("429 must back off");
        assert!(matches!(err, ConnectorError::Connection(_)));
        assert_eq!(throttle_sink.buffered_rows(), 1);
        // Backoff engaged: immediate retry fails fast, no new call.
        assert!(throttle_sink.flush().await.is_err());
        assert_eq!(throttle_transport.calls(), 1);

        // Cleanup the index + template we created.
        let (status, body) = qual_send(
            client,
            Method::Delete,
            format!("/{index}").as_str(),
            &auth_header,
            b"",
        )
        .await;
        assert!(
            (200..300).contains(&status),
            "qual cleanup index, got {status}: {body}"
        );
        let (status, _) = qual_send(
            client,
            Method::Delete,
            format!("/_index_template/{template}").as_str(),
            &auth_header,
            b"",
        )
        .await;
        if !(200..300).contains(&status) {
            let (legacy_status, legacy_body) = qual_send(
                client,
                Method::Delete,
                format!("/_template/{template}").as_str(),
                &auth_header,
                b"",
            )
            .await;
            assert!(
                (200..300).contains(&legacy_status),
                "qual cleanup template, got {status} / legacy {legacy_status}: {legacy_body}"
            );
        }
        eprintln!("qual cleanup: deleted index {index} and template {template}");
    }

    #[test]
    fn validate_accepts_rule_projected_fields_and_rejects_bad_templates() {
        let mut cfg = test_config();
        cfg.doc_id_template = Some("${seq}".to_string());
        cfg.doc_template =
            Some(r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#.to_string());
        assert!(
            cfg.validate().is_ok(),
            "rule fields in doc_template and doc_id_template must pass creation validation"
        );

        let mut bad_json = test_config();
        bad_json.doc_template = Some("not-json ${clientid}".to_string());
        assert!(bad_json.validate().is_err());

        let mut non_obj = test_config();
        non_obj.doc_template = Some("[1,2,3]".to_string());
        assert!(non_obj.validate().is_err());

        let mut unclosed = test_config();
        unclosed.doc_template = Some(r#"{"temp":${temp"#.to_string());
        assert!(unclosed.validate().is_err());

        let mut empty_var = test_config();
        empty_var.doc_id_template = Some("${}".to_string());
        assert!(empty_var.validate().is_err());

        // Missing field at send time must still error for the row.
        assert!(cfg
            .render_doc(
                cfg.doc_template.as_deref().unwrap(),
                "e2e/t",
                br#"{"clientid":"c1"}"#,
                1,
                0,
            )
            .is_err());

        // Built-in names under `payload.` and nested dotted paths must pass validation.
        let mut nested = test_config();
        nested.doc_template = Some(
            r#"{"ts":${payload.timestamp},"nested":${payload.a.b},"flat":${a.b}}"#.to_string(),
        );
        assert!(
            nested.validate().is_ok(),
            "payload.timestamp, payload.a.b, and a.b must pass validation"
        );
    }
}
