//! ClickHouse analytical sink (INDRA-181).
//!
//! Buffers MQTT events as typed rows (`topic String`, `qos UInt8`,
//! `payload String`) and flushes full or stale batches to ClickHouse
//! over its HTTP interface. Batching, restore-on-failure and backoff
//! reuse the shared [`super::BatchQueue`] / [`super::BackoffState`]
//! helpers, so the contract matches the MySQL/PostgreSQL sinks:
//! failed flushes keep the buffer, engage backoff, and propagate the
//! error.
//!
//! Production writes go through the maintained `clickhouse` (official)
//! driver ([`DriverClickHouseTransport`]): the driver holds the HTTP
//! pool, Basic auth and database, and inserts [`ClickHouseRow`] with
//! `RowBinaryWithNamesAndTypes` (server-side type validation). The
//! legacy `INSERT INTO db.table FORMAT JSONEachRow` wire shape is kept
//! in [`HttpClickHouseTransport`] for the offline loopback tests and
//! for deployments that pin the JSON wire format.
//!
//! Identifier interpolation (`database`, `table`, `format`) is
//! injection-safe by construction: identifiers must match
//! `[A-Za-z0-9_]+` and the format must come from a fixed whitelist.
//! TODO(parity): driver path uses RowBinaryWithNamesAndTypes while the
//! HTTP fallback uses FORMAT JSONEachRow; confirm the two encodings stay
//! equivalent for topic/qos/payload (UTF-8, UInt8 range).

use async_trait::async_trait;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::{BackoffState, BatchQueue, ConnectorError, Result, Sink};

/// Insert formats accepted for the `FORMAT` clause on the HTTP fallback.
const ALLOWED_FORMATS: &[&str] = &[
    "JSONEachRow",
    "JSONStringsEachRow",
    "JSONObjectEachRow",
    "TabSeparated",
    "CSV",
];

fn is_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn default_username() -> String {
    "default".to_string()
}

fn default_request_timeout_ms() -> Option<u64> {
    None
}

/// ClickHouse sink configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClickHouseSinkConfig {
    /// Base HTTP endpoint, e.g. `http://ch:8123`.
    pub endpoint: String,
    pub database: String,
    pub table: String,
    /// Insert format (whitelisted) for the HTTP fallback; defaults to
    /// `JSONEachRow`. The driver path validates it but writes with its
    /// native RowBinary encoding.
    pub format: String,
    /// Max rows buffered before a flush (the bound; validated `>= 1`).
    /// Small batches bound per-connector memory on the publish path;
    /// offline tests use 2, the rule-engine fan-out uses 100, and the
    /// qualification run uses 500 (5000 rows in 10 INSERTs).
    pub batch_size: usize,
    /// Linger in ms before a partial batch flushes (stale-batch bound).
    pub batch_timeout_ms: u64,
    /// ClickHouse user (default `default`).
    #[serde(default = "default_username")]
    pub username: String,
    /// ClickHouse password (default empty).
    #[serde(default)]
    pub password: String,
    /// Per-request HTTP timeout in ms (defaults to 5000 ms if omitted,
    /// so a hung server fails closed instead of stalling the flush).
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: Option<u64>,
}

impl ClickHouseSinkConfig {
    pub fn validate(&self) -> Result<()> {
        if !self.endpoint.starts_with("http://") && !self.endpoint.starts_with("https://") {
            return Err(ConnectorError::Dispatch(format!(
                "clickhouse endpoint must be http(s): {:?}",
                self.endpoint
            )));
        }
        if !is_identifier(&self.database) {
            return Err(ConnectorError::Dispatch(format!(
                "clickhouse database must match [A-Za-z0-9_]+: {:?}",
                self.database
            )));
        }
        if !is_identifier(&self.table) {
            return Err(ConnectorError::Dispatch(format!(
                "clickhouse table must match [A-Za-z0-9_]+: {:?}",
                self.table
            )));
        }
        if !ALLOWED_FORMATS.contains(&self.format.as_str()) {
            return Err(ConnectorError::Dispatch(format!(
                "clickhouse format must be one of {ALLOWED_FORMATS:?}: {:?}",
                self.format
            )));
        }
        if self.username.is_empty() {
            return Err(ConnectorError::Dispatch(
                "clickhouse username must not be empty".to_string(),
            ));
        }
        if self.batch_size == 0 {
            return Err(ConnectorError::Dispatch(
                "clickhouse batch_size must be >= 1".to_string(),
            ));
        }
        Ok(())
    }

    /// `INSERT INTO <db>.<table> FORMAT <format>` (identifiers already
    /// validated, so interpolation is safe). Used by the HTTP fallback.
    pub fn insert_query(&self) -> String {
        format!(
            "INSERT INTO {}.{} FORMAT {}",
            self.database, self.table, self.format
        )
    }

    /// `db.table` after validation (safe to interpolate into DDL/DML).
    pub fn qualified_table(&self) -> Result<String> {
        self.validate()?;
        Ok(format!("{}.{}", self.database, self.table))
    }

    /// DDL for the analytical events table. The column order matches
    /// [`ClickHouseRow`] field order so the driver's
    /// RowBinaryWithNamesAndTypes validation accepts it.
    pub fn create_table_ddl(&self) -> Result<String> {
        self.validate()?;
        Ok(format!(
            "CREATE TABLE IF NOT EXISTS {}.{} (topic String, qos UInt8, payload String) ENGINE = MergeTree() ORDER BY tuple()",
            self.database, self.table
        ))
    }

    /// Per-request HTTP timeout; falls back to 5000 ms if not configured.
    pub fn request_timeout(&self) -> Duration {
        Duration::from_millis(self.request_timeout_ms.unwrap_or(5_000).max(1))
    }

    /// Build the official driver client for this config (HTTP pool,
    /// auth, database). Used by [`DriverClickHouseTransport`] and by
    /// qualification tests for DDL/SELECT.
    pub fn driver_client(&self) -> Result<clickhouse::Client> {
        self.validate()?;
        Ok(clickhouse::Client::default()
            .with_url(self.endpoint.clone())
            .with_user(self.username.clone())
            .with_password(self.password.clone())
            .with_database(self.database.clone()))
    }
}

/// One buffered row: topic, QoS value, UTF-8 payload.
///
/// Type mapping: `topic` -> `String`, `qos` -> `UInt8`, `payload` ->
/// `String`. Field order matches [`ClickHouseSinkConfig::create_table_ddl`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, clickhouse::Row)]
pub struct ClickHouseRow {
    pub topic: String,
    pub qos: u8,
    pub payload: String,
}

fn render_row(row: &ClickHouseRow) -> String {
    serde_json::json!({
        "topic": row.topic,
        "qos": row.qos,
        "payload": row.payload,
    })
    .to_string()
}

fn escape_clickhouse_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0' => out.push_str("\\0"),
            other => out.push(other),
        }
    }
    out.push('\'');
    out
}

/// Render a ClickHouse SQL template preserving numeric JSON types
/// (`20.5` stays `20.5`, never coerced to `0`), escaping strings safely,
/// resolving `${payload}` to the preserved raw payload, and emitting `NULL`
/// for missing or null optional fields.
pub fn render_clickhouse_sql(
    template: &str,
    topic: &Topic,
    qos: QoS,
    payload: &Bytes,
) -> Result<String> {
    let compiled = crate::postgres::compile_template_sql(
        template,
        crate::postgres::SqlPlaceholderStyle::Question,
    );
    if compiled.params.is_empty() {
        return Ok(template.to_string());
    }
    let values = crate::postgres::resolve_sql_params(&compiled.params, topic, qos, payload);
    let mut out = String::with_capacity(template.len() + 32);
    let mut param_idx = 0usize;
    let bytes = compiled.sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            let start = i;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&compiled.sql[start..i]);
            continue;
        }
        if b == b'?' && param_idx < values.len() {
            match &values[param_idx] {
                crate::postgres::SqlParam::Null => out.push_str("NULL"),
                crate::postgres::SqlParam::Bool(v) => {
                    out.push_str(if *v { "true" } else { "false" })
                }
                crate::postgres::SqlParam::Int(v) => out.push_str(&v.to_string()),
                crate::postgres::SqlParam::Float(v) => out.push_str(&v.to_string()),
                crate::postgres::SqlParam::Text(s) => out.push_str(&escape_clickhouse_string(s)),
            }
            param_idx += 1;
            i += 1;
            continue;
        }
        let ch = compiled.sql[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }
    Ok(out)
}

fn map_driver_error(err: clickhouse::error::Error) -> ConnectorError {
    // TODO(parity): driver does not expose retryable vs terminal kinds;
    // treat every driver failure as transient (fail closed, retry) until
    // the taxonomy is mapped.
    ConnectorError::Connection(format!("clickhouse driver failed: {err}"))
}

// ---------------------------------------------------------------------------
// Transport.
// ---------------------------------------------------------------------------

/// Scripted outcome for the mock transport.
#[derive(Debug, Clone)]
pub enum MockClickHouseOutcome {
    Success,
    ConnectionError(String),
    DispatchError(String),
}

/// One captured batch.
#[derive(Debug, Clone)]
pub struct CapturedClickHouseBatch {
    pub database: String,
    pub table: String,
    pub format: String,
    pub rows: Vec<ClickHouseRow>,
}

#[async_trait]
pub trait ClickHouseTransport: Send + Sync {
    async fn insert_rows(&self, rows: &[ClickHouseRow]) -> Result<u64>;

    /// Insert `rows` and report how many leading rows were acknowledged on partial failure.
    async fn insert_rows_outcome(&self, rows: &[ClickHouseRow]) -> (u64, Result<()>) {
        match self.insert_rows(rows).await {
            Ok(count) => (count, Ok(())),
            Err(err) => (0, Err(err)),
        }
    }

    /// Insert `rows` with optional per-row raw ingress payloads aligned by index.
    async fn insert_rows_outcome_with_raw(
        &self,
        rows: &[ClickHouseRow],
        _raw_payloads: &[Option<Bytes>],
    ) -> (u64, Result<()>) {
        self.insert_rows_outcome(rows).await
    }
}

/// In-memory transport with scripted outcomes (tests, dry runs).
#[derive(Debug, Default)]
pub struct MockClickHouseTransport {
    scripted: parking_lot::Mutex<std::collections::VecDeque<MockClickHouseOutcome>>,
    captured: parking_lot::Mutex<Vec<CapturedClickHouseBatch>>,
    database: parking_lot::Mutex<String>,
    table: parking_lot::Mutex<String>,
    format: parking_lot::Mutex<String>,
}

impl MockClickHouseTransport {
    pub fn new(database: &str, table: &str, format: &str) -> Self {
        Self {
            scripted: parking_lot::Mutex::new(std::collections::VecDeque::new()),
            captured: parking_lot::Mutex::new(Vec::new()),
            database: parking_lot::Mutex::new(database.to_string()),
            table: parking_lot::Mutex::new(table.to_string()),
            format: parking_lot::Mutex::new(format.to_string()),
        }
    }

    /// Queue outcomes consumed in order (default: success).
    pub fn script_outcomes(&self, outcomes: Vec<MockClickHouseOutcome>) {
        *self.scripted.lock() = outcomes.into_iter().collect();
    }

    pub fn captured(&self) -> Vec<CapturedClickHouseBatch> {
        self.captured.lock().clone()
    }
}

#[async_trait]
impl ClickHouseTransport for MockClickHouseTransport {
    async fn insert_rows(&self, rows: &[ClickHouseRow]) -> Result<u64> {
        let count = rows.len() as u64;
        self.captured.lock().push(CapturedClickHouseBatch {
            database: self.database.lock().clone(),
            table: self.table.lock().clone(),
            format: self.format.lock().clone(),
            rows: rows.to_vec(),
        });
        match self.scripted.lock().pop_front() {
            None | Some(MockClickHouseOutcome::Success) => Ok(count),
            Some(MockClickHouseOutcome::ConnectionError(message)) => {
                Err(ConnectorError::Connection(message))
            }
            Some(MockClickHouseOutcome::DispatchError(message)) => {
                Err(ConnectorError::Dispatch(message))
            }
        }
    }
}

/// HTTP fallback transport: one `POST ?query=INSERT ... FORMAT ...`
/// with Basic auth when a username/password is configured.
pub struct HttpClickHouseTransport {
    config: ClickHouseSinkConfig,
    client: reqwest::Client,
    ssrf: broker_config::SsrfConf,
    sql_template: Option<String>,
}

impl HttpClickHouseTransport {
    pub fn new(config: &ClickHouseSinkConfig, client: reqwest::Client) -> Result<Self> {
        Self::with_client_and_ssrf(config, client, broker_config::SsrfConf::default())
    }

    /// Build a ClickHouse HTTP transport guarded by `ssrf`.
    pub fn new_with_ssrf(
        config: &ClickHouseSinkConfig,
        ssrf: &broker_config::SsrfConf,
    ) -> Result<Self> {
        let client = crate::http_ssrf::build_http_client(ssrf, Some(config.request_timeout()))
            .map_err(|err| ConnectorError::Connection(format!("clickhouse client error: {err}")))?;
        Self::with_client_and_ssrf(config, client, ssrf.clone())
    }

    /// Build a ClickHouse HTTP transport with an explicit client and SSRF policy.
    pub fn with_client_and_ssrf(
        config: &ClickHouseSinkConfig,
        client: reqwest::Client,
        ssrf: broker_config::SsrfConf,
    ) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config: config.clone(),
            client,
            ssrf,
            sql_template: None,
        })
    }

    /// Configure an optional action-level SQL template (e.g.
    /// `INSERT INTO telemetry(clientid, temp, note) VALUES (${clientid}, ${temp}, ${note})`).
    pub fn with_sql_template(mut self, sql: impl Into<String>) -> Self {
        let s = sql.into();
        self.sql_template = if s.trim().is_empty() { None } else { Some(s) };
        self
    }
}

/// Read at most `max_bytes` from an HTTP error response body so a large or
/// streaming 4xx/5xx body cannot cause unbounded memory allocation, then drop
/// the response and return up to `max_chars` trimmed diagnostic characters.
async fn read_bounded_error_snippet(
    mut response: reqwest::Response,
    max_bytes: usize,
    max_chars: usize,
) -> String {
    let mut buf = Vec::with_capacity(max_bytes.min(1024));
    while buf.len() < max_bytes {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = max_bytes - buf.len();
                let take = chunk.len().min(remaining);
                buf.extend_from_slice(&chunk[..take]);
                if chunk.len() >= remaining {
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    drop(response);
    let text = String::from_utf8_lossy(&buf);
    text.trim().chars().take(max_chars).collect()
}

#[async_trait]
impl ClickHouseTransport for HttpClickHouseTransport {
    async fn insert_rows(&self, rows: &[ClickHouseRow]) -> Result<u64> {
        let (inserted, outcome) = self.insert_rows_outcome(rows).await;
        outcome.map(|()| inserted)
    }

    async fn insert_rows_outcome(&self, rows: &[ClickHouseRow]) -> (u64, Result<()>) {
        self.insert_rows_outcome_with_raw(rows, &[]).await
    }

    async fn insert_rows_outcome_with_raw(
        &self,
        rows: &[ClickHouseRow],
        raw_payloads: &[Option<Bytes>],
    ) -> (u64, Result<()>) {
        if rows.is_empty() {
            return (0, Ok(()));
        }
        let url = format!("{}/", self.config.endpoint.trim_end_matches('/'));
        if let Err(reason) = crate::http_ssrf::validate_http_url(&url, &self.ssrf) {
            return (
                0,
                Err(ConnectorError::Connection(format!(
                    "clickhouse post failed: {reason}"
                ))),
            );
        }
        if let Some(sql_tpl) = self.sql_template.as_deref() {
            let mut inserted = 0u64;
            for (idx, row) in rows.iter().enumerate() {
                let topic = match Topic::new(row.topic.clone()) {
                    Ok(topic) => topic,
                    Err(e) => {
                        return (
                            inserted,
                            Err(ConnectorError::Dispatch(format!(
                                "clickhouse invalid topic: {e}"
                            ))),
                        );
                    }
                };
                let qos = QoS::try_from(row.qos).unwrap_or(QoS::AtMostOnce);
                let payload = Bytes::from(row.payload.clone());
                let raw = raw_payloads.get(idx).and_then(Option::as_ref);
                let rendered_sql = match crate::with_raw_payload_sync(raw, || {
                    render_clickhouse_sql(sql_tpl, &topic, qos, &payload)
                }) {
                    Ok(sql) => sql,
                    Err(err) => return (inserted, Err(err)),
                };
                let mut request = self
                    .client
                    .post(&url)
                    .query(&[
                        ("database", self.config.database.as_str()),
                        ("query", rendered_sql.as_str()),
                    ])
                    .header(reqwest::header::CONTENT_TYPE, "text/plain")
                    .header(reqwest::header::CONTENT_LENGTH, 0)
                    .body(Vec::<u8>::new())
                    .timeout(self.config.request_timeout());
                if !self.config.username.is_empty() {
                    request = request.basic_auth(
                        self.config.username.clone(),
                        Some(self.config.password.clone()),
                    );
                }
                let response = match request.send().await {
                    Ok(resp) => resp,
                    Err(e) => {
                        return (
                            inserted,
                            Err(ConnectorError::Connection(format!(
                                "clickhouse post failed: {e}"
                            ))),
                        );
                    }
                };
                if !response.status().is_success() {
                    let status = response.status();
                    let snippet = read_bounded_error_snippet(response, 1024, 200).await;
                    let detail = if snippet.is_empty() {
                        String::new()
                    } else {
                        format!(": {snippet}")
                    };
                    let err = if status.as_u16() == 429 || status.as_u16() == 503 {
                        ConnectorError::Connection(format!(
                            "clickhouse {} throttled with {status}{detail}",
                            self.config.endpoint
                        ))
                    } else {
                        ConnectorError::Dispatch(format!(
                            "clickhouse {} answered {status}{detail}",
                            self.config.endpoint
                        ))
                    };
                    return (inserted, Err(err));
                }
                inserted += 1;
            }
            return (inserted, Ok(()));
        }
        let mut body = String::new();
        for row in rows {
            body.push_str(&render_row(row));
            body.push('\n');
        }
        let mut request = self
            .client
            .post(&url)
            .query(&[("query", self.config.insert_query())])
            .header(reqwest::header::CONTENT_TYPE, "text/plain")
            .body(body)
            .timeout(self.config.request_timeout());
        if !self.config.username.is_empty() {
            request = request.basic_auth(
                self.config.username.clone(),
                Some(self.config.password.clone()),
            );
        }
        let response = match request.send().await {
            Ok(resp) => resp,
            Err(e) => {
                return (
                    0,
                    Err(ConnectorError::Connection(format!(
                        "clickhouse post failed: {e}"
                    ))),
                );
            }
        };
        if !response.status().is_success() {
            let status = response.status();
            let err = if status.as_u16() == 429 || status.as_u16() == 503 {
                ConnectorError::Connection(format!(
                    "clickhouse {} throttled with {status}",
                    self.config.endpoint
                ))
            } else {
                ConnectorError::Dispatch(format!(
                    "clickhouse {} answered {status}",
                    self.config.endpoint
                ))
            };
            return (0, Err(err));
        }
        (rows.len() as u64, Ok(()))
    }
}

/// Production transport on the official `clickhouse` driver.
pub struct DriverClickHouseTransport {
    config: ClickHouseSinkConfig,
    client: clickhouse::Client,
}

impl DriverClickHouseTransport {
    pub fn new(config: &ClickHouseSinkConfig) -> Result<Self> {
        let client = config.driver_client()?;
        Ok(Self {
            config: config.clone(),
            client,
        })
    }

    pub fn client(&self) -> &clickhouse::Client {
        &self.client
    }

    pub fn config(&self) -> &ClickHouseSinkConfig {
        &self.config
    }
}

#[async_trait]
impl ClickHouseTransport for DriverClickHouseTransport {
    async fn insert_rows(&self, rows: &[ClickHouseRow]) -> Result<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        let count = rows.len() as u64;
        let mut insert = self
            .client
            .insert::<ClickHouseRow>(&self.config.table)
            .await
            .map_err(map_driver_error)?;
        for row in rows {
            insert.write(row).await.map_err(map_driver_error)?;
        }
        insert.end().await.map_err(map_driver_error)?;
        Ok(count)
    }
}

// ---------------------------------------------------------------------------
// Sink.
// ---------------------------------------------------------------------------

/// ClickHouse sink: buffers validated rows, inserts batches.
pub struct ClickHouseSink {
    config: ClickHouseSinkConfig,
    transport: Arc<dyn ClickHouseTransport>,
    buffer: parking_lot::Mutex<BatchQueue<ClickHouseRow>>,
    backoff: parking_lot::Mutex<BackoffState>,
    sent_batches: AtomicU64,
    sent_rows: AtomicU64,
    external_outage_buffer: std::sync::atomic::AtomicBool,
}

impl ClickHouseSink {
    pub fn new(
        config: ClickHouseSinkConfig,
        transport: Arc<dyn ClickHouseTransport>,
    ) -> Result<Self> {
        config.validate()?;
        let linger = Duration::from_millis(config.batch_timeout_ms);
        Ok(Self {
            buffer: parking_lot::Mutex::new(BatchQueue::new(config.batch_size, linger)),
            config,
            transport,
            backoff: parking_lot::Mutex::new(BackoffState::default()),
            sent_batches: AtomicU64::new(0),
            sent_rows: AtomicU64::new(0),
            external_outage_buffer: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Control whether an outer outage buffer owns retryable failures.
    pub fn with_external_outage_buffer(self, enabled: bool) -> Self {
        self.external_outage_buffer
            .store(enabled, Ordering::Release);
        self
    }

    pub fn config(&self) -> &ClickHouseSinkConfig {
        &self.config
    }

    pub fn sent_batches(&self) -> u64 {
        self.sent_batches.load(Ordering::Relaxed)
    }

    pub fn sent_rows(&self) -> u64 {
        self.sent_rows.load(Ordering::Relaxed)
    }

    pub fn buffered_rows(&self) -> usize {
        self.buffer.lock().len()
    }

    /// Flush buffered rows as one `INSERT` (no-op when empty). While
    /// backing off, fails fast without touching the transport. Any
    /// failure restores the buffer, engages backoff, and propagates.
    pub async fn flush(&self) -> Result<()> {
        if let Err(err) = self.backoff.lock().check() {
            if self.external_outage_buffer.load(Ordering::Acquire) {
                let _ = self.buffer.lock().take_batch();
            }
            return Err(err);
        }
        let (rows, oldest) = self.buffer.lock().take_batch();
        if rows.is_empty() {
            return Ok(());
        }
        let mut guard = super::BatchGuard::new(rows, {
            let buffer = &self.buffer;
            let external = self.external_outage_buffer.load(Ordering::Acquire);
            move |rows| {
                if !external {
                    buffer.lock().restore(rows, oldest);
                }
            }
        });
        let (inserted, outcome) = self.transport.insert_rows_outcome(guard.rows()).await;
        self.sent_rows.fetch_add(inserted, Ordering::Relaxed);
        match outcome {
            Ok(()) => {
                guard.complete();
                self.backoff.lock().success();
                self.sent_batches.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(err) => {
                // Only rows that were not acknowledged go back into the buffer,
                // in their original order, so succeeded rows are never resent.
                if inserted > 0 {
                    let remaining: Vec<ClickHouseRow> = guard
                        .rows()
                        .iter()
                        .skip(inserted as usize)
                        .cloned()
                        .collect();
                    guard.update_rows(remaining);
                }
                self.backoff.lock().failure();
                Err(err)
            }
        }
    }

    /// Validate one event into a row without mutating the shared queue.
    fn build_row(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> Result<ClickHouseRow> {
        if topic.as_str().is_empty() {
            return Err(ConnectorError::Dispatch(
                "clickhouse row requires a non-empty topic".to_string(),
            ));
        }
        if qos == QoS::ExactlyOnce {
            return Err(ConnectorError::Dispatch(
                "clickhouse sink does not accept QoS 2 events".to_string(),
            ));
        }
        let payload = std::str::from_utf8(payload).map_err(|_| {
            ConnectorError::Dispatch("clickhouse payload must be UTF-8".to_string())
        })?;
        Ok(ClickHouseRow {
            topic: topic.as_str().to_string(),
            qos: u8::from(qos),
            payload: payload.to_string(),
        })
    }

    /// Send a caller-owned batch directly without touching the shared queue.
    /// Retry pacing is owned by the outer outage buffer when enabled.
    async fn send_entries_direct(
        &self,
        rows: Vec<ClickHouseRow>,
        raw_payloads: Vec<Option<Bytes>>,
    ) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let (inserted, outcome) = self
            .transport
            .insert_rows_outcome_with_raw(&rows, &raw_payloads)
            .await;
        self.sent_rows.fetch_add(inserted, Ordering::Relaxed);
        match outcome {
            Ok(()) => {
                self.backoff.lock().success();
                self.sent_batches.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(err) => Err(ConnectorError::with_partial_processed(
                (inserted as usize).min(rows.len()),
                err,
            )),
        }
    }

    /// Validate one event into a buffered row. Returns true when the
    /// batch is full (caller flushes). Rejects empty topics, non-UTF-8
    /// payloads and QoS 2 (exactly-once has no analytical meaning).
    fn buffer_row(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> Result<bool> {
        let row = self.build_row(topic, payload, qos)?;
        Ok(self.buffer.lock().push(row))
    }
}

#[async_trait]
impl super::Sink for ClickHouseSink {
    async fn send(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> Result<()> {
        if self.external_outage_buffer.load(Ordering::Acquire) {
            let row = self.build_row(topic, payload, qos)?;
            let raw = super::current_raw_payload();
            return self.send_entries_direct(vec![row], vec![raw]).await;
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
            let mut raw_payloads = Vec::with_capacity(items.len());
            let mut valid_indices = Vec::with_capacity(items.len());
            let mut failed_indices = Vec::new();
            let mut first_invalid: Option<ConnectorError> = None;
            for (index, item) in items.iter().enumerate() {
                match self.build_row(&item.topic, &item.payload, item.qos) {
                    Ok(row) => {
                        rows.push(row);
                        raw_payloads.push(item.raw_payload.clone());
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
            return match self.send_entries_direct(rows, raw_payloads).await {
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
            match self.buffer_row(&item.topic, &item.payload, item.qos) {
                Ok(should_flush) => {
                    valid_indices.push(index);
                    if should_flush {
                        self.flush().await?;
                    }
                }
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
        ClickHouseSink::flush(self).await
    }

    fn pending_rows(&self) -> usize {
        self.buffered_rows()
    }

    fn set_external_outage_buffer(&self, enabled: bool) {
        self.external_outage_buffer
            .store(enabled, Ordering::Release);
    }

    fn kind(&self) -> &'static str {
        "clickhouse"
    }
}

/// Management connector handle pairing an id with a ClickHouse sink.
pub struct ClickHouseConnector {
    id: String,
    sink: Arc<ClickHouseSink>,
}

impl ClickHouseConnector {
    pub fn new(id: impl Into<String>, sink: Arc<ClickHouseSink>) -> Self {
        Self {
            id: id.into(),
            sink,
        }
    }
}

impl super::Connector for ClickHouseConnector {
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
    use axum::{extract::State, http::StatusCode, routing::post, Router};
    use std::sync::Mutex as StdMutex;
    use tokio::net::TcpListener;

    fn test_config(endpoint: &str) -> ClickHouseSinkConfig {
        ClickHouseSinkConfig {
            endpoint: endpoint.to_string(),
            database: "indra".to_string(),
            table: "mqtt_events".to_string(),
            format: "JSONEachRow".to_string(),
            batch_size: 500,
            batch_timeout_ms: 100,
            username: "default".to_string(),
            password: String::new(),
            request_timeout_ms: None,
        }
    }

    fn test_client() -> reqwest::Client {
        reqwest::Client::builder()
            .build()
            .expect("test http client")
    }

    fn mock_sink(config: ClickHouseSinkConfig) -> ClickHouseSink {
        let transport: Arc<dyn ClickHouseTransport> = Arc::new(MockClickHouseTransport::new(
            &config.database,
            &config.table,
            &config.format,
        ));
        ClickHouseSink::new(config, transport).expect("mock sink")
    }

    #[test]
    fn test_clickhouse_default_bound() {
        let sink = mock_sink(test_config("http://localhost:8123"));
        assert_eq!(sink.buffer.lock().capacity(), 10_000);
    }

    #[test]
    fn test_config_validation() {
        let mut config = test_config("http://ch:8123");
        assert!(config.validate().is_ok());
        assert_eq!(
            config.insert_query(),
            "INSERT INTO indra.mqtt_events FORMAT JSONEachRow"
        );

        config.endpoint = "ch:8123".to_string();
        assert!(config.validate().is_err());
        config.endpoint = "http://ch:8123".to_string();

        config.database = "indra-prod".to_string();
        assert!(config.validate().is_err());
        config.database = "indra".to_string();

        config.table = "mqtt.events".to_string();
        assert!(config.validate().is_err());
        config.table = "mqtt_events".to_string();

        config.format = "Values".to_string();
        assert!(config.validate().is_err());
        config.format = "JSONEachRow".to_string();

        config.username = String::new();
        assert!(config.validate().is_err());
        config.username = "default".to_string();

        config.batch_size = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_insert_query_renders_whitelisted_formats() {
        let mut config = test_config("http://ch:8123");
        for format in ["JSONEachRow", "JSONStringsEachRow", "TabSeparated", "CSV"] {
            config.format = format.to_string();
            assert!(config.validate().is_ok());
            assert_eq!(
                config.insert_query(),
                format!("INSERT INTO indra.mqtt_events FORMAT {format}")
            );
        }
    }

    #[test]
    fn test_create_table_ddl_is_whitelisted() {
        let config = test_config("http://ch:8123");
        let ddl = config.create_table_ddl().expect("ddl");
        assert!(ddl.contains("indra.mqtt_events"));
        assert!(ddl.contains("topic String"));
        assert!(ddl.contains("qos UInt8"));
        assert!(ddl.contains("payload String"));

        let mut bad = config.clone();
        bad.database = "db; DROP TABLE x;".to_string();
        assert!(bad.create_table_ddl().is_err());
        assert!(bad.qualified_table().is_err());

        let mut bad_table = config.clone();
        bad_table.table = "t;DROP".to_string();
        assert!(bad_table.create_table_ddl().is_err());
    }

    #[test]
    fn test_driver_client_requires_validation() {
        let mut config = test_config("http://127.0.0.1:8123");
        assert!(config.driver_client().is_ok());
        config.database = "bad-db".to_string();
        assert!(config.driver_client().is_err());
    }

    #[test]
    fn test_row_validation() {
        let sink = mock_sink(test_config("http://ch:8123"));
        let topic = Topic::new("sensors/t1").unwrap();

        assert!(!sink
            .buffer_row(&topic, &Bytes::from("{}"), QoS::AtLeastOnce)
            .unwrap());
        assert_eq!(sink.buffered_rows(), 1);

        // Empty topics are rejected at construction, so they can never
        // reach the sink; the buffer_row guard stays as defense-in-depth.
        assert!(Topic::new("").is_err());

        assert!(sink
            .buffer_row(&topic, &Bytes::from(vec![0xFF, 0xFE]), QoS::AtMostOnce)
            .is_err());
        assert!(sink
            .buffer_row(&topic, &Bytes::from("{}"), QoS::ExactlyOnce)
            .is_err());
    }

    #[tokio::test]
    async fn test_mock_insert_flow_counts_rows() {
        let mut config = test_config("http://ch:8123");
        config.batch_size = 2;
        let transport = Arc::new(MockClickHouseTransport::new(
            &config.database,
            &config.table,
            &config.format,
        ));
        let sink = ClickHouseSink::new(config, transport.clone()).unwrap();

        let t1 = Topic::new("sensors/t1").unwrap();
        let t2 = Topic::new("sensors/t2").unwrap();
        sink.send(&t1, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
            .await
            .unwrap();
        assert_eq!(sink.buffered_rows(), 1);
        sink.send(&t2, &Bytes::from(r#"{"v":2}"#), QoS::AtLeastOnce)
            .await
            .unwrap();
        assert_eq!(sink.sent_batches(), 1);
        assert_eq!(sink.sent_rows(), 2);
        assert_eq!(sink.buffered_rows(), 0);
        assert_eq!(sink.kind(), "clickhouse");

        let captured = transport.captured();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].rows.len(), 2);
        assert_eq!(captured[0].rows[0].topic, "sensors/t1");
        assert_eq!(captured[0].rows[0].qos, 0);
        assert_eq!(captured[0].rows[1].qos, 1);
    }

    #[derive(Debug, Default)]
    struct Captured {
        query: StdMutex<String>,
        body: StdMutex<String>,
        status: StdMutex<u16>,
    }

    async fn serve_captured(captured: Arc<Captured>) -> u16 {
        async fn handler(
            State(captured): State<Arc<Captured>>,
            uri: axum::http::Uri,
            headers: axum::http::HeaderMap,
            body: String,
        ) -> StatusCode {
            *captured.query.lock().unwrap() = uri.query().unwrap_or_default().to_string();
            *captured.body.lock().unwrap() = body;
            // Auth is forwarded when configured; the fake accepts all.
            let _ = headers.get(axum::http::header::AUTHORIZATION).cloned();
            StatusCode::from_u16(*captured.status.lock().unwrap()).unwrap_or(StatusCode::OK)
        }
        let app = Router::new().route("/", post(handler)).with_state(captured);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });
        port
    }

    #[tokio::test]
    async fn test_batch_posts_json_each_row() {
        let captured = Arc::new(Captured::default());
        let port = serve_captured(captured.clone()).await;
        let mut config = test_config(&format!("http://127.0.0.1:{port}"));
        config.batch_size = 2;
        let loopback_ssrf = broker_config::SsrfConf {
            allow_cidrs: vec!["127.0.0.1/32".to_string()],
            ..broker_config::SsrfConf::default()
        };
        let transport: Arc<dyn ClickHouseTransport> = Arc::new(
            HttpClickHouseTransport::with_client_and_ssrf(&config, test_client(), loopback_ssrf)
                .unwrap(),
        );
        let sink = ClickHouseSink::new(config, transport).unwrap();

        let t1 = Topic::new("sensors/t1").unwrap();
        let t2 = Topic::new("sensors/t2").unwrap();
        sink.send(&t1, &Bytes::from(r#"{"v":1}"#), QoS::AtMostOnce)
            .await
            .unwrap();
        assert_eq!(sink.buffered_rows(), 1);
        sink.send(&t2, &Bytes::from(r#"{"v":2}"#), QoS::AtLeastOnce)
            .await
            .unwrap();
        assert_eq!(sink.sent_batches(), 1);
        assert_eq!(sink.buffered_rows(), 0);

        let query = captured.query.lock().unwrap().clone();
        assert!(
            query.contains("INSERT+INTO+indra.mqtt_events+FORMAT+JSONEachRow")
                || query.contains("INSERT INTO indra.mqtt_events FORMAT JSONEachRow"),
            "unexpected query: {query}"
        );
        let body = captured.body.lock().unwrap().clone();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 2);
        let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(first["topic"], "sensors/t1");
        assert_eq!(first["qos"], 0);
        assert_eq!(first["payload"], r#"{"v":1}"#);
        let second: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(second["topic"], "sensors/t2");
        assert_eq!(second["qos"], 1);
    }

    #[tokio::test]
    async fn test_failure_retains_buffer_and_backs_off() {
        let captured = Arc::new(Captured {
            status: StdMutex::new(500),
            ..Default::default()
        });
        let port = serve_captured(captured.clone()).await;
        let mut config = test_config(&format!("http://127.0.0.1:{port}"));
        config.batch_size = 10;
        let loopback_ssrf = broker_config::SsrfConf {
            allow_cidrs: vec!["127.0.0.1/32".to_string()],
            ..broker_config::SsrfConf::default()
        };
        let transport: Arc<dyn ClickHouseTransport> = Arc::new(
            HttpClickHouseTransport::with_client_and_ssrf(&config, test_client(), loopback_ssrf)
                .unwrap(),
        );
        let sink = ClickHouseSink::new(config, transport).unwrap();

        let topic = Topic::new("sensors/t1").unwrap();
        sink.send(&topic, &Bytes::from("{}"), QoS::AtMostOnce)
            .await
            .unwrap();
        assert_eq!(sink.buffered_rows(), 1);
        let err = sink.flush().await.expect_err("500 must fail");
        assert!(matches!(err, ConnectorError::Dispatch(_)));
        // The failure must engage real backoff from the broker.
        assert!(
            sink.backoff.lock().retry_after.is_some(),
            "500 must engage backoff"
        );
        // Buffer retained, backoff engaged: immediate retry fails fast
        // without a second HTTP round-trip.
        assert_eq!(sink.buffered_rows(), 1);
        assert!(sink.flush().await.is_err());
        assert_eq!(sink.sent_batches(), 0);
    }

    fn qual_env(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }

    /// Require a non-empty qualification variable; panics (fail closed)
    /// when it is missing instead of passing vacuously.
    fn qual_require(name: &str) -> String {
        qual_env(name).unwrap_or_else(|| {
            panic!(
                "{name} must be set for qualification; \
                 failing closed instead of passing vacuously"
            )
        })
    }

    /// One `GROUP BY topic` row for the per-key count assertion.
    #[derive(Debug, clickhouse::Row, Deserialize)]
    struct QualTopicCount {
        topic: String,
        count: u64,
    }

    /// Qualification against a real ClickHouse server via the official
    /// `clickhouse` driver.
    ///
    /// Run with e.g.:
    /// `CLICKHOUSE_URL=http://127.0.0.1:8123 CLICKHOUSE_DATABASE=indra_qual_b308 \
    ///  CLICKHOUSE_TABLE=qual_rows CLICKHOUSE_USER=default \
    ///  cargo test -p broker-connectors --lib clickhouse::tests::test_qualify_driver_write_path -- --ignored --nocapture --test-threads=1`
    ///
    /// Creates the table, streams 5000 rows (10 keys x 500 rows) through
    /// the broker's rule path ([`crate::ConnectorManager`] ->
    /// [`ClickHouseSink`] on [`DriverClickHouseTransport`], which is
    /// exactly what the rule engine's `ForwardConnector` action calls;
    /// never `sink.send` directly), runs `OPTIMIZE ... FINAL` so parts
    /// merge, asserts `SELECT count()` returns 5000 and `GROUP BY topic`
    /// returns exactly 500 per key, asserts the injection whitelist
    /// rejects bad DDL, then drops the table it created.
    #[tokio::test]
    #[ignore = "needs a real ClickHouse server (see CLICKHOUSE_* env)"]
    async fn test_qualify_driver_write_path() {
        use crate::ConnectorManager;

        let url = qual_require("CLICKHOUSE_URL");
        let database = qual_require("CLICKHOUSE_DATABASE");
        let table = qual_require("CLICKHOUSE_TABLE");
        let username = qual_require("CLICKHOUSE_USER");
        let password = qual_env("CLICKHOUSE_PASSWORD").unwrap_or_default();

        // Whitelist rejects bad DDL before any server round-trip.
        let bad_config = ClickHouseSinkConfig {
            endpoint: url.clone(),
            database: "bad-db; DROP TABLE x;".to_string(),
            table: table.clone(),
            format: "JSONEachRow".to_string(),
            batch_size: 500,
            batch_timeout_ms: 50,
            username: username.clone(),
            password: password.clone(),
            request_timeout_ms: None,
        };
        assert!(bad_config.validate().is_err());
        assert!(bad_config.create_table_ddl().is_err());
        assert!(bad_config.driver_client().is_err());

        let config = ClickHouseSinkConfig {
            endpoint: url.clone(),
            database: database.clone(),
            table: table.clone(),
            format: "JSONEachRow".to_string(),
            batch_size: 500,
            batch_timeout_ms: 50,
            username: username.clone(),
            password: password.clone(),
            request_timeout_ms: Some(10_000),
        };
        config.validate().expect("qual config validates");
        let qualified = config.qualified_table().expect("qualified table");
        assert_eq!(qualified, format!("{database}.{table}"));

        // Direct driver client for DDL and assertions.
        let client = config.driver_client().expect("qual driver client");
        // Server version for the report when the server reports one;
        // otherwise it is omitted (never a constant standing in for a
        // measurement).
        match client.query("SELECT version()").fetch_one::<String>().await {
            Ok(version) => {
                eprintln!("qual server: version={version} url={url} table={qualified}");
            }
            Err(err) => {
                eprintln!("qual server: version unavailable ({err}) url={url} table={qualified}");
            }
        }

        let ddl = config.create_table_ddl().expect("qual ddl");
        client
            .query(&ddl)
            .execute()
            .await
            .expect("qual create table");
        let drop_stale = format!("TRUNCATE TABLE {qualified}");
        client
            .query(&drop_stale)
            .execute()
            .await
            .expect("qual truncate stale rows");

        let transport: Arc<dyn ClickHouseTransport> =
            Arc::new(DriverClickHouseTransport::new(&config).expect("qual transport"));
        let sink = Arc::new(ClickHouseSink::new(config, transport).expect("qual sink"));
        assert_eq!(sink.kind(), "clickhouse");

        // The broker's path: rule actions deliver through the shared
        // connector manager, so the qualification sends through it and
        // never `sink.send` directly.
        const KEYS: u64 = 10;
        const ROWS_PER_KEY: u64 = 500;
        const ROWS_TOTAL: u64 = KEYS * ROWS_PER_KEY;
        let manager = ConnectorManager::new();
        manager.register("qual-ch", sink.clone());
        for seq in 0..ROWS_TOTAL {
            let key = seq % KEYS;
            let topic = Topic::new(format!("qual/ch/{key:02}")).expect("qual topic");
            let payload = Bytes::from(format!(r#"{{"seq":{seq}}}"#));
            manager
                .send("qual-ch", &topic, &payload, QoS::AtLeastOnce)
                .await
                .expect("qual send");
        }
        sink.flush().await.expect("qual flush");
        assert_eq!(sink.sent_rows(), ROWS_TOTAL);
        eprintln!("qual rows sent: records={ROWS_TOTAL} keys={KEYS} table={qualified}");

        // Parts merge: force it, then assert one active part set and the
        // full row count.
        let optimize = format!("OPTIMIZE TABLE {qualified} FINAL");
        client
            .query(&optimize)
            .execute()
            .await
            .expect("qual optimize");
        let count_sql = format!("SELECT count() FROM {qualified}");
        let count: u64 = client
            .query(&count_sql)
            .fetch_one::<u64>()
            .await
            .expect("qual count");
        assert_eq!(count, ROWS_TOTAL);

        // Exact counts by key: every key present with exactly its share.
        // At-least-once permits duplicates, never loss, and the driver
        // insert path is synchronous, so each key must read back whole.
        let grouped_sql = format!("SELECT topic, count() AS count FROM {qualified} GROUP BY topic");
        let grouped: Vec<QualTopicCount> = client
            .query(&grouped_sql)
            .fetch_all::<QualTopicCount>()
            .await
            .expect("qual grouped count");
        assert_eq!(grouped.len(), KEYS as usize, "qual keys: {grouped:?}");
        for row in &grouped {
            assert_eq!(
                row.count, ROWS_PER_KEY,
                "qual key {:?} count mismatch: {grouped:?}",
                row.topic
            );
        }
        for key in 0..KEYS {
            let expected = format!("qual/ch/{key:02}");
            assert!(
                grouped.iter().any(|row| row.topic == expected),
                "qual key {expected:?} missing: {grouped:?}"
            );
        }
        eprintln!("qual rows asserted: count={ROWS_TOTAL} each of {KEYS} keys={ROWS_PER_KEY}");

        // System table proves the merge happened (bounded active parts).
        let parts_sql = format!(
            "SELECT count() FROM system.parts WHERE database = '{database}' AND table = '{table}' AND active"
        );
        let active_parts: u64 = client
            .query(&parts_sql)
            .fetch_one::<u64>()
            .await
            .expect("qual parts");
        assert!(
            (1..=8).contains(&active_parts),
            "expected merged parts, got {active_parts}"
        );

        let sample_sql =
            format!("SELECT payload FROM {qualified} WHERE payload LIKE '%4242%' LIMIT 1");
        let sample: String = client
            .query(&sample_sql)
            .fetch_one::<String>()
            .await
            .expect("qual sample");
        assert!(sample.contains("4242"), "unexpected sample: {sample}");

        let drop_sql = format!("DROP TABLE IF EXISTS {qualified}");
        client.query(&drop_sql).execute().await.expect("qual drop");
        eprintln!("qual cleanup: dropped table {qualified}");
    }

    #[test]
    fn cn07_render_clickhouse_sql_preserves_float_and_payload() {
        let topic = Topic::new("sensors/t1").unwrap();
        let payload = Bytes::from(r#"{"clientid":"c-1","temp":20.5,"note":"O'Reilly"}"#);
        let sql = render_clickhouse_sql(
            "INSERT INTO telemetry(clientid, temp, note, raw, opt) VALUES (${clientid}, ${temp}, '${note}', ${payload}, ${opt})",
            &topic,
            QoS::AtLeastOnce,
            &payload,
        )
        .expect("sql renders");
        assert!(sql.contains("'c-1'"), "missing clientid: {sql}");
        assert!(sql.contains(", 20.5,"), "float coerced: {sql}");
        assert!(
            sql.contains(r"'O\'Reilly'"),
            "apostrophe not escaped: {sql}"
        );
        assert!(sql.contains("NULL"), "missing optional must be NULL: {sql}");
        assert_eq!(escape_clickhouse_string("a\tb\0c"), r"'a\tb\0c'");
    }

    #[tokio::test]
    async fn cn07_http_transport_sends_rendered_sql_with_float() {
        let captured = Arc::new(Captured::default());
        let port = serve_captured(captured.clone()).await;
        let config = test_config(&format!("http://127.0.0.1:{port}"));
        let loopback_ssrf = broker_config::SsrfConf {
            allow_cidrs: vec!["127.0.0.1/32".to_string()],
            ..broker_config::SsrfConf::default()
        };
        let transport = HttpClickHouseTransport::with_client_and_ssrf(
            &config,
            test_client(),
            loopback_ssrf,
        )
        .unwrap()
        .with_sql_template(
            "INSERT INTO telemetry(clientid, temp, note) VALUES (${clientid}, ${temp}, ${note})",
        );
        let count = transport
            .insert_rows(&[ClickHouseRow {
                topic: "sensors/t1".to_string(),
                qos: 1,
                payload: r#"{"clientid":"ch-1","temp":20.5,"note":"O'Reilly"}"#.to_string(),
            }])
            .await
            .expect("insert succeeds");
        assert_eq!(count, 1);
        let query = captured.query.lock().unwrap().clone();
        assert!(query.contains("20.5"), "float missing in query: {query}");
    }

    struct PartialClickHouseTransport {
        succeed_before_fail: usize,
        fail_once: std::sync::atomic::AtomicBool,
        sent: parking_lot::Mutex<Vec<String>>,
    }

    #[async_trait]
    impl ClickHouseTransport for PartialClickHouseTransport {
        async fn insert_rows(&self, rows: &[ClickHouseRow]) -> Result<u64> {
            let (inserted, outcome) = self.insert_rows_outcome(rows).await;
            outcome.map(|()| inserted)
        }

        async fn insert_rows_outcome(&self, rows: &[ClickHouseRow]) -> (u64, Result<()>) {
            let mut inserted = 0u64;
            let mut sent = self.sent.lock();
            for row in rows {
                if self.fail_once.load(Ordering::Relaxed)
                    && inserted as usize == self.succeed_before_fail
                {
                    self.fail_once.store(false, Ordering::Relaxed);
                    return (
                        inserted,
                        Err(ConnectorError::Connection(
                            "clickhouse partial failure".to_string(),
                        )),
                    );
                }
                sent.push(row.payload.clone());
                inserted += 1;
            }
            (inserted, Ok(()))
        }
    }

    #[tokio::test]
    async fn clickhouse_partial_batch_does_not_resend_completed_rows() {
        let transport = Arc::new(PartialClickHouseTransport {
            succeed_before_fail: 2,
            fail_once: std::sync::atomic::AtomicBool::new(true),
            sent: parking_lot::Mutex::new(Vec::new()),
        });
        let config = ClickHouseSinkConfig {
            batch_size: 3,
            batch_timeout_ms: 1000,
            ..test_config("http://127.0.0.1:8123")
        };
        let sink = ClickHouseSink::new(config, transport.clone()).unwrap();
        let topic = Topic::new("sensors/ch").unwrap();

        sink.send(&topic, &Bytes::from_static(b"r1"), QoS::AtLeastOnce)
            .await
            .unwrap();
        sink.send(&topic, &Bytes::from_static(b"r2"), QoS::AtLeastOnce)
            .await
            .unwrap();
        let err = sink
            .send(&topic, &Bytes::from_static(b"r3"), QoS::AtLeastOnce)
            .await
            .expect_err("row 3 should fail");
        assert!(err.to_string().contains("partial failure"));
        assert_eq!(sink.buffered_rows(), 1, "only row 3 remains buffered");
        assert_eq!(sink.sent_rows(), 2);

        // Clear backoff to verify only row 3 is retried.
        sink.backoff.lock().success();
        sink.flush().await.expect("retry of row 3 succeeds");
        assert_eq!(sink.buffered_rows(), 0);
        assert_eq!(sink.sent_rows(), 3);
        assert_eq!(
            *transport.sent.lock(),
            vec!["r1".to_string(), "r2".to_string(), "r3".to_string()]
        );
    }
}
