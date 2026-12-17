//! Snowflake Snowpipe Streaming REST API v2 transport (CX-01).
//!
//! Opens the channel with `PUT /v2/streaming/databases/{db}/schemas/{schema}/pipes/{pipe}/channels/{channel}`
//! using `KEYPAIR_JWT` bearer authentication, ingests newline-delimited JSON
//! (`application/x-ndjson`) via `POST .../rows?continuationToken=...&offsetToken=...`,
//! and performs a single `PUT` channel reopen on HTTP 400 before failing closed.

use std::sync::atomic::{AtomicU64, Ordering};

use broker_connectors::{ConnectorError, Result};
use serde::Deserialize;

use crate::snowflake::{SnowflakeRowItem, SnowflakeSinkConfig};

#[derive(Debug, Deserialize)]
struct ChannelOpenResponse {
    #[serde(default)]
    next_continuation_token: Option<String>,
}

#[derive(Debug)]
enum InsertOutcome {
    Ok(Option<String>),
    ReopenRequired,
}

/// Percent-encode a URL path or query component keeping unreserved characters intact.
fn encode_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            other => {
                out.push('%');
                out.push_str(&format!("{other:02X}"));
            }
        }
    }
    out
}

/// Encode rows as newline-delimited JSON (`application/x-ndjson`).
pub fn render_ndjson_body(rows: &[SnowflakeRowItem]) -> Vec<u8> {
    let mut out = Vec::new();
    for row in rows {
        let mut obj = serde_json::Map::with_capacity(row.fields.len());
        for (name, value) in &row.fields {
            obj.insert(name.clone(), value.clone());
        }
        if let Ok(line) = serde_json::to_vec(&serde_json::Value::Object(obj)) {
            out.extend_from_slice(&line);
            out.push(b'\n');
        }
    }
    out
}

/// Snowpipe Streaming REST API v2 HTTP transport.
pub struct V2Transport {
    open_url: String,
    rows_url: String,
    role: Option<String>,
    client: reqwest::Client,
    continuation_token: tokio::sync::Mutex<Option<String>>,
    offset_token: AtomicU64,
}

impl V2Transport {
    pub fn new(config: &SnowflakeSinkConfig, client: reqwest::Client) -> Result<Self> {
        config.validate()?;
        let base = config.base_url();
        let db = encode_segment(config.database.trim());
        let schema = encode_segment(config.schema.trim());
        let pipe = encode_segment(config.effective_pipe());
        let channel = encode_segment(config.channel.trim());
        let open_url = format!(
            "{base}/v2/streaming/databases/{db}/schemas/{schema}/pipes/{pipe}/channels/{channel}"
        );
        let rows_url = format!(
            "{base}/v2/streaming/data/databases/{db}/schemas/{schema}/pipes/{pipe}/channels/{channel}/rows"
        );
        Ok(Self {
            open_url,
            rows_url,
            role: config
                .role
                .as_deref()
                .map(str::trim)
                .filter(|r| !r.is_empty())
                .map(str::to_string),
            client,
            continuation_token: tokio::sync::Mutex::new(None),
            offset_token: AtomicU64::new(1),
        })
    }

    async fn open_channel(&self, token: &str) -> Result<String> {
        let mut request = self
            .client
            .put(&self.open_url)
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .header("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body("{}");
        if let Some(role) = &self.role {
            request = request.header("X-Snowflake-Role", role.as_str());
        }
        let response = request.send().await.map_err(|e| {
            ConnectorError::Connection(format!("snowflake open channel failed: {e}"))
        })?;
        let status = response.status().as_u16();
        if status == 401 || status == 403 {
            return Err(ConnectorError::Dispatch(format!(
                "snowflake open channel auth failed with {status}"
            )));
        }
        if status == 429 || (500..=599).contains(&status) {
            return Err(ConnectorError::Connection(format!(
                "snowflake open channel unavailable with {status}"
            )));
        }
        if !(200..=299).contains(&status) {
            return Err(ConnectorError::Dispatch(format!(
                "snowflake open channel failed with {status}"
            )));
        }
        let parsed: ChannelOpenResponse = response.json().await.map_err(|e| {
            ConnectorError::Dispatch(format!("snowflake open channel invalid JSON: {e}"))
        })?;
        parsed
            .next_continuation_token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                ConnectorError::Dispatch(
                    "snowflake open channel response missing next_continuation_token".to_string(),
                )
            })
    }

    async fn send_rows(
        &self,
        continuation_token: &str,
        offset: u64,
        body: Vec<u8>,
        token: &str,
    ) -> Result<InsertOutcome> {
        let url = format!(
            "{}?continuationToken={}&offsetToken={offset}",
            self.rows_url,
            encode_segment(continuation_token)
        );
        let response = self
            .client
            .post(&url)
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .header("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
            .body(body)
            .send()
            .await
            .map_err(|e| ConnectorError::Connection(format!("snowflake insert failed: {e}")))?;
        let status = response.status().as_u16();
        if status == 400 {
            return Ok(InsertOutcome::ReopenRequired);
        }
        if status == 401 || status == 403 {
            return Err(ConnectorError::Dispatch(format!(
                "snowflake insert auth failed with {status}"
            )));
        }
        if status == 429 || (500..=599).contains(&status) {
            return Err(ConnectorError::Connection(format!(
                "snowflake throttled with {status}"
            )));
        }
        if !(200..=299).contains(&status) {
            return Err(ConnectorError::Dispatch(format!(
                "snowflake insert failed with {status}"
            )));
        }
        let next_tok = response
            .json::<ChannelOpenResponse>()
            .await
            .ok()
            .and_then(|r| r.next_continuation_token)
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        Ok(InsertOutcome::Ok(next_tok))
    }

    pub async fn insert_rows(&self, rows: Vec<SnowflakeRowItem>, token: &str) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let body = render_ndjson_body(&rows);
        let cont = {
            let mut guard = self.continuation_token.lock().await;
            match guard.as_ref() {
                Some(tok) => tok.clone(),
                None => {
                    let opened = self.open_channel(token).await?;
                    *guard = Some(opened.clone());
                    opened
                }
            }
        };
        let offset = self.offset_token.fetch_add(1, Ordering::Relaxed);
        match self.send_rows(&cont, offset, body.clone(), token).await? {
            InsertOutcome::Ok(Some(next_tok)) => {
                *self.continuation_token.lock().await = Some(next_tok);
                Ok(())
            }
            InsertOutcome::Ok(None) => Ok(()),
            InsertOutcome::ReopenRequired => {
                let reopened = {
                    let mut guard = self.continuation_token.lock().await;
                    let opened = self.open_channel(token).await?;
                    *guard = Some(opened.clone());
                    opened
                };
                match self.send_rows(&reopened, offset, body, token).await? {
                    InsertOutcome::Ok(Some(next_tok)) => {
                        *self.continuation_token.lock().await = Some(next_tok);
                        Ok(())
                    }
                    InsertOutcome::Ok(None) => Ok(()),
                    InsertOutcome::ReopenRequired => Err(ConnectorError::Dispatch(
                        "snowflake insert failed with 400 after channel reopen".to_string(),
                    )),
                }
            }
        }
    }
}
