#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

pub const MAX_LOG_LINE_BYTES: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterRequest {
    pub agent_id: String,
    pub cluster_id: String,
    pub cloud_provider: String,
    pub region: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterResponse {
    pub agent_token: String,
    pub poll_interval_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatRequest {
    pub agent_id: String,
    pub status: String,
    pub broker_version: Option<String>,
    pub active_connections: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    pub paused: bool,
    pub next_command: Option<QueuedCommand>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedCommand {
    pub command_id: String,
    pub action: String,
    pub params: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogChunk {
    pub seq: u64,
    pub stream: String,
    pub line: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandResult {
    pub status: String,
    pub exit_code: i32,
    pub outputs: serde_json::Value,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_delivery_error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandAction {
    Plan,
    Apply,
    Scale,
    Upgrade,
    Destroy,
    Health,
}

pub fn parse_action(action: &str) -> Option<CommandAction> {
    match action {
        "plan" => Some(CommandAction::Plan),
        "apply" => Some(CommandAction::Apply),
        "scale" => Some(CommandAction::Scale),
        "upgrade" => Some(CommandAction::Upgrade),
        "destroy" => Some(CommandAction::Destroy),
        "health" => Some(CommandAction::Health),
        _ => None,
    }
}

pub fn validate_command_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn validate_control_plane_url(raw: &str) -> Result<(), String> {
    let url =
        reqwest::Url::parse(raw).map_err(|err| format!("invalid control plane URL: {err}"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err("control plane URL must not contain credentials".to_string());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("control plane URL must not contain query or fragment".to_string());
    }
    match url.scheme() {
        "https" => {
            if url.host_str().is_none() {
                return Err("control plane URL must include a host".to_string());
            }
            Ok(())
        }
        "http" => match url.host_str() {
            Some("127.0.0.1" | "[::1]") => Ok(()),
            _ => Err("http control plane URL is only allowed for 127.0.0.1 or [::1]".to_string()),
        },
        scheme => Err(format!("unsupported control plane URL scheme: {scheme}")),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerConfig {
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    pub http_timeout: Duration,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        Self {
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            http_timeout: Duration::from_secs(30),
        }
    }
}

pub fn truncate_log_line(line: &str, max_bytes: usize) -> &str {
    if line.len() <= max_bytes {
        return line;
    }
    let mut end = max_bytes;
    while end > 0 && !line.is_char_boundary(end) {
        end -= 1;
    }
    &line[..end]
}

pub trait CommandExecutor: Send + Sync {
    fn execute(
        &self,
        cmd: QueuedCommand,
        log_tx: mpsc::Sender<LogChunk>,
    ) -> impl Future<Output = CommandResult> + Send;
}

pub mod runner;

#[cfg(test)]
mod tests;
