use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use reqwest::{redirect::Policy, Client};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::{
    parse_action, truncate_log_line, validate_command_id, validate_control_plane_url,
    CommandExecutor, CommandResult, HeartbeatRequest, HeartbeatResponse, LogChunk, QueuedCommand,
    RegisterRequest, RegisterResponse, MAX_LOG_LINE_BYTES,
};

const MAX_COMPLETED_COMMANDS: usize = 256;
const LOG_UPLOAD_MAX_ATTEMPTS: usize = 3;
const LOG_UPLOAD_RETRY_BASE: Duration = Duration::from_millis(100);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentConfig {
    pub control_plane_url: String,
    pub bootstrap_token: String,
    pub agent_id: String,
    pub cluster_id: String,
    pub cloud_provider: String,
    pub region: String,
    pub version: String,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    pub http_timeout: Duration,
    pub state_path: Option<PathBuf>,
}

/// Identity bound to a persisted agent state file to prevent cross-agent or
/// cross-cluster result submission and command suppression after reconfiguration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateIdentity {
    pub control_plane_url: String,
    pub cluster_id: String,
    pub agent_id: String,
}

impl StateIdentity {
    pub fn from_config(cfg: &AgentConfig) -> Self {
        Self {
            control_plane_url: cfg.control_plane_url.trim_end_matches('/').to_string(),
            cluster_id: cfg.cluster_id.clone(),
            agent_id: cfg.agent_id.clone(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedState {
    identity: StateIdentity,
    pending_result: Option<(String, CommandResult)>,
    completed_order: VecDeque<String>,
    completed_commands: HashMap<String, CommandResult>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerState {
    pub agent_token: String,
    pub poll_interval: Duration,
    pub paused: bool,
    pub backoff: Option<Duration>,
    pub pending_result: Option<(String, CommandResult)>,
    pub completed_commands: HashMap<String, CommandResult>,
    completed_order: VecDeque<String>,
    state_path: Option<PathBuf>,
    identity: Option<StateIdentity>,
}

impl RunnerState {
    pub fn new(agent_token: String, poll_interval_secs: u64) -> Self {
        Self {
            agent_token,
            poll_interval: clamp_poll_interval(poll_interval_secs),
            paused: false,
            backoff: None,
            pending_result: None,
            completed_commands: HashMap::new(),
            completed_order: VecDeque::new(),
            state_path: None,
            identity: None,
        }
    }

    pub fn with_state_path(
        agent_token: String,
        poll_interval_secs: u64,
        state_path: Option<PathBuf>,
        identity: Option<StateIdentity>,
    ) -> Result<Self, String> {
        let mut state = Self::new(agent_token, poll_interval_secs);
        if let Some(path) = state_path {
            let expected = identity
                .ok_or_else(|| "state identity is required when state_path is set".to_string())?;
            if path.exists() {
                let data = std::fs::read(&path)
                    .map_err(|e| format!("read state {}: {e}", path.display()))?;
                let persisted: PersistedState = serde_json::from_slice(&data)
                    .map_err(|e| format!("parse state {}: {e}", path.display()))?;
                if persisted.identity != expected {
                    return Err(format!(
                        "state file {} identity mismatch: expected ({}, {}, {}), found ({}, {}, {})",
                        path.display(),
                        expected.control_plane_url,
                        expected.cluster_id,
                        expected.agent_id,
                        persisted.identity.control_plane_url,
                        persisted.identity.cluster_id,
                        persisted.identity.agent_id
                    ));
                }
                state.pending_result = persisted.pending_result;
                state.completed_order = persisted.completed_order;
                state.completed_commands = persisted.completed_commands;
            }
            state.state_path = Some(path);
            state.identity = Some(expected);
        }
        Ok(state)
    }

    fn record_completed(&mut self, cmd_id: String, res: CommandResult) {
        if !self.completed_commands.contains_key(&cmd_id) {
            if self.completed_order.len() >= MAX_COMPLETED_COMMANDS {
                if let Some(oldest) = self.completed_order.pop_front() {
                    self.completed_commands.remove(&oldest);
                }
            }
            self.completed_order.push_back(cmd_id.clone());
        }
        self.completed_commands.insert(cmd_id.clone(), res.clone());
        self.pending_result = Some((cmd_id, res));
    }

    fn persist(&self) -> Result<(), String> {
        let Some(ref path) = self.state_path else {
            return Ok(());
        };
        let identity = self
            .identity
            .clone()
            .ok_or_else(|| "state identity missing while persisting state".to_string())?;
        let payload = PersistedState {
            identity,
            pending_result: self.pending_result.clone(),
            completed_order: self.completed_order.clone(),
            completed_commands: self.completed_commands.clone(),
        };
        let bytes = serde_json::to_vec(&payload).map_err(|e| format!("encode state: {e}"))?;
        write_atomic_private(path, &bytes)
    }

    pub fn heartbeat_status(&self) -> &'static str {
        if self.paused {
            "paused"
        } else {
            "idle"
        }
    }

    pub fn apply_heartbeat(&mut self, resp: HeartbeatResponse) -> Option<QueuedCommand> {
        self.paused = resp.paused;
        if self.paused {
            None
        } else {
            resp.next_command
        }
    }
}

#[cfg(unix)]
fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)
                .map_err(|e| format!("create state dir {}: {e}", parent.display()))?;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                .map_err(|e| format!("chmod state dir {}: {e}", parent.display()))?;
        }
    }
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| format!("open state {}: {e}", tmp.display()))?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(|e| format!("chmod state {}: {e}", tmp.display()))?;
    file.write_all(bytes)
        .map_err(|e| format!("write state {}: {e}", tmp.display()))?;
    file.sync_all()
        .map_err(|e| format!("sync state {}: {e}", tmp.display()))?;
    drop(file);
    std::fs::rename(&tmp, path).map_err(|e| format!("rename state {}: {e}", path.display()))
}

#[cfg(windows)]
fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create state dir {}: {e}", parent.display()))?;
        }
    }
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)
        .map_err(|e| format!("open state {}: {e}", tmp.display()))?;
    apply_windows_owner_acl(&tmp)?;
    file.write_all(bytes)
        .map_err(|e| format!("write state {}: {e}", tmp.display()))?;
    file.sync_all()
        .map_err(|e| format!("sync state {}: {e}", tmp.display()))?;
    drop(file);
    std::fs::rename(&tmp, path).map_err(|e| format!("rename state {}: {e}", path.display()))?;
    apply_windows_owner_acl(path)
}

#[cfg(windows)]
fn apply_windows_owner_acl(path: &Path) -> Result<(), String> {
    let user = std::env::var("USERNAME")
        .map_err(|_| "USERNAME environment variable missing for Windows ACL".to_string())?;
    let owner = match std::env::var("USERDOMAIN") {
        Ok(domain) if !domain.is_empty() => format!("{domain}\\{user}"),
        _ => user,
    };
    let grant = format!("{owner}:(F)");
    let status = std::process::Command::new("icacls")
        .arg(path)
        .arg("/inheritance:r")
        .arg("/grant:r")
        .arg(&grant)
        .status()
        .map_err(|e| format!("icacls {}: {e}", path.display()))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("icacls {} exited with {status}", path.display()))
    }
}

#[cfg(not(any(unix, windows)))]
fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)
        .map_err(|e| format!("open state {}: {e}", tmp.display()))?;
    file.write_all(bytes)
        .map_err(|e| format!("write state {}: {e}", tmp.display()))?;
    file.sync_all()
        .map_err(|e| format!("sync state {}: {e}", tmp.display()))?;
    drop(file);
    std::fs::rename(&tmp, path).map_err(|e| format!("rename state {}: {e}", path.display()))
}

pub fn clamp_poll_interval(secs: u64) -> Duration {
    Duration::from_secs(secs.clamp(1, 300))
}

pub fn next_backoff(current: Option<Duration>, min: Duration, max: Duration) -> Duration {
    current
        .map_or(min, |prev| prev.saturating_mul(2))
        .clamp(min, max.max(min))
}

pub async fn register(
    client: &Client,
    base: &str,
    cfg: &AgentConfig,
) -> Result<RegisterResponse, String> {
    let req = RegisterRequest {
        agent_id: cfg.agent_id.clone(),
        cluster_id: cfg.cluster_id.clone(),
        cloud_provider: cfg.cloud_provider.clone(),
        region: cfg.region.clone(),
        version: cfg.version.clone(),
    };
    let url = format!("{}/byoc-api/v1/agents/register", base.trim_end_matches('/'));
    let mut res: RegisterResponse =
        post_json(client, &url, &cfg.bootstrap_token, &req, "register").await?;
    res.poll_interval_secs = clamp_poll_interval(res.poll_interval_secs).as_secs();
    Ok(res)
}

pub async fn heartbeat(
    client: &Client,
    base: &str,
    tok: &str,
    req: &HeartbeatRequest,
) -> Result<HeartbeatResponse, String> {
    let url = format!(
        "{}/byoc-api/v1/agents/heartbeat",
        base.trim_end_matches('/')
    );
    post_json(client, &url, tok, req, "heartbeat").await
}

async fn upload_log_chunk(client: &Client, url: &str, tok: &str, chunk: &LogChunk) -> bool {
    for attempt in 0..LOG_UPLOAD_MAX_ATTEMPTS {
        match post_status(client, url, tok, chunk, "logs").await {
            Ok(_) => return true,
            Err(err) => {
                warn!(
                    attempt = attempt + 1,
                    error = %err,
                    "failed to stream command log chunk"
                );
                if attempt + 1 < LOG_UPLOAD_MAX_ATTEMPTS {
                    let delay = LOG_UPLOAD_RETRY_BASE.saturating_mul((attempt as u32) + 1);
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }
    false
}

fn record_log_delivery_failure(res: &mut CommandResult, msg: String) {
    let truncated = truncate_log_line(&msg, MAX_LOG_LINE_BYTES).to_string();
    res.log_delivery_error = match res.log_delivery_error.take() {
        Some(existing) if !existing.is_empty() => {
            Some(truncate_log_line(&format!("{existing}; {truncated}"), MAX_LOG_LINE_BYTES).into())
        }
        _ => Some(truncated),
    };
}

/// Runs one heartbeat/poll/execute/report cycle.
///
/// Note: completed command state is persisted after `executor.execute` returns.
/// This reduces duplicate execution on upload failures and restarts (when
/// `--state-path` is configured), but does not eliminate duplicates caused by a
/// crash between a side effect and state persistence. Before enabling a
/// production executor, make actions idempotent by `command_id` or reconcile
/// state with the control plane.
pub async fn run_once<E: CommandExecutor>(
    client: &Client,
    base: &str,
    cfg: &AgentConfig,
    state: &mut RunnerState,
    executor: &E,
) -> Result<(), String> {
    if let Some((cmd_id, res)) = state.pending_result.clone() {
        post_result(client, base, &state.agent_token, &cmd_id, res).await?;
        state.pending_result = None;
        state.persist()?;
    }

    let hb = HeartbeatRequest {
        agent_id: cfg.agent_id.clone(),
        status: state.heartbeat_status().into(),
        broker_version: Some(cfg.version.clone()),
        active_connections: 0,
    };
    let resp = heartbeat(client, base, &state.agent_token, &hb).await?;
    let Some(cmd) = state.apply_heartbeat(resp) else {
        return Ok(());
    };
    if !validate_command_id(&cmd.command_id) {
        warn!("dropping command with invalid command_id");
        return Ok(());
    }
    if let Some(prev_res) = state.completed_commands.get(&cmd.command_id).cloned() {
        state.pending_result = Some((cmd.command_id.clone(), prev_res.clone()));
        state.persist()?;
        post_result(client, base, &state.agent_token, &cmd.command_id, prev_res).await?;
        state.pending_result = None;
        state.persist()?;
        return Ok(());
    }
    if parse_action(&cmd.action).is_none() {
        let res = CommandResult {
            status: "failed".into(),
            exit_code: 2,
            outputs: json!({}),
            error: Some(format!("unsupported command action: {}", cmd.action)),
            log_delivery_error: None,
        };
        let cmd_id = cmd.command_id.clone();
        state.record_completed(cmd_id.clone(), res.clone());
        state.persist()?;
        post_result(client, base, &state.agent_token, &cmd_id, res).await?;
        state.pending_result = None;
        state.persist()?;
        return Ok(());
    }
    let (log_tx, mut log_rx) = mpsc::channel::<LogChunk>(256);
    let (lc, lt) = (client.clone(), state.agent_token.clone());
    let lu = format!(
        "{}/byoc-api/v1/commands/{}/logs",
        base.trim_end_matches('/'),
        cmd.command_id
    );
    let log_task = tokio::spawn(async move {
        let mut failed_chunks: usize = 0;
        while let Some(mut chunk) = log_rx.recv().await {
            chunk.line = truncate_log_line(&chunk.line, MAX_LOG_LINE_BYTES).into();
            if !upload_log_chunk(&lc, &lu, &lt, &chunk).await {
                failed_chunks += 1;
            }
        }
        failed_chunks
    });
    let cmd_id = cmd.command_id.clone();
    let mut res = executor.execute(cmd, log_tx).await;
    match log_task.await {
        Ok(0) => {}
        Ok(failed_chunks) => {
            record_log_delivery_failure(
                &mut res,
                format!("command log delivery failed ({failed_chunks} chunk(s) rejected)"),
            );
        }
        Err(err) => {
            record_log_delivery_failure(&mut res, format!("command log task failed: {err}"));
        }
    }
    state.record_completed(cmd_id.clone(), res.clone());
    state.persist()?;
    post_result(client, base, &state.agent_token, &cmd_id, res).await?;
    state.pending_result = None;
    state.persist()?;
    Ok(())
}

pub async fn run<E: CommandExecutor>(
    cfg: AgentConfig,
    executor: E,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), String> {
    validate_control_plane_url(&cfg.control_plane_url)?;
    let base = cfg.control_plane_url.trim_end_matches('/');
    let client = Client::builder()
        .redirect(Policy::none())
        .timeout(cfg.http_timeout)
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let mut reg_backoff = None;
    let mut state = loop {
        match register(&client, base, &cfg).await {
            Ok(reg) => {
                info!(
                    poll_interval_secs = reg.poll_interval_secs,
                    "agent registered"
                );
                let identity = cfg
                    .state_path
                    .as_ref()
                    .map(|_| StateIdentity::from_config(&cfg));
                break RunnerState::with_state_path(
                    reg.agent_token,
                    reg.poll_interval_secs,
                    cfg.state_path.clone(),
                    identity,
                )?;
            }
            Err(err) => {
                let delay = next_backoff(reg_backoff, cfg.min_backoff, cfg.max_backoff);
                reg_backoff = Some(delay);
                warn!(error = %err, backoff_secs = delay.as_secs(), "registration failed");
                if sleep_or_shutdown(delay, &mut shutdown_rx).await {
                    return Ok(());
                }
            }
        }
    };
    while !*shutdown_rx.borrow() {
        let wait = match run_once(&client, base, &cfg, &mut state, &executor).await {
            Ok(()) => {
                state.backoff = None;
                state.poll_interval
            }
            Err(err) => {
                let delay = next_backoff(state.backoff, cfg.min_backoff, cfg.max_backoff);
                state.backoff = Some(delay);
                warn!(error = %err, backoff_secs = delay.as_secs(), "heartbeat failed");
                delay
            }
        };
        if sleep_or_shutdown(wait, &mut shutdown_rx).await {
            break;
        }
    }
    Ok(())
}

async fn post_result(
    client: &Client,
    base: &str,
    tok: &str,
    cmd_id: &str,
    mut res: CommandResult,
) -> Result<(), String> {
    if let Some(err) = res.error.as_mut() {
        *err = truncate_log_line(err, MAX_LOG_LINE_BYTES).into();
    }
    let url = format!(
        "{}/byoc-api/v1/commands/{cmd_id}/result",
        base.trim_end_matches('/')
    );
    post_status(client, &url, tok, &res, "result")
        .await
        .map(|_| ())
}

async fn post_json<T: Serialize, R: DeserializeOwned>(
    client: &Client,
    url: &str,
    tok: &str,
    body: &T,
    op: &str,
) -> Result<R, String> {
    post_status(client, url, tok, body, op)
        .await?
        .json()
        .await
        .map_err(|e| format!("{op} decode: {e}"))
}

async fn post_status<T: Serialize>(
    client: &Client,
    url: &str,
    tok: &str,
    body: &T,
    op: &str,
) -> Result<reqwest::Response, String> {
    let resp = client
        .post(url)
        .bearer_auth(tok)
        .json(body)
        .send()
        .await
        .map_err(|e| format!("{op} error: {e}"))?;
    if resp.status().is_success() {
        Ok(resp)
    } else {
        Err(format!("{op} returned {}", resp.status().as_u16()))
    }
}

async fn sleep_or_shutdown(duration: Duration, shutdown_rx: &mut watch::Receiver<bool>) -> bool {
    if *shutdown_rx.borrow() {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(duration) => false,
        res = shutdown_rx.changed() => res.is_err() || *shutdown_rx.borrow(),
    }
}
