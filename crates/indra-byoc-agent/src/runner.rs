use std::time::Duration;

use reqwest::{redirect::Policy, Client};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::{
    parse_action, truncate_log_line, validate_command_id, validate_control_plane_url,
    CommandExecutor, CommandResult, HeartbeatRequest, HeartbeatResponse, LogChunk, QueuedCommand,
    RegisterRequest, RegisterResponse, MAX_LOG_LINE_BYTES,
};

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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerState {
    pub agent_token: String,
    pub poll_interval: Duration,
    pub paused: bool,
    pub backoff: Option<Duration>,
}

impl RunnerState {
    pub fn new(agent_token: String, poll_interval_secs: u64) -> Self {
        Self {
            agent_token,
            poll_interval: clamp_poll_interval(poll_interval_secs),
            paused: false,
            backoff: None,
        }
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

pub async fn run_once<E: CommandExecutor>(
    client: &Client,
    base: &str,
    cfg: &AgentConfig,
    state: &mut RunnerState,
    executor: &E,
) -> Result<(), String> {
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
    if parse_action(&cmd.action).is_none() {
        let res = CommandResult {
            status: "failed".into(),
            exit_code: 2,
            outputs: json!({}),
            error: Some(format!("unsupported command action: {}", cmd.action)),
        };
        return post_result(client, base, &state.agent_token, &cmd.command_id, res).await;
    }
    let (log_tx, mut log_rx) = mpsc::channel::<LogChunk>(256);
    let (lc, lt) = (client.clone(), state.agent_token.clone());
    let lu = format!(
        "{}/byoc-api/v1/commands/{}/logs",
        base.trim_end_matches('/'),
        cmd.command_id
    );
    let log_task = tokio::spawn(async move {
        while let Some(mut chunk) = log_rx.recv().await {
            chunk.line = truncate_log_line(&chunk.line, MAX_LOG_LINE_BYTES).into();
            if let Err(e) = lc.post(&lu).bearer_auth(&lt).json(&chunk).send().await {
                warn!(error = %e, "failed to stream command log chunk");
            }
        }
    });
    let cmd_id = cmd.command_id.clone();
    let res = executor.execute(cmd, log_tx).await;
    let _ = log_task.await;
    post_result(client, base, &state.agent_token, &cmd_id, res).await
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
                break RunnerState::new(reg.agent_token, reg.poll_interval_secs);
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
