#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

use std::process::ExitCode;

use clap::Parser;
use indra_byoc_agent::runner::{run, AgentConfig};
use indra_byoc_agent::{
    validate_control_plane_url, CommandExecutor, CommandResult, LogChunk, QueuedCommand,
    RunnerConfig,
};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "indra-byoc-agent",
    about = "Experimental outbound-only IndraMQTT BYOC control-plane protocol foundation (no production executor configured)"
)]
struct Cli {
    #[arg(long)]
    control_plane_url: String,
    #[arg(long)]
    cluster_id: String,
    #[arg(long)]
    agent_id: String,
    #[arg(long)]
    cloud_provider: String,
    #[arg(long)]
    region: String,
    #[arg(long)]
    state_path: Option<std::path::PathBuf>,
}

struct UnconfiguredExecutor;

impl CommandExecutor for UnconfiguredExecutor {
    async fn execute(&self, _cmd: QueuedCommand, _log_tx: mpsc::Sender<LogChunk>) -> CommandResult {
        CommandResult {
            status: "failed".to_string(),
            exit_code: 78,
            outputs: json!({}),
            error: Some("experimental protocol foundation: no production executor is configured in this build".to_string()),
            log_delivery_error: None,
        }
    }
}

fn read_bootstrap_token() -> Result<String, String> {
    let token = std::env::var("INDRA_BYOC_BOOTSTRAP_TOKEN")
        .map_err(|_| "INDRA_BYOC_BOOTSTRAP_TOKEN must be set in environment".to_string())?;
    if token.trim().is_empty() {
        return Err("INDRA_BYOC_BOOTSTRAP_TOKEN must not be empty".to_string());
    }
    Ok(token)
}

async fn wait_for_shutdown(tx: watch::Sender<bool>) {
    #[cfg(unix)]
    {
        let mut sigterm =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(sig) => Some(sig),
                Err(err) => {
                    error!(error = %err, "failed to install SIGTERM handler");
                    None
                }
            };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut sig) = sigterm {
                    let _ = sig.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    let _ = tx.send(true);
}

#[tokio::main]
async fn main() -> ExitCode {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .try_init();

    let cli = Cli::parse();
    if let Err(err) = validate_control_plane_url(&cli.control_plane_url) {
        error!(error = %err, "invalid --control-plane-url");
        return ExitCode::FAILURE;
    }
    let bootstrap_token = match read_bootstrap_token() {
        Ok(token) => token,
        Err(err) => {
            error!(error = %err, "missing bootstrap token");
            return ExitCode::FAILURE;
        }
    };

    info!(
        agent_id = %cli.agent_id,
        cluster_id = %cli.cluster_id,
        cloud_provider = %cli.cloud_provider,
        region = %cli.region,
        "starting byoc agent pull loop"
    );
    warn!("indra-byoc-agent is an experimental protocol foundation; no production cloud executor is configured in this build");

    let defaults = RunnerConfig::default();
    let config = AgentConfig {
        control_plane_url: cli.control_plane_url,
        bootstrap_token,
        agent_id: cli.agent_id,
        cluster_id: cli.cluster_id,
        cloud_provider: cli.cloud_provider,
        region: cli.region,
        version: env!("CARGO_PKG_VERSION").to_string(),
        min_backoff: defaults.min_backoff,
        max_backoff: defaults.max_backoff,
        http_timeout: defaults.http_timeout,
        state_path: cli.state_path,
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(wait_for_shutdown(shutdown_tx));

    if let Err(err) = run(config, UnconfiguredExecutor, shutdown_rx).await {
        error!(error = %err, "byoc agent runner failed");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
