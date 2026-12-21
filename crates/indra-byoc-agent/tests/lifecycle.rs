use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    extract::{Path, State},
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use indra_byoc_agent::{
    runner::{self, AgentConfig},
    CommandExecutor, CommandResult, HeartbeatRequest, HeartbeatResponse, LogChunk, QueuedCommand,
    RegisterRequest, RegisterResponse, RunnerConfig,
};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Notify};

const BOOTSTRAP_TOKEN: &str = "bootstrap-tok-test";
const AGENT_TOKEN: &str = "agent-tok-test";

#[derive(Clone)]
enum HeartbeatReply {
    Ok(HeartbeatResponse),
    Status(StatusCode),
}

struct MockControlPlane {
    bootstrap_token: String,
    agent_token: String,
    register_calls: Mutex<Vec<RegisterRequest>>,
    heartbeat_calls: Mutex<Vec<(Instant, HeartbeatRequest)>>,
    heartbeat_replies: Mutex<VecDeque<HeartbeatReply>>,
    default_heartbeat: Mutex<HeartbeatResponse>,
    log_calls: Mutex<Vec<(String, LogChunk)>>,
    log_statuses: Mutex<VecDeque<StatusCode>>,
    result_calls: Mutex<Vec<(String, CommandResult)>>,
    result_statuses: Mutex<VecDeque<StatusCode>>,
    heartbeat_notify: Notify,
    result_notify: Notify,
}

impl MockControlPlane {
    fn new(replies: Vec<HeartbeatReply>) -> Arc<Self> {
        Arc::new(Self {
            bootstrap_token: BOOTSTRAP_TOKEN.to_string(),
            agent_token: AGENT_TOKEN.to_string(),
            register_calls: Mutex::new(Vec::new()),
            heartbeat_calls: Mutex::new(Vec::new()),
            heartbeat_replies: Mutex::new(replies.into()),
            default_heartbeat: Mutex::new(HeartbeatResponse {
                paused: false,
                next_command: None,
            }),
            log_calls: Mutex::new(Vec::new()),
            log_statuses: Mutex::new(VecDeque::new()),
            result_calls: Mutex::new(Vec::new()),
            result_statuses: Mutex::new(VecDeque::new()),
            heartbeat_notify: Notify::new(),
            result_notify: Notify::new(),
        })
    }
}

fn lock_or_panic<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match m.lock() {
        Ok(guard) => guard,
        Err(err) => panic!("mutex poisoned: {err}"),
    }
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    value.strip_prefix("Bearer ")
}

async fn handle_register(
    State(state): State<Arc<MockControlPlane>>,
    headers: HeaderMap,
    Json(req): Json<RegisterRequest>,
) -> Result<Json<RegisterResponse>, StatusCode> {
    if bearer_token(&headers) != Some(state.bootstrap_token.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    lock_or_panic(&state.register_calls).push(req);
    Ok(Json(RegisterResponse {
        agent_token: state.agent_token.clone(),
        poll_interval_secs: 1,
    }))
}

async fn handle_heartbeat(
    State(state): State<Arc<MockControlPlane>>,
    headers: HeaderMap,
    Json(req): Json<HeartbeatRequest>,
) -> Result<Json<HeartbeatResponse>, StatusCode> {
    if bearer_token(&headers) != Some(state.agent_token.as_str()) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    lock_or_panic(&state.heartbeat_calls).push((Instant::now(), req));
    let next = lock_or_panic(&state.heartbeat_replies).pop_front();
    state.heartbeat_notify.notify_waiters();
    match next {
        Some(HeartbeatReply::Ok(resp)) => Ok(Json(resp)),
        Some(HeartbeatReply::Status(code)) => Err(code),
        None => Ok(Json(lock_or_panic(&state.default_heartbeat).clone())),
    }
}

async fn handle_logs(
    State(state): State<Arc<MockControlPlane>>,
    Path(command_id): Path<String>,
    headers: HeaderMap,
    Json(chunk): Json<LogChunk>,
) -> StatusCode {
    if bearer_token(&headers) != Some(state.agent_token.as_str()) {
        return StatusCode::UNAUTHORIZED;
    }
    if let Some(status) = lock_or_panic(&state.log_statuses).pop_front() {
        if !status.is_success() {
            return status;
        }
    }
    lock_or_panic(&state.log_calls).push((command_id, chunk));
    StatusCode::NO_CONTENT
}

async fn handle_result(
    State(state): State<Arc<MockControlPlane>>,
    Path(command_id): Path<String>,
    headers: HeaderMap,
    Json(result): Json<CommandResult>,
) -> StatusCode {
    if bearer_token(&headers) != Some(state.agent_token.as_str()) {
        return StatusCode::UNAUTHORIZED;
    }
    if let Some(status) = lock_or_panic(&state.result_statuses).pop_front() {
        if !status.is_success() {
            return status;
        }
    }
    lock_or_panic(&state.result_calls).push((command_id, result));
    state.result_notify.notify_waiters();
    StatusCode::OK
}

async fn spawn_mock_server(state: Arc<MockControlPlane>) -> String {
    let app = Router::new()
        .route("/byoc-api/v1/agents/register", post(handle_register))
        .route("/byoc-api/v1/agents/heartbeat", post(handle_heartbeat))
        .route("/byoc-api/v1/commands/:command_id/logs", post(handle_logs))
        .route(
            "/byoc-api/v1/commands/:command_id/result",
            post(handle_result),
        )
        .with_state(state);

    let listener = match TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(err) => panic!("failed to bind mock listener: {err}"),
    };
    let addr = match listener.local_addr() {
        Ok(a) => a,
        Err(err) => panic!("failed to read mock listener addr: {err}"),
    };
    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            panic!("mock server error: {err}");
        }
    });
    format!("http://{addr}")
}

fn test_agent_config(base_url: String) -> AgentConfig {
    let runner_cfg = RunnerConfig {
        min_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(50),
        http_timeout: Duration::from_secs(2),
    };
    AgentConfig {
        control_plane_url: base_url,
        bootstrap_token: BOOTSTRAP_TOKEN.to_string(),
        agent_id: "ag-test-1".to_string(),
        cluster_id: "cl-test-1".to_string(),
        cloud_provider: "aws".to_string(),
        region: "us-east-1".to_string(),
        version: "0.1.0".to_string(),
        min_backoff: runner_cfg.min_backoff,
        max_backoff: runner_cfg.max_backoff,
        http_timeout: runner_cfg.http_timeout,
        state_path: None,
    }
}

#[derive(Clone)]
struct MockExecutor {
    executed: Arc<Mutex<Vec<QueuedCommand>>>,
    log_lines: Vec<String>,
    result: CommandResult,
}

impl MockExecutor {
    fn new(log_lines: Vec<&str>, result: CommandResult) -> Self {
        Self {
            executed: Arc::new(Mutex::new(Vec::new())),
            log_lines: log_lines.into_iter().map(String::from).collect(),
            result,
        }
    }
}

impl CommandExecutor for MockExecutor {
    async fn execute(&self, cmd: QueuedCommand, log_tx: mpsc::Sender<LogChunk>) -> CommandResult {
        {
            lock_or_panic(&self.executed).push(cmd);
        }
        for (idx, line) in self.log_lines.iter().enumerate() {
            let _ = log_tx
                .send(LogChunk {
                    seq: (idx + 1) as u64,
                    stream: "stdout".to_string(),
                    line: line.clone(),
                })
                .await;
        }
        self.result.clone()
    }
}

async fn finish_runner(
    shutdown_tx: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<Result<(), String>>,
) {
    let _ = shutdown_tx.send(true);
    match tokio::time::timeout(Duration::from_secs(2), handle).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(err))) => panic!("runner returned error: {err}"),
        Ok(Err(err)) => panic!("runner task panicked: {err}"),
        Err(_) => panic!("runner did not shut down within timeout"),
    }
}

#[tokio::test]
async fn test_register_heartbeat_execute_and_stream_logs() {
    let health_cmd = QueuedCommand {
        command_id: "cmd-health-1".to_string(),
        action: "health".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(health_cmd.clone()),
    })]);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec!["probing broker", "broker healthy"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({"healthy": true}),
            error: None,
            log_delivery_error: None,
        },
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(runner::run(
        test_agent_config(base_url),
        executor.clone(),
        shutdown_rx,
    ));

    let waited = tokio::time::timeout(Duration::from_secs(2), state.result_notify.notified()).await;
    assert!(waited.is_ok(), "timed out waiting for command result");
    finish_runner(shutdown_tx, handle).await;

    assert_eq!(lock_or_panic(&state.register_calls).len(), 1);
    assert!(!lock_or_panic(&state.heartbeat_calls).is_empty());

    let executed = lock_or_panic(&executor.executed);
    assert_eq!(executed.as_slice(), &[health_cmd]);

    let logs = lock_or_panic(&state.log_calls);
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0].0, "cmd-health-1");
    assert_eq!(logs[0].1.seq, 1);
    assert_eq!(logs[0].1.line, "probing broker");
    assert_eq!(logs[1].1.seq, 2);
    assert_eq!(logs[1].1.line, "broker healthy");

    let results = lock_or_panic(&state.result_calls);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "cmd-health-1");
    assert_eq!(results[0].1.status, "succeeded");
    assert_eq!(results[0].1.exit_code, 0);
}

#[tokio::test]
async fn test_paused_kill_switch_blocks_command_execution() {
    let scale_cmd = QueuedCommand {
        command_id: "cmd-scale-1".to_string(),
        action: "scale".to_string(),
        params: json!({"replicas": 3}),
    };
    let state = MockControlPlane::new(vec![
        HeartbeatReply::Ok(HeartbeatResponse {
            paused: true,
            next_command: Some(scale_cmd.clone()),
        }),
        HeartbeatReply::Ok(HeartbeatResponse {
            paused: false,
            next_command: Some(scale_cmd.clone()),
        }),
    ]);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec!["scaled"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({"replicas": 3}),
            error: None,
            log_delivery_error: None,
        },
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(runner::run(
        test_agent_config(base_url),
        executor.clone(),
        shutdown_rx,
    ));

    let waited = tokio::time::timeout(Duration::from_secs(2), state.result_notify.notified()).await;
    assert!(
        waited.is_ok(),
        "timed out waiting for unpaused command execution"
    );
    finish_runner(shutdown_tx, handle).await;

    let heartbeats = lock_or_panic(&state.heartbeat_calls);
    assert!(heartbeats.len() >= 2);
    assert_eq!(heartbeats[0].1.status, "idle");
    assert_eq!(heartbeats[1].1.status, "paused");

    let executed = lock_or_panic(&executor.executed);
    assert_eq!(executed.as_slice(), &[scale_cmd]);

    let results = lock_or_panic(&state.result_calls);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].1.status, "succeeded");
    assert_eq!(results[0].1.exit_code, 0);
}

#[tokio::test]
async fn test_invalid_command_id_drops_without_http() {
    let bad_cmd = QueuedCommand {
        command_id: "../agents/register".to_string(),
        action: "health".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(bad_cmd),
    })]);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec![],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({}),
            error: None,
            log_delivery_error: None,
        },
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(runner::run(
        test_agent_config(base_url),
        executor.clone(),
        shutdown_rx,
    ));

    let waited =
        tokio::time::timeout(Duration::from_secs(2), state.heartbeat_notify.notified()).await;
    assert!(waited.is_ok(), "timed out waiting for heartbeat");
    tokio::time::sleep(Duration::from_millis(50)).await;
    finish_runner(shutdown_tx, handle).await;

    assert_eq!(lock_or_panic(&state.register_calls).len(), 1);
    assert!(lock_or_panic(&state.log_calls).is_empty());
    assert!(lock_or_panic(&state.result_calls).is_empty());
    assert!(lock_or_panic(&executor.executed).is_empty());
}

#[tokio::test]
async fn test_unknown_action_fails_closed() {
    let unknown_cmd = QueuedCommand {
        command_id: "cmd-unknown-1".to_string(),
        action: "rm_rf".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(unknown_cmd),
    })]);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec![],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({}),
            error: None,
            log_delivery_error: None,
        },
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(runner::run(
        test_agent_config(base_url),
        executor.clone(),
        shutdown_rx,
    ));

    let waited = tokio::time::timeout(Duration::from_secs(2), state.result_notify.notified()).await;
    assert!(waited.is_ok(), "timed out waiting for fail-closed result");
    finish_runner(shutdown_tx, handle).await;

    assert!(lock_or_panic(&executor.executed).is_empty());
    assert!(lock_or_panic(&state.log_calls).is_empty());

    let results = lock_or_panic(&state.result_calls);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "cmd-unknown-1");
    assert_eq!(results[0].1.status, "failed");
    assert_eq!(results[0].1.exit_code, 2);
    assert!(results[0]
        .1
        .error
        .as_ref()
        .is_some_and(|msg| !msg.is_empty()));
}

#[tokio::test]
async fn test_unauthorized_401_triggers_bounded_backoff() {
    let state = MockControlPlane::new(vec![
        HeartbeatReply::Status(StatusCode::UNAUTHORIZED),
        HeartbeatReply::Status(StatusCode::UNAUTHORIZED),
        HeartbeatReply::Status(StatusCode::UNAUTHORIZED),
        HeartbeatReply::Status(StatusCode::UNAUTHORIZED),
        HeartbeatReply::Status(StatusCode::UNAUTHORIZED),
    ]);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec![],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({}),
            error: None,
            log_delivery_error: None,
        },
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(runner::run(
        test_agent_config(base_url),
        executor,
        shutdown_rx,
    ));

    let deadline = Instant::now() + Duration::from_secs(2);
    while lock_or_panic(&state.heartbeat_calls).len() < 5 {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for 5 heartbeat attempts after 401"
        );
        let _ = tokio::time::timeout(
            Duration::from_millis(200),
            state.heartbeat_notify.notified(),
        )
        .await;
    }
    finish_runner(shutdown_tx, handle).await;

    assert_eq!(lock_or_panic(&state.register_calls).len(), 1);
    let heartbeats = lock_or_panic(&state.heartbeat_calls);
    assert!(heartbeats.len() >= 5);

    let d1 = heartbeats[1].0.duration_since(heartbeats[0].0);
    let d3 = heartbeats[3].0.duration_since(heartbeats[2].0);
    let d4 = heartbeats[4].0.duration_since(heartbeats[3].0);
    assert!(
        d1 >= Duration::from_millis(8),
        "initial backoff too short: {d1:?}"
    );
    assert!(
        d3 >= Duration::from_millis(30),
        "backoff did not grow: {d3:?}"
    );
    assert!(
        d4 < Duration::from_millis(250),
        "backoff exceeded max_backoff bound: {d4:?}"
    );
}

#[tokio::test]
async fn test_transient_500_recovers_after_backoff() {
    let health_cmd = QueuedCommand {
        command_id: "cmd-recover-1".to_string(),
        action: "health".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![
        HeartbeatReply::Status(StatusCode::INTERNAL_SERVER_ERROR),
        HeartbeatReply::Status(StatusCode::INTERNAL_SERVER_ERROR),
        HeartbeatReply::Ok(HeartbeatResponse {
            paused: false,
            next_command: Some(health_cmd.clone()),
        }),
    ]);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec!["recovered"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({"recovered": true}),
            error: None,
            log_delivery_error: None,
        },
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(runner::run(
        test_agent_config(base_url),
        executor.clone(),
        shutdown_rx,
    ));

    let waited = tokio::time::timeout(Duration::from_secs(2), state.result_notify.notified()).await;
    assert!(
        waited.is_ok(),
        "timed out waiting for recovery after transient 500s"
    );
    finish_runner(shutdown_tx, handle).await;

    assert_eq!(lock_or_panic(&state.register_calls).len(), 1);
    let heartbeats = lock_or_panic(&state.heartbeat_calls);
    assert_eq!(heartbeats.len(), 3);
    let elapsed = heartbeats[2].0.duration_since(heartbeats[0].0);
    assert!(
        elapsed >= Duration::from_millis(25),
        "expected backoff between 500 retries, got {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(500),
        "recovery took too long: {elapsed:?}"
    );

    assert_eq!(lock_or_panic(&executor.executed).as_slice(), &[health_cmd]);
    let results = lock_or_panic(&state.result_calls);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "cmd-recover-1");
    assert_eq!(results[0].1.status, "succeeded");
    assert_eq!(results[0].1.exit_code, 0);
}

#[tokio::test]
async fn failed_result_upload_retries_without_reexecuting_command() {
    let cmd = QueuedCommand {
        command_id: "cmd-retry-res-1".to_string(),
        action: "apply".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(cmd.clone()),
    })]);
    lock_or_panic(&state.result_statuses).push_back(StatusCode::INTERNAL_SERVER_ERROR);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec!["applied"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({"ok": true}),
            error: None,
            log_delivery_error: None,
        },
    );
    let cfg = test_agent_config(base_url);
    let client = reqwest::Client::new();
    let mut runner_state = runner::RunnerState::new(AGENT_TOKEN.to_string(), 1);

    let first = runner::run_once(
        &client,
        &cfg.control_plane_url,
        &cfg,
        &mut runner_state,
        &executor,
    )
    .await;
    assert!(first.is_err(), "first result upload should fail with 500");
    assert_eq!(lock_or_panic(&executor.executed).len(), 1);
    assert!(runner_state.pending_result.is_some());

    let second = runner::run_once(
        &client,
        &cfg.control_plane_url,
        &cfg,
        &mut runner_state,
        &executor,
    )
    .await;
    assert!(
        second.is_ok(),
        "second run_once should retry pending result and succeed"
    );
    assert_eq!(lock_or_panic(&executor.executed).len(), 1);
    assert!(runner_state.pending_result.is_none());
    let results = lock_or_panic(&state.result_calls);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, "cmd-retry-res-1");
    assert_eq!(results[0].1.status, "succeeded");
}

#[tokio::test]
async fn completed_command_deduplicated_across_restart() {
    let cmd = QueuedCommand {
        command_id: "cmd-dedup-restart-1".to_string(),
        action: "upgrade".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![
        HeartbeatReply::Ok(HeartbeatResponse {
            paused: false,
            next_command: Some(cmd.clone()),
        }),
        HeartbeatReply::Ok(HeartbeatResponse {
            paused: false,
            next_command: Some(cmd.clone()),
        }),
    ]);
    let base_url = spawn_mock_server(state.clone()).await;

    let tmp_dir =
        std::env::temp_dir().join(format!("indra-byoc-agent-state-dir-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let tmp_path = tmp_dir.join("state.json");

    let executor = MockExecutor::new(
        vec!["upgraded"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({"version": "2"}),
            error: None,
            log_delivery_error: None,
        },
    );
    let mut cfg = test_agent_config(base_url);
    cfg.state_path = Some(tmp_path.clone());
    let client = reqwest::Client::new();

    let identity = runner::StateIdentity::from_config(&cfg);
    let mut runner_state_1 = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(tmp_path.clone()),
        Some(identity.clone()),
    )
    .expect("create initial runner state");
    runner::run_once(
        &client,
        &cfg.control_plane_url,
        &cfg,
        &mut runner_state_1,
        &executor,
    )
    .await
    .expect("first run_once succeeds");
    assert_eq!(lock_or_panic(&executor.executed).len(), 1);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&tmp_path)
            .expect("stat state file")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "state file must be owner-only (0600)");
    }
    let mut runner_state_2 = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(tmp_path.clone()),
        Some(identity),
    )
    .expect("reload runner state after restart");
    runner::run_once(
        &client,
        &cfg.control_plane_url,
        &cfg,
        &mut runner_state_2,
        &executor,
    )
    .await
    .expect("second run_once replays cached result without re-executing");

    let _ = std::fs::remove_dir_all(&tmp_dir);
    assert_eq!(lock_or_panic(&executor.executed).len(), 1);
    let results = lock_or_panic(&state.result_calls);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].0, "cmd-dedup-restart-1");
    assert_eq!(results[1].0, "cmd-dedup-restart-1");
    assert_eq!(results[1].1.outputs, json!({"version": "2"}));
}

#[tokio::test]
async fn log_upload_http_error_retries_and_reports_failure() {
    let cmd_retry = QueuedCommand {
        command_id: "cmd-log-retry-1".to_string(),
        action: "health".to_string(),
        params: json!({}),
    };
    let cmd_fail = QueuedCommand {
        command_id: "cmd-log-fail-1".to_string(),
        action: "health".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![
        HeartbeatReply::Ok(HeartbeatResponse {
            paused: false,
            next_command: Some(cmd_retry),
        }),
        HeartbeatReply::Ok(HeartbeatResponse {
            paused: false,
            next_command: Some(cmd_fail),
        }),
    ]);
    lock_or_panic(&state.log_statuses).push_back(StatusCode::INTERNAL_SERVER_ERROR);
    let base_url = spawn_mock_server(state.clone()).await;

    let executor = MockExecutor::new(
        vec!["chunk-1"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({}),
            error: None,
            log_delivery_error: None,
        },
    );
    let cfg = test_agent_config(base_url);
    let client = reqwest::Client::new();
    let mut runner_state = runner::RunnerState::new(AGENT_TOKEN.to_string(), 1);

    // (a) Single transient 500 on /logs -> retried and succeeds.
    runner::run_once(
        &client,
        &cfg.control_plane_url,
        &cfg,
        &mut runner_state,
        &executor,
    )
    .await
    .expect("transient log 500 recovers");
    assert_eq!(lock_or_panic(&state.log_calls).len(), 1);
    assert_eq!(lock_or_panic(&state.result_calls)[0].1.status, "succeeded");

    // (b) Persistent 500 on /logs -> command result reports failed log delivery.
    {
        let mut statuses = lock_or_panic(&state.log_statuses);
        statuses.push_back(StatusCode::INTERNAL_SERVER_ERROR);
        statuses.push_back(StatusCode::INTERNAL_SERVER_ERROR);
        statuses.push_back(StatusCode::INTERNAL_SERVER_ERROR);
    }
    runner::run_once(
        &client,
        &cfg.control_plane_url,
        &cfg,
        &mut runner_state,
        &executor,
    )
    .await
    .expect("persistent log failure still posts failed result");
    let results = lock_or_panic(&state.result_calls);
    assert_eq!(results.len(), 2);
    assert_eq!(results[1].0, "cmd-log-fail-1");
    assert_eq!(results[1].1.status, "succeeded");
    assert_eq!(results[1].1.exit_code, 0);
    assert!(results[1].1.error.is_none());
    assert!(results[1]
        .1
        .log_delivery_error
        .as_deref()
        .is_some_and(|e| e.contains("command log delivery failed")));
}

#[tokio::test]
async fn state_file_rejects_mismatched_identity() {
    let cmd = QueuedCommand {
        command_id: "cmd-id-check-1".to_string(),
        action: "health".to_string(),
        params: json!({}),
    };
    let state = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(cmd),
    })]);
    let base_url = spawn_mock_server(state).await;

    let tmp_dir =
        std::env::temp_dir().join(format!("indra-byoc-agent-id-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    let tmp_path = tmp_dir.join("state.json");

    let executor = MockExecutor::new(
        vec!["ok"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({}),
            error: None,
            log_delivery_error: None,
        },
    );
    let mut cfg = test_agent_config(base_url);
    cfg.state_path = Some(tmp_path.clone());
    let client = reqwest::Client::new();
    let base_id = runner::StateIdentity::from_config(&cfg);
    let mut rs = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(tmp_path.clone()),
        Some(base_id.clone()),
    )
    .expect("create state");
    runner::run_once(&client, &cfg.control_plane_url, &cfg, &mut rs, &executor)
        .await
        .expect("persist state");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir_mode = std::fs::metadata(&tmp_dir)
            .expect("stat state dir")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700, "state dir must be owner-only (0700)");
    }

    let wrong_url = runner::StateIdentity {
        control_plane_url: "https://other.example.com".to_string(),
        ..base_id.clone()
    };
    let wrong_cluster = runner::StateIdentity {
        cluster_id: "cl-other".to_string(),
        ..base_id.clone()
    };
    let wrong_agent = runner::StateIdentity {
        agent_id: "ag-other".to_string(),
        ..base_id
    };

    for wrong in [wrong_url, wrong_cluster, wrong_agent] {
        let res = runner::RunnerState::with_state_path(
            AGENT_TOKEN.to_string(),
            1,
            Some(tmp_path.clone()),
            Some(wrong),
        );
        assert!(res.is_err(), "expected identity mismatch error");
    }

    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[cfg(unix)]
#[tokio::test]
async fn state_writer_rejects_shared_directory_and_preexisting_symlink() {
    use std::os::unix::fs::{symlink, PermissionsExt};

    let base_dir =
        std::env::temp_dir().join(format!("indra-byoc-agent-sec-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).expect("create base dir");

    let make_cmd = |id: &str| QueuedCommand {
        command_id: id.to_string(),
        action: "health".to_string(),
        params: json!({}),
    };
    let executor = MockExecutor::new(
        vec!["ok"],
        CommandResult {
            status: "succeeded".to_string(),
            exit_code: 0,
            outputs: json!({}),
            error: None,
            log_delivery_error: None,
        },
    );
    let client = reqwest::Client::new();

    // (1) Shared (0755) directory must be rejected.
    let shared_dir = base_dir.join("shared");
    std::fs::create_dir_all(&shared_dir).expect("create shared dir");
    std::fs::set_permissions(&shared_dir, std::fs::Permissions::from_mode(0o755))
        .expect("chmod shared dir");
    let state_1 = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(make_cmd("cmd-sec-1")),
    })]);
    let cfg_1 = test_agent_config(spawn_mock_server(state_1).await);
    let err = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(shared_dir.join("state.json")),
        Some(runner::StateIdentity::from_config(&cfg_1)),
    )
    .expect_err("shared dir must be rejected");
    assert!(
        err.contains("owner-only"),
        "expected owner-only permission error, got: {err}"
    );

    // (2) Pre-existing symlink at target state.json must be rejected.
    let sym_dir = base_dir.join("sym-target");
    std::fs::create_dir_all(&sym_dir).expect("create sym dir");
    std::fs::set_permissions(&sym_dir, std::fs::Permissions::from_mode(0o700))
        .expect("chmod sym dir");
    let decoy = base_dir.join("decoy.txt");
    std::fs::write(&decoy, "untouched").expect("write decoy");
    symlink(&decoy, sym_dir.join("state.json")).expect("create target symlink");
    let state_2 = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(make_cmd("cmd-sec-2")),
    })]);
    let cfg_2 = test_agent_config(spawn_mock_server(state_2).await);
    let err = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(sym_dir.join("state.json")),
        Some(runner::StateIdentity::from_config(&cfg_2)),
    )
    .expect_err("symlink target must be rejected");
    assert!(
        err.contains("symlink"),
        "expected symlink error, got: {err}"
    );
    assert_eq!(
        std::fs::read_to_string(&decoy).expect("read decoy"),
        "untouched"
    );

    // (3) Pre-existing predictable state.tmp symlink must NOT be followed.
    let tmp_sym_dir = base_dir.join("sym-tmp");
    std::fs::create_dir_all(&tmp_sym_dir).expect("create sym-tmp dir");
    std::fs::set_permissions(&tmp_sym_dir, std::fs::Permissions::from_mode(0o700))
        .expect("chmod sym-tmp dir");
    symlink(&decoy, tmp_sym_dir.join("state.tmp")).expect("create predictable state.tmp symlink");
    let state_3 = MockControlPlane::new(vec![HeartbeatReply::Ok(HeartbeatResponse {
        paused: false,
        next_command: Some(make_cmd("cmd-sec-3")),
    })]);
    let cfg_3 = test_agent_config(spawn_mock_server(state_3).await);
    let final_path = tmp_sym_dir.join("state.json");
    let mut rs_3 = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(final_path.clone()),
        Some(runner::StateIdentity::from_config(&cfg_3)),
    )
    .expect("init rs_3");
    runner::run_once(
        &client,
        &cfg_3.control_plane_url,
        &cfg_3,
        &mut rs_3,
        &executor,
    )
    .await
    .expect("predictable state.tmp symlink must be ignored");
    assert_eq!(
        std::fs::metadata(&final_path)
            .expect("stat final state")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::read_to_string(&decoy).expect("read decoy"),
        "untouched"
    );

    let _ = std::fs::remove_dir_all(&base_dir);
}

#[cfg(unix)]
#[tokio::test]
async fn state_loader_rejects_untrusted_directory_and_file_before_read() {
    use std::os::unix::fs::PermissionsExt;

    let base_dir =
        std::env::temp_dir().join(format!("indra-byoc-agent-load-sec-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).expect("create base dir");

    let cfg = test_agent_config("https://cp.example.com".to_string());
    let identity = runner::StateIdentity::from_config(&cfg);
    let spoofed = serde_json::json!({
        "identity": {
            "control_plane_url": identity.control_plane_url,
            "cluster_id": identity.cluster_id,
            "agent_id": identity.agent_id,
        },
        "pending_result": [
            "cmd-spoof-1",
            {
                "status": "succeeded",
                "exit_code": 0,
                "outputs": {"spoofed": true},
                "error": null
            }
        ],
        "completed_order": ["cmd-spoof-1"],
        "completed_commands": {}
    });
    let payload = serde_json::to_vec(&spoofed).expect("encode spoofed state");

    // (1) Valid state inside a 0755 directory must be rejected before read.
    let shared_dir = base_dir.join("shared");
    std::fs::create_dir_all(&shared_dir).expect("create shared dir");
    std::fs::set_permissions(&shared_dir, std::fs::Permissions::from_mode(0o755))
        .expect("chmod shared dir");
    let shared_file = shared_dir.join("state.json");
    std::fs::write(&shared_file, &payload).expect("write shared state");
    std::fs::set_permissions(&shared_file, std::fs::Permissions::from_mode(0o600))
        .expect("chmod shared file");
    let err = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(shared_file),
        Some(identity.clone()),
    )
    .expect_err("state in shared dir must be rejected before read");
    assert!(err.contains("owner-only"), "unexpected error: {err}");

    // (2) Valid state with 0644 permissions inside a 0700 directory must be rejected before read.
    let priv_dir = base_dir.join("private");
    std::fs::create_dir_all(&priv_dir).expect("create private dir");
    std::fs::set_permissions(&priv_dir, std::fs::Permissions::from_mode(0o700))
        .expect("chmod private dir");
    let loose_file = priv_dir.join("state.json");
    std::fs::write(&loose_file, &payload).expect("write loose state");
    std::fs::set_permissions(&loose_file, std::fs::Permissions::from_mode(0o644))
        .expect("chmod loose file");
    let err = runner::RunnerState::with_state_path(
        AGENT_TOKEN.to_string(),
        1,
        Some(loose_file),
        Some(identity),
    )
    .expect_err("world-readable state file must be rejected before read");
    assert!(err.contains("owner-only"), "unexpected error: {err}");

    let _ = std::fs::remove_dir_all(&base_dir);
}
