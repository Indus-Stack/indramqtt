use std::time::Duration;

use serde_json::json;

use super::{
    parse_action, truncate_log_line, validate_command_id, validate_control_plane_url,
    CommandAction, CommandResult, HeartbeatRequest, HeartbeatResponse, LogChunk, QueuedCommand,
    RegisterRequest, RegisterResponse, RunnerConfig, MAX_LOG_LINE_BYTES,
};

#[test]
fn dto_wire_json_field_names_match_contract() {
    let reg_req = serde_json::to_value(RegisterRequest {
        agent_id: "ag-1".to_string(),
        cluster_id: "cl-1".to_string(),
        cloud_provider: "aws".to_string(),
        region: "us-east-1".to_string(),
        version: "0.1.0".to_string(),
        idempotency_key: None,
    })
    .unwrap();
    assert_eq!(
        reg_req,
        json!({
            "agent_id": "ag-1",
            "cluster_id": "cl-1",
            "cloud_provider": "aws",
            "region": "us-east-1",
            "version": "0.1.0"
        })
    );

    let reg_resp: RegisterResponse =
        serde_json::from_value(json!({"agent_token": "tok-1", "poll_interval_secs": 15})).unwrap();
    assert_eq!(reg_resp.agent_token, "tok-1");
    assert_eq!(reg_resp.poll_interval_secs, 15);

    let hb_req = serde_json::to_value(HeartbeatRequest {
        agent_id: "ag-1".to_string(),
        status: "idle".to_string(),
        broker_version: Some("2026.11.0".to_string()),
        active_connections: 42,
    })
    .unwrap();
    assert_eq!(
        hb_req,
        json!({
            "agent_id": "ag-1",
            "status": "idle",
            "broker_version": "2026.11.0",
            "active_connections": 42
        })
    );

    let hb_resp: HeartbeatResponse = serde_json::from_value(json!({
        "paused": false,
        "next_command": {
            "command_id": "cmd-001",
            "action": "plan",
            "params": {"replicas": 3}
        }
    }))
    .unwrap();
    assert!(!hb_resp.paused);
    assert_eq!(
        hb_resp.next_command,
        Some(QueuedCommand {
            command_id: "cmd-001".to_string(),
            action: "plan".to_string(),
            params: json!({"replicas": 3}),
        })
    );

    let log_chunk = serde_json::to_value(LogChunk {
        seq: 7,
        stream: "stdout".to_string(),
        line: "ready".to_string(),
    })
    .unwrap();
    assert_eq!(
        log_chunk,
        json!({"seq": 7, "stream": "stdout", "line": "ready"})
    );

    let cmd_res = serde_json::to_value(CommandResult {
        status: "succeeded".to_string(),
        exit_code: 0,
        outputs: json!({"nodes": 3}),
        error: None,
        log_delivery_error: None,
    })
    .unwrap();
    assert_eq!(
        cmd_res,
        json!({"status": "succeeded", "exit_code": 0, "outputs": {"nodes": 3}, "error": null})
    );
}

#[test]
fn parse_action_accepts_only_allowlisted_actions() {
    assert_eq!(parse_action("plan"), Some(CommandAction::Plan));
    assert_eq!(parse_action("apply"), Some(CommandAction::Apply));
    assert_eq!(parse_action("scale"), Some(CommandAction::Scale));
    assert_eq!(parse_action("upgrade"), Some(CommandAction::Upgrade));
    assert_eq!(parse_action("destroy"), Some(CommandAction::Destroy));
    assert_eq!(parse_action("health"), Some(CommandAction::Health));

    assert_eq!(parse_action(""), None);
    assert_eq!(parse_action("PLAN"), None);
    assert_eq!(parse_action("exec"), None);
    assert_eq!(parse_action("shell"), None);
}

#[test]
fn validate_command_id_enforces_strict_allowlist() {
    assert!(validate_command_id("cmd-123_ABC"));
    assert!(validate_command_id("a"));
    assert!(validate_command_id(&"x".repeat(128)));

    assert!(!validate_command_id(""));
    assert!(!validate_command_id(&"x".repeat(129)));
    assert!(!validate_command_id("../etc/passwd"));
    assert!(!validate_command_id("cmd/1"));
    assert!(!validate_command_id("cmd?a=1"));
    assert!(!validate_command_id("cmd space"));
}

#[test]
fn validate_control_plane_url_rejects_spoofed_loopback_and_unsafe_urls() {
    assert!(validate_control_plane_url("https://api.indramqtt.com").is_ok());
    assert!(validate_control_plane_url("https://api.indramqtt.com:8443/base").is_ok());
    assert!(validate_control_plane_url("http://127.0.0.1:8080").is_ok());
    assert!(validate_control_plane_url("http://[::1]:8080").is_ok());

    assert!(validate_control_plane_url("http://api.indramqtt.com").is_err());
    assert!(validate_control_plane_url("http://127.0.0.1.evil.com").is_err());
    assert!(validate_control_plane_url("http://127.0.0.1@evil.com").is_err());
    assert!(validate_control_plane_url("https://user:pass@api.indramqtt.com").is_err());
    assert!(validate_control_plane_url("https://api.indramqtt.com?q=1").is_err());
    assert!(validate_control_plane_url("https://api.indramqtt.com#frag").is_err());
    assert!(validate_control_plane_url("ftp://api.indramqtt.com").is_err());
    assert!(validate_control_plane_url("not-a-url").is_err());
}

#[test]
fn truncate_log_line_respects_4096_byte_utf8_boundaries() {
    let short = "hello world";
    assert_eq!(truncate_log_line(short, MAX_LOG_LINE_BYTES), short);

    let exact = "a".repeat(MAX_LOG_LINE_BYTES);
    assert_eq!(truncate_log_line(&exact, MAX_LOG_LINE_BYTES).len(), 4096);

    let over = "a".repeat(MAX_LOG_LINE_BYTES + 25);
    let truncated_ascii = truncate_log_line(&over, MAX_LOG_LINE_BYTES);
    assert_eq!(truncated_ascii.len(), 4096);

    let mut multi = "a".repeat(4095);
    multi.push('\u{1F680}'); // 4-byte UTF-8 char straddling 4096
    let truncated_utf8 = truncate_log_line(&multi, MAX_LOG_LINE_BYTES);
    assert_eq!(truncated_utf8.len(), 4095);
    assert!(std::str::from_utf8(truncated_utf8.as_bytes()).is_ok());
}

#[test]
fn runner_config_defaults_match_spec() {
    let cfg = RunnerConfig::default();
    assert_eq!(cfg.min_backoff, Duration::from_secs(1));
    assert_eq!(cfg.max_backoff, Duration::from_secs(60));
    assert_eq!(cfg.http_timeout, Duration::from_secs(30));
}

#[test]
fn backoff_clamping_and_reset_on_success() {
    let min = Duration::from_secs(1);
    let max = Duration::from_secs(60);

    let b1 = super::runner::next_backoff(None, min, max);
    assert_eq!(b1, Duration::from_secs(1));

    let b2 = super::runner::next_backoff(Some(b1), min, max);
    assert_eq!(b2, Duration::from_secs(2));

    let b3 = super::runner::next_backoff(Some(Duration::from_secs(32)), min, max);
    assert_eq!(b3, Duration::from_secs(60));

    let b4 = super::runner::next_backoff(Some(b3), min, max);
    assert_eq!(b4, Duration::from_secs(60));

    // Reset after success returns to min_backoff.
    let reset = super::runner::next_backoff(None, min, max);
    assert_eq!(reset, min);
}

#[test]
fn poll_interval_clamping_enforces_bounds() {
    assert_eq!(
        super::runner::clamp_poll_interval(0),
        Duration::from_secs(1)
    );
    assert_eq!(
        super::runner::clamp_poll_interval(1),
        Duration::from_secs(1)
    );
    assert_eq!(
        super::runner::clamp_poll_interval(45),
        Duration::from_secs(45)
    );
    assert_eq!(
        super::runner::clamp_poll_interval(300),
        Duration::from_secs(300)
    );
    assert_eq!(
        super::runner::clamp_poll_interval(999),
        Duration::from_secs(300)
    );

    let low = super::runner::RunnerState::new("tok".to_string(), 0);
    assert_eq!(low.poll_interval, Duration::from_secs(1));
    let high = super::runner::RunnerState::new("tok".to_string(), 999);
    assert_eq!(high.poll_interval, Duration::from_secs(300));
}

#[test]
fn paused_state_transitions_skip_commands_and_resume() {
    let mut state = super::runner::RunnerState::new("tok".to_string(), 15);
    assert!(!state.paused);
    assert_eq!(state.heartbeat_status(), "idle");

    let cmd = QueuedCommand {
        command_id: "cmd-1".to_string(),
        action: "plan".to_string(),
        params: json!({}),
    };

    let skipped = state.apply_heartbeat(HeartbeatResponse {
        paused: true,
        next_command: Some(cmd.clone()),
    });
    assert_eq!(skipped, None);
    assert!(state.paused);
    assert_eq!(state.heartbeat_status(), "paused");

    let resumed = state.apply_heartbeat(HeartbeatResponse {
        paused: false,
        next_command: Some(cmd.clone()),
    });
    assert_eq!(resumed, Some(cmd));
    assert!(!state.paused);
    assert_eq!(state.heartbeat_status(), "idle");
}

mod persistence_and_resume_tests {
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::{
        extract::{Path as AxumPath, State},
        http::{header::AUTHORIZATION, HeaderMap, StatusCode},
        routing::post,
        Json, Router,
    };
    use serde_json::json;
    use tokio::net::TcpListener;
    use tokio::sync::{mpsc, watch, Notify};

    use crate::runner::{ensure_registered, run, AgentConfig};
    use crate::{
        CommandExecutor, CommandResult, HeartbeatRequest, HeartbeatResponse, LogChunk,
        QueuedCommand, RegisterRequest, RegisterResponse,
    };

    struct TestServerState {
        register_statuses: Mutex<VecDeque<StatusCode>>,
        register_calls: Mutex<Vec<RegisterRequest>>,
        heartbeat_statuses: Mutex<VecDeque<StatusCode>>,
        heartbeat_next_command: Mutex<Option<QueuedCommand>>,
        heartbeat_calls: Mutex<Vec<(Option<String>, HeartbeatRequest)>>,
        ack_calls: Mutex<Vec<(Option<String>, String)>>,
        result_calls: Mutex<Vec<String>>,
        heartbeat_notify: Notify,
        ack_notify: Notify,
    }

    impl TestServerState {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                register_statuses: Mutex::new(VecDeque::new()),
                register_calls: Mutex::new(Vec::new()),
                heartbeat_statuses: Mutex::new(VecDeque::new()),
                heartbeat_next_command: Mutex::new(None),
                heartbeat_calls: Mutex::new(Vec::new()),
                ack_calls: Mutex::new(Vec::new()),
                result_calls: Mutex::new(Vec::new()),
                heartbeat_notify: Notify::new(),
                ack_notify: Notify::new(),
            })
        }
    }

    fn bearer(headers: &HeaderMap) -> Option<String> {
        headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::to_string)
    }

    async fn handle_register(
        State(state): State<Arc<TestServerState>>,
        Json(req): Json<RegisterRequest>,
    ) -> Result<Json<RegisterResponse>, StatusCode> {
        state.register_calls.lock().unwrap().push(req);
        if let Some(status) = state.register_statuses.lock().unwrap().pop_front() {
            if !status.is_success() {
                return Err(status);
            }
        }
        Ok(Json(RegisterResponse {
            agent_token: "persisted-agent-token-xyz".to_string(),
            poll_interval_secs: 1,
        }))
    }

    async fn handle_heartbeat(
        State(state): State<Arc<TestServerState>>,
        headers: HeaderMap,
        Json(req): Json<HeartbeatRequest>,
    ) -> Result<Json<HeartbeatResponse>, StatusCode> {
        state
            .heartbeat_calls
            .lock()
            .unwrap()
            .push((bearer(&headers), req));
        state.heartbeat_notify.notify_waiters();
        if let Some(status) = state.heartbeat_statuses.lock().unwrap().pop_front() {
            if !status.is_success() {
                return Err(status);
            }
        }
        let next_command = state.heartbeat_next_command.lock().unwrap().take();
        Ok(Json(HeartbeatResponse {
            paused: false,
            next_command,
        }))
    }

    async fn handle_ack(
        State(state): State<Arc<TestServerState>>,
        AxumPath(command_id): AxumPath<String>,
        headers: HeaderMap,
    ) -> StatusCode {
        state
            .ack_calls
            .lock()
            .unwrap()
            .push((bearer(&headers), command_id));
        state.ack_notify.notify_waiters();
        StatusCode::NO_CONTENT
    }

    async fn handle_result(
        State(state): State<Arc<TestServerState>>,
        AxumPath(command_id): AxumPath<String>,
    ) -> StatusCode {
        state.result_calls.lock().unwrap().push(command_id);
        StatusCode::OK
    }

    async fn spawn_server(state: Arc<TestServerState>) -> String {
        let app = Router::new()
            .route("/byoc-api/v1/agents/register", post(handle_register))
            .route("/byoc-api/v1/agents/heartbeat", post(handle_heartbeat))
            .route("/byoc-api/v1/commands/:command_id/ack", post(handle_ack))
            .route(
                "/byoc-api/v1/commands/:command_id/result",
                post(handle_result),
            )
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    struct NoopExecutor;

    impl CommandExecutor for NoopExecutor {
        async fn execute(
            &self,
            _cmd: QueuedCommand,
            _log_tx: mpsc::Sender<LogChunk>,
        ) -> CommandResult {
            CommandResult {
                status: "succeeded".to_string(),
                exit_code: 0,
                outputs: json!({}),
                error: None,
                log_delivery_error: None,
            }
        }
    }

    fn test_cfg(base_url: String, state_path: PathBuf) -> AgentConfig {
        AgentConfig {
            control_plane_url: base_url,
            bootstrap_token: "bootstrap-secret-never-persist".to_string(),
            agent_id: "ag-resume-1".to_string(),
            cluster_id: "cl-resume-1".to_string(),
            cloud_provider: "aws".to_string(),
            region: "us-east-1".to_string(),
            version: "0.1.0".to_string(),
            min_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(20),
            http_timeout: Duration::from_secs(2),
            state_path: Some(state_path),
        }
    }

    fn unique_state_dir(label: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("indra-byoc-unit-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[tokio::test]
    async fn restart_resumes_from_persisted_agent_token_and_acks_command() {
        let server = TestServerState::new();
        *server.heartbeat_next_command.lock().unwrap() = Some(QueuedCommand {
            command_id: "cmd-ack-1".to_string(),
            action: "health".to_string(),
            params: json!({}),
        });
        let base_url = spawn_server(server.clone()).await;
        let dir = unique_state_dir("resume");
        let state_path = dir.join("agent-state.json");
        let cfg = test_cfg(base_url.clone(), state_path.clone());
        let client = reqwest::Client::new();

        // First boot enrolls and persists the agent_token without storing bootstrap_token.
        let enrolled = ensure_registered(&client, &base_url, &cfg, Some("idem-1"))
            .await
            .unwrap();
        assert_eq!(enrolled.agent_token, "persisted-agent-token-xyz");
        assert_eq!(server.register_calls.lock().unwrap().len(), 1);
        let raw_state = std::fs::read_to_string(&state_path).unwrap();
        assert!(raw_state.contains("persisted-agent-token-xyz"));
        assert!(!raw_state.contains("bootstrap-secret-never-persist"));

        // Second boot (simulated restart with consumed bootstrap token) resumes directly.
        let mut restarted_cfg = test_cfg(base_url.clone(), state_path.clone());
        restarted_cfg.bootstrap_token = "consumed-bootstrap-token".to_string();
        let resumed = ensure_registered(&client, &base_url, &restarted_cfg, Some("idem-2"))
            .await
            .unwrap();
        assert_eq!(resumed.agent_token, "persisted-agent-token-xyz");
        assert_eq!(server.register_calls.lock().unwrap().len(), 1);

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(run(restarted_cfg, NoopExecutor, shutdown_rx));
        tokio::time::timeout(Duration::from_secs(2), server.ack_notify.notified())
            .await
            .unwrap();
        let _ = shutdown_tx.send(true);
        handle.await.unwrap().unwrap();

        assert_eq!(server.register_calls.lock().unwrap().len(), 1);
        let hbs = server.heartbeat_calls.lock().unwrap();
        assert!(!hbs.is_empty());
        assert_eq!(hbs[0].0.as_deref(), Some("persisted-agent-token-xyz"));
        let acks = server.ack_calls.lock().unwrap();
        assert_eq!(acks.len(), 1);
        assert_eq!(acks[0].0.as_deref(), Some("persisted-agent-token-xyz"));
        assert_eq!(acks[0].1, "cmd-ack-1");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn register_retries_in_run_reuse_idempotency_key_and_omit_bootstrap_token() {
        let server = TestServerState::new();
        {
            let mut statuses = server.register_statuses.lock().unwrap();
            statuses.push_back(StatusCode::SERVICE_UNAVAILABLE);
            statuses.push_back(StatusCode::SERVICE_UNAVAILABLE);
        }
        let base_url = spawn_server(server.clone()).await;
        let dir = unique_state_dir("idem");
        let state_path = dir.join("agent-state.json");
        let cfg = test_cfg(base_url, state_path.clone());

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(run(cfg, NoopExecutor, shutdown_rx));
        tokio::time::timeout(Duration::from_secs(10), server.heartbeat_notify.notified())
            .await
            .unwrap();
        let _ = shutdown_tx.send(true);
        handle.await.unwrap().unwrap();

        let regs = server.register_calls.lock().unwrap();
        assert_eq!(regs.len(), 3);
        let key0 = regs[0].idempotency_key.as_deref().unwrap();
        assert!(!key0.is_empty());
        assert_eq!(regs[1].idempotency_key.as_deref(), Some(key0));
        assert_eq!(regs[2].idempotency_key.as_deref(), Some(key0));

        let raw_state = std::fs::read_to_string(&state_path).unwrap();
        assert!(raw_state.contains("persisted-agent-token-xyz"));
        assert!(!raw_state.contains("bootstrap-secret-never-persist"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn post_enrollment_401_terminates_run_immediately_preserving_state() {
        let server = TestServerState::new();
        server
            .heartbeat_statuses
            .lock()
            .unwrap()
            .push_back(StatusCode::UNAUTHORIZED);
        let base_url = spawn_server(server.clone()).await;
        let dir = unique_state_dir("401");
        let state_path = dir.join("agent-state.json");
        let cfg = test_cfg(base_url, state_path.clone());

        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let res =
            tokio::time::timeout(Duration::from_secs(10), run(cfg, NoopExecutor, shutdown_rx))
                .await
                .expect("run() must terminate immediately on post-enrollment 401");
        assert!(res.is_err());

        assert_eq!(server.register_calls.lock().unwrap().len(), 1);
        assert_eq!(server.heartbeat_calls.lock().unwrap().len(), 1);
        let raw_state = std::fs::read_to_string(&state_path).unwrap();
        assert!(raw_state.contains("persisted-agent-token-xyz"));
        assert!(!raw_state.contains("bootstrap-secret-never-persist"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn mismatched_identity_state_file_rejected_before_http_calls() {
        let server = TestServerState::new();
        let base_url = spawn_server(server.clone()).await;
        let dir = unique_state_dir("mismatch");
        let state_path = dir.join("agent-state.json");
        let cfg = test_cfg(base_url.clone(), state_path.clone());
        let client = reqwest::Client::new();

        ensure_registered(&client, &base_url, &cfg, Some("idem-init"))
            .await
            .unwrap();
        assert_eq!(server.register_calls.lock().unwrap().len(), 1);

        let mut other_cfg = cfg.clone();
        other_cfg.agent_id = "ag-other-2".to_string();
        let err = ensure_registered(&client, &base_url, &other_cfg, Some("idem-other"))
            .await
            .unwrap_err();
        assert!(err.contains("identity mismatch"));
        assert_eq!(server.register_calls.lock().unwrap().len(), 1);
        assert_eq!(server.heartbeat_calls.lock().unwrap().len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
