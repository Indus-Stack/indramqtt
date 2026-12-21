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
