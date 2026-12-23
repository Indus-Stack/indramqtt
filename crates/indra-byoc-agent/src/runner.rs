use std::collections::{HashMap, VecDeque};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agent_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    poll_interval_secs: Option<u64>,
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
            verify_existing_state_location(&path)?;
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
            agent_token: Some(self.agent_token.clone()),
            poll_interval_secs: Some(self.poll_interval.as_secs()),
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

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

fn unique_temp_path(parent: &Path, file_name: &str, attempt: u64) -> PathBuf {
    let pid = std::process::id();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    parent.join(format!(".{file_name}.tmp.{pid}.{nanos}.{seq}.{attempt}"))
}

fn require_parent_and_name(path: &Path) -> Result<(&Path, String), String> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| format!("state path {} must have a parent directory", path.display()))?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty())
        .ok_or_else(|| format!("state path {} must have a valid file name", path.display()))?;
    Ok((parent, name.to_string()))
}

fn reject_symlink_target(path: &Path) -> Result<(), String> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(format!(
                "refusing to access state symlink {}",
                path.display()
            ));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn current_euid() -> u32 {
    extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: geteuid takes no arguments and has no preconditions.
    unsafe { geteuid() }
}

#[cfg(unix)]
fn verify_unix_private_dir(parent: &Path) -> Result<(), String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir_meta = std::fs::symlink_metadata(parent)
        .map_err(|e| format!("stat state dir {}: {e}", parent.display()))?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return Err(format!(
            "state dir {} must be a real directory (not a symlink)",
            parent.display()
        ));
    }
    let euid = current_euid();
    if dir_meta.uid() != euid {
        return Err(format!(
            "state dir {} must be owned by effective uid {} (found uid {})",
            parent.display(),
            euid,
            dir_meta.uid()
        ));
    }
    let dir_mode = dir_meta.permissions().mode() & 0o777;
    if dir_mode & 0o077 != 0 {
        return Err(format!(
            "state dir {} must have owner-only permissions (found {:04o})",
            parent.display(),
            dir_mode
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn verify_unix_private_file(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    reject_symlink_target(path)?;
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if !meta.is_file() {
            return Err(format!(
                "state path {} must be a regular file",
                path.display()
            ));
        }
        let euid = current_euid();
        if meta.uid() != euid {
            return Err(format!(
                "state file {} must be owned by effective uid {} (found uid {})",
                path.display(),
                euid,
                meta.uid()
            ));
        }
        let file_mode = meta.permissions().mode() & 0o777;
        if file_mode & 0o077 != 0 {
            return Err(format!(
                "state file {} must have owner-only permissions (found {:04o})",
                path.display(),
                file_mode
            ));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn verify_existing_state_location(path: &Path) -> Result<(), String> {
    let (parent, _file_name) = require_parent_and_name(path)?;
    if parent.exists() || std::fs::symlink_metadata(parent).is_ok() {
        verify_unix_private_dir(parent)?;
    }
    verify_unix_private_file(path)
}

#[cfg(unix)]
fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};

    let (parent, file_name) = require_parent_and_name(path)?;
    if !parent.exists() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)
            .map_err(|e| format!("create state dir {}: {e}", parent.display()))?;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod state dir {}: {e}", parent.display()))?;
    }
    verify_unix_private_dir(parent)?;
    verify_unix_private_file(path)?;

    let mut last_err = None;
    let (tmp, mut file) = {
        let mut opened = None;
        for attempt in 0..16 {
            let candidate = unique_temp_path(parent, &file_name, attempt);
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&candidate)
            {
                Ok(f) => {
                    opened = Some((candidate, f));
                    break;
                }
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                    last_err = Some(err);
                }
                Err(err) => {
                    return Err(format!("open temp state {}: {err}", candidate.display()));
                }
            }
        }
        opened.ok_or_else(|| {
            format!(
                "failed to create unique temp state file in {}: {:?}",
                parent.display(),
                last_err
            )
        })?
    };

    let write_res = (|| -> Result<(), String> {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("chmod state {}: {e}", tmp.display()))?;
        file.write_all(bytes)
            .map_err(|e| format!("write state {}: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("sync state {}: {e}", tmp.display()))?;
        Ok(())
    })();
    drop(file);
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("rename state {}: {err}", path.display()));
    }
    Ok(())
}

#[cfg(windows)]
fn apply_windows_new_dir_acl(dir: &Path) -> Result<(), String> {
    let script = r#"
$ErrorActionPreference = 'Stop'
$sid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$p = $env:INDRA_ACL_TARGET
$acl = [System.IO.Directory]::GetAccessControl($p)
$acl.SetOwner($sid)
$acl.SetAccessRuleProtection($true, $false)
$sidType = [System.Security.Principal.SecurityIdentifier]
foreach ($rule in @($acl.GetAccessRules($true, $true, $sidType))) {
    $null = $acl.RemoveAccessRuleSpecific($rule)
}
$inherit = [System.Security.AccessControl.InheritanceFlags]::ContainerInherit -bor [System.Security.AccessControl.InheritanceFlags]::ObjectInherit
$prop = [System.Security.AccessControl.PropagationFlags]::None
$rights = [System.Security.AccessControl.FileSystemRights]::FullControl
$allow = [System.Security.AccessControl.AccessControlType]::Allow
$newRule = New-Object System.Security.AccessControl.FileSystemAccessRule($sid, $rights, $inherit, $prop, $allow)
$acl.AddAccessRule($newRule)
[System.IO.Directory]::SetAccessControl($p, $acl)
"#;
    let output = std::process::Command::new("powershell.exe")
        .env("PSModulePath", "")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .env("INDRA_ACL_TARGET", dir)
        .output()
        .map_err(|e| format!("set new state dir ACL/owner {}: {e}", dir.display()))?;
    if output.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        Err(format!(
            "set new state dir ACL/owner {} exited with {}: {stderr}",
            dir.display(),
            output.status
        ))
    }
}

#[cfg(windows)]
fn apply_windows_new_file_owner(file_path: &Path) -> Result<(), String> {
    let script = r#"
$ErrorActionPreference = 'Stop'
$sid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$p = $env:INDRA_ACL_TARGET
$acl = [System.IO.File]::GetAccessControl($p)
$acl.SetOwner($sid)
[System.IO.File]::SetAccessControl($p, $acl)
"#;
    let output = std::process::Command::new("powershell.exe")
        .env("PSModulePath", "")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .env("INDRA_ACL_TARGET", file_path)
        .output()
        .map_err(|e| format!("set new state file owner {}: {e}", file_path.display()))?;
    if output.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        Err(format!(
            "set new state file owner {} exited with {}: {stderr}",
            file_path.display(),
            output.status
        ))
    }
}

#[cfg(windows)]
fn verify_windows_private_path(target: &Path, label: &str) -> Result<(), String> {
    let script = r#"
$ErrorActionPreference = 'Stop'
$cur = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$p = $env:INDRA_ACL_TARGET
if ([System.IO.Directory]::Exists($p)) {
    $acl = [System.IO.Directory]::GetAccessControl($p)
} elseif ([System.IO.File]::Exists($p)) {
    $acl = [System.IO.File]::GetAccessControl($p)
} else {
    [Console]::Error.WriteLine('path does not exist: ' + $p)
    exit 1
}
$sidType = [System.Security.Principal.SecurityIdentifier]
$owner = $acl.GetOwner($sidType).Value
if ($owner -ne $cur -and $owner -ne 'S-1-5-18') {
    [Console]::Error.WriteLine('owner SID mismatch: expected ' + $cur + ' or S-1-5-18, found ' + $owner)
    exit 2
}
$rules = $acl.GetAccessRules($true, $true, $sidType)
$found = $false
foreach ($rule in $rules) {
    $sid = $rule.IdentityReference.Value
    if ($sid -ne $cur -and $sid -ne 'S-1-5-18') {
        [Console]::Error.WriteLine('unexpected ACL SID entry: ' + $sid)
        exit 3
    }
    $found = $true
}
if (-not $found) {
    [Console]::Error.WriteLine('no ACL entries found')
    exit 4
}
"#;
    let output = std::process::Command::new("powershell.exe")
        .env("PSModulePath", "")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .env("INDRA_ACL_TARGET", target)
        .output()
        .map_err(|e| format!("verify {label} {}: {e}", target.display()))?;
    if output.status.success() {
        Ok(())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        Err(format!(
            "{label} {} failed owner/ACL check: {stderr}",
            target.display()
        ))
    }
}

#[cfg(windows)]
fn verify_existing_state_location(path: &Path) -> Result<(), String> {
    let (parent, _file_name) = require_parent_and_name(path)?;
    if parent.exists() || std::fs::symlink_metadata(parent).is_ok() {
        let dir_meta = std::fs::symlink_metadata(parent)
            .map_err(|e| format!("stat state dir {}: {e}", parent.display()))?;
        if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
            return Err(format!(
                "state dir {} must be a real directory (not a symlink)",
                parent.display()
            ));
        }
        verify_windows_private_path(parent, "state dir")?;
    }
    reject_symlink_target(path)?;
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if !meta.is_file() {
            return Err(format!(
                "state path {} must be a regular file",
                path.display()
            ));
        }
        verify_windows_private_path(path, "state file")?;
    }
    Ok(())
}

#[cfg(windows)]
fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let (parent, file_name) = require_parent_and_name(path)?;
    let created = if !parent.exists() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("create state dir {}: {e}", parent.display()))?;
        true
    } else {
        false
    };
    let dir_meta = std::fs::symlink_metadata(parent)
        .map_err(|e| format!("stat state dir {}: {e}", parent.display()))?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return Err(format!(
            "state dir {} must be a real directory (not a symlink)",
            parent.display()
        ));
    }
    if created {
        apply_windows_new_dir_acl(parent)?;
    } else {
        verify_windows_private_path(parent, "state dir")?;
    }
    reject_symlink_target(path)?;
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if !meta.is_file() {
            return Err(format!(
                "state path {} must be a regular file",
                path.display()
            ));
        }
        verify_windows_private_path(path, "state file")?;
    }

    let mut last_err = None;
    let (tmp, mut file) = {
        let mut opened = None;
        for attempt in 0..16 {
            let candidate = unique_temp_path(parent, &file_name, attempt);
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&candidate)
            {
                Ok(f) => {
                    opened = Some((candidate, f));
                    break;
                }
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                    last_err = Some(err);
                }
                Err(err) => {
                    return Err(format!("open temp state {}: {err}", candidate.display()));
                }
            }
        }
        opened.ok_or_else(|| {
            format!(
                "failed to create unique temp state file in {}: {:?}",
                parent.display(),
                last_err
            )
        })?
    };

    let write_res = (|| -> Result<(), String> {
        file.write_all(bytes)
            .map_err(|e| format!("write state {}: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("sync state {}: {e}", tmp.display()))?;
        Ok(())
    })();
    drop(file);
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = apply_windows_new_file_owner(&tmp) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("rename state {}: {err}", path.display()));
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn verify_existing_state_location(path: &Path) -> Result<(), String> {
    let (_parent, _file_name) = require_parent_and_name(path)?;
    reject_symlink_target(path)
}

#[cfg(not(any(unix, windows)))]
fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let (parent, file_name) = require_parent_and_name(path)?;
    reject_symlink_target(path)?;
    let tmp = unique_temp_path(parent, &file_name, 0);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .map_err(|e| format!("open state {}: {e}", tmp.display()))?;
    let write_res = (|| -> Result<(), String> {
        file.write_all(bytes)
            .map_err(|e| format!("write state {}: {e}", tmp.display()))?;
        file.sync_all()
            .map_err(|e| format!("sync state {}: {e}", tmp.display()))?;
        Ok(())
    })();
    drop(file);
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("rename state {}: {err}", path.display()));
    }
    Ok(())
}

pub fn clamp_poll_interval(secs: u64) -> Duration {
    Duration::from_secs(secs.clamp(1, 300))
}

pub fn next_backoff(current: Option<Duration>, min: Duration, max: Duration) -> Duration {
    current
        .map_or(min, |prev| prev.saturating_mul(2))
        .clamp(min, max.max(min))
}

fn generate_idempotency_key() -> String {
    use std::collections::hash_map::RandomState;
    use std::hash::BuildHasher;

    static KEY_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = KEY_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let hi = RandomState::new().hash_one((seq, nanos, std::process::id()));
    let lo = RandomState::new().hash_one((nanos, seq.wrapping_add(1), std::process::id()));
    format!("{hi:016x}{lo:016x}")
}

pub async fn register(
    client: &Client,
    base: &str,
    cfg: &AgentConfig,
) -> Result<RegisterResponse, String> {
    register_with_idempotency(client, base, cfg, None).await
}

async fn register_with_idempotency(
    client: &Client,
    base: &str,
    cfg: &AgentConfig,
    idempotency_key: Option<String>,
) -> Result<RegisterResponse, String> {
    let req = RegisterRequest {
        agent_id: cfg.agent_id.clone(),
        cluster_id: cfg.cluster_id.clone(),
        cloud_provider: cfg.cloud_provider.clone(),
        region: cfg.region.clone(),
        version: cfg.version.clone(),
        idempotency_key,
    };
    let url = format!("{}/byoc-api/v1/agents/register", base.trim_end_matches('/'));
    let mut res: RegisterResponse =
        post_json(client, &url, &cfg.bootstrap_token, &req, "register").await?;
    res.poll_interval_secs = clamp_poll_interval(res.poll_interval_secs).as_secs();
    Ok(res)
}

fn try_resume_from_state(cfg: &AgentConfig) -> Result<Option<RunnerState>, String> {
    let Some(ref path) = cfg.state_path else {
        return Ok(None);
    };
    verify_existing_state_location(path)?;
    if !path.exists() {
        return Ok(None);
    }
    let expected = StateIdentity::from_config(cfg);
    let data = std::fs::read(path).map_err(|e| format!("read state {}: {e}", path.display()))?;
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
    let Some(agent_token) = persisted.agent_token.filter(|t| !t.trim().is_empty()) else {
        return Ok(None);
    };
    let poll_interval_secs = persisted.poll_interval_secs.unwrap_or(15);
    let mut state = RunnerState::new(agent_token, poll_interval_secs);
    state.pending_result = persisted.pending_result;
    state.completed_order = persisted.completed_order;
    state.completed_commands = persisted.completed_commands;
    state.state_path = Some(path.clone());
    state.identity = Some(expected);
    Ok(Some(state))
}

pub async fn ensure_registered(
    client: &Client,
    base: &str,
    cfg: &AgentConfig,
    idempotency_key: Option<&str>,
) -> Result<RunnerState, String> {
    if let Some(state) = try_resume_from_state(cfg)? {
        return Ok(state);
    }
    let reg =
        register_with_idempotency(client, base, cfg, idempotency_key.map(str::to_string)).await?;
    let identity = cfg
        .state_path
        .as_ref()
        .map(|_| StateIdentity::from_config(cfg));
    let state = RunnerState::with_state_path(
        reg.agent_token,
        reg.poll_interval_secs,
        cfg.state_path.clone(),
        identity,
    )?;
    state.persist()?;
    Ok(state)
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
    let resp = match heartbeat(client, base, &state.agent_token, &hb).await {
        Ok(resp) => resp,
        Err(err) if err == "heartbeat returned 401" => {
            return Err("fatal unauthorized: heartbeat returned 401".to_string());
        }
        Err(err) => return Err(err),
    };
    let Some(cmd) = state.apply_heartbeat(resp) else {
        return Ok(());
    };
    if !validate_command_id(&cmd.command_id) {
        warn!("dropping command with invalid command_id");
        return Ok(());
    }
    ack_command(client, base, &state.agent_token, &cmd.command_id).await;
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
    let mut state = if let Some(resumed) = try_resume_from_state(&cfg)? {
        info!(
            poll_interval_secs = resumed.poll_interval.as_secs(),
            "resumed agent from persisted state"
        );
        resumed
    } else {
        let idempotency_key = generate_idempotency_key();
        let mut reg_backoff = None;
        loop {
            match ensure_registered(&client, base, &cfg, Some(&idempotency_key)).await {
                Ok(registered) => {
                    info!(
                        poll_interval_secs = registered.poll_interval.as_secs(),
                        "agent registered"
                    );
                    break registered;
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
        }
    };
    while !*shutdown_rx.borrow() {
        let wait = match run_once(&client, base, &cfg, &mut state, &executor).await {
            Ok(()) => {
                state.backoff = None;
                state.poll_interval
            }
            Err(err) if err.starts_with("fatal unauthorized:") => {
                warn!(error = %err, "post-enrollment heartbeat rejected as unauthorized; terminating");
                return Err(err);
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

async fn ack_command(client: &Client, base: &str, tok: &str, cmd_id: &str) {
    let url = format!(
        "{}/byoc-api/v1/commands/{cmd_id}/ack",
        base.trim_end_matches('/')
    );
    if let Err(err) = post_status(client, &url, tok, &json!({}), "ack").await {
        warn!(command_id = %cmd_id, error = %err, "failed to acknowledge command");
    }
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
