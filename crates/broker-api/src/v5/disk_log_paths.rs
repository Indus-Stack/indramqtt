//! Tenant-isolated `disk_log` path resolution, ownership claims, and legacy migration.

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;

/// Maximum number of distinct `disk_log` path claims held in memory.
pub const MAX_DISK_LOG_CLAIMS: usize = 10_000;

const RESERVED_NAMES: &[&str] = &[
    "state.toml",
    "config-history.json",
    "certs",
    "offline_queues",
];

/// Percent-encode every byte outside `[a-z0-9_-]` using lowercase hex `%xx`.
///
/// Uppercase ASCII letters are encoded so case-insensitive filesystems
/// cannot collide on distinct `(tenant, connector_id)` pairs.
pub(crate) fn encode_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for &b in raw.as_bytes() {
        if matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{b:02x}");
        }
    }
    out
}

/// Managed root directory for a `disk_log` connector:
/// `<data_dir>/connectors/<encoded-tenant>/<encoded-connector-id>/`.
pub(crate) fn managed_connector_root(data_dir: &Path, tenant: &str, connector_id: &str) -> PathBuf {
    let canonical_tenant = broker_config::canonical_rule_tenant(tenant);
    data_dir
        .join("connectors")
        .join(encode_segment(&canonical_tenant))
        .join(encode_segment(connector_id))
}

pub(super) fn is_reserved_name(name: &str) -> bool {
    RESERVED_NAMES
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

pub(super) fn check_reserved_filepath(
    filepath: &str,
    prefix: &str,
    extension: &str,
    action_id: &str,
) -> Result<(), String> {
    let active_name = format!("{prefix}.{extension}");
    if is_reserved_name(&active_name)
        || Path::new(filepath).components().any(|part| {
            matches!(part, Component::Normal(seg) if is_reserved_name(&seg.to_string_lossy()))
        })
    {
        return Err(format!(
            "action {action_id:?} field `connector.filepath` uses a reserved broker name: {filepath:?}"
        ));
    }
    Ok(())
}

pub(super) fn is_symlink_or_reparse_meta(meta: &std::fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

/// True when `path` itself is a symlink or reparse point.
pub(crate) fn is_symlink_or_reparse(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|meta| is_symlink_or_reparse_meta(&meta))
}

/// True when `data_dir` or any component from `data_dir` down to `target`
/// (or any ancestor if `target` is outside `data_dir`) is a symlink/reparse point.
pub(crate) fn path_has_symlink_from_root(data_dir: &Path, target: &Path) -> bool {
    if is_symlink_or_reparse(data_dir) {
        return true;
    }
    if let Ok(rel) = target.strip_prefix(data_dir) {
        let mut cur = data_dir.to_path_buf();
        for comp in rel.components() {
            if let Component::Normal(part) = comp {
                cur.push(part);
                if is_symlink_or_reparse(&cur) {
                    return true;
                }
            }
        }
        return false;
    }
    let mut cur = target;
    loop {
        if is_symlink_or_reparse(cur) {
            return true;
        }
        match cur.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => cur = parent,
            _ => break,
        }
    }
    false
}

pub(super) fn has_unsafe_path_syntax(raw: &str) -> bool {
    if raw.contains('\0') || raw.contains('\\') {
        return true;
    }
    let bytes = raw.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return true;
    }
    false
}

/// Parse a strictly relative path inside a managed connector root.
/// Rejects empty, `"."`, `".."`, absolute paths, drive/UNC prefixes,
/// backslashes, NUL bytes, and reserved names.
fn parse_strict_relative_subpath(raw: &str, field: &str) -> Result<PathBuf, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || has_unsafe_path_syntax(raw) {
        return Err(format!(
            "field `{field}` must be a relative path inside the managed connector directory"
        ));
    }
    let path = Path::new(trimmed);
    if path.is_absolute() {
        return Err(format!(
            "field `{field}` must be a relative path inside the managed connector directory"
        ));
    }
    let mut clean = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Normal(part) => {
                let s = part.to_string_lossy();
                if is_reserved_name(&s) {
                    return Err(format!("field `{field}` uses reserved broker name {s:?}"));
                }
                clean.push(part);
            }
            Component::CurDir
            | Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_) => {
                return Err(format!(
                    "field `{field}` must not contain `.`, `..`, root, or drive prefixes"
                ));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(format!("field `{field}` must not be empty or `.`"));
    }
    Ok(clean)
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedDiskLogTarget {
    pub directory: PathBuf,
    pub filename_prefix: String,
    pub filename_extension: String,
    pub active_file: PathBuf,
}

/// Resolve and validate a `disk_log` connector's target directory and file
/// under `<data_dir>/connectors/<encoded-tenant>/<encoded-connector-id>/`.
pub(crate) fn resolve_disk_log_target(
    data_dir: &Path,
    tenant: &str,
    connector_id: &str,
    body: &serde_json::Value,
) -> Result<ResolvedDiskLogTarget, String> {
    let managed_root = managed_connector_root(data_dir, tenant, connector_id);

    let mut prefix = body
        .get("filename_prefix")
        .or_else(|| body.get("prefix"))
        .and_then(|v| v.as_str())
        .unwrap_or("indra")
        .to_string();
    let mut extension = body
        .get("filename_extension")
        .or_else(|| body.get("extension"))
        .and_then(|v| v.as_str())
        .unwrap_or("log")
        .to_string();

    if !broker_connectors::disk_log::is_valid_filename_prefix(&prefix) {
        return Err(format!(
            "field `filename_prefix` must match [A-Za-z0-9_-]{{1,64}}: {prefix:?}"
        ));
    }
    if !broker_connectors::disk_log::is_valid_filename_extension(&extension) {
        return Err(format!(
            "field `filename_extension` must match [A-Za-z0-9_-]{{1,16}}: {extension:?}"
        ));
    }

    let mut target_dir = managed_root.clone();
    let mut legacy_dir = data_dir.to_path_buf();

    if let Some((key, given)) = ["directory", "dir", "path"]
        .into_iter()
        .find_map(|k| body.get(k).and_then(|v| v.as_str()).map(|v| (k, v)))
    {
        if !given.is_empty() {
            let rel = parse_strict_relative_subpath(given, key)?;
            target_dir = managed_root.join(&rel);
            legacy_dir = data_dir.join(rel);
        }
    }

    if let Some((key, given)) = ["filepath", "file"]
        .into_iter()
        .find_map(|k| body.get(k).and_then(|v| v.as_str()).map(|v| (k, v)))
    {
        let rel = parse_strict_relative_subpath(given, key)?;
        let file_name = rel
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| format!("field `{key}` must name a file"))?;
        let (p, e) = match file_name.rsplit_once('.') {
            Some((p, e)) => (p.to_string(), e.to_string()),
            None => (file_name.to_string(), "log".to_string()),
        };
        if !broker_connectors::disk_log::is_valid_filename_prefix(&p) {
            return Err(format!(
                "field `{key}` filename prefix must match [A-Za-z0-9_-]{{1,64}}: {p:?}"
            ));
        }
        if !broker_connectors::disk_log::is_valid_filename_extension(&e) {
            return Err(format!(
                "field `{key}` filename extension must match [A-Za-z0-9_-]{{1,16}}: {e:?}"
            ));
        }
        prefix = p;
        extension = e;
        if let Some(parent) = rel.parent().filter(|p| !p.as_os_str().is_empty()) {
            target_dir = target_dir.join(parent);
            legacy_dir = legacy_dir.join(parent);
        }
    }

    let active_name = format!("{prefix}.{extension}");
    if is_reserved_name(&active_name) {
        return Err(format!(
            "disk_log active file {active_name:?} uses a reserved broker name"
        ));
    }
    let active_file = target_dir.join(&active_name);
    let legacy_file = legacy_dir.join(&active_name);
    if path_has_symlink_from_root(data_dir, &active_file)
        || path_has_symlink_from_root(data_dir, &legacy_file)
    {
        return Err(format!(
            "disk_log directory/path {active_file:?} traverses a symlink or reparse point"
        ));
    }

    Ok(ResolvedDiskLogTarget {
        directory: target_dir,
        filename_prefix: prefix,
        filename_extension: extension,
        active_file,
    })
}

/// Validate `disk_log` fields for `missing_connector_field`.
/// Returns `Some(field_name)` when required or invalid, `None` when valid.
pub(crate) fn validate_disk_log_fields(
    body: &serde_json::Value,
    data_dir: &Path,
    tenant: &str,
    connector_id: &str,
) -> Option<&'static str> {
    if let Some((key, given)) = ["directory", "dir", "path"]
        .into_iter()
        .find_map(|k| body.get(k).and_then(|v| v.as_str()).map(|v| (k, v)))
    {
        if !given.is_empty() && parse_strict_relative_subpath(given, key).is_err() {
            return Some(if key == "dir" { "directory" } else { key });
        }
    }
    if let Some(prefix) = body
        .get("filename_prefix")
        .or_else(|| body.get("prefix"))
        .and_then(|v| v.as_str())
    {
        if !broker_connectors::disk_log::is_valid_filename_prefix(prefix) {
            return Some("filename_prefix");
        }
    }
    if let Some(ext) = body
        .get("filename_extension")
        .or_else(|| body.get("extension"))
        .and_then(|v| v.as_str())
    {
        if !broker_connectors::disk_log::is_valid_filename_extension(ext) {
            return Some("filename_extension");
        }
    }

    let has_filepath = body
        .get("filepath")
        .or_else(|| body.get("file"))
        .and_then(|v| v.as_str())
        .is_some();
    if has_filepath {
        let missing_size = body
            .get("max_file_size")
            .and_then(|v| v.as_str())
            .is_none_or(|s| s.trim().is_empty());
        if missing_size {
            return Some("max_file_size");
        }
        let valid_num = body
            .get("max_file_number")
            .and_then(|v| v.as_u64())
            .is_some_and(|n| n > 0);
        if !valid_num {
            return Some("max_file_number");
        }
    }

    if resolve_disk_log_target(data_dir, tenant, connector_id, body).is_err() {
        return Some(if has_filepath {
            "filepath"
        } else {
            "directory"
        });
    }
    None
}

/// Normalize a target path into a canonical claim key by canonicalizing the
/// deepest existing ancestor directory and appending normalized remaining
/// relative components, ASCII case-folded.
pub(crate) fn normalize_claim_key(path: &Path) -> Result<String, String> {
    let mut existing = path;
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if std::fs::symlink_metadata(existing).is_ok() {
            break;
        }
        match (existing.file_name(), existing.parent()) {
            (Some(name), Some(parent)) if !parent.as_os_str().is_empty() => {
                tail.push(name.to_os_string());
                existing = parent;
            }
            _ => {
                return Err(format!(
                    "cannot resolve ancestor directory for {}",
                    path.display()
                ));
            }
        }
    }
    let mut canonical = std::fs::canonicalize(existing)
        .map_err(|e| format!("cannot canonicalize ancestor {}: {e}", existing.display()))?;
    for part in tail.into_iter().rev() {
        canonical.push(part);
    }
    Ok(canonical.to_string_lossy().to_ascii_lowercase())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskLogClaimOwner {
    pub tenant: String,
    pub connector_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskLogClaimError {
    Collision {
        key: String,
        existing_tenant: String,
        existing_connector_id: String,
    },
    RegistryFull {
        max: usize,
    },
    InvalidPath(String),
}

impl std::fmt::Display for DiskLogClaimError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Collision {
                key,
                existing_tenant,
                existing_connector_id,
            } => write!(
                f,
                "disk_log path {key:?} is already claimed by connector {existing_connector_id:?} in tenant {existing_tenant:?}"
            ),
            Self::RegistryFull { max } => {
                write!(f, "disk_log path claims registry is full (limit {max})")
            }
            Self::InvalidPath(msg) => write!(f, "{msg}"),
        }
    }
}

/// Bounded in-memory registry of active `disk_log` path ownership claims.
#[derive(Debug, Default)]
pub struct DiskLogPathClaims {
    inner: Mutex<HashMap<String, DiskLogClaimOwner>>,
}

impl DiskLogPathClaims {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    /// Claim `path` for `(tenant, connector_id)`. Idempotent for the same owner.
    pub fn claim(
        &self,
        tenant: &str,
        connector_id: &str,
        path: &Path,
    ) -> Result<String, DiskLogClaimError> {
        self.claim_tracked(tenant, connector_id, path)
            .map(|(key, _)| key)
    }

    /// Claim `path` for `(tenant, connector_id)` and report whether the claim
    /// was newly inserted (`true`) or already owned by this caller (`false`).
    pub(crate) fn claim_tracked(
        &self,
        tenant: &str,
        connector_id: &str,
        path: &Path,
    ) -> Result<(String, bool), DiskLogClaimError> {
        let key = normalize_claim_key(path).map_err(DiskLogClaimError::InvalidPath)?;
        let tenant_canon = broker_config::canonical_rule_tenant(tenant);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get(&key) {
            if existing.tenant == tenant_canon && existing.connector_id == connector_id {
                return Ok((key, false));
            }
            return Err(DiskLogClaimError::Collision {
                key,
                existing_tenant: existing.tenant.clone(),
                existing_connector_id: existing.connector_id.clone(),
            });
        }
        if guard.len() >= MAX_DISK_LOG_CLAIMS {
            return Err(DiskLogClaimError::RegistryFull {
                max: MAX_DISK_LOG_CLAIMS,
            });
        }
        guard.insert(
            key.clone(),
            DiskLogClaimOwner {
                tenant: tenant_canon,
                connector_id: connector_id.to_string(),
            },
        );
        Ok((key, true))
    }

    /// Check whether `path` could be claimed by `(tenant, connector_id)` without
    /// mutating the registry. Used by probe/test-connection paths.
    pub fn check_probe(
        &self,
        tenant: &str,
        connector_id: &str,
        path: &Path,
    ) -> Result<(), DiskLogClaimError> {
        let key = normalize_claim_key(path).map_err(DiskLogClaimError::InvalidPath)?;
        let tenant_canon = broker_config::canonical_rule_tenant(tenant);
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get(&key) {
            if existing.tenant == tenant_canon && existing.connector_id == connector_id {
                return Ok(());
            }
            return Err(DiskLogClaimError::Collision {
                key,
                existing_tenant: existing.tenant.clone(),
                existing_connector_id: existing.connector_id.clone(),
            });
        }
        if guard.len() >= MAX_DISK_LOG_CLAIMS {
            return Err(DiskLogClaimError::RegistryFull {
                max: MAX_DISK_LOG_CLAIMS,
            });
        }
        Ok(())
    }

    /// Release all claims held by `(tenant, connector_id)`.
    pub fn release_owner(&self, tenant: &str, connector_id: &str) {
        let tenant_canon = broker_config::canonical_rule_tenant(tenant);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|_, owner| {
            !(owner.tenant == tenant_canon && owner.connector_id == connector_id)
        });
    }

    /// Release all claims held by `(tenant, connector_id)` except `keep_key`.
    pub fn release_owner_except(&self, tenant: &str, connector_id: &str, keep_key: &str) {
        let tenant_canon = broker_config::canonical_rule_tenant(tenant);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|k, owner| {
            !(owner.tenant == tenant_canon && owner.connector_id == connector_id && k != keep_key)
        });
    }

    /// Release a specific claim key if still held by `(tenant, connector_id)`.
    pub fn release_key(&self, key: &str, tenant: &str, connector_id: &str) {
        let tenant_canon = broker_config::canonical_rule_tenant(tenant);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(owner) = guard.get(key) {
            if owner.tenant == tenant_canon && owner.connector_id == connector_id {
                guard.remove(key);
            }
        }
    }
}

/// Resolve and claim a `disk_log` connector path during create/update.
/// Returns `Ok(Some(claim_key))` for `disk_log`, `Ok(None)` for other kinds.
pub(crate) fn claim_disk_log_for_write(
    claims: &DiskLogPathClaims,
    data_dir: &Path,
    tenant: &str,
    connector_id: &str,
    conn_type: &str,
    body: &mut serde_json::Value,
) -> Result<Option<String>, Box<axum::response::Response>> {
    claim_disk_log_for_write_tracked(claims, data_dir, tenant, connector_id, conn_type, body)
        .map(|opt| opt.map(|(key, _)| key))
}

pub(crate) fn claim_disk_log_for_write_tracked(
    claims: &DiskLogPathClaims,
    data_dir: &Path,
    tenant: &str,
    connector_id: &str,
    conn_type: &str,
    body: &mut serde_json::Value,
) -> Result<Option<(String, bool)>, Box<axum::response::Response>> {
    if !is_disk_log_kind(conn_type) {
        return Ok(None);
    }
    let resolved =
        resolve_disk_log_target(data_dir, tenant, connector_id, body).map_err(|msg| {
            Box::new(axum::response::IntoResponse::into_response(
                crate::errors::ApiError::BadRequest(msg),
            ))
        })?;
    let claimed = claims
        .claim_tracked(tenant, connector_id, &resolved.active_file)
        .map_err(|err| Box::new(super::connectors::disk_log_claim_error_response(err)))?;
    if let Some(obj) = body.as_object_mut() {
        obj.insert(
            "disk_log_layout".to_string(),
            serde_json::Value::String("managed".to_string()),
        );
    }
    Ok(Some(claimed))
}

/// Validate and check claims for `disk_log` on the probe endpoint.
pub(crate) fn probe_disk_log_connector(
    claims: &DiskLogPathClaims,
    data_dir: &Path,
    kind: &str,
    body: &serde_json::Value,
) -> Option<axum::response::Response> {
    if !is_disk_log_kind(kind) {
        return None;
    }
    let connector_id = body
        .get("id")
        .or_else(|| body.get("name"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("__probe__");
    let tenant = body
        .get("namespace")
        .or_else(|| body.get("tenant"))
        .and_then(|v| v.as_str())
        .unwrap_or("default");
    let resolved = match resolve_disk_log_target(data_dir, tenant, connector_id, body) {
        Ok(r) => r,
        Err(msg) => {
            return Some(axum::response::IntoResponse::into_response((
                axum::http::StatusCode::BAD_REQUEST,
                axum::Json(serde_json::json!({
                    "code": "TEST_FAILED",
                    "message": msg,
                })),
            )));
        }
    };
    if let Err(err) = claims.check_probe(tenant, connector_id, &resolved.active_file) {
        return Some(axum::response::IntoResponse::into_response((
            axum::http::StatusCode::BAD_REQUEST,
            axum::Json(serde_json::json!({
                "code": "TEST_FAILED",
                "message": err.to_string(),
            })),
        )));
    }
    None
}

pub(crate) fn claim_for_write(
    state: &crate::ApiState,
    tenant: &str,
    connector_id: &str,
    conn_type: &str,
    body: &mut serde_json::Value,
) -> Result<(), Box<axum::response::Response>> {
    if let Err(resp) = claim_disk_log_for_write(
        &state.connectors.disk_log_claims,
        &state.connectors.data_dir(),
        tenant,
        connector_id,
        conn_type,
        body,
    ) {
        state.engine.connectors().abort_stage();
        return Err(resp);
    }
    Ok(())
}

/// Releases a newly acquired `disk_log` claim on drop unless committed.
pub(crate) struct NewDiskLogClaimGuard<'a> {
    claims: &'a DiskLogPathClaims,
    tenant: String,
    connector_id: String,
    key: Option<String>,
}

impl<'a> NewDiskLogClaimGuard<'a> {
    pub(crate) fn noop(claims: &'a DiskLogPathClaims) -> Self {
        Self {
            claims,
            tenant: String::new(),
            connector_id: String::new(),
            key: None,
        }
    }

    pub(crate) fn commit(mut self) {
        if let Some(keep_key) = self.key.take() {
            self.claims
                .release_owner_except(&self.tenant, &self.connector_id, &keep_key);
        }
    }
}

impl Drop for NewDiskLogClaimGuard<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.claims
                .release_key(&key, &self.tenant, &self.connector_id);
        }
    }
}

pub(crate) fn claim_for_update<'a>(
    state: &'a crate::ApiState,
    tenant: &str,
    connector_id: &str,
    conn_type: &str,
    body: &mut serde_json::Value,
) -> Result<NewDiskLogClaimGuard<'a>, Box<axum::response::Response>> {
    let claimed = match claim_disk_log_for_write_tracked(
        &state.connectors.disk_log_claims,
        &state.connectors.data_dir(),
        tenant,
        connector_id,
        conn_type,
        body,
    ) {
        Ok(claimed) => claimed,
        Err(resp) => {
            state.engine.connectors().abort_stage();
            return Err(resp);
        }
    };
    let key = claimed.and_then(|(k, newly_acquired)| newly_acquired.then_some(k));
    Ok(NewDiskLogClaimGuard {
        claims: &state.connectors.disk_log_claims,
        tenant: tenant.to_string(),
        connector_id: connector_id.to_string(),
        key,
    })
}

pub(crate) fn release_claim(state: &crate::ApiState, tenant: &str, connector_id: &str) {
    state
        .connectors
        .disk_log_claims
        .release_owner(tenant, connector_id);
}

pub(crate) fn probe_disk_log(
    state: &crate::ApiState,
    kind: &str,
    body: &serde_json::Value,
) -> Option<axum::response::Response> {
    probe_disk_log_connector(
        &state.connectors.disk_log_claims,
        &state.connectors.data_dir(),
        kind,
        body,
    )
}

pub(crate) fn is_disk_log_kind(kind: &str) -> bool {
    matches!(
        kind.trim().to_ascii_lowercase().as_str(),
        "disk_log" | "disk" | "disklog"
    )
}

pub(crate) fn managed_root_for_action(
    data_dir: &Path,
    record_tenant: &str,
    connector_name: &str,
    connector_doc: &serde_json::Value,
) -> PathBuf {
    let tenant = if record_tenant.trim().is_empty() {
        connector_doc
            .get("namespace")
            .or_else(|| connector_doc.get("tenant"))
            .and_then(|v| v.as_str())
            .unwrap_or("default")
    } else {
        record_tenant
    };
    let connector_id = connector_doc
        .get("id")
        .or_else(|| connector_doc.get("name"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(connector_name);
    managed_connector_root(data_dir, tenant, connector_id)
}
