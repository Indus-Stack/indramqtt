//! Small JSON state files in the broker data directory.
//!
//! Stores that keep a security policy (gateway authentication, schema
//! validation) save it here, so that a restart does not lose it
//! (PR #124 review, finding 3). A write goes to a temporary file, is
//! synced, and then replaces the old file, so a crash leaves either the
//! old or the new content.

use std::io::Write;
use std::path::Path;

/// Write `value` to `path` and replace the old file in one step.
pub fn write_json_atomic(path: &Path, value: &serde_json::Value) -> Result<(), String> {
    let text = serde_json::to_vec_pretty(value)
        .map_err(|e| format!("cannot encode {}: {e}", path.display()))?;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)
            .map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    }
    let tmp = path.with_extension("json.tmp");
    let mut file =
        std::fs::File::create(&tmp).map_err(|e| format!("cannot write {}: {e}", tmp.display()))?;
    file.write_all(&text)
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("cannot write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("cannot replace {}: {e}", path.display()))
}

/// Read the JSON document at `path`. A missing file is `Ok(None)`; a file
/// that cannot be read or parsed is an error, so that the caller can
/// fail closed.
pub fn read_json(path: &Path) -> Result<Option<serde_json::Value>, String> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| format!("cannot parse {}: {e}", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("cannot read {}: {e}", path.display())),
    }
}
