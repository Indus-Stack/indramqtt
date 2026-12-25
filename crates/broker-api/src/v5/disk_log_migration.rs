//! Explicit legacy `disk_log` connector migration and quarantine on boot.

use super::disk_log_paths::{
    encode_segment, has_unsafe_path_syntax, is_disk_log_kind, is_reserved_name,
    is_symlink_or_reparse_meta, managed_connector_root, normalize_claim_key,
    path_has_symlink_from_root, resolve_disk_log_target, DiskLogPathClaims,
};
use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Component, Path, PathBuf};

#[derive(Debug)]
struct LegacySourceSpec {
    dir: PathBuf,
    prefix: String,
    extension: String,
    active_file: PathBuf,
    raw_label: String,
}

fn extract_legacy_source(data_dir: &Path, body: &serde_json::Value) -> LegacySourceSpec {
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

    let raw_dir = ["directory", "dir", "path"]
        .into_iter()
        .find_map(|k| body.get(k).and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let raw_fp = ["filepath", "file"]
        .into_iter()
        .find_map(|k| body.get(k).and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let raw_label = raw_fp.or(raw_dir).unwrap_or("disk_logs").to_string();

    let mut dir = match raw_dir {
        Some(d) => {
            let p = Path::new(d);
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                data_dir.join(p)
            }
        }
        None => data_dir.join("disk_logs"),
    };

    if let Some(fp) = raw_fp {
        let p = Path::new(fp);
        let full = if p.is_absolute() {
            p.to_path_buf()
        } else {
            data_dir.join(p)
        };
        if let Some(parent) = full.parent().filter(|par| !par.as_os_str().is_empty()) {
            dir = parent.to_path_buf();
        }
        if let Some(name) = full.file_name().and_then(|n| n.to_str()) {
            if let Some((p_part, e_part)) = name.rsplit_once('.') {
                prefix = p_part.to_string();
                extension = e_part.to_string();
            } else {
                prefix = name.to_string();
                extension = "log".to_string();
            }
        }
    }

    let active_file = dir.join(format!("{prefix}.{extension}"));
    LegacySourceSpec {
        dir,
        prefix,
        extension,
        active_file,
        raw_label,
    }
}

fn is_backup_file_name(prefix: &str, ext: &str, name: &str) -> bool {
    let stem = format!("{prefix}.{ext}.");
    let Some(rest) = name.strip_prefix(&stem) else {
        return false;
    };
    let rest = rest.strip_suffix(".gz").unwrap_or(rest);
    rest.parse::<u64>().is_ok()
}

fn atomic_copy_verified(src: &Path, dest: &Path) -> Result<(), String> {
    let src_meta = std::fs::symlink_metadata(src)
        .map_err(|e| format!("stat source {}: {e}", src.display()))?;
    if is_symlink_or_reparse_meta(&src_meta) || !src_meta.is_file() {
        return Err(format!(
            "source {} is a symlink, reparse point, or not a regular file",
            src.display()
        ));
    }
    let bytes = std::fs::read(src).map_err(|e| format!("read source {}: {e}", src.display()))?;
    let expected_len = bytes.len() as u64;
    if expected_len != src_meta.len() {
        return Err(format!("size mismatch reading source {}", src.display()));
    }
    let parent = dest
        .parent()
        .ok_or_else(|| format!("destination {} has no parent", dest.display()))?;
    std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;

    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let file_name = dest
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("disk_log");
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{nonce}", std::process::id()));

    let write_res = (|| -> Result<(), String> {
        let mut tmp = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .map_err(|e| format!("create temp {}: {e}", tmp_path.display()))?;
        tmp.write_all(&bytes)
            .map_err(|e| format!("write temp {}: {e}", tmp_path.display()))?;
        tmp.sync_all()
            .map_err(|e| format!("sync temp {}: {e}", tmp_path.display()))?;
        drop(tmp);
        let tmp_meta = std::fs::metadata(&tmp_path)
            .map_err(|e| format!("verify temp {}: {e}", tmp_path.display()))?;
        if tmp_meta.len() != expected_len {
            return Err(format!(
                "copied size mismatch for {}: expected {expected_len}, got {}",
                dest.display(),
                tmp_meta.len()
            ));
        }
        std::fs::rename(&tmp_path, dest)
            .map_err(|e| format!("rename {} -> {}: {e}", tmp_path.display(), dest.display()))?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_res
}

fn block_legacy_connector(params: &mut serde_json::Value, id: &str, reason: &str) {
    tracing::error!(connector = %id, reason = %reason, "disk_log legacy migration blocked");
    if let Some(obj) = params.as_object_mut() {
        obj.insert("enable".to_string(), serde_json::Value::Bool(false));
        obj.insert(
            "last_error".to_string(),
            serde_json::Value::String(format!("migration_blocked: {reason}")),
        );
    }
}

fn is_already_managed_record(
    data_dir: &Path,
    tenant: &str,
    connector_id: &str,
    params: &serde_json::Value,
) -> bool {
    if params.get("disk_log_layout").and_then(|v| v.as_str()) == Some("managed") {
        return true;
    }
    let managed_root = managed_connector_root(data_dir, tenant, connector_id);
    if let Some(dir_str) = ["directory", "dir", "path"]
        .into_iter()
        .find_map(|k| params.get(k).and_then(|v| v.as_str()))
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let p = Path::new(dir_str);
        if p.is_absolute() && p.starts_with(&managed_root) {
            return true;
        }
    }
    false
}

fn validate_legacy_path_safety(
    data_dir: &Path,
    tenant: &str,
    connector_id: &str,
    spec: &LegacySourceSpec,
) -> Result<(), String> {
    if has_unsafe_path_syntax(&spec.raw_label) {
        return Err("legacy path uses unsafe syntax or drive/UNC prefix".to_string());
    }
    if path_has_symlink_from_root(data_dir, &spec.active_file) {
        return Err("legacy path contains a symlink or reparse point".to_string());
    }
    let canon_data = std::fs::canonicalize(data_dir)
        .map_err(|e| format!("cannot canonicalize data_dir: {e}"))?;
    let key_active = normalize_claim_key(&spec.active_file)?;
    let data_prefix = canon_data.to_string_lossy().to_ascii_lowercase();
    if !key_active.starts_with(&data_prefix) {
        return Err("legacy path is outside data directory".to_string());
    }
    let key_dir = normalize_claim_key(&spec.dir)?;
    if key_dir == data_prefix {
        return Err("legacy path targets data root".to_string());
    }
    let rel_from_data = spec
        .active_file
        .strip_prefix(data_dir)
        .or_else(|_| Path::new(&key_active).strip_prefix(Path::new(&data_prefix)))
        .map_err(|_| "legacy path is outside data directory".to_string())?;
    let mut comps = rel_from_data.components();
    if let Some(Component::Normal(first)) = comps.next() {
        let first_s = first.to_string_lossy();
        if is_reserved_name(&first_s) {
            return Err(format!(
                "legacy path targets reserved broker entry {first_s:?}"
            ));
        }
        if first_s.eq_ignore_ascii_case("connectors") {
            let expected_tenant = encode_segment(&broker_config::canonical_rule_tenant(tenant));
            let expected_id = encode_segment(connector_id);
            let second = comps
                .next()
                .map(|c| c.as_os_str().to_string_lossy().into_owned());
            let third = comps
                .next()
                .map(|c| c.as_os_str().to_string_lossy().into_owned());
            if second.as_deref() != Some(expected_tenant.as_str()) {
                return Err("legacy path targets another tenant directory".to_string());
            }
            if third.as_deref() != Some(expected_id.as_str()) {
                return Err("legacy path targets another connector directory".to_string());
            }
        } else if !first_s.eq_ignore_ascii_case("disk_logs") {
            return Err(format!(
                "legacy path {rel_from_data:?} is outside disk_logs"
            ));
        }
    } else {
        return Err("legacy path targets data root".to_string());
    }

    for comp in rel_from_data.components() {
        if let Component::Normal(part) = comp {
            let s = part.to_string_lossy();
            if is_reserved_name(&s) {
                return Err(format!("legacy path targets reserved broker name {s:?}"));
            }
        }
    }

    if spec.dir.exists() {
        let entries = std::fs::read_dir(&spec.dir)
            .map_err(|e| format!("cannot read legacy dir {}: {e}", spec.dir.display()))?;
        for entry in entries {
            let entry = entry.map_err(|e| format!("read_dir entry failed: {e}"))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if is_backup_file_name(&spec.prefix, &spec.extension, &name) {
                let path = entry.path();
                let meta = std::fs::symlink_metadata(&path)
                    .map_err(|e| format!("stat backup {}: {e}", path.display()))?;
                if is_symlink_or_reparse_meta(&meta) || !meta.is_file() {
                    return Err(format!(
                        "legacy backup {} is a symlink, reparse point, or non-regular file",
                        path.display()
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Migrate legacy `disk_log` connectors during boot restore and claim all
/// managed `disk_log` paths in `claims`. Returns `true` if any connector
/// record was mutated (migrated or blocked) and should be persisted.
pub(crate) fn prepare_boot_disk_log_connectors(
    restored: &mut [(String, String, serde_json::Value, String)],
    data_dir: &Path,
    claims: &DiskLogPathClaims,
) -> bool {
    let mut dirty = false;

    let mut legacy_key_counts: HashMap<String, usize> = HashMap::new();
    let mut legacy_specs: HashMap<usize, LegacySourceSpec> = HashMap::new();
    for (idx, (id, conn_type, params, tenant)) in restored.iter().enumerate() {
        if !is_disk_log_kind(conn_type) {
            continue;
        }
        if is_already_managed_record(data_dir, tenant, id, params) {
            continue;
        }
        let spec = extract_legacy_source(data_dir, params);
        if let Ok(key) = normalize_claim_key(&spec.active_file) {
            *legacy_key_counts.entry(key).or_insert(0) += 1;
        }
        legacy_specs.insert(idx, spec);
    }

    for (idx, (id, conn_type, params, tenant)) in restored.iter_mut().enumerate() {
        if !is_disk_log_kind(conn_type) {
            continue;
        }
        if let Some(spec) = legacy_specs.get(&idx) {
            dirty = true;
            if let Ok(key) = normalize_claim_key(&spec.active_file) {
                if legacy_key_counts.get(&key).copied().unwrap_or(0) > 1 {
                    block_legacy_connector(
                        params,
                        id,
                        "legacy path is shared by multiple connectors",
                    );
                    continue;
                }
            }
            if let Err(reason) = validate_legacy_path_safety(data_dir, tenant, id, spec) {
                block_legacy_connector(params, id, &reason);
                continue;
            }
            let managed_root = managed_connector_root(data_dir, tenant, id);
            let dest_active = managed_root.join(format!("{}.{}", spec.prefix, spec.extension));
            let claim_key = match claims.claim(tenant, id, &dest_active) {
                Ok(key) => key,
                Err(err) => {
                    block_legacy_connector(params, id, &err.to_string());
                    continue;
                }
            };

            if spec.active_file.exists() && dest_active.exists() {
                let src_bytes = std::fs::read(&spec.active_file);
                let dst_bytes = std::fs::read(&dest_active);
                match (src_bytes, dst_bytes) {
                    (Ok(sb), Ok(db)) if !db.is_empty() && sb != db => {
                        claims.release_key(&claim_key, tenant, id);
                        block_legacy_connector(
                            params,
                            id,
                            "destination already exists and is non-empty with different contents",
                        );
                        continue;
                    }
                    (Err(e), _) | (_, Err(e)) => {
                        claims.release_key(&claim_key, tenant, id);
                        block_legacy_connector(params, id, &format!("read error: {e}"));
                        continue;
                    }
                    _ => {}
                }
            }

            let copy_res = (|| -> Result<(), String> {
                if spec.active_file.exists() {
                    atomic_copy_verified(&spec.active_file, &dest_active)?;
                }
                if spec.dir.exists() {
                    let entries = std::fs::read_dir(&spec.dir)
                        .map_err(|e| format!("read legacy dir: {e}"))?;
                    for entry in entries {
                        let entry = entry.map_err(|e| format!("read_dir entry: {e}"))?;
                        let name = entry.file_name().to_string_lossy().into_owned();
                        if is_backup_file_name(&spec.prefix, &spec.extension, &name) {
                            let dest_backup = managed_root.join(&name);
                            atomic_copy_verified(&entry.path(), &dest_backup)?;
                        }
                    }
                }
                Ok(())
            })();

            if let Err(reason) = copy_res {
                claims.release_key(&claim_key, tenant, id);
                block_legacy_connector(params, id, &reason);
                continue;
            }

            tracing::info!(
                connector = %id,
                old_path = %spec.dir.display(),
                new_path = %managed_root.display(),
                "migrated legacy disk_log connector to managed tenant directory"
            );
            if let Some(obj) = params.as_object_mut() {
                obj.remove("filepath");
                obj.remove("file");
                obj.remove("path");
                obj.remove("dir");
                obj.remove("last_error");
                obj.insert(
                    "directory".to_string(),
                    serde_json::Value::String(String::new()),
                );
                obj.insert(
                    "filename_prefix".to_string(),
                    serde_json::Value::String(spec.prefix.clone()),
                );
                obj.insert(
                    "filename_extension".to_string(),
                    serde_json::Value::String(spec.extension.clone()),
                );
                obj.insert(
                    "disk_log_layout".to_string(),
                    serde_json::Value::String("managed".to_string()),
                );
            }
            continue;
        }

        let enabled = params
            .get("enable")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        if !enabled {
            continue;
        }
        match resolve_disk_log_target(data_dir, tenant, id, params) {
            Ok(resolved) => {
                if let Err(err) = claims.claim(tenant, id, &resolved.active_file) {
                    tracing::error!(connector = %id, error = %err, "disk_log claim failed on boot");
                    if let Some(obj) = params.as_object_mut() {
                        obj.insert("enable".to_string(), serde_json::Value::Bool(false));
                        obj.insert(
                            "last_error".to_string(),
                            serde_json::Value::String(err.to_string()),
                        );
                    }
                    dirty = true;
                }
            }
            Err(err) => {
                tracing::error!(connector = %id, error = %err, "disk_log path validation failed on boot");
                if let Some(obj) = params.as_object_mut() {
                    obj.insert("enable".to_string(), serde_json::Value::Bool(false));
                    obj.insert("last_error".to_string(), serde_json::Value::String(err));
                }
                dirty = true;
            }
        }
    }

    dirty
}
