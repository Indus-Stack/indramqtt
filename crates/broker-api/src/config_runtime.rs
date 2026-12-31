//! Runtime configuration surface (M1-05): validate-whole, diff-first reload
//! with rollback, version history with restore, `explain`, and secret
//! redaction.
//!
//! Reload semantics: the candidate snapshot is validated whole first (every
//! offending setting named, running snapshot untouched). A diff
//! (setting, old value, new value) is computed against the running
//! snapshot. Each root is then applied to its live owner in order
//! (`mqtt_users` to the shared [`broker_auth::MemoryAuth`], `rules` to the
//! shared [`broker_rules::RuleEngine`], `admin_users` to the shared admin
//! store, `connectors` to the live connector directory for offline kinds
//! plus persistence for the rest). Any backend rejection rolls every
//! already-applied owner back to the previous snapshot and answers 500
//! with the registry untouched. Only after every owner accepts does the
//! registry commit whole (validate again, swap, version, persist
//! `state.toml` plus `config-history.json` in the kernel data directory).
//! A commit/save failure at that point rolls the live owners back too.
//!
//! The broker never writes into the operator config directory
//! (`indra.toml`, `conf.d/`): runtime state lives in the data directory
//! only. Nothing here takes a lock on the publish or deliver path; owners
//! hold read-optimised snapshots and this module takes only short
//! management-plane locks.
//!
//! Secrets (`file:` / `env:` references) are stored as references and
//! resolved at use time. Every response below renders them as
//! `<redacted:file:...>` / `<redacted:env:...>` markers naming the
//! reference, never the value.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use broker_config::{secrets, ConfigDiff, ConfigRegistry, FullSnapshot};
use serde::{Deserialize, Serialize};

use super::ApiState;
use crate::admin_users::RecoverGuard;

/// A candidate full snapshot plus who applies it and why.
#[derive(Debug, Deserialize)]
pub struct SnapshotBody {
    /// The desired full configuration (all roots).
    pub snapshot: FullSnapshot,
}

/// Reload body: candidate snapshot plus audit metadata.
#[derive(Debug, Deserialize)]
pub struct ReloadBody {
    /// The desired full configuration (all roots).
    pub snapshot: FullSnapshot,
    /// Who applies the change (defaults to `api`).
    #[serde(default)]
    pub actor: Option<String>,
    /// Short human summary stored with the version.
    #[serde(default)]
    pub summary: Option<String>,
}

/// Restore body: only audit metadata (the snapshot comes from history).
#[derive(Debug, Deserialize, Default)]
pub struct RestoreBody {
    /// Who applies the change (defaults to `api`).
    #[serde(default)]
    pub actor: Option<String>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

fn forbidden(message: impl Into<String>) -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "code": "FORBIDDEN",
            "message": message.into(),
        })),
    )
        .into_response()
}

fn bad_request(message: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorBody {
            error: message.into(),
        }),
    )
        .into_response()
}

fn not_found(message: impl Into<String>) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorBody {
            error: message.into(),
        }),
    )
        .into_response()
}

fn apply_failed(message: impl Into<String>) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(ErrorBody {
            error: message.into(),
        }),
    )
        .into_response()
}

/// Validate a whole candidate snapshot without changing any state.
///
/// 200 `{"ok":true}` when the change set would apply entirely; 400 naming
/// every offending setting otherwise, with the running snapshot untouched.
pub async fn validate_config(
    State(state): State<ApiState>,
    Json(body): Json<SnapshotBody>,
) -> Response {
    match state.config.validate_whole_snapshot(&body.snapshot) {
        Ok(()) => (StatusCode::OK, Json(serde_json::json!({"ok": true}))).into_response(),
        Err(err) => bad_request(err.to_string()),
    }
}

/// Show the diff a reload would apply, without applying it.
///
/// The candidate is validated whole first (400 on failure); the 200 shape
/// is `{"diff":[{"setting","old_value","new_value"}]}`, secret values
/// redacted on both sides.
pub async fn diff_config(
    State(state): State<ApiState>,
    Json(body): Json<SnapshotBody>,
) -> Response {
    if let Err(err) = state.config.validate_whole_snapshot(&body.snapshot) {
        return bad_request(err.to_string());
    }
    let previous = state.config.snapshot();
    let diff = state.config.diff(&previous, &body.snapshot);
    (StatusCode::OK, Json(serde_json::json!({"diff": diff}))).into_response()
}

/// Undo state for the live connector directory during one reload.
pub(crate) struct ConnectorLiveUndo {
    /// Sinks unregistered by this reload, held alive for rollback.
    removed: Vec<(String, Arc<dyn broker_connectors::Sink>)>,
    /// Console sinks registered by this reload, removed on rollback.
    added: Vec<String>,
}

/// Reload result: the recorded version plus connector kinds left
/// persist-only.
#[derive(Debug, Serialize)]
pub struct ReloadResult {
    version: u64,
    diff: Vec<ConfigDiff>,
    /// Added connector ids whose kind needs a networked transport: the
    /// snapshot is versioned and persisted (replayed by the boot probe),
    /// but no live sink was registered by this reload.
    pending_live: Vec<String>,
}

/// Ensure history is truncated to at most `max_len` versions.
/// Returns the actual length after truncation.
fn ensure_history_truncated(registry: &ConfigRegistry, max_len: usize) -> usize {
    registry.truncate_history_and_save(max_len).ok();
    // Verify truncation worked; if not, force it by calling truncate_to directly.
    let len = registry.history_list().len();
    if len > max_len {
        registry.history_truncate_to(max_len);
        registry.save_history_file().ok();
    }
    registry.history_list().len()
}

/// Apply one candidate snapshot end to end (reload path).
async fn apply_candidate(
    state: &ApiState,
    candidate: &FullSnapshot,
    actor: &str,
    summary: &str,
    is_full_admin: bool,
) -> Result<ReloadResult, Box<Response>> {
    // 1. Validate whole before anything applies; the running snapshot is
    // untouched on failure and every offending setting is named.
    if let Err(err) = state.config.validate_whole_snapshot(candidate) {
        return Err(Box::new(bad_request(err.to_string())));
    }
    if let Err(err) = validate_connector_io_settings(candidate) {
        return Err(Box::new(bad_request(err)));
    }
    if let Err(err) = validate_tenant_secret_refs(candidate) {
        return Err(Box::new(bad_request(err)));
    }
    let mut quota_check = candidate.namespaces.clone();
    if let Err(err) =
        crate::v5::tenants::prepare_snapshot_quotas(&mut quota_check, &state.tenant_quotas)
    {
        return Err(Box::new(crate::v5::tenants::snapshot_quota_error_response(
            err,
        )));
    }
    let previous = state.config.snapshot();
    // A new pending IoT record is refused at the file-load entry. A record
    // already stored by an older version stays readable and is kept.
    if let Some(message) = refuse_new_pending_iot(&previous, candidate) {
        return Err(Box::new(bad_request(message)));
    }
    // An empty administrator list restores the default account and its
    // default password. Refuse a candidate that removes all the
    // administrators of an installation. Thus a reload or a restore
    // cannot open the default login again.
    if candidate.admin_users.users.is_empty() && !previous.admin_users.users.is_empty() {
        return Err(Box::new(bad_request(
            "admin_users.users must keep at least one administrator: an empty list would restore the default account (field `admin_users.users`)",
        )));
    }
    if !is_full_admin
        && crate::v5::backup::admin_user_rights_change(
            &candidate.admin_users,
            &previous.admin_users,
        )
    {
        return Err(Box::new(forbidden(
            "this change modifies dashboard user roles, scopes or membership: a full administrator is required",
        )));
    }
    let diff = state.config.diff(&previous, candidate);

    // Capture history length after validation, before any live owner apply.
    let history_len_before = state.config.history_list().len();

    // 2. Apply pre-commit live owners in order. None of these touches the
    // registry, so the persisted snapshot stays untouched until step 3.
    let _sink_guard = state.action_sink_locks.write_global().await;
    let mut guard =
        match crate::snapshot_reconcile::stage_pre_commit(state, &previous, candidate).await {
            Ok(guard) => guard,
            Err(err) => {
                let _ = ensure_history_truncated(&state.config, history_len_before);
                return Err(Box::new(apply_failed(err)));
            }
        };

    // 3. Re-validate and fence quotas synchronously under `quota_tx_lock`,
    // commit the prepared snapshot, re-seed namespaces, and apply the quota
    // plan with zero `.await` held. On failure, roll every pre-commit owner
    // back to previous and restore history length.
    let mut prepared_namespaces = candidate.namespaces.clone();
    match crate::snapshot_reconcile::commit_namespaces_and_quotas_locked(
        state,
        &mut prepared_namespaces,
        |namespaces| {
            let mut to_commit = candidate.clone();
            to_commit.namespaces = namespaces.clone();
            state.config.commit_whole(to_commit, actor, summary)
        },
    ) {
        Ok(version) => {
            guard.mark_namespaces_reconciled();
            let mut committed = candidate.clone();
            committed.namespaces = prepared_namespaces;
            let pending_live = guard.finish_post_commit(state, &committed).await;
            state.sessions.quota().configure(
                committed.quotas.default_max_connections,
                committed.quotas.default_max_publish_rate,
                committed.quotas.burst_multiplier,
                committed.session.max_inflight_messages,
            );
            Ok(ReloadResult {
                version,
                diff,
                pending_live,
            })
        }
        Err(crate::snapshot_reconcile::CommitWithQuotasError::Quota(err)) => {
            guard.rollback_pre_commit(state);
            let _ = ensure_history_truncated(&state.config, history_len_before);
            Err(Box::new(crate::v5::tenants::snapshot_quota_error_response(
                err,
            )))
        }
        Err(crate::snapshot_reconcile::CommitWithQuotasError::Commit(err)) => {
            guard.rollback_pre_commit(state);
            let _ = ensure_history_truncated(&state.config, history_len_before);
            Err(Box::new(apply_failed(format!(
                "config commit failed: {err}"
            ))))
        }
    }
}

/// Remove entries from tenant-scoped configuration roots (`rules`,
/// `connectors`, `actions`) whose owning tenant is neither `"default"` nor
/// present in `snapshot.namespaces`.
fn prune_deleted_tenant_entries(snapshot: &mut FullSnapshot) {
    let live_namespaces: std::collections::HashSet<&str> = snapshot
        .namespaces
        .namespaces
        .iter()
        .map(|ns| ns.name.as_str())
        .collect();
    let keep = |tenant: &str| {
        let trimmed = tenant.trim();
        trimmed.is_empty() || trimmed == "default" || live_namespaces.contains(trimmed)
    };
    snapshot.rules.rules.retain(|entry| keep(&entry.tenant));
    snapshot
        .connectors
        .connectors
        .retain(|entry| keep(&entry.tenant));
    snapshot.actions.actions.retain(|entry| keep(&entry.tenant));
}

/// Restore one recorded version end to end through the validate-whole
/// path (validate, live apply, version, persist).
///
/// Tenant/state-only roots (`mqtt_users`, `api_keys`, `namespaces`) are not
/// recorded in `config-history.json` on mutation, so restore preserves their
/// live values immediately before committing, prunes rules/connectors/actions
/// belonging to deleted tenants, and snapshots the current live configuration
/// into history (`before restore of version N`) before applying the restore.
async fn apply_restore(
    state: &ApiState,
    id: u64,
    actor: &str,
    is_full_admin: bool,
) -> Result<ReloadResult, Box<Response>> {
    let version = match state.config.history_get(id) {
        Some(version) => version,
        None => {
            return Err(Box::new(not_found(format!(
                "config version {id} does not exist"
            ))))
        }
    };
    let _sink_guard = state.action_sink_locks.write_global().await;
    let previous = state.config.snapshot();
    let mut candidate = version.snapshot.clone();
    // Preserve live tenant/state-only roots so restoring an operator snapshot
    // does not delete MQTT users, ACL rules, API keys, or namespaces.
    candidate.mqtt_users = previous.mqtt_users.clone();
    candidate.api_keys = previous.api_keys.clone();
    candidate.namespaces = previous.namespaces.clone();
    prune_deleted_tenant_entries(&mut candidate);

    if let Err(err) = state.config.validate_whole_snapshot(&candidate) {
        return Err(Box::new(bad_request(err.to_string())));
    }
    if let Err(err) = validate_connector_io_settings(&candidate) {
        return Err(Box::new(bad_request(err)));
    }
    if let Err(err) = validate_tenant_secret_refs(&candidate) {
        return Err(Box::new(bad_request(err)));
    }
    if !is_full_admin
        && crate::v5::backup::admin_user_rights_change(
            &candidate.admin_users,
            &previous.admin_users,
        )
    {
        return Err(Box::new(forbidden(
            "this change modifies dashboard user roles, scopes or membership: a full administrator is required",
        )));
    }
    let diff = state.config.diff(&previous, &candidate);
    let history_len_before = state.config.history_list().len();
    let mut guard =
        match crate::snapshot_reconcile::stage_pre_commit(state, &previous, &candidate).await {
            Ok(guard) => guard,
            Err(err) => {
                let _ = ensure_history_truncated(&state.config, history_len_before);
                return Err(Box::new(apply_failed(err)));
            }
        };

    // Re-read the preserved roots from live state immediately before commit
    // under `quota_tx_lock` so changes made during restore staging are kept,
    // snapshot the full live config first so actions/sources/admin users made
    // after the newest history version remain recoverable, and prune any
    // rule/connector/action belonging to a deleted tenant.
    let commit_result = {
        let _quota_tx = state
            .quota_tx_lock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let live = state.config.snapshot();
        if let Err(err) = state.config.commit_whole(
            (*live).clone(),
            actor,
            &format!("before restore of version {id}"),
        ) {
            Err(err)
        } else {
            let mut to_commit = candidate.clone();
            to_commit.mqtt_users = live.mqtt_users.clone();
            to_commit.api_keys = live.api_keys.clone();
            to_commit.namespaces = live.namespaces.clone();
            prune_deleted_tenant_entries(&mut to_commit);
            state
                .config
                .commit_whole(to_commit.clone(), actor, &format!("restore version {id}"))
                .map(|version| (version, to_commit))
        }
    };

    match commit_result {
        Ok((version, committed)) => {
            guard.mark_namespaces_reconciled();
            let mut post_commit_candidate = committed.clone();
            post_commit_candidate.mqtt_users = previous.mqtt_users.clone();
            post_commit_candidate.api_keys = previous.api_keys.clone();
            post_commit_candidate.namespaces = previous.namespaces.clone();
            let pending_live = guard
                .finish_post_commit(state, &post_commit_candidate)
                .await;
            state.sessions.quota().configure(
                committed.quotas.default_max_connections,
                committed.quotas.default_max_publish_rate,
                committed.quotas.burst_multiplier,
                committed.session.max_inflight_messages,
            );
            Ok(ReloadResult {
                version,
                diff,
                pending_live,
            })
        }
        Err(err) => {
            guard.rollback_pre_commit(state);
            let _ = ensure_history_truncated(&state.config, history_len_before);
            Err(Box::new(apply_failed(format!(
                "config commit failed: {err}"
            ))))
        }
    }
}

/// Connector params for one snapshot entry: the stored JSON document when
/// it parses as an object, otherwise fail closed to `None` (the id stays
/// persist-only and `pending_live` names it) instead of substituting an
/// empty object that would lose a bare `file:`/`env:` reference and let
/// the live sink dial an invented default. An empty config still yields
/// `{}` (offline kinds need no params); a bare secret reference resolves
/// at use time (JSON object used verbatim, any other UTF-8 value exposed
/// as `url`). Secret references in string leaves resolve at use time; an
/// unresolvable secret fails closed to `None`.
fn resolve_connector_params(entry: &broker_config::ConnectorEntry) -> Option<serde_json::Value> {
    let trimmed = entry.config.trim();
    if trimmed.is_empty() {
        return Some(serde_json::json!({"id": entry.id}));
    }
    let allow_refs =
        crate::v5::action_validation::secret_refs_allowed_for_tenant(None, &entry.tenant);
    // Bare reference as the whole config (never parsed as JSON, never
    // replaced by `{}`): resolve at use time for operator default tenant only.
    if secrets::is_secret_ref(trimmed) {
        if !allow_refs {
            return None;
        }
        let resolved = secrets::resolve_secret(trimmed).ok()?;
        if let Ok(serde_json::Value::Object(mut map)) =
            serde_json::from_slice::<serde_json::Value>(&resolved)
        {
            map.entry("id")
                .or_insert(serde_json::Value::String(entry.id.clone()));
            let mut params = serde_json::Value::Object(map);
            if resolve_params_secrets_in_place(&mut params).is_err() {
                return None;
            }
            return Some(params);
        }
        // Resolved to a plain value (e.g. a webhook URL held as one
        // secret): expose it as `url` so the live sink dials the real
        // target instead of an invented default.
        let text = String::from_utf8(resolved).ok()?;
        if text.trim().is_empty() {
            return None;
        }
        return Some(serde_json::json!({"id": entry.id, "url": text}));
    }
    let mut params = serde_json::from_str::<serde_json::Value>(&entry.config)
        .ok()
        .filter(|value| value.is_object())?;
    if !allow_refs {
        crate::v5::action_validation::validate_no_secret_refs(&params, None, &entry.tenant).ok()?;
    } else if resolve_params_secrets_in_place(&mut params).is_err() {
        return None;
    }
    if let Some(obj) = params.as_object_mut() {
        obj.entry("id")
            .or_insert(serde_json::Value::String(entry.id.clone()));
    }
    Some(params)
}

/// Refuse any `file:` or `env:` secret reference inside non-`default` tenant
/// connectors, actions, or rules without resolving the reference.
pub(crate) fn validate_tenant_secret_refs(snapshot: &FullSnapshot) -> Result<(), String> {
    for entry in &snapshot.connectors.connectors {
        crate::v5::action_validation::validate_raw_config_no_secret_refs(
            &entry.config,
            &entry.tenant,
            &format!("connectors.{}.config", entry.id),
        )?;
    }
    for entry in &snapshot.actions.actions {
        crate::v5::action_validation::validate_raw_config_no_secret_refs(
            &entry.config,
            &entry.tenant,
            &format!("actions.{}.config", entry.id),
        )?;
    }
    for rule in &snapshot.rules.rules {
        if let Ok(value) = serde_json::to_value(&rule.actions) {
            crate::v5::action_validation::validate_no_secret_refs(&value, None, &rule.tenant)?;
        }
    }
    Ok(())
}

/// Refuse a document-store connector entry that carries an unsupported
/// pool, pipelining, inactivity or TLS field. The create and update
/// paths refuse these fields before a write. The file, reload, restore
/// and boot paths call this check so an entry cannot be stored and then
/// ignored.
fn validate_connector_io_settings(snapshot: &FullSnapshot) -> Result<(), String> {
    for entry in &snapshot.connectors.connectors {
        let kind = crate::v5::action_sinks::canonical_action_kind(&entry.connector_type);
        if !matches!(kind, "mongodb" | "couchbase" | "elasticsearch") {
            continue;
        }
        let Some(params) = resolve_connector_params(entry) else {
            continue;
        };
        crate::v5::action_sinks::validate_connector_io_bounds(&params, &entry.id, "config file")?;
    }
    Ok(())
}

/// Refuse a candidate that adds a pending IoT connector or action.
///
/// A stored record with the same id and kind is kept, so an older state
/// file still reads and deletes. Only a new file-load entry is refused.
fn refuse_new_pending_iot(previous: &FullSnapshot, candidate: &FullSnapshot) -> Option<String> {
    for entry in &candidate.connectors.connectors {
        if !crate::v5::rules::is_mvp_pending_iot_kind(&entry.connector_type) {
            continue;
        }
        let stored = previous
            .connectors
            .connectors
            .iter()
            .any(|old| old.id == entry.id && old.connector_type == entry.connector_type);
        if !stored {
            return crate::v5::rules::kind_refusal(&entry.connector_type);
        }
    }
    for entry in &candidate.actions.actions {
        if !crate::v5::rules::is_mvp_pending_iot_kind(&entry.action_type) {
            continue;
        }
        let stored = previous
            .actions
            .actions
            .iter()
            .any(|old| old.id == entry.id && old.action_type == entry.action_type);
        if !stored {
            return crate::v5::rules::kind_refusal(&entry.action_type);
        }
    }
    None
}

fn resolve_params_secrets_in_place(
    value: &mut serde_json::Value,
) -> Result<(), broker_config::ConfigError> {
    match value {
        serde_json::Value::String(text) => {
            let trimmed = text.trim().to_string();
            if secrets::is_secret_ref(&trimmed) {
                let resolved = secrets::resolve_secret(&trimmed)?;
                match String::from_utf8(resolved) {
                    Ok(decoded) => *text = decoded,
                    Err(_) => *text = String::new(),
                }
            }
            Ok(())
        }
        serde_json::Value::Array(entries) => {
            for entry in entries {
                resolve_params_secrets_in_place(entry)?;
            }
            Ok(())
        }
        serde_json::Value::Object(map) => {
            for (_, entry) in map.iter_mut() {
                resolve_params_secrets_in_place(entry)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Apply the `connectors` root to the live directory.
///
/// Removed ids are unregistered (their sinks are held in `undo` for
/// rollback). Added ids go through the same probe-then-register path as
/// boot (`probe_connector_reachable_with_ssrf` + `try_register_live_sink`):
/// reachable targets get a live sink immediately; unreachable ones stay
/// persist-only (versioned, replayed by the boot probe) and are reported
/// in `pending_live`. Secret references in the stored params resolve at
/// use time; an unresolvable secret fails closed into `pending_live`.
pub(crate) async fn apply_connectors_live(
    engine: &broker_rules::RuleEngine,
    previous: &Arc<FullSnapshot>,
    candidate: &FullSnapshot,
    data_dir: &std::path::Path,
    claims: &crate::v5::disk_log_paths::DiskLogPathClaims,
) -> (ConnectorLiveUndo, Vec<String>) {
    let mut undo = ConnectorLiveUndo {
        removed: Vec::new(),
        added: Vec::new(),
    };
    let mut pending_live = Vec::new();
    let previous_by_id: HashMap<&str, &broker_config::ConnectorEntry> = previous
        .connectors
        .connectors
        .iter()
        .map(|entry| (entry.id.as_str(), entry))
        .collect();
    let candidate_ids: HashSet<&str> = candidate
        .connectors
        .connectors
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    for entry in &candidate.connectors.connectors {
        // Unchanged entries keep their live sink as is.
        if let Some(prev) = previous_by_id.get(entry.id.as_str()) {
            if *prev == entry {
                continue;
            }
            // Modified entry (same id, different type/enable/config):
            // remove the old live registration (plain id plus the
            // type-prefixed alias) so the new config can go live below.
            // Disabled entries stop here (no live sink).
            take_live_sink(engine, &entry.id, &prev.connector_type, &mut undo);
            take_live_sink_alias(engine, &entry.connector_type, &entry.id, &mut undo);
            claims.release_owner(&prev.tenant, &entry.id);
            if !entry.enable {
                continue;
            }
        } else {
            // Added entry: a disabled connector never goes live.
            if !entry.enable {
                continue;
            }
            // A live sink left over from a direct create with the same id
            // is reconciled to the registry below (removed first so the
            // probe registers the registry's config, not the stale one).
            if engine.connectors().get(&entry.id).is_some() {
                take_live_sink(engine, &entry.id, &entry.connector_type, &mut undo);
                take_live_sink_alias(engine, &entry.connector_type, &entry.id, &mut undo);
                claims.release_owner(&entry.tenant, &entry.id);
            }
        }
        // KC-00: a kind whose capability state is not `ready` never goes
        // live; the stored record stays readable and the id is reported in
        // `pending_live` without a probe dial.
        if crate::v5::rules::kind_refusal(&entry.connector_type).is_some() {
            pending_live.push(entry.id.clone());
            continue;
        }
        let Some(params) = resolve_connector_params(entry) else {
            pending_live.push(entry.id.clone());
            continue;
        };
        let kind = crate::v5::action_sinks::canonical_action_kind(&entry.connector_type);
        if matches!(kind, "mongodb" | "couchbase" | "elasticsearch") {
            if let Err(error) = crate::v5::action_sinks::validate_connector_io_bounds(
                &params,
                &entry.id,
                "config file",
            ) {
                tracing::warn!(connector = %entry.id, "{error}");
                pending_live.push(entry.id.clone());
                continue;
            }
        }
        if !crate::v5::action_validation::probe_connector_reachable_with_ssrf(
            &params,
            &candidate.rule_engine.ssrf,
        )
        .await
        {
            pending_live.push(entry.id.clone());
            continue;
        }
        let is_disk_log = crate::v5::disk_log_paths::is_disk_log_kind(&entry.connector_type);
        if is_disk_log {
            match crate::v5::disk_log_paths::resolve_disk_log_target(
                data_dir,
                &entry.tenant,
                &entry.id,
                &params,
            ) {
                Ok(resolved) => {
                    if let Err(claim_err) =
                        claims.claim(&entry.tenant, &entry.id, &resolved.active_file)
                    {
                        tracing::warn!(
                            connector = %entry.id,
                            kind = %entry.connector_type,
                            "{claim_err}"
                        );
                        pending_live.push(entry.id.clone());
                        continue;
                    }
                }
                Err(resolve_err) => {
                    tracing::warn!(
                        connector = %entry.id,
                        kind = %entry.connector_type,
                        "{resolve_err}"
                    );
                    pending_live.push(entry.id.clone());
                    continue;
                }
            }
        }
        // A refused build fails closed here: the entry stays
        // persist-only and the error is logged naming it.
        if let Err(register_error) = super::v5::rules::try_register_live_sink_with_tenant(
            engine,
            &entry.connector_type,
            &entry.id,
            &params,
            data_dir,
            &entry.tenant,
        )
        .await
        {
            if is_disk_log {
                claims.release_owner(&entry.tenant, &entry.id);
            }
            tracing::warn!(
                connector = %entry.id,
                kind = %entry.connector_type,
                "{register_error}"
            );
            pending_live.push(entry.id.clone());
            continue;
        }
        if let Some(sink) = engine.connectors().get(&entry.id) {
            // Reconcile the connector health before the reload answers.
            let _ = sink.probe().await;
            undo.added.push(entry.id.clone());
            undo.added
                .push(format!("{}:{}", entry.connector_type, entry.id));
        } else {
            if is_disk_log {
                claims.release_owner(&entry.tenant, &entry.id);
            }
            pending_live.push(entry.id.clone());
        }
    }
    for entry in &previous.connectors.connectors {
        if candidate_ids.contains(entry.id.as_str()) {
            continue;
        }
        take_live_sink(engine, &entry.id, &entry.connector_type, &mut undo);
        claims.release_owner(&entry.tenant, &entry.id);
        // The alias may carry the same type (common case) or, when the
        // type changed before removal, the candidate type; both are
        // covered by taking the previous type alias here and letting the
        // added-path cleanup handle any leftover candidate alias.
        if let Some(candidate) = candidate
            .connectors
            .connectors
            .iter()
            .find(|c| c.id == entry.id)
        {
            take_live_sink_alias(engine, &candidate.connector_type, &entry.id, &mut undo);
        }
    }
    pending_live.sort();
    (undo, pending_live)
}

fn take_live_sink(
    engine: &broker_rules::RuleEngine,
    id: &str,
    connector_type: &str,
    undo: &mut ConnectorLiveUndo,
) {
    if let Some(sink) = engine.connectors().get(id) {
        undo.removed.push((id.to_string(), sink));
    }
    engine.connectors().unregister(id);
    let alias = format!("{connector_type}:{id}");
    if alias.as_str() != id {
        if let Some(sink) = engine.connectors().get(&alias) {
            undo.removed.push((alias.clone(), sink));
        }
        engine.connectors().unregister(&alias);
    }
}

fn take_live_sink_alias(
    engine: &broker_rules::RuleEngine,
    connector_type: &str,
    id: &str,
    undo: &mut ConnectorLiveUndo,
) {
    let alias = format!("{connector_type}:{id}");
    if alias.as_str() == id {
        return;
    }
    if let Some(sink) = engine.connectors().get(&alias) {
        undo.removed.push((alias.clone(), sink));
    }
    engine.connectors().unregister(&alias);
}

pub(crate) fn undo_connectors_live(engine: &broker_rules::RuleEngine, undo: &ConnectorLiveUndo) {
    for id in &undo.added {
        engine.connectors().unregister(id);
    }
    for (id, sink) in &undo.removed {
        engine.connectors().register(id.clone(), Arc::clone(sink));
    }
}

/// Apply one snapshot's default-zone knobs to the live session manager
/// (AP-03). New sessions inherit them. Infallible by construction: the
/// setters floor and store only.
pub(crate) fn apply_zone_live(
    sessions: &Arc<broker_session::SessionManager>,
    zone: &broker_config::GlobalZoneConf,
) {
    sessions.set_max_qos1_inflight(zone.max_inflight as usize);
    sessions.set_max_offline_queue(zone.max_mqueue_len.map(|len| len as usize));
    sessions.set_max_topic_alias(zone.max_topic_alias);
    sessions.set_max_awaiting_rel(zone.max_awaiting_rel);
    sessions.set_await_rel_timeout(zone.await_rel_timeout);
}

/// Reload the broker from a candidate snapshot: validate whole, show the
/// diff, apply every root, version the change, and persist.
///
/// 200 `{"version","diff","pending_live"}`; 400 when whole validation
/// fails (nothing changed, every offender named); 500 when a backend
/// rejects mid-apply (every owner rolled back to the previous snapshot).
pub async fn reload_config(
    State(state): State<ApiState>,
    full_admin: Option<axum::Extension<crate::api_auth::FullAdministrator>>,
    Json(body): Json<ReloadBody>,
) -> Response {
    let actor = body.actor.as_deref().unwrap_or("api");
    let summary = body.summary.as_deref().unwrap_or("reload via API");
    let is_full_admin = full_admin.is_some_and(|flag| flag.0 .0);
    match apply_candidate(&state, &body.snapshot, actor, summary, is_full_admin).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(response) => *response,
    }
}

/// List versions newest-first: who, when, what changed (no snapshots).
pub async fn list_history(State(state): State<ApiState>) -> Json<serde_json::Value> {
    let versions = state.config.history_list();
    Json(serde_json::json!({
        "versions": versions.iter().map(|version| serde_json::json!({
            "id": version.id,
            "actor": version.actor,
            "timestamp_secs": version.timestamp_secs,
            "summary": version.summary,
            "changes": version.changes,
        })).collect::<Vec<_>>(),
    }))
}

/// Fetch one version with its (redacted) snapshot. The query
/// `secrets=raw` returns the stored snapshot with its secrets as stored
/// (references stay references). Only `backup export` asks for it, so an
/// import restores the secrets. A caller that is not a full administrator
/// gets 403.
pub async fn get_history_version(
    State(state): State<ApiState>,
    Path(id): Path<u64>,
    full_admin: Option<axum::Extension<crate::api_auth::FullAdministrator>>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let raw = query.get("secrets").map(String::as_str) == Some("raw");
    if raw && !full_admin.is_some_and(|flag| flag.0 .0) {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "code": "FORBIDDEN",
                "message": "secrets=raw needs a full administrator: the administrator role with no scope list"
            })),
        )
            .into_response();
    }
    match state.config.history_get(id) {
        Some(version) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "id": version.id,
                "actor": version.actor,
                "timestamp_secs": version.timestamp_secs,
                "summary": version.summary,
                "changes": version.changes,
                "snapshot": if raw {
                    serde_json::to_value(&version.snapshot).unwrap_or(serde_json::Value::Null)
                } else {
                    redact_snapshot(&version.snapshot)
                },
            })),
        )
            .into_response(),
        None => not_found(format!("config version {id} does not exist")),
    }
}

/// Restore a recorded version through the same validate-whole path as a
/// reload (validate, diff, apply, version, persist).
pub async fn restore_history_version(
    State(state): State<ApiState>,
    Path(id): Path<u64>,
    full_admin: Option<axum::Extension<crate::api_auth::FullAdministrator>>,
    Json(body): Json<RestoreBody>,
) -> Response {
    let actor = body.actor.as_deref().unwrap_or("api");
    let is_full_admin = full_admin.is_some_and(|flag| flag.0 .0);
    match apply_restore(&state, id, actor, is_full_admin).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(response) => *response,
    }
}

/// Explain one setting: its effective value and exactly which layer set it.
///
/// Schema keys (e.g. `session.max_qos0_backlog`) resolve through the
/// startup layers (built-in defaults, `indra.toml`, the `conf.d` fragment
/// by file name, environment variable by name, flag) or report defaults
/// when no layer set them. Registry keys (`mqtt_users.users.<name>`,
/// `rules.rules.<id>`, `connectors.connectors.<id>`,
/// `admin_users.users.<name>`, `mqtt_users.acls`,
/// `mqtt_users.tenants.<tenant>.users.<name>`,
/// `mqtt_users.tenants.<tenant>.acls`) report the current
/// runtime version. Secret values render as
/// `<redacted:file:...>` / `<redacted:env:...>` markers, never plaintext.
pub async fn explain_config(
    State(state): State<ApiState>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let Some(key) = query.get("key").map(|key| key.trim().to_string()) else {
        return bad_request("missing required query parameter `key`");
    };
    if key.is_empty() {
        return bad_request("missing required query parameter `key`");
    }
    if let Some(value) = explain_registry_key(&state, &key) {
        return (StatusCode::OK, Json(value)).into_response();
    }
    match explain_schema_key(&state, &key) {
        Some(value) => (StatusCode::OK, Json(value)).into_response(),
        None => not_found(format!("unknown setting `{key}`")),
    }
}

/// Latest recorded version id (0 is the boot snapshot).
fn latest_version_id(state: &ApiState) -> u64 {
    state
        .config
        .history_list()
        .first()
        .map(|version| version.id)
        .unwrap_or(0)
}

fn explain_registry_key(state: &ApiState, key: &str) -> Option<serde_json::Value> {
    let snapshot = state.config.snapshot();
    // Per-setting provenance: the newest version whose recorded diff last
    // touched this key; keys untouched since boot report version 0. Never
    // the latest version for every key.
    let version = version_for_registry_key(state, key);
    let layer = broker_config::layers::Layer::Runtime(version);
    let value = registry_value(&snapshot, key)?;
    Some(serde_json::json!({
        "key": key,
        "value": value,
        "layer": layer.describe(),
        "source": layer.describe(),
    }))
}

/// Newest version whose diff touched `key` (0 when untouched since boot).
/// Matches diff settings (`mqtt_users.users[alice]`) against explain keys
/// (`mqtt_users.users.alice`); `mqtt_users.acls` matches exactly.
fn version_for_registry_key(state: &ApiState, key: &str) -> u64 {
    let wanted = registry_key_to_diff_setting(key);
    for version in state.config.history_list() {
        if version
            .changes
            .iter()
            .any(|row| row.setting == wanted || row.setting.starts_with(&format!("{wanted}.")))
        {
            return version.id;
        }
        // A version whose snapshot first contains the key but predates
        // per-row diffs (boot) still owns it.
        if version.id == 0 {
            return 0;
        }
    }
    latest_version_id(state)
}

/// Map an explain key to the diff setting prefix it corresponds to.
fn registry_key_to_diff_setting(key: &str) -> String {
    for prefix in [
        "mqtt_users.users.",
        "rules.rules.",
        "connectors.connectors.",
        "admin_users.users.",
    ] {
        if let Some(name) = key.strip_prefix(prefix) {
            let root = prefix.trim_end_matches('.');
            return format!("{root}[{name}]");
        }
    }
    // Per-tenant keys (TM-01): `mqtt_users.tenants.<tenant>.users.<name>`
    // maps to `mqtt_users.tenants[<tenant>].users[<name>]`, and
    // `mqtt_users.tenants.<tenant>.acls` to
    // `mqtt_users.tenants[<tenant>].acls`. Best effort on dotted names:
    // the split runs on the `.users.` marker and the `.acls` suffix.
    if let Some(rest) = key.strip_prefix("mqtt_users.tenants.") {
        if let Some(tenant) = rest.strip_suffix(".acls") {
            return format!("mqtt_users.tenants[{tenant}].acls");
        }
        if let Some(pos) = rest.find(".users.") {
            let (tenant, name) = rest.split_at(pos);
            return format!(
                "mqtt_users.tenants[{tenant}].users[{}]",
                &name[".users.".len()..]
            );
        }
    }
    key.to_string()
}

/// Effective value of one registry key (redacted where secrets apply).
///
/// Values render as JSON of the stored entry (quotas, filters, kinds and
/// enable flags included); every `file:`/`env:` reference renders as its
/// `<redacted:...>` marker, never the value.
fn registry_value(snapshot: &Arc<FullSnapshot>, key: &str) -> Option<String> {
    if let Some(name) = key.strip_prefix("mqtt_users.users.") {
        let user = snapshot
            .mqtt_users
            .users
            .iter()
            .find(|entry| entry.username == name)?;
        let mut value = serde_json::to_value(user).ok()?;
        redact_json_in_place(&mut value);
        return serde_json::to_string(&value).ok();
    }
    if key == "mqtt_users.acls" {
        let mut value = serde_json::to_value(&snapshot.mqtt_users.acls).ok()?;
        redact_json_in_place(&mut value);
        return serde_json::to_string(&value).ok();
    }
    // Per-tenant tables (TM-01): `mqtt_users.tenants.<tenant>.acls`
    // renders one tenant ACL list; `mqtt_users.tenants.<tenant>.users.<name>`
    // renders one tenant user. Secrets stay redacted. Dotted tenant ids
    // match by prefix against the stored tables.
    if let Some(rest) = key.strip_prefix("mqtt_users.tenants.") {
        for table in &snapshot.mqtt_users.tenants {
            let Some(suffix) = rest
                .strip_prefix(table.tenant.as_str())
                .and_then(|rest| rest.strip_prefix('.'))
            else {
                continue;
            };
            if let Some(name) = suffix.strip_prefix("users.") {
                let user = table.users.iter().find(|entry| entry.username == name)?;
                let mut value = serde_json::to_value(user).ok()?;
                redact_json_in_place(&mut value);
                return serde_json::to_string(&value).ok();
            }
            if suffix == "acls" {
                let mut value = serde_json::to_value(&table.acls).ok()?;
                redact_json_in_place(&mut value);
                return serde_json::to_string(&value).ok();
            }
        }
        return None;
    }
    if let Some(id) = key.strip_prefix("rules.rules.") {
        let rule = snapshot.rules.rules.iter().find(|entry| entry.id == id)?;
        let mut value = serde_json::to_value(rule).ok()?;
        redact_json_in_place(&mut value);
        return serde_json::to_string(&value).ok();
    }
    if let Some(id) = key.strip_prefix("connectors.connectors.") {
        let connector = snapshot
            .connectors
            .connectors
            .iter()
            .find(|entry| entry.id == id)?;
        let mut value = serde_json::to_value(connector).ok()?;
        redact_json_in_place(&mut value);
        return serde_json::to_string(&value).ok();
    }
    if let Some(name) = key.strip_prefix("admin_users.users.") {
        let user = snapshot
            .admin_users
            .users
            .iter()
            .find(|entry| entry.username == name)?;
        let mut value = serde_json::to_value(user).ok()?;
        redact_json_in_place(&mut value);
        return serde_json::to_string(&value).ok();
    }
    None
}

fn explain_schema_key(state: &ApiState, key: &str) -> Option<serde_json::Value> {
    let guard = state.startup_config.read().recover("startup config lock");
    match guard.as_ref() {
        Some(layered) => {
            let (value, layer) = broker_config::runtime::explain_schema_key(
                layered.config(),
                layered.provenance(),
                key,
            )?;
            Some(serde_json::json!({
                "key": key,
                "value": value,
                "layer": layer.describe(),
                "source": layer.describe(),
            }))
        }
        None => {
            let defaults = broker_config::schema::BrokerConfig::default();
            let provenance: HashMap<String, broker_config::layers::Layer> = HashMap::new();
            let (value, layer) =
                broker_config::runtime::explain_schema_key(&defaults, &provenance, key)?;
            Some(serde_json::json!({
                "key": key,
                "value": value,
                "layer": layer.describe(),
                "source": layer.describe(),
            }))
        }
    }
}

/// Serialise a snapshot for API output, redacting every secret reference.
///
/// The stored snapshot keeps the `file:` / `env:` reference strings they
/// resolve through; observable output replaces each with its
/// `<redacted:...>` marker so scanning any response never finds a value.
fn redact_snapshot(snapshot: &FullSnapshot) -> serde_json::Value {
    let mut value = serde_json::to_value(snapshot).unwrap_or(serde_json::Value::Null);
    redact_json_in_place(&mut value);
    value
}

fn redact_json_in_place(value: &mut serde_json::Value) {
    secrets::mask_secrets(value);
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_auth::MemoryAuth;
    use broker_config::ConfigRegistry;
    use broker_observability::Metrics;
    use broker_router::{ConnTable, Router as SubscriptionRouter};
    use broker_rules::{BackpressurePolicy, RuleEngine};
    use broker_session::SessionManager;
    use brokerlink::BrokerFrame;
    use serde_json::{json, Value};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Lowercase hex SHA-256 (the persisted MQTT password-verifier form).
    fn hex_sha256(password: &[u8]) -> String {
        use sha2::Digest as _;
        let hash = sha2::Sha256::digest(password);
        let mut out = String::with_capacity(64);
        for byte in hash {
            out.push_str(&format!("{byte:02x}"));
        }
        out
    }

    fn unique_dir(prefix: &str) -> std::path::PathBuf {
        static SLOT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let slot = SLOT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!(
            "indramqtt-config-rt-{prefix}-{}-{nanos}-{slot}",
            std::process::id()
        ))
    }

    struct Harness {
        port: u16,
        task: tokio::task::JoinHandle<()>,
        state: ApiState,
    }

    impl Harness {
        async fn start() -> Self {
            Self::start_with_registry(ConfigRegistry::load(&unique_dir("data")).unwrap()).await
        }

        async fn start_with_registry(registry: ConfigRegistry) -> Self {
            let registry = Arc::new(registry);
            let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
            let sessions = Arc::new(SessionManager::new());
            let sub_router = Arc::new(SubscriptionRouter::new());
            let metrics = Arc::new(Metrics::new());
            let auth = Arc::new(MemoryAuth::new());
            let conns = Arc::new(ConnTable::default());
            let (edge_tx, edge_rx) = tokio::sync::mpsc::unbounded_channel::<BrokerFrame>();
            drop(edge_rx);
            let state = ApiState::new(
                engine,
                sessions,
                sub_router,
                metrics,
                auth,
                conns,
                registry,
                "indra-node-1".to_string(),
                edge_tx,
            );
            let app = crate::router(state.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind test server");
            let port = listener.local_addr().expect("local addr").port();
            let task = tokio::spawn(async move {
                axum::serve(listener, app).await.expect("serve test app");
            });
            Self { port, task, state }
        }

        async fn send(
            &self,
            method: &str,
            path: &str,
            body: Option<Value>,
            token: Option<&str>,
        ) -> (u16, Value) {
            let mut head = format!("{method} {path} HTTP/1.0\r\nHost: test\r\n");
            if let Some(token) = token {
                head.push_str(&format!("Authorization: Bearer {token}\r\n"));
            }
            if let Some(body) = body {
                let raw = serde_json::to_string(&body).expect("encode body");
                head.push_str(&format!(
                    "Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}",
                    raw.len()
                ));
            } else {
                head.push_str("Connection: close\r\n\r\n");
            }
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
                .await
                .expect("connect test server");
            stream.write_all(head.as_bytes()).await.expect("write");
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.expect("read");
            let text = String::from_utf8(buf).expect("UTF-8");
            let (head, body) = text.split_once("\r\n\r\n").expect("header/body split");
            let status: u16 = head.lines().next().expect("status")[9..12]
                .parse()
                .expect("code");
            let body: Value = if body.trim().is_empty() {
                Value::Null
            } else {
                serde_json::from_str(body).expect("JSON body")
            };
            (status, body)
        }

        async fn post_auth(&self, path: &str, body: Value, token: &str) -> (u16, Value) {
            self.send("POST", path, Some(body), Some(token)).await
        }

        async fn get_auth(&self, path: &str, token: &str) -> (u16, Value) {
            self.send("GET", path, None, Some(token)).await
        }

        /// Fully-privileged bearer token via the default admin dance.
        async fn login_as_admin(&self) -> String {
            let (status, body) = self
                .send(
                    "POST",
                    "/api/v1/login",
                    Some(json!({"username": "admin", "password": "public"})),
                    None,
                )
                .await;
            assert_eq!(status, 200);
            let fresh = body["token"].as_str().expect("token").to_string();
            let (status, _) = self
                .send(
                    "PUT",
                    "/api/v1/users/admin/change_pwd",
                    Some(json!({"old_pwd": "public", "new_pwd": "Adm1n-test-pass!"})),
                    Some(&fresh),
                )
                .await;
            assert_eq!(status, 204);
            let (status, body) = self
                .send(
                    "POST",
                    "/api/v1/login",
                    Some(json!({"username": "admin", "password": "Adm1n-test-pass!"})),
                    None,
                )
                .await;
            assert_eq!(status, 200);
            body["token"].as_str().expect("token").to_string()
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    fn log_rule(id: &str, filter: &str) -> broker_config::RuleEntry {
        broker_config::RuleEntry {
            id: id.to_string(),
            name: id.to_string(),
            description: String::new(),
            metadata: serde_json::json!({}),
            tenant: "default".to_string(),
            topic_filter: filter.to_string(),
            sql_query: None,
            enabled: true,
            actions: vec![broker_config::RuleActionEntry::Log],
        }
    }

    fn mqtt_user(username: &str, password: &[u8]) -> broker_config::MqttUser {
        broker_config::MqttUser {
            username: username.to_string(),
            password_hash: hex_sha256(password),
            max_connections: None,
            max_publish_rate: None,
            max_publish_burst: None,
        }
    }

    /// M1-05: a valid change set applied through the API takes effect in
    /// the live broker (new credential authenticates on the CONNECT path,
    /// new rule evaluates at ingress), and the API reads never leak
    /// credential material.
    #[tokio::test]
    async fn reload_valid_change_applies_new_behaviour_through_broker() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let mut snapshot = (*harness.state.config.snapshot()).clone();
        snapshot
            .mqtt_users
            .users
            .push(mqtt_user("alice", b"s3cret-pw"));
        snapshot.mqtt_users.acls.push(broker_config::AclConf {
            username: "alice".to_string(),
            topic: "sensors/#".to_string(),
            action: "all".to_string(),
            allow: true,
        });
        snapshot.rules.rules.push(log_rule("m105-r1", "sensors/#"));

        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snapshot, "actor": "tester", "summary": "add alice and r1"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "valid reload applies: {body}");
        assert!(body["version"].is_number());
        let diff = body["diff"].as_array().expect("diff rows");
        assert!(
            diff.iter()
                .any(|row| row["setting"] == json!("mqtt_users.users[alice]")),
            "diff shows the added user first: {diff:?}"
        );

        // New behaviour through the broker: the CONNECT path accepts the
        // new credential and rejects a wrong one, and a publish through
        // ingress matches the new rule (not only a store list).
        use broker_auth::Authenticator as _;
        assert!(harness
            .state
            .auth
            .authenticate("device-1", Some("alice"), Some(b"s3cret-pw"))
            .await
            .is_ok());
        assert!(harness
            .state
            .auth
            .authenticate("device-1", Some("alice"), Some(b"wrong"))
            .await
            .is_err());
        // The new rule evaluates at publish ingress through the broker.
        struct NullSink;
        #[async_trait::async_trait]
        impl broker_rules::BrokerSink for NullSink {
            async fn publish(
                &self,
                _topic: broker_protocol::Topic,
                _payload: bytes::Bytes,
                _qos: broker_protocol::QoS,
                _retain: bool,
            ) -> Result<(), broker_rules::RuleEngineError> {
                Ok(())
            }
        }
        let sink: std::sync::Arc<dyn broker_rules::BrokerSink> = std::sync::Arc::new(NullSink);
        let matched = harness
            .state
            .engine
            .dispatch_ingress(
                &broker_protocol::Topic::new("sensors/temp").expect("topic"),
                &bytes::Bytes::from_static(b"{}"),
                broker_protocol::QoS::AtMostOnce,
                &sink,
            )
            .await;
        assert_eq!(
            matched, 1,
            "publish through ingress matches the reloaded rule"
        );
        let ids: Vec<String> = harness
            .state
            .engine
            .list_rules()
            .iter()
            .map(|rule| rule.id.clone())
            .collect();
        assert!(
            ids.contains(&"m105-r1".to_string()),
            "rule is live: {ids:?}"
        );

        // API reads of the same objects never leak the password.
        let (status, body) = harness.get_auth("/api/v1/auth/users", &token).await;
        assert_eq!(status, 200);
        let text = serde_json::to_string(&body).expect("encode");
        assert!(
            !text.contains("s3cret-pw"),
            "user list leaks password: {text}"
        );

        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1-05: an invalid change set names every offending setting and
    /// leaves the running snapshot untouched.
    #[tokio::test]
    async fn reload_invalid_change_set_names_every_offender_and_changes_nothing() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;
        let before = (*harness.state.config.snapshot()).clone();
        let history_len = harness.state.config.history_list().len();

        let mut snapshot = before.clone();
        snapshot.admin_users.users.push(broker_config::AdminUser {
            username: String::new(),
            password_hash: "hash".to_string(),
            role: "viewer".to_string(),
            description: String::new(),
            must_change_password: false,
            mfa_secret: String::new(),
            mfa_enabled: false,
            mfa_last_step: None,
            scopes: None,
        });
        snapshot
            .connectors
            .connectors
            .push(broker_config::ConnectorEntry {
                id: "bad-conn".to_string(),
                connector_type: "not-a-connector".to_string(),
                enable: true,
                tenant: "default".to_string(),
                config: String::new(),
            });
        snapshot.rules.rules.push(broker_config::RuleEntry {
            id: "dangling".to_string(),
            name: "dangling".to_string(),
            description: String::new(),
            metadata: serde_json::json!({}),
            tenant: "default".to_string(),
            topic_filter: "a/#".to_string(),
            sql_query: None,
            enabled: true,
            actions: vec![broker_config::RuleActionEntry::ForwardConnector {
                connector_id: "missing-conn".to_string(),
            }],
        });

        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snapshot}),
                &token,
            )
            .await;
        assert_eq!(status, 400, "invalid change set must not apply: {body}");
        let error = body["error"].as_str().unwrap_or("");
        assert!(
            error.contains("admin_users.users[1].username"),
            "got: {error}"
        );
        assert!(error.contains("connector_type"), "got: {error}");
        assert!(error.contains("connector_id"), "got: {error}");

        assert_eq!(
            *harness.state.config.snapshot(),
            before,
            "snapshot untouched"
        );
        assert!(harness.state.engine.list_rules().is_empty());
        assert_eq!(harness.state.config.history_list().len(), history_len);

        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A file or reload entry for a document store refuses an
    /// unsupported pool, pipelining, inactivity or TLS field. The
    /// whole reload is rejected before the store changes.
    #[tokio::test]
    async fn reload_refuses_document_store_io_settings_from_a_file_entry() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;
        let before = (*harness.state.config.snapshot()).clone();
        for (kind, config) in [
            (
                "mongodb",
                json!({"server": "127.0.0.1:27017", "database": "db"}),
            ),
            (
                "couchbase",
                json!({"server": "127.0.0.1:11210", "username": "u"}),
            ),
            ("elasticsearch", json!({"server": "127.0.0.1:9200"})),
        ] {
            for (field, value) in [
                ("ssl", json!(true)),
                ("pool_size", json!(8)),
                ("pipelining", json!(true)),
                ("enable_pipelining", json!(true)),
                ("max_inactive", json!(8)),
            ] {
                let mut snapshot = before.clone();
                let mut connector = config.clone();
                connector[field] = value;
                snapshot
                    .connectors
                    .connectors
                    .push(broker_config::ConnectorEntry {
                        id: format!("mv02c-file-{kind}-{field}"),
                        connector_type: kind.to_string(),
                        enable: true,
                        tenant: "default".to_string(),
                        config: connector.to_string(),
                    });
                let (status, body) = harness
                    .post_auth(
                        "/api/v1/config/reload",
                        json!({"snapshot": snapshot}),
                        &token,
                    )
                    .await;
                assert_eq!(status, 400, "{kind} {field} must refuse: {body}");
                let error = body["error"].as_str().unwrap_or("");
                assert!(error.contains(field), "{kind} {field}: {error}");
                assert_eq!(
                    harness.state.config.snapshot().connectors.connectors.len(),
                    before.connectors.connectors.len(),
                    "{kind} {field} must not enter the store"
                );
            }
        }
        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1-05: a backend rejecting mid-apply rolls every owner back to the
    /// previous snapshot (registry, live auth store and live engine).
    #[tokio::test]
    async fn reload_mid_apply_failure_rolls_back_every_owner() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        // Baseline: one good rule plus one user, live and versioned. The
        // user keeps the auth store non-empty so the post-rollback
        // `authenticate` assertion is meaningful (an empty store is open
        // and allows everything).
        let mut baseline = (*harness.state.config.snapshot()).clone();
        baseline
            .mqtt_users
            .users
            .push(mqtt_user("baseline", b"base-pw"));
        baseline.rules.rules.push(log_rule("good-r1", "ok/#"));
        let (status, _) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": baseline}),
                &token,
            )
            .await;
        assert_eq!(status, 200);
        let history_len = harness.state.config.history_list().len();

        // Candidate: adds a user AND a rule whose filter passes registry
        // validation (non-empty) but the live engine rejects (`#` mid-filter).
        let mut candidate = (*harness.state.config.snapshot()).clone();
        candidate.mqtt_users.users.push(mqtt_user("mallory", b"pw"));
        candidate
            .rules
            .rules
            .push(log_rule("bad-r2", "sport/#/bogus"));
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": candidate}),
                &token,
            )
            .await;
        assert_eq!(
            status, 500,
            "backend rejection must fail the reload: {body}"
        );
        assert!(
            body["error"]
                .as_str()
                .unwrap_or("")
                .contains("rules backend refused"),
            "error names the rejecting backend: {body}"
        );

        // Rollback: the engine holds only the previous rule, the auth store
        // has no trace of the new user, and no version was recorded. The
        // publish path confirms the rollback: ingress through the broker
        // matches only the previous rule.
        struct NullSink2;
        #[async_trait::async_trait]
        impl broker_rules::BrokerSink for NullSink2 {
            async fn publish(
                &self,
                _topic: broker_protocol::Topic,
                _payload: bytes::Bytes,
                _qos: broker_protocol::QoS,
                _retain: bool,
            ) -> Result<(), broker_rules::RuleEngineError> {
                Ok(())
            }
        }
        let sink2: std::sync::Arc<dyn broker_rules::BrokerSink> = std::sync::Arc::new(NullSink2);
        let matched = harness
            .state
            .engine
            .dispatch_ingress(
                &broker_protocol::Topic::new("ok/event").expect("topic"),
                &bytes::Bytes::from_static(b"{}"),
                broker_protocol::QoS::AtMostOnce,
                &sink2,
            )
            .await;
        assert_eq!(matched, 1, "ingress after rollback matches only good-r1");
        let ids: Vec<String> = harness
            .state
            .engine
            .list_rules()
            .iter()
            .map(|rule| rule.id.clone())
            .collect();
        assert_eq!(
            ids,
            vec!["good-r1".to_string()],
            "engine rolled back: {ids:?}"
        );
        assert!(!harness
            .state
            .auth
            .usernames()
            .contains(&"mallory".to_string()));
        assert!(harness
            .state
            .auth
            .usernames()
            .contains(&"baseline".to_string()));
        // Check the history length before exercising the live auth store:
        // a successful legacy SHA-256 verify migrates the hash in-place
        // (migrate_legacy_hash_gated → MemoryAuth::persist →
        // commit_mqtt_users → history.record), which would add a version
        // and is unrelated to the rollback under test.
        assert_eq!(harness.state.config.history_list().len(), history_len);
        use broker_auth::Authenticator as _;
        assert!(harness
            .state
            .auth
            .authenticate("device-9", Some("mallory"), Some(b"pw"))
            .await
            .is_err());
        assert!(harness
            .state
            .auth
            .authenticate("device-9", Some("baseline"), Some(b"base-pw"))
            .await
            .is_ok());
        assert_eq!(harness.state.config.snapshot().rules.rules.len(), 1);
        assert_eq!(harness.state.config.snapshot().mqtt_users.users.len(), 1);

        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1-05: history lists versions (who, when, what changed) and any of
    /// them restores through the same validate-whole path.
    #[tokio::test]
    async fn history_lists_versions_and_restores_an_older_one() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let mut snap_a = (*harness.state.config.snapshot()).clone();
        snap_a.global_zone.max_awaiting_rel = 111;
        snap_a.mqtt_users.users.push(mqtt_user("u1", b"pw1"));
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snap_a, "actor": "op-a", "summary": "set 111 and u1"}),
                &token,
            )
            .await;
        assert_eq!(status, 200);
        let version_a = body["version"].as_u64().expect("version");

        let mut snap_b = (*harness.state.config.snapshot()).clone();
        snap_b.global_zone.max_awaiting_rel = 222;
        snap_b.mqtt_users.users.push(mqtt_user("u2", b"pw2"));
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snap_b, "actor": "op-b", "summary": "set 222 and u2"}),
                &token,
            )
            .await;
        assert_eq!(status, 200);
        assert!(body["version"].as_u64().unwrap() > version_a);

        // List: newest first, with actor, timestamp and per-setting changes.
        let (status, body) = harness.get_auth("/api/v1/config/history", &token).await;
        assert_eq!(status, 200);
        let versions = body["versions"].as_array().expect("versions");
        assert!(versions.len() >= 3, "boot plus two reloads: {versions:?}");
        assert_eq!(versions[0]["actor"], json!("op-b"));
        assert_eq!(versions[1]["actor"], json!("op-a"));
        assert!(versions[0]["timestamp_secs"].is_number());
        let changes = versions[0]["changes"].as_array().expect("changes");
        assert!(
            changes
                .iter()
                .any(|row| row["setting"] == json!("mqtt_users.users[u2]")),
            "history records what changed: {changes:?}"
        );

        // Restore the older version: operator setting rolls back while live
        // mqtt_users (u1 and u2) are preserved.
        let (status, body) = harness
            .post_auth(
                &format!("/api/v1/config/history/{version_a}/restore"),
                json!({}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "restore applies: {body}");
        assert_eq!(
            harness.state.config.snapshot().global_zone.max_awaiting_rel,
            111
        );
        let mut names = harness.state.auth.usernames();
        names.sort();
        assert_eq!(names, vec!["u1".to_string(), "u2".to_string()]);
        assert_eq!(harness.state.config.snapshot().mqtt_users.users.len(), 2);

        // Unknown versions are 404, not 500.
        let (status, _) = harness
            .get_auth("/api/v1/config/history/999999", &token)
            .await;
        assert_eq!(status, 404);

        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1-05: `explain` names the exact layer behind a value for startup
    /// layers (file, fragment, environment, flag, defaults) and for the
    /// runtime version.
    #[tokio::test]
    async fn explain_names_the_layer_behind_each_value() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let config_dir = unique_dir("explain-cfg");
        std::fs::create_dir_all(config_dir.join("conf.d")).expect("conf.d");
        std::fs::write(
            config_dir.join("indra.toml"),
            "[node]\nid = \"file-node\"\n[auth]\nallow_anonymous = true\n",
        )
        .expect("main file");
        std::fs::write(
            config_dir.join("conf.d").join("10-x.toml"),
            "[logging]\nlevel = \"debug\"\n",
        )
        .expect("fragment");
        let layered = broker_config::layers::load_layered_with_env(
            &config_dir,
            &[(
                "INDRA_SESSION__MAX_QOS0_BACKLOG".to_string(),
                "7".to_string(),
            )],
            &broker_config::layers::CliOverrides {
                node_id: Some("flag-node".to_string()),
                ..Default::default()
            },
        )
        .expect("layered config");
        *harness.state.startup_config.write().expect("startup lock") = Some(Arc::new(layered));

        // Flag wins over every lower layer and says so.
        let (status, body) = harness
            .get_auth("/api/v1/config/explain?key=node.id", &token)
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["value"], json!("\"flag-node\""));
        assert!(
            body["layer"].as_str().unwrap().contains("--node-id"),
            "got: {body}"
        );

        // Main file by path.
        let (status, body) = harness
            .get_auth("/api/v1/config/explain?key=auth.allow_anonymous", &token)
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["value"], json!("true"));
        assert!(
            body["layer"].as_str().unwrap().contains("indra.toml"),
            "got: {body}"
        );

        // Fragment by file name.
        let (status, body) = harness
            .get_auth("/api/v1/config/explain?key=logging.level", &token)
            .await;
        assert_eq!(status, 200);
        assert!(
            body["layer"].as_str().unwrap().contains("10-x.toml"),
            "got: {body}"
        );

        // Environment variable by name.
        let (status, body) = harness
            .get_auth(
                "/api/v1/config/explain?key=session.max_qos0_backlog",
                &token,
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["value"], json!("7"));
        assert!(
            body["layer"]
                .as_str()
                .unwrap()
                .contains("INDRA_SESSION__MAX_QOS0_BACKLOG"),
            "got: {body}"
        );

        // Nothing set it: built-in defaults.
        let (status, body) = harness
            .get_auth(
                "/api/v1/config/explain?key=session.keep_alive_grace",
                &token,
            )
            .await;
        assert_eq!(status, 200);
        assert!(
            body["layer"]
                .as_str()
                .unwrap()
                .contains("built-in defaults"),
            "got: {body}"
        );

        // Runtime layer: reload a user, then explain names the version.
        let mut snapshot = (*harness.state.config.snapshot()).clone();
        snapshot
            .mqtt_users
            .users
            .push(mqtt_user("explained", b"pw"));
        let (status, reload) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snapshot}),
                &token,
            )
            .await;
        assert_eq!(status, 200);
        let version = reload["version"].as_u64().expect("version");
        let (status, body) = harness
            .get_auth(
                "/api/v1/config/explain?key=mqtt_users.users.explained",
                &token,
            )
            .await;
        assert_eq!(status, 200, "registry key explains: {body}");
        assert!(
            body["layer"]
                .as_str()
                .unwrap()
                .contains(&format!("runtime version {version}")),
            "got: {body}"
        );

        // Unknown keys are 404.
        let (status, _) = harness
            .get_auth("/api/v1/config/explain?key=no.such.key", &token)
            .await;
        assert_eq!(status, 404);

        std::fs::remove_dir_all(&config_dir).ok();
        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1-05: secrets resolve at use time and never appear in plaintext in
    /// logs, exports, `explain` output or API responses (asserted by
    /// scanning the actual outputs).
    #[tokio::test]
    async fn secrets_resolve_at_use_and_never_leak_into_outputs() {
        const SECRET: &str = "topsecret-m105-7f2a";
        std::env::set_var("M105_TEST_SECRET", SECRET);
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        // A secret reference authenticates through the snapshot reload
        // path (not `add_user` directly): the CONNECT path resolves the
        // reference at use time.
        let mut secret_snapshot = (*harness.state.config.snapshot()).clone();
        secret_snapshot
            .mqtt_users
            .users
            .push(broker_config::MqttUser {
                username: "suser".to_string(),
                password_hash: "env:M105_TEST_SECRET".to_string(),
                max_connections: None,
                max_publish_rate: None,
                max_publish_burst: None,
            });
        let (status, reload_body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": secret_snapshot}),
                &token,
            )
            .await;
        assert_eq!(
            status, 200,
            "secret-bearing user reload applies: {reload_body}"
        );
        use broker_auth::Authenticator as _;
        assert!(harness
            .state
            .auth
            .authenticate("device-1", Some("suser"), Some(SECRET.as_bytes()))
            .await
            .is_ok());
        assert!(harness
            .state
            .auth
            .authenticate("device-1", Some("suser"), Some(b"wrong"))
            .await
            .is_err());

        // Explain over a secret-typed setting shows the reference marker.
        let layered = broker_config::layers::load_layered_with_env(
            &unique_dir("explain-secret"),
            &[(
                "INDRA_LDAP__BIND_PASSWORD".to_string(),
                "env:M105_TEST_SECRET".to_string(),
            )],
            &broker_config::layers::CliOverrides::default(),
        )
        .expect("layered config");
        *harness.state.startup_config.write().expect("startup lock") = Some(Arc::new(layered));
        let (status, body) = harness
            .get_auth("/api/v1/config/explain?key=ldap.bind_password", &token)
            .await;
        assert_eq!(status, 200);
        let explain_text = serde_json::to_string(&body).expect("encode");

        // A connector holding a secret reference reloads, versions and
        // diffs without the value.
        let mut snapshot = (*harness.state.config.snapshot()).clone();
        snapshot
            .connectors
            .connectors
            .push(broker_config::ConnectorEntry {
                id: "c-secret".to_string(),
                connector_type: "webhook".to_string(),
                enable: false,
                tenant: "default".to_string(),
                config: "env:M105_TEST_SECRET".to_string(),
            });
        let (status, reload) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snapshot}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "secret-bearing reload applies: {reload}");
        let version = reload["version"].as_u64().expect("version");
        let (status, history) = harness
            .get_auth(&format!("/api/v1/config/history/{version}"), &token)
            .await;
        assert_eq!(status, 200);
        let history_text = serde_json::to_string(&history).expect("encode");
        let (status, diffed) = harness
            .post_auth(
                "/api/v1/config/diff",
                json!({"snapshot": (*harness.state.config.snapshot()).clone()}),
                &token,
            )
            .await;
        assert_eq!(status, 200);
        let diff_text = serde_json::to_string(&diffed).expect("encode");
        let (status, users) = harness.get_auth("/api/v1/auth/users", &token).await;
        assert_eq!(status, 200);
        let users_text = serde_json::to_string(&users).expect("encode");

        // The persisted registry file and the connector list are observable
        // exports too: neither may hold the value (the snapshot keeps the
        // reference form only).
        let data_dir = harness.state.config.dir().to_path_buf();
        let state_text = std::fs::read_to_string(data_dir.join(broker_config::STATE_FILE_NAME))
            .expect("state.toml readable");
        let (status, connectors) = harness.get_auth("/api/v1/connectors", &token).await;
        assert_eq!(status, 200);
        let connectors_text = serde_json::to_string(&connectors).expect("encode");
        // Boot-style log lines redact through the same helper the kernel
        // uses for directory secrets; the emitted line names the reference.
        let log_line = format!(
            "LDAP directory authentication enabled for ldap://127.0.0.1:389 (bind password {})",
            broker_config::secrets::redact_value("env:M105_TEST_SECRET")
        );

        for (name, text) in [
            ("explain", explain_text.as_str()),
            ("history", history_text.as_str()),
            ("diff", diff_text.as_str()),
            ("users", users_text.as_str()),
            ("state.toml", state_text.as_str()),
            ("connectors", connectors_text.as_str()),
            ("logs", log_line.as_str()),
        ] {
            assert!(
                !text.contains(SECRET),
                "{name} leaks the secret value: {text}"
            );
        }
        assert!(
            connectors_text.contains("redacted:env:M105_TEST_SECRET"),
            "connector list marks the reference: {connectors_text}"
        );
        assert!(
            explain_text.contains("redacted:env:M105_TEST_SECRET"),
            "explain marks the reference: {explain_text}"
        );
        assert!(
            history_text.contains("redacted"),
            "history marks the reference: {history_text}"
        );

        // A `file:` reference authenticates through the same broker reload
        // path (CONNECT-time authentication resolves the file at use time),
        // and no observable output holds the value.
        const FILE_SECRET: &str = "filesecret-m105-4b1c";
        let secret_dir = unique_dir("m105-file-secret");
        std::fs::create_dir_all(&secret_dir).expect("secret dir");
        let secret_path = secret_dir.join("pw");
        std::fs::write(&secret_path, format!("{FILE_SECRET}\n")).expect("write secret file");
        let file_reference = format!("file:{}", secret_path.display());
        let mut file_snapshot = (*harness.state.config.snapshot()).clone();
        file_snapshot
            .mqtt_users
            .users
            .push(broker_config::MqttUser {
                username: "fuser".to_string(),
                password_hash: file_reference.clone(),
                max_connections: None,
                max_publish_rate: None,
                max_publish_burst: None,
            });
        let (status, file_reload) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": file_snapshot}),
                &token,
            )
            .await;
        assert_eq!(
            status, 200,
            "file-backed secret reload applies through broker: {file_reload}"
        );
        assert!(harness
            .state
            .auth
            .authenticate("device-1", Some("fuser"), Some(FILE_SECRET.as_bytes()))
            .await
            .is_ok());
        assert!(harness
            .state
            .auth
            .authenticate("device-1", Some("fuser"), Some(b"wrong"))
            .await
            .is_err());
        let (status, users_after_file) = harness.get_auth("/api/v1/auth/users", &token).await;
        assert_eq!(status, 200);
        let users_file_text = serde_json::to_string(&users_after_file).expect("encode");
        assert!(
            !users_file_text.contains(FILE_SECRET),
            "user list leaks file secret: {users_file_text}"
        );
        let state_after_file =
            std::fs::read_to_string(data_dir.join(broker_config::STATE_FILE_NAME))
                .expect("state.toml readable");
        assert!(
            !state_after_file.contains(FILE_SECRET),
            "state.toml leaks file secret: {state_after_file}"
        );
        assert!(
            !state_after_file.contains(SECRET),
            "state.toml leaks env secret after file reload: {state_after_file}"
        );
        // Keep the file-backed secret readable for the validate-200 sanity
        // check below: the running snapshot still holds its `file:` reference
        // and whole-config validation fails closed on unreadable secrets, so
        // deleting the file first would make even the unchanged snapshot
        // fail validation. Cleanup happens at the end of the test.

        // A missing secret fails closed naming the reference, never the value:
        // both whole validation and the reload path reject it (never 200
        // with a locked account), and the direct password path does too.
        let missing = "env:M105_TEST_DEFINITELY_UNSET_9F3A";
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/validate",
                json!({"snapshot": (*harness.state.config.snapshot()).clone()}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "validate endpoint itself works: {body}");
        let mut missing_snapshot = (*harness.state.config.snapshot()).clone();
        missing_snapshot
            .mqtt_users
            .users
            .push(broker_config::MqttUser {
                username: "ghost".to_string(),
                password_hash: missing.to_string(),
                max_connections: None,
                max_publish_rate: None,
                max_publish_burst: None,
            });
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/validate",
                json!({"snapshot": missing_snapshot}),
                &token,
            )
            .await;
        assert_eq!(status, 400, "validate must reject missing secret: {body}");
        assert!(
            body["error"].as_str().unwrap_or("").contains(missing),
            "validate error names the reference: {body}"
        );
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": missing_snapshot}),
                &token,
            )
            .await;
        assert!(
            status == 400 || status == 500,
            "reload must fail closed on missing secret, got {status}: {body}"
        );
        assert!(
            serde_json::to_string(&body)
                .unwrap_or_default()
                .contains(missing),
            "reload error names the reference: {body}"
        );
        assert!(
            !harness
                .state
                .auth
                .usernames()
                .contains(&"ghost".to_string()),
            "missing secret must not leave a user behind"
        );
        let err = harness
            .state
            .auth
            .add_user("ghost", missing.as_bytes())
            .expect_err("missing secret must fail closed");
        assert!(err.to_string().contains(missing));

        std::env::remove_var("M105_TEST_SECRET");
        std::fs::remove_dir_all(&secret_dir).ok();
        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// M1-05: runtime changes persist in the kernel data directory; files
    /// under the operator config directory are never rewritten.
    #[tokio::test]
    async fn runtime_persists_in_data_dir_and_never_rewrites_operator_files() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let config_dir = unique_dir("opfiles");
        std::fs::create_dir_all(config_dir.join("conf.d")).expect("conf.d");
        std::fs::write(config_dir.join("indra.toml"), "[node]\nid = \"op-node\"\n")
            .expect("main file");
        let mut before: Vec<String> = std::fs::read_dir(&config_dir)
            .expect("read config dir")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        before.sort();

        let mut snapshot = (*harness.state.config.snapshot()).clone();
        snapshot.rules.rules.push(log_rule("persist-r1", "p/#"));
        let (status, _) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snapshot}),
                &token,
            )
            .await;
        assert_eq!(status, 200);

        // Operator files untouched: same names, same bytes.
        let mut after: Vec<String> = std::fs::read_dir(&config_dir)
            .expect("read config dir")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        after.sort();
        assert_eq!(after, before, "no file may be added or removed");
        assert_eq!(after, vec!["conf.d".to_string(), "indra.toml".to_string()]);
        assert_eq!(
            std::fs::read_to_string(config_dir.join("indra.toml")).expect("read back"),
            "[node]\nid = \"op-node\"\n"
        );

        // Runtime state lives beside the registry: reload survives a restart.
        let data_dir = harness.state.config.dir().to_path_buf();
        assert!(data_dir.join(broker_config::STATE_FILE_NAME).is_file());
        assert!(data_dir
            .join(broker_config::runtime::HISTORY_FILE_NAME)
            .is_file());
        let reloaded =
            ConfigRegistry::load(&data_dir).expect("data dir reloads after runtime change");
        assert_eq!(
            reloaded.snapshot().rules.rules.len(),
            1,
            "runtime change survives restart"
        );
        assert!(
            !reloaded.history_list().is_empty(),
            "history survives restart"
        );

        std::fs::remove_dir_all(&config_dir).ok();
        std::fs::remove_dir_all(&data_dir).ok();
    }

    /// SB-27 reload keeps a stored pending record and raises its alarm.
    /// The reload, a rolled-back bad change and a history restore all
    /// keep the record. The API and the alarm name it.
    #[tokio::test]
    async fn sb27_reload_keeps_pending_mysql_and_restores_history() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;
        let mut snapshot = (*harness.state.config.snapshot()).clone();
        snapshot
            .connectors
            .connectors
            .push(broker_config::ConnectorEntry {
                id: "sb27-mysql".to_string(),
                connector_type: "cassandra".to_string(),
                enable: true,
                tenant: "default".to_string(),
                config: "{}".to_string(),
            });
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snapshot, "actor": "tester", "summary": "add pending cassandra"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "reload keeps pending record: {body}");
        let pending = body["pending_live"].as_array().expect("pending list");
        assert!(pending.iter().any(|id| id == "sb27-mysql"), "{body:?}");
        let (status, connectors) = harness.get_auth("/api/v1/connectors", &token).await;
        assert_eq!(status, 200);
        let row = connectors
            .as_array()
            .expect("connector list")
            .iter()
            .find(|row| row["id"] == json!("sb27-mysql"))
            .expect("pending record stays listed");
        assert_eq!(row["status"], json!("disconnected"));
        let (status, alarms) = harness.get_auth("/api/v1/alarms", &token).await;
        assert_eq!(status, 200);
        let names: Vec<&str> = alarms["data"]
            .as_array()
            .expect("alarm rows")
            .iter()
            .filter_map(|row| row["name"].as_str())
            .collect();
        assert!(
            names.contains(&"connector_unavailable:sb27-mysql"),
            "{names:?}"
        );
        let history_len = harness.state.config.history_list().len();
        let mut bad = (*harness.state.config.snapshot()).clone();
        bad.connectors
            .connectors
            .push(broker_config::ConnectorEntry {
                id: "sb27-bad".to_string(),
                connector_type: "not-a-connector".to_string(),
                enable: true,
                tenant: "default".to_string(),
                config: String::new(),
            });
        let (status, _) = harness
            .post_auth("/api/v1/config/reload", json!({"snapshot": bad}), &token)
            .await;
        assert_eq!(status, 400, "bad change rolls back");
        assert!(
            harness
                .state
                .config
                .snapshot()
                .connectors
                .connectors
                .iter()
                .any(|entry| entry.id == "sb27-mysql"),
            "rollback keeps the pending record"
        );
        assert_eq!(harness.state.config.history_list().len(), history_len);
        let (status, history) = harness.get_auth("/api/v1/config/history", &token).await;
        assert_eq!(status, 200);
        let id = history["versions"]
            .as_array()
            .expect("versions")
            .first()
            .expect("one version")
            .get("id")
            .and_then(|id| id.as_u64())
            .expect("version id");
        let (status, body) = harness
            .post_auth(
                &format!("/api/v1/config/history/{id}/restore"),
                json!({"actor": "tester"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "restore keeps pending record: {body}");
        assert!(
            harness
                .state
                .config
                .snapshot()
                .connectors
                .connectors
                .iter()
                .any(|entry| entry.id == "sb27-mysql"),
            "restored snapshot keeps the record"
        );
        let (status, alarms) = harness.get_auth("/api/v1/alarms", &token).await;
        assert_eq!(status, 200);
        let names: Vec<&str> = alarms["data"]
            .as_array()
            .expect("alarm rows")
            .iter()
            .filter_map(|row| row["name"].as_str())
            .collect();
        assert!(
            names.contains(&"connector_unavailable:sb27-mysql"),
            "{names:?}"
        );
        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A reload that cannot rebuild an action sink keeps the previous
    /// registered sink and its delivery. The reload still commits the
    /// connector document.
    #[tokio::test]
    async fn reload_rebuild_failure_keeps_the_previous_action_sink() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("receiver binds");
        let address = listener.local_addr().expect("receiver address");
        let delivered = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&delivered);
        let receiver = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let count = Arc::clone(&count);
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    loop {
                        let mut byte = [0_u8; 1];
                        if socket.read_exact(&mut byte).await.is_err() {
                            return;
                        }
                        head.push(byte[0]);
                        if head.ends_with(b"\r\n\r\n") {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&head).into_owned();
                    let length: usize = text
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse().ok())
                        })
                        .flatten()
                        .unwrap_or(0);
                    let mut body = vec![0_u8; length];
                    let _ = socket.read_exact(&mut body).await;
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                        )
                        .await;
                    count.fetch_add(1, Ordering::SeqCst);
                });
            }
        });

        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;
        let (status, body) = harness
            .send(
                "PUT",
                "/api/v1/rule_engine",
                Some(json!({"ssrf": {"enable": true, "allow_cidrs": ["127.0.0.1/32"]}})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 200, "allow loopback ssrf: {body}");
        let secret_dir = unique_dir("mv01-reload-secret");
        std::fs::create_dir_all(&secret_dir).expect("secret dir");
        let secret = secret_dir.join("url");
        std::fs::write(&secret, format!("http://{address}")).expect("secret file");
        let (status, body) = harness
            .post_auth(
                "/api/v1/connectors",
                json!({
                    "name": "mv01-reload-link",
                    "type": "webhook",
                    "url": format!("file:{}", secret.display()),
                }),
                &token,
            )
            .await;
        assert_eq!(status, 201, "connector create: {body}");
        let (status, body) = harness
            .post_auth(
                "/api/v1/actions",
                json!({
                    "name": "mv01-reload-action",
                    "type": "webhook",
                    "connector": "mv01-reload-link",
                    "parameters": {"path": "/reload"},
                }),
                &token,
            )
            .await;
        assert_eq!(status, 201, "action create: {body}");
        let (status, body) = harness
            .post_auth(
                "/api/v1/rules",
                json!({
                    "id": "mv01-reload-rule",
                    "sql": "SELECT * FROM \"mv01/reload\"",
                    "actions": ["mv01-reload-action"],
                }),
                &token,
            )
            .await;
        assert_eq!(status, 201, "rule create: {body}");
        let (status, body) = harness
            .post_auth(
                "/api/v1/publish",
                json!({"topic": "mv01/reload", "payload": "one"}),
                &token,
            )
            .await;
        assert!(status == 200 || status == 202, "publish: {body}");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        while delivered.load(Ordering::SeqCst) < 1 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the old sink delivers before the reload"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let mut snapshot = (*harness.state.config.snapshot()).clone();
        // The v5 rule names the action dispatch key, which the whole-config
        // validator does not list as a connector. Remove it for the reload
        // and create it again through the API after the reload.
        snapshot
            .rules
            .rules
            .retain(|rule| rule.id != "mv01-reload-rule");
        std::fs::remove_file(&secret).expect("remove the secret");
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snapshot}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "the reload itself commits: {body}");
        let (status, body) = harness
            .post_auth(
                "/api/v1/rules",
                json!({
                    "id": "mv01-reload-rule",
                    "sql": "SELECT * FROM \"mv01/reload\"",
                    "actions": ["mv01-reload-action"],
                }),
                &token,
            )
            .await;
        assert_eq!(status, 201, "rule re-create: {body}");
        let (status, body) = harness
            .get_auth("/api/v1/actions/mv01-reload-action", &token)
            .await;
        assert_eq!(status, 200, "the action stays readable: {body}");
        assert_eq!(
            body["status"], "disconnected",
            "the rebuild failure reports the missing reference: {body}"
        );
        let (status, body) = harness
            .post_auth(
                "/api/v1/publish",
                json!({"topic": "mv01/reload", "payload": "two"}),
                &token,
            )
            .await;
        assert!(status == 200 || status == 202, "publish: {body}");
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        while delivered.load(Ordering::SeqCst) < 2 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the previous sink still delivers after the failed rebuild"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        receiver.abort();
        std::fs::remove_dir_all(&secret_dir).ok();
    }

    #[tokio::test]
    async fn reload_and_restore_refuse_admin_role_or_scope_change_without_full_admin() {
        let harness = Harness::start().await;
        let mut candidate = (*harness.state.config.snapshot()).clone();
        candidate.admin_users.users.push(broker_config::AdminUser {
            username: "escalated".to_string(),
            password_hash: "$2b$12$000000000000000000000u0000000000000000000000000000000"
                .to_string(),
            role: "administrator".to_string(),
            description: String::new(),
            must_change_password: false,
            scopes: None,
            mfa_enabled: false,
            mfa_secret: String::new(),
            mfa_last_step: None,
        });
        let err = apply_candidate(
            &harness.state,
            &candidate,
            "scoped-admin",
            "escalate",
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(err.status(), StatusCode::FORBIDDEN);
    }

    /// DF-20: whole-config validation rejects invalid retainer settings, and
    /// both reload and history restore reconcile `FullSnapshot.retainer` into
    /// the live `RetainerConfigStore` (including its atomic `enable` gate).
    #[tokio::test]
    async fn reload_and_restore_reconcile_retainer_and_reject_invalid_retainer() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let (status, initial) = harness.get_auth("/api/v1/mqtt/retainer", &token).await;
        assert_eq!(status, 200);
        assert_eq!(initial["enable"], json!(true));
        assert_eq!(initial["max_payload_size"], json!("1MB"));
        assert!(harness.state.retainer_config.is_enabled());

        // Whole-config validate and reload must reject invalid retainer settings.
        let mut invalid = (*harness.state.config.snapshot()).clone();
        invalid.retainer.backend.storage_type = "disc".to_string();
        invalid.retainer.msg_clear_limit = 0;

        let (status, err_val) = harness
            .post_auth(
                "/api/v1/config/validate",
                json!({"snapshot": invalid}),
                &token,
            )
            .await;
        assert_eq!(
            status, 400,
            "validate must reject invalid retainer: {err_val}"
        );

        let (status, err_rel) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": invalid, "actor": "op", "summary": "bad retainer"}),
                &token,
            )
            .await;
        assert_eq!(
            status, 400,
            "reload must reject invalid retainer: {err_rel}"
        );
        assert!(harness.state.retainer_config.is_enabled());

        // Reload version A: disable retainer and raise payload/message caps.
        let mut snap_a = (*harness.state.config.snapshot()).clone();
        snap_a.retainer.enable = false;
        snap_a.retainer.max_payload_size = "2MB".to_string();
        snap_a.retainer.backend.max_retained_messages = 42;
        let (status, body_a) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snap_a, "actor": "op-a", "summary": "disable retainer"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "reload A must succeed: {body_a}");
        let version_a = body_a["version"].as_u64().expect("version A");

        let (status, after_a) = harness.get_auth("/api/v1/mqtt/retainer", &token).await;
        assert_eq!(status, 200);
        assert_eq!(after_a["enable"], json!(false));
        assert_eq!(after_a["max_payload_size"], json!("2MB"));
        assert_eq!(after_a["backend"]["max_retained_messages"], json!(42));
        assert!(!harness.state.retainer_config.is_enabled());

        // Reload version B: re-enable retainer with different caps.
        let mut snap_b = (*harness.state.config.snapshot()).clone();
        snap_b.retainer.enable = true;
        snap_b.retainer.max_payload_size = "4MB".to_string();
        snap_b.retainer.backend.max_retained_messages = 7;
        let (status, body_b) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snap_b, "actor": "op-b", "summary": "re-enable retainer"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "reload B must succeed: {body_b}");
        let (status, after_b) = harness.get_auth("/api/v1/mqtt/retainer", &token).await;
        assert_eq!(status, 200);
        assert_eq!(after_b["enable"], json!(true));
        assert_eq!(after_b["max_payload_size"], json!("4MB"));
        assert!(harness.state.retainer_config.is_enabled());

        // Restore version A: live retainer store and atomic gate must reconcile back.
        let (status, body_rst) = harness
            .post_auth(
                &format!("/api/v1/config/history/{version_a}/restore"),
                json!({}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "restore A must succeed: {body_rst}");

        let (status, restored) = harness.get_auth("/api/v1/mqtt/retainer", &token).await;
        assert_eq!(status, 200);
        assert_eq!(restored["enable"], json!(false));
        assert_eq!(restored["max_payload_size"], json!("2MB"));
        assert_eq!(restored["backend"]["max_retained_messages"], json!(42));
        assert!(!harness.state.retainer_config.is_enabled());

        let dir = harness.state.config.dir().to_path_buf();
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn reload_with_empty_admin_snapshot_cannot_restore_default_password_after_initial_seed() {
        let dir = unique_dir("initial-admin-persist");
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("load registry"));
        assert!(registry.snapshot().admin_users.users.is_empty());

        let persisted = crate::admin_users::AdminUsers::persist_initial_admin_password(
            &registry,
            "Str0ngPass1",
        )
        .expect("persist initial password");
        assert!(persisted);
        assert_eq!(registry.snapshot().admin_users.users.len(), 1);

        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let state = ApiState::new(
            Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest)),
            Arc::new(SessionManager::new()),
            Arc::new(SubscriptionRouter::new()),
            Arc::new(Metrics::new()),
            Arc::new(MemoryAuth::new()),
            Arc::new(ConnTable::default()),
            Arc::clone(&registry),
            "test-node".to_string(),
            tx,
        );
        assert!(state.admin_users.verify_password("admin", "Str0ngPass1"));
        assert!(!state.admin_users.verify_password("admin", "public"));

        // Reloading with an empty admin_users list must be rejected.
        let mut empty_admin_candidate = (*state.config.snapshot()).clone();
        empty_admin_candidate.admin_users.users.clear();
        empty_admin_candidate.retainer.enable = false;
        assert!(
            apply_candidate(&state, &empty_admin_candidate, "admin", "reload", true)
                .await
                .is_err(),
            "empty admin_users reload must be rejected"
        );
        assert!(state.admin_users.verify_password("admin", "Str0ngPass1"));
        assert!(!state.admin_users.verify_password("admin", "public"));

        // Reloading an unrelated setting from the persisted snapshot keeps the seeded password.
        let mut valid_candidate = (*state.config.snapshot()).clone();
        valid_candidate.retainer.enable = false;
        apply_candidate(&state, &valid_candidate, "admin", "reload", true)
            .await
            .expect("valid reload succeeds");
        assert!(state.admin_users.verify_password("admin", "Str0ngPass1"));
        assert!(!state.admin_users.verify_password("admin", "public"));

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn reload_validates_fences_preserves_and_removes_tenant_quotas() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let (status, body) = harness
            .post_auth("/api/v1/mt/ns/acme", json!({}), &token)
            .await;
        assert_eq!(status, 204, "create namespace: {body}");

        let (status, body) = harness
            .send(
                "PUT",
                "/api/v1/tenants/acme/limits",
                Some(json!({"max_connections": 0, "version": 10})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 200, "seed tenant limit: {body}");
        let (status, body) = harness
            .send(
                "PUT",
                "/api/v1/tenants/default/limits",
                Some(json!({"max_connections": 20, "version": 5})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 200, "seed default limit: {body}");

        let history_len = harness.state.config.history_list().len();

        // Stale candidate quota returns 409 and leaves live state and history untouched.
        let mut stale = (*harness.state.config.snapshot()).clone();
        stale
            .namespaces
            .namespaces
            .iter_mut()
            .find(|ns| ns.name == "acme")
            .expect("acme present")
            .config_json = r#"{"quota":{"max_connections":1,"version":1}}"#.to_string();
        let (status, body) = harness
            .post_auth("/api/v1/config/reload", json!({"snapshot": stale}), &token)
            .await;
        assert_eq!(status, 409, "stale reload must fail: {body}");
        assert_eq!(body["current_version"], 10);
        assert_eq!(body["provided_version"], 1);
        assert_eq!(harness.state.config.history_list().len(), history_len);
        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("acme"),
            Some((
                broker_session::tenant_limits::TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
                Some(10),
            ))
        );

        // Malformed candidate quota returns 400 and leaves live state and history untouched.
        let mut malformed = (*harness.state.config.snapshot()).clone();
        malformed
            .namespaces
            .namespaces
            .iter_mut()
            .find(|ns| ns.name == "acme")
            .expect("acme present")
            .config_json =
            r#"{"quota":{"max_connections":"not-a-limit","version":11}}"#.to_string();
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": malformed}),
                &token,
            )
            .await;
        assert_eq!(status, 400, "malformed reload must fail: {body}");
        assert_eq!(harness.state.config.history_list().len(), history_len);
        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("acme"),
            Some((
                broker_session::tenant_limits::TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
                Some(10),
            ))
        );

        // Malformed default_quota returns 400; stale default_quota returns 409.
        let mut bad_default = (*harness.state.config.snapshot()).clone();
        bad_default.namespaces.default_quota = Some(r#"{"max_connections":"bad"}"#.to_string());
        let (status, _) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": bad_default}),
                &token,
            )
            .await;
        assert_eq!(status, 400);

        let mut stale_default = (*harness.state.config.snapshot()).clone();
        stale_default.namespaces.default_quota =
            Some(r#"{"max_connections":30,"version":4}"#.to_string());
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": stale_default}),
                &token,
            )
            .await;
        assert_eq!(status, 409, "stale default reload must fail: {body}");
        assert_eq!(body["current_version"], 5);
        assert_eq!(body["provided_version"], 4);

        // Omitted version preserves live fences in memory and persisted snapshot.
        let mut omitted = (*harness.state.config.snapshot()).clone();
        omitted.namespaces.default_quota = Some(r#"{"max_connections":25}"#.to_string());
        omitted
            .namespaces
            .namespaces
            .iter_mut()
            .find(|ns| ns.name == "acme")
            .expect("acme present")
            .config_json = r#"{"quota":{"max_connections":2}}"#.to_string();
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": omitted}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "omitted-version reload succeeds: {body}");
        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("acme"),
            Some((
                broker_session::tenant_limits::TenantQuota {
                    max_connections: Some(2),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
                Some(10),
            ))
        );
        let persisted_snap = harness.state.config.snapshot();
        let persisted_acme = persisted_snap
            .namespaces
            .namespaces
            .iter()
            .find(|ns| ns.name == "acme")
            .expect("acme persisted");
        let parsed_acme: Value =
            serde_json::from_str(&persisted_acme.config_json).expect("persisted acme json");
        assert_eq!(parsed_acme["quota"]["version"], 10);
        let parsed_default: Value = serde_json::from_str(
            persisted_snap
                .namespaces
                .default_quota
                .as_deref()
                .expect("default_quota persisted"),
        )
        .expect("persisted default json");
        assert_eq!(parsed_default["version"], 5);

        let (status, _) = harness
            .send(
                "PUT",
                "/api/v1/tenants/acme/limits",
                Some(json!({"max_connections": 9, "version": 9})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 409, "preserved fence rejects older PUT");

        // Removing a namespace from an accepted snapshot clears its runtime quota.
        let mut removed = (*harness.state.config.snapshot()).clone();
        removed.namespaces.namespaces.retain(|ns| ns.name != "acme");
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": removed}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "removal reload succeeds: {body}");
        assert!(harness
            .state
            .tenant_quotas
            .get_entry_snapshot("acme")
            .is_none());
    }

    #[tokio::test]
    async fn restore_preserves_live_namespaces_and_quota_fence() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let (status, _) = harness
            .post_auth("/api/v1/mt/ns/acme", json!({}), &token)
            .await;
        assert_eq!(status, 204);

        // Record a history version with omitted quota version and operator setting 111.
        let mut v1_snap = (*harness.state.config.snapshot()).clone();
        v1_snap.global_zone.max_awaiting_rel = 111;
        v1_snap
            .namespaces
            .namespaces
            .iter_mut()
            .find(|ns| ns.name == "acme")
            .expect("acme present")
            .config_json = r#"{"quota":{"max_connections":3}}"#.to_string();
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": v1_snap}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "seed v1: {body}");
        let v1_id = body["version"].as_u64().expect("version id");

        // Record a history version with explicit stale version 1 and operator setting 222.
        let mut stale_v_snap = (*harness.state.config.snapshot()).clone();
        stale_v_snap.global_zone.max_awaiting_rel = 222;
        stale_v_snap
            .namespaces
            .namespaces
            .iter_mut()
            .find(|ns| ns.name == "acme")
            .expect("acme present")
            .config_json = r#"{"quota":{"max_connections":7,"version":1}}"#.to_string();
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": stale_v_snap}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "seed stale version history: {body}");
        let stale_id = body["version"].as_u64().expect("stale version id");

        // Advance live policy to version 10.
        let (status, _) = harness
            .send(
                "PUT",
                "/api/v1/tenants/acme/limits",
                Some(json!({"max_connections": 0, "version": 10})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 200);

        // Restoring the stale version succeeds and preserves live namespaces
        // and quota policy (version 10) instead of overwriting them.
        let (status, body) = harness
            .post_auth(
                &format!("/api/v1/config/history/{stale_id}/restore"),
                json!({"actor": "tester"}),
                &token,
            )
            .await;
        assert_eq!(
            status, 200,
            "restore preserving live namespaces must succeed: {body}"
        );
        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("acme"),
            Some((
                broker_session::tenant_limits::TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
                Some(10),
            ))
        );

        // Restoring the older version rolls back operator settings while
        // keeping live namespace quota (max_connections 0, version 10).
        let (status, body) = harness
            .post_auth(
                &format!("/api/v1/config/history/{v1_id}/restore"),
                json!({"actor": "tester"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "older version restore succeeds: {body}");
        assert_eq!(
            harness.state.config.snapshot().global_zone.max_awaiting_rel,
            111
        );
        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("acme"),
            Some((
                broker_session::tenant_limits::TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
                Some(10),
            ))
        );
        let persisted_acme = harness
            .state
            .config
            .snapshot()
            .namespaces
            .namespaces
            .iter()
            .find(|ns| ns.name == "acme")
            .expect("acme persisted")
            .config_json
            .clone();
        let parsed: Value = serde_json::from_str(&persisted_acme).expect("valid json");
        assert_eq!(parsed["quota"]["max_connections"], 0);
        assert_eq!(parsed["quota"]["version"], 10);

        let (status, _) = harness
            .send(
                "PUT",
                "/api/v1/tenants/acme/limits",
                Some(json!({"max_connections": 9, "version": 9})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 409, "preserved fence rejects older PUT");
    }

    #[tokio::test]
    async fn reload_persistence_failure_rolls_back_without_mutating_quotas() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let (status, body) = harness
            .post_auth("/api/v1/mt/ns/acme", json!({}), &token)
            .await;
        assert_eq!(status, 204, "create namespace: {body}");

        let (status, body) = harness
            .send(
                "PUT",
                "/api/v1/tenants/acme/limits",
                Some(json!({"max_connections": 5, "version": 10})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 200, "seed tenant limit: {body}");

        let history_len = harness.state.config.history_list().len();
        let prev_max_inflight = harness.state.sessions.max_qos1_inflight();
        let prev_snap_max_inflight = harness.state.config.snapshot().global_zone.max_inflight;
        let prev_ns = harness
            .state
            .namespaces
            .get("acme")
            .expect("acme namespace")
            .config
            .clone();
        let prev_quota = harness.state.tenant_quotas.get_entry_snapshot("acme");
        assert_eq!(
            prev_quota,
            Some((
                broker_session::tenant_limits::TenantQuota {
                    max_connections: Some(5),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
                Some(10),
            ))
        );

        let mut candidate = (*harness.state.config.snapshot()).clone();
        candidate.global_zone.max_inflight = prev_snap_max_inflight.saturating_add(7);
        candidate
            .namespaces
            .namespaces
            .iter_mut()
            .find(|ns| ns.name == "acme")
            .expect("acme present")
            .config_json = r#"{"quota":{"max_connections":42,"version":11}}"#.to_string();

        // Replace state.toml with a directory so commit_whole's atomic rename
        // fails with EISDIR even when tests run as root.
        let state_path = harness
            .state
            .config
            .dir()
            .join(broker_config::STATE_FILE_NAME);
        let backup_bytes = std::fs::read(&state_path).expect("read state.toml");
        std::fs::remove_file(&state_path).expect("remove state.toml");
        std::fs::create_dir(&state_path).expect("replace state.toml with dir");

        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": candidate}),
                &token,
            )
            .await;

        let _ = std::fs::remove_dir(&state_path);
        let _ = std::fs::write(&state_path, &backup_bytes);

        assert_eq!(status, 500, "persistence failure must return 500: {body}");
        assert_eq!(
            harness.state.sessions.max_qos1_inflight(),
            prev_max_inflight,
            "pre-commit global_zone must be rolled back"
        );
        assert_eq!(
            harness.state.config.snapshot().global_zone.max_inflight,
            prev_snap_max_inflight,
            "persisted snapshot global_zone must be unchanged"
        );
        assert_eq!(
            harness
                .state
                .namespaces
                .get("acme")
                .expect("acme namespace")
                .config,
            prev_ns,
            "state.namespaces must remain unchanged"
        );
        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("acme"),
            prev_quota,
            "runtime tenant quota and policy_version must remain unchanged"
        );
        assert_eq!(
            harness.state.config.history_list().len(),
            history_len,
            "history length must remain unchanged"
        );
    }

    #[tokio::test]
    async fn reload_and_validate_reject_reserved_default_managed_namespace() {
        let dir = unique_dir("reserved_default_reload");
        let registry = ConfigRegistry::load(&dir).expect("load registry");
        let harness = Harness::start_with_registry(registry).await;
        let token = harness.login_as_admin().await;

        let (status, body) = harness
            .send(
                "PUT",
                "/api/v1/tenants/default/limits",
                Some(json!({"max_connections": 0, "version": 10})),
                Some(&token),
            )
            .await;
        assert_eq!(status, 200, "seed default tenant limit: {body}");

        let expected_quota = Some((
            broker_session::tenant_limits::TenantQuota {
                max_connections: Some(0),
                max_msg_rate: None,
                max_rules: None,
                ..broker_session::tenant_limits::TenantQuota::default()
            },
            Some(10),
        ));
        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("default"),
            expected_quota
        );

        let mut candidate = (*harness.state.config.snapshot()).clone();
        candidate
            .namespaces
            .namespaces
            .push(broker_config::NamespaceEntry {
                name: "default".to_string(),
                created_at: 1,
                config_json: r#"{"quota":{"max_connections":1,"version":10}}"#.to_string(),
            });

        let (status, body) = harness
            .post_auth(
                "/api/v1/config/validate",
                json!({"snapshot": candidate}),
                &token,
            )
            .await;
        assert_eq!(
            status, 400,
            "validate must reject reserved default managed namespace: {body}"
        );

        let history_len_before = harness.state.config.history_list().len();
        let state_toml_path = dir.join(broker_config::STATE_FILE_NAME);
        let state_toml_before = std::fs::read_to_string(&state_toml_path).expect("read state.toml");

        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": candidate}),
                &token,
            )
            .await;
        assert_eq!(
            status, 400,
            "reload must reject reserved default managed namespace: {body}"
        );

        assert_eq!(
            harness.state.tenant_quotas.get_entry_snapshot("default"),
            expected_quota,
            "runtime default quota must remain unchanged"
        );
        let snap_after = harness.state.config.snapshot();
        assert!(
            !snap_after
                .namespaces
                .namespaces
                .iter()
                .any(|ns| ns.name.eq_ignore_ascii_case("default")),
            "persisted namespaces must not contain a default entry"
        );
        let persisted_default: Value = serde_json::from_str(
            snap_after
                .namespaces
                .default_quota
                .as_deref()
                .expect("default_quota persisted"),
        )
        .expect("valid default_quota JSON");
        assert_eq!(persisted_default["max_connections"], 0);
        assert_eq!(persisted_default["version"], 10);
        assert_eq!(
            std::fs::read_to_string(&state_toml_path).expect("read state.toml after"),
            state_toml_before,
            "state.toml must remain untouched"
        );
        assert_eq!(
            harness.state.config.history_list().len(),
            history_len_before,
            "history must remain untouched"
        );

        // Simulated restart still enforces default max_connections: 0, version: 10.
        let reloaded = Arc::new(ConfigRegistry::load_for_boot(&dir).expect("reload for boot"));
        let restored_ns = crate::v5::mt::NamespaceStore::new();
        restored_ns.seed_from_registry(&reloaded);
        let restored_quotas = broker_session::tenant_limits::TenantQuotaStore::default();
        crate::v5::tenants::restore_tenant_quotas_from_namespaces(&restored_ns, &restored_quotas);
        assert_eq!(
            restored_quotas.get_entry_snapshot("default"),
            expected_quota,
            "restarted broker must preserve default quota"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn reload_and_restore_update_live_quota_defaults_without_restart() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let mut snap_capped = (*harness.state.config.snapshot()).clone();
        snap_capped.quotas.default_max_connections = 42;
        snap_capped.quotas.default_max_publish_rate = 1234;
        snap_capped.quotas.burst_multiplier = 3.0;
        snap_capped.session.max_inflight_messages = 1024;
        let (status, body_capped) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snap_capped, "actor": "op-a", "summary": "cap 42"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "reload capped must succeed: {body_capped}");
        let version_capped = body_capped["version"].as_u64().expect("version capped");
        assert_eq!(
            harness.state.sessions.quota().default_max_connections(),
            Some(42)
        );
        assert_eq!(
            harness.state.sessions.quota().default_max_publish_rate(),
            1234
        );
        assert_eq!(harness.state.sessions.quota().burst_multiplier(), 3.0);
        assert_eq!(harness.state.sessions.quota().receive_maximum(), 1024);

        let mut snap_unlimited = (*harness.state.config.snapshot()).clone();
        snap_unlimited.quotas.default_max_connections = 0;
        let (status, body_unlimited) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": snap_unlimited, "actor": "op-b", "summary": "lift cap"}),
                &token,
            )
            .await;
        assert_eq!(
            status, 200,
            "reload unlimited must succeed: {body_unlimited}"
        );
        assert_eq!(
            harness.state.sessions.quota().default_max_connections(),
            None,
            "default_max_connections = 0 must lift the live cap without restart"
        );
        let diff = body_unlimited["diff"].as_array().expect("diff array");
        assert!(
            diff.iter()
                .any(|row| row["setting"] == "quotas.default_max_connections"),
            "diff must include quotas.default_max_connections: {diff:?}"
        );

        let (status, body_restore) = harness
            .post_auth(
                &format!("/api/v1/config/history/{version_capped}/restore"),
                json!({"actor": "op-c"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "restore must succeed: {body_restore}");
        assert_eq!(
            harness.state.sessions.quota().default_max_connections(),
            Some(42),
            "restore must reapply the restored quota defaults without restart"
        );
    }

    #[tokio::test]
    async fn restore_prunes_rules_connectors_and_actions_of_deleted_tenants() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let (status, _) = harness
            .post_auth("/api/v1/mt/ns/gone", json!({}), &token)
            .await;
        assert_eq!(status, 204);

        let mut snap = (*harness.state.config.snapshot()).clone();
        snap.rules.rules.push(broker_config::RuleEntry {
            id: "gone-rule".to_string(),
            name: "gone-rule".to_string(),
            description: String::new(),
            metadata: serde_json::json!({}),
            enabled: true,
            sql_query: Some("SELECT * FROM \"gone/#\"".to_string()),
            tenant: "gone".to_string(),
            topic_filter: "gone/#".to_string(),
            actions: vec![],
        });
        snap.connectors
            .connectors
            .push(broker_config::ConnectorEntry {
                id: "gone-conn".to_string(),
                connector_type: "console".to_string(),
                enable: true,
                tenant: "gone".to_string(),
                config: String::new(),
            });
        snap.actions.actions.push(broker_config::ActionEntry {
            id: "gone-act".to_string(),
            action_type: "console".to_string(),
            enable: true,
            tenant: "gone".to_string(),
            config: String::new(),
        });
        snap.rules.rules.push(broker_config::RuleEntry {
            id: "default-rule".to_string(),
            name: "default-rule".to_string(),
            description: String::new(),
            metadata: serde_json::json!({}),
            enabled: true,
            sql_query: Some("SELECT * FROM \"keep/#\"".to_string()),
            tenant: "default".to_string(),
            topic_filter: "keep/#".to_string(),
            actions: vec![],
        });
        let (status, body) = harness
            .post_auth("/api/v1/config/reload", json!({"snapshot": snap}), &token)
            .await;
        assert_eq!(status, 200, "seed snapshot with tenant entries: {body}");
        let seeded_version = body["version"].as_u64().expect("version id");

        let (status, _) = harness
            .send("DELETE", "/api/v1/mt/ns/gone", None, Some(&token))
            .await;
        assert_eq!(status, 204);

        let (status, body) = harness
            .post_auth(
                &format!("/api/v1/config/history/{seeded_version}/restore"),
                json!({"actor": "tester"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "restore after tenant delete: {body}");

        let after = harness.state.config.snapshot();
        assert!(
            !after.rules.rules.iter().any(|r| r.id == "gone-rule"),
            "deleted tenant rule must not be resurrected"
        );
        assert!(
            !after
                .connectors
                .connectors
                .iter()
                .any(|c| c.id == "gone-conn"),
            "deleted tenant connector must not be resurrected"
        );
        assert!(
            !after.actions.actions.iter().any(|a| a.id == "gone-act"),
            "deleted tenant action must not be resurrected"
        );
        assert!(
            after.rules.rules.iter().any(|r| r.id == "default-rule"),
            "default tenant rule must remain"
        );
    }

    #[tokio::test]
    async fn restore_snapshots_live_config_so_recent_action_is_recoverable() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let base_snap = (*harness.state.config.snapshot()).clone();
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": base_snap, "actor": "op", "summary": "baseline"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "seed baseline: {body}");
        let baseline_version = body["version"].as_u64().expect("baseline version");

        // Create an action after the newest history version (actions do not
        // push a history entry on mutation).
        let (status, body) = harness
            .post_auth(
                "/api/v1/actions",
                json!({
                    "name": "recent-console-action",
                    "type": "console",
                    "connector": "recent-console-conn",
                    "enable": true
                }),
                &token,
            )
            .await;
        assert_eq!(status, 201, "create recent action: {body}");

        // Restore the baseline version (which drops the recent action).
        let (status, body) = harness
            .post_auth(
                &format!("/api/v1/config/history/{baseline_version}/restore"),
                json!({"actor": "op"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "restore baseline: {body}");
        assert!(
            !harness
                .state
                .config
                .snapshot()
                .actions
                .actions
                .iter()
                .any(|a| a.id == "recent-console-action"),
            "baseline restore drops the action created after baseline"
        );

        let expected_summary = format!("before restore of version {baseline_version}");
        let backup_version = harness
            .state
            .config
            .history_list()
            .into_iter()
            .find(|v| v.summary == expected_summary)
            .expect("before-restore history snapshot must exist")
            .id;

        // Restore the automatic `before restore` snapshot: the action returns.
        let (status, body) = harness
            .post_auth(
                &format!("/api/v1/config/history/{backup_version}/restore"),
                json!({"actor": "op"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "restore backup snapshot: {body}");
        assert!(
            harness
                .state
                .config
                .snapshot()
                .actions
                .actions
                .iter()
                .any(|a| a.id == "recent-console-action"),
            "restoring before-restore snapshot must recover the recent action"
        );
    }

    #[tokio::test]
    async fn restore_blocked_on_tenant_delete_prunes_both_registry_and_engine() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let (status, _) = harness
            .post_auth("/api/v1/mt/ns/acme", json!({}), &token)
            .await;
        assert_eq!(status, 204);

        let mut snap = (*harness.state.config.snapshot()).clone();
        snap.rules.rules.push(broker_config::RuleEntry {
            id: "acme-rule".to_string(),
            name: "acme-rule".to_string(),
            description: String::new(),
            metadata: serde_json::json!({}),
            enabled: true,
            sql_query: Some("SELECT * FROM \"acme/#\"".to_string()),
            tenant: "acme".to_string(),
            topic_filter: "acme/#".to_string(),
            actions: vec![],
        });
        let (status, body) = harness
            .post_auth("/api/v1/config/reload", json!({"snapshot": snap}), &token)
            .await;
        assert_eq!(status, 200, "seed snapshot with acme rule: {body}");
        let v1_id = body["version"].as_u64().expect("version id");

        // Hold the tenant sink guard to simulate an in-flight delete of `acme`
        // while the namespace still exists in the registry.
        let tenant_guard = harness.state.action_sink_locks.lock_tenant("acme").await;

        let state_clone = harness.state.clone();
        let restore_task =
            tokio::spawn(async move { apply_restore(&state_clone, v1_id, "admin", true).await });

        // Give restore time to block on `write_global()`.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // Complete the tenant rule and namespace removal under the guard.
        let _ = harness.state.engine.remove_rule("acme-rule");
        assert!(harness
            .state
            .namespaces
            .remove("acme")
            .expect("remove acme"));
        drop(tenant_guard);

        let res = restore_task.await.expect("restore task joined");
        assert!(res.is_ok(), "restore should succeed: {res:?}");

        assert!(
            !harness
                .state
                .config
                .snapshot()
                .rules
                .rules
                .iter()
                .any(|r| r.id == "acme-rule" || r.tenant == "acme"),
            "registry must not contain deleted tenant rules after restore"
        );
        assert!(
            !harness
                .state
                .engine
                .list_rules()
                .iter()
                .any(|r| r.id == "acme-rule" || r.tenant == "acme"),
            "live engine must not contain deleted tenant rules after restore"
        );

        // Recreating the tenant must not resurrect historical rules.
        harness
            .state
            .namespaces
            .create("acme")
            .expect("recreate acme");
        assert!(
            !harness
                .state
                .config
                .snapshot()
                .rules
                .rules
                .iter()
                .any(|r| r.id == "acme-rule" || r.tenant == "acme"),
            "registry must stay free of old acme rules after recreating acme"
        );
        assert!(
            !harness
                .state
                .engine
                .list_rules()
                .iter()
                .any(|r| r.id == "acme-rule" || r.tenant == "acme"),
            "live engine must stay free of old acme rules after recreating acme"
        );
    }

    #[tokio::test]
    async fn restore_preserves_new_tenant_and_allows_concurrent_rule_creation() {
        let harness = Harness::start().await;
        let token = harness.login_as_admin().await;

        let base_snap = (*harness.state.config.snapshot()).clone();
        let (status, body) = harness
            .post_auth(
                "/api/v1/config/reload",
                json!({"snapshot": base_snap, "actor": "op", "summary": "pre-beta"}),
                &token,
            )
            .await;
        assert_eq!(status, 200, "seed pre-beta snapshot: {body}");
        let v1_id = body["version"].as_u64().expect("version id");

        // Create tenant `beta` after v1. Restoring v1 must preserve `beta`, and
        // rules created in `beta` must stay intact in the live engine.
        let (status, _) = harness
            .post_auth("/api/v1/mt/ns/beta", json!({}), &token)
            .await;
        assert_eq!(status, 204);

        let res = apply_restore(&harness.state, v1_id, "admin", true).await;
        assert!(res.is_ok(), "restore should succeed: {res:?}");

        assert!(
            harness.state.namespaces.get("beta").is_some(),
            "restore must preserve new tenant namespace beta"
        );
        harness
            .state
            .engine
            .create_rule_in_tenant(
                "beta".to_string(),
                "beta-rule".to_string(),
                broker_protocol::TopicFilter::new("beta/#").expect("valid filter"),
                Some("SELECT * FROM \"beta/#\"".to_string()),
                true,
                Vec::new(),
            )
            .expect("create beta rule after restore");
        assert!(
            harness
                .state
                .engine
                .list_rules()
                .iter()
                .any(|r| r.name == "beta-rule" && r.tenant == "beta"),
            "beta rule must remain present in the live engine"
        );
    }
}
