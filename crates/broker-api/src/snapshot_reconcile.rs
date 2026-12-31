//! Atomic full-snapshot reconciliation for reload, backup import, and restore.
//!
//! Covers all 22 [`FullSnapshot`] roots and all 5 [`GlobalZoneConf`] fields:
//!
//! - Pre-commit fallible/session owners (`mqtt_users`, `rules`, `admin_users`,
//!   live `connectors` sinks, `global_zone`) apply before the registry commits.
//!   Any backend refusal or commit failure rolls every earlier owner back to
//!   `previous`, leaving `ApiState.config` and every live store unchanged.
//! - Post-commit registry-backed owners reseed from the committed registry
//!   once the snapshot commits. These include `connectors`, authn/authz
//!   stores, `api_keys`, and `sso_backends`.
//! - They also include `actions`, `sources`, `rule_engine`, `transformations`,
//!   `schemas`, `cluster_meta`, `prometheus`, `namespaces`, and `retainer`.

use std::sync::Arc;

use broker_config::FullSnapshot;

use crate::config_runtime::{
    apply_connectors_live, apply_zone_live, undo_connectors_live, ConnectorLiveUndo,
};
use crate::ApiState;

/// Error returned by [`commit_namespaces_and_quotas_locked`].
pub(crate) enum CommitWithQuotasError<E> {
    Quota(crate::v5::tenants::SnapshotQuotaError),
    Commit(E),
}

/// Validate candidate quotas against live state, commit via `commit_fn`,
/// re-seed `state.namespaces`, and apply the planned quota changes under a
/// single `state.quota_tx_lock` acquisition (zero `.await` points held).
///
/// Lock order: `action_sink_locks` (1. Global RwLock -> 2. Per-tenant Mutex) -> `quota_tx_lock` (sync) ->
/// `NamespaceStore::save_lock` (sync) -> `TenantQuotaStore::entries` /
/// `NamespaceStore::inner` / `NamespaceStore::default_quota`.
pub(crate) fn commit_namespaces_and_quotas_locked<T, E>(
    state: &ApiState,
    candidate_namespaces: &mut broker_config::NamespacesConf,
    commit_fn: impl FnOnce(&broker_config::NamespacesConf) -> Result<T, E>,
) -> Result<T, CommitWithQuotasError<E>> {
    let _quota_tx = state
        .quota_tx_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let plan =
        crate::v5::tenants::prepare_snapshot_quotas(candidate_namespaces, &state.tenant_quotas)
            .map_err(CommitWithQuotasError::Quota)?;
    let out = commit_fn(candidate_namespaces).map_err(CommitWithQuotasError::Commit)?;
    state.namespaces.seed_from_registry(&state.config);
    crate::v5::tenants::apply_snapshot_quota_plan_locked(plan, &state.tenant_quotas);
    Ok(out)
}

/// Unconditionally re-seed `state.namespaces`, apply stored retained caps,
/// and restore persisted quotas from `state.config` without rejecting older
/// policy versions. Used when rolling back a failed backup import.
pub(crate) fn restore_namespaces_and_quotas_unconditional(state: &ApiState) {
    let _quota_tx = state
        .quota_tx_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    state.namespaces.seed_from_registry(&state.config);
    crate::v5::mt::apply_stored_retained_caps(&state.namespaces, &*state.retained);
    let mut restored = std::collections::BTreeMap::new();
    if let Some(qmap) = state
        .namespaces
        .get_default_quota()
        .as_ref()
        .and_then(|v| v.as_object())
    {
        if let Ok((quota, version)) = crate::v5::mt::parse_quota_object(qmap) {
            restored.insert(
                broker_session::tenant::DEFAULT_TENANT_ID.to_string(),
                (quota, version),
            );
        }
    }
    for ns_name in state.namespaces.managed_sorted() {
        let Some(ns) = state.namespaces.get(&ns_name) else {
            continue;
        };
        let Some(quota_val) = ns.config.get("quota").and_then(|v| v.as_object()) else {
            continue;
        };
        if let Ok((quota, version)) = crate::v5::mt::parse_quota_object(quota_val) {
            restored.insert(ns_name, (quota, version));
        }
    }
    let current = state.tenant_quotas.snapshot();
    for tenant in current.into_keys() {
        if !restored.contains_key(&tenant) {
            state.tenant_quotas.remove(&tenant);
        }
    }
    for (tenant, (quota, version)) in restored {
        state
            .tenant_quotas
            .restore_entry(&tenant, Some((quota, version)));
    }
}

/// Undo state held between [`stage_pre_commit`] and [`finish_post_commit`] (or
/// [`rollback_pre_commit`]).
pub(crate) struct ReconcileGuard<'a> {
    previous: &'a Arc<FullSnapshot>,
    mqtt_users_applied: bool,
    rules_applied: bool,
    admin_users_applied: bool,
    connector_undo: Option<ConnectorLiveUndo>,
    engine_config_applied: bool,
    pending_live: Vec<String>,
    zone_applied: bool,
    namespaces_reconciled: bool,
}

impl<'a> ReconcileGuard<'a> {
    /// Mark that `state.namespaces` and `state.tenant_quotas` were already
    /// reconciled under `state.quota_tx_lock` via
    /// [`commit_namespaces_and_quotas_locked`].
    pub(crate) fn mark_namespaces_reconciled(&mut self) {
        self.namespaces_reconciled = true;
    }
    /// Roll back every pre-commit store already updated in this call to
    /// `previous`, and re-evaluate stored-kind alarms.
    pub(crate) fn rollback_pre_commit(self, state: &ApiState) {
        if self.engine_config_applied {
            state
                .engine
                .apply_engine_config(self.previous.rule_engine.clone());
        }
        if self.zone_applied {
            apply_zone_live(&state.sessions, &self.previous.global_zone);
        }
        if let Some(undo) = &self.connector_undo {
            undo_connectors_live(&state.engine, undo);
        }
        if self.admin_users_applied {
            let _ = state
                .admin_users
                .apply_snapshot_conf(&self.previous.admin_users);
        }
        if self.rules_applied {
            let _ = state.engine.apply_snapshot_conf(&self.previous.rules);
        }
        if self.mqtt_users_applied {
            let _ = state.auth.apply_snapshot_conf(&self.previous.mqtt_users);
        }
        state.raise_unavailable_stored_kinds();
    }

    /// Reconcile all remaining `FullSnapshot` roots from the committed
    /// registry into their live `ApiState` and kernel runtime stores, then
    /// rebuild and probe action sinks.
    pub(crate) async fn finish_post_commit(
        self,
        state: &ApiState,
        candidate: &FullSnapshot,
    ) -> Vec<String> {
        let pending_live = self.pending_live;
        let previous = self.previous;

        // 4. Connectors directory + enable flags.
        state
            .connectors
            .reconcile(
                &previous.connectors,
                &candidate.connectors,
                &candidate.rule_engine.ssrf,
            )
            .await;
        for entry in &candidate.connectors.connectors {
            state.engine.set_action_enabled(&entry.id, entry.enable);
        }

        // 5-7. Authentication chain, node cache, and settings (settings last
        // so its node_cache fields sync into authn_node_cache).
        if candidate.authn_chain != previous.authn_chain {
            state.authn_chain.seed_from_registry(&state.config);
        }
        if candidate.authn_node_cache != previous.authn_node_cache {
            state.authn_node_cache.seed_from_registry(&state.config);
        }
        if candidate.authn_settings != previous.authn_settings {
            state.authn_settings.seed_from_registry(&state.config);
            let next = state.authn_settings.get();
            state
                .authn_node_cache
                .apply_settings(next.node_cache.enable, next.node_cache.max_count);
        }

        // 8-10. Authorization node cache, settings, and sources.
        if candidate.authz_node_cache != previous.authz_node_cache {
            state.authz_node_cache.seed_from_registry(&state.config);
        }
        if candidate.authz_settings != previous.authz_settings {
            state.authz_settings.seed_from_registry(&state.config);
        }
        if candidate.authz_sources != previous.authz_sources {
            state.authz_sources.seed_from_registry(&state.config);
        }

        // 11-12. API keys and SSO backends.
        if candidate.api_keys != previous.api_keys {
            state.api_keys.seed_from_registry(&state.config);
        }
        if candidate.sso_backends != previous.sso_backends {
            state.sso_backends.seed_from_registry(&state.config);
        }

        // 13. Actions store, metrics, and enable flags (before sink rebuild).
        if candidate.actions != previous.actions {
            state.actions.seed_from_registry(&state.config);
            let snapshot = state.actions.snapshot();
            let ids: Vec<String> = snapshot
                .iter()
                .map(|record| broker_config::v5_action_sink_key(&record.id))
                .collect();
            state.engine.sync_action_metrics(&ids);
            let enables: Vec<(String, bool)> = snapshot
                .iter()
                .map(|record| (broker_config::v5_action_sink_key(&record.id), record.enable))
                .collect();
            state.engine.sync_action_enables(&enables);
        }

        // 14. Sources store, enable flags, and metrics.
        if candidate.sources != previous.sources {
            state.sources.seed_from_registry(&state.config);
            let enables: Vec<(String, bool)> = state
                .sources
                .snapshot()
                .iter()
                .map(|entry| (entry.id.clone(), entry.enable))
                .collect();
            state.engine.sync_source_enables(&enables);
            let ids: Vec<String> = enables.iter().map(|(id, _)| id.clone()).collect();
            state.engine.sync_source_metrics(&ids);
        }

        // 15. Rule-engine settings (including `ssrf`).
        if candidate.rule_engine != previous.rule_engine {
            state.rule_engine_config.seed_from_registry(&state.config);
            state
                .engine
                .apply_engine_config(state.rule_engine_config.get());
        }

        // 16. Transformations chain and metrics.
        if candidate.transformations != previous.transformations {
            state.transformations.seed_from_registry(&state.config);
            state
                .engine
                .sync_transforms(state.transformations.steps_snapshot());
            let names: Vec<String> = state
                .transformations
                .snapshot()
                .iter()
                .map(|record| record.name.clone())
                .collect();
            state.engine.sync_transform_metrics(&names);
        }

        // 17. Schema registry.
        if candidate.schemas != previous.schemas {
            state.schema_registry.seed_from_registry(&state.config);
        }

        // 18. `cluster_meta` is served directly from `state.config.snapshot().cluster_meta`.

        // 19. Prometheus exporter settings.
        if candidate.prometheus != previous.prometheus {
            state.prometheus.seed_from_registry(&state.config);
        }

        // 20. Managed tenant namespaces, retained caps, and tenant quotas.
        if candidate.namespaces != previous.namespaces {
            if self.namespaces_reconciled {
                crate::v5::mt::apply_stored_retained_caps(&state.namespaces, &*state.retained);
            } else {
                let _quota_tx = state
                    .quota_tx_lock
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                state.namespaces.seed_from_registry(&state.config);
                crate::v5::mt::apply_stored_retained_caps(&state.namespaces, &*state.retained);
                crate::v5::tenants::reconcile_tenant_quotas_from_namespaces_locked(
                    &state.namespaces,
                    &state.tenant_quotas,
                );
            }
        }

        // 21. Retainer settings.
        state.retainer_config.seed_from_registry(&state.config);

        // Stop active outage resend workers for prior action generations before
        // rebuilding or removing cache directories so no worker races with import replacement.
        {
            let data_dir = state.connectors.data_dir();
            let mut old_tenants = std::collections::BTreeSet::new();
            let mut new_tenants = std::collections::BTreeSet::new();
            for rec in &candidate.actions.actions {
                new_tenants.insert(rec.tenant.clone());
            }
            let purge_old = candidate.actions != previous.actions;
            for rec in &previous.actions.actions {
                old_tenants.insert(rec.tenant.clone());
                let key = broker_config::v5_action_sink_key(&rec.id);
                if let Some(old) = state.engine.connectors().get(&key) {
                    old.shutdown_outage_buffer(purge_old).await;
                }
                if purge_old {
                    crate::v5::action_sinks::outage_buffer::purge_action_cache_dir(
                        &data_dir,
                        &rec.tenant,
                        &rec.id,
                    );
                }
            }
            if purge_old {
                for tenant in old_tenants {
                    if !new_tenants.contains(&tenant) {
                        crate::v5::action_sinks::outage_buffer::purge_tenant_cache(
                            &data_dir, &tenant,
                        );
                    }
                }
            }
        }
        // Rebuild and probe every stored action's owned sink from the
        // committed connectors + actions, then drain replaced generations.
        let replaced = crate::v5::action_sinks::rebuild_all_action_sinks(
            &state.engine,
            &state.connectors,
            &state.actions,
            &state.alarms,
        );
        crate::v5::action_sinks::spawn_startup_probes(
            Arc::clone(&state.engine),
            Arc::clone(&state.connectors),
            Arc::clone(&state.actions),
            Arc::clone(&state.action_sink_locks),
            state.config.snapshot().rule_engine.ssrf.clone(),
        );
        for old in replaced {
            let _ = old.flush().await;
        }
        let authz_changed = candidate.authz_node_cache != previous.authz_node_cache
            || candidate.authz_settings != previous.authz_settings
            || candidate.authz_sources != previous.authz_sources
            || candidate.mqtt_users != previous.mqtt_users;
        if authz_changed {
            state.sessions.clear_all_authz_caches();
        }
        state.raise_unavailable_stored_kinds();
        pending_live
    }
}

/// Apply pre-commit live owners (`mqtt_users`, `rules`, `admin_users`,
/// live `connectors` sinks, and all 5 `global_zone` fields).
///
/// Caller must hold `state.action_sink_locks.write_global()`. If any fallible store refuses
/// `candidate`, every earlier store updated in this call rolls back to
/// `previous` before returning `Err`.
pub(crate) async fn stage_pre_commit<'a>(
    state: &'a ApiState,
    previous: &'a Arc<FullSnapshot>,
    candidate: &FullSnapshot,
) -> Result<ReconcileGuard<'a>, String> {
    let mut guard = ReconcileGuard {
        previous,
        mqtt_users_applied: false,
        rules_applied: false,
        admin_users_applied: false,
        connector_undo: None,
        engine_config_applied: false,
        pending_live: Vec::new(),
        zone_applied: false,
        namespaces_reconciled: false,
    };

    if candidate.mqtt_users != previous.mqtt_users {
        if let Err(err) = state.auth.apply_snapshot_conf(&candidate.mqtt_users) {
            guard.rollback_pre_commit(state);
            return Err(format!("mqtt_users backend refused: {err}"));
        }
        guard.mqtt_users_applied = true;
    }

    if let Err(err) = broker_rules::validate_snapshot_rule_tenants(
        &candidate.rules,
        &candidate.actions,
        &candidate.connectors,
    ) {
        guard.rollback_pre_commit(state);
        return Err(format!("rules backend refused: {err}"));
    }
    if let Err(err) = state.engine.apply_snapshot_conf(&candidate.rules) {
        guard.rollback_pre_commit(state);
        return Err(format!("rules backend refused: {err}"));
    }
    guard.rules_applied = true;

    if let Err(err) = state
        .admin_users
        .apply_snapshot_conf(&candidate.admin_users)
    {
        guard.rollback_pre_commit(state);
        return Err(format!("admin_users backend refused: {err}"));
    }
    guard.admin_users_applied = true;

    if candidate.rule_engine != previous.rule_engine {
        state
            .engine
            .apply_engine_config(candidate.rule_engine.clone());
        guard.engine_config_applied = true;
    }

    let (connector_undo, pending_live) = apply_connectors_live(
        &state.engine,
        previous,
        candidate,
        &state.connectors.data_dir(),
        &state.connectors.disk_log_claims,
    )
    .await;
    guard.connector_undo = Some(connector_undo);
    guard.pending_live = pending_live;

    apply_zone_live(&state.sessions, &candidate.global_zone);
    guard.zone_applied = true;

    Ok(guard)
}
