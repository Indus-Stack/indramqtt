//! Default and per-user quota enforcement for CONNECT and PUBLISH.
//!
//! Resolves connection limits and publish-rate buckets from per-user overrides
//! or `quotas.default_*` and `quotas.burst_multiplier`. Keys each entry by
//! `(tenant, quota_key)`, using `username` when present and `client_id`
//! otherwise. Delegates key tracking to the shared bounded `QuotaStore` owned
//! by `SessionManager`.

use std::sync::Arc;

use broker_config::{ConfigError, ConfigRegistry, LayeredConfig};
use broker_session::quota_store::{compute_burst, quota_key, AcquireSlot};
use broker_session::Session;
use brokerlink::BrokerFrame;

/// Resolve the effective connection limit for one bind (`None` means unlimited).
fn resolve_connection_limit(
    shared: &super::Shared,
    tenant: &str,
    username: Option<&str>,
    is_external_auth: bool,
    tenant_max: Option<u64>,
) -> Option<u32> {
    if !is_external_auth {
        if let Some(user) = username {
            if let Some(limit) = shared
                .auth
                .get_quotas_in_tenant(tenant, user)
                .and_then(|q| q.max_connections)
            {
                return (limit > 0).then_some(limit);
            }
        }
    }
    let default_max = shared.quota.default_max_connections()?;
    match tenant_max {
        Some(n) if n > 0 => Some(default_max.max(u32::try_from(n).unwrap_or(u32::MAX))),
        _ => Some(default_max),
    }
}

/// Acquire one connection slot for a CONNECT bind.
/// Returns `Ok(Some((tenant, key)))` when a slot increments.
/// Returns `Ok(None)` for same-user takeover or unlimited limits, and `Err(())` on refusal.
pub(crate) fn acquire_bind_slot(
    shared: &super::Shared,
    tenant: &str,
    username: Option<&str>,
    client_id: &str,
    is_external_auth: bool,
    same_user_takeover: bool,
) -> Result<Option<(String, String)>, ()> {
    if same_user_takeover {
        return Ok(None);
    }
    let tenant_max = shared
        .tenant_quotas
        .get_entry_snapshot(tenant)
        .and_then(|(quota, _)| quota.max_connections);
    if tenant_max == Some(0) {
        return Err(());
    }
    let key = quota_key(username, client_id);
    let max = resolve_connection_limit(shared, tenant, username, is_external_auth, tenant_max);
    match shared.quota.acquire_connection(tenant, key, max) {
        AcquireSlot::Acquired => Ok(Some((tenant.to_string(), key.to_string()))),
        AcquireSlot::Unlimited => Ok(None),
        AcquireSlot::Refused => {
            shared
                .metrics
                .set_quota_table_full_refusals(shared.quota.table_full_refusals());
            Err(())
        }
    }
}

/// Commit connection-slot ownership onto `session` after a successful bind.
/// Releases a displaced incumbent slot on different-user takeover.
/// Transfers the incumbent slot on clean-start same-user takeover.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_bind_slot(
    shared: &super::Shared,
    session: &Arc<Session>,
    incumbent: Option<&Arc<Session>>,
    stale_conn: Option<u64>,
    conn_id: u64,
    tenant: &str,
    is_external_auth: bool,
    same_user_takeover: bool,
    acquired_slot: Option<(String, String)>,
) {
    session.set_external_auth(is_external_auth);
    let displaced = stale_conn.is_some_and(|old_conn_id| old_conn_id != conn_id);
    if same_user_takeover {
        if let Some(inc) = incumbent {
            if !Arc::ptr_eq(session, inc) {
                session.set_quota_slot_key(inc.take_quota_slot_key());
            }
        }
        return;
    }
    if displaced {
        if let Some(old_key) = incumbent.and_then(|inc| inc.take_quota_slot_key()) {
            shared.quota.release_connection(tenant, &old_key);
        }
    }
    session.set_quota_slot_key(acquired_slot.map(|(_, key)| key));
}

/// Enforce the publish token bucket for one frame.
/// Resolves rate and burst from local user overrides or `quotas.default_max_publish_rate`
/// and `quotas.burst_multiplier`. Skips local overrides for external-auth sessions.
/// Borrows `username` without cloning or taking a global write lock.
pub(crate) fn check_publish_quota(frame: &BrokerFrame, shared: &super::Shared) -> bool {
    let session = shared
        .sessions
        .session_for_conn(frame.header.conn_id)
        .or_else(|| {
            shared
                .sessions
                .client_id_for_conn(frame.header.conn_id)
                .as_deref()
                .and_then(|p| shared.sessions.get(p))
        });
    let Some(session) = session else {
        return true;
    };

    let is_external_auth = session.is_external_auth();
    let tenant_guard = if session
        .tenant_is_default
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        None
    } else {
        Some(session.tenant_id.read())
    };
    let quota_tenant: &str = tenant_guard
        .as_deref()
        .map(String::as_str)
        .unwrap_or(broker_session::tenant::DEFAULT_TENANT_ID);

    let username_guard = session.username.read();
    let username = username_guard.as_deref();
    let user_quotas = if is_external_auth {
        None
    } else {
        username.and_then(|u| shared.auth.get_quotas_in_tenant(quota_tenant, u))
    };

    let rate = user_quotas
        .as_ref()
        .and_then(|q| q.max_publish_rate)
        .unwrap_or_else(|| shared.quota.default_max_publish_rate());
    if rate == 0 {
        return true;
    }
    let burst = user_quotas
        .as_ref()
        .filter(|q| q.max_publish_rate.is_some())
        .and_then(|q| q.max_publish_burst)
        .unwrap_or_else(|| compute_burst(rate, shared.quota.burst_multiplier()));

    let key = quota_key(username, session.client_id.as_str());
    let allowed = shared
        .quota
        .check_publish_budget(quota_tenant, key, rate, burst);
    if !allowed {
        let refusals = shared.quota.table_full_refusals();
        if refusals > 0 {
            shared.metrics.set_quota_table_full_refusals(refusals);
        }
    }
    allowed
}

/// Seed startup-layer `quotas.*` and `session.max_inflight_messages` settings
/// into the config registry when explicitly provided by a startup layer, then
/// configure the live `QuotaStore` from the effective registry snapshot.
///
/// Keys absent from the startup layers retain their stored `state.toml` values
/// so live-reloaded quota defaults survive restart, and explicitly set startup
/// values are persisted in `state.toml` so unrelated live reloads cannot reset
/// them to schema defaults.
pub(crate) fn apply_quota_and_session_file_settings(
    layered: &LayeredConfig,
    registry: &ConfigRegistry,
    quota: &broker_session::quota_store::QuotaStore,
) -> Result<(), ConfigError> {
    let provenance = layered.provenance();
    let file = layered.config();
    let current = registry.snapshot();
    let mut next_quotas = current.quotas.clone();
    let mut next_session = current.session.clone();
    let mut touched = false;

    if provenance.contains_key("quotas.default_max_connections") {
        next_quotas.default_max_connections = file.quotas.default_max_connections;
        touched = true;
    }
    if provenance.contains_key("quotas.default_max_publish_rate") {
        next_quotas.default_max_publish_rate = file.quotas.default_max_publish_rate;
        touched = true;
    }
    if provenance.contains_key("quotas.burst_multiplier") {
        next_quotas.burst_multiplier = file.quotas.burst_multiplier;
        touched = true;
    }
    if provenance.contains_key("quotas.max_connections_per_tenant") {
        next_quotas.max_connections_per_tenant = file.quotas.max_connections_per_tenant;
        touched = true;
    }
    if provenance.contains_key("quotas.max_sessions_per_tenant") {
        next_quotas.max_sessions_per_tenant = file.quotas.max_sessions_per_tenant;
        touched = true;
    }
    if provenance.contains_key("quotas.max_retained_per_tenant") {
        next_quotas.max_retained_per_tenant = file.quotas.max_retained_per_tenant;
        touched = true;
    }
    if provenance.contains_key("session.max_inflight_messages") {
        next_session.max_inflight_messages = file.session.max_inflight_messages;
        touched = true;
    }

    if touched && (next_quotas != current.quotas || next_session != current.session) {
        next_quotas.validate()?;
        next_session.validate()?;
        registry.commit_quotas_and_session(next_quotas, next_session)?;
        registry.save()?;
    }

    let effective = registry.snapshot();
    quota.configure(
        effective.quotas.default_max_connections,
        effective.quotas.default_max_publish_rate,
        effective.quotas.burst_multiplier,
        effective.session.max_inflight_messages,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_auth_session_does_not_inherit_local_publish_override() {
        use broker_auth::UserQuotas;
        use brokerlink::{BrokerFrame, OpCode};
        use bytes::Bytes;

        let shared = crate::Shared::new();
        shared.quota.configure(0, 1, 1.0, 65_535);

        shared
            .auth
            .add_user("overlap-user", b"pw")
            .expect("add local user");
        assert!(shared
            .auth
            .set_quotas(
                "overlap-user",
                UserQuotas {
                    max_connections: Some(10),
                    max_publish_rate: Some(100),
                    max_publish_burst: Some(100),
                },
            )
            .expect("set local quotas"));

        let (session, _) = shared.sessions.get_or_create("ext-cid", true);
        *session.conn_id.write() = Some(901);
        *session.username.write() = Some("overlap-user".to_string());
        session.set_external_auth(true);
        shared.sessions.bind_session(&session, 901);

        let frame =
            BrokerFrame::new(OpCode::PublishIn, 901, 1, Bytes::new(), Bytes::new()).expect("frame");
        assert!(
            check_publish_quota(&frame, &shared),
            "first publish fits default burst=1"
        );
        assert!(
            !check_publish_quota(&frame, &shared),
            "external-auth session must use default rate=1, not local override 100"
        );
    }

    #[test]
    fn acquire_bind_slot_returns_ok_none_when_default_max_connections_is_zero() {
        let shared = crate::Shared::new();
        shared.quota.configure(0, 100, 2.0, 65_535);
        assert_eq!(shared.quota.default_max_connections(), None);

        let res = acquire_bind_slot(&shared, "default", Some("alice"), "cid-1", false, false);
        assert_eq!(res, Ok(None));
        assert_eq!(shared.quota.tracked_keys(), 0);
    }

    #[test]
    fn acquire_bind_slot_keeps_default_cap_when_tenant_limit_is_none() {
        use broker_session::tenant_limits::TenantQuota;

        let shared = crate::Shared::new();
        shared.quota.configure(1, 100, 2.0, 65_535);
        shared
            .tenant_quotas
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: None,
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
            )
            .expect("set tenant quota");

        let first = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-1", false, false);
        assert_eq!(first, Ok(Some(("acme".to_string(), "alice".to_string()))));

        let second = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-2", false, false);
        assert_eq!(
            second,
            Err(()),
            "tenant max_connections: None must not disable default per-user cap"
        );
    }

    #[test]
    fn acquire_bind_slot_refuses_before_acquire_connection_when_tenant_limit_is_zero() {
        use broker_session::tenant_limits::TenantQuota;

        let shared = crate::Shared::new();
        shared.quota.configure(10, 100, 2.0, 65_535);
        shared
            .tenant_quotas
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
            )
            .expect("set tenant quota");

        let res = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-1", false, false);
        assert_eq!(
            res,
            Err(()),
            "tenant max_connections: Some(0) must fail closed"
        );
        assert_eq!(
            shared.quota.tracked_keys(),
            0,
            "tenant Some(0) refusal must happen before QuotaStore::acquire_connection"
        );
    }

    #[test]
    fn acquire_bind_slot_inherits_tenant_max_connections_when_override_unset() {
        use broker_session::tenant_limits::TenantQuota;

        let shared = crate::Shared::new();
        shared.quota.configure(2, 100, 2.0, 65_535);
        shared
            .tenant_quotas
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: Some(5),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
            )
            .expect("set tenant quota");

        let mut tenant_guards = Vec::new();
        for idx in 1..=5 {
            let guard = shared
                .tenant_quotas
                .try_acquire_conn("acme")
                .expect("tenant aggregate allows up to 5");
            tenant_guards.push(guard);
            let slot = acquire_bind_slot(
                &shared,
                "acme",
                Some("alice"),
                &format!("cid-{idx}"),
                false,
                false,
            );
            assert_eq!(
                slot,
                Ok(Some(("acme".to_string(), "alice".to_string()))),
                "connection {idx} must inherit tenant cap 5 over default 2"
            );
        }

        assert!(
            shared.tenant_quotas.try_acquire_conn("acme").is_err(),
            "6th tenant guard must be refused at tenant cap 5"
        );
        let sixth = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-6", false, false);
        assert_eq!(
            sixth,
            Err(()),
            "6th bind slot must be refused at inherited tenant cap 5"
        );
        drop(tenant_guards);
    }

    #[test]
    fn acquire_bind_slot_per_user_override_wins_over_tenant_cap() {
        use broker_auth::UserQuotas;
        use broker_session::tenant_limits::TenantQuota;

        let shared = crate::Shared::new();
        shared.quota.configure(2, 100, 2.0, 65_535);
        shared
            .tenant_quotas
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: Some(5),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
            )
            .expect("set tenant quota");
        shared
            .auth
            .add_user_in_tenant("acme", "bob", b"pw")
            .expect("add tenant user");
        assert!(shared
            .auth
            .set_quotas_in_tenant(
                "acme",
                "bob",
                UserQuotas {
                    max_connections: Some(1),
                    max_publish_rate: None,
                    max_publish_burst: None,
                },
            )
            .expect("set per-user quotas"));

        let first = acquire_bind_slot(&shared, "acme", Some("bob"), "cid-1", false, false);
        assert_eq!(first, Ok(Some(("acme".to_string(), "bob".to_string()))));

        let second = acquire_bind_slot(&shared, "acme", Some("bob"), "cid-2", false, false);
        assert_eq!(
            second,
            Err(()),
            "explicit per-user max_connections=1 must win over tenant cap 5"
        );
    }

    #[test]
    fn acquire_bind_slot_keeps_default_two_when_tenant_limit_is_none() {
        use broker_session::tenant_limits::TenantQuota;

        let shared = crate::Shared::new();
        shared.quota.configure(2, 100, 2.0, 65_535);
        shared
            .tenant_quotas
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: None,
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
            )
            .expect("set tenant quota");

        let first = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-1", false, false);
        assert_eq!(first, Ok(Some(("acme".to_string(), "alice".to_string()))));
        let second = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-2", false, false);
        assert_eq!(second, Ok(Some(("acme".to_string(), "alice".to_string()))));
        let third = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-3", false, false);
        assert_eq!(
            third,
            Err(()),
            "3rd bind slot must be refused at default_max_connections=2 when tenant limit is None"
        );
    }

    #[test]
    fn acquire_bind_slot_refuses_before_acquire_when_tenant_limit_is_zero_with_default_two() {
        use broker_session::tenant_limits::TenantQuota;

        let shared = crate::Shared::new();
        shared.quota.configure(2, 100, 2.0, 65_535);
        shared
            .tenant_quotas
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: None,
                    max_rules: None,
                    ..broker_session::tenant_limits::TenantQuota::default()
                },
            )
            .expect("set tenant quota");

        let first = acquire_bind_slot(&shared, "acme", Some("alice"), "cid-1", false, false);
        assert_eq!(
            first,
            Err(()),
            "tenant max_connections: Some(0) must fail closed"
        );
        assert_eq!(
            shared.quota.tracked_keys(),
            0,
            "tenant Some(0) refusal must happen before QuotaStore::acquire_connection"
        );
    }

    #[test]
    fn resolve_connection_limit_uses_default_for_none_and_explicit_above_default() {
        let shared = crate::Shared::new();
        assert_eq!(shared.quota.default_max_connections(), Some(10_000));
        assert_eq!(
            resolve_connection_limit(&shared, "acme", Some("alice"), false, None),
            Some(10_000),
            "tenant_max: None must fall back to QuotaStore default 10_000"
        );
        assert_eq!(
            resolve_connection_limit(&shared, "acme", Some("alice"), false, Some(20_000)),
            Some(20_000),
            "tenant_max: Some(20_000) must raise the resolved limit above 10_000"
        );
    }
}
