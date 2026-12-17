//! Default and per-user quota enforcement for CONNECT and PUBLISH.
//!
//! Resolves connection limits and publish-rate buckets from per-user overrides
//! or `quotas.default_*` and `quotas.burst_multiplier`. Keys each entry by
//! `(tenant, quota_key)`, using `username` when present and `client_id`
//! otherwise. Delegates key tracking to the shared bounded `QuotaStore` owned
//! by `SessionManager`.

use std::sync::Arc;

use broker_session::quota_store::{compute_burst, quota_key, AcquireSlot};
use broker_session::Session;
use brokerlink::BrokerFrame;

/// Resolve the effective connection limit for one bind (`None` means unlimited).
fn resolve_connection_limit(
    shared: &super::Shared,
    tenant: &str,
    username: Option<&str>,
    is_external_auth: bool,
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
    shared.quota.default_max_connections()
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
    let key = quota_key(username, client_id);
    let max = resolve_connection_limit(shared, tenant, username, is_external_auth);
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
}
