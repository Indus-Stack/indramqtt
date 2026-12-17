use crate::Shared;
use broker_storage::SubscriptionStore;
use std::sync::Arc;

pub(crate) fn init_and_restore(
    data_dir: &str,
    shared: &Shared,
) -> Result<usize, Box<dyn std::error::Error>> {
    let subs_dir = std::path::Path::new(data_dir).join("subscriptions");
    let sub_store = SubscriptionStore::open(&subs_dir)
        .map_err(|e| format!("cannot open subscription store {}: {e}", subs_dir.display()))?;
    shared.sessions.set_subscription_store(Arc::new(sub_store));
    let sub_stats =
        shared
            .sessions
            .restore_durable_subscriptions(|tenant, client_id, session_id, rec| {
                let (group, inner) = broker_router::split_shared_filter(&rec.filter)
                    .unwrap_or_else(|| (None, rec.filter.clone()));
                let mut sub = broker_router::Subscription::new(client_id, 0, rec.qos);
                sub.group = group;
                sub.tenant = Arc::from(tenant);
                sub.no_local = rec.no_local != 0;
                sub.retain_as_published = rec.rap != 0;
                sub.retain_handling = rec.rh;
                sub.session_id = session_id;
                let _ = shared.router.subscribe(&inner, sub);
            });
    Ok(sub_stats.subscriptions)
}
