//! Bounded pending delayed-will timer store for MQTT 5.0 Will Delay Interval.
//!
//! Tracks wills armed on abnormal disconnection or `DISCONNECT` reason `0x04`
//! when `effective_delay = min(will_delay_interval, session_expiry_interval) > 0`.
//! Enforces [`MAX_PENDING_WILLS`] by evicting and immediately publishing the
//! oldest pending will when full.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broker_session::{Session, StoredWill};
use brokerlink::BrokerFrame;
use parking_lot::Mutex;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::Instant;

use super::{publish_session_last_will, Shared};

/// Default capacity bound for pending delayed wills (R-CLARIFY-1121 / PV-02).
pub const MAX_PENDING_WILLS: usize = 10_000;

/// Payload sent from management API client kick (`DELETE /api/v1/clients/{id}`)
/// to arm a delayed will without blocking the HTTP handler.
pub type ApiDelayedWillMsg = (Arc<Session>, StoredWill, u32);

/// One pending delayed will entry waiting for its effective delay to elapse.
pub struct PendingWill {
    pub seq: u64,
    pub deadline: Instant,
    pub session: Arc<Session>,
    pub tenant: String,
    pub username: Option<String>,
    pub verified_username: Option<String>,
    pub peerhost: Option<String>,
    pub will: StoredWill,
}

/// Bounded store of pending delayed wills keyed by `(tenant, client_id)`.
pub struct WillDelayStore {
    capacity: usize,
    entries: Mutex<HashMap<(String, String), PendingWill>>,
    next_seq: AtomicU64,
    /// Counts evictions caused by reaching [`Self::capacity`].
    pub will_delay_overflow_total: AtomicU64,
    notify: Notify,
    api_tx: UnboundedSender<ApiDelayedWillMsg>,
    api_rx: Mutex<Option<UnboundedReceiver<ApiDelayedWillMsg>>>,
    /// Orders queued API Wills against reconnect cancellation and binding.
    pub(crate) reconnect_gate: Arc<AsyncMutex<()>>,
}

impl Default for WillDelayStore {
    fn default() -> Self {
        Self::new()
    }
}

impl WillDelayStore {
    /// Creates a store bounded by [`MAX_PENDING_WILLS`].
    pub fn new() -> Self {
        Self::with_capacity(MAX_PENDING_WILLS)
    }

    /// Creates a store with an explicit capacity bound.
    pub fn with_capacity(capacity: usize) -> Self {
        let (api_tx, api_rx) = unbounded_channel();
        Self {
            capacity,
            entries: Mutex::new(HashMap::new()),
            next_seq: AtomicU64::new(1),
            will_delay_overflow_total: AtomicU64::new(0),
            notify: Notify::new(),
            api_tx,
            api_rx: Mutex::new(Some(api_rx)),
            reconnect_gate: Arc::new(AsyncMutex::new(())),
        }
    }

    /// Returns a sender for arming delayed wills from the management API.
    pub fn api_sender(&self) -> UnboundedSender<ApiDelayedWillMsg> {
        self.api_tx.clone()
    }

    /// Returns the total number of oldest-entry evictions due to capacity.
    #[cfg(test)]
    pub fn overflow_total(&self) -> u64 {
        self.will_delay_overflow_total.load(Ordering::Relaxed)
    }

    /// Returns the current number of pending delayed wills.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.lock().len()
    }

    /// Schedules a pending will for `delay_secs` seconds.
    ///
    /// If the store is at capacity for a new `(tenant, client_id)` key, the
    /// oldest pending entry is evicted, `will_delay_overflow_total` is
    /// incremented, and the evicted entry is returned for immediate publish.
    #[allow(clippy::too_many_arguments)]
    pub fn schedule(
        &self,
        session: Arc<Session>,
        tenant: String,
        username: Option<String>,
        verified_username: Option<String>,
        peerhost: Option<String>,
        will: StoredWill,
        delay_secs: u32,
    ) -> Option<PendingWill> {
        let deadline = Instant::now() + Duration::from_secs(u64::from(delay_secs));
        let deadline_ms =
            broker_storage::now_ms().saturating_add(u64::from(delay_secs).saturating_mul(1_000));
        session.set_pending_will_deadline_ms(Some(deadline_ms));

        let key = (tenant.clone(), session.client_id.clone());
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let entry = PendingWill {
            seq,
            deadline,
            session,
            tenant,
            username,
            verified_username,
            peerhost,
            will,
        };

        let mut evicted = None;
        {
            let mut guard = self.entries.lock();
            if self.capacity == 0 {
                self.will_delay_overflow_total
                    .fetch_add(1, Ordering::Relaxed);
                entry.session.set_pending_will_deadline_ms(None);
                return Some(entry);
            }
            if !guard.contains_key(&key) && guard.len() >= self.capacity {
                if let Some(oldest_key) = guard
                    .iter()
                    .min_by_key(|(_, v)| v.seq)
                    .map(|(k, _)| k.clone())
                {
                    if let Some(old) = guard.remove(&oldest_key) {
                        old.session.set_pending_will_deadline_ms(None);
                        self.will_delay_overflow_total
                            .fetch_add(1, Ordering::Relaxed);
                        evicted = Some(old);
                    }
                }
            }
            guard.insert(key, entry);
        }
        self.notify.notify_one();
        evicted
    }

    /// Cancels and returns any pending delayed will for `(tenant, client_id)`.
    pub fn cancel(&self, tenant: &str, client_id: &str) -> Option<PendingWill> {
        let removed = self
            .entries
            .lock()
            .remove(&(tenant.to_string(), client_id.to_string()));
        if let Some(ref entry) = removed {
            entry.session.set_pending_will_deadline_ms(None);
        }
        removed
    }

    /// Cancels and drops all pending delayed wills for `tenant`.
    pub fn cancel_tenant(&self, tenant: &str) -> usize {
        let mut guard = self.entries.lock();
        let keys: Vec<(String, String)> =
            guard.keys().filter(|(t, _)| t == tenant).cloned().collect();
        let mut removed = 0;
        for key in keys {
            if let Some(entry) = guard.remove(&key) {
                entry.session.set_pending_will_deadline_ms(None);
                removed += 1;
            }
        }
        removed
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.entries.lock().values().map(|e| e.deadline).min()
    }

    fn drain_expired(&self, now: Instant) -> Vec<PendingWill> {
        let mut guard = self.entries.lock();
        let expired_keys: Vec<(String, String)> = guard
            .iter()
            .filter(|(_, v)| v.deadline <= now)
            .map(|(k, _)| k.clone())
            .collect();
        let mut out = Vec::with_capacity(expired_keys.len());
        for key in expired_keys {
            if let Some(entry) = guard.remove(&key) {
                entry.session.set_pending_will_deadline_ms(None);
                out.push(entry);
            }
        }
        out.sort_by_key(|e| e.seq);
        out
    }
}

/// Publishes one pending or evicted will and routes its deliveries to live
/// subscribers.
pub(crate) async fn publish_pending(shared: &Shared, entry: PendingWill) {
    let deliveries = publish_session_last_will(
        shared,
        &entry.session,
        &entry.tenant,
        entry.username.as_deref(),
        entry.verified_username.as_deref(),
        entry.peerhost.as_deref(),
        entry.will,
    )
    .await;
    let tc = crate::resolve_session_tenant_counters(&shared.metrics, Some(&entry.session)).or_else(
        || {
            shared
                .metrics
                .tenant_counters(&entry.tenant)
                .map(crate::TenantCounterRef::Owned)
        },
    );
    crate::route_deliveries_counted(shared, deliveries, tc.as_deref(), true);
}

/// Arms the delayed-will timer when `effective_delay > 0`, or returns
/// immediate deliveries when `effective_delay == 0`.
pub(crate) async fn arm_or_publish_will(
    shared: &Shared,
    session: &Arc<Session>,
    tenant: &str,
    username: Option<String>,
    verified_username: Option<String>,
    peerhost: Option<String>,
    will: StoredWill,
) -> Vec<(u64, BrokerFrame)> {
    let effective_delay = session.effective_will_delay_secs(&will);
    if effective_delay == 0 {
        return publish_session_last_will(
            shared,
            session,
            tenant,
            username.as_deref(),
            verified_username.as_deref(),
            peerhost.as_deref(),
            will,
        )
        .await;
    }
    if let Some(evicted) = shared.will_delay.schedule(
        session.clone(),
        tenant.to_string(),
        username,
        verified_username,
        peerhost,
        will,
        effective_delay,
    ) {
        publish_pending(shared, evicted).await;
    }
    Vec::new()
}

/// Handles a reconnect or Clean Start takeover against any pending delayed will:
/// `clean_start == false` cancels and discards it; `clean_start == true`
/// publishes it immediately.
pub(crate) async fn on_connect_bind(
    shared: &Shared,
    tenant: &str,
    client_id: &str,
    clean_start: bool,
) {
    let Some(pending) = shared.will_delay.cancel(tenant, client_id) else {
        return;
    };
    if clean_start {
        publish_pending(shared, pending).await;
    }
}

/// Incumbent session will captured before `connect_bind` replaces the connection.
pub(crate) struct IncumbentTakeoverWill {
    session: Arc<Session>,
    username: Option<String>,
    verified_username: Option<String>,
    peerhost: Option<String>,
    will: StoredWill,
    effective_delay: u32,
}

/// Captures an incumbent connected session's will before bind takeover.
pub(crate) fn take_incumbent_will(
    shared: &Shared,
    tenant: &str,
    client_id: &str,
    conn_id: u64,
) -> Option<IncumbentTakeoverWill> {
    shared
        .sessions
        .get_in_tenant(tenant, client_id)
        .filter(|s| *s.connected.read() && s.conn_id.read().is_some_and(|id| id != conn_id))
        .and_then(|s| {
            s.take_last_will().map(|will| {
                let effective_delay = s.effective_will_delay_secs(&will);
                IncumbentTakeoverWill {
                    session: s.clone(),
                    username: s.username.read().clone(),
                    verified_username: s.verified_username.read().clone(),
                    peerhost: s.peerhost.read().clone(),
                    will,
                    effective_delay,
                }
            })
        })
}

/// Publishes or restores the incumbent will after bind takeover completes.
pub(crate) async fn finish_incumbent_takeover_will(
    shared: &Shared,
    tenant: &str,
    conn_id: u64,
    stale_conn: Option<u64>,
    clean_start: bool,
    takeover: Option<IncumbentTakeoverWill>,
) {
    let Some(t) = takeover else {
        return;
    };
    if !stale_conn.is_some_and(|id| id != conn_id) {
        return;
    }
    // Publish the incumbent will immediately when Clean Start ends the
    // old session or effective_delay is zero. When clean_start is false
    // and effective_delay > 0, the new connection resumes the session
    // before the delay elapses, so suppress the will.
    if clean_start || t.effective_delay == 0 {
        let deliveries = publish_session_last_will(
            shared,
            &t.session,
            tenant,
            t.username.as_deref(),
            t.verified_username.as_deref(),
            t.peerhost.as_deref(),
            t.will,
        )
        .await;
        for (cid, routed) in deliveries {
            let _ = shared.conns.route(cid, routed);
        }
    } else if !t.session.has_will() {
        t.session.set_last_will(Some(t.will));
    }
}

/// Spawns the background reaper that fires expired delayed wills and processes
/// delayed wills queued by `DELETE /api/v1/clients/{clientid}`.
pub(crate) fn spawn(shared: Shared) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let mut api_rx = shared.will_delay.api_rx.lock().take();
    handle.spawn(async move {
        loop {
            let next_deadline = shared.will_delay.next_deadline();
            let sleep = async {
                match next_deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                () = sleep => {
                    let expired = shared.will_delay.drain_expired(Instant::now());
                    for entry in expired {
                        publish_pending(&shared, entry).await;
                    }
                }
                () = shared.will_delay.notify.notified() => {}
                msg = async {
                    match api_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let Some((session, will, delay_secs)) = msg else {
                        api_rx = None;
                        continue;
                    };
                    let username = session.username.read().clone();
                    let verified_username = session.verified_username.read().clone();
                    let peerhost = session.peerhost.read().clone();
                    let tenant = will.tenant.clone();
                    let to_publish = {
                        let _gate = shared.will_delay.reconnect_gate.lock().await;
                        if shared.sessions.is_tenant_blocked(&tenant) {
                            session.set_pending_will_deadline_ms(None);
                            continue;
                        }
                        let current = shared.sessions.get_in_tenant(&tenant, &session.client_id);
                        match current {
                            // The same session resumed before the API message was
                            // processed: MQTT suppresses its pending Will.
                            Some(ref active) if active.id == session.id && *active.connected.read() => None,
                            // A Clean Start replaced the kicked session: its
                            // old Will is due immediately.
                            Some(ref replacement) if replacement.id != session.id => Some(PendingWill {
                                seq: 0,
                                deadline: Instant::now(),
                                session,
                                tenant,
                                username,
                                verified_username,
                                peerhost,
                                will,
                            }),
                            _ => shared.will_delay.schedule(
                                session,
                                tenant,
                                username,
                                verified_username,
                                peerhost,
                                will,
                                delay_secs,
                            ),
                        }
                    };
                    if let Some(entry) = to_publish {
                        publish_pending(&shared, entry).await;
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_protocol::{QoS, Topic};
    use broker_session::SessionManager;
    use bytes::Bytes;

    #[tokio::test]
    async fn overflow_evicts_oldest_and_counts() {
        assert_eq!(MAX_PENDING_WILLS, 10_000);
        let store = WillDelayStore::with_capacity(2);
        let mgr = SessionManager::new();

        for i in 1..=3 {
            let cid = format!("c{i}");
            let (sess, _) = mgr.get_or_create(&cid, false);
            let will = StoredWill {
                tenant: "default".to_string(),
                topic: Topic::new(format!("t/{i}")).expect("valid topic"),
                qos: QoS::AtMostOnce,
                retain: false,
                payload: Bytes::from(format!("p{i}")),
                will_delay_interval: 30,
                payload_format: 0,
                message_expiry: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            };
            let evicted = store.schedule(sess, "default".to_string(), None, None, None, will, 30);
            if i < 3 {
                assert!(evicted.is_none());
            } else {
                let old = evicted.expect("third entry evicts oldest");
                assert_eq!(old.session.client_id, "c1");
            }
        }
        assert_eq!(store.len(), 2);
        assert_eq!(store.overflow_total(), 1);
    }
}
