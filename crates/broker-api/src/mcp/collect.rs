//! Temporary message collects behind the `subscribe_collect` tool.
//!
//! The tool registers one slot here, subscribes the same filter on the
//! live router under a synthetic client id, drains matching publishes
//! until its limit or its time bound, then removes both rows. The
//! publish paths feed this registry: the management publish path
//! (`crate::v5::clients::do_mgmt_publish`) and the kernel ingress
//! pipeline (`broker-node`, ingress hook). Idle publishes pay one
//! relaxed atomic load and nothing else.

use broker_protocol::{QoS, Topic, TopicFilter};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
};

use crate::admin_users::RecoverGuard;

/// Largest payload kept for one collected message, in bytes.
/// Larger payloads are cut and flagged.
pub const MAX_COLLECT_BYTES: usize = 64 * 1024;

/// Global pending byte budget across all active collect queues (64 MiB).
pub const MAX_GLOBAL_COLLECT_BYTES: usize = 64 * 1024 * 1024;

/// Maximum CAS loop attempts when reserving from [`MAX_GLOBAL_COLLECT_BYTES`].
pub const MAX_RESERVE_CAS_RETRIES: usize = 16;

// Reason: the largest collect asks for 100 messages, and the queue
// holds one burst past that while the handler drains.
const COLLECT_QUEUE: usize = 128;

// Reason: operator debugging is interactive. Eight concurrent collects
// bound the registry near 64 MiB in the worst case (8 slots times 128
// messages times 64 KiB). The ninth collect fails closed.
const MAX_COLLECTORS: usize = 8;

/// Prefix for synthetic client ids of temporary subscriptions.
/// The suffix is a process-unique counter, so two collects never share
/// an id.
const COLLECT_CLIENT_PREFIX: &str = "mcp-collect-";

/// One message handed to a running collect.
#[derive(Debug, Clone)]
pub(crate) struct CollectedMessage {
    pub(crate) topic: String,
    pub(crate) qos: u8,
    pub(crate) retain: bool,
    pub(crate) payload: Bytes,
    pub(crate) truncated: bool,
}

/// One running collect: its filter, its tenant and its queue.
struct CollectSlot {
    filter: TopicFilter,
    max_qos: u8,
    tenant: String,
    tx: tokio::sync::mpsc::Sender<CollectedMessage>,
}

/// Registry of running collects, shared by the tool and the publish
/// paths. Idle publishes pay one atomic load and nothing else.
pub struct CollectRegistry {
    active: AtomicUsize,
    next_id: AtomicU64,
    pending_bytes: Arc<AtomicUsize>,
    inner: std::sync::Mutex<HashMap<u64, CollectSlot>>,
}

/// Collect fails when the registry is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectError {
    /// Too many collects run.
    Full,
}

impl std::fmt::Display for CollectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full => write!(f, "too many concurrent collects"),
        }
    }
}

impl std::error::Error for CollectError {}

impl CollectRegistry {
    /// Empty registry. No collect runs.
    pub fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            pending_bytes: Arc::new(AtomicUsize::new(0)),
            inner: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Current reserved pending bytes across all active collect queues.
    #[cfg(test)]
    pub(crate) fn pending_bytes(&self) -> usize {
        self.pending_bytes.load(Ordering::Acquire)
    }

    /// Reserve `charge` bytes against [`MAX_GLOBAL_COLLECT_BYTES`].
    /// Zero-byte payloads skip accounting and always succeed.
    fn try_reserve_pending(&self, charge: usize) -> bool {
        if charge == 0 {
            return true;
        }
        let mut current = self.pending_bytes.load(Ordering::Relaxed);
        for _ in 0..MAX_RESERVE_CAS_RETRIES {
            let Some(next) = current.checked_add(charge) else {
                return false;
            };
            if next > MAX_GLOBAL_COLLECT_BYTES {
                return false;
            }
            match self.pending_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
        false
    }

    /// Release `bytes` previously reserved by [`CollectRegistry::feed`].
    pub(crate) fn release_pending(&self, bytes: usize) {
        if bytes > 0 {
            self.pending_bytes.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    /// Number of running collects. Tests use this; the publish path
    /// uses only the atomic fast path.
    #[cfg(test)]
    pub fn count(&self) -> usize {
        self.inner.lock().expect("registry lock").len()
    }

    /// Poison the inner lock on purpose for recovery tests.
    pub fn poison_for_test(&self) {
        let _guard = match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        panic!("poison registry lock");
    }

    /// Register one collect. Fails closed past [`MAX_COLLECTORS`].
    pub fn register(
        &self,
        filter: TopicFilter,
        max_qos: u8,
        tenant: &str,
    ) -> Result<CollectHandle, CollectError> {
        let (tx, rx) = tokio::sync::mpsc::channel(COLLECT_QUEUE);
        let mut slots = self.inner.lock().recover("registry lock");
        if slots.len() >= MAX_COLLECTORS {
            return Err(CollectError::Full);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        slots.insert(
            id,
            CollectSlot {
                filter: filter.clone(),
                max_qos,
                tenant: tenant.to_string(),
                tx,
            },
        );
        self.active.fetch_add(1, Ordering::Relaxed);
        Ok(CollectHandle {
            id,
            client_id: format!("{COLLECT_CLIENT_PREFIX}{id}"),
            filter,
            tenant: tenant.to_string(),
            rx,
        })
    }

    /// Remove one collect. Runs on every exit path through the guard.
    pub fn unregister(&self, id: u64) {
        let removed = self.inner.lock().recover("registry lock").remove(&id);
        if removed.is_some() {
            self.active.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Hand one published message to each matching collect.
    ///
    /// Fast path (no collect runs, the default): one relaxed atomic
    /// load and a return. No lock, no allocation, no clone. Slow path
    /// (a collect runs): one short lock, one filter test per slot, and
    /// one clone per matching slot. The queue send never blocks; a full
    /// queue drops the message.
    pub fn feed(&self, tenant: &str, topic: &Topic, qos: QoS, retain: bool, payload: &Bytes) {
        if self.active.load(Ordering::Relaxed) == 0 {
            return;
        }
        let qos_raw = u8::from(qos);
        let slots = self.inner.lock().recover("registry lock");
        for slot in slots.values() {
            if slot.tenant != tenant {
                continue;
            }
            if !slot.filter.matches(topic) {
                continue;
            }
            let charge = payload.len().min(MAX_COLLECT_BYTES);
            if !self.try_reserve_pending(charge) {
                continue;
            }
            let (bytes, truncated) = truncate_payload(payload);
            if slot
                .tx
                .try_send(CollectedMessage {
                    topic: topic.as_str().to_string(),
                    qos: std::cmp::min(qos_raw, slot.max_qos),
                    retain,
                    payload: bytes,
                    truncated,
                })
                .is_err()
            {
                self.release_pending(charge);
            }
        }
    }
}

/// Cut one payload to [`MAX_COLLECT_BYTES`]. Reports the cut.
pub(crate) fn truncate_payload(payload: &Bytes) -> (Bytes, bool) {
    if payload.len() > MAX_COLLECT_BYTES {
        (Bytes::copy_from_slice(&payload[..MAX_COLLECT_BYTES]), true)
    } else {
        (payload.clone(), false)
    }
}

impl Default for CollectRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// One registered collect: its id, its synthetic client id, its filter
/// and its queue. The guard below owns this and unregisters it.
pub struct CollectHandle {
    pub(crate) id: u64,
    pub(crate) client_id: String,
    pub(crate) filter: TopicFilter,
    pub(crate) tenant: String,
    pub(crate) rx: tokio::sync::mpsc::Receiver<CollectedMessage>,
}

/// Removes the temporary subscription on drop: the registry slot and
/// the router row. Covers every exit path, including a dropped client
/// connection mid-collect.
pub(crate) struct CollectGuard {
    pub(crate) registry: Arc<CollectRegistry>,
    pub(crate) router: Arc<broker_router::Router>,
    pub(crate) id: u64,
    pub(crate) client_id: String,
    pub(crate) filter: TopicFilter,
    pub(crate) tenant: String,
    pub(crate) rx: tokio::sync::mpsc::Receiver<CollectedMessage>,
}

impl Drop for CollectGuard {
    fn drop(&mut self) {
        self.registry.unregister(self.id);
        while let Ok(msg) = self.rx.try_recv() {
            self.registry.release_pending(msg.payload.len());
        }
        self.router
            .unsubscribe_in_tenant(&self.filter, &self.client_id, &self.tenant);
    }
}

/// Render one collected message. Binary payloads ride base64.
pub(crate) fn render_collected(next: &CollectedMessage) -> serde_json::Value {
    let (encoding, payload) = match std::str::from_utf8(&next.payload) {
        Ok(text) => ("plain", text.to_string()),
        Err(_) => ("base64", {
            use base64::engine::general_purpose::STANDARD as Base64;
            use base64::Engine as _;
            Base64.encode(next.payload.as_ref())
        }),
    };
    serde_json::json!({
        "topic": next.topic,
        "qos": next.qos,
        "retain": next.retain,
        "payload": payload,
        "payload_encoding": encoding,
        "truncated": next.truncated,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_starts_empty_and_feeds_nothing() {
        let registry = CollectRegistry::new();
        assert_eq!(registry.active.load(Ordering::Relaxed), 0);
        let topic = Topic::new("quiet/topic").expect("test topic is valid");
        registry.feed(
            broker_session::tenant::DEFAULT_TENANT_ID,
            &topic,
            QoS::AtMostOnce,
            false,
            &Bytes::from_static(b"hello"),
        );
        assert_eq!(registry.active.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn feed_matches_filter_and_tenant_only() {
        let registry = CollectRegistry::new();
        let filter = TopicFilter::new("sensors/+").expect("test filter is valid");
        let mut handle = registry
            .register(filter, 1, broker_session::tenant::DEFAULT_TENANT_ID)
            .expect("first collect registers");
        let topic = Topic::new("sensors/temp").expect("test topic is valid");
        registry.feed(
            broker_session::tenant::DEFAULT_TENANT_ID,
            &topic,
            QoS::AtLeastOnce,
            true,
            &Bytes::from_static(b"21"),
        );
        let next = handle.rx.try_recv().expect("matching publish arrives");
        assert_eq!(next.topic, "sensors/temp");
        assert_eq!(next.qos, 1);
        assert!(next.retain);
        assert_eq!(next.payload, Bytes::from_static(b"21"));
        assert!(!next.truncated);
        // Another tenant never feeds this collect.
        registry.feed(
            "tenant-b",
            &topic,
            QoS::AtLeastOnce,
            false,
            &Bytes::from_static(b"no"),
        );
        assert!(handle.rx.try_recv().is_err());
        // Another topic never feeds this collect.
        let other = Topic::new("other/topic").expect("test topic is valid");
        registry.feed(
            broker_session::tenant::DEFAULT_TENANT_ID,
            &other,
            QoS::AtMostOnce,
            false,
            &Bytes::from_static(b"no"),
        );
        assert!(handle.rx.try_recv().is_err());
        // QoS downgrades to the subscription maximum.
        let hot = Topic::new("sensors/hot").expect("test topic is valid");
        registry.feed(
            broker_session::tenant::DEFAULT_TENANT_ID,
            &hot,
            QoS::AtLeastOnce,
            false,
            &Bytes::from_static(b"x"),
        );
        assert_eq!(handle.rx.try_recv().expect("hot arrives").qos, 1);
        registry.unregister(handle.id);
        assert_eq!(registry.count(), 0);
        assert_eq!(registry.active.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn feed_cuts_payloads_past_64kib() {
        let registry = CollectRegistry::new();
        let filter = TopicFilter::new("big/#").expect("test filter is valid");
        let mut handle = registry
            .register(filter, 0, broker_session::tenant::DEFAULT_TENANT_ID)
            .expect("collect registers");
        let big = vec![b'A'; MAX_COLLECT_BYTES + 16];
        let topic = Topic::new("big/blob").expect("test topic is valid");
        registry.feed(
            broker_session::tenant::DEFAULT_TENANT_ID,
            &topic,
            QoS::AtMostOnce,
            false,
            &Bytes::from(big),
        );
        let next = handle.rx.try_recv().expect("big payload arrives");
        assert_eq!(next.payload.len(), MAX_COLLECT_BYTES);
        assert!(next.truncated);
        registry.unregister(handle.id);
    }

    #[test]
    fn registry_refuses_past_eight_collects() {
        let registry = CollectRegistry::new();
        let mut ids = Vec::new();
        for _ in 0..MAX_COLLECTORS {
            let filter = TopicFilter::new("busy/#").expect("test filter is valid");
            let handle = registry
                .register(filter, 0, broker_session::tenant::DEFAULT_TENANT_ID)
                .expect("collect registers");
            ids.push(handle.id);
        }
        let filter = TopicFilter::new("busy/#").expect("test filter is valid");
        assert!(registry
            .register(filter, 0, broker_session::tenant::DEFAULT_TENANT_ID)
            .is_err());
        for id in ids {
            registry.unregister(id);
        }
        assert_eq!(registry.count(), 0);
    }

    #[test]
    fn collect_renders_binary_as_base64() {
        let payload = Bytes::from_static(&[0xff, 0xfe, 0x00]);
        let rendered = render_collected(&CollectedMessage {
            topic: "mcp/bin".to_string(),
            qos: 0,
            retain: false,
            payload: payload.clone(),
            truncated: false,
        });
        assert_eq!(rendered["payload_encoding"], serde_json::json!("base64"));
        let text = rendered["payload"].as_str().expect("payload text");
        use base64::engine::general_purpose::STANDARD as Base64;
        use base64::Engine as _;
        assert_eq!(Base64.decode(text).expect("payload decodes"), payload);
    }

    #[test]
    fn truncate_payload_copies_prefix_and_does_not_pin_original() {
        let original = Bytes::from(vec![b'X'; MAX_COLLECT_BYTES + 256]);
        let orig_start = original.as_ptr() as usize;
        let orig_end = orig_start + original.len();

        let (cut, truncated) = truncate_payload(&original);
        assert!(truncated);
        assert_eq!(cut.len(), MAX_COLLECT_BYTES);
        assert_eq!(cut.as_ref(), &original[..MAX_COLLECT_BYTES]);

        let cut_ptr = cut.as_ptr() as usize;
        assert!(
            cut_ptr < orig_start || cut_ptr >= orig_end,
            "truncated payload must use an independent backing allocation"
        );

        let small = Bytes::from_static(b"small-payload");
        let (cloned, small_truncated) = truncate_payload(&small);
        assert!(!small_truncated);
        assert_eq!(cloned.as_ptr(), small.as_ptr());
    }

    #[test]
    fn collect_registry_enforces_global_pending_byte_budget_and_reclaims_on_drop() {
        let registry = Arc::new(CollectRegistry::new());
        let router = Arc::new(broker_router::Router::new());
        let filter = TopicFilter::new("budget/#").expect("test filter is valid");
        let topic = Topic::new("budget/msg").expect("test topic is valid");
        let full_chunk = Bytes::from(vec![b'B'; MAX_COLLECT_BYTES]);

        // Part 1: channel-full try_send failure must release its reservation without leaking.
        let h0 = registry
            .register(filter.clone(), 0, broker_session::tenant::DEFAULT_TENANT_ID)
            .expect("slot 0 registers");
        let g0 = CollectGuard {
            registry: registry.clone(),
            router: router.clone(),
            id: h0.id,
            client_id: h0.client_id,
            filter: h0.filter,
            tenant: h0.tenant,
            rx: h0.rx,
        };
        for _ in 0..(COLLECT_QUEUE + 2) {
            registry.feed(
                broker_session::tenant::DEFAULT_TENANT_ID,
                &topic,
                QoS::AtMostOnce,
                false,
                &full_chunk,
            );
        }
        assert_eq!(
            registry.pending_bytes(),
            COLLECT_QUEUE * MAX_COLLECT_BYTES,
            "failed try_send must release reserved bytes"
        );
        drop(g0);
        assert_eq!(
            registry.pending_bytes(),
            0,
            "dropping guard must drain rx and return pending_bytes to 0"
        );

        // Part 2: 8 concurrent slots fill MAX_GLOBAL_COLLECT_BYTES (64 MiB); excess is dropped.
        let mut guards = Vec::with_capacity(MAX_COLLECTORS);
        for _ in 0..MAX_COLLECTORS {
            let h = registry
                .register(filter.clone(), 0, broker_session::tenant::DEFAULT_TENANT_ID)
                .expect("collect registers");
            guards.push(CollectGuard {
                registry: registry.clone(),
                router: router.clone(),
                id: h.id,
                client_id: h.client_id,
                filter: h.filter,
                tenant: h.tenant,
                rx: h.rx,
            });
        }
        for _ in 0..(COLLECT_QUEUE + 2) {
            registry.feed(
                broker_session::tenant::DEFAULT_TENANT_ID,
                &topic,
                QoS::AtMostOnce,
                false,
                &full_chunk,
            );
        }
        assert_eq!(registry.pending_bytes(), MAX_GLOBAL_COLLECT_BYTES);
        drop(guards);
        assert_eq!(registry.pending_bytes(), 0);
    }
}
