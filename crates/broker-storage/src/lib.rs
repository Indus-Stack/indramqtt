#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

pub mod offline;
pub mod stream;
pub mod subscriptions;
pub use offline::{OfflineConfig, OfflineQueueStore, OfflineRecord};
pub use stream::{DurableStreamStore, FsyncPolicy, StreamConfig, StreamRecord};
pub use subscriptions::{SubscriptionConfig, SubscriptionRecord, SubscriptionStore};

use async_trait::async_trait;
use broker_protocol::{QoS, Topic, TopicFilter};
use bytes::Bytes;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum StorageError {
    #[error("Message not found at offset: {0}")]
    NotFound(u64),

    #[error("Storage engine failure: {0}")]
    Engine(String),
}

pub type Result<T> = std::result::Result<T, StorageError>;

/// MQTT 5.0 PUBLISH / Will properties persisted alongside retained, queued,
/// and inflight messages so replays preserve them unaltered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoredV5Props {
    pub payload_format: u8,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Vec<u8>>,
    pub user_properties: Vec<(String, String)>,
}

impl StoredV5Props {
    pub fn is_empty(&self) -> bool {
        self.payload_format == 0
            && self.content_type.is_none()
            && self.response_topic.is_none()
            && self.correlation_data.is_none()
            && self.user_properties.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMessage {
    pub offset: u64,
    pub topic: Topic,
    pub qos: QoS,
    pub retain: bool,
    pub payload: Bytes,
    /// Publish time recorded where the message is already being written
    /// (retained store / append), as millis since the Unix epoch.
    /// `None` means the message predates timestamp recording; API reads
    /// must omit the field rather than substituting anything.
    pub publish_at_ms: Option<u64>,
    /// MQTT 5.0 Message Expiry Interval in seconds. `None` means the
    /// message never expires. Recorded where the message is already being
    /// written (retained store / offline queue / inflight).
    pub message_expiry_interval: Option<u32>,
    /// MQTT 5.0 PUBLISH properties preserved across retained replay.
    pub v5_props: StoredV5Props,
}

impl StoredMessage {
    /// True when the message has elapsed past its expiry interval.
    /// Messages with no expiry interval or no publish timestamp never
    /// expire.
    pub fn is_expired(&self) -> bool {
        let Some(publish_at_ms) = self.publish_at_ms else {
            return false;
        };
        let Some(interval) = self.message_expiry_interval else {
            return false;
        };
        let elapsed_ms = now_ms().saturating_sub(publish_at_ms);
        elapsed_ms >= interval as u64 * 1_000
    }

    /// Remaining expiry seconds, or `None` if the message never expires
    /// or has already expired. Callers should check `is_expired` first.
    pub fn remaining_expiry_secs(&self) -> Option<u32> {
        let Some(publish_at_ms) = self.publish_at_ms else {
            return self.message_expiry_interval;
        };
        let interval = self.message_expiry_interval?;
        let elapsed_ms = now_ms().saturating_sub(publish_at_ms);
        let elapsed_secs = elapsed_ms / 1_000;
        if elapsed_secs >= interval as u64 {
            return None;
        }
        Some(interval.saturating_sub(elapsed_secs as u32))
    }
}

/// Current wall-clock time as millis since the Unix epoch. Read once per
/// stored message on the write path (retained/appends are rare), never
/// on the delivery hot path.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[async_trait]
pub trait MessageStore: Send + Sync {
    async fn append(&self, topic: Topic, qos: QoS, retain: bool, payload: Bytes) -> Result<u64>;
    async fn get(&self, offset: u64) -> Result<StoredMessage>;
}

/// Result of one tenant retained write.
///
/// The store decides inside its single write lock. Callers count
/// a per-tenant drop without extra reads. Global drops carry no
/// tenant count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetainedWriteOutcome {
    /// The topic is stored.
    Stored,
    /// A new topic drops at the per-tenant cap.
    DroppedPerTenantLimit,
    /// A new topic drops at the global cap.
    DroppedGlobalLimit,
}

/// Callback invoked when an expired retained message is evicted on lookup.
pub type RetainedExpiryDropHook = Arc<dyn Fn(&Topic, QoS, &str) + Send + Sync>;

#[async_trait]
pub trait RetainedStore: Send + Sync {
    async fn set_retained(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
    ) -> Result<()>;
    async fn get_retained(&self, topic: &Topic) -> Result<Option<StoredMessage>>;
    async fn clear_retained(&self, topic: &Topic) -> Result<()>;
    /// All retained messages whose topic matches `filter`, ordered by
    /// topic for deterministic delivery to new subscribers. Expired
    /// messages are filtered out.
    async fn find_matching(&self, filter: &TopicFilter) -> Result<Vec<StoredMessage>>;
    /// Tenant-scoped retained (MT-02): the same topic string in two
    /// tenants holds two independent retained messages; matching, reads
    /// and clears in one tenant never observe another tenant's messages.
    /// The default tenant follows the unscoped path with identical
    /// semantics. Subscribe-time and publish-time callers pass the
    /// subscriber's/publisher's tenant (MT-01 id).
    async fn set_retained_in_tenant(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
        tenant: &str,
    ) -> Result<()>;
    /// Store one tenant retained topic and report the outcome.
    ///
    /// The check and the write share one write lock. The publish
    /// path uses this call and takes no extra lock. The default
    /// impl stores through the plain call and reports stored.
    async fn set_retained_in_tenant_checked(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
        tenant: &str,
    ) -> Result<RetainedWriteOutcome> {
        self.set_retained_in_tenant(topic, qos, payload, message_expiry_interval, tenant)
            .await
            .map(|()| RetainedWriteOutcome::Stored)
    }
    /// Store one tenant retained topic with MQTT 5.0 properties and report the outcome.
    async fn set_retained_in_tenant_checked_with_props(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
        v5_props: StoredV5Props,
        tenant: &str,
    ) -> Result<RetainedWriteOutcome> {
        let _ = v5_props;
        self.set_retained_in_tenant_checked(topic, qos, payload, message_expiry_interval, tenant)
            .await
    }
    async fn get_retained_in_tenant(
        &self,
        topic: &Topic,
        tenant: &str,
    ) -> Result<Option<StoredMessage>>;
    async fn clear_retained_in_tenant(&self, topic: &Topic, tenant: &str) -> Result<()>;
    async fn find_matching_in_tenant(
        &self,
        filter: &TopicFilter,
        tenant: &str,
    ) -> Result<Vec<StoredMessage>>;

    /// Bounded variant of `find_matching_in_tenant`: returns at most
    /// `match_limit` sorted matches, stops after inspecting `scan_budget`
    /// entries, and reports `scanned` so callers can charge sparse/empty
    /// lookups against a request-wide budget.
    async fn find_matching_in_tenant_bounded(
        &self,
        filter: &TopicFilter,
        tenant: &str,
        match_limit: usize,
        scan_budget: usize,
    ) -> Result<(Vec<StoredMessage>, bool, usize)> {
        let mut matched = self.find_matching_in_tenant(filter, tenant).await?;
        let scanned = matched.len().min(scan_budget);
        let truncated = matched.len() > match_limit || matched.len() > scan_budget;
        if truncated {
            matched.clear();
        }
        Ok((matched, truncated, scanned))
    }
    /// Total retained entries across all tenants (for the global
    /// `stats.retained` counter). O(1) map length, no scan, no allocation.
    async fn count_retained(&self) -> Result<usize>;
    /// Retained entries in one tenant. O(1) counter read, never a scan.
    async fn count_retained_in_tenant(&self, tenant: &str) -> Result<usize> {
        let _ = tenant;
        Ok(0)
    }
    /// Set the default per-tenant retained cap (0 = unlimited).
    fn set_default_retained_per_tenant_cap(&self, _cap: usize) {}
    /// Set one tenant retained cap (0 = unlimited).
    fn set_retained_per_tenant_cap(&self, _tenant: &str, _cap: usize) {}
    /// Effective retained cap for one tenant (0 = unlimited).
    fn retained_cap_for_tenant(&self, _tenant: &str) -> usize {
        DEFAULT_MAX_RETAINED_PER_TENANT
    }
    /// Register a callback invoked when an expired retained message is evicted on lookup.
    fn set_expiry_drop_hook(&self, _hook: RetainedExpiryDropHook) {}
    /// Removes every retained entry of one tenant together with its cap
    /// override and its count, and returns the number of entries removed.
    /// Used when the operator deletes a tenant, so a later tenant with the
    /// same name starts empty.
    async fn clear_tenant(&self, _tenant: &str) -> Result<usize> {
        Ok(0)
    }
}

#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn update_cursor(&self, session_id: u64, offset: u64) -> Result<()>;
    async fn get_cursor(&self, session_id: u64) -> Result<u64>;
}

/// Tenant id for retained entries with no tenant attribute (MT-01
/// default). Single-tenant installs only ever carry this value, so their
/// store/clear/match path is identical to the pre-tenancy one.
pub const DEFAULT_TENANT_ID: &str = "default";

/// Longest tenant tag stored on a retained key. Mirrors the MT-01 render
/// bound so one key's tenant part can never outgrow the assignment it came
/// from: at most ~128 bytes of shared string per retained topic. Empty or
/// overlong ids fall back to the default tenant (fail closed, never another
/// tenant's).
pub const MAX_TENANT_ID_LEN: usize = 128;

/// Clamp a tenant id to what a retained key may store: empty or overlong
/// ids become the default tenant (fail closed, never another tenant's).
fn normalize_tenant_key(tenant: &str) -> std::sync::Arc<str> {
    if tenant.is_empty() || tenant.len() > MAX_TENANT_ID_LEN {
        std::sync::Arc::from(DEFAULT_TENANT_ID)
    } else {
        std::sync::Arc::from(tenant)
    }
}

/// Maximum retained topics held by [`MemoryStore`].
///
/// The map holds at most this many `(tenant, topic)` pairs across all
/// tenants; inserts past the cap keep delivery working but drop the new
/// topic (existing topics may still be replaced), so one client cannot
/// balloon the node. The cap stays global so per-tenant memory is bounded
/// by the same limit with no second unlimited default (per-tenant
/// accounting arrives in MT-04). Management-plane
/// reads clone at most one entry (single lookup) or a bounded page (list),
/// never scanning without a cap, and take only short read locks so they
/// never block delivery.
///
/// Each entry holds one shared topic string plus payload.
/// 100_000 entries bound total retained state.
/// Inserts past the cap drop the new topic.
pub const MAX_RETAINED_MESSAGES: usize = 100_000;

/// Default max retained topics per tenant (0 = unlimited).
///
/// The broker sets no per-tenant bound unless the operator sets one. The
/// global bound [`MAX_RETAINED_MESSAGES`] always applies.
pub const DEFAULT_MAX_RETAINED_PER_TENANT: usize = 0;

/// One retained table plus its per-tenant counts and caps.
///
/// Counts and caps live beside the map under the same lock, so a
/// retained write pays one lock and two integer compares, never a
/// scan and never a second lock. The deliver path takes no lock here.
struct RetainedInner {
    by_tenant: HashMap<std::sync::Arc<str>, HashMap<Topic, StoredMessage>>,
    total: usize,
    per_tenant: HashMap<std::sync::Arc<str>, usize>,
    caps: HashMap<std::sync::Arc<str>, usize>,
    default_cap: usize,
}

impl RetainedInner {
    fn remove_entry(
        &mut self,
        scope: &std::sync::Arc<str>,
        topic: &Topic,
    ) -> Option<StoredMessage> {
        let (msg, empty) = {
            let tenant_map = self.by_tenant.get_mut(scope.as_ref())?;
            let msg = tenant_map.remove(topic)?;
            (msg, tenant_map.is_empty())
        };
        if empty {
            self.by_tenant.remove(scope.as_ref());
        }
        self.total = self.total.saturating_sub(1);
        if let Some(count) = self.per_tenant.get_mut(scope.as_ref()) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.per_tenant.remove(scope.as_ref());
            }
        }
        Some(msg)
    }
}

impl Default for RetainedInner {
    fn default() -> Self {
        Self {
            by_tenant: HashMap::new(),
            total: 0,
            per_tenant: HashMap::new(),
            caps: HashMap::new(),
            default_cap: DEFAULT_MAX_RETAINED_PER_TENANT,
        }
    }
}

/// In-memory storage engine for local fast tests and zero-disk development.
#[derive(Default)]
pub struct MemoryStore {
    messages: RwLock<Vec<StoredMessage>>,
    retained: RwLock<RetainedInner>,
    cursors: RwLock<HashMap<u64, u64>>,
    expiry_drop_hook: RwLock<Option<RetainedExpiryDropHook>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a callback invoked when an expired retained message is evicted on lookup.
    pub fn set_expiry_drop_hook(&self, hook: RetainedExpiryDropHook) {
        *self.expiry_drop_hook.write() = Some(hook);
    }

    fn on_expired_drop(&self, topic: &Topic, qos: QoS, tenant: &str) {
        let hook = self.expiry_drop_hook.read().clone();
        if let Some(cb) = hook {
            cb(topic, qos, tenant);
        }
    }

    /// Retained topics held by one tenant.
    ///
    /// Reads one integer under the same short read lock, never a scan.
    pub fn count_retained_in_tenant_sync(&self, tenant: &str) -> usize {
        let scope = normalize_tenant_key(tenant);
        self.retained
            .read()
            .per_tenant
            .get(scope.as_ref())
            .copied()
            .unwrap_or(0)
    }

    /// Set the default per-tenant retained cap (0 = unlimited).
    ///
    /// Applies to tenants with no override. Boot and API paths only.
    pub fn set_default_retained_per_tenant_cap(&self, cap: usize) {
        self.retained.write().default_cap = cap;
    }

    /// Set one tenant retained cap (0 = unlimited).
    ///
    /// Applies on the next retained write in that tenant. Boot and
    /// API paths only; the publish path never calls this.
    pub fn set_retained_per_tenant_cap(&self, tenant: &str, cap: usize) {
        let scope = normalize_tenant_key(tenant);
        self.retained.write().caps.insert(scope, cap);
    }

    /// Effective retained cap for one tenant (0 = unlimited).
    pub fn retained_cap_for_tenant_sync(&self, tenant: &str) -> usize {
        let scope = normalize_tenant_key(tenant);
        let inner = self.retained.read();
        inner
            .caps
            .get(scope.as_ref())
            .copied()
            .unwrap_or(inner.default_cap)
    }
}

#[async_trait]
impl MessageStore for MemoryStore {
    async fn append(&self, topic: Topic, qos: QoS, retain: bool, payload: Bytes) -> Result<u64> {
        let mut msgs = self.messages.write();
        let offset = msgs.len() as u64;
        msgs.push(StoredMessage {
            offset,
            topic,
            qos,
            retain,
            payload,
            publish_at_ms: Some(now_ms()),
            message_expiry_interval: None,
            v5_props: StoredV5Props::default(),
        });
        Ok(offset)
    }

    async fn get(&self, offset: u64) -> Result<StoredMessage> {
        let msgs = self.messages.read();
        msgs.get(offset as usize)
            .cloned()
            .ok_or(StorageError::NotFound(offset))
    }
}

#[async_trait]
impl RetainedStore for MemoryStore {
    async fn set_retained(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
    ) -> Result<()> {
        self.set_retained_in_tenant(
            topic,
            qos,
            payload,
            message_expiry_interval,
            DEFAULT_TENANT_ID,
        )
        .await
    }

    async fn get_retained(&self, topic: &Topic) -> Result<Option<StoredMessage>> {
        self.get_retained_in_tenant(topic, DEFAULT_TENANT_ID).await
    }

    async fn clear_retained(&self, topic: &Topic) -> Result<()> {
        self.clear_retained_in_tenant(topic, DEFAULT_TENANT_ID)
            .await
    }

    async fn find_matching(&self, filter: &TopicFilter) -> Result<Vec<StoredMessage>> {
        self.find_matching_in_tenant(filter, DEFAULT_TENANT_ID)
            .await
    }

    async fn set_retained_in_tenant(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
        tenant: &str,
    ) -> Result<()> {
        self.set_retained_in_tenant_checked(topic, qos, payload, message_expiry_interval, tenant)
            .await
            .map(|_| ())
    }

    async fn set_retained_in_tenant_checked(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
        tenant: &str,
    ) -> Result<RetainedWriteOutcome> {
        self.set_retained_in_tenant_checked_with_props(
            topic,
            qos,
            payload,
            message_expiry_interval,
            StoredV5Props::default(),
            tenant,
        )
        .await
    }

    async fn set_retained_in_tenant_checked_with_props(
        &self,
        topic: Topic,
        qos: QoS,
        payload: Bytes,
        message_expiry_interval: Option<u32>,
        v5_props: StoredV5Props,
        tenant: &str,
    ) -> Result<RetainedWriteOutcome> {
        let scope = normalize_tenant_key(tenant);
        let mut inner = self.retained.write();
        let is_new = !inner
            .by_tenant
            .get(scope.as_ref())
            .is_some_and(|m| m.contains_key(&topic));
        if is_new && inner.total >= MAX_RETAINED_MESSAGES {
            return Ok(RetainedWriteOutcome::DroppedGlobalLimit);
        }
        if is_new {
            let cap = inner
                .caps
                .get(scope.as_ref())
                .copied()
                .unwrap_or(inner.default_cap);
            if cap > 0 {
                let used = inner.per_tenant.get(scope.as_ref()).copied().unwrap_or(0);
                if used >= cap {
                    return Ok(RetainedWriteOutcome::DroppedPerTenantLimit);
                }
            }
        }
        let msg = StoredMessage {
            offset: 0,
            topic: topic.clone(),
            qos,
            retain: true,
            payload,
            publish_at_ms: Some(now_ms()),
            message_expiry_interval,
            v5_props,
        };
        inner
            .by_tenant
            .entry(std::sync::Arc::clone(&scope))
            .or_default()
            .insert(topic, msg);
        if is_new {
            inner.total += 1;
            *inner.per_tenant.entry(scope).or_insert(0) += 1;
        }
        Ok(RetainedWriteOutcome::Stored)
    }

    async fn get_retained_in_tenant(
        &self,
        topic: &Topic,
        tenant: &str,
    ) -> Result<Option<StoredMessage>> {
        let scope = normalize_tenant_key(tenant);
        let mut expired = false;
        let mut qos_for_drop = QoS::AtMostOnce;
        let mut msg_out = None;
        {
            let inner = self.retained.read();
            if let Some(msg) = inner
                .by_tenant
                .get(scope.as_ref())
                .and_then(|m| m.get(topic))
            {
                let remaining = msg.remaining_expiry_secs();
                let is_exp = msg.is_expired()
                    || (msg.message_expiry_interval.is_some()
                        && (remaining.is_none() || remaining == Some(0)));
                if is_exp {
                    expired = true;
                    qos_for_drop = msg.qos;
                } else {
                    let mut m = msg.clone();
                    if m.message_expiry_interval.is_some() {
                        m.message_expiry_interval = remaining;
                    }
                    msg_out = Some(m);
                }
            }
        }
        if expired {
            self.retained.write().remove_entry(&scope, topic);
            self.on_expired_drop(topic, qos_for_drop, tenant);
            return Ok(None);
        }
        Ok(msg_out)
    }

    async fn clear_retained_in_tenant(&self, topic: &Topic, tenant: &str) -> Result<()> {
        let scope = normalize_tenant_key(tenant);
        let mut inner = self.retained.write();
        inner.remove_entry(&scope, topic);
        Ok(())
    }

    async fn clear_tenant(&self, tenant: &str) -> Result<usize> {
        let scope = normalize_tenant_key(tenant);
        // The default tenant never leaves.
        if scope.as_ref() == DEFAULT_TENANT_ID {
            return Ok(0);
        }
        let mut inner = self.retained.write();
        let removed = inner
            .by_tenant
            .remove(scope.as_ref())
            .map_or(0, |m| m.len());
        inner.total = inner.total.saturating_sub(removed);
        inner.per_tenant.remove(scope.as_ref());
        inner.caps.remove(scope.as_ref());
        Ok(removed)
    }

    async fn find_matching_in_tenant(
        &self,
        filter: &TopicFilter,
        tenant: &str,
    ) -> Result<Vec<StoredMessage>> {
        let scope = normalize_tenant_key(tenant);
        let mut matched: Vec<StoredMessage> = Vec::new();
        let mut expired_entries: Vec<(Topic, QoS)> = Vec::new();
        {
            let inner = self.retained.read();
            if let Some(tenant_map) = inner.by_tenant.get(scope.as_ref()) {
                for msg in tenant_map.values() {
                    if filter.matches(&msg.topic) {
                        let remaining = msg.remaining_expiry_secs();
                        let is_exp = msg.is_expired()
                            || (msg.message_expiry_interval.is_some()
                                && (remaining.is_none() || remaining == Some(0)));
                        if is_exp {
                            expired_entries.push((msg.topic.clone(), msg.qos));
                        } else {
                            let mut m = msg.clone();
                            if m.message_expiry_interval.is_some() {
                                m.message_expiry_interval = remaining;
                            }
                            matched.push(m);
                        }
                    }
                }
            }
        }
        if !expired_entries.is_empty() {
            let mut inner = self.retained.write();
            for (topic, _) in &expired_entries {
                inner.remove_entry(&scope, topic);
            }
            drop(inner);
            for (topic, qos) in expired_entries {
                self.on_expired_drop(&topic, qos, tenant);
            }
        }
        matched.sort_by(|a, b| a.topic.as_str().cmp(b.topic.as_str()));
        Ok(matched)
    }

    async fn find_matching_in_tenant_bounded(
        &self,
        filter: &TopicFilter,
        tenant: &str,
        match_limit: usize,
        scan_budget: usize,
    ) -> Result<(Vec<StoredMessage>, bool, usize)> {
        let scope = normalize_tenant_key(tenant);
        if !filter.as_str().contains('+') && !filter.as_str().contains('#') {
            if let Ok(exact_topic) = Topic::new(filter.as_str()) {
                let mut expired = false;
                let mut qos_for_drop = QoS::AtMostOnce;
                let mut msg_out = None;
                {
                    let inner = self.retained.read();
                    if let Some(msg) = inner
                        .by_tenant
                        .get(scope.as_ref())
                        .and_then(|m| m.get(&exact_topic))
                    {
                        let remaining = msg.remaining_expiry_secs();
                        let is_exp = msg.is_expired()
                            || (msg.message_expiry_interval.is_some()
                                && (remaining.is_none() || remaining == Some(0)));
                        if is_exp {
                            expired = true;
                            qos_for_drop = msg.qos;
                        } else {
                            let mut m = msg.clone();
                            if m.message_expiry_interval.is_some() {
                                m.message_expiry_interval = remaining;
                            }
                            msg_out = Some(m);
                        }
                    }
                }
                if expired {
                    self.retained.write().remove_entry(&scope, &exact_topic);
                    self.on_expired_drop(&exact_topic, qos_for_drop, tenant);
                    return Ok((Vec::new(), false, 1));
                }
                if let Some(m) = msg_out {
                    if match_limit == 0 {
                        return Ok((Vec::new(), true, 1));
                    }
                    return Ok((vec![m], false, 1));
                }
            }
            return Ok((Vec::new(), false, 0));
        }
        let mut scanned = 0usize;
        let mut refs: Vec<StoredMessage> = Vec::with_capacity(match_limit.min(64));
        let mut expired_entries: Vec<(Topic, QoS)> = Vec::new();
        let mut truncated = false;
        {
            let inner = self.retained.read();
            if let Some(tenant_map) = inner.by_tenant.get(scope.as_ref()) {
                for msg in tenant_map.values() {
                    if scanned >= scan_budget {
                        truncated = true;
                        break;
                    }
                    scanned += 1;
                    if filter.matches(&msg.topic) {
                        let remaining = msg.remaining_expiry_secs();
                        let is_exp = msg.is_expired()
                            || (msg.message_expiry_interval.is_some()
                                && (remaining.is_none() || remaining == Some(0)));
                        if is_exp {
                            expired_entries.push((msg.topic.clone(), msg.qos));
                        } else {
                            let mut m = msg.clone();
                            if m.message_expiry_interval.is_some() {
                                m.message_expiry_interval = remaining;
                            }
                            if match_limit == 0 || refs.len() >= match_limit {
                                truncated = true;
                                break;
                            }
                            refs.push(m);
                        }
                    }
                }
            }
        }
        if !expired_entries.is_empty() {
            let mut inner = self.retained.write();
            for (topic, _) in &expired_entries {
                inner.remove_entry(&scope, topic);
            }
            drop(inner);
            for (topic, qos) in expired_entries {
                self.on_expired_drop(&topic, qos, tenant);
            }
        }
        if truncated {
            return Ok((Vec::new(), true, scanned));
        }
        refs.sort_by(|a, b| a.topic.as_str().cmp(b.topic.as_str()));
        Ok((refs, false, scanned))
    }

    async fn count_retained(&self) -> Result<usize> {
        Ok(self.retained.read().total)
    }

    async fn count_retained_in_tenant(&self, tenant: &str) -> Result<usize> {
        Ok(self.count_retained_in_tenant_sync(tenant))
    }

    fn set_default_retained_per_tenant_cap(&self, cap: usize) {
        self.set_default_retained_per_tenant_cap(cap);
    }

    fn set_expiry_drop_hook(&self, hook: RetainedExpiryDropHook) {
        self.set_expiry_drop_hook(hook);
    }

    fn set_retained_per_tenant_cap(&self, tenant: &str, cap: usize) {
        self.set_retained_per_tenant_cap(tenant, cap);
    }

    fn retained_cap_for_tenant(&self, tenant: &str) -> usize {
        self.retained_cap_for_tenant_sync(tenant)
    }
}

#[async_trait]
impl SessionStore for MemoryStore {
    async fn update_cursor(&self, session_id: u64, offset: u64) -> Result<()> {
        let mut cursors = self.cursors.write();
        cursors.insert(session_id, offset);
        Ok(())
    }

    async fn get_cursor(&self, session_id: u64) -> Result<u64> {
        let cursors = self.cursors.read();
        Ok(cursors.get(&session_id).copied().unwrap_or(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_memory_store() {
        let store = MemoryStore::new();
        let topic = Topic::new("telemetry/temp").unwrap();
        let offset = store
            .append(
                topic.clone(),
                QoS::AtLeastOnce,
                false,
                Bytes::from_static(b"25.4"),
            )
            .await
            .unwrap();

        assert_eq!(offset, 0);
        let msg = store.get(offset).await.unwrap();
        assert_eq!(msg.payload, Bytes::from_static(b"25.4"));

        store.update_cursor(101, offset).await.unwrap();
        assert_eq!(store.get_cursor(101).await.unwrap(), offset);
    }

    #[tokio::test]
    async fn clear_tenant_removes_entries_cap_and_count() {
        let store = MemoryStore::new();
        let topic = Topic::new("device/state").unwrap();
        store.set_retained_per_tenant_cap("t-gone", 5);
        for tenant in ["t-gone", "t-kept", DEFAULT_TENANT_ID] {
            store
                .set_retained_in_tenant(
                    topic.clone(),
                    QoS::AtMostOnce,
                    Bytes::from_static(b"v"),
                    None,
                    tenant,
                )
                .await
                .unwrap();
        }
        assert_eq!(store.clear_tenant("t-gone").await.unwrap(), 1);
        assert!(store
            .get_retained_in_tenant(&topic, "t-gone")
            .await
            .unwrap()
            .is_none());
        assert_eq!(store.count_retained_in_tenant_sync("t-gone"), 0);
        assert_eq!(
            store.retained_cap_for_tenant_sync("t-gone"),
            DEFAULT_MAX_RETAINED_PER_TENANT,
            "the cap override is gone"
        );
        for tenant in ["t-kept", DEFAULT_TENANT_ID] {
            assert!(store
                .get_retained_in_tenant(&topic, tenant)
                .await
                .unwrap()
                .is_some());
        }
        // The default tenant is never cleared.
        assert_eq!(store.clear_tenant(DEFAULT_TENANT_ID).await.unwrap(), 0);
        assert_eq!(store.count_retained().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_retained_set_get_clear() {
        let store = MemoryStore::new();
        let topic = Topic::new("device/state").unwrap();

        assert!(store.get_retained(&topic).await.unwrap().is_none());

        store
            .set_retained(
                topic.clone(),
                QoS::AtMostOnce,
                Bytes::from_static(b"online"),
                None,
            )
            .await
            .unwrap();
        let msg = store.get_retained(&topic).await.unwrap().expect("stored");
        assert_eq!(msg.payload, Bytes::from_static(b"online"));
        assert!(msg.retain);

        // Replace keeps only the latest value.
        store
            .set_retained(
                topic.clone(),
                QoS::AtLeastOnce,
                Bytes::from_static(b"away"),
                None,
            )
            .await
            .unwrap();
        let msg = store.get_retained(&topic).await.unwrap().expect("replaced");
        assert_eq!(msg.payload, Bytes::from_static(b"away"));
        assert_eq!(msg.qos, QoS::AtLeastOnce);

        store.clear_retained(&topic).await.unwrap();
        assert!(store.get_retained(&topic).await.unwrap().is_none());

        // Clearing an absent topic is a no-op.
        store.clear_retained(&topic).await.unwrap();
    }

    #[tokio::test]
    async fn test_find_matching_exact_and_wildcards() {
        let store = MemoryStore::new();
        for (topic, payload) in [
            ("device/state", "online"),
            ("device/battery", "87"),
            ("sensors/temperature", "21.5"),
        ] {
            store
                .set_retained(
                    Topic::new(topic).unwrap(),
                    QoS::AtMostOnce,
                    Bytes::from(payload),
                    None,
                )
                .await
                .unwrap();
        }

        // Exact filter matches one.
        let matched = store
            .find_matching(&TopicFilter::new("device/state").unwrap())
            .await
            .unwrap();
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].payload, Bytes::from_static(b"online"));

        // Single-level wildcard.
        let matched = store
            .find_matching(&TopicFilter::new("device/+").unwrap())
            .await
            .unwrap();
        assert_eq!(matched.len(), 2);
        // Deterministic topic order.
        assert_eq!(matched[0].topic.as_str(), "device/battery");
        assert_eq!(matched[1].topic.as_str(), "device/state");

        // Multi-level wildcard.
        let f_all = TopicFilter::new("#").unwrap();
        let matched = store.find_matching(&f_all).await.unwrap();
        assert_eq!(matched.len(), 3);
        let (zero, trunc0, scan0) = store
            .find_matching_in_tenant_bounded(&f_all, DEFAULT_TENANT_ID, 0, 10)
            .await
            .unwrap();
        assert!(zero.is_empty());
        assert!(trunc0);
        assert_eq!(scan0, 1);
        let (over, trunc1, scan1) = store
            .find_matching_in_tenant_bounded(&f_all, DEFAULT_TENANT_ID, 1, 10)
            .await
            .unwrap();
        assert!(over.is_empty());
        assert!(trunc1);
        assert_eq!(scan1, 2);
        let (miss, trunc_miss, scan_miss) = store
            .find_matching_in_tenant_bounded(
                &TopicFilter::new("nonexistent/+").unwrap(),
                DEFAULT_TENANT_ID,
                10,
                2,
            )
            .await
            .unwrap();
        assert!(miss.is_empty());
        assert!(trunc_miss);
        assert_eq!(scan_miss, 2);
        let (exact, trunc3, scan3) = store
            .find_matching_in_tenant_bounded(&f_all, DEFAULT_TENANT_ID, 3, 10)
            .await
            .unwrap();
        assert_eq!(exact.len(), 3);
        assert!(!trunc3);
        assert_eq!(scan3, 3);

        // No match.
        let matched = store
            .find_matching(&TopicFilter::new("unknown/#").unwrap())
            .await
            .unwrap();
        assert!(matched.is_empty());

        // Cleared topics disappear from matching.
        store
            .clear_retained(&Topic::new("device/state").unwrap())
            .await
            .unwrap();
        let matched = store
            .find_matching(&TopicFilter::new("device/+").unwrap())
            .await
            .unwrap();
        assert_eq!(matched.len(), 1);
    }

    #[tokio::test]
    async fn retained_exact_and_tenant_scoped_lookup_ignores_other_tenants() {
        let store = MemoryStore::new();
        // Populate tenant-a with 90,000 retained messages (above the old 80,000
        // global scan budget) and tenant-b with 1 retained message.
        for i in 0..90_000usize {
            let topic = Topic::new(format!("bulk/t/{i}")).unwrap();
            let outcome = store
                .set_retained_in_tenant_checked(
                    topic,
                    QoS::AtLeastOnce,
                    Bytes::from_static(b"a"),
                    None,
                    "tenant-a",
                )
                .await
                .unwrap();
            assert_eq!(outcome, RetainedWriteOutcome::Stored);
        }
        let target_topic = Topic::new("devices/sensor-1/state").unwrap();
        store
            .set_retained_in_tenant_checked(
                target_topic.clone(),
                QoS::AtLeastOnce,
                Bytes::from_static(b"ok"),
                None,
                "tenant-b",
            )
            .await
            .unwrap();

        // Exact lookup in tenant-a succeeds in O(1) even with scan_budget = 0.
        let exact_a = TopicFilter::new("bulk/t/89999").unwrap();
        let (matched_a, trunc_a, scanned_a) = store
            .find_matching_in_tenant_bounded(&exact_a, "tenant-a", 10, 0)
            .await
            .unwrap();
        assert!(!trunc_a);
        assert_eq!(scanned_a, 1);
        assert_eq!(matched_a.len(), 1);

        // Wildcard lookup in tenant-b scans only tenant-b (1 entry), unaffected
        // by tenant-a's 90,000 records.
        let wild_b = TopicFilter::new("devices/+/state").unwrap();
        let (matched_b, trunc_b, scanned_b) = store
            .find_matching_in_tenant_bounded(&wild_b, "tenant-b", 10, 5)
            .await
            .unwrap();
        assert!(!trunc_b);
        assert_eq!(scanned_b, 1);
        assert_eq!(matched_b.len(), 1);
        assert_eq!(matched_b[0].topic, target_topic);

        // Clear tenant-a and confirm total count drops to 1.
        let cleared = store.clear_tenant("tenant-a").await.unwrap();
        assert_eq!(cleared, 90_000);
        assert_eq!(store.count_retained().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn expired_retained_message_is_evicted_on_lookup() {
        let store = MemoryStore::new();
        let topic = Topic::new("test/retained/exp").unwrap();
        store
            .set_retained_in_tenant_checked(
                topic.clone(),
                QoS::AtLeastOnce,
                Bytes::from_static(b"stale"),
                Some(0),
                DEFAULT_TENANT_ID,
            )
            .await
            .unwrap();
        assert_eq!(store.count_retained().await.unwrap(), 1);
        let dropped = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let d_clone = dropped.clone();
        store.set_expiry_drop_hook(std::sync::Arc::new(move |_topic, _qos, _tenant| {
            d_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }));
        let found = store.get_retained(&topic).await.unwrap();
        assert!(found.is_none());
        assert_eq!(store.count_retained().await.unwrap(), 0);
        assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
