//! Bounded, sharded connection-slot and publish-rate quota store.
//!
//! Tracks per-key connection counts and lock-free publish token buckets
//! keyed by `(tenant, quota_key)` where `quota_key` is `username` when
//! present and `client_id` otherwise. Shares one state table across native
//! MQTT listeners, WebSocket `/ws/mqtt`, and management kick/unbind paths.
//! Bounds memory at [`MAX_QUOTA_TRACKED_KEYS`] entries with idle eviction
//! after [`QUOTA_KEY_IDLE_TTL_SECS`] seconds and fails closed when full.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::RwLock;

/// Maximum tracked `(tenant, quota_key)` entries across all tenants.
/// Reason: bounds per-key quota memory against unbounded client-id churn.
pub const MAX_QUOTA_TRACKED_KEYS: usize = 100_000;

/// Idle eviction TTL in seconds for zero-connection publish buckets.
/// Reason: reclaims inactive anonymous or transient keys when the table fills.
pub const QUOTA_KEY_IDLE_TTL_SECS: u64 = 300;

/// Number of independent hash shards protecting the quota key table.
/// Reason: power of two that removes global lock contention across tenants
/// and connections on both `CONNECT` and `PUBLISH`.
const QUOTA_SHARDS: usize = 64;

/// Default connection cap per key when `QuotasConf::default_max_connections`
/// has not been overridden at boot.
/// Reason: matches `QuotasConf::default()` (`10_000`); `0` is unlimited opt-in.
const DEFAULT_MAX_CONNECTIONS: u32 = 10_000;

/// Default publish rate per key in messages/sec before boot configuration.
/// Reason: matches `QuotasConf::default()` (`50_000`); `0` is unlimited opt-in.
const DEFAULT_MAX_PUBLISH_RATE: u32 = 50_000;

/// Default burst multiplier before boot configuration.
/// Reason: matches `QuotasConf::default()` (`2.0`).
const DEFAULT_BURST_MULTIPLIER: f64 = 2.0;

/// Result of attempting to acquire one connection quota slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcquireSlot {
    /// A slot was incremented and must be released on disconnect or rollback.
    Acquired,
    /// The effective limit is unlimited (`0`); no slot was incremented.
    Unlimited,
    /// The connection cap was reached or the bounded key table is full.
    Refused,
}

/// Lock-free GCRA token bucket stored inline per quota key.
///
/// Uses one `AtomicU64` theoretical arrival time (`tat_ns`) so `PUBLISH`
/// consumes tokens under a shard read lock with zero write-lock contention
/// and zero heap allocations.
#[derive(Debug)]
struct AtomicTokenBucket {
    /// Packed `(rate << 32) | burst`; `0` means no publish has used this key.
    rate_burst: AtomicU64,
    /// Theoretical arrival time in nanoseconds since `QuotaStore::epoch`.
    tat_ns: AtomicU64,
    /// Last activity timestamp in milliseconds since `QuotaStore::epoch`.
    last_active_ms: AtomicU64,
}

impl AtomicTokenBucket {
    fn new(now_ms: u64) -> Self {
        Self {
            rate_burst: AtomicU64::new(0),
            tat_ns: AtomicU64::new(0),
            last_active_ms: AtomicU64::new(now_ms),
        }
    }

    fn touch(&self, now_ms: u64) {
        self.last_active_ms.store(now_ms, Ordering::Relaxed);
    }

    fn last_active_ms(&self) -> u64 {
        self.last_active_ms.load(Ordering::Relaxed)
    }

    fn is_unused(&self) -> bool {
        self.rate_burst.load(Ordering::Relaxed) == 0
    }

    /// Consume one token at `(rate, burst)` using lock-free GCRA.
    fn try_consume(&self, now_ns: u64, now_ms: u64, rate: u32, burst: u32) -> bool {
        if rate == 0 {
            return true;
        }
        if burst == 0 {
            return false;
        }
        self.last_active_ms.store(now_ms, Ordering::Relaxed);
        let cfg = (u64::from(rate) << 32) | u64::from(burst);
        let prev_cfg = self.rate_burst.load(Ordering::Acquire);
        if prev_cfg != cfg
            && self
                .rate_burst
                .compare_exchange(prev_cfg, cfg, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            && prev_cfg != 0
        {
            // Dynamic quota update: reset bucket to full at the current instant.
            self.tat_ns.store(now_ns, Ordering::Release);
        }

        let emission_ns = (1_000_000_000u64 / u64::from(rate)).max(1);
        let tau_ns = emission_ns.saturating_mul(u64::from(burst.saturating_sub(1)));

        loop {
            let tat = self.tat_ns.load(Ordering::Acquire);
            let allow_at = tat.saturating_sub(tau_ns);
            if now_ns < allow_at {
                return false;
            }
            let new_tat = tat.max(now_ns).saturating_add(emission_ns);
            if self
                .tat_ns
                .compare_exchange_weak(tat, new_tat, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }
}

#[derive(Debug)]
struct QuotaEntry {
    connections: u32,
    bucket: AtomicTokenBucket,
}

#[derive(Debug, Default)]
struct QuotaShard {
    entries: HashMap<String, HashMap<String, QuotaEntry>>,
}

impl QuotaShard {
    /// Evict zero-connection entries whose idle age meets or exceeds `ttl_ms`.
    fn evict_idle(&mut self, now_ms: u64, ttl_ms: u64) -> usize {
        let mut removed = 0usize;
        self.entries.retain(|_, inner| {
            inner.retain(|_, entry| {
                let expired = entry.connections == 0
                    && now_ms.saturating_sub(entry.bucket.last_active_ms()) >= ttl_ms;
                if expired {
                    removed += 1;
                }
                !expired
            });
            !inner.is_empty()
        });
        removed
    }
}

/// Shared runtime quota table and default limits for all broker entry points.
pub struct QuotaStore {
    default_max_connections: AtomicU32,
    default_max_publish_rate: AtomicU32,
    burst_multiplier_bits: AtomicU64,
    receive_maximum: AtomicU16,
    shards: Vec<RwLock<QuotaShard>>,
    total_keys: AtomicUsize,
    max_keys: usize,
    idle_ttl_ms: u64,
    table_full_refusals: AtomicU64,
    epoch: Instant,
}

impl Default for QuotaStore {
    fn default() -> Self {
        Self::with_capacity_and_ttl(
            MAX_QUOTA_TRACKED_KEYS,
            Duration::from_secs(QUOTA_KEY_IDLE_TTL_SECS),
        )
    }
}

impl QuotaStore {
    /// Create a quota store with explicit entry capacity and idle eviction TTL.
    pub fn with_capacity_and_ttl(max_keys: usize, idle_ttl: Duration) -> Self {
        let mut shards = Vec::with_capacity(QUOTA_SHARDS);
        for _ in 0..QUOTA_SHARDS {
            shards.push(RwLock::new(QuotaShard::default()));
        }
        let idle_ttl_ms = u64::try_from(idle_ttl.as_millis()).unwrap_or(u64::MAX);
        Self {
            default_max_connections: AtomicU32::new(DEFAULT_MAX_CONNECTIONS),
            default_max_publish_rate: AtomicU32::new(DEFAULT_MAX_PUBLISH_RATE),
            burst_multiplier_bits: AtomicU64::new(DEFAULT_BURST_MULTIPLIER.to_bits()),
            receive_maximum: AtomicU16::new(u16::MAX),
            shards,
            total_keys: AtomicUsize::new(0),
            max_keys,
            idle_ttl_ms,
            table_full_refusals: AtomicU64::new(0),
            epoch: Instant::now(),
        }
    }

    /// Apply startup quota defaults and `Receive-Maximum` from broker config.
    pub fn configure(
        &self,
        default_max_connections: u32,
        default_max_publish_rate: u32,
        burst_multiplier: f64,
        max_inflight_messages: u32,
    ) {
        self.default_max_connections
            .store(default_max_connections, Ordering::Relaxed);
        self.default_max_publish_rate
            .store(default_max_publish_rate, Ordering::Relaxed);
        self.burst_multiplier_bits
            .store(burst_multiplier.to_bits(), Ordering::Relaxed);
        let recv_max = max_inflight_messages.clamp(1, u32::from(u16::MAX)) as u16;
        self.receive_maximum.store(recv_max, Ordering::Relaxed);
    }

    /// Server `Receive-Maximum` derived from `session.max_inflight_messages`.
    pub fn receive_maximum(&self) -> u16 {
        self.receive_maximum.load(Ordering::Relaxed).max(1)
    }

    /// Configured default connection limit (`None` when `0` = unlimited).
    pub fn default_max_connections(&self) -> Option<u32> {
        let val = self.default_max_connections.load(Ordering::Relaxed);
        (val > 0).then_some(val)
    }

    /// Configured default publish rate in messages/sec (`0` = unlimited).
    pub fn default_max_publish_rate(&self) -> u32 {
        self.default_max_publish_rate.load(Ordering::Relaxed)
    }

    /// Configured burst multiplier (`1.0..=10.0`).
    pub fn burst_multiplier(&self) -> f64 {
        f64::from_bits(self.burst_multiplier_bits.load(Ordering::Relaxed))
    }

    /// Count of refusals caused by a full quota table after idle eviction.
    pub fn table_full_refusals(&self) -> u64 {
        self.table_full_refusals.load(Ordering::Relaxed)
    }

    /// Current number of tracked keys across all shards.
    pub fn tracked_keys(&self) -> usize {
        self.total_keys.load(Ordering::Relaxed)
    }

    fn now_ns_ms(&self) -> (u64, u64) {
        let elapsed = self.epoch.elapsed();
        let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        (ns, ms)
    }

    /// Try to increment `total_keys` while staying strictly below `max_keys`.
    fn try_reserve_key_slot(&self) -> bool {
        loop {
            let cur = self.total_keys.load(Ordering::Acquire);
            if cur >= self.max_keys {
                return false;
            }
            if self
                .total_keys
                .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Evict expired idle entries across other shards one shard lock at a time.
    /// Stops as soon as at least one slot is reclaimed so no full scan runs
    /// when idle entries exist.
    fn evict_other_shards_until_one_freed(&self, skip_idx: usize, now_ms: u64) -> usize {
        for offset in 1..QUOTA_SHARDS {
            let idx = (skip_idx + offset) % QUOTA_SHARDS;
            let removed = {
                let mut shard = self.shards[idx].write();
                shard.evict_idle(now_ms, self.idle_ttl_ms)
            };
            if removed > 0 {
                self.total_keys.fetch_sub(removed, Ordering::AcqRel);
                return removed;
            }
        }
        0
    }

    /// Acquire one connection slot for `(tenant, key)` under `max`.
    /// Returns [`AcquireSlot::Unlimited`] when `max` is `None` or `Some(0)`
    /// without incrementing any slot counter.
    ///
    /// Callers enforcing tenant-level limits must refuse tenant
    /// `max_connections == Some(0)` before calling this method.
    pub fn acquire_connection(&self, tenant: &str, key: &str, max: Option<u32>) -> AcquireSlot {
        let Some(max) = max.filter(|&m| m > 0) else {
            return AcquireSlot::Unlimited;
        };
        let (_, now_ms) = self.now_ns_ms();
        let idx = shard_index(tenant, key);

        {
            let mut shard = self.shards[idx].write();
            if let Some(entry) = shard.entries.get_mut(tenant).and_then(|m| m.get_mut(key)) {
                if entry.connections >= max {
                    return AcquireSlot::Refused;
                }
                entry.connections += 1;
                entry.bucket.touch(now_ms);
                return AcquireSlot::Acquired;
            }
            if self.try_reserve_key_slot() {
                insert_connection_entry(&mut shard, tenant, key, now_ms);
                return AcquireSlot::Acquired;
            }
            let removed = shard.evict_idle(now_ms, self.idle_ttl_ms);
            if removed > 0 {
                self.total_keys.fetch_sub(removed, Ordering::AcqRel);
                if self.try_reserve_key_slot() {
                    insert_connection_entry(&mut shard, tenant, key, now_ms);
                    return AcquireSlot::Acquired;
                }
            }
        }

        // Release target shard before sweeping other shards (deadlock-free).
        let _ = self.evict_other_shards_until_one_freed(idx, now_ms);

        let mut shard = self.shards[idx].write();
        if let Some(entry) = shard.entries.get_mut(tenant).and_then(|m| m.get_mut(key)) {
            if entry.connections >= max {
                return AcquireSlot::Refused;
            }
            entry.connections += 1;
            entry.bucket.touch(now_ms);
            return AcquireSlot::Acquired;
        }
        if self.try_reserve_key_slot() {
            insert_connection_entry(&mut shard, tenant, key, now_ms);
            return AcquireSlot::Acquired;
        }
        self.table_full_refusals.fetch_add(1, Ordering::Relaxed);
        AcquireSlot::Refused
    }

    /// Release one previously acquired connection slot for `(tenant, key)`.
    pub fn release_connection(&self, tenant: &str, key: &str) {
        let (_, now_ms) = self.now_ns_ms();
        let idx = shard_index(tenant, key);
        let mut shard = self.shards[idx].write();
        let Some(inner) = shard.entries.get_mut(tenant) else {
            return;
        };
        let Some(entry) = inner.get_mut(key) else {
            return;
        };
        entry.connections = entry.connections.saturating_sub(1);
        entry.bucket.touch(now_ms);
        if entry.connections == 0 && entry.bucket.is_unused() {
            inner.remove(key);
            let empty = inner.is_empty();
            self.total_keys.fetch_sub(1, Ordering::AcqRel);
            if empty {
                shard.entries.remove(tenant);
            }
        }
    }

    /// Consume one publish token for `(tenant, key)` at `(rate, burst)`.
    ///
    /// Hot path takes only one shard read lock and executes lock-free GCRA
    /// with zero allocations. Only a cold miss inserts a new entry.
    pub fn check_publish_budget(&self, tenant: &str, key: &str, rate: u32, burst: u32) -> bool {
        if rate == 0 {
            return true;
        }
        let (now_ns, now_ms) = self.now_ns_ms();
        let idx = shard_index(tenant, key);

        // Hot path: single shard read lock + lock-free atomic token bucket.
        {
            let shard = self.shards[idx].read();
            if let Some(entry) = shard.entries.get(tenant).and_then(|m| m.get(key)) {
                return entry.bucket.try_consume(now_ns, now_ms, rate, burst);
            }
        }

        // Cold miss: key not yet in shard (e.g. unlimited connections + first publish).
        {
            let mut shard = self.shards[idx].write();
            if let Some(entry) = shard.entries.get(tenant).and_then(|m| m.get(key)) {
                return entry.bucket.try_consume(now_ns, now_ms, rate, burst);
            }
            if self.try_reserve_key_slot() {
                return insert_publish_entry(&mut shard, tenant, key, now_ns, now_ms, rate, burst);
            }
            let removed = shard.evict_idle(now_ms, self.idle_ttl_ms);
            if removed > 0 {
                self.total_keys.fetch_sub(removed, Ordering::AcqRel);
                if self.try_reserve_key_slot() {
                    return insert_publish_entry(
                        &mut shard, tenant, key, now_ns, now_ms, rate, burst,
                    );
                }
            }
        }

        let _ = self.evict_other_shards_until_one_freed(idx, now_ms);

        let mut shard = self.shards[idx].write();
        if let Some(entry) = shard.entries.get(tenant).and_then(|m| m.get(key)) {
            return entry.bucket.try_consume(now_ns, now_ms, rate, burst);
        }
        if self.try_reserve_key_slot() {
            return insert_publish_entry(&mut shard, tenant, key, now_ns, now_ms, rate, burst);
        }
        self.table_full_refusals.fetch_add(1, Ordering::Relaxed);
        false
    }
}

fn insert_connection_entry(shard: &mut QuotaShard, tenant: &str, key: &str, now_ms: u64) {
    shard.entries.entry(tenant.to_string()).or_default().insert(
        key.to_string(),
        QuotaEntry {
            connections: 1,
            bucket: AtomicTokenBucket::new(now_ms),
        },
    );
}

fn insert_publish_entry(
    shard: &mut QuotaShard,
    tenant: &str,
    key: &str,
    now_ns: u64,
    now_ms: u64,
    rate: u32,
    burst: u32,
) -> bool {
    let bucket = AtomicTokenBucket::new(now_ms);
    let allowed = bucket.try_consume(now_ns, now_ms, rate, burst);
    shard.entries.entry(tenant.to_string()).or_default().insert(
        key.to_string(),
        QuotaEntry {
            connections: 0,
            bucket,
        },
    );
    allowed
}

/// FNV-1a 64-bit hash over `(tenant, key)` mapped onto `0..QUOTA_SHARDS`.
fn shard_index(tenant: &str, key: &str) -> usize {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    for b in tenant.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash ^= 0xff;
    hash = hash.wrapping_mul(FNV_PRIME);
    for b in key.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    (hash as usize) & (QUOTA_SHARDS - 1)
}

/// Compute `ceil(rate * burst_multiplier).max(rate)`, saturating at `u32::MAX`.
pub fn compute_burst(rate: u32, multiplier: f64) -> u32 {
    let raw = (f64::from(rate) * multiplier).ceil();
    if !raw.is_finite() || raw >= f64::from(u32::MAX) {
        return u32::MAX;
    }
    (raw as u32).max(rate)
}

/// Uniform quota key: `username` when present, `client_id` otherwise.
pub fn quota_key<'a>(username: Option<&'a str>, client_id: &'a str) -> &'a str {
    username.unwrap_or(client_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlimited_acquire_does_not_increment_slot_or_decrement_other_connections() {
        let store = QuotaStore::default();
        assert_eq!(
            store.acquire_connection("default", "alice", None),
            AcquireSlot::Unlimited
        );
        assert_eq!(
            store.acquire_connection("default", "alice", Some(0)),
            AcquireSlot::Unlimited
        );
        assert_eq!(store.tracked_keys(), 0);

        assert_eq!(
            store.acquire_connection("default", "alice", Some(1)),
            AcquireSlot::Acquired
        );
        assert_eq!(
            store.acquire_connection("default", "alice", Some(1)),
            AcquireSlot::Refused
        );
        store.release_connection("default", "alice");
        assert_eq!(store.tracked_keys(), 0);
    }

    #[test]
    fn zero_configured_default_max_connections_returns_none_and_unlimited() {
        let store = QuotaStore::default();
        store.configure(0, 100, 2.0, 65_535);
        assert_eq!(store.default_max_connections(), None);
        assert_eq!(
            store.acquire_connection("default", "alice", store.default_max_connections()),
            AcquireSlot::Unlimited
        );
        assert_eq!(store.tracked_keys(), 0);
    }

    #[test]
    fn full_table_fails_closed_and_counts_refusals_until_idle_ttl_evicts() {
        let store = QuotaStore::with_capacity_and_ttl(2, Duration::from_millis(25));

        // Key 1 holds an active connection (must not be evicted while connected).
        assert_eq!(
            store.acquire_connection("default", "active-k", Some(2)),
            AcquireSlot::Acquired
        );
        // Key 2 is a zero-connection publish bucket (evictable once idle past TTL).
        assert!(store.check_publish_budget("default", "idle-pub", 10, 10));
        assert_eq!(store.tracked_keys(), 2);

        // Before idle TTL expires, both new connect and new publish fail closed.
        assert_eq!(
            store.acquire_connection("default", "third-conn", Some(1)),
            AcquireSlot::Refused
        );
        assert_eq!(store.table_full_refusals(), 1);
        assert!(!store.check_publish_budget("default", "third-pub", 10, 10));
        assert_eq!(store.table_full_refusals(), 2);

        // Wait past idle TTL: idle-pub is evicted, active-k stays protected.
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(
            store.acquire_connection("default", "third-conn", Some(1)),
            AcquireSlot::Acquired
        );
        assert_eq!(store.tracked_keys(), 2);

        // Both active keys have connections > 0, so a fourth key still fails closed.
        assert_eq!(
            store.acquire_connection("default", "fourth-conn", Some(1)),
            AcquireSlot::Refused
        );
        assert_eq!(store.table_full_refusals(), 3);
    }

    #[test]
    fn lock_free_bucket_enforces_burst_and_dynamic_reset() {
        let store = QuotaStore::default();
        assert!(store.check_publish_budget("default", "u1", 1, 2));
        assert!(store.check_publish_budget("default", "u1", 1, 2));
        assert!(!store.check_publish_budget("default", "u1", 1, 2));

        // Updating rate/burst resets the bucket immediately.
        assert!(store.check_publish_budget("default", "u1", 2, 3));
        assert!(store.check_publish_budget("default", "u1", 2, 3));
        assert!(store.check_publish_budget("default", "u1", 2, 3));
        assert!(!store.check_publish_budget("default", "u1", 2, 3));
    }
}
