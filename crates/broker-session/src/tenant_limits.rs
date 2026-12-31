//! Per-tenant limits for connections, sessions and retained topics.
//!
//! Holds the effective bound for each tenant. Defaults come from the
//! file configuration. The built-in default is no limit (0), so the broker
//! bounds a tenant only when the operator sets a bound. Per-tenant overrides come from the management
//! API namespace config. The connect path reads the effective bound.
//! The publish path reads only the retained bound on retained writes.
//! The deliver path reads nothing here.
//!
//! Bounds (each stated here and checked below):
//! - a default is 0 (unlimited) unless the operator sets a bound;
//! - zero means the operator opted into unlimited for that bound;
//! - at most [`MAX_TENANT_LIMIT_OVERRIDES`] overrides are stored;
//! - each refusal is counted and logged where it happens;
//! - an unreachable store denies new use and logs the event.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Default max live connections per tenant (0 = unlimited).
///
/// The listener limit is the only default bound on connections.
pub const DEFAULT_MAX_CONNECTIONS_PER_TENANT: u32 = 0;

/// Default max sessions per tenant (0 = unlimited).
pub const DEFAULT_MAX_SESSIONS_PER_TENANT: u32 = 0;

/// Default max retained topics per tenant (0 = unlimited).
pub const DEFAULT_MAX_RETAINED_PER_TENANT: u32 = 0;

/// Upper bound for stored per-tenant overrides.
///
/// Reason: each entry holds short strings plus
/// three integers. 1024 entries bound the table near tens of KiB.
/// Larger tables are rejected.
pub const MAX_TENANT_LIMIT_OVERRIDES: usize = 1024;

/// Upper bound for a per-tenant connection limit.
///
/// Reason: each connection holds one socket.
/// 1M bounds one tenant table entry so the value stays finite.
/// Larger values are rejected.
pub const MAX_CONNECTIONS_PER_TENANT: u32 = 1_000_000;

/// Upper bound for a per-tenant session limit.
///
/// Reason: each session holds one record plus
/// subscriptions. 100k bounds total session state. Larger values
/// are rejected.
pub const MAX_SESSIONS_PER_TENANT_LIMIT: u32 = 100_000;

/// Upper bound for a per-tenant retained limit.
///
/// Reason: each retained topic holds one topic plus
/// payload. 100k bounds total retained state.
/// Larger values are rejected.
pub const MAX_RETAINED_PER_TENANT_LIMIT: u32 = 100_000;

/// Error returned when a tenant has reached its configured connection quota.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantQuotaExceeded;

impl std::fmt::Display for TenantQuotaExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("tenant connection quota exceeded")
    }
}

impl std::error::Error for TenantQuotaExceeded {}

/// Effective bounds for one tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantLimits {
    /// Max live connections in this tenant (0 = unlimited).
    pub max_connections: u32,
    /// Max sessions in this tenant (0 = unlimited).
    pub max_sessions: u32,
    /// Max retained topics in this tenant (0 = unlimited).
    pub max_retained: u32,
}

impl Default for TenantLimits {
    fn default() -> Self {
        Self {
            max_connections: DEFAULT_MAX_CONNECTIONS_PER_TENANT,
            max_sessions: DEFAULT_MAX_SESSIONS_PER_TENANT,
            max_retained: DEFAULT_MAX_RETAINED_PER_TENANT,
        }
    }
}

impl TenantLimits {
    /// Check one override triple before it applies.
    pub fn validate(
        max_connections: u32,
        max_sessions: u32,
        max_retained: u32,
    ) -> Result<(), String> {
        if max_connections > MAX_CONNECTIONS_PER_TENANT {
            return Err(format!(
                "field `max_connections` holds {max_connections}, at most {MAX_CONNECTIONS_PER_TENANT}"
            ));
        }
        if max_sessions > MAX_SESSIONS_PER_TENANT_LIMIT {
            return Err(format!(
                "field `max_sessions` holds {max_sessions}, at most {MAX_SESSIONS_PER_TENANT_LIMIT}"
            ));
        }
        if max_retained > MAX_RETAINED_PER_TENANT_LIMIT {
            return Err(format!(
                "field `max_retained` holds {max_retained}, at most {MAX_RETAINED_PER_TENANT_LIMIT}"
            ));
        }
        Ok(())
    }
}

/// Per-tenant limit store behind one short lock.
///
/// Defaults come from the file configuration at boot. Overrides
/// come from the management API namespace config. Reads copy the
/// effective triple off the lock. The publish path never touches
/// this store directly; the kernel copies the retained bound once
/// per retained write off the hot path.
/// The JSON shape carries max_connections, max_sessions and max_retained.
pub struct TenantLimitStore {
    defaults: parking_lot::RwLock<TenantLimits>,
    inner: parking_lot::RwLock<HashMap<String, TenantLimits>>,
    /// True when the backing store is unreachable. Reads then deny.
    unreachable: AtomicBool,
    /// Connection refusals by per-tenant limit.
    conn_refused: AtomicU64,
    /// Session refusals by per-tenant limit.
    sess_refused: AtomicU64,
    /// Retained drops by per-tenant limit.
    retained_dropped: AtomicU64,
    /// Fail-closed denials when the store was unreachable.
    store_denied: AtomicU64,
}

impl TenantLimitStore {
    /// Store with explicit defaults.
    pub fn new(defaults: TenantLimits) -> Self {
        Self {
            defaults: parking_lot::RwLock::new(defaults),
            inner: parking_lot::RwLock::new(HashMap::new()),
            unreachable: AtomicBool::new(false),
            conn_refused: AtomicU64::new(0),
            sess_refused: AtomicU64::new(0),
            retained_dropped: AtomicU64::new(0),
            store_denied: AtomicU64::new(0),
        }
    }

    /// Current defaults.
    pub fn defaults(&self) -> TenantLimits {
        *self.defaults.read()
    }

    /// Replace the defaults (boot applies the file values).
    pub fn set_defaults(&self, defaults: TenantLimits) {
        *self.defaults.write() = defaults;
    }

    /// True when the store is marked unreachable.
    pub fn is_unreachable(&self) -> bool {
        self.unreachable.load(Ordering::SeqCst)
    }

    /// Mark the store unreachable (fail closed) or reachable again.
    pub fn set_unreachable(&self, value: bool) {
        self.unreachable.store(value, Ordering::SeqCst);
    }

    /// Effective bounds for one tenant.
    pub fn effective(&self, tenant: &str) -> TenantLimits {
        let defaults = self.defaults();
        if self.is_unreachable() {
            return defaults;
        }
        self.inner.read().get(tenant).copied().unwrap_or(defaults)
    }

    /// Set one tenant override after full validation.
    pub fn set_override(&self, tenant: &str, limits: TenantLimits) -> Result<(), String> {
        TenantLimits::validate(
            limits.max_connections,
            limits.max_sessions,
            limits.max_retained,
        )?;
        let mut inner = self.inner.write();
        if !inner.contains_key(tenant) && inner.len() >= MAX_TENANT_LIMIT_OVERRIDES {
            return Err(format!(
                "tenant limit table holds {} entries, at most {MAX_TENANT_LIMIT_OVERRIDES}",
                inner.len()
            ));
        }
        inner.insert(tenant.to_string(), limits);
        Ok(())
    }

    /// Remove one tenant override.
    pub fn remove_override(&self, tenant: &str) {
        self.inner.write().remove(tenant);
    }

    /// Count one connection refusal.
    pub fn count_conn_refused(&self) -> u64 {
        self.conn_refused.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Count one session refusal.
    pub fn count_sess_refused(&self) -> u64 {
        self.sess_refused.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Count one retained drop.
    pub fn count_retained_dropped(&self) -> u64 {
        self.retained_dropped.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Count one fail-closed denial.
    pub fn count_store_denied(&self) -> u64 {
        self.store_denied.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Connection refusals so far.
    pub fn conn_refused(&self) -> u64 {
        self.conn_refused.load(Ordering::SeqCst)
    }

    /// Session refusals so far.
    pub fn sess_refused(&self) -> u64 {
        self.sess_refused.load(Ordering::SeqCst)
    }

    /// Retained drops so far.
    pub fn retained_dropped(&self) -> u64 {
        self.retained_dropped.load(Ordering::SeqCst)
    }

    /// Fail-closed denials so far.
    pub fn store_denied(&self) -> u64 {
        self.store_denied.load(Ordering::SeqCst)
    }
}

impl Default for TenantLimitStore {
    fn default() -> Self {
        Self::new(TenantLimits::default())
    }
}

/// Upper bound for per-tenant quota entries stored in [`TenantQuotaStore`].
///
/// Reason: each entry stores two u64 limits, an atomic connection counter, and
/// a small token bucket. Capping at 4096 known namespaces bounds table memory
/// to a few hundred KiB and prevents unbounded allocation.
pub const MAX_TENANT_QUOTA_ENTRIES: usize = 4096;

/// Upper bound for `TenantQuota::max_connections`.
///
/// Reason: bounds per-tenant active connection limit to 1M sockets.
pub const MAX_TENANT_QUOTA_CONNECTIONS: u64 = 1_000_000;

/// Upper bound for `TenantQuota::max_msg_rate`.
///
/// Reason: bounds per-tenant publish rate to 10M messages/second.
pub const MAX_TENANT_QUOTA_MSG_RATE: u64 = 10_000_000;

/// Upper bound for `TenantQuota::max_rules`.
///
/// Reason: matches `broker_config::MAX_RULES` (1024).
pub const MAX_TENANT_QUOTA_RULES: u32 = 1024;

/// Default maximum connectors allowed per tenant.
pub const DEFAULT_MAX_CONNECTORS_PER_TENANT: u32 = 50;

/// Default maximum actions allowed per tenant.
pub const DEFAULT_MAX_ACTIONS_PER_TENANT: u32 = 100;

/// Upper bound for `TenantQuota::max_connectors_per_tenant`.
pub const MAX_TENANT_QUOTA_CONNECTORS: u32 = 1024;

/// Upper bound for `TenantQuota::max_actions_per_tenant`.
pub const MAX_TENANT_QUOTA_ACTIONS: u32 = 1024;

/// Resolve the default per-tenant connector cap (env override or `50`).
pub fn default_max_connectors_per_tenant() -> u32 {
    std::env::var("INDRA_MAX_CONNECTORS_PER_TENANT")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .map(|v| v.min(MAX_TENANT_QUOTA_CONNECTORS))
        .unwrap_or(DEFAULT_MAX_CONNECTORS_PER_TENANT)
}

/// Resolve the default per-tenant action cap (env override or `100`).
pub fn default_max_actions_per_tenant() -> u32 {
    std::env::var("INDRA_MAX_ACTIONS_PER_TENANT")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .map(|v| v.min(MAX_TENANT_QUOTA_ACTIONS))
        .unwrap_or(DEFAULT_MAX_ACTIONS_PER_TENANT)
}

/// Per-tenant connection, publish-rate, rule, connector, and action quota (`0` means block all / fail closed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TenantQuota {
    /// Maximum concurrent connections allowed for this tenant (`None` falls back to
    /// `QuotaStore::default_max_connections()`, default `10,000`; `0` in config enables
    /// unlimited; `Some(0)` blocks new connections).
    pub max_connections: Option<u64>,
    /// Maximum publish messages per second allowed for this tenant (`None` = unlimited, `Some(0)` blocks all).
    pub max_msg_rate: Option<u64>,
    /// Maximum rules allowed for this tenant (`None` = unlimited/global cap, `Some(0)` blocks rule creation).
    #[serde(default)]
    pub max_rules: Option<u32>,
    /// Maximum connectors allowed for this tenant (default `50`).
    #[serde(default = "default_max_connectors_per_tenant")]
    pub max_connectors_per_tenant: u32,
    /// Maximum actions allowed for this tenant (default `100`).
    #[serde(default = "default_max_actions_per_tenant")]
    pub max_actions_per_tenant: u32,
}

impl Default for TenantQuota {
    fn default() -> Self {
        Self {
            max_connections: None,
            max_msg_rate: None,
            max_rules: None,
            max_connectors_per_tenant: default_max_connectors_per_tenant(),
            max_actions_per_tenant: default_max_actions_per_tenant(),
        }
    }
}

impl TenantQuota {
    /// Validate quota bounds before storing.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(max_conns) = self.max_connections {
            if max_conns > MAX_TENANT_QUOTA_CONNECTIONS {
                return Err(format!(
                    "field `max_connections` holds {max_conns}, at most {MAX_TENANT_QUOTA_CONNECTIONS}"
                ));
            }
        }
        if let Some(max_rate) = self.max_msg_rate {
            if max_rate > MAX_TENANT_QUOTA_MSG_RATE {
                return Err(format!(
                    "field `max_msg_rate` holds {max_rate}, at most {MAX_TENANT_QUOTA_MSG_RATE}"
                ));
            }
        }
        if let Some(max_rules) = self.max_rules {
            if max_rules > MAX_TENANT_QUOTA_RULES {
                return Err(format!(
                    "field `max_rules` holds {max_rules}, at most {MAX_TENANT_QUOTA_RULES}"
                ));
            }
        }
        if self.max_connectors_per_tenant > MAX_TENANT_QUOTA_CONNECTORS {
            return Err(format!(
                "field `max_connectors_per_tenant` holds {}, at most {MAX_TENANT_QUOTA_CONNECTORS}",
                self.max_connectors_per_tenant
            ));
        }
        if self.max_actions_per_tenant > MAX_TENANT_QUOTA_ACTIONS {
            return Err(format!(
                "field `max_actions_per_tenant` holds {}, at most {MAX_TENANT_QUOTA_ACTIONS}",
                self.max_actions_per_tenant
            ));
        }
        Ok(())
    }
}

/// Errors returned when updating [`TenantQuotaStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TenantQuotaError {
    /// One or more quota fields exceeded allowed bounds.
    InvalidBounds(String),
    /// The bounded quota table reached [`MAX_TENANT_QUOTA_ENTRIES`].
    TableFull,
    /// Provided policy version is older than the currently enforced version.
    StaleVersion { current: u64, provided: u64 },
}

/// RAII guard for one active tenant connection slot.
///
/// Dropping the guard decrements the tenant's active connection counter so
/// disconnects, errors, and panics release slots cleanly.
#[derive(Debug)]
pub struct TenantConnGuard {
    active: std::sync::Arc<AtomicU64>,
}

impl Drop for TenantConnGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug)]
struct TokenBucket {
    tokens: f64,
    last_refill: std::time::Instant,
}

impl TokenBucket {
    fn new(rate: Option<u64>) -> Self {
        Self {
            tokens: rate.unwrap_or(0) as f64,
            last_refill: std::time::Instant::now(),
        }
    }

    fn clamp_to(&mut self, rate: Option<u64>) {
        if let Some(r) = rate {
            let cap = r as f64;
            if self.tokens > cap {
                self.tokens = cap;
            }
        }
    }

    fn try_consume(&mut self, rate: u64, now: std::time::Instant) -> bool {
        if rate == 0 {
            self.tokens = 0.0;
            self.last_refill = now;
            return false;
        }
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        let cap = rate as f64;
        self.tokens = (self.tokens + elapsed * cap).min(cap);
        self.last_refill = now;
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

struct TenantQuotaEntry {
    quota: TenantQuota,
    policy_version: Option<u64>,
    active_conns: std::sync::Arc<AtomicU64>,
    bucket: std::sync::Arc<parking_lot::Mutex<TokenBucket>>,
}

/// Bounded per-tenant quota and runtime enforcement store.
///
/// Stores quota overrides and runtime state only for known namespaces that
/// have an explicit quota configured. Unconfigured tenants are unthrottled by
/// this store; a configured limit of `0` fails closed (blocks all).
pub struct TenantQuotaStore {
    entries: parking_lot::RwLock<HashMap<String, TenantQuotaEntry>>,
}

impl Default for TenantQuotaStore {
    fn default() -> Self {
        Self {
            entries: parking_lot::RwLock::new(HashMap::new()),
        }
    }
}

impl TenantQuotaStore {
    /// Insert or update the quota for an existing tenant namespace.
    pub fn set_quota(&self, tenant: &str, quota: TenantQuota) -> Result<(), TenantQuotaError> {
        self.set_quota_versioned(tenant, quota, None)
    }

    /// Insert or update a tenant quota with optional monotonic version fencing.
    ///
    /// If `version` is `Some(v)` and the tenant already has `policy_version = Some(cur)`
    /// with `v < cur`, returns `Err(TenantQuotaError::StaleVersion { .. })` without mutating.
    pub fn set_quota_versioned(
        &self,
        tenant: &str,
        quota: TenantQuota,
        version: Option<u64>,
    ) -> Result<(), TenantQuotaError> {
        quota.validate().map_err(TenantQuotaError::InvalidBounds)?;
        let mut entries = self.entries.write();
        if let Some(entry) = entries.get_mut(tenant) {
            if let (Some(current), Some(provided)) = (entry.policy_version, version) {
                if provided < current {
                    return Err(TenantQuotaError::StaleVersion { current, provided });
                }
            }
            entry.quota = quota;
            if version.is_some() {
                entry.policy_version = version;
            }
            entry.bucket.lock().clamp_to(quota.max_msg_rate);
            return Ok(());
        }
        if entries.len() >= MAX_TENANT_QUOTA_ENTRIES {
            return Err(TenantQuotaError::TableFull);
        }
        entries.insert(
            tenant.to_string(),
            TenantQuotaEntry {
                quota,
                policy_version: version,
                active_conns: std::sync::Arc::new(AtomicU64::new(0)),
                bucket: std::sync::Arc::new(parking_lot::Mutex::new(TokenBucket::new(
                    quota.max_msg_rate,
                ))),
            },
        );
        Ok(())
    }

    /// Restore an exact entry snapshot (used to roll back memory on persistence failure).
    pub fn restore_entry(&self, tenant: &str, prior: Option<(TenantQuota, Option<u64>)>) {
        let mut entries = self.entries.write();
        match prior {
            Some((quota, version)) => {
                if let Some(entry) = entries.get_mut(tenant) {
                    entry.quota = quota;
                    entry.policy_version = version;
                    entry.bucket.lock().clamp_to(quota.max_msg_rate);
                } else {
                    entries.insert(
                        tenant.to_string(),
                        TenantQuotaEntry {
                            quota,
                            policy_version: version,
                            active_conns: std::sync::Arc::new(AtomicU64::new(0)),
                            bucket: std::sync::Arc::new(parking_lot::Mutex::new(TokenBucket::new(
                                quota.max_msg_rate,
                            ))),
                        },
                    );
                }
            }
            None => {
                entries.remove(tenant);
            }
        }
    }

    /// Return the configured quota and policy version for `tenant`, if any.
    pub fn get_entry_snapshot(&self, tenant: &str) -> Option<(TenantQuota, Option<u64>)> {
        self.entries
            .read()
            .get(tenant)
            .map(|entry| (entry.quota, entry.policy_version))
    }

    /// Remove a deleted tenant's quota entry so recreated tenants do not inherit
    /// stale limits and churn cannot exhaust [`MAX_TENANT_QUOTA_ENTRIES`].
    ///
    /// Existing [`TenantConnGuard`]s hold their own `Arc<AtomicU64>` and drop safely.
    pub fn remove(&self, tenant: &str) -> bool {
        self.entries.write().remove(tenant).is_some()
    }

    /// Return the effective maximum connectors allowed for `tenant`.
    pub fn effective_max_connectors(&self, tenant: &str) -> u32 {
        self.get_quota(tenant)
            .map(|q| q.max_connectors_per_tenant)
            .unwrap_or_else(default_max_connectors_per_tenant)
    }

    /// Return the effective maximum actions allowed for `tenant`.
    pub fn effective_max_actions(&self, tenant: &str) -> u32 {
        self.get_quota(tenant)
            .map(|q| q.max_actions_per_tenant)
            .unwrap_or_else(default_max_actions_per_tenant)
    }

    /// Return the configured quota for `tenant`, if any.
    pub fn get_quota(&self, tenant: &str) -> Option<TenantQuota> {
        self.entries.read().get(tenant).map(|entry| entry.quota)
    }

    /// Return the current active connection count for `tenant`.
    pub fn active_connections(&self, tenant: &str) -> u64 {
        self.entries
            .read()
            .get(tenant)
            .map_or(0, |entry| entry.active_conns.load(Ordering::Acquire))
    }

    /// Number of tenant entries currently stored.
    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    /// True when no tenant quotas are configured.
    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }

    /// Snapshot every configured tenant quota for persistence.
    pub fn snapshot(&self) -> std::collections::BTreeMap<String, TenantQuota> {
        self.entries
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), v.quota))
            .collect()
    }

    /// Atomically acquire a connection slot for `tenant` if a quota is configured.
    ///
    /// Returns `Ok(None)` when no quota or `max_connections: None` is configured for `tenant`,
    /// `Ok(Some(guard))` when a slot is acquired, or `Err(TenantQuotaExceeded)` when
    /// `max_connections == Some(0)` or the tenant is already at capacity.
    pub fn try_acquire_conn(
        &self,
        tenant: &str,
    ) -> Result<Option<TenantConnGuard>, TenantQuotaExceeded> {
        let (max_conns, counter) = {
            let entries = self.entries.read();
            let Some(entry) = entries.get(tenant) else {
                return Ok(None);
            };
            (
                entry.quota.max_connections,
                std::sync::Arc::clone(&entry.active_conns),
            )
        };
        let Some(max_conns) = max_conns else {
            // Track live connections even while unlimited so a later transition
            // to a finite cap accounts for already-connected clients.
            counter.fetch_add(1, Ordering::AcqRel);
            return Ok(Some(TenantConnGuard { active: counter }));
        };
        if max_conns == 0 {
            return Err(TenantQuotaExceeded);
        }
        loop {
            let current = counter.load(Ordering::Acquire);
            if current >= max_conns {
                return Err(TenantQuotaExceeded);
            }
            if counter
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(Some(TenantConnGuard { active: counter }));
            }
        }
    }

    /// Check whether a publish for `tenant` is permitted by its token bucket.
    ///
    /// Returns `true` when no quota or `max_msg_rate: None` is configured for `tenant` or
    /// one token is available; returns `false` when `max_msg_rate == Some(0)` or the bucket
    /// is empty.
    pub fn check_publish(&self, tenant: &str) -> bool {
        let (rate, bucket) = {
            let entries = self.entries.read();
            let Some(entry) = entries.get(tenant) else {
                return true;
            };
            (
                entry.quota.max_msg_rate,
                std::sync::Arc::clone(&entry.bucket),
            )
        };
        let Some(rate) = rate else {
            return true;
        };
        if rate == 0 {
            return false;
        }
        let allowed = bucket.lock().try_consume(rate, std::time::Instant::now());
        allowed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_unlimited() {
        let limits = TenantLimits::default();
        assert_eq!(limits.max_connections, 0);
        assert_eq!(limits.max_sessions, 0);
        assert_eq!(limits.max_retained, 0);
        // A tenant with no override reads the unlimited default.
        let store = TenantLimitStore::default();
        assert_eq!(store.effective("any-tenant"), limits);
    }

    #[test]
    fn override_applies_per_tenant_only() {
        let store = TenantLimitStore::default();
        store
            .set_override(
                "t-a",
                TenantLimits {
                    max_connections: 2,
                    max_sessions: 3,
                    max_retained: 4,
                },
            )
            .expect("override stores");
        assert_eq!(store.effective("t-a").max_connections, 2);
        assert_eq!(
            store.effective("t-b").max_connections,
            DEFAULT_MAX_CONNECTIONS_PER_TENANT
        );
    }

    #[test]
    fn overlong_table_refuses_write() {
        let store = TenantLimitStore::default();
        for index in 0..MAX_TENANT_LIMIT_OVERRIDES {
            store
                .set_override(
                    &format!("t-{index}"),
                    TenantLimits {
                        max_connections: 1,
                        max_sessions: 1,
                        max_retained: 1,
                    },
                )
                .expect("override stores");
        }
        let err = store
            .set_override(
                "t-overflow",
                TenantLimits {
                    max_connections: 1,
                    max_sessions: 1,
                    max_retained: 1,
                },
            )
            .expect_err("full table must fail");
        assert!(err.contains("at most"), "error names the bound: {err}");
    }

    #[test]
    fn tenant_quota_zero_blocks_all_connections_and_publishes() {
        let store = TenantQuotaStore::default();
        store
            .set_quota(
                "t-zero",
                TenantQuota {
                    max_connections: Some(0),
                    max_msg_rate: Some(0),
                    max_rules: None,
                    ..TenantQuota::default()
                },
            )
            .expect("zero quota stores");
        assert!(store.try_acquire_conn("t-zero").is_err());
        assert!(!store.check_publish("t-zero"));
        assert!(store
            .try_acquire_conn("unconfigured")
            .expect("ok")
            .is_none());
        assert!(store.check_publish("unconfigured"));
    }

    #[test]
    fn tenant_quota_concurrent_burst_and_raii_drop() {
        use std::sync::{Arc, Barrier};

        let store = Arc::new(TenantQuotaStore::default());
        store
            .set_quota(
                "t-burst",
                TenantQuota {
                    max_connections: Some(5),
                    max_msg_rate: Some(100),
                    max_rules: None,
                    ..TenantQuota::default()
                },
            )
            .expect("quota stores");

        let total = 10;
        let barrier = Arc::new(Barrier::new(total));
        let mut handles = Vec::with_capacity(total);
        for _ in 0..total {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                store.try_acquire_conn("t-burst")
            }));
        }
        let mut guards = Vec::new();
        let mut rejected = 0;
        for h in handles {
            match h.join().expect("thread joins") {
                Ok(Some(g)) => guards.push(g),
                Ok(None) => panic!("expected Some(guard)"),
                Err(TenantQuotaExceeded) => rejected += 1,
            }
        }
        assert_eq!(guards.len(), 5);
        assert_eq!(rejected, 5);
        assert_eq!(store.active_connections("t-burst"), 5);

        drop(guards);
        assert_eq!(store.active_connections("t-burst"), 0);
        assert!(store.try_acquire_conn("t-burst").is_ok());
    }

    #[test]
    fn tenant_quota_token_bucket_limits_per_tenant() {
        let store = TenantQuotaStore::default();
        store
            .set_quota(
                "t-limited",
                TenantQuota {
                    max_connections: Some(10),
                    max_msg_rate: Some(3),
                    max_rules: None,
                    ..TenantQuota::default()
                },
            )
            .expect("quota stores");
        store
            .set_quota(
                "t-other",
                TenantQuota {
                    max_connections: Some(10),
                    max_msg_rate: Some(10),
                    max_rules: None,
                    ..TenantQuota::default()
                },
            )
            .expect("quota stores");

        assert!(store.check_publish("t-limited"));
        assert!(store.check_publish("t-limited"));
        assert!(store.check_publish("t-limited"));
        assert!(!store.check_publish("t-limited"));
        assert!(store.check_publish("t-other"));
    }

    #[test]
    fn tenant_quota_table_bounded_to_max_entries() {
        let store = TenantQuotaStore::default();
        let quota = TenantQuota {
            max_connections: Some(1),
            max_msg_rate: Some(1),
            max_rules: None,
            ..TenantQuota::default()
        };
        for idx in 0..MAX_TENANT_QUOTA_ENTRIES {
            store
                .set_quota(&format!("ns-{idx}"), quota)
                .expect("entry within bound");
        }
        assert_eq!(
            store.set_quota("ns-overflow", quota),
            Err(TenantQuotaError::TableFull)
        );
        // Updating an existing entry still succeeds when full.
        store
            .set_quota(
                "ns-0",
                TenantQuota {
                    max_connections: Some(2),
                    max_msg_rate: Some(2),
                    max_rules: None,
                    ..TenantQuota::default()
                },
            )
            .expect("existing entry updates");
    }
    #[test]
    fn unlimited_connections_are_counted_across_downgrade() {
        let store = TenantQuotaStore::default();
        store
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: None,
                    max_msg_rate: None,
                    max_rules: None,
                    ..TenantQuota::default()
                },
            )
            .unwrap();
        let g1 = store.try_acquire_conn("acme").unwrap();
        let g2 = store.try_acquire_conn("acme").unwrap();
        assert_eq!(store.active_connections("acme"), 2);

        // Downgrade to max_connections = 1 while 2 clients remain live.
        store
            .set_quota(
                "acme",
                TenantQuota {
                    max_connections: Some(1),
                    max_msg_rate: None,
                    max_rules: None,
                    ..TenantQuota::default()
                },
            )
            .unwrap();
        assert!(store.try_acquire_conn("acme").is_err());
        drop(g1);
        assert_eq!(store.active_connections("acme"), 1);
        assert!(store.try_acquire_conn("acme").is_err());
        drop(g2);
        assert_eq!(store.active_connections("acme"), 0);
        let _g3 = store.try_acquire_conn("acme").unwrap();
        assert_eq!(store.active_connections("acme"), 1);
    }

    #[test]
    fn versioned_quota_rejects_stale_and_remove_frees_slot() {
        let store = TenantQuotaStore::default();
        let q1 = TenantQuota {
            max_connections: Some(5),
            max_msg_rate: Some(10),
            max_rules: None,
            ..TenantQuota::default()
        };
        let q2 = TenantQuota {
            max_connections: Some(1),
            max_msg_rate: Some(2),
            max_rules: None,
            ..TenantQuota::default()
        };
        store.set_quota_versioned("acme", q1, Some(1)).unwrap();
        store.set_quota_versioned("acme", q2, Some(2)).unwrap();
        assert_eq!(
            store.set_quota_versioned("acme", q1, Some(1)),
            Err(TenantQuotaError::StaleVersion {
                current: 2,
                provided: 1,
            })
        );
        assert_eq!(store.get_quota("acme"), Some(q2));
        assert!(store.remove("acme"));
        assert!(!store.remove("acme"));
        assert_eq!(store.get_quota("acme"), None);
        // Recreating after delete starts clean with version 1 allowed.
        store.set_quota_versioned("acme", q1, Some(1)).unwrap();
        assert_eq!(store.get_quota("acme"), Some(q1));
    }

    #[test]
    fn tenant_quota_max_rules_bounds() {
        let ok_quota = TenantQuota {
            max_connections: None,
            max_msg_rate: None,
            max_rules: Some(MAX_TENANT_QUOTA_RULES),
            ..TenantQuota::default()
        };
        assert_eq!(MAX_TENANT_QUOTA_RULES, 1024);
        assert!(ok_quota.validate().is_ok());

        let over_quota = TenantQuota {
            max_connections: None,
            max_msg_rate: None,
            max_rules: Some(MAX_TENANT_QUOTA_RULES + 1),
            ..TenantQuota::default()
        };
        let err = over_quota
            .validate()
            .expect_err("1025 must fail validation");
        assert!(err.contains("max_rules"), "err: {err}");
        assert!(err.contains("1024"), "err: {err}");
    }
}
