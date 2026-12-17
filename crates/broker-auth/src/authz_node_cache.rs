//! Node-level authorization cache configuration behind the management API.
//!
//! Covers the state behind `GET /authorization/node_cache` (read),
//! `PUT /authorization/node_cache` (validated full replace) and
//! `POST /authorization/node_cache/reset` (evict) over the real
//! [`broker_config::AuthzNodeCacheConf`]. Single-node, management-plane
//! only: handlers clone one small snapshot per request under no delivery
//! lock; the kernel boot path seeds the same instance from the config
//! registry (`crates/broker-node/src/main.rs`, boot seeding) so
//! management reads observe the persisted policy from the first
//! connection; publish and deliver never touch this store.
//!
//! Store bounds (both stated here and enforced below):
//! - exactly one small validated struct (flag, TTL cadences, entry and
//!   memory caps); reads clone it per request and never grow with
//!   connections, sessions or subscriptions;
//! - the entry cap stays finite (1..=[`broker_config::MAX_AUTHZ_NODE_CACHE_MAX`]);
//!   `0` (unlimited) is rejected instead of growing without limit;
//! - writes go validate-all-before-apply through the config registry
//!   (commit then atomic save); a failed validation or persist applies
//!   nothing new.
//!
//! Cached verdicts themselves live in the per-session decision caches
//! (`crates/broker-session/src/lib.rs`, `Session::record_authz_decision`,
//! driven by the publish and subscribe authorization events in
//! `crates/broker-node/src/main.rs`); the node reset evicts every entry
//! on every session on this node so subsequent decisions are recomputed.
//! Verdict contents are memory-only and do not survive a kernel restart
//! (sessions are rebuilt empty); only this configuration persists.
// TODO(parity): does the documented config accept an explicit
// `unlimited` entry cap, and where does the node cap/TTL get enforced on
// the authorize path? The rulebook does not decide the cap opt-in, and
// enforcement on publish/subscribe would need pipeline BENCH numbers the
// spec carries no BENCH line for; the current choice rejects `unlimited`
// caps as the conservative bounded answer while the per-client cap
// (`MAX_AUTHZ_DECISIONS_PER_CLIENT`) keeps entries bounded and expiry
// stays lazy (TTL bounds staleness once the authorize path consults it).

use broker_config::{parse_settings_duration_to_ms, AuthzNodeCacheConf, ConfigRegistry};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Why [`AuthzNodeCache::replace`] refused an update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthzCacheUpdateError {
    /// The candidate failed validation (message names the field).
    Invalid(String),
    /// The registry commit or atomic save failed after validation.
    Persist(String),
}

/// Node authorization cache policy: one validated struct with a lock-free
/// read snapshot plus registry persistence.
///
/// Management writes validate the candidate before swapping it into view;
/// readers load the snapshot without taking a write lock. Publish and
/// deliver never touch either.
/// Cache key for node-wide publish/subscribe authorization decisions.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AuthzCacheKey {
    pub tenant: String,
    pub clientid: String,
    pub username: Option<String>,
    pub action: &'static str,
    pub topic: String,
}

#[derive(Debug, Clone, Copy)]
struct CacheEntry {
    allowed: bool,
    expires_at: Instant,
    seq: u64,
}

#[derive(Debug, Default)]
struct DecisionCacheInner {
    entries: HashMap<AuthzCacheKey, CacheEntry>,
    order: VecDeque<(AuthzCacheKey, u64)>,
    next_seq: u64,
}

fn cache_ttl_ms(conf: &AuthzNodeCacheConf) -> u64 {
    parse_settings_duration_to_ms(&conf.cache_ttl).unwrap_or(60_000)
}

pub struct AuthzNodeCache {
    current: arc_swap::ArcSwap<AuthzNodeCacheConf>,
    registry: parking_lot::RwLock<Option<Arc<ConfigRegistry>>>,
    save_lock: parking_lot::Mutex<()>,
    enabled: AtomicBool,
    max_count: AtomicUsize,
    ttl_ms: AtomicU64,
    decisions: parking_lot::RwLock<DecisionCacheInner>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl AuthzNodeCache {
    /// Default policy with no persistence hook.
    pub fn new() -> Self {
        let conf = AuthzNodeCacheConf::default();
        let ttl = cache_ttl_ms(&conf);
        let enabled = conf.enable;
        let max_count = conf.max_count;
        Self {
            current: arc_swap::ArcSwap::from(Arc::new(conf)),
            registry: parking_lot::RwLock::new(None),
            save_lock: parking_lot::Mutex::new(()),
            enabled: AtomicBool::new(enabled),
            max_count: AtomicUsize::new(max_count),
            ttl_ms: AtomicU64::new(ttl),
            decisions: parking_lot::RwLock::new(DecisionCacheInner::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn apply_policy_atomics(&self, conf: &AuthzNodeCacheConf) {
        self.enabled.store(conf.enable, Ordering::Release);
        self.max_count.store(conf.max_count, Ordering::Release);
        self.ttl_ms.store(cache_ttl_ms(conf), Ordering::Release);
    }

    /// Seed from a validated config root. Memory-only.
    pub fn from_conf(conf: &AuthzNodeCacheConf) -> Self {
        let store = Self::new();
        store.current.store(Arc::new(conf.clone()));
        store.apply_policy_atomics(conf);
        store
    }

    /// Seed from the registry's current snapshot and persist every later
    /// mutation back through it.
    pub fn from_registry(registry: &Arc<ConfigRegistry>) -> Self {
        let store = Self::from_conf(&registry.snapshot().authz_node_cache);
        *store.registry.write() = Some(Arc::clone(registry));
        store
    }

    /// Attach the registry and replace the current contents with its
    /// snapshot, in place on the same instance, clearing cached verdicts.
    pub fn seed_from_registry(&self, registry: &Arc<ConfigRegistry>) {
        let conf = registry.snapshot().authz_node_cache.clone();
        self.current.store(Arc::new(conf.clone()));
        self.apply_policy_atomics(&conf);
        self.clear();
        *self.registry.write() = Some(Arc::clone(registry));
    }

    /// Lock-free snapshot for readers: one `Arc` load, no write lock.
    pub fn snapshot(&self) -> Arc<AuthzNodeCacheConf> {
        self.current.load_full()
    }

    /// Snapshot clone of the current policy.
    pub fn get(&self) -> AuthzNodeCacheConf {
        (*self.current.load_full()).clone()
    }

    /// Whether verdicts are cached on this node.
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Current entry cap.
    pub fn max_count(&self) -> usize {
        self.max_count.load(Ordering::Acquire)
    }

    /// Number of cached authorization decisions.
    pub fn len(&self) -> usize {
        self.decisions.read().entries.len()
    }

    /// True when no authorization decisions are cached.
    pub fn is_empty(&self) -> bool {
        self.decisions.read().entries.is_empty()
    }

    /// Cumulative cache hits.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// Cumulative cache misses.
    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }

    /// Look up a cached publish/subscribe authorization decision.
    pub fn lookup(
        &self,
        tenant: &str,
        clientid: &str,
        username: Option<&str>,
        action: &'static str,
        topic: &str,
    ) -> Option<bool> {
        if !self.enabled.load(Ordering::Acquire) {
            return None;
        }
        let key = AuthzCacheKey {
            tenant: tenant.to_string(),
            clientid: clientid.to_string(),
            username: username.map(str::to_string),
            action,
            topic: topic.to_string(),
        };
        let now = Instant::now();
        let expired = {
            let inner = self.decisions.read();
            if inner.entries.is_empty() {
                self.misses.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            match inner.entries.get(&key) {
                Some(entry) if now < entry.expires_at => {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Some(entry.allowed);
                }
                Some(_) => true,
                None => {
                    self.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
            }
        };
        if expired {
            let mut inner = self.decisions.write();
            if inner
                .entries
                .get(&key)
                .is_some_and(|entry| Instant::now() >= entry.expires_at)
            {
                inner.entries.remove(&key);
            }
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Insert or refresh one authorization decision, evicting oldest entries
    /// whenever the cache would exceed `max_count`.
    pub fn insert(
        &self,
        tenant: &str,
        clientid: &str,
        username: Option<&str>,
        action: &'static str,
        topic: &str,
        allowed: bool,
    ) {
        if !self.enabled.load(Ordering::Acquire) {
            return;
        }
        let cap = self.max_count.load(Ordering::Acquire);
        if cap == 0 {
            return;
        }
        let ttl = Duration::from_millis(self.ttl_ms.load(Ordering::Acquire));
        let expires_at = Instant::now() + ttl;
        let key = AuthzCacheKey {
            tenant: tenant.to_string(),
            clientid: clientid.to_string(),
            username: username.map(str::to_string),
            action,
            topic: topic.to_string(),
        };
        let mut inner = self.decisions.write();
        let seq = inner.next_seq;
        inner.next_seq = inner.next_seq.wrapping_add(1);
        inner.entries.insert(
            key.clone(),
            CacheEntry {
                allowed,
                expires_at,
                seq,
            },
        );
        inner.order.push_back((key, seq));
        while inner.entries.len() > cap {
            let Some((old_key, old_seq)) = inner.order.pop_front() else {
                break;
            };
            if inner
                .entries
                .get(&old_key)
                .is_some_and(|entry| entry.seq == old_seq)
            {
                inner.entries.remove(&old_key);
            }
        }
        if inner.order.len() > cap.saturating_mul(2).max(16) {
            let inner_ref = &mut *inner;
            let entries = &inner_ref.entries;
            inner_ref
                .order
                .retain(|(k, s)| entries.get(k).is_some_and(|entry| entry.seq == *s));
        }
    }

    /// Evict every cached authorization decision on this node.
    pub fn clear(&self) {
        let mut inner = self.decisions.write();
        inner.entries.clear();
        inner.order.clear();
    }

    /// Replace the stored policy with a full-replacement candidate.
    /// Rejects `max_count == 0` or `max_count > 100_000` without clamping,
    /// and invalidates cached decisions on apply.
    pub fn replace(
        &self,
        next: AuthzNodeCacheConf,
    ) -> Result<AuthzNodeCacheConf, AuthzCacheUpdateError> {
        next.validate()
            .map_err(|e| AuthzCacheUpdateError::Invalid(e.to_string()))?;
        let _guard = self.save_lock.lock();
        self.current.store(Arc::new(next.clone()));
        self.apply_policy_atomics(&next);
        self.clear();
        if let Some(registry) = self.registry.read().clone() {
            registry
                .commit_authz_node_cache(next.clone())
                .map_err(|e| AuthzCacheUpdateError::Persist(e.to_string()))?;
            registry
                .save()
                .map_err(|e| AuthzCacheUpdateError::Persist(e.to_string()))?;
        }
        Ok(next)
    }

    /// Default entry cap stated next to the bound above.
    pub fn default_max() -> usize {
        broker_config::DEFAULT_AUTHZ_NODE_CACHE_MAX
    }

    /// Number of bytes in the largest accepted config document (8 KiB).
    /// Reason: the policy rides a per-request snapshot clone, so one
    /// write cannot balloon memory; larger documents are rejected
    /// instead of growing without limit.
    pub fn max_body_len() -> usize {
        8192
    }
}

impl Default for AuthzNodeCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_documented_policy() {
        let store = AuthzNodeCache::new();
        let got = store.get();
        assert!(got.enable);
        assert_eq!(got.cache_ttl, "60s");
        assert_eq!(got.cleanup_interval, "60s");
        assert_eq!(got.stat_update_interval, "5s");
        assert_eq!(got.max_count, broker_config::DEFAULT_AUTHZ_NODE_CACHE_MAX);
        assert_eq!(got.max_count, 50_000);
        assert_eq!(got.max_memory, "100MB");
        assert!(store.is_enabled());
        assert_eq!(store.max_count(), 50_000);
        got.validate().expect("documented defaults validate");
    }

    #[test]
    fn invalid_candidate_is_rejected_without_applying() {
        let store = AuthzNodeCache::new();
        let before = store.get();
        let mut bad = before.clone();
        bad.max_count = 0;
        assert!(matches!(
            store.replace(bad),
            Err(AuthzCacheUpdateError::Invalid(_))
        ));
        assert_eq!(store.get(), before);
        let mut bad_ttl = before.clone();
        bad_ttl.cache_ttl = "soon".to_string();
        assert!(matches!(
            store.replace(bad_ttl),
            Err(AuthzCacheUpdateError::Invalid(_))
        ));
        assert_eq!(store.get(), before);
        let mut bad_cap = before.clone();
        bad_cap.max_count = broker_config::MAX_AUTHZ_NODE_CACHE_MAX + 1;
        assert!(matches!(
            store.replace(bad_cap),
            Err(AuthzCacheUpdateError::Invalid(_))
        ));
        assert_eq!(store.get(), before);
    }

    #[test]
    fn policy_survives_registry_reload_while_entries_do_not() {
        let dir = std::env::temp_dir().join(format!(
            "authz-node-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads"));
        let store = AuthzNodeCache::from_registry(&registry);
        let mut next = store.get();
        next.max_count = 5000;
        next.cache_ttl = "30s".to_string();
        store.replace(next.clone()).expect("persist policy");
        assert!(dir.join(broker_config::STATE_FILE_NAME).is_file());
        // Rebuild from the same data dir (simulating a kernel restart):
        // the policy persists; verdict entries (per-session, memory-only)
        // are rebuilt empty elsewhere.
        let reloaded = Arc::new(ConfigRegistry::load(&dir).expect("data dir reloads"));
        let restarted = AuthzNodeCache::from_registry(&reloaded);
        assert_eq!(restarted.get(), next);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn decision_cache_respects_key_isolation_ttl_eviction_and_max_bound() {
        let store = AuthzNodeCache::new();
        // Reject max_count == 0 and max_count == 100_001 without clamping.
        let mut over_cap = store.get();
        over_cap.max_count = 100_001;
        assert!(matches!(
            store.replace(over_cap),
            Err(AuthzCacheUpdateError::Invalid(_))
        ));

        // Tight cap = 2, short TTL = 40ms.
        let mut policy = store.get();
        policy.enable = true;
        policy.max_count = 2;
        policy.cache_ttl = "40ms".to_string();
        store.replace(policy).expect("valid tight policy");

        store.insert("t1", "c1", Some("u1"), "publish", "a/1", true);
        store.insert("t1", "c1", Some("u1"), "subscribe", "a/1", false);
        assert_eq!(store.len(), 2);
        assert_eq!(
            store.lookup("t1", "c1", Some("u1"), "publish", "a/1"),
            Some(true)
        );
        assert_eq!(
            store.lookup("t1", "c1", Some("u1"), "subscribe", "a/1"),
            Some(false)
        );
        // Different tenant, clientid, username, or topic does not collide.
        assert_eq!(store.lookup("t2", "c1", Some("u1"), "publish", "a/1"), None);
        assert_eq!(store.lookup("t1", "c2", Some("u1"), "publish", "a/1"), None);
        assert_eq!(store.lookup("t1", "c1", Some("u2"), "publish", "a/1"), None);
        assert_eq!(store.lookup("t1", "c1", None, "publish", "a/1"), None);

        // Third entry evicts oldest (`publish` `a/1`).
        store.insert("t1", "c1", Some("u1"), "publish", "a/2", true);
        assert_eq!(store.len(), 2);
        assert_eq!(store.lookup("t1", "c1", Some("u1"), "publish", "a/1"), None);
        assert_eq!(
            store.lookup("t1", "c1", Some("u1"), "publish", "a/2"),
            Some(true)
        );

        // TTL expires entries.
        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(store.lookup("t1", "c1", Some("u1"), "publish", "a/2"), None);
        assert_eq!(
            store.lookup("t1", "c1", Some("u1"), "subscribe", "a/1"),
            None
        );
    }
}
