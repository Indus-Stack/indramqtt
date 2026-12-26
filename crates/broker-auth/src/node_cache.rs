//! Node-level authentication cache behind the management API.
//!
//! Covers the state behind `GET /authentication/node_cache/status` (read)
//! and `POST /authentication/node_cache/reset` (evict). Single-node,
//! management-plane only: entries are recorded on the CONNECT path (one
//! short lock per successful credentialed CONNECT) and read or cleared
//! from the management plane; publish and deliver never touch this store.
//!
//! Store bounds (both stated here and enforced below):
//! - at most [`broker_config::DEFAULT_AUTHN_NODE_CACHE_MAX`] entries
//!   (10 000: the status snapshot clones at most the capped small entries
//!   under one short lock, so the cache must stay small and bounded;
//!   10 000 distinct users cover ordinary nodes with headroom while
//!   keeping per-request clones cheap);
//! - one entry per username (the last successful credentialed CONNECT for
//!   that name), LRU-evicted oldest-first past the cap, so one client
//!   cannot grow the map without limit;
//! - reads clone at most the capped entries once per request under a
//!   short lock; the CONNECT hook takes one short lock per credentialed
//!   success and never the management write path beyond that.
//!
//! Only the built-in database populates this cache in the parity waves;
//! every other backend's decisions are never claimed as cached. Cache
//! contents are memory-only and do not survive a restart; the enabled
//! flag and the cap persist via the config registry
//! ([`broker_config::AuthnNodeCacheConf`]).
// TODO(parity): which status fields plus reset shape does the spec require
// (enabled/size/bounds versus nested metrics, 204 versus 200)? The
// rulebook does not decide the exact shape; the current choice reports
// the honest enabled/size/bounds the broker can supply and omits rate
// counters the broker does not track.

use broker_config::{AuthnNodeCacheConf, ConfigRegistry, DEFAULT_AUTHN_NODE_CACHE_MAX};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Short TTL for cached positive credential verdicts.
/// Rationale: bounds the staleness window for any missed external or
/// management invalidation while amortizing blocking KDF cost across
/// rapid sequential reconnects.
pub const VERIFIED_CREDENTIAL_CACHE_TTL: Duration = Duration::from_secs(60);

/// Cache key binding `(tenant, username, password_sha256, encoded_verifier)`.
/// Plaintext passwords are never stored.
pub type VerifiedCredentialKey = (String, String, [u8; 32], String);

/// Node authentication cache: bounded per-username record of successful
/// credentialed CONNECTs plus the persisted enabled flag and entry cap.
pub struct NodeAuthCache {
    inner: parking_lot::RwLock<CacheInner>,
    verified: parking_lot::RwLock<VerifiedLru>,
    enabled: parking_lot::RwLock<bool>,
    max_count: parking_lot::RwLock<usize>,
}

#[derive(Debug, Default)]
struct CacheInner {
    entries: HashMap<String, u64>,
    order: VecDeque<String>,
}

#[derive(Debug)]
struct VerifiedNode {
    key: VerifiedCredentialKey,
    expires_at: Instant,
    prev: Option<u64>,
    next: Option<u64>,
}

/// O(1) bounded LRU cache for positive verified-credential verdicts.
#[derive(Debug, Default)]
struct VerifiedLru {
    entries: HashMap<VerifiedCredentialKey, u64>,
    nodes: HashMap<u64, VerifiedNode>,
    head: Option<u64>,
    tail: Option<u64>,
    next_id: u64,
}

impl VerifiedLru {
    fn unlink(&mut self, id: u64) -> Option<VerifiedNode> {
        let node = self.nodes.remove(&id)?;
        match node.prev {
            Some(prev_id) => {
                if let Some(prev_node) = self.nodes.get_mut(&prev_id) {
                    prev_node.next = node.next;
                }
            }
            None => {
                self.head = node.next;
            }
        }
        match node.next {
            Some(next_id) => {
                if let Some(next_node) = self.nodes.get_mut(&next_id) {
                    next_node.prev = node.prev;
                }
            }
            None => {
                self.tail = node.prev;
            }
        }
        Some(node)
    }

    fn push_tail(&mut self, id: u64, mut node: VerifiedNode) {
        node.prev = self.tail;
        node.next = None;
        match self.tail {
            Some(tail_id) => {
                if let Some(tail_node) = self.nodes.get_mut(&tail_id) {
                    tail_node.next = Some(id);
                }
            }
            None => {
                self.head = Some(id);
            }
        }
        self.tail = Some(id);
        self.nodes.insert(id, node);
    }

    fn touch(&mut self, id: u64) {
        if self.tail == Some(id) {
            return;
        }
        if let Some(node) = self.unlink(id) {
            self.push_tail(id, node);
        }
    }

    fn pop_head(&mut self) -> Option<VerifiedCredentialKey> {
        let id = self.head?;
        let node = self.unlink(id)?;
        self.entries.remove(&node.key);
        Some(node.key)
    }

    fn contains_fresh(&mut self, key: &VerifiedCredentialKey, now: Instant) -> bool {
        let Some(&id) = self.entries.get(key) else {
            return false;
        };
        let expired = self
            .nodes
            .get(&id)
            .is_none_or(|node| now >= node.expires_at);
        if expired {
            self.entries.remove(key);
            self.unlink(id);
            return false;
        }
        self.touch(id);
        true
    }

    fn insert(&mut self, key: VerifiedCredentialKey, expires_at: Instant, cap: usize) {
        if let Some(&id) = self.entries.get(&key) {
            if let Some(node) = self.nodes.get_mut(&id) {
                node.expires_at = expires_at;
            }
            self.touch(id);
            return;
        }
        while self.entries.len() >= cap {
            if self.pop_head().is_none() {
                break;
            }
        }
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        self.entries.insert(key.clone(), id);
        self.push_tail(
            id,
            VerifiedNode {
                key,
                expires_at,
                prev: None,
                next: None,
            },
        );
    }

    fn remove_key(&mut self, key: &VerifiedCredentialKey) {
        if let Some(id) = self.entries.remove(key) {
            self.unlink(id);
        }
    }

    fn remove_user_all_tenants(&mut self, username: &str) {
        let stale: Vec<VerifiedCredentialKey> = self
            .entries
            .keys()
            .filter(|(_, user, _, _)| user == username)
            .cloned()
            .collect();
        for key in stale {
            self.remove_key(&key);
        }
    }

    fn remove_user_in_tenant(&mut self, tenant: &str, username: &str) {
        let stale: Vec<VerifiedCredentialKey> = self
            .entries
            .keys()
            .filter(|(t, user, _, _)| t == tenant && user == username)
            .cloned()
            .collect();
        for key in stale {
            self.remove_key(&key);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.nodes.clear();
        self.head = None;
        self.tail = None;
    }
}

impl NodeAuthCache {
    /// Empty cache with the default config (enabled, 10 000 entries).
    /// Memory-only: mutations are not persisted.
    pub fn new() -> Self {
        Self::from_conf(&AuthnNodeCacheConf::default())
    }

    /// Empty cache seeded from a validated config root. Memory-only.
    pub fn from_conf(conf: &AuthnNodeCacheConf) -> Self {
        Self {
            inner: parking_lot::RwLock::new(CacheInner::default()),
            verified: parking_lot::RwLock::new(VerifiedLru::default()),
            enabled: parking_lot::RwLock::new(conf.enabled),
            max_count: parking_lot::RwLock::new(
                conf.max_count
                    .clamp(1, broker_config::MAX_AUTHN_NODE_CACHE_MAX),
            ),
        }
    }

    /// Seed the enabled flag and cap from a validated snapshot root.
    /// Memory-only: cached entries are never loaded from disk.
    pub fn from_snapshot(conf: &AuthnNodeCacheConf) -> Self {
        Self::from_conf(conf)
    }

    /// Seed the enabled flag and cap from the registry's current
    /// snapshot. Kernel boot path; cached entries always start empty
    /// (memory-only, never loaded from disk).
    pub fn from_registry(registry: &Arc<ConfigRegistry>) -> Self {
        Self::from_snapshot(&registry.snapshot().authn_node_cache)
    }

    /// Attach the registry snapshot's enabled flag and cap, in place on
    /// the same instance. Cached entries are left alone (they are
    /// memory-only either way).
    pub fn seed_from_registry(&self, registry: &Arc<ConfigRegistry>) {
        let conf = registry.snapshot().authn_node_cache.clone();
        *self.enabled.write() = conf.enabled;
        *self.max_count.write() = conf
            .max_count
            .clamp(1, broker_config::MAX_AUTHN_NODE_CACHE_MAX);
    }

    /// Whether successful CONNECTs are recorded.
    pub fn is_enabled(&self) -> bool {
        *self.enabled.read()
    }

    /// Current entry cap.
    pub fn max_count(&self) -> usize {
        *self.max_count.read()
    }

    /// Number of cached usernames.
    pub fn len(&self) -> usize {
        self.inner.read().entries.len()
    }

    /// Whether the cache holds no entries.
    pub fn is_empty(&self) -> bool {
        self.inner.read().entries.is_empty()
    }

    /// Record one successful credentialed CONNECT for `username`.
    ///
    /// CONNECT-only: one short lock per credentialed success. Anonymous
    /// CONNECTs (no username) are never recorded. When disabled the call
    /// is a no-op. Past the cap the oldest username is evicted first
    /// (LRU by last success), so the map stays bounded. Publish and
    /// deliver never call this.
    pub fn record_success(&self, username: &str) {
        if username.is_empty() || !self.is_enabled() {
            return;
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let cap = self.max_count();
        let mut inner = self.inner.write();
        if inner.entries.contains_key(username) {
            inner.entries.insert(username.to_string(), now_ms);
            if let Some(pos) = inner.order.iter().position(|name| name == username) {
                inner.order.remove(pos);
            }
            inner.order.push_back(username.to_string());
            return;
        }
        while inner.entries.len() >= cap {
            match inner.order.pop_front() {
                Some(oldest) => {
                    inner.entries.remove(&oldest);
                }
                None => break,
            }
        }
        inner.entries.insert(username.to_string(), now_ms);
        inner.order.push_back(username.to_string());
    }

    /// Apply the settings subscriber's node-cache half (enabled flag and
    /// entry cap) in place. Called after every validated settings
    /// replace and once at boot so management writes are visible to the
    /// CONNECT recorder without a restart. Cached entries are left alone
    /// (only the flag and cap move). Management-plane only; the CONNECT
    /// path keeps taking one short lock per success and publish/deliver
    /// never touch this store.
    pub fn apply_settings(&self, enable: bool, max_count: usize) {
        *self.enabled.write() = enable;
        *self.max_count.write() = max_count.clamp(1, broker_config::MAX_AUTHN_NODE_CACHE_MAX);
    }

    /// Return whether a fresh positive verified-credential entry exists
    /// for `key` and refresh its LRU position on a hit.
    /// Always misses when the node cache is disabled.
    pub fn check_verified(&self, key: &VerifiedCredentialKey) -> bool {
        self.check_verified_at(key, Instant::now())
    }

    pub(crate) fn check_verified_at(&self, key: &VerifiedCredentialKey, now: Instant) -> bool {
        if !self.is_enabled() {
            return false;
        }
        self.verified.write().contains_fresh(key, now)
    }

    /// Cache a positive non-legacy credential verdict for
    /// [`VERIFIED_CREDENTIAL_CACHE_TTL`]. No-op when disabled.
    pub fn insert_verified(&self, key: VerifiedCredentialKey) {
        self.insert_verified_at(key, Instant::now(), VERIFIED_CREDENTIAL_CACHE_TTL);
    }

    pub(crate) fn insert_verified_at(
        &self,
        key: VerifiedCredentialKey,
        now: Instant,
        ttl: Duration,
    ) {
        if !self.is_enabled() {
            return;
        }
        let cap = self.max_count();
        self.verified.write().insert(key, now + ttl, cap);
    }

    /// Number of cached positive credential entries.
    pub fn verified_len(&self) -> usize {
        self.verified.read().entries.len()
    }

    /// Evict every cached entry. Evicting an already-empty cache still
    /// succeeds. Management-plane only: short write locks taken one at a
    /// time; the CONNECT path never blocks beyond those locks, and publish
    /// and deliver never touch this store.
    pub fn reset(&self) {
        {
            let mut inner = self.inner.write();
            inner.entries.clear();
            inner.order.clear();
        }
        self.verified.write().clear();
    }

    /// Evict one username after its credential changes or leaves.
    /// Missing names succeed with no change. Clears matching verified
    /// credential entries across all tenants so management mutations
    /// without a tenant parameter fail closed.
    pub fn remove_user(&self, username: &str) {
        if username.is_empty() {
            return;
        }
        {
            let mut inner = self.inner.write();
            if inner.entries.remove(username).is_some() {
                if let Some(pos) = inner.order.iter().position(|name| name == username) {
                    inner.order.remove(pos);
                }
            }
        }
        self.verified.write().remove_user_all_tenants(username);
    }

    /// Evict verified credential entries for `username` inside `tenant`.
    /// For the default tenant, also evicts the management status entry.
    pub fn remove_user_in_tenant(&self, tenant: &str, username: &str) {
        if username.is_empty() {
            return;
        }
        if tenant == "default" {
            let mut inner = self.inner.write();
            if inner.entries.remove(username).is_some() {
                if let Some(pos) = inner.order.iter().position(|name| name == username) {
                    inner.order.remove(pos);
                }
            }
        }
        self.verified
            .write()
            .remove_user_in_tenant(tenant, username);
    }

    /// Default entry cap stated next to the bound above.
    pub fn default_max() -> usize {
        DEFAULT_AUTHN_NODE_CACHE_MAX
    }
}

impl Default for NodeAuthCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_cache_reports_zero_and_default_cap() {
        let cache = NodeAuthCache::new();
        assert!(cache.is_enabled());
        assert_eq!(cache.max_count(), DEFAULT_AUTHN_NODE_CACHE_MAX);
        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
    }

    #[test]
    fn record_and_reset_round_trip() {
        let cache = NodeAuthCache::new();
        cache.record_success("alice");
        cache.record_success("bob");
        assert_eq!(cache.len(), 2);
        cache.reset();
        assert_eq!(cache.len(), 0);
        assert!(cache.is_empty());
        // Resetting an already-empty cache still succeeds.
        cache.reset();
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn anonymous_and_empty_names_are_never_recorded() {
        let cache = NodeAuthCache::new();
        cache.record_success("");
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn reauthentication_keeps_one_entry_per_username() {
        let cache = NodeAuthCache::new();
        cache.record_success("alice");
        cache.record_success("alice");
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn remove_user_evicts_only_that_name() {
        let cache = NodeAuthCache::new();
        cache.record_success("alice");
        cache.record_success("bob");
        assert_eq!(cache.len(), 2);
        cache.remove_user("alice");
        assert_eq!(cache.len(), 1);
        cache.remove_user("alice");
        assert_eq!(cache.len(), 1);
        cache.remove_user("");
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn entries_evict_oldest_first_past_a_small_cap() {
        let conf = AuthnNodeCacheConf {
            enabled: true,
            max_count: 2,
        };
        let cache = NodeAuthCache::from_conf(&conf);
        cache.record_success("alice");
        cache.record_success("bob");
        cache.record_success("carol");
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn disabled_cache_records_nothing() {
        let conf = AuthnNodeCacheConf {
            enabled: false,
            max_count: DEFAULT_AUTHN_NODE_CACHE_MAX,
        };
        let cache = NodeAuthCache::from_conf(&conf);
        cache.record_success("alice");
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn config_survives_registry_reload_while_entries_do_not() {
        let dir = std::env::temp_dir().join(format!(
            "authn-node-cache-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads"));
        let cache = NodeAuthCache::from_registry(&registry);
        cache.record_success("alice");
        assert_eq!(cache.len(), 1);
        // Rebuild from the same data dir (simulating a kernel restart):
        // the enabled flag and cap persist, cached entries do not.
        let reloaded = Arc::new(ConfigRegistry::load(&dir).expect("data dir reloads"));
        let restarted = NodeAuthCache::from_registry(&reloaded);
        assert!(restarted.is_enabled());
        assert_eq!(restarted.max_count(), DEFAULT_AUTHN_NODE_CACHE_MAX);
        assert_eq!(restarted.len(), 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn verified_lru_evicts_least_recently_used_entry() {
        let conf = AuthnNodeCacheConf {
            enabled: true,
            max_count: 2,
        };
        let cache = NodeAuthCache::from_conf(&conf);
        let now = Instant::now();
        let k1 = (
            "default".to_string(),
            "alice".to_string(),
            [1u8; 32],
            "v1".to_string(),
        );
        let k2 = (
            "default".to_string(),
            "bob".to_string(),
            [2u8; 32],
            "v2".to_string(),
        );
        let k3 = (
            "default".to_string(),
            "carol".to_string(),
            [3u8; 32],
            "v3".to_string(),
        );
        cache.insert_verified_at(k1.clone(), now, VERIFIED_CREDENTIAL_CACHE_TTL);
        cache.insert_verified_at(k2.clone(), now, VERIFIED_CREDENTIAL_CACHE_TTL);
        // Touch k1 so k2 becomes the least recently used entry.
        assert!(cache.check_verified_at(&k1, now));
        cache.insert_verified_at(k3.clone(), now, VERIFIED_CREDENTIAL_CACHE_TTL);
        assert_eq!(cache.verified_len(), 2);
        assert!(cache.check_verified_at(&k1, now));
        assert!(!cache.check_verified_at(&k2, now));
        assert!(cache.check_verified_at(&k3, now));
    }

    #[test]
    fn verified_cache_respects_ttl_and_enabled_flag() {
        let cache = NodeAuthCache::new();
        let now = Instant::now();
        let key = (
            "default".to_string(),
            "alice".to_string(),
            [9u8; 32],
            "v1".to_string(),
        );
        cache.insert_verified_at(key.clone(), now, VERIFIED_CREDENTIAL_CACHE_TTL);
        assert!(cache.check_verified_at(&key, now + Duration::from_secs(59)));
        assert!(!cache.check_verified_at(&key, now + VERIFIED_CREDENTIAL_CACHE_TTL));
        assert_eq!(cache.verified_len(), 0);

        cache.insert_verified_at(key.clone(), now, VERIFIED_CREDENTIAL_CACHE_TTL);
        assert_eq!(cache.verified_len(), 1);
        cache.apply_settings(false, DEFAULT_AUTHN_NODE_CACHE_MAX);
        assert!(!cache.check_verified_at(&key, now));
        let k2 = (
            "default".to_string(),
            "bob".to_string(),
            [8u8; 32],
            "v2".to_string(),
        );
        cache.insert_verified_at(k2.clone(), now, VERIFIED_CREDENTIAL_CACHE_TTL);
        assert_eq!(cache.verified_len(), 1);
        assert!(!cache.check_verified_at(&k2, now));
    }

    #[test]
    fn verified_cache_remove_user_and_tenant_and_reset() {
        let cache = NodeAuthCache::new();
        let ka = (
            "tenant-a".to_string(),
            "alice".to_string(),
            [1u8; 32],
            "v1".to_string(),
        );
        let kb = (
            "tenant-b".to_string(),
            "alice".to_string(),
            [1u8; 32],
            "v1".to_string(),
        );
        cache.insert_verified(ka.clone());
        cache.insert_verified(kb.clone());
        cache.remove_user_in_tenant("tenant-a", "alice");
        assert!(!cache.check_verified(&ka));
        assert!(cache.check_verified(&kb));

        cache.insert_verified(ka.clone());
        cache.remove_user("alice");
        assert!(!cache.check_verified(&ka));
        assert!(!cache.check_verified(&kb));

        cache.insert_verified(ka.clone());
        cache.reset();
        assert!(!cache.check_verified(&ka));
        assert_eq!(cache.verified_len(), 0);
    }
}
