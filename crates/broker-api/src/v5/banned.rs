//! Ban list with matchers and expiry for the v5 management API.
//!
//! Covers `GET /banned` (paged list), `POST /banned` (create one entry),
//! `DELETE /banned` (clear all) and `DELETE /banned/{as}/{who}` (drop one
//! entry). Single-node, management-plane writes:
//! the broker consults the store on the connect path (in the bind's own
//! tenant, resolved before the check) and on publish authorisation (in
//! the publisher's own tenant, so a client banned mid-session stops
//! being served). Both reads take one short read lock and scan at most
//! the stored entries; an empty store returns after one length check,
//! so the common case costs almost nothing on the publish path (see
//! [`BanStore::is_banned_in_tenant`]).
//!
//! Store bounds (stated here and enforced below):
//! - at most [`MAX_BANS`] entries across all tenants; tenant-scoped creates
//!   are also capped at [`MAX_BANS_PER_TENANT`] entries per tenant, while
//!   global administrator creates and backup restore are subject only to
//!   [`MAX_BANS`]; creates past either cap fail with `BAD_REQUEST`;
//! - `who` is capped at 512 chars and `by`/`reason` at 1024 chars, so one
//!   entry cannot balloon memory;
//! - `clientid_re` and `username_re` patterns require the global
//!   administrator role (`FORBIDDEN` otherwise) and compile with
//!   [`BAN_REGEX_SIZE_LIMIT`] for both NFA and DFA size; invalid or
//!   oversized patterns fail with `BAD_REQUEST` and are not stored;
//! - expiry is lazy: entries whose `until` has passed are dropped on the
//!   next list or create (no background task), and live-match checks
//!   skip them without taking a write lock.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use bytes::Bytes;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::RwLock;

use crate::errors::ApiError;
use crate::pagination::{meta_page, paginate, PageParams};
use crate::ApiState;

/// Persisted ban state file stored in the broker data directory.
const STATE_FILE: &str = "banned.json";

/// Upper bound for stored bans across all tenants. Creates past this size
/// are rejected with `BAD_REQUEST` instead of growing the map without limit.
pub const MAX_BANS: usize = 10_000;
/// Upper bound for live bans in one tenant. Creates past this size are
/// rejected with `BAD_REQUEST`.
pub const MAX_BANS_PER_TENANT: usize = 100;
/// Compile limit (bytes) for each `clientid_re` / `username_re` pattern.
/// Applied to both `size_limit` and `dfa_size_limit`.
const BAN_REGEX_SIZE_LIMIT: usize = 64 * 1024;
/// Longest accepted `who` value (client id, user name, address or pattern).
pub(crate) const MAX_WHO_LEN: usize = 512;
/// Longest accepted `by`/`reason` detail strings.
const MAX_DETAIL_LEN: usize = 1024;

/// Ban kinds the list accepts. Exact identifiers plus pattern forms for
/// client ids, user names and source addresses.
pub(crate) const VALID_AS: &[&str] = &[
    "clientid",
    "username",
    "peerhost",
    "clientid_re",
    "username_re",
    "peerhost_net",
];

fn default_tenant_id() -> String {
    broker_session::tenant::DEFAULT_TENANT_ID.to_string()
}

/// One stored ban: owning tenant (`tenant`), what-kind (`as`),
/// who-value (`who`), who added it (`by`), why (`reason`), when it
/// starts (`at`, RFC 3339) and when it ends (`until`, RFC 3339 or the
/// literal `"infinity"` for no expiry). A ban applies only in its own
/// tenant, so one tenant never blocks another tenant's namesake.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BanEntry {
    #[serde(rename = "as")]
    pub as_type: String,
    pub who: String,
    pub by: String,
    pub reason: String,
    pub at: String,
    pub until: String,
    #[serde(default = "default_tenant_id")]
    pub tenant: String,
}

impl BanEntry {
    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "as": self.as_type,
            "who": self.who,
            "by": self.by,
            "reason": self.reason,
            "at": self.at,
            "until": self.until,
            "tenant": self.tenant,
        })
    }
}

type TenantBanMap = HashMap<(String, String), StoredBan>;

struct BanStoreInner {
    map: HashMap<String, TenantBanMap>,
    file: Option<std::path::PathBuf>,
}

/// Ban directory keyed by `tenant`, then by (`as`, `who`).
///
/// When bound to the broker data directory with [`BanStore::load_from_dir`],
/// bans are saved atomically to `banned.json` on every write and reloaded
/// when the broker restarts. Expired entries are dropped on reload.
/// Management writes take the write lock. Connect and publish checks take a
/// short read lock, look up only the caller's tenant bucket, and do not mutate.
pub struct BanStore {
    inner: RwLock<BanStoreInner>,
    /// Outer sequencing lock acquired *before* `inner` for every mutation
    /// and held until disk persistence (and any rollback) finishes. `inner`
    /// is released during disk I/O so connect/publish read checks are never
    /// blocked by the filesystem while snapshot write order stays exact.
    write_lock: std::sync::Mutex<()>,
}

/// Compile a `clientid_re` / `username_re` pattern with bounded NFA and DFA size.
fn compile_ban_regex(pattern: &str) -> Result<regex::Regex, String> {
    regex::RegexBuilder::new(pattern)
        .size_limit(BAN_REGEX_SIZE_LIMIT)
        .dfa_size_limit(BAN_REGEX_SIZE_LIMIT)
        .build()
        .map_err(|e| format!("invalid or too complex ban regex pattern: {e}"))
}

/// One stored ban plus its precompiled matcher.
///
/// The broker compiles `clientid_re` / `username_re` patterns once at
/// insert on the management plane with [`BAN_REGEX_SIZE_LIMIT`]. Connect
/// and publish checks reuse the compiled value under the same read lock.
/// No compile runs on the hot path.
struct StoredBan {
    entry: BanEntry,
    compiled: Option<regex::Regex>,
}

impl StoredBan {
    fn try_store(entry: BanEntry) -> Result<Self, BanInsertError> {
        let compiled = if entry.as_type == "clientid_re" || entry.as_type == "username_re" {
            Some(compile_ban_regex(&entry.who).map_err(|_| BanInsertError::InvalidPattern)?)
        } else {
            None
        };
        Ok(Self { entry, compiled })
    }
}

/// Snapshot the live (non-expired) ban entries and target path for writing
/// outside the `BanStore::inner` lock.
fn snapshot_for_persist(inner: &BanStoreInner) -> Option<(std::path::PathBuf, Vec<BanEntry>)> {
    let path = inner.file.clone()?;
    let now = now_epoch_secs();
    let mut entries: Vec<BanEntry> = inner
        .map
        .values()
        .flat_map(|bucket| bucket.values().map(|s| s.entry.clone()))
        .filter(|e| !until_is_expired(&e.until, now))
        .collect();
    entries.sort_by(|a, b| (&a.tenant, &a.as_type, &a.who).cmp(&(&b.tenant, &b.as_type, &b.who)));
    Some((path, entries))
}

/// Atomically write a snapshotted ban list to disk. Callers hold
/// `BanStore::write_lock` (never `BanStore::inner`).
fn write_ban_snapshot(path: &std::path::Path, entries: &[BanEntry]) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(entries).map_err(std::io::Error::other)?;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let tmp = path.with_extension("json.part");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
}

impl BanStore {
    /// Empty directory that is not bound to a file.
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(BanStoreInner {
                map: HashMap::new(),
                file: None,
            }),
            write_lock: std::sync::Mutex::new(()),
        }
    }

    /// Load `banned.json` from `dir` and persist every subsequent mutation
    /// to it. Missing files start empty; unreadable or invalid files are
    /// logged and skipped so broker startup continues safely.
    pub fn load_from_dir(&self, dir: &std::path::Path) {
        let path = dir.join(STATE_FILE);
        let now = now_epoch_secs();
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match std::fs::read(&path) {
            Ok(bytes) => match serde_json::from_slice::<Vec<BanEntry>>(&bytes) {
                Ok(entries) => {
                    inner.map.clear();
                    let mut count = 0usize;
                    for entry in entries {
                        if count >= MAX_BANS {
                            tracing::warn!("ban state file exceeds MAX_BANS ({MAX_BANS}); extra entries skipped");
                            break;
                        }
                        if until_is_expired(&entry.until, now) {
                            continue;
                        }
                        if !VALID_AS.contains(&entry.as_type.as_str())
                            || entry.who.trim().is_empty()
                            || entry.who.len() > MAX_WHO_LEN
                        {
                            tracing::warn!(
                                as_type = %entry.as_type,
                                who = %entry.who,
                                "skipping invalid ban entry from state file"
                            );
                            continue;
                        }
                        if let Err(err) = validate_who_shape(&entry.as_type, &entry.who) {
                            tracing::warn!(
                                as_type = %entry.as_type,
                                who = %entry.who,
                                error = %err,
                                "skipping invalid ban pattern from state file"
                            );
                            continue;
                        }
                        let key = (entry.as_type.clone(), entry.who.clone());
                        let tenant = if entry.tenant.trim().is_empty() {
                            default_tenant_id()
                        } else {
                            entry.tenant.trim().to_string()
                        };
                        let mut normalized = entry;
                        normalized.tenant = tenant.clone();
                        match StoredBan::try_store(normalized) {
                            Ok(stored) => {
                                let bucket = inner.map.entry(tenant).or_default();
                                if bucket.insert(key, stored).is_none() {
                                    count += 1;
                                }
                            }
                            Err(_) => {
                                tracing::warn!("skipping uncompilable ban entry from state file");
                            }
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "the ban state file is not valid; starting empty");
                }
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%error, "cannot read the ban state file; starting empty");
            }
        }
        inner.file = Some(path);
    }

    /// Snapshot of live entries sorted by (`tenant`, `as`, `who`) for
    /// stable pages. Drops expired entries first (lazy expiry sweep).
    pub fn list_live(&self) -> Vec<BanEntry> {
        let now = now_epoch_secs();
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sweep_expired_locked(&mut inner.map, now);
        let mut out: Vec<BanEntry> = inner
            .map
            .values()
            .flat_map(|bucket| bucket.values().map(|s| s.entry.clone()))
            .collect();
        out.sort_by(|a, b| (&a.tenant, &a.as_type, &a.who).cmp(&(&b.tenant, &b.as_type, &b.who)));
        out
    }

    /// Snapshot of live entries in one tenant, sorted by (`as`, `who`).
    pub fn list_live_in_tenant(&self, tenant: &str) -> Vec<BanEntry> {
        let now = now_epoch_secs();
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sweep_expired_locked(&mut inner.map, now);
        let mut out: Vec<BanEntry> = inner
            .map
            .get(tenant)
            .map(|bucket| bucket.values().map(|s| s.entry.clone()).collect())
            .unwrap_or_default();
        out.sort_by(|a, b| (&a.as_type, &a.who).cmp(&(&b.as_type, &b.who)));
        out
    }

    /// Insert one entry with no per-tenant cap (subject only to [`MAX_BANS`]).
    /// Fails cleanly when the (`tenant`, `as`, `who`) triple already exists
    /// (caller maps to `ALREADY_EXISTS`) or when the store is at [`MAX_BANS`]
    /// (caller maps to `BAD_REQUEST`).
    /// Compiles a pattern kind once here, never on the hot path.
    pub fn insert(&self, entry: BanEntry) -> Result<BanEntry, BanInsertError> {
        self.insert_with_tenant_cap(entry, None)
    }

    /// Insert one entry with an optional per-tenant limit (`per_tenant_cap`).
    /// When `per_tenant_cap` is `Some(cap)`, refuses inserts into a tenant
    /// that already has `cap` live entries with [`BanInsertError::TenantFull`].
    /// Global [`MAX_BANS`] always applies.
    pub fn insert_with_tenant_cap(
        &self,
        entry: BanEntry,
        per_tenant_cap: Option<usize>,
    ) -> Result<BanEntry, BanInsertError> {
        let _write_guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = now_epoch_secs();
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sweep_expired_locked(&mut inner.map, now);
        let total: usize = inner.map.values().map(HashMap::len).sum();
        let key = (entry.as_type.clone(), entry.who.clone());
        if let Some(bucket) = inner.map.get(&entry.tenant) {
            if bucket.contains_key(&key) {
                return Err(BanInsertError::Duplicate);
            }
            if let Some(cap) = per_tenant_cap {
                if bucket.len() >= cap {
                    return Err(BanInsertError::TenantFull);
                }
            }
        }
        if total >= MAX_BANS {
            return Err(BanInsertError::Full);
        }
        let stored = StoredBan::try_store(entry.clone())?;
        inner
            .map
            .entry(entry.tenant.clone())
            .or_default()
            .insert(key.clone(), stored);
        let snap = snapshot_for_persist(&inner);
        drop(inner);
        if let Some((path, entries)) = snap {
            if write_ban_snapshot(&path, &entries).is_err() {
                let mut inner = self
                    .inner
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(bucket) = inner.map.get_mut(&entry.tenant) {
                    bucket.remove(&key);
                    if bucket.is_empty() {
                        inner.map.remove(&entry.tenant);
                    }
                }
                return Err(BanInsertError::Persist);
            }
        }
        Ok(entry)
    }

    /// Remove every entry.
    pub fn clear(&self) {
        let _write_guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.map.clear();
        let snap = snapshot_for_persist(&inner);
        drop(inner);
        if let Some((path, entries)) = snap {
            if let Err(error) = write_ban_snapshot(&path, &entries) {
                tracing::warn!(%error, "cannot persist cleared ban store");
            }
        }
    }

    /// Remove all bans belonging to `tenant` and persist `banned.json`.
    /// Restores the tenant bucket in memory if persistence fails.
    pub fn clear_tenant(&self, tenant: &str) -> Result<(), std::io::Error> {
        let _write_guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let removed_bucket = inner.map.remove(tenant);
        let snap = if removed_bucket.is_some() {
            snapshot_for_persist(&inner)
        } else {
            None
        };
        drop(inner);
        if let Some((path, entries)) = snap {
            if let Err(error) = write_ban_snapshot(&path, &entries) {
                if let Some(bucket) = removed_bucket {
                    let mut inner = self
                        .inner
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    inner.map.insert(tenant.to_string(), bucket);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    /// Atomically replace all stored entries with `entries` and persist once.
    /// If validation or persistence fails, the previous table stays intact.
    pub fn replace_all(&self, entries: Vec<BanEntry>) -> Result<(), BanInsertError> {
        let now = now_epoch_secs();
        let mut next: HashMap<String, TenantBanMap> = HashMap::new();
        let mut count = 0usize;
        for entry in entries {
            if until_is_expired(&entry.until, now) {
                continue;
            }
            let key = (entry.as_type.clone(), entry.who.clone());
            if next
                .get(&entry.tenant)
                .is_some_and(|bucket| bucket.contains_key(&key))
            {
                return Err(BanInsertError::Duplicate);
            }
            if count >= MAX_BANS {
                return Err(BanInsertError::Full);
            }
            let stored = StoredBan::try_store(entry.clone())?;
            next.entry(entry.tenant).or_default().insert(key, stored);
            count += 1;
        }
        let _write_guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = std::mem::replace(&mut inner.map, next);
        let snap = snapshot_for_persist(&inner);
        drop(inner);
        if let Some((path, entries)) = snap {
            if write_ban_snapshot(&path, &entries).is_err() {
                let mut inner = self
                    .inner
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                inner.map = previous;
                return Err(BanInsertError::Persist);
            }
        }
        Ok(())
    }

    /// Drop the (`as`, `who`) entries in every tenant. Sweeps expired
    /// entries first so an already-expired row reads as absent. Returns
    /// true when a live entry was removed, false when nothing was
    /// stored under the pair.
    pub fn remove(&self, as_type: &str, who: &str) -> bool {
        let _write_guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = now_epoch_secs();
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sweep_expired_locked(&mut inner.map, now);
        let key = (as_type.to_string(), who.to_string());
        let mut removed = false;
        for bucket in inner.map.values_mut() {
            removed |= bucket.remove(&key).is_some();
        }
        inner.map.retain(|_, bucket| !bucket.is_empty());
        let snap = if removed {
            snapshot_for_persist(&inner)
        } else {
            None
        };
        drop(inner);
        if let Some((path, entries)) = snap {
            if let Err(error) = write_ban_snapshot(&path, &entries) {
                tracing::warn!(%error, "cannot persist ban removal");
            }
        }
        removed
    }

    /// Drop the (`as`, `who`) entries in every tenant and propagate persist errors.
    /// Restores removed entries in memory if persistence fails.
    pub fn remove_checked(&self, as_type: &str, who: &str) -> Result<bool, std::io::Error> {
        let _write_guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = now_epoch_secs();
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sweep_expired_locked(&mut inner.map, now);
        let key = (as_type.to_string(), who.to_string());
        let mut removed_entries: Vec<(String, StoredBan)> = Vec::new();
        for (tenant, bucket) in inner.map.iter_mut() {
            if let Some(stored) = bucket.remove(&key) {
                removed_entries.push((tenant.clone(), stored));
            }
        }
        inner.map.retain(|_, bucket| !bucket.is_empty());
        let removed = !removed_entries.is_empty();
        let snap = if removed {
            snapshot_for_persist(&inner)
        } else {
            None
        };
        drop(inner);
        if let Some((path, entries)) = snap {
            if let Err(error) = write_ban_snapshot(&path, &entries) {
                let mut inner = self
                    .inner
                    .write()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for (tenant, stored) in removed_entries {
                    inner
                        .map
                        .entry(tenant)
                        .or_default()
                        .insert(key.clone(), stored);
                }
                return Err(error);
            }
        }
        Ok(removed)
    }

    /// Drop the (`tenant`, `as`, `who`) entry. Returns true when a live
    /// entry was removed, false when nothing was stored under the key.
    pub fn remove_in_tenant(&self, tenant: &str, as_type: &str, who: &str) -> bool {
        match self.remove_in_tenant_checked(tenant, as_type, who) {
            Ok(removed) => removed,
            Err(error) => {
                tracing::warn!(%error, "cannot persist ban removal");
                true
            }
        }
    }

    /// Drop the (`tenant`, `as`, `who`) entry and propagate persist errors.
    /// Restores the removed entry in memory if persistence fails.
    pub fn remove_in_tenant_checked(
        &self,
        tenant: &str,
        as_type: &str,
        who: &str,
    ) -> Result<bool, std::io::Error> {
        let _write_guard = self
            .write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = now_epoch_secs();
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        sweep_expired_locked(&mut inner.map, now);
        let key = (as_type.to_string(), who.to_string());
        let Some(bucket) = inner.map.get_mut(tenant) else {
            return Ok(false);
        };
        let removed_entry = bucket.remove(&key);
        if bucket.is_empty() {
            inner.map.remove(tenant);
        }
        let removed = removed_entry.is_some();
        let snap = if removed {
            snapshot_for_persist(&inner)
        } else {
            None
        };
        drop(inner);
        if let Some((path, entries)) = snap {
            if let Err(error) = write_ban_snapshot(&path, &entries) {
                if let Some(stored) = removed_entry {
                    let mut inner = self
                        .inner
                        .write()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    inner
                        .map
                        .entry(tenant.to_string())
                        .or_default()
                        .insert(key, stored);
                }
                return Err(error);
            }
        }
        Ok(removed)
    }

    /// Whether the given identity is currently banned (B1-03 enforcement).
    ///
    /// Consulted by the broker on CONNECT (before the session is created)
    /// and on publish authorisation (so a client banned mid-session stops
    /// being served). Expired entries never match; they are skipped here
    /// without mutating, and the next list/create sweeps them.
    ///
    /// Cost: one read lock plus a scan of only the caller's tenant bucket.
    /// When the tenant has no live bans, it returns immediately. Exact kinds
    /// (`clientid`, `username`, `peerhost`) compare by value; pattern
    /// kinds reuse the value compiled at insert (`clientid_re` /
    /// `username_re` as regex search, `peerhost_net` as CIDR containment).
    /// Unknown kinds never match. No allocation runs here. Checks the
    /// default tenant only; tenant-aware callers use
    /// [`Self::is_banned_in_tenant`].
    pub fn is_banned(
        &self,
        client_id: &str,
        username: Option<&str>,
        peerhost: Option<&str>,
    ) -> bool {
        self.is_banned_in_tenant(
            broker_session::tenant::DEFAULT_TENANT_ID,
            client_id,
            username,
            peerhost,
        )
    }

    /// Whether the given identity is banned in `tenant`. Only reads that
    /// tenant's bucket, so bans in other tenants do not affect the result
    /// or scan cost. Returns `false` immediately when `tenant` has no bans.
    pub fn is_banned_in_tenant(
        &self,
        tenant: &str,
        client_id: &str,
        username: Option<&str>,
        peerhost: Option<&str>,
    ) -> bool {
        let now = now_epoch_secs();
        let inner = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(bucket) = inner.map.get(tenant) else {
            return false;
        };
        if bucket.is_empty() {
            return false;
        }
        // Parse the peer address once: the edge always sends an IP
        // literal, so an unparseable value simply matches no address ban.
        let peer_ip: Option<std::net::IpAddr> = peerhost.and_then(|s| s.trim().parse().ok());
        for stored in bucket.values() {
            if until_is_expired(&stored.entry.until, now) {
                continue;
            }
            if entry_matches_identity(
                &stored.entry,
                client_id,
                username,
                peerhost,
                peer_ip,
                stored.compiled.as_ref(),
            ) {
                return true;
            }
        }
        false
    }
}

impl Default for BanStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Why [`BanStore::insert`] refused an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BanInsertError {
    /// The (`tenant`, `as`, `who`) triple is already stored.
    Duplicate,
    /// The tenant holds [`MAX_BANS_PER_TENANT`] live entries.
    TenantFull,
    /// The store holds [`MAX_BANS`] live entries.
    Full,
    /// The regex pattern in `who` failed to compile or exceeded the size limit.
    InvalidPattern,
    /// Writing the persisted ban file failed.
    Persist,
}

/// Documented list filters. Every field is optional; unknown query keys
/// are ignored by the `Query` extractor so new parameters degrade to an
/// unfiltered page instead of a 400.
#[derive(Deserialize, Default)]
pub struct BannedFilters {
    #[serde(default)]
    pub clientid: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub peerhost: Option<String>,
    #[serde(default)]
    pub like_clientid: Option<String>,
    #[serde(default)]
    pub like_username: Option<String>,
    #[serde(default)]
    pub like_peerhost: Option<String>,
    #[serde(default)]
    pub like_peerhost_net: Option<String>,
    #[serde(default)]
    pub tenant: Option<String>,
}

/// `GET /banned`: wrapped page (`data` plus `meta`). An empty store reads
/// as an empty page, never an error. Filters are mutually exclusive:
/// more than one filter in a query fails with 400 `BAD_REQUEST`.
/// Unknown query keys are ignored and malformed `page`/`limit` fall
/// back to defaults via [`PageParams`].
pub async fn list_banned(
    State(state): State<ApiState>,
    params: PageParams,
    Query(filters): Query<BannedFilters>,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
) -> Response {
    let set = [
        filters.clientid.as_deref(),
        filters.username.as_deref(),
        filters.peerhost.as_deref(),
        filters.like_clientid.as_deref(),
        filters.like_username.as_deref(),
        filters.like_peerhost.as_deref(),
        filters.like_peerhost_net.as_deref(),
    ]
    .into_iter()
    .filter(|v| v.map(|s| !s.trim().is_empty()).unwrap_or(false))
    .count();
    if set > 1 {
        return ApiError::BadRequest(
            "banned filters are mutually exclusive: use only one filter".to_string(),
        )
        .into_response();
    }
    let live = match super::connectors::caller_tenant(caller.as_ref()) {
        Some(tenant) => state.bans.list_live_in_tenant(tenant),
        None => state.bans.list_live(),
    };
    let matching: Vec<BanEntry> = live
        .into_iter()
        .filter(|e| entry_matches(e, &filters))
        .collect();
    let total = matching.len();
    let page_items = paginate(&matching, params.page, params.limit);
    let data: Vec<serde_json::Value> = page_items.iter().map(BanEntry::to_json).collect();
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "data": data,
            "meta": meta_page(params.page, params.limit, total),
        })),
    )
        .into_response()
}

fn entry_matches(entry: &BanEntry, filters: &BannedFilters) -> bool {
    if let Some(want) = filters.tenant.as_deref() {
        if !want.trim().is_empty() && entry.tenant != want.trim() {
            return false;
        }
    }
    if let Some(want) = filters.clientid.as_deref() {
        if entry.as_type != "clientid" || entry.who != want {
            return false;
        }
    }
    if let Some(want) = filters.username.as_deref() {
        if entry.as_type != "username" || entry.who != want {
            return false;
        }
    }
    if let Some(want) = filters.peerhost.as_deref() {
        if entry.as_type != "peerhost" || entry.who != want {
            return false;
        }
    }
    if let Some(want) = filters.like_clientid.as_deref() {
        if !(entry.as_type == "clientid" || entry.as_type == "clientid_re")
            || !entry.who.contains(want)
        {
            return false;
        }
    }
    if let Some(want) = filters.like_username.as_deref() {
        if !(entry.as_type == "username" || entry.as_type == "username_re")
            || !entry.who.contains(want)
        {
            return false;
        }
    }
    if let Some(want) = filters.like_peerhost.as_deref() {
        if entry.as_type != "peerhost" || !entry.who.contains(want) {
            return false;
        }
    }
    if let Some(want) = filters.like_peerhost_net.as_deref() {
        if entry.as_type != "peerhost_net" || !entry.who.contains(want) {
            return false;
        }
    }
    true
}

/// `POST /banned`: create one entry from a who-value plus what-kind and
/// why, with an optional expiry and an optional tenant. Returns the
/// stored entry in a `data` list with 200. Malformed bodies fail with
/// `BAD_REQUEST`; an existing (`tenant`, `as`, `who`) triple fails with
/// `ALREADY_EXISTS` instead of being overwritten.
pub async fn create_banned(
    State(state): State<ApiState>,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
    body: Bytes,
) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return ApiError::BadRequest(format!("invalid ban body: {e}")).into_response();
        }
    };
    let caller_tenant = super::connectors::caller_tenant(caller.as_ref());
    let is_global_admin = matches!(
        caller.as_ref().map(|Extension(info)| &info.role),
        Some(crate::admin_users::AdminRole::Administrator)
    );
    if let (Some(tenant), Some(obj)) = (caller_tenant, value.as_object()) {
        if let Some(requested) = obj.get("tenant") {
            if requested.as_str().map(str::trim) != Some(tenant) {
                return ApiError::Forbidden("insufficient permissions".to_string()).into_response();
            }
        }
    }
    if !is_global_admin {
        if let Some(as_kind) = value.get("as").and_then(|v| v.as_str()).map(str::trim) {
            if matches!(as_kind, "clientid_re" | "username_re") {
                return ApiError::Forbidden(
                    "pattern bans require global administrator role".to_string(),
                )
                .into_response();
            }
        }
    }
    let entry = match parse_ban_request(&value, caller_tenant) {
        Ok(e) => e,
        Err(msg) => return ApiError::BadRequest(msg).into_response(),
    };
    let per_tenant_cap = if is_global_admin {
        None
    } else {
        Some(MAX_BANS_PER_TENANT)
    };
    match state.bans.insert_with_tenant_cap(entry, per_tenant_cap) {
        Ok(stored) => (
            StatusCode::OK,
            Json(serde_json::json!({ "data": [stored.to_json()] })),
        )
            .into_response(),
        Err(BanInsertError::Duplicate) => {
            ApiError::AlreadyExists("ban already exists".to_string()).into_response()
        }
        Err(BanInsertError::TenantFull) => ApiError::BadRequest(format!(
            "tenant ban limit reached (max {MAX_BANS_PER_TENANT})"
        ))
        .into_response(),
        Err(BanInsertError::Full) => {
            ApiError::BadRequest("ban store is full".to_string()).into_response()
        }
        Err(BanInsertError::InvalidPattern) => {
            ApiError::BadRequest("invalid or too complex ban regex pattern".to_string())
                .into_response()
        }
        Err(BanInsertError::Persist) => {
            ApiError::InternalError("cannot persist ban store".to_string()).into_response()
        }
    }
}

/// `DELETE /banned`: drop every entry and report success with 204.
/// Query strings (including unknown keys) are ignored by design.
pub async fn clear_banned(State(state): State<ApiState>) -> Response {
    state.bans.clear();
    StatusCode::NO_CONTENT.into_response()
}

/// `DELETE /banned/{as}/{who}`: drop one entry addressed by its kind plus
/// its value. A stored entry reports success with 204; a missing pair
/// reports `NOT_FOUND` instead of success; an unknown kind reports
/// `BAD_REQUEST` with the documented error shape.
pub async fn delete_banned_one(
    State(state): State<ApiState>,
    Path((as_type, who)): Path<(String, String)>,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
) -> Response {
    if !VALID_AS.contains(&as_type.as_str()) {
        return ApiError::BadRequest(format!("unknown ban kind `as`: {as_type}")).into_response();
    }
    let result = match super::connectors::caller_tenant(caller.as_ref()) {
        Some(tenant) => state.bans.remove_in_tenant_checked(tenant, &as_type, &who),
        None => state.bans.remove_checked(&as_type, &who),
    };
    match result {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => ApiError::NotFound("ban not found".to_string()).into_response(),
        Err(error) => {
            tracing::error!(%error, "cannot persist ban removal");
            ApiError::InternalError("cannot persist ban store".to_string()).into_response()
        }
    }
}

/// Validate a create body into a stored entry.
///
/// Required: `as` (one of the six kinds) and `who` (non-empty, length
/// capped; address kinds additionally shape-checked). Optional: `by`,
/// `reason` (defaulted when absent), `tenant` (defaults to the default
/// tenant) and `at`/`until` (RFC 3339 or epoch seconds; `until` also
/// accepts `"infinity"` and defaults to it).
fn parse_ban_request(
    value: &serde_json::Value,
    default_tenant: Option<&str>,
) -> Result<BanEntry, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "ban must be a JSON object".to_string())?;
    let as_type = obj
        .get("as")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "field `as` is required".to_string())?;
    if !VALID_AS.contains(&as_type) {
        return Err(format!("unknown ban kind `as`: {as_type}"));
    }
    let who = obj
        .get("who")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "field `who` is required".to_string())?;
    if who.trim().is_empty() {
        return Err("field `who` must not be empty".to_string());
    }
    if who.len() > MAX_WHO_LEN {
        return Err("field `who` is too long".to_string());
    }
    validate_who_shape(as_type, who)?;
    let by = obj
        .get("by")
        .and_then(|v| v.as_str())
        .unwrap_or("api")
        .to_string();
    if by.len() > MAX_DETAIL_LEN {
        return Err("field `by` is too long".to_string());
    }
    let reason = obj
        .get("reason")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if reason.len() > MAX_DETAIL_LEN {
        return Err("field `reason` is too long".to_string());
    }
    let at = match obj.get("at") {
        None => epoch_to_rfc3339(now_epoch_secs()),
        Some(v) => parse_at_value(v)
            .ok_or_else(|| "field `at` must be RFC 3339 or epoch seconds".to_string())?,
    };
    let until = match obj.get("until") {
        None => "infinity".to_string(),
        Some(v) => parse_until_value(v)
            .ok_or_else(|| "field `until` must be RFC 3339, epoch or infinity".to_string())?,
    };
    let fallback_tenant = default_tenant.unwrap_or(broker_session::tenant::DEFAULT_TENANT_ID);
    let tenant = obj
        .get("tenant")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_tenant)
        .to_string();
    if tenant.len() > 128 {
        return Err("field `tenant` is too long".to_string());
    }
    // An expiry in the past is still stored (reads sweep it lazily); only
    // the shape is validated here so callers get a clean client error for
    // malformed times instead of a silent drop.
    Ok(BanEntry {
        as_type: as_type.to_string(),
        who: who.to_string(),
        by,
        reason,
        at,
        until,
        tenant,
    })
}

/// Check `who` for address and regex kinds. Invalid or oversized regex
/// patterns fail here so they are never stored.
pub(crate) fn validate_who_shape(as_type: &str, who: &str) -> Result<(), String> {
    match as_type {
        "peerhost" => {
            if who.parse::<std::net::IpAddr>().is_err() {
                return Err("field `who` must be an IP address for `peerhost`".to_string());
            }
            Ok(())
        }
        "peerhost_net" => {
            if parse_cidr(who).is_err() {
                return Err("field `who` must be CIDR for `peerhost_net`".to_string());
            }
            Ok(())
        }
        "clientid_re" | "username_re" => {
            compile_ban_regex(who)?;
            Ok(())
        }
        _ => Ok(()),
    }
}

fn parse_cidr(s: &str) -> Result<(), ()> {
    let (addr, prefix) = s.split_once('/').ok_or(())?;
    let is_v6 = addr.contains(':');
    addr.parse::<std::net::IpAddr>().map_err(|_| ())?;
    let bits: u32 = prefix.parse().map_err(|_| ())?;
    let max = if is_v6 { 128 } else { 32 };
    if bits > max {
        return Err(());
    }
    Ok(())
}

fn parse_at_value(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::Number(n) => {
            let secs = n.as_u64()?;
            Some(epoch_to_rfc3339(secs))
        }
        serde_json::Value::String(s) => {
            if s == "infinity" {
                return None;
            }
            if let Ok(secs) = s.parse::<u64>() {
                return Some(epoch_to_rfc3339(secs));
            }
            parse_rfc3339_to_epoch(s)?;
            Some(s.clone())
        }
        _ => None,
    }
}

fn parse_until_value(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::Number(n) => {
            let secs = n.as_u64()?;
            Some(epoch_to_rfc3339(secs))
        }
        serde_json::Value::String(s) => {
            if s == "infinity" {
                return Some("infinity".to_string());
            }
            if let Ok(secs) = s.parse::<u64>() {
                return Some(epoch_to_rfc3339(secs));
            }
            parse_rfc3339_to_epoch(s)?;
            Some(s.clone())
        }
        _ => None,
    }
}

fn sweep_expired_locked(map: &mut HashMap<String, TenantBanMap>, now: u64) {
    map.retain(|_, bucket| {
        bucket.retain(|_, s| !until_is_expired(&s.entry.until, now));
        !bucket.is_empty()
    });
}

/// Whether one stored ban matches the connecting/publishing identity.
/// Exact kinds compare by value; `clientid_re` / `username_re` run the
/// precompiled pattern as a regex search; `peerhost_net` checks CIDR
/// containment of the parsed peer address. A pattern that did not
/// compile at insert matches nothing.
fn entry_matches_identity(
    entry: &BanEntry,
    client_id: &str,
    username: Option<&str>,
    peerhost: Option<&str>,
    peer_ip: Option<std::net::IpAddr>,
    compiled: Option<&regex::Regex>,
) -> bool {
    match entry.as_type.as_str() {
        "clientid" => entry.who == client_id,
        "username" => username == Some(entry.who.as_str()),
        "peerhost" => match (peer_ip, entry.who.parse::<std::net::IpAddr>()) {
            (Some(ip), Ok(want)) => ip == want,
            // Either side unparseable: fall back to the raw string so an
            // exact literal still matches instead of silently missing.
            _ => peerhost == Some(entry.who.as_str()),
        },
        "clientid_re" => compiled.map(|re| re.is_match(client_id)).unwrap_or(false),
        "username_re" => username
            .map(|name| compiled.map(|re| re.is_match(name)).unwrap_or(false))
            .unwrap_or(false),
        "peerhost_net" => peer_ip
            .map(|ip| cidr_ban_contains(&entry.who, ip))
            .unwrap_or(false),
        _ => false,
    }
}

/// Whether `ip` falls inside the stored `addr/prefix` network. A malformed
/// network, an out-of-range prefix, or a v4/v6 family mismatch matches
/// nothing.
fn cidr_ban_contains(cidr: &str, ip: std::net::IpAddr) -> bool {
    let (net_str, prefix_str) = match cidr.split_once('/') {
        Some(parts) => parts,
        None => return false,
    };
    let Ok(net) = net_str.parse::<std::net::IpAddr>() else {
        return false;
    };
    let Ok(prefix) = prefix_str.parse::<u32>() else {
        return false;
    };
    match (net, ip) {
        (std::net::IpAddr::V4(net), std::net::IpAddr::V4(ip)) => {
            if prefix > 32 {
                return false;
            }
            if prefix == 0 {
                return true;
            }
            let mask = u32::MAX << (32 - prefix);
            (u32::from(net) & mask) == (u32::from(ip) & mask)
        }
        (std::net::IpAddr::V6(net), std::net::IpAddr::V6(ip)) => {
            if prefix > 128 {
                return false;
            }
            if prefix == 0 {
                return true;
            }
            let mask = u128::MAX << (128 - prefix);
            (u128::from(net) & mask) == (u128::from(ip) & mask)
        }
        _ => false,
    }
}

fn until_is_expired(until: &str, now: u64) -> bool {
    if until == "infinity" {
        return false;
    }
    if let Ok(secs) = until.parse::<u64>() {
        return secs < now;
    }
    match parse_rfc3339_to_epoch(until) {
        Some(secs) => secs < now,
        None => false,
    }
}

fn now_epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Format epoch seconds as `YYYY-MM-DDTHH:MM:SS+00:00` (always UTC).
fn epoch_to_rfc3339(secs: u64) -> String {
    let (y, m, d, hh, mm, ss) = civil_from_epoch(secs);
    format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}+00:00")
}

fn civil_from_epoch(secs: u64) -> (i64, u32, u32, u32, u32, u32) {
    let days = (secs / 86_400) as i64;
    let sod = (secs % 86_400) as u32;
    let (y, m, d) = civil_from_days(days);
    (y, m, d, sod / 3600, (sod % 3600) / 60, sod % 60)
}

// Howard Hinnant's civil_from_days: days since 1970-01-01 to y/m/d.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = (m as u64 + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// Parse an RFC 3339 timestamp to epoch seconds. Accepts `Z` or numeric
/// offsets (`+08:00`, `+0800`, `+08`); fractional seconds are ignored.
fn parse_rfc3339_to_epoch(s: &str) -> Option<u64> {
    let s = s.trim();
    let (date_part, rest) = s.split_once(['T', 't', ' '])?;
    let (y, m, d) = parse_date(date_part)?;
    let (time_part, offset_secs) = split_timezone(rest)?;
    let (hh, mm, ss) = parse_time_of_day(time_part)?;
    let days = days_from_civil(y, m, d);
    let sod = hh as i64 * 3600 + mm as i64 * 60 + ss as i64 - offset_secs;
    let total = days * 86_400 + sod;
    if total < 0 {
        return None;
    }
    Some(total as u64)
}

fn parse_date(s: &str) -> Option<(i64, u32, u32)> {
    let mut it = s.split('-');
    let y: i64 = it.next()?.parse().ok()?;
    let m: u32 = it.next()?.parse().ok()?;
    let d: u32 = it.next()?.parse().ok()?;
    if it.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    Some((y, m, d))
}

fn split_timezone(s: &str) -> Option<(&str, i64)> {
    if let Some(t) = s.strip_suffix('Z').or_else(|| s.strip_suffix('z')) {
        return Some((t, 0));
    }
    // Find the last + or - that starts the offset (after the time).
    let bytes = s.as_bytes();
    let mut pos = None;
    for (i, &b) in bytes.iter().enumerate() {
        if (b == b'+' || b == b'-') && i >= 8 {
            pos = Some(i);
        }
    }
    let i = pos?;
    let time_part = &s[..i];
    let off = &s[i..];
    Some((time_part, parse_tz_offset(off)?))
}

fn parse_tz_offset(s: &str) -> Option<i64> {
    let sign = match s.as_bytes().first()? {
        b'+' => 1i64,
        b'-' => -1i64,
        _ => return None,
    };
    let body = s[1..].replace(':', "");
    let (h, m) = match body.len() {
        2 => (body.parse::<i64>().ok()?, 0),
        4 => (
            body[..2].parse::<i64>().ok()?,
            body[2..].parse::<i64>().ok()?,
        ),
        _ => return None,
    };
    if h > 23 || m > 59 {
        return None;
    }
    Some(sign * (h * 3600 + m * 60))
}

fn parse_time_of_day(s: &str) -> Option<(u32, u32, u32)> {
    let time_only = s.split('.').next()?;
    let mut it = time_only.split(':');
    let hh: u32 = it.next()?.parse().ok()?;
    let mm: u32 = it.next()?.parse().ok()?;
    let ss: u32 = it.next().unwrap_or("0").parse().ok()?;
    if it.next().is_some() || hh > 23 || mm > 59 || ss > 60 {
        return None;
    }
    Some((hh, mm, ss))
}

#[cfg(test)]
mod ban_match_tests {
    use super::*;

    fn entry(as_type: &str, who: &str, until: &str) -> BanEntry {
        BanEntry {
            as_type: as_type.to_string(),
            who: who.to_string(),
            by: "test".to_string(),
            reason: "test".to_string(),
            at: epoch_to_rfc3339(now_epoch_secs()),
            until: until.to_string(),
            tenant: broker_session::tenant::DEFAULT_TENANT_ID.to_string(),
        }
    }

    #[test]
    fn bans_stay_in_their_own_tenant() {
        let store = BanStore::new();
        store
            .insert(BanEntry {
                as_type: "clientid".to_string(),
                who: "shared-id".to_string(),
                by: "test".to_string(),
                reason: "test".to_string(),
                at: epoch_to_rfc3339(now_epoch_secs()),
                until: "infinity".to_string(),
                tenant: broker_session::tenant::DEFAULT_TENANT_ID.to_string(),
            })
            .expect("default ban inserts");
        assert!(store.is_banned_in_tenant(
            broker_session::tenant::DEFAULT_TENANT_ID,
            "shared-id",
            None,
            None
        ));
        assert!(!store.is_banned_in_tenant("tenant-b", "shared-id", None, None));
    }

    fn store_with(entries: Vec<BanEntry>) -> BanStore {
        let store = BanStore::new();
        for e in entries {
            store.insert(e).expect("fixture insert");
        }
        store
    }

    #[test]
    fn empty_store_bans_nobody() {
        let store = BanStore::new();
        assert!(!store.is_banned("any", Some("user"), Some("10.0.0.1")));
        assert!(!store.is_banned("any", None, None));
    }

    #[test]
    fn exact_kinds_match_by_value() {
        let store = store_with(vec![
            entry("clientid", "banned-id", "infinity"),
            entry("username", "banned-user", "infinity"),
            entry("peerhost", "192.0.2.7", "infinity"),
        ]);
        assert!(store.is_banned("banned-id", None, None));
        assert!(!store.is_banned("other-id", None, None));
        assert!(store.is_banned("other-id", Some("banned-user"), None));
        assert!(!store.is_banned("other-id", Some("other-user"), None));
        assert!(!store.is_banned("other-id", None, None));
        assert!(store.is_banned("other-id", None, Some("192.0.2.7")));
        assert!(!store.is_banned("other-id", None, Some("192.0.2.8")));
        assert!(!store.is_banned("other-id", None, None));
    }

    #[test]
    fn pattern_kinds_match() {
        let store = store_with(vec![
            entry("clientid_re", "^spam-", "infinity"),
            entry("username_re", "bot$", "infinity"),
            entry("peerhost_net", "10.9.0.0/16", "infinity"),
        ]);
        assert!(store.is_banned("spam-1", None, None));
        assert!(!store.is_banned("ham-1", None, None));
        assert!(store.is_banned("ham-1", Some("chatbot"), None));
        assert!(!store.is_banned("ham-1", Some("human"), None));
        assert!(!store.is_banned("ham-1", None, None));
        assert!(store.is_banned("ham-1", None, Some("10.9.4.22")));
        assert!(!store.is_banned("ham-1", None, Some("10.10.4.22")));
        assert!(!store.is_banned("ham-1", None, None));
    }

    #[test]
    fn invalid_patterns_and_bad_cidr_match_nobody() {
        let store = BanStore::new();
        assert_eq!(
            store.insert(entry("clientid_re", "([unclosed", "infinity")),
            Err(BanInsertError::InvalidPattern)
        );
        store
            .insert(entry("peerhost_net", "10.9.0.0/33", "infinity"))
            .expect("bad cidr insert");
        assert!(!store.is_banned("anything", Some("anyone"), Some("10.9.0.9")));
    }

    #[test]
    fn expired_entries_match_nobody() {
        let past = epoch_to_rfc3339(now_epoch_secs().saturating_sub(60));
        let store = store_with(vec![
            entry("clientid", "old-id", &past),
            entry("username", "old-user", &past),
            entry("peerhost", "192.0.2.9", &past),
        ]);
        assert!(!store.is_banned("old-id", Some("old-user"), Some("192.0.2.9")));
    }

    #[test]
    fn serves_after_lock_poison() {
        // A poisoned lock must not stop the store. Reads recover the lock.
        let store = store_with(vec![entry("clientid", "kept-id", "infinity")]);
        std::thread::scope(|s| {
            let h = s.spawn(|| {
                let _guard = store.inner.write().unwrap();
                panic!("poison the ban lock");
            });
            let _ = h.join();
        });
        assert!(store.is_banned("kept-id", None, None));
        assert!(!store.is_banned("other-id", None, None));
    }

    #[test]
    fn bans_persist_and_reload_across_restart() {
        let dir = std::env::temp_dir().join(format!(
            "indramqtt-ban-persist-{}-{}",
            std::process::id(),
            now_epoch_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");

        let past = epoch_to_rfc3339(now_epoch_secs().saturating_sub(60));
        let store1 = BanStore::new();
        store1.load_from_dir(&dir);
        store1
            .insert(entry("clientid", "keep-default", "infinity"))
            .expect("insert default ban");
        store1
            .insert(entry("clientid", "remove-me", "infinity"))
            .expect("insert removable ban");
        let mut tenant_entry = entry("username", "tenant-user", "infinity");
        tenant_entry.tenant = "tenant-a".to_string();
        store1.insert(tenant_entry).expect("insert tenant ban");
        store1
            .insert(entry("clientid_re", "^spam-", "infinity"))
            .expect("insert regex ban");
        store1
            .insert(entry("clientid", "expired-id", &past))
            .expect("insert expired ban");
        assert!(store1.remove("clientid", "remove-me"));

        let store2 = BanStore::new();
        store2.load_from_dir(&dir);
        assert!(store2.is_banned("keep-default", None, None));
        assert!(!store2.is_banned("remove-me", None, None));
        assert!(!store2.is_banned("expired-id", None, None));
        assert!(store2.is_banned("spam-99", None, None));
        assert!(!store2.is_banned("ham-1", None, None));
        assert!(store2.is_banned_in_tenant("tenant-a", "any", Some("tenant-user"), None));
        assert!(!store2.is_banned_in_tenant("tenant-b", "any", Some("tenant-user"), None));

        store2.clear();
        let store3 = BanStore::new();
        store3.load_from_dir(&dir);
        assert!(store3.list_live().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn brk1_clear_tenant_removes_and_persists_only_target_tenant() {
        let dir = std::env::temp_dir().join(format!(
            "indramqtt-brk1-ban-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = BanStore::new();
        store.load_from_dir(&dir);
        store
            .insert(BanEntry {
                as_type: "clientid".to_string(),
                who: "c1".to_string(),
                by: "test".to_string(),
                reason: "".to_string(),
                at: epoch_to_rfc3339(now_epoch_secs()),
                until: "infinity".to_string(),
                tenant: "tenant-a".to_string(),
            })
            .expect("insert tenant-a");
        store
            .insert(BanEntry {
                as_type: "clientid".to_string(),
                who: "c1".to_string(),
                by: "test".to_string(),
                reason: "".to_string(),
                at: epoch_to_rfc3339(now_epoch_secs()),
                until: "infinity".to_string(),
                tenant: "tenant-b".to_string(),
            })
            .expect("insert tenant-b");

        store.clear_tenant("tenant-a").expect("clear tenant-a");
        assert!(!store.is_banned_in_tenant("tenant-a", "c1", None, None));
        assert!(store.is_banned_in_tenant("tenant-b", "c1", None, None));

        let reloaded = BanStore::new();
        reloaded.load_from_dir(&dir);
        assert!(!reloaded.is_banned_in_tenant("tenant-a", "c1", None, None));
        assert!(reloaded.is_banned_in_tenant("tenant-b", "c1", None, None));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn failed_persist_rolls_back_remove_and_clear_tenant() {
        let dir = std::env::temp_dir().join(format!(
            "indra-ban-rollback-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = BanStore::new();
        store.load_from_dir(&dir);
        store
            .insert(BanEntry {
                as_type: "clientid".to_string(),
                who: "c-roll".to_string(),
                by: "test".to_string(),
                reason: "".to_string(),
                at: epoch_to_rfc3339(now_epoch_secs()),
                until: "infinity".to_string(),
                tenant: "tenant-a".to_string(),
            })
            .expect("insert");

        // Replace banned.json with a directory so atomic rename fails with an I/O error.
        let file_path = dir.join("banned.json");
        let _ = std::fs::remove_file(&file_path);
        std::fs::create_dir_all(&file_path).unwrap();

        assert!(store
            .remove_in_tenant_checked("tenant-a", "clientid", "c-roll")
            .is_err());
        assert!(store.is_banned_in_tenant("tenant-a", "c-roll", None, None));

        assert!(store.remove_checked("clientid", "c-roll").is_err());
        assert!(store.is_banned_in_tenant("tenant-a", "c-roll", None, None));

        assert!(store.clear_tenant("tenant-a").is_err());
        assert!(store.is_banned_in_tenant("tenant-a", "c-roll", None, None));

        // Restore writable path -> second remove succeeds and persists.
        std::fs::remove_dir_all(&file_path).unwrap();
        assert!(store
            .remove_in_tenant_checked("tenant-a", "clientid", "c-roll")
            .expect("second remove succeeds"));
        assert!(!store.is_banned_in_tenant("tenant-a", "c-roll", None, None));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_inserts_persist_all_entries() {
        let dir = std::env::temp_dir().join(format!(
            "indra-ban-order-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let store = std::sync::Arc::new(BanStore::new());
        store.load_from_dir(&dir);

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut handles = Vec::new();
        for idx in 0..2 {
            let s = std::sync::Arc::clone(&store);
            let b = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                b.wait();
                for n in 0..10 {
                    s.insert(BanEntry {
                        as_type: "clientid".to_string(),
                        who: format!("c-{idx}-{n}"),
                        by: "test".to_string(),
                        reason: "".to_string(),
                        at: epoch_to_rfc3339(now_epoch_secs()),
                        until: "infinity".to_string(),
                        tenant: "tenant-a".to_string(),
                    })
                    .expect("insert");
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let reloaded = BanStore::new();
        reloaded.load_from_dir(&dir);
        for idx in 0..2 {
            for n in 0..10 {
                assert!(
                    reloaded.is_banned_in_tenant("tenant-a", &format!("c-{idx}-{n}"), None, None),
                    "missing c-{idx}-{n} after reload"
                );
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
