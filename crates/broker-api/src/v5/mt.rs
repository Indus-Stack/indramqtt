//! Managed tenant namespaces for the v5 management API (TM-02).
//!
//! Holds the explicit namespace registry behind `POST /mt/ns/{ns}`.
//! The registry joins the tenant state that TM-01 and the MT wave own:
//! credential tables in `MemoryAuth`
//! (`crates/broker-auth/src/lib.rs`, per-tenant users and rules driven by
//! CONNECT and publish checks in `crates/broker-node/src/main.rs`),
//! sessions in `SessionManager`
//! (`crates/broker-session/src/lib.rs`, scoped by `(tenant, client id)`
//! at bind), and subscriptions in the router
//! (`crates/broker-router/src/lib.rs`, matched per tenant on publish).
//! This module adds no second tenancy scheme: a namespace id uses the
//! same shape as every other tenant id, and client reads use
//! `active_client_ids_in_tenant` so one tenant never sees another.
//!
//! Bounds (each stated here and enforced below):
//! - at most [`MAX_MANAGED_NAMESPACES`] namespaces;
//! - one namespace id holds at most [`MAX_NS_ID_LEN`] chars;
//! - list pages hold at most [`MT_LIST_MAX_LIMIT`] rows, default
//!   [`MT_LIST_DEFAULT_LIMIT`].
//!
//! Management-plane only. No publish path and no deliver path touches
//! this store.

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use broker_config::{ConfigRegistry, NamespaceEntry, NamespacesConf};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::errors::ApiError;
use crate::ApiState;

/// Upper bound for explicitly managed namespaces (TM-02).
/// Reason: one entry is one map header plus short strings, so 1024
/// entries bound the table near tens of KiB while covering installs far
/// past real deployments; writes past the cap fail closed.
pub const MAX_MANAGED_NAMESPACES: usize = 1024;

/// Longest accepted namespace id (TM-02).
/// Reason: mirrors the session tenant bound (128 chars), so the id
/// joins session keys and log lines with bounded key memory.
pub const MAX_NS_ID_LEN: usize = 128;

/// Default list page size (TM-02).
/// Reason: the console pages at 100 rows, so the default serves one
/// console page with one bounded response.
pub const MT_LIST_DEFAULT_LIMIT: usize = 100;

/// Upper bound for a list page size (TM-02).
/// Reason: 1000 rows bound one response near hundreds of KiB while
/// covering console scans; larger asks clamp instead of failing.
pub const MT_LIST_MAX_LIMIT: usize = 1000;

/// One managed namespace: its stored config plus creation time.
#[derive(Debug, Clone)]
pub struct ManagedNamespace {
    /// Namespace id.
    pub name: String,
    /// Stored namespace config (limiter and session blocks).
    pub config: serde_json::Value,
    /// Creation time as unix seconds.
    pub created_at: u64,
}

/// Explicit namespace registry for `POST /mt/ns/{ns}` (TM-02).
///
/// The default tenant always exists without an entry. Every other
/// tenant exists after the operator creates it here. Client and config
/// reads consult this registry for existence and read live broker state
/// (sessions, users, rules) for content, so the API never invents a
/// value.
pub struct NamespaceStore {
    inner: std::sync::RwLock<HashMap<String, ManagedNamespace>>,
    default_quota: std::sync::RwLock<Option<serde_json::Value>>,
    /// Kernel config registry that receives every change (`None` in unit
    /// tests and standalone state, which stay memory-only). The registry
    /// keeps the namespaces and their limits across a restart.
    registry: std::sync::RwLock<Option<Arc<ConfigRegistry>>>,
    /// Serialises a change together with its save, so two changes cannot
    /// interleave into a lost update on disk.
    save_lock: std::sync::Mutex<()>,
    /// Creation time of the store itself (unix seconds). Serves as the
    /// `created_at` of the default tenant, which has no entry.
    born_at: u64,
}

impl NamespaceStore {
    /// Empty registry: only the default tenant exists.
    pub fn new() -> Self {
        Self {
            inner: std::sync::RwLock::new(HashMap::new()),
            default_quota: std::sync::RwLock::new(None),
            registry: std::sync::RwLock::new(None),
            save_lock: std::sync::Mutex::new(()),
            born_at: unix_now_secs(),
        }
    }

    /// True when `name` exists (the default tenant always exists).
    pub fn contains(&self, name: &str) -> bool {
        if is_default_ns(name) {
            return true;
        }
        self.inner
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .contains_key(name)
    }

    /// Number of explicitly managed namespaces.
    pub fn len(&self) -> usize {
        self.inner
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .len()
    }

    /// True when no explicit namespace exists.
    pub fn is_empty(&self) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .is_empty()
    }

    /// Seed from the current snapshot of the registry and persist every
    /// later change through it. Boot path.
    pub fn from_registry(registry: &Arc<ConfigRegistry>) -> Self {
        let store = Self::new();
        store.seed_from_registry(registry);
        store
    }

    /// Attach the registry and replace the current contents with its
    /// snapshot, in place on the same instance. An entry whose stored
    /// config no longer parses is kept with an empty config.
    pub fn seed_from_registry(&self, registry: &Arc<ConfigRegistry>) {
        let snap = registry.snapshot().namespaces.clone();
        let entries = snap.namespaces;
        let default_quota = snap
            .default_quota
            .as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
            .filter(serde_json::Value::is_object);
        let mut next = HashMap::with_capacity(entries.len());
        for entry in entries {
            let config = serde_json::from_str::<serde_json::Value>(&entry.config_json)
                .ok()
                .filter(serde_json::Value::is_object)
                .unwrap_or_else(|| serde_json::json!({}));
            next.insert(
                entry.name.clone(),
                ManagedNamespace {
                    name: entry.name,
                    config,
                    created_at: entry.created_at,
                },
            );
        }
        *self
            .inner
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = next;
        *self
            .default_quota
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = default_quota;
        *self
            .registry
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(Arc::clone(registry));
    }

    /// Read the persisted default-tenant runtime quota JSON, if any.
    pub fn get_default_quota(&self) -> Option<serde_json::Value> {
        self.default_quota
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    /// Persist the default-tenant runtime quota JSON to `state.toml`.
    pub fn set_default_quota(&self, quota: Option<serde_json::Value>) -> Result<(), String> {
        let _guard = self
            .save_lock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let previous_dq = {
            let mut dq = self
                .default_quota
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            let prev = dq.clone();
            *dq = quota;
            prev
        };
        let inner = self
            .inner
            .read()
            .unwrap_or_else(|poison| poison.into_inner());
        if let Err(err) = self.persist(&inner) {
            *self
                .default_quota
                .write()
                .unwrap_or_else(|poison| poison.into_inner()) = previous_dq;
            return Err(err);
        }
        Ok(())
    }

    /// Applies one change under the save lock. The change runs on the
    /// table, then the table is committed and saved. When the commit or
    /// the save fails, the table and the registry return to the state
    /// before the change and the error is returned.
    fn change<T>(
        &self,
        apply: impl FnOnce(&mut HashMap<String, ManagedNamespace>) -> Result<T, String>,
    ) -> Result<T, String> {
        let _guard = self
            .save_lock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut inner = self
            .inner
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        let before = inner.clone();
        let out = apply(&mut inner)?;
        if let Err(message) = self.persist(&inner) {
            *inner = before;
            return Err(message);
        }
        Ok(out)
    }

    /// Commits the table to the registry and saves it. On a failure the
    /// previous root returns to the registry, so memory and disk agree.
    /// A failed rollback is logged and reported, never silent.
    fn persist(&self, table: &HashMap<String, ManagedNamespace>) -> Result<(), String> {
        let registry = self
            .registry
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        let Some(registry) = registry else {
            return Ok(());
        };
        let mut entries: Vec<NamespaceEntry> = table
            .values()
            .map(|namespace| NamespaceEntry {
                name: namespace.name.clone(),
                created_at: namespace.created_at,
                config_json: namespace.config.to_string(),
            })
            .collect();
        entries.sort_by(|left, right| left.name.cmp(&right.name));
        let previous = registry.snapshot().namespaces.clone();
        let default_quota = self
            .default_quota
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .as_ref()
            .map(serde_json::Value::to_string);
        let saved = registry
            .commit_namespaces(NamespacesConf {
                namespaces: entries,
                default_quota,
            })
            .and_then(|()| registry.save_state_only());
        if let Err(error) = saved {
            if let Err(rollback) = registry.commit_namespaces(previous) {
                tracing::warn!("mt persist: rollback failed: {rollback}");
                return Err(format!(
                    "cannot save namespaces: {error}; rollback failed: {rollback}"
                ));
            }
            return Err(format!("cannot save namespaces: {error}"));
        }
        Ok(())
    }

    /// Insert one namespace with an empty config.
    pub fn create(&self, name: &str) -> Result<(), String> {
        broker_config::validate_managed_namespace_name(name)?;
        self.change(|inner| {
            if inner.contains_key(name) {
                return Err(format!("namespace {name:?} already exists"));
            }
            if inner.len() >= MAX_MANAGED_NAMESPACES {
                return Err(format!(
                    "namespace table holds {} entries, at most {MAX_MANAGED_NAMESPACES}",
                    inner.len()
                ));
            }
            inner.insert(
                name.to_string(),
                ManagedNamespace {
                    name: name.to_string(),
                    config: serde_json::json!({}),
                    created_at: unix_now_secs(),
                },
            );
            Ok(())
        })
    }

    /// Insert or replace one namespace config (bulk upsert path).
    pub fn upsert_config(&self, name: &str, config: serde_json::Value) -> Result<(), String> {
        broker_config::validate_managed_namespace_name(name)?;
        validate_ns_config(&config)?;
        self.change(|inner| {
            if !inner.contains_key(name) && inner.len() >= MAX_MANAGED_NAMESPACES {
                return Err(format!(
                    "namespace table holds {} entries, at most {MAX_MANAGED_NAMESPACES}",
                    inner.len()
                ));
            }
            let created_at = inner
                .get(name)
                .map(|entry| entry.created_at)
                .unwrap_or_else(unix_now_secs);
            inner.insert(
                name.to_string(),
                ManagedNamespace {
                    name: name.to_string(),
                    config,
                    created_at,
                },
            );
            Ok(())
        })
    }

    /// Replace the config of one existing namespace.
    pub fn put_config(&self, name: &str, config: serde_json::Value) -> Result<(), String> {
        broker_config::validate_managed_namespace_name(name)?;
        validate_ns_config(&config)?;
        self.change(|inner| {
            let Some(entry) = inner.get_mut(name) else {
                return Err(format!("namespace {name:?} not found"));
            };
            entry.config = config;
            Ok(())
        })
    }

    /// Read one namespace (the default tenant reads with empty config).
    pub fn get(&self, name: &str) -> Option<ManagedNamespace> {
        if is_default_ns(name) {
            return Some(ManagedNamespace {
                name: name.to_string(),
                config: serde_json::json!({}),
                created_at: self.born_at,
            });
        }
        self.inner
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(name)
            .cloned()
    }

    /// Remove one namespace. The default tenant never leaves. Returns
    /// whether an entry existed. A failed save leaves the entry in place
    /// and returns the error.
    pub fn remove(&self, name: &str) -> Result<bool, String> {
        if is_default_ns(name) {
            return Ok(false);
        }
        self.change(|inner| Ok(inner.remove(name).is_some()))
    }

    /// Sorted names of explicitly managed namespaces.
    pub fn managed_sorted(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .inner
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .keys()
            .cloned()
            .collect();
        names.sort();
        names
    }

    /// Sorted names of every known namespace: the default tenant plus
    /// each managed namespace.
    /// TODO(parity): does the documented list also carry tenants that
    /// hold users but have no managed entry? The rulebook does not
    /// decide the union rule; the current choice lists the default plus
    /// managed entries only, so implicit credential tenants appear after
    /// the operator creates them here.
    pub fn all_sorted(&self) -> Vec<String> {
        let mut names = self.managed_sorted();
        if !names.iter().any(|name| is_default_ns(name)) {
            names.push(default_tenant_id().to_string());
        }
        names.sort();
        names
    }
}

impl Default for NamespaceStore {
    fn default() -> Self {
        Self::new()
    }
}

/// True when `name` selects the default tenant: empty (absent) or the
/// default literal. Empty rides as default so callers without a scope
/// land in the pre-tenancy path, never in another tenant's space.
fn is_default_ns(name: &str) -> bool {
    name.is_empty() || name == default_tenant_id()
}

/// The default tenant id. Lives here so this module needs no new
/// dependency for the literal.
pub fn default_tenant_id() -> &'static str {
    "default"
}

/// Current unix time in seconds. Falls back to zero when the clock
/// reads before the epoch (never on a running broker).
fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|span| span.as_secs())
        .unwrap_or(0)
}

/// Check one namespace id before it applies.
fn validate_ns_id(name: &str) -> Result<(), String> {
    broker_config::validate_managed_namespace_name(name)
}

/// Check one stored namespace config before it applies.
///
/// Accepts any JSON object. When it carries `limits`, that block must
/// hold integer bounds within the documented ranges. Enforcement of
/// those bounds lives in the kernel (TM-06); this route stores only.
pub(crate) fn parse_quota_object(
    qmap: &serde_json::Map<String, serde_json::Value>,
) -> Result<(broker_session::tenant_limits::TenantQuota, Option<u64>), String> {
    for qkey in qmap.keys() {
        if qkey != "max_connections"
            && qkey != "max_msg_rate"
            && qkey != "max_rules"
            && qkey != "max_connectors_per_tenant"
            && qkey != "max_actions_per_tenant"
            && qkey != "version"
        {
            return Err(format!("unknown field `quota.{qkey}`"));
        }
    }
    let max_c = match qmap.get("max_connections") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => Some(v.as_u64().ok_or_else(|| {
            "field `quota.max_connections` must be an integer or null".to_string()
        })?),
    };
    let max_r =
        match qmap.get("max_msg_rate") {
            None | Some(serde_json::Value::Null) => None,
            Some(v) => Some(v.as_u64().ok_or_else(|| {
                "field `quota.max_msg_rate` must be an integer or null".to_string()
            })?),
        };
    let version = match qmap.get("version") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => Some(
            v.as_u64()
                .ok_or_else(|| "field `quota.version` must be an integer or null".to_string())?,
        ),
    };
    let max_rules = match qmap.get("max_rules") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => {
            let n = v
                .as_u64()
                .ok_or_else(|| "field `quota.max_rules` must be an integer or null".to_string())?;
            let n = u32::try_from(n).map_err(|_| {
                format!(
                    "field `quota.max_rules` holds {n}, at most {}",
                    broker_session::tenant_limits::MAX_TENANT_QUOTA_RULES
                )
            })?;
            Some(n)
        }
    };
    let max_connectors_per_tenant = match qmap.get("max_connectors_per_tenant") {
        None | Some(serde_json::Value::Null) => {
            broker_session::tenant_limits::default_max_connectors_per_tenant()
        }
        Some(v) => {
            let n = v.as_u64().ok_or_else(|| {
                "field `quota.max_connectors_per_tenant` must be an integer or null".to_string()
            })?;
            u32::try_from(n).map_err(|_| {
                format!(
                    "field `quota.max_connectors_per_tenant` holds {n}, at most {}",
                    broker_session::tenant_limits::MAX_TENANT_QUOTA_CONNECTORS
                )
            })?
        }
    };
    let max_actions_per_tenant = match qmap.get("max_actions_per_tenant") {
        None | Some(serde_json::Value::Null) => {
            broker_session::tenant_limits::default_max_actions_per_tenant()
        }
        Some(v) => {
            let n = v.as_u64().ok_or_else(|| {
                "field `quota.max_actions_per_tenant` must be an integer or null".to_string()
            })?;
            u32::try_from(n).map_err(|_| {
                format!(
                    "field `quota.max_actions_per_tenant` holds {n}, at most {}",
                    broker_session::tenant_limits::MAX_TENANT_QUOTA_ACTIONS
                )
            })?
        }
    };
    let quota = broker_session::tenant_limits::TenantQuota {
        max_connections: max_c,
        max_msg_rate: max_r,
        max_rules,
        max_connectors_per_tenant,
        max_actions_per_tenant,
    };
    quota.validate()?;
    Ok((quota, version))
}

fn validate_ns_config(config: &serde_json::Value) -> Result<(), String> {
    let Some(map) = config.as_object() else {
        return Err("field `config` must be a JSON object".to_string());
    };
    for key in map.keys() {
        if key != "limits" && key != "quota" {
            return Err(format!(
                "unknown namespace config key `{key}`: only `limits` and `quota` are supported"
            ));
        }
    }
    if let Some(limits) = map.get("limits") {
        parse_ns_limits(limits)?;
    }
    if let Some(quota) = map.get("quota") {
        let Some(qmap) = quota.as_object() else {
            return Err("field `quota` must be a JSON object".to_string());
        };
        parse_quota_object(qmap)?;
    }
    Ok(())
}

/// Strip exported tenant resource arrays (`connectors`, `actions`, `rules`)
/// from a bulk-import namespace config document so `validate_ns_config`
/// still rejects every unknown config key while export/import round-trips.
fn strip_bulk_import_resources(config: &serde_json::Value) -> Result<serde_json::Value, String> {
    let Some(map) = config.as_object() else {
        return Err("field `config` must be a JSON object".to_string());
    };
    let mut cleaned = serde_json::Map::new();
    for (key, value) in map {
        if matches!(key.as_str(), "connectors" | "actions" | "rules") {
            if !value.is_array() {
                return Err(format!("field `{key}` must be a JSON array"));
            }
            continue;
        }
        cleaned.insert(key.clone(), value.clone());
    }
    Ok(serde_json::Value::Object(cleaned))
}

/// External credential backend keys refused in per-tenant configs.
/// Per-tenant external login is not in the MVP (CEO, 2026-10-18).
/// Reason: one shared list keeps every config write path refusing the
/// same keys before storing anything, so no path stores a refused key.
const EXTERNAL_LOGIN_KEYS: [&str; 7] = [
    "auth",
    "authentication",
    "ldap",
    "kerberos",
    "jwks",
    "dbauth",
    "webhook",
];

/// Name the first external backend key in `config`, if any.
/// Returns `None` for a config with no external backend key.
fn external_login_key(config: &serde_json::Value) -> Option<&'static str> {
    let obj = config.as_object()?;
    EXTERNAL_LOGIN_KEYS
        .into_iter()
        .find(|key| obj.contains_key(*key))
}

/// Refuse a config that carries an external backend key (MV-09a).
/// A non-default namespace must not carry an external credential
/// backend. The write is refused with 400 and stores nothing.
fn refuse_external_login_key(config: &serde_json::Value) -> Option<Response> {
    external_login_key(config).map(|key| {
        ApiError::BadRequest(format!(
            "per-tenant external login via {key:?} is not available in this broker"
        ))
        .into_response()
    })
}

/// One per-tenant limit override from a namespace config.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NsLimitOverride {
    /// Max live connections (None = use the default).
    pub max_connections: Option<u32>,
    /// Max sessions (None = use the default).
    pub max_sessions: Option<u32>,
    /// Max retained topics (None = use the default).
    pub max_retained: Option<u32>,
}

/// Read the `limits` block of one namespace config.
///
/// Missing block means no override. Present fields must be integers
/// in range; 0 opts into unlimited for that bound.
pub fn parse_ns_limits(limits: &serde_json::Value) -> Result<NsLimitOverride, String> {
    let Some(map) = limits.as_object() else {
        return Err("field `limits` must be a JSON object".to_string());
    };
    let get = |name: &str, max: u32| -> Result<Option<u32>, String> {
        let Some(raw) = map.get(name) else {
            return Ok(None);
        };
        let Some(num) = raw.as_u64() else {
            return Err(format!("field `limits.{name}` must be an integer"));
        };
        if num > u64::from(max) {
            return Err(format!("field `limits.{name}` holds {num}, at most {max}"));
        }
        Ok(Some(num as u32))
    };
    Ok(NsLimitOverride {
        max_connections: get("max_connections", 1_000_000)?,
        max_sessions: get("max_sessions", 100_000)?,
        max_retained: get("max_retained", 100_000)?,
    })
}

/// Override carried by one namespace config, if any.
pub fn ns_limit_override(config: &serde_json::Value) -> Result<NsLimitOverride, String> {
    match config.get("limits") {
        None => Ok(NsLimitOverride::default()),
        Some(limits) => parse_ns_limits(limits),
    }
}

/// 404 shape for an unknown namespace.
fn ns_not_found(name: &str) -> Response {
    ApiError::NotFound(format!("namespace {name:?} not found")).into_response()
}

/// Keyset page over sorted names with `last_ns`/`first_ns`/`limit`.
/// Reason: the documented cursor paging keeps pages stable while the
/// table changes; `limit` bounds one response.
#[derive(Debug, Deserialize, Default)]
pub struct NsListQuery {
    #[serde(default)]
    pub last_ns: Option<String>,
    #[serde(default)]
    pub first_ns: Option<String>,
    #[serde(default)]
    pub limit: Option<String>,
}

/// Keyset page over sorted client ids with `last_clientid` etc.
#[derive(Debug, Deserialize, Default)]
pub struct ClientListQuery {
    #[serde(default)]
    pub last_clientid: Option<String>,
    #[serde(default)]
    pub first_clientid: Option<String>,
    #[serde(default)]
    pub limit: Option<String>,
}

fn parse_limit(raw: Option<&str>) -> Result<usize, Box<Response>> {
    let Some(text) = raw else {
        return Ok(MT_LIST_DEFAULT_LIMIT);
    };
    let value: i64 = text.trim().parse().map_err(|_| {
        Box::new(
            ApiError::BadRequest("field `limit` must be an integer".to_string()).into_response(),
        )
    })?;
    if value < 1 {
        return Err(Box::new(
            ApiError::BadRequest("field `limit` must be at least 1".to_string()).into_response(),
        ));
    }
    Ok((value as usize).min(MT_LIST_MAX_LIMIT))
}

fn page_names(
    sorted: &[String],
    last_ns: Option<&str>,
    first_ns: Option<&str>,
) -> Result<Vec<String>, Box<Response>> {
    let last = last_ns.unwrap_or("");
    let first = first_ns.unwrap_or("");
    if !last.is_empty() && !first.is_empty() {
        return Err(Box::new(
            ApiError::BadRequest(
                "cursor `last_ns` and cursor `first_ns` are mutually exclusive".to_string(),
            )
            .into_response(),
        ));
    }
    let mut out = Vec::new();
    for name in sorted {
        if !first.is_empty() {
            if name.as_str() < first {
                continue;
            }
        } else if !last.is_empty() && name.as_str() <= last {
            continue;
        }
        out.push(name.clone());
    }
    Ok(out)
}

fn page_clients(
    sorted: &[String],
    last: Option<&str>,
    first: Option<&str>,
) -> Result<Vec<String>, Box<Response>> {
    let last = last.unwrap_or("");
    let first = first.unwrap_or("");
    if !last.is_empty() && !first.is_empty() {
        return Err(Box::new(
            ApiError::BadRequest(
                "cursor `last_clientid` and cursor `first_clientid` are mutually exclusive"
                    .to_string(),
            )
            .into_response(),
        ));
    }
    let mut out = Vec::new();
    for id in sorted {
        if !first.is_empty() {
            if id.as_str() < first {
                continue;
            }
        } else if !last.is_empty() && id.as_str() <= last {
            continue;
        }
        out.push(id.clone());
    }
    Ok(out)
}

/// Render the `Link: <...>; rel="next"` header for one more page.
fn next_link(
    base: &str,
    cursor_name: &str,
    last_item: &str,
    limit: usize,
    headers: &mut HeaderMap,
) {
    let value = format!("<{base}?{cursor_name}={last_item}&limit={limit}>; rel=\"next\"");
    if let Ok(header) = value.parse() {
        headers.insert("link", header);
    }
}

/// `POST /mt/ns/{ns}`: create one managed namespace (TM-02).
///
/// Answers 204 with no body. A duplicate answers 409 with code
/// `CONFLICT`. A reserved or malformed id answers 400 with code
/// `BAD_REQUEST`. A full table answers 400 with code `BAD_REQUEST`.
/// Management-plane only; publish and deliver never touch this store.
pub async fn create_ns(State(state): State<ApiState>, Path(ns): Path<String>) -> Response {
    match state.namespaces.create(&ns) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(message) => {
            if message.contains("already exists") {
                (
                    StatusCode::CONFLICT,
                    Json(serde_json::json!({ "code": "CONFLICT", "message": message })),
                )
                    .into_response()
            } else {
                ApiError::BadRequest(message).into_response()
            }
        }
    }
}

/// `DELETE /mt/ns/{ns}`: delete one managed namespace (TM-02).
///
/// Answers 204 with no body, even for an unknown id (idempotent
/// delete). Kicks each connected client of the tenant first, then drops
/// the managed entry plus the tenant credential and rule rows, the retained
/// messages and the retained cap, so a
/// deleted tenant denies (closed, counted, logged) instead of serving
/// stale users. A registry save failure after the in-memory drop answers
/// 500 with code `INTERNAL_ERROR` (the loss must never be silent). The
/// default tenant never leaves. Management-plane only; publish and
/// deliver never touch this store.
pub async fn delete_ns(State(state): State<ApiState>, Path(ns): Path<String>) -> Response {
    if is_default_ns(&ns) {
        return ApiError::BadRequest("the default namespace cannot be deleted".to_string())
            .into_response();
    }
    if validate_ns_id(&ns).is_err() {
        return ApiError::BadRequest(format!("field `ns` {ns:?} is not valid")).into_response();
    }
    if let Err(message) = delete_one_tenant(&state, &ns).await {
        return ApiError::InternalError(message).into_response();
    }
    StatusCode::NO_CONTENT.into_response()
}

struct TenantBlockGuard<'a> {
    sessions: &'a broker_session::SessionManager,
    tenant: &'a str,
}

impl<'a> TenantBlockGuard<'a> {
    fn new(sessions: &'a broker_session::SessionManager, tenant: &'a str) -> Self {
        sessions.block_tenant(tenant);
        Self { sessions, tenant }
    }
}

impl Drop for TenantBlockGuard<'_> {
    fn drop(&mut self) {
        self.sessions.unblock_tenant(self.tenant);
    }
}

/// Delete one tenant in strict order:
/// 1. Block new connections and remove tenant credentials.
/// 2. Disconnect all connected clients (clearing any armed wills).
/// 3. Remove delayed wills, delayed messages, all sessions (in-memory and
///    on-disk) and their router subscriptions, then purge all remaining
///    tenant stores.
async fn delete_one_tenant(state: &ApiState, tenant: &str) -> Result<(), String> {
    let _block_guard = TenantBlockGuard::new(&state.sessions, tenant);
    remove_tenant_credentials(state, tenant)?;
    kick_all_in_tenant(state, tenant);
    purge_tenant(state, tenant).await
}

/// Applies the stored retained cap of every managed namespace to the
/// retained store. The kernel calls it once at boot after the registry
/// seeded the namespaces, because the store keeps caps in memory only.
pub fn apply_stored_retained_caps(
    namespaces: &NamespaceStore,
    retained: &dyn broker_storage::RetainedStore,
) {
    for name in namespaces.managed_sorted() {
        let Some(entry) = namespaces.get(&name) else {
            continue;
        };
        if let Ok(limits) = ns_limit_override(&entry.config) {
            if let Some(cap) = limits.max_retained {
                retained.set_retained_per_tenant_cap(&name, cap as usize);
            }
        }
    }
}

/// Removes a deleted tenant from every store that holds data of it: the
/// managed entry (and with it the stored limits), the retained messages
/// and the retained cap. A later tenant with the same name starts empty.
/// The entry goes last, so a failed step can be repeated with the same
/// delete call.
async fn purge_tenant(state: &ApiState, tenant: &str) -> Result<(), String> {
    let sink_guard = state.action_sink_locks.lock_tenant(tenant).await;
    state.engine.clear_tenant_analytic_states(tenant);
    for rule in state.engine.list_rules() {
        if rule.tenant == tenant {
            state.engine.remove_rule(&rule.id).map_err(|error| {
                format!(
                    "cannot drop rule {:?} of tenant {tenant:?}: {error}",
                    rule.id
                )
            })?;
        }
    }
    let mut actions_changed = false;
    for action in state.actions.snapshot() {
        if action.tenant == tenant {
            let key = broker_config::v5_action_sink_key(&action.id);
            let previous = state.engine.connectors().get(&key);
            state.engine.connectors().unregister(&key);
            if let Some(old) = previous {
                old.shutdown_outage_buffer(true).await;
            }
            state
                .actions
                .set_wiring(&action.id, super::actions::ActionWiring::None);
            if state.actions.remove(&action.id) {
                actions_changed = true;
            }
        }
    }
    super::action_sinks::outage_buffer::purge_tenant_cache(&state.connectors.data_dir(), tenant);
    if actions_changed {
        state
            .actions
            .persist()
            .map_err(|error| format!("cannot persist actions for tenant {tenant:?}: {error}"))?;
    }
    let mut connectors_changed = false;
    for conn in state.connectors.snapshot() {
        let id = super::connectors::connector_id_of(&conn);
        if !id.is_empty() && state.connectors.tenant_of(id) == tenant {
            state.engine.connectors().unregister(id);
            if state.connectors.remove(id) {
                connectors_changed = true;
            }
        }
    }
    if connectors_changed {
        state
            .connectors
            .persist()
            .map_err(|error| format!("cannot persist connectors for tenant {tenant:?}: {error}"))?;
    }
    broker_rules::tenant_kv::clear_tenant(tenant);
    state
        .bans
        .clear_tenant(tenant)
        .map_err(|error| format!("cannot drop bans of tenant {tenant:?}: {error}"))?;
    if let Some(cancel) = state.will_delay_cancel_tenant.as_ref() {
        cancel(tenant);
    }
    let delayed_tenant_gate = state.delayed_dispatch_fence.tenant_gate(tenant);
    let _delayed_dispatch_guard = delayed_tenant_gate.write().await;
    state
        .delayed
        .remove_by_tenant_durable(tenant)
        .map_err(|error| format!("cannot purge delayed messages for tenant {tenant:?}: {error}"))?;
    {
        let _claim_guard = state.delayed_dispatch_fence.lock_claim();
        state.sessions.bump_tenant_delete_epoch(tenant);
    }
    let removed_sessions = {
        let _reconnect_gate = state.reconnect_gate.lock().await;
        state.sessions.remove_all_in_tenant(tenant)
    };
    for (client_id, filters) in removed_sessions {
        for filter in filters {
            state
                .router
                .unsubscribe_in_tenant(&filter, &client_id, tenant);
        }
    }
    state
        .retained
        .clear_tenant(tenant)
        .await
        .map_err(|error| format!("cannot drop retained messages of tenant {tenant:?}: {error}"))?;
    {
        let _quota_tx = state
            .quota_tx_lock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.tenant_quotas.remove(tenant);
        state.metrics.remove_tenant_counters(tenant);
        state.namespaces.remove(tenant)?;
    }
    drop(_delayed_dispatch_guard);
    drop(delayed_tenant_gate);
    state.delayed_dispatch_fence.prune_tenant_gate(tenant);
    drop(sink_guard);
    state.action_sink_locks.prune_tenant(tenant);
    Ok(())
}

/// Kick each connected client of one tenant.
fn kick_all_in_tenant(state: &ApiState, tenant: &str) {
    for client_id in state.sessions.active_client_ids_in_tenant(tenant) {
        let Some(session) = state.sessions.get_in_tenant(tenant, &client_id) else {
            continue;
        };
        let _ = session.take_last_will();
        let conn_id = *session.conn_id.read();
        let Some(conn_id) = conn_id else {
            continue;
        };
        if let Ok(frame) = brokerlink::BrokerFrame::new(
            brokerlink::OpCode::ConnClose,
            conn_id,
            0,
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        ) {
            state.conns.route(conn_id, frame.clone());
            if state.edge_tx.send(frame).is_err() {
                tracing::warn!(
                    client_id = %client_id,
                    conn_id,
                    "mt kick: edge gone, ConnClose dropped"
                );
            }
        }
        state.conns.unregister(conn_id);
        let swept = state
            .sessions
            .unbind_connection_in_tenant(tenant, &client_id, conn_id);
        for filter in swept {
            state
                .router
                .unsubscribe_in_tenant(&filter, &client_id, tenant);
        }
    }
}

/// Drop the credential and rule rows of one tenant.
fn remove_tenant_credentials(state: &ApiState, tenant: &str) -> Result<(), String> {
    for username in state.auth.usernames_in_tenant(tenant) {
        if let Err(error) = state.auth.remove_user_in_tenant(tenant, &username) {
            tracing::warn!(
                tenant = %tenant,
                username = %username,
                "mt delete: cannot drop user: {error}"
            );
            return Err(format!("cannot drop tenant {tenant:?} users: {error}"));
        }
    }
    if let Err(error) = state.auth.clear_rules_in_tenant(tenant) {
        tracing::warn!(tenant = %tenant, "mt delete: cannot drop rules: {error}");
        return Err(format!("cannot drop tenant {tenant:?} rules: {error}"));
    }
    Ok(())
}

/// `GET /mt/ns_list`: list every known namespace (TM-02).
///
/// Reads the default tenant plus each managed namespace, sorted.
/// Answers 200 with a JSON array of ids. Pages with `last_ns`,
/// `first_ns` and `limit`; a further page carries the documented
/// `Link` header. Management-plane only.
pub async fn list_ns(State(state): State<ApiState>, Query(query): Query<NsListQuery>) -> Response {
    let limit = match parse_limit(query.limit.as_deref()) {
        Ok(limit) => limit,
        Err(response) => return *response,
    };
    let sorted = state.namespaces.all_sorted();
    let window = match page_names(&sorted, query.last_ns.as_deref(), query.first_ns.as_deref()) {
        Ok(window) => window,
        Err(response) => return *response,
    };
    let has_next = window.len() > limit;
    let items: Vec<String> = window.into_iter().take(limit).collect();
    let mut headers = HeaderMap::new();
    if has_next {
        if let Some(last) = items.last() {
            next_link("/api/v1/mt/ns_list", "last_ns", last, limit, &mut headers);
        }
    }
    (StatusCode::OK, headers, Json(items)).into_response()
}

/// `GET /mt/managed_ns_list`: list managed namespaces (TM-02).
///
/// Same paging as [`list_ns`] but without the default tenant.
/// Answers 200 with a JSON array of ids. Management-plane only.
pub async fn list_managed_ns(
    State(state): State<ApiState>,
    Query(query): Query<NsListQuery>,
) -> Response {
    let limit = match parse_limit(query.limit.as_deref()) {
        Ok(limit) => limit,
        Err(response) => return *response,
    };
    let sorted = state.namespaces.managed_sorted();
    let window = match page_names(&sorted, query.last_ns.as_deref(), query.first_ns.as_deref()) {
        Ok(window) => window,
        Err(response) => return *response,
    };
    let has_next = window.len() > limit;
    let items: Vec<String> = window.into_iter().take(limit).collect();
    let mut headers = HeaderMap::new();
    if has_next {
        if let Some(last) = items.last() {
            next_link(
                "/api/v1/mt/managed_ns_list",
                "last_ns",
                last,
                limit,
                &mut headers,
            );
        }
    }
    (StatusCode::OK, headers, Json(items)).into_response()
}

/// `GET /mt/ns_list_details`: list namespaces with details (TM-02).
///
/// Each row carries `name` and `created_at` (unix seconds, the true
/// creation time of a managed entry, the store start for the default
/// tenant). Same paging as [`list_ns`]. Management-plane only.
pub async fn list_ns_details(
    State(state): State<ApiState>,
    Query(query): Query<NsListQuery>,
) -> Response {
    let limit = match parse_limit(query.limit.as_deref()) {
        Ok(limit) => limit,
        Err(response) => return *response,
    };
    let sorted = state.namespaces.all_sorted();
    let window = match page_names(&sorted, query.last_ns.as_deref(), query.first_ns.as_deref()) {
        Ok(window) => window,
        Err(response) => return *response,
    };
    let has_next = window.len() > limit;
    let items: Vec<serde_json::Value> = window
        .into_iter()
        .take(limit)
        .filter_map(|name| {
            state.namespaces.get(&name).map(
                |entry| serde_json::json!({ "name": entry.name, "created_at": entry.created_at }),
            )
        })
        .collect();
    let mut headers = HeaderMap::new();
    if has_next {
        if let Some(last) = items.last() {
            if let Some(name) = last.get("name").and_then(|v| v.as_str()) {
                let owned = name.to_string();
                next_link(
                    "/api/v1/mt/ns_list_details",
                    "last_ns",
                    &owned,
                    limit,
                    &mut headers,
                );
            }
        }
    }
    (StatusCode::OK, headers, Json(items)).into_response()
}

/// `GET /mt/managed_ns_list_details`: managed namespaces plus config.
///
/// Each row carries `name`, `config` (exactly what the operator stored,
/// `{}` when never set) and `created_at`. Same paging as [`list_ns`].
/// Management-plane only.
pub async fn list_managed_ns_details(
    State(state): State<ApiState>,
    Query(query): Query<NsListQuery>,
) -> Response {
    let limit = match parse_limit(query.limit.as_deref()) {
        Ok(limit) => limit,
        Err(response) => return *response,
    };
    let sorted = state.namespaces.managed_sorted();
    let window = match page_names(&sorted, query.last_ns.as_deref(), query.first_ns.as_deref()) {
        Ok(window) => window,
        Err(response) => return *response,
    };
    let has_next = window.len() > limit;
    let items: Vec<serde_json::Value> = window
        .into_iter()
        .take(limit)
        .filter_map(|name| {
            state.namespaces.get(&name).map(|entry| {
                serde_json::json!({
                    "name": entry.name,
                    "config": entry.config,
                    "created_at": entry.created_at,
                })
            })
        })
        .collect();
    let mut headers = HeaderMap::new();
    if has_next {
        if let Some(last) = items.last() {
            if let Some(name) = last.get("name").and_then(|v| v.as_str()) {
                let owned = name.to_string();
                next_link(
                    "/api/v1/mt/managed_ns_list_details",
                    "last_ns",
                    &owned,
                    limit,
                    &mut headers,
                );
            }
        }
    }
    (StatusCode::OK, headers, Json(items)).into_response()
}

/// `GET /mt/ns/{ns}/client_count`: count connected clients (TM-02).
///
/// Counts the live sessions of the owning tenant only. Unknown
/// namespaces answer 404 with code `NOT_FOUND`. Management-plane only.
pub async fn ns_client_count(State(state): State<ApiState>, Path(ns): Path<String>) -> Response {
    if !state.namespaces.contains(&ns) {
        return ns_not_found(&ns);
    }
    let count = state.sessions.active_client_ids_in_tenant(&ns).len();
    (StatusCode::OK, Json(serde_json::json!({ "count": count }))).into_response()
}

/// `GET /mt/ns/{ns}/client_list`: list connected client ids (TM-02).
///
/// Reads only the owning tenant's live sessions. Unknown namespaces
/// answer 404 with code `NOT_FOUND`. Pages with `last_clientid`,
/// `first_clientid` and `limit` plus the documented `Link` header.
/// Management-plane only.
pub async fn ns_client_list(
    State(state): State<ApiState>,
    Path(ns): Path<String>,
    Query(query): Query<ClientListQuery>,
) -> Response {
    if !state.namespaces.contains(&ns) {
        return ns_not_found(&ns);
    }
    let limit = match parse_limit(query.limit.as_deref()) {
        Ok(limit) => limit,
        Err(response) => return *response,
    };
    let mut sorted = state.sessions.active_client_ids_in_tenant(&ns);
    sorted.sort();
    let window = match page_clients(
        &sorted,
        query.last_clientid.as_deref(),
        query.first_clientid.as_deref(),
    ) {
        Ok(window) => window,
        Err(response) => return *response,
    };
    let has_next = window.len() > limit;
    let items: Vec<String> = window.into_iter().take(limit).collect();
    let mut headers = HeaderMap::new();
    if has_next {
        if let Some(last) = items.last() {
            let base = format!("/api/v1/mt/ns/{ns}/client_list");
            next_link(&base, "last_clientid", last, limit, &mut headers);
        }
    }
    (StatusCode::OK, headers, Json(items)).into_response()
}

/// `GET /mt/ns/{ns}/config`: read one namespace config (TM-02).
///
/// Answers the exact stored object (`{}` when never set). Unknown
/// namespaces answer 404 with code `NOT_FOUND`. A `limits` block sets
/// the per-tenant bounds the kernel enforces on the next CONNECT and
/// the next retained write. The read reports what the operator stored.
/// Management-plane only.
pub async fn get_ns_config(State(state): State<ApiState>, Path(ns): Path<String>) -> Response {
    if !state.namespaces.contains(&ns) {
        return ns_not_found(&ns);
    }
    let Some(entry) = state.namespaces.get(&ns) else {
        return ns_not_found(&ns);
    };
    (StatusCode::OK, Json(entry.config)).into_response()
}

/// `PUT /mt/ns/{ns}/config`: replace one namespace config (TM-02).
///
/// The body must be a JSON object; anything else answers 400 with code
/// `BAD_REQUEST` and applies nothing. Unknown namespaces answer 404
/// and create nothing. The write stores the object and answers it back.
/// A `limits` block also sets the retained cap for that tenant, so the
/// next retained write enforces it. Connect and session bounds apply
/// on the next CONNECT through the kernel. Management-plane only.
pub async fn put_ns_config(
    State(state): State<ApiState>,
    Path(ns): Path<String>,
    body: bytes::Bytes,
) -> Response {
    if !state.namespaces.contains(&ns) {
        return ns_not_found(&ns);
    }
    if is_default_ns(&ns) {
        return ApiError::BadRequest("the default namespace config is not managed".to_string())
            .into_response();
    }
    if let Err(message) = broker_config::validate_managed_namespace_name(&ns) {
        return ApiError::BadRequest(message).into_response();
    }
    let config: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(config) => config,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid config body: {error}")).into_response();
        }
    };
    // Per-tenant external login is not in the MVP (CEO, 2026-10-18).
    // A non-default namespace must not carry an external credential
    // backend. The write is refused with 400 and stores nothing; the
    // runtime stays fail-closed for that tenant (its external verdicts
    // deny inside each authenticator).
    if let Some(refusal) = refuse_external_login_key(&config) {
        return refusal;
    }
    if let Err(message) = validate_ns_config(&config) {
        return ApiError::BadRequest(message).into_response();
    }
    let saved = match super::tenants::apply_ns_config_tx(&state, &ns, config) {
        Ok(saved) => saved,
        Err(resp) => return *resp,
    };
    apply_ns_retained_cap(&state, &ns, &saved);
    (StatusCode::OK, Json(saved)).into_response()
}

/// `POST /mt/ns/{ns}/kick_all_clients`: kick each client (TM-02).
///
/// Kicks every connected client of the owning tenant only, then answers
/// 202 with no body. Unknown namespaces answer 404 with code
/// `NOT_FOUND`.
/// TODO(parity): does the documented 409 (a kick already underway)
/// ever fire here? The rulebook does not decide the async kick state;
/// the current choice kicks synchronously and never answers 409.
pub async fn kick_ns_clients(State(state): State<ApiState>, Path(ns): Path<String>) -> Response {
    if !state.namespaces.contains(&ns) {
        return ns_not_found(&ns);
    }
    kick_all_in_tenant(&state, &ns);
    StatusCode::ACCEPTED.into_response()
}

/// `GET /mt/ns/{ns}/metrics`: read one namespace meter set (TM-02).
///
/// Returns live per-tenant byte and message counters tracked on the MQTT
/// ingress and egress paths. Unknown namespaces answer 404 with code
/// `NOT_FOUND`. Management-plane only.
pub async fn ns_metrics(State(state): State<ApiState>, Path(ns): Path<String>) -> Response {
    if !state.namespaces.contains(&ns) {
        return ns_not_found(&ns);
    }
    let bytes_rx = state.metrics.tenant_bytes_received(&ns);
    let bytes_tx = state.metrics.tenant_bytes_sent(&ns);
    let msgs_rx = state.metrics.tenant_messages_received(&ns);
    let msgs_tx = state.metrics.tenant_messages_sent(&ns);
    let metrics = serde_json::json!({
        "bytes.received": bytes_rx,
        "bytes.sent": bytes_tx,
        "messages.received": msgs_rx,
        "messages.sent": msgs_tx,
    });
    (
        StatusCode::OK,
        Json(serde_json::json!({ "metrics": metrics })),
    )
        .into_response()
}

/// Sets the live retained cap from one namespace config, when the
/// config carries limits. Runs after every config write, so the next
/// retained write enforces the stored bound without a restart.
fn apply_ns_retained_cap(state: &ApiState, ns: &str, config: &serde_json::Value) {
    if let Ok(override_) = ns_limit_override(config) {
        if let Some(cap) = override_.max_retained {
            state.retained.set_retained_per_tenant_cap(ns, cap as usize);
        }
    }
}

/// Body of `DELETE /mt/bulk_delete_ns`: `{"nss": [...]}`.
#[derive(Debug, Deserialize)]
struct BulkDeleteBody {
    #[serde(default)]
    nss: Option<Vec<String>>,
}

/// `DELETE /mt/bulk_delete_ns`: delete many namespaces (TM-02).
///
/// Deletes every named namespace (kicking its clients and dropping its
/// credential rows first) and answers 204. Unknown names are skipped
/// (idempotent delete). A registry save failure after an in-memory drop
/// answers 500 with code `INTERNAL_ERROR`. A malformed body answers 400
/// with code `BAD_REQUEST`. Management-plane only.
pub async fn bulk_delete_ns(State(state): State<ApiState>, body: bytes::Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid bulk delete body: {error}"))
                .into_response();
        }
    };
    let parsed: BulkDeleteBody = match serde_json::from_value(value) {
        Ok(parsed) => parsed,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid bulk delete body: {error}"))
                .into_response();
        }
    };
    let Some(nss) = parsed.nss else {
        return ApiError::BadRequest("field `nss` is required".to_string()).into_response();
    };
    for ns in &nss {
        if is_default_ns(ns) || validate_ns_id(ns).is_err() {
            continue;
        }
        if let Err(message) = delete_one_tenant(&state, ns).await {
            return ApiError::InternalError(message).into_response();
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Body of `POST /mt/bulk_export_ns_configs`: `{"namespaces": [...]}`.
#[derive(Debug, Deserialize)]
struct BulkExportBody {
    #[serde(default)]
    namespaces: Option<Vec<String>>,
}

/// `POST /mt/bulk_export_ns_configs`: export stored configs (TM-02).
///
/// Answers 200 with `{ns: config}` for every known namespace.
/// Unknown names are left out (never invented). A missing `namespaces`
/// field answers 400 with code `BAD_REQUEST`. Management-plane only.
pub async fn bulk_export_ns_configs(State(state): State<ApiState>, body: bytes::Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid export body: {error}")).into_response();
        }
    };
    let parsed: BulkExportBody = match serde_json::from_value(value) {
        Ok(parsed) => parsed,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid export body: {error}")).into_response();
        }
    };
    let Some(namespaces) = parsed.namespaces else {
        return ApiError::BadRequest("field `namespaces` is required".to_string()).into_response();
    };
    let mut out = serde_json::Map::new();
    for ns in &namespaces {
        if state.namespaces.contains(ns) {
            if let Some(entry) = state.namespaces.get(ns) {
                let mut ns_doc = match entry.config {
                    serde_json::Value::Object(map) => map,
                    _ => serde_json::Map::new(),
                };
                let all_connectors = state.connectors.snapshot();
                let conn_health_map = super::rules::build_connector_action_health_map(
                    &all_connectors,
                    &state.connectors,
                    &state.actions,
                    &state.engine,
                );
                let connectors: Vec<serde_json::Value> = all_connectors
                    .iter()
                    .filter(|c| {
                        state
                            .connectors
                            .tenant_of(super::connectors::connector_id_of(c))
                            == *ns
                    })
                    .map(|c| {
                        let canonical =
                            broker_config::canonical_rule_tenant(ns.as_str()).to_string();
                        let bare = super::rules::connector_bare_name(c);
                        let inherited = conn_health_map.get(&(canonical, bare)).cloned();
                        super::rules::redact_connector_doc(
                            &super::rules::connector_live_view_from_health(
                                c,
                                &state.engine,
                                inherited,
                            ),
                        )
                    })
                    .collect();
                let actions: Vec<serde_json::Value> = state
                    .actions
                    .snapshot()
                    .iter()
                    .filter(|a| a.tenant == *ns)
                    .map(|a| {
                        let wiring = state.actions.wiring_of(&a.id);
                        a.to_json_with_health(&wiring, None)
                    })
                    .collect();
                let rules: Vec<serde_json::Value> = state
                    .engine
                    .list_rules()
                    .iter()
                    .filter(|r| r.tenant == *ns)
                    .map(super::rules::rule_to_v5)
                    .collect();
                if !connectors.is_empty() {
                    ns_doc.insert(
                        "connectors".to_string(),
                        serde_json::Value::Array(connectors),
                    );
                }
                if !actions.is_empty() {
                    ns_doc.insert("actions".to_string(), serde_json::Value::Array(actions));
                }
                if !rules.is_empty() {
                    ns_doc.insert("rules".to_string(), serde_json::Value::Array(rules));
                }
                out.insert(ns.clone(), serde_json::Value::Object(ns_doc));
            }
        }
    }
    (StatusCode::OK, Json(serde_json::Value::Object(out))).into_response()
}

/// One entry of `POST /mt/bulk_import_configs`: `{"ns", "config"}`.
#[derive(Debug, Deserialize)]
struct BulkConfigEntry {
    ns: String,
    config: serde_json::Value,
}

/// `POST /mt/bulk_import_configs`: upsert many configs (TM-02).
///
/// Validates every entry before anything applies; one bad entry
/// answers 400 with code `BAD_REQUEST` and applies nothing. Unknown
/// namespaces are created by the upsert. Answers 204 on success.
/// Management-plane only.
type QuotaSnapshot = Option<(broker_session::tenant_limits::TenantQuota, Option<u64>)>;

struct PreparedBulkEntry {
    ns: String,
    config: serde_json::Value,
    quota: QuotaSnapshot,
}

/// Pre-validate namespace capacity and quota bounds/versions/capacity for a
/// bulk batch while holding `state.quota_tx_lock`. Preserves existing policy
/// version fences in each entry's `config.quota.version` when omitted.
fn prepare_bulk_entries_locked(
    state: &ApiState,
    entries: Vec<(String, serde_json::Value)>,
) -> Result<Vec<PreparedBulkEntry>, Box<Response>> {
    let mut fresh_namespaces = std::collections::HashSet::new();
    for (ns, _) in &entries {
        if !state.namespaces.contains(ns) {
            fresh_namespaces.insert(ns.clone());
        }
    }
    if state.namespaces.len() + fresh_namespaces.len() > MAX_MANAGED_NAMESPACES {
        return Err(Box::new(
            ApiError::BadRequest(format!(
                "namespace table holds {} entries, at most {MAX_MANAGED_NAMESPACES}",
                state.namespaces.len()
            ))
            .into_response(),
        ));
    }

    let mut staged_quotas: HashMap<String, QuotaSnapshot> = HashMap::new();
    let mut projected_quota_entries = state.tenant_quotas.len() as isize;
    let mut prepared = Vec::with_capacity(entries.len());

    for (ns, mut config) in entries {
        let parsed_quota = match config.get("quota") {
            Some(serde_json::Value::Object(qmap)) => match parse_quota_object(qmap) {
                Ok(parsed) => Some(parsed),
                Err(message) => {
                    return Err(Box::new(ApiError::BadRequest(message).into_response()))
                }
            },
            Some(_) => {
                return Err(Box::new(
                    ApiError::BadRequest("field `quota` must be a JSON object".to_string())
                        .into_response(),
                ));
            }
            None => None,
        };
        let prior = if let Some(staged) = staged_quotas.get(&ns) {
            *staged
        } else {
            state.tenant_quotas.get_entry_snapshot(&ns)
        };
        let effective_quota = if let Some((quota, version)) = parsed_quota {
            if let (Some((_, Some(current))), Some(provided)) = (prior, version) {
                if provided < current {
                    return Err(Box::new(super::tenants::quota_error_response(
                        broker_session::tenant_limits::TenantQuotaError::StaleVersion {
                            current,
                            provided,
                        },
                    )));
                }
            }
            if prior.is_none() {
                projected_quota_entries += 1;
                if projected_quota_entries as usize
                    > broker_session::tenant_limits::MAX_TENANT_QUOTA_ENTRIES
                {
                    return Err(Box::new(super::tenants::quota_error_response(
                        broker_session::tenant_limits::TenantQuotaError::TableFull,
                    )));
                }
            }
            let effective_version = version.or_else(|| prior.and_then(|(_, v)| v));
            if version.is_none() {
                if let Some(prev_v) = effective_version {
                    if let Some(qmap) = config
                        .get_mut("quota")
                        .and_then(serde_json::Value::as_object_mut)
                    {
                        qmap.insert("version".to_string(), serde_json::json!(prev_v));
                    }
                }
            }
            Some((quota, effective_version))
        } else {
            if prior.is_some() {
                projected_quota_entries = projected_quota_entries.saturating_sub(1);
            }
            None
        };
        staged_quotas.insert(ns.clone(), effective_quota);
        prepared.push(PreparedBulkEntry {
            ns,
            config,
            quota: effective_quota,
        });
    }
    Ok(prepared)
}

/// Apply pre-validated bulk entries while holding `state.quota_tx_lock`,
/// rolling back both `tenant_quotas` and `namespaces` if any entry fails.
fn apply_bulk_entries_locked(
    state: &ApiState,
    prepared: &[PreparedBulkEntry],
) -> Result<(), Box<Response>> {
    let mut prior_quotas: Vec<(String, QuotaSnapshot)> = Vec::new();
    let mut prior_namespaces: Vec<(String, Option<serde_json::Value>)> = Vec::new();
    let mut seen = std::collections::HashSet::new();

    let rollback = |quotas: &[(String, QuotaSnapshot)],
                    namespaces: &[(String, Option<serde_json::Value>)]| {
        for (ns, prior_q) in quotas.iter().rev() {
            state.tenant_quotas.restore_entry(ns, *prior_q);
        }
        for (ns, prior_cfg) in namespaces.iter().rev() {
            let res = match prior_cfg {
                Some(cfg) => state.namespaces.upsert_config(ns, cfg.clone()),
                None => state.namespaces.remove(ns).map(|_| ()),
            };
            if let Err(err) = res {
                tracing::warn!(tenant = %ns, error = %err, "bulk import rollback failed");
            }
        }
    };

    for entry in prepared {
        if seen.insert(entry.ns.clone()) {
            prior_quotas.push((
                entry.ns.clone(),
                state.tenant_quotas.get_entry_snapshot(&entry.ns),
            ));
            prior_namespaces.push((
                entry.ns.clone(),
                state.namespaces.get(&entry.ns).map(|ns| ns.config),
            ));
        }
        if let Some((quota, effective_version)) = entry.quota {
            if let Err(err) =
                state
                    .tenant_quotas
                    .set_quota_versioned(&entry.ns, quota, effective_version)
            {
                rollback(&prior_quotas, &prior_namespaces);
                return Err(Box::new(super::tenants::quota_error_response(err)));
            }
        }
        if let Err(message) = state
            .namespaces
            .upsert_config(&entry.ns, entry.config.clone())
        {
            rollback(&prior_quotas, &prior_namespaces);
            return Err(Box::new(ApiError::BadRequest(message).into_response()));
        }
        if entry.quota.is_none() {
            state.tenant_quotas.remove(&entry.ns);
        }
    }

    for entry in prepared {
        apply_ns_retained_cap(state, &entry.ns, &entry.config);
    }
    Ok(())
}

pub async fn bulk_import_configs(State(state): State<ApiState>, body: bytes::Bytes) -> Response {
    let entries: Vec<BulkConfigEntry> = match serde_json::from_slice(&body) {
        Ok(entries) => entries,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid import body: {error}")).into_response();
        }
    };
    let mut validated = Vec::with_capacity(entries.len());
    for entry in entries {
        if is_default_ns(&entry.ns) {
            return ApiError::BadRequest("the default namespace config is not managed".to_string())
                .into_response();
        }
        if let Err(message) = broker_config::validate_managed_namespace_name(&entry.ns) {
            return ApiError::BadRequest(message).into_response();
        }
        if let Err(message) = validate_ns_config(&entry.config) {
            return ApiError::BadRequest(message).into_response();
        }
        // The bulk path refuses the same external keys as the single
        // write path, before anything applies. A refused bulk stores
        // nothing, not even its innocent entries.
        if let Some(refusal) = refuse_external_login_key(&entry.config) {
            return refusal;
        }
        validated.push((entry.ns, entry.config));
    }
    let _quota_tx = state
        .quota_tx_lock
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let prepared = match prepare_bulk_entries_locked(&state, validated) {
        Ok(prepared) => prepared,
        Err(resp) => return *resp,
    };
    if let Err(resp) = apply_bulk_entries_locked(&state, &prepared) {
        return *resp;
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Body of `POST /mt/bulk_import_ns_configs`.
#[derive(Debug, Deserialize)]
struct BulkImportNsBody {
    #[serde(default)]
    configs: Option<HashMap<String, serde_json::Value>>,
    #[serde(default)]
    dry_run: Option<bool>,
}

/// `POST /mt/bulk_import_ns_configs`: import a config map (TM-02).
///
/// Validates every entry before anything applies; one bad entry
/// answers 400 and applies nothing. With `dry_run: true` nothing
/// applies and the route answers 200 with the supplied map. Else it
/// upserts each namespace and answers 200 with the applied map.
/// `configs` and `dry_run` are both required. Management-plane only.
pub async fn bulk_import_ns_configs(State(state): State<ApiState>, body: bytes::Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid import body: {error}")).into_response();
        }
    };
    let parsed: BulkImportNsBody = match serde_json::from_value(value) {
        Ok(parsed) => parsed,
        Err(error) => {
            return ApiError::BadRequest(format!("invalid import body: {error}")).into_response();
        }
    };
    let (Some(configs), Some(dry_run)) = (parsed.configs, parsed.dry_run) else {
        return ApiError::BadRequest("fields `configs` and `dry_run` are required".to_string())
            .into_response();
    };
    let mut sorted_keys: Vec<String> = configs.keys().cloned().collect();
    sorted_keys.sort();
    let mut validated = Vec::with_capacity(sorted_keys.len());
    for ns in &sorted_keys {
        let config = &configs[ns];
        if is_default_ns(ns) {
            return ApiError::BadRequest("the default namespace config is not managed".to_string())
                .into_response();
        }
        if let Err(message) = broker_config::validate_managed_namespace_name(ns) {
            return ApiError::BadRequest(message).into_response();
        }
        // The map import refuses the same external keys as the single
        // write path, before anything applies. A refused import stores
        // nothing, also on a dry run.
        if let Some(refusal) = refuse_external_login_key(config) {
            return refusal;
        }
        let cleaned = match strip_bulk_import_resources(config) {
            Ok(cleaned) => cleaned,
            Err(message) => return ApiError::BadRequest(message).into_response(),
        };
        if let Err(message) = validate_ns_config(&cleaned) {
            return ApiError::BadRequest(message).into_response();
        }
        validated.push((ns.clone(), cleaned));
    }
    {
        let _quota_tx = state
            .quota_tx_lock
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let prepared = match prepare_bulk_entries_locked(&state, validated) {
            Ok(prepared) => prepared,
            Err(resp) => return *resp,
        };
        if dry_run {
            return (StatusCode::OK, Json(configs)).into_response();
        }
        if let Err(resp) = apply_bulk_entries_locked(&state, &prepared) {
            return *resp;
        }
    }
    for ns in &sorted_keys {
        let config = &configs[ns];
        let mut ns_query = std::collections::HashMap::new();
        ns_query.insert("ns".to_string(), ns.clone());
        if let Some(connectors) = config.get("connectors").and_then(|v| v.as_array()) {
            for conn in connectors {
                let resp = super::connectors::create_connector(
                    State(state.clone()),
                    axum::extract::Query(ns_query.clone()),
                    None,
                    Json(conn.clone()),
                )
                .await;
                if !resp.status().is_success() {
                    return resp;
                }
            }
        }
        if let Some(actions) = config.get("actions").and_then(|v| v.as_array()) {
            for act in actions {
                let resp = super::actions::create_action(
                    State(state.clone()),
                    axum::extract::Query(ns_query.clone()),
                    None,
                    Json(act.clone()),
                )
                .await;
                if !resp.status().is_success() {
                    return resp;
                }
            }
        }
        if let Some(rules) = config.get("rules").and_then(|v| v.as_array()) {
            for rule in rules {
                let resp = super::rules::create_rule(
                    State(state.clone()),
                    axum::extract::Query(ns_query.clone()),
                    None,
                    Json(rule.clone()),
                )
                .await;
                if !resp.status().is_success() {
                    return resp;
                }
            }
        }
    }
    (StatusCode::OK, Json(configs)).into_response()
}

#[cfg(test)]
mod mt_tests {
    use super::*;
    use crate::admin_users::AdminRole;
    use broker_rules::{BackpressurePolicy, RuleEngine};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct TestServer {
        port: u16,
        task: tokio::task::JoinHandle<()>,
    }

    struct TestState {
        inner: ApiState,
    }

    impl TestServer {
        async fn start() -> (Self, TestState) {
            let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
            let state = ApiState::standalone(engine);
            Self::start_with_state(state).await
        }

        /// Serve one ready-made state through the production router.
        /// Seeds the fast test password policy and the two test admins
        /// first, as `start` does. Lets restart tests serve a
        /// registry-backed state on a temp data dir.
        async fn start_with_state(state: ApiState) -> (Self, TestState) {
            state
                .auth
                .set_policy(broker_auth::PasswordHashPolicy::for_tests());
            state
                .admin_users
                .create("op-admin", "Adm1n-test-pass!", AdminRole::Administrator, "")
                .expect("admin creates");
            state
                .admin_users
                .create("op-viewer", "V13wer-test-pass!", AdminRole::Viewer, "")
                .expect("viewer creates");
            let inner = state.clone();
            let app = crate::router(state);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind test server");
            let port = listener.local_addr().expect("local addr").port();
            let task = tokio::spawn(async move {
                axum::serve(listener, app).await.expect("serve test app");
            });
            (Self { port, task }, TestState { inner })
        }

        async fn send(
            &self,
            method: &str,
            path: &str,
            body: Option<serde_json::Value>,
            token: Option<&str>,
        ) -> (u16, serde_json::Value) {
            let mut head = format!("{method} {path} HTTP/1.0\r\nHost: test\r\n");
            if let Some(token) = token {
                head.push_str(&format!("Authorization: Bearer {token}\r\n"));
            }
            if let Some(body) = body {
                let raw = serde_json::to_string(&body).expect("test body serialises");
                head.push_str(&format!(
                    "Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{raw}",
                    raw.len()
                ));
            } else {
                head.push_str("Connection: close\r\n\r\n");
            }
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
                .await
                .expect("connect test server");
            stream
                .write_all(head.as_bytes())
                .await
                .expect("write request");
            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.expect("read response");
            let text = String::from_utf8(buf).expect("response is UTF-8");
            let (head, body) = text.split_once("\r\n\r\n").expect("header/body split");
            let status: u16 = head.lines().next().expect("status line")[9..12]
                .parse()
                .expect("status code");
            let json = if body.trim().is_empty() {
                serde_json::Value::Null
            } else {
                serde_json::from_str(body).expect("response body is JSON")
            };
            (status, json)
        }
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    fn admin_token(state: &ApiState) -> String {
        state.tokens.issue("op-admin", AdminRole::Administrator)
    }

    fn viewer_token(state: &ApiState) -> String {
        state.tokens.issue("op-viewer", AdminRole::Viewer)
    }

    /// Create two tenants through the API. List shows both. Show shows
    /// each. Delete removes one and keeps the other. Unknown ids miss.
    #[tokio::test]
    async fn tm02_create_list_show_delete_goes_through_the_api() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);
        let viewer = viewer_token(&state.inner);
        // No token fails.
        let (status, body) = server
            .send("GET", "/api/v1/mt/managed_ns_list", None, None)
            .await;
        assert_eq!(status, 401);
        assert_eq!(body["code"], serde_json::json!("UNAUTHORIZED"));
        // Create two tenants through the production entry.
        for ns in ["tm02-alpha", "tm02-beta"] {
            let (status, _) = server
                .send(
                    "POST",
                    &format!("/api/v1/mt/ns/{ns}"),
                    Some(serde_json::json!({})),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 204, "create {ns}");
        }
        // A duplicate create conflicts.
        let (status, body) = server
            .send(
                "POST",
                "/api/v1/mt/ns/tm02-alpha",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 409);
        assert_eq!(body["code"], serde_json::json!("CONFLICT"));
        // List shows both.
        let (status, body) = server
            .send("GET", "/api/v1/mt/managed_ns_list", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert!(body
            .as_array()
            .expect("list is an array")
            .contains(&serde_json::json!("tm02-alpha")));
        assert!(body
            .as_array()
            .expect("list is an array")
            .contains(&serde_json::json!("tm02-beta")));
        // The full list carries the default tenant too.
        let (status, body) = server
            .send("GET", "/api/v1/mt/ns_list", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert!(body
            .as_array()
            .expect("list is an array")
            .contains(&serde_json::json!("default")));
        // Show shows each through its config read.
        for ns in ["tm02-alpha", "tm02-beta"] {
            let (status, _) = server
                .send(
                    "GET",
                    &format!("/api/v1/mt/ns/{ns}/config"),
                    None,
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 200, "show {ns}");
        }
        // An unknown tenant misses with the documented shape.
        let (status, body) = server
            .send("GET", "/api/v1/mt/ns/tm02-ghost/config", None, Some(&admin))
            .await;
        assert_eq!(status, 404);
        assert_eq!(body["code"], serde_json::json!("NOT_FOUND"));
        // A viewer cannot read or write `/api/v1/mt/*`.
        let (status, body) = server
            .send("GET", "/api/v1/mt/managed_ns_list", None, Some(&viewer))
            .await;
        assert_eq!(status, 403);
        assert_eq!(body["code"], serde_json::json!("FORBIDDEN"));
        let (status, body) = server
            .send(
                "POST",
                "/api/v1/mt/ns/tm02-viewer-try",
                Some(serde_json::json!({})),
                Some(&viewer),
            )
            .await;
        assert_eq!(status, 403);
        assert_eq!(body["code"], serde_json::json!("FORBIDDEN"));
        // Delete removes one and keeps the other.
        let (status, _) = server
            .send("DELETE", "/api/v1/mt/ns/tm02-alpha", None, Some(&admin))
            .await;
        assert_eq!(status, 204);
        let (status, body) = server
            .send("GET", "/api/v1/mt/managed_ns_list", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        let items = body.as_array().expect("list is an array");
        assert!(!items.contains(&serde_json::json!("tm02-alpha")));
        assert!(items.contains(&serde_json::json!("tm02-beta")));
        // The deleted tenant misses now.
        let (status, body) = server
            .send("GET", "/api/v1/mt/ns/tm02-alpha/config", None, Some(&admin))
            .await;
        assert_eq!(status, 404);
        assert_eq!(body["code"], serde_json::json!("NOT_FOUND"));
    }

    /// The same username in two tenants holds two passwords. Each opens
    /// only its own tenant. The default tenant works with no change.
    #[tokio::test]
    async fn tm02_same_username_in_two_tenants_authenticates_apart() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);
        for ns in ["tm02-ten-a", "tm02-ten-b"] {
            let (status, _) = server
                .send(
                    "POST",
                    &format!("/api/v1/mt/ns/{ns}"),
                    Some(serde_json::json!({})),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 204, "create {ns}");
        }
        // Same username, different passwords, one user per tenant.
        for (tenant, password) in [("tm02-ten-a", "pw-for-a-4x"), ("tm02-ten-b", "pw-for-b-8q")] {
            let (status, _) = server
                .send(
                    "POST",
                    &format!("/api/v1/auth/users?tenant={tenant}"),
                    Some(serde_json::json!({"username": "sam", "password": password})),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 201, "user creates in {tenant}");
            for action in ["publish", "subscribe"] {
                let (status, _) = server
                    .send(
                        "POST",
                        &format!("/api/v1/auth/acls?tenant={tenant}"),
                        Some(serde_json::json!({
                            "client_pattern": "*",
                            "action": action,
                            "topic_pattern": "t/#",
                            "allow": true,
                        })),
                        Some(&admin),
                    )
                    .await;
                assert_eq!(status, 201, "{action} rule creates in {tenant}");
            }
        }
        // Each password opens only its own tenant.
        assert!(state
            .inner
            .auth
            .authenticate_in_tenant("tm02-ten-a", "c", Some("sam"), Some(b"pw-for-a-4x"))
            .await
            .is_ok());
        assert!(state
            .inner
            .auth
            .authenticate_in_tenant("tm02-ten-b", "c", Some("sam"), Some(b"pw-for-b-8q"))
            .await
            .is_ok());
        assert!(state
            .inner
            .auth
            .authenticate_in_tenant("tm02-ten-a", "c", Some("sam"), Some(b"pw-for-b-8q"))
            .await
            .is_err());
        assert!(state
            .inner
            .auth
            .authenticate_in_tenant("tm02-ten-b", "c", Some("sam"), Some(b"pw-for-a-4x"))
            .await
            .is_err());
        // The default tenant still works with no scope change.
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/auth/users",
                Some(serde_json::json!({"username": "base", "password": "base-pw-5z"})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 201);
        use broker_auth::Authenticator as _;
        assert!(state
            .inner
            .auth
            .authenticate("device-1", Some("base"), Some(b"base-pw-5z"))
            .await
            .is_ok());
    }

    /// Tenant client reads, counts, kicks, metrics and bulk config go
    /// through the API. Delivery stays inside one tenant.
    #[tokio::test]
    async fn tm02_tenant_clients_configs_and_bulk_go_through_the_api() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);
        for ns in ["tm02-iso-a", "tm02-iso-b"] {
            let (status, _) = server
                .send(
                    "POST",
                    &format!("/api/v1/mt/ns/{ns}"),
                    Some(serde_json::json!({})),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 204, "create {ns}");
        }
        // One connected session per tenant, same client id in both.
        for (tenant, conn) in [("tm02-iso-a", 8101_u64), ("tm02-iso-b", 8102_u64)] {
            let (session, _) =
                state
                    .inner
                    .sessions
                    .get_or_create_in_tenant(tenant, "dup-client", true);
            state.inner.sessions.bind_session(&session, conn);
        }
        // Count sees one client per tenant.
        for ns in ["tm02-iso-a", "tm02-iso-b"] {
            let (status, body) = server
                .send(
                    "GET",
                    &format!("/api/v1/mt/ns/{ns}/client_count"),
                    None,
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 200, "count in {ns}");
            assert_eq!(body["count"], serde_json::json!(1));
        }
        // List shows the client of the owning tenant only.
        let (status, body) = server
            .send(
                "GET",
                "/api/v1/mt/ns/tm02-iso-a/client_list?limit=100",
                None,
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body, serde_json::json!(["dup-client"]));
        // A publish in A matches only the subscriber in A.
        let filter = broker_protocol::TopicFilter::new("t/#").expect("filter parses");
        state.inner.router.subscribe(
            &filter,
            broker_router::Subscription::new_in_tenant(
                "sub-a",
                8201,
                broker_protocol::QoS::AtMostOnce,
                "tm02-iso-a",
            ),
        );
        state.inner.router.subscribe(
            &filter,
            broker_router::Subscription::new_in_tenant(
                "sub-b",
                8202,
                broker_protocol::QoS::AtMostOnce,
                "tm02-iso-b",
            ),
        );
        let topic = broker_protocol::Topic::new("t/1").expect("topic parses");
        let (matched_a, _) =
            state
                .inner
                .router
                .matches_in_tenant_counted(&topic, None, "tm02-iso-a");
        assert!(matched_a.iter().any(|s| s.client_id.as_ref() == "sub-a"));
        assert!(!matched_a.iter().any(|s| s.client_id.as_ref() == "sub-b"));
        // Metrics answer the documented shape: live per-tenant counters,
        // zero when nothing has flowed in the namespace.
        let (status, body) = server
            .send(
                "GET",
                "/api/v1/mt/ns/tm02-iso-a/metrics",
                None,
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(
            body,
            serde_json::json!({
                "metrics": {
                    "bytes.received": 0,
                    "bytes.sent": 0,
                    "messages.received": 0,
                    "messages.sent": 0,
                }
            })
        );
        // Config stores and reads back exactly what the operator sent.
        let config = serde_json::json!({"limits": {"max_sessions": 10}});
        let (status, body) = server
            .send(
                "PUT",
                "/api/v1/mt/ns/tm02-iso-a/config",
                Some(config.clone()),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body, config);
        // Bulk export carries the stored config.
        let (status, body) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_export_ns_configs",
                Some(serde_json::json!({"namespaces": ["tm02-iso-a"]})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["tm02-iso-a"], config);
        // Bulk import upserts a new namespace, then details show it.
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_import_configs",
                Some(serde_json::json!([
                    {"ns": "tm02-iso-c", "config": {"limits": {"max_sessions": 3}}}
                ])),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        let (status, body) = server
            .send(
                "GET",
                "/api/v1/mt/managed_ns_list_details?limit=100",
                None,
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert!(body
            .as_array()
            .expect("details list is an array")
            .iter()
            .any(|row| row["name"] == serde_json::json!("tm02-iso-c")));
        // Kick empties the tenant count and keeps the other tenant.
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/tm02-iso-a/kick_all_clients",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 202);
        let (status, body) = server
            .send(
                "GET",
                "/api/v1/mt/ns/tm02-iso-a/client_count",
                None,
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["count"], serde_json::json!(0));
        let (status, body) = server
            .send(
                "GET",
                "/api/v1/mt/ns/tm02-iso-b/client_count",
                None,
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert_eq!(body["count"], serde_json::json!(1));
        // Bulk delete removes one namespace and keeps the other.
        let (status, _) = server
            .send(
                "DELETE",
                "/api/v1/mt/bulk_delete_ns",
                Some(serde_json::json!({"nss": ["tm02-iso-c"]})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        let (status, body) = server
            .send("GET", "/api/v1/mt/ns/tm02-iso-c/config", None, Some(&admin))
            .await;
        assert_eq!(status, 404);
        assert_eq!(body["code"], serde_json::json!("NOT_FOUND"));
    }

    /// Store bounds stay finite: ids, configs, tables and pages.
    #[test]
    fn tm02_namespace_store_bounds_stay_finite() {
        const {
            assert!(MAX_MANAGED_NAMESPACES > 0 && MAX_MANAGED_NAMESPACES <= 65536);
            assert!(MAX_NS_ID_LEN > 0 && MAX_NS_ID_LEN <= 1024);
            assert!(MT_LIST_DEFAULT_LIMIT > 0 && MT_LIST_DEFAULT_LIMIT <= MT_LIST_MAX_LIMIT);
            assert!(MT_LIST_MAX_LIMIT <= 10000);
        }
        let store = NamespaceStore::new();
        assert!(store.is_empty());
        assert!(store.create("default").is_err());
        for denied in ["global", "undefined", "null", "none", "GLOBAL", "NULL"] {
            assert!(store.create(denied).is_err(), "{denied} stays reserved");
        }
        assert!(store.create(&"n".repeat(MAX_NS_ID_LEN + 1)).is_err());
        assert!(store
            .put_config("tm02-never", serde_json::json!({}))
            .is_err());
    }
    fn temp_config_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "indra-mt-{tag}-{}-{}",
            std::process::id(),
            unix_now_secs()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("config dir");
        dir
    }

    /// A namespace and its limits survive a restart of the store. The
    /// second store reads the same directory through a new registry.
    #[test]
    fn namespaces_and_limits_survive_a_restart() {
        let dir = temp_config_dir("restart");
        {
            let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry loads"));
            let store = NamespaceStore::from_registry(&registry);
            store.create("t-keep").expect("create");
            store.create("t-drop").expect("create");
            store
                .put_config(
                    "t-keep",
                    serde_json::json!({ "limits": { "max_connections": 7, "max_retained": 3 } }),
                )
                .expect("config stores");
            store.remove("t-drop").expect("remove");
        }
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry reloads"));
        let store = NamespaceStore::from_registry(&registry);
        assert_eq!(store.managed_sorted(), vec!["t-keep".to_string()]);
        let entry = store.get("t-keep").expect("namespace is back");
        let limits = ns_limit_override(&entry.config).expect("limits parse");
        assert_eq!(limits.max_connections, Some(7));
        assert_eq!(limits.max_retained, Some(3));
        assert!(store.get("t-drop").is_none() || is_default_ns("t-drop"));
        // The stored caps reach the retained store at boot.
        let retained = broker_storage::MemoryStore::new();
        apply_stored_retained_caps(&store, &retained);
        assert_eq!(retained.retained_cap_for_tenant_sync("t-keep"), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A failed save returns an error and leaves the table as it was.
    #[test]
    fn failed_save_rolls_the_namespace_change_back() {
        let dir = temp_config_dir("rollback");
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry loads"));
        let store = NamespaceStore::from_registry(&registry);
        store.create("t-first").expect("create");
        // The directory goes away, so the next save fails.
        std::fs::remove_dir_all(&dir).expect("remove dir");
        let refused = store.create("t-second");
        assert!(refused.is_err(), "the save must fail");
        assert_eq!(store.managed_sorted(), vec!["t-first".to_string()]);
        assert_eq!(registry.snapshot().namespaces.namespaces.len(), 1);
    }

    /// Delete removes the retained messages and the retained cap of the
    /// tenant. A new tenant with the same name starts empty.
    #[tokio::test]
    async fn delete_removes_retained_messages_and_cap() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/t-purge",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        let (status, _) = server
            .send(
                "PUT",
                "/api/v1/mt/ns/t-purge/config",
                Some(serde_json::json!({ "limits": { "max_retained": 5 } })),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        let topic = broker_protocol::Topic::new("purge/topic").expect("topic");
        state
            .inner
            .retained
            .set_retained_in_tenant(
                topic.clone(),
                broker_protocol::QoS::AtMostOnce,
                bytes::Bytes::from_static(b"old"),
                None,
                "t-purge",
            )
            .await
            .expect("retained stores");
        assert_eq!(state.inner.retained.retained_cap_for_tenant("t-purge"), 5);
        let (status, _) = server
            .send("DELETE", "/api/v1/mt/ns/t-purge", None, Some(&admin))
            .await;
        assert_eq!(status, 204);
        assert!(state
            .inner
            .retained
            .get_retained_in_tenant(&topic, "t-purge")
            .await
            .expect("read")
            .is_none());
        assert_eq!(
            state.inner.retained.retained_cap_for_tenant("t-purge"),
            broker_storage::DEFAULT_MAX_RETAINED_PER_TENANT
        );
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/t-purge",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        assert_eq!(
            state
                .inner
                .retained
                .count_retained_in_tenant("t-purge")
                .await
                .expect("count"),
            0,
            "a tenant with the same name starts empty"
        );
    }

    /// Per-tenant external login is not in the MVP. A namespace config
    /// that carries an external credential backend is refused with 400
    /// and stores nothing through the production HTTP entry.
    #[tokio::test]
    async fn per_tenant_external_login_config_is_refused() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/t-ext",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        for key in ["ldap", "jwks", "dbauth", "webhook", "auth"] {
            let (status, body) = server
                .send(
                    "PUT",
                    "/api/v1/mt/ns/t-ext/config",
                    Some(serde_json::json!({ key: { "url": "http://127.0.0.1:9" } })),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 400, "external key {key} is refused");
            assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
        }
        let (status, stored) = server
            .send("GET", "/api/v1/mt/ns/t-ext/config", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(
            stored,
            serde_json::json!({}),
            "refused writes store nothing"
        );
        server.task.abort();
    }

    /// Both bulk import paths refuse per-tenant external login keys
    /// with 400 through the production HTTP entry. A refused bulk
    /// stores nothing, not even its innocent entries.
    #[tokio::test]
    async fn bulk_imports_refuse_external_login_keys() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/t-bulk-ok",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        // One bad entry fails the whole bulk; the innocent new entry
        // stays absent.
        let (status, body) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_import_configs",
                Some(serde_json::json!([
                    {"ns": "t-bulk-ok", "config": {"ldap": {"url": "http://127.0.0.1:9"}}},
                    {"ns": "t-bulk-new", "config": {"session": {"max_sessions": 3}}}
                ])),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 400, "bulk with an external key is refused");
        assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
        let (status, stored) = server
            .send("GET", "/api/v1/mt/ns/t-bulk-ok/config", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(stored, serde_json::json!({}), "refused bulk stores nothing");
        let (status, _) = server
            .send("GET", "/api/v1/mt/ns/t-bulk-new/config", None, Some(&admin))
            .await;
        assert_eq!(status, 404, "innocent bulk entries stay out too");
        // The map import refuses the same keys, also on a dry run.
        for dry_run in [false, true] {
            let (status, body) = server
                .send(
                    "POST",
                    "/api/v1/mt/bulk_import_ns_configs",
                    Some(serde_json::json!({
                        "configs": {
                            "t-bulk-ok": {"webhook": {"url": "http://127.0.0.1:9"}},
                            "t-bulk-map-new": {"session": {"max_sessions": 3}}
                        },
                        "dry_run": dry_run
                    })),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 400, "map import with an external key is refused");
            assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
        }
        let (status, _) = server
            .send(
                "GET",
                "/api/v1/mt/ns/t-bulk-map-new/config",
                None,
                Some(&admin),
            )
            .await;
        assert_eq!(status, 404, "refused map entries stay out");
        server.task.abort();
    }

    /// A refused bulk import stores nothing, also across a restart.
    /// The reloaded registry holds no refused key and the stored config
    /// reads back unchanged through the production HTTP entry.
    #[tokio::test]
    async fn bulk_import_refusal_stores_nothing_across_restart() {
        let dir = temp_config_dir("bulk-restart");
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry loads"));
        let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
        let mut state = ApiState::standalone(engine);
        state.namespaces = Arc::new(NamespaceStore::from_registry(&registry));
        let (server, live) = TestServer::start_with_state(state).await;
        let admin = admin_token(&live.inner);
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/t-keep",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        // Both bulk paths refuse the external keys.
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_import_configs",
                Some(serde_json::json!([
                    {"ns": "t-keep", "config": {"ldap": {"url": "http://127.0.0.1:9"}}}
                ])),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 400);
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_import_ns_configs",
                Some(serde_json::json!({
                    "configs": {"t-keep": {"jwks": {"url": "http://127.0.0.1:9"}}},
                    "dry_run": false
                })),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 400);
        // The stored config is unchanged before the restart.
        let (status, stored) = server
            .send("GET", "/api/v1/mt/ns/t-keep/config", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(stored, serde_json::json!({}));
        // Restart on the same data dir: the refused keys stay out.
        drop(server);
        drop(registry);
        let reloaded = Arc::new(ConfigRegistry::load(&dir).expect("registry reloads"));
        let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
        let mut state = ApiState::standalone(engine);
        state.namespaces = Arc::new(NamespaceStore::from_registry(&reloaded));
        let (server, live) = TestServer::start_with_state(state).await;
        let admin = admin_token(&live.inner);
        let (status, stored) = server
            .send("GET", "/api/v1/mt/ns/t-keep/config", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(
            stored,
            serde_json::json!({}),
            "refused keys stay out after a restart"
        );
        server.task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn bulk_import_configs_rejects_stale_quota_version_without_mutating_batch() {
        let dir = temp_config_dir("bulk-arr-stale-quota");
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry loads"));
        let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
        let mut state = ApiState::standalone(engine);
        state.config = Arc::clone(&registry);
        state.namespaces = Arc::new(NamespaceStore::from_registry(&registry));
        let (server, live) = TestServer::start_with_state(state).await;
        let admin = admin_token(&live.inner);

        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/t-v10",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        let (status, _) = server
            .send(
                "PUT",
                "/api/v1/tenants/t-v10/limits",
                Some(serde_json::json!({"max_connections": 0, "version": 10})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);
        assert!(live.inner.tenant_quotas.try_acquire_conn("t-v10").is_err());

        let (status, body) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_import_configs",
                Some(serde_json::json!([
                    {"ns": "t-other", "config": {"limits": {"max_retained": 5}}},
                    {"ns": "t-v10", "config": {"quota": {"max_connections": 1, "version": 1}}}
                ])),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 409);
        assert_eq!(body["current_version"], serde_json::json!(10));
        assert_eq!(body["provided_version"], serde_json::json!(1));

        let snap = live.inner.tenant_quotas.get_entry_snapshot("t-v10");
        assert_eq!(
            snap.map(|(q, v)| (q.max_connections, v)),
            Some((Some(0), Some(10)))
        );
        assert!(live.inner.tenant_quotas.try_acquire_conn("t-v10").is_err());

        let (status, _) = server
            .send("GET", "/api/v1/mt/ns/t-other/config", None, Some(&admin))
            .await;
        assert_eq!(status, 404);

        let (status, stored) = server
            .send("GET", "/api/v1/mt/ns/t-v10/config", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(stored["quota"]["version"], serde_json::json!(10));
        assert_eq!(stored["quota"]["max_connections"], serde_json::json!(0));

        drop(server);
        drop(live);
        drop(registry);
        let reloaded = Arc::new(ConfigRegistry::load(&dir).expect("registry reloads"));
        let ns_store = NamespaceStore::from_registry(&reloaded);
        let quota_store = broker_session::tenant_limits::TenantQuotaStore::default();
        super::super::tenants::restore_tenant_quotas_from_namespaces(&ns_store, &quota_store);
        assert_eq!(
            quota_store
                .get_entry_snapshot("t-v10")
                .map(|(q, v)| (q.max_connections, v)),
            Some((Some(0), Some(10)))
        );
        assert!(quota_store.try_acquire_conn("t-v10").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn bulk_import_ns_configs_rejects_stale_quota_version_dry_run_and_apply() {
        let dir = temp_config_dir("bulk-map-stale-quota");
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry loads"));
        let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
        let mut state = ApiState::standalone(engine);
        state.config = Arc::clone(&registry);
        state.namespaces = Arc::new(NamespaceStore::from_registry(&registry));
        let (server, live) = TestServer::start_with_state(state).await;
        let admin = admin_token(&live.inner);

        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/t-v10",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        let (status, _) = server
            .send(
                "PUT",
                "/api/v1/tenants/t-v10/limits",
                Some(serde_json::json!({"max_connections": 0, "version": 10})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);

        for dry_run in [true, false] {
            let (status, body) = server
                .send(
                    "POST",
                    "/api/v1/mt/bulk_import_ns_configs",
                    Some(serde_json::json!({
                        "configs": {
                            "t-aaa": {"limits": {"max_retained": 5}},
                            "t-v10": {"quota": {"max_connections": 1, "version": 1}}
                        },
                        "dry_run": dry_run
                    })),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 409, "dry_run={dry_run} must return 409");
            assert_eq!(body["current_version"], serde_json::json!(10));
            assert_eq!(body["provided_version"], serde_json::json!(1));

            let (status, _) = server
                .send("GET", "/api/v1/mt/ns/t-aaa/config", None, Some(&admin))
                .await;
            assert_eq!(status, 404, "prefix entry must not be created");
            assert_eq!(
                live.inner
                    .tenant_quotas
                    .get_entry_snapshot("t-v10")
                    .map(|(q, v)| (q.max_connections, v)),
                Some((Some(0), Some(10)))
            );
            assert!(live.inner.tenant_quotas.try_acquire_conn("t-v10").is_err());
        }

        let (status, stored) = server
            .send("GET", "/api/v1/mt/ns/t-v10/config", None, Some(&admin))
            .await;
        assert_eq!(status, 200);
        assert_eq!(stored["quota"]["version"], serde_json::json!(10));
        assert_eq!(stored["quota"]["max_connections"], serde_json::json!(0));

        drop(server);
        drop(live);
        drop(registry);
        let reloaded = Arc::new(ConfigRegistry::load(&dir).expect("registry reloads"));
        let ns_store = NamespaceStore::from_registry(&reloaded);
        let quota_store = broker_session::tenant_limits::TenantQuotaStore::default();
        super::super::tenants::restore_tenant_quotas_from_namespaces(&ns_store, &quota_store);
        assert_eq!(
            quota_store
                .get_entry_snapshot("t-v10")
                .map(|(q, v)| (q.max_connections, v)),
            Some((Some(0), Some(10)))
        );
        assert!(quota_store.try_acquire_conn("t-v10").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn bulk_import_preserves_omitted_quota_version_for_array_and_map() {
        let dir = temp_config_dir("bulk-omit-version");
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry loads"));
        let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
        let mut state = ApiState::standalone(engine);
        state.config = Arc::clone(&registry);
        state.namespaces = Arc::new(NamespaceStore::from_registry(&registry));
        let (server, live) = TestServer::start_with_state(state).await;
        let admin = admin_token(&live.inner);

        for ns in ["t-arr", "t-map"] {
            let (status, _) = server
                .send(
                    "POST",
                    &format!("/api/v1/mt/ns/{ns}"),
                    Some(serde_json::json!({})),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 204);
            let (status, _) = server
                .send(
                    "PUT",
                    &format!("/api/v1/tenants/{ns}/limits"),
                    Some(serde_json::json!({"max_connections": 2, "version": 7})),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 200);
        }

        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_import_configs",
                Some(serde_json::json!([
                    {"ns": "t-arr", "config": {"quota": {"max_connections": 5}}}
                ])),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);

        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/bulk_import_ns_configs",
                Some(serde_json::json!({
                    "configs": {"t-map": {"quota": {"max_connections": 6}}},
                    "dry_run": false
                })),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 200);

        for (ns, expected_conns) in [("t-arr", 5), ("t-map", 6)] {
            assert_eq!(
                live.inner
                    .tenant_quotas
                    .get_entry_snapshot(ns)
                    .map(|(q, v)| (q.max_connections, v)),
                Some((Some(expected_conns), Some(7)))
            );
            let (status, stored) = server
                .send(
                    "GET",
                    &format!("/api/v1/mt/ns/{ns}/config"),
                    None,
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 200);
            assert_eq!(stored["quota"]["version"], serde_json::json!(7));
            assert_eq!(
                stored["quota"]["max_connections"],
                serde_json::json!(expected_conns)
            );
            let (status, _) = server
                .send(
                    "PUT",
                    &format!("/api/v1/tenants/{ns}/limits"),
                    Some(serde_json::json!({"max_connections": 1, "version": 6})),
                    Some(&admin),
                )
                .await;
            assert_eq!(status, 409);
        }

        server.task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn snapshot_reconcile_updates_and_removes_tenant_quotas() {
        let dir = temp_config_dir("reconcile-quotas");
        let registry = Arc::new(ConfigRegistry::load(&dir).expect("registry loads"));
        let engine = Arc::new(RuleEngine::new(16, BackpressurePolicy::DropOldest));
        let mut state = ApiState::standalone(engine);
        state.config = Arc::clone(&registry);
        state.namespaces = Arc::new(NamespaceStore::from_registry(&registry));

        let initial = NamespacesConf {
            namespaces: vec![
                NamespaceEntry {
                    name: "t-keep".to_string(),
                    created_at: 1,
                    config_json: r#"{"quota":{"max_connections":1,"version":1}}"#.to_string(),
                },
                NamespaceEntry {
                    name: "t-drop".to_string(),
                    created_at: 1,
                    config_json: r#"{"quota":{"max_connections":2,"version":1}}"#.to_string(),
                },
                NamespaceEntry {
                    name: "t-strip".to_string(),
                    created_at: 1,
                    config_json: r#"{"quota":{"max_connections":3,"version":1}}"#.to_string(),
                },
            ],
            default_quota: None,
        };
        registry
            .commit_namespaces(initial)
            .expect("initial namespaces commit");
        state.namespaces.seed_from_registry(&state.config);
        super::super::tenants::restore_tenant_quotas_from_namespaces(
            &state.namespaces,
            &state.tenant_quotas,
        );
        assert!(state.tenant_quotas.get_entry_snapshot("t-drop").is_some());
        assert!(state.tenant_quotas.get_entry_snapshot("t-strip").is_some());

        let previous = state.config.snapshot();
        let mut candidate = (*previous).clone();
        candidate.namespaces = NamespacesConf {
            namespaces: vec![
                NamespaceEntry {
                    name: "t-keep".to_string(),
                    created_at: 1,
                    config_json: r#"{"quota":{"max_connections":9,"version":2}}"#.to_string(),
                },
                NamespaceEntry {
                    name: "t-strip".to_string(),
                    created_at: 1,
                    config_json: "{}".to_string(),
                },
            ],
            default_quota: None,
        };
        state
            .config
            .commit_namespaces(candidate.namespaces.clone())
            .expect("candidate namespaces commit");
        let guard = crate::snapshot_reconcile::stage_pre_commit(&state, &previous, &candidate)
            .await
            .expect("pre-commit stages");
        let _warnings = guard.finish_post_commit(&state, &candidate).await;

        assert_eq!(
            state
                .tenant_quotas
                .get_entry_snapshot("t-keep")
                .map(|(q, v)| (q.max_connections, v)),
            Some((Some(9), Some(2)))
        );
        assert!(state.tenant_quotas.get_entry_snapshot("t-drop").is_none());
        assert!(state.tenant_quotas.get_entry_snapshot("t-strip").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn kick_all_and_delete_remove_router_entries_for_ephemeral_sessions() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);

        let filter = broker_protocol::TopicFilter::new("t/#").expect("valid filter");
        let topic = broker_protocol::Topic::new("t/alpha").expect("valid topic");

        // Test POST /api/v1/mt/ns/{ns}/kick_all_clients with session_expiry = 0.
        state
            .inner
            .namespaces
            .create("kick-ns")
            .expect("create kick-ns");
        let (sess_k, _, _, _) = state.inner.sessions.connect_bind_v5_in_tenant_with_acls(
            "kick-ns",
            "ephem-kick",
            true,
            None,
            5,
            0,
            65535,
            0,
            Some(broker_session::ConnectBindMeta {
                conn_id: 101,
                username: None,
                verified_username: None,
                is_superuser: false,
                peerhost: None,
                keepalive_secs: 60,
                client_alias_max: 0,
                will: None,
            }),
            None,
        );
        sess_k.subscriptions.write().insert(
            filter.clone(),
            broker_session::SubscriptionOptions::new(broker_protocol::QoS::AtMostOnce, 0, 0, 0),
        );
        state.inner.router.subscribe(
            &filter,
            broker_router::Subscription::new_in_tenant(
                "ephem-kick",
                101,
                broker_protocol::QoS::AtMostOnce,
                "kick-ns",
            ),
        );
        assert_eq!(
            state
                .inner
                .router
                .matches_in_tenant(&topic, "kick-ns")
                .len(),
            1
        );

        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/kick-ns/kick_all_clients",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 202);
        assert!(
            state
                .inner
                .router
                .matches_in_tenant(&topic, "kick-ns")
                .is_empty(),
            "kick_all_clients must remove router entries for session_expiry = 0 clients"
        );

        // Test DELETE /api/v1/mt/ns/{ns} with session_expiry = 0.
        state
            .inner
            .namespaces
            .create("del-ns")
            .expect("create del-ns");
        let (sess_d, _, _, _) = state.inner.sessions.connect_bind_v5_in_tenant_with_acls(
            "del-ns",
            "ephem-del",
            true,
            None,
            5,
            0,
            65535,
            0,
            Some(broker_session::ConnectBindMeta {
                conn_id: 102,
                username: None,
                verified_username: None,
                is_superuser: false,
                peerhost: None,
                keepalive_secs: 60,
                client_alias_max: 0,
                will: None,
            }),
            None,
        );
        sess_d.subscriptions.write().insert(
            filter.clone(),
            broker_session::SubscriptionOptions::new(broker_protocol::QoS::AtMostOnce, 0, 0, 0),
        );
        state.inner.router.subscribe(
            &filter,
            broker_router::Subscription::new_in_tenant(
                "ephem-del",
                102,
                broker_protocol::QoS::AtMostOnce,
                "del-ns",
            ),
        );
        assert_eq!(
            state.inner.router.matches_in_tenant(&topic, "del-ns").len(),
            1
        );

        let (status, _) = server
            .send("DELETE", "/api/v1/mt/ns/del-ns", None, Some(&admin))
            .await;
        assert_eq!(status, 204);
        assert!(
            state
                .inner
                .router
                .matches_in_tenant(&topic, "del-ns")
                .is_empty(),
            "tenant delete must remove router entries for session_expiry = 0 clients"
        );
    }

    #[tokio::test]
    async fn delete_bumps_epoch_and_serializes_with_reconnect_gate() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);

        state
            .inner
            .namespaces
            .create("ns-race")
            .expect("create ns-race");
        let pre_auth_epoch = state.inner.sessions.tenant_delete_epoch("ns-race");
        assert_eq!(pre_auth_epoch, 0);

        // Hold reconnect_gate to simulate an in-flight bind check.
        let gate = state.inner.reconnect_gate.clone().lock_owned().await;
        let (del_tx, del_rx) = tokio::sync::oneshot::channel();
        let del_state = state.inner.clone();
        tokio::spawn(async move {
            let res = delete_one_tenant(&del_state, "ns-race").await;
            let _ = del_tx.send(res);
        });

        // Wait briefly for delete_one_tenant to enter TenantBlockGuard and wait on reconnect_gate.
        let mut blocked = false;
        for _ in 0..50 {
            if state.inner.sessions.is_tenant_blocked("ns-race") {
                blocked = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            blocked,
            "delete_one_tenant must block the tenant before purging sessions"
        );
        // Release the gate so purge_tenant can finish.
        drop(gate);
        del_rx
            .await
            .expect("delete task completed")
            .expect("delete_one_tenant succeeded");

        // Epoch must advance and remain different from pre_auth_epoch even after recreate.
        assert!(!state.inner.sessions.is_tenant_blocked("ns-race"));
        let post_delete_epoch = state.inner.sessions.tenant_delete_epoch("ns-race");
        assert!(
            post_delete_epoch > pre_auth_epoch,
            "tenant deletion must advance delete epoch"
        );
        let (status, _) = server
            .send(
                "POST",
                "/api/v1/mt/ns/ns-race",
                Some(serde_json::json!({})),
                Some(&admin),
            )
            .await;
        assert_eq!(status, 204);
        assert_ne!(
            state.inner.sessions.tenant_delete_epoch("ns-race"),
            pre_auth_epoch,
            "recreating a deleted tenant must not reset the delete epoch"
        );
        assert!(
            state
                .inner
                .sessions
                .get_in_tenant("ns-race", "race-dev")
                .is_none(),
            "zero sessions must remain for the deleted tenant"
        );
    }

    #[tokio::test]
    async fn delete_ns_returns_500_when_delayed_purge_fails_and_retry_persists() {
        let (server, state) = TestServer::start().await;
        let admin = admin_token(&state.inner);

        let dir = std::env::temp_dir().join(format!(
            "indramqtt-mt-delayed-purge-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        state.inner.delayed.set_persist_dir(&dir);

        state.inner.namespaces.create("ns-a").expect("create ns-a");
        state.inner.namespaces.create("ns-b").expect("create ns-b");

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mk_entry = |id: u64, tenant: &str, topic: &str| broker_delayed::DelayedEntry {
            id,
            deliver_at_ms: now + 60_000,
            publish_at_ms: now,
            topic: topic.to_string(),
            qos: 0,
            retain: false,
            payload: b"hello".to_vec(),
            publisher: Some("pub-1".to_string()),
            username: None,
            publisher_tenant: tenant.to_string(),
            v5_format: 0,
            v5_expiry: None,
            v5_users: Vec::new(),
        };
        state
            .inner
            .delayed
            .persist_and_schedule(mk_entry(1, "ns-a", "a/delayed"), 60)
            .expect("schedule ns-a");
        state
            .inner
            .delayed
            .persist_and_schedule(mk_entry(2, "ns-b", "b/delayed"), 60)
            .expect("schedule ns-b");

        // Move delayed.jsonl aside and place a directory at its path so the first DELETE fails with I/O error.
        let file_path = dir.join(broker_delayed::DELAYED_FILE_NAME);
        let backup_path = dir.join("delayed.jsonl.bak");
        std::fs::rename(&file_path, &backup_path).expect("backup delayed.jsonl");
        std::fs::create_dir(&file_path).expect("replace delayed.jsonl with dir");

        let (status, _) = server
            .send("DELETE", "/api/v1/mt/ns/ns-a", None, Some(&admin))
            .await;
        assert_eq!(status, 500, "failed delayed purge must return 500");
        assert!(
            state.inner.namespaces.get("ns-a").is_some(),
            "tenant must remain registered when delayed purge fails"
        );

        // Restore delayed.jsonl and retry DELETE.
        std::fs::remove_dir(&file_path).expect("remove fake dir");
        std::fs::rename(&backup_path, &file_path).expect("restore delayed.jsonl");

        let (status, _) = server
            .send("DELETE", "/api/v1/mt/ns/ns-a", None, Some(&admin))
            .await;
        assert_eq!(status, 204, "retry DELETE must succeed with 204");

        // Restart check: only tenant B's delayed entry survives reload.
        let reloaded = broker_delayed::DelayedScheduler::new();
        reloaded.set_persist_dir(&dir);
        let (loaded, _torn, _expired) = reloaded.load();
        assert_eq!(loaded, 1);
        let snap = reloaded.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].publisher_tenant, "ns-b");
        assert_eq!(snap[0].topic, "b/delayed");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
