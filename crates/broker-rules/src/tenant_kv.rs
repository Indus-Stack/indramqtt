//! Per-tenant key-value store for SQL rule functions.
//!
//! Isolates `kv_store_get`, `kv_store_put`, and `kv_store_del` per rule
//! tenant namespace. Each tenant map holds at most 10 000 entries.

use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::LazyLock;

use crate::stdlib::{is_dry_run, to_s, with_ctx};

/// Maximum keys stored per tenant namespace (PV-09 bound).
pub const MAX_TENANT_KV_ENTRIES: usize = 10_000;

/// Maximum distinct tenant maps held in memory (RULEBOOK default bound).
const MAX_TENANT_KV_NAMESPACES: usize = 10_000;

/// Maximum key length in bytes on the publish path.
const MAX_KV_KEY_BYTES: usize = 4096;

static TENANT_KV_STORE: LazyLock<parking_lot::Mutex<HashMap<String, HashMap<String, Value>>>> =
    LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

static OVERFLOW_COUNT: AtomicU64 = AtomicU64::new(0);

fn current_tenant() -> String {
    with_ctx(|ctx| {
        let trimmed = ctx.tenant.trim();
        if trimmed.is_empty() {
            "default".to_string()
        } else {
            trimmed.to_string()
        }
    })
}

/// Return the number of refused `kv_store_put` calls caused by full stores.
pub fn overflow_count() -> u64 {
    OVERFLOW_COUNT.load(Ordering::Relaxed)
}

/// Remove every stored key for `tenant`.
pub fn clear_tenant(tenant: &str) {
    let key = broker_config::canonical_rule_tenant(tenant);
    TENANT_KV_STORE.lock().remove(&key);
}

/// Read `key` from the current rule tenant's kv_store.
pub fn kv_store_get(args: &[Value]) -> Value {
    if args.len() != 1 && args.len() != 2 {
        return Value::Null;
    }
    let key = to_s(&args[0]);
    let tenant = current_tenant();
    let guard = TENANT_KV_STORE.lock();
    match guard.get(&tenant).and_then(|map| map.get(&key)).cloned() {
        Some(value) => value,
        None => {
            if args.len() == 2 {
                args[1].clone()
            } else {
                Value::Null
            }
        }
    }
}

/// Store `key` and `val` in the current rule tenant's kv_store.
pub fn kv_store_put(args: &[Value]) -> Value {
    if args.len() != 2 {
        return Value::Null;
    }
    if is_dry_run() {
        return Value::Null;
    }
    let key = to_s(&args[0]);
    if key.len() > MAX_KV_KEY_BYTES {
        return Value::Null;
    }
    let tenant = current_tenant();
    let val = args[1].clone();
    let mut guard = TENANT_KV_STORE.lock();
    if !guard.contains_key(&tenant) && guard.len() >= MAX_TENANT_KV_NAMESPACES {
        let count = OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::warn!(
            tenant = %tenant,
            cap = MAX_TENANT_KV_NAMESPACES,
            overflow_count = count,
            "tenant kv_store put refused: namespace cap reached"
        );
        return Value::Null;
    }
    let map = guard.entry(tenant.clone()).or_default();
    if !map.contains_key(&key) && map.len() >= MAX_TENANT_KV_ENTRIES {
        let count = OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
        let rule_id = with_ctx(|ctx| ctx.rule_id.clone());
        tracing::warn!(
            tenant = %tenant,
            rule_id = %rule_id,
            cap = MAX_TENANT_KV_ENTRIES,
            overflow_count = count,
            "tenant kv_store put refused: entry cap reached"
        );
        return Value::Null;
    }
    map.insert(key, val.clone());
    val
}

/// Remove `key` from the current rule tenant's kv_store.
pub fn kv_store_del(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    if is_dry_run() {
        return Value::Null;
    }
    let key = to_s(&args[0]);
    let tenant = current_tenant();
    let mut guard = TENANT_KV_STORE.lock();
    let removed = guard
        .get_mut(&tenant)
        .and_then(|map| map.remove(&key))
        .unwrap_or(Value::Null);
    if guard.get(&tenant).is_some_and(HashMap::is_empty) {
        guard.remove(&tenant);
    }
    removed
}
