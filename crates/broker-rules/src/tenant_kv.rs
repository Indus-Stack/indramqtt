//! Per-tenant key-value store for SQL rule functions.
//!
//! Isolates `kv_store_get`, `kv_store_put`, and `kv_store_del` per rule
//! tenant namespace. Enforces entry, value, per-tenant, and global byte bounds.

use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::LazyLock;

use crate::stdlib::{is_dry_run, to_s, with_ctx};

/// Maximum keys stored per tenant namespace.
pub const MAX_TENANT_KV_ENTRIES: usize = 10_000;

/// Maximum distinct tenant maps held in memory.
const MAX_TENANT_KV_NAMESPACES: usize = 10_000;

/// Maximum key length in bytes on the publish path.
const MAX_KV_KEY_BYTES: usize = 4096;

/// Maximum estimated retained size in bytes for a single value (64 KiB).
pub const MAX_KV_VALUE_BYTES: usize = 64 * 1024;

/// Maximum estimated retained bytes per tenant (16 MiB).
pub const MAX_TENANT_KV_BYTES: usize = 16 * 1024 * 1024;

/// Maximum estimated retained bytes across all tenants on a node (128 MiB).
pub const MAX_GLOBAL_KV_BYTES: usize = 128 * 1024 * 1024;

/// Fixed estimated overhead in bytes for each JSON value node.
pub const KV_VALUE_NODE_OVERHEAD_BYTES: usize = 32;

/// Maximum nesting depth allowed during value size estimation.
pub const MAX_KV_ESTIMATE_DEPTH: usize = 64;

#[derive(Default)]
struct TenantKvBucket {
    entries: HashMap<String, (Value, usize)>,
    bytes: usize,
}

#[derive(Default)]
struct TenantKvState {
    tenants: HashMap<String, TenantKvBucket>,
    total_bytes: usize,
}

static TENANT_KV_STORE: LazyLock<parking_lot::Mutex<TenantKvState>> =
    LazyLock::new(|| parking_lot::Mutex::new(TenantKvState::default()));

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

/// Estimate retained memory in bytes for `value` without recursion.
///
/// Returns `None` when nesting exceeds `MAX_KV_ESTIMATE_DEPTH` or when the
/// running sum exceeds `limit`.
pub fn estimate_value_bytes(value: &Value, limit: usize) -> Option<usize> {
    let mut total: usize = 0;
    let mut stack: Vec<(&Value, usize)> = Vec::new();
    stack.push((value, 0));

    while let Some((node, depth)) = stack.pop() {
        if depth > MAX_KV_ESTIMATE_DEPTH {
            return None;
        }
        total = total.checked_add(KV_VALUE_NODE_OVERHEAD_BYTES)?;
        if total > limit {
            return None;
        }
        match node {
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
            Value::String(s) => {
                total = total.checked_add(s.len())?;
                if total > limit {
                    return None;
                }
            }
            Value::Array(arr) => {
                if !arr.is_empty() {
                    let next_depth = depth + 1;
                    if next_depth > MAX_KV_ESTIMATE_DEPTH {
                        return None;
                    }
                    for item in arr {
                        stack.push((item, next_depth));
                    }
                }
            }
            Value::Object(map) => {
                if !map.is_empty() {
                    let next_depth = depth + 1;
                    if next_depth > MAX_KV_ESTIMATE_DEPTH {
                        return None;
                    }
                    for (k, v) in map {
                        total = total.checked_add(k.len())?;
                        if total > limit {
                            return None;
                        }
                        stack.push((v, next_depth));
                    }
                }
            }
        }
    }

    Some(total)
}

/// Return the number of refused `kv_store_put` calls caused by full stores.
pub fn overflow_count() -> u64 {
    OVERFLOW_COUNT.load(Ordering::Relaxed)
}

/// Remove every stored key for `tenant`.
pub fn clear_tenant(tenant: &str) {
    let key = broker_config::canonical_rule_tenant(tenant);
    let mut guard = TENANT_KV_STORE.lock();
    if let Some(bucket) = guard.tenants.remove(&key) {
        guard.total_bytes = guard.total_bytes.saturating_sub(bucket.bytes);
    }
}

/// Read `key` from the current rule tenant's kv_store.
pub fn kv_store_get(args: &[Value]) -> Value {
    if args.len() != 1 && args.len() != 2 {
        return Value::Null;
    }
    let key = to_s(&args[0]);
    let tenant = current_tenant();
    let guard = TENANT_KV_STORE.lock();
    match guard
        .tenants
        .get(&tenant)
        .and_then(|bucket| bucket.entries.get(&key))
        .map(|(value, _)| value.clone())
    {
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
    let Some(val_bytes) = estimate_value_bytes(&args[1], MAX_KV_VALUE_BYTES) else {
        let count = OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
        let tenant = current_tenant();
        let rule_id = with_ctx(|ctx| ctx.rule_id.clone());
        tracing::warn!(
            tenant = %tenant,
            rule_id = %rule_id,
            cap = MAX_KV_VALUE_BYTES,
            max_depth = MAX_KV_ESTIMATE_DEPTH,
            overflow_count = count,
            "tenant kv_store put refused: value size or depth cap reached"
        );
        return Value::Null;
    };

    let new_entry_bytes = key.len().saturating_add(val_bytes);
    let tenant = current_tenant();
    let mut guard = TENANT_KV_STORE.lock();

    if !guard.tenants.contains_key(&tenant) && guard.tenants.len() >= MAX_TENANT_KV_NAMESPACES {
        let count = OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::warn!(
            tenant = %tenant,
            cap = MAX_TENANT_KV_NAMESPACES,
            overflow_count = count,
            "tenant kv_store put refused: namespace cap reached"
        );
        return Value::Null;
    }

    let existing_bucket = guard.tenants.get(&tenant);
    let old_entry_bytes = existing_bucket
        .and_then(|bucket| bucket.entries.get(&key))
        .map(|(_, bytes)| *bytes);
    let entry_exists = old_entry_bytes.is_some();
    let current_entries = existing_bucket.map_or(0, |bucket| bucket.entries.len());
    let current_tenant_bytes = existing_bucket.map_or(0, |bucket| bucket.bytes);

    if !entry_exists && current_entries >= MAX_TENANT_KV_ENTRIES {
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

    let old_bytes = old_entry_bytes.unwrap_or(0);
    let next_tenant_bytes = match current_tenant_bytes
        .saturating_sub(old_bytes)
        .checked_add(new_entry_bytes)
    {
        Some(bytes) if bytes <= MAX_TENANT_KV_BYTES => bytes,
        _ => {
            let count = OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
            let rule_id = with_ctx(|ctx| ctx.rule_id.clone());
            tracing::warn!(
                tenant = %tenant,
                rule_id = %rule_id,
                current_bytes = current_tenant_bytes,
                entry_bytes = new_entry_bytes,
                cap = MAX_TENANT_KV_BYTES,
                overflow_count = count,
                "tenant kv_store put refused: tenant byte cap reached"
            );
            return Value::Null;
        }
    };

    let next_global_bytes = match guard
        .total_bytes
        .saturating_sub(old_bytes)
        .checked_add(new_entry_bytes)
    {
        Some(bytes) if bytes <= MAX_GLOBAL_KV_BYTES => bytes,
        _ => {
            let count = OVERFLOW_COUNT.fetch_add(1, Ordering::Relaxed) + 1;
            let rule_id = with_ctx(|ctx| ctx.rule_id.clone());
            tracing::warn!(
                tenant = %tenant,
                rule_id = %rule_id,
                global_bytes = guard.total_bytes,
                entry_bytes = new_entry_bytes,
                cap = MAX_GLOBAL_KV_BYTES,
                overflow_count = count,
                "tenant kv_store put refused: global byte cap reached"
            );
            return Value::Null;
        }
    };

    let val = args[1].clone();
    let bucket = guard.tenants.entry(tenant).or_default();
    bucket.entries.insert(key, (val.clone(), new_entry_bytes));
    bucket.bytes = next_tenant_bytes;
    guard.total_bytes = next_global_bytes;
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
    let mut removed_val = Value::Null;
    let mut removed_bytes = 0usize;
    let mut remove_tenant = false;

    if let Some(bucket) = guard.tenants.get_mut(&tenant) {
        if let Some((val, bytes)) = bucket.entries.remove(&key) {
            bucket.bytes = bucket.bytes.saturating_sub(bytes);
            removed_val = val;
            removed_bytes = bytes;
        }
        remove_tenant = bucket.entries.is_empty();
    }
    if removed_bytes > 0 {
        guard.total_bytes = guard.total_bytes.saturating_sub(removed_bytes);
    }
    if remove_tenant {
        guard.tenants.remove(&tenant);
    }
    removed_val
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stdlib::{RuleContext, RuleContextGuard};
    use serde_json::json;

    static TEST_LOCK: LazyLock<parking_lot::Mutex<()>> =
        LazyLock::new(|| parking_lot::Mutex::new(()));

    struct TenantCleanup<'a>(&'a [&'a str]);

    impl Drop for TenantCleanup<'_> {
        fn drop(&mut self) {
            for tenant in self.0 {
                clear_tenant(tenant);
            }
        }
    }

    fn run_in_tenant<T>(tenant: &str, f: impl FnOnce() -> T) -> T {
        let ctx = RuleContext {
            tenant: tenant.to_string(),
            rule_id: "test-rule".to_string(),
            ..Default::default()
        };
        let _guard = RuleContextGuard::enter(ctx);
        f()
    }

    #[test]
    fn tenant_kv_rejects_oversized_string_and_nested_value() {
        let _test_guard = TEST_LOCK.lock();
        let tenant = "kv-oversized-test";
        let _cleanup = TenantCleanup(&[tenant]);

        let before = overflow_count();

        // Flat string over 64 KiB (32-byte node overhead + string length > 64 KiB).
        let big_string = Value::String("x".repeat(MAX_KV_VALUE_BYTES));
        assert!(estimate_value_bytes(&big_string, MAX_KV_VALUE_BYTES).is_none());
        let res = run_in_tenant(tenant, || kv_store_put(&[json!("big_str"), big_string]));
        assert_eq!(res, Value::Null);
        assert_eq!(overflow_count(), before + 1);
        assert_eq!(
            run_in_tenant(tenant, || kv_store_get(&[json!("big_str")])),
            Value::Null
        );

        // Nested array over 64 KiB.
        let big_array = Value::Array(vec![Value::Number(1.into()); 2050]);
        assert!(estimate_value_bytes(&big_array, MAX_KV_VALUE_BYTES).is_none());
        let res = run_in_tenant(tenant, || kv_store_put(&[json!("big_arr"), big_array]));
        assert_eq!(res, Value::Null);
        assert_eq!(overflow_count(), before + 2);

        // Nested object over 64 KiB.
        let mut big_map = serde_json::Map::new();
        for i in 0..2050 {
            big_map.insert(format!("k{i}"), Value::Bool(true));
        }
        let big_obj = Value::Object(big_map);
        assert!(estimate_value_bytes(&big_obj, MAX_KV_VALUE_BYTES).is_none());
        let res = run_in_tenant(tenant, || kv_store_put(&[json!("big_obj"), big_obj]));
        assert_eq!(res, Value::Null);
        assert_eq!(overflow_count(), before + 3);

        // Nesting deeper than MAX_KV_ESTIMATE_DEPTH (64).
        let mut deep = json!(1);
        for _ in 0..=MAX_KV_ESTIMATE_DEPTH {
            deep = Value::Array(vec![deep]);
        }
        assert!(estimate_value_bytes(&deep, MAX_KV_VALUE_BYTES).is_none());
        let res = run_in_tenant(tenant, || kv_store_put(&[json!("too_deep"), deep]));
        assert_eq!(res, Value::Null);
        assert_eq!(overflow_count(), before + 4);

        // Nesting at MAX_KV_ESTIMATE_DEPTH succeeds when within byte limit.
        let mut ok_deep = json!(1);
        for _ in 0..MAX_KV_ESTIMATE_DEPTH {
            ok_deep = Value::Array(vec![ok_deep]);
        }
        assert!(estimate_value_bytes(&ok_deep, MAX_KV_VALUE_BYTES).is_some());
        let res = run_in_tenant(tenant, || {
            kv_store_put(&[json!("ok_deep"), ok_deep.clone()])
        });
        assert_eq!(res, ok_deep);
    }

    #[test]
    fn tenant_kv_tracks_overwrite_growth_and_reclaims_on_delete() {
        let _test_guard = TEST_LOCK.lock();
        let tenant = "kv-overwrite-reclaim-test";
        let _cleanup = TenantCleanup(&[tenant]);

        let max_payload = "a".repeat(MAX_KV_VALUE_BYTES - KV_VALUE_NODE_OVERHEAD_BYTES);
        let max_val = Value::String(max_payload);

        // Fill 255 * (5 + 65536) = 16_712_955 bytes out of 16_777_216 bytes (64_261 remaining).
        for i in 0..255 {
            let key = json!(format!("k{i:04}"));
            let out = run_in_tenant(tenant, || kv_store_put(&[key, max_val.clone()]));
            assert_eq!(out, max_val);
        }

        // Insert a small target entry: "tgt" (3) + "s" (32 + 1) = 36 bytes (64_225 remaining).
        let small = json!("s");
        assert_eq!(
            run_in_tenant(tenant, || kv_store_put(&[json!("tgt"), small.clone()])),
            small
        );

        // Overwrite "tgt" with a 65_000-byte string: growth is 65_000 + 32 + 3 - 36 = 64_999 > 64_225.
        let large = Value::String("b".repeat(65_000));
        let before = overflow_count();
        let refused = run_in_tenant(tenant, || kv_store_put(&[json!("tgt"), large.clone()]));
        assert_eq!(refused, Value::Null);
        assert_eq!(overflow_count(), before + 1);
        assert_eq!(
            run_in_tenant(tenant, || kv_store_get(&[json!("tgt")])),
            small
        );

        // Delete one full entry to reclaim 65_541 bytes.
        let deleted = run_in_tenant(tenant, || kv_store_del(&[json!("k0000")]));
        assert_eq!(deleted, max_val);

        // Overwrite now fits within the tenant byte budget.
        let accepted = run_in_tenant(tenant, || kv_store_put(&[json!("tgt"), large.clone()]));
        assert_eq!(accepted, large);

        // Clear tenant reclaims all bytes so subsequent puts succeed.
        clear_tenant(tenant);
        assert_eq!(
            run_in_tenant(tenant, || kv_store_get(&[json!("tgt")])),
            Value::Null
        );
        assert_eq!(
            run_in_tenant(tenant, || kv_store_put(&[json!("fresh"), max_val.clone()])),
            max_val
        );
    }

    #[test]
    fn tenant_kv_enforces_global_byte_cap() {
        let _test_guard = TEST_LOCK.lock();
        let tenants = [
            "kv-global-0",
            "kv-global-1",
            "kv-global-2",
            "kv-global-3",
            "kv-global-4",
            "kv-global-5",
            "kv-global-6",
            "kv-global-7",
            "kv-global-8",
        ];
        let _cleanup = TenantCleanup(&tenants);

        let max_val = Value::String("g".repeat(MAX_KV_VALUE_BYTES - KV_VALUE_NODE_OVERHEAD_BYTES));

        // 8 tenants * 255 entries * 65_541 bytes = 133_703_640 bytes (514_088 bytes left).
        for tenant in &tenants[..8] {
            for i in 0..255 {
                let key = json!(format!("k{i:04}"));
                let out = run_in_tenant(tenant, || kv_store_put(&[key, max_val.clone()]));
                assert_eq!(out, max_val);
            }
        }

        // 7 more entries fit in the 9th tenant (458_787 bytes; 55_301 bytes left globally).
        for i in 0..7 {
            let key = json!(format!("k{i:04}"));
            let out = run_in_tenant(tenants[8], || kv_store_put(&[key, max_val.clone()]));
            assert_eq!(out, max_val);
        }

        // 8th entry in the 9th tenant hits MAX_GLOBAL_KV_BYTES despite low per-tenant usage.
        let before = overflow_count();
        let refused = run_in_tenant(tenants[8], || {
            kv_store_put(&[json!("k0007"), max_val.clone()])
        });
        assert_eq!(refused, Value::Null);
        assert_eq!(overflow_count(), before + 1);

        // Clearing one tenant frees global capacity so the put succeeds.
        clear_tenant(tenants[0]);
        let accepted = run_in_tenant(tenants[8], || {
            kv_store_put(&[json!("k0007"), max_val.clone()])
        });
        assert_eq!(accepted, max_val);
    }
}
