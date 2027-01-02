//! Standard rule SQL evaluation helpers.
//!
//! Evaluates standard-dialect `SELECT` projections and `FOREACH` expansions
//! with nested `payload.*` paths, dotted aliases in declaration order,
//! raw-string bare `payload` references, plain payload preservation under
//! `SELECT *`, and structured evaluation error propagation.

use broker_protocol::Topic;
use bytes::Bytes;
use rekuiper_sql::{BinaryOperator, Evaluator, Expr, SelectStmt, UnaryOperator};
use serde_json::{Map, Value};

use crate::std_eval_expr::{
    eval_std_bool, eval_std_expr, expr_output_path, has_later_nested_write_under,
    uses_engine_select, ExprEvalOutcome,
};
pub(crate) use crate::std_eval_sql::{eval_expr_val, EvalVal};
use crate::stdlib;

/// Result of running one rule against one ingress message.
pub(crate) enum RuleEvalOutcome {
    /// Rule matched and produced one or more output rows.
    Rows(Vec<Bytes>),
    /// Rule produced no output (for example `WHERE false` or empty `FOREACH`).
    NoResult,
    /// Rule evaluation raised a runtime error (for example function `badarg`).
    Exception,
}

/// Return the active evaluation error message, or a default error string.
pub(crate) fn eval_error_message() -> String {
    stdlib::current_eval_error().unwrap_or_else(|| "rule evaluation failed".to_string())
}

/// Strip injected message keys from a `SELECT *` expansion so it projects
/// only payload fields. Preserve `payload` when the input is not a JSON
/// object, and keep any key named explicitly by the select list.
pub(crate) fn strip_injected_keys(
    row: &mut Map<String, Value>,
    has_wildcard: bool,
    explicit_keys: &[String],
    injected: &[String],
    preserve_payload: bool,
) {
    if !has_wildcard {
        return;
    }
    row.retain(|key, _| {
        !injected.contains(key)
            || explicit_keys.contains(key)
            || (preserve_payload && key == "payload")
    });
}

/// Build an evaluation record for dry-run rule testing (`try_evaluate`).
///
/// Returns `(record, injected_keys, raw_payload, payload_is_object)`.
pub(crate) fn prepare_value_record(
    topic: &Topic,
    payload: &Value,
) -> (Map<String, Value>, Vec<String>, Option<String>, bool) {
    let mut injected = Vec::new();
    let (mut record, raw_payload, payload_is_object) = match payload {
        Value::Object(map) => {
            let mut rec = map.clone();
            let raw = match rec.get("payload") {
                Some(Value::String(s)) => {
                    let raw_copy = s.clone();
                    if let Ok(decoded @ (Value::Object(_) | Value::Array(_))) =
                        serde_json::from_str::<Value>(&raw_copy)
                    {
                        rec.insert("payload".to_string(), decoded);
                    }
                    Some(raw_copy)
                }
                None => {
                    let raw_json = serde_json::to_string(payload).ok();
                    rec.insert("payload".to_string(), payload.clone());
                    injected.push("payload".to_string());
                    raw_json
                }
                Some(_) => None,
            };
            (rec, raw, true)
        }
        Value::String(s) => {
            let mut rec = Map::new();
            let val = match serde_json::from_str::<Value>(s) {
                Ok(decoded @ (Value::Object(_) | Value::Array(_))) => decoded,
                _ => Value::String(s.clone()),
            };
            rec.insert("payload".to_string(), val);
            injected.push("payload".to_string());
            (rec, Some(s.clone()), false)
        }
        other => {
            let mut rec = Map::new();
            rec.insert("payload".to_string(), other.clone());
            injected.push("payload".to_string());
            (rec, None, false)
        }
    };
    if !record.contains_key("topic") {
        record.insert(
            "topic".to_string(),
            Value::String(topic.as_str().to_string()),
        );
        injected.push("topic".to_string());
    }
    crate::std_foreach::inject_std_context(&mut record, &mut injected, "dry-run");
    (record, injected, raw_payload, payload_is_object)
}

/// Insert `value` at `path` inside `map`.
///
/// When an intermediate key already holds a JSON object, merge into it.
/// When an intermediate key holds a non-object value, overwrite it with a
/// new JSON object.
pub(crate) fn set_nested_path(map: &mut Map<String, Value>, path: &[&str], value: Value) {
    let Some((&first, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        map.insert(first.to_string(), value);
        return;
    }
    let entry = map
        .entry(first.to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    if !entry.is_object() {
        *entry = Value::Object(Map::new());
    }
    if let Value::Object(child) = entry {
        set_nested_path(child, rest, value);
    }
}

/// Returns `true` when `stmt` uses any stateful analytic function, including
/// `changed_cols` (which `rekuiper_sql::Evaluator::stmt_has_analytic` omits).
pub(crate) fn stmt_has_stateful_fn(stmt: &SelectStmt) -> bool {
    Evaluator::stmt_has_analytic(stmt)
        || stmt.fields.iter().any(expr_has_changed_cols)
        || stmt
            .where_clause
            .as_ref()
            .is_some_and(expr_has_changed_cols)
}

fn expr_has_changed_cols(expr: &Expr) -> bool {
    match expr {
        Expr::Call { name, args } => {
            name.eq_ignore_ascii_case("changed_cols") || args.iter().any(expr_has_changed_cols)
        }
        Expr::Over {
            call,
            partition_by,
            when,
        } => {
            expr_has_changed_cols(call)
                || partition_by.as_deref().is_some_and(expr_has_changed_cols)
                || when.as_deref().is_some_and(expr_has_changed_cols)
        }
        Expr::BinaryOp { left, right, .. } => {
            expr_has_changed_cols(left) || expr_has_changed_cols(right)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::FieldAccess { parent: expr, .. } => expr_has_changed_cols(expr),
        Expr::Index { base, index } => expr_has_changed_cols(base) || expr_has_changed_cols(index),
        Expr::Slice { base, lo, hi } => {
            expr_has_changed_cols(base)
                || lo.as_deref().is_some_and(expr_has_changed_cols)
                || hi.as_deref().is_some_and(expr_has_changed_cols)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_has_changed_cols(expr) || expr_has_changed_cols(low) || expr_has_changed_cols(high)
        }
        Expr::InList { expr, list, .. } => {
            expr_has_changed_cols(expr) || list.iter().any(expr_has_changed_cols)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(expr_has_changed_cols)
                || when_clauses
                    .iter()
                    .any(|(c, r)| expr_has_changed_cols(c) || expr_has_changed_cols(r))
                || else_clause.as_deref().is_some_and(expr_has_changed_cols)
        }
        Expr::WildcardModified { replace, .. } => {
            replace.iter().any(|(e, _)| expr_has_changed_cols(e))
        }
        Expr::Wildcard | Expr::Identifier(_) | Expr::Literal(_) => false,
    }
}

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Maximum number of distinct state keys retained per stateful rule.
/// Set one below `rekuiper_sql::RuleState::MAX_STATE_KEYS` (10,000) so the
/// 10,000th distinct key is caught and latched here before `insert_bounded`
/// can silently evict an existing key.
pub const MAX_STATE_KEYS: usize = rekuiper_sql::RuleState::MAX_STATE_KEYS - 1;

/// Maximum estimated state size in bytes retained per stateful rule (1 MiB).
pub const MAX_RULE_STATE_BYTES: usize = 1024 * 1024;

/// Maximum estimated state size in bytes retained per tenant across all rules (8 MiB).
pub const MAX_TENANT_STATE_BYTES: usize = 8 * 1024 * 1024;

/// Maximum estimated state size in bytes retained across the whole broker (64 MiB).
pub const MAX_BROKER_STATE_BYTES: usize = 64 * 1024 * 1024;

/// Small-rule threshold (64 KiB). When a tenant or broker memory cap is full,
/// rules holding at most this much state continue uninterrupted and are never
/// cleared or poisoned by another rule's memory pressure.
pub const SMALL_RULE_STATE_BYTES: usize = 64 * 1024;

/// Conservative expansion factor from raw JSON bytes to in-memory
/// `serde_json::Value` bytes (e.g. a 2-byte integer occupies 24 bytes).
pub(crate) const JSON_EXPANSION_FACTOR: usize = 12;

/// Maximum number of messages between exact state-byte reconciliations.
/// Bounds synthetic expansion inside a rule (such as `repeat(...)`).
pub(crate) const STATE_RECONCILE_INTERVAL: u32 = 64;

/// Count stateful function calls (`acc_*`, `lag`, `had_changed`, `changed_col`,
/// `changed_cols`) in `stmt` so byte accounting scales with column fan-out.
pub(crate) fn count_stateful_fns(stmt: &SelectStmt) -> usize {
    let mut n = 0usize;
    for field in &stmt.fields {
        count_stateful_expr(field, &mut n);
    }
    if let Some(cond) = stmt.where_clause.as_ref() {
        count_stateful_expr(cond, &mut n);
    }
    n
}

fn count_stateful_expr(expr: &Expr, count: &mut usize) {
    match expr {
        Expr::Call { name, args } => {
            if is_stateful_fn_name(name) {
                *count = count.saturating_add(1);
            }
            for arg in args {
                count_stateful_expr(arg, count);
            }
        }
        Expr::Over {
            call,
            partition_by,
            when,
        } => {
            count_stateful_expr(call, count);
            if let Some(p) = partition_by.as_deref() {
                count_stateful_expr(p, count);
            }
            if let Some(w) = when.as_deref() {
                count_stateful_expr(w, count);
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            count_stateful_expr(left, count);
            count_stateful_expr(right, count);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::FieldAccess { parent: expr, .. } => count_stateful_expr(expr, count),
        Expr::Index { base, index } => {
            count_stateful_expr(base, count);
            count_stateful_expr(index, count);
        }
        Expr::Slice { base, lo, hi } => {
            count_stateful_expr(base, count);
            if let Some(l) = lo.as_deref() {
                count_stateful_expr(l, count);
            }
            if let Some(h) = hi.as_deref() {
                count_stateful_expr(h, count);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            count_stateful_expr(expr, count);
            count_stateful_expr(low, count);
            count_stateful_expr(high, count);
        }
        Expr::InList { expr, list, .. } => {
            count_stateful_expr(expr, count);
            for item in list {
                count_stateful_expr(item, count);
            }
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op) = operand.as_deref() {
                count_stateful_expr(op, count);
            }
            for (c, r) in when_clauses {
                count_stateful_expr(c, count);
                count_stateful_expr(r, count);
            }
            if let Some(el) = else_clause.as_deref() {
                count_stateful_expr(el, count);
            }
        }
        Expr::WildcardModified { replace, .. } => {
            for (e, _) in replace {
                count_stateful_expr(e, count);
            }
        }
        Expr::Wildcard | Expr::Identifier(_) | Expr::Literal(_) => {}
    }
}

/// Returns `true` when any stateful function argument contains a derived
/// expression (anything other than a plain identifier, field access path,
/// wildcard, or literal). Derived arguments such as `pad(v, width)` or
/// `repeat(v, n)` can expand a tiny input message into megabytes of state, so
/// rules with derived arguments recount exact state bytes on every message.
pub(crate) fn stmt_has_derived_stateful_arg(stmt: &SelectStmt) -> bool {
    stmt.fields.iter().any(expr_has_derived_stateful_arg)
        || stmt
            .where_clause
            .as_ref()
            .is_some_and(expr_has_derived_stateful_arg)
}

const MAX_TRIVIAL_LITERAL_BYTES: usize = 64;

fn is_trivial_stateful_arg(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(_) | Expr::Wildcard => true,
        Expr::Literal(Value::Null | Value::Bool(_) | Value::Number(_)) => true,
        Expr::Literal(Value::String(s)) => s.len() <= MAX_TRIVIAL_LITERAL_BYTES,
        Expr::Literal(Value::Array(_) | Value::Object(_)) => false,
        Expr::FieldAccess { parent, .. } => is_trivial_stateful_arg(parent),
        Expr::UnaryOp {
            op: UnaryOperator::Neg | UnaryOperator::Not,
            expr,
        } => is_trivial_stateful_arg(expr),
        Expr::BinaryOp {
            left,
            op:
                BinaryOperator::Sub
                | BinaryOperator::Mul
                | BinaryOperator::Div
                | BinaryOperator::Mod
                | BinaryOperator::Eq
                | BinaryOperator::Neq
                | BinaryOperator::Lt
                | BinaryOperator::Lte
                | BinaryOperator::Gt
                | BinaryOperator::Gte
                | BinaryOperator::And
                | BinaryOperator::Or,
            right,
        } => is_trivial_stateful_arg(left) && is_trivial_stateful_arg(right),
        // Keep `BinaryOperator::Add` (can concatenate strings in some dialects),
        // function calls (`pad`, `repeat`, etc.), and other expressions non-trivial
        // so exact state-byte recount runs on every message.
        _ => false,
    }
}

fn expr_has_derived_stateful_arg(expr: &Expr) -> bool {
    match expr {
        Expr::Call { name, args } => {
            if is_stateful_fn_name(name) && args.iter().any(|arg| !is_trivial_stateful_arg(arg)) {
                return true;
            }
            args.iter().any(expr_has_derived_stateful_arg)
        }
        Expr::Over {
            call,
            partition_by,
            when,
        } => {
            partition_by
                .as_deref()
                .is_some_and(|p| !is_trivial_stateful_arg(p))
                || expr_has_derived_stateful_arg(call)
                || partition_by
                    .as_deref()
                    .is_some_and(expr_has_derived_stateful_arg)
                || when.as_deref().is_some_and(expr_has_derived_stateful_arg)
        }
        Expr::BinaryOp { left, right, .. } => {
            expr_has_derived_stateful_arg(left) || expr_has_derived_stateful_arg(right)
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::FieldAccess { parent: expr, .. } => expr_has_derived_stateful_arg(expr),
        Expr::Index { base, index } => {
            expr_has_derived_stateful_arg(base) || expr_has_derived_stateful_arg(index)
        }
        Expr::Slice { base, lo, hi } => {
            expr_has_derived_stateful_arg(base)
                || lo.as_deref().is_some_and(expr_has_derived_stateful_arg)
                || hi.as_deref().is_some_and(expr_has_derived_stateful_arg)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_has_derived_stateful_arg(expr)
                || expr_has_derived_stateful_arg(low)
                || expr_has_derived_stateful_arg(high)
        }
        Expr::InList { expr, list, .. } => {
            expr_has_derived_stateful_arg(expr) || list.iter().any(expr_has_derived_stateful_arg)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand
                .as_deref()
                .is_some_and(expr_has_derived_stateful_arg)
                || when_clauses.iter().any(|(c, r)| {
                    expr_has_derived_stateful_arg(c) || expr_has_derived_stateful_arg(r)
                })
                || else_clause
                    .as_deref()
                    .is_some_and(expr_has_derived_stateful_arg)
        }
        Expr::WildcardModified { replace, .. } => replace
            .iter()
            .any(|(e, _)| expr_has_derived_stateful_arg(e)),
        Expr::Wildcard | Expr::Identifier(_) | Expr::Literal(_) => false,
    }
}

#[inline]
fn is_stateful_fn_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "acc_avg"
            | "acc_count"
            | "acc_map_agg"
            | "acc_max"
            | "acc_max_by"
            | "acc_min"
            | "acc_min_by"
            | "acc_sum"
            | "changed_col"
            | "had_changed"
            | "lag"
            | "changed_cols"
            | "acc_collect"
            | "acc_distinct_collect"
            | "distinct_acc"
    )
}

/// Shared per-tenant and broker-wide byte counters for stateful rule state.
#[derive(Default)]
pub(crate) struct StateByteAccounting {
    global_bytes: Arc<AtomicUsize>,
    tenants: parking_lot::RwLock<HashMap<String, Arc<AtomicUsize>>>,
}

impl StateByteAccounting {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn global_bytes(&self) -> usize {
        self.global_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn tenant_bytes(&self, tenant: &str) -> usize {
        self.tenants
            .read()
            .get(tenant)
            .map(|c| c.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    pub(crate) fn handles(&self, tenant: &str) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
        if let Some(t) = self.tenants.read().get(tenant).cloned() {
            return (t, self.global_bytes.clone());
        }
        let mut map = self.tenants.write();
        let t = map
            .entry(tenant.to_string())
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
            .clone();
        (t, self.global_bytes.clone())
    }
}

/// Per-rule bounded analytic state with amortized O(1) accounting and a
/// fail-loud cap latch.
///
/// Tracks `tracked_bytes` against three ceilings:
/// - [`MAX_RULE_STATE_BYTES`] (1 MiB per rule)
/// - [`MAX_TENANT_STATE_BYTES`] (8 MiB per tenant)
/// - [`MAX_BROKER_STATE_BYTES`] (64 MiB broker-wide)
///
/// On cap exceedance (key count or any byte ceiling), the rule state map is
/// cleared immediately, `tracked_bytes` is subtracted from tenant and global
/// counters, and `cap_error` is latched so every subsequent evaluation fails
/// loudly (incrementing `failed` / `exception`) instead of returning silently
/// truncated numbers. On [`Drop`], remaining `tracked_bytes` are reclaimed.
pub(crate) struct BoundedAnalyticState {
    pub(crate) inner: rekuiper_sql::RuleState,
    pub(crate) cap_error: Option<String>,
    pub(crate) tracked_bytes: usize,
    pub(crate) unreconciled_bytes: usize,
    pub(crate) msgs_since_reconcile: u32,
    pub(crate) stateful_fn_count: usize,
    pub(crate) has_derived_stateful_arg: bool,
    tenant_counter: Arc<AtomicUsize>,
    global_counter: Arc<AtomicUsize>,
}

impl std::fmt::Debug for BoundedAnalyticState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundedAnalyticState")
            .field("tracked_bytes", &self.tracked_bytes)
            .field("stateful_fn_count", &self.stateful_fn_count)
            .field("has_derived_stateful_arg", &self.has_derived_stateful_arg)
            .field("cap_error", &self.cap_error)
            .finish()
    }
}

impl Drop for BoundedAnalyticState {
    fn drop(&mut self) {
        self.release_tracked();
    }
}

impl BoundedAnalyticState {
    pub(crate) fn new(
        tenant_counter: Arc<AtomicUsize>,
        global_counter: Arc<AtomicUsize>,
        stateful_fn_count: usize,
        has_derived_stateful_arg: bool,
    ) -> Self {
        Self {
            inner: rekuiper_sql::RuleState::new(),
            cap_error: None,
            tracked_bytes: 0,
            unreconciled_bytes: 0,
            msgs_since_reconcile: 0,
            stateful_fn_count: stateful_fn_count.max(1),
            has_derived_stateful_arg,
            tenant_counter,
            global_counter,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_isolated() -> Self {
        Self::new(
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            1,
            false,
        )
    }

    fn release_tracked(&mut self) {
        if self.tracked_bytes > 0 {
            let released = self.tracked_bytes;
            self.tracked_bytes = 0;
            subtract_sat(&self.tenant_counter, released);
            subtract_sat(&self.global_counter, released);
        }
        self.unreconciled_bytes = 0;
        self.msgs_since_reconcile = 0;
    }

    fn apply_delta(&self, old_bytes: usize, new_bytes: usize) {
        if new_bytes >= old_bytes {
            let delta = new_bytes - old_bytes;
            self.tenant_counter.fetch_add(delta, Ordering::Relaxed);
            self.global_counter.fetch_add(delta, Ordering::Relaxed);
        } else {
            let delta = old_bytes - new_bytes;
            subtract_sat(&self.tenant_counter, delta);
            subtract_sat(&self.global_counter, delta);
        }
    }

    fn recount_bytes(&self) -> usize {
        let guard = self.inner.state.read();
        guard
            .iter()
            .map(|(k, v)| {
                k.len()
                    .saturating_add(48)
                    .saturating_add(estimate_value_bytes(v))
            })
            .fold(0usize, usize::saturating_add)
    }

    pub(crate) fn check_and_latch(&mut self, msg_bytes: usize) -> Result<(), String> {
        if let Some(err) = self.cap_error.as_ref() {
            return Err(err.clone());
        }
        let keys = self.inner.state.read().len();
        if keys > MAX_STATE_KEYS {
            let msg = format!("stateful rule exceeded state key cap ({keys} > {MAX_STATE_KEYS})");
            self.inner.state.write().clear();
            self.release_tracked();
            self.cap_error = Some(msg.clone());
            tracing::warn!(error = %msg, "stateful rule hit key limit; cleared state and latched error");
            return Err(msg);
        }
        let added_bound = msg_bytes
            .saturating_add(64)
            .saturating_mul(JSON_EXPANSION_FACTOR)
            .saturating_mul(self.stateful_fn_count.max(1));
        self.unreconciled_bytes = self.unreconciled_bytes.saturating_add(added_bound);
        self.msgs_since_reconcile = self.msgs_since_reconcile.saturating_add(1);

        let needs_reconcile = self.has_derived_stateful_arg
            || self.tracked_bytes == 0
            || self.tracked_bytes.saturating_add(self.unreconciled_bytes) > MAX_RULE_STATE_BYTES
            || self
                .tenant_counter
                .load(Ordering::Relaxed)
                .saturating_add(self.unreconciled_bytes)
                > MAX_TENANT_STATE_BYTES
            || self
                .global_counter
                .load(Ordering::Relaxed)
                .saturating_add(self.unreconciled_bytes)
                > MAX_BROKER_STATE_BYTES
            || self.msgs_since_reconcile >= STATE_RECONCILE_INTERVAL;

        if !needs_reconcile {
            return Ok(());
        }

        let new_bytes = self.recount_bytes();
        let old_bytes = self.tracked_bytes;
        self.apply_delta(old_bytes, new_bytes);
        self.tracked_bytes = new_bytes;
        self.unreconciled_bytes = 0;
        self.msgs_since_reconcile = 0;

        let tenant_total = self.tenant_counter.load(Ordering::Relaxed);
        let global_total = self.global_counter.load(Ordering::Relaxed);
        // Only the rule's own 1 MiB ceiling latches permanently.
        if new_bytes > MAX_RULE_STATE_BYTES {
            let msg = format!(
                "stateful rule exceeded rule memory cap ({new_bytes} > {MAX_RULE_STATE_BYTES} bytes)"
            );
            self.inner.state.write().clear();
            self.release_tracked();
            self.cap_error = Some(msg.clone());
            tracing::warn!(error = %msg, "stateful rule hit memory limit; cleared state and latched error");
            return Err(msg);
        }
        // Tenant/broker pressure never poisons small rules and never latches
        // permanently: large rules reset temporarily and resume once memory frees.
        if tenant_total > MAX_TENANT_STATE_BYTES && new_bytes > SMALL_RULE_STATE_BYTES {
            let msg = format!(
                "stateful rule temporarily reset due to tenant memory cap ({tenant_total} > {MAX_TENANT_STATE_BYTES} bytes)"
            );
            self.inner.state.write().clear();
            self.release_tracked();
            tracing::warn!(error = %msg, "stateful rule reset due to tenant memory pressure");
            return Err(msg);
        }
        if global_total > MAX_BROKER_STATE_BYTES && new_bytes > SMALL_RULE_STATE_BYTES {
            let msg = format!(
                "stateful rule temporarily reset due to broker memory cap ({global_total} > {MAX_BROKER_STATE_BYTES} bytes)"
            );
            self.inner.state.write().clear();
            self.release_tracked();
            tracing::warn!(error = %msg, "stateful rule reset due to broker memory pressure");
            return Err(msg);
        }
        Ok(())
    }
}

fn subtract_sat(counter: &AtomicUsize, amount: usize) {
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        let next = cur.saturating_sub(amount);
        match counter.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
}

/// Fast, allocation-free estimate of a 64-bit `serde_json::Value` footprint in bytes.
pub(crate) fn estimate_value_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) => 24,
        Value::String(s) => 24usize.saturating_add(s.len()),
        Value::Array(items) => items
            .iter()
            .map(estimate_value_bytes)
            .fold(24usize, usize::saturating_add),
        Value::Object(map) => map
            .iter()
            .map(|(k, v)| {
                48usize
                    .saturating_add(k.len())
                    .saturating_add(estimate_value_bytes(v))
            })
            .fold(24usize, usize::saturating_add),
    }
}

/// Evaluate one standard-dialect `SELECT` statement against one record.
///
/// Returns `Ok(None)` when `WHERE` filters the row out or division by zero
/// drops the row, `Ok(Some(row))` on match, or `Err(msg)` when a function
/// raises a runtime evaluation error or hits the per-rule/tenant/broker state cap.
#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_std_select(
    stmt: &SelectStmt,
    record: &Map<String, Value>,
    raw_payload: Option<&str>,
    injected: &[String],
    has_wildcard: bool,
    explicit_keys: &[String],
    payload_is_object: bool,
    analytic_state: Option<&mut BoundedAnalyticState>,
    msg_bytes: usize,
) -> Result<Option<Value>, String> {
    if crate::std_eval_sql::can_eval(stmt) {
        return crate::std_eval_sql::eval_std_select(
            stmt,
            record,
            raw_payload,
            injected,
            has_wildcard,
            explicit_keys,
            payload_is_object,
        );
    }
    if let Some(state) = analytic_state {
        if let Some(err) = state.cap_error.as_ref() {
            return Err(err.clone());
        }
        let eval_res =
            Evaluator::eval_select_filtered_stateful_fallible(stmt, record, &state.inner);
        let stdlib_failed = stdlib::current_eval_failed();
        state.check_and_latch(msg_bytes)?;
        let projected = eval_res?;
        if stdlib_failed {
            return Err(eval_error_message());
        }
        let _ = payload_is_object;
        return Ok(projected.map(|row| {
            let mut map: Map<String, Value> = row.into_iter().collect();
            strip_injected_keys(&mut map, has_wildcard, explicit_keys, injected, false);
            Value::Object(map)
        }));
    }
    if uses_engine_select(stmt) {
        let projected = Evaluator::eval_select(stmt, record);
        if stdlib::current_eval_failed() {
            return Err(eval_error_message());
        }
        let _ = payload_is_object;
        return Ok(projected.map(|row| {
            let mut map: Map<String, Value> = row.into_iter().collect();
            strip_injected_keys(&mut map, has_wildcard, explicit_keys, injected, false);
            Value::Object(map)
        }));
    }
    let _ = payload_is_object;
    if let Some(cond) = stmt.where_clause.as_ref() {
        let passed = eval_std_bool(cond, record, raw_payload);
        if stdlib::current_eval_failed() {
            return Err(eval_error_message());
        }
        if !passed {
            return Ok(None);
        }
    }
    let mut out = Map::new();
    for (idx, field) in stmt.fields.iter().enumerate() {
        if matches!(field, Expr::Wildcard) {
            for (key, value) in record {
                if !injected.contains(key) || explicit_keys.contains(key) {
                    out.insert(key.clone(), value.clone());
                }
            }
            continue;
        }
        let allow_bare_payload = if matches!(field, Expr::Identifier(name) if name == "payload") {
            let root_key = stmt
                .field_aliases
                .get(idx)
                .and_then(|a| a.as_deref())
                .and_then(|a| a.split('.').next())
                .unwrap_or("payload");
            has_later_nested_write_under(stmt, idx, root_key)
        } else {
            true
        };
        let value = match eval_std_expr(field, record, raw_payload, allow_bare_payload)? {
            ExprEvalOutcome::Value(v) => v,
            ExprEvalOutcome::NoResult => return Ok(None),
        };
        if stdlib::current_eval_failed() {
            return Err(eval_error_message());
        }
        if let Some(alias) = stmt.field_aliases.get(idx).and_then(|a| a.as_deref()) {
            let segs: Vec<&str> = alias.split('.').collect();
            set_nested_path(&mut out, &segs, value);
        } else if matches!(field, Expr::FieldAccess { .. }) {
            let path = expr_output_path(field, idx);
            let segs: Vec<&str> = path.iter().map(String::as_str).collect();
            set_nested_path(&mut out, &segs, value);
        } else {
            let key = Evaluator::select_field_name_at(stmt, idx);
            out.insert(key, value);
        }
    }
    Ok(Some(Value::Object(out)))
}
