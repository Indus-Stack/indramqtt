//! Standard rule SQL evaluation helpers.
//!
//! Evaluates standard-dialect `SELECT` projections and `FOREACH` expansions
//! with nested `payload.*` paths, dotted aliases in declaration order,
//! raw-string bare `payload` references, plain payload preservation under
//! `SELECT *`, and structured evaluation error propagation.

use broker_protocol::Topic;
use bytes::Bytes;
use rekuiper_sql::{Evaluator, Expr, SelectStmt};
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

/// Maximum number of distinct state keys retained per stateful rule.
pub const MAX_STATE_KEYS: usize = rekuiper_sql::RuleState::MAX_STATE_KEYS;

/// Maximum estimated state size in bytes retained per stateful rule (4 MiB).
/// Guards against single-key growth in `acc_collect`, `acc_distinct_collect`,
/// `distinct_acc`, `acc_map_agg`, and `lag`.
pub const MAX_STATE_BYTES: usize = 4 * 1024 * 1024;

/// Per-rule bounded analytic state with a fail-loud cap latch.
///
/// Once either [`MAX_STATE_KEYS`] or [`MAX_STATE_BYTES`] is exceeded, the
/// state map is cleared immediately to reclaim memory and `cap_error` is
/// latched so every subsequent evaluation fails loudly (incrementing
/// `failed` / `exception`) instead of returning silently truncated numbers.
/// Replacing the rule SQL, deleting the rule, deleting the tenant, or
/// restarting the broker discards this entry.
pub(crate) struct BoundedAnalyticState {
    pub(crate) inner: rekuiper_sql::RuleState,
    pub(crate) cap_error: Option<String>,
}

impl BoundedAnalyticState {
    pub(crate) fn new() -> Self {
        Self {
            inner: rekuiper_sql::RuleState::new(),
            cap_error: None,
        }
    }

    pub(crate) fn check_and_latch(&mut self) -> Result<(), String> {
        if let Some(err) = self.cap_error.as_ref() {
            return Err(err.clone());
        }
        let (keys, bytes) = {
            let guard = self.inner.state.read();
            let keys = guard.len();
            let bytes: usize = guard
                .iter()
                .map(|(k, v)| k.len().saturating_add(estimate_value_bytes(v)))
                .fold(0usize, usize::saturating_add);
            (keys, bytes)
        };
        let err = if keys > MAX_STATE_KEYS {
            Some(format!(
                "stateful rule exceeded state key cap ({keys} > {MAX_STATE_KEYS})"
            ))
        } else if bytes > MAX_STATE_BYTES {
            Some(format!(
                "stateful rule exceeded state memory cap ({bytes} > {MAX_STATE_BYTES} bytes)"
            ))
        } else {
            None
        };
        if let Some(msg) = err {
            self.inner.state.write().clear();
            self.cap_error = Some(msg.clone());
            tracing::warn!(error = %msg, "stateful rule hit state limit; cleared state and latched error");
            return Err(msg);
        }
        Ok(())
    }
}

/// Fast, allocation-free estimate of a JSON value's memory footprint in bytes.
pub(crate) fn estimate_value_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 8,
        Value::Bool(_) => 8,
        Value::Number(_) => 16,
        Value::String(s) => s.len().saturating_add(24),
        Value::Array(items) => items
            .iter()
            .map(estimate_value_bytes)
            .fold(24usize, usize::saturating_add),
        Value::Object(map) => map
            .iter()
            .map(|(k, v)| {
                k.len()
                    .saturating_add(24)
                    .saturating_add(estimate_value_bytes(v))
            })
            .fold(24usize, usize::saturating_add),
    }
}

/// Evaluate one standard-dialect `SELECT` statement against one record.
///
/// Returns `Ok(None)` when `WHERE` filters the row out or division by zero
/// drops the row, `Ok(Some(row))` on match, or `Err(msg)` when a function
/// raises a runtime evaluation error or hits the per-rule state cap.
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
        let projected =
            Evaluator::eval_select_filtered_stateful_fallible(stmt, record, &state.inner)?;
        if stdlib::current_eval_failed() {
            return Err(eval_error_message());
        }
        state.check_and_latch()?;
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
