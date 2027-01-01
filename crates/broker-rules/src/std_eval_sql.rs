//! Dedicated evaluator for standard-dialect rule SQL (`EvalVal::Undefined`
//! vs `Defined`, sequential `SELECT` scope, `WHERE`-after-`SELECT`,
//! range/array literals, `DIV`/`MOD`, string `+`, and SQL `is_null`).

use crate::std_path::{
    self, AliasSegment, AliasTarget, STD_ARRAY_CALL, STD_RANGE_CALL, STD_RANGE_INDEX_CALL,
};
use crate::stdlib::{MAX_STDLIB_ARRAY_ELEMS, MAX_STDLIB_STRING_BYTES};
use rekuiper_sql::{BinaryOperator, Evaluator, Expr, SelectStmt, UnaryOperator};
use serde_json::{Map, Value};
use std::sync::LazyLock;

static EMPTY_RECORD: LazyLock<Map<String, Value>> = LazyLock::new(Map::new);

/// Three-state value distinguishing absent fields (`Undefined`) from explicit
/// JSON `null` (`Defined(Value::Null)`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum EvalVal {
    Undefined,
    Defined(Value),
}

enum EvalErr {
    Error(String),
    Abort,
}

impl From<String> for EvalErr {
    fn from(msg: String) -> Self {
        Self::Error(msg)
    }
}

impl EvalVal {
    pub(crate) fn into_json_value(self) -> Value {
        match self {
            EvalVal::Undefined => Value::Null,
            EvalVal::Defined(v) => v,
        }
    }

    fn as_bool(&self) -> Option<bool> {
        match self {
            EvalVal::Defined(Value::Bool(b)) => Some(*b),
            _ => None,
        }
    }
}

pub(crate) fn eval_expr_val(expr: &Expr, scope: &Map<String, Value>) -> Result<EvalVal, String> {
    match eval_expr(expr, scope) {
        Ok(v) => {
            if crate::stdlib::current_eval_failed() {
                return Err(crate::std_eval::eval_error_message());
            }
            Ok(v)
        }
        Err(EvalErr::Abort) => Ok(EvalVal::Defined(Value::Null)),
        Err(EvalErr::Error(msg)) => Err(msg),
    }
}

/// Return true when `stmt` is a stateless standard-dialect query for
/// `eval_std_select`.
pub(crate) fn can_eval(stmt: &SelectStmt) -> bool {
    stmt.window.is_none()
        && stmt.group_by.is_empty()
        && stmt.having.is_none()
        && stmt.set_op.is_none()
        && stmt.joins.is_empty()
        && stmt.order_by.is_empty()
        && stmt.limit.is_none()
        && !stmt.fields.iter().any(expr_needs_streaming)
        && !stmt.where_clause.as_ref().is_some_and(expr_needs_streaming)
}

fn expr_needs_streaming(expr: &Expr) -> bool {
    if Evaluator::expr_has_analytic(expr) {
        return true;
    }
    match expr {
        Expr::Call { name, args } => {
            name.eq_ignore_ascii_case("changed_cols")
                || Evaluator::is_aggregate_call(name)
                || args.iter().any(expr_needs_streaming)
        }
        Expr::BinaryOp { left, right, .. } => {
            expr_needs_streaming(left) || expr_needs_streaming(right)
        }
        Expr::UnaryOp { expr, .. } | Expr::IsNull { expr, .. } => expr_needs_streaming(expr),
        Expr::FieldAccess { parent, .. } => expr_needs_streaming(parent),
        Expr::Index { base, index } => expr_needs_streaming(base) || expr_needs_streaming(index),
        Expr::Slice { base, lo, hi } => {
            expr_needs_streaming(base)
                || lo.as_deref().is_some_and(expr_needs_streaming)
                || hi.as_deref().is_some_and(expr_needs_streaming)
        }
        Expr::Between {
            expr, low, high, ..
        } => expr_needs_streaming(expr) || expr_needs_streaming(low) || expr_needs_streaming(high),
        Expr::InList { expr, list, .. } => {
            expr_needs_streaming(expr) || list.iter().any(expr_needs_streaming)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(expr_needs_streaming)
                || when_clauses
                    .iter()
                    .any(|(c, r)| expr_needs_streaming(c) || expr_needs_streaming(r))
                || else_clause.as_deref().is_some_and(expr_needs_streaming)
        }
        Expr::Over { .. } => true,
        Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Identifier(_) | Expr::Literal(_) => {
            false
        }
    }
}

/// Evaluate a standard-dialect `SELECT` statement against `record`.
/// Returns `Ok(None)` when `WHERE` evaluates to non-true, `Ok(Some(val))` on
/// match, or `Err(msg)` on runtime evaluation failure.
pub(crate) fn eval_std_select(
    stmt: &SelectStmt,
    record: &Map<String, Value>,
    raw_payload: Option<&str>,
    injected: &[String],
    has_wildcard: bool,
    explicit_keys: &[String],
    payload_is_object: bool,
) -> Result<Option<Value>, String> {
    match eval_std_select_inner(
        stmt,
        record,
        raw_payload,
        has_wildcard,
        explicit_keys,
        injected,
        payload_is_object,
    ) {
        Ok(v) => Ok(v),
        Err(EvalErr::Abort) => Ok(None),
        Err(EvalErr::Error(msg)) => Err(msg),
    }
}

fn has_later_indexed_write_under(stmt: &SelectStmt, idx: usize, root_key: &str) -> bool {
    let dot_prefix = format!("{root_key}.");
    let brk_prefix = format!("{root_key}[");
    stmt.field_aliases
        .iter()
        .skip(idx + 1)
        .filter_map(|a| a.as_deref())
        .any(|a| (a.starts_with(&dot_prefix) || a.starts_with(&brk_prefix)) && a.contains('['))
}

fn eval_std_select_inner(
    stmt: &SelectStmt,
    record: &Map<String, Value>,
    raw_payload: Option<&str>,
    has_wildcard: bool,
    explicit_keys: &[String],
    injected: &[String],
    payload_is_object: bool,
) -> Result<Option<Value>, EvalErr> {
    if stmt.fields.len() == 1 && stmt.field_aliases.first().is_none_or(|a| a.is_none()) {
        if let Expr::Call { name, .. } = &stmt.fields[0] {
            if name == STD_ARRAY_CALL || name == STD_RANGE_CALL {
                let val = eval_expr(&stmt.fields[0], record)?.into_json_value();
                if let Some(where_expr) = stmt.where_clause.as_ref() {
                    if eval_expr(where_expr, record)?.as_bool() != Some(true) {
                        return Ok(None);
                    }
                }
                return Ok(Some(val));
            }
        }
    }

    let mut scope = record.clone();
    let mut out = Map::new();

    for (idx, expr) in stmt.fields.iter().enumerate() {
        if matches!(expr, Expr::Wildcard) {
            for (k, v) in record {
                let target = AliasTarget {
                    segments: vec![AliasSegment::Field(k.clone())],
                };
                std_path::assign_target(&mut out, &target, v.clone())?;
            }
            continue;
        }
        let alias_opt = stmt.field_aliases.get(idx).and_then(Option::as_deref);
        let root_key = alias_opt
            .and_then(|a| a.split(['.', '[']).next())
            .unwrap_or("payload");
        let use_raw_payload = is_payload_ident(expr)
            && raw_payload.is_some()
            && !matches!(scope.get("payload"), Some(Value::String(_)))
            && !has_later_indexed_write_under(stmt, idx, root_key)
            && (!payload_is_object
                || crate::std_eval_expr::has_later_nested_write_under(stmt, idx, root_key));
        let eval_val = if use_raw_payload {
            EvalVal::Defined(Value::String(raw_payload.unwrap_or_default().to_string()))
        } else {
            let v = eval_expr(expr, &scope)?;
            if crate::stdlib::current_eval_failed() {
                return Err(EvalErr::Error(crate::std_eval::eval_error_message()));
            }
            v
        };
        let target = if let Some(alias_str) = alias_opt {
            std_path::parse_alias_target(alias_str)?
        } else if let Some(derived) = std_path::target_from_expr(expr) {
            derived
        } else {
            AliasTarget {
                segments: vec![AliasSegment::Field(Evaluator::select_field_name_at(
                    stmt, idx,
                ))],
            }
        };
        std_path::assign_target(&mut out, &target, eval_val.clone().into_json_value())?;
        match eval_val {
            EvalVal::Defined(v) => std_path::assign_target(&mut scope, &target, v)?,
            EvalVal::Undefined => {
                if target
                    .segments
                    .iter()
                    .any(|s| matches!(s, AliasSegment::Append | AliasSegment::Prepend))
                {
                    std_path::assign_target(&mut scope, &target, Value::Null)?;
                } else if alias_opt.is_some() {
                    if let [AliasSegment::Field(name)] = target.segments.as_slice() {
                        scope.remove(name);
                    }
                }
            }
        }
    }

    if let Some(where_expr) = stmt.where_clause.as_ref() {
        let passed = eval_expr(where_expr, &scope)?.as_bool() == Some(true);
        if crate::stdlib::current_eval_failed() {
            return Err(EvalErr::Error(crate::std_eval::eval_error_message()));
        }
        if !passed {
            return Ok(None);
        }
    }

    if has_wildcard {
        let preserve_payload = !payload_is_object && crate::stdlib::is_dry_run();
        crate::std_eval::strip_injected_keys(
            &mut out,
            has_wildcard,
            explicit_keys,
            injected,
            preserve_payload,
        );
    }

    Ok(Some(Value::Object(out)))
}

fn is_payload_ident(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(name) if name == "payload")
}

fn decode_payload_on_demand(val: EvalVal, expr: &Expr) -> Result<EvalVal, EvalErr> {
    if is_payload_ident(expr) {
        if let EvalVal::Defined(Value::String(ref s)) = val {
            match serde_json::from_str::<Value>(s) {
                Ok(parsed) => return Ok(EvalVal::Defined(parsed)),
                Err(e) => {
                    let trimmed = s.trim_start();
                    if trimmed.starts_with('{') || trimmed.starts_with('[') {
                        return Err(EvalErr::Error(format!("invalid JSON payload: {e}")));
                    }
                }
            }
        }
    }
    Ok(val)
}

fn as_exact_i64(n: &serde_json::Number) -> Option<i64> {
    n.as_i64()
        .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok()))
}

fn eval_expr(expr: &Expr, scope: &Map<String, Value>) -> Result<EvalVal, EvalErr> {
    match expr {
        Expr::Literal(v) => Ok(EvalVal::Defined(v.clone())),
        Expr::Identifier(name) => Ok(scope
            .get(name)
            .cloned()
            .map(EvalVal::Defined)
            .unwrap_or(EvalVal::Undefined)),
        Expr::FieldAccess { parent, field } => {
            let pval = decode_payload_on_demand(eval_expr(parent, scope)?, parent)?;
            match pval {
                EvalVal::Defined(Value::Object(map)) => Ok(map
                    .get(field)
                    .cloned()
                    .map(EvalVal::Defined)
                    .unwrap_or(EvalVal::Undefined)),
                _ => Ok(EvalVal::Undefined),
            }
        }
        Expr::Index { base, index } => {
            let bval = decode_payload_on_demand(eval_expr(base, scope)?, base)?;
            if matches!(bval, EvalVal::Undefined) {
                return Ok(EvalVal::Undefined);
            }
            let ival = eval_expr(index, scope)?;
            match (bval, ival) {
                (EvalVal::Defined(Value::Object(map)), EvalVal::Defined(Value::String(key))) => {
                    Ok(map
                        .get(&key)
                        .cloned()
                        .map(EvalVal::Defined)
                        .unwrap_or(EvalVal::Undefined))
                }
                (EvalVal::Defined(Value::Array(arr)), EvalVal::Defined(Value::Number(num))) => {
                    let Some(idx) = as_exact_i64(&num) else {
                        return Ok(EvalVal::Defined(Value::Null));
                    };
                    let item = if idx >= 0 {
                        arr.get(idx as usize).cloned()
                    } else {
                        arr.len()
                            .checked_sub(idx.unsigned_abs() as usize)
                            .and_then(|i| arr.get(i))
                            .cloned()
                    };
                    Ok(EvalVal::Defined(item.unwrap_or(Value::Null)))
                }
                _ => Ok(EvalVal::Defined(Value::Null)),
            }
        }
        Expr::Slice { base, lo, hi } => {
            let bval = decode_payload_on_demand(eval_expr(base, scope)?, base)?;
            let EvalVal::Defined(Value::Array(arr)) = bval else {
                return Ok(EvalVal::Defined(Value::Null));
            };
            let len = arr.len() as isize;
            let resolve = |e: Option<&Expr>, default: isize| -> Result<isize, EvalErr> {
                let Some(ex) = e else { return Ok(default) };
                let EvalVal::Defined(Value::Number(n)) = eval_expr(ex, scope)? else {
                    return Ok(default);
                };
                let v = as_exact_i64(&n).unwrap_or(default as i64) as isize;
                Ok(if v < 0 { len + v } else { v })
            };
            let start = resolve(lo.as_deref(), 0)?.clamp(0, len) as usize;
            let end = resolve(hi.as_deref(), len)?.clamp(0, len) as usize;
            if start >= end {
                Ok(EvalVal::Defined(Value::Array(Vec::new())))
            } else {
                Ok(EvalVal::Defined(Value::Array(arr[start..end].to_vec())))
            }
        }
        Expr::UnaryOp { op, expr } => {
            let val = eval_expr(expr, scope)?;
            match op {
                UnaryOperator::Not => match val {
                    EvalVal::Defined(Value::Bool(b)) => Ok(EvalVal::Defined(Value::Bool(!b))),
                    _ => Ok(EvalVal::Defined(Value::Null)),
                },
                UnaryOperator::Neg => match val {
                    EvalVal::Defined(Value::Number(n)) => {
                        if let Some(i) = n.as_i64() {
                            let res = i
                                .checked_neg()
                                .map(Value::from)
                                .unwrap_or_else(|| serde_json::json!(-(i as f64)));
                            Ok(EvalVal::Defined(res))
                        } else if let Some(f) = n.as_f64() {
                            Ok(EvalVal::Defined(serde_json::json!(-f)))
                        } else {
                            Ok(EvalVal::Defined(Value::Null))
                        }
                    }
                    _ => Ok(EvalVal::Defined(Value::Null)),
                },
            }
        }
        Expr::BinaryOp { left, op, right } => eval_binary_op(left, op, right, scope),
        Expr::IsNull { expr, negated } => {
            let val = eval_expr(expr, scope)?;
            let is_null = matches!(val, EvalVal::Undefined | EvalVal::Defined(Value::Null));
            let res = if *negated { !is_null } else { is_null };
            Ok(EvalVal::Defined(Value::Bool(res)))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval_expr(expr, scope)?;
            let lo = eval_expr(low, scope)?;
            let hi = eval_expr(high, scope)?;
            if matches!(v, EvalVal::Undefined | EvalVal::Defined(Value::Null))
                || matches!(lo, EvalVal::Undefined | EvalVal::Defined(Value::Null))
                || matches!(hi, EvalVal::Undefined | EvalVal::Defined(Value::Null))
            {
                return Ok(EvalVal::Defined(Value::Bool(false)));
            }
            let in_range = matches!(
                (eval_cmp(&v, &lo), eval_cmp(&v, &hi)),
                (
                    Some(std::cmp::Ordering::Equal | std::cmp::Ordering::Greater),
                    Some(std::cmp::Ordering::Equal | std::cmp::Ordering::Less),
                )
            );
            Ok(EvalVal::Defined(Value::Bool(if *negated {
                !in_range
            } else {
                in_range
            })))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let lhs = eval_expr(expr, scope)?;
            let mut found = false;
            for item in list {
                let rhs = eval_expr(item, scope)?;
                if eval_eq(&lhs, &rhs) {
                    found = true;
                    break;
                }
            }
            Ok(EvalVal::Defined(Value::Bool(if *negated {
                !found
            } else {
                found
            })))
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if let Some(op_expr) = operand {
                let lhs = eval_expr(op_expr, scope)?;
                for (cond, res) in when_clauses {
                    let rhs = eval_expr(cond, scope)?;
                    if eval_eq(&lhs, &rhs) {
                        return eval_expr(res, scope);
                    }
                }
            } else {
                for (cond, res) in when_clauses {
                    if eval_expr(cond, scope)?.as_bool() == Some(true) {
                        return eval_expr(res, scope);
                    }
                }
            }
            match else_clause {
                Some(el) => eval_expr(el, scope),
                None => Ok(EvalVal::Defined(Value::Null)),
            }
        }
        Expr::Call { name, args } => eval_call(name, args, scope),
        Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Over { .. } => {
            Ok(EvalVal::Defined(Value::Null))
        }
    }
}

fn eval_call(name: &str, args: &[Expr], scope: &Map<String, Value>) -> Result<EvalVal, EvalErr> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "is_null" | "is_not_null" | "is_null_var" | "is_not_null_var" => {
            if args.len() != 1 {
                return Ok(EvalVal::Defined(Value::Null));
            }
            let val = eval_expr(&args[0], scope)?;
            let is_absent = match lower.as_str() {
                "is_null" | "is_not_null" => matches!(val, EvalVal::Undefined),
                _ => matches!(val, EvalVal::Undefined | EvalVal::Defined(Value::Null)),
            };
            let negated = lower.contains("_not_");
            Ok(EvalVal::Defined(Value::Bool(is_absent ^ negated)))
        }
        STD_ARRAY_CALL => {
            if args.len() > MAX_STDLIB_ARRAY_ELEMS {
                return Err(EvalErr::Error(format!(
                    "array literal exceeds maximum length of {MAX_STDLIB_ARRAY_ELEMS}"
                )));
            }
            let mut items = Vec::with_capacity(args.len());
            for arg in args {
                items.push(eval_expr(arg, scope)?.into_json_value());
            }
            Ok(EvalVal::Defined(Value::Array(items)))
        }
        STD_RANGE_CALL => {
            if args.len() != 2 {
                return Err(EvalErr::Error(
                    "range literal requires two bounds".to_string(),
                ));
            }
            let lo = eval_int_bound(&args[0], scope, "range start")?;
            let hi = eval_int_bound(&args[1], scope, "range end")?;
            if lo > hi {
                return Ok(EvalVal::Defined(Value::Array(Vec::new())));
            }
            let count = hi as i128 - lo as i128 + 1;
            if count > MAX_STDLIB_ARRAY_ELEMS as i128 {
                return Err(EvalErr::Error(format!(
                    "range literal length {count} exceeds maximum of {MAX_STDLIB_ARRAY_ELEMS}"
                )));
            }
            let mut items = Vec::with_capacity(count as usize);
            for n in lo..=hi {
                items.push(Value::from(n));
            }
            Ok(EvalVal::Defined(Value::Array(items)))
        }
        STD_RANGE_INDEX_CALL => {
            if args.len() != 3 {
                return Err(EvalErr::Error(
                    "range index requires base, start, and end".to_string(),
                ));
            }
            let base = decode_payload_on_demand(eval_expr(&args[0], scope)?, &args[0])?;
            let EvalVal::Defined(Value::Array(arr)) = base else {
                return Err(EvalErr::Error(
                    "range index requires an array target".to_string(),
                ));
            };
            let raw_lo = eval_int_bound(&args[1], scope, "range index start")? as i128;
            let raw_hi = eval_int_bound(&args[2], scope, "range index end")? as i128;
            let len = arr.len() as i128;
            if len == 0 {
                return Ok(EvalVal::Defined(Value::Array(Vec::new())));
            }
            let lo = if raw_lo < 0 { len + raw_lo + 1 } else { raw_lo };
            let hi = if raw_hi < 0 { len + raw_hi + 1 } else { raw_hi };
            if lo > hi || hi < 1 || lo > len {
                return Ok(EvalVal::Defined(Value::Array(Vec::new())));
            }
            let start = (lo.max(1) - 1) as usize;
            let end = (hi.min(len) - 1) as usize;
            Ok(EvalVal::Defined(Value::Array(arr[start..=end].to_vec())))
        }
        "jq" => {
            let mut val_args = Vec::with_capacity(args.len());
            for arg in args {
                val_args.push(eval_expr(arg, scope)?.into_json_value());
            }
            crate::stdlib::eval_jq_call(&val_args)
                .map(EvalVal::Defined)
                .map_err(EvalErr::Error)
        }
        _ => {
            let mut lit_args = Vec::with_capacity(args.len());
            for arg in args {
                let val = eval_expr(arg, scope)?.into_json_value();
                lit_args.push(Expr::Literal(val));
            }
            let call = Expr::Call {
                name: name.to_string(),
                args: lit_args,
            };
            let result = Evaluator::eval_val_fallible(&call, &*EMPTY_RECORD)?;
            if crate::stdlib::current_eval_failed() {
                return Err(EvalErr::Error(crate::std_eval::eval_error_message()));
            }
            Ok(EvalVal::Defined(result))
        }
    }
}

fn eval_int_bound(expr: &Expr, scope: &Map<String, Value>, label: &str) -> Result<i64, EvalErr> {
    match eval_expr(expr, scope)? {
        EvalVal::Defined(Value::Number(n)) => {
            as_exact_i64(&n).ok_or_else(|| EvalErr::Error(format!("{label} must be an integer")))
        }
        _ => Err(EvalErr::Error(format!("{label} must be an integer"))),
    }
}

fn eval_binary_op(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    scope: &Map<String, Value>,
) -> Result<EvalVal, EvalErr> {
    match op {
        BinaryOperator::And => {
            let l = eval_expr(left, scope)?;
            if l.as_bool() == Some(false) {
                return Ok(EvalVal::Defined(Value::Bool(false)));
            }
            let r = eval_expr(right, scope)?;
            match (l.as_bool(), r.as_bool()) {
                (Some(true), Some(true)) => Ok(EvalVal::Defined(Value::Bool(true))),
                _ => Ok(EvalVal::Defined(Value::Bool(false))),
            }
        }
        BinaryOperator::Or => {
            let l = eval_expr(left, scope)?;
            if l.as_bool() == Some(true) {
                return Ok(EvalVal::Defined(Value::Bool(true)));
            }
            let r = eval_expr(right, scope)?;
            match (l.as_bool(), r.as_bool()) {
                (Some(true), _) | (_, Some(true)) => Ok(EvalVal::Defined(Value::Bool(true))),
                _ => Ok(EvalVal::Defined(Value::Bool(false))),
            }
        }
        BinaryOperator::Eq => {
            let l = eval_expr(left, scope)?;
            let r = eval_expr(right, scope)?;
            Ok(EvalVal::Defined(Value::Bool(eval_eq(&l, &r))))
        }
        BinaryOperator::Neq => {
            let l = eval_expr(left, scope)?;
            let r = eval_expr(right, scope)?;
            Ok(EvalVal::Defined(Value::Bool(!eval_eq(&l, &r))))
        }
        BinaryOperator::Lt | BinaryOperator::Lte | BinaryOperator::Gt | BinaryOperator::Gte => {
            let l = eval_expr(left, scope)?;
            let r = eval_expr(right, scope)?;
            let ord = eval_cmp(&l, &r);
            let matched = matches!(
                (op, ord),
                (BinaryOperator::Lt, Some(std::cmp::Ordering::Less))
                    | (
                        BinaryOperator::Lte,
                        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal),
                    )
                    | (BinaryOperator::Gt, Some(std::cmp::Ordering::Greater))
                    | (
                        BinaryOperator::Gte,
                        Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal),
                    )
            );
            Ok(EvalVal::Defined(Value::Bool(matched)))
        }
        BinaryOperator::Add => {
            let l = eval_expr(left, scope)?;
            let r = eval_expr(right, scope)?;
            match (l, r) {
                (EvalVal::Defined(Value::String(a)), EvalVal::Defined(Value::String(b))) => {
                    let total = a.len().saturating_add(b.len());
                    if total > MAX_STDLIB_STRING_BYTES {
                        return Err(EvalErr::Error(format!(
                            "string concatenation exceeds {MAX_STDLIB_STRING_BYTES} bytes"
                        )));
                    }
                    let mut out = String::with_capacity(total);
                    out.push_str(&a);
                    out.push_str(&b);
                    Ok(EvalVal::Defined(Value::String(out)))
                }
                (EvalVal::Defined(Value::Number(a)), EvalVal::Defined(Value::Number(b))) => {
                    Ok(EvalVal::Defined(eval_num_add(&a, &b)))
                }
                _ => Ok(EvalVal::Defined(Value::Null)),
            }
        }
        BinaryOperator::Sub
        | BinaryOperator::Mul
        | BinaryOperator::Div
        | BinaryOperator::Mod
        | BinaryOperator::BitAnd
        | BinaryOperator::BitOr
        | BinaryOperator::BitXor => {
            let l = eval_expr(left, scope)?;
            let r = eval_expr(right, scope)?;
            match (l, r) {
                (EvalVal::Defined(Value::Number(a)), EvalVal::Defined(Value::Number(b))) => {
                    eval_num_op(&a, op, &b).map(EvalVal::Defined)
                }
                _ => Ok(EvalVal::Defined(Value::Null)),
            }
        }
        BinaryOperator::Like => {
            let l = eval_expr(left, scope)?;
            let r = eval_expr(right, scope)?;
            match (l, r) {
                (EvalVal::Defined(Value::String(s)), EvalVal::Defined(Value::String(pat))) => {
                    Ok(EvalVal::Defined(Value::Bool(sql_like(&s, &pat))))
                }
                _ => Ok(EvalVal::Defined(Value::Bool(false))),
            }
        }
    }
}

fn eval_eq(lhs: &EvalVal, rhs: &EvalVal) -> bool {
    match (lhs, rhs) {
        (EvalVal::Undefined, EvalVal::Undefined) => true,
        (EvalVal::Undefined, EvalVal::Defined(_)) | (EvalVal::Defined(_), EvalVal::Undefined) => {
            false
        }
        (EvalVal::Defined(Value::Number(a)), EvalVal::Defined(Value::Number(b))) => {
            if let (Some(ia), Some(ib)) = (as_exact_i64(a), as_exact_i64(b)) {
                ia == ib
            } else {
                a.as_f64() == b.as_f64()
            }
        }
        (EvalVal::Defined(a), EvalVal::Defined(b)) => a == b,
    }
}

fn eval_cmp(lhs: &EvalVal, rhs: &EvalVal) -> Option<std::cmp::Ordering> {
    let (EvalVal::Defined(a), EvalVal::Defined(b)) = (lhs, rhs) else {
        return None;
    };
    match (a, b) {
        (Value::Number(na), Value::Number(nb)) => {
            if let (Some(ia), Some(ib)) = (as_exact_i64(na), as_exact_i64(nb)) {
                Some(ia.cmp(&ib))
            } else {
                na.as_f64()?.partial_cmp(&nb.as_f64()?)
            }
        }
        (Value::String(sa), Value::String(sb)) => Some(sa.cmp(sb)),
        _ => None,
    }
}

fn eval_num_add(a: &serde_json::Number, b: &serde_json::Number) -> Value {
    if let (Some(ia), Some(ib)) = (as_exact_i64(a), as_exact_i64(b)) {
        if let Some(sum) = ia.checked_add(ib) {
            return Value::from(sum);
        }
    }
    match (a.as_f64(), b.as_f64()) {
        (Some(fa), Some(fb)) => serde_json::json!(fa + fb),
        _ => Value::Null,
    }
}

fn eval_num_op(
    a: &serde_json::Number,
    op: &BinaryOperator,
    b: &serde_json::Number,
) -> Result<Value, EvalErr> {
    let val = match op {
        BinaryOperator::Sub => match (as_exact_i64(a), as_exact_i64(b)) {
            (Some(ia), Some(ib)) if ia.checked_sub(ib).is_some() => Value::from(ia - ib),
            _ => match (a.as_f64(), b.as_f64()) {
                (Some(fa), Some(fb)) => serde_json::json!(fa - fb),
                _ => Value::Null,
            },
        },
        BinaryOperator::Mul => match (as_exact_i64(a), as_exact_i64(b)) {
            (Some(ia), Some(ib)) if ia.checked_mul(ib).is_some() => Value::from(ia * ib),
            _ => match (a.as_f64(), b.as_f64()) {
                (Some(fa), Some(fb)) => serde_json::json!(fa * fb),
                _ => Value::Null,
            },
        },
        BinaryOperator::Div => match (a.as_f64(), b.as_f64()) {
            (Some(_), Some(0.0)) => return Err(EvalErr::Abort),
            (Some(fa), Some(fb)) => serde_json::json!(fa / fb),
            _ => Value::Null,
        },
        BinaryOperator::Mod => match (as_exact_i64(a), as_exact_i64(b)) {
            (Some(_), Some(0)) => Value::Null,
            (Some(ia), Some(ib)) => ia.checked_rem(ib).map(Value::from).unwrap_or(Value::Null),
            _ => match (a.as_f64(), b.as_f64()) {
                (Some(fa), Some(fb)) if fb != 0.0 && fa.is_finite() && fb.is_finite() => {
                    serde_json::json!(fa % fb)
                }
                _ => Value::Null,
            },
        },
        BinaryOperator::BitAnd | BinaryOperator::BitOr | BinaryOperator::BitXor => {
            match (as_exact_i64(a), as_exact_i64(b)) {
                (Some(ia), Some(ib)) => Value::from(match op {
                    BinaryOperator::BitAnd => ia & ib,
                    BinaryOperator::BitOr => ia | ib,
                    _ => ia ^ ib,
                }),
                _ => Value::Null,
            }
        }
        _ => Value::Null,
    };
    Ok(val)
}

fn sql_like(text: &str, pattern: &str) -> bool {
    let s: Vec<char> = text.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (mut si, mut pi) = (0usize, 0usize);
    let (mut star_pi, mut star_si) = (None::<usize>, 0usize);
    while si < s.len() {
        if pi < p.len() && (p[pi] == '_' || p[pi] == s[si]) {
            si += 1;
            pi += 1;
        } else if pi < p.len() && p[pi] == '%' {
            star_pi = Some(pi);
            star_si = si;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_si += 1;
            si = star_si;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}
