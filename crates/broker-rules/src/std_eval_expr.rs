//! Expression rewriting and evaluation for standard-dialect rule SQL.
//!
//! Handles bare `payload` raw-string substitution, SQL floating-point division
//! with no-result semantics on division by zero, aggregate detection, and
//! nested output path extraction.

use rekuiper_sql::{BinaryOperator, Evaluator, Expr, SelectStmt};
use serde_json::{Map, Number, Value};

use crate::std_eval::eval_error_message;
use crate::stdlib;

/// Result of evaluating one standard-dialect SQL expression.
pub(crate) enum ExprEvalOutcome {
    /// Expression produced a JSON value.
    Value(Value),
    /// Expression produced no result (for example division by zero).
    NoResult,
}

/// Evaluate one standard-dialect SQL expression with optional bare `payload`
/// raw-string substitution and SQL float-division semantics.
pub(crate) fn eval_std_expr(
    expr: &Expr,
    record: &Map<String, Value>,
    raw_payload: Option<&str>,
    allow_bare_payload: bool,
) -> Result<ExprEvalOutcome, String> {
    let rewritten = if allow_bare_payload {
        raw_payload
            .filter(|_| uses_bare_payload(expr))
            .map(|raw| substitute_bare_payload(expr, raw))
    } else {
        None
    };
    let target = rewritten.as_ref().unwrap_or(expr);
    let result = if contains_div(target) {
        let Some(resolved) = resolve_divs(target, record)? else {
            return Ok(ExprEvalOutcome::NoResult);
        };
        Evaluator::eval_val_fallible(&resolved, record)
    } else {
        Evaluator::eval_val_fallible(target, record)
    };
    if stdlib::current_eval_failed() {
        return Err(eval_error_message());
    }
    result.map(ExprEvalOutcome::Value)
}

/// Evaluate one standard-dialect SQL boolean predicate.
pub(crate) fn eval_std_bool(
    expr: &Expr,
    record: &Map<String, Value>,
    raw_payload: Option<&str>,
) -> bool {
    let rewritten = raw_payload
        .filter(|_| uses_bare_payload(expr))
        .map(|raw| substitute_bare_payload(expr, raw));
    let target = rewritten.as_ref().unwrap_or(expr);
    if contains_div(target) {
        return match resolve_divs(target, record) {
            Ok(Some(resolved)) => Evaluator::eval_bool(&resolved, record),
            Ok(None) | Err(_) => false,
        };
    }
    Evaluator::eval_bool(target, record)
}

/// Return `true` when any field after `idx` in `stmt` writes a nested path
/// (at least two segments) whose root segment equals `root_key`.
pub(crate) fn has_later_nested_write_under(stmt: &SelectStmt, idx: usize, root_key: &str) -> bool {
    for (later_idx, later_field) in stmt.fields.iter().enumerate().skip(idx + 1) {
        if let Some(alias) = stmt.field_aliases.get(later_idx).and_then(|a| a.as_deref()) {
            let mut segs = alias.split('.');
            if segs.next() == Some(root_key) && segs.next().is_some() {
                return true;
            }
        } else if matches!(later_field, Expr::FieldAccess { .. }) {
            let path = expr_output_path(later_field, later_idx);
            if path.len() >= 2 && path[0] == root_key {
                return true;
            }
        }
    }
    false
}

/// Extract the nested output path segments for an unaliased select expression.
pub(crate) fn expr_output_path(expr: &Expr, idx: usize) -> Vec<String> {
    match expr {
        Expr::Identifier(name) => vec![name.clone()],
        Expr::FieldAccess { .. } => {
            let mut chain = Vec::new();
            if collect_field_chain(expr, &mut chain) {
                chain
            } else if let Expr::FieldAccess { field, .. } = expr {
                vec![field.clone()]
            } else {
                vec![format!("col_{idx}")]
            }
        }
        Expr::Index { base, .. } | Expr::Slice { base, .. } => expr_output_path(base, idx),
        _ => vec![format!("col_{idx}")],
    }
}

/// Return `true` when `stmt` uses clauses or aggregate/window calls handled by
/// the streaming SQL engine's `eval_select`.
pub(crate) fn uses_engine_select(stmt: &SelectStmt) -> bool {
    !stmt.group_by.is_empty()
        || stmt.having.is_some()
        || !stmt.order_by.is_empty()
        || stmt.limit.is_some()
        || stmt.set_op.is_some()
        || stmt.fields.iter().any(contains_aggregate_call)
}

fn contains_div(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryOp {
            op: BinaryOperator::Div,
            ..
        } => true,
        Expr::BinaryOp { left, right, .. } => contains_div(left) || contains_div(right),
        Expr::UnaryOp { expr, .. } | Expr::IsNull { expr, .. } => contains_div(expr),
        Expr::Between {
            expr, low, high, ..
        } => contains_div(expr) || contains_div(low) || contains_div(high),
        Expr::InList { expr, list, .. } => contains_div(expr) || list.iter().any(contains_div),
        Expr::Call { args, .. } => args.iter().any(contains_div),
        Expr::FieldAccess { parent, .. } => contains_div(parent),
        Expr::Index { base, index } => contains_div(base) || contains_div(index),
        Expr::Slice { base, lo, hi } => {
            contains_div(base)
                || lo.as_deref().is_some_and(contains_div)
                || hi.as_deref().is_some_and(contains_div)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(contains_div)
                || when_clauses
                    .iter()
                    .any(|(c, r)| contains_div(c) || contains_div(r))
                || else_clause.as_deref().is_some_and(contains_div)
        }
        Expr::Over {
            call,
            partition_by,
            when,
        } => {
            contains_div(call)
                || partition_by.as_deref().is_some_and(contains_div)
                || when.as_deref().is_some_and(contains_div)
        }
        Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Identifier(_) | Expr::Literal(_) => {
            false
        }
    }
}

fn resolve_divs(expr: &Expr, record: &Map<String, Value>) -> Result<Option<Expr>, String> {
    if !contains_div(expr) {
        return Ok(Some(expr.clone()));
    }
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Div,
            right,
        } => {
            let Some(l_expr) = resolve_divs(left, record)? else {
                return Ok(None);
            };
            let Some(r_expr) = resolve_divs(right, record)? else {
                return Ok(None);
            };
            let lv = Evaluator::eval_val_fallible(&l_expr, record);
            if stdlib::current_eval_failed() {
                return Err(eval_error_message());
            }
            let Ok(lv) = lv else {
                return Ok(None);
            };
            let rv = Evaluator::eval_val_fallible(&r_expr, record);
            if stdlib::current_eval_failed() {
                return Err(eval_error_message());
            }
            let Ok(rv) = rv else {
                return Ok(None);
            };
            if lv.is_null() || rv.is_null() {
                return Ok(Some(Expr::Literal(Value::Null)));
            }
            let (Some(lf), Some(rf)) = (lv.as_f64(), rv.as_f64()) else {
                return Ok(None);
            };
            if rf == 0.0 {
                return Ok(None);
            }
            let quotient = lf / rf;
            if !quotient.is_finite() {
                return Ok(None);
            }
            let normalized = if quotient == 0.0 { 0.0 } else { quotient };
            let Some(num) = Number::from_f64(normalized) else {
                return Ok(None);
            };
            Ok(Some(Expr::Literal(Value::Number(num))))
        }
        Expr::BinaryOp { left, op, right } => {
            let Some(l) = resolve_divs(left, record)? else {
                return Ok(None);
            };
            let Some(r) = resolve_divs(right, record)? else {
                return Ok(None);
            };
            Ok(Some(Expr::BinaryOp {
                left: Box::new(l),
                op: op.clone(),
                right: Box::new(r),
            }))
        }
        Expr::UnaryOp { op, expr } => {
            let Some(inner) = resolve_divs(expr, record)? else {
                return Ok(None);
            };
            Ok(Some(Expr::UnaryOp {
                op: op.clone(),
                expr: Box::new(inner),
            }))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let Some(e) = resolve_divs(expr, record)? else {
                return Ok(None);
            };
            let Some(lo) = resolve_divs(low, record)? else {
                return Ok(None);
            };
            let Some(hi) = resolve_divs(high, record)? else {
                return Ok(None);
            };
            Ok(Some(Expr::Between {
                expr: Box::new(e),
                low: Box::new(lo),
                high: Box::new(hi),
                negated: *negated,
            }))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let Some(e) = resolve_divs(expr, record)? else {
                return Ok(None);
            };
            let mut out = Vec::with_capacity(list.len());
            for item in list {
                let Some(resolved) = resolve_divs(item, record)? else {
                    return Ok(None);
                };
                out.push(resolved);
            }
            Ok(Some(Expr::InList {
                expr: Box::new(e),
                list: out,
                negated: *negated,
            }))
        }
        Expr::IsNull { expr, negated } => {
            let Some(e) = resolve_divs(expr, record)? else {
                return Ok(None);
            };
            Ok(Some(Expr::IsNull {
                expr: Box::new(e),
                negated: *negated,
            }))
        }
        Expr::Call { name, args } => {
            let mut out = Vec::with_capacity(args.len());
            for arg in args {
                let Some(resolved) = resolve_divs(arg, record)? else {
                    return Ok(None);
                };
                out.push(resolved);
            }
            Ok(Some(Expr::Call {
                name: name.clone(),
                args: out,
            }))
        }
        Expr::FieldAccess { parent, field } => {
            let Some(p) = resolve_divs(parent, record)? else {
                return Ok(None);
            };
            Ok(Some(Expr::FieldAccess {
                parent: Box::new(p),
                field: field.clone(),
            }))
        }
        Expr::Index { base, index } => {
            let Some(b) = resolve_divs(base, record)? else {
                return Ok(None);
            };
            let Some(i) = resolve_divs(index, record)? else {
                return Ok(None);
            };
            Ok(Some(Expr::Index {
                base: Box::new(b),
                index: Box::new(i),
            }))
        }
        Expr::Slice { base, lo, hi } => {
            let Some(b) = resolve_divs(base, record)? else {
                return Ok(None);
            };
            let lo = match lo {
                Some(e) => match resolve_divs(e, record)? {
                    Some(v) => Some(Box::new(v)),
                    None => return Ok(None),
                },
                None => None,
            };
            let hi = match hi {
                Some(e) => match resolve_divs(e, record)? {
                    Some(v) => Some(Box::new(v)),
                    None => return Ok(None),
                },
                None => None,
            };
            Ok(Some(Expr::Slice {
                base: Box::new(b),
                lo,
                hi,
            }))
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            if operand.is_none() {
                for (cond, res) in when_clauses {
                    let Some(c) = resolve_divs(cond, record)? else {
                        return Ok(None);
                    };
                    let matched = Evaluator::eval_bool(&c, record);
                    if stdlib::current_eval_failed() {
                        return Err(eval_error_message());
                    }
                    if matched {
                        return resolve_divs(res, record);
                    }
                }
                return match else_clause {
                    Some(el) => resolve_divs(el, record),
                    None => Ok(Some(Expr::Literal(Value::Null))),
                };
            }
            let op = match operand {
                Some(e) => match resolve_divs(e, record)? {
                    Some(v) => Some(Box::new(v)),
                    None => return Ok(None),
                },
                None => None,
            };
            let mut clauses = Vec::with_capacity(when_clauses.len());
            for (c, r) in when_clauses {
                let Some(rc) = resolve_divs(c, record)? else {
                    return Ok(None);
                };
                let Some(rr) = resolve_divs(r, record)? else {
                    return Ok(None);
                };
                clauses.push((rc, rr));
            }
            let el = match else_clause {
                Some(e) => match resolve_divs(e, record)? {
                    Some(v) => Some(Box::new(v)),
                    None => return Ok(None),
                },
                None => None,
            };
            Ok(Some(Expr::Case {
                operand: op,
                when_clauses: clauses,
                else_clause: el,
            }))
        }
        Expr::Over {
            call,
            partition_by,
            when,
        } => {
            let Some(c) = resolve_divs(call, record)? else {
                return Ok(None);
            };
            let pb = match partition_by {
                Some(e) => match resolve_divs(e, record)? {
                    Some(v) => Some(Box::new(v)),
                    None => return Ok(None),
                },
                None => None,
            };
            let w = match when {
                Some(e) => match resolve_divs(e, record)? {
                    Some(v) => Some(Box::new(v)),
                    None => return Ok(None),
                },
                None => None,
            };
            Ok(Some(Expr::Over {
                call: Box::new(c),
                partition_by: pb,
                when: w,
            }))
        }
        Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Identifier(_) | Expr::Literal(_) => {
            Ok(Some(expr.clone()))
        }
    }
}

fn is_payload_root(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(name) => name == "payload",
        Expr::FieldAccess { parent, .. } => is_payload_root(parent),
        Expr::Index { base, .. } | Expr::Slice { base, .. } => is_payload_root(base),
        _ => false,
    }
}

fn uses_bare_payload(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(name) => name == "payload",
        Expr::FieldAccess { parent, .. } => {
            if is_payload_root(parent) {
                false
            } else {
                uses_bare_payload(parent)
            }
        }
        Expr::Index { base, index } => {
            (!is_payload_root(base) && uses_bare_payload(base)) || uses_bare_payload(index)
        }
        Expr::Slice { base, lo, hi } => {
            (!is_payload_root(base) && uses_bare_payload(base))
                || lo.as_deref().is_some_and(uses_bare_payload)
                || hi.as_deref().is_some_and(uses_bare_payload)
        }
        Expr::BinaryOp { left, right, .. } => uses_bare_payload(left) || uses_bare_payload(right),
        Expr::UnaryOp { expr, .. } | Expr::IsNull { expr, .. } => uses_bare_payload(expr),
        Expr::Between {
            expr, low, high, ..
        } => uses_bare_payload(expr) || uses_bare_payload(low) || uses_bare_payload(high),
        Expr::InList { expr, list, .. } => {
            uses_bare_payload(expr) || list.iter().any(uses_bare_payload)
        }
        Expr::Call { args, .. } => args.iter().any(uses_bare_payload),
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(uses_bare_payload)
                || when_clauses
                    .iter()
                    .any(|(c, r)| uses_bare_payload(c) || uses_bare_payload(r))
                || else_clause.as_deref().is_some_and(uses_bare_payload)
        }
        Expr::Over {
            call,
            partition_by,
            when,
        } => {
            uses_bare_payload(call)
                || partition_by.as_deref().is_some_and(uses_bare_payload)
                || when.as_deref().is_some_and(uses_bare_payload)
        }
        Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Literal(_) => false,
    }
}

fn substitute_bare_payload(expr: &Expr, raw: &str) -> Expr {
    match expr {
        Expr::Identifier(name) if name == "payload" => {
            Expr::Literal(Value::String(raw.to_string()))
        }
        Expr::FieldAccess { parent, field } => {
            if is_payload_root(parent) {
                expr.clone()
            } else {
                Expr::FieldAccess {
                    parent: Box::new(substitute_bare_payload(parent, raw)),
                    field: field.clone(),
                }
            }
        }
        Expr::Index { base, index } => Expr::Index {
            base: if is_payload_root(base) {
                base.clone()
            } else {
                Box::new(substitute_bare_payload(base, raw))
            },
            index: Box::new(substitute_bare_payload(index, raw)),
        },
        Expr::Slice { base, lo, hi } => Expr::Slice {
            base: if is_payload_root(base) {
                base.clone()
            } else {
                Box::new(substitute_bare_payload(base, raw))
            },
            lo: lo
                .as_ref()
                .map(|e| Box::new(substitute_bare_payload(e, raw))),
            hi: hi
                .as_ref()
                .map(|e| Box::new(substitute_bare_payload(e, raw))),
        },
        Expr::BinaryOp { left, op, right } => Expr::BinaryOp {
            left: Box::new(substitute_bare_payload(left, raw)),
            op: op.clone(),
            right: Box::new(substitute_bare_payload(right, raw)),
        },
        Expr::UnaryOp { op, expr } => Expr::UnaryOp {
            op: op.clone(),
            expr: Box::new(substitute_bare_payload(expr, raw)),
        },
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(substitute_bare_payload(expr, raw)),
            low: Box::new(substitute_bare_payload(low, raw)),
            high: Box::new(substitute_bare_payload(high, raw)),
            negated: *negated,
        },
        Expr::InList {
            expr,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(substitute_bare_payload(expr, raw)),
            list: list
                .iter()
                .map(|e| substitute_bare_payload(e, raw))
                .collect(),
            negated: *negated,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(substitute_bare_payload(expr, raw)),
            negated: *negated,
        },
        Expr::Call { name, args } => Expr::Call {
            name: name.clone(),
            args: args
                .iter()
                .map(|e| substitute_bare_payload(e, raw))
                .collect(),
        },
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => Expr::Case {
            operand: operand
                .as_ref()
                .map(|e| Box::new(substitute_bare_payload(e, raw))),
            when_clauses: when_clauses
                .iter()
                .map(|(c, r)| {
                    (
                        substitute_bare_payload(c, raw),
                        substitute_bare_payload(r, raw),
                    )
                })
                .collect(),
            else_clause: else_clause
                .as_ref()
                .map(|e| Box::new(substitute_bare_payload(e, raw))),
        },
        Expr::Over {
            call,
            partition_by,
            when,
        } => Expr::Over {
            call: Box::new(substitute_bare_payload(call, raw)),
            partition_by: partition_by
                .as_ref()
                .map(|e| Box::new(substitute_bare_payload(e, raw))),
            when: when
                .as_ref()
                .map(|e| Box::new(substitute_bare_payload(e, raw))),
        },
        Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Identifier(_) | Expr::Literal(_) => {
            expr.clone()
        }
    }
}

fn collect_field_chain(expr: &Expr, out: &mut Vec<String>) -> bool {
    match expr {
        Expr::Identifier(name) => {
            out.push(name.clone());
            true
        }
        Expr::FieldAccess { parent, field } if collect_field_chain(parent, out) => {
            out.push(field.clone());
            true
        }
        _ => false,
    }
}

fn contains_aggregate_call(expr: &Expr) -> bool {
    match expr {
        Expr::Call { name, args } => {
            matches!(
                name.to_ascii_lowercase().as_str(),
                "count"
                    | "sum"
                    | "avg"
                    | "min"
                    | "max"
                    | "collect"
                    | "deduplicate"
                    | "merge_agg"
                    | "first"
                    | "last"
            ) || args.iter().any(contains_aggregate_call)
        }
        Expr::BinaryOp { left, right, .. } => {
            contains_aggregate_call(left) || contains_aggregate_call(right)
        }
        Expr::UnaryOp { expr, .. } | Expr::IsNull { expr, .. } => contains_aggregate_call(expr),
        Expr::Between {
            expr, low, high, ..
        } => {
            contains_aggregate_call(expr)
                || contains_aggregate_call(low)
                || contains_aggregate_call(high)
        }
        Expr::InList { expr, list, .. } => {
            contains_aggregate_call(expr) || list.iter().any(contains_aggregate_call)
        }
        Expr::FieldAccess { parent, .. } => contains_aggregate_call(parent),
        Expr::Index { base, index } => {
            contains_aggregate_call(base) || contains_aggregate_call(index)
        }
        Expr::Slice { base, lo, hi } => {
            contains_aggregate_call(base)
                || lo.as_deref().is_some_and(contains_aggregate_call)
                || hi.as_deref().is_some_and(contains_aggregate_call)
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(contains_aggregate_call)
                || when_clauses
                    .iter()
                    .any(|(c, r)| contains_aggregate_call(c) || contains_aggregate_call(r))
                || else_clause.as_deref().is_some_and(contains_aggregate_call)
        }
        Expr::Over { .. } => true,
        Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Identifier(_) | Expr::Literal(_) => {
            false
        }
    }
}
