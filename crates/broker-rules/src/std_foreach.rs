//! Dedicated `FOREACH` parser helper and cascaded expansion evaluator.

use crate::std_eval::{self, EvalVal};
use crate::std_path::{self, AliasSegment, AliasTarget};
use crate::std_sql::{ForeachBinding, ForeachPlan, Parser, StdParseError, Tok};
use crate::stdlib::MAX_STDLIB_ARRAY_ELEMS;
use rekuiper_sql::{Expr, SelectStmt};
use serde_json::{Map, Value};

/// Inject synthetic `timestamp`, `metadata`, and `user_properties` when absent.
/// Never fabricates `clientid`.
pub(crate) fn inject_std_context(
    record: &mut Map<String, Value>,
    injected: &mut Vec<String>,
    rule_id: &str,
) {
    if !record.contains_key("timestamp") {
        let ts_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        record.insert("timestamp".to_string(), Value::from(ts_ms));
        injected.push("timestamp".to_string());
    }
    if !record.contains_key("metadata") {
        record.insert(
            "metadata".to_string(),
            serde_json::json!({ "rule_id": rule_id }),
        );
        injected.push("metadata".to_string());
    }
    if !record.contains_key("user_properties") {
        record.insert("user_properties".to_string(), Value::Object(Map::new()));
        injected.push("user_properties".to_string());
    }
}

/// Maximum number of comma-separated bindings in one `FOREACH` clause.
/// Reason: bounds cascaded expansion fan-out and parse work per rule.
pub const MAX_FOREACH_BINDINGS: usize = 32;

/// Parse one or more comma-separated `<expr> [AS <alias>]` bindings for `FOREACH`.
pub(crate) fn parse_foreach_bindings<FExpr, FAlias>(
    p: &mut Parser,
    mut parse_expr: FExpr,
    mut parse_optional_alias: FAlias,
) -> Result<Vec<ForeachBinding>, StdParseError>
where
    FExpr: FnMut(&mut Parser) -> Result<Expr, StdParseError>,
    FAlias: FnMut(&mut Parser) -> Result<Option<String>, StdParseError>,
{
    let mut bindings = Vec::new();
    loop {
        if bindings.len() >= MAX_FOREACH_BINDINGS {
            return Err(p.err_here(format!(
                "FOREACH exceeds maximum of {MAX_FOREACH_BINDINGS} bindings"
            )));
        }
        let expr = parse_expr(p)?;
        let alias = parse_optional_alias(p)?.unwrap_or_else(|| "item".to_string());
        bindings.push(ForeachBinding { expr, alias });
        match p.peek() {
            Some(t) if matches!(t.tok, Tok::Comma) => {
                p.next();
            }
            _ => break,
        }
    }
    Ok(bindings)
}

/// Output key for one `FOREACH ... DO` field without an `AS` alias.
fn foreach_output_key(expr: &Expr, idx: usize) -> String {
    match expr {
        Expr::Identifier(name) => name.clone(),
        Expr::FieldAccess { field: leaf, .. } => leaf.clone(),
        Expr::Index { base, .. } | Expr::Slice { base, .. } => foreach_output_key(base, idx),
        _ => format!("col_{idx}"),
    }
}

/// Return true when `expr` references any identifier in `names`.
fn expr_references_any(expr: &Expr, names: &[&str]) -> bool {
    match expr {
        Expr::Identifier(id) => names.contains(&id.as_str()),
        Expr::FieldAccess { parent, .. } => expr_references_any(parent, names),
        Expr::Index { base, index } => {
            expr_references_any(base, names) || expr_references_any(index, names)
        }
        Expr::Slice { base, lo, hi } => {
            expr_references_any(base, names)
                || lo.as_deref().is_some_and(|e| expr_references_any(e, names))
                || hi.as_deref().is_some_and(|e| expr_references_any(e, names))
        }
        Expr::Call { args, .. } => args.iter().any(|a| expr_references_any(a, names)),
        Expr::BinaryOp { left, right, .. } => {
            expr_references_any(left, names) || expr_references_any(right, names)
        }
        Expr::UnaryOp { expr, .. } | Expr::IsNull { expr, .. } => expr_references_any(expr, names),
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_references_any(expr, names)
                || expr_references_any(low, names)
                || expr_references_any(high, names)
        }
        Expr::InList { expr, list, .. } => {
            expr_references_any(expr, names) || list.iter().any(|e| expr_references_any(e, names))
        }
        Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| expr_references_any(e, names))
                || when_clauses
                    .iter()
                    .any(|(c, r)| expr_references_any(c, names) || expr_references_any(r, names))
                || else_clause
                    .as_deref()
                    .is_some_and(|e| expr_references_any(e, names))
        }
        Expr::Literal(_) | Expr::Wildcard | Expr::WildcardModified { .. } | Expr::Over { .. } => {
            false
        }
    }
}

fn eval_binding_bool(expr: &Expr, scope: &Map<String, Value>) -> Result<bool, String> {
    Ok(matches!(
        std_eval::eval_expr_val(expr, scope)?,
        EvalVal::Defined(Value::Bool(true))
    ))
}

fn eval_binding_expr(expr: &Expr, scope: &Map<String, Value>) -> Result<Value, String> {
    let val = std_eval::eval_expr_val(expr, scope)?;
    if matches!(expr, Expr::Identifier(name) if name == "payload") {
        if let EvalVal::Defined(Value::String(ref s)) = val {
            match serde_json::from_str::<Value>(s) {
                Ok(parsed) => return Ok(parsed),
                Err(e) => {
                    let trimmed = s.trim_start();
                    if trimmed.starts_with('{') || trimmed.starts_with('[') {
                        return Err(format!("invalid JSON payload: {e}"));
                    }
                }
            }
        }
    }
    Ok(val.into_json_value())
}

/// Expand a `FOREACH` rule against `base`.
///
/// Returns `Ok(None)` when Phase-1 `WHERE` fails before array expansion,
/// `Ok(Some(rows))` with emitted rows (possibly empty), or `Err(msg)` on
/// evaluation error or `MAX_STDLIB_ARRAY_ELEMS` overflow.
pub(crate) fn expand_foreach_rows(
    stmt: &SelectStmt,
    plan: &ForeachPlan,
    base: &Map<String, Value>,
) -> Result<Option<Vec<Map<String, Value>>>, String> {
    if plan.bindings.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let mut scopes: Vec<Map<String, Value>> = vec![base.clone()];
    let mut expanded = false;
    let mut phase2_where = false;
    let last_idx = plan.bindings.len() - 1;

    for (idx, binding) in plan.bindings.iter().enumerate() {
        if !expanded {
            let scope = &scopes[0];
            let raw_val = eval_binding_expr(&binding.expr, scope)?;
            if matches!(raw_val, Value::Array(_)) || idx == last_idx {
                if let Some(where_expr) = stmt.where_clause.as_ref() {
                    let rem: Vec<&str> = plan.bindings[idx..]
                        .iter()
                        .map(|b| b.alias.as_str())
                        .collect();
                    if expr_references_any(where_expr, &rem) {
                        phase2_where = true;
                    } else if !eval_binding_bool(where_expr, scope)? {
                        return Ok(None);
                    }
                }
                expanded = true;
                match raw_val {
                    Value::Array(items) => {
                        if items.len() > MAX_STDLIB_ARRAY_ELEMS {
                            return Err(format!(
                                "FOREACH expansion exceeds maximum of {MAX_STDLIB_ARRAY_ELEMS} rows"
                            ));
                        }
                        let mut next_scopes = Vec::with_capacity(items.len());
                        for item in items {
                            let mut s = scope.clone();
                            s.insert(binding.alias.clone(), item);
                            next_scopes.push(s);
                        }
                        scopes = next_scopes;
                    }
                    _ => {
                        scopes.clear();
                        break;
                    }
                }
            } else {
                scopes[0].insert(binding.alias.clone(), raw_val);
            }
        } else {
            let mut next_scopes = Vec::new();
            for scope in scopes {
                let raw_val = eval_binding_expr(&binding.expr, &scope)?;
                match raw_val {
                    Value::Array(items) => {
                        if next_scopes.len().saturating_add(items.len()) > MAX_STDLIB_ARRAY_ELEMS {
                            return Err(format!(
                                "FOREACH expansion exceeds maximum of {MAX_STDLIB_ARRAY_ELEMS} rows"
                            ));
                        }
                        for item in items {
                            let mut s = scope.clone();
                            s.insert(binding.alias.clone(), item);
                            next_scopes.push(s);
                        }
                    }
                    other if idx < last_idx => {
                        if next_scopes.len() >= MAX_STDLIB_ARRAY_ELEMS {
                            return Err(format!(
                                "FOREACH expansion exceeds maximum of {MAX_STDLIB_ARRAY_ELEMS} rows"
                            ));
                        }
                        let mut s = scope;
                        s.insert(binding.alias.clone(), other);
                        next_scopes.push(s);
                    }
                    _ => {}
                }
            }
            scopes = next_scopes;
            if scopes.is_empty() {
                break;
            }
        }
    }

    let mut out = Vec::with_capacity(scopes.len());
    for scope in scopes {
        if phase2_where {
            if let Some(where_expr) = stmt.where_clause.as_ref() {
                if !eval_binding_bool(where_expr, &scope)? {
                    continue;
                }
            }
        }
        if let Some(incase_expr) = plan.incase.as_ref() {
            if !eval_binding_bool(incase_expr, &scope)? {
                continue;
            }
        }
        let row = match plan.fields.as_ref() {
            None => scope.clone(),
            Some(fields) => project_do_fields(fields, &scope)?,
        };
        if out.len() >= MAX_STDLIB_ARRAY_ELEMS {
            return Err(format!(
                "FOREACH expansion exceeds maximum of {MAX_STDLIB_ARRAY_ELEMS} rows"
            ));
        }
        out.push(row);
    }
    Ok(Some(out))
}

fn project_do_fields(
    fields: &[(Expr, Option<String>)],
    base_scope: &Map<String, Value>,
) -> Result<Map<String, Value>, String> {
    let mut scope = base_scope.clone();
    let mut row = Map::new();
    for (idx, (expr, alias)) in fields.iter().enumerate() {
        let eval_val = std_eval::eval_expr_val(expr, &scope)?;
        let alias_opt = alias.as_deref();
        let target = if let Some(alias_str) = alias_opt {
            std_path::parse_alias_target(alias_str)?
        } else {
            AliasTarget {
                segments: vec![AliasSegment::Field(foreach_output_key(expr, idx))],
            }
        };
        std_path::assign_target(&mut row, &target, eval_val.clone().into_json_value())?;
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
    Ok(row)
}
