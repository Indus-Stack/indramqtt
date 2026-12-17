//! Alias-path AST, target assignment, and bracket/range sentinel builders
//! for the standard rule SQL dialect.

use crate::std_sql::{Parser, StdParseError, Tok};
use crate::stdlib::MAX_STDLIB_ARRAY_ELEMS;
use rekuiper_sql::{Expr, UnaryOperator};
use serde_json::{Map, Value};

/// Sentinel function name for bracket array literals `[e1, e2, ...]`.
pub(crate) const STD_ARRAY_CALL: &str = "__std_array";
/// Sentinel function name for inclusive range literals `[lo..hi]`.
pub(crate) const STD_RANGE_CALL: &str = "__std_range";
/// Sentinel function name for inclusive range indexing `expr[lo..hi]`.
pub(crate) const STD_RANGE_INDEX_CALL: &str = "__std_range_index";

/// One segment in an `AS` or unaliased projection target path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AliasSegment {
    Field(String),
    /// Append to an array (`c[-0]`).
    Append,
    /// Prepend to an array (`c[0]`).
    Prepend,
    /// 1-based array element (`c[1]`, `payload.x[2]`).
    Index(i64),
}

/// Parsed projection target path (plain, dotted, or indexed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AliasTarget {
    pub(crate) segments: Vec<AliasSegment>,
}

/// Build a string-literal or quoted-identifier token preserving quote kind.
pub(crate) fn str_tok(quote: char, out: String) -> Tok {
    if quote == '\'' {
        Tok::Str(out)
    } else {
        Tok::QuotedIdent(out)
    }
}

/// Parse infix `DIV` at multiplicative precedence when present.
pub(crate) fn try_parse_div(
    p: &mut Parser,
    left: &Expr,
    parse_unary: fn(&mut Parser) -> Result<Expr, StdParseError>,
) -> Result<Option<Expr>, StdParseError> {
    if matches!(p.peek().map(|t| &t.tok), Some(Tok::Word(w)) if w.eq_ignore_ascii_case("DIV")) {
        p.next();
        let right = parse_unary(p)?;
        return Ok(Some(Expr::Call {
            name: "div".to_string(),
            args: vec![left.clone(), right],
        }));
    }
    Ok(None)
}

/// Build an array-literal sentinel call.
pub(crate) fn build_array_call(args: Vec<Expr>) -> Expr {
    Expr::Call {
        name: STD_ARRAY_CALL.to_string(),
        args,
    }
}

/// Build a range-literal sentinel call.
pub(crate) fn build_range_call(lo: Expr, hi: Expr) -> Expr {
    Expr::Call {
        name: STD_RANGE_CALL.to_string(),
        args: vec![lo, hi],
    }
}

/// Build a range-index sentinel call.
pub(crate) fn build_range_index_call(base: Expr, lo: Expr, hi: Expr) -> Expr {
    Expr::Call {
        name: STD_RANGE_INDEX_CALL.to_string(),
        args: vec![base, lo, hi],
    }
}

fn eat_rbracket(p: &mut Parser) -> Result<(), StdParseError> {
    if matches!(p.peek().map(|t| &t.tok), Some(Tok::RBracket)) {
        p.next();
        Ok(())
    } else {
        Err(p.err_here("expected ']'"))
    }
}

/// Parse `[...]` array literal or `[lo..hi]` inclusive range literal after `[`.
pub(crate) fn parse_bracket_literal(
    p: &mut Parser,
    parse_expr: fn(&mut Parser) -> Result<Expr, StdParseError>,
) -> Result<Expr, StdParseError> {
    if matches!(p.peek().map(|t| &t.tok), Some(Tok::RBracket)) {
        p.next();
        return Ok(build_array_call(Vec::new()));
    }
    let first = parse_expr(p)?;
    if matches!(p.peek().map(|t| &t.tok), Some(Tok::DotDot)) {
        p.next();
        let hi = parse_expr(p)?;
        eat_rbracket(p)?;
        return Ok(build_range_call(first, hi));
    }
    let mut elems = vec![first];
    while matches!(p.peek().map(|t| &t.tok), Some(Tok::Comma)) {
        p.next();
        elems.push(parse_expr(p)?);
    }
    eat_rbracket(p)?;
    Ok(build_array_call(elems))
}

/// Parse `..hi]` for inclusive range indexing after `base[first`.
pub(crate) fn parse_range_index(
    p: &mut Parser,
    base: Expr,
    first: Expr,
    parse_expr: fn(&mut Parser) -> Result<Expr, StdParseError>,
) -> Result<Expr, StdParseError> {
    p.next();
    let hi = parse_expr(p)?;
    eat_rbracket(p)?;
    Ok(build_range_index_call(base, first, hi))
}

/// Parse optional dotted/indexed alias suffixes (`.field`, `[0]`, `[-0]`, `[N]`)
/// after an `AS <head>` token.
pub(crate) fn parse_alias_suffix(p: &mut Parser, mut out: String) -> Result<String, StdParseError> {
    loop {
        match p.peek().map(|t| &t.tok) {
            Some(Tok::Dot) => {
                p.next();
                match p.next() {
                    Some(t) => match t.tok {
                        Tok::Word(w) | Tok::Str(w) | Tok::QuotedIdent(w) => {
                            out.push('.');
                            out.push_str(&w);
                        }
                        _ => {
                            return Err(StdParseError::new(
                                t.line,
                                t.column,
                                "expected a field name after '.'",
                            ));
                        }
                    },
                    None => return Err(p.err_here("expected a field name after '.'")),
                }
            }
            Some(Tok::LBracket) => {
                p.next();
                let neg = if matches!(p.peek().map(|t| &t.tok), Some(Tok::Minus)) {
                    p.next();
                    true
                } else {
                    false
                };
                let num_str = match p.next() {
                    Some(t) => match t.tok {
                        Tok::Num(n) if n.as_i64().is_some() => n.to_string(),
                        _ => {
                            return Err(StdParseError::new(
                                t.line,
                                t.column,
                                "expected an integer index in alias",
                            ));
                        }
                    },
                    None => return Err(p.err_here("expected an integer index in alias")),
                };
                eat_rbracket(p)?;
                out.push('[');
                if neg {
                    out.push('-');
                }
                out.push_str(&num_str);
                out.push(']');
            }
            _ => break,
        }
    }
    Ok(out)
}

/// Return true when `expr` is a negative integer literal or negated positive
/// integer literal so `rewrite_1based` preserves negative 1-based indices.
pub(crate) fn is_negative_index(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(v) => v.as_i64().is_some_and(|n| n < 0),
        Expr::UnaryOp {
            op: UnaryOperator::Neg,
            expr: inner,
        } => matches!(inner.as_ref(), Expr::Literal(v) if v.as_i64().is_some_and(|n| n > 0)),
        _ => false,
    }
}

/// Parse a formatted alias target string (`b.c`, `c[0]`, `c[-0]`,
/// `payload.x[2].y`) into an [`AliasTarget`].
pub(crate) fn parse_alias_target(raw: &str) -> Result<AliasTarget, String> {
    if !raw.contains('.') && !raw.contains('[') {
        return Ok(AliasTarget {
            segments: vec![AliasSegment::Field(raw.to_string())],
        });
    }
    let bytes = raw.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut segments = Vec::new();
    while i < len {
        if bytes[i] == b'.' {
            i += 1;
            continue;
        }
        if bytes[i] == b'[' {
            i += 1;
            let start = i;
            while i < len && bytes[i] != b']' {
                i += 1;
            }
            if i >= len {
                return Err(format!("unterminated '[' in alias '{raw}'"));
            }
            let inner = raw[start..i].trim();
            i += 1;
            if inner == "-0" {
                segments.push(AliasSegment::Append);
            } else if inner == "0" {
                segments.push(AliasSegment::Prepend);
            } else {
                let idx = inner
                    .parse::<i64>()
                    .map_err(|_| format!("invalid array index '{inner}' in alias '{raw}'"))?;
                segments.push(AliasSegment::Index(idx));
            }
            continue;
        }
        let start = i;
        while i < len && bytes[i] != b'.' && bytes[i] != b'[' {
            i += 1;
        }
        let field = &raw[start..i];
        if field.is_empty() {
            return Err(format!("empty field segment in alias '{raw}'"));
        }
        segments.push(AliasSegment::Field(field.to_string()));
    }
    if segments.is_empty() {
        return Err(format!("empty alias target '{raw}'"));
    }
    Ok(AliasTarget { segments })
}

/// Derive an unaliased projection target path from an expression when its root
/// is a field identifier (e.g. `payload.x[2].y`, `payload.a[1..4]`).
pub(crate) fn target_from_expr(expr: &Expr) -> Option<AliasTarget> {
    let mut rev = Vec::new();
    let mut cur = expr;
    loop {
        match cur {
            Expr::Identifier(name) => {
                rev.push(AliasSegment::Field(name.clone()));
                rev.reverse();
                return Some(AliasTarget { segments: rev });
            }
            Expr::FieldAccess { parent, field } => {
                rev.push(AliasSegment::Field(field.clone()));
                cur = parent;
            }
            Expr::Index { base, index } => {
                let idx = match index.as_ref() {
                    Expr::Literal(v) => v.as_i64().map(|n| if n >= 0 { n + 1 } else { n }),
                    Expr::UnaryOp {
                        op: UnaryOperator::Neg,
                        expr: inner,
                    } => match inner.as_ref() {
                        Expr::Literal(v) => v.as_i64().map(|n| -n),
                        _ => None,
                    },
                    _ => None,
                }?;
                rev.push(AliasSegment::Index(idx));
                cur = base;
            }
            Expr::Call { name, args } if name == STD_RANGE_INDEX_CALL && !args.is_empty() => {
                cur = &args[0];
            }
            _ => return None,
        }
    }
}

/// Deep-merge `src` into `dst`, preserving sibling keys on nested objects.
fn deep_merge_object(dst: &mut Map<String, Value>, src: Map<String, Value>) {
    for (key, val) in src {
        match (dst.get_mut(&key), val) {
            (Some(Value::Object(dst_child)), Value::Object(src_child)) => {
                deep_merge_object(dst_child, src_child);
            }
            (_, val) => {
                dst.insert(key, val);
            }
        }
    }
}

/// Assign `value` at `target` inside `root`, deep-merging objects and
/// handling `Append` (`[-0]`), `Prepend` (`[0]`), and 1-based `Index(N)`.
pub(crate) fn assign_target(
    root: &mut Map<String, Value>,
    target: &AliasTarget,
    value: Value,
) -> Result<(), String> {
    let Some((first, rest)) = target.segments.split_first() else {
        return Err("empty alias target".to_string());
    };
    let AliasSegment::Field(head) = first else {
        return Err("alias target must start with a field name".to_string());
    };
    if rest.is_empty() {
        match (root.get_mut(head), value) {
            (Some(Value::Object(dst)), Value::Object(src)) => {
                deep_merge_object(dst, src);
            }
            (Some(Value::Object(dst)), Value::String(s)) if head == "payload" => {
                if let Ok(Value::Object(src)) = serde_json::from_str::<Value>(&s) {
                    deep_merge_object(dst, src);
                } else {
                    root.insert(head.clone(), Value::String(s));
                }
            }
            (_, val) => {
                root.insert(head.clone(), val);
            }
        }
        return Ok(());
    }
    if let Some(slot) = root.get_mut(head) {
        if head == "payload" {
            if let Value::String(s) = slot {
                if let Ok(parsed @ (Value::Object(_) | Value::Array(_))) =
                    serde_json::from_str::<Value>(s)
                {
                    *slot = parsed;
                }
            }
        }
        assign_into_value(slot, rest, value, true)
    } else {
        let mut slot = Value::Null;
        assign_into_value(&mut slot, rest, value, false)?;
        root.insert(head.clone(), slot);
        Ok(())
    }
}

fn assign_into_value(
    slot: &mut Value,
    segments: &[AliasSegment],
    value: Value,
    existed: bool,
) -> Result<(), String> {
    let Some((first, rest)) = segments.split_first() else {
        match (slot, value) {
            (Value::Object(dst), Value::Object(src)) => {
                deep_merge_object(dst, src);
            }
            (dst, val) => {
                *dst = val;
            }
        }
        return Ok(());
    };

    match first {
        AliasSegment::Field(name) => {
            if !slot.is_object() {
                *slot = Value::Object(Map::new());
            }
            let Value::Object(map) = slot else {
                return Err("expected object container".to_string());
            };
            if rest.is_empty() {
                match (map.get_mut(name), value) {
                    (Some(Value::Object(dst)), Value::Object(src)) => {
                        deep_merge_object(dst, src);
                    }
                    (_, val) => {
                        map.insert(name.clone(), val);
                    }
                }
                return Ok(());
            }
            if let Some(child) = map.get_mut(name) {
                assign_into_value(child, rest, value, true)
            } else {
                let mut child = Value::Null;
                assign_into_value(&mut child, rest, value, false)?;
                map.insert(name.clone(), child);
                Ok(())
            }
        }
        AliasSegment::Append => {
            let mut elem = Value::Null;
            let val_to_push = if rest.is_empty() {
                value
            } else {
                assign_into_value(&mut elem, rest, value, false)?;
                elem
            };
            if let Value::Array(arr) = slot {
                if arr.len() >= MAX_STDLIB_ARRAY_ELEMS {
                    return Err(format!(
                        "array exceeds maximum length of {MAX_STDLIB_ARRAY_ELEMS}"
                    ));
                }
                arr.push(val_to_push);
            } else {
                *slot = Value::Array(vec![val_to_push]);
            }
            Ok(())
        }
        AliasSegment::Prepend => {
            let mut elem = Value::Null;
            let val_to_insert = if rest.is_empty() {
                value
            } else {
                assign_into_value(&mut elem, rest, value, false)?;
                elem
            };
            if let Value::Array(arr) = slot {
                if arr.len() >= MAX_STDLIB_ARRAY_ELEMS {
                    return Err(format!(
                        "array exceeds maximum length of {MAX_STDLIB_ARRAY_ELEMS}"
                    ));
                }
                arr.insert(0, val_to_insert);
            } else {
                *slot = Value::Array(vec![val_to_insert]);
            }
            Ok(())
        }
        AliasSegment::Index(n) => {
            if *n < 1 || (*n as usize) > MAX_STDLIB_ARRAY_ELEMS {
                return Err(format!(
                    "array alias index {n} out of range 1..={MAX_STDLIB_ARRAY_ELEMS}"
                ));
            }
            let idx = (*n as usize) - 1;
            if existed {
                if let Value::Array(arr) = slot {
                    while arr.len() <= idx {
                        arr.push(Value::Null);
                    }
                    return assign_into_value(&mut arr[idx], rest, value, true);
                }
            }
            let mut elem = Value::Null;
            assign_into_value(&mut elem, rest, value, false)?;
            *slot = Value::Array(vec![elem]);
            Ok(())
        }
    }
}
