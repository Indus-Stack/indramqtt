//! Pure-Rust `jq` subset parser and budgeted evaluator.

use crate::stdlib::{count_jq_timeout, MAX_JQ_PATH_SEGMENTS, MAX_STDLIB_STRING_BYTES};
use serde_json::{Map, Number, Value};
use std::fmt;
use std::time::Instant;

/// Maximum number of items a single `jq` evaluation may emit.
/// Reason: matches `MAX_STDLIB_ARRAY_ELEMS` to bound memory on `.[]` and `+`.
pub const MAX_JQ_OUTPUT_ITEMS: usize = 10_000;

/// Maximum AST nesting depth for `jq` filter expressions.
/// Reason: prevents stack overflow on deeply nested parentheses or pipes.
const MAX_JQ_PARSE_DEPTH: usize = 128;

/// Error returned by [`eval_jq`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JqError {
    /// Evaluation exceeded the cooperative deadline or `MAX_JQ_PATH_SEGMENTS`.
    Timeout,
    /// Filter syntax is invalid or unsupported.
    Syntax(String),
    /// Runtime operand type is incompatible with the operation.
    Type(String),
    /// Output item count or string byte length exceeded its bound.
    Limit(String),
}

impl fmt::Display for JqError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => write!(f, "jq evaluation exceeded budget"),
            Self::Syntax(msg) => write!(f, "invalid jq filter: {msg}"),
            Self::Type(msg) => write!(f, "jq type error: {msg}"),
            Self::Limit(msg) => write!(f, "jq limit exceeded: {msg}"),
        }
    }
}

#[derive(Debug, Clone)]
enum Step {
    Field(String),
    Iter,
}

#[derive(Debug, Clone)]
enum Expr {
    Path(Vec<Step>),
    Literal(Value),
    Add(Box<Expr>, Box<Expr>),
    Pipe(Box<Expr>, Box<Expr>),
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
    depth: usize,
}

impl<'a> Parser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            pos: 0,
            depth: 0,
        }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&mut self) -> Option<u8> {
        self.skip_ws();
        self.bytes.get(self.pos).copied()
    }

    fn parse_pipe(&mut self) -> Result<Expr, JqError> {
        let mut lhs = self.parse_add()?;
        while self.peek() == Some(b'|') {
            self.pos += 1;
            let rhs = self.parse_add()?;
            lhs = Expr::Pipe(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_add(&mut self) -> Result<Expr, JqError> {
        let mut lhs = self.parse_primary()?;
        while self.peek() == Some(b'+') {
            self.pos += 1;
            let rhs = self.parse_primary()?;
            lhs = Expr::Add(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_primary(&mut self) -> Result<Expr, JqError> {
        if self.depth >= MAX_JQ_PARSE_DEPTH {
            return Err(JqError::Syntax("expression nesting too deep".to_string()));
        }
        match self.peek() {
            Some(b'(') => {
                self.pos += 1;
                self.depth += 1;
                let inner = self.parse_pipe()?;
                self.depth -= 1;
                if self.peek() != Some(b')') {
                    return Err(JqError::Syntax("expected ')'".to_string()));
                }
                self.pos += 1;
                Ok(inner)
            }
            Some(b'.') => self.parse_path(),
            Some(b'"') => Ok(Expr::Literal(Value::String(self.parse_quoted_str()?))),
            Some(b'-') | Some(b'0'..=b'9') => {
                Ok(Expr::Literal(Value::Number(self.parse_number()?)))
            }
            Some(c) if c.is_ascii_alphabetic() => self.parse_keyword_literal(),
            Some(c) => Err(JqError::Syntax(format!(
                "unexpected character '{}'",
                c as char
            ))),
            None => Err(JqError::Syntax("unexpected end of filter".to_string())),
        }
    }

    fn parse_path(&mut self) -> Result<Expr, JqError> {
        self.pos += 1; // consume leading '.'
        let mut steps = Vec::new();
        let mut field_count = 0usize;

        // First segment after leading '.' may be an identifier, quoted key, or '[]'.
        if self.pos < self.bytes.len() {
            if self.bytes[self.pos] == b'[' {
                steps.push(self.parse_bracket_step(&mut field_count)?);
            } else if self.bytes[self.pos] == b'"' {
                field_count += 1;
                steps.push(Step::Field(self.parse_quoted_str()?));
            } else if is_ident_start(self.bytes[self.pos]) {
                field_count += 1;
                steps.push(Step::Field(self.parse_ident()));
            } else if !self.bytes[self.pos].is_ascii_whitespace()
                && !matches!(self.bytes[self.pos], b'|' | b'+' | b')')
            {
                return Err(JqError::Syntax(format!(
                    "unexpected character '{}' in path",
                    self.bytes[self.pos] as char
                )));
            }
        }

        // Subsequent chained '.field', '."field"', '.[]', or '[]' steps.
        while self.pos < self.bytes.len() {
            if self.bytes[self.pos] == b'[' {
                steps.push(self.parse_bracket_step(&mut field_count)?);
            } else if self.bytes[self.pos] == b'.' {
                self.pos += 1;
                if self.pos >= self.bytes.len() {
                    return Err(JqError::Syntax("trailing '.' in path".to_string()));
                }
                if self.bytes[self.pos] == b'[' {
                    steps.push(self.parse_bracket_step(&mut field_count)?);
                } else if self.bytes[self.pos] == b'"' {
                    field_count += 1;
                    steps.push(Step::Field(self.parse_quoted_str()?));
                } else if is_ident_start(self.bytes[self.pos]) {
                    field_count += 1;
                    steps.push(Step::Field(self.parse_ident()));
                } else {
                    return Err(JqError::Syntax("expected field name after '.'".to_string()));
                }
            } else {
                break;
            }
        }

        if field_count > MAX_JQ_PATH_SEGMENTS {
            count_jq_timeout();
            return Err(JqError::Timeout);
        }

        Ok(Expr::Path(steps))
    }

    fn parse_bracket_step(&mut self, field_count: &mut usize) -> Result<Step, JqError> {
        self.pos += 1; // consume '['
        if self.pos < self.bytes.len() && self.bytes[self.pos] == b']' {
            self.pos += 1;
            return Ok(Step::Iter);
        }
        if self.pos < self.bytes.len() && self.bytes[self.pos] == b'"' {
            let key = self.parse_quoted_str()?;
            if self.pos < self.bytes.len() && self.bytes[self.pos] == b']' {
                self.pos += 1;
                *field_count += 1;
                return Ok(Step::Field(key));
            }
        }
        Err(JqError::Syntax(
            "unsupported bracket expression".to_string(),
        ))
    }

    fn parse_ident(&mut self) -> String {
        let start = self.pos;
        while self.pos < self.bytes.len() && is_ident_continue(self.bytes[self.pos]) {
            self.pos += 1;
        }
        String::from_utf8_lossy(&self.bytes[start..self.pos]).into_owned()
    }

    fn parse_quoted_str(&mut self) -> Result<String, JqError> {
        let start = self.pos;
        self.pos += 1; // opening '"'
        let mut escaped = false;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            self.pos += 1;
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                let slice = std::str::from_utf8(&self.bytes[start..self.pos])
                    .map_err(|_| JqError::Syntax("invalid UTF-8 in string".to_string()))?;
                return serde_json::from_str::<String>(slice)
                    .map_err(|e| JqError::Syntax(format!("invalid string literal: {e}")));
            }
        }
        Err(JqError::Syntax("unterminated string literal".to_string()))
    }

    fn parse_number(&mut self) -> Result<Number, JqError> {
        let start = self.pos;
        if self.bytes.get(self.pos) == Some(&b'-') {
            self.pos += 1;
        }
        let digit_start = self.pos;
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        if self.pos == digit_start {
            return Err(JqError::Syntax("invalid number literal".to_string()));
        }
        if self.bytes.get(self.pos) == Some(&b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(JqError::Syntax("invalid float literal".to_string()));
            }
        }
        if matches!(self.bytes.get(self.pos), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(JqError::Syntax("invalid exponent in number".to_string()));
            }
        }
        let raw = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| JqError::Syntax("invalid UTF-8 in number".to_string()))?;
        serde_json::from_str::<Number>(raw)
            .map_err(|e| JqError::Syntax(format!("invalid number literal: {e}")))
    }

    fn parse_keyword_literal(&mut self) -> Result<Expr, JqError> {
        let ident = self.parse_ident();
        match ident.as_str() {
            "true" => Ok(Expr::Literal(Value::Bool(true))),
            "false" => Ok(Expr::Literal(Value::Bool(false))),
            "null" => Ok(Expr::Literal(Value::Null)),
            other => Err(JqError::Syntax(format!("unknown identifier '{other}'"))),
        }
    }
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Parse and evaluate a `jq` subset program against `doc` within `deadline`.
pub fn eval_jq(prog: &str, doc: &Value, deadline: Instant) -> Result<Vec<Value>, JqError> {
    if Instant::now() >= deadline {
        count_jq_timeout();
        return Err(JqError::Timeout);
    }
    let mut parser = Parser::new(prog.trim());
    let ast = parser.parse_pipe()?;
    if parser.peek().is_some() {
        return Err(JqError::Syntax("unexpected trailing input".to_string()));
    }
    eval_expr(&ast, doc, deadline)
}

fn eval_expr(expr: &Expr, input: &Value, deadline: Instant) -> Result<Vec<Value>, JqError> {
    if Instant::now() >= deadline {
        count_jq_timeout();
        return Err(JqError::Timeout);
    }
    match expr {
        Expr::Literal(v) => Ok(vec![v.clone()]),
        Expr::Path(steps) => eval_path(steps, input, deadline),
        Expr::Pipe(lhs, rhs) => {
            let left_stream = eval_expr(lhs, input, deadline)?;
            let mut out = Vec::new();
            for item in left_stream {
                let right_stream = eval_expr(rhs, &item, deadline)?;
                if out.len().saturating_add(right_stream.len()) > MAX_JQ_OUTPUT_ITEMS {
                    return Err(JqError::Limit(format!(
                        "output exceeds {MAX_JQ_OUTPUT_ITEMS} items"
                    )));
                }
                out.extend(right_stream);
            }
            Ok(out)
        }
        Expr::Add(lhs, rhs) => {
            let l_stream = eval_expr(lhs, input, deadline)?;
            let r_stream = eval_expr(rhs, input, deadline)?;
            let mut out = Vec::new();
            for l in &l_stream {
                for r in &r_stream {
                    if out.len() >= MAX_JQ_OUTPUT_ITEMS {
                        return Err(JqError::Limit(format!(
                            "output exceeds {MAX_JQ_OUTPUT_ITEMS} items"
                        )));
                    }
                    out.push(jq_add(l, r)?);
                }
            }
            Ok(out)
        }
    }
}

fn eval_path(steps: &[Step], input: &Value, deadline: Instant) -> Result<Vec<Value>, JqError> {
    if steps.is_empty() {
        return Ok(vec![input.clone()]);
    }
    let mut stream = vec![input.clone()];
    for step in steps {
        if Instant::now() >= deadline {
            count_jq_timeout();
            return Err(JqError::Timeout);
        }
        match step {
            Step::Field(key) => {
                let mut next = Vec::new();
                for cur in stream {
                    if let Value::Object(map) = cur {
                        if let Some(val) = map.get(key) {
                            next.push(val.clone());
                        }
                    }
                }
                stream = next;
            }
            Step::Iter => {
                let mut next = Vec::new();
                for cur in stream {
                    match cur {
                        Value::Array(arr) => {
                            if next.len().saturating_add(arr.len()) > MAX_JQ_OUTPUT_ITEMS {
                                return Err(JqError::Limit(format!(
                                    "output exceeds {MAX_JQ_OUTPUT_ITEMS} items"
                                )));
                            }
                            next.extend(arr);
                        }
                        Value::Object(map) => {
                            if next.len().saturating_add(map.len()) > MAX_JQ_OUTPUT_ITEMS {
                                return Err(JqError::Limit(format!(
                                    "output exceeds {MAX_JQ_OUTPUT_ITEMS} items"
                                )));
                            }
                            next.extend(map.into_values());
                        }
                        _ => {
                            return Err(JqError::Type(
                                "cannot iterate over non-array/non-object value".to_string(),
                            ));
                        }
                    }
                }
                stream = next;
            }
        }
        if stream.is_empty() {
            break;
        }
    }
    Ok(stream)
}

fn jq_add(lhs: &Value, rhs: &Value) -> Result<Value, JqError> {
    match (lhs, rhs) {
        (Value::Null, x) | (x, Value::Null) => Ok(x.clone()),
        (Value::Number(a), Value::Number(b)) => {
            if let (Some(ia), Some(ib)) = (
                a.as_i64()
                    .or_else(|| a.as_u64().and_then(|u| i64::try_from(u).ok())),
                b.as_i64()
                    .or_else(|| b.as_u64().and_then(|u| i64::try_from(u).ok())),
            ) {
                if let Some(sum) = ia.checked_add(ib) {
                    return Ok(Value::from(sum));
                }
            }
            match (a.as_f64(), b.as_f64()) {
                (Some(fa), Some(fb)) => Number::from_f64(fa + fb)
                    .map(Value::Number)
                    .ok_or_else(|| JqError::Type("non-finite numeric addition".to_string())),
                _ => Err(JqError::Type("invalid numeric operand".to_string())),
            }
        }
        (Value::String(a), Value::String(b)) => {
            let total = a.len().saturating_add(b.len());
            if total > MAX_STDLIB_STRING_BYTES {
                return Err(JqError::Limit(format!(
                    "string concatenation exceeds {MAX_STDLIB_STRING_BYTES} bytes"
                )));
            }
            let mut out = String::with_capacity(total);
            out.push_str(a);
            out.push_str(b);
            Ok(Value::String(out))
        }
        (Value::Array(a), Value::Array(b)) => {
            let total = a.len().saturating_add(b.len());
            if total > MAX_JQ_OUTPUT_ITEMS {
                return Err(JqError::Limit(format!(
                    "array concatenation exceeds {MAX_JQ_OUTPUT_ITEMS} items"
                )));
            }
            let mut out = Vec::with_capacity(total);
            out.extend(a.iter().cloned());
            out.extend(b.iter().cloned());
            Ok(Value::Array(out))
        }
        (Value::Object(a), Value::Object(b)) => {
            let mut out: Map<String, Value> = a.clone();
            for (k, v) in b {
                out.insert(k.clone(), v.clone());
            }
            Ok(Value::Object(out))
        }
        _ => Err(JqError::Type(
            "incompatible operand types for '+'".to_string(),
        )),
    }
}
