//! PostgreSQL sink over the native wire protocol.
//!
//! MQTT events become parameterized `INSERT` rows: `$1` is the topic,
//! `$2` the QoS level, `$3` the raw payload (cast server-side, e.g.
//! `$3::jsonb`); any other `$N` marker is rejected so statements can
//! never address unbound parameters. The production write path runs on
//! the maintained `tokio-postgres` driver with a `rustls` TLS connector
//! ([`DriverPgTransport`]): values travel bound out-of-band through the
//! driver's extended-protocol path, so SQL injection is structurally
//! impossible. The [`PgTransport`] boundary keeps unit tests
//! broker-free ([`MemoryPgTransport`]).

use super::{ConnectorError, Result, Sink};
use async_trait::async_trait;
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify};

fn default_pool_size() -> usize {
    10
}

fn default_batch_size() -> usize {
    100
}

fn default_batch_timeout_ms() -> u64 {
    50
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgreSqlSinkConfig {
    pub connection_url: String,
    pub sql_template: String,
    #[serde(default = "default_pool_size")]
    pub pool_size: usize,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_batch_timeout_ms")]
    pub batch_timeout_ms: u64,
}

impl PostgreSqlSinkConfig {
    pub fn validate(&self) -> Result<()> {
        if self.connection_url.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "postgres connection_url must not be empty".to_string(),
            ));
        }
        if self.sql_template.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "postgres sql_template must not be empty".to_string(),
            ));
        }
        let compiled = compile_template_sql(&self.sql_template, SqlPlaceholderStyle::Dollar);
        if compiled.params.is_empty() {
            validate_placeholders(&self.sql_template)?;
        }
        if self.batch_size > 1 {
            validate_batch_sql(&self.sql_template)?;
        }
        if self.pool_size == 0 {
            return Err(ConnectorError::Dispatch(
                "postgres pool_size must be >= 1".to_string(),
            ));
        }
        if self.batch_size == 0 {
            return Err(ConnectorError::Dispatch(
                "postgres batch_size must be >= 1".to_string(),
            ));
        }
        Ok(())
    }
}

/// Scan a template for `$N` markers outside strings, quoted identifiers,
/// and comments. Only `$1..=$3` exist (`$1` topic, `$2` QoS, `$3`
/// payload); anything else is rejected so unbound parameters can never
/// reach the server.
/// All `$n` markers referenced outside strings/comments, in order.
/// Shared with the TimescaleDB sink (same wire protocol, wider shape).
pub fn referenced_params(template: &str) -> Result<Vec<u32>> {
    let chars: Vec<char> = template.chars().collect();
    let n = chars.len();
    let mut found = Vec::new();
    let mut i = 0;
    let mut in_string: Option<char> = None;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    while i < n {
        let c = chars[i];
        if in_line_comment {
            if c == '\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if c == '*' && i + 1 < n && chars[i + 1] == '/' {
                in_block_comment = false;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if let Some(quote) = in_string {
            if c == quote {
                if quote == '\'' && i + 1 < n && chars[i + 1] == '\'' {
                    i += 2; // escaped quote
                } else {
                    in_string = None;
                    i += 1;
                }
            } else {
                i += 1;
            }
            continue;
        }
        match c {
            '\'' | '"' => {
                in_string = Some(c);
                i += 1;
            }
            '-' if i + 1 < n && chars[i + 1] == '-' => {
                in_line_comment = true;
                i += 2;
            }
            '/' if i + 1 < n && chars[i + 1] == '*' => {
                in_block_comment = true;
                i += 2;
            }
            '$' => {
                let mut j = i + 1;
                while j < n && chars[j].is_ascii_digit() {
                    j += 1;
                }
                if j == i + 1 {
                    i += 1; // lone `$`: not a marker (e.g. dollar quoting edge)
                    continue;
                }
                let number: u32 =
                    chars[i + 1..j]
                        .iter()
                        .collect::<String>()
                        .parse()
                        .map_err(|_| {
                            ConnectorError::Dispatch(
                                "postgres parameter number overflow".to_string(),
                            )
                        })?;
                found.push(number);
                i = j;
            }
            _ => {
                i += 1;
            }
        }
    }
    Ok(found)
}

fn validate_placeholders(template: &str) -> Result<()> {
    for number in referenced_params(template)? {
        if number == 0 || number > 3 {
            return Err(ConnectorError::Dispatch(format!(
                "postgres only $1 (topic), $2 (qos) and $3 (payload) exist, got ${number}"
            )));
        }
    }
    Ok(())
}

/// Validate that a batch SQL template does not return rows. Row-returning
/// statements (SELECT or similar) are rejected for `batch_size > 1`
/// because a batch write must never produce a result set.
///
/// The validator skips single-quoted literals (`'...'` with `''` escapes
/// and `E'...'` backslash escapes), double-quoted identifiers (`"..."`),
/// `--` line comments, and nested `/* ... */` block comments. It also
/// skips strict PostgreSQL dollar-quoted strings (`$$...$$` or
/// `$tag$...$tag$` where `tag` starts with ASCII letter or `_`), never
/// misparsing `$1` or `${...}` placeholders. Identifiers with keyword
/// substrings (`returning_at`, `selected_id`), string literals (`'SELECT'`),
/// and comments (`/* RETURNING */`) stay accepted.
///
/// Returns `Err` when a row-returning top-level statement is found at
/// depth 0 (outside of strings, comments, or dollar-quotes). Batch size
/// `1` preserves existing validation behaviour (callers may still call
/// this, but the check is only enforced when `batch_size > 1`).
pub fn validate_batch_sql(sql: &str) -> Result<()> {
    if is_row_returning_sql(sql) {
        return Err(ConnectorError::Dispatch(
            "postgres sql_template must not return rows (no SELECT)".to_string(),
        ));
    }
    Ok(())
}

/// Scan `sql` for row-returning statements at the top level (depth 0),
/// skipping single-quoted literals (`'...'` and `E'...'`), double-quoted
/// identifiers, line and nested block comments, and strict dollar-quoted
/// strings. Returns `true` when a row-returning keyword is found at depth 0.
fn is_row_returning_sql(sql: &str) -> bool {
    let b = sql.as_bytes();
    let n = b.len();
    let mut depth: usize = 0;
    let mut i: usize = 0;
    let mut at_stmt_start = true;
    // Track the last DML keyword at depth 0 to avoid flagging VALUES in INSERT
    // or TABLE in CREATE/DROP/ALTER/TRUNCATE TABLE.
    let mut last_dml_keyword: Option<&'static str> = None;
    // True when inside a VALUES clause following INSERT; parenthesized
    // scalar subqueries there are allowed (e.g. INSERT ... VALUES ((SELECT 1))).
    let mut in_values_clause = false;

    while i < n {
        let c = b[i];

        // Nested block comments /* /* ... */ */
        if c == b'/' && i + 1 < n && b[i + 1] == b'*' {
            let mut comment_depth: usize = 1;
            i += 2;
            while i < n && comment_depth > 0 {
                if b[i] == b'/' && i + 1 < n && b[i + 1] == b'*' {
                    comment_depth += 1;
                    i += 2;
                } else if b[i] == b'*' && i + 1 < n && b[i + 1] == b'/' {
                    comment_depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if comment_depth > 0 {
                return false;
            }
            continue;
        }

        // Line comments -- ...
        if c == b'-' && i + 1 < n && b[i + 1] == b'-' {
            i += 2;
            while i < n && b[i] != b'\n' && b[i] != b'\r' {
                i += 1;
            }
            continue;
        }

        // Extended single-quoted literal E'...' / e'...' with backslash escapes and ''
        if (c == b'E' || c == b'e')
            && i + 1 < n
            && b[i + 1] == b'\''
            && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_'))
        {
            at_stmt_start = false;
            i += 2;
            while i < n {
                if b[i] == b'\\' {
                    i = (i + 2).min(n);
                } else if b[i] == b'\'' {
                    if i + 1 < n && b[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }

        // Single-quoted literal '...' with '' escapes
        if c == b'\'' {
            at_stmt_start = false;
            i += 1;
            while i < n {
                if b[i] == b'\'' {
                    if i + 1 < n && b[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }

        // Double-quoted identifier "..." with "" escapes
        if c == b'"' {
            at_stmt_start = false;
            i += 1;
            while i < n {
                if b[i] == b'"' {
                    if i + 1 < n && b[i + 1] == b'"' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }

        // Strict PostgreSQL dollar-quoted strings $$...$$ or $tag$...$tag$
        if c == b'$' {
            let mut j = i + 1;
            let valid_tag = if j < n && b[j] == b'$' {
                true
            } else if j < n && (b[j].is_ascii_alphabetic() || b[j] == b'_') {
                j += 1;
                while j < n && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
                    j += 1;
                }
                j < n && b[j] == b'$'
            } else {
                false
            };
            if valid_tag {
                at_stmt_start = false;
                let delim = &b[i..=j];
                let delim_len = delim.len();
                let search_start = j + 1;
                if let Some(pos) = b[search_start..]
                    .windows(delim_len)
                    .position(|w| w == delim)
                {
                    i = search_start + pos + delim_len;
                    continue;
                }
                return false;
            }
            at_stmt_start = false;
            i += 1;
            continue;
        }

        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }

        match c {
            b'(' => {
                if depth == 0
                    && at_stmt_start
                    && !in_values_clause
                    && last_dml_keyword.is_none()
                    && peek_parenthesized_row_keyword(&b[i..])
                {
                    return true;
                }
                at_stmt_start = false;
                depth += 1;
                i += 1;
                continue;
            }
            b')' => {
                at_stmt_start = false;
                depth = depth.saturating_sub(1);
                i += 1;
                continue;
            }
            b';' => {
                at_stmt_start = true;
                last_dml_keyword = None;
                in_values_clause = false;
                i += 1;
                continue;
            }
            _ => {}
        }

        if depth == 0 && (c.is_ascii_alphabetic() || c == b'_') {
            let mut j = i + 1;
            while j < n && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
                j += 1;
            }
            let word = &b[i..j];
            at_stmt_start = false;

            if word.eq_ignore_ascii_case(b"returning")
                || word.eq_ignore_ascii_case(b"select")
                || word.eq_ignore_ascii_case(b"show")
                || word.eq_ignore_ascii_case(b"explain")
                || word.eq_ignore_ascii_case(b"fetch")
            {
                return true;
            }
            if word.eq_ignore_ascii_case(b"values") {
                if last_dml_keyword != Some("insert") {
                    return true;
                }
                last_dml_keyword = None;
                in_values_clause = true;
            } else if word.eq_ignore_ascii_case(b"table") {
                if last_dml_keyword != Some("other") {
                    return true;
                }
                last_dml_keyword = None;
            } else if word.eq_ignore_ascii_case(b"insert") {
                last_dml_keyword = Some("insert");
            } else if word.eq_ignore_ascii_case(b"update")
                || word.eq_ignore_ascii_case(b"delete")
                || word.eq_ignore_ascii_case(b"create")
                || word.eq_ignore_ascii_case(b"drop")
                || word.eq_ignore_ascii_case(b"alter")
                || word.eq_ignore_ascii_case(b"truncate")
            {
                last_dml_keyword = Some("other");
            } else if word.eq_ignore_ascii_case(b"with") {
                last_dml_keyword = None;
            }

            i = j;
            continue;
        }

        at_stmt_start = false;
        i += 1;
    }

    false
}

/// Peek past leading `(` and whitespace/comments to see if a top-level
/// parenthesized statement begins with a row-returning keyword.
fn peek_parenthesized_row_keyword(b: &[u8]) -> bool {
    let n = b.len();
    let mut i = 0;
    while i < n {
        if b[i] == b'(' || b[i].is_ascii_whitespace() {
            i += 1;
        } else if b[i] == b'/' && i + 1 < n && b[i + 1] == b'*' {
            let mut depth: usize = 1;
            i += 2;
            while i < n && depth > 0 {
                if b[i] == b'/' && i + 1 < n && b[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if b[i] == b'*' && i + 1 < n && b[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
        } else if b[i] == b'-' && i + 1 < n && b[i + 1] == b'-' {
            i += 2;
            while i < n && b[i] != b'\n' && b[i] != b'\r' {
                i += 1;
            }
        } else {
            break;
        }
    }
    if i >= n || !(b[i].is_ascii_alphabetic() || b[i] == b'_') {
        return false;
    }
    let mut j = i + 1;
    while j < n && (b[j].is_ascii_alphanumeric() || b[j] == b'_') {
        j += 1;
    }
    let word = &b[i..j];
    word.eq_ignore_ascii_case(b"select")
        || word.eq_ignore_ascii_case(b"values")
        || word.eq_ignore_ascii_case(b"table")
        || word.eq_ignore_ascii_case(b"show")
        || word.eq_ignore_ascii_case(b"explain")
        || word.eq_ignore_ascii_case(b"fetch")
}

/// Placeholder dialect used when compiling `${field}` SQL templates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlPlaceholderStyle {
    Dollar,
    Question,
    AtP,
    Colon,
}

/// Typed SQL bind value compiled from a `${field}` placeholder.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlParam {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

impl SqlParam {
    pub fn from_json(value: &serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(b) => Self::Bool(*b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Self::Int(i)
                } else if let Some(f) = n.as_f64() {
                    Self::Float(f)
                } else {
                    Self::Text(n.to_string())
                }
            }
            serde_json::Value::String(s) => Self::Text(s.clone()),
            other => Self::Text(other.to_string()),
        }
    }

    pub fn to_lossy_bytes(&self) -> Vec<u8> {
        match self {
            Self::Null => Vec::new(),
            Self::Bool(b) => b.to_string().into_bytes(),
            Self::Int(i) => i.to_string().into_bytes(),
            Self::Float(f) => f.to_string().into_bytes(),
            Self::Text(s) => s.as_bytes().to_vec(),
        }
    }
}

impl tokio_postgres::types::ToSql for SqlParam {
    fn to_sql(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        use tokio_postgres::types::{IsNull, Type};
        match self {
            Self::Null => Ok(IsNull::Yes),
            Self::Bool(b) => match *ty {
                Type::BOOL => {
                    out.extend_from_slice(&[u8::from(*b)]);
                    Ok(IsNull::No)
                }
                _ => {
                    out.extend_from_slice(if *b { b"true" } else { b"false" });
                    Ok(IsNull::No)
                }
            },
            Self::Int(i) => match *ty {
                Type::INT2 => {
                    let v = i16::try_from(*i)?;
                    out.extend_from_slice(&v.to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::INT4 => {
                    let v = i32::try_from(*i)?;
                    out.extend_from_slice(&v.to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::INT8 => {
                    out.extend_from_slice(&i.to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::OID => {
                    let v = u32::try_from(*i)?;
                    out.extend_from_slice(&v.to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::FLOAT4 => {
                    out.extend_from_slice(&(*i as f32).to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::FLOAT8 => {
                    out.extend_from_slice(&(*i as f64).to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::JSONB => {
                    out.extend_from_slice(&[1u8]);
                    out.extend_from_slice(i.to_string().as_bytes());
                    Ok(IsNull::No)
                }
                _ => {
                    out.extend_from_slice(i.to_string().as_bytes());
                    Ok(IsNull::No)
                }
            },
            Self::Float(f) => match *ty {
                Type::FLOAT4 => {
                    out.extend_from_slice(&(*f as f32).to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::FLOAT8 => {
                    out.extend_from_slice(&f.to_be_bytes());
                    Ok(IsNull::No)
                }
                Type::JSONB => {
                    out.extend_from_slice(&[1u8]);
                    out.extend_from_slice(f.to_string().as_bytes());
                    Ok(IsNull::No)
                }
                _ => {
                    out.extend_from_slice(f.to_string().as_bytes());
                    Ok(IsNull::No)
                }
            },
            Self::Text(s) => match *ty {
                Type::JSONB => {
                    out.extend_from_slice(&[1u8]);
                    out.extend_from_slice(s.as_bytes());
                    Ok(IsNull::No)
                }
                _ => {
                    out.extend_from_slice(s.as_bytes());
                    Ok(IsNull::No)
                }
            },
        }
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        use tokio_postgres::types::Type;
        matches!(
            *ty,
            Type::BOOL
                | Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::OID
                | Type::FLOAT4
                | Type::FLOAT8
                | Type::JSON
                | Type::JSONB
                | Type::VARCHAR
                | Type::TEXT
                | Type::BPCHAR
                | Type::NAME
                | Type::UNKNOWN
                | Type::BYTEA
        ) || matches!(ty.name(), "citext")
    }

    fn to_sql_checked(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        if matches!(self, Self::Null) {
            return Ok(tokio_postgres::types::IsNull::Yes);
        }
        if !<Self as tokio_postgres::types::ToSql>::accepts(ty) {
            return Err(format!("postgres parameter has no binding for {ty}").into());
        }
        <Self as tokio_postgres::types::ToSql>::to_sql(self, ty, out)
    }
}

/// Compiled SQL template and its ordered placeholder names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompiledTemplateSql {
    pub sql: String,
    pub params: Vec<String>,
}

/// Compile `${field}` SQL placeholders into positional `$1..$N` (PostgreSQL)
/// or `?` (MySQL) bind markers.
///
/// Standalone single-quoted placeholders like `'${note}'` are also replaced as a
/// single bind marker so user values are always bound out-of-band. Other string
/// literals, double-quoted identifiers, backtick identifiers, dollar-quoted blocks,
/// and comments are preserved verbatim.
pub fn compile_template_sql(template: &str, style: SqlPlaceholderStyle) -> CompiledTemplateSql {
    let bytes = template.as_bytes();
    let n = bytes.len();
    let mut out = String::with_capacity(n);
    let mut params = Vec::new();
    let mut i = 0;

    let push_marker = |out: &mut String, params: &mut Vec<String>, name: &str| {
        params.push(name.trim().to_string());
        match style {
            SqlPlaceholderStyle::Dollar => {
                out.push('$');
                out.push_str(&params.len().to_string());
            }
            SqlPlaceholderStyle::Question => out.push('?'),
            SqlPlaceholderStyle::AtP => {
                out.push_str("@P");
                out.push_str(&params.len().to_string());
            }
            SqlPlaceholderStyle::Colon => {
                out.push(':');
                out.push_str(&params.len().to_string());
            }
        }
    };

    while i < n {
        let b = bytes[i];
        // Line comment -- ...
        if b == b'-' && i + 1 < n && bytes[i + 1] == b'-' {
            let start = i;
            i += 2;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            out.push_str(&template[start..i]);
            continue;
        }
        // Block comment /* ... */
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            let start = i;
            i += 2;
            while i + 1 < n && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(n);
            out.push_str(&template[start..i]);
            continue;
        }
        // Double-quoted or backtick identifier
        if b == b'"' || b == b'`' {
            let quote = b;
            let start = i;
            i += 1;
            while i < n {
                if bytes[i] == quote {
                    if i + 1 < n && bytes[i + 1] == quote {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&template[start..i]);
            continue;
        }
        // Dollar-quoted literal $$...$$ or $tag$...$tag$
        if b == b'$' && !(i + 1 < n && bytes[i + 1] == b'{') {
            let mut j = i + 1;
            let valid_tag = if j < n && bytes[j] == b'$' {
                true
            } else if j < n && (bytes[j].is_ascii_alphabetic() || bytes[j] == b'_') {
                j += 1;
                while j < n && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                    j += 1;
                }
                j < n && bytes[j] == b'$'
            } else {
                false
            };
            if valid_tag {
                let delim = &bytes[i..=j];
                let start = i;
                let search_start = j + 1;
                if let Some(pos) = bytes[search_start..]
                    .windows(delim.len())
                    .position(|w| w == delim)
                {
                    i = search_start + pos + delim.len();
                    out.push_str(&template[start..i]);
                    continue;
                }
            }
        }
        // Standalone single-quoted placeholder `'${field}'` or regular literal `'...'`
        if b == b'\'' {
            if i + 3 < n && bytes[i + 1] == b'$' && bytes[i + 2] == b'{' {
                if let Some(rel_end) = template[i + 3..].find('}') {
                    let close_brace = i + 3 + rel_end;
                    if close_brace + 1 < n && bytes[close_brace + 1] == b'\'' {
                        let name = &template[i + 3..close_brace];
                        if !name.trim().is_empty() && !name.contains(' ') {
                            push_marker(&mut out, &mut params, name);
                            i = close_brace + 2;
                            continue;
                        }
                    }
                }
            }
            let start = i;
            i += 1;
            while i < n {
                if bytes[i] == b'\'' {
                    if i + 1 < n && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&template[start..i]);
            continue;
        }
        // Unquoted `${field}` placeholder
        if b == b'$' && i + 1 < n && bytes[i + 1] == b'{' {
            if let Some(rel_end) = template[i + 2..].find('}') {
                let close_brace = i + 2 + rel_end;
                let name = &template[i + 2..close_brace];
                if !name.trim().is_empty() {
                    push_marker(&mut out, &mut params, name);
                    i = close_brace + 1;
                    continue;
                }
            }
        }
        let ch = template[i..].chars().next().unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8();
    }

    CompiledTemplateSql { sql: out, params }
}

/// Resolve ordered placeholder names against transport metadata,
/// the rule-projected row JSON, and the preserved raw ingress payload.
/// Missing or JSON `null` values map to [`SqlParam::Null`].
pub fn resolve_sql_params(
    names: &[String],
    topic: &Topic,
    qos: QoS,
    payload: &Bytes,
) -> Vec<SqlParam> {
    let raw = crate::current_raw_payload();
    let effective_raw: &[u8] = raw.as_deref().unwrap_or(payload.as_ref());
    let raw_json: Option<serde_json::Value> = serde_json::from_slice(effective_raw).ok();
    let row_json: Option<serde_json::Value> = serde_json::from_slice(payload.as_ref()).ok();

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    names
        .iter()
        .map(|name| {
            let key = name.trim();
            if key == "payload" || key == "." {
                return SqlParam::Text(String::from_utf8_lossy(effective_raw).into_owned());
            }
            if key == "topic" {
                return SqlParam::Text(topic.as_str().to_string());
            }
            if key == "qos" {
                return SqlParam::Int(i64::from(u8::from(qos)));
            }
            if key == "timestamp" {
                return SqlParam::Int(now_ms);
            }
            if let Some(subpath) = key.strip_prefix("payload.") {
                if let Some(val) = raw_json
                    .as_ref()
                    .and_then(|doc| crate::lookup_json_path(doc, subpath))
                {
                    return SqlParam::from_json(val);
                }
                if let Some(val) = row_json.as_ref().and_then(|doc| {
                    crate::lookup_json_path(doc, key)
                        .or_else(|| crate::lookup_json_path(doc, subpath))
                }) {
                    return SqlParam::from_json(val);
                }
                return SqlParam::Null;
            }
            let clean = key.strip_prefix('.').unwrap_or(key);
            if let Some(doc) = row_json.as_ref() {
                if let Some(val) = crate::lookup_json_path(doc, clean) {
                    return SqlParam::from_json(val);
                }
                if clean == "clientid" || clean == "client_id" {
                    let alt = if clean == "clientid" {
                        "client_id"
                    } else {
                        "clientid"
                    };
                    if let Some(val) = doc.get(alt) {
                        return SqlParam::from_json(val);
                    }
                }
            }
            if let Some(doc) = raw_json.as_ref() {
                if let Some(val) = crate::lookup_json_path(doc, clean) {
                    return SqlParam::from_json(val);
                }
                if clean == "clientid" || clean == "client_id" {
                    let alt = if clean == "clientid" {
                        "client_id"
                    } else {
                        "clientid"
                    };
                    if let Some(val) = doc.get(alt) {
                        return SqlParam::from_json(val);
                    }
                }
            }
            SqlParam::Null
        })
        .collect()
}

/// Probe a PostgreSQL endpoint pinned to a pre-validated `resolved_ip` so DNS
/// is never re-resolved after policy checks. `sni_host` is used only for TLS
/// certificate verification.
#[allow(clippy::too_many_arguments)]
pub async fn probe_postgres_target(
    sni_host: &str,
    resolved_ip: std::net::IpAddr,
    port: u16,
    user: &str,
    password: &str,
    database: &str,
    tls: Option<&crate::cloud_tls::TlsClientOptions>,
    timeout: Duration,
) -> std::result::Result<(), String> {
    let effective_timeout = timeout.min(PG_DRIVER_CONNECT_TIMEOUT);
    let mut cfg = pg_connect_config(sni_host, port, user, password, database);
    cfg.hostaddr(resolved_ip);
    cfg.connect_timeout(effective_timeout);

    if let Some(tls_opts) = tls.filter(|t| t.enable) {
        let tls_connector = pg_tls_connector(Some(tls_opts))
            .map_err(|e| format!("postgres probe tls error: {e}"))?;
        let (client, connection) =
            tokio::time::timeout(effective_timeout, cfg.connect(tls_connector))
                .await
                .map_err(|_| {
                    format!(
                        "postgres probe timed out after {}s",
                        effective_timeout.as_secs()
                    )
                })?
                .map_err(|e| format!("postgres probe failed: {}", map_pg_driver_error(&e)))?;
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let res = tokio::time::timeout(effective_timeout, client.simple_query("SELECT 1"))
            .await
            .map_err(|_| {
                format!(
                    "postgres probe query timed out after {}s",
                    effective_timeout.as_secs()
                )
            })?
            .map(|_| ())
            .map_err(|e| format!("postgres probe query failed: {}", map_pg_driver_error(&e)));
        drop(client);
        conn_task.abort();
        res
    } else {
        let (client, connection) =
            tokio::time::timeout(effective_timeout, cfg.connect(tokio_postgres::NoTls))
                .await
                .map_err(|_| {
                    format!(
                        "postgres probe timed out after {}s",
                        effective_timeout.as_secs()
                    )
                })?
                .map_err(|e| format!("postgres probe failed: {}", map_pg_driver_error(&e)))?;
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let res = tokio::time::timeout(effective_timeout, client.simple_query("SELECT 1"))
            .await
            .map_err(|_| {
                format!(
                    "postgres probe query timed out after {}s",
                    effective_timeout.as_secs()
                )
            })?
            .map(|_| ())
            .map_err(|e| format!("postgres probe query failed: {}", map_pg_driver_error(&e)));
        drop(client);
        conn_task.abort();
        res
    }
}

/// One flushed batch: the statement plus one row per event.
#[derive(Debug, Clone, Default)]
pub struct PgBatch {
    pub sql: String,
    pub rows: Vec<Vec<Vec<u8>>>,
    pub row_params: Option<Vec<Vec<SqlParam>>>,
}

#[async_trait]
pub trait PgTransport: Send + Sync {
    async fn execute_batch(&self, batch: &PgBatch) -> Result<()>;
}

/// In-memory transport recording every flushed batch (tests, dry runs).
#[derive(Debug, Default)]
pub struct MemoryPgTransport {
    batches: parking_lot::Mutex<Vec<PgBatch>>,
    failures_left: parking_lot::Mutex<usize>,
    calls: AtomicU64,
    fail_dispatch: parking_lot::Mutex<Vec<(Vec<u8>, String)>>,
    fail_connection: parking_lot::Mutex<Vec<(Vec<u8>, String)>>,
}

impl MemoryPgTransport {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fail the next `n` executions with a transport error (backoff tests).
    pub fn fail_next(&self, n: usize) {
        *self.failures_left.lock() = n;
    }

    /// Fail any batch holding a row column that contains `needle` with a
    /// server (`Dispatch`) error carrying `message` (bad-row tests).
    pub fn fail_batches_containing(&self, needle: &[u8], message: impl Into<String>) {
        self.fail_dispatch
            .lock()
            .push((needle.to_vec(), message.into()));
    }

    /// Fail any batch holding a row column that contains `needle` with an
    /// I/O (`Connection`) error carrying `message` (retry-restore tests).
    pub fn fail_connection_batches_containing(&self, needle: &[u8], message: impl Into<String>) {
        self.fail_connection
            .lock()
            .push((needle.to_vec(), message.into()));
    }

    pub fn batches(&self) -> Vec<PgBatch> {
        self.batches.lock().clone()
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }
}

fn batch_contains(batch: &PgBatch, needle: &[u8]) -> bool {
    if needle.is_empty() {
        return false;
    }
    batch.rows.iter().any(|row| {
        row.iter().any(|column| {
            column.len() >= needle.len()
                && column.windows(needle.len()).any(|window| window == needle)
        })
    })
}

#[async_trait]
impl PgTransport for MemoryPgTransport {
    async fn execute_batch(&self, batch: &PgBatch) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        for (needle, message) in self.fail_dispatch.lock().iter() {
            if batch_contains(batch, needle) {
                return Err(ConnectorError::Dispatch(message.clone()));
            }
        }
        for (needle, message) in self.fail_connection.lock().iter() {
            if batch_contains(batch, needle) {
                return Err(ConnectorError::Connection(message.clone()));
            }
        }
        let mut failures = self.failures_left.lock();
        if *failures > 0 {
            *failures -= 1;
            return Err(ConnectorError::Connection(
                "mock transport down".to_string(),
            ));
        }
        self.batches.lock().push(batch.clone());
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL wire protocol (startup, auth, extended query).
// ---------------------------------------------------------------------------

/// True when `message` carries a data-rejection SQLSTATE: class `22` or
/// `23`, or `42703` (undefined column) / `42804` (datatype mismatch),
/// matched as a whole 5-character token (bounded by a non-alphanumeric
/// character or the string edge).
fn is_pg_data_error(message: &str) -> bool {
    let bytes = message.as_bytes();
    if bytes.len() < 5 {
        return false;
    }
    for start in 0..=(bytes.len() - 5) {
        let window = &bytes[start..start + 5];
        if !window.iter().all(|b| b.is_ascii_alphanumeric()) {
            continue;
        }
        let before_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        let after_ok = start + 5 == bytes.len() || !bytes[start + 5].is_ascii_alphanumeric();
        if !(before_ok && after_ok) {
            continue;
        }
        if window.starts_with(b"22")
            || window.starts_with(b"23")
            || window == b"42703"
            || window == b"42804"
        {
            return true;
        }
    }
    false
}

/// Split `postgresql://[user[:password]@]host[:port][/dbname][?params]`
/// into (host, port, user, password, database, use_tls). Both the
/// `postgresql://` and the `postgres://` spellings are accepted so
/// stored configuration written with either spelling keeps working.
fn parse_driver_endpoint(url: &str) -> Result<(String, u16, String, String, String, bool)> {
    let rest = url
        .strip_prefix("postgresql://")
        .or_else(|| url.strip_prefix("postgres://"))
        .ok_or_else(|| {
            ConnectorError::Dispatch(format!(
                "postgres url must start with postgresql://: {url:?}"
            ))
        })?;
    let (authority_path, query) = match rest.split_once('?') {
        Some((left, query)) => (left, query),
        None => (rest, ""),
    };
    // Plaintext unless the stored URL explicitly asks for TLS. The
    // legacy transport is cleartext-only, so stored configuration
    // carries no TLS expectation; an explicit `sslmode=require` (or
    // `verify-ca` / `verify-full`) opts into `rustls` instead of
    // failing against a TLS-demanding server.
    // TODO(parity): should a missing `sslmode` fail closed to TLS
    // instead of plaintext? Plaintext preserves stored-config
    // compatibility; a server that demands TLS still refuses the
    // handshake, so nothing is silently downgraded.
    let mut use_tls = false;
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        if key.eq_ignore_ascii_case("sslmode")
            && (value.eq_ignore_ascii_case("require")
                || value.eq_ignore_ascii_case("verify-ca")
                || value.eq_ignore_ascii_case("verify-full"))
        {
            use_tls = true;
        }
    }
    let (authority, dbname) = match authority_path.split_once('/') {
        Some((authority, dbname)) => (authority, dbname),
        None => (authority_path, ""),
    };
    let (credentials, hostport) = match authority.rsplit_once('@') {
        Some((credentials, hostport)) => (credentials, hostport),
        None => ("", authority),
    };
    let (user, password) = match credentials.split_once(':') {
        Some((user, pass)) => (user.to_string(), pass.to_string()),
        None => (credentials.to_string(), String::new()),
    };
    let user = if user.is_empty() {
        "postgres".to_string()
    } else {
        user
    };
    let (host, port) = match hostport.rsplit_once(':') {
        Some((host, port)) => (
            host.to_string(),
            port.parse::<u16>()
                .map_err(|_| ConnectorError::Dispatch(format!("postgres bad port in {url:?}")))?,
        ),
        None => (hostport.to_string(), 5432),
    };
    if host.is_empty() {
        return Err(ConnectorError::Dispatch(format!(
            "postgres url needs a host: {url:?}"
        )));
    }
    let database = if dbname.is_empty() {
        user.clone()
    } else {
        dbname.to_string()
    };
    Ok((host, port, user, password, database, use_tls))
}

/// Checkout and acquire timeout for one driver connection: 3 s bounds the handshake
/// and pool acquisition so unreachable servers fail fast.
const PG_DRIVER_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Per-statement timeout: 10 s bounds one execute call so a stalled
/// server cannot hold a pooled connection indefinitely.
const PG_DRIVER_STATEMENT_TIMEOUT: Duration = Duration::from_secs(10);

/// Build a `tokio-postgres` connection config from parsed endpoint
/// fields. Field-by-field construction (never the driver's own URL
/// parser) so the default port stays 5432 and `sslmode` handling stays
/// in [`parse_driver_endpoint`].
fn pg_connect_config(
    host: &str,
    port: u16,
    user: &str,
    password: &str,
    database: &str,
) -> tokio_postgres::Config {
    // TODO(parity): the password travels percent-encoded in a URL but
    // is used verbatim here; does any stored configuration rely on
    // encoded characters that must be decoded first?
    let mut cfg = tokio_postgres::Config::new();
    cfg.host(host);
    cfg.port(port);
    cfg.dbname(database);
    cfg.user(user);
    if !password.is_empty() {
        cfg.password(password);
    }
    cfg.connect_timeout(PG_DRIVER_CONNECT_TIMEOUT);
    cfg
}

/// True for SQLSTATEs that mean the session is gone or must retry, not
/// that a row was bad: class `08` (connection exception), `57P01`
/// (admin shutdown) / `57P02` (crash shutdown) / `57P03` (cannot
/// connect now), `40001` (serialization failure) and `40P01`
/// (deadlock). The reason is written here because the sink treats the
/// two classes oppositely: `Connection` restores the batch and backs
/// off, `Dispatch` drops the row and counts it rejected.
fn is_pg_retryable_sqlstate(code: &str) -> bool {
    code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03" | "40001" | "40P01")
}

/// Map a `tokio-postgres` error onto [`ConnectorError`], preserving the
/// SQLSTATE text so [`is_pg_data_error`] keeps classifying rejected
/// rows (class `22`/`23`, `42703`, `42804`) as `Dispatch` for the
/// sink's per-row isolation.
pub fn map_pg_driver_error(err: &tokio_postgres::Error) -> ConnectorError {
    let mut detail = err.to_string();
    let mut code_text: Option<String> = None;
    if let Some(db) = err.as_db_error() {
        let code_str = db.code().code().to_string();
        code_text = Some(code_str.clone());
        let message = db.message();
        detail = format!("{code_str}: {message}");
    }
    if let Some(code) = code_text {
        if is_pg_retryable_sqlstate(&code) {
            return ConnectorError::Connection(format!("postgres driver error: {detail}"));
        }
        return ConnectorError::Dispatch(format!("postgres driver error: {detail}"));
    }
    ConnectorError::Connection(format!("postgres driver error: {detail}"))
}

fn install_pg_tls_provider() {
    // The TLS connector below needs a process-default crypto provider.
    // The workspace enables exactly one rustls provider (`aws-lc-rs` via
    // the default features), so installing it explicitly is a no-op when
    // already installed and keeps the call safe under feature
    // unification.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// TLS connector for the `tokio-postgres` driver built from `cloud_tls`.
fn pg_tls_connector(
    tls_opts: Option<&crate::cloud_tls::TlsClientOptions>,
) -> Result<tokio_postgres_rustls::MakeRustlsConnect> {
    install_pg_tls_provider();
    let default_opts = crate::cloud_tls::TlsClientOptions {
        enable: true,
        ..Default::default()
    };
    let tls = tls_opts.unwrap_or(&default_opts).build_client_config()?;
    Ok(tokio_postgres_rustls::MakeRustlsConnect::new(
        std::sync::Arc::unwrap_or_clone(tls),
    ))
}

/// Decode one buffered row column as TEXT for the driver. The payload
/// travels as TEXT on the legacy path, so the driver binds `String`
/// (TEXT) to match; a column that is not valid UTF-8 surfaces SQLSTATE
/// `22021` (character not in repertoire, class `22`) so the sink
/// counts the row rejected instead of restoring it forever.
// TODO(parity): binary (non-UTF-8) payloads cannot travel as TEXT
// parameters; is BYTEA binding (with a server-side cast) the correct
// mapping, or must such rows stay rejected as here?
fn pg_text_column(row: &[Vec<u8>], index: usize, name: &str) -> Result<String> {
    let bytes = row.get(index).cloned().unwrap_or_default();
    String::from_utf8(bytes).map_err(|_| {
        ConnectorError::Dispatch(format!(
            "postgres driver error: 22021: {name} is not valid UTF-8"
        ))
    })
}

/// QoS bound parameter: the sink buffers QoS as its decimal text
/// (`"0"`/`"1"`/`"2"`), but the server may expect an integer (`$2::int`,
/// integer column) or text. The driver's `String` binding only accepts
/// TEXT-like server types, so binding it directly fails client-side with
/// `error serializing parameter 1` before the statement ever reaches the
/// server (no SQLSTATE, mapped to `Connection`). This wrapper accepts
/// both families and encodes per the server-inferred type: big-endian
/// binary for INT2/INT4/INT8/OID, raw text otherwise.
#[derive(Debug)]
struct PgQosParam {
    text: String,
    value: i32,
}

impl tokio_postgres::types::ToSql for PgQosParam {
    fn to_sql(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        use tokio_postgres::types::{IsNull, Type};
        match *ty {
            Type::INT2 => {
                out.extend_from_slice(&(self.value as i16).to_be_bytes());
                Ok(IsNull::No)
            }
            Type::INT4 => {
                out.extend_from_slice(&self.value.to_be_bytes());
                Ok(IsNull::No)
            }
            Type::INT8 => {
                out.extend_from_slice(&(self.value as i64).to_be_bytes());
                Ok(IsNull::No)
            }
            Type::OID => {
                out.extend_from_slice(&(self.value as u32).to_be_bytes());
                Ok(IsNull::No)
            }
            _ => {
                out.extend_from_slice(self.text.as_bytes());
                Ok(IsNull::No)
            }
        }
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        use tokio_postgres::types::Type;
        matches!(
            *ty,
            Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::OID
                | Type::VARCHAR
                | Type::TEXT
                | Type::BPCHAR
                | Type::NAME
                | Type::UNKNOWN
        ) || matches!(ty.name(), "citext")
    }

    fn to_sql_checked(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        if !<Self as tokio_postgres::types::ToSql>::accepts(ty) {
            return Err(format!("postgres qos parameter has no binding for {ty}").into());
        }
        <Self as tokio_postgres::types::ToSql>::to_sql(self, ty, out)
    }
}

/// Payload bound parameter: the sink buffers the raw payload bytes, but
/// the server may expect JSON/JSONB (`$3::jsonb`) or text. The driver's
/// `String` binding only accepts TEXT-like server types, so a JSONB
/// target fails client-side with `error serializing parameter 2` before
/// the statement reaches the server. This wrapper accepts both families:
/// JSONB targets get the binary encoding (version byte `1` plus the JSON
/// document), every other target gets the raw text.
#[derive(Debug)]
struct PgPayloadParam(String);

impl tokio_postgres::types::ToSql for PgPayloadParam {
    fn to_sql(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        use tokio_postgres::types::{IsNull, Type};
        match *ty {
            Type::JSONB => {
                out.extend_from_slice(&[1u8]);
                out.extend_from_slice(self.0.as_bytes());
                Ok(IsNull::No)
            }
            _ => {
                out.extend_from_slice(self.0.as_bytes());
                Ok(IsNull::No)
            }
        }
    }

    fn accepts(ty: &tokio_postgres::types::Type) -> bool {
        use tokio_postgres::types::Type;
        matches!(
            *ty,
            Type::JSON
                | Type::JSONB
                | Type::VARCHAR
                | Type::TEXT
                | Type::BPCHAR
                | Type::NAME
                | Type::UNKNOWN
                | Type::BYTEA
        ) || matches!(ty.name(), "citext")
    }

    fn to_sql_checked(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> std::result::Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    {
        if !<Self as tokio_postgres::types::ToSql>::accepts(ty) {
            return Err(format!("postgres payload parameter has no binding for {ty}").into());
        }
        <Self as tokio_postgres::types::ToSql>::to_sql(self, ty, out)
    }
}

/// Production PostgreSQL transport on the maintained `tokio-postgres`
/// driver (MIT) with a `rustls` TLS connector (system trust store) when
/// the URL opts in via `sslmode=require`, plaintext otherwise. Startup,
/// MD5 and SCRAM-SHA-256 authentication and the extended query protocol
/// (Parse/Bind/Describe/Execute/Sync) all run inside the driver;
/// parameters travel bound (`$1` topic, `$2` QoS, `$3` payload), so
/// values stay out-of-band. Production wiring uses this transport.
///
/// Bound: the pool holds at most `pool_size` driver clients plus the
/// sink buffer in front of it; no background queue. `pool_size`
/// carries the configured default 10 (`default_pool_size`): the
/// default is finite because an unbounded pool under fan-in would
/// repeat the multi-GB RSS collapse the v4 benchmark measured on this
/// path.
pub struct DriverPgTransport {
    pg_config: tokio_postgres::Config,
    host: String,
    port: u16,
    use_tls: bool,
    tls: Option<crate::cloud_tls::TlsClientOptions>,
    ssrf: Option<broker_config::SsrfConf>,
    pool: Vec<AsyncMutex<Option<tokio_postgres::Client>>>,
    cursor: AtomicU64,
}

/// Connection fields for one PostgreSQL target. The action-owned sink
/// builds these from the connector document, so a password or database
/// with a URL delimiter (`@`, `/`, `?`, `#`) reaches the driver as a
/// value instead of a hand-joined URL.
#[derive(Debug, Clone)]
pub struct PgConnectionSettings {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: String,
    pub use_tls: bool,
    pub tls: Option<crate::cloud_tls::TlsClientOptions>,
}

impl DriverPgTransport {
    pub fn new(url: &str, pool_size: usize) -> Result<Self> {
        if pool_size == 0 {
            return Err(ConnectorError::Dispatch(
                "postgres pool_size must be >= 1".to_string(),
            ));
        }
        let (host, port, user, password, database, use_tls) = parse_driver_endpoint(url)?;
        Self::from_settings(
            PgConnectionSettings {
                host,
                port,
                user,
                password,
                database,
                use_tls,
                tls: None,
            },
            pool_size,
        )
    }

    /// Build the pool from explicit connection fields. The driver's
    /// config struct receives each value verbatim, so no value needs URL
    /// escaping and no delimiter in a password or database name can
    /// change the target.
    pub fn from_settings(settings: PgConnectionSettings, pool_size: usize) -> Result<Self> {
        if pool_size == 0 {
            return Err(ConnectorError::Dispatch(
                "postgres pool_size must be >= 1".to_string(),
            ));
        }
        if let Some(t) = settings.tls.as_ref().filter(|t| t.enable) {
            t.build_client_config()?;
        }
        Ok(Self {
            pg_config: pg_connect_config(
                &settings.host,
                settings.port,
                &settings.user,
                &settings.password,
                &settings.database,
            ),
            host: settings.host,
            port: settings.port,
            use_tls: settings.use_tls,
            tls: settings.tls,
            ssrf: None,
            pool: (0..pool_size).map(|_| AsyncMutex::new(None)).collect(),
            cursor: AtomicU64::new(0),
        })
    }

    /// Build from discrete connection fields instead of a URL. Password
    /// and database travel as values (never formatted into a URL), so a
    /// value with URL delimiters (`@`, `:`, `/`, `?`, `#`) or a quote
    /// reaches the driver verbatim. `use_tls` selects the maintained
    /// rustls connector with the system trust store.
    pub fn from_parts(
        host: &str,
        port: u16,
        user: &str,
        password: &str,
        database: &str,
        pool_size: usize,
        use_tls: bool,
    ) -> Result<Self> {
        if host.trim().is_empty() {
            return Err(ConnectorError::Dispatch(
                "postgres host must not be empty".to_string(),
            ));
        }
        if port == 0 {
            return Err(ConnectorError::Dispatch(
                "postgres port must be 1..=65535".to_string(),
            ));
        }
        if pool_size == 0 {
            return Err(ConnectorError::Dispatch(
                "postgres pool_size must be >= 1".to_string(),
            ));
        }
        let user = if user.is_empty() {
            "postgres".to_string()
        } else {
            user.to_string()
        };
        Ok(Self {
            pg_config: pg_connect_config(host, port, &user, password, database),
            host: host.to_string(),
            port,
            use_tls,
            tls: None,
            ssrf: None,
            pool: (0..pool_size).map(|_| AsyncMutex::new(None)).collect(),
            cursor: AtomicU64::new(0),
        })
    }

    /// Enforce connect-time address policy and pin the resolved IP on every dial.
    #[must_use]
    pub fn with_ssrf(mut self, ssrf: broker_config::SsrfConf) -> Self {
        self.ssrf = Some(ssrf);
        self
    }

    /// Evict all idle pooled PostgreSQL connections after a transport error so
    /// subsequent calls reconnect cleanly against a restarted backend.
    pub fn evict_pg_pool(&self) {
        for slot in &self.pool {
            if let Ok(mut guard) = slot.try_lock() {
                *guard = None;
            }
        }
    }

    fn evict_pg_pool_except(&self, skip_slot: usize) {
        for (idx, slot) in self.pool.iter().enumerate() {
            if idx == skip_slot {
                continue;
            }
            if let Ok(mut guard) = slot.try_lock() {
                *guard = None;
            }
        }
    }

    async fn dial_with_cfg(&self, cfg: tokio_postgres::Config) -> Result<tokio_postgres::Client> {
        let effective_tls = self.tls.as_ref().filter(|t| t.enable);
        if self.use_tls || effective_tls.is_some() {
            let tls = pg_tls_connector(effective_tls)?;
            let connect = cfg.connect(tls);
            let (client, connection) = tokio::time::timeout(PG_DRIVER_CONNECT_TIMEOUT, connect)
                .await
                .map_err(|_| ConnectorError::Connection("postgres connect timeout".to_string()))?
                .map_err(|e| ConnectorError::Connection(format!("postgres connect failed: {e}")))?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    tracing::warn!(error = %e, "postgres driver connection closed");
                }
            });
            Ok(client)
        } else {
            let connect = cfg.connect(tokio_postgres::NoTls);
            let (client, connection) = tokio::time::timeout(PG_DRIVER_CONNECT_TIMEOUT, connect)
                .await
                .map_err(|_| ConnectorError::Connection("postgres connect timeout".to_string()))?
                .map_err(|e| ConnectorError::Connection(format!("postgres connect failed: {e}")))?;
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    tracing::warn!(error = %e, "postgres driver connection closed");
                }
            });
            Ok(client)
        }
    }

    async fn dial(&self) -> Result<tokio_postgres::Client> {
        if let Some(ssrf) = self.ssrf.as_ref().filter(|s| s.enable) {
            let addrs = crate::http_ssrf::resolve_and_validate_ssrf(&self.host, self.port, ssrf)
                .await
                .map_err(ConnectorError::Connection)?;
            let mut last_err = None;
            for addr in addrs {
                let mut cfg = self.pg_config.clone();
                cfg.hostaddr(addr.ip());
                match self.dial_with_cfg(cfg).await {
                    Ok(client) => return Ok(client),
                    Err(err) => last_err = Some(err),
                }
            }
            return Err(last_err.unwrap_or_else(|| {
                ConnectorError::Connection("postgres connect failed".to_string())
            }));
        }
        self.dial_with_cfg(self.pg_config.clone()).await
    }

    /// Execute one row's bound parameters through the driver's
    /// extended-protocol path.
    async fn execute_row(
        client: &tokio_postgres::Client,
        sql: &str,
        row: &[Vec<u8>],
    ) -> Result<()> {
        // The sink always buffers exactly three values (topic, QoS,
        // payload); the empty default keeps a hand-built batch total
        // instead of panicking.
        let topic = pg_text_column(row, 0, "topic")?;
        let qos_text = pg_text_column(row, 1, "qos")?;
        // QoS travels as decimal text in the buffer but the server may
        // expect an integer (`$2::int`): parsing here keeps a corrupt
        // value a `Dispatch` data error (SQLSTATE 22P02, class 22) instead
        // of a client-side serialization failure with no SQLSTATE.
        let qos_value: i32 = qos_text.trim().parse().map_err(|_| {
            ConnectorError::Dispatch(format!(
                "postgres driver error: 22P02: qos is not an integer: {qos_text:?}"
            ))
        })?;
        let qos = PgQosParam {
            text: qos_text,
            value: qos_value,
        };
        let payload = PgPayloadParam(pg_text_column(row, 2, "payload")?);
        // PERF(parity): one extended-protocol round trip per row; the
        // fast version would pack the batch into a single multi-row
        // VALUES list. Kept per-row so a bad row fails alone and the
        // sink's row-by-row isolation keeps working.
        let refs: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[&topic, &qos, &payload];
        tokio::time::timeout(PG_DRIVER_STATEMENT_TIMEOUT, client.execute(sql, refs))
            .await
            .map_err(|_| ConnectorError::Connection("postgres query timeout".to_string()))?
            .map(|_| ())
            .map_err(|e| map_pg_driver_error(&e))
    }

    async fn execute_rows(
        client: &tokio_postgres::Client,
        sql: &str,
        rows: &[Vec<Vec<u8>>],
        row_params: Option<&[Vec<SqlParam>]>,
    ) -> Result<()> {
        let mut processed = 0usize;
        if let Some(param_rows) = row_params {
            for params in param_rows {
                let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
                    .iter()
                    .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
                    .collect();
                let res =
                    tokio::time::timeout(PG_DRIVER_STATEMENT_TIMEOUT, client.execute(sql, &refs))
                        .await
                        .map_err(|_| {
                            ConnectorError::Connection("postgres query timeout".to_string())
                        })
                        .and_then(|r| r.map(|_| ()).map_err(|e| map_pg_driver_error(&e)));
                if let Err(err) = res {
                    return Err(ConnectorError::with_partial_processed(processed, err));
                }
                processed += 1;
            }
            return Ok(());
        }
        for row in rows {
            if let Err(err) = Self::execute_row(client, sql, row).await {
                return Err(ConnectorError::with_partial_processed(processed, err));
            }
            processed += 1;
        }
        Ok(())
    }
}

#[async_trait]
impl PgTransport for DriverPgTransport {
    async fn execute_batch(&self, batch: &PgBatch) -> Result<()> {
        if batch.rows.is_empty() {
            return Ok(());
        }
        // Round-robin checkout with reconnect-once for I/O failures. A
        // server data error (Dispatch) leaves the connection healthy,
        // so it is kept and nothing is replayed; a connection failure
        // drops the slot and the batch is retried once on a fresh
        // client, which is also what recovers a killed backend.
        let slot = (self.cursor.fetch_add(1, Ordering::SeqCst) as usize) % self.pool.len();
        // Wait for a free pooled connection without imposing the 3 s TCP connect
        // deadline; `dial()` enforces `PG_DRIVER_CONNECT_TIMEOUT` strictly on connect.
        let mut guard = self.pool[slot].lock().await;
        let mut last_error: Option<ConnectorError> = None;
        for _ in 0..2 {
            if guard.is_none() {
                match self.dial().await {
                    Ok(client) => *guard = Some(client),
                    Err(err) => {
                        drop(guard);
                        self.evict_pg_pool();
                        return Err(err);
                    }
                }
            }
            // INVARIANT: the guard always holds an active connection after initialization.
            #[allow(clippy::expect_used)]
            let client = guard.as_ref().expect("connected");
            match Self::execute_rows(client, &batch.sql, &batch.rows, batch.row_params.as_deref())
                .await
            {
                Ok(()) => return Ok(()),
                Err(err) => {
                    let (processed, root_err) = err.into_partial();
                    match root_err {
                        ConnectorError::Connection(message) => {
                            *guard = None;
                            self.evict_pg_pool_except(slot);
                            if processed > 0 {
                                return Err(ConnectorError::with_partial_processed(
                                    processed,
                                    ConnectorError::Connection(message),
                                ));
                            }
                            last_error = Some(ConnectorError::Connection(message));
                        }
                        other => {
                            return Err(ConnectorError::with_partial_processed(processed, other));
                        }
                    }
                }
            }
        }
        Err(match last_error {
            Some(ConnectorError::Connection(message)) => ConnectorError::Connection(format!(
                "postgres batch failed after reconnect: {message}"
            )),
            Some(other) => other,
            None => ConnectorError::Connection("postgres batch failed after reconnect".to_string()),
        })
    }
}

/// PostgreSQL sink: buffers MQTT events as 3-column rows
/// (`$1` topic, `$2` QoS, `$3` payload) and flushes full or stale
/// batches through the transport. Transport failures back off
/// exponentially (capped) without losing buffered rows.
///
/// The kind label stays `postgres` unless an action builder sets its
/// own protocol kind (AlloyDB, CockroachDB and Redshift speak the
/// same wire protocol): the label only names the sink for display,
/// delivery never branches on it.
pub struct PostgreSqlSink {
    core: Arc<PostgreSqlSinkCore>,
}

/// Shared sink state; the linger-flush task holds only a weak reference
/// to it, so dropping the sink stops the task.
type BufferedPgRow = (Vec<Vec<u8>>, Option<Vec<SqlParam>>);

struct PostgreSqlSinkCore {
    config: PostgreSqlSinkConfig,
    compiled_template: Option<CompiledTemplateSql>,
    transport: Arc<dyn PgTransport>,
    buffer: parking_lot::Mutex<super::BatchQueue<BufferedPgRow>>,
    backoff: parking_lot::Mutex<super::BackoffState>,
    sent_batches: AtomicU64,
    rejected_rows: AtomicU64,
    /// Notifies the linger task that new rows are available.
    linger_notify: Arc<Notify>,
    external_outage_buffer: std::sync::atomic::AtomicBool,
    kind: &'static str,
}

impl PostgreSqlSinkCore {
    fn build_row(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> BufferedPgRow {
        if let Some(compiled) = self.compiled_template.as_ref() {
            let params = resolve_sql_params(&compiled.params, topic, qos, payload);
            let row_bytes = params.iter().map(SqlParam::to_lossy_bytes).collect();
            (row_bytes, Some(params))
        } else {
            (
                vec![
                    topic.as_str().as_bytes().to_vec(),
                    u8::from(qos).to_string().into_bytes(),
                    payload.to_vec(),
                ],
                None,
            )
        }
    }

    /// Execute a caller-owned batch directly without touching the shared queue.
    /// Retry pacing is owned by the outer outage buffer when enabled.
    async fn send_entries_direct(&self, entries: Vec<BufferedPgRow>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let rows: Vec<Vec<Vec<u8>>> = entries.iter().map(|(r, _)| r.clone()).collect();
        let row_params: Option<Vec<Vec<SqlParam>>> = self.compiled_template.as_ref().map(|_| {
            entries
                .iter()
                .map(|(_, p)| p.clone().unwrap_or_default())
                .collect()
        });
        let sql = self
            .compiled_template
            .as_ref()
            .map(|c| c.sql.clone())
            .unwrap_or_else(|| self.config.sql_template.clone());
        let batch = PgBatch {
            sql: sql.clone(),
            rows,
            row_params: row_params.clone(),
        };
        match self.transport.execute_batch(&batch).await {
            Ok(()) => {
                self.backoff.lock().success();
                self.sent_batches.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                let (processed, root_err) = e.into_partial();
                let data_error = match &root_err {
                    ConnectorError::Dispatch(message) => is_pg_data_error(message),
                    _ => false,
                };
                if !data_error {
                    return Err(ConnectorError::with_partial_processed(processed, root_err));
                }
                if batch.rows.len() == 1 {
                    self.rejected_rows.fetch_add(1, Ordering::Relaxed);
                    self.backoff.lock().success();
                    self.sent_batches.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(rejected = 1, error = %root_err, "postgres rejected bad row");
                    return Err(ConnectorError::BatchPartialOutcome {
                        succeeded: Vec::new(),
                        failed: vec![0],
                        retryable: Vec::new(),
                        source: Box::new(root_err),
                    });
                }
                let first_error = root_err.to_string();
                let mut succeeded_indices: Vec<usize> = (0..processed).collect();
                let mut failed_indices: Vec<usize> = Vec::new();
                let mut index = processed;
                while index < batch.rows.len() {
                    let single = PgBatch {
                        sql: sql.clone(),
                        rows: vec![batch.rows[index].clone()],
                        row_params: row_params
                            .as_ref()
                            .and_then(|pr| pr.get(index))
                            .map(|p| vec![p.clone()]),
                    };
                    match self.transport.execute_batch(&single).await {
                        Ok(()) => {
                            succeeded_indices.push(index);
                            index += 1;
                        }
                        Err(row_error) => {
                            let row_data_error = match &row_error {
                                ConnectorError::Dispatch(message) => is_pg_data_error(message),
                                _ => false,
                            };
                            if row_data_error {
                                failed_indices.push(index);
                                index += 1;
                            } else {
                                if !failed_indices.is_empty() {
                                    self.rejected_rows
                                        .fetch_add(failed_indices.len() as u64, Ordering::Relaxed);
                                }
                                let retryable_indices: Vec<usize> =
                                    (index..batch.rows.len()).collect();
                                return Err(ConnectorError::BatchPartialOutcome {
                                    succeeded: succeeded_indices,
                                    failed: failed_indices,
                                    retryable: retryable_indices,
                                    source: Box::new(row_error),
                                });
                            }
                        }
                    }
                }
                let rejected = failed_indices.len() as u64;
                self.rejected_rows.fetch_add(rejected, Ordering::Relaxed);
                self.backoff.lock().success();
                self.sent_batches.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(rejected = rejected, error = %first_error, "postgres rejected bad rows");
                if failed_indices.is_empty() {
                    Ok(())
                } else {
                    Err(ConnectorError::BatchPartialOutcome {
                        succeeded: succeeded_indices,
                        failed: failed_indices,
                        retryable: Vec::new(),
                        source: Box::new(root_err),
                    })
                }
            }
        }
    }

    async fn flush(&self) -> Result<()> {
        if let Err(err) = self.backoff.lock().check() {
            if self.external_outage_buffer.load(Ordering::Acquire) {
                let _ = self.buffer.lock().take_batch();
            }
            return Err(err);
        }
        let (entries, oldest) = self.buffer.lock().take_batch();
        if entries.is_empty() {
            return Ok(());
        }
        let mut guard = super::BatchGuard::new(entries, {
            let buffer = &self.buffer;
            let linger_notify = &self.linger_notify;
            let external = self.external_outage_buffer.load(Ordering::Acquire);
            move |entries| {
                if !external {
                    buffer.lock().restore(entries, oldest);
                    linger_notify.notify_one();
                }
            }
        });
        let rows: Vec<Vec<Vec<u8>>> = guard.rows().iter().map(|(r, _)| r.clone()).collect();
        let row_params: Option<Vec<Vec<SqlParam>>> = self.compiled_template.as_ref().map(|_| {
            guard
                .rows()
                .iter()
                .map(|(_, p)| p.clone().unwrap_or_default())
                .collect()
        });
        let sql = self
            .compiled_template
            .as_ref()
            .map(|c| c.sql.clone())
            .unwrap_or_else(|| self.config.sql_template.clone());
        let batch = PgBatch {
            sql: sql.clone(),
            rows,
            row_params: row_params.clone(),
        };
        match self.transport.execute_batch(&batch).await {
            Ok(()) => {
                guard.complete();
                self.backoff.lock().success();
                self.sent_batches.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                let (processed, root_err) = e.into_partial();
                let data_error = match &root_err {
                    ConnectorError::Dispatch(message) => is_pg_data_error(message),
                    _ => false,
                };
                if !data_error {
                    if processed > 0 {
                        let rest: Vec<BufferedPgRow> =
                            guard.rows().iter().skip(processed).cloned().collect();
                        guard.update_rows(rest);
                    }
                    self.backoff.lock().failure();
                    return Err(ConnectorError::with_partial_processed(processed, root_err));
                }
                if batch.rows.len() == 1 {
                    guard.complete();
                    self.rejected_rows.fetch_add(1, Ordering::Relaxed);
                    self.backoff.lock().success();
                    self.sent_batches.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(rejected = 1, error = %root_err, "postgres rejected bad row");
                    return Ok(());
                }
                let first_error = root_err.to_string();
                let mut rejected = 0u64;
                let mut index = processed;
                while index < batch.rows.len() {
                    let single = PgBatch {
                        sql: sql.clone(),
                        rows: vec![batch.rows[index].clone()],
                        row_params: row_params
                            .as_ref()
                            .and_then(|pr| pr.get(index))
                            .map(|p| vec![p.clone()]),
                    };
                    match self.transport.execute_batch(&single).await {
                        Ok(()) => index += 1,
                        Err(row_error) => {
                            let row_data_error = match &row_error {
                                ConnectorError::Dispatch(message) => is_pg_data_error(message),
                                _ => false,
                            };
                            if row_data_error {
                                rejected += 1;
                                index += 1;
                            } else {
                                let rest: Vec<BufferedPgRow> =
                                    guard.rows().iter().skip(index).cloned().collect();
                                guard.update_rows(rest);
                                self.backoff.lock().failure();
                                return Err(row_error);
                            }
                        }
                    }
                }
                guard.complete();
                self.rejected_rows.fetch_add(rejected, Ordering::Relaxed);
                self.backoff.lock().success();
                self.sent_batches.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(rejected = rejected, error = %first_error, "postgres rejected bad rows");
                Ok(())
            }
        }
    }
}

impl PostgreSqlSink {
    pub fn new(config: PostgreSqlSinkConfig, transport: Arc<dyn PgTransport>) -> Result<Self> {
        config.validate()?;
        let linger = Duration::from_millis(config.batch_timeout_ms);
        let compiled = compile_template_sql(&config.sql_template, SqlPlaceholderStyle::Dollar);
        let compiled_template = if compiled.params.is_empty() {
            None
        } else {
            Some(compiled)
        };
        let core = Arc::new(PostgreSqlSinkCore {
            buffer: parking_lot::Mutex::new(super::BatchQueue::new(config.batch_size, linger)),
            config,
            compiled_template,
            transport,
            backoff: parking_lot::Mutex::new(super::BackoffState::default()),
            sent_batches: AtomicU64::new(0),
            rejected_rows: AtomicU64::new(0),
            linger_notify: Arc::new(Notify::new()),
            external_outage_buffer: std::sync::atomic::AtomicBool::new(false),
            kind: "postgres",
        });
        spawn_linger_flush(&core, linger);
        Ok(Self { core })
    }

    /// Control whether an outer outage buffer owns retryable failures.
    pub fn with_external_outage_buffer(self, enabled: bool) -> Self {
        self.core
            .external_outage_buffer
            .store(enabled, Ordering::Release);
        self
    }

    /// Name this sink for display (a PostgreSQL-protocol family kind
    /// sharing the wire format). Delivery never branches on the label.
    pub fn with_kind(mut self, kind: &'static str) -> Self {
        // INVARIANT: with_kind runs before the sink is shared, so self is
        // the sole owner of core and Arc::get_mut cannot fail.
        #[allow(clippy::expect_used)]
        {
            Arc::get_mut(&mut self.core)
                .expect("sink not shared yet") // INVARIANT: see comment above
                .kind = kind;
        }
        self
    }

    pub fn config(&self) -> &PostgreSqlSinkConfig {
        &self.core.config
    }

    pub fn sent_batches(&self) -> u64 {
        self.core.sent_batches.load(Ordering::Relaxed)
    }

    /// Rows the server refused with a data error and the sink dropped.
    pub fn rejected_rows(&self) -> u64 {
        self.core.rejected_rows.load(Ordering::Relaxed)
    }

    pub fn buffered_rows(&self) -> usize {
        self.core.buffer.lock().len()
    }

    /// Flush buffered rows as one batch (no-op when empty). While
    /// backing off, fails fast without touching the transport. A batch
    /// the server rejects with a data error (bad row) is retried row by
    /// row so one bad row cannot block the rows behind it; rejected rows
    /// are counted and dropped, never restored.
    pub async fn flush(&self) -> Result<()> {
        self.core.flush().await
    }

    fn buffer_row(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> bool {
        let entry = self.core.build_row(topic, payload, qos);
        let (was_empty, should_flush) = {
            let mut queue = self.core.buffer.lock();
            let was_empty = queue.is_empty();
            let should_flush = queue.push(entry);
            (was_empty, should_flush)
        };
        if was_empty {
            self.core.linger_notify.notify_one();
        }
        should_flush
    }
}

#[async_trait]
impl Sink for PostgreSqlSink {
    async fn send(&self, topic: &Topic, payload: &Bytes, qos: QoS) -> super::Result<()> {
        if self.core.external_outage_buffer.load(Ordering::Acquire) {
            let entry = self.core.build_row(topic, payload, qos);
            return self.core.send_entries_direct(vec![entry]).await;
        }
        if self.buffer_row(topic, payload, qos) {
            self.flush().await?;
        }
        Ok(())
    }

    async fn send_batch(&self, items: &[super::SinkBatchItem]) -> super::Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        if self.core.external_outage_buffer.load(Ordering::Acquire) {
            let mut entries = Vec::with_capacity(items.len());
            for item in items {
                entries.push(super::with_raw_payload_sync(
                    item.raw_payload.as_ref(),
                    || self.core.build_row(&item.topic, &item.payload, item.qos),
                ));
            }
            return self.core.send_entries_direct(entries).await;
        }
        for item in items {
            super::with_raw_payload_sync(item.raw_payload.as_ref(), || {
                self.buffer_row(&item.topic, &item.payload, item.qos)
            });
        }
        self.flush().await
    }

    async fn flush(&self) -> super::Result<()> {
        PostgreSqlSink::flush(self).await
    }

    fn pending_rows(&self) -> usize {
        self.core.buffer.lock().len()
    }

    fn set_external_outage_buffer(&self, enabled: bool) {
        self.core
            .external_outage_buffer
            .store(enabled, Ordering::Release);
    }

    fn kind(&self) -> &'static str {
        self.core.kind
    }
}

/// Flush stale rows without waiting for new events: the timer runs only
/// while rows are buffered. It arms when a row lands in an empty buffer
/// or rows are restored after a failure; it ends when the buffer is
/// empty. While backing off, it waits for the backoff window instead of
/// spinning. The task holds only a weak reference to the sink state, so
/// dropping the sink stops it; with no tokio runtime (sink built outside
/// one) no task is spawned and flushing stays event-driven.
fn spawn_linger_flush(core: &Arc<PostgreSqlSinkCore>, linger: Duration) {
    if linger.is_zero() {
        // Zero linger flushes on every push, and a zero period would
        // panic tokio's interval.
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let weak = Arc::downgrade(core);
    let notify = core.linger_notify.clone();

    handle.spawn(async move {
        const BACKOFF_POLL_INTERVAL: Duration = Duration::from_secs(1);
        const ERROR_LOG_THROTTLE: Duration = Duration::from_secs(30);

        let mut last_error: Option<String> = None;
        let mut last_error_time: Option<Instant> = None;

        loop {
            // Snapshot buffer/backoff state, then drop the strong
            // reference before any wait so a dropped sink is freed
            // promptly instead of being pinned for up to 60 s.
            let (has_rows, is_stale, in_backoff) = match weak.upgrade() {
                None => break,
                Some(core) => {
                    let (has_rows, is_stale) = {
                        let buffer = core.buffer.lock();
                        (!buffer.is_empty(), buffer.is_stale())
                    };
                    let in_backoff = core.backoff.lock().check().is_err();
                    drop(core);
                    (has_rows, is_stale, in_backoff)
                }
            };

            if !has_rows {
                // Buffer empty: wait for notification of new rows.
                // Use a long periodic sleep to re-check sink existence.
                tokio::select! {
                    _ = notify.notified() => continue,
                    _ = tokio::time::sleep(Duration::from_secs(60)) => continue,
                }
            }

            // Buffer has rows. Check backoff state.
            if in_backoff {
                // In backoff: wait for backoff window or new rows.
                tokio::select! {
                    _ = notify.notified() => continue,
                    _ = tokio::time::sleep(BACKOFF_POLL_INTERVAL) => continue,
                }
            }

            // Not in backoff. If stale, flush immediately; else wait for linger or new rows.
            if !is_stale {
                let timed_out = tokio::select! {
                    _ = notify.notified() => false,
                    _ = tokio::time::sleep(linger) => true,
                };
                if !timed_out {
                    continue;
                }
                // Linger timeout: re-check staleness (a new row may have arrived).
                let is_stale = match weak.upgrade() {
                    None => break,
                    Some(core) => {
                        let stale = core.buffer.lock().is_stale();
                        drop(core);
                        stale
                    }
                };
                if !is_stale {
                    continue;
                }
                // Fall through to flush.
            }

            // Re-upgrade for the flush; holding the strong reference
            // during `flush().await` is fine.
            let Some(core) = weak.upgrade() else {
                break;
            };

            // Flush stale batch.
            let result = core.flush().await;

            match result {
                Ok(()) => {
                    if last_error.is_some() {
                        tracing::info!("postgres linger flush recovered");
                        last_error = None;
                        last_error_time = None;
                    }
                }
                Err(e) => {
                    let error_text = e.to_string();
                    if error_text.contains("sink backing off after errors") {
                        continue;
                    }
                    let now = Instant::now();
                    let should_log = last_error
                        .as_ref()
                        .map(|last| last != &error_text)
                        .unwrap_or(true)
                        || last_error_time
                            .map(|t| now.saturating_duration_since(t) > ERROR_LOG_THROTTLE)
                            .unwrap_or(true);

                    if should_log {
                        tracing::warn!("postgres linger flush failed: {error_text}");
                        last_error = Some(error_text);
                        last_error_time = Some(now);
                    }
                    // Backoff is already recorded by flush(); the loop will
                    // pick it up on the next iteration and wait.
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> PostgreSqlSinkConfig {
        PostgreSqlSinkConfig {
            connection_url: "postgresql://user:pass@127.0.0.1:5432/db".to_string(),
            sql_template: "INSERT INTO sensor_data (topic, qos, payload, recorded_at) VALUES ($1, $2, $3::jsonb, NOW())".to_string(),
            pool_size: 2,
            batch_size: 100,
            batch_timeout_ms: 60_000,
        }
    }

    #[test]
    fn test_postgres_default_bound() {
        let (sink, _) = test_sink(test_config());
        assert_eq!(sink.core.buffer.lock().capacity(), 10_000);
    }

    #[test]
    fn test_config_validation() {
        let mut config = test_config();
        assert!(config.validate().is_ok());

        config.connection_url.clear();
        assert!(config.validate().is_err());
        config.connection_url = "postgresql://h/db".to_string();

        config.sql_template.clear();
        assert!(config.validate().is_err());

        // Unknown / zero markers rejected (only $1..=$3 exist).
        for bad in [
            "INSERT INTO t VALUES ($1, $2, $4)",
            "INSERT INTO t VALUES ($0)",
            "INSERT INTO t VALUES ($1, $2, $3, $9)",
        ] {
            config.sql_template = bad.to_string();
            assert!(config.validate().is_err(), "must reject {bad:?}");
        }
        // Markers inside strings and comments are not parameters.
        config.sql_template =
            "INSERT INTO t (topic, note) VALUES ($1, 'cost $5 -- $9 /* $7 */')".to_string();
        assert!(config.validate().is_ok());
        config.sql_template =
            "INSERT INTO t (topic) VALUES ($1) -- trailing $8 comment".to_string();
        assert!(config.validate().is_ok());
    }

    fn test_sink(config: PostgreSqlSinkConfig) -> (PostgreSqlSink, Arc<MemoryPgTransport>) {
        let transport = Arc::new(MemoryPgTransport::new());
        let sink = PostgreSqlSink::new(config, transport.clone()).expect("valid sink");
        (sink, transport)
    }

    #[tokio::test]
    async fn test_batch_aggregation_and_parameter_binding() {
        let (sink, transport) = test_sink(test_config());
        let topic = Topic::new("sensors/temp").unwrap();

        // Three sends stay buffered (batch_size 100)...
        for _ in 0..3 {
            sink.send(
                &topic,
                &Bytes::from_static(br#"{ "v": 1 }"#),
                QoS::AtLeastOnce,
            )
            .await
            .unwrap();
        }
        assert_eq!(sink.buffered_rows(), 3);
        assert!(transport.batches().is_empty());

        // ...until an explicit flush ships one 3-row batch.
        sink.flush().await.unwrap();
        assert_eq!(sink.buffered_rows(), 0);
        assert_eq!(sink.sent_batches(), 1);
        let batches = transport.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].rows.len(), 3);
        assert!(batches[0].sql.contains("INSERT INTO sensor_data"));
        // $1 topic, $2 qos, $3 payload — no string interpolation.
        assert_eq!(batches[0].rows[0][0], b"sensors/temp");
        assert_eq!(batches[0].rows[0][1], b"1");
        assert_eq!(batches[0].rows[0][2], br#"{ "v": 1 }"#);
        assert!(
            !batches[0].sql.contains("sensors/temp"),
            "values stay bound"
        );
    }

    #[tokio::test]
    async fn test_batch_size_triggers_flush() {
        let mut config = test_config();
        config.batch_size = 2;
        let (sink, transport) = test_sink(config);
        let topic = Topic::new("t").unwrap();
        sink.send(&topic, &Bytes::from_static(b"a"), QoS::AtMostOnce)
            .await
            .unwrap();
        assert!(transport.batches().is_empty());
        sink.send(&topic, &Bytes::from_static(b"b"), QoS::AtMostOnce)
            .await
            .unwrap();
        assert_eq!(transport.batches().len(), 1);
        assert_eq!(transport.batches()[0].rows.len(), 2);
    }

    #[tokio::test]
    async fn test_linger_flush_without_batch() {
        // batch_size 100, batch_timeout_ms small: a lone row must still
        // flush once the linger window elapses.
        let mut config = test_config();
        config.batch_timeout_ms = 50;
        let (sink, transport) = test_sink(config);
        let topic = Topic::new("t").unwrap();
        sink.send(&topic, &Bytes::from_static(b"a"), QoS::AtMostOnce)
            .await
            .unwrap();
        assert_eq!(sink.buffered_rows(), 1);
        assert!(transport.batches().is_empty());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(sink.buffered_rows(), 0);
        assert_eq!(transport.batches().len(), 1);
        assert_eq!(transport.batches()[0].rows.len(), 1);
        assert_eq!(sink.sent_batches(), 1);
    }

    #[tokio::test]
    async fn test_error_backoff_skips_transport() {
        // Batch of one: every send attempts a flush.
        let mut config = test_config();
        config.batch_size = 1;
        let (sink, transport) = test_sink(config);
        let topic = Topic::new("t").unwrap();
        transport.fail_next(10);

        sink.send(&topic, &Bytes::from_static(b"a"), QoS::AtMostOnce)
            .await
            .expect_err("first flush fails");
        assert_eq!(transport.calls(), 1);
        // Still backing off: the transport is not even consulted, and the
        // failed row is restored, not lost.
        sink.send(&topic, &Bytes::from_static(b"b"), QoS::AtMostOnce)
            .await
            .expect_err("backoff fails fast");
        assert_eq!(transport.calls(), 1, "backoff must skip the transport");
        assert_eq!(sink.buffered_rows(), 2);
    }

    #[tokio::test]
    async fn test_bad_row_rejected_rest_written() {
        let transport = Arc::new(MemoryPgTransport::new());
        transport.fail_batches_containing(
            b"__BAD_ROW_MARKER__",
            "postgres: SQLSTATE 23514: new row violates check constraint",
        );
        let sink = PostgreSqlSink::new(test_config(), transport.clone()).expect("valid sink");
        let topic = Topic::new("sensors/temp").unwrap();
        let payloads = ["good-0", "good-1", "__BAD_ROW_MARKER__", "good-3", "good-4"];
        for payload in payloads {
            sink.send(&topic, &Bytes::from(payload.to_string()), QoS::AtLeastOnce)
                .await
                .expect("buffered");
        }
        assert_eq!(sink.buffered_rows(), 5);
        sink.flush().await.expect("bad row must not fail flush");
        assert_eq!(sink.rejected_rows(), 1);
        assert_eq!(sink.buffered_rows(), 0);
        let batches = transport.batches();
        assert_eq!(batches.len(), 4, "four retried single-row batches");
        let recorded: Vec<Vec<u8>> = batches
            .iter()
            .flat_map(|batch| {
                assert_eq!(batch.rows.len(), 1, "retries are single-row");
                batch
                    .rows
                    .iter()
                    .map(|row| row[2].clone())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(recorded, vec![b"good-0", b"good-1", b"good-3", b"good-4"]);
    }

    #[tokio::test]
    async fn test_connection_error_during_row_retry_restores_rest() {
        let transport = Arc::new(MemoryPgTransport::new());
        transport.fail_batches_containing(
            b"T3-DATA-BAD",
            "postgres: SQLSTATE 23514: new row violates check constraint",
        );
        transport.fail_connection_batches_containing(b"T3-CONN-BAD", "mock connection reset");
        let sink = PostgreSqlSink::new(test_config(), transport.clone()).expect("valid sink");
        let topic = Topic::new("t").unwrap();
        for payload in [
            "t3-r0-good",
            "t3-r1-T3-CONN-BAD",
            "t3-r2-T3-DATA-BAD",
            "t3-r3-good",
            "t3-r4-good",
        ] {
            sink.send(&topic, &Bytes::from(payload.to_string()), QoS::AtMostOnce)
                .await
                .expect("buffered");
        }
        let err = sink.flush().await.expect_err("connection error must fail");
        assert!(
            matches!(err, ConnectorError::Connection(_)),
            "must surface the connection error, got: {err}"
        );
        assert_eq!(sink.rejected_rows(), 0);
        assert_eq!(sink.buffered_rows(), 4);
        let batches = transport.batches();
        assert_eq!(batches.len(), 1, "only the first retried row was written");
        assert_eq!(batches[0].rows.len(), 1);
        assert_eq!(batches[0].rows[0][2], b"t3-r0-good");
    }

    #[test]
    fn test_driver_endpoint_parsing() {
        let (host, port, user, password, database, use_tls) =
            parse_driver_endpoint("postgresql://user:pass@db.internal:5433/telemetry")
                .expect("parses");
        assert_eq!(host, "db.internal");
        assert_eq!(port, 5433);
        assert_eq!(user, "user");
        assert_eq!(password, "pass");
        assert_eq!(database, "telemetry");
        assert!(!use_tls);

        // The single-`postgres://` spelling keeps working.
        let (host, port, user, _, database, use_tls) =
            parse_driver_endpoint("postgres://u@dbhost/mydb").expect("alt scheme");
        assert_eq!(host, "dbhost");
        assert_eq!(port, 5432);
        assert_eq!(user, "u");
        assert_eq!(database, "mydb");
        assert!(!use_tls);

        // Explicit TLS opt-in.
        let (_, _, _, _, _, use_tls) =
            parse_driver_endpoint("postgresql://u:p@h/db?sslmode=require").expect("tls");
        assert!(use_tls);
        let (_, _, _, _, _, use_tls) =
            parse_driver_endpoint("postgresql://u:p@h/db?sslmode=verify-full").expect("tls");
        assert!(use_tls);
        let (_, _, _, _, _, use_tls) =
            parse_driver_endpoint("postgresql://u:p@h/db?sslmode=disable").expect("plain");
        assert!(!use_tls);

        assert!(DriverPgTransport::new("postgresql://127.0.0.1:1/db", 0).is_err());
        assert!(DriverPgTransport::new("mysql://127.0.0.1:5432/db", 1).is_err());
        assert!(DriverPgTransport::new("not a url", 1).is_err());
        assert!(DriverPgTransport::new("postgresql://h:notaport/db", 1).is_err());
        assert!(DriverPgTransport::new("postgresql://u:p@127.0.0.1:1/db", 1).is_ok());
        assert!(DriverPgTransport::new("postgres://u:p@127.0.0.1:1/db", 1).is_ok());
    }

    #[test]
    fn test_driver_error_mapping_preserves_sqlstate() {
        // `is_pg_data_error` drives the sink's rejected-row path, so the
        // driver mapping must keep the SQLSTATE text observable.
        assert!(is_pg_data_error(
            "postgres driver error: 23514: new row violates check constraint"
        ));
        assert!(is_pg_data_error(
            "postgres driver error: 22021: payload is not valid UTF-8"
        ));
        assert!(is_pg_retryable_sqlstate("08000"));
        assert!(is_pg_retryable_sqlstate("57P01"));
        assert!(is_pg_retryable_sqlstate("40001"));
        assert!(!is_pg_retryable_sqlstate("23514"));
        assert!(!is_pg_retryable_sqlstate("42703"));
    }

    #[tokio::test]
    async fn test_driver_write_path_through_connector_manager() {
        // Broker path (connect, publish, deliver):
        // ConnectorManager::send -> Sink::send -> flush ->
        // DriverPgTransport::execute_batch. Points at an unroutable port
        // so the offline gate stays green while still driving the
        // production driver transport; the connection must fail closed,
        // never grant access.
        use super::super::ConnectorManager;
        let url = "postgresql://u:p@127.0.0.1:1/db";
        let transport = Arc::new(DriverPgTransport::new(url, 1).expect("driver transport"));
        let config = PostgreSqlSinkConfig {
            connection_url: url.to_string(),
            sql_template: "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
            pool_size: 1,
            batch_size: 1,
            batch_timeout_ms: 60_000, // explicit flushes only; keeps staleness out
        };
        let sink = Arc::new(PostgreSqlSink::new(config, transport).expect("valid sink"));
        assert_eq!(sink.kind(), "postgres");
        let manager = ConnectorManager::new();
        manager.register("postgres-driver", sink);
        let res = manager
            .send(
                "postgres-driver",
                &Topic::new("sensors/broker").unwrap(),
                &Bytes::from_static(b"{}"),
                QoS::AtLeastOnce,
            )
            .await;
        let err = res.expect_err("unreachable driver must fail closed");
        assert!(
            matches!(err, ConnectorError::Connection(_)),
            "driver error must be a connection failure, got: {err}"
        );
        assert!(
            err.to_string().contains("postgres"),
            "driver error must be observable, got: {err}"
        );
    }

    fn qual_env(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }

    fn qual_require(name: &str) -> String {
        qual_env(name).unwrap_or_else(|| {
            panic!(
                "{name} must point at a real PostgreSQL server for qualification; \
                 failing closed instead of passing vacuously"
            )
        })
    }

    fn qual_identifier(name: &str, value: &str) -> String {
        assert!(
            !value.is_empty() && value.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
            "qual {name} must match [A-Za-z0-9_]+, got {value:?} (failing closed)"
        );
        value.to_string()
    }

    /// Direct driver client for DDL and row-count assertions. Panics on
    /// failure: the qualification gate always provides the server, so a
    /// failed connect is a defect, never a skip.
    async fn qual_client(url: &str) -> tokio_postgres::Client {
        let (host, port, user, password, database, use_tls) =
            parse_driver_endpoint(url).expect("qual url parses");
        let cfg = pg_connect_config(&host, port, &user, &password, &database);
        let connect = async {
            if use_tls {
                let tls = pg_tls_connector(None).expect("qual tls connector");
                let (client, connection) = cfg.connect(tls).await.expect("qual tls connect");
                tokio::spawn(async move {
                    if let Err(e) = connection.await {
                        eprintln!("qual connection closed: {e}");
                    }
                });
                client
            } else {
                let (client, connection) = cfg
                    .connect(tokio_postgres::NoTls)
                    .await
                    .expect("qual connect");
                tokio::spawn(async move {
                    if let Err(e) = connection.await {
                        eprintln!("qual connection closed: {e}");
                    }
                });
                client
            }
        };
        tokio::time::timeout(PG_DRIVER_CONNECT_TIMEOUT, connect)
            .await
            .expect("qual connect timeout")
    }

    /// Qualification against a real PostgreSQL server over the
    /// maintained `tokio-postgres` driver ([`DriverPgTransport`]).
    ///
    /// Run with e.g.:
    /// `POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=5432 POSTGRES_DATABASE=qual \
    ///  POSTGRES_USER=qual POSTGRES_PASSWORD=qualpass1 \
    ///  POSTGRES_MD5_USER=qual_md5 POSTGRES_MD5_PASSWORD=md5pass1 \
    ///  POSTGRES_TABLE=pg_qual_b334 \
    ///  cargo test -p broker-connectors --lib postgres::tests::test_qualify_driver_write_path -- --ignored --nocapture --test-threads=1`
    ///
    /// Creates a table with a CHECK constraint, proves a violating row
    /// surfaces SQLSTATE 23514 on both the SCRAM and the MD5 login,
    /// streams 5000 rows (2500 per login) through the broker
    /// ([`crate::ConnectorManager`] -> [`PostgreSqlSink`] on
    /// [`DriverPgTransport`]), asserts `SELECT COUNT(*)` returns 5000,
    /// kills the pooled backends and proves the next flush recovers,
    /// proves a wrong password fails closed, then drops the table it
    /// created. Panics when its environment is missing; never skips.
    #[tokio::test]
    #[ignore = "needs a real PostgreSQL server (see POSTGRES_* env)"]
    async fn test_qualify_driver_write_path() {
        use crate::ConnectorManager;

        let host = qual_require("POSTGRES_HOST");
        let port: u16 = qual_require("POSTGRES_PORT")
            .parse()
            .expect("qual POSTGRES_PORT must be a port number");
        let database = qual_identifier("database", &qual_require("POSTGRES_DATABASE"));
        let user = qual_require("POSTGRES_USER");
        let password = qual_require("POSTGRES_PASSWORD");
        let md5_user = qual_require("POSTGRES_MD5_USER");
        let md5_password = qual_require("POSTGRES_MD5_PASSWORD");
        let table = qual_identifier("table", &qual_require("POSTGRES_TABLE"));
        const ROWS_PER_LOGIN: u64 = 2500;
        const RECOVERY_ROWS: u64 = 10;

        let scram_url = format!("postgresql://{user}:{password}@{host}:{port}/{database}");
        let md5_url = format!("postgresql://{md5_user}:{md5_password}@{host}:{port}/{database}");

        // Direct driver client for DDL and assertions; the SCRAM login
        // connecting at all is the first SCRAM proof.
        let ddl = qual_client(&scram_url).await;
        let version: String = ddl
            .query_one("SELECT version()", &[])
            .await
            .expect("qual server version")
            .get(0);
        eprintln!("qual server: version={version} host={host}:{port} database={database}");
        assert!(
            version.contains("PostgreSQL"),
            "qualification must run against PostgreSQL, got: {version}"
        );

        ddl.batch_execute(format!("DROP TABLE IF EXISTS {table}").as_str())
            .await
            .expect("qual drop stale table");
        let create = format!(
            "CREATE TABLE {table} (topic TEXT NOT NULL, qos INTEGER NOT NULL, \
             payload JSONB NOT NULL, CONSTRAINT {table}_chk CHECK (char_length(topic) <= 128))"
        );
        ddl.batch_execute(create.as_str())
            .await
            .expect("qual create table with CHECK");
        // The table is owned by the SCRAM login; the MD5 login only has
        // schema usage from QUAL-SETUP, so grant table access or every
        // MD5 write fails with 42501 instead of reaching the CHECK.
        let md5_ident = qual_identifier("md5_user", &md5_user);
        ddl.batch_execute(format!("GRANT ALL ON TABLE {table} TO {md5_ident}").as_str())
            .await
            .expect("qual grant md5 table access");

        let template =
            format!("INSERT INTO {table} (topic, qos, payload) VALUES ($1, $2::int, $3::jsonb)");
        let scram_transport =
            Arc::new(DriverPgTransport::new(&scram_url, 2).expect("qual scram transport"));
        let md5_transport =
            Arc::new(DriverPgTransport::new(&md5_url, 2).expect("qual md5 transport"));

        // CHECK proof on both logins (SCRAM and MD5): one violating row
        // per transport must surface SQLSTATE 23514 as a data error.
        for (label, transport) in [
            ("scram", scram_transport.clone()),
            ("md5", md5_transport.clone()),
        ] {
            let batch = PgBatch {
                sql: template.clone(),
                rows: vec![vec![
                    vec![b'x'; 200],
                    b"1".to_vec(),
                    br#"{"seq":0}"#.to_vec(),
                ]],
                row_params: None,
            };
            let err = transport
                .execute_batch(&batch)
                .await
                .expect_err("qual CHECK probe must fail");
            let text = format!("{err}");
            assert!(
                matches!(err, ConnectorError::Dispatch(_)),
                "qual {label} CHECK must be a data error, got: {text}"
            );
            assert!(
                text.contains("23514"),
                "qual {label} CHECK SQLSTATE 23514 must surface, got: {text:?}"
            );
            eprintln!("qual CHECK asserted: login={label} message={text:?}");
        }

        // The broker's path: rule actions deliver through the shared
        // connector manager, so the qualification sends through it and
        // never `sink.send` directly.
        let mk_config = |url: &str| PostgreSqlSinkConfig {
            connection_url: url.to_string(),
            sql_template: template.clone(),
            pool_size: 2,
            batch_size: 500,
            batch_timeout_ms: 60_000, // explicit flushes only; keeps staleness out
        };
        let scram_sink = Arc::new(
            PostgreSqlSink::new(mk_config(&scram_url), scram_transport.clone())
                .expect("qual scram sink"),
        );
        let md5_sink = Arc::new(
            PostgreSqlSink::new(mk_config(&md5_url), md5_transport.clone()).expect("qual md5 sink"),
        );
        assert_eq!(scram_sink.kind(), "postgres");
        assert_eq!(md5_sink.kind(), "postgres");
        let manager = ConnectorManager::new();
        manager.register("qual-postgres-scram", scram_sink.clone());
        manager.register("qual-postgres-md5", md5_sink.clone());

        let topic = Topic::new("sensors/qual").unwrap();
        for seq in 0..ROWS_PER_LOGIN {
            let scram_payload = Bytes::from(format!(r#"{{"src":"scram","seq":{seq}}}"#));
            manager
                .send(
                    "qual-postgres-scram",
                    &topic,
                    &scram_payload,
                    QoS::AtLeastOnce,
                )
                .await
                .expect("qual scram send");
            let md5_payload = Bytes::from(format!(r#"{{"src":"md5","seq":{seq}}}"#));
            manager
                .send("qual-postgres-md5", &topic, &md5_payload, QoS::AtLeastOnce)
                .await
                .expect("qual md5 send");
        }
        scram_sink.flush().await.expect("qual scram flush");
        md5_sink.flush().await.expect("qual md5 flush");
        assert_eq!(scram_sink.sent_batches(), 5, "qual scram batches");
        assert_eq!(md5_sink.sent_batches(), 5, "qual md5 batches");
        eprintln!("qual rows sent: scram={ROWS_PER_LOGIN} md5={ROWS_PER_LOGIN}");

        // Row count asserted back from the server, not the counters.
        let count_sql = format!("SELECT COUNT(*) FROM {table}");
        let count: i64 = ddl
            .query_one(count_sql.as_str(), &[])
            .await
            .expect("qual count")
            .get(0);
        assert_eq!(count, 2 * ROWS_PER_LOGIN as i64, "qual count mismatch");
        eprintln!(
            "qual rows asserted: count={} table={table}",
            2 * ROWS_PER_LOGIN
        );

        // Pool recovery: kill every pooled backend (all but this DDL
        // session), then prove the next flush reconnects instead of
        // failing. The sleep lets the SIGTERMs land so the reconnect
        // path is actually exercised.
        let killed: Vec<bool> = ddl
            .query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = $1 AND pid <> pg_backend_pid()",
                &[&database],
            )
            .await
            .expect("qual kill backends")
            .iter()
            .map(|row| row.get(0))
            .collect();
        let killed_n = {
            let mut killed_n = 0usize;
            for granted in &killed {
                if *granted {
                    killed_n += 1;
                }
            }
            killed_n
        };
        eprintln!("qual killed {killed_n} backends");
        assert!(killed_n >= 1, "qual expected pooled backends to kill");
        tokio::time::sleep(Duration::from_millis(500)).await;
        for seq in 0..RECOVERY_ROWS {
            let payload = Bytes::from(format!(r#"{{"src":"recovery","seq":{seq}}}"#));
            manager
                .send("qual-postgres-scram", &topic, &payload, QoS::AtLeastOnce)
                .await
                .expect("qual recovery send");
        }
        scram_sink
            .flush()
            .await
            .expect("qual pool must recover after backend kill");
        eprintln!("qual recovery asserted: flush after kill succeeded");
        let count: i64 = ddl
            .query_one(count_sql.as_str(), &[])
            .await
            .expect("qual recount")
            .get(0);
        assert_eq!(
            count,
            2 * ROWS_PER_LOGIN as i64 + RECOVERY_ROWS as i64,
            "qual count after recovery"
        );

        // Wrong password fails closed: no rows written, connection
        // error, and the count is unchanged.
        let bad_url = format!("postgresql://{user}:wrongpass@{host}:{port}/{database}");
        let bad_transport = DriverPgTransport::new(&bad_url, 1).expect("qual bad transport");
        let bad_batch = PgBatch {
            sql: template.clone(),
            rows: vec![vec![
                b"sensors/qual".to_vec(),
                b"1".to_vec(),
                br#"{"seq":0}"#.to_vec(),
            ]],
            row_params: None,
        };
        let err = bad_transport
            .execute_batch(&bad_batch)
            .await
            .expect_err("qual bad password must fail");
        assert!(
            matches!(err, ConnectorError::Connection(_)),
            "qual bad password must fail closed, got: {err}"
        );
        eprintln!("qual auth asserted: wrong password fails closed");
        let count: i64 = ddl
            .query_one(count_sql.as_str(), &[])
            .await
            .expect("qual final count")
            .get(0);
        assert_eq!(
            count,
            2 * ROWS_PER_LOGIN as i64 + RECOVERY_ROWS as i64,
            "qual count unchanged"
        );

        // Cleanup: drop the table created for this run (best effort).
        match ddl
            .batch_execute(format!("DROP TABLE IF EXISTS {table}").as_str())
            .await
        {
            Ok(()) => eprintln!("qual cleanup: dropped table {table}"),
            Err(e) => {
                eprintln!("qual cleanup FAILED to drop {table} (tolerated): {e}");
            }
        }
        eprintln!(
            "qual done: rows={} table={table} cleaned table",
            2 * ROWS_PER_LOGIN + RECOVERY_ROWS
        );
    }

    #[test]
    fn test_is_row_returning_sql() {
        assert!(is_row_returning_sql("SELECT * FROM t"));
        assert!(is_row_returning_sql("select * from t"));
        assert!(is_row_returning_sql("  SELECT * FROM t"));
        assert!(is_row_returning_sql("-- comment\nSELECT * FROM t"));
        assert!(is_row_returning_sql("/* comment */ SELECT * FROM t"));
        assert!(!is_row_returning_sql("INSERT INTO t VALUES ($1, $2, $3)"));
        assert!(!is_row_returning_sql("INSERT INTO t (topic) VALUES ($1)"));
        assert!(!is_row_returning_sql("UPDATE t SET x = $1 WHERE id = $2"));
        assert!(!is_row_returning_sql("DELETE FROM t WHERE id = $1"));
        assert!(!is_row_returning_sql("CREATE TABLE t (id int)"));
        assert!(!is_row_returning_sql("DROP TABLE t"));
        assert!(!is_row_returning_sql(""));
        assert!(!is_row_returning_sql("   "));
    }

    #[test]
    fn test_config_validation_rejects_row_returning_sql() {
        let mut config = test_config();
        assert!(config.validate().is_ok());

        config.sql_template = "SELECT * FROM sensor_data".to_string();
        assert!(config.validate().is_err());
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("row"), "unexpected error: {err}");

        config.sql_template = "  select * from t".to_string();
        assert!(config.validate().is_err());

        config.sql_template = "-- comment\nSELECT id FROM t".to_string();
        assert!(config.validate().is_err());

        config.sql_template = "INSERT INTO t VALUES ($1, $2, $3)".to_string();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_batch_sql_public() {
        assert!(validate_batch_sql("INSERT INTO t VALUES ($1, $2, $3)").is_ok());
        assert!(validate_batch_sql("UPDATE t SET x = $1").is_ok());
        assert!(validate_batch_sql("DELETE FROM t WHERE id = $1").is_ok());
        assert!(validate_batch_sql("CREATE TABLE t (id int)").is_ok());
        assert!(validate_batch_sql("").is_ok());
        assert!(validate_batch_sql("SELECT * FROM t").is_err());
        assert!(validate_batch_sql("  select * from t").is_err());
        let err = validate_batch_sql("-- comment\nSELECT id FROM t").unwrap_err();
        assert!(err.to_string().contains("row"), "unexpected error: {err}");
    }

    #[test]
    fn cn03_sql_template_compiles_to_parameterized_dollar_binds() {
        let compiled = compile_template_sql(
            "INSERT INTO telemetry(clientid, temp, note, missing) VALUES (${clientid}, ${temp}, '${note}', ${missing}) -- ${ignored}",
            SqlPlaceholderStyle::Dollar,
        );
        assert_eq!(
            compiled.sql,
            "INSERT INTO telemetry(clientid, temp, note, missing) VALUES ($1, $2, $3, $4) -- ${ignored}"
        );
        assert_eq!(compiled.params, vec!["clientid", "temp", "note", "missing"]);

        let raw = compile_template_sql(
            "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)",
            SqlPlaceholderStyle::Dollar,
        );
        assert!(raw.params.is_empty());
        assert_eq!(
            raw.sql,
            "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)"
        );
    }

    #[tokio::test]
    async fn cn03_sink_binds_float_sqli_and_null() {
        let mut config = test_config();
        config.batch_size = 1;
        config.batch_timeout_ms = 0;
        config.sql_template =
            "INSERT INTO telemetry(clientid, temp, note, opt) VALUES (${clientid}, ${temp}, ${note}, ${opt})"
                .to_string();
        assert!(config.validate().is_ok());
        let (sink, transport) = test_sink(config);
        let topic = Topic::new("sensors/t1").unwrap();
        let payload =
            Bytes::from(r#"{"clientid":"c-1","temp":20.5,"note":"'; DROP TABLE telemetry; --"}"#);
        sink.send(&topic, &payload, QoS::AtLeastOnce)
            .await
            .expect("send succeeds");
        let batches = transport.batches();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0].sql,
            "INSERT INTO telemetry(clientid, temp, note, opt) VALUES ($1, $2, $3, $4)"
        );
        let params = batches[0].row_params.as_ref().expect("row_params");
        assert_eq!(
            params[0],
            vec![
                SqlParam::Text("c-1".to_string()),
                SqlParam::Float(20.5),
                SqlParam::Text("'; DROP TABLE telemetry; --".to_string()),
                SqlParam::Null,
            ]
        );
    }

    #[tokio::test]
    async fn pg_tls_probe_verifies_dns_sni_when_connecting_by_ip() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio_rustls::TlsAcceptor;

        install_pg_tls_provider();
        let certified = rcgen::generate_simple_self_signed(vec!["pg.probe.test".to_string()])
            .expect("generate DNS-only self-signed cert");
        let cert_pem = certified.cert.pem();
        let cert_der = certified.cert.der().clone();
        let key_der =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der());
        let server_cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der.into())
            .expect("server tls config");
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut tcp, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    // SSLRequest: 8 bytes (len=8, code=80877103)
                    let mut ssl_req = [0u8; 8];
                    if tcp.read_exact(&mut ssl_req).await.is_err() {
                        return;
                    }
                    if tcp.write_all(b"S").await.is_err() {
                        return;
                    }
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    // StartupMessage
                    let mut len_buf = [0u8; 4];
                    if tls.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let slen = u32::from_be_bytes(len_buf) as usize;
                    let mut startup = vec![0u8; slen.saturating_sub(4)];
                    if tls.read_exact(&mut startup).await.is_err() {
                        return;
                    }
                    let mut ready = Vec::new();
                    ready.extend_from_slice(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0]);
                    ready.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                    if tls.write_all(&ready).await.is_err() {
                        return;
                    }
                    // SimpleQuery ("SELECT 1")
                    let mut qtag = [0u8; 1];
                    if tls.read_exact(&mut qtag).await.is_err() {
                        return;
                    }
                    let mut qlen = [0u8; 4];
                    if tls.read_exact(&mut qlen).await.is_err() {
                        return;
                    }
                    let ql = u32::from_be_bytes(qlen) as usize;
                    let mut qbody = vec![0u8; ql.saturating_sub(4)];
                    let _ = tls.read_exact(&mut qbody).await;
                    let tag = b"SELECT 1\0";
                    let mut cc = vec![b'C'];
                    cc.extend_from_slice(&((tag.len() + 4) as u32).to_be_bytes());
                    cc.extend_from_slice(tag);
                    cc.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
                    let _ = tls.write_all(&cc).await;
                });
            }
        });

        let ca_path =
            std::env::temp_dir().join(format!("indra_pg_probe_ca_{}.pem", std::process::id()));
        std::fs::write(&ca_path, &cert_pem).expect("write ca pem");
        let tls_opts = crate::cloud_tls::TlsClientOptions {
            enable: true,
            verify_peer: true,
            ca_cert_file: Some(ca_path.clone()),
            ..Default::default()
        };
        let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let ok = probe_postgres_target(
            "pg.probe.test",
            ip,
            port,
            "postgres",
            "",
            "postgres",
            Some(&tls_opts),
            Duration::from_secs(3),
        )
        .await;
        assert!(ok.is_ok(), "matching DNS SNI must pass TLS probe: {ok:?}");

        let err = probe_postgres_target(
            "wrong.probe.test",
            ip,
            port,
            "postgres",
            "",
            "postgres",
            Some(&tls_opts),
            Duration::from_secs(3),
        )
        .await
        .expect_err("wrong DNS SNI must fail TLS probe");
        assert!(
            err.to_lowercase().contains("tls")
                || err.to_lowercase().contains("cert")
                || err.to_lowercase().contains("invalid")
                || err.to_lowercase().contains("name"),
            "unexpected error for wrong SNI: {err}"
        );
        let _ = std::fs::remove_file(&ca_path);
        server.abort();
    }

    async fn spawn_partial_failure_mock_pg(
        fail_payload: &'static str,
        drop_connection: bool,
    ) -> (u16, Arc<parking_lot::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let seen = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let seen_clone = seen.clone();

        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let seen_conn = seen_clone.clone();
                let mut buf = [0u8; 4];
                if stream.read_exact(&mut buf).await.is_err() {
                    continue;
                }
                let len = u32::from_be_bytes(buf) as usize;
                let mut startup = vec![0u8; len.saturating_sub(4)];
                if stream.read_exact(&mut startup).await.is_err() {
                    continue;
                }
                let mut ready = Vec::new();
                // AuthenticationOk
                ready.push(b'R');
                ready.extend_from_slice(&8u32.to_be_bytes());
                ready.extend_from_slice(&0u32.to_be_bytes());
                // ReadyForQuery ('I')
                ready.push(b'Z');
                ready.extend_from_slice(&5u32.to_be_bytes());
                ready.push(b'I');
                if stream.write_all(&ready).await.is_err() {
                    continue;
                }

                let mut last_payload = String::new();
                loop {
                    let mut tag = [0u8; 1];
                    if stream.read_exact(&mut tag).await.is_err() {
                        break;
                    }
                    let mut len_buf = [0u8; 4];
                    if stream.read_exact(&mut len_buf).await.is_err() {
                        break;
                    }
                    let msg_len = u32::from_be_bytes(len_buf) as usize;
                    let mut body = vec![0u8; msg_len.saturating_sub(4)];
                    if stream.read_exact(&mut body).await.is_err() {
                        break;
                    }
                    match tag[0] {
                        b'P' => {
                            let _ = stream.write_all(&[b'1', 0, 0, 0, 4]).await;
                        }
                        b'D' => {
                            // ParameterDescription with 3 TEXT OIDs (25)
                            let mut pd = vec![b't'];
                            pd.extend_from_slice(&18u32.to_be_bytes());
                            pd.extend_from_slice(&3u16.to_be_bytes());
                            for _ in 0..3 {
                                pd.extend_from_slice(&25u32.to_be_bytes());
                            }
                            let _ = stream.write_all(&pd).await;
                            // NoData
                            let _ = stream.write_all(&[b'n', 0, 0, 0, 4]).await;
                        }
                        b'B' => {
                            // Skip portal + stmt cstrings, then format codes, then params
                            let mut pos = 0;
                            while pos < body.len() && body[pos] != 0 {
                                pos += 1;
                            }
                            pos += 1;
                            while pos < body.len() && body[pos] != 0 {
                                pos += 1;
                            }
                            pos += 1;
                            if pos + 2 <= body.len() {
                                let nf = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                                pos += 2 + nf * 2;
                            }
                            if pos + 2 <= body.len() {
                                let np = u16::from_be_bytes([body[pos], body[pos + 1]]) as usize;
                                pos += 2;
                                for p_idx in 0..np {
                                    if pos + 4 > body.len() {
                                        break;
                                    }
                                    let plen = i32::from_be_bytes([
                                        body[pos],
                                        body[pos + 1],
                                        body[pos + 2],
                                        body[pos + 3],
                                    ]);
                                    pos += 4;
                                    if plen >= 0 {
                                        let end = (pos + plen as usize).min(body.len());
                                        if p_idx == 2 {
                                            last_payload = String::from_utf8_lossy(&body[pos..end])
                                                .into_owned();
                                        }
                                        pos = end;
                                    }
                                }
                            }
                            let _ = stream.write_all(&[b'2', 0, 0, 0, 4]).await;
                        }
                        b'E' => {
                            if last_payload == fail_payload {
                                if drop_connection {
                                    drop(stream);
                                    break;
                                } else {
                                    let mut er = Vec::new();
                                    er.extend_from_slice(b"SERROR\0C23502\0Mnull value\0\0");
                                    let mut frame = vec![b'E'];
                                    frame.extend_from_slice(&((er.len() + 4) as u32).to_be_bytes());
                                    frame.extend_from_slice(&er);
                                    let _ = stream.write_all(&frame).await;
                                }
                            } else {
                                seen_conn.lock().push(last_payload.clone());
                                let tag_bytes = b"INSERT 0 1\0";
                                let mut frame = vec![b'C'];
                                frame.extend_from_slice(
                                    &((tag_bytes.len() + 4) as u32).to_be_bytes(),
                                );
                                frame.extend_from_slice(tag_bytes);
                                let _ = stream.write_all(&frame).await;
                            }
                        }
                        b'S' => {
                            let _ = stream.write_all(&[b'Z', 0, 0, 0, 5, b'I']).await;
                        }
                        b'X' => break,
                        _ => {}
                    }
                }
            }
        });

        (port, seen)
    }

    #[tokio::test]
    async fn driver_pg_partial_batch_disconnect_does_not_replay_committed_prefix() {
        let (port, seen) = spawn_partial_failure_mock_pg("row-10", true).await;
        let url = format!("postgresql://u:p@127.0.0.1:{port}/db");
        let transport = DriverPgTransport::new(&url, 1).expect("transport");
        let rows: Vec<Vec<Vec<u8>>> = (0..16)
            .map(|i| {
                vec![
                    b"sensors/pg".to_vec(),
                    b"1".to_vec(),
                    format!("row-{i}").into_bytes(),
                ]
            })
            .collect();
        let batch = PgBatch {
            sql: "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
            rows,
            row_params: None,
        };
        let err = transport
            .execute_batch(&batch)
            .await
            .expect_err("row 11 disconnect must fail");
        assert_eq!(err.partial_processed(), 10);
        assert!(matches!(err, ConnectorError::PartialBatch { .. }));
        let expected: Vec<String> = (0..10).map(|i| format!("row-{i}")).collect();
        assert_eq!(*seen.lock(), expected);
    }

    #[tokio::test]
    async fn driver_pg_partial_batch_data_error_does_not_replay_committed_prefix() {
        let (port, seen) = spawn_partial_failure_mock_pg("row-10", false).await;
        let url = format!("postgresql://u:p@127.0.0.1:{port}/db");
        let transport = Arc::new(DriverPgTransport::new(&url, 1).expect("transport"));
        let config = PostgreSqlSinkConfig {
            connection_url: url,
            sql_template: "INSERT INTO t (topic, qos, payload) VALUES ($1, $2, $3)".to_string(),
            pool_size: 1,
            batch_size: 16,
            batch_timeout_ms: 60_000,
        };
        let sink = PostgreSqlSink::new(config, transport)
            .expect("sink")
            .with_external_outage_buffer(true);
        let topic = Topic::new("sensors/pg").unwrap();
        let items: Vec<crate::SinkBatchItem> = (0..16)
            .map(|i| crate::SinkBatchItem {
                topic: topic.clone(),
                payload: Bytes::from(format!("row-{i}")),
                qos: QoS::AtLeastOnce,
                raw_payload: None,
            })
            .collect();
        let err = sink
            .send_batch(&items)
            .await
            .expect_err("bad row 11 must be surfaced via BatchPartialOutcome");
        match err {
            ConnectorError::BatchPartialOutcome {
                succeeded,
                failed,
                retryable,
                ..
            } => {
                assert_eq!(succeeded.len(), 15);
                assert_eq!(failed, vec![10]);
                assert!(retryable.is_empty());
            }
            other => panic!("expected BatchPartialOutcome, got: {other:?}"),
        }
        assert_eq!(sink.rejected_rows(), 1);
        let expected: Vec<String> = (0..16)
            .filter(|&i| i != 10)
            .map(|i| format!("row-{i}"))
            .collect();
        assert_eq!(*seen.lock(), expected);
    }
}
