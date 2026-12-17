//! String and formatting built-in functions for the rule standard library.

use serde_json::Value;

use crate::stdlib::{
    as_f64, as_i64, capped_string, str_arg, to_s, MAX_STDLIB_ARRAY_ELEMS, MAX_STDLIB_STRING_BYTES,
};

/// Maximum decimal precision for `float2str`.
/// Reason: precision above 20 digits exceeds IEEE-754 f64 significance (~15-17 digits) and renders noise.
const MAX_FLOAT_PRECISION: i64 = 20;

/// Extra capacity for `$0` expansions in `translate_regex_replacement`.
/// Reason: each unescaped `&` grows by one byte, so 8 avoids small reallocations.
const REGEX_REPLACEMENT_MARGIN_BYTES: usize = 8;

/// Maximum hex digits in a `\x` escape sequence.
/// Reason: a Unicode scalar value fits in 32 bits (8 hex digits).
const MAX_HEX_ESCAPE_DIGITS: usize = 8;

/// Estimated output bytes per `sprintf` argument.
/// Reason: this estimate avoids small reallocations, and the caller clamps capacity to `MAX_STDLIB_STRING_BYTES`.
const SPRINTF_ARG_ESTIMATE_BYTES: usize = 8;

/// Search for `pat` in `s` from the leading or trailing side.
pub(crate) fn func_find(args: &[Value]) -> Value {
    if args.len() != 2 && args.len() != 3 {
        return Value::Null;
    }
    let (Some(s), Some(pat)) = (str_arg(args, 0), str_arg(args, 1)) else {
        return Value::Null;
    };
    let mut dir = "leading".to_string();
    if args.len() == 3 {
        let Some(d) = args[2].as_str().map(|v| v.trim().to_ascii_lowercase()) else {
            return Value::Null;
        };
        match d.as_str() {
            "leading" | "trailing" => dir = d,
            _ => return Value::Null,
        }
    }
    if pat.is_empty() {
        return Value::String(String::new());
    }
    let found = if dir == "trailing" {
        s.rfind(pat.as_str()).map(|pos| s[pos..].to_string())
    } else {
        s.find(pat.as_str()).map(|pos| s[pos..].to_string())
    };
    capped_string(found.unwrap_or_default())
}

/// Format a finite float with `prec` decimals, trimming trailing zeros and `-0`.
pub(crate) fn func_float2str(args: &[Value]) -> Value {
    if args.len() != 2 {
        return Value::Null;
    }
    let (Some(x), Some(p)) = (as_f64(&args[0]), as_i64(&args[1])) else {
        return Value::Null;
    };
    if !x.is_finite() || !(0..=MAX_FLOAT_PRECISION).contains(&p) {
        return Value::Null;
    }
    let mut s = format!("{x:.prec$}", prec = p as usize);
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
    if s == "-0" {
        s = "0".to_string();
    }
    capped_string(s)
}

/// Pad `s` to `width` characters using a non-empty `chars` string.
pub(crate) fn func_pad(args: &[Value]) -> Value {
    if args.len() < 2 || args.len() > 4 {
        return Value::Null;
    }
    let Some(s) = str_arg(args, 0) else {
        return Value::Null;
    };
    let Some(width) = as_i64(&args[1]) else {
        return Value::Null;
    };
    if width < 0 || width as usize > MAX_STDLIB_STRING_BYTES {
        return Value::Null;
    }
    let mut side = "trailing".to_string();
    if args.len() >= 3 {
        let Some(m) = args[2].as_str().map(|v| v.trim().to_ascii_lowercase()) else {
            return Value::Null;
        };
        match m.as_str() {
            "leading" | "trailing" | "both" => side = m,
            _ => return Value::Null,
        }
    }
    let mut pad_str = " ".to_string();
    if args.len() == 4 {
        let Some(c) = str_arg(args, 3) else {
            return Value::Null;
        };
        if c.is_empty() {
            return Value::Null;
        }
        pad_str = c;
    }
    let cur = s.chars().count();
    let target = width as usize;
    if cur >= target {
        return capped_string(s);
    }
    let need = target.saturating_sub(cur);
    let Some(pad_bytes) = need.checked_mul(pad_str.len()) else {
        return Value::Null;
    };
    let Some(total_bytes) = s.len().checked_add(pad_bytes) else {
        return Value::Null;
    };
    if total_bytes > MAX_STDLIB_STRING_BYTES {
        return Value::Null;
    }
    let mut out = String::with_capacity(total_bytes);
    match side.as_str() {
        "leading" => {
            for _ in 0..need {
                out.push_str(&pad_str);
            }
            out.push_str(&s);
        }
        "both" => {
            let left = need / 2;
            let right = need - left;
            for _ in 0..left {
                out.push_str(&pad_str);
            }
            out.push_str(&s);
            for _ in 0..right {
                out.push_str(&pad_str);
            }
        }
        _ => {
            out.push_str(&s);
            for _ in 0..need {
                out.push_str(&pad_str);
            }
        }
    }
    capped_string(out)
}

/// Replace all, first (`leading`), or last (`trailing`) occurrence of `pat` in `src`.
pub(crate) fn func_replace(args: &[Value]) -> Value {
    if args.len() != 3 && args.len() != 4 {
        return Value::Null;
    }
    let (Some(src), Some(pat), Some(rep)) = (str_arg(args, 0), str_arg(args, 1), str_arg(args, 2))
    else {
        return Value::Null;
    };
    if pat.is_empty() {
        return Value::Null;
    }
    if args.len() == 3 {
        return capped_string(src.replace(pat.as_str(), rep.as_str()));
    }
    let Some(where_) = args[3].as_str().map(|v| v.trim().to_ascii_lowercase()) else {
        return Value::Null;
    };
    let out = match where_.as_str() {
        "all" => src.replace(pat.as_str(), rep.as_str()),
        "leading" => src.replacen(pat.as_str(), rep.as_str(), 1),
        "trailing" => match src.rfind(pat.as_str()) {
            Some(pos) => {
                let mut buf = String::with_capacity(src.len() - pat.len() + rep.len());
                buf.push_str(&src[..pos]);
                buf.push_str(&rep);
                buf.push_str(&src[pos + pat.len()..]);
                buf
            }
            None => src,
        },
        _ => return Value::Null,
    };
    capped_string(out)
}

fn translate_regex_replacement(rep: &str) -> String {
    let cap = rep
        .len()
        .saturating_add(REGEX_REPLACEMENT_MARGIN_BYTES)
        .min(MAX_STDLIB_STRING_BYTES);
    let mut out = String::with_capacity(cap);
    let mut chars = rep.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('&') => out.push('&'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else if c == '&' {
            out.push_str("$0");
        } else {
            out.push(c);
        }
    }
    out
}

/// Replace regex matches in `src`, translating unescaped `&` to `$0`.
pub(crate) fn func_regex_replace(args: &[Value]) -> Value {
    if args.len() != 3 {
        return Value::Null;
    }
    let (Some(src), Some(re), Some(rep)) = (str_arg(args, 0), str_arg(args, 1), str_arg(args, 2))
    else {
        return Value::Null;
    };
    let Ok(compiled) = regex::Regex::new(re.as_str()) else {
        return Value::Null;
    };
    let translated = translate_regex_replacement(&rep);
    capped_string(compiled.replace_all(&src, translated.as_str()).into_owned())
}

/// Decode backslash escapes including `\a` and multi-digit `\xH+` sequences.
pub(crate) fn func_unescape(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    let Value::String(s) = &args[0] else {
        return Value::Null;
    };
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('a') => out.push('\u{0007}'),
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('b') => out.push('\u{0008}'),
            Some('f') => out.push('\u{000C}'),
            Some('v') => out.push('\u{000B}'),
            Some('\'') => out.push('\''),
            Some('"') => out.push('"'),
            Some('?') => out.push('?'),
            Some('x') => {
                let mut hex = String::new();
                while let Some(&next) = chars.peek() {
                    if !next.is_ascii_hexdigit() {
                        break;
                    }
                    hex.push(next);
                    chars.next();
                    if hex.len() > MAX_HEX_ESCAPE_DIGITS {
                        return Value::Null;
                    }
                }
                if hex.is_empty() {
                    return Value::Null;
                }
                match u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32) {
                    Some(ch) => out.push(ch),
                    None => return Value::Null,
                }
            }
            _ => return Value::Null,
        }
        if out.len() > MAX_STDLIB_STRING_BYTES {
            return Value::Null;
        }
    }
    capped_string(out)
}

fn format_sprintf(fmt: &str, list: &[Value]) -> Value {
    // Bound: attacker-controlled arg lists on the publish path must not grow
    // without limit; fail the evaluation with `Null`.
    if list.len() > MAX_STDLIB_ARRAY_ELEMS {
        return Value::Null;
    }
    let cap = fmt
        .len()
        .saturating_add(list.len().saturating_mul(SPRINTF_ARG_ESTIMATE_BYTES))
        .min(MAX_STDLIB_STRING_BYTES);
    let mut out = String::with_capacity(cap);
    let mut arg_iter = list.iter();
    let mut chars = fmt.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '~' {
            out.push(c);
            if out.len() > MAX_STDLIB_STRING_BYTES {
                return Value::Null;
            }
            continue;
        }
        match chars.next() {
            Some('t') if chars.peek() == Some(&'s') => {
                chars.next();
                let Some(v) = arg_iter.next() else {
                    return Value::Null;
                };
                let piece = to_s(v);
                if out.len().saturating_add(piece.len()) > MAX_STDLIB_STRING_BYTES {
                    return Value::Null;
                }
                out.push_str(&piece);
            }
            Some('s') | Some('p') | Some('w') => {
                let Some(v) = arg_iter.next() else {
                    return Value::Null;
                };
                let piece = to_s(v);
                if out.len().saturating_add(piece.len()) > MAX_STDLIB_STRING_BYTES {
                    return Value::Null;
                }
                out.push_str(&piece);
            }
            Some('n') => out.push('\n'),
            Some('~') => out.push('~'),
            _ => return Value::Null,
        }
        if out.len() > MAX_STDLIB_STRING_BYTES {
            return Value::Null;
        }
    }
    capped_string(out)
}

/// Format `sprintf_s(fmt, [args...])` using a two-argument array form.
pub(crate) fn func_sprintf(args: &[Value]) -> Value {
    if args.len() != 2 {
        return Value::Null;
    }
    let Value::String(fmt) = &args[0] else {
        return Value::Null;
    };
    let Value::Array(list) = &args[1] else {
        return Value::Null;
    };
    format_sprintf(fmt, list)
}

/// Format `sprintf(fmt, arg1, arg2, ...)` using variadic positional arguments.
pub(crate) fn func_sprintf_variadic(args: &[Value]) -> Value {
    if args.is_empty() {
        return Value::Null;
    }
    let Value::String(fmt) = &args[0] else {
        return Value::Null;
    };
    format_sprintf(fmt, &args[1..])
}
