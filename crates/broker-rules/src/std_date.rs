//! Date, time, and timezone built-in functions for the rule standard library.

use chrono::{Datelike as _, Timelike as _};
use serde_json::Value;

use crate::stdlib::{as_i64, now_parts, parse_unit, unit_from_secs, MAX_STDLIB_STRING_BYTES};

/// Extra capacity for expanded date tokens in `format_tokens`.
/// Reason: date tokens expand by a few digits, and the caller clamps capacity to `MAX_STDLIB_STRING_BYTES`.
const TOKEN_CAPACITY_MARGIN_BYTES: usize = 16;

/// POSIX two-digit year pivot (`%y`): 00..=68 map to 2000..=2068, 69..=99 map to 1969..=1999.
const POSIX_TWO_DIGIT_YEAR_PIVOT: u32 = 68;

/// Parse `z`, `Z`, `UTC`, `local`, `+/-HH:MM`, or `+/-HH:MM:SS` offsets to seconds.
/// Refuse named zones and return `None` (fail closed).
pub(crate) fn timezone_offset_secs(s: &str) -> Option<i64> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("z") || t.eq_ignore_ascii_case("utc") || t == "+00:00" || t == "00:00"
    {
        return Some(0);
    }
    if t.eq_ignore_ascii_case("local") {
        return Some(i64::from(chrono::Local::now().offset().local_minus_utc()));
    }
    let (sign, rest) = match t.strip_prefix('+') {
        Some(r) => (1i64, r),
        None => (-1i64, t.strip_prefix('-')?),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return None;
    }
    if parts
        .iter()
        .any(|p| p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    let h = parts[0].parse::<i64>().ok()?;
    let m = parts[1].parse::<i64>().ok()?;
    let secs = if parts.len() == 3 {
        parts[2].parse::<i64>().ok()?
    } else {
        0
    };
    if h <= 23 && m <= 59 && secs <= 59 {
        Some(sign * (h * 3600 + m * 60 + secs))
    } else {
        None
    }
}

/// Convert a timezone offset argument into signed seconds.
pub(crate) fn func_timezone_to_offset(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    match &args[0] {
        Value::Null => Value::from(0),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::from(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).map(Value::from).unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        }
        Value::String(tz) => match timezone_offset_secs(tz) {
            Some(off) => Value::from(off),
            None => Value::Null,
        },
        _ => Value::Null,
    }
}

/// Return true when `zone` requires the unsupported named-zone database.
pub(crate) fn is_named_zone(zone: &str) -> bool {
    timezone_offset_secs(zone).is_none()
}

/// Format `dt` using legacy `yyyy`/`MM`/`dd`/`HH`/`mm`/`ss`/`S` tokens.
pub(crate) fn format_tokens(fmt: &str, dt: &chrono::DateTime<chrono::Utc>) -> Option<String> {
    let cap = fmt
        .len()
        .saturating_add(TOKEN_CAPACITY_MARGIN_BYTES)
        .min(MAX_STDLIB_STRING_BYTES);
    let mut out = String::with_capacity(cap);
    let mut chars = fmt.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            for q in chars.by_ref() {
                if q == '\'' {
                    break;
                }
                if out.len().saturating_add(q.len_utf8()) > MAX_STDLIB_STRING_BYTES {
                    return None;
                }
                out.push(q);
            }
            continue;
        }
        let mut run = 1usize;
        while chars.peek() == Some(&c) {
            chars.next();
            run += 1;
        }
        let ok = match c {
            'y' => {
                let s = if run >= 4 {
                    format!("{:04}", dt.year())
                } else {
                    format!("{:02}", dt.year().rem_euclid(100))
                };
                push_bounded(&mut out, &s)
            }
            'M' => {
                let s = if run >= 3 {
                    dt.format("%b").to_string()
                } else {
                    format!("{:02}", dt.month())
                };
                push_bounded(&mut out, &s)
            }
            'd' => push_bounded(&mut out, &format!("{:02}", dt.day())),
            'H' => push_bounded(&mut out, &format!("{:02}", dt.hour())),
            'm' => push_bounded(&mut out, &format!("{:02}", dt.minute())),
            's' => push_bounded(&mut out, &format!("{:02}", dt.second())),
            'S' => {
                let ms = dt.timestamp_subsec_millis();
                let s = if run >= 3 {
                    format!("{ms:03}")
                } else {
                    format!("{ms}")
                };
                push_bounded(&mut out, &s)
            }
            _ => {
                let added = run.saturating_mul(c.len_utf8());
                if out.len().saturating_add(added) > MAX_STDLIB_STRING_BYTES {
                    false
                } else {
                    for _ in 0..run {
                        out.push(c);
                    }
                    true
                }
            }
        };
        if !ok {
            return None;
        }
    }
    Some(out)
}

fn push_bounded(out: &mut String, text: &str) -> bool {
    if out.len().saturating_add(text.len()) > MAX_STDLIB_STRING_BYTES {
        return false;
    }
    out.push_str(text);
    true
}

fn format_offset_hhmm(offset_secs: i64, colon: bool) -> String {
    let sign = if offset_secs >= 0 { '+' } else { '-' };
    let abs = offset_secs.unsigned_abs();
    let hh = abs / 3600;
    let mm = (abs % 3600) / 60;
    if colon {
        format!("{sign}{hh:02}:{mm:02}")
    } else {
        format!("{sign}{hh:02}{mm:02}")
    }
}

fn format_strftime(
    fmt: &str,
    dt: &chrono::DateTime<chrono::Utc>,
    offset_secs: i64,
) -> Option<String> {
    let mut out = String::with_capacity(fmt.len().min(MAX_STDLIB_STRING_BYTES));
    let mut chars = fmt.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' {
            if out.len().saturating_add(c.len_utf8()) > MAX_STDLIB_STRING_BYTES {
                return None;
            }
            out.push(c);
            continue;
        }
        let Some(spec) = chars.next() else {
            if !push_bounded(&mut out, "%") {
                return None;
            }
            break;
        };
        let piece = match spec {
            '%' => "%".to_string(),
            'Y' => format!("{:04}", dt.year()),
            'y' => format!("{:02}", dt.year().rem_euclid(100)),
            'm' => format!("{:02}", dt.month()),
            'd' => format!("{:02}", dt.day()),
            'H' => format!("{:02}", dt.hour()),
            'M' => format!("{:02}", dt.minute()),
            'S' => format!("{:02}", dt.second()),
            '3' | '6' | '9' if chars.peek() == Some(&'N') => {
                chars.next();
                match spec {
                    '3' => format!("{:03}", dt.timestamp_subsec_millis()),
                    '6' => format!("{:06}", dt.timestamp_subsec_micros()),
                    _ => format!("{:09}", dt.timestamp_subsec_nanos()),
                }
            }
            'z' => format_offset_hhmm(offset_secs, false),
            ':' if chars.peek() == Some(&'z') => {
                chars.next();
                format_offset_hhmm(offset_secs, true)
            }
            other => {
                let mut tmp = String::new();
                let pattern = format!("%{other}");
                if std::fmt::write(&mut tmp, format_args!("{}", dt.format(&pattern))).is_err() {
                    return None;
                }
                tmp
            }
        };
        if !push_bounded(&mut out, &piece) {
            return None;
        }
    }
    Some(out)
}

fn take_exact_digits(s: &str, n: usize) -> Option<(u32, &str)> {
    if s.len() < n || !s.as_bytes()[..n].iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let val = s[..n].parse::<u32>().ok()?;
    Some((val, &s[n..]))
}

fn take_one_or_two_digits(s: &str) -> Option<(u32, &str)> {
    let b = s.as_bytes();
    if b.len() >= 2 && b[0].is_ascii_digit() && b[1].is_ascii_digit() {
        let val = s[..2].parse::<u32>().ok()?;
        Some((val, &s[2..]))
    } else if !b.is_empty() && b[0].is_ascii_digit() {
        let val = s[..1].parse::<u32>().ok()?;
        Some((val, &s[1..]))
    } else {
        None
    }
}

fn take_tz_offset(s: &str, colon: bool) -> Option<(i64, &str)> {
    if s.starts_with('Z') || s.starts_with('z') {
        return Some((0, &s[1..]));
    }
    let (sign, rest) = if let Some(r) = s.strip_prefix('+') {
        (1i64, r)
    } else {
        (-1i64, s.strip_prefix('-')?)
    };
    let (hh, rest) = take_exact_digits(rest, 2)?;
    let rest = if colon { rest.strip_prefix(':')? } else { rest };
    let (mm, rest) = take_exact_digits(rest, 2)?;
    let (ss, rest) = if colon && rest.starts_with(':') {
        let (sec, tail) = take_exact_digits(&rest[1..], 2)?;
        (sec, tail)
    } else {
        (0, rest)
    };
    if hh <= 23 && mm <= 59 && ss <= 59 {
        Some((
            sign * (i64::from(hh) * 3600 + i64::from(mm) * 60 + i64::from(ss)),
            rest,
        ))
    } else {
        None
    }
}

fn parse_strftime(fmt: &str, input: &str) -> Option<(chrono::DateTime<chrono::Utc>, Option<i64>)> {
    let mut year: Option<i32> = None;
    let mut month: Option<u32> = None;
    let mut day: Option<u32> = None;
    let mut hour: u32 = 0;
    let mut minute: u32 = 0;
    let mut second: u32 = 0;
    let mut nanos: u32 = 0;
    let mut embedded_tz: Option<i64> = None;

    let mut rest = input;
    let mut fmt_chars = fmt.chars().peekable();
    while let Some(fc) = fmt_chars.next() {
        if fc != '%' {
            rest = rest.strip_prefix(fc)?;
            continue;
        }
        let spec = fmt_chars.next()?;
        match spec {
            '%' => {
                rest = rest.strip_prefix('%')?;
            }
            'Y' => {
                let (y, next) = take_exact_digits(rest, 4)?;
                year = Some(y as i32);
                rest = next;
            }
            'y' => {
                let (y, next) = take_exact_digits(rest, 2)?;
                let full_year = if y <= POSIX_TWO_DIGIT_YEAR_PIVOT {
                    2000 + y
                } else {
                    1900 + y
                };
                year = Some(full_year as i32);
                rest = next;
            }
            'm' => {
                let (m, next) = take_one_or_two_digits(rest)?;
                if !(1..=12).contains(&m) {
                    return None;
                }
                month = Some(m);
                rest = next;
            }
            'd' => {
                let (d, next) = take_one_or_two_digits(rest)?;
                if !(1..=31).contains(&d) {
                    return None;
                }
                day = Some(d);
                rest = next;
            }
            'H' => {
                let (h, next) = take_one_or_two_digits(rest)?;
                if h > 23 {
                    return None;
                }
                hour = h;
                rest = next;
            }
            'M' => {
                let (m, next) = take_one_or_two_digits(rest)?;
                if m > 59 {
                    return None;
                }
                minute = m;
                rest = next;
            }
            'S' => {
                let (s, next) = take_one_or_two_digits(rest)?;
                if s > 59 {
                    return None;
                }
                second = s;
                rest = next;
            }
            '3' | '6' | '9' if fmt_chars.peek() == Some(&'N') => {
                fmt_chars.next();
                match spec {
                    '3' => {
                        let (ms, next) = take_exact_digits(rest, 3)?;
                        nanos = ms * 1_000_000;
                        rest = next;
                    }
                    '6' => {
                        let (us, next) = take_exact_digits(rest, 6)?;
                        nanos = us * 1_000;
                        rest = next;
                    }
                    _ => {
                        let (ns, next) = take_exact_digits(rest, 9)?;
                        nanos = ns;
                        rest = next;
                    }
                }
            }
            'z' => {
                let (off, next) = take_tz_offset(rest, false)?;
                embedded_tz = Some(off);
                rest = next;
            }
            ':' if fmt_chars.peek() == Some(&'z') => {
                fmt_chars.next();
                let (off, next) = take_tz_offset(rest, true)?;
                embedded_tz = Some(off);
                rest = next;
            }
            _ => return None,
        }
    }
    if !rest.is_empty() {
        return None;
    }
    let (Some(y), Some(mo), Some(d)) = (year, month, day) else {
        return None;
    };
    let naive =
        chrono::NaiveDate::from_ymd_opt(y, mo, d)?.and_hms_nano_opt(hour, minute, second, nanos)?;
    Some((
        chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(naive, chrono::Utc),
        embedded_tz,
    ))
}

/// Parse `input` using strftime mode when `fmt` contains `%`, or legacy numeric mode otherwise.
pub(crate) fn parse_formatted(
    fmt: &str,
    input: &str,
) -> Option<(chrono::DateTime<chrono::Utc>, Option<i64>)> {
    if fmt.contains('%') {
        return parse_strftime(fmt, input);
    }
    let digits: Vec<u32> = input
        .split(|c: char| !c.is_ascii_digit())
        .filter(|p| !p.is_empty())
        .filter_map(|p| p.parse::<u32>().ok())
        .collect();
    if digits.len() < 3 {
        return None;
    }
    let has_time = fmt.contains('H') || fmt.contains('m') || fmt.contains('s');
    let (y, mo, d) = (digits[0] as i32, digits[1], digits[2]);
    let (h, mi, s) = if has_time && digits.len() >= 6 {
        (digits[3], digits[4], digits[5])
    } else {
        (0, 0, 0)
    };
    let naive = chrono::NaiveDate::from_ymd_opt(y, mo, d)?.and_hms_opt(h, mi, s)?;
    Some((
        chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(naive, chrono::Utc),
        None,
    ))
}

/// Format an epoch timestamp using 2-arg strftime or 3/4-arg unit + offset + format.
pub(crate) fn func_format_date(args: &[Value]) -> Value {
    if args.len() == 2 {
        let (Some(secs), Some(fmt)) = (
            args[0].as_i64().or_else(|| {
                args[0]
                    .as_f64()
                    .filter(|f| f.is_finite())
                    .map(|f| f.trunc() as i64)
            }),
            args[1].as_str(),
        ) else {
            return Value::Null;
        };
        let Some(dt) = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0) else {
            return Value::Null;
        };
        struct BoundedString {
            buf: String,
            limit: usize,
        }
        impl std::fmt::Write for BoundedString {
            fn write_str(&mut self, s: &str) -> std::fmt::Result {
                if self.buf.len().saturating_add(s.len()) > self.limit {
                    return Err(std::fmt::Error);
                }
                self.buf.push_str(s);
                Ok(())
            }
        }
        let mut out = BoundedString {
            buf: String::new(),
            limit: MAX_STDLIB_STRING_BYTES,
        };
        if std::fmt::write(&mut out, format_args!("{}", dt.format(fmt))).is_err() {
            return Value::Null;
        }
        return Value::String(out.buf);
    }
    if args.len() != 3 && args.len() != 4 {
        return Value::Null;
    }
    let (Some(unit_s), Some(fmt)) = (
        args[0].as_str().map(str::to_string),
        args[2].as_str().map(str::to_string),
    ) else {
        return Value::Null;
    };
    let offset = match &args[1] {
        Value::String(s) => match timezone_offset_secs(s) {
            Some(off) => off,
            None => return Value::Null,
        },
        other => match as_i64(other) {
            Some(off) => off,
            None => return Value::Null,
        },
    };
    let Some(unit) = parse_unit(&unit_s) else {
        return Value::Null;
    };
    let epoch_val = if args.len() == 4 {
        let Some(e) = as_i64(&args[3]) else {
            return Value::Null;
        };
        e
    } else {
        let (secs, subsec) = now_parts();
        unit_from_secs(secs, subsec, unit).unwrap_or(0)
    };
    let base_nanos: i128 = match unit {
        "second" => (epoch_val as i128) * 1_000_000_000,
        "millisecond" => (epoch_val as i128) * 1_000_000,
        "microsecond" => (epoch_val as i128) * 1_000,
        "nanosecond" => epoch_val as i128,
        _ => return Value::Null,
    };
    let nanos = base_nanos + (offset as i128) * 1_000_000_000;
    let (secs, subsec) = (
        i64::try_from(nanos.div_euclid(1_000_000_000)).unwrap_or(0),
        nanos.rem_euclid(1_000_000_000) as u32,
    );
    let Some(dt) = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, subsec) else {
        return Value::Null;
    };
    if fmt.contains('%') {
        match format_strftime(&fmt, &dt, offset) {
            Some(s) => Value::String(s),
            None => Value::Null,
        }
    } else {
        match format_tokens(&fmt, &dt) {
            Some(s) => Value::String(s),
            None => Value::Null,
        }
    }
}

/// Parse a formatted date string into a Unix timestamp in the requested unit.
pub(crate) fn func_date_to_unix_ts(args: &[Value]) -> Value {
    if args.len() != 3 && args.len() != 4 {
        return Value::Null;
    }
    let Some(unit_s) = args[0].as_str().map(str::to_string) else {
        return Value::Null;
    };
    let Some(unit) = parse_unit(&unit_s) else {
        return Value::Null;
    };
    let (fmt, input, offset_secs) = if args.len() == 3 {
        let (Some(f), Some(i)) = (
            args[1].as_str().map(str::to_string),
            args[2].as_str().map(str::to_string),
        ) else {
            return Value::Null;
        };
        (f, i, 0i64)
    } else {
        let (Some(f), Some(i)) = (
            args[2].as_str().map(str::to_string),
            args[3].as_str().map(str::to_string),
        ) else {
            return Value::Null;
        };
        let off = match &args[1] {
            Value::String(s) => match timezone_offset_secs(s) {
                Some(off) => off,
                None => return Value::Null,
            },
            other => match as_i64(other) {
                Some(off) => off,
                None => return Value::Null,
            },
        };
        (f, i, off)
    };
    let Some((dt, embedded_tz)) = parse_formatted(&fmt, &input) else {
        return Value::Null;
    };
    let effective_offset = embedded_tz.unwrap_or(offset_secs);
    let base = dt.timestamp();
    let base_nanos = (base as i128) * 1_000_000_000 + i128::from(dt.timestamp_subsec_nanos());
    let nanos = base_nanos - (effective_offset as i128) * 1_000_000_000;
    let value = match unit {
        "second" => nanos.div_euclid(1_000_000_000),
        "millisecond" => nanos.div_euclid(1_000_000),
        "microsecond" => nanos.div_euclid(1_000),
        "nanosecond" => nanos,
        _ => return Value::Null,
    };
    match i64::try_from(value) {
        Ok(v) => Value::from(v),
        Err(_) => Value::Null,
    }
}
