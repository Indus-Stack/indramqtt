//! Map and collection built-in functions for the rule standard library.

use serde_json::Value;

use crate::stdlib::{
    capped_array, capped_string, func_map, object_arg, redis_float_str, split_path,
    MAX_STDLIB_ARRAY_ELEMS,
};

/// Return the first non-null argument, or unwrap a single array argument.
pub(crate) fn func_coalesce(args: &[Value]) -> Value {
    if args.is_empty() {
        return Value::Null;
    }
    if args.len() == 1 {
        if let Value::Array(items) = &args[0] {
            return items
                .iter()
                .find(|v| !v.is_null())
                .cloned()
                .unwrap_or(Value::Null);
        }
    }
    args.iter()
        .find(|v| !v.is_null())
        .cloned()
        .unwrap_or(Value::Null)
}

/// Return the first non-null, non-empty-string argument, or unwrap a single array.
pub(crate) fn func_coalesce_ne(args: &[Value]) -> Value {
    if args.is_empty() {
        return Value::Null;
    }
    let items: &[Value] = if args.len() == 1 {
        if let Value::Array(arr) = &args[0] {
            arr.as_slice()
        } else {
            args
        }
    } else {
        args
    };
    for v in items {
        match v {
            Value::Null => continue,
            Value::String(s) if s.is_empty() => continue,
            other => return other.clone(),
        }
    }
    Value::Null
}

/// Return true for `null`, `""`, `[]`, `{}`, and trimmed JSON object string `"{}"`.
pub(crate) fn func_is_empty(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    let empty = match &args[0] {
        Value::Null => true,
        Value::String(s) => {
            if s.is_empty() {
                true
            } else {
                matches!(
                    serde_json::from_str::<Value>(s.trim()),
                    Ok(Value::Object(m)) if m.is_empty()
                )
            }
        }
        Value::Array(a) => a.is_empty(),
        Value::Object(m) => m.is_empty(),
        _ => false,
    };
    Value::Bool(empty)
}

/// Format a JSON value for SQL VALUES lists, quoting nested arrays and objects as JSON.
pub(crate) fn quote_sql_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        Value::Array(_) | Value::Object(_) => format!(
            "'{}'",
            serde_json::to_string(v)
                .unwrap_or_default()
                .replace('\'', "''")
        ),
    }
}

/// Join array elements into a SQL VALUES string using [`quote_sql_value`].
pub(crate) fn func_join_to_sql_values_string(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    let Value::Array(items) = &args[0] else {
        return Value::Null;
    };
    if items.len() > MAX_STDLIB_ARRAY_ELEMS {
        return Value::Null;
    }
    capped_string(
        items
            .iter()
            .map(quote_sql_value)
            .collect::<Vec<_>>()
            .join(", "),
    )
}

/// Count keys in a JSON object, JSON object string, or key-value pair array.
pub(crate) fn func_map_size(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    match func_map(args) {
        Value::Object(obj) => Value::from(obj.len() as i64),
        _ => Value::Null,
    }
}

/// Convert a map into Redis `HSET` arguments, returning the marker-only list for non-maps.
pub(crate) fn func_map_to_redis_hset_args(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    let marker_only = || Value::Array(vec![Value::String("map_to_redis_hset_args".to_string())]);
    let map = match &args[0] {
        Value::Object(m) => m.clone(),
        Value::String(s) => match serde_json::from_str::<Value>(s) {
            Ok(Value::Object(m)) => m,
            _ => return marker_only(),
        },
        _ => return marker_only(),
    };
    let mut out = vec![Value::String("map_to_redis_hset_args".to_string())];
    for (k, v) in map {
        if k.is_empty() {
            continue;
        }
        let field = match v {
            Value::String(s) => Value::String(s),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Value::String(i.to_string())
                } else if let Some(u) = n.as_u64() {
                    Value::String(u.to_string())
                } else if let Some(f) = n.as_f64() {
                    Value::String(redis_float_str(f))
                } else {
                    Value::String(n.to_string())
                }
            }
            Value::Bool(b) => Value::String(b.to_string()),
            Value::Null => continue,
            _ => Value::String(serde_json::to_string(&v).unwrap_or_default()),
        };
        out.push(Value::String(k));
        out.push(field);
        if out.len() > MAX_STDLIB_ARRAY_ELEMS {
            return Value::Null;
        }
    }
    capped_array(out)
}

/// Traverse a dotted path, decoding intermediate JSON object strings when more segments follow.
pub(crate) fn get_path(obj: &serde_json::Map<String, Value>, path: &str) -> Value {
    if path.is_empty() {
        return obj.get("").cloned().unwrap_or(Value::Null);
    }
    let mut cur = Value::Object(obj.clone());
    for part in split_path(path) {
        cur = match cur {
            Value::Object(m) => match m.get(&part) {
                Some(v) => v.clone(),
                None => return Value::Null,
            },
            Value::String(s) => match serde_json::from_str::<Value>(&s) {
                Ok(Value::Object(m)) => match m.get(&part) {
                    Some(v) => v.clone(),
                    None => return Value::Null,
                },
                _ => return Value::Null,
            },
            _ => return Value::Null,
        };
    }
    cur
}

/// Insert `val` at a dotted path, decoding intermediate JSON object strings in place.
pub(crate) fn put_path(obj: &mut serde_json::Map<String, Value>, path: &str, val: Value) {
    if path.is_empty() {
        obj.insert(String::new(), val);
        return;
    }
    let parts = split_path(path);
    if parts.is_empty() {
        return;
    }
    let mut cur: &mut serde_json::Map<String, Value> = obj;
    for part in &parts[..parts.len() - 1] {
        let replacement = match cur.get(part) {
            Some(Value::Object(_)) => None,
            Some(Value::String(s)) => match serde_json::from_str::<Value>(s) {
                Ok(Value::Object(m)) => Some(Value::Object(m)),
                _ => Some(Value::Object(serde_json::Map::new())),
            },
            _ => Some(Value::Object(serde_json::Map::new())),
        };
        if let Some(new_obj) = replacement {
            cur.insert(part.clone(), new_obj);
        }
        match cur.get_mut(part).and_then(|v| v.as_object_mut()) {
            Some(next) => cur = next,
            None => return,
        }
    }
    cur.insert(parts[parts.len() - 1].clone(), val);
}

/// Insert a key-value pair into a map, or build a new map if the target is not a map.
pub(crate) fn func_map_put(args: &[Value]) -> Value {
    if args.len() != 3 {
        return Value::Null;
    }
    let Some(key) = args[0].as_str().map(str::to_string) else {
        return Value::Null;
    };
    let mut obj = object_arg(&args[2]).unwrap_or_default();
    if obj.len() >= MAX_STDLIB_ARRAY_ELEMS {
        return Value::Null;
    }
    put_path(&mut obj, &key, args[1].clone());
    if obj.len() > MAX_STDLIB_ARRAY_ELEMS {
        return Value::Null;
    }
    Value::Object(obj)
}
