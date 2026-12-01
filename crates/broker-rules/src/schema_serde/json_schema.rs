//! JSON Schema validation for rules (PV-07).

use serde_json::Value;

// ---------------------------------------------------------------------------
// JSON Schema Validation
// ---------------------------------------------------------------------------

pub fn percent_decode(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) =
                u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16)
            {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

pub fn resolve_json_ref<'a>(root: &'a Value, ref_str: &str) -> Option<&'a Value> {
    if let Some(fragment) = ref_str.strip_prefix('#') {
        let path = fragment.trim_start_matches('/');
        let mut cur = root;
        for part in path.split('/') {
            if part.is_empty() {
                continue;
            }
            let decoded = percent_decode(part);
            cur = match cur {
                Value::Object(obj) => obj.get(&decoded).or_else(|| obj.get(part))?,
                Value::Array(arr) => {
                    let idx: usize = part.parse().ok()?;
                    arr.get(idx)?
                }
                _ => return None,
            };
        }
        Some(cur)
    } else {
        None
    }
}

pub fn validate_json_schema(root: &Value, schema: &Value, val: &Value) -> Result<(), String> {
    let obj = match schema {
        Value::Object(o) => o,
        Value::Bool(true) => return Ok(()),
        Value::Bool(false) => return Err("schema is false".to_string()),
        _ => return Ok(()),
    };

    if let Some(Value::String(r)) = obj.get("$ref") {
        if let Some(target) = resolve_json_ref(root, r) {
            return validate_json_schema(root, target, val);
        } else {
            return Err(format!("cannot resolve $ref: {r}"));
        }
    }

    if let Some(type_val) = obj.get("type") {
        let matches_type = match type_val {
            Value::String(t) => check_json_type(t, val),
            Value::Array(types) => types
                .iter()
                .any(|t| t.as_str().map(|s| check_json_type(s, val)).unwrap_or(false)),
            _ => true,
        };
        if !matches_type {
            return Err(format!("value does not match type {:?}", type_val));
        }
    }

    if let Some(Value::Array(allowed)) = obj.get("enum") {
        if !allowed.iter().any(|item| item == val) {
            return Err("value does not match enum".to_string());
        }
    }

    if let Some(s) = val.as_str() {
        if let Some(max) = obj.get("maxLength").and_then(|m| m.as_u64()) {
            if s.chars().count() > max as usize {
                return Err(format!("string exceeds maxLength: {max}"));
            }
        }
        if let Some(min) = obj.get("minLength").and_then(|m| m.as_u64()) {
            if s.chars().count() < min as usize {
                return Err(format!("string below minLength: {min}"));
            }
        }
    }

    if let Some(n) = val.as_f64() {
        if let Some(min) = obj.get("minimum").and_then(|m| m.as_f64()) {
            let is_exclusive = obj
                .get("exclusiveMinimum")
                .and_then(|e| e.as_bool())
                .unwrap_or(false);
            if is_exclusive {
                if n <= min {
                    return Err(format!("value below exclusiveMinimum: {min}"));
                }
            } else if n < min {
                return Err(format!("value below minimum: {min}"));
            }
        }
        if let Some(ex_min) = obj.get("exclusiveMinimum").and_then(|m| m.as_f64()) {
            if n <= ex_min {
                return Err(format!("value below exclusiveMinimum: {ex_min}"));
            }
        }
        if let Some(max) = obj.get("maximum").and_then(|m| m.as_f64()) {
            let is_exclusive = obj
                .get("exclusiveMaximum")
                .and_then(|e| e.as_bool())
                .unwrap_or(false);
            if is_exclusive {
                if n >= max {
                    return Err(format!("value exceeds exclusiveMaximum: {max}"));
                }
            } else if n > max {
                return Err(format!("value exceeds maximum: {max}"));
            }
        }
    }

    if let Some(val_obj) = val.as_object() {
        if let Some(Value::Array(reqs)) = obj.get("required") {
            for r in reqs {
                if let Some(k) = r.as_str() {
                    if !val_obj.contains_key(k) {
                        return Err(format!("missing required property: {k}"));
                    }
                }
            }
        }
        if let Some(Value::Object(props)) = obj.get("properties") {
            for (prop_name, prop_schema) in props {
                if let Some(prop_val) = val_obj.get(prop_name) {
                    validate_json_schema(root, prop_schema, prop_val)?;
                }
            }
        }
    }

    if let Some(arr) = val.as_array() {
        if let Some(Value::Array(prefix_items)) = obj.get("prefixItems") {
            for (i, prefix_schema) in prefix_items.iter().enumerate() {
                if let Some(item_val) = arr.get(i) {
                    validate_json_schema(root, prefix_schema, item_val)?;
                }
            }
        }
        if let Some(items_schema) = obj.get("items") {
            for item in arr {
                validate_json_schema(root, items_schema, item)?;
            }
        }
    }

    Ok(())
}

pub fn check_json_type(expected: &str, val: &Value) -> bool {
    match expected {
        "string" => val.is_string(),
        "number" => val.is_number(),
        "integer" => val.is_i64() || val.is_u64(),
        "boolean" => val.is_boolean(),
        "array" => val.is_array(),
        "object" => val.is_object(),
        "null" => val.is_null(),
        _ => true,
    }
}
