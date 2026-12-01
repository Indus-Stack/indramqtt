//! Avro serialization and deserialization for rules (PV-07).

use serde_json::Value;

use crate::stdlib::{b64_of, b64_to_bytes};

use super::{decode_uvarint, decode_zigzag_i64, encode_uvarint, encode_zigzag_i64, SerdeError};

// ---------------------------------------------------------------------------
// Avro Encoding and Decoding
// ---------------------------------------------------------------------------

pub fn encode_avro_value(schema: &Value, val: &Value, out: &mut Vec<u8>) -> Result<(), SerdeError> {
    match schema {
        Value::String(s) => match s.as_str() {
            "null" => {
                if val.is_null() {
                    Ok(())
                } else {
                    Err(SerdeError::Encode("expected null".to_string()))
                }
            }
            "boolean" => {
                let b = val
                    .as_bool()
                    .ok_or_else(|| SerdeError::Encode("expected boolean".to_string()))?;
                out.push(if b { 1 } else { 0 });
                Ok(())
            }
            "int" => {
                let n = val
                    .as_i64()
                    .ok_or_else(|| SerdeError::Encode("expected integer".to_string()))?;
                encode_uvarint(encode_zigzag_i64(n), out);
                Ok(())
            }
            "long" => {
                let n = val
                    .as_i64()
                    .ok_or_else(|| SerdeError::Encode("expected long integer".to_string()))?;
                encode_uvarint(encode_zigzag_i64(n), out);
                Ok(())
            }
            "float" => {
                let f = val
                    .as_f64()
                    .ok_or_else(|| SerdeError::Encode("expected float".to_string()))?
                    as f32;
                out.extend_from_slice(&f.to_le_bytes());
                Ok(())
            }
            "double" => {
                let d = val
                    .as_f64()
                    .ok_or_else(|| SerdeError::Encode("expected double".to_string()))?;
                out.extend_from_slice(&d.to_le_bytes());
                Ok(())
            }
            "bytes" => {
                let b = match val {
                    Value::String(s) => b64_to_bytes(s).unwrap_or_else(|| s.as_bytes().to_vec()),
                    Value::Array(arr) => arr
                        .iter()
                        .filter_map(|x| x.as_u64().map(|n| n as u8))
                        .collect(),
                    _ => return Err(SerdeError::Encode("expected bytes".to_string())),
                };
                encode_uvarint(encode_zigzag_i64(b.len() as i64), out);
                out.extend_from_slice(&b);
                Ok(())
            }
            "string" => {
                let s = match val {
                    Value::String(s) => s.as_str(),
                    _ => return Err(SerdeError::Encode("expected string".to_string())),
                };
                let bytes = s.as_bytes();
                encode_uvarint(encode_zigzag_i64(bytes.len() as i64), out);
                out.extend_from_slice(bytes);
                Ok(())
            }
            other => Err(SerdeError::Encode(format!(
                "unsupported avro type: {other}"
            ))),
        },
        Value::Array(union_types) => {
            // Union: find matching schema index.
            for (idx, branch) in union_types.iter().enumerate() {
                let matched = match branch.as_str() {
                    Some("null") => val.is_null(),
                    Some("boolean") => val.is_boolean(),
                    Some("int") | Some("long") => val.is_i64() || val.is_u64(),
                    Some("float") | Some("double") => val.is_number(),
                    Some("string") => val.is_string(),
                    Some("bytes") => val.is_string() || val.is_array(),
                    _ => branch.is_object() && val.is_object(),
                };
                if matched {
                    encode_uvarint(encode_zigzag_i64(idx as i64), out);
                    return encode_avro_value(branch, val, out);
                }
            }
            Err(SerdeError::Encode(
                "value did not match any union branch".to_string(),
            ))
        }
        Value::Object(obj) => {
            let schema_type = obj.get("type").and_then(|t| t.as_str()).unwrap_or("");
            match schema_type {
                "record" => {
                    let map = val
                        .as_object()
                        .ok_or_else(|| SerdeError::Encode("expected record object".to_string()))?;
                    let fields = obj
                        .get("fields")
                        .and_then(|f| f.as_array())
                        .ok_or_else(|| SerdeError::Encode("avro missing fields".to_string()))?;
                    for f in fields {
                        let f_obj = f.as_object().ok_or_else(|| {
                            SerdeError::Encode("avro field not object".to_string())
                        })?;
                        let fname = f_obj
                            .get("name")
                            .and_then(|n| n.as_str())
                            .ok_or_else(|| SerdeError::Encode("field missing name".to_string()))?;
                        let ftype = f_obj
                            .get("type")
                            .ok_or_else(|| SerdeError::Encode("field missing type".to_string()))?;
                        let fval =
                            map.get(fname)
                                .or_else(|| f_obj.get("default"))
                                .ok_or_else(|| {
                                    SerdeError::Encode(format!("missing required field: {fname}"))
                                })?;
                        encode_avro_value(ftype, fval, out)?;
                    }
                    Ok(())
                }
                "array" => {
                    let arr = val
                        .as_array()
                        .ok_or_else(|| SerdeError::Encode("expected array".to_string()))?;
                    let item_type = obj
                        .get("items")
                        .ok_or_else(|| SerdeError::Encode("array missing items".to_string()))?;
                    if !arr.is_empty() {
                        encode_uvarint(encode_zigzag_i64(arr.len() as i64), out);
                        for item in arr {
                            encode_avro_value(item_type, item, out)?;
                        }
                    }
                    encode_uvarint(0, out); // end of array blocks
                    Ok(())
                }
                "map" => {
                    let map = val
                        .as_object()
                        .ok_or_else(|| SerdeError::Encode("expected map object".to_string()))?;
                    let val_type = obj
                        .get("values")
                        .ok_or_else(|| SerdeError::Encode("map missing values".to_string()))?;
                    if !map.is_empty() {
                        encode_uvarint(encode_zigzag_i64(map.len() as i64), out);
                        for (k, v) in map {
                            let k_bytes = k.as_bytes();
                            encode_uvarint(encode_zigzag_i64(k_bytes.len() as i64), out);
                            out.extend_from_slice(k_bytes);
                            encode_avro_value(val_type, v, out)?;
                        }
                    }
                    encode_uvarint(0, out); // end of map blocks
                    Ok(())
                }
                other => Err(SerdeError::Encode(format!(
                    "unsupported avro object type: {other}"
                ))),
            }
        }
        _ => Err(SerdeError::Encode("invalid avro schema".to_string())),
    }
}

pub fn decode_avro_value(schema: &Value, buf: &[u8]) -> Result<(Value, usize), SerdeError> {
    match schema {
        Value::String(s) => match s.as_str() {
            "null" => Ok((Value::Null, 0)),
            "boolean" => {
                if buf.is_empty() {
                    return Err(SerdeError::Decode("truncated avro boolean".to_string()));
                }
                Ok((Value::Bool(buf[0] != 0), 1))
            }
            "int" => {
                let (raw, used) = decode_uvarint(buf)?;
                let n = decode_zigzag_i64(raw);
                Ok((Value::from(n), used))
            }
            "long" => {
                let (raw, used) = decode_uvarint(buf)?;
                let n = decode_zigzag_i64(raw);
                Ok((Value::from(n), used))
            }
            "float" => {
                if buf.len() < 4 {
                    return Err(SerdeError::Decode("truncated avro float".to_string()));
                }
                let mut bytes = [0u8; 4];
                bytes.copy_from_slice(&buf[..4]);
                let f = f32::from_le_bytes(bytes);
                Ok((
                    serde_json::Number::from_f64(f as f64)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                    4,
                ))
            }
            "double" => {
                if buf.len() < 8 {
                    return Err(SerdeError::Decode("truncated avro double".to_string()));
                }
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&buf[..8]);
                let d = f64::from_le_bytes(bytes);
                Ok((
                    serde_json::Number::from_f64(d)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                    8,
                ))
            }
            "bytes" => {
                let (raw_len, mut used) = decode_uvarint(buf)?;
                let len = decode_zigzag_i64(raw_len) as usize;
                if buf.len() < used + len {
                    return Err(SerdeError::Decode("truncated avro bytes".to_string()));
                }
                let bytes = &buf[used..used + len];
                used += len;
                Ok((b64_of(bytes), used))
            }
            "string" => {
                let (raw_len, mut used) = decode_uvarint(buf)?;
                let len = decode_zigzag_i64(raw_len) as usize;
                if buf.len() < used + len {
                    return Err(SerdeError::Decode("truncated avro string".to_string()));
                }
                let s = std::str::from_utf8(&buf[used..used + len])
                    .map_err(|e| SerdeError::Decode(format!("avro invalid utf8: {e}")))?;
                used += len;
                Ok((Value::String(s.to_string()), used))
            }
            other => Err(SerdeError::Decode(format!(
                "unsupported avro primitive: {other}"
            ))),
        },
        Value::Array(union_types) => {
            let (raw_idx, mut used) = decode_uvarint(buf)?;
            let idx = decode_zigzag_i64(raw_idx) as usize;
            let branch = union_types
                .get(idx)
                .ok_or_else(|| SerdeError::Decode(format!("union index {idx} out of range")))?;
            let (val, branch_used) = decode_avro_value(branch, &buf[used..])?;
            used += branch_used;
            Ok((val, used))
        }
        Value::Object(obj) => {
            let schema_type = obj.get("type").and_then(|t| t.as_str()).unwrap_or("");
            match schema_type {
                "record" => {
                    let fields = obj
                        .get("fields")
                        .and_then(|f| f.as_array())
                        .ok_or_else(|| SerdeError::Decode("missing fields array".to_string()))?;
                    let mut record_map = serde_json::Map::new();
                    let mut cursor = 0;
                    for f in fields {
                        let f_obj = f.as_object().ok_or_else(|| {
                            SerdeError::Decode("field is not an object".to_string())
                        })?;
                        let fname = f_obj
                            .get("name")
                            .and_then(|n| n.as_str())
                            .ok_or_else(|| SerdeError::Decode("field missing name".to_string()))?;
                        let ftype = f_obj
                            .get("type")
                            .ok_or_else(|| SerdeError::Decode("field missing type".to_string()))?;
                        let (fval, used) = decode_avro_value(ftype, &buf[cursor..])?;
                        cursor += used;
                        record_map.insert(fname.to_string(), fval);
                    }
                    Ok((Value::Object(record_map), cursor))
                }
                "array" => {
                    let item_type = obj
                        .get("items")
                        .ok_or_else(|| SerdeError::Decode("array missing items".to_string()))?;
                    let mut items = Vec::new();
                    let mut cursor = 0;
                    loop {
                        let (raw_count, used) = decode_uvarint(&buf[cursor..])?;
                        cursor += used;
                        let count = decode_zigzag_i64(raw_count);
                        if count == 0 {
                            break;
                        }
                        let abs_count = if count < 0 {
                            // If count is negative, size in bytes follows.
                            let (_size, size_used) = decode_uvarint(&buf[cursor..])?;
                            cursor += size_used;
                            -count as usize
                        } else {
                            count as usize
                        };
                        for _ in 0..abs_count {
                            let (val, item_used) = decode_avro_value(item_type, &buf[cursor..])?;
                            cursor += item_used;
                            items.push(val);
                        }
                    }
                    Ok((Value::Array(items), cursor))
                }
                "map" => {
                    let val_type = obj
                        .get("values")
                        .ok_or_else(|| SerdeError::Decode("map missing values".to_string()))?;
                    let mut map = serde_json::Map::new();
                    let mut cursor = 0;
                    loop {
                        let (raw_count, used) = decode_uvarint(&buf[cursor..])?;
                        cursor += used;
                        let count = decode_zigzag_i64(raw_count);
                        if count == 0 {
                            break;
                        }
                        let abs_count = if count < 0 {
                            let (_size, size_used) = decode_uvarint(&buf[cursor..])?;
                            cursor += size_used;
                            -count as usize
                        } else {
                            count as usize
                        };
                        for _ in 0..abs_count {
                            let (k_val, k_used) = decode_avro_value(
                                &Value::String("string".to_string()),
                                &buf[cursor..],
                            )?;
                            cursor += k_used;
                            let key = k_val.as_str().unwrap_or("").to_string();
                            let (v_val, v_used) = decode_avro_value(val_type, &buf[cursor..])?;
                            cursor += v_used;
                            map.insert(key, v_val);
                        }
                    }
                    Ok((Value::Object(map), cursor))
                }
                other => Err(SerdeError::Decode(format!(
                    "unsupported avro object type: {other}"
                ))),
            }
        }
        _ => Err(SerdeError::Decode("invalid avro schema".to_string())),
    }
}
