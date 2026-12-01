//! Sparkplug B serialization and deserialization for rules (PV-07).

use serde_json::Value;

use crate::stdlib::{b64_of, b64_to_bytes};

use super::{decode_uvarint, encode_uvarint, SerdeError};

// ---------------------------------------------------------------------------
// Sparkplug B Codec
// ---------------------------------------------------------------------------

pub fn sparkplug_b_encode(data: &Value, message_name: Option<&str>) -> Result<Vec<u8>, SerdeError> {
    if let Some(name) = message_name {
        if name != "Payload" {
            return Err(SerdeError::Encode(format!("unknown message {name}")));
        }
    }
    let obj = data.as_object().ok_or_else(|| {
        SerdeError::TypeError("expected object for sparkplug payload".to_string())
    })?;

    let mut out = Vec::new();

    // Field 1: timestamp (uint64)
    if let Some(ts_val) = obj.get("timestamp") {
        if let Some(num) = ts_val.as_number() {
            if let Some(u) = num.as_u64() {
                encode_uvarint(1 << 3, &mut out);
                encode_uvarint(u, &mut out);
            } else if let Some(i) = num.as_i64() {
                if i >= 0 {
                    encode_uvarint(1 << 3, &mut out);
                    encode_uvarint(i as u64, &mut out);
                } else {
                    return Err(SerdeError::TypeError("negative timestamp".to_string()));
                }
            } else {
                return Err(SerdeError::TypeError(
                    "timestamp must be uint64 integer".to_string(),
                ));
            }
        } else {
            return Err(SerdeError::TypeError(
                "timestamp must be uint64 integer".to_string(),
            ));
        }
    }

    // Field 2: metrics (repeated Metric)
    if let Some(Value::Array(metrics)) = obj.get("metrics") {
        for m in metrics {
            let m_bytes = encode_sparkplug_metric(m)?;
            encode_uvarint((2 << 3) | 2, &mut out);
            encode_uvarint(m_bytes.len() as u64, &mut out);
            out.extend_from_slice(&m_bytes);
        }
    }

    // Field 3: seq (uint64)
    if let Some(seq_val) = obj.get("seq") {
        if let Some(num) = seq_val.as_number() {
            if let Some(u) = num.as_u64() {
                encode_uvarint(3 << 3, &mut out);
                encode_uvarint(u, &mut out);
            } else if let Some(i) = num.as_i64() {
                if i >= 0 {
                    encode_uvarint(3 << 3, &mut out);
                    encode_uvarint(i as u64, &mut out);
                } else {
                    return Err(SerdeError::TypeError("negative seq".to_string()));
                }
            } else {
                return Err(SerdeError::TypeError(
                    "seq must be uint64 integer".to_string(),
                ));
            }
        } else {
            return Err(SerdeError::TypeError(
                "seq must be uint64 integer".to_string(),
            ));
        }
    }

    // Field 4: uuid (string)
    if let Some(Value::String(uuid)) = obj.get("uuid") {
        encode_uvarint((4 << 3) | 2, &mut out);
        encode_uvarint(uuid.len() as u64, &mut out);
        out.extend_from_slice(uuid.as_bytes());
    }

    // Field 5: body (bytes)
    if let Some(body_val) = obj.get("body") {
        let b = match body_val {
            Value::String(s) => b64_to_bytes(s).unwrap_or_else(|| s.as_bytes().to_vec()),
            _ => Vec::new(),
        };
        encode_uvarint((5 << 3) | 2, &mut out);
        encode_uvarint(b.len() as u64, &mut out);
        out.extend_from_slice(&b);
    }

    Ok(out)
}

fn encode_sparkplug_metric(val: &Value) -> Result<Vec<u8>, SerdeError> {
    let m = val
        .as_object()
        .ok_or_else(|| SerdeError::TypeError("metric must be object".to_string()))?;
    let mut out = Vec::new();

    // 1: name (string)
    if let Some(Value::String(name)) = m.get("name") {
        encode_uvarint((1 << 3) | 2, &mut out);
        encode_uvarint(name.len() as u64, &mut out);
        out.extend_from_slice(name.as_bytes());
    }

    // 2: alias (uint64)
    if let Some(alias_val) = m.get("alias") {
        let u = alias_val
            .as_u64()
            .ok_or_else(|| SerdeError::TypeError("alias must be uint64".to_string()))?;
        encode_uvarint(2 << 3, &mut out);
        encode_uvarint(u, &mut out);
    }

    // 3: timestamp (uint64)
    if let Some(ts_val) = m.get("timestamp") {
        let u = ts_val
            .as_u64()
            .ok_or_else(|| SerdeError::TypeError("timestamp must be uint64".to_string()))?;
        encode_uvarint(3 << 3, &mut out);
        encode_uvarint(u, &mut out);
    }

    // 4: datatype (uint32)
    if let Some(dt_val) = m.get("datatype") {
        let u = dt_val
            .as_u64()
            .ok_or_else(|| SerdeError::TypeError("datatype must be uint32".to_string()))?;
        encode_uvarint(4 << 3, &mut out);
        encode_uvarint(u, &mut out);
    }

    // 5: is_historical (bool)
    if let Some(Value::Bool(b)) = m.get("is_historical") {
        encode_uvarint(5 << 3, &mut out);
        encode_uvarint(if *b { 1 } else { 0 }, &mut out);
    }

    // 6: is_transient (bool)
    if let Some(Value::Bool(b)) = m.get("is_transient") {
        encode_uvarint(6 << 3, &mut out);
        encode_uvarint(if *b { 1 } else { 0 }, &mut out);
    }

    // 7: is_null (bool)
    if let Some(Value::Bool(b)) = m.get("is_null") {
        encode_uvarint(7 << 3, &mut out);
        encode_uvarint(if *b { 1 } else { 0 }, &mut out);
    }

    // Value oneof:
    // 10: int_value (uint32)
    if let Some(v) = m.get("int_value") {
        let n = v
            .as_u64()
            .ok_or_else(|| SerdeError::TypeError("int_value must be uint32".to_string()))?;
        encode_uvarint(10 << 3, &mut out);
        encode_uvarint(n, &mut out);
    }

    // 11: long_value (uint64)
    if let Some(v) = m.get("long_value") {
        let n = v
            .as_u64()
            .ok_or_else(|| SerdeError::TypeError("long_value must be uint64".to_string()))?;
        encode_uvarint(11 << 3, &mut out);
        encode_uvarint(n, &mut out);
    }

    // 12: float_value (float)
    if let Some(v) = m.get("float_value") {
        let f = v
            .as_f64()
            .ok_or_else(|| SerdeError::TypeError("float_value must be float".to_string()))?
            as f32;
        encode_uvarint((12 << 3) | 5, &mut out);
        out.extend_from_slice(&f.to_le_bytes());
    }

    // 13: double_value (double)
    if let Some(v) = m.get("double_value") {
        let d = v
            .as_f64()
            .ok_or_else(|| SerdeError::TypeError("double_value must be double".to_string()))?;
        encode_uvarint((13 << 3) | 1, &mut out);
        out.extend_from_slice(&d.to_le_bytes());
    }

    // 14: boolean_value (bool)
    if let Some(Value::Bool(b)) = m.get("boolean_value") {
        encode_uvarint(14 << 3, &mut out);
        encode_uvarint(if *b { 1 } else { 0 }, &mut out);
    }

    // 15: string_value (string)
    if let Some(Value::String(s)) = m.get("string_value") {
        encode_uvarint((15 << 3) | 2, &mut out);
        encode_uvarint(s.len() as u64, &mut out);
        out.extend_from_slice(s.as_bytes());
    }

    // 16: bytes_value (bytes) - converts base64 string to raw bytes!
    if let Some(v) = m.get("bytes_value") {
        let bytes = match v {
            Value::String(s) => b64_to_bytes(s).unwrap_or_else(|| s.as_bytes().to_vec()),
            Value::Array(arr) => arr
                .iter()
                .filter_map(|x| x.as_u64().map(|n| n as u8))
                .collect(),
            _ => {
                return Err(SerdeError::TypeError(
                    "bytes_value must be string or array".to_string(),
                ))
            }
        };
        encode_uvarint((16 << 3) | 2, &mut out);
        encode_uvarint(bytes.len() as u64, &mut out);
        out.extend_from_slice(&bytes);
    }

    Ok(out)
}

pub fn sparkplug_b_decode(buf: &[u8], message_name: Option<&str>) -> Result<Value, SerdeError> {
    if let Some(name) = message_name {
        if name != "Payload" {
            return Err(SerdeError::Decode(format!("unknown message {name}")));
        }
    }
    let mut obj = serde_json::Map::new();
    let mut metrics = Vec::new();

    let mut cursor = 0;
    while cursor < buf.len() {
        let (raw_tag, used) = decode_uvarint(&buf[cursor..])?;
        cursor += used;
        let tag = raw_tag >> 3;
        let wire = (raw_tag & 0x07) as u32;

        match tag {
            1 => {
                // timestamp (uint64)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                obj.insert("timestamp".to_string(), Value::from(val));
            }
            2 => {
                // metrics (repeated Metric)
                let (len, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                let end = cursor + (len as usize);
                if end > buf.len() {
                    return Err(SerdeError::Decode("truncated metric".to_string()));
                }
                let m = decode_sparkplug_metric(&buf[cursor..end])?;
                metrics.push(m);
                cursor = end;
            }
            3 => {
                // seq (uint64)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                obj.insert("seq".to_string(), Value::from(val));
            }
            4 => {
                // uuid (string)
                let (len, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                let end = cursor + (len as usize);
                if end > buf.len() {
                    return Err(SerdeError::Decode("truncated uuid".to_string()));
                }
                let s = std::str::from_utf8(&buf[cursor..end])
                    .map_err(|e| SerdeError::Decode(format!("invalid uuid: {e}")))?;
                obj.insert("uuid".to_string(), Value::String(s.to_string()));
                cursor = end;
            }
            5 => {
                // body (bytes)
                let (len, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                let end = cursor + (len as usize);
                if end > buf.len() {
                    return Err(SerdeError::Decode("truncated body".to_string()));
                }
                obj.insert("body".to_string(), b64_of(&buf[cursor..end]));
                cursor = end;
            }
            _ => {
                // skip unknown field
                match wire {
                    0 => {
                        let (_, u) = decode_uvarint(&buf[cursor..])?;
                        cursor += u;
                    }
                    1 => cursor += 8,
                    2 => {
                        let (len, u) = decode_uvarint(&buf[cursor..])?;
                        cursor += u + (len as usize);
                    }
                    5 => cursor += 4,
                    _ => return Err(SerdeError::Decode(format!("unknown wire type: {wire}"))),
                }
            }
        }
    }

    if !metrics.is_empty() {
        obj.insert("metrics".to_string(), Value::Array(metrics));
    }

    Ok(Value::Object(obj))
}

fn decode_sparkplug_metric(buf: &[u8]) -> Result<Value, SerdeError> {
    let mut m = serde_json::Map::new();
    let mut cursor = 0;

    while cursor < buf.len() {
        let (raw_tag, used) = decode_uvarint(&buf[cursor..])?;
        cursor += used;
        let tag = raw_tag >> 3;
        let wire = (raw_tag & 0x07) as u32;

        match tag {
            1 => {
                // name (string)
                let (len, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                let end = cursor + (len as usize);
                if end > buf.len() {
                    return Err(SerdeError::Decode("truncated metric name".to_string()));
                }
                let s = std::str::from_utf8(&buf[cursor..end])
                    .map_err(|e| SerdeError::Decode(format!("invalid metric name: {e}")))?;
                m.insert("name".to_string(), Value::String(s.to_string()));
                cursor = end;
            }
            2 => {
                // alias (uint64)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("alias".to_string(), Value::from(val));
            }
            3 => {
                // timestamp (uint64)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("timestamp".to_string(), Value::from(val));
            }
            4 => {
                // datatype (uint32)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("datatype".to_string(), Value::from(val));
            }
            5 => {
                // is_historical (bool)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("is_historical".to_string(), Value::Bool(val != 0));
            }
            6 => {
                // is_transient (bool)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("is_transient".to_string(), Value::Bool(val != 0));
            }
            7 => {
                // is_null (bool)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("is_null".to_string(), Value::Bool(val != 0));
            }
            10 => {
                // int_value (uint32)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("int_value".to_string(), Value::from(val));
            }
            11 => {
                // long_value (uint64)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("long_value".to_string(), Value::from(val));
            }
            12 => {
                // float_value (float)
                if cursor + 4 > buf.len() {
                    return Err(SerdeError::Decode("truncated metric float".to_string()));
                }
                let mut bytes = [0u8; 4];
                bytes.copy_from_slice(&buf[cursor..cursor + 4]);
                cursor += 4;
                let f = f32::from_le_bytes(bytes);
                m.insert(
                    "float_value".to_string(),
                    serde_json::Number::from_f64(f as f64)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                );
            }
            13 => {
                // double_value (double)
                if cursor + 8 > buf.len() {
                    return Err(SerdeError::Decode("truncated metric double".to_string()));
                }
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(&buf[cursor..cursor + 8]);
                cursor += 8;
                let d = f64::from_le_bytes(bytes);
                m.insert(
                    "double_value".to_string(),
                    serde_json::Number::from_f64(d)
                        .map(Value::Number)
                        .unwrap_or(Value::Null),
                );
            }
            14 => {
                // boolean_value (bool)
                let (val, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                m.insert("boolean_value".to_string(), Value::Bool(val != 0));
            }
            15 => {
                // string_value (string)
                let (len, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                let end = cursor + (len as usize);
                if end > buf.len() {
                    return Err(SerdeError::Decode("truncated metric string".to_string()));
                }
                let s = std::str::from_utf8(&buf[cursor..end])
                    .map_err(|e| SerdeError::Decode(format!("invalid metric string: {e}")))?;
                m.insert("string_value".to_string(), Value::String(s.to_string()));
                cursor = end;
            }
            16 => {
                // bytes_value (bytes) - decoded as base64-encoded string! (Behaviour 41)
                let (len, u) = decode_uvarint(&buf[cursor..])?;
                cursor += u;
                let end = cursor + (len as usize);
                if end > buf.len() {
                    return Err(SerdeError::Decode("truncated metric bytes".to_string()));
                }
                m.insert("bytes_value".to_string(), b64_of(&buf[cursor..end]));
                cursor = end;
            }
            _ => match wire {
                0 => {
                    let (_, u) = decode_uvarint(&buf[cursor..])?;
                    cursor += u;
                }
                1 => cursor += 8,
                2 => {
                    let (len, u) = decode_uvarint(&buf[cursor..])?;
                    cursor += u + (len as usize);
                }
                5 => cursor += 4,
                _ => return Err(SerdeError::Decode(format!("unknown wire type: {wire}"))),
            },
        }
    }

    Ok(Value::Object(m))
}
