//! Protobuf serialization and deserialization for rules (PV-07).

use serde_json::Value;
use std::collections::HashMap;

use crate::stdlib::{b64_of, b64_to_bytes};

use super::{decode_uvarint, decode_zigzag_i64, encode_uvarint, encode_zigzag_i64, SerdeError};

// ---------------------------------------------------------------------------
// Protobuf AST and Codec
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtoFieldRule {
    Optional,
    Required,
    Repeated,
    OneOf(String),
    Map(String, String),
}

#[derive(Debug, Clone)]
pub struct ProtoField {
    pub name: String,
    pub tag: u32,
    pub field_type: String,
    pub rule: ProtoFieldRule,
}

#[derive(Debug, Clone, Default)]
pub struct ProtoMessage {
    pub name: String,
    pub fields: Vec<ProtoField>,
}

#[derive(Debug, Clone, Default)]
pub struct ProtoSchemaDef {
    pub messages: HashMap<String, ProtoMessage>,
}

pub fn parse_proto_text(text: &str) -> Result<ProtoSchemaDef, String> {
    let mut clean = String::new();
    for line in text.lines() {
        if let Some(idx) = line.find("//") {
            clean.push_str(&line[..idx]);
        } else {
            clean.push_str(line);
        }
        clean.push('\n');
    }

    let mut normalized = String::new();
    let mut in_quote = false;
    for ch in clean.chars() {
        if ch == '"' {
            in_quote = !in_quote;
            normalized.push(ch);
        } else if !in_quote && (ch == ';' || ch == '{' || ch == '}') {
            normalized.push(ch);
            normalized.push('\n');
        } else {
            normalized.push(ch);
        }
    }

    let raw_lines = normalized
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();

    let mut def = ProtoSchemaDef::default();
    let mut i = 0;
    let mut found_construct = false;

    while i < raw_lines.len() {
        let line = raw_lines[i];

        if line.starts_with("syntax")
            || line.starts_with("package")
            || line.starts_with("import")
            || line.starts_with("option")
        {
            found_construct = true;
            i += 1;
            continue;
        }

        if line.starts_with("enum ") || line.starts_with("service ") {
            found_construct = true;
            let mut depth = line.matches('{').count() as i32 - line.matches('}').count() as i32;
            i += 1;
            while i < raw_lines.len() && depth > 0 {
                let s = raw_lines[i];
                depth += s.matches('{').count() as i32 - s.matches('}').count() as i32;
                i += 1;
            }
            continue;
        }

        if line.starts_with("message ") {
            found_construct = true;
            let msg_header = line.strip_prefix("message ").unwrap_or("").trim();
            let msg_name = msg_header
                .trim_end_matches('{')
                .split_whitespace()
                .next()
                .unwrap_or("")
                .to_string();
            if msg_name.is_empty() {
                return Err("unnamed message".to_string());
            }

            let mut msg = ProtoMessage {
                name: msg_name.clone(),
                fields: Vec::new(),
            };

            i += 1;
            let mut current_oneof: Option<String> = None;

            while i < raw_lines.len() {
                let mline = raw_lines[i];
                if mline.starts_with('}') {
                    if current_oneof.is_some() {
                        current_oneof = None;
                        i += 1;
                        continue;
                    }
                    break;
                }

                if mline.starts_with("oneof ") {
                    let oneof_name = mline
                        .strip_prefix("oneof ")
                        .unwrap_or("")
                        .trim_end_matches('{')
                        .trim()
                        .to_string();
                    current_oneof = Some(oneof_name);
                    i += 1;
                    continue;
                }

                if mline.starts_with("map<") {
                    if let Some(eq_pos) = mline.find('=') {
                        let before_eq = mline[..eq_pos].trim();
                        let after_eq = mline[eq_pos + 1..].trim().trim_end_matches(';').trim();
                        let tag: u32 = after_eq
                            .parse()
                            .map_err(|e| format!("invalid tag in {mline}: {e}"))?;
                        let close_bracket = before_eq
                            .find('>')
                            .ok_or_else(|| format!("unclosed map in {mline}"))?;
                        let types_str = &before_eq[4..close_bracket];
                        let parts: Vec<&str> = types_str.split(',').map(str::trim).collect();
                        if parts.len() != 2 {
                            return Err(format!("invalid map syntax: {mline}"));
                        }
                        let fname = before_eq[close_bracket + 1..].trim().to_string();
                        msg.fields.push(ProtoField {
                            name: fname,
                            tag,
                            field_type: "map".to_string(),
                            rule: ProtoFieldRule::Map(parts[0].to_string(), parts[1].to_string()),
                        });
                    }
                    i += 1;
                    continue;
                }

                // Regular field or oneof field
                if let Some(eq_pos) = mline.find('=') {
                    let before_eq = mline[..eq_pos].trim();
                    let after_eq = mline[eq_pos + 1..].trim().trim_end_matches(';').trim();
                    let tag_str = after_eq.split_whitespace().next().unwrap_or("");
                    let tag: u32 = tag_str
                        .parse()
                        .map_err(|e| format!("invalid tag in {mline}: {e}"))?;
                    let tokens: Vec<&str> = before_eq.split_whitespace().collect();
                    if let Some(oneof_name) = &current_oneof {
                        if tokens.len() == 2 {
                            msg.fields.push(ProtoField {
                                name: tokens[1].to_string(),
                                tag,
                                field_type: tokens[0].to_string(),
                                rule: ProtoFieldRule::OneOf(oneof_name.clone()),
                            });
                        }
                    } else if tokens.len() == 3 {
                        let rule = match tokens[0] {
                            "required" => ProtoFieldRule::Required,
                            "repeated" => ProtoFieldRule::Repeated,
                            _ => ProtoFieldRule::Optional,
                        };
                        msg.fields.push(ProtoField {
                            name: tokens[2].to_string(),
                            tag,
                            field_type: tokens[1].to_string(),
                            rule,
                        });
                    } else if tokens.len() == 2 {
                        msg.fields.push(ProtoField {
                            name: tokens[1].to_string(),
                            tag,
                            field_type: tokens[0].to_string(),
                            rule: ProtoFieldRule::Optional,
                        });
                    }
                } else {
                    return Err(format!(
                        "invalid field syntax in message {msg_name}: {mline}"
                    ));
                }

                i += 1;
            }

            def.messages.insert(msg.name.clone(), msg);
            i += 1;
            continue;
        }

        if line == "}" {
            i += 1;
            continue;
        }

        return Err(format!("invalid proto syntax: {line}"));
    }

    if !found_construct {
        return Err("invalid protobuf syntax".to_string());
    }

    Ok(def)
}

fn proto_wire_type(field_type: &str) -> u32 {
    match field_type {
        "int32" | "int64" | "uint32" | "uint64" | "sint32" | "sint64" | "bool" | "enum" => 0,
        "fixed64" | "sfixed64" | "double" => 1,
        "string" | "bytes" | "map" => 2,
        "fixed32" | "sfixed32" | "float" => 5,
        _ => 2, // submessages are length-delimited
    }
}

fn encode_proto_field_value(
    field_type: &str,
    val: &Value,
    out: &mut Vec<u8>,
) -> Result<(), SerdeError> {
    match field_type {
        "int32" | "int64" | "uint32" | "uint64" | "bool" => {
            let n = match val {
                Value::Number(num) => {
                    if let Some(u) = num.as_u64() {
                        u
                    } else if let Some(i) = num.as_i64() {
                        i as u64
                    } else {
                        return Err(SerdeError::TypeError("expected integer".to_string()));
                    }
                }
                Value::Bool(b) => {
                    if *b {
                        1
                    } else {
                        0
                    }
                }
                _ => return Err(SerdeError::TypeError("expected integer".to_string())),
            };
            encode_uvarint(n, out);
            Ok(())
        }
        "sint32" | "sint64" => {
            let n = val
                .as_i64()
                .ok_or_else(|| SerdeError::TypeError("expected signed int".to_string()))?;
            encode_uvarint(encode_zigzag_i64(n), out);
            Ok(())
        }
        "float" => {
            let f = val
                .as_f64()
                .ok_or_else(|| SerdeError::TypeError("expected float".to_string()))?
                as f32;
            out.extend_from_slice(&f.to_le_bytes());
            Ok(())
        }
        "double" => {
            let d = val
                .as_f64()
                .ok_or_else(|| SerdeError::TypeError("expected double".to_string()))?;
            out.extend_from_slice(&d.to_le_bytes());
            Ok(())
        }
        "string" => {
            let s = val
                .as_str()
                .ok_or_else(|| SerdeError::TypeError("expected string".to_string()))?;
            let bytes = s.as_bytes();
            encode_uvarint(bytes.len() as u64, out);
            out.extend_from_slice(bytes);
            Ok(())
        }
        "bytes" => {
            let b = match val {
                Value::String(s) => b64_to_bytes(s).unwrap_or_else(|| s.as_bytes().to_vec()),
                Value::Array(arr) => arr
                    .iter()
                    .filter_map(|x| x.as_u64().map(|n| n as u8))
                    .collect(),
                _ => return Err(SerdeError::TypeError("expected bytes".to_string())),
            };
            encode_uvarint(b.len() as u64, out);
            out.extend_from_slice(&b);
            Ok(())
        }
        _ => Err(SerdeError::Encode(format!(
            "unsupported proto field type: {field_type}"
        ))),
    }
}

pub fn encode_proto_message(
    def: &ProtoSchemaDef,
    msg_name: &str,
    data: &Value,
) -> Result<Vec<u8>, SerdeError> {
    let msg = def
        .messages
        .get(msg_name)
        .ok_or_else(|| SerdeError::NotFound(format!("message {msg_name} not found")))?;
    let obj = data
        .as_object()
        .ok_or_else(|| SerdeError::TypeError("expected object for protobuf".to_string()))?;

    let mut out = Vec::new();

    for field in &msg.fields {
        match &field.rule {
            ProtoFieldRule::OneOf(_) => {
                if let Some(val) = obj.get(&field.name) {
                    let wire = proto_wire_type(&field.field_type);
                    encode_uvarint(((field.tag as u64) << 3) | (wire as u64), &mut out);
                    encode_proto_field_value(&field.field_type, val, &mut out)?;
                }
            }
            ProtoFieldRule::Map(k_type, v_type) => {
                if let Some(Value::Object(map)) = obj.get(&field.name) {
                    for (k, v) in map {
                        let mut entry = Vec::new();
                        // key: tag 1
                        let kwire = proto_wire_type(k_type);
                        encode_uvarint((1 << 3) | (kwire as u64), &mut entry);
                        encode_proto_field_value(k_type, &Value::String(k.clone()), &mut entry)?;
                        // val: tag 2
                        let vwire = proto_wire_type(v_type);
                        encode_uvarint((2 << 3) | (vwire as u64), &mut entry);
                        encode_proto_field_value(v_type, v, &mut entry)?;

                        // write entry as field
                        encode_uvarint(((field.tag as u64) << 3) | 2, &mut out);
                        encode_uvarint(entry.len() as u64, &mut out);
                        out.extend_from_slice(&entry);
                    }
                }
            }
            ProtoFieldRule::Repeated => {
                if let Some(Value::Array(arr)) = obj.get(&field.name) {
                    for item in arr {
                        let wire = proto_wire_type(&field.field_type);
                        encode_uvarint(((field.tag as u64) << 3) | (wire as u64), &mut out);
                        encode_proto_field_value(&field.field_type, item, &mut out)?;
                    }
                }
            }
            ProtoFieldRule::Optional | ProtoFieldRule::Required => {
                if let Some(val) = obj.get(&field.name) {
                    let wire = proto_wire_type(&field.field_type);
                    encode_uvarint(((field.tag as u64) << 3) | (wire as u64), &mut out);
                    encode_proto_field_value(&field.field_type, val, &mut out)?;
                } else if field.rule == ProtoFieldRule::Required {
                    return Err(SerdeError::Encode(format!(
                        "missing required field: {}",
                        field.name
                    )));
                }
            }
        }
    }

    Ok(out)
}

pub fn decode_proto_message(
    def: &ProtoSchemaDef,
    msg_name: &str,
    buf: &[u8],
) -> Result<Value, SerdeError> {
    let msg = def
        .messages
        .get(msg_name)
        .ok_or_else(|| SerdeError::NotFound(format!("message {msg_name} not found")))?;
    let mut obj = serde_json::Map::new();

    let tag_map: HashMap<u32, &ProtoField> = msg.fields.iter().map(|f| (f.tag, f)).collect();

    let mut cursor = 0;
    while cursor < buf.len() {
        let (raw_tag, used) = decode_uvarint(&buf[cursor..])?;
        cursor += used;
        let tag = (raw_tag >> 3) as u32;
        let wire = (raw_tag & 0x07) as u32;

        if let Some(field) = tag_map.get(&tag) {
            match &field.rule {
                ProtoFieldRule::Map(k_type, v_type) => {
                    let (len, len_used) = decode_uvarint(&buf[cursor..])?;
                    cursor += len_used;
                    let end = cursor + (len as usize);
                    if end > buf.len() {
                        return Err(SerdeError::Decode("truncated map entry".to_string()));
                    }
                    let mut entry_cur = cursor;
                    let mut k_opt: Option<String> = None;
                    let mut v_opt: Option<Value> = None;
                    while entry_cur < end {
                        let (entry_tag_raw, eu) = decode_uvarint(&buf[entry_cur..])?;
                        entry_cur += eu;
                        let etag = entry_tag_raw >> 3;
                        if etag == 1 {
                            let (kval, ku) = decode_proto_scalar(k_type, &buf[entry_cur..])?;
                            entry_cur += ku;
                            k_opt = kval.as_str().map(str::to_string);
                        } else if etag == 2 {
                            let (vval, vu) = decode_proto_scalar(v_type, &buf[entry_cur..])?;
                            entry_cur += vu;
                            v_opt = Some(vval);
                        } else {
                            break;
                        }
                    }
                    cursor = end;
                    if let (Some(k), Some(v)) = (k_opt, v_opt) {
                        let map_val = obj
                            .entry(&field.name)
                            .or_insert_with(|| Value::Object(serde_json::Map::new()));
                        if let Value::Object(m) = map_val {
                            m.insert(k, v);
                        }
                    }
                }
                _ => {
                    let (val, val_used) = decode_proto_scalar(&field.field_type, &buf[cursor..])?;
                    cursor += val_used;
                    if field.rule == ProtoFieldRule::Repeated {
                        let arr = obj
                            .entry(&field.name)
                            .or_insert_with(|| Value::Array(Vec::new()));
                        if let Value::Array(a) = arr {
                            a.push(val);
                        }
                    } else {
                        obj.insert(field.name.clone(), val);
                    }
                }
            }
        } else {
            // Skip unknown wire field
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

    Ok(Value::Object(obj))
}

fn decode_proto_scalar(field_type: &str, buf: &[u8]) -> Result<(Value, usize), SerdeError> {
    match field_type {
        "int32" | "int64" | "uint32" | "uint64" | "bool" => {
            let (n, u) = decode_uvarint(buf)?;
            if field_type == "bool" {
                Ok((Value::Bool(n != 0), u))
            } else {
                Ok((Value::from(n), u))
            }
        }
        "sint32" | "sint64" => {
            let (n, u) = decode_uvarint(buf)?;
            Ok((Value::from(decode_zigzag_i64(n)), u))
        }
        "float" => {
            if buf.len() < 4 {
                return Err(SerdeError::Decode("truncated float".to_string()));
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
                return Err(SerdeError::Decode("truncated double".to_string()));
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
        "string" => {
            let (len, mut u) = decode_uvarint(buf)?;
            let len = len as usize;
            if buf.len() < u + len {
                return Err(SerdeError::Decode("truncated string".to_string()));
            }
            let s = std::str::from_utf8(&buf[u..u + len])
                .map_err(|e| SerdeError::Decode(format!("invalid utf8 string: {e}")))?;
            u += len;
            Ok((Value::String(s.to_string()), u))
        }
        "bytes" => {
            let (len, mut u) = decode_uvarint(buf)?;
            let len = len as usize;
            if buf.len() < u + len {
                return Err(SerdeError::Decode("truncated bytes".to_string()));
            }
            let bytes = &buf[u..u + len];
            u += len;
            Ok((b64_of(bytes), u))
        }
        _ => Err(SerdeError::Decode(format!(
            "unsupported proto scalar type: {field_type}"
        ))),
    }
}
