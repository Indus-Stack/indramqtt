//! Schema registry encoding and decoding for SQL rules (PV-07).
//!
//! Provides schema-based serialization and deserialization for Avro,
//! JSON Schema, Protobuf, and Sparkplug B payloads in Rekuiper SQL rules.

use parking_lot::RwLock;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::OnceLock;

use crate::stdlib::{b64_of, b64_to_bytes, set_eval_failed, with_ctx};

pub mod avro;
pub mod json_schema;
pub mod proto;
pub mod sparkplug;

pub use avro::{decode_avro_value, encode_avro_value};
pub use json_schema::{check_json_type, percent_decode, resolve_json_ref, validate_json_schema};
pub use proto::{
    decode_proto_message, encode_proto_message, parse_proto_text, ProtoField, ProtoFieldRule,
    ProtoMessage, ProtoSchemaDef,
};
pub use sparkplug::{sparkplug_b_decode, sparkplug_b_encode};

// ---------------------------------------------------------------------------
// Schema Storage for Rules
// ---------------------------------------------------------------------------

/// Stored schema definition for rule runtime evaluation.
#[derive(Debug, Clone)]
pub struct StoredSchema {
    pub name: String,
    pub schema_type: String,
    pub schema: Value,
}

static REGISTRY: OnceLock<RwLock<HashMap<String, StoredSchema>>> = OnceLock::new();

fn registry() -> &'static RwLock<HashMap<String, StoredSchema>> {
    REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Register a schema for rule evaluation.
pub fn register_schema(name: &str, schema_type: &str, schema: &Value) {
    let mut reg = registry().write();
    reg.insert(
        name.to_string(),
        StoredSchema {
            name: name.to_string(),
            schema_type: schema_type.to_string(),
            schema: schema.clone(),
        },
    );
}

/// Unregister a schema by name.
pub fn unregister_schema(name: &str) {
    let mut reg = registry().write();
    reg.remove(name);
}

/// Clear all registered schemas (for tests).
pub fn clear_schemas() {
    let mut reg = registry().write();
    reg.clear();
}

/// Look up a schema by name.
pub fn get_schema(name: &str) -> Option<StoredSchema> {
    registry().read().get(name).cloned()
}

// ---------------------------------------------------------------------------
// Error Handling
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum SerdeError {
    #[error("schema not found: {0}")]
    NotFound(String),
    #[error("unsupported schema type: {0}")]
    UnsupportedType(String),
    #[error("validation failed: {0}")]
    Validation(String),
    #[error("encode error: {0}")]
    Encode(String),
    #[error("decode error: {0}")]
    Decode(String),
    #[error("type error: {0}")]
    TypeError(String),
}

// ---------------------------------------------------------------------------
// Varint and ZigZag Helpers
// ---------------------------------------------------------------------------

pub(crate) fn encode_uvarint(mut val: u64, out: &mut Vec<u8>) {
    while val >= 0x80 {
        out.push(((val & 0x7F) | 0x80) as u8);
        val >>= 7;
    }
    out.push((val & 0x7F) as u8);
}

pub(crate) fn decode_uvarint(buf: &[u8]) -> Result<(u64, usize), SerdeError> {
    let mut result = 0u64;
    let mut shift = 0;
    for (i, &b) in buf.iter().enumerate() {
        if i >= 10 {
            return Err(SerdeError::Decode("varint overflow".to_string()));
        }
        result |= ((b & 0x7F) as u64) << shift;
        if b & 0x80 == 0 {
            return Ok((result, i + 1));
        }
        shift += 7;
    }
    Err(SerdeError::Decode("truncated varint".to_string()))
}

pub(crate) fn encode_zigzag_i64(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}

pub(crate) fn decode_zigzag_i64(n: u64) -> i64 {
    ((n >> 1) as i64) ^ (-((n & 1) as i64))
}

// ---------------------------------------------------------------------------
// Unified Serde Dispatch
// ---------------------------------------------------------------------------

fn resolve_proto_def(schema: &Value) -> Result<ProtoSchemaDef, String> {
    match schema {
        Value::String(s) => parse_proto_text(s),
        Value::Object(obj) => {
            if let Some(files_map) = obj.get("files").and_then(|v| v.as_object()) {
                let root_file = obj
                    .get("root_proto_file")
                    .and_then(|r| r.as_str())
                    .unwrap_or("");
                let mut def = ProtoSchemaDef::default();
                for (name, content) in files_map {
                    if name != root_file {
                        if let Some(text) = content.as_str() {
                            if let Ok(d) = parse_proto_text(text) {
                                def.messages.extend(d.messages);
                            }
                        }
                    }
                }
                if let Some(root_text) = files_map.get(root_file).and_then(|c| c.as_str()) {
                    let root_def = parse_proto_text(root_text)?;
                    def.messages.extend(root_def.messages);
                } else if def.messages.is_empty() {
                    return Err("root proto file not found in bundle".to_string());
                }
                Ok(def)
            } else if let Some(Value::Array(files)) = obj.get("files") {
                let proto_text = files
                    .iter()
                    .find(|f| f.get("root").and_then(|r| r.as_bool()).unwrap_or(false))
                    .and_then(|f| f.get("contents"))
                    .and_then(|c| c.as_str())
                    .unwrap_or("");
                parse_proto_text(proto_text)
            } else {
                Err("invalid protobuf schema definition".to_string())
            }
        }
        _ => Err("invalid protobuf schema format".to_string()),
    }
}

pub fn encode_schema(
    schema_name: &str,
    data: &Value,
    message_type: Option<&str>,
) -> Result<Vec<u8>, SerdeError> {
    let schema_rec =
        get_schema(schema_name).ok_or_else(|| SerdeError::NotFound(schema_name.to_string()))?;
    match schema_rec.schema_type.as_str() {
        "avro" => {
            let mut out = Vec::new();
            encode_avro_value(&schema_rec.schema, data, &mut out)?;
            Ok(out)
        }
        "json" => {
            validate_json_schema(&schema_rec.schema, &schema_rec.schema, data)
                .map_err(SerdeError::Validation)?;
            serde_json::to_vec(data).map_err(|e| SerdeError::Encode(e.to_string()))
        }
        "protobuf" => {
            let def = resolve_proto_def(&schema_rec.schema).map_err(SerdeError::Encode)?;
            let msg_name = message_type
                .or_else(|| def.messages.keys().next().map(String::as_str))
                .ok_or_else(|| SerdeError::Encode("no message type specified".to_string()))?;
            encode_proto_message(&def, msg_name, data)
        }
        other => Err(SerdeError::UnsupportedType(other.to_string())),
    }
}

pub fn decode_schema(
    schema_name: &str,
    payload: &[u8],
    message_type: Option<&str>,
) -> Result<Value, SerdeError> {
    let schema_rec =
        get_schema(schema_name).ok_or_else(|| SerdeError::NotFound(schema_name.to_string()))?;
    match schema_rec.schema_type.as_str() {
        "avro" => {
            let (val, _) = decode_avro_value(&schema_rec.schema, payload)?;
            Ok(val)
        }
        "json" => {
            let val: Value = serde_json::from_slice(payload)
                .map_err(|e| SerdeError::Decode(format!("not valid json: {e}")))?;
            validate_json_schema(&schema_rec.schema, &schema_rec.schema, &val)
                .map_err(SerdeError::Validation)?;
            Ok(val)
        }
        "protobuf" => {
            let def = resolve_proto_def(&schema_rec.schema).map_err(SerdeError::Decode)?;
            let msg_name = message_type
                .or_else(|| def.messages.keys().next().map(String::as_str))
                .ok_or_else(|| SerdeError::Decode("no message type specified".to_string()))?;
            decode_proto_message(&def, msg_name, payload)
        }
        other => Err(SerdeError::UnsupportedType(other.to_string())),
    }
}

// ---------------------------------------------------------------------------
// SQL Built-in Function Implementations
// ---------------------------------------------------------------------------

fn extract_payload_bytes(arg: &Value) -> Option<Vec<u8>> {
    // If the argument matches the raw payload in context, use raw bytes.
    let ctx_bytes = with_ctx(|c| {
        if let Some(b) = &c.payload_bytes {
            if let Some(rec_payload) = c.record.get("payload") {
                if rec_payload == arg {
                    return Some(b.to_vec());
                }
            }
            // Also if arg is string and matches payload_raw
            if let Some(raw_str) = &c.payload_raw {
                if let Value::String(s) = arg {
                    if s == raw_str {
                        return Some(b.to_vec());
                    }
                }
            }
        }
        None
    });
    if let Some(b) = ctx_bytes {
        return Some(b);
    }

    match arg {
        Value::String(s) => {
            if let Some(b) = b64_to_bytes(s) {
                Some(b)
            } else {
                Some(s.as_bytes().to_vec())
            }
        }
        Value::Array(arr) => {
            let bytes: Vec<u8> = arr
                .iter()
                .filter_map(|x| x.as_u64().map(|n| n as u8))
                .collect();
            if bytes.len() == arr.len() {
                Some(bytes)
            } else {
                None
            }
        }
        _ => None,
    }
}

pub fn func_schema_encode(args: &[Value]) -> Value {
    if args.len() < 2 || args.len() > 3 {
        set_eval_failed();
        return Value::Null;
    }
    let schema_name = match args[0].as_str() {
        Some(s) => s,
        None => {
            set_eval_failed();
            return Value::Null;
        }
    };
    let data = &args[1];
    let msg_type = args.get(2).and_then(|v| v.as_str());

    match encode_schema(schema_name, data, msg_type) {
        Ok(bytes) => {
            if let Some(rec) = get_schema(schema_name) {
                if rec.schema_type == "json" {
                    return data.clone();
                }
            }
            b64_of(&bytes)
        }
        Err(_) => {
            set_eval_failed();
            Value::Null
        }
    }
}

pub fn func_schema_decode(args: &[Value]) -> Value {
    if args.len() < 2 || args.len() > 3 {
        set_eval_failed();
        return Value::Null;
    }
    let schema_name = match args[0].as_str() {
        Some(s) => s,
        None => {
            set_eval_failed();
            return Value::Null;
        }
    };
    let Some(bytes) = extract_payload_bytes(&args[1]) else {
        set_eval_failed();
        return Value::Null;
    };
    let msg_type = args.get(2).and_then(|v| v.as_str());

    match decode_schema(schema_name, &bytes, msg_type) {
        Ok(val) => val,
        Err(_) => {
            set_eval_failed();
            Value::Null
        }
    }
}

pub fn func_sparkplug_encode(args: &[Value]) -> Value {
    if args.is_empty() || args.len() > 2 {
        set_eval_failed();
        return Value::Null;
    }
    let data = &args[0];
    let msg_name = args.get(1).and_then(|v| v.as_str());

    match sparkplug_b_encode(data, msg_name) {
        Ok(bytes) => b64_of(&bytes),
        Err(_) => {
            set_eval_failed();
            Value::Null
        }
    }
}

pub fn func_sparkplug_decode(args: &[Value]) -> Value {
    if args.is_empty() || args.len() > 2 {
        set_eval_failed();
        return Value::Null;
    }
    let Some(bytes) = extract_payload_bytes(&args[0]) else {
        set_eval_failed();
        return Value::Null;
    };
    let msg_name = args.get(1).and_then(|v| v.as_str());

    match sparkplug_b_decode(&bytes, msg_name) {
        Ok(val) => val,
        Err(_) => {
            set_eval_failed();
            Value::Null
        }
    }
}

pub fn func_spb_encode(args: &[Value]) -> Value {
    func_sparkplug_encode(args)
}

pub fn func_spb_decode(args: &[Value]) -> Value {
    func_sparkplug_decode(args)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_proto_bundle_encode_decode() {
        let bundle_schema = serde_json::json!({
            "files": {
                "common.proto": "syntax = \"proto3\"; message Common { string note = 1; }",
                "sensor.proto": "syntax = \"proto3\"; message Reading { string id = 1; int32 temp = 2; }"
            },
            "root_proto_file": "sensor.proto"
        });
        register_schema("test_bundle_proto", "protobuf", &bundle_schema);

        let data = serde_json::json!({
            "id": "dev-bundle-1",
            "temp": 42
        });
        let encoded = encode_schema("test_bundle_proto", &data, Some("Reading"))
            .expect("encode bundle proto");
        assert!(!encoded.is_empty());

        let decoded = decode_schema("test_bundle_proto", &encoded, Some("Reading"))
            .expect("decode bundle proto");
        assert_eq!(decoded["id"], "dev-bundle-1");
        assert_eq!(decoded["temp"], 42);
    }
}
