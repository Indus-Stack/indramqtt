//! MQTT v5 republish property validation, rendering, and template path helpers.
//!
//! This module keeps `functions.rs` concise while supporting all five MQTT v5
//! republish properties, user-property fallbacks, leading-dot template paths,
//! and intermediate JSON-string decoding.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::functions::{
    check_template_syntax, single_placeholder, text_of, RepublishProperties,
    MAX_REPUBLISH_PROPERTY_LEN, MAX_REPUBLISH_USER_PROPERTIES, MAX_TEMPLATE_LEN,
};

const PROP_PAYLOAD_FORMAT: &str = "Payload-Format-Indicator";
const PROP_MESSAGE_EXPIRY: &str = "Message-Expiry-Interval";
const PROP_CONTENT_TYPE: &str = "Content-Type";
const PROP_RESPONSE_TOPIC: &str = "Response-Topic";
const PROP_CORRELATION_DATA: &str = "Correlation-Data";

/// Validate the `mqtt_properties` map of a `republish` rule action.
pub(crate) fn validate_mqtt_properties(
    mqtt_properties: &BTreeMap<String, String>,
) -> Result<(), String> {
    for (key, text) in mqtt_properties {
        let key = key.as_str();
        if !matches!(
            key,
            PROP_PAYLOAD_FORMAT
                | PROP_MESSAGE_EXPIRY
                | PROP_CONTENT_TYPE
                | PROP_RESPONSE_TOPIC
                | PROP_CORRELATION_DATA
        ) {
            return Err(format!(
                "unknown MQTT property {key:?} in mqtt_properties (field `args`)"
            ));
        }
        if text.len() > MAX_TEMPLATE_LEN {
            return Err(format!("mqtt_properties.{key} is too long (field `args`)"));
        }
        check_template_syntax(key, text)?;
        if !text.contains("${") && !text.is_empty() {
            if key == PROP_PAYLOAD_FORMAT && !matches!(text.as_str(), "0" | "1") {
                return Err(format!(
                    "mqtt_properties.{key} must be 0 or 1 (field `args`)"
                ));
            }
            if key == PROP_MESSAGE_EXPIRY && text.parse::<u32>().is_err() {
                return Err(format!(
                    "mqtt_properties.{key} must be a number of seconds (field `args`)"
                ));
            }
        }
    }
    Ok(())
}

/// Render all configured MQTT v5 `mqtt_properties` into [`RepublishProperties`].
pub(crate) fn render_mqtt_properties<F>(
    mqtt_properties: &BTreeMap<String, String>,
    mut lookup_text: F,
    properties: &mut RepublishProperties,
) -> Result<(), String>
where
    F: FnMut(&str) -> Option<String>,
{
    for (key, text) in mqtt_properties {
        if text.is_empty() {
            continue;
        }
        match key.as_str() {
            PROP_PAYLOAD_FORMAT | PROP_MESSAGE_EXPIRY => {
                let rendered = broker_connectors::render_template_with(text, |name| {
                    Some(lookup_text(name).unwrap_or_default())
                })
                .map_err(|e| format!("{key} template: {e}"))?;
                let rendered = rendered.trim();
                if rendered.is_empty() {
                    continue;
                }
                if key == PROP_PAYLOAD_FORMAT {
                    if let Ok(value) = rendered.parse::<i64>() {
                        properties.payload_format = Some((value & 0xFF) as u8);
                    }
                } else if let Ok(value) = rendered.parse::<u32>() {
                    properties.message_expiry = Some(value);
                }
            }
            PROP_CONTENT_TYPE => {
                let rendered = broker_connectors::render_template_with(text, |name| {
                    Some(lookup_text(name).unwrap_or_else(|| "undefined".to_string()))
                })
                .map_err(|e| format!("{key} template: {e}"))?;
                properties.content_type = Some(rendered);
            }
            PROP_RESPONSE_TOPIC => {
                let rendered = broker_connectors::render_template_with(text, |name| {
                    Some(lookup_text(name).unwrap_or_else(|| "undefined".to_string()))
                })
                .map_err(|e| format!("{key} template: {e}"))?;
                properties.response_topic = Some(rendered);
            }
            PROP_CORRELATION_DATA => {
                let rendered = broker_connectors::render_template_with(text, |name| {
                    Some(lookup_text(name).unwrap_or_else(|| "undefined".to_string()))
                })
                .map_err(|e| format!("{key} template: {e}"))?;
                properties.correlation_data = Some(rendered.into_bytes());
            }
            _ => {}
        }
    }
    Ok(())
}

/// Render `user_properties`, and use `pub_props.'User-Property'` when
/// `${user_properties}` is absent.
pub(crate) fn render_user_properties<F>(
    template: &str,
    mut lookup_value: F,
    properties: &mut RepublishProperties,
) -> Result<(), String>
where
    F: FnMut(&str) -> Option<Value>,
{
    let Some(name) = single_placeholder(template) else {
        return Ok(());
    };
    let resolved = lookup_value(name).or_else(|| {
        if name == "user_properties" {
            lookup_value("pub_props.'User-Property'")
        } else {
            None
        }
    });
    let Some(Value::Object(map)) = resolved else {
        return Ok(());
    };
    for (key, value) in map {
        if value.is_null() {
            continue;
        }
        let value = text_of(&value);
        if key.is_empty()
            || key.len() > MAX_REPUBLISH_PROPERTY_LEN
            || value.len() > MAX_REPUBLISH_PROPERTY_LEN
        {
            return Err("a user property is empty or too long".to_string());
        }
        properties.user_properties.push((key, value));
    }
    if properties.user_properties.len() > MAX_REPUBLISH_USER_PROPERTIES {
        return Err(format!(
            "more than {MAX_REPUBLISH_USER_PROPERTIES} user properties"
        ));
    }
    Ok(())
}

/// Split a variable name into path segments. Strip one optional leading dot.
/// Keep a single-quoted segment intact when a matching closing quote ends it;
/// otherwise treat unmatched quotes and punctuation as literal key text.
pub(crate) fn split_path(name: &str) -> Option<Vec<&str>> {
    let trimmed = name.strip_prefix('.').unwrap_or(name);
    if trimmed.is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    let bytes = trimmed.as_bytes();
    let mut pos = 0;
    while pos <= bytes.len() {
        if pos < bytes.len() && bytes[pos] == b'\'' {
            let rest = &trimmed[pos + 1..];
            let mut closing = None;
            for (rel, ch) in rest.char_indices() {
                if ch == '\'' {
                    let after = pos + 1 + rel + 1;
                    if after == bytes.len() || bytes[after] == b'.' {
                        closing = Some(pos + 1 + rel);
                        break;
                    }
                }
            }
            if let Some(end_quote) = closing {
                let seg = &trimmed[pos + 1..end_quote];
                if seg.is_empty() {
                    return None;
                }
                parts.push(seg);
                let after = end_quote + 1;
                if after == bytes.len() {
                    break;
                }
                pos = after + 1;
                if pos == bytes.len() {
                    return None;
                }
                continue;
            }
        }
        match trimmed[pos..].find('.') {
            Some(rel) => {
                let seg = &trimmed[pos..pos + rel];
                if seg.is_empty() {
                    return None;
                }
                parts.push(seg);
                pos += rel + 1;
                if pos == bytes.len() {
                    return None;
                }
            }
            None => {
                let seg = &trimmed[pos..];
                if seg.is_empty() {
                    return None;
                }
                parts.push(seg);
                break;
            }
        }
    }
    Some(parts)
}

/// Follow a path through JSON objects and arrays, auto-decoding intermediate
/// JSON-object strings while keeping leaf JSON strings raw.
pub(crate) fn walk(root: &Value, path: &[&str]) -> Option<Value> {
    let mut current: &Value = root;
    for (index, segment) in path.iter().enumerate() {
        let next = match current {
            Value::Object(map) => map.get(*segment)?,
            Value::Array(items) => items.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
        if index + 1 < path.len() {
            if let Value::String(text) = next {
                if let Ok(parsed) = serde_json::from_str::<Value>(text) {
                    if matches!(parsed, Value::Object(_) | Value::Array(_)) {
                        return walk(&parsed, &path[index + 1..]);
                    }
                }
                return None;
            }
        }
        current = next;
    }
    Some(current.clone())
}
