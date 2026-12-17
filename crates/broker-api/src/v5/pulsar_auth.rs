//! Pulsar authentication parsing and validation for v5 connectors and actions.
//!
//! Validates `authentication` for Pulsar connectors and actions. Supports
//! `none` and `token` objects and rejects invalid tokens or unresolvable
//! `file:` and `env:` secret references.

use axum::response::{IntoResponse, Response};
use broker_config::secrets::{is_secret_ref, resolve_maybe_secret, FILE_PREFIX};
use broker_connectors_enterprise::pulsar::PulsarAuth;
use serde_json::Value;

use crate::errors::ApiError;

/// Extract the `authentication` field from a Pulsar connector document.
pub(crate) fn extract_pulsar_auth_value(doc: &Value) -> Option<&Value> {
    doc.get("authentication").or_else(|| {
        doc.get("parameters")
            .and_then(|params| params.get("authentication"))
    })
}

/// Parse and validate the Pulsar `authentication` value.
///
/// Keeps raw `file:` and `env:` secret references intact after validation so
/// `pulsar_pool` resolves them once at connect time.
pub(crate) fn parse_pulsar_auth(
    auth_value: Option<&Value>,
    connector: &str,
    context: &str,
) -> Result<PulsarAuth, String> {
    let auth_none = match auth_value {
        None => true,
        Some(value) if value.is_null() => true,
        Some(Value::String(text)) => text.trim().is_empty() || text.trim() == "none",
        Some(Value::Object(map)) => map.is_empty(),
        Some(_) => false,
    };
    if auth_none {
        return Ok(PulsarAuth::None);
    }

    let obj = match auth_value {
        Some(Value::Object(obj)) => obj,
        Some(Value::String(s)) => {
            return Err(format!(
                "connector {connector:?} field `authentication` must be an object with a `type` field, got string {s:?} ({context})"
            ));
        }
        _ => {
            return Err(format!(
                "connector {connector:?} field `authentication` must be an object ({context})"
            ));
        }
    };

    let auth_type = obj.get("type").and_then(Value::as_str).ok_or_else(|| {
        format!("connector {connector:?} field `authentication.type` is required ({context})")
    })?;

    match auth_type {
        "none" => Ok(PulsarAuth::None),
        "token" => {
            let token_value = obj.get("token").and_then(Value::as_str).ok_or_else(|| {
                format!(
                    "connector {connector:?} field `authentication.token` is required for token auth ({context})"
                )
            })?;

            let is_file_ref = token_value.starts_with(FILE_PREFIX);
            let resolved_token = if is_secret_ref(token_value) {
                let bytes = resolve_maybe_secret(token_value).map_err(|e| {
                    format!(
                        "connector {connector:?} field `authentication.token` secret resolution failed: {e} ({context})"
                    )
                })?;
                String::from_utf8(bytes).map_err(|_| {
                    format!(
                        "connector {connector:?} field `authentication.token` secret is not valid UTF-8 ({context})"
                    )
                })?
            } else {
                token_value.to_string()
            };

            // Trim trailing CR/LF only for `file:` references; keep plain and `env:` tokens verbatim.
            let checked_token = if is_file_ref {
                resolved_token.trim_end_matches(['\r', '\n'])
            } else {
                resolved_token.as_str()
            };

            if checked_token.trim().is_empty() {
                return Err(format!(
                    "connector {connector:?} field `authentication.token` must not be empty or whitespace ({context})"
                ));
            }

            // Preserve raw secret references so `pulsar_pool` resolves them once at connect time.
            Ok(PulsarAuth::Token {
                token: token_value.to_string(),
            })
        }
        _ => Err(format!(
            "connector {connector:?} field `authentication.type` must be `none` or `token`, got {auth_type:?} ({context})"
        )),
    }
}

/// Parse and validate Pulsar authentication for a v5 action from its connector document.
pub(crate) fn parse_pulsar_action_auth(
    connector_doc: &Value,
    connector: &str,
    action_id: &str,
) -> Result<PulsarAuth, String> {
    parse_pulsar_auth(
        extract_pulsar_auth_value(connector_doc),
        connector,
        &format!("action {action_id:?}"),
    )
}

/// Validate Pulsar authentication on a connector document.
pub(crate) fn validate_pulsar_connector_auth(
    connector_doc: &Value,
    connector: &str,
    context: &str,
) -> Result<(), String> {
    parse_pulsar_auth(extract_pulsar_auth_value(connector_doc), connector, context).map(|_| ())
}

/// Return an HTTP 400 `BAD_REQUEST` response when a Pulsar connector has invalid authentication.
pub(crate) fn check_pulsar_connector_auth(
    canonical_kind: &str,
    connector_doc: &Value,
    connector: &str,
    context: &str,
) -> Option<Response> {
    if canonical_kind != "pulsar" {
        return None;
    }
    validate_pulsar_connector_auth(connector_doc, connector, context)
        .err()
        .map(|msg| ApiError::BadRequest(msg).into_response())
}
