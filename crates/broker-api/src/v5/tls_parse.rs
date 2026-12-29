//! Shared v5 `ssl` configuration parser for MQTT bridge, source, and Sparkplug B.

use std::path::PathBuf;

use broker_connectors::TlsClientOptions;

fn resolve_ssl_path(
    ssl: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    context: &str,
) -> Result<Option<PathBuf>, String> {
    let Some(val) = ssl.get(key).filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let raw = val
        .as_str()
        .ok_or_else(|| format!("{context} field `ssl.{key}` must be a string"))?
        .trim();
    if raw.is_empty() {
        return Ok(None);
    }
    if raw.starts_with("file:") || raw.starts_with("env:") {
        let bytes = broker_config::secrets::resolve_secret(raw)
            .map_err(|e| format!("{context} field `ssl.{key}` secret resolution failed: {e}"))?;
        if let Some(path) = raw.strip_prefix("file:") {
            return Ok(Some(PathBuf::from(path.trim())));
        }
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| format!("{context} field `ssl.{key}` env secret must be UTF-8"))?
            .trim();
        if text.is_empty() {
            return Err(format!("{context} field `ssl.{key}` resolved to empty"));
        }
        return Ok(Some(PathBuf::from(text)));
    }
    Ok(Some(PathBuf::from(raw)))
}

/// Parse reference-style `ssl` block into [`TlsClientOptions`], validating scheme conflicts
/// and resolving `file:` / `env:` secret references fail-closed.
pub(crate) fn parse_ssl_client_options(
    doc: &serde_json::Value,
    server_url: Option<&str>,
    context: &str,
) -> Result<Option<TlsClientOptions>, String> {
    let url_tls = server_url.map(str::trim).and_then(|u| {
        if u.starts_with("mqtts://") {
            Some(true)
        } else if u.starts_with("mqtt://") {
            Some(false)
        } else {
            None
        }
    });
    let ssl_val = doc
        .get("ssl")
        .or_else(|| doc.get("parameters").and_then(|p| p.get("ssl")))
        .filter(|v| !v.is_null());
    let Some(ssl_val) = ssl_val else {
        return Ok(if url_tls == Some(true) {
            Some(TlsClientOptions {
                enable: true,
                ..TlsClientOptions::default()
            })
        } else {
            None
        });
    };
    let ssl = ssl_val
        .as_object()
        .ok_or_else(|| format!("{context} field `ssl` must be an object"))?;
    let explicit_enable = match ssl.get("enable").filter(|v| !v.is_null()) {
        None => None,
        Some(v) => Some(
            v.as_bool()
                .ok_or_else(|| format!("{context} field `ssl.enable` must be a boolean"))?,
        ),
    };
    let enable = explicit_enable.unwrap_or_else(|| url_tls.unwrap_or(false));
    if url_tls == Some(false) && enable {
        return Err(format!(
            "{context} conflicting scheme `mqtt://` with `ssl.enable: true`"
        ));
    }
    if url_tls == Some(true) && explicit_enable == Some(false) {
        return Err(format!(
            "{context} conflicting scheme `mqtts://` with `ssl.enable: false`"
        ));
    }
    let verify_peer = match ssl.get("verify").filter(|v| !v.is_null()) {
        None => true,
        Some(v) => match v
            .as_str()
            .ok_or_else(|| format!("{context} field `ssl.verify` must be a string"))?
            .trim()
        {
            "verify_peer" => true,
            "verify_none" => false,
            other => {
                return Err(format!(
                    "{context} field `ssl.verify` must be \"verify_peer\" or \"verify_none\": {other:?}"
                ));
            }
        },
    };
    let ca_cert_file = resolve_ssl_path(ssl, "cacertfile", context)?;
    let client_cert_file = resolve_ssl_path(ssl, "certfile", context)?;
    let client_key_file = resolve_ssl_path(ssl, "keyfile", context)?;
    if client_cert_file.is_some() != client_key_file.is_some() {
        return Err(format!(
            "{context} mTLS requires both `ssl.certfile` and `ssl.keyfile`"
        ));
    }
    if !enable {
        return Ok(None);
    }
    Ok(Some(TlsClientOptions {
        enable: true,
        verify_peer,
        ca_cert_file,
        client_cert_file,
        client_key_file,
        source_policy: broker_connectors::TlsSourcePolicy::AllowInlineOrPath,
    }))
}

/// Upgrade a scheme-less `host[:port]` address to `mqtts://` when TLS is enabled.
pub(crate) fn ensure_mqtts_url(server: &str, tls: Option<&TlsClientOptions>) -> String {
    let trimmed = server.trim();
    if tls.is_some_and(|t| t.enable) && !trimmed.contains("://") {
        format!("mqtts://{trimmed}")
    } else {
        trimmed.to_string()
    }
}

/// Validate `ssl` and scheme consistency for an MQTT or Sparkplug B connector document.
pub(crate) fn validate_mqtt_connector_tls(
    doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Result<(), String> {
    let params = doc.get("parameters");
    let server = [
        "server",
        "broker_address",
        "mqtt_url",
        "endpoint",
        "url",
        "host",
    ]
    .iter()
    .find_map(|key| {
        doc.get(*key)
            .or_else(|| params.and_then(|p| p.get(*key)))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    });
    parse_ssl_client_options(doc, server, &format!("connector {connector:?} ({context})"))?;
    Ok(())
}

/// Validate `ssl` on a source create/update request and its referenced connector.
pub(crate) fn validate_mqtt_source_tls(
    connector_doc: Option<&serde_json::Value>,
    body: &serde_json::Value,
    connector: &str,
) -> Result<(), String> {
    if body.get("ssl").is_some_and(|v| !v.is_null()) {
        let server = connector_doc.and_then(|doc| {
            ["server", "broker_address", "endpoint", "url", "host"]
                .iter()
                .find_map(|k| doc.get(*k).and_then(|v| v.as_str()))
        });
        parse_ssl_client_options(body, server, &format!("source connector {connector:?}"))?;
    }
    if let Some(doc) = connector_doc {
        validate_mqtt_connector_tls(doc, connector, "source")?;
    }
    Ok(())
}

/// Parse MSSQL `ssl` and `trust_server_certificate` into `(trust_server_certificate, encryption_off)`.
/// Fails closed: `trust_server_certificate` defaults to `false`, and `ssl.certfile`/`keyfile` are refused.
pub(crate) fn parse_mssql_tls(
    doc: &serde_json::Value,
    context: &str,
) -> Result<(bool, bool), String> {
    let params = doc.get("parameters");
    let explicit_trust = doc
        .get("trust_server_certificate")
        .or_else(|| params.and_then(|p| p.get("trust_server_certificate")))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let ssl_val = doc
        .get("ssl")
        .or_else(|| params.and_then(|p| p.get("ssl")))
        .filter(|v| !v.is_null());
    let Some(ssl_val) = ssl_val else {
        return Ok((explicit_trust, false));
    };
    let ssl = ssl_val
        .as_object()
        .ok_or_else(|| format!("{context} field `ssl` must be an object"))?;
    for key in ["certfile", "keyfile"] {
        if ssl
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
        {
            return Err(format!(
                "{context} field `ssl.{key}` is not supported for kind `mssql`"
            ));
        }
    }
    let enable = match ssl.get("enable").filter(|v| !v.is_null()) {
        None => true,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| format!("{context} field `ssl.enable` must be a boolean"))?,
    };
    let verify_none = match ssl.get("verify").filter(|v| !v.is_null()) {
        None => false,
        Some(v) => match v
            .as_str()
            .ok_or_else(|| format!("{context} field `ssl.verify` must be a string"))?
            .trim()
        {
            "verify_peer" => false,
            "verify_none" => true,
            other => {
                return Err(format!(
                    "{context} field `ssl.verify` must be \"verify_peer\" or \"verify_none\": {other:?}"
                ));
            }
        },
    };
    Ok((verify_none || explicit_trust, !enable))
}

/// Validate MQTT/Sparkplug/OLTP connector TLS and return an HTTP 400 response on error.
pub(crate) fn check_mqtt_tls(
    canonical_kind: &str,
    doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Option<axum::response::Response> {
    let ctx = format!("connector {connector:?} ({context})");
    let res = match canonical_kind {
        "mqtt_bridge" | "sparkplug_b" => validate_mqtt_connector_tls(doc, connector, context),
        "pgsql" | "mysql" | "oracle" => parse_ssl_client_options(doc, None, &ctx).map(|_| ()),
        "mssql" => parse_mssql_tls(doc, &ctx).map(|_| ()),
        _ => Ok(()),
    };
    if let Err(msg) = res {
        use axum::response::IntoResponse as _;
        return Some(crate::errors::ApiError::BadRequest(msg).into_response());
    }
    None
}
