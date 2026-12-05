//! SSRF guard for HTTP and MQTT connector create/update targets.
//! Management-plane only: called from the connector handlers before a
//! target is stored or activated. Publish and deliver never touch this
//! module.

use broker_config::SsrfConf;
use broker_rules::ssrf_guard::is_target_allowed;

/// True when the connector document's target is refused by the stored
/// SSRF request-filter policy: HTTP or MQTT kind, a usable target
/// present, and the target denied. Returns the denied host so the
/// handler can name it in the 400 response. A missing target is not
/// refused here.
pub(crate) fn refused_target(
    body: &serde_json::Value,
    conn_type: &str,
    ssrf: &SsrfConf,
) -> Option<String> {
    if !matches!(conn_type, "webhook" | "mqtt") {
        return None;
    }
    let host = extract_target_host(body)?;
    if is_target_allowed(&host, ssrf) {
        return None;
    }
    Some(host)
}

/// Reject webhook targets that can change their destination after the
/// management-plane SSRF check, including topic templates in the host.
pub(crate) fn validate_webhook_target(
    body: &serde_json::Value,
    conn_type: &str,
) -> Result<(), String> {
    if !matches!(conn_type, "webhook" | "http") {
        return Ok(());
    }
    for key in ["url", "endpoint", "endpoint_url"] {
        let Some(raw) = body.get(key).and_then(|value| value.as_str()) else {
            continue;
        };
        if raw.trim().is_empty() {
            continue;
        }
        let resolved = broker_connectors::resolve_field_secret(raw);
        if resolved.trim().is_empty() {
            return Err(format!("field `{key}` resolves to an empty webhook URL"));
        }
        broker_connectors::validate_webhook_url_template(resolved.trim())
            .map_err(|error| format!("field `{key}`: {error}"))?;
    }
    Ok(())
}

/// Extract the target host (without port) from a connector document's
/// target fields. Returns the first usable host found. HTTP/S URL fields
/// (`url`, `endpoint`, `endpoint_url`) are parsed as URLs; MQTT and plain
/// host fields (`mqtt_url`, `broker_address`, `server`, `host`) are
/// split on `://`, `@`, `/`, `?` and then stripped of any port.
pub(crate) fn extract_target_host(body: &serde_json::Value) -> Option<String> {
    // HTTP/S URL fields: parse as a URL and read the host.
    for key in ["url", "endpoint", "endpoint_url"] {
        let Some(s) = body.get(key).and_then(|v| v.as_str()) else {
            continue;
        };
        let trimmed = s.trim();
        if trimmed.is_empty() {
            continue;
        }
        let candidate = if broker_config::secrets::is_secret_ref(trimmed) {
            let resolved = broker_connectors::resolve_field_secret(trimmed);
            if resolved.trim().is_empty() {
                continue;
            }
            resolved.trim().to_string()
        } else {
            trimmed.to_string()
        };
        if let Ok(parsed) = reqwest::Url::parse(&candidate) {
            if matches!(parsed.scheme(), "http" | "https") {
                if let Some(host) = parsed.host_str() {
                    if !host.is_empty() {
                        return Some(host.to_string());
                    }
                }
            }
        }
    }
    // MQTT and plain host:port fields.
    for key in ["mqtt_url", "broker_address", "server", "host"] {
        let Some(s) = body.get(key).and_then(|v| v.as_str()) else {
            continue;
        };
        let candidate = broker_connectors::resolve_field_secret(s);
        let trimmed = if candidate.is_empty() {
            s.trim()
        } else {
            candidate.trim()
        };
        if trimmed.is_empty() {
            continue;
        }
        let mut clean = trimmed;
        if let Some((_, rest)) = clean.split_once("://") {
            clean = rest;
        }
        let authority = clean
            .split('@')
            .next_back()
            .unwrap_or(clean)
            .split('/')
            .next()
            .unwrap_or(clean)
            .split('?')
            .next()
            .unwrap_or(clean);
        if authority.is_empty() {
            continue;
        }
        // Strip port: bracketed IPv6 [addr]:port or host:port.
        let host = if authority.starts_with('[') {
            authority
                .split(']')
                .next()
                .unwrap_or(authority)
                .trim_start_matches('[')
                .to_string()
        } else if authority.contains(':') {
            authority
                .rsplit_once(':')
                .map(|(host, _port)| host)
                .unwrap_or(authority)
                .to_string()
        } else {
            authority.to_string()
        };
        if !host.is_empty() {
            return Some(host);
        }
    }
    None
}

/// True when the connector document's target differs from the stored
/// document's target. The comparison is on the extracted host, so any
/// target field the guard reads counts: `url`/`endpoint`/`endpoint_url`
/// for HTTP and `server`/`mqtt_url`/`broker_address`/`host` for MQTT. A
/// target missing on both sides counts as unchanged.
///
/// `PUT /api/v5/connectors/{id}` runs the SSRF check only when this is
/// true: an enable toggle or any other field change on the same target
/// answers as before, even when the stored target is now denied.
pub(crate) fn target_changed(body: &serde_json::Value, stored: &serde_json::Value) -> bool {
    extract_target_host(body) != extract_target_host(stored)
}

/// Validate bootstrap host lists on `kafka_consumer` probes against the SSRF guard.
pub(crate) fn check_kafka_probe_ssrf(
    kind: &str,
    body: &serde_json::Value,
    ssrf: &SsrfConf,
) -> Result<(), String> {
    if kind != "kafka_consumer" {
        return Ok(());
    }
    let Some(bootstrap) = body
        .get("bootstrap_hosts")
        .or_else(|| body.get("bootstrap_servers"))
        .or_else(|| body.get("servers"))
        .and_then(|value| value.as_str())
    else {
        return Ok(());
    };
    broker_rules::ssrf_guard::validate_probe_target_list(bootstrap, ssrf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(url: Option<&str>, server: Option<&str>) -> serde_json::Value {
        let mut body = serde_json::Map::new();
        if let Some(url) = url {
            body.insert(
                "url".to_string(),
                serde_json::Value::String(url.to_string()),
            );
        }
        if let Some(server) = server {
            body.insert(
                "server".to_string(),
                serde_json::Value::String(server.to_string()),
            );
        }
        serde_json::Value::Object(body)
    }

    #[test]
    fn same_target_is_unchanged() {
        let stored = doc(Some("http://1.2.3.4:8080"), None);
        let body = doc(Some("http://1.2.3.4:8080"), None);
        assert!(!target_changed(&body, &stored));
    }

    #[test]
    fn changed_target_is_changed() {
        let stored = doc(Some("http://1.2.3.4:8080"), None);
        let body = doc(Some("http://127.0.0.1:8080"), None);
        assert!(target_changed(&body, &stored));
    }

    #[test]
    fn mqtt_server_change_is_changed() {
        let stored = doc(None, Some("1.2.3.4:1883"));
        let body = doc(None, Some("127.0.0.1:1883"));
        assert!(target_changed(&body, &stored));
    }

    #[test]
    fn missing_target_on_both_sides_is_unchanged() {
        let stored = serde_json::json!({"type": "webhook"});
        let body = serde_json::json!({"type": "webhook", "enable": false});
        assert!(!target_changed(&body, &stored));
    }

    #[test]
    fn webhook_template_cannot_change_destination_host() {
        let dynamic_host = doc(Some("http://${topic}:8080/hook"), None);
        assert!(validate_webhook_target(&dynamic_host, "webhook").is_err());
        let path_template = doc(Some("https://example.com/ingest/${topic}"), None);
        assert!(validate_webhook_target(&path_template, "webhook").is_ok());
    }
}
