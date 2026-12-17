//! SSRF guard for network-target connector create and update targets.
//! Management-plane only: called from the connector handlers before a
//! target is stored or activated. Publish and deliver never touch this
//! module.

use broker_config::SsrfConf;
use broker_rules::ssrf_guard::is_target_allowed;

/// Connector fields that can carry a network target host, URL, broker list,
/// or connection string at top level or inside `parameters`.
const TARGET_HOST_KEYS: &[&str] = &[
    "url",
    "endpoint",
    "endpoint_url",
    "endpoints",
    "base_url",
    "service_url",
    "uri",
    "mqtt_url",
    "broker_address",
    "broker",
    "server",
    "servers",
    "bootstrap_servers",
    "bootstrap_hosts",
    "contact_points",
    "connection_string",
    "host",
    "fe_host",
    "iot_hub_name",
    "hub_name",
];

/// Returns the first target host in `body` refused by `ssrf`, so the
/// handler can name it in the 400 response. Applies to all network-target
/// connector types on both create and update.
pub(crate) fn refused_target(body: &serde_json::Value, ssrf: &SsrfConf) -> Option<String> {
    extract_target_hosts(body)
        .into_iter()
        .find(|host| !is_target_allowed(host, ssrf))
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

/// Parse one raw URL, authority, or `host[:port]` item and return its
/// host component without any port.
fn extract_host_from_item(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(parsed) = reqwest::Url::parse(trimmed) {
        if let Some(host) = parsed.host_str() {
            if !host.is_empty() {
                return Some(host.to_string());
            }
        }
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
        .unwrap_or(clean)
        .split('#')
        .next()
        .unwrap_or(clean);
    if authority.is_empty() {
        return None;
    }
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
    if host.is_empty() {
        None
    } else {
        Some(host)
    }
}

/// Extract target hosts from a single raw string value, resolving secret
/// references and supporting URLs, comma-separated host lists, and
/// semicolon-delimited key-value connection strings.
fn extract_hosts_from_str(raw: &str, hosts: &mut Vec<String>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    let candidate = if broker_config::secrets::is_secret_ref(trimmed) {
        let resolved = broker_connectors::resolve_field_secret(trimmed);
        if resolved.trim().is_empty() {
            return;
        }
        resolved.trim().to_string()
    } else {
        trimmed.to_string()
    };
    if reqwest::Url::parse(&candidate).is_err()
        && candidate.contains(';')
        && candidate.contains('=')
    {
        let mut found = false;
        for part in candidate.split(';') {
            let Some((k, v)) = part.split_once('=') else {
                continue;
            };
            let key = k.trim().to_ascii_lowercase();
            if matches!(
                key.as_str(),
                "endpoint" | "hostname" | "host" | "server" | "data source" | "address"
            ) {
                let first = v.split(',').next().unwrap_or(v).trim();
                if let Some(host) = extract_host_from_item(first) {
                    hosts.push(host);
                    found = true;
                }
            }
        }
        if found {
            return;
        }
    }
    for item in candidate.split(',') {
        if let Some(host) = extract_host_from_item(item) {
            hosts.push(host);
        }
    }
}

fn extract_hosts_from_value(val: &serde_json::Value, hosts: &mut Vec<String>) {
    match val {
        serde_json::Value::String(s) => extract_hosts_from_str(s, hosts),
        serde_json::Value::Array(items) => {
            for item in items {
                if let Some(s) = item.as_str() {
                    extract_hosts_from_str(s, hosts);
                }
            }
        }
        _ => {}
    }
}

fn collect_object_hosts(obj: &serde_json::Map<String, serde_json::Value>, hosts: &mut Vec<String>) {
    for key in TARGET_HOST_KEYS {
        if let Some(val) = obj.get(*key) {
            extract_hosts_from_value(val, hosts);
        }
    }
    if let Some(serde_json::Value::Object(params)) = obj.get("parameters") {
        collect_object_hosts(params, hosts);
    }
}

/// Extract all target hosts (without port) from a connector document's
/// top-level and nested `parameters.*` network target fields.
pub(crate) fn extract_target_hosts(body: &serde_json::Value) -> Vec<String> {
    let mut hosts = Vec::new();
    if let Some(obj) = body.as_object() {
        collect_object_hosts(obj, &mut hosts);
    }
    hosts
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
    use serde_json::json;

    #[test]
    fn extracts_top_level_and_nested_network_target_keys() {
        let cases = [
            (
                json!({"bootstrap_hosts": "169.254.169.254:9092"}),
                "169.254.169.254",
            ),
            (
                json!({"connection_string": "postgresql://root:pw@169.254.169.254:5432/db"}),
                "169.254.169.254",
            ),
            (
                json!({"connection_string": "Endpoint=sb://169.254.169.254/;SharedAccessKeyName=k"}),
                "169.254.169.254",
            ),
            (
                json!({"connection_string": "Server=169.254.169.254,1433;Database=master;"}),
                "169.254.169.254",
            ),
            (
                json!({"base_url": "http://169.254.169.254:8080/api"}),
                "169.254.169.254",
            ),
            (
                json!({"contact_points": ["1.2.3.4:9042", "169.254.169.254:9042"]}),
                "169.254.169.254",
            ),
            (
                json!({"endpoints": ["http://169.254.169.254:8081"]}),
                "169.254.169.254",
            ),
            (
                json!({"service_url": "pulsar://169.254.169.254:6650"}),
                "169.254.169.254",
            ),
            (json!({"fe_host": "169.254.169.254"}), "169.254.169.254"),
            (
                json!({"parameters": {"bootstrap_hosts": "169.254.169.254:9092"}}),
                "169.254.169.254",
            ),
            (
                json!({"parameters": {"connection_string": "mongodb://u:p@169.254.169.254:27017"}}),
                "169.254.169.254",
            ),
            (
                json!({"parameters": {"endpoints": ["http://169.254.169.254:8081"]}}),
                "169.254.169.254",
            ),
            (json!({"broker": "169.254.169.254:1883"}), "169.254.169.254"),
            (
                json!({"parameters": {"broker": "169.254.169.254:1883"}}),
                "169.254.169.254",
            ),
            (
                json!({"iot_hub_name": "169.254.169.254:8883"}),
                "169.254.169.254",
            ),
            (
                json!({"hub_name": "169.254.169.254:8883"}),
                "169.254.169.254",
            ),
        ];
        let ssrf = SsrfConf::default();
        for (doc, expected) in cases {
            let hosts = extract_target_hosts(&doc);
            assert!(
                hosts.iter().any(|h| h == expected),
                "expected {expected} in {hosts:?} for {doc}"
            );
            assert_eq!(
                refused_target(&doc, &ssrf).as_deref(),
                Some(expected),
                "expected SSRF refusal for {doc}"
            );
        }
    }

    #[test]
    fn allows_public_target_under_default_policy() {
        let ssrf = SsrfConf::default();
        let doc = json!({
            "broker": "1.2.3.4:1883",
            "iot_hub_name": "1.2.3.4:8883",
            "parameters": {
                "bootstrap_hosts": "1.2.3.4:9092",
                "base_url": "https://1.2.3.4:443/v1"
            }
        });
        assert_eq!(refused_target(&doc, &ssrf), None);
    }

    #[test]
    fn webhook_template_cannot_change_destination_host() {
        let dynamic_host = json!({"url": "http://${topic}:8080/hook"});
        assert!(validate_webhook_target(&dynamic_host, "webhook").is_err());
        let path_template = json!({"url": "https://example.com/ingest/${topic}"});
        assert!(validate_webhook_target(&path_template, "webhook").is_ok());
    }
}
