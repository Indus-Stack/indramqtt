//! Endpoint and TLS scheme resolution for Apache Doris and GreptimeDB
//! HTTP connectors.

/// Resolved Doris front-end endpoint settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DorisEndpoint {
    pub(crate) fe_host: String,
    pub(crate) http_port: u16,
    pub(crate) use_tls: bool,
}

/// Inspect the optional connector `ssl` object for HTTP connectors that
/// do not yet wire custom CA/client certificates.
///
/// Returns `Ok(Some(true | false))` when `ssl.enable` is set, `Ok(None)`
/// when absent, and `Err(...)` (mapped to HTTP 400) on invalid types or
/// unsupported custom certificate fields (`cacertfile`, `certfile`,
/// `keyfile`).
pub(crate) fn parse_http_ssl_enable(
    connector_doc: &serde_json::Value,
    context: &str,
) -> Result<Option<bool>, String> {
    let Some(ssl) = connector_doc.get("ssl") else {
        return Ok(None);
    };
    if ssl.is_null() {
        return Ok(None);
    }
    let Some(obj) = ssl.as_object() else {
        return Err(format!("{context} field `ssl` must be an object"));
    };
    let enable = match obj.get("enable") {
        None => None,
        Some(value) if value.is_null() => None,
        Some(value) => match value.as_bool() {
            Some(flag) => Some(flag),
            None => {
                return Err(format!("{context} field `ssl.enable` must be a boolean"));
            }
        },
    };
    for field in ["cacertfile", "certfile", "keyfile"] {
        if let Some(value) = obj.get(field) {
            let present = match value {
                serde_json::Value::Null => false,
                serde_json::Value::String(text) => !text.trim().is_empty(),
                _ => true,
            };
            if present {
                return Err(format!(
                    "{context} field `ssl.{field}` is not supported by this HTTP transport"
                ));
            }
        }
    }
    Ok(enable)
}

fn split_host_port(authority: &str) -> (&str, Option<u16>) {
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some((host, after)) = rest.split_once(']') {
            let port = after
                .strip_prefix(':')
                .and_then(|p| p.trim().parse::<u16>().ok());
            return (host.trim(), port);
        }
    }
    if let Some((host, port_str)) = authority.split_once(':') {
        let port = port_str.trim().parse::<u16>().ok();
        (host.trim(), port)
    } else {
        (authority.trim(), None)
    }
}

/// Resolve the Doris front-end host, port, and TLS scheme from `server`,
/// `http_port`/`port`, and `ssl`.
pub(crate) fn resolve_doris_endpoint(
    raw_server: &str,
    connector_doc: &serde_json::Value,
    context: &str,
) -> Result<DorisEndpoint, String> {
    let ssl_enable = parse_http_ssl_enable(connector_doc, context)?;
    let trimmed = raw_server.trim();
    let (scheme_tls, no_scheme) = if let Some((scheme, rest)) = trimmed.split_once("://") {
        match scheme.to_ascii_lowercase().as_str() {
            "https" => (Some(true), rest),
            "http" => (Some(false), rest),
            other => {
                return Err(format!(
                    "{context} unsupported server scheme {other:?}: use `http` or `https`"
                ));
            }
        }
    } else {
        (None, trimmed)
    };
    match (scheme_tls, ssl_enable) {
        (Some(false), Some(true)) => {
            return Err(format!(
                "{context} conflicting server scheme `http://` with `ssl.enable: true`"
            ));
        }
        (Some(true), Some(false)) => {
            return Err(format!(
                "{context} conflicting server scheme `https://` with `ssl.enable: false`"
            ));
        }
        _ => {}
    }
    let use_tls = scheme_tls.or(ssl_enable).unwrap_or(false);
    let authority = no_scheme.split('/').next().unwrap_or("").trim();
    let (host, server_port) = split_host_port(authority);
    if host.is_empty() {
        return Err(format!("{context} is missing required field: server"));
    }
    let default_port = if use_tls { 443 } else { 8030 };
    let http_port = connector_doc
        .get("http_port")
        .or_else(|| connector_doc.get("port"))
        .and_then(|value| value.as_u64())
        .map(|port| port as u16)
        .or(server_port)
        .unwrap_or(default_port);
    Ok(DorisEndpoint {
        fe_host: host.to_string(),
        http_port,
        use_tls,
    })
}

/// Resolve one GreptimeDB HTTP endpoint from optional `server` and
/// optional `ssl.enable`.
///
/// - Omitted/empty `server` defaults to `http://127.0.0.1:4000` (or
///   `https://127.0.0.1:4000` when `ssl.enable` is true).
/// - Bare hostnames default to port `4000` (GreptimeDB HTTP port).
/// - Explicit `http://` / `https://` schemes and ports are preserved
///   verbatim unless they conflict with `ssl.enable`.
pub(crate) fn greptimedb_endpoint_with_ssl(
    raw_server: Option<&str>,
    ssl_enable: Option<bool>,
) -> Result<String, String> {
    let raw = raw_server.map(str::trim).filter(|value| !value.is_empty());
    let Some(raw) = raw else {
        let scheme = if ssl_enable == Some(true) {
            "https"
        } else {
            "http"
        };
        return Ok(format!("{scheme}://127.0.0.1:4000"));
    };
    if let Some((scheme, _)) = raw.split_once("://") {
        return match scheme.to_ascii_lowercase().as_str() {
            "http" => {
                if ssl_enable == Some(true) {
                    Err(
                        "greptimedb conflicting server scheme `http://` with `ssl.enable: true`"
                            .to_string(),
                    )
                } else {
                    Ok(raw.to_string())
                }
            }
            "https" => {
                if ssl_enable == Some(false) {
                    Err(
                        "greptimedb conflicting server scheme `https://` with `ssl.enable: false`"
                            .to_string(),
                    )
                } else {
                    Ok(raw.to_string())
                }
            }
            other => Err(format!(
                "greptimedb unsupported server scheme {other:?}: use `http` or `https`"
            )),
        };
    }
    let scheme = if ssl_enable == Some(true) {
        "https"
    } else {
        "http"
    };
    let (authority, suffix) = match raw.find('/') {
        Some(idx) => (&raw[..idx], &raw[idx..]),
        None => (raw, ""),
    };
    let has_port = if authority.starts_with('[') {
        authority.contains("]:")
    } else {
        authority.contains(':')
    };
    if has_port {
        Ok(format!("{scheme}://{raw}"))
    } else {
        Ok(format!("{scheme}://{authority}:4000{suffix}"))
    }
}

/// Resolve GreptimeDB HTTP endpoint from connector JSON (`server` + `ssl`).
pub(crate) fn resolve_greptimedb_endpoint(
    raw_server: Option<&str>,
    connector_doc: &serde_json::Value,
    context: &str,
) -> Result<String, String> {
    let ssl_enable = parse_http_ssl_enable(connector_doc, context)?;
    crate::v5::action_sinks::greptimedb_endpoint(raw_server, ssl_enable)
        .map_err(|err| format!("{context}: {err}"))
}

/// Resolve and validate a Redis `redis://` or `rediss://` URL from
/// connector settings, rejecting multi-server lists, conflicting
/// `ssl.enable`, and unsupported custom PEM fields.
pub(crate) fn resolve_redis_url(
    raw_servers: &str,
    default_db: u64,
    username: Option<&str>,
    password: Option<&str>,
    connector_doc: &serde_json::Value,
    connector: &str,
    context: &str,
) -> Result<String, String> {
    let ssl_enable = parse_http_ssl_enable(connector_doc, context)?;
    let trimmed = raw_servers.trim();
    if trimmed.contains(',') {
        return Err(format!(
            "connector {connector:?} field `servers` supports one host:port only ({context})"
        ));
    }
    let (scheme_tls, rest) = if let Some((scheme, after)) = trimmed.split_once("://") {
        match scheme.to_ascii_lowercase().as_str() {
            "rediss" => (Some(true), after),
            "redis" => (Some(false), after),
            other => {
                return Err(format!(
                    "connector {connector:?} unsupported scheme {other:?} ({context})"
                ));
            }
        }
    } else {
        (None, trimmed)
    };
    if matches!(
        (scheme_tls, ssl_enable),
        (Some(false), Some(true)) | (Some(true), Some(false))
    ) {
        return Err(format!(
            "connector {connector:?} conflicting server scheme and `ssl.enable` ({context})"
        ));
    }
    let scheme = if scheme_tls.or(ssl_enable).unwrap_or(false) {
        "rediss"
    } else {
        "redis"
    };
    let (auth_part, path_db) = match rest.split_once('/') {
        Some((a, db)) if !db.is_empty() => (a.trim(), Some(db.trim())),
        Some((a, _)) => (a.trim(), None),
        None => (rest.trim(), None),
    };
    let hostport = auth_part.rsplit_once('@').map_or(auth_part, |(_, hp)| hp);
    let (host, port) = if hostport.starts_with('[') {
        match hostport.split_once(']') {
            Some((h, after)) => (
                format!("{h}]"),
                after.strip_prefix(':').unwrap_or("6379").trim(),
            ),
            None => (hostport.to_string(), "6379"),
        }
    } else {
        match hostport.rsplit_once(':') {
            Some((h, p)) => (h.trim().to_string(), p.trim()),
            None => (hostport.to_string(), "6379"),
        }
    };
    if host.is_empty() {
        return Err(format!(
            "connector {connector:?} is missing required field: servers ({context})"
        ));
    }
    let port: u16 = port.parse().map_err(|_| {
        format!("connector {connector:?} field `servers` holds a bad port ({context})")
    })?;
    let database = match path_db {
        Some(db) => db.parse::<u64>().map_err(|_| {
            format!("connector {connector:?} field `servers` holds a bad database ({context})")
        })?,
        None => default_db,
    };
    let base = format!("{scheme}://{host}:{port}/{database}");
    super::url_escape::apply_credentials(&base, username, password)
}
