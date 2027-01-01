//! Connect-time SSRF DNS pinning and redirect guards for HTTP clients.
//!
//! Resolves target hostnames at connect time and validates every IP against
//! [`broker_config::SsrfConf`]. Re-validates every HTTP redirect hop before
//! following it. Management-plane probes and HTTP sinks share this module.

use broker_config::ssrf_policy::{
    host_matches_deny_hosts, ip_allowed, ip_in_allow_cidrs, is_link_local_metadata,
};
use broker_config::SsrfConf;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

/// Maximum redirect hops followed by guarded connector HTTP clients.
/// Reason: bounds redirect chains while permitting standard HTTP redirects.
pub const DEFAULT_MAX_REDIRECTS: usize = 5;

/// Optional custom DNS lookup callback for connect-time resolution tests.
pub type LookupFn = Arc<dyn Fn(&str) -> std::io::Result<Vec<IpAddr>> + Send + Sync>;

/// DNS resolver that validates every resolved IP against [`SsrfConf`].
///
/// Rejects the connection if any resolved address is denied or if DNS
/// returns no addresses.
#[derive(Clone)]
pub struct SsrfSafeResolver {
    ssrf: SsrfConf,
    block_link_local_metadata: bool,
    lookup: Option<LookupFn>,
}

impl SsrfSafeResolver {
    /// Create a connect-time resolver enforcing `ssrf`.
    #[must_use]
    pub fn new(ssrf: SsrfConf) -> Self {
        Self {
            ssrf,
            block_link_local_metadata: false,
            lookup: None,
        }
    }

    /// Create a connect-time resolver for probes.
    ///
    /// Blocks link-local metadata addresses even when `ssrf.enable` is false.
    #[must_use]
    pub fn for_probe(ssrf: SsrfConf) -> Self {
        Self {
            ssrf,
            block_link_local_metadata: true,
            lookup: None,
        }
    }

    /// Create a resolver backed by a custom lookup function.
    #[must_use]
    pub fn with_lookup(ssrf: SsrfConf, lookup: LookupFn) -> Self {
        Self {
            ssrf,
            block_link_local_metadata: false,
            lookup: Some(lookup),
        }
    }

    /// Enable link-local metadata blocking even when `ssrf.enable` is false.
    #[must_use]
    pub fn with_metadata_guard(mut self, enabled: bool) -> Self {
        self.block_link_local_metadata = enabled;
        self
    }

    /// Return the SSRF configuration enforced by this resolver.
    #[must_use]
    pub fn ssrf(&self) -> &SsrfConf {
        &self.ssrf
    }

    /// Resolve `host` and validate every returned address against policy.
    ///
    /// Returns validated socket addresses pinned to `port`. Fails closed
    /// when any address is denied or resolution returns no addresses.
    pub async fn resolve_and_validate(
        &self,
        host: &str,
        port: u16,
    ) -> std::io::Result<Vec<SocketAddr>> {
        let normalized = strip_brackets(host.trim());
        if normalized.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "SSRF target host is empty",
            ));
        }
        if self.ssrf.enable && host_matches_deny_hosts(normalized, &self.ssrf.deny_hosts) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("SSRF policy denied host {normalized}"),
            ));
        }
        if let Ok(ip) = normalized.parse::<IpAddr>() {
            validate_resolved_ip(ip, normalized, &self.ssrf, self.block_link_local_metadata)?;
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        let ips: Vec<IpAddr> = if let Some(lookup) = &self.lookup {
            lookup(normalized)?
        } else {
            tokio::net::lookup_host((normalized, port))
                .await?
                .map(|addr| addr.ip())
                .collect()
        };
        if ips.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AddrNotAvailable,
                format!("DNS returned no addresses for {normalized}"),
            ));
        }
        for ip in &ips {
            validate_resolved_ip(*ip, normalized, &self.ssrf, self.block_link_local_metadata)?;
        }
        Ok(ips
            .into_iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect())
    }
}

impl reqwest::dns::Resolve for SsrfSafeResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let resolver = self.clone();
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs = resolver.resolve_and_validate(&host, 0).await?;
            let iter: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

/// Validate an HTTP or HTTPS target URL before sending a request.
///
/// Checks scheme, `deny_hosts`, and IP-literal CIDR rules when enabled.
/// Hostname addresses are validated at connect time by [`SsrfSafeResolver`].
pub fn validate_http_url(url: &str, ssrf: &SsrfConf) -> std::result::Result<(), String> {
    if !ssrf.enable {
        return Ok(());
    }
    validate_url_inner(url, ssrf, false)
}

/// Build a redirect policy that validates every hop against `ssrf`.
///
/// Validates scheme, `deny_hosts`, and IP literals without blocking DNS on
/// async worker threads; hostname resolution and pinning run asynchronously
/// in [`SsrfSafeResolver`] at connect time.
/// Set `max_redirects` to `0` to stop on redirects without following them.
#[must_use]
pub fn redirect_policy(
    ssrf: SsrfConf,
    max_redirects: usize,
    block_link_local_metadata: bool,
) -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(move |attempt| {
        let target = attempt.url().as_str();
        if ssrf.enable || block_link_local_metadata {
            if let Err(reason) = validate_url_inner(target, &ssrf, block_link_local_metadata) {
                return attempt.error(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    reason,
                ));
            }
        }
        if max_redirects == 0 {
            return attempt.stop();
        }
        if attempt.previous().len() >= max_redirects {
            return attempt.error(std::io::Error::other(format!(
                "redirect limit ({max_redirects}) exceeded"
            )));
        }
        attempt.follow()
    })
}

/// Build a `reqwest::ClientBuilder` wired with [`SsrfSafeResolver`] and
/// [`redirect_policy`].
pub fn client_builder(
    ssrf: &SsrfConf,
    timeout: Option<Duration>,
    max_redirects: usize,
) -> reqwest::ClientBuilder {
    let resolver = Arc::new(SsrfSafeResolver::new(ssrf.clone()));
    client_builder_with_resolver(resolver, timeout, max_redirects)
}

/// Build a `reqwest::ClientBuilder` using a caller-supplied resolver.
pub fn client_builder_with_resolver(
    resolver: Arc<SsrfSafeResolver>,
    timeout: Option<Duration>,
    max_redirects: usize,
) -> reqwest::ClientBuilder {
    let mut builder = reqwest::Client::builder()
        .dns_resolver(Arc::clone(&resolver))
        .redirect(redirect_policy(
            resolver.ssrf.clone(),
            max_redirects,
            resolver.block_link_local_metadata,
        ));
    if let Some(limit) = timeout {
        builder = builder.timeout(limit);
    }
    builder
}

/// Build an SSRF-guarded HTTP client for connectors.
pub fn build_http_client(
    ssrf: &SsrfConf,
    timeout: Option<Duration>,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    client_builder(ssrf, timeout, DEFAULT_MAX_REDIRECTS).build()
}

/// Build an SSRF-guarded HTTP client for webhooks with redirects disabled.
///
/// Enforces `max_redirects = 0` unconditionally so disabling `ssrf.enable`
/// keeps the pre-existing no-redirect guard intact.
pub fn build_webhook_http_client(
    ssrf: &SsrfConf,
    timeout: Option<Duration>,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    client_builder(ssrf, timeout, 0).build()
}

/// Build a probe HTTP client that enforces `ssrf` and forbids redirects.
///
/// Loads PEM trust anchors from `SSL_CERT_FILE` when that variable is set.
/// Fails closed if client construction returns an error.
pub fn build_probe_http_client(
    ssrf: &SsrfConf,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    let resolver = Arc::new(SsrfSafeResolver::for_probe(ssrf.clone()));
    build_probe_http_client_with_resolver(resolver)
}

/// Build a probe HTTP client using a caller-supplied resolver.
///
/// Fails closed if client construction returns an error.
pub fn build_probe_http_client_with_resolver(
    resolver: Arc<SsrfSafeResolver>,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    let mut builder = client_builder_with_resolver(resolver, None, 0);
    if let Some(path) = std::env::var_os("SSL_CERT_FILE") {
        builder = builder.tls_built_in_root_certs(false);
        if let Ok(pem) = std::fs::read(path) {
            for cert in probe_certificates(&pem) {
                builder = builder.add_root_certificate(cert);
            }
        }
    }
    builder.build()
}

/// Resolve and dial an HTTP(S) URL via TCP with connect-time SSRF pinning.
///
/// Validates every resolved IP before dialing and connects to the pinned
/// address list so DNS cannot rebind between check and connect.
pub async fn probe_tcp_target(
    url: &str,
    timeout: Duration,
    ssrf: &SsrfConf,
) -> std::result::Result<(), String> {
    let resolver = SsrfSafeResolver::for_probe(ssrf.clone());
    probe_tcp_target_with_resolver(url, timeout, &resolver).await
}

/// Resolve and dial an HTTP(S) URL via TCP using a caller-supplied resolver.
pub async fn probe_tcp_target_with_resolver(
    url: &str,
    timeout: Duration,
    resolver: &SsrfSafeResolver,
) -> std::result::Result<(), String> {
    let parsed = reqwest::Url::parse(url.trim())
        .map_err(|error| format!("webhook url is invalid: {error}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("unsupported webhook scheme: {}", parsed.scheme()));
    }
    let host = parsed
        .host_str()
        .filter(|host| !host.is_empty())
        .ok_or_else(|| "webhook url has no host".to_string())?;
    let port = parsed.port_or_known_default().unwrap_or(80);
    let addrs = resolver
        .resolve_and_validate(host, port)
        .await
        .map_err(|error| error.to_string())?;
    let target = format!("{host}:{port}");
    match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(&addrs[..])).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(format!("Connection refused to {target}: {error}")),
        Err(_) => Err(format!("health check timed out for {target}")),
    }
}

/// Resolve and dial a `host:port` target via TCP with connect-time SSRF pinning.
///
/// Omits the target host and port from failure strings so runtime health
/// reasons do not expose internal addresses.
pub async fn probe_tcp_dial(
    dial: &str,
    timeout: Duration,
    ssrf: &SsrfConf,
) -> std::result::Result<(), String> {
    let addrs = resolve_dial_addrs(dial, ssrf).await?;
    match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(&addrs[..])).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(format!("connection refused: {error}")),
        Err(_) => Err("health check timed out".to_string()),
    }
}

/// Resolve and dial a `host:port` target via TCP with connect-time SSRF pinning.
///
/// Names the dial target and timeout duration in failure strings for probe
/// endpoints (`connectors_probe`, `actions_probe`).
pub async fn probe_tcp_reachable(
    dial: &str,
    timeout: Duration,
    ssrf: &SsrfConf,
) -> std::result::Result<(), String> {
    let addrs = resolve_dial_addrs(dial, ssrf).await?;
    match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(&addrs[..])).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(format!("Connection refused to {dial}: {error}")),
        Err(_) => Err(format!(
            "Connection to {dial} timed out after {}s",
            timeout.as_secs()
        )),
    }
}

async fn resolve_dial_addrs(
    dial: &str,
    ssrf: &SsrfConf,
) -> std::result::Result<Vec<SocketAddr>, String> {
    let (host, port) = split_host_port(dial)?;
    let resolver = SsrfSafeResolver::for_probe(ssrf.clone());
    resolver
        .resolve_and_validate(host, port)
        .await
        .map_err(|error| error.to_string())
}

fn validate_resolved_ip(
    ip: IpAddr,
    host: &str,
    ssrf: &SsrfConf,
    block_link_local_metadata: bool,
) -> std::io::Result<()> {
    if block_link_local_metadata && is_link_local_metadata(ip) && !ip_in_allow_cidrs(ip, ssrf) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("SSRF policy denied link-local metadata address {ip} for host {host}"),
        ));
    }
    if ssrf.enable && !ip_allowed(ip, ssrf) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("SSRF policy denied resolved address {ip} for host {host}"),
        ));
    }
    Ok(())
}

fn validate_url_inner(
    url: &str,
    ssrf: &SsrfConf,
    block_link_local_metadata: bool,
) -> std::result::Result<(), String> {
    let parsed = reqwest::Url::parse(url.trim())
        .map_err(|error| format!("SSRF target URL is invalid: {error}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("SSRF policy denied URL scheme {}", parsed.scheme()));
    }
    let host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| "SSRF target URL has no host".to_string())?;
    let normalized = strip_brackets(host.trim());
    if ssrf.enable && host_matches_deny_hosts(normalized, &ssrf.deny_hosts) {
        return Err(format!("SSRF policy denied host {normalized}"));
    }
    if let Ok(ip) = normalized.parse::<IpAddr>() {
        validate_resolved_ip(ip, normalized, ssrf, block_link_local_metadata)
            .map_err(|err| err.to_string())?;
    }
    Ok(())
}

fn probe_certificates(pem: &[u8]) -> Vec<reqwest::Certificate> {
    if let Ok(certs) = reqwest::Certificate::from_pem_bundle(pem) {
        return certs;
    }
    let text = String::from_utf8_lossy(pem);
    let mut certs = Vec::new();
    for section in text.split("-----BEGIN CERTIFICATE-----").skip(1) {
        let block = format!("-----BEGIN CERTIFICATE-----{section}");
        if let Ok(cert) = reqwest::Certificate::from_pem(block.as_bytes()) {
            certs.push(cert);
        }
    }
    certs
}

fn split_host_port(dial: &str) -> std::result::Result<(&str, u16), String> {
    let trimmed = dial.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        let (host, port_part) = rest
            .split_once("]:")
            .ok_or_else(|| format!("invalid dial target: {dial}"))?;
        let port = port_part
            .parse::<u16>()
            .map_err(|_| format!("invalid dial port in {dial}"))?;
        return Ok((host, port));
    }
    let (host, port_part) = trimmed
        .rsplit_once(':')
        .ok_or_else(|| format!("invalid dial target: {dial}"))?;
    let port = port_part
        .parse::<u16>()
        .map_err(|_| format!("invalid dial port in {dial}"))?;
    Ok((host, port))
}

fn strip_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}

/// Resolve `host:port` and validate every returned IP against `ssrf`.
///
/// Returns all validated literal socket addresses in resolution order for
/// pinning and fallback at connect time. Fails closed when any resolved
/// address is denied or DNS returns none.
pub async fn resolve_and_validate_ssrf(
    host: &str,
    port: u16,
    ssrf: &SsrfConf,
) -> std::result::Result<Vec<SocketAddr>, String> {
    let resolver = SsrfSafeResolver::new(ssrf.clone());
    let addrs = resolver
        .resolve_and_validate(host, port)
        .await
        .map_err(|err| format!("address policy denied target {host}:{port}: {err}"))?;
    if addrs.is_empty() {
        return Err(format!("DNS returned no addresses for {host}:{port}"));
    }
    Ok(addrs)
}

/// Format an error together with its nested source chain.
#[must_use]
pub fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}
