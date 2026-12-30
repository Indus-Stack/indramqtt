//! SSRF request-filter guard for connector targets.
//!
//! Checks a connector target host against [`broker_config::SsrfConf`].
//! Core IP and host rules delegate to [`broker_config::ssrf_policy`].
//! Management-plane only; publish and deliver never call this module.

use broker_config::ssrf_policy::{ip_in_allow_cidrs, resolve_host};
use broker_config::SsrfConf;
use std::net::IpAddr;

pub use broker_config::ssrf_policy::{
    host_matches_deny_hosts, ip_allowed, is_link_local_metadata, is_target_allowed,
};

#[cfg(test)]
use broker_config::ssrf_policy::is_target_allowed_with_resolver;

/// Extract the host or IP literal from a probe target string.
///
/// Accepts `host`, `host:port`, `[ipv6]:port`, and full URLs.
pub fn extract_probe_host(target: &str) -> Option<String> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.parse::<IpAddr>().is_ok() {
        return Some(trimmed.to_string());
    }
    let after_scheme = trimmed
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(trimmed);
    let authority = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or(after_scheme)
        .split('@')
        .next_back()
        .unwrap_or(after_scheme);
    if authority.is_empty() {
        return None;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let host = rest.split(']').next()?.trim();
        return (!host.is_empty()).then(|| host.to_string());
    }
    if authority.parse::<IpAddr>().is_ok() {
        return Some(authority.to_string());
    }
    if let Some((host, _port)) = authority.rsplit_once(':') {
        let host = host.trim();
        return (!host.is_empty()).then(|| host.to_string());
    }
    Some(authority.to_string())
}

/// Validate a probe target string against the active SSRF policy.
///
/// Link-local metadata addresses are always denied unless in `allow_cidrs`.
/// When `ssrf.enable` is true, [`is_target_allowed`] also applies.
pub fn validate_probe_target(target: &str, ssrf: &SsrfConf) -> Result<(), String> {
    let host =
        extract_probe_host(target).ok_or_else(|| "probe target is empty or invalid".to_string())?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_link_local_metadata(ip) && !ip_in_allow_cidrs(ip, ssrf) {
            return Err(format!(
                "probe target {host} is denied: link-local metadata address"
            ));
        }
    } else if let Some(addrs) = resolve_host(&host) {
        if addrs
            .iter()
            .any(|ip| is_link_local_metadata(*ip) && !ip_in_allow_cidrs(*ip, ssrf))
        {
            return Err(format!(
                "probe target {host} is denied: link-local metadata address"
            ));
        }
    }
    if ssrf.enable && !is_target_allowed(&host, ssrf) {
        return Err(format!(
            "probe target {host} is denied by the SSRF request-filter policy"
        ));
    }
    Ok(())
}

/// Resolve `target` once, validate every resolved address against the active
/// SSRF policy (and link-local metadata rules), and return the pinned `IpAddr`
/// so callers connect without a second DNS lookup.
pub fn resolve_and_validate_probe_target(target: &str, ssrf: &SsrfConf) -> Result<IpAddr, String> {
    let host =
        extract_probe_host(target).ok_or_else(|| "probe target is empty or invalid".to_string())?;
    let host_unbracketed = host.trim_matches(|c| c == '[' || c == ']');
    if ssrf.enable
        && broker_config::ssrf_policy::host_matches_deny_hosts(host_unbracketed, &ssrf.deny_hosts)
    {
        return Err(format!(
            "probe target {host} is denied by the SSRF request-filter policy"
        ));
    }
    let addrs: Vec<IpAddr> = if let Ok(ip) = host_unbracketed.parse::<IpAddr>() {
        vec![ip]
    } else {
        let resolved = resolve_host(host_unbracketed)
            .ok_or_else(|| format!("probe target {host} could not be resolved"))?;
        if resolved.is_empty() {
            return Err(format!("probe target {host} resolved to no addresses"));
        }
        resolved
    };
    for ip in &addrs {
        if is_link_local_metadata(*ip) && !ip_in_allow_cidrs(*ip, ssrf) {
            return Err(format!(
                "probe target {host} is denied: link-local metadata address"
            ));
        }
        if ssrf.enable && !ip_allowed(*ip, ssrf) {
            return Err(format!(
                "probe target {host} is denied by the SSRF request-filter policy"
            ));
        }
    }
    Ok(addrs[0])
}

/// Validate every address in a comma-separated bootstrap list.
pub fn validate_probe_target_list(targets: &str, ssrf: &SsrfConf) -> Result<(), String> {
    if targets.trim().is_empty() {
        return Err("probe target list is empty".to_string());
    }
    for target in targets.split(',') {
        if target.trim().is_empty() {
            return Err("probe target list contains an empty address".to_string());
        }
        validate_probe_target(target, ssrf)?;
    }
    Ok(())
}

/// Build the `host:port` dial target for one action health probe.
pub fn probe_dial_target(target: &str) -> String {
    let trimmed = target.trim();
    if let Some(rest) = trimmed.strip_prefix("https://") {
        let host = rest.split('/').next().unwrap_or(rest);
        if host.contains(':') {
            host.to_string()
        } else {
            format!("{host}:443")
        }
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        let host = rest.split('/').next().unwrap_or(rest);
        if host.contains(':') {
            host.to_string()
        } else {
            format!("{host}:80")
        }
    } else if trimmed.contains(':') {
        trimmed.to_string()
    } else {
        format!("{trimmed}:80")
    }
}

/// Reject HTTP 3xx redirect status codes on probe requests.
pub fn check_probe_redirect(target: &str, status: u16) -> Result<(), String> {
    if (300..400).contains(&status) {
        return Err(format!(
            "search handshake to {target} refused redirect status {status}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_config::SsrfConf;

    fn ssrf(enable: bool) -> SsrfConf {
        SsrfConf {
            enable,
            ..Default::default()
        }
    }

    fn conf(
        enable: bool,
        deny_hosts: Vec<String>,
        allow_cidrs: Vec<String>,
        deny_cidrs: Vec<String>,
    ) -> SsrfConf {
        SsrfConf {
            enable,
            deny_hosts,
            allow_cidrs,
            deny_cidrs,
        }
    }

    #[test]
    fn filtering_off_allows_everything() {
        let conf = ssrf(false);
        assert!(is_target_allowed("127.0.0.1", &conf));
        assert!(is_target_allowed("metadata.google.internal", &conf));
        assert!(is_target_allowed("10.0.0.1", &conf));
    }

    #[test]
    fn probe_list_checks_later_bootstrap_hosts() {
        let conf = conf(
            true,
            Vec::new(),
            Vec::new(),
            vec!["127.0.0.0/8".to_string()],
        );
        assert!(validate_probe_target_list("192.0.2.1:9092,127.0.0.1:9092", &conf).is_err());
        assert!(validate_probe_target_list("192.0.2.1:9092,192.0.2.2:9092", &conf).is_ok());
    }

    fn public_ip_resolver(_host: &str) -> Option<Vec<IpAddr>> {
        Some(vec![IpAddr::V4(std::net::Ipv4Addr::new(93, 184, 216, 34))])
    }

    #[test]
    fn deny_hosts_blocks_named_host() {
        let conf = conf(
            true,
            vec!["blocked.internal".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed_with_resolver(
            "blocked.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(!is_target_allowed_with_resolver(
            "Blocked.Internal",
            &conf,
            public_ip_resolver
        ));
        assert!(!is_target_allowed_with_resolver(
            "blocked.internal.",
            &conf,
            public_ip_resolver
        ));
        assert!(is_target_allowed_with_resolver(
            "allowed.example",
            &conf,
            public_ip_resolver
        ));
    }

    #[test]
    fn deny_hosts_ignores_one_trailing_dot() {
        let conf = conf(
            true,
            vec!["blocked.internal.".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed_with_resolver(
            "blocked.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(!is_target_allowed_with_resolver(
            "blocked.internal.",
            &conf,
            public_ip_resolver
        ));
        assert!(is_target_allowed_with_resolver(
            "allowed.example.",
            &conf,
            public_ip_resolver
        ));
    }

    #[test]
    fn deny_hosts_wildcard_matches_subdomains_only() {
        let conf = conf(
            true,
            vec!["*.blocked.internal".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed_with_resolver(
            "sub.blocked.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(!is_target_allowed_with_resolver(
            "a.b.blocked.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(!is_target_allowed_with_resolver(
            "SUB.Blocked.Internal",
            &conf,
            public_ip_resolver
        ));
        // A wildcard matches subdomains only, never the apex name or a bare IP literal.
        assert!(is_target_allowed_with_resolver(
            "blocked.internal.",
            &conf,
            public_ip_resolver
        ));
        assert!(is_target_allowed_with_resolver(
            "blocked.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(is_target_allowed_with_resolver(
            "1.2.3.4",
            &conf,
            public_ip_resolver
        ));
    }

    #[test]
    fn deny_hosts_exact_entry_matches_only_that_name() {
        let conf = conf(
            true,
            vec!["blocked.internal".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed_with_resolver(
            "blocked.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(!is_target_allowed_with_resolver(
            "BLOCKED.INTERNAL",
            &conf,
            public_ip_resolver
        ));
        assert!(!is_target_allowed_with_resolver(
            "blocked.internal.",
            &conf,
            public_ip_resolver
        ));
        assert!(is_target_allowed_with_resolver(
            "sub.blocked.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(is_target_allowed_with_resolver(
            "other.internal",
            &conf,
            public_ip_resolver
        ));
        assert!(is_target_allowed_with_resolver(
            "1.2.3.4",
            &conf,
            public_ip_resolver
        ));
    }

    #[test]
    fn deny_cidrs_blocks_private_ip() {
        let conf = ssrf(true);
        assert!(!is_target_allowed("10.0.0.1", &conf));
        assert!(!is_target_allowed("127.0.0.1", &conf));
        assert!(!is_target_allowed("172.16.0.1", &conf));
        assert!(!is_target_allowed("192.168.1.1", &conf));
        assert!(is_target_allowed("1.2.3.4", &conf));
    }

    #[test]
    fn allow_cidrs_restricts_to_allowed_range() {
        let conf = conf(true, Vec::new(), vec!["1.2.3.0/24".to_string()], Vec::new());
        assert!(is_target_allowed("1.2.3.4", &conf));
        assert!(!is_target_allowed("1.2.4.4", &conf));
        assert!(!is_target_allowed("10.0.0.1", &conf));
    }

    #[test]
    fn allow_cidrs_overrides_deny_cidrs() {
        let conf = conf(
            true,
            Vec::new(),
            vec!["127.0.0.2/32".to_string()],
            vec!["127.0.0.0/8".to_string()],
        );
        assert!(is_target_allowed("127.0.0.2", &conf));
        assert!(!is_target_allowed("127.0.0.1", &conf));
    }

    #[test]
    fn deny_cidrs_wins_when_not_allowed() {
        let conf = conf(
            true,
            Vec::new(),
            vec!["1.2.3.0/24".to_string()],
            vec!["10.0.0.0/8".to_string()],
        );
        assert!(!is_target_allowed("10.0.0.1", &conf));
    }

    #[test]
    fn ipv6_deny_cidrs_blocks_link_local() {
        let conf = ssrf(true);
        assert!(!is_target_allowed("fe80::1", &conf));
        assert!(!is_target_allowed("::1", &conf));
        assert!(is_target_allowed("2001:db8::1", &conf));
    }

    #[test]
    fn probe_blocks_link_local_metadata_even_when_ssrf_disabled() {
        let conf = ssrf(false);
        assert!(validate_probe_target("169.254.169.254:80", &conf).is_err());
        assert!(validate_probe_target("http://169.254.169.254/latest/meta-data", &conf).is_err());
        assert!(validate_probe_target("[fe80::1]:80", &conf).is_err());
        assert!(validate_probe_target("fe80::1", &conf).is_err());
        assert!(validate_probe_target("[::ffff:169.254.169.254]:80", &conf).is_err());
        assert!(validate_probe_target("127.0.0.1:8080", &conf).is_ok());
    }

    #[test]
    fn probe_allows_metadata_only_when_explicitly_in_allow_cidrs() {
        let conf = conf(
            false,
            Vec::new(),
            vec!["169.254.169.254/32".to_string()],
            Vec::new(),
        );
        assert!(validate_probe_target("169.254.169.254:80", &conf).is_ok());
        assert!(validate_probe_target("[::ffff:169.254.169.254]:80", &conf).is_ok());
        assert!(validate_probe_target("[fe80::1]:80", &conf).is_err());
    }

    #[test]
    fn probe_enforces_ssrf_policy_when_enabled() {
        let conf = ssrf(true);
        assert!(validate_probe_target("127.0.0.1:8080", &conf).is_err());
        assert!(validate_probe_target("10.0.0.1:1883", &conf).is_err());
        assert!(validate_probe_target("1.2.3.4:443", &conf).is_ok());
    }

    #[test]
    fn resolve_probe_target_preserves_bare_ipv6_address() {
        let conf = ssrf(false);
        let ip = resolve_and_validate_probe_target("2001:db8::1", &conf).expect("ipv6 resolves");
        assert_eq!(
            ip,
            std::net::IpAddr::V6("2001:db8::1".parse().expect("valid ipv6"))
        );
    }
}
