//! SSRF request-filter guard for connector targets.
//!
//! Checks a connector's target host against the stored
//! [`broker_config::SsrfConf`] policy (`allow_cidrs`, `deny_cidrs`,
//! `deny_hosts`). Management-plane only: called from connector create and
//! update before the target is stored or activated. Publish and deliver
//! never touch this module.

use broker_config::SsrfConf;
use std::net::{IpAddr, ToSocketAddrs};

/// True when `host` is permitted by the SSRF request-filter policy.
///
/// When `ssrf.enable` is false, filtering is off and every host is
/// allowed. When enabled:
/// - the host string is matched against `deny_hosts` (case-insensitive,
///   one trailing dot ignored on each side, `*.name` matches the
///   subdomains of `name` but not `name` itself); a match denies even
///   when the address is in `allow_cidrs`;
/// - an IP-literal host is allowed only when it falls inside
///   `allow_cidrs` (if non-empty) and not inside `deny_cidrs`;
///   `allow_cidrs` is checked before `deny_cidrs`, so an allow entry
///   overrides a deny entry;
/// - a non-IP name is resolved to IP addresses before the CIDR check;
///   the target is denied when any resolved address is denied, and it is
///   denied with fail-closed when the name does not resolve or the
///   lookup fails.
pub fn is_target_allowed(host: &str, ssrf: &SsrfConf) -> bool {
    is_target_allowed_with_resolver(host, ssrf, resolve_host)
}

fn is_target_allowed_with_resolver<F>(host: &str, ssrf: &SsrfConf, resolve: F) -> bool
where
    F: FnOnce(&str) -> Option<Vec<IpAddr>>,
{
    if !ssrf.enable {
        return true;
    }
    if host_matches_deny_hosts(host, &ssrf.deny_hosts) {
        return false;
    }
    match host.parse::<IpAddr>() {
        Ok(ip) => ip_allowed(ip, ssrf),
        Err(_) => {
            let Some(addrs) = resolve(host) else {
                // Fail closed: an unresolvable name or a DNS error
                // denies the target.
                return false;
            };
            if addrs.is_empty() {
                return false;
            }
            addrs.iter().all(|addr| ip_allowed(*addr, ssrf))
        }
    }
}

/// True when `host` matches an entry of `deny_hosts`. The match ignores
/// case and ignores one trailing dot on each side. A bare entry `name`
/// matches only `name`; an entry `*.name` matches every subdomain of
/// `name` but not `name` itself.
fn host_matches_deny_hosts(host: &str, deny_hosts: &[String]) -> bool {
    let host = strip_trailing_dot(host).to_ascii_lowercase();
    for entry in deny_hosts {
        let entry = strip_trailing_dot(entry).to_ascii_lowercase();
        if let Some(suffix) = entry.strip_prefix("*.") {
            // `*.name` matches subdomains of `name`: the host ends in
            // `.name` with at least one subdomain label, so `name`
            // itself never matches.
            let marker = format!(".{suffix}");
            if host.len() > marker.len() && host.ends_with(&marker) {
                return true;
            }
        } else if host == entry {
            return true;
        }
    }
    false
}

/// One trailing dot, if present: `name.` and `name` compare equal.
fn strip_trailing_dot(host: &str) -> &str {
    host.strip_suffix('.').unwrap_or(host)
}

/// True when `ip` is permitted by the CIDR half of the policy.
///
/// `allow_cidrs` is evaluated before `deny_cidrs`: an address in
/// `allow_cidrs` is accepted even when it is also in `deny_cidrs`. When
/// `allow_cidrs` is empty every address passes the allow half.
fn ip_allowed(ip: IpAddr, ssrf: &SsrfConf) -> bool {
    // `allow_cidrs` is evaluated before `deny_cidrs`: an address in
    // `allow_cidrs` is accepted even when it is also in `deny_cidrs`.
    if !ssrf.allow_cidrs.is_empty() {
        return ssrf.allow_cidrs.iter().any(|cidr| ip_in_cidr(ip, cidr));
    }
    if ssrf.deny_cidrs.iter().any(|cidr| ip_in_cidr(ip, cidr)) {
        return false;
    }
    true
}

/// Resolve a non-IP target name to the IP addresses the system resolver
/// returns for it. One blocking lookup per connector create or update,
/// on the management plane only: never on the publish or deliver path.
/// A lookup failure returns `None` and the caller fails closed.
fn resolve_host(host: &str) -> Option<Vec<IpAddr>> {
    let Ok(addrs) = (host, 0u16).to_socket_addrs() else {
        return None;
    };
    let addrs: Vec<IpAddr> = addrs.map(|addr| addr.ip()).collect();
    if addrs.is_empty() {
        return None;
    }
    Some(addrs)
}

/// Whether `ip` falls within the CIDR range `cidr` (e.g. `10.0.0.0/8`).
fn ip_in_cidr(ip: IpAddr, cidr: &str) -> bool {
    let Some((addr_str, prefix_str)) = cidr.trim().split_once('/') else {
        return false;
    };
    let Ok(cidr_ip) = addr_str.trim().parse::<IpAddr>() else {
        return false;
    };
    let Ok(prefix) = prefix_str.trim().parse::<u8>() else {
        return false;
    };
    let ip = match (ip, cidr_ip) {
        (IpAddr::V6(v6), IpAddr::V4(_)) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => return false,
        },
        _ => ip,
    };
    match (ip, cidr_ip) {
        (IpAddr::V4(ip), IpAddr::V4(cidr_ip)) => {
            if prefix > 32 {
                return false;
            }
            if prefix == 0 {
                return true;
            }
            let shift = 32 - u32::from(prefix);
            ip.to_bits().wrapping_shr(shift) == cidr_ip.to_bits().wrapping_shr(shift)
        }
        (IpAddr::V6(ip), IpAddr::V6(cidr_ip)) => {
            if prefix > 128 {
                return false;
            }
            if prefix == 0 {
                return true;
            }
            let shift = (128 - u128::from(prefix)) as u32;
            ip.to_bits().wrapping_shr(shift) == cidr_ip.to_bits().wrapping_shr(shift)
        }
        _ => false,
    }
}

/// True when `ip` is a link-local metadata address (`169.254.0.0/16`,
/// `fe80::/10`, or IPv4-mapped IPv6 `::ffff:169.254.0.0/112`).
pub fn is_link_local_metadata(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => {
            (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_link_local())
        }
    }
}

/// Extract the host (or IP literal) from a probe target string (`host`,
/// `host:port`, `[ipv6]:port`, or `scheme://[userinfo@]host[:port]/path`).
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

fn ip_in_allow_cidrs(ip: IpAddr, ssrf: &SsrfConf) -> bool {
    !ssrf.allow_cidrs.is_empty() && ssrf.allow_cidrs.iter().any(|cidr| ip_in_cidr(ip, cidr))
}

/// Validate a probe target string (`host`, `host:port`, or URL) against the
/// active SSRF policy before dialing.
///
/// Link-local metadata addresses (`169.254.0.0/16`, `fe80::/10`, and
/// `::ffff:169.254.0.0/112`) are always blocked on probe dials unless
/// explicitly permitted in `ssrf.allow_cidrs`, even when `ssrf.enable` is
/// false. When `ssrf.enable` is true, [`is_target_allowed`] is also enforced.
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

/// Validate every address a multi-host driver may dial. Checking only the
/// first bootstrap address would let a later entry bypass the policy.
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

/// Dial target of one action health probe. A bare host reads port 80.
/// A bare `https://` host reads port 443, the scheme default port. A
/// value that already carries a port dials as given.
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
}
