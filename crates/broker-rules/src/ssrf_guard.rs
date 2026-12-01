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
    if !ssrf.enable {
        return true;
    }
    if host_matches_deny_hosts(host, &ssrf.deny_hosts) {
        return false;
    }
    match host.parse::<IpAddr>() {
        Ok(ip) => ip_allowed(ip, ssrf),
        Err(_) => {
            let Some(addrs) = resolve_host(host) else {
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
    fn deny_hosts_blocks_named_host() {
        let conf = conf(
            true,
            vec!["blocked.internal".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed("blocked.internal", &conf));
        assert!(!is_target_allowed("Blocked.Internal", &conf));
        assert!(!is_target_allowed("blocked.internal.", &conf));
    }

    #[test]
    fn deny_hosts_ignores_one_trailing_dot() {
        let conf = conf(
            true,
            vec!["blocked.internal.".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed("blocked.internal", &conf));
        assert!(!is_target_allowed("blocked.internal.", &conf));
    }

    #[test]
    fn deny_hosts_wildcard_matches_subdomains_only() {
        let conf = conf(
            true,
            vec!["*.blocked.internal".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed("sub.blocked.internal", &conf));
        assert!(!is_target_allowed("a.b.blocked.internal", &conf));
        assert!(!is_target_allowed("SUB.Blocked.Internal", &conf));
        assert!(!is_target_allowed("blocked.internal.", &conf));
        // A name the wildcard does not match, and a bare IP literal, are
        // not denied by the host list.
        assert!(is_target_allowed("1.2.3.4", &conf));
    }

    #[test]
    fn deny_hosts_exact_entry_matches_only_that_name() {
        let conf = conf(
            true,
            vec!["blocked.internal".to_string()],
            Vec::new(),
            Vec::new(),
        );
        assert!(!is_target_allowed("blocked.internal", &conf));
        assert!(!is_target_allowed("BLOCKED.INTERNAL", &conf));
        assert!(!is_target_allowed("blocked.internal.", &conf));
        assert!(is_target_allowed("1.2.3.4", &conf));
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
}
