//! Shared SSRF host and IP policy evaluation helpers.
//!
//! Evaluates target hosts and resolved IP addresses against [`SsrfConf`].
//! Management-plane and connector connect-time code share these rules.
//! Publish and deliver hot paths do not call this module.

use crate::SsrfConf;
use std::net::{IpAddr, ToSocketAddrs};

/// True when `host` is allowed by the SSRF policy.
///
/// Filtering is off when `ssrf.enable` is false.
/// When enabled, `deny_hosts` denies first even if `allow_cidrs` matches.
/// Non-IP names resolve via the system resolver and fail closed on error.
#[must_use]
pub fn is_target_allowed(host: &str, ssrf: &SsrfConf) -> bool {
    is_target_allowed_with_resolver(host, ssrf, resolve_host)
}

/// Evaluate `host` against `ssrf` using a caller-supplied DNS resolver.
///
/// The target is denied if the resolver fails or returns no addresses.
/// Every resolved address must pass [`ip_allowed`].
#[must_use]
pub fn is_target_allowed_with_resolver<F>(host: &str, ssrf: &SsrfConf, resolve: F) -> bool
where
    F: FnOnce(&str) -> Option<Vec<IpAddr>>,
{
    if !ssrf.enable {
        return true;
    }
    let normalized = strip_brackets(host.trim());
    if normalized.is_empty() {
        return false;
    }
    if host_matches_deny_hosts(normalized, &ssrf.deny_hosts) {
        return false;
    }
    match normalized.parse::<IpAddr>() {
        Ok(ip) => ip_allowed(ip, ssrf),
        Err(_) => {
            let Some(addrs) = resolve(normalized) else {
                return false;
            };
            if addrs.is_empty() {
                return false;
            }
            addrs.iter().all(|addr| ip_allowed(*addr, ssrf))
        }
    }
}

/// True when `host` matches an entry in `deny_hosts`.
///
/// Comparison ignores ASCII case and one trailing dot on each side.
/// A wildcard `*.name` matches subdomains of `name`, not `name` itself.
#[must_use]
pub fn host_matches_deny_hosts(host: &str, deny_hosts: &[String]) -> bool {
    let host = strip_trailing_dot(strip_brackets(host.trim())).to_ascii_lowercase();
    for entry in deny_hosts {
        let entry = strip_trailing_dot(entry.trim()).to_ascii_lowercase();
        if let Some(suffix) = entry.strip_prefix("*.") {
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

/// True when `ip` is permitted by the CIDR rules in `ssrf`.
///
/// Filtering is off when `ssrf.enable` is false.
/// Non-empty `allow_cidrs` takes precedence over `deny_cidrs`.
#[must_use]
pub fn ip_allowed(ip: IpAddr, ssrf: &SsrfConf) -> bool {
    if !ssrf.enable {
        return true;
    }
    if !ssrf.allow_cidrs.is_empty() {
        return ssrf.allow_cidrs.iter().any(|cidr| ip_in_cidr(ip, cidr));
    }
    !ssrf.deny_cidrs.iter().any(|cidr| ip_in_cidr(ip, cidr))
}

/// True when `ip` falls within at least one entry of `ssrf.allow_cidrs`.
#[must_use]
pub fn ip_in_allow_cidrs(ip: IpAddr, ssrf: &SsrfConf) -> bool {
    !ssrf.allow_cidrs.is_empty() && ssrf.allow_cidrs.iter().any(|cidr| ip_in_cidr(ip, cidr))
}

/// True when `ip` is a link-local metadata address.
///
/// Covers `169.254.0.0/16`, `fe80::/10`, and `::ffff:169.254.0.0/112`.
#[must_use]
pub fn is_link_local_metadata(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => {
            (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_link_local())
        }
    }
}

/// Resolve a hostname to IP addresses using the system resolver.
///
/// Returns `None` when resolution fails or yields no addresses.
#[must_use]
pub fn resolve_host(host: &str) -> Option<Vec<IpAddr>> {
    let Ok(addrs) = (host, 0u16).to_socket_addrs() else {
        return None;
    };
    let addrs: Vec<IpAddr> = addrs.map(|addr| addr.ip()).collect();
    if addrs.is_empty() {
        return None;
    }
    Some(addrs)
}

/// True when `ip` falls inside the CIDR block `cidr`.
///
/// IPv4-mapped IPv6 addresses are matched against IPv4 CIDRs.
#[must_use]
pub fn ip_in_cidr(ip: IpAddr, cidr: &str) -> bool {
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

fn strip_trailing_dot(host: &str) -> &str {
    host.strip_suffix('.').unwrap_or(host)
}

fn strip_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}
