//! SSRF guard.
//!
//! Without this, anyone hitting `/crawl` could ask us to fetch
//! `http://169.254.169.254/` (AWS metadata), `http://localhost:5432`, internal
//! databases, k8s services, etc. The guard runs at enqueue time so bad URLs
//! never even reach a worker.
//!
//! Two layers:
//!   1. URL shape check: scheme must be http(s); host must be present.
//!   2. DNS resolution + IP block list. Catches DNS-rebinding-style inputs
//!      where the hostname is public but resolves to a private IP.
//!
//! Bypass via `ALLOW_PRIVATE_TARGETS=true` for local development.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use thiserror::Error;
use tokio::net::lookup_host;
use url::Url;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SsrfError {
    #[error("invalid url")]
    InvalidUrl,
    #[error("scheme {0} not allowed (use http or https)")]
    BadScheme(String),
    #[error("missing host")]
    MissingHost,
    #[error("dns resolution failed: {0}")]
    DnsFailed(String),
    #[error("target ip {0} is in a blocked range")]
    BlockedIp(IpAddr),
}

/// Validate that `url_str` is a safe public target.
/// `allow_private` short-circuits all checks (dev mode).
pub async fn validate_target(url_str: &str, allow_private: bool) -> Result<(), SsrfError> {
    let url = Url::parse(url_str).map_err(|_| SsrfError::InvalidUrl)?;

    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(SsrfError::BadScheme(scheme.to_owned()));
    }

    let host = url.host_str().ok_or(SsrfError::MissingHost)?;
    if host.is_empty() {
        return Err(SsrfError::MissingHost);
    }

    if allow_private {
        return Ok(());
    }

    // If the host is itself an IP literal, check it directly without DNS.
    if let Ok(ip) = host.parse::<IpAddr>() {
        return check_ip(ip);
    }

    // Resolve and check every IP. lookup_host needs a port; pick by scheme.
    let port = url
        .port_or_known_default()
        .unwrap_or(if scheme == "https" { 443 } else { 80 });
    let target = format!("{host}:{port}");
    let addrs = lookup_host(&target)
        .await
        .map_err(|e| SsrfError::DnsFailed(e.to_string()))?;
    let mut any = false;
    for sa in addrs {
        any = true;
        check_ip(sa.ip())?;
    }
    if !any {
        return Err(SsrfError::DnsFailed("no address records".into()));
    }
    Ok(())
}

fn check_ip(ip: IpAddr) -> Result<(), SsrfError> {
    if is_blocked(ip) {
        Err(SsrfError::BlockedIp(ip))
    } else {
        Ok(())
    }
}

pub fn is_blocked(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4),
        IpAddr::V6(v6) => is_blocked_v6(v6),
    }
}

fn is_blocked_v4(ip: Ipv4Addr) -> bool {
    if ip.is_loopback() // 127.0.0.0/8
        || ip.is_private() // 10/8, 172.16/12, 192.168/16
        || ip.is_link_local() // 169.254/16 — includes AWS metadata
        || ip.is_unspecified() // 0.0.0.0
        || ip.is_broadcast() // 255.255.255.255
        || ip.is_multicast() // 224.0.0.0/4
        || ip.is_documentation()
    {
        return true;
    }
    // Carrier-grade NAT: 100.64.0.0/10 (RFC 6598)
    let oct = ip.octets();
    if oct[0] == 100 && (64..=127).contains(&oct[1]) {
        return true;
    }
    // Reserved
    if oct[0] == 0 || oct[0] >= 240 {
        return true;
    }
    false
}

fn is_blocked_v6(ip: Ipv6Addr) -> bool {
    if ip.is_loopback() // ::1
        || ip.is_unspecified() // ::
        || ip.is_multicast()
    // ff00::/8
    {
        return true;
    }
    let segs = ip.segments();
    // Unique local: fc00::/7
    if (segs[0] & 0xfe00) == 0xfc00 {
        return true;
    }
    // Link local: fe80::/10
    if (segs[0] & 0xffc0) == 0xfe80 {
        return true;
    }
    // IPv4-mapped: ::ffff:0:0/96 — re-check the embedded v4
    if segs[0] == 0
        && segs[1] == 0
        && segs[2] == 0
        && segs[3] == 0
        && segs[4] == 0
        && segs[5] == 0xffff
    {
        let v4 = Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            (segs[6] & 0xff) as u8,
            (segs[7] >> 8) as u8,
            (segs[7] & 0xff) as u8,
        );
        return is_blocked_v4(v4);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v4(s: &str) -> IpAddr {
        IpAddr::V4(s.parse().unwrap())
    }
    fn v6(s: &str) -> IpAddr {
        IpAddr::V6(s.parse().unwrap())
    }

    #[test]
    fn blocks_loopback_and_unspecified() {
        assert!(is_blocked(v4("127.0.0.1")));
        assert!(is_blocked(v4("127.5.5.5")));
        assert!(is_blocked(v4("0.0.0.0")));
        assert!(is_blocked(v6("::1")));
        assert!(is_blocked(v6("::")));
    }

    #[test]
    fn blocks_private_ipv4() {
        assert!(is_blocked(v4("10.0.0.5")));
        assert!(is_blocked(v4("172.16.0.1")));
        assert!(is_blocked(v4("172.31.255.255")));
        assert!(is_blocked(v4("192.168.1.1")));
    }

    #[test]
    fn blocks_link_local_aws_metadata() {
        assert!(is_blocked(v4("169.254.169.254")));
        assert!(is_blocked(v4("169.254.0.1")));
    }

    #[test]
    fn blocks_cgnat_and_reserved_v4() {
        assert!(is_blocked(v4("100.64.0.1")));
        assert!(is_blocked(v4("100.127.255.255")));
        assert!(is_blocked(v4("240.0.0.1")));
        assert!(is_blocked(v4("255.255.255.255")));
    }

    #[test]
    fn allows_public_v4() {
        assert!(!is_blocked(v4("1.1.1.1")));
        assert!(!is_blocked(v4("8.8.8.8")));
        assert!(!is_blocked(v4("142.250.190.78"))); // google
    }

    #[test]
    fn blocks_private_v6() {
        assert!(is_blocked(v6("fc00::1")));
        assert!(is_blocked(v6("fd00::1")));
        assert!(is_blocked(v6("fe80::1")));
    }

    #[test]
    fn blocks_v4_mapped_v6() {
        assert!(is_blocked(v6("::ffff:127.0.0.1")));
        assert!(is_blocked(v6("::ffff:169.254.169.254")));
        assert!(!is_blocked(v6("::ffff:1.1.1.1")));
    }

    #[tokio::test]
    async fn validate_rejects_bad_scheme() {
        let err = validate_target("file:///etc/passwd", false)
            .await
            .unwrap_err();
        assert!(matches!(err, SsrfError::BadScheme(_)));
    }

    #[tokio::test]
    async fn validate_rejects_invalid_url() {
        let err = validate_target("not a url", false).await.unwrap_err();
        assert_eq!(err, SsrfError::InvalidUrl);
    }

    #[tokio::test]
    async fn validate_rejects_ip_literal_in_url() {
        let err = validate_target("http://127.0.0.1/x", false)
            .await
            .unwrap_err();
        assert!(matches!(err, SsrfError::BlockedIp(_)));

        let err = validate_target("http://169.254.169.254/latest/meta-data/", false)
            .await
            .unwrap_err();
        assert!(matches!(err, SsrfError::BlockedIp(_)));
    }

    #[tokio::test]
    async fn validate_rejects_bracketed_ipv6_loopback() {
        let err = validate_target("http://[::1]/", false).await.unwrap_err();
        assert!(matches!(err, SsrfError::BlockedIp(_)));
    }

    #[tokio::test]
    async fn validate_allow_private_bypasses_checks() {
        validate_target("http://127.0.0.1/x", true).await.unwrap();
        validate_target("http://10.0.0.5/", true).await.unwrap();
    }

    #[tokio::test]
    async fn validate_resolves_localhost_to_loopback_and_blocks() {
        // localhost → 127.0.0.1 in any standard environment.
        let err = validate_target("http://localhost/", false)
            .await
            .unwrap_err();
        assert!(matches!(err, SsrfError::BlockedIp(_)));
    }
}
