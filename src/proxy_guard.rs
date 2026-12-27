use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;
use std::time::Duration;

use thiserror::Error;

use crate::telegram::validate_socks5_proxy;

pub const DEFAULT_EGRESS_CHECK_TIMEOUT_SECS: u64 = 5;
pub const MIN_EGRESS_CHECK_TIMEOUT_SECS: u64 = 1;
pub const MAX_EGRESS_CHECK_TIMEOUT_SECS: u64 = 30;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProxyGuardError {
    #[error("TELEGRAM_MCP_PROXY is required when TELEGRAM_MCP_REQUIRE_PROXY is enabled")]
    MissingRequiredProxy,
    #[error("TELEGRAM_MCP_PROXY is set but empty; refusing fail-open direct connection")]
    EmptyProxy,
    #[error("TELEGRAM_MCP_PROXY is invalid: {0}")]
    InvalidProxy(String),
    #[error(
        "double-proxying detected: native TELEGRAM_MCP_PROXY is active alongside proxychains ({details}); unset LD_PRELOAD/PROXYCHAINS_CONF_FILE or disable TELEGRAM_MCP_FORBID_DOUBLE_PROXY"
    )]
    DoubleProxyConflict { details: String },
    #[error("invalid forbidden egress IP/CIDR entry '{0}'")]
    InvalidForbiddenIp(String),
    #[error("invalid egress check URL '{0}': expected http:// or https:// URL")]
    InvalidCheckUrl(String),
    #[error(
        "TELEGRAM_MCP_EGRESS_CHECK_URLS is required when TELEGRAM_MCP_FORBIDDEN_EGRESS_IPS is configured"
    )]
    MissingCheckUrlsForForbiddenIps,
    #[error("proxy egress preflight check failed for {url}: {reason}")]
    EgressCheckFailed { url: String, reason: String },
    #[error(
        "proxy egress IP {observed} matches forbidden rule {matched_rule}; refusing MTProto connection"
    )]
    EgressIpForbidden { observed: IpAddr, matched_rule: String },
    #[error("proxy egress preflight check observed no IP addresses; refusing fail-open connection")]
    EmptyEgressObservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoubleProxyConflict {
    pub ld_preload: Option<String>,
    pub proxychains_conf: Option<String>,
}

impl DoubleProxyConflict {
    pub fn summary(&self) -> String {
        let mut parts = Vec::new();
        if let Some(preload) = &self.ld_preload {
            parts.push(format!("LD_PRELOAD={preload}"));
        }
        if let Some(conf) = &self.proxychains_conf {
            parts.push(format!("PROXYCHAINS_CONF_FILE={conf}"));
        }
        parts.join(", ")
    }
}

/// Detects simultaneous native SOCKS5 (`TELEGRAM_MCP_PROXY`) and `proxychains` (`LD_PRELOAD` /
/// `PROXYCHAINS_CONF_FILE`) double-proxying.
pub fn detect_double_proxy_conflict(
    proxy: Option<&str>,
    ld_preload: Option<&str>,
    proxychains_conf: Option<&str>,
) -> Option<DoubleProxyConflict> {
    let has_native_proxy = proxy.is_some_and(|v| !v.trim().is_empty());
    if !has_native_proxy {
        return None;
    }
    let preload_match = ld_preload
        .map(str::trim)
        .filter(|v| !v.is_empty() && v.to_ascii_lowercase().contains("proxychains"))
        .map(ToOwned::to_owned);
    let conf_match = proxychains_conf
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToOwned::to_owned);
    if preload_match.is_none() && conf_match.is_none() {
        return None;
    }
    Some(DoubleProxyConflict { ld_preload: preload_match, proxychains_conf: conf_match })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpRange {
    V4 { network: u32, prefix_len: u8 },
    V6 { network: u128, prefix_len: u8 },
}

impl IpRange {
    pub fn parse(raw: &str) -> Result<Self, ProxyGuardError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ProxyGuardError::InvalidForbiddenIp(raw.to_string()));
        }
        if let Some((ip_part, prefix_part)) = trimmed.split_once('/') {
            let ip = IpAddr::from_str(ip_part.trim())
                .map_err(|_| ProxyGuardError::InvalidForbiddenIp(trimmed.to_string()))?;
            let prefix_len = prefix_part
                .trim()
                .parse::<u8>()
                .map_err(|_| ProxyGuardError::InvalidForbiddenIp(trimmed.to_string()))?;
            match ip {
                IpAddr::V4(v4) => {
                    if prefix_len > 32 {
                        return Err(ProxyGuardError::InvalidForbiddenIp(trimmed.to_string()));
                    }
                    let mask = v4_mask(prefix_len);
                    Ok(Self::V4 { network: u32::from(v4) & mask, prefix_len })
                },
                IpAddr::V6(v6) => {
                    if prefix_len > 128 {
                        return Err(ProxyGuardError::InvalidForbiddenIp(trimmed.to_string()));
                    }
                    // Canonicalize exact IPv4-mapped IPv6 `/128` rules to V4 `/32`
                    if prefix_len == 128
                        && let Some(v4) = v6.to_ipv4_mapped()
                    {
                        return Ok(Self::V4 { network: u32::from(v4), prefix_len: 32 });
                    }
                    let mask = v6_mask(prefix_len);
                    Ok(Self::V6 { network: u128::from(v6) & mask, prefix_len })
                },
            }
        } else {
            let ip = IpAddr::from_str(trimmed)
                .map_err(|_| ProxyGuardError::InvalidForbiddenIp(trimmed.to_string()))?;
            match canonicalize_ip(ip) {
                IpAddr::V4(v4) => Ok(Self::V4 { network: u32::from(v4), prefix_len: 32 }),
                IpAddr::V6(v6) => Ok(Self::V6 { network: u128::from(v6), prefix_len: 128 }),
            }
        }
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        let canonical = canonicalize_ip(ip);
        match (*self, canonical) {
            (Self::V4 { network, prefix_len }, IpAddr::V4(v4)) => {
                (u32::from(v4) & v4_mask(prefix_len)) == network
            },
            (Self::V6 { network, prefix_len }, IpAddr::V6(v6)) => {
                (u128::from(v6) & v6_mask(prefix_len)) == network
            },
            (Self::V6 { network, prefix_len }, IpAddr::V4(v4)) => {
                let mapped = v4.to_ipv6_mapped();
                (u128::from(mapped) & v6_mask(prefix_len)) == network
            },
            (Self::V4 { .. }, IpAddr::V6(_)) => false,
        }
    }
}

impl fmt::Display for IpRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::V4 { network, prefix_len } => {
                let addr = Ipv4Addr::from(network);
                if prefix_len == 32 { write!(f, "{addr}") } else { write!(f, "{addr}/{prefix_len}") }
            },
            Self::V6 { network, prefix_len } => {
                let addr = Ipv6Addr::from(network);
                if prefix_len == 128 {
                    write!(f, "{addr}")
                } else {
                    write!(f, "{addr}/{prefix_len}")
                }
            },
        }
    }
}

fn canonicalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
    }
}

fn v4_mask(prefix_len: u8) -> u32 {
    if prefix_len == 0 { 0 } else { u32::MAX.checked_shl(32 - u32::from(prefix_len)).unwrap_or(0) }
}

fn v6_mask(prefix_len: u8) -> u128 {
    if prefix_len == 0 {
        0
    } else {
        u128::MAX.checked_shl(128 - u32::from(prefix_len)).unwrap_or(0)
    }
}

pub fn parse_forbidden_egress_entries(raw: &str) -> Result<Vec<IpRange>, ProxyGuardError> {
    let mut rules = Vec::new();
    for token in raw.split(|c: char| c == ',' || c == ';' || c.is_whitespace()) {
        let trimmed = token.trim();
        if trimmed.is_empty() {
            continue;
        }
        rules.push(IpRange::parse(trimmed)?);
    }
    Ok(rules)
}

pub fn parse_egress_check_urls(raw: &str) -> Result<Vec<String>, ProxyGuardError> {
    let mut urls = Vec::new();
    for token in raw.split(|c: char| c == ',' || c == ';' || c.is_whitespace()) {
        let trimmed = token.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = reqwest::Url::parse(trimmed)
            .map_err(|_| ProxyGuardError::InvalidCheckUrl(trimmed.to_string()))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(ProxyGuardError::InvalidCheckUrl(trimmed.to_string()));
        }
        urls.push(parsed.to_string());
    }
    Ok(urls)
}

pub fn clamp_egress_timeout_secs(raw: Option<u64>) -> u64 {
    raw.unwrap_or(DEFAULT_EGRESS_CHECK_TIMEOUT_SECS)
        .clamp(MIN_EGRESS_CHECK_TIMEOUT_SECS, MAX_EGRESS_CHECK_TIMEOUT_SECS)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyEgressGuardConfig {
    pub forbidden_ips: Vec<IpRange>,
    pub check_urls: Vec<String>,
    pub timeout_secs: u64,
}

impl Default for ProxyEgressGuardConfig {
    fn default() -> Self {
        Self {
            forbidden_ips: Vec::new(),
            check_urls: Vec::new(),
            timeout_secs: DEFAULT_EGRESS_CHECK_TIMEOUT_SECS,
        }
    }
}

impl ProxyEgressGuardConfig {
    pub fn is_active(&self) -> bool {
        !self.check_urls.is_empty()
    }

    pub fn validate(&self) -> Result<(), ProxyGuardError> {
        if !self.forbidden_ips.is_empty() && self.check_urls.is_empty() {
            return Err(ProxyGuardError::MissingCheckUrlsForForbiddenIps);
        }
        for url in &self.check_urls {
            let parsed = reqwest::Url::parse(url)
                .map_err(|_| ProxyGuardError::InvalidCheckUrl(url.clone()))?;
            if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
                return Err(ProxyGuardError::InvalidCheckUrl(url.clone()));
            }
        }
        Ok(())
    }
}

pub fn parse_egress_ip_body(body: &str) -> Result<IpAddr, ProxyGuardError> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Err(ProxyGuardError::EmptyEgressObservation);
    }
    if let Ok(ip) = IpAddr::from_str(trimmed) {
        return Ok(canonicalize_ip(ip));
    }
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(trimmed) {
        for key in ["ip", "origin", "address"] {
            if let Some(raw_ip) = value.get(key).and_then(|v| v.as_str()) {
                let candidate = raw_ip.trim();
                if let Ok(ip) = IpAddr::from_str(candidate) {
                    return Ok(canonicalize_ip(ip));
                }
            }
        }
    }
    Err(ProxyGuardError::EgressCheckFailed {
        url: "<response-body>".to_string(),
        reason: "response did not contain a valid IPv4/IPv6 address".to_string(),
    })
}

pub fn evaluate_egress_ips(
    observed: &[IpAddr],
    forbidden: &[IpRange],
) -> Result<(), ProxyGuardError> {
    if observed.is_empty() {
        return Err(ProxyGuardError::EmptyEgressObservation);
    }
    for &ip in observed {
        let canonical = canonicalize_ip(ip);
        for rule in forbidden {
            if rule.contains(canonical) {
                return Err(ProxyGuardError::EgressIpForbidden {
                    observed: canonical,
                    matched_rule: rule.to_string(),
                });
            }
        }
    }
    Ok(())
}

pub fn build_socks5h_proxy_url(proxy: &str) -> Result<String, ProxyGuardError> {
    let trimmed = proxy.trim();
    if trimmed.is_empty() {
        return Err(ProxyGuardError::EmptyProxy);
    }
    let authority = validate_socks5_proxy(trimmed)
        .map_err(|err| ProxyGuardError::InvalidProxy(err.to_string()))?;
    Ok(format!("socks5h://{authority}"))
}

/// Performs a fail-closed egress IPv4/IPv6 preflight strictly through the configured SOCKS5 proxy
/// (with remote DNS via `socks5h://` and `.no_proxy()` so ambient env proxies can never interfere).
pub async fn verify_proxy_egress(
    proxy: &str,
    guard: &ProxyEgressGuardConfig,
) -> Result<Vec<IpAddr>, ProxyGuardError> {
    guard.validate()?;
    if !guard.is_active() {
        return Ok(Vec::new());
    }
    let socks5h_url = build_socks5h_proxy_url(proxy)?;
    let reqwest_proxy = reqwest::Proxy::all(&socks5h_url)
        .map_err(|err| ProxyGuardError::InvalidProxy(err.to_string()))?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .proxy(reqwest_proxy)
        .timeout(Duration::from_secs(clamp_egress_timeout_secs(Some(guard.timeout_secs))))
        .build()
        .map_err(|err| ProxyGuardError::InvalidProxy(err.to_string()))?;

    let mut observed = Vec::with_capacity(guard.check_urls.len());
    for url in &guard.check_urls {
        let response = client
            .get(url)
            .send()
            .await
            .map_err(|err| ProxyGuardError::EgressCheckFailed {
                url: url.clone(),
                reason: err.to_string(),
            })?;
        if !response.status().is_success() {
            return Err(ProxyGuardError::EgressCheckFailed {
                url: url.clone(),
                reason: format!("HTTP {}", response.status().as_u16()),
            });
        }
        let body = response.text().await.map_err(|err| ProxyGuardError::EgressCheckFailed {
            url: url.clone(),
            reason: err.to_string(),
        })?;
        let ip = parse_egress_ip_body(&body).map_err(|err| match err {
            ProxyGuardError::EgressCheckFailed { reason, .. } => {
                ProxyGuardError::EgressCheckFailed { url: url.clone(), reason }
            },
            other => other,
        })?;
        observed.push(ip);
    }

    evaluate_egress_ips(&observed, &guard.forbidden_ips)?;
    Ok(observed)
}

/// Defense-in-depth fail-closed guard invoked before every MTProto startup & reconnect.
pub async fn enforce_connect_proxy_policy(
    proxy: Option<&str>,
    require_proxy: bool,
    egress_guard: Option<&ProxyEgressGuardConfig>,
) -> Result<Option<String>, ProxyGuardError> {
    let guard_configured = egress_guard
        .is_some_and(|g| g.is_active() || !g.forbidden_ips.is_empty());

    let Some(raw_proxy) = proxy else {
        if require_proxy || guard_configured {
            return Err(ProxyGuardError::MissingRequiredProxy);
        }
        return Ok(None);
    };

    let trimmed = raw_proxy.trim();
    if trimmed.is_empty() {
        return Err(ProxyGuardError::EmptyProxy);
    }
    let _authority = validate_socks5_proxy(trimmed)
        .map_err(|err| ProxyGuardError::InvalidProxy(err.to_string()))?;

    if let Some(guard) = egress_guard
        && (guard.is_active() || !guard.forbidden_ips.is_empty())
    {
        verify_proxy_egress(trimmed, guard).await?;
    }

    Ok(Some(trimmed.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    proptest! {
        #[test]
        fn pbt_ipv4_exact_and_mapped_ipv6_always_match_and_distinct_ips_do_not(
            a in any::<[u8; 4]>(),
            b in any::<[u8; 4]>(),
        ) {
            let ip_a = Ipv4Addr::from(a);
            let ip_b = Ipv4Addr::from(b);
            let rule = IpRange::parse(&ip_a.to_string()).expect("valid ipv4 rule");

            prop_assert!(rule.contains(IpAddr::V4(ip_a)));
            prop_assert!(rule.contains(IpAddr::V6(ip_a.to_ipv6_mapped())));
            prop_assert_eq!(rule.contains(IpAddr::V4(ip_b)), a == b);
            prop_assert_eq!(rule.contains(IpAddr::V6(ip_b.to_ipv6_mapped())), a == b);

            let zero_cidr = IpRange::parse("0.0.0.0/0").expect("v4 /0");
            prop_assert!(zero_cidr.contains(IpAddr::V4(ip_a)));
            prop_assert!(zero_cidr.contains(IpAddr::V6(ip_a.to_ipv6_mapped())));
        }

        #[test]
        fn pbt_ipv6_exact_and_cidr_prefix_invariants(
            octets in any::<[u8; 16]>(),
            prefix in 0u8..=128u8,
        ) {
            let ip = Ipv6Addr::from(octets);
            let cidr = IpRange::parse(&format!("{ip}/{prefix}")).expect("valid v6 cidr");
            prop_assert!(cidr.contains(IpAddr::V6(ip)));

            let exact = IpRange::parse(&ip.to_string()).expect("valid exact v6");
            prop_assert!(exact.contains(IpAddr::V6(ip)));
        }

        #[test]
        fn pbt_parse_egress_ip_body_roundtrips_plain_and_json(
            v4 in any::<[u8; 4]>(),
            v6 in any::<[u8; 16]>(),
        ) {
            let addr4 = IpAddr::V4(Ipv4Addr::from(v4));
            prop_assert_eq!(parse_egress_ip_body(&format!("  {addr4}\n")).unwrap(), addr4);
            prop_assert_eq!(
                parse_egress_ip_body(&format!(r#"{{"ip":"{addr4}"}}"#)).unwrap(),
                addr4
            );
            prop_assert_eq!(
                parse_egress_ip_body(&format!(r#"{{"origin":"{addr4}"}}"#)).unwrap(),
                addr4
            );

            let addr6 = IpAddr::V6(Ipv6Addr::from(v6));
            let expected6 = canonicalize_ip(addr6);
            prop_assert_eq!(parse_egress_ip_body(&addr6.to_string()).unwrap(), expected6);
            prop_assert_eq!(
                parse_egress_ip_body(&format!(r#"{{"ip":"{addr6}"}}"#)).unwrap(),
                expected6
            );
        }

        #[test]
        fn pbt_double_proxy_conflict_requires_both_native_proxy_and_proxychains(
            has_proxy in any::<bool>(),
            has_preload_pc in any::<bool>(),
            has_conf in any::<bool>(),
        ) {
            let proxy = has_proxy.then_some("socks5://127.0.0.1:2080");
            let ld_preload = if has_preload_pc {
                Some("/usr/lib/libproxychains4.so")
            } else {
                Some("/usr/lib/libjemalloc.so")
            };
            let conf = has_conf.then_some("/tmp/proxychains-2080.conf");

            let detected = detect_double_proxy_conflict(proxy, ld_preload, conf);
            prop_assert_eq!(detected.is_some(), has_proxy && (has_preload_pc || has_conf));
        }
    }

    #[tokio::test]
    async fn enforce_connect_proxy_policy_fails_closed_on_missing_empty_or_invalid_proxy() {
        assert_eq!(
            enforce_connect_proxy_policy(None, true, None).await.unwrap_err(),
            ProxyGuardError::MissingRequiredProxy
        );
        assert_eq!(
            enforce_connect_proxy_policy(Some("   "), false, None).await.unwrap_err(),
            ProxyGuardError::EmptyProxy
        );
        assert!(matches!(
            enforce_connect_proxy_policy(Some("http://127.0.0.1:8080"), true, None).await,
            Err(ProxyGuardError::InvalidProxy(_))
        ));
        assert_eq!(
            enforce_connect_proxy_policy(None, false, None).await.unwrap(),
            None
        );
        assert_eq!(
            enforce_connect_proxy_policy(Some("socks5://127.0.0.1:2080"), true, None)
                .await
                .unwrap(),
            Some("socks5://127.0.0.1:2080".to_string())
        );

        let guard_without_urls = ProxyEgressGuardConfig {
            forbidden_ips: parse_forbidden_egress_entries("185.10.10.10").unwrap(),
            check_urls: vec![],
            timeout_secs: 3,
        };
        assert_eq!(
            enforce_connect_proxy_policy(
                Some("socks5://127.0.0.1:2080"),
                true,
                Some(&guard_without_urls),
            )
            .await
            .unwrap_err(),
            ProxyGuardError::MissingCheckUrlsForForbiddenIps
        );
    }

    /// Minimal in-process SOCKS5 relay (no-auth CONNECT IPv4/IPv6/domain) for deterministic
    /// loopback preflight verification without touching external networks.
    async fn spawn_minimal_socks5_relay() -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind socks5");
        let addr = listener.local_addr().expect("socks5 addr");
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut header = [0u8; 2];
                    if client.read_exact(&mut header).await.is_err() || header[0] != 0x05 {
                        return;
                    }
                    let mut methods = vec![0u8; usize::from(header[1])];
                    if client.read_exact(&mut methods).await.is_err() {
                        return;
                    }
                    if client.write_all(&[0x05, 0x00]).await.is_err() {
                        return;
                    }
                    let mut req = [0u8; 4];
                    if client.read_exact(&mut req).await.is_err() || req[1] != 0x01 {
                        return;
                    }
                    let target = match req[3] {
                        0x01 => {
                            let mut buf = [0u8; 6];
                            if client.read_exact(&mut buf).await.is_err() {
                                return;
                            }
                            let ip = Ipv4Addr::new(buf[0], buf[1], buf[2], buf[3]);
                            let port = u16::from_be_bytes([buf[4], buf[5]]);
                            format!("{ip}:{port}")
                        },
                        0x03 => {
                            let mut len = [0u8; 1];
                            if client.read_exact(&mut len).await.is_err() {
                                return;
                            }
                            let mut host = vec![0u8; usize::from(len[0])];
                            if client.read_exact(&mut host).await.is_err() {
                                return;
                            }
                            let mut port_buf = [0u8; 2];
                            if client.read_exact(&mut port_buf).await.is_err() {
                                return;
                            }
                            let port = u16::from_be_bytes(port_buf);
                            format!("{}:{port}", String::from_utf8_lossy(&host))
                        },
                        _ => return,
                    };
                    let Ok(mut upstream) = tokio::net::TcpStream::connect(&target).await else {
                        let _ = client
                            .write_all(&[0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
                            .await;
                        return;
                    };
                    if client
                        .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                });
            }
        });
        addr
    }

    async fn spawn_egress_ip_http_stub(response_body: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind http");
        let addr = listener.local_addr().expect("http addr");
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        response_body.len(),
                        response_body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}/ip")
    }

    #[tokio::test]
    async fn verify_proxy_egress_allows_clean_ip_and_blocks_forbidden_ipv4_ipv6_or_dead_proxy() {
        let socks_addr = spawn_minimal_socks5_relay().await;
        let proxy_url = format!("socks5://{socks_addr}");
        let v4_url = spawn_egress_ip_http_stub("198.51.100.42\n").await;
        let v6_url = spawn_egress_ip_http_stub(r#"{"ip":"2001:db8::42"}"#).await;

        // 1) Allowed egress IPs pass through SOCKS5 relay
        let allow_guard = ProxyEgressGuardConfig {
            forbidden_ips: parse_forbidden_egress_entries("203.0.113.0/24, 2001:db8:dead::/48")
                .unwrap(),
            check_urls: vec![v4_url.clone(), v6_url.clone()],
            timeout_secs: 5,
        };
        let observed = verify_proxy_egress(&proxy_url, &allow_guard)
            .await
            .expect("allowed egress IPs must pass");
        assert_eq!(
            observed,
            vec![
                IpAddr::from_str("198.51.100.42").unwrap(),
                IpAddr::from_str("2001:db8::42").unwrap(),
            ]
        );

        // 2) Forbidden work-proxy CIDR blocks connection fail-closed
        let block_guard = ProxyEgressGuardConfig {
            forbidden_ips: parse_forbidden_egress_entries("198.51.100.0/24").unwrap(),
            check_urls: vec![v4_url.clone()],
            timeout_secs: 5,
        };
        let err = verify_proxy_egress(&proxy_url, &block_guard)
            .await
            .expect_err("forbidden IP must fail closed");
        assert!(matches!(
            err,
            ProxyGuardError::EgressIpForbidden { observed, .. }
            if observed == IpAddr::from_str("198.51.100.42").unwrap()
        ));

        // 3) Unreachable SOCKS5 proxy fails closed
        let dead_err = verify_proxy_egress("socks5://127.0.0.1:1", &allow_guard)
            .await
            .expect_err("dead proxy must fail closed");
        assert!(matches!(dead_err, ProxyGuardError::EgressCheckFailed { .. }));
    }
}
