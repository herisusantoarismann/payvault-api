use std::{
    net::{IpAddr, SocketAddr},
    sync::LazyLock,
};

use axum::{extract::ConnectInfo, http::HeaderMap, Extension};
use chrono::Utc;
use redis::aio::ConnectionManager;
use uuid::Uuid;

use crate::error::{AppError, AppResult};

const SLIDING_WINDOW_LUA: &str = r#"
    local key = KEYS[1]
    local now = tonumber(ARGV[1])
    local window = tonumber(ARGV[2])
    local limit = tonumber(ARGV[3])
    local member = ARGV[4]

    redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
    local count = redis.call('ZCARD', key)
    if count >= limit then
        return 0
    end
    redis.call('ZADD', key, now, member)
    redis.call('PEXPIRE', key, window)
    return 1
"#;

static SLIDING_WINDOW_SCRIPT: LazyLock<redis::Script> =
    LazyLock::new(|| redis::Script::new(SLIDING_WINDOW_LUA));

/// Resolves the client IP used as the rate-limit key.
///
/// `X-Forwarded-For` is attacker-controlled, so it is only honoured when the TCP peer is one
/// of `trusted_proxies`. In that case the header is read right-to-left and the first address
/// that is not itself a trusted proxy is the client. Otherwise the TCP peer address is used.
pub fn extract_client_ip(
    headers: &HeaderMap,
    connect_info: Option<&Extension<ConnectInfo<SocketAddr>>>,
    trusted_proxies: &[IpAddr],
) -> String {
    let Some(peer) = connect_info.map(|Extension(ConnectInfo(addr))| addr.ip()) else {
        return "unknown".to_string();
    };

    if !trusted_proxies.contains(&peer) {
        return peer.to_string();
    }

    let forwarded = headers
        .get_all("x-forwarded-for")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|raw| raw.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();

    for hop in forwarded.iter().rev() {
        match hop.parse::<IpAddr>() {
            Ok(ip) if trusted_proxies.contains(&ip) => continue,
            Ok(ip) => return ip.to_string(),
            // A malformed hop means the chain cannot be trusted past this point.
            Err(_) => break,
        }
    }

    peer.to_string()
}

pub async fn check_rate_limit(
    redis: &ConnectionManager,
    key: &str,
    limit: i64,
    window_ms: i64,
) -> AppResult<()> {
    let now_ms = Utc::now().timestamp_millis();
    let mut conn = redis.clone();

    let allowed: i32 = SLIDING_WINDOW_SCRIPT
        .key(key)
        .arg(now_ms)
        .arg(window_ms)
        .arg(limit)
        .arg(Uuid::new_v4().to_string())
        .invoke_async(&mut conn)
        .await?;

    if allowed == 0 {
        return Err(AppError::TooManyRequests);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn peer(ip: &str) -> Extension<ConnectInfo<SocketAddr>> {
        Extension(ConnectInfo(SocketAddr::new(ip.parse().unwrap(), 4000)))
    }

    fn xff(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test]
    fn untrusted_peer_ignores_spoofed_forwarded_for() {
        let ip = extract_client_ip(&xff("1.2.3.4"), Some(&peer("203.0.113.9")), &[]);
        assert_eq!(ip, "203.0.113.9");
    }

    #[test]
    fn trusted_proxy_uses_rightmost_untrusted_hop() {
        let proxies = ["10.0.0.1".parse().unwrap(), "10.0.0.2".parse().unwrap()];
        // Client spoofs "6.6.6.6"; the real client 198.51.100.7 was appended by our proxies.
        let ip = extract_client_ip(
            &xff("6.6.6.6, 198.51.100.7, 10.0.0.2"),
            Some(&peer("10.0.0.1")),
            &proxies,
        );
        assert_eq!(ip, "198.51.100.7");
    }

    #[test]
    fn trusted_proxy_without_usable_header_falls_back_to_peer() {
        let proxies = ["10.0.0.1".parse().unwrap()];
        assert_eq!(
            extract_client_ip(&HeaderMap::new(), Some(&peer("10.0.0.1")), &proxies),
            "10.0.0.1"
        );
        assert_eq!(
            extract_client_ip(&xff("garbage"), Some(&peer("10.0.0.1")), &proxies),
            "10.0.0.1"
        );
    }

    #[test]
    fn missing_connect_info_is_unknown() {
        assert_eq!(extract_client_ip(&xff("1.2.3.4"), None, &[]), "unknown");
    }
}
