//! Shared HTTP client builder for outbound `ureq` calls.
//!
//! Resolves `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY` (and `NO_PROXY`) while
//! skipping unsupported SOCKS schemes (`socks4`/`socks4a`/`socks5`/`socks5h`)
//! so `ureq` (built without the `socks-proxy` feature) neither spams WARN logs
//! on every poll nor panics on a manually constructed SOCKS proxy.

use std::time::Duration;

/// Returns `true` when `url`'s authority host is a loopback address
/// (`127.0.0.1`, `localhost`, or `[::1]`).
pub(crate) fn is_loopback_url(url: &str) -> bool {
    let Some((_, rest)) = url.split_once("://") else {
        return false;
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let hostport = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);

    if hostport.starts_with('[') {
        let Some(close) = hostport.find(']') else {
            return false;
        };
        let host = &hostport[..=close];
        let after = &hostport[close + 1..];
        if !after.is_empty() && !after.starts_with(':') {
            return false;
        }
        return host == "[::1]";
    }

    let host = hostport.split(':').next().unwrap_or("");
    host.eq_ignore_ascii_case("127.0.0.1") || host.eq_ignore_ascii_case("localhost")
}

/// Resolve an HTTP/HTTPS proxy from environment-like variables, bypassing
/// loopback targets and skipping SOCKS proxy schemes.
pub(crate) fn resolve_http_proxy_from_vars(
    target_url: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<ureq::Proxy> {
    if is_loopback_url(target_url) {
        return None;
    }

    let lower_url = target_url.to_ascii_lowercase();
    let candidates: &[&str] = if lower_url.starts_with("https://") {
        &[
            "HTTPS_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "all_proxy",
            "HTTP_PROXY",
            "http_proxy",
        ]
    } else {
        &[
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
            "HTTPS_PROXY",
            "https_proxy",
        ]
    };

    let no_proxy_raw = lookup("NO_PROXY").or_else(|| lookup("no_proxy"));

    for key in candidates {
        let Some(raw) = lookup(key) else {
            continue;
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(parsed) = ureq::Proxy::new(trimmed) else {
            continue;
        };
        if !matches!(
            parsed.protocol(),
            ureq::ProxyProtocol::Http | ureq::ProxyProtocol::Https
        ) {
            continue;
        }

        let mut builder = ureq::Proxy::builder(parsed.protocol())
            .host(parsed.host())
            .port(parsed.port());
        if let Some(user) = parsed.username() {
            builder = builder.username(user);
        }
        if let Some(pass) = parsed.password() {
            builder = builder.password(pass);
        }
        if let Some(np) = no_proxy_raw.as_deref() {
            for entry in np.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                builder = builder.no_proxy(entry);
            }
        }
        if let Ok(proxy) = builder.build() {
            return Some(proxy);
        }
    }

    None
}

/// Construct a `ureq::Agent` configured with HTTP/HTTPS-only proxy resolution,
/// `http_status_as_error(false)`, and a global request timeout.
pub(crate) fn build_agent(target_url: &str, timeout: Duration) -> ureq::Agent {
    let proxy = resolve_http_proxy_from_vars(target_url, |k| std::env::var(k).ok());
    let config = ureq::Agent::config_builder()
        .proxy(proxy)
        .http_status_as_error(false)
        .timeout_global(Some(timeout))
        .build();
    ureq::Agent::new_with_config(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    #[test]
    fn skips_socks_all_proxy_and_uses_https_proxy() {
        let proxy = resolve_http_proxy_from_vars(
            "https://api.github.com/rate_limit",
            lookup_from(&[
                ("ALL_PROXY", "socks5h://127.0.0.1:10808"),
                ("HTTPS_PROXY", "http://127.0.0.1:10809"),
            ]),
        )
        .expect("should fall back to HTTPS_PROXY");
        assert_eq!(proxy.protocol(), ureq::ProxyProtocol::Http);
        assert_eq!(proxy.host(), "127.0.0.1");
        assert_eq!(proxy.port(), 10809);
    }

    #[test]
    fn skips_socks_only_returns_none() {
        let proxy = resolve_http_proxy_from_vars(
            "https://api.github.com/rate_limit",
            lookup_from(&[("ALL_PROXY", "socks5h://127.0.0.1:10808")]),
        );
        assert!(proxy.is_none());
    }

    #[test]
    fn uses_http_all_proxy_as_fallback() {
        let proxy = resolve_http_proxy_from_vars(
            "https://api.github.com/repos/foo/bar",
            lookup_from(&[("ALL_PROXY", "http://10.0.0.1:8080")]),
        )
        .expect("should accept HTTP ALL_PROXY");
        assert_eq!(proxy.protocol(), ureq::ProxyProtocol::Http);
        assert_eq!(proxy.host(), "10.0.0.1");
        assert_eq!(proxy.port(), 8080);
    }

    #[test]
    fn preserves_no_proxy_and_credentials() {
        let proxy = resolve_http_proxy_from_vars(
            "https://api.github.com/rate_limit",
            lookup_from(&[
                ("HTTPS_PROXY", "http://alice:s3cr%21et@proxy.corp:8443"),
                ("NO_PROXY", "localhost, .internal.corp"),
            ]),
        )
        .expect("should resolve authenticated proxy");
        assert_eq!(proxy.username(), Some("alice"));
        assert_eq!(proxy.password(), Some("s3cr!et"));
        let internal: ureq::http::Uri = "https://git.internal.corp/api".parse().unwrap();
        let github: ureq::http::Uri = "https://api.github.com/rate_limit".parse().unwrap();
        assert!(proxy.is_no_proxy(&internal));
        assert!(!proxy.is_no_proxy(&github));
    }

    #[test]
    fn bypasses_proxy_for_loopback_targets() {
        let env = lookup_from(&[
            ("HTTP_PROXY", "http://127.0.0.1:10809"),
            ("HTTPS_PROXY", "http://127.0.0.1:10809"),
        ]);
        assert!(resolve_http_proxy_from_vars("http://127.0.0.1:9420/_health", &env).is_none());
        assert!(resolve_http_proxy_from_vars("http://localhost:8080/api", &env).is_none());
        assert!(resolve_http_proxy_from_vars("http://[::1]:8080/api", &env).is_none());
        assert!(resolve_http_proxy_from_vars("https://LOCALHOST/rate_limit", &env).is_none());
        assert!(resolve_http_proxy_from_vars("http://localhost.example.com/", &env).is_some());
    }
}
