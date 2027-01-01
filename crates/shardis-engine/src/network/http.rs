//! Shared, pinned HTTP transport for trackers and BEP 19 web seeds.

use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use reqwest::{
    Client, ClientBuilder,
    dns::{Addrs, Name, Resolve, Resolving},
};
use url::Url;

use super::Scope;

/// Validate an explicit web seed without DNS. Query strings may contain
/// credentials, so failures must not include the URL or the parser error.
pub fn validate_web_seed(scope: Scope, raw: &str) -> io::Result<Url> {
    let bad = || io::Error::new(io::ErrorKind::InvalidInput, "invalid web seed");
    let authority = raw
        .split_once("://")
        .and_then(|(_, rest)| rest.split(['/', '?', '#']).next())
        .ok_or_else(bad)?;
    if raw.len() > 2048
        || authority.is_empty()
        || authority.contains('@')
        || authority.ends_with(':')
        || raw
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
        || !crate::tracker::valid_escapes(raw)
    {
        return Err(bad());
    }
    let url = Url::parse(raw).map_err(|_| bad())?;
    if !matches!(url.scheme(), "http" | "https")
        || url.as_str().len() > 2048
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(bad());
    }
    scope.validate_host(
        url.host_str().ok_or_else(bad)?,
        url.port_or_known_default().ok_or_else(bad)?,
    )?;
    Ok(url)
}

/// Keep magnet and .torrent sources subject to the same scan and socket limits.
pub(crate) fn web_seeds<S: AsRef<str>>(
    scope: Scope,
    input: impl IntoIterator<Item = S>,
) -> Vec<Url> {
    let mut urls = Vec::new();
    for raw in input.into_iter().take(32) {
        if let Ok(url) = validate_web_seed(scope, raw.as_ref())
            && !urls.contains(&url)
        {
            urls.push(url);
            if urls.len() == 8 {
                break;
            }
        }
    }
    urls
}

// A conventional override falls back to system DNS for unexpected names.
// This per-origin resolver has no fallback, even on a connection retry.
pub(crate) struct Pinned {
    pub(crate) name: String,
    pub(crate) addresses: Vec<SocketAddr>,
}

impl Resolve for Pinned {
    fn resolve(&self, name: Name) -> Resolving {
        let result = if self.name.eq_ignore_ascii_case(name.as_str()) {
            Ok(Box::new(self.addresses.clone().into_iter()) as Addrs)
        } else {
            Err(io::Error::other("unexpected HTTP hostname").into())
        };
        Box::pin(std::future::ready(result))
    }
}

impl Pinned {
    pub(crate) fn client(
        self: &Arc<Self>,
        builder: ClientBuilder,
        timeout: Duration,
    ) -> reqwest::Result<Client> {
        builder
            .tls_backend_rustls()
            .tls_sslkeylogfile(false)
            .dns_resolver(self.clone())
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .http1_only()
            .http1_max_headers(64)
            .no_gzip()
            .no_brotli()
            .no_zstd()
            .no_deflate()
            .timeout(timeout)
            .build()
    }
}
