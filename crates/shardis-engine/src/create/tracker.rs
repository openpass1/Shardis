use std::{fmt, io};

use url::{Host, Url};

use crate::{network::Scope, tracker::validate_in};

/// An explicitly supplied announce URL for a new public torrent.
///
/// Parsing is entirely local. Syntax alone cannot establish that the domain
/// or port is shared by everyone. Show the full address before publication
/// and never prefill it from another torrent.
#[derive(Clone, PartialEq, Eq)]
pub struct PublicTracker(String);

impl fmt::Debug for PublicTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PublicTracker(<redacted>)")
    }
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "expected a public HTTP, HTTPS or UDP tracker with path / or /announce",
    )
}

impl PublicTracker {
    /// Require an ASCII host, an explicit port for UDP and one of two
    /// literal paths. Custom paths and parameters may carry a passkey.
    pub fn parse(input: &str) -> io::Result<Self> {
        if input.len() > 2048 {
            return Err(invalid());
        }
        // Check the original spelling. URL parsing can remove dot segments,
        // empty userinfo and control characters or turn backslashes into '/'.
        let (scheme, rest) = input.split_once("://").ok_or_else(invalid)?;
        let (authority, path) = rest.split_once('/').ok_or_else(invalid)?;
        let allowed = |b: u8| b.is_ascii_alphanumeric() || b".-:[]".contains(&b);
        if authority.is_empty()
            || authority.ends_with(':')
            || !authority.bytes().all(allowed)
            || !matches!(path, "" | "announce")
        {
            return Err(invalid());
        }
        let url = Url::parse(input).map_err(|_| invalid())?;
        validate_in(Scope::Public, &url).map_err(|_| invalid())?;

        // UDP has an opaque host in the URL standard. Exclude alternate
        // numeric IP spellings that could otherwise pass as DNS names.
        let host = url.host_str().ok_or_else(invalid)?;
        let canonical = Host::parse(host).map_err(|_| invalid())?;
        // libtorrent treats .i2p trackers as overlay-only torrents. They
        // cannot be opened by the desktop adapter or published via DNS.
        let domain = host.trim_end_matches('.').to_ascii_lowercase();
        if domain.ends_with(".i2p")
            || !scheme.eq_ignore_ascii_case(url.scheme())
            || !host.eq_ignore_ascii_case(&canonical.to_string())
        {
            return Err(invalid());
        }
        Ok(Self(url.into()))
    }

    /// The exact address to put in the public announce field.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::TorrentFile;

    #[test]
    fn public_addresses_survive_the_torrent_parser_and_announce_filter() {
        for input in [
            "https://tracker.example.org/announce",
            "http://tracker.example.org:8080/",
            "udp://tracker.example.org:6969/announce",
            "udp://1.1.1.1:80/",
            "https://[2606:4700:4700::1111]/announce",
        ] {
            let tracker = PublicTracker::parse(input).unwrap();
            assert_eq!(format!("{tracker:?}"), "PublicTracker(<redacted>)");
            let raw = tracker.as_str();
            assert_eq!(raw, input);
            let bytes = format!(
                "d8:announce{}:{raw}4:infod6:lengthi1e4:name1:x12:piece lengthi16384e\
                 6:pieces20:12345678901234567890ee",
                raw.len()
            );
            let torrent = TorrentFile::parse(bytes.as_bytes()).unwrap();
            assert_eq!(torrent.trackers.len(), 1);
            assert_eq!(torrent.trackers[0].as_str(), raw);
            validate_in(Scope::Public, &torrent.trackers[0]).unwrap();
        }
    }

    #[test]
    fn reject_personal_links_before_url_normalization_without_echoing_them() {
        for input in [
            "https://user:secret@tracker.example.org/announce",
            "https://secret@tracker.example.org/announce",
            "https://@tracker.example.org/announce",
            "https://tracker.example.org/secret/announce",
            "https://tracker.example.org/announce/secret",
            "https://tracker.example.org/secret/../announce",
            "https://tracker.example.org/secret/%2e%2e/announce",
            "https://tracker.example.org/announce?passkey=secret",
            "udp://tracker.example.org:80/announce?token=secret",
            "https://tracker.example.org/announce#secret",
            "https://tracker.example.org/announce%3ftoken%3dsecret",
            "https://%73ecret.example.org/announce",
            "https://tracker.example.org\\secret\\../announce",
            "https://tracker.example.org/ann\nounce",
            "https:secret.example.org/path://tracker.example.org/announce",
            "https://tracker.example.org/?",
            "https://tracker.example.org/#",
        ] {
            let error = PublicTracker::parse(input).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(!format!("{error:?}").contains("secret"));
        }
    }

    #[test]
    fn reject_ambiguous_local_and_unsupported_endpoints() {
        for input in [
            "https://localhost/",
            "https://tracker.localhost./announce",
            "https://tracker.local/",
            "https://tracker.i2p/announce",
            "udp://tracker.I2P.:4444/",
            "http://127.1/announce",
            "udp://0x7f.0x1:80/",
            "http://[::1]/announce",
            "udp://[::ffff:10.0.0.1]:80/",
            "udp://tracker.example.org/announce",
            "https://tracker.example.org:/announce",
            "udp://tracker.example.org:0/",
            "https:///tracker.example.org/announce",
            "https://tracker.example.org//announce",
            "https://tracker.example.org/announce/",
            "ftp://tracker.example.org/announce",
        ] {
            assert!(PublicTracker::parse(input).is_err());
        }
    }
}
