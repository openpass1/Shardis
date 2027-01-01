//! Parse tracker lists without re-encoding the info dictionary.
use std::{io, str};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA256, digest};
use url::Url;

use super::{Info, invalid, v2};
use crate::{
    bencode::{self, Value},
    network::Scope,
    tracker,
};

pub struct TorrentFile {
    pub info: Info,
    /// Primary peer and tracker identifier (v1 for hybrid torrents).
    /// Use Info::full_hash for durable identity.
    pub hash: [u8; 20],
    pub trackers: Vec<Url>,
}

impl TorrentFile {
    /// Maximum encoded .torrent size, including top-level dictionaries.
    pub const MAX_BYTES: usize = bencode::MAX_BYTES;

    /// Validate the complete original bytes before trusting any tracker.
    /// Public v1 torrents only. Tracker scope is checked at announce time.
    pub fn parse(bytes: &[u8]) -> io::Result<Self> {
        Self::parse_file(bytes, None, None)
    }

    /// Admit v1, v2 or hybrid. Private files need a complete, validated tracker list.
    /// This does no DNS or I/O. Use a single tracker per private session.
    pub fn parse_for_session(bytes: &[u8], scope: Scope) -> io::Result<Self> {
        Self::parse_file(bytes, Some(scope), None)
    }

    /// Reopen an existing queue entry, including paths admitted before alpha.35.
    /// Require its full stored identity. All path safety, layout and tracker
    /// checks still apply. Never use a hash supplied by a new torrent here.
    pub fn parse_queued(bytes: &[u8], scope: Scope, expected: &[u8]) -> io::Result<Self> {
        Self::parse_file(bytes, Some(scope), Some(expected))
    }

    fn parse_file(
        bytes: &[u8],
        session: Option<Scope>,
        expected: Option<&[u8]>,
    ) -> io::Result<Self> {
        let (fields, raw, sorted) = bencode::torrent(bytes)?;
        let dict = fields
            .get(b"info")
            .ok_or_else(|| invalid("missing torrent info"))?;
        if expected.is_none() {
            super::check_new_paths(dict)?;
        }
        let mut info = match dict.get(b"meta version") {
            Some(Value::Int(version)) if *version > 2 => {
                return Err(invalid("unsupported newer torrent version"));
            }
            Some(Value::Int(2)) => {
                let scope = session.ok_or_else(|| invalid("v2 requires a torrent session"))?;
                if !sorted {
                    return Err(invalid("unsorted v2 dictionary keys"));
                }
                v2::parse(dict, raw, fields.get(b"piece layers"), scope)?
            }
            Some(_) => return Err(invalid("invalid torrent version")),
            None => {
                if fields.get(b"piece layers").is_some() {
                    return Err(invalid("piece layers without v2 metadata"));
                }
                let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, raw)
                    .as_ref()
                    .try_into()
                    .unwrap();
                Info::parse_v1(hash, dict, session)?
            }
        };
        if expected.is_some_and(|id| id != info.full_hash()) {
            return Err(invalid("queued torrent identity mismatch"));
        }
        let hash = info
            .v1_hash()
            .unwrap_or_else(|| info.full_hash()[..20].try_into().unwrap());
        if let Some(scope) = info.private_scope {
            return Ok(Self {
                info,
                hash,
                trackers: private_trackers(&fields, scope)?,
            });
        }
        // Private sessions have already returned above. Keep the exact bytes
        // used for the digest, without any top-level tracker URLs or hints.
        if session.is_some() && !info.is_v2() {
            info.public_v1 = Some(crate::metadata::PublicInfo::new(raw));
        }
        let mut trackers = Vec::new();
        let add = |trackers: &mut Vec<Url>, value: &Value<'_>| {
            if trackers.len() >= 32 {
                return;
            }
            if let Some(raw) = value.bytes().filter(|s| s.len() <= 2048)
                && let Ok(raw) = str::from_utf8(raw)
                && let Ok(url) = Url::parse(raw)
                && matches!(url.scheme(), "http" | "https" | "udp")
                && !trackers.contains(&url)
            {
                trackers.push(url);
            }
        };
        if let Some(tiers) = fields.get(b"announce-list").and_then(Value::list) {
            for tier in tiers {
                if let Some(urls) = tier.list() {
                    for url in urls {
                        add(&mut trackers, url);
                    }
                }
            }
        }
        if trackers.is_empty()
            && let Some(url) = fields.get(b"announce")
        {
            add(&mut trackers, url);
        }
        Ok(Self {
            info,
            hash,
            trackers,
        })
    }

    /// Read optional BEP 19 hints from this torrent's original envelope.
    /// URLs are outside the info hash and may contain private query strings.
    /// Validate without DNS and never expose hints from a private session.
    pub fn web_seeds(&self, bytes: &[u8], scope: Scope) -> io::Result<Vec<String>> {
        if self.info.is_private() {
            return Ok(Vec::new());
        }
        let (fields, raw, sorted) = bencode::torrent(bytes)?;
        let algorithm = if self.info.is_v2() {
            if !sorted {
                return Err(invalid("unsorted v2 dictionary keys"));
            }
            &SHA256
        } else {
            &SHA1_FOR_LEGACY_USE_ONLY
        };
        if digest(algorithm, raw).as_ref() != self.info.full_hash() {
            return Err(invalid("web seeds belong to another torrent"));
        }
        let values = match fields.get(b"url-list") {
            Some(Value::List(list)) => list.as_slice(),
            Some(value) => std::slice::from_ref(value),
            None => return Ok(Vec::new()),
        };
        // Invalid optional hints cannot prevent normal peer discovery.
        let candidates = values.iter().take(32).filter_map(|value| {
            let bytes = value.bytes().filter(|s| s.len() <= 2048)?;
            str::from_utf8(bytes).ok()
        });
        Ok(crate::network::http::web_seeds(scope, candidates)
            .into_iter()
            .map(String::from)
            .collect())
    }

    /// Cache an authenticated BEP 9 response and any verified BEP 52 layers.
    /// Never serialize the magnet's display name, peer hints or web seeds.
    pub fn from_magnet(resolved: &crate::magnet::Resolved) -> io::Result<Vec<u8>> {
        if resolved.trackers.len() > 32 {
            return Err(invalid("too many trackers"));
        }
        let mut data = vec![b'd'];
        let put = |dst: &mut Vec<u8>, url: &Url| {
            let value = url.as_str();
            dst.extend(format!("{}:", value.len()).bytes());
            dst.extend_from_slice(value.as_bytes());
        };
        if let Some(first) = resolved.trackers.first() {
            data.extend_from_slice(b"8:announce");
            put(&mut data, first);
            data.extend_from_slice(b"13:announce-listl");
            for url in &resolved.trackers {
                data.push(b'l');
                put(&mut data, url);
                data.push(b'e');
            }
            data.push(b'e');
        }
        data.extend_from_slice(b"4:info");
        data.extend_from_slice(&resolved.raw_info);
        if let super::Digests::V2 { pieces, .. } = &resolved.info.digests {
            pieces.write_layers(&mut data);
        }
        data.push(b'e');
        // Public sessions do not use the scope until tracker I/O. Recheck
        // the complete envelope, its total size and both hybrid identities.
        let verified = Self::parse_for_session(&data, Scope::Loopback)?;
        if verified.info.is_private()
            || verified.info.full_hash() != resolved.info.full_hash()
            || verified.info.v1_hash() != resolved.info.v1_hash()
        {
            return Err(invalid("magnet info hash changed"));
        }
        Ok(data)
    }
}

// BEP 12 makes announce-list authoritative. Never skip a malformed entry,
// replace a failed list with announce, or disclose tracker credentials.
fn private_trackers(fields: &Value<'_>, scope: Scope) -> io::Result<Vec<Url>> {
    let bad = || invalid("invalid private tracker list");
    let mut trackers = Vec::new();
    let mut count = 0;
    let mut add = |value: &Value<'_>| -> io::Result<()> {
        count += 1;
        if count > 32 {
            return Err(bad());
        }
        let raw = value.bytes().filter(|s| s.len() <= 2048).ok_or_else(bad)?;
        let raw = str::from_utf8(raw).map_err(|_| bad())?;
        // Url::parse otherwise repairs missing slashes and strips controls.
        let (_, rest) = raw.split_once(':').ok_or_else(bad)?;
        let rest = rest.strip_prefix("//").ok_or_else(bad)?;
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        if authority.is_empty()
            || authority.contains('@')
            || authority.ends_with(':')
            || raw
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
            || !tracker::valid_escapes(raw)
        {
            return Err(bad());
        }
        let url = Url::parse(raw).map_err(|_| bad())?;
        tracker::validate_in(scope, &url).map_err(|_| bad())?;
        if !trackers.contains(&url) {
            trackers.push(url);
        }
        Ok(())
    };
    if let Some(tiers) = fields.get(b"announce-list") {
        for tier in tiers.list().ok_or_else(bad)? {
            for url in tier
                .list()
                .filter(|urls| !urls.is_empty())
                .ok_or_else(bad)?
            {
                add(url)?;
            }
        }
    } else {
        add(fields.get(b"announce").ok_or_else(bad)?)?;
    }
    if trackers.is_empty() {
        return Err(bad());
    }
    Ok(trackers)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn string(out: &mut Vec<u8>, bytes: &[u8]) {
        out.extend(format!("{}:", bytes.len()).bytes());
        out.extend_from_slice(bytes);
    }

    #[test]
    fn web_seed_strings_and_lists_are_filtered_and_bound_to_the_public_info() -> io::Result<()> {
        let header = b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890e8:url-list";
        let url = "https://cdn.example.org/path?key=secret";
        let mut single = header.to_vec();
        string(&mut single, url.as_bytes());
        single.push(b'e');
        let torrent = TorrentFile::parse(&single)?;
        assert_eq!(torrent.web_seeds(&single, Scope::Public)?, [url]);
        assert!(torrent.web_seeds(&single, Scope::Loopback)?.is_empty());

        let mut mixed = header.to_vec();
        mixed.extend(b"li1e0:1:\xff");
        for raw in [
            "http://127.0.0.1/local",
            "https://user@cdn.example.org/",
            "ftp://cdn.example.org/file",
            url,
            url,
        ] {
            string(&mut mixed, raw.as_bytes());
        }
        for i in 0..10 {
            string(
                &mut mixed,
                format!("https://cdn.example.org/{i}").as_bytes(),
            );
        }
        mixed.extend(b"ee");
        let filtered = torrent.web_seeds(&mixed, Scope::Public)?;
        assert_eq!(filtered.len(), 8);
        assert_eq!(filtered[0], url);
        assert_eq!(filtered[1], "https://cdn.example.org/0");
        assert_eq!(
            torrent.web_seeds(&mixed, Scope::Loopback)?,
            ["http://127.0.0.1/local"]
        );

        let name = mixed.windows(7).position(|w| w == b"name1:x").unwrap();
        mixed[name + 6] = b'y';
        assert!(torrent.web_seeds(&mixed, Scope::Public).is_err());
        let mut private = b"d8:announce17:http://127.0.0.1/4:infod6:lengthi1e4:name1:x\
            12:piece lengthi16384e6:pieces20:123456789012345678907:privatei1ee8:url-list"
            .to_vec();
        string(&mut private, b"http://127.0.0.1/file");
        private.push(b'e');
        let private_file = TorrentFile::parse_for_session(&private, Scope::Loopback)?;
        assert!(
            private_file
                .web_seeds(&private, Scope::Loopback)?
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn hashes_original_bytes_and_rejects_ambiguous_info() {
        let raw = b"d4:name1:x6:lengthi1e12:piece lengthi16384e6:pieces20:12345678901234567890e";
        let hash: [u8; 20] = digest(&SHA1_FOR_LEGACY_USE_ONLY, raw)
            .as_ref()
            .try_into()
            .unwrap();
        let resolved = crate::magnet::Resolved {
            info: Info::parse(hash, raw).unwrap(),
            peers: Vec::new(),
            raw_info: raw.to_vec(),
            trackers: vec![Url::parse("https://tracker.example.com/a?token=x").unwrap()],
        };
        let saved = TorrentFile::from_magnet(&resolved).unwrap();
        let parsed = TorrentFile::parse(&saved).unwrap();
        assert_eq!(parsed.hash, hash);
        assert_eq!(parsed.trackers, resolved.trackers);
        // BEP 12: a stale single announce URL must never see this swarm.
        let mut stale = saved.clone();
        let host = stale.windows(7).position(|w| w == b"tracker").unwrap();
        stale[host..host + 7].copy_from_slice(b"retired");
        assert_eq!(
            TorrentFile::parse(&stale).unwrap().trackers,
            resolved.trackers
        );
        assert!(TorrentFile::parse(b"l4:infodee").is_err());
        assert!(
            TorrentFile::parse(&[b"d4:info".as_slice(), raw, b"4:info", raw, b"e"].concat())
                .is_err()
        );
    }
}
