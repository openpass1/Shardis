//! BEP 9 and BEP 52 discovery. A magnet supplies hashes, never a trusted file name.
//! Ordinary resolution uses only explicit trackers and x.pe hints. Public
//! DHT disclosure of an unknown hash requires a separate opt-in call.

mod discovery;
pub use discovery::{DiscoveryProgress, can_retry_public};

use std::{
    fmt, io,
    net::SocketAddr,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

use data_encoding::{BASE32_NOPAD, HEXLOWER_PERMISSIVE};
use percent_encoding::percent_decode_str;
use ring::rand::{SecureRandom, SystemRandom};
use url::Url;

use crate::{
    dht, metadata,
    metainfo::Info,
    network::{Scope, cancel},
    tracker::{self, Announce},
};

const MAX_PEERS: usize = 32;
const MAX_TRACKERS: usize = 32;

#[derive(Clone, Copy)]
pub(crate) enum Topics {
    V1([u8; 20]),
    V2([u8; 32]),
    Hybrid([u8; 20], [u8; 32]),
}

impl Topics {
    pub(crate) fn v1(self) -> Option<[u8; 20]> {
        match self {
            Self::V1(hash) | Self::Hybrid(hash, _) => Some(hash),
            Self::V2(_) => None,
        }
    }

    pub(crate) fn v2(self) -> Option<[u8; 32]> {
        match self {
            Self::V2(hash) | Self::Hybrid(_, hash) => Some(hash),
            Self::V1(_) => None,
        }
    }

    pub(crate) fn primary(self) -> [u8; 20] {
        match self {
            Self::V1(hash) | Self::Hybrid(hash, _) => hash,
            Self::V2(hash) => hash[..20].try_into().unwrap(),
        }
    }
}

#[derive(Clone)]
pub struct Magnet {
    scope: Scope,
    topics: Topics,
    trackers: Vec<Url>,
    direct: Vec<(String, u16)>,
}

// Tracker URLs may contain private tokens. Keep them out of diagnostics.
impl fmt::Debug for Magnet {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Magnet")
            .field("trackers", &self.trackers.len())
            .field("direct_peers", &self.direct.len())
            .finish_non_exhaustive()
    }
}

pub struct Resolved {
    pub info: Info,
    pub peers: Vec<SocketAddr>,
    /// Original authenticated bencoding. Re-encoding can change the hashes.
    pub raw_info: Vec<u8>,
    /// Validated URLs from the magnet, in order. May contain passkeys.
    pub trackers: Vec<Url>,
}

impl fmt::Debug for Resolved {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Resolved")
            .field("peers", &self.peers.len())
            .field("trackers", &self.trackers.len())
            .field("info_bytes", &self.raw_info.len())
            .finish_non_exhaustive()
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn parse_btih(raw: &str) -> io::Result<[u8; 20]> {
    let bytes = match raw.len() {
        40 => HEXLOWER_PERMISSIVE.decode(raw.as_bytes()),
        32 => BASE32_NOPAD.decode(raw.to_ascii_uppercase().as_bytes()),
        _ => return Err(invalid("invalid btih length")),
    }
    .map_err(|_| invalid("invalid btih encoding"))?;
    bytes.try_into().map_err(|_| invalid("invalid btih"))
}

fn parse_btmh(raw: &str) -> io::Result<[u8; 32]> {
    // BEP 52 fixes both the multihash code (SHA2-256) and digest length.
    let digest = raw
        .strip_prefix("1220")
        .filter(|s| s.len() == 64)
        .ok_or_else(|| invalid("invalid btmh multihash"))?;
    HEXLOWER_PERMISSIVE
        .decode(digest.as_bytes())
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| invalid("invalid btmh encoding"))
}

fn direct_hint(scope: Scope, value: &str) -> io::Result<(String, u16)> {
    if value.contains('%') {
        return Err(invalid("invalid peer endpoint"));
    }
    if let Ok(peer) = value.parse::<SocketAddr>() {
        scope.check(peer)?;
        return Ok((peer.ip().to_string(), peer.port()));
    }
    // IPv6 must have been accepted above in bracketed socket syntax.
    let (host, port) = value
        .rsplit_once(':')
        .filter(|(host, port)| {
            !host.contains([':', '[', ']']) && port.bytes().all(|b| b.is_ascii_digit())
        })
        .ok_or_else(|| invalid("invalid peer endpoint"))?;
    let port = port.parse().map_err(|_| invalid("invalid peer port"))?;
    scope.validate_host(host, port)?;
    Ok((host.to_ascii_lowercase(), port))
}

fn discovery_deadline(timeout: Duration) -> io::Result<Instant> {
    if timeout.is_zero() || timeout > Duration::from_secs(120) {
        return Err(invalid("invalid discovery timeout"));
    }
    Ok(Instant::now() + timeout)
}

fn remaining(until: Instant) -> io::Result<Duration> {
    until
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "magnet discovery deadline expired"))
}

// A stalled first endpoint must not consume the entire discovery budget
// while another source is already known.
fn allowance(left: Duration, cap: u64, fallback: bool) -> Duration {
    let slice = if fallback { left / 2 } else { left };
    slice
        .min(Duration::from_secs(cap))
        .max(Duration::from_nanos(1))
}

impl Magnet {
    /// Accept hex or base32 btih, SHA2-256 btmh or both for a hybrid.
    /// Parse trackers and x.pe without network I/O. Ignore display hints.
    pub fn parse(input: &str) -> io::Result<Self> {
        Self::parse_in(Scope::Loopback, input)
    }

    /// Parse without DNS. The selected scope also applies to every peer
    /// and tracker contacted by subsequent calls to `resolve`.
    pub fn parse_in(scope: Scope, input: &str) -> io::Result<Self> {
        if input.len() > 64 * 1024
            || !input
                .get(..8)
                .is_some_and(|s| s.eq_ignore_ascii_case("magnet:?"))
            || input.contains('#')
            || input.chars().any(char::is_control)
            || !tracker::valid_escapes(input)
        {
            return Err(invalid("invalid magnet URI"));
        }
        let mut v1 = None;
        let mut v2 = None;
        let mut trackers = Vec::new();
        let mut blocked_tracker = None;
        let mut direct = Vec::new();
        for field in input[8..].split('&').filter(|s| !s.is_empty()) {
            let (key, value) = field
                .split_once('=')
                .ok_or_else(|| invalid("invalid magnet parameter"))?;
            let decode = |s: &str| {
                percent_decode_str(s)
                    .decode_utf8()
                    .map(|s| s.into_owned())
                    .map_err(|_| invalid("invalid URI text"))
            };
            let key = decode(key)?.to_ascii_lowercase();
            // The numbered spelling is used by some magnet generators.
            // Apply all normal endpoint, deduplication and consent rules.
            let key = match key.strip_prefix("tr.") {
                Some(n) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => "tr",
                _ => key.as_str(),
            };
            if !matches!(key, "xt" | "tr" | "x.pe") {
                continue;
            }
            let value = decode(value)?;
            if value.chars().any(char::is_control) || value.trim() != value {
                return Err(invalid("invalid magnet value"));
            }
            match key {
                "xt" => {
                    let (scheme, raw) = value
                        .split_at_checked(9)
                        .ok_or_else(|| invalid("invalid magnet topic"))?;
                    if scheme.eq_ignore_ascii_case("urn:btih:") {
                        let hash = parse_btih(raw)?;
                        if v1.replace(hash).is_some_and(|old| old != hash) {
                            return Err(invalid("ambiguous btih"));
                        }
                    } else if scheme.eq_ignore_ascii_case("urn:btmh:") {
                        let hash = parse_btmh(raw)?;
                        if v2.replace(hash).is_some_and(|old| old != hash) {
                            return Err(invalid("ambiguous btmh"));
                        }
                    } else {
                        return Err(invalid("unsupported magnet topic"));
                    }
                }
                "tr" => {
                    let url = Url::parse(&value).map_err(|_| invalid("invalid tracker URL"))?;
                    // Public magnets can include an extra local retracker.
                    // Ignore it only if another explicit source is usable.
                    if let Err(error) = tracker::validate_in(scope, &url) {
                        if error.kind() == io::ErrorKind::PermissionDenied {
                            blocked_tracker = Some(error);
                            continue;
                        }
                        return Err(error);
                    }
                    if !trackers.contains(&url) {
                        trackers.push(url);
                    }
                }
                "x.pe" => {
                    let peer = direct_hint(scope, &value)?;
                    if !direct.contains(&peer) {
                        direct.push(peer);
                    }
                }
                _ => unreachable!(),
            }
            if trackers.len() > MAX_TRACKERS || direct.len() > MAX_PEERS {
                return Err(invalid("too many magnet endpoints"));
            }
        }
        if trackers.is_empty()
            && direct.is_empty()
            && let Some(error) = blocked_tracker
        {
            return Err(error);
        }
        let topics = match (v1, v2) {
            (Some(a), Some(b)) if a == b[..20] => {
                return Err(invalid("ambiguous hybrid identifiers"));
            }
            (Some(a), Some(b)) => Topics::Hybrid(a, b),
            (Some(hash), None) => Topics::V1(hash),
            (None, Some(hash)) => Topics::V2(hash),
            (None, None) => return Err(invalid("missing btih or btmh")),
        };
        Ok(Self {
            scope,
            topics,
            trackers,
            direct,
        })
    }

    /// Explicit sources keep a magnet out of the automatic bare-hash prompt.
    pub fn has_sources(&self) -> bool {
        !self.direct.is_empty() || !self.trackers.is_empty()
    }

    /// Primary tracker, DHT and peer key. The v2 wire prefix is never
    /// sufficient to authenticate metadata or identify a cached torrent.
    pub fn info_hash(&self) -> [u8; 20] {
        self.topics.primary()
    }

    pub fn v1_hash(&self) -> Option<[u8; 20]> {
        self.topics.v1()
    }

    pub fn v2_hash(&self) -> Option<[u8; 32]> {
        self.topics.v2()
    }

    fn verified(
        &self,
        peers: Vec<SocketAddr>,
        fetched: metadata::Fetched,
        guard: cancel::Guard<'_>,
    ) -> io::Result<Resolved> {
        let metadata::Fetched { raw_info, v2 } = fetched;
        let info = match v2 {
            Some(info) => info,
            None => Info::parse(self.info_hash(), &raw_info)?,
        };
        guard.check()?;
        Ok(Resolved {
            info,
            peers,
            raw_info,
            trackers: self.trackers.clone(),
        })
    }

    /// Resolve only after the user explicitly authorizes disclosure
    /// of this unknown hash to DHT nodes and peers. The caller must first rule
    /// out known hashes, including private torrents whose cache is missing.
    /// No tracker or listener is announced. Clearing `enabled` or setting `stop`
    /// cancels discovery and metadata exchange. Use a fresh grant for a retry.
    /// Loopback scope requires explicit loopback bootstrap addresses.
    pub fn resolve_public(
        &self,
        bootstrap: &[SocketAddr],
        timeout: Duration,
        stop: &AtomicBool,
        enabled: &AtomicBool,
    ) -> io::Result<Resolved> {
        let guard = cancel::Guard::permitted(stop, enabled);
        guard.check()?;
        if self.has_sources() {
            return Err(invalid("DHT import requires a magnet without tr or x.pe"));
        }
        self.resolve_after_consent(bootstrap, timeout, stop, enabled, |_| {})
    }

    /// Look up the hash in DHT only after specific, fresh user approval.
    /// For an explicit-source magnet the caller must first observe
    /// `can_retry_public`, rule out known hashes and ask again for this URI.
    /// This separate attempt never announces a listener, contacts an explicit
    /// endpoint or transfers tracker parameters to a DHT node.
    pub fn resolve_after_consent(
        &self,
        bootstrap: &[SocketAddr],
        timeout: Duration,
        stop: &AtomicBool,
        enabled: &AtomicBool,
        mut progress: impl FnMut(DiscoveryProgress) + Send,
    ) -> io::Result<Resolved> {
        let guard = cancel::Guard::permitted(stop, enabled);
        guard.check()?;
        let deadline = discovery_deadline(timeout)?;
        progress(DiscoveryProgress {
            dht: true,
            ..Default::default()
        });
        guard.check()?;
        let budget = allowance(remaining(deadline)?, 8, true);
        let mut peer_id = [0; 20];
        peer_id[..8].copy_from_slice(crate::PEER_PREFIX);
        SystemRandom::new()
            .fill(&mut peer_id[8..])
            .map_err(|_| io::Error::other("metadata peer ID generation failed"))?;
        std::thread::scope(|threads| {
            let (tx, rx) = tokio::sync::mpsc::channel(8);
            std::thread::Builder::new().spawn_scoped(threads, move || {
                dht::lookup_magnet(self.scope, self.info_hash(), bootstrap, budget, guard, tx);
            })?;
            let search = discovery::Search::public(self, deadline, peer_id, rx);
            search.resolve(guard, progress).map(|(result, _)| result)
        })
    }

    /// Blocking one-shot discovery, including a best-effort stopped event
    /// for each contacted tracker. Use the actual listening port. No files
    /// are opened. The same deadline covers tracker and metadata exchanges.
    pub fn resolve(&self, port: u16, timeout: Duration) -> io::Result<Resolved> {
        self.resolve_with_stop(port, timeout, &AtomicBool::new(false))
    }

    /// The caller sets `stop` to cancel discovery, including a stalled
    /// tracker or metadata handshake. A cancelled call returns Interrupted.
    pub fn resolve_with_stop(
        &self,
        port: u16,
        timeout: Duration,
        stop: &AtomicBool,
    ) -> io::Result<Resolved> {
        self.resolve_with_progress(port, timeout, stop, |_| {})
    }

    /// Report aggregate discovery progress without exposing the magnet,
    /// its hash, tracker credentials, hostnames or peer addresses.
    pub fn resolve_with_progress(
        &self,
        port: u16,
        timeout: Duration,
        stop: &AtomicBool,
        progress: impl FnMut(DiscoveryProgress) + Send,
    ) -> io::Result<Resolved> {
        self.resolve_with_hints(port, timeout, stop, progress)
            .map(|(result, _)| result)
    }

    /// Also return up to 32 numeric endpoints from the original x.pe hints.
    /// Include DNS answers already available when the winner is authenticated.
    /// Never substitute addresses learned only from trackers or DHT.
    pub fn resolve_with_hints(
        &self,
        port: u16,
        timeout: Duration,
        stop: &AtomicBool,
        progress: impl FnMut(DiscoveryProgress) + Send,
    ) -> io::Result<(Resolved, Vec<SocketAddr>)> {
        let guard = cancel::Guard::new(stop);
        guard.check()?;
        let deadline = discovery_deadline(timeout)?;
        // A nonzero sentinel avoids announcing as a seed before we know
        // the size of the data. Discovery never sends a completed event.
        let request = Announce::new(self.info_hash(), port, 1)?;
        if !self.has_sources() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                match self.scope {
                    Scope::Loopback => "no peers for magnet",
                    Scope::Public => {
                        "no peers from tr or x.pe; DHT is disabled until verified metadata rules out a private torrent"
                    }
                },
            ));
        }
        let search = discovery::Search::explicit(self, deadline, request);
        search.resolve(guard, progress)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{ErrorKind, Read, Write},
        net::{Ipv4Addr, TcpListener, UdpSocket},
        sync::atomic::Ordering,
        thread,
    };

    const LINK: &str = "magnet:?xt=urn:btih:0000000000000000000000000000000000000000";
    const TIMEOUT: Duration = Duration::from_secs(10);

    #[test]
    fn long_magnets_keep_valid_explicit_trackers_and_never_infer_consent() {
        let mut uri = format!("{LINK}&tr=http://retracker.local/announce");
        assert!(Magnet::parse_in(Scope::Public, &uri).is_err());
        uri.push_str("&dn=");
        uri.push_str(&"a".repeat(33 * 1024));
        for i in 0..32 {
            uri.push_str(&format!("&tr=https://tracker{i}.example.org/announce"));
        }
        let magnet = Magnet::parse_in(Scope::Public, &uri).unwrap();
        assert_eq!(magnet.trackers.len(), 32);
        assert!(magnet.has_sources());
        let extra = format!("{uri}&tr=https://more.example.org/announce");
        assert!(Magnet::parse_in(Scope::Public, &extra).is_err());
        uri.push_str(&"b".repeat(32 * 1024));
        assert!(Magnet::parse_in(Scope::Public, &uri).is_err());
    }

    #[test]
    fn numbered_trackers_are_explicit_and_follow_normal_validation() -> io::Result<()> {
        let url = "http://127.0.0.1:8000/";
        let link = Magnet::parse(&format!("{LINK}&tr.1={url}&tr={url}&TR%2E02={url}two"))?;
        assert!(link.has_sources());
        assert_eq!(link.trackers.len(), 2);
        assert!(Magnet::parse_in(Scope::Public, &format!("{LINK}&tr.3={url}")).is_err());
        assert!(!Magnet::parse(&format!("{LINK}&tr.foo={url}"))?.has_sources());
        let err = link
            .resolve_public(
                &[],
                TIMEOUT,
                &AtomicBool::new(false),
                &AtomicBool::new(true),
            )
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert!(!can_retry_public(&err));
        Ok(())
    }

    #[test]
    fn cancelled_magnet_never_starts_an_announce() -> io::Result<()> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let link = Magnet::parse(&format!(
            "{LINK}&tr=http://{}/announce",
            listener.local_addr()?
        ))?;
        let err = link
            .resolve_with_stop(6881, TIMEOUT, &AtomicBool::new(true))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Interrupted);
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        Ok(())
    }

    #[test]
    fn closing_a_magnet_interrupts_http_and_partial_peer_handshakes() -> io::Result<()> {
        for tracker in [true, false] {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            listener.set_nonblocking(true)?;
            let address = listener.local_addr()?;
            let hint = if tracker {
                format!("tr=http://{address}/announce")
            } else {
                format!("x.pe={address}")
            };
            let link = Magnet::parse(&format!("{LINK}&{hint}"))?;
            let stop = AtomicBool::new(false);
            thread::scope(|scope| -> io::Result<()> {
                let worker = scope.spawn(|| link.resolve_with_stop(6881, TIMEOUT, &stop));
                let deadline = Instant::now() + Duration::from_secs(3);
                let mut stream = loop {
                    match listener.accept() {
                        Ok((socket, _)) => break socket,
                        Err(e)
                            if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline =>
                        {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(e) => return Err(e),
                    }
                };
                stream.set_nonblocking(false)?;
                stream.set_read_timeout(Some(Duration::from_secs(3)))?;
                stream.read_exact(&mut [0; 4])?;
                // A partial reply keeps the worker inside the protocol read.
                stream.write_all(if tracker { b"HTTP" } else { b"\x13Bit" })?;
                let start = Instant::now();
                stop.store(true, Ordering::Release);
                assert_eq!(
                    worker.join().unwrap().unwrap_err().kind(),
                    ErrorKind::Interrupted
                );
                assert!(start.elapsed() < Duration::from_secs(1));
                Ok(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn closing_a_magnet_interrupts_a_silent_udp_tracker() -> io::Result<()> {
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
        socket.set_read_timeout(Some(Duration::from_secs(3)))?;
        let link = Magnet::parse(&format!(
            "{LINK}&tr=udp://{}/announce",
            socket.local_addr()?
        ))?;
        let stop = AtomicBool::new(false);
        thread::scope(|scope| {
            let worker = scope.spawn(|| link.resolve_with_stop(6881, TIMEOUT, &stop));
            let (n, _) = socket.recv_from(&mut [0; 16])?;
            assert_eq!(n, 16);
            let start = Instant::now();
            stop.store(true, Ordering::Release);
            assert_eq!(
                worker.join().unwrap().unwrap_err().kind(),
                ErrorKind::Interrupted
            );
            assert!(start.elapsed() < Duration::from_secs(1));
            Ok(())
        })
    }
}
