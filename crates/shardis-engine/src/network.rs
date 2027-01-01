//! Network boundaries shared by discovery, metadata, peer transports and peer exchange.
//! The default is still a self-contained lab. Public mode never falls back
//! to local addresses, including in the presence of DNS rebinding.
pub(crate) mod cancel;
pub(crate) mod http;
mod pacing;
mod uploads;
pub use http::validate_web_seed;
pub use pacing::RequestQueue;
pub(crate) use pacing::Turn;
use std::{
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
pub(crate) use uploads::Ticket;
pub use uploads::UploadSlots;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Scope {
    #[default]
    Loopback,
    Public,
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "address outside network scope",
    )
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_documentation()
        || a == 0
        || a >= 224
        || matches!(
            (a, b, c),
            (100, 64..=127, _) | (192, 0, 0) | (192, 88, 99) | (198, 18..=19, _)
        ))
}

fn public_v6(ip: Ipv6Addr) -> bool {
    let [a, b, ..] = ip.segments();
    // Global unicast only. Excludes link-local, IPv4 aliases, NAT64,
    // 6to4, Teredo, protocol assignments and documentation ranges.
    (0x2000..=0x3fff).contains(&a)
        && a != 0x2002
        && !(a == 0x2001 && (b <= 0x01ff || b == 0x0db8))
        && !(a == 0x3fff && b < 0x1000)
}

fn bare(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

impl Scope {
    /// Discovered peers share one candidate slot per public IP. Loopback tests use a
    /// different port for each independent source on the same machine.
    pub fn same_peer(self, a: SocketAddr, b: SocketAddr) -> bool {
        a == b || (self == Self::Public && a.ip() == b.ip())
    }

    pub fn allows(&self, addr: SocketAddr) -> bool {
        if addr.port() == 0 || matches!(addr,SocketAddr::V6(v) if v.scope_id()!=0) {
            return false;
        }
        match (self, addr.ip()) {
            (Self::Loopback, ip) => ip.is_loopback(),
            (Self::Public, IpAddr::V4(ip)) => public_v4(ip),
            (Self::Public, IpAddr::V6(ip)) => public_v6(ip),
        }
    }
    pub fn check(&self, addr: SocketAddr) -> io::Result<()> {
        if addr.port() == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.allows(addr).then_some(()).ok_or_else(denied)
    }

    pub fn validate_host(&self, host: &str, port: u16) -> io::Result<()> {
        let host = bare(host);
        if let Ok(ip) = host.parse::<IpAddr>() {
            return self.check(SocketAddr::new(ip, port));
        }
        let domain = host.trim_end_matches('.').to_ascii_lowercase();
        let suffix = domain.rsplit('.').next().unwrap_or_default();
        if *self == Self::Loopback
            || port == 0
            || host.len() > 253
            || host.ends_with("..")
            || !domain.contains('.')
            || !suffix.bytes().any(|b| b.is_ascii_alphabetic())
            || matches!(
                suffix,
                "local"
                    | "localhost"
                    | "internal"
                    | "lan"
                    | "home"
                    | "arpa"
                    | "onion"
                    | "invalid"
                    | "test"
                    | "example"
            )
            || domain.split('.').any(|label| {
                label.is_empty()
                    || label.len() > 63
                    || label.starts_with('-')
                    || label.ends_with('-')
                    || !label
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-')
            })
        {
            return Err(denied());
        }
        Ok(())
    }

    /// Resolve once and connect only to one of the returned addresses.
    /// The OS resolver can outlast the caller. Bound even abandoned workers.
    pub fn resolve(&self, host: &str, port: u16, timeout: Duration) -> io::Result<Vec<SocketAddr>> {
        self.resolve_with_stop(host, port, timeout, &AtomicBool::new(false))
    }

    pub(crate) fn resolve_with_stop(
        &self,
        host: &str,
        port: u16,
        timeout: Duration,
        stop: &AtomicBool,
    ) -> io::Result<Vec<SocketAddr>> {
        if stop.load(Ordering::Acquire) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        self.validate_host(host, port)?;
        let host = bare(host);
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        static PENDING: AtomicUsize = AtomicUsize::new(0);
        struct Slot;
        impl Drop for Slot {
            fn drop(&mut self) {
                PENDING.fetch_sub(1, Ordering::Relaxed);
            }
        }
        PENDING
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < 16).then_some(n + 1)
            })
            .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "resolver busy"))?;
        let guard = Slot;
        let (tx, rx) = mpsc::sync_channel(1);
        let scope = *self;
        let name = host.to_owned();
        thread::Builder::new()
            .name("shardis-dns".into())
            .spawn(move || {
                let _slot = guard;
                let addresses = (name.as_str(), port).to_socket_addrs().map(|list| {
                    list.filter(|a| scope.allows(*a))
                        .take(16)
                        .collect::<Vec<_>>()
                });
                let _ = tx.send(addresses);
            })?;
        let started = Instant::now();
        let addresses = loop {
            if stop.load(Ordering::Acquire) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            let left = timeout.saturating_sub(started.elapsed());
            if left.is_zero() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            match rx.recv_timeout(left.min(Duration::from_millis(100))) {
                Ok(list) => break list?,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(io::ErrorKind::BrokenPipe.into());
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        };
        if addresses.is_empty() {
            return Err(denied());
        }
        Ok(addresses)
    }
}

/// Periodic, address-free snapshot of one download group. A connection
/// may allow requests without actually sending data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RequestActivity {
    pub unchoked_peers: u32,
    pub requesting_peers: u32,
    /// Currently connected peers with an accepted block in the last 5 s.
    pub recent_senders: u32,
    pub pieces_in_flight: u32,
    /// Peers at or above their advertised BEP 10 request queue limit.
    pub reqq_full_peers: u32,
    pub disk_jobs: u32,
    pub buffer_wait_peers: u32,
    /// Cumulative waits for local block storage in this run.
    pub buffer_waits: u32,
    /// Cumulative full-block count and turnaround, excluding buffer waits.
    pub full_replies: u64,
    pub reply_time_ms: u64,
}

/// Address-free BEP 19 observations. A returned block still needs verification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WebSeedEvent {
    Attempt,
    Failed,
    Block(u32),
}

/// File-block demand, independent of socket direction and upload grants.
/// No payloads, piece numbers or peer identifiers cross this interface.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UploadActivity {
    Interested,
    Request,
    Cancel,
    Refused,
}

/// Called by the coordinator. Private admission checks also run on network
/// and upload workers. Keep callbacks short and never perform disk I/O.
pub trait Monitor: Send + Sync {
    /// At transfer start, high-priority original file ids (zero-based,
    /// including padding gaps) and whether to fetch file edges first.
    /// These preferences never add files to the authorized selection.
    fn download_priorities(&self) -> (Vec<u32>, bool) {
        (Vec::new(), false)
    }

    /// Opt in to serving rechecked storage on a downloading connection.
    fn duplex(&self) -> bool {
        false
    }
    /// Opt in to BEP 16 on new connections after admission of a complete
    /// public seed. A partial selection or a private session never qualifies.
    fn super_seed(&self) -> bool {
        false
    }
    /// Whether a peer can reuse its own checked copy between requests.
    /// The shared cache still requires separate proof from the storage.
    fn allow_connection_cache(&self) -> bool {
        true
    }
    /// All selected bytes are verified and the host disk queue is drained.
    /// A duplex host may authorize seeding while a partial peer finishes
    /// its last requests. Never block the network on that decision.
    fn ready_to_seed(&self) {}
    /// Keep a useful existing socket or reserve one new outgoing seed dial.
    /// No waiting: a busy host can decline either. Upload slots and bandwidth
    /// are still acquired separately, only when this peer requests data.
    fn try_seed_socket(&self, _address: SocketAddr, _dial: bool) -> Option<Box<dyn Send>> {
        None
    }
    /// Completed outgoing payload writes, for expiring idle seed sockets.
    fn seed_uploaded(&self, _address: SocketAddr) -> u64 {
        0
    }
    /// True if no more active upload slots remain.
    fn uploads_full(&self) -> bool {
        false
    }
    /// Pending inbound connections also have a bounded pool. Let the
    /// listener retire idle sockets even when none has asked for payload.
    fn incoming_full(&self) -> bool {
        self.uploads_full()
    }
    /// Share a 30-second rotation schedule across torrents. Opting in
    /// moves incoming upload admission from accept time to INTERESTED.
    /// Hosts must independently bound pending handshakes and handlers.
    fn upload_slots(&self) -> Option<&UploadSlots> {
        None
    }
    /// Short, nonblocking admission. Drop the lease when interest ends.
    fn try_upload(&self) -> Option<Box<dyn Send>> {
        Some(Box::new(()))
    }
    /// Called only on a blocking worker, before a cold read. No file lock
    /// or piece lease may be held while the host waits for a permit.
    fn before_upload_read(
        &self,
        _bytes: u32,
        _check: &dyn Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        Ok(())
    }
    /// Blocking worker only. A peer can disappear while waiting for credit.
    fn reserve_upload(&self, _bytes: u32, _cancelled: &dyn Fn() -> bool) -> io::Result<()> {
        Ok(())
    }
    /// Called only after a successful frame write. Does not include padding.
    fn uploaded(&self, _address: SocketAddr, _bytes: u32) {}
    fn upload_activity(&self, _activity: UploadActivity) {}
    /// Failure of a local read or piece check, independent of peer I/O.
    fn upload_source_failed(&self, _error: io::Error) {}

    /// Opt in only for a session using one private tracker and no public discovery.
    fn allows_private_session(&self) -> bool {
        false
    }
    /// Rechecked before each transport attempt and incoming BitTorrent reply.
    /// Only authorize endpoints learned from the session's private tracker.
    fn allows_private_peer(&self, _address: SocketAddr) -> bool {
        false
    }
    /// Share the IPv4 UDP port announced by this private session, when bound.
    fn private_connector(&self) -> Option<crate::wire::PrivateConnector> {
        None
    }
    /// Share a single buffer budget across all transfers in a client session.
    /// Return the same instance throughout a transfer, including reconnects.
    fn memory_budget(&self) -> Option<&crate::wire::MemoryBudget> {
        None
    }
    /// Once before attempting any connections in the initial or a replacement group.
    fn group_started(&self) {}

    /// Per-torrent request target and actual outstanding count. Old requests
    /// drain normally if the target shrinks. Both reset on group teardown.
    fn request_window(&self, _limit: usize, _active: usize) {}
    /// Sampled about twice per second. Totals survive group teardown.
    fn request_activity(&self, _sample: RequestActivity) {}
    /// Number of new PEX candidates admitted to this group after filtering.
    /// Empty batches and offers from other discovery sources are not reported.
    fn pex_added(&self, _count: usize) {}
    /// Explicit BEP 19 URLs from a public magnet. Never forward these
    /// strings to other peers, logs or diagnostics. Private sessions and
    /// local checks never consult this method.
    fn web_seeds(&self) -> Vec<String> {
        Vec::new()
    }
    /// Called by the coordinator and HTTP workers. Never report URLs or errors.
    fn web_seed_event(&self, _event: WebSeedEvent) {}
    /// Additional candidates since the last call, subject to the same scope and capacity checks.
    fn candidates(&self) -> Vec<SocketAddr> {
        Vec::new()
    }
    /// Additional candidates within a running group. Hosts that rotate a
    /// bounded pool can skip previously attempted peers before batching.
    /// The limit hints how many slots remain. The coordinator still
    /// independently checks all offers.
    fn additional_candidates(&self, _attempted: &[SocketAddr], _limit: usize) -> Vec<SocketAddr> {
        self.candidates()
    }
    /// Opt in to replacing a group whose connection IDs are exhausted
    /// and whose remaining peers advertise no needed work. The driver
    /// rechecks these offers before reconnecting and honors retry_delay.
    /// Returning nothing leaves the existing group running.
    fn replacement_candidates(&self, _attempted: &[SocketAddr], _limit: usize) -> Vec<SocketAddr> {
        Vec::new()
    }
    /// Optional early retry during a backoff. Return only new candidates
    /// discovered after retry_delay, never a rotation of existing entries.
    /// Hosts without late discovery retain the original retry schedule.
    fn fresh_candidates(&self) -> Vec<SocketAddr> {
        Vec::new()
    }
    /// A peer group stopped making progress. All of its sockets and
    /// outstanding disk work have been drained before this notification.
    fn exhausted(&self) {}
    /// Opt in to reconnecting without a new disk scan. The first loss
    /// (and the first after verified progress) has failures=1. Return None
    /// to propagate the last network error. Storage errors never retry.
    fn retry_delay(&self, _failures: u32) -> Option<Duration> {
        None
    }
    /// A valid handshake makes a PEX candidate eligible for later retries.
    fn peer_connected(&self, _address: SocketAddr) {}
    /// The first accepted block from a dialled BitTorrent peer. Neither
    /// incoming source ports nor web seed addresses are dial targets.
    fn useful_peer(&self, _address: SocketAddr) {}
    fn peers(&self, _peers: &[Peer]) {}
    /// Read-only scheduling hint, also used to distinguish rate limiting
    /// from a stalled swarm. A positive result reserves no bandwidth.
    fn can_request(&self) -> bool {
        true
    }
    fn requested(&self, _bytes: u32) {}
    /// Optionally share a FIFO queue and report the earliest permitted time.
    /// Use one stable queue per budget. Return None without a rate limit.
    fn request_schedule(&self) -> Option<(&RequestQueue, Instant)> {
        None
    }

    /// Reserve the exact block length immediately before enqueueing a request.
    /// Return false without waiting or charging to defer scheduling.
    /// The default preserves the two legacy callbacks. Their separate check
    /// and charge are not atomic across sessions sharing a counter. Such
    /// monitors must override this method and perform both under one lock.
    fn try_reserve_request(&self, bytes: u32) -> bool {
        if !self.can_request() {
            return false;
        }
        self.requested(bytes);
        true
    }
    /// A sendable request waited on our rate limit. Only reported while
    /// no issued request or disk operation could be making progress.
    fn request_waited(&self, _elapsed: Duration) {}
    fn downloaded(&self, _block: crate::pieces::Block) {}
    fn allows_candidate(&self, _addr: SocketAddr) -> bool {
        true
    }
    /// A complete piece assembled from network data failed verification.
    /// Report every failed check, even when no single peer can be blamed.
    /// Initial disk scans and I/O errors do not produce this event.
    fn hash_failed(&self, _index: u32) {}
    fn corrupt(&self, _source: SocketAddr) {}
}
#[derive(Clone, Copy, Debug)]
pub struct Peer {
    pub address: SocketAddr,
    /// Connection or BitTorrent handshake is still in progress.
    pub connecting: bool,
    pub connected: bool,
    pub seed: bool,
    pub received: u64,
}

/// Connection policy for outbound peer traffic only. Metadata lookups and
/// tracker, DHT and incoming connections have separate transports.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerTransport {
    #[default]
    Tcp,
    /// Fall back on timeout, refusal or close before the first TCP reply byte.
    TcpThenUtp,
    Utp,
}

#[derive(Clone, Default)]
pub struct Network {
    pub scope: Scope,
    pub transport: PeerTransport,
    pub pex: bool,
    pub peer_id: Option<[u8; 20]>,
    pub monitor: Option<Arc<dyn Monitor>>,
}

impl Network {
    pub(crate) fn private_session(&self, scope: Scope) -> io::Result<&dyn Monitor> {
        self.monitor
            .as_deref()
            .filter(|m| self.scope == scope && !self.pex && m.allows_private_session())
            .ok_or_else(denied)
    }

    pub(crate) fn check_peer(&self, private: Option<Scope>, addr: SocketAddr) -> io::Result<()> {
        self.scope.check(addr)?;
        if let Some(scope) = private
            && !self.private_session(scope)?.allows_private_peer(addr)
        {
            return Err(denied());
        }
        Ok(())
    }
}

impl fmt::Debug for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Network")
            .field("scope", &self.scope)
            .field("transport", &self.transport)
            .field("pex", &self.pex)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn default_request_reservation_charges_legacy_monitors_once_on_success() {
        #[derive(Default)]
        struct Legacy(AtomicUsize);
        impl Monitor for Legacy {
            fn can_request(&self) -> bool {
                self.0.load(Ordering::Relaxed) == 0
            }
            fn requested(&self, bytes: u32) {
                self.0.fetch_add(bytes as usize, Ordering::Relaxed);
            }
        }

        let monitor = Legacy::default();
        assert!(monitor.try_reserve_request(37));
        assert!(!monitor.try_reserve_request(41));
        assert_eq!(monitor.0.load(Ordering::Relaxed), 37);
    }

    #[test]
    fn public_and_lab_scopes_are_disjoint() {
        for ip in [
            "127.0.0.1",
            "127.8.9.4",
            "::1",
            "10.0.0.1",
            "192.168.3.15",
            "172.16.0.1",
            "100.64.5.1",
            "169.254.169.254",
            "0.0.0.0",
            "198.18.0.1",
            "203.0.113.1",
            "224.0.0.1",
            "255.255.255.255",
            "fe80::1",
            "::ffff:127.0.0.1",
            "2002:7f00:1::",
            "64:ff9b::a00:1",
            "fc00::1",
            "2001:db8::1",
            "3fff::1",
            "::",
        ] {
            let addr = SocketAddr::new(ip.parse().unwrap(), 6881);
            assert!(!Scope::Public.allows(addr), "{ip}");
            assert_eq!(Scope::Loopback.allows(addr), addr.ip().is_loopback());
        }
        for ip in ["1.1.1.1", "2606:4700:4700::1111"] {
            let addr = SocketAddr::new(ip.parse().unwrap(), 6881);
            assert!(Scope::Public.allows(addr));
            assert!(!Scope::Loopback.allows(addr));
        }
    }

    #[test]
    fn rejects_special_names_before_dns() {
        for host in [
            "localhost",
            "a.local",
            "test.internal",
            "192.168.1.1",
            "[::1]",
            "127.1",
            "[::ffff:10.0.0.1]",
            "bad..com",
            "foo.com%00",
            "foo.home.arpa",
        ] {
            assert!(Scope::Public.validate_host(host, 443).is_err());
        }
        assert!(
            Scope::Loopback
                .validate_host("tracker.example.com", 80)
                .is_err()
        );
        assert_eq!(
            Scope::Loopback
                .resolve("[::1]", 81, Duration::ZERO)
                .unwrap(),
            ["[::1]:81".parse::<SocketAddr>().unwrap()]
        );
    }
}
