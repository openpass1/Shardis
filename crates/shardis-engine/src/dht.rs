//! One bounded BEP 5 lookup for a public torrent. No background routing
//! table, inbound service, or announcement of a temporary UDP socket.

mod identity;
mod protocol;

use std::{
    collections::HashSet,
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    sync::atomic::AtomicBool,
    thread,
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};
use tokio::sync::mpsc;

use crate::{
    metainfo::TorrentFile,
    network::{Scope, cancel::Guard},
};
use identity::Identity;
use protocol::{Query, Reply, Response};

type Id = [u8; 20];
type Transaction = [u8; 4];

const ROUTERS: [&str; 3] = [
    "router.bittorrent.com",
    "router.utorrent.com",
    "dht.transmissionbt.com",
];
const ALPHA: usize = 3;
const K: usize = 8;
const REQUEST_LIMIT: usize = 64;
const PACKET_LIMIT: usize = 512;
const PEER_LIMIT: usize = 128;
const QUERY_TTL: Duration = Duration::from_millis(1200);
const POLL: Duration = Duration::from_millis(5);

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut buffer = [0; N];
    SystemRandom::new()
        .fill(&mut buffer)
        .map_err(|_| io::Error::other("could not initialize DHT identity"))?;
    Ok(buffer)
}

struct Policy<'a> {
    scope: Scope,
    guard: Guard<'a>,
    updates: Option<&'a mpsc::Sender<io::Result<Vec<SocketAddr>>>>,
    ipv4_only: bool,
}

impl Policy<'_> {
    fn check(&self) -> io::Result<()> {
        self.guard.check()?;
        // Closing the bounded stream stops traversal as soon as a metadata
        // peer wins, while retaining the caller's independent consent guard.
        if self.updates.is_some_and(mpsc::Sender::is_closed) {
            return Err(ErrorKind::Interrupted.into());
        }
        Ok(())
    }

    fn allows(&self, addr: SocketAddr) -> bool {
        (!self.ipv4_only || addr.is_ipv4()) && self.scope.allows(addr)
    }
}

fn distance(a: Id, b: Id) -> Id {
    // Bytewise lexicographic comparison is unsigned, big-endian XOR order.
    std::array::from_fn(|i| a[i] ^ b[i])
}

struct Channel {
    socket: UdpSocket,
    identity: Identity,
}

impl Channel {
    fn bind(local: IpAddr) -> io::Result<Self> {
        let socket = UdpSocket::bind((local, 0))?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            identity: Identity::new(random()?, local),
        })
    }
}

#[derive(Clone, Copy)]
struct Node {
    addr: SocketAddr,
    id: Option<Id>, // A bootstrap endpoint has no advertised node ID.
}

struct Pending {
    node: Node,
    transaction: Transaction,
    local_id: Id,
    expires: Instant,
}

struct Responder {
    distance: Id,
    addr: SocketAddr,
    local_id: Id,
    token: Option<Vec<u8>>,
}

struct Search<'a> {
    policy: Policy<'a>,
    families: [bool; 2],
    target: Id,
    candidates: Vec<Node>,
    visited: HashSet<SocketAddr>,
    pending: Vec<Pending>,
    closest: Vec<Responder>,
    peers: Vec<SocketAddr>,
    last_error: Option<io::Error>,
}

impl Search<'_> {
    fn enqueue(&mut self, node: Node) {
        if self.families[usize::from(node.addr.is_ipv6())]
            && self.policy.allows(node.addr)
            && !self.visited.contains(&node.addr)
            && !self.candidates.iter().any(|old| old.addr == node.addr)
        {
            self.candidates.push(node);
        }
    }

    fn rank(&mut self) {
        self.candidates.sort_by_key(|node| {
            (
                node.id.is_none(),
                node.id.map(|id| distance(id, self.target)),
            )
        });
        self.candidates.truncate(REQUEST_LIMIT);
        if self.closest.len() == K {
            let farthest = self.closest[K - 1].distance;
            self.candidates.retain(|node| {
                node.id
                    .is_some_and(|id| distance(id, self.target) < farthest)
            });
        }
    }

    fn request(&mut self, channels: &[Option<Channel>; 2], until: Instant) -> io::Result<()> {
        while self.pending.len() < ALPHA
            && self.visited.len() < REQUEST_LIMIT
            && !self.candidates.is_empty()
            && Instant::now() < until
        {
            self.policy.check()?;
            let node = self.candidates.remove(0);
            self.visited.insert(node.addr);
            let Some(channel) = &channels[usize::from(node.addr.is_ipv6())] else {
                continue;
            };
            let transaction = random()?;
            let local_id = channel.identity.id;
            let method = Query::GetPeers {
                ipv4_only: self.policy.ipv4_only,
            };
            let packet = protocol::query(&local_id, &self.target, &transaction, method);
            self.policy.check()?;
            if let Err(error) = channel.socket.send_to(&packet, node.addr) {
                self.last_error = Some(error);
                continue;
            }
            self.pending.push(Pending {
                node,
                transaction,
                local_id,
                expires: until.min(Instant::now() + QUERY_TTL),
            });
        }
        Ok(())
    }

    fn receive(&mut self, channel: &mut Channel, source: SocketAddr, packet: &[u8]) {
        let Some(i) = self.pending.iter().position(|p| p.node.addr == source) else {
            return;
        };
        let request = &self.pending[i];
        if Instant::now() >= request.expires {
            return;
        }
        let Some(response) = protocol::response(packet, &request.transaction, request.node.id)
        else {
            return;
        };
        match response {
            Response::Rejected => {
                self.pending.swap_remove(i);
                // Never pass arbitrary error text from a node to the user.
                self.last_error = Some(io::Error::new(
                    ErrorKind::InvalidData,
                    "DHT request rejected",
                ));
            }
            Response::Found(reply) => {
                if reply.id == request.local_id {
                    return;
                }
                if let Some(addr) = reply.observed.filter(|&addr| self.policy.allows(addr)) {
                    channel.identity.observe(source.ip(), addr.ip());
                }
                let sent = self.pending.swap_remove(i);
                self.record(sent, reply);
            }
        }
    }

    fn record(&mut self, request: Pending, reply: Reply) {
        for addr in reply.peers {
            if self.peers.len() >= PEER_LIMIT {
                break;
            }
            if self.policy.allows(addr) && !self.peers.contains(&addr) {
                self.peers.push(addr);
            }
        }
        let rank = distance(reply.id, self.target);
        if !self.closest.iter().any(|r| r.distance == rank) {
            self.closest.push(Responder {
                distance: rank,
                addr: request.node.addr,
                local_id: request.local_id,
                token: reply.token,
            });
            self.closest.sort_unstable_by_key(|r| r.distance);
            self.closest.truncate(K);
        }
        for node in reply.nodes {
            if node.id != Some(request.local_id) && node.id != Some(reply.id) {
                self.enqueue(node);
            }
        }
        self.rank();
    }

    fn run(&mut self, channels: &mut [Option<Channel>; 2], until: Instant) -> io::Result<()> {
        // Receive the whole UDP datagram so a truncated prefix cannot be
        // accepted as a smaller, syntactically valid KRPC response.
        let mut buffer = vec![0; 65_536];
        let mut received = 0;
        while Instant::now() < until && self.peers.len() < PEER_LIMIT && received < PACKET_LIMIT {
            self.policy.check()?;
            let now = Instant::now();
            self.pending.retain(|p| p.expires > now);
            self.request(channels, until)?;
            if self.pending.is_empty() {
                break;
            }
            let mut idle = true;
            for (family, channel) in channels.iter_mut().enumerate() {
                if received == PACKET_LIMIT {
                    break;
                }
                let Some(channel) = channel else { continue };
                if let Ok((len, source)) = channel.socket.recv_from(&mut buffer) {
                    idle = false;
                    received += 1;
                    if len <= protocol::MAX_PACKET && family == usize::from(source.is_ipv6()) {
                        let before = self.peers.len();
                        self.receive(channel, source, &buffer[..len]);
                        if let Some(tx) = self.policy.updates
                            && before < self.peers.len()
                        {
                            self.policy.check()?;
                            tx.blocking_send(Ok(self.peers[before..].to_vec()))
                                .map_err(|_| ErrorKind::Interrupted)?;
                        }
                    }
                }
            }
            if idle {
                thread::sleep(POLL.min(until.saturating_duration_since(Instant::now())));
            }
        }
        Ok(())
    }

    /// Best effort. A token is only valid at its issuer, on this source
    /// socket. Never send the listener port without a prior token.
    fn announce(
        &self,
        channels: &[Option<Channel>; 2],
        port: u16,
        deadline: Instant,
    ) -> io::Result<bool> {
        let mut sent = false;
        for node in &self.closest {
            self.policy.check()?;
            if Instant::now() >= deadline {
                break;
            }
            if let Some(token) = &node.token
                && let Some(channel) = &channels[usize::from(node.addr.is_ipv6())]
            {
                let method = Query::Announce { port, token };
                let Ok(transaction) = random() else {
                    continue;
                };
                let packet = protocol::query(&node.local_id, &self.target, &transaction, method);
                self.policy.check()?;
                if let Ok(n) = channel.socket.send_to(&packet, node.addr) {
                    sent |= n == packet.len();
                }
            }
        }
        self.policy.check()?;
        Ok(sent)
    }
}

fn routers(policy: &Policy<'_>, deadline: Instant) -> io::Result<Vec<SocketAddr>> {
    let scope = policy.scope;
    if scope != Scope::Public {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "loopback DHT requires explicit nodes",
        ));
    }
    let mut nodes = Vec::new();
    for host in ROUTERS {
        let budget = deadline.saturating_duration_since(Instant::now()) / 4;
        if budget.is_zero() {
            break;
        }
        // Stop interrupts the resolver. A revoked DHT grant prevents the
        // next resolution even if the current OS lookup is still running.
        let timeout = budget.min(Duration::from_millis(500));
        policy.check()?;
        if let Ok(addresses) = scope.resolve_with_stop(host, 6881, timeout, policy.guard.stop) {
            nodes.extend(addresses.into_iter().filter(|&a| policy.allows(a)).take(4));
        }
    }
    policy.check()?;
    if nodes.is_empty() {
        return Err(io::Error::new(
            ErrorKind::AddrNotAvailable,
            "no public DHT routers resolved",
        ));
    }
    Ok(nodes)
}

/// Blocking, cancellable get_peers traversal. Call only when DHT is allowed
/// for this torrent. The caller must enforce private-torrent policy before
/// disclosing the hash. An empty bootstrap uses DNS only in Public scope.
///
/// Use None for discovery alone. Pass Some(port) only for an active inbound
/// TCP listener on the queried address families. Announcements are best
/// effort and never imply reachability.
pub fn lookup(
    scope: Scope,
    hash: [u8; 20],
    bootstrap: &[SocketAddr],
    announce_port: Option<u16>,
    timeout: Duration,
    stop: &AtomicBool,
) -> io::Result<Vec<SocketAddr>> {
    let policy = Policy {
        scope,
        guard: Guard::new(stop),
        updates: None,
        ipv4_only: false,
    };
    traverse(policy, hash, bootstrap, announce_port, timeout).map(|result| result.peers)
}

// Only for the explicitly authorized magnet import path. The hash may
// still be private, so never publish a listener even if a node sends a token.
pub(crate) fn lookup_magnet(
    scope: Scope,
    hash: Id,
    bootstrap: &[SocketAddr],
    timeout: Duration,
    guard: Guard<'_>,
    updates: mpsc::Sender<io::Result<Vec<SocketAddr>>>,
) {
    let policy = Policy {
        scope,
        guard,
        updates: Some(&updates),
        ipv4_only: false,
    };
    if let Err(error) = traverse(policy, hash, bootstrap, None, timeout) {
        let _ = updates.blocking_send(Err(error));
    }
}

/// Keep lookup results even when none of the closest nodes supply a token.
#[derive(Debug)]
pub struct Discovery {
    pub peers: Vec<SocketAddr>,
    /// At least one announce_peer datagram was sent. This is not an ACK.
    pub announced: bool,
}

/// Compatibility wrapper for callers treating an unsent seed refresh as an error.
/// Use `discover_with_status` to retain addresses even when publication fails.
pub fn discover(
    scope: Scope,
    torrent: &TorrentFile,
    bootstrap: &[SocketAddr],
    announce_v4: Option<u16>,
    timeout: Duration,
    stop: &AtomicBool,
    enabled: &AtomicBool,
) -> io::Result<Vec<SocketAddr>> {
    let result = discover_with_status(
        scope,
        torrent,
        bootstrap,
        announce_v4,
        timeout,
        stop,
        enabled,
    )?;
    if announce_v4.is_some() && !result.announced {
        return Err(io::Error::other("no DHT announcement sent"));
    }
    Ok(result.peers)
}

/// Discover peers for an authenticated public torrent. Never pass an unknown
/// magnet hash here. Private torrents are refused before any network I/O.
///
/// Use Some(port) only while holding an active IPv4 TCP listener for a
/// complete public v1 seed. Publication is best effort, with no IPv6 queries
/// or announcements. None preserves dual-stack discovery for v1, v2 and hybrids.
/// Revoke this run by clearing enabled. Use a fresh flag when re-enabling DHT.
pub fn discover_with_status(
    scope: Scope,
    torrent: &TorrentFile,
    bootstrap: &[SocketAddr],
    announce_v4: Option<u16>,
    timeout: Duration,
    stop: &AtomicBool,
    enabled: &AtomicBool,
) -> io::Result<Discovery> {
    let policy = Policy {
        scope,
        guard: Guard::permitted(stop, enabled),
        updates: None,
        ipv4_only: announce_v4.is_some(),
    };
    policy.check()?;
    if torrent.info.is_private() || (announce_v4.is_some() && torrent.info.is_v2()) {
        return Err(ErrorKind::PermissionDenied.into());
    }
    // TorrentFile.hash is public. Recheck it against the parsed identity,
    // including the independent v1 alias of a hybrid torrent.
    let hash = torrent
        .info
        .v1_hash()
        .unwrap_or_else(|| torrent.info.full_hash()[..20].try_into().unwrap());
    if torrent.hash != hash {
        return Err(ErrorKind::InvalidInput.into());
    }
    traverse(policy, hash, bootstrap, announce_v4, timeout)
}

fn traverse(
    policy: Policy<'_>,
    hash: Id,
    bootstrap: &[SocketAddr],
    announce_port: Option<u16>,
    timeout: Duration,
) -> io::Result<Discovery> {
    policy.check()?;
    if announce_port == Some(0) || bootstrap.len() > REQUEST_LIMIT {
        return Err(ErrorKind::InvalidInput.into());
    }
    for &addr in bootstrap {
        policy.scope.check(addr)?;
    }
    if timeout.is_zero() {
        return Err(ErrorKind::TimedOut.into());
    }
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or(ErrorKind::InvalidInput)?;
    let nodes = if bootstrap.is_empty() {
        routers(&policy, deadline)?
    } else {
        bootstrap.to_vec()
    };
    let (v4, v6) = match policy.scope {
        Scope::Loopback => (Ipv4Addr::LOCALHOST, Ipv6Addr::LOCALHOST),
        Scope::Public => (Ipv4Addr::UNSPECIFIED, Ipv6Addr::UNSPECIFIED),
    };
    policy.check()?;
    let v4 = Channel::bind(v4.into()).ok();
    policy.check()?;
    let v6 = if policy.ipv4_only {
        None
    } else {
        Channel::bind(v6.into()).ok()
    };
    let mut channels = [v4, v6];
    let mut search = Search {
        policy,
        families: channels.each_ref().map(Option::is_some),
        target: hash,
        candidates: Vec::new(),
        visited: HashSet::new(),
        pending: Vec::new(),
        closest: Vec::new(),
        peers: Vec::new(),
        last_error: None,
    };
    for addr in nodes {
        search.enqueue(Node { addr, id: None });
    }
    search.policy.check()?;
    if search.candidates.is_empty() {
        return Err(ErrorKind::AddrNotAvailable.into());
    }
    let until = if announce_port.is_some() {
        deadline - (timeout / 10).min(Duration::from_millis(10))
    } else {
        deadline
    };
    search.run(&mut channels, until)?;
    search.policy.check()?;
    if search.closest.is_empty() {
        return Err(search
            .last_error
            .unwrap_or_else(|| ErrorKind::TimedOut.into()));
    }
    let announced = match announce_port {
        Some(port) => search.announce(&channels, port, deadline)?,
        None => false,
    };
    search.policy.check()?;
    Ok(Discovery {
        peers: search.peers,
        announced,
    })
}
