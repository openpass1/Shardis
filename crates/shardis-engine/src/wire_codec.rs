//! Base BEP 3 framing. Extension negotiation is opt-in. Both the idle timeout
//! and the total transfer deadline apply even to partially received frames.

#[path = "wire_fast.rs"]
mod fast;
pub(super) use fast::{FAST, Hints};

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{SocketAddr, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use ring::rand::{SecureRandom, SystemRandom};

use super::{BLOCK_SIZE, Block, V1, invalid};
use crate::{
    metadata::{PublicInfo, Responder},
    network::{Network, Scope},
    pex,
};

pub(super) const HEADER: &[u8] = b"\x13BitTorrent protocol";
pub(super) const IDLE: Duration = Duration::from_secs(10);
pub(super) const PUBLIC_IDLE: Duration = Duration::from_secs(180);
pub(super) const TRANSFER_LIMIT: Duration = Duration::from_secs(60);
pub(super) const FRAME_CAPACITY: usize = BLOCK_SIZE as usize + 9;
const POLL_INTERVAL: Duration = Duration::from_millis(100);
const V2_UPGRADE: u8 = 0x10; // BEP 52, fourth most significant bit in reserved[7]

pub(super) enum Event<'a> {
    Control,
    Metadata(Vec<u8>, bool),
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    AllowedFast(u32),
    Suggest(u32),
    Bitfield(Vec<bool>),
    Request(Block),
    Cancel(Block),
    Reject(Block),
    HashRequest(&'a super::hashes::Request),
    Block(Block, &'a [u8]),
    Closed,
}

// A TCP reader can be sleeping while a download completes its next piece.
// On Windows every Waker::wake posts an IOCP packet. Keep at most one
// outstanding notification per connection, even if a writer stalls.
const PIECE_READY: mio::Token = mio::Token(1);

#[derive(Debug)]
pub(super) struct PieceSignal {
    waker: mio::Waker,
    queued: AtomicBool,
}

impl PieceSignal {
    pub(super) fn post(&self) {
        if !self.queued.swap(true, Ordering::AcqRel) && self.waker.wake().is_err() {
            // Periodic updates remain the fallback when the OS cannot wake us.
            self.queued.store(false, Ordering::Release);
        }
    }
}

// Cancelling a blocking recv by shutting down a duplicate socket does not
// reliably wake an in-progress Winsock operation. In the desktop seeder use
// nonblocking I/O and check the signal even in an incomplete handshake.
struct Interruptible {
    stream: mio::net::TcpStream,
    poll: mio::Poll,
    events: mio::Events,
    interest: mio::Interest,
    signal: Option<Arc<PieceSignal>>,
    stop: Arc<AtomicBool>,
}

impl Interruptible {
    fn new(socket: TcpStream, stop: Arc<AtomicBool>) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        let mut stream = mio::net::TcpStream::from_std(socket);
        let poll = mio::Poll::new()?;
        poll.registry()
            .register(&mut stream, mio::Token(0), mio::Interest::READABLE)?;
        Ok(Self {
            stream,
            poll,
            events: mio::Events::with_capacity(2),
            interest: mio::Interest::READABLE,
            signal: None,
            stop,
        })
    }

    fn watch(&mut self, log: &super::PieceLog) {
        if self.signal.is_none()
            && let Ok(waker) = mio::Waker::new(self.poll.registry(), PIECE_READY)
        {
            let signal = Arc::new(PieceSignal {
                waker,
                queued: AtomicBool::new(false),
            });
            log.watch(&signal);
            self.signal = Some(signal);
        }
    }

    fn perform(
        &mut self,
        timeout: Duration,
        between_frames: bool,
        interest: mio::Interest,
        authorization: &Authorization,
        mut op: impl FnMut(&mut mio::net::TcpStream) -> io::Result<usize>,
    ) -> io::Result<usize> {
        let start = Instant::now();
        loop {
            // read_exact/write_all retry Interrupted, so use ConnectionAborted.
            if self.stop.load(Ordering::Acquire) {
                return Err(ErrorKind::ConnectionAborted.into());
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Err(ErrorKind::TimedOut.into());
            }
            authorization.check()?;
            match op(&mut self.stream) {
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                other => return other,
            }
            // Windows rearms all registered interests on WouldBlock.
            // A writable socket must not wake a reader waiting for data.
            if self.interest != interest {
                self.poll
                    .registry()
                    .reregister(&mut self.stream, mio::Token(0), interest)?;
                self.interest = interest;
            }
            self.poll
                .poll(&mut self.events, Some(remaining.min(POLL_INTERVAL)))?;
            if let Some(signal) = &self.signal
                && self.events.iter().any(|event| event.token() == PIECE_READY)
            {
                signal.queued.store(false, Ordering::Release);
                // Only the wait for the first prefix byte can yield to HAVE.
                // Partial reads and writes keep their original deadline.
                if between_frames {
                    return Err(ErrorKind::Interrupted.into());
                }
            }
        }
    }
}

pub(super) enum PeerSocket {
    Tcp(TcpStream),
    Utp(super::UtpPeer),
}

impl From<TcpStream> for PeerSocket {
    fn from(stream: TcpStream) -> Self {
        Self::Tcp(stream)
    }
}

enum Socket {
    Utp(super::UtpPeer),
    Timed(TcpStream),
    Cancellable(Interruptible),
}

// The tracker can revoke a peer during a partial handshake, a disk read
// or a wait for socket capacity. Public sessions skip this check.
struct Authorization(Option<(Network, SocketAddr)>);

impl Authorization {
    fn check(&self) -> io::Result<()> {
        if let Some((network, addr)) = &self.0 {
            network.check_peer(Some(network.scope), *addr)?;
        }
        Ok(())
    }
}

pub(super) struct Connection {
    socket: Socket,
    pub(super) geometry: Geometry,
    pub(super) hints: Hints,
    remote: std::net::IpAddr,
    authorization: Authorization,
    deadline: Instant,
    frame_idle: Duration,
    pub(super) upload_poll: Option<Duration>,
    first: bool,
    extensions: Option<pex::Receiver>,
    metadata: Option<Responder>,
    pub(super) choked: bool,
    pub(super) have: Vec<bool>,
}

pub(super) fn endpoints(scope: Scope, local: SocketAddr, remote: SocketAddr) -> io::Result<()> {
    // An Internet connection behind NAT normally has a private local address.
    // In the lab both ends must be loopback, regardless of the listening bind.
    if scope == Scope::Loopback {
        scope.check(local)?;
    } else {
        let ip = local.ip().to_canonical();
        if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() || local.port() == 0 {
            return Err(ErrorKind::PermissionDenied.into());
        }
    }
    scope.check(remote)
}

#[test]
fn nat_allows_a_private_bind_but_never_a_private_public_peer() {
    let nat = ([192, 168, 1, 2], 50000).into();
    let peer = ([1, 1, 1, 1], 6881).into();
    let local = ([127, 0, 0, 1], 6881).into();
    assert!(endpoints(Scope::Public, nat, peer).is_ok());
    assert!(endpoints(Scope::Public, peer, nat).is_err());
    assert!(endpoints(Scope::Public, local, peer).is_err());
    assert!(endpoints(Scope::Loopback, nat, local).is_err());
    assert!(endpoints(Scope::Loopback, local, peer).is_err());
}

#[test]
fn publications_wake_each_live_tcp_reader_only_between_frames() -> io::Result<()> {
    let log = super::PieceLog::default();
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let connect = || -> io::Result<_> {
        let client = TcpStream::connect(listener.local_addr()?)?;
        let mut reader = Interruptible::new(listener.accept()?.0, Arc::default())?;
        reader.watch(&log);
        Ok((client, reader))
    };
    let (_first, mut a) = connect()?;
    let (_second, mut b) = connect()?;
    let wait = |reader: &mut Interruptible| -> io::Result<()> {
        // With no input, the only way out before timeout is a notification.
        let result = reader.perform(
            IDLE,
            true,
            mio::Interest::READABLE,
            &Authorization(None),
            |stream| stream.read(&mut [0; 1]),
        );
        assert_eq!(result.unwrap_err().kind(), ErrorKind::Interrupted);
        assert!(
            !reader
                .signal
                .as_ref()
                .unwrap()
                .queued
                .load(Ordering::Acquire)
        );
        Ok(())
    };
    for index in 0..1024 {
        log.push(index);
    }
    wait(&mut a)?;
    wait(&mut b)?;
    // A burst of HAVE updates must not leave one IOCP packet per piece.
    for reader in [&mut a, &mut b] {
        reader.poll.poll(&mut reader.events, Some(Duration::ZERO))?;
        assert!(reader.events.iter().all(|e| e.token() != PIECE_READY));
    }
    log.push(1024);
    // A wake cannot interrupt an unfinished frame. Simulate a WouldBlock
    // followed by a successful read on the next attempt.
    let mut attempts = 0;
    let n = a.perform(
        IDLE,
        false,
        mio::Interest::READABLE,
        &Authorization(None),
        |_| {
            attempts += 1;
            if attempts == 1 {
                Err(ErrorKind::WouldBlock.into())
            } else {
                Ok(3)
            }
        },
    )?;
    assert_eq!(n, 3);
    wait(&mut b)?;
    drop(b);
    log.finish();
    wait(&mut a)?;
    Ok(())
}

#[test]
fn live_ticks_preserve_partial_frames_and_never_renew_the_idle_limit() -> io::Result<()> {
    use std::{
        net::{Ipv4Addr, TcpListener},
        thread,
    };
    let meta = V1::new([2; 20], 3, BLOCK_SIZE, &[[0; 20]])?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut client = TcpStream::connect_timeout(&listener.local_addr()?, IDLE)?;
    client.set_write_timeout(Some(IDLE))?;
    client.write_all(&Geometry::from(&meta).handshake(Some([3; 20]))?)?;
    client.write_all(&INTERESTED[..1])?;
    let mut peer = Connection::accept(
        listener.accept()?.0,
        &meta,
        IDLE,
        &Network {
            peer_id: Some([4; 20]),
            ..Network::default()
        },
        Some(Arc::default()),
    )?;
    let mut frame = [0; 1];
    let log = super::PieceLog::default();
    peer.watch_pieces(&log);
    thread::scope(|scope| {
        let rest = scope.spawn(|| {
            thread::sleep(POLL_INTERVAL);
            log.push(0);
            thread::sleep(POLL_INTERVAL);
            client.write_all(&INTERESTED[1..])
        });
        assert!(matches!(
            peer.receive_with_idle(&mut frame, |_| Ok(true))?,
            Event::Interested
        ));
        rest.join().unwrap()
    })?;
    peer.frame_idle = POLL_INTERVAL * 2;
    let idle = peer.receive_with_idle(&mut frame, |p| {
        p.announce(0)?;
        Ok(true)
    });
    assert!(matches!(idle, Err(e) if e.kind() == ErrorKind::TimedOut));
    assert!(
        Instant::now() < peer.deadline,
        "wait continued until total timeout"
    );
    // A peer that sent only the prefix must not occupy a worker until
    // the (much later) session deadline.
    let deadline = peer.deadline;
    client.write_all(&INTERESTED[..4])?;
    let partial = peer.receive_with_idle(&mut frame, |_| Ok(true));
    assert!(matches!(partial, Err(e) if e.kind() == ErrorKind::TimedOut));
    assert_eq!(deadline, peer.deadline);
    assert!(Instant::now() < deadline);
    Ok(())
}

/// Negotiated framing for a single connection. Strict v1 peers (including
/// librqbit) need complete 16 KiB blocks even across an explicit pad file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Protocol {
    #[default]
    V1,
    V2,
    HybridV1 {
        last: u32,
        last_size: u32,
    },
}

impl Protocol {
    /// Only translate a request for an actual block. The picker never
    /// schedules an all-padding block or asks across a piece boundary.
    pub(super) fn on_wire(self, mut block: Block) -> Block {
        if let Self::HybridV1 { last, last_size } = self {
            block.len = if block.index == last {
                BLOCK_SIZE.min(last_size.saturating_sub(block.begin))
            } else {
                BLOCK_SIZE
            };
        }
        block
    }
}

// Copy only the geometry needed to validate frames. No worker owns or borrows
// the list of hashes, which stays with the piece verifier.
#[derive(Clone)]
pub(super) struct Geometry {
    pub(super) fast: bool,
    pub(super) granted: Vec<u32>,
    suggest_next: bool,
    info_hash: [u8; 20],
    hybrid_v2: Option<[u8; 20]>,
    count: usize,
    piece_size: u32,
    last_size: u32,
    // BEP 52 can have a short final piece for every file. All connections
    // share just the lengths, without copying any hash layers.
    lengths: Option<Arc<[u32]>>,
}

impl From<&V1<'_>> for Geometry {
    fn from(meta: &V1<'_>) -> Self {
        Self {
            fast: false,
            granted: Vec::new(),
            suggest_next: false,
            info_hash: meta.info_hash,
            hybrid_v2: match meta.hashes {
                super::Hashes::V2 { full, pieces } if pieces.v1_hash().is_some() => {
                    Some(full[..20].try_into().unwrap())
                }
                _ => None,
            },
            count: meta.hashes.len(),
            piece_size: meta.piece_size,
            last_size: ((meta.length - 1) % u64::from(meta.piece_size) + 1) as u32,
            lengths: match meta.hashes {
                super::Hashes::V1(_) => None,
                super::Hashes::V2 { pieces, .. } => Some(pieces.lengths()),
            },
        }
    }
}

impl Geometry {
    pub(super) fn protocol(&self) -> Protocol {
        if self.is_v2() {
            Protocol::V2
        } else if self.hybrid_v2.is_some() {
            Protocol::HybridV1 {
                last: self.count as u32 - 1,
                last_size: self.last_size,
            }
        } else {
            Protocol::V1
        }
    }

    pub(super) fn is_v2(&self) -> bool {
        self.lengths.is_some() && self.hybrid_v2.is_none_or(|prefix| prefix == self.info_hash)
    }

    pub(super) fn handshake(&self, peer_id: Option<[u8; 20]>) -> io::Result<[u8; 68]> {
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(HEADER);
        if self.hybrid_v2.is_some() && !self.is_v2() {
            hello[27] |= V2_UPGRADE;
        }
        hello[28..48].copy_from_slice(&self.info_hash);
        if let Some(id) = peer_id {
            hello[48..].copy_from_slice(&id);
        } else {
            hello[48..56].copy_from_slice(crate::PEER_PREFIX);
            SystemRandom::new()
                .fill(&mut hello[56..])
                .map_err(|_| io::Error::other("peer ID generation failed"))?;
        }
        Ok(hello)
    }

    /// A hybrid can use either protocol on the same listener. Only the
    /// two identifiers of the already reconciled info dictionary qualify.
    /// Selecting the v1 framing never disables v2 verification on disk.
    pub(super) fn negotiate(
        &mut self,
        hello: &[u8; 68],
        remote: &[u8; 68],
        outgoing: bool,
    ) -> io::Result<()> {
        if &remote[..20] != HEADER || remote[48..] == hello[48..] {
            return Err(invalid("unexpected BitTorrent handshake"));
        }
        self.fast = hello[27] & remote[27] & FAST != 0;
        let id = &remote[28..48];
        if let Some(prefix) = self.hybrid_v2
            && (id == prefix || (id == self.info_hash && !outgoing && remote[27] & V2_UPGRADE != 0))
        {
            self.info_hash = prefix;
            return Ok(());
        }
        if id != self.info_hash {
            return Err(invalid("unexpected BitTorrent handshake"));
        }
        Ok(())
    }

    pub(super) fn validate_piece(&self, index: u32) -> io::Result<()> {
        if index as usize >= self.count {
            return Err(invalid("unknown piece index"));
        }
        Ok(())
    }

    pub(super) fn validate_block(&self, block: Block) -> io::Result<()> {
        self.validate_range(block, false)
    }

    fn validate_range(&self, block: Block, request: bool) -> io::Result<()> {
        self.validate_piece(block.index)?;
        // libtorrent requests whole blocks over an explicit BEP 47 gap
        // even after upgrade. Replies to our own v2 reads must be short.
        let len = if let Some(lengths) = &self.lengths
            && !(request && self.hybrid_v2.is_some())
        {
            lengths[block.index as usize]
        } else if block.index as usize + 1 == self.count {
            self.last_size
        } else {
            self.piece_size
        };
        if !(1..=BLOCK_SIZE).contains(&block.len)
            || block.begin >= len
            || block.len > len - block.begin
        {
            return Err(invalid("block crosses piece boundary"));
        }
        Ok(())
    }
}

fn frame(id: u8, fields: &[u32], payload: &[u8]) -> Vec<u8> {
    let size = 1 + 4 * fields.len() + payload.len();
    let mut frame = Vec::with_capacity(4 + size);
    frame.extend_from_slice(&(size as u32).to_be_bytes());
    frame.push(id);
    for field in fields {
        frame.extend_from_slice(&field.to_be_bytes());
    }
    frame.extend_from_slice(payload);
    frame
}

pub(super) const INTERESTED: &[u8] = &[0, 0, 0, 1, 2];

pub(super) fn bitfield(bits: &[u8]) -> Vec<u8> {
    frame(5, &[], bits)
}

pub(super) fn extension(id: u8, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(6 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32 + 2).to_be_bytes());
    frame.extend_from_slice(&[20, id]);
    frame.extend_from_slice(payload);
    frame
}

pub(super) const REQUEST_SIZE: usize = 17;

pub(super) fn request(b: Block) -> [u8; REQUEST_SIZE] {
    let mut bytes = [0; REQUEST_SIZE];
    bytes[..5].copy_from_slice(&[0, 0, 0, 13, 6]);
    bytes[5..9].copy_from_slice(&b.index.to_be_bytes());
    bytes[9..13].copy_from_slice(&b.begin.to_be_bytes());
    bytes[13..].copy_from_slice(&b.len.to_be_bytes());
    bytes
}

pub(super) fn reject(b: Block) -> Vec<u8> {
    frame(16, &[b.index, b.begin, b.len], &[])
}

pub(super) fn cancel(b: Block) -> Vec<u8> {
    frame(8, &[b.index, b.begin, b.len], &[])
}

pub(super) fn piece(b: Block, bytes: &[u8]) -> Vec<u8> {
    frame(7, &[b.index, b.begin], bytes)
}

/// Only for validated requests reaching an explicit hybrid pad file.
pub(super) fn padded_piece(block: Block, bytes: &[u8]) -> Vec<u8> {
    debug_assert!(bytes.len() <= block.len as usize);
    let mut data = piece(block, bytes);
    if bytes.len() < block.len as usize {
        let size = 9 + block.len;
        data[..4].copy_from_slice(&size.to_be_bytes());
        data.resize(4 + size as usize, 0);
    }
    data
}

pub(super) fn have(index: u32) -> Vec<u8> {
    let mut message = Vec::with_capacity(9);
    append_have(&mut message, index);
    message
}

pub(super) fn append_have(out: &mut Vec<u8>, index: u32) {
    out.extend_from_slice(&[0, 0, 0, 5, 4]);
    out.extend_from_slice(&index.to_be_bytes());
}

impl Connection {
    pub(super) fn connect(addr: SocketAddr, meta: &V1<'_>) -> io::Result<Self> {
        if meta.private_scope.is_some() || !Scope::Loopback.allows(addr) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Self::open(
            TcpStream::connect_timeout(&addr, IDLE)?.into(),
            meta,
            true,
            TRANSFER_LIMIT,
            &Network::default(),
            None,
        )
    }

    pub(super) fn accept(
        stream: impl Into<PeerSocket>,
        meta: &V1<'_>,
        limit: Duration,
        network: &Network,
        stop: Option<Arc<AtomicBool>>,
    ) -> io::Result<Self> {
        Self::open(stream.into(), meta, false, limit, network, stop)
    }

    fn open(
        socket: PeerSocket,
        meta: &V1<'_>,
        outgoing: bool,
        limit: Duration,
        network: &Network,
        stop: Option<Arc<AtomicBool>>,
    ) -> io::Result<Self> {
        let scope = network.scope;
        let address = match &socket {
            PeerSocket::Tcp(stream) => stream.peer_addr()?,
            PeerSocket::Utp(peer) => peer.remote_addr(),
        };
        network.check_peer(meta.private_scope, address)?;
        let socket = match socket {
            PeerSocket::Tcp(socket) => {
                endpoints(scope, socket.local_addr()?, address)?;
                socket.set_nodelay(true)?;
                match stop {
                    None => Socket::Timed(socket),
                    Some(stop) => Socket::Cancellable(Interruptible::new(socket, stop)?),
                }
            }
            PeerSocket::Utp(mut peer) => {
                peer.prepare(scope, stop)?;
                Socket::Utp(peer)
            }
        };
        let mut peer = Self {
            socket,
            geometry: Geometry::from(meta),
            hints: Hints::default(),
            remote: address.ip(),
            authorization: Authorization(meta.private_scope.map(|_| (network.clone(), address))),
            deadline: Instant::now()
                .checked_add(limit)
                .ok_or_else(|| invalid("invalid connection deadline"))?,
            upload_poll: None,
            frame_idle: if scope == Scope::Public {
                PUBLIC_IDLE
            } else {
                IDLE
            },
            first: true,
            extensions: None,
            metadata: None,
            choked: true,
            have: vec![false; meta.hashes.len()],
        };
        let mut hello = peer.geometry.handshake(network.peer_id)?;
        if outgoing {
            peer.write_all(&hello)?;
        }
        let remote = if let Socket::Utp(p) = &peer.socket {
            p.hello
        } else {
            let mut remote = [0; 68];
            peer.before(Instant::now() + IDLE, |p| p.read_exact(&mut remote))?;
            remote
        };
        // Only offer Fast on the full swarm and upload paths. The simple
        // blocking downloader and private torrents keep their legacy flags.
        if !outgoing && meta.private_scope.is_none() {
            hello[27] |= remote[27] & FAST;
        }
        peer.geometry.negotiate(&hello, &remote, outgoing)?;
        if !outgoing {
            // Accepted sockets can join the download scheduler, but never
            // participate in peer discovery, even when outbound PEX is on.
            if meta.private_scope.is_none() && remote[25] & pex::EXTENDED != 0 {
                hello[25] |= pex::EXTENDED;
                peer.extensions = Some(pex::Receiver::default());
            }
            hello[27] &= !V2_UPGRADE;
            hello[28..48].copy_from_slice(&peer.geometry.info_hash);
            peer.write_all(&hello)?;
        }
        Ok(peer)
    }

    pub(super) fn interested(&mut self) -> io::Result<()> {
        self.write_all(INTERESTED)
    }

    pub(super) fn request(&mut self, b: Block) -> io::Result<()> {
        self.write_all(&request(b))
    }

    pub(super) fn announce(&mut self, index: u32) -> io::Result<()> {
        if self.have.get(index as usize) != Some(&true) {
            self.write_all(&have(index))?;
        }
        Ok(())
    }

    pub(super) fn offer_metadata(&mut self, info: &PublicInfo) {
        // The private handshake never negotiates BEP 10.
        if self.extensions.is_some() && !self.is_v2() {
            self.metadata = Some(Responder::new(info));
        }
    }

    #[cfg(test)]
    pub(super) fn advertise(&mut self, have: &[bool], duplex: bool) -> io::Result<()> {
        self.advertise_limited(have, duplex, false)
    }

    pub(super) fn advertise_limited(
        &mut self,
        have: &[bool],
        duplex: bool,
        super_seed: bool,
    ) -> io::Result<()> {
        if have.len() != self.have.len() {
            return Err(invalid("wrong number of pieces in local bitfield"));
        }
        let mut bitfield = vec![0; have.len().div_ceil(8)];
        for (index, present) in have.iter().enumerate() {
            if *present {
                bitfield[index / 8] |= 0x80 >> (index % 8);
            }
        }
        let initial =
            self.geometry
                .initial_map(Some(frame(5, &[], &bitfield)), self.remote, super_seed);
        self.write_all(&initial)?;
        if self.extensions.is_some() {
            let hello = match &self.metadata {
                Some(responder) => responder.handshake(duplex),
                None => pex::handshake(false, duplex),
            };
            self.write_all(&extension(0, hello.as_bytes()))?;
        }
        Ok(())
    }

    pub(super) fn take_request_limit(&mut self) -> Option<usize> {
        self.extensions.as_mut()?.take_request_limit()
    }

    pub(super) fn unchoke(&mut self) -> io::Result<()> {
        self.write_all(&frame(1, &[], &[]))
    }

    // BEP 9 and BEP 52 frames can exceed one reservation by their header.
    // Waiting for bandwidth must not keep a piece buffer or outlive Stop.
    pub(super) fn write_paced(
        &mut self,
        frame: &[u8],
        mut charge: u32,
        reserve: &mut impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<()> {
        while charge > 0 {
            self.check()?;
            let n = charge.min(BLOCK_SIZE);
            reserve(n)?;
            charge -= n;
        }
        self.check()?;
        self.write_all(frame)
    }

    pub(super) fn send_block(&mut self, b: Block, bytes: &[u8]) -> io::Result<()> {
        self.write_all(&piece(b, bytes))
    }

    pub(super) fn can_request(&self, index: u32) -> bool {
        !self.choked && self.have[index as usize]
    }

    pub(super) fn is_v2(&self) -> bool {
        self.geometry.is_v2()
    }

    pub(super) fn receive<'a>(&mut self, buffer: &'a mut [u8]) -> io::Result<Event<'a>> {
        self.receive_with_idle(buffer, |_| Ok(false))
    }

    pub(super) fn watch_pieces(&mut self, log: &super::PieceLog) {
        if let Socket::Cancellable(socket) = &mut self.socket {
            socket.watch(log);
        }
    }

    // The callback sends pending announcements and returns true while
    // more pieces may become available, even without an incoming request.
    pub(super) fn receive_with_idle<'a>(
        &mut self,
        buffer: &'a mut [u8],
        update: impl FnMut(&mut Self) -> io::Result<bool>,
    ) -> io::Result<Event<'a>> {
        let Some(len) = self.read_frame(buffer, update)? else {
            return Ok(Event::Closed);
        };
        let frame = &buffer[..len];
        // BEP 10 can precede the initial bitfield. Do not spend its slot.
        if let [20, data @ ..] = frame
            && let Some(receiver) = &mut self.extensions
        {
            receiver.receive(data, tokio::time::Instant::now())?;
            if let Some(responder) = &mut self.metadata
                && let Some((id, body, data)) = responder.receive(data)?
            {
                return Ok(Event::Metadata(extension(id, &body), data));
            }
            return Ok(Event::Control);
        }
        let event = self.geometry.decode(&mut self.first, frame)?;
        if !self.hints.accept(&event)? {
            return Ok(Event::Control);
        }
        match &event {
            Event::Choke => self.choked = true,
            Event::Unchoke => self.choked = false,
            Event::Have(i) => self.have[*i as usize] = true,
            Event::Bitfield(bits) => self.have.copy_from_slice(bits),
            _ => {}
        }
        Ok(event)
    }

    // EOF between complete messages is a normal end for the serving side.
    // EOF inside a prefix or payload must propagate as UnexpectedEof.
    fn read_frame(
        &mut self,
        buffer: &mut [u8],
        mut update: impl FnMut(&mut Self) -> io::Result<bool>,
    ) -> io::Result<Option<usize>> {
        let mut header = [0; 4];
        let until = self.deadline.min(Instant::now() + self.frame_idle);
        loop {
            if Instant::now() >= until {
                return Err(ErrorKind::TimedOut.into());
            }
            let polling = self.before(until, |peer| update(peer))?;
            // Neither idle ticks nor outgoing HAVE messages reset a deadline.
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(ErrorKind::TimedOut.into());
            }
            let wait = if let Some(delay) = self.upload_poll {
                left.min(delay)
            } else if polling {
                left.min(POLL_INTERVAL)
            } else {
                left
            };
            match self.read_with_idle(&mut header, wait, polling) {
                Ok(0) => return Ok(None),
                Ok(n) => {
                    // One deadline for the rest of the prefix and payload.
                    // Neither a partial read nor a tick can renew it.
                    let end = Instant::now() + self.frame_idle.min(IDLE);
                    return self.before(end, |peer| {
                        peer.read_exact(&mut header[n..])?;
                        let len = u32::from_be_bytes(header) as usize;
                        peer.read_exact(frame_slice(buffer, len)?)?;
                        Ok(Some(len))
                    });
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e)
                    if polling
                        && matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn before<T>(
        &mut self,
        end: Instant,
        operation: impl FnOnce(&mut Self) -> io::Result<T>,
    ) -> io::Result<T> {
        let session = self.deadline;
        self.deadline = session.min(end);
        let result = operation(self);
        self.deadline = session;
        result
    }

    fn read_with_idle(
        &mut self,
        buf: &mut [u8],
        idle: Duration,
        between_frames: bool,
    ) -> io::Result<usize> {
        let timeout = self.remaining(idle)?;
        match &mut self.socket {
            Socket::Timed(stream) => {
                stream.set_read_timeout(Some(timeout))?;
                stream.read(buf)
            }
            Socket::Utp(p) => p.read(buf, timeout),
            Socket::Cancellable(c) => c.perform(
                timeout,
                between_frames,
                mio::Interest::READABLE,
                &self.authorization,
                |s| s.read(buf),
            ),
        }
    }

    // Waiting for a shared piece buffer observes the same cancellation
    // signal and absolute transfer deadline as socket I/O.
    pub(super) fn check(&self) -> io::Result<()> {
        self.authorization.check()?;
        if let Socket::Utp(p) = &self.socket {
            p.check()?;
        }
        if let Socket::Cancellable(c) = &self.socket
            && c.stop.load(Ordering::Acquire)
        {
            return Err(ErrorKind::ConnectionAborted.into());
        }
        self.remaining(IDLE).map(|_| ())
    }

    fn remaining(&self, idle: Duration) -> io::Result<Duration> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "transfer deadline expired",
            ));
        }
        Ok(idle.min(left))
    }
}

impl Read for Connection {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.read_with_idle(buf, IDLE, false)
    }
}

impl Write for Connection {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let timeout = self.remaining(IDLE)?;
        match &mut self.socket {
            Socket::Timed(stream) => {
                self.authorization.check()?;
                stream.set_write_timeout(Some(timeout))?;
                stream.write(buf)
            }
            Socket::Utp(p) => {
                self.authorization.check()?;
                p.write(buf, timeout)
            }
            Socket::Cancellable(c) => c.perform(
                timeout,
                false,
                mio::Interest::WRITABLE,
                &self.authorization,
                |s| s.write(buf),
            ),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.authorization.check()?;
        let timeout = self.remaining(IDLE)?;
        match &mut self.socket {
            Socket::Utp(p) => p.flush(timeout),
            Socket::Timed(s) => s.flush(),
            Socket::Cancellable(c) => c.stream.flush(),
        }
    }
}

#[test]
fn private_tcp_retry_rechecks_authorization_after_would_block() -> io::Result<()> {
    struct Permit(AtomicBool);
    impl crate::network::Monitor for Permit {
        fn allows_private_session(&self) -> bool {
            true
        }
        fn allows_private_peer(&self, _: SocketAddr) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let _peer = TcpStream::connect(listener.local_addr()?)?;
    let (socket, addr) = listener.accept()?;
    let mut channel = Interruptible::new(socket, Arc::default())?;
    let permit = Arc::new(Permit(AtomicBool::new(true)));
    let network = Network {
        monitor: Some(permit.clone()),
        ..Network::default()
    };
    let permission = Authorization(Some((network, addr)));
    let mut attempts = 0;
    let result = channel.perform(IDLE, false, mio::Interest::WRITABLE, &permission, |_| {
        attempts += 1;
        permit.0.store(false, Ordering::Release);
        Err(ErrorKind::WouldBlock.into())
    });
    assert_eq!(result.unwrap_err().kind(), ErrorKind::PermissionDenied);
    assert_eq!(attempts, 1);
    Ok(())
}

// Each caller has matched the exact length of this integer in the frame.
fn number(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("four-byte field"))
}

pub(super) fn frame_slice(buffer: &mut [u8], len: usize) -> io::Result<&mut [u8]> {
    buffer
        .get_mut(..len)
        .ok_or_else(|| invalid("oversized message"))
}

impl Geometry {
    fn range(&self, body: &[u8], len: u32, request: bool) -> io::Result<Block> {
        let block = Block {
            index: number(&body[..4]),
            begin: number(&body[4..8]),
            len,
        };
        self.validate_range(block, request)?;
        Ok(block)
    }

    // REJECT and PIECE both refer to the full on-wire request. Normalize
    // the same validated hybrid range before matching a receipt.
    fn reply_range(&self, body: &[u8], len: u32) -> io::Result<Block> {
        let legacy = matches!(self.protocol(), Protocol::HybridV1 { .. });
        let mut b = self.range(body, len, legacy)?;
        if legacy {
            let length = self.lengths.as_ref().unwrap()[b.index as usize];
            let real = length.saturating_sub(b.begin).min(b.len);
            if !b.begin.is_multiple_of(BLOCK_SIZE) || self.protocol().on_wire(b) != b || real == 0 {
                return Err(invalid("invalid hybrid v1 block"));
            }
            b.len = real;
        }
        Ok(b)
    }

    // Both blocking and Tokio connections decode only complete frames. A
    // keepalive doesn't consume the optional initial BITFIELD position.
    pub(super) fn decode<'a>(&self, first: &mut bool, frame: &'a [u8]) -> io::Result<Event<'a>> {
        if frame.is_empty() {
            return Ok(Event::Control);
        }
        let first = std::mem::take(first);
        if self.fast && first && !matches!(frame[0], 5 | 14 | 15) {
            return Err(invalid("missing initial Fast Extension availability"));
        }
        match frame {
            [id @ (14 | 15)] if self.fast && first => {
                Ok(Event::Bitfield(vec![*id == 14; self.count]))
            }
            [id @ (13 | 17), index @ ..] if self.fast && index.len() == 4 => {
                let piece = number(index);
                self.validate_piece(piece)?;
                if *id == 13 {
                    Ok(Event::Suggest(piece))
                } else {
                    Ok(Event::AllowedFast(piece))
                }
            }
            [0] => Ok(Event::Choke),
            [1] => Ok(Event::Unchoke),
            [2] => Ok(Event::Interested),
            [3] => Ok(Event::NotInterested),
            [4, index @ ..] if index.len() == 4 => {
                let i = number(index);
                self.validate_piece(i)?;
                Ok(Event::Have(i))
            }
            [5, bits @ ..] if first => {
                let count = self.count;
                if bits.len() != count.div_ceil(8)
                    || (!count.is_multiple_of(8) && bits[count / 8] << (count % 8) != 0)
                {
                    return Err(invalid("invalid bitfield length or spare bits"));
                }
                let have = (0..count)
                    .map(|i| bits[i / 8] & (0x80 >> (i % 8)) != 0)
                    .collect();
                Ok(Event::Bitfield(have))
            }
            [id @ (6 | 8), body @ ..] if body.len() == 12 => {
                let b = self.range(body, number(&body[8..]), true)?;
                if *id == 6 {
                    Ok(Event::Request(b))
                } else {
                    Ok(Event::Cancel(b))
                }
            }
            [7, body @ ..] if body.len() > 8 => {
                let bytes = &body[8..];
                let b = self.reply_range(body, bytes.len() as u32)?;
                if bytes[b.len as usize..].iter().any(|&byte| byte != 0) {
                    return Err(invalid("invalid hybrid v1 padding"));
                }
                Ok(Event::Block(b, &bytes[..b.len as usize]))
            }
            [21, body @ ..] if self.is_v2() && body.len() == 48 => {
                Ok(Event::HashRequest(body.try_into().unwrap()))
            }
            [16, body @ ..] if self.requires_replies() && body.len() == 12 => {
                Ok(Event::Reject(self.reply_range(body, number(&body[8..]))?))
            }
            _ => Err(invalid("unsupported or malformed message")),
        }
    }
}
