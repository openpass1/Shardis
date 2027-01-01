//! BEP 3 and BEP 52 interoperability. Use a worker thread, trusted
//! metadata and exclusively owned files. No paths come from a peer.

#[path = "wire_availability.rs"]
mod availability;
#[path = "wire_codec.rs"]
mod codec;
#[path = "wire_hashes.rs"]
mod hashes;
#[path = "wire_memory.rs"]
mod memory;
#[path = "net.rs"]
mod net;
pub(crate) use net::{MetadataSocket, dial_metadata};
#[path = "super_seed.rs"]
mod super_seed;
#[path = "swarm.rs"]
mod swarm;
#[path = "utp.rs"]
mod utp;
pub use utp::{PrivateConnector, UtpListener, UtpPeer};

pub(crate) use availability::{Availability, PieceLog};
pub use memory::MemoryBudget;
pub use swarm::{
    DiskResult, DiskVerified, LiveStorage, Progress, SwarmOptions, SwarmResult, SwarmStats,
};

use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    net::{SocketAddr, TcpStream},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

use crate::metainfo::V2Pieces;
use crate::network::{Monitor, Network, Scope, UploadActivity};
use crate::pieces::{BLOCK_SIZE, Block, Piece, Request};
use codec::{Connection, Event, FRAME_CAPACITY};

const MAX_SNAPSHOT: u64 = 64 * 1024 * 1024;
const MAX_PIECES: usize = 65_536;
/// Largest v1 piece that fits into one lease in the standard disk pool.
pub const MAX_V1_PIECE_SIZE: u32 = 16 * 1024 * 1024;
pub(crate) const MAX_V2_PIECE_SIZE: u32 = 4 * 1024 * 1024;
const WINDOW: usize = 8;
const PEER: u64 = 1;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

/// Numeric details safe for a client to display even for private torrents.
#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum V1GeometryError {
    #[error("empty v1 torrent")]
    Empty,
    #[error("unsupported v1 piece size {0} bytes")]
    PieceSize(u32),
    #[error("v1 needs {count} pieces, limit is {limit}")]
    TooMany { count: u64, limit: usize },
    #[error("v1 needs {expected} piece hashes, got {supplied}")]
    HashCount { expected: u64, supplied: usize },
}

pub(crate) fn validate_v1_geometry(
    length: u64,
    piece_size: u32,
    supplied: usize,
) -> Result<(), V1GeometryError> {
    if length == 0 {
        return Err(V1GeometryError::Empty);
    }
    if !(BLOCK_SIZE..=MAX_V1_PIECE_SIZE).contains(&piece_size) {
        return Err(V1GeometryError::PieceSize(piece_size));
    }
    let expected = length.div_ceil(u64::from(piece_size));
    if expected > MAX_PIECES as u64 {
        return Err(V1GeometryError::TooMany {
            count: expected,
            limit: MAX_PIECES,
        });
    }
    if expected != supplied as u64 {
        return Err(V1GeometryError::HashCount { expected, supplied });
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Hashes<'a> {
    V1(&'a [[u8; 20]]),
    V2 {
        full: [u8; 32],
        pieces: &'a V2Pieces,
    },
}

impl Hashes<'_> {
    fn len(self) -> usize {
        match self {
            Self::V1(hashes) => hashes.len(),
            Self::V2 { pieces, .. } => pieces.len(),
        }
    }
}

/// Verified metadata for one swarm. The 20-byte identifier is only used
/// on the wire. Storage and resume maps bind the entire info hash.
#[derive(Clone, Copy)]
pub struct WireTorrent<'a> {
    pub(crate) info_hash: [u8; 20],
    pub(crate) private_scope: Option<Scope>,
    pub(crate) public_v1: Option<&'a crate::metadata::PublicInfo>,
    pub(crate) web_info: Option<&'a crate::metainfo::Info>,
    length: u64,
    pub(crate) piece_size: u32,
    hashes: Hashes<'a>,
}

// A web seed can use the original file names. Keep them out of diagnostics.
impl std::fmt::Debug for WireTorrent<'_> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("WireTorrent")
            .field("length", &self.length)
            .field("piece_size", &self.piece_size)
            .field("pieces", &self.hashes.len())
            .finish_non_exhaustive()
    }
}

/// Backwards-compatible name for callers that supply SHA-1 hashes directly.
pub type V1<'a> = WireTorrent<'a>;

/// A bounded snapshot lets the caller release all file handles before serving.
/// Only verified pieces are advertised, including on partial downloads.
pub struct Verified<'a> {
    meta: V1<'a>,
    bytes: Vec<u8>,
    have: Vec<bool>,
}

// Do not dump user data (or a full 64 MiB snapshot) on a failed assertion.
impl std::fmt::Debug for Verified<'_> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Verified")
            .field("length", &self.meta.length)
            .field("pieces", &self.have.iter().filter(|&&b| b).count())
            .finish_non_exhaustive()
    }
}

impl<'a> WireTorrent<'a> {
    /// Bounds the v1 bitfield to 8 KiB and each complete piece to 16 MiB.
    /// Use [`Self::download_to_disk`] above the 64 MiB snapshot limit.
    pub fn new(
        info_hash: [u8; 20],
        length: u64,
        piece_size: u32,
        hashes: &'a [[u8; 20]],
    ) -> io::Result<Self> {
        validate_v1_geometry(length, piece_size, hashes.len())
            .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
        Ok(Self {
            info_hash,
            private_scope: None,
            public_v1: None,
            web_info: None,
            length,
            piece_size,
            hashes: Hashes::V1(hashes),
        })
    }

    pub(crate) fn from_v2(
        full: [u8; 32],
        length: u64,
        piece_size: u32,
        pieces: &'a V2Pieces,
    ) -> io::Result<Self> {
        if length == 0
            || pieces.len() > MAX_PIECES
            || !(BLOCK_SIZE..=MAX_V2_PIECE_SIZE).contains(&piece_size)
            || !piece_size.is_power_of_two()
            || length.div_ceil(u64::from(piece_size)) != pieces.len() as u64
        {
            return Err(invalid("unsupported v2 geometry"));
        }
        let prefix = full[..20].try_into().unwrap();
        if pieces.v1_hash() == Some(prefix) {
            return Err(invalid("ambiguous hybrid swarm identifiers"));
        }
        Ok(Self {
            info_hash: pieces.v1_hash().unwrap_or(prefix),
            private_scope: None,
            public_v1: None,
            web_info: None,
            length,
            piece_size,
            hashes: Hashes::V2 { full, pieces },
        })
    }

    fn seed_info(&self, log: &PieceLog) -> Option<&crate::metadata::PublicInfo> {
        self.public_v1.filter(|_| {
            self.private_scope.is_none()
                && matches!(self.hashes, Hashes::V1(_))
                && log.complete(self.hashes.len())
        })
    }

    pub(crate) fn full_hash(&self) -> &[u8] {
        match &self.hashes {
            Hashes::V1(_) => &self.info_hash,
            Hashes::V2 { full, .. } => full,
        }
    }

    pub(crate) fn piece_fingerprint(&self) -> [u8; 32] {
        match self.hashes {
            Hashes::V1(hashes) => digest(&ring::digest::SHA256, hashes.as_flattened())
                .as_ref()
                .try_into()
                .unwrap(),
            // The full v2 info hash commits to all file roots. The parser
            // validates every required piece layer against those roots.
            Hashes::V2 { full, .. } => full,
        }
    }

    fn require_flat_layout(&self) -> io::Result<()> {
        if matches!(self.hashes, Hashes::V2 { .. }) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "v2 requires a checked file layout",
            ));
        }
        Ok(())
    }

    fn snapshot_len(&self) -> io::Result<usize> {
        self.require_flat_layout()?;
        if self.length > MAX_SNAPSHOT {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "snapshot exceeds 64 MiB, use download_to_disk",
            ));
        }
        Ok(self.length as usize)
    }

    fn piece_offset(&self, index: u32) -> u64 {
        u64::from(index) * u64::from(self.piece_size)
    }

    fn piece_len(&self, index: u32) -> io::Result<u32> {
        if index as usize >= self.hashes.len() {
            return Err(invalid("unknown piece index"));
        }
        if let Hashes::V2 { pieces, .. } = self.hashes {
            return Ok(pieces.piece_len(index));
        }
        let left = self.length - self.piece_offset(index);
        Ok(left.min(u64::from(self.piece_size)) as u32)
    }

    fn offset(&self, block: Block) -> u64 {
        self.piece_offset(block.index) + u64::from(block.begin)
    }

    fn check(&self, index: u32, piece: &[u8]) -> io::Result<bool> {
        match self.hashes {
            Hashes::V1(hashes) => {
                Ok(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref() == hashes[index as usize])
            }
            Hashes::V2 { pieces, .. } => pieces.check(index, piece),
        }
    }

    /// Validate a local seed before advertising any of its pieces.
    pub fn verify(&self, file: &mut File) -> io::Result<Verified<'a>> {
        let len = self.snapshot_len()?;
        let stat = file.metadata()?;
        if !stat.is_file() || stat.len() != self.length {
            return Err(invalid("unexpected seed size"));
        }
        file.rewind()?;
        let mut bytes = vec![0; len];
        file.read_exact(&mut bytes)?;
        for (index, piece) in bytes.chunks(self.piece_size as usize).enumerate() {
            if !self.check(index as u32, piece)? {
                return Err(invalid("seed piece checksum mismatch"));
            }
        }
        Ok(self.complete(bytes))
    }

    fn complete(&self, bytes: Vec<u8>) -> Verified<'a> {
        Verified {
            meta: *self,
            bytes,
            have: vec![true; self.hashes.len()],
        }
    }

    /// Download into a new, empty, readable and writable file. On error the
    /// caller owns the incomplete file. Only a successful result can seed.
    pub fn download(&self, seed: SocketAddr, file: &mut File) -> io::Result<Verified<'a>> {
        let len = self.snapshot_len()?;
        let stat = file.metadata()?;
        if !stat.is_file() || stat.len() != 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "expected an empty file",
            ));
        }
        let mut peer = Connection::connect(seed, self)?;
        peer.interested()?;
        let mut bytes = vec![0; len];
        let mut frame = vec![0; FRAME_CAPACITY];
        let mut offset = 0;
        for index in 0..self.hashes.len() as u32 {
            let end = offset + self.piece_len(index)? as usize;
            self.fetch_piece(&mut peer, index, file, &mut bytes[offset..end], &mut frame)?;
            // The sender may already have left after the last block. Its
            // disconnect cannot invalidate a complete, verified local copy.
            let announcement = peer.announce(index);
            if end < bytes.len() {
                announcement?;
            }
            offset = end;
        }
        Ok(self.complete(bytes))
    }

    fn fetch_piece(
        &self,
        peer: &mut Connection,
        index: u32,
        file: &mut File,
        snapshot: &mut [u8],
        frame: &mut [u8],
    ) -> io::Result<()> {
        let len = snapshot.len() as u32;
        let mut piece = Piece::new(1, index, len, len).map_err(|_| invalid("invalid piece"))?;
        let mut pending = Vec::<Request>::with_capacity(WINDOW);
        let mut requested_end = 0;
        loop {
            while peer.can_request(index) && pending.len() < WINDOW {
                // This one-peer experiment aborts the whole run on timeout.
                let Some(req) = piece.request(PEER, codec::TRANSFER_LIMIT.as_millis() as u64)
                else {
                    break;
                };
                let b = req.block;
                peer.request(b)?;
                requested_end = requested_end.max(b.begin + b.len);
                pending.push(req);
            }
            match peer.receive(frame)? {
                Event::Choke => {
                    piece.disconnect(PEER);
                    pending.clear();
                }
                Event::Block(b, data) => {
                    let Some(slot) = pending.iter().position(|req| req.block == b) else {
                        // Late replies to a previous piece or a pre-choke
                        // request must not be written or counted twice.
                        let end = self.piece_len(b.index)?;
                        if b.begin.is_multiple_of(BLOCK_SIZE)
                            && b.len == BLOCK_SIZE.min(end - b.begin)
                            && (b.index < index
                                || (b.index == index && b.begin + b.len <= requested_end))
                        {
                            continue;
                        }
                        return Err(invalid("unsolicited piece block"));
                    };
                    let req = pending.swap_remove(slot);
                    if !piece.receive(req, b) {
                        return Err(invalid("stale block reservation"));
                    }
                    file.seek(SeekFrom::Start(self.offset(b)))
                        .and_then(|_| file.write_all(data))
                        .inspect_err(|_| {
                            piece.write_failed(req);
                        })?;
                    if let Some(check) = piece.written(req) {
                        file.seek(SeekFrom::Start(self.piece_offset(index)))
                            .and_then(|_| file.read_exact(snapshot))
                            .inspect_err(|_| {
                                piece.check_failed(check);
                            })?;
                        if !piece.checked(check, self.check(index, snapshot)?)
                            || !piece.verified()
                            || piece.progress() != len
                        {
                            return Err(invalid("downloaded piece checksum mismatch"));
                        }
                        return Ok(());
                    }
                }
                Event::Request(_) => return Err(invalid("request from a choked peer")),
                Event::Closed => {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "seed disconnected",
                    ));
                }
                _ => {}
            }
        }
    }
}

/// Incoming peer activity after protocol validation and socket I/O.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UploadEvent {
    /// Both sides completed the BitTorrent handshake.
    Connected,
    /// The complete block frame was written. Count payload bytes only.
    Sent(u32),
}

impl Verified<'_> {
    pub fn has_piece(&self, index: u32) -> bool {
        self.have.get(index as usize).copied().unwrap_or(false)
    }

    /// Answer requests from a single accepted loopback connection until
    /// disinterest or disconnect. Returns payload bytes sent, including repeats.
    pub fn serve_one(&self, stream: TcpStream) -> io::Result<u64> {
        self.serve_one_paced(stream, |_| Ok(()))
    }

    /// Like `serve_one`, but ask for an upload slot before sending each
    /// validated block. The callback receives the payload length or a share
    /// of a negotiated metadata frame (at most one block per call). It may
    /// share a budget across connections and must observe the peer timeout.
    pub fn serve_one_paced(
        &self,
        stream: TcpStream,
        mut reserve: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<u64> {
        let peer = Connection::accept(
            stream,
            &self.meta,
            codec::TRANSFER_LIMIT,
            &Network::default(),
            None,
        )?;
        self.meta.serve(
            peer,
            Availability::Fixed(&self.have),
            None,
            |_| {},
            |peer, request| match request {
                Upload::Piece(b) => {
                    let start = self.meta.offset(b) as usize;
                    let block = &self.bytes[start..start + b.len as usize];
                    reserve(b.len)?;
                    peer.send_block(b, block)
                }
                Upload::Metadata(frame) => {
                    peer.write_paced(&frame, frame.len() as u32, &mut reserve)
                }
                Upload::Hashes(..) => Err(invalid("v2 requires a checked file layout")),
            },
        )
    }
}

// Count decoded peer messages before the slot, availability and super-seed
// filters. Hash proofs and metadata never contribute to file-block demand.
#[derive(Clone, Copy, Default)]
struct UploadObserver<'a>(Option<&'a dyn Monitor>);

impl UploadObserver<'_> {
    fn received(self, event: &Event<'_>) {
        if let Some(host) = self.0 {
            host.upload_activity(match event {
                Event::Interested => UploadActivity::Interested,
                Event::Request(_) => UploadActivity::Request,
                Event::Cancel(_) => UploadActivity::Cancel,
                _ => return,
            });
        }
    }

    fn refused(self) {
        if let Some(host) = self.0 {
            host.upload_activity(UploadActivity::Refused);
        }
    }
}

enum Upload<'a> {
    Piece(Block),
    Metadata(Vec<u8>),
    Hashes(&'a hashes::Request, &'a [bool]),
}

impl WireTorrent<'_> {
    // Only accepted connections reach this loop. Both serving modes enforce
    // the same choke and range rules before dispatching to a data source.
    fn serve(
        &self,
        mut peer: Connection,
        availability: Availability<'_>,
        mut incoming: Option<net::Incoming<'_>>,
        mut observe: impl FnMut(UploadEvent),
        mut send: impl FnMut(&mut Connection, Upload<'_>) -> io::Result<()>,
    ) -> io::Result<u64> {
        observe(UploadEvent::Connected);
        let activity = incoming
            .as_ref()
            .map(net::Incoming::observer)
            .unwrap_or_default();
        if let Availability::Live(log) = availability {
            peer.watch_pieces(log);
        }
        let mut advertised = availability.start(self.hashes.len())?;
        // A peer can send NOT_INTERESTED based on the old bitfield just
        // as our last HAVE is leaving the socket. Keep accepting renewed
        // interest even once the publication log is exhausted.
        let joined_while_downloading = advertised.live();
        // Do not activate a new extension mid-connection. In particular a
        // partial selection is not a source for an entire public torrent.
        if !joined_while_downloading
            && self.private_scope.is_none()
            && let Some(info) = self.public_v1
            && advertised.have.iter().all(|&bit| bit)
        {
            peer.offer_metadata(info);
        }
        let mut selective = match availability {
            Availability::Live(log) if self.private_scope.is_none() => log.receiver(),
            _ => None,
        };
        if selective.is_some() {
            advertised.have.to_mut().fill(false);
        }
        peer.advertise_limited(&advertised.have, incoming.is_some(), selective.is_some())?;
        let mut frame = vec![0; FRAME_CAPACITY];
        let mut sent = 0;
        let mut interested = false;
        let mut unchoked = false;
        let mut budget = hashes::Budget::default();
        loop {
            let event = peer.receive_with_idle(&mut frame, |p| {
                if let Some(receiver) = &mut selective
                    && let Some(index) = receiver.next(std::time::Instant::now())
                {
                    p.announce(index)?;
                    advertised.have.to_mut()[index as usize] = true;
                }
                let more = advertised.update(p)?;
                if let Some(link) = &mut incoming {
                    if link.managed() {
                        unchoked = link.update_slot(p, interested, sent)?;
                    }
                    link.pump(p, more)?;
                    let credit = match link.next(p, &mut budget)? {
                        Some(net::Output::Packet(packet)) => {
                            p.write_all(&packet.bytes)?;
                            packet.credit
                        }
                        Some(net::Output::Local(net::Query::Piece(b))) => {
                            send(p, Upload::Piece(b))?;
                            self.piece_len(b.index)?.saturating_sub(b.begin).min(b.len)
                        }
                        Some(net::Output::Local(net::Query::Hashes(req))) => {
                            send(p, Upload::Hashes(&req, &advertised.have))?;
                            0
                        }
                        Some(net::Output::Local(net::Query::Metadata(_))) => {
                            return Err(invalid("unexpected local metadata request"));
                        }
                        None => 0,
                    };
                    if credit != 0 {
                        link.progress();
                        observe(UploadEvent::Sent(credit));
                        sent += u64::from(credit);
                    }
                    return Ok(link.under_pressure()?
                        || more
                        || selective.is_some()
                        || p.upload_poll.is_some());
                }
                Ok(more || selective.is_some())
            })?;
            activity.received(&event);
            if let Some(receiver) = &mut selective {
                receiver.observe(&event);
                if let Event::Request(b) = &event
                    && !receiver.allows(b.index)
                {
                    activity.refused();
                    if peer.geometry.requires_replies() {
                        peer.write_all(&codec::reject(*b))?;
                    }
                    continue;
                }
            }
            if let Some(link) = &mut incoming
                && link.receive(&mut peer, &event, &advertised.have, advertised.live())?
            {
                continue;
            }
            match event {
                // Metadata has no dependency on INTERESTED or UNCHOKE. It
                // uses the same reservation path but contributes no file bytes.
                Event::Metadata(frame, data) => {
                    if incoming
                        .as_mut()
                        .is_some_and(|link| !link.permit_response())
                    {
                        continue;
                    }
                    send(&mut peer, Upload::Metadata(frame))?;
                    if let Some(link) = &mut incoming {
                        link.metadata_sent(data);
                    }
                }
                Event::HashRequest(request) => {
                    if incoming
                        .as_mut()
                        .is_some_and(|link| !link.permit_response())
                    {
                        peer.write_all(&hashes::reject(request))?;
                        continue;
                    }
                    if let Some(link) = &mut incoming
                        && link.needs_worker()
                    {
                        link.enqueue(net::Query::Hashes(*request))?;
                        continue;
                    }
                    // Delay excess requests instead of rejecting a valid
                    // request for leaves immediately following a block.
                    while !budget.allow() {
                        peer.check()?;
                        std::thread::sleep(std::time::Duration::from_millis(25));
                    }
                    send(&mut peer, Upload::Hashes(request, &advertised.have))?;
                }
                Event::Interested => {
                    interested = true;
                    if !unchoked && !incoming.as_ref().is_some_and(net::Incoming::managed) {
                        peer.unchoke()?;
                        unchoked = true;
                    }
                }
                Event::Request(b)
                    if peer.geometry.requires_replies()
                        && (((!interested || !unchoked)
                            && !peer.geometry.allowed_fast(b.index))
                            || !advertised.available(b.index)) =>
                {
                    activity.refused();
                    peer.write_all(&codec::reject(b))?;
                }
                Event::Request(b)
                    if (interested && unchoked) || peer.geometry.allowed_fast(b.index) =>
                {
                    if !advertised.available(b.index) {
                        activity.refused();
                        return Err(invalid("request for an unavailable piece"));
                    }
                    if incoming
                        .as_mut()
                        .is_some_and(|link| !link.permit_response())
                    {
                        activity.refused();
                        peer.write_all(&codec::reject(b))?;
                        continue;
                    }
                    if let Some(link) = &mut incoming
                        && link.needs_worker()
                    {
                        link.enqueue(net::Query::Piece(b))?;
                        continue;
                    }
                    send(&mut peer, Upload::Piece(b))?;
                    // Hybrid peers may ask for a range extending into the
                    // virtual zeros. Pace the frame, credit only file data.
                    let payload = self.piece_len(b.index)?.saturating_sub(b.begin).min(b.len);
                    if payload != 0 {
                        if let Some(link) = &mut incoming {
                            link.progress();
                        }
                        observe(UploadEvent::Sent(payload));
                        sent += u64::from(payload);
                    }
                }
                // A v1 window can already be in flight when we rotate.
                Event::Request(_) if incoming.as_ref().is_some_and(net::Incoming::managed) => {
                    activity.refused();
                }
                Event::Request(_) => return Err(invalid("request before unchoke")),
                // A downloader waiting for a useful HAVE can change its
                // mind. Disinterest does not revoke the existing unchoke.
                Event::NotInterested if joined_while_downloading || selective.is_some() => {
                    interested = false;
                }
                Event::NotInterested | Event::Closed => return Ok(sent),
                Event::Block(..) | Event::Reject(_) => {
                    return Err(invalid("unsolicited data from downloader"));
                }
                _ => {}
            }
        }
    }
}
