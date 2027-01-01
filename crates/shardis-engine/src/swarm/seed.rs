//! A disk seed owns no handles. A successful check authorizes advertising
//! a piece, but each new copy must be verified before sending any block.

use std::{
    io,
    net::{SocketAddr, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use super::{FileIo, Layout, Part, Progress, Storage, SwarmOptions, SwarmStats, V1, invalid};
use crate::{
    network::Network,
    wire::{
        Availability, Hashes, MemoryBudget, PieceLog, Upload, UploadEvent,
        codec::{self, Connection},
        hashes, memory, net,
    },
};

// Protocol violations and damaged files can both be InvalidData. Preserve
// the original kind for existing callers and tag only local source failures.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
struct SourceError(io::Error);

fn source_error(error: io::Error) -> io::Error {
    io::Error::new(error.kind(), SourceError(error))
}

#[derive(Debug)]
pub(super) enum Source {
    Files(Vec<(u64, bool)>),
    Host(Layout),
}

/// Metadata and availability from a completed disk transfer or offline check.
#[derive(Debug)]
pub struct DiskVerified<'a> {
    pub(super) upload: Uploader<'a>,
    pub(super) have: Vec<bool>,
    pub(super) layout: Source,
}

enum Serving<'a> {
    Fixed(&'a [bool]),
    Live(&'a LiveStorage<'a, 'a>),
}

#[derive(Debug)]
pub(super) struct Uploader<'a> {
    meta: V1<'a>,
    offers: Option<net::Offers>,
    memory: Option<MemoryBudget>,
    network: Network,
    timeout: Duration,
    stop: Option<Arc<AtomicBool>>,
}

fn check_timeout(timeout: Duration) -> io::Result<()> {
    if timeout.is_zero() || std::time::Instant::now().checked_add(timeout).is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid upload timeout",
        ));
    }
    Ok(())
}

impl DiskVerified<'_> {
    /// True for an inaccessible or untrusted source, including a failed
    /// whole-piece checksum. Peer I/O and budget errors affect only one upload.
    pub fn is_source_error(error: &io::Error) -> bool {
        error.get_ref().is_some_and(|e| e.is::<SourceError>())
    }

    /// Set the total time budget per incoming transfer (default 60 seconds).
    /// The shorter idle timeout still applies to every socket operation.
    pub fn with_upload_timeout(mut self, timeout: Duration) -> io::Result<Self> {
        check_timeout(timeout)?;
        self.upload.timeout = timeout;
        Ok(self)
    }

    /// Interrupt network waits, including idle peers and partial handshakes.
    /// The caller still controls cancellation of disk and budget callbacks.
    pub fn with_upload_stop(mut self, stop: Arc<AtomicBool>) -> Self {
        self.upload.stop = Some(stop);
        self
    }

    /// Availability at the last full check. The underlying files may change.
    pub fn has_piece(&self, index: u32) -> bool {
        self.have.get(index as usize).copied().unwrap_or(false)
    }

    /// Serve one permitted connection. The caller must reopen only authorized
    /// files, in original order, using dedicated scratch for skipped entries.
    /// Read-only handles suffice. A changed or missing piece aborts the upload.
    pub fn serve_one(
        &self,
        stream: TcpStream,
        open: impl FnMut() -> io::Result<Vec<Part>>,
    ) -> io::Result<u64> {
        self.serve_one_paced(stream, open, |_| Ok(()))
    }

    /// Reserve bandwidth per validated block. No handle is held during
    /// pacing or socket I/O. By default, consecutive requests on this
    /// connection for the same piece use its immutable checked copy even if
    /// the original changes. A shared [memory budget](crate::network::Monitor::memory_budget)
    /// can evict that copy. Every replacement is rechecked in full.
    pub fn serve_one_paced(
        &self,
        stream: TcpStream,
        mut open: impl FnMut() -> io::Result<Vec<Part>>,
        reserve: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<u64> {
        let Source::Files(layout) = &self.layout else {
            return Err(source_error(invalid("expected a file-backed seed")));
        };
        self.upload.serve_checked(
            stream,
            Serving::Fixed(&self.have),
            false,
            |offset, piece| {
                let parts = open()?;
                if parts
                    .iter()
                    .map(|p| (p.len, p.selected))
                    .ne(layout.iter().copied())
                {
                    return Err(invalid("seed file layout changed"));
                }
                Storage::new(self.upload.meta.length, parts)?.read(offset, piece)
            },
            reserve,
            |_| {},
        )
    }

    /// Serve the verified subset through the host's authorized storage.
    /// The host can adjust its shared budget on every block and return
    /// Interrupted from `reserve` to stop. Shut down the socket from the
    /// controlling thread to interrupt a blocked network read or write.
    pub fn serve_storage(
        &self,
        stream: TcpStream,
        layout: &Layout,
        io: &dyn FileIo,
        reserve: impl FnMut(u32) -> io::Result<()>,
    ) -> io::Result<u64> {
        self.serve_storage_observed(stream, layout, io, reserve, |_| {})
    }

    /// Like [`Self::serve_storage`], reporting a completed handshake and
    /// each successful block write separately from bandwidth reservations.
    /// A rejected handshake, failed write or interrupted reservation earns
    /// no payload credit.
    pub fn serve_storage_observed(
        &self,
        stream: TcpStream,
        layout: &Layout,
        io: &dyn FileIo,
        reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        if !matches!(&self.layout, Source::Host(original) if original == layout) {
            return Err(source_error(invalid("seed file layout changed")));
        }
        layout
            .validate(self.upload.meta.full_hash(), self.upload.meta.length, io)
            .map_err(source_error)?;
        self.upload.serve_checked(
            stream,
            Serving::Fixed(&self.have),
            false,
            |offset, piece| layout.read(io, offset, piece),
            reserve,
            observe,
        )
    }
}

impl<'a> Uploader<'a> {
    pub(super) fn new(meta: V1<'a>, options: &SwarmOptions) -> Self {
        Self {
            meta,
            offers: None,
            memory: options
                .network
                .monitor
                .as_ref()
                .and_then(|monitor| monitor.memory_budget())
                .cloned(),
            // Offline verification confers no private peer permissions.
            network: Network {
                scope: options.network.scope,
                peer_id: options.network.peer_id,
                ..Network::default()
            },
            timeout: codec::TRANSFER_LIMIT,
            stop: None,
        }
    }

    fn verified_piece<T>(
        &self,
        cache: &mut memory::PieceCache,
        live: Option<&LiveStorage<'_, '_>>,
        check: &dyn Fn() -> io::Result<()>,
        index: u32,
        load: &mut impl FnMut(u64, &mut [u8]) -> io::Result<()>,
        consume: impl Fn(&[u8]) -> T,
    ) -> io::Result<T> {
        let size = self.meta.piece_len(index)? as usize;
        let charge = || {
            if let Some(monitor) = &self.network.monitor {
                // A hybrid SHA-1 check includes the virtual zero tail.
                let cost = match self.meta.hashes {
                    Hashes::V2 { pieces, .. } if pieces.v1_hash().is_some() => self.meta.piece_size,
                    _ => size as u32,
                };
                monitor.before_upload_read(cost, check)?;
            }
            Ok::<_, io::Error>(())
        };
        let offset = self.meta.piece_offset(index);
        let protected = || {
            live.is_some_and(|s| {
                !s.options.stop.load(Ordering::Acquire)
                    && s.layout.protects_upload(s.io, offset, size)
            })
        };
        let mut turn = None;
        let (cache, hit, shared) = if let Some(source) = live
            && source.pieces.contains(index)
            && protected()
        {
            cache.clear();
            let read = turn.insert(source.reads.begin(&source.pieces, index, check)?);
            let hit = read
                .cache
                .take_download(&source.pieces, index, size, protected);
            (&mut read.cache, hit, true)
        } else {
            // Fixed seeds can reopen different files on each connection.
            // Their private checked copy is never visible to another peer.
            let allowed = self
                .network
                .monitor
                .as_ref()
                .is_none_or(|monitor| monitor.allow_connection_cache());
            let hit = allowed && cache.is_cached(index);
            if hit && let Some(source) = live {
                source
                    .layout
                    .validate_upload(source.io, offset, size)
                    .map_err(source_error)?;
                check()?;
            }
            (cache, hit, false)
        };
        if !hit {
            charge()?;
        }
        let mut piece = cache.acquire(size, check)?;
        let reuse = hit && piece.verified() == Some(index) && (!shared || protected());
        if hit && !reuse {
            // Evicted or no longer protected. Never hold a scarce buffer
            // while queuing for a cold read.
            drop(piece);
            charge()?;
            piece = cache.acquire(size, check)?;
        }
        let mut verify = |piece: &mut memory::Lease<'_>| -> io::Result<()> {
            load(offset, piece).map_err(source_error)?;
            if !self.meta.check(index, piece).map_err(source_error)? {
                return Err(source_error(invalid("seed piece checksum mismatch")));
            }
            piece.mark_verified(index);
            Ok(())
        };
        if !reuse {
            verify(&mut piece)?;
        }
        let mut value = consume(&piece);
        drop(piece);
        if let Some(mut read) = turn {
            check()?;
            if protected() {
                read.publish()?;
            } else {
                check()?;
                read.ensure_current()?;
                if reuse {
                    // Finalization can release the writer while we build a
                    // frame. Discard that frame and verify one fresh read
                    // without publishing it. Keep the revalidation barrier.
                    drop(value);
                    read.cache.clear();
                    charge()?;
                    let mut fresh = read.cache.acquire(size, check)?;
                    verify(&mut fresh)?;
                    value = consume(&fresh);
                    drop(fresh);
                    check()?;
                    read.ensure_current()?;
                }
            }
        }
        Ok(value)
    }

    fn response(
        &self,
        cache: &mut memory::PieceCache,
        live: Option<&LiveStorage<'_, '_>>,
        request: Upload<'_>,
        check: &dyn Fn() -> io::Result<()>,
        load: &mut impl FnMut(u64, &mut [u8]) -> io::Result<()>,
    ) -> io::Result<(Vec<u8>, u32)> {
        Ok(match request {
            Upload::Piece(block) => {
                // A range entirely in an advertised BEP 47 gap
                // contains no disk bytes. Do not evict a useful
                // cache entry or hash a large piece for this case.
                let frame = if block.begin >= self.meta.piece_len(block.index)? {
                    codec::padded_piece(block, &[])
                } else {
                    self.verified_piece(cache, live, check, block.index, load, |piece| {
                        let begin = block.begin as usize;
                        let end = (begin + block.len as usize).min(piece.len());
                        codec::padded_piece(block, &piece[begin..end])
                    })?
                };
                (frame, block.len)
            }
            Upload::Metadata(frame) => {
                let charge = frame.len() as u32;
                (frame, charge)
            }
            Upload::Hashes(request, have) => {
                let Hashes::V2 { pieces, .. } = self.meta.hashes else {
                    return Err(invalid("unexpected v1 hash request"));
                };
                let reply = hashes::answer(request, pieces, self.meta.piece_size, have, |index| {
                    check()?;
                    self.verified_piece(cache, live, check, index, load, hashes::leaves)
                })?;
                let charge = reply.len() as u32;
                (reply, charge)
            }
        })
    }

    fn serve_checked(
        &self,
        stream: impl Into<codec::PeerSocket>,
        source: Serving<'_>,
        duplex: bool,
        mut load: impl FnMut(u64, &mut [u8]) -> io::Result<()>,
        mut reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        let stream = stream.into();
        let address = match &stream {
            codec::PeerSocket::Tcp(stream) => stream.peer_addr()?,
            codec::PeerSocket::Utp(stream) => stream.remote_addr(),
        };
        let peer = Connection::accept(
            stream,
            &self.meta,
            self.timeout,
            &self.network,
            self.stop.clone(),
        )?;
        // Only a live session binds one FileIo to all its connections.
        let (availability, live) = match source {
            Serving::Fixed(have) => (Availability::Fixed(have), None),
            Serving::Live(live) => (Availability::Live(&live.pieces), Some(live)),
        };
        let mut cache = self.memory.clone().unwrap_or_default().cache();
        self.meta.serve(
            peer,
            availability,
            self.offers
                .as_ref()
                .filter(|_| duplex)
                .map(|offers| net::Incoming::new(offers, address, &self.network)),
            observe,
            |peer, request| {
                let (frame, charge) =
                    self.response(&mut cache, live, request, &|| peer.check(), &mut load)?;
                peer.write_paced(&frame, charge, &mut reserve)
            },
        )
    }
}

/// A single download and its concurrent incoming connections. The same
/// storage, file selection and cancellation flag apply to all connections.
/// An explicitly configured peer id is shared across handshakes. Without it
/// each connection generates its own id. The host must serialize file access
/// with finalization and close.
/// A new run needs a new session. Only a host-certified resume map
/// can skip reads in the initial check. Uploaders can reuse a verified
/// copy in the same budget while [`FileIo::can_reuse_upload`] confirms
/// continuous protection of every backing file.
pub struct LiveStorage<'a, 's> {
    upload: Uploader<'a>,
    layout: &'s Layout,
    io: &'s (dyn FileIo + Sync),
    options: &'s SwarmOptions,
    started: AtomicBool,
    reads: memory::SharedReads,
    pub(super) pieces: PieceLog,
}

impl<'a, 's> LiveStorage<'a, 's> {
    /// Private torrents require the original tracker scope, disabled PEX
    /// and an opted-in monitor that authorizes each peer separately.
    pub fn new(
        meta: V1<'a>,
        layout: &'s Layout,
        io: &'s (dyn FileIo + Sync),
        options: &'s SwarmOptions,
        upload_timeout: Duration,
    ) -> io::Result<Self> {
        check_timeout(upload_timeout)?;
        if let Some(scope) = meta.private_scope {
            options.network.private_session(scope)?;
        }
        layout.validate(meta.full_hash(), meta.length, io)?;
        let mut upload = Uploader::new(meta, options);
        // All pieces can be present even when some bytes are in scratch
        // inside a shared boundary piece. Respect the user's selection.
        if !layout.full_selection() {
            upload.meta.public_v1 = None;
        }
        upload.network = options.network.clone();
        if options.network.monitor.as_ref().is_some_and(|m| m.duplex()) {
            upload.offers = Some(net::Offers::default());
        }
        upload.stop = Some(options.stop.clone());
        upload.timeout = upload_timeout;
        let memory = upload.memory.get_or_insert_default();
        let reads = memory::SharedReads::new(memory.clone());
        Ok(Self {
            upload,
            reads,
            layout,
            io,
            options,
            started: AtomicBool::new(false),
            pieces: PieceLog::default(),
        })
    }

    pub(super) fn duplex_enabled(&self) -> bool {
        self.upload.offers.is_some()
    }

    /// An inbound socket completed its handshake and advertised data while the host
    /// waited for discovery. The scheduler still checks eligibility.
    pub fn has_incoming_source(&self) -> bool {
        self.upload
            .offers
            .as_ref()
            .is_some_and(net::Offers::pending)
    }

    /// Check and fetch selected pieces exactly once. Failure interrupts all
    /// incoming transfers through the shared stop flag. A successful call
    /// leaves the verified data available to existing and future peers.
    /// Private sessions require empty initial peers and use monitor offers only.
    pub fn download(
        &self,
        peers: &[SocketAddr],
        report: impl FnMut(&Progress),
    ) -> io::Result<SwarmStats> {
        if self.started.swap(true, Ordering::AcqRel) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let done = self.checked_download(peers, report, None)?;
        self.seed_mode();
        Ok(done.stats)
    }

    /// Retain useful outbound sockets and seek additional receivers after
    /// checking/downloading. The callback runs with outgoing sockets paused,
    /// after all writes succeeded. It must grant permission explicitly.
    /// The caller sets the shared stop flag and waits for this call before
    /// releasing any resources. Run outside a Tokio runtime.
    pub fn download_and_seed(
        &self,
        peers: &[SocketAddr],
        report: impl FnMut(&Progress),
        allow_seed: impl FnOnce() -> io::Result<bool>,
    ) -> io::Result<()> {
        if !self.duplex_enabled() {
            return Err(invalid("active seeding requires a duplex host"));
        }
        if self.started.swap(true, Ordering::AcqRel) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        self.with_duplex(|duplex| {
            let mut active = super::session::Active::new(duplex.unwrap());
            let done = self.checked_download(peers, report, Some(&mut active))?;
            if !self.options.stop.load(Ordering::Acquire) && allow_seed()? {
                self.seed_mode();
                active.serve(&self.upload.meta, self.options, &done.verified.have)?;
            }
            Ok(())
        })
    }

    fn seed_mode(&self) {
        let meta = self.upload.meta;
        if meta.private_scope.is_none()
            && self.layout.full_selection()
            && self
                .options
                .network
                .monitor
                .as_ref()
                .is_some_and(|m| m.super_seed())
        {
            self.pieces.enable_super_seed(meta.hashes.len());
        }
    }

    fn checked_download(
        &self,
        peers: &[SocketAddr],
        report: impl FnMut(&Progress),
        active: Option<&mut super::session::Active>,
    ) -> io::Result<super::DiskResult<'a>> {
        let result = self.upload.meta.host_transfer(
            Some(peers),
            self.layout,
            self.io,
            self.options,
            Some(super::Host {
                source: self,
                active,
            }),
            report,
        );
        if result.is_err() {
            self.options.stop.store(true, Ordering::Release);
        }
        self.pieces.finish();
        result
    }

    // At most one outstanding frame per connection. The reader releases its
    // file handles and piece lease before queuing a frame for pacing. Keep
    // the second worker lazy so that idle seeds use no extra thread.
    pub(super) fn with_duplex(
        &self,
        run: impl FnOnce(Option<net::Duplex>) -> io::Result<()>,
    ) -> io::Result<()> {
        let (source, mut work) = net::Duplex::channel(
            self.pieces.clone(),
            self.upload.meta.hashes.len(),
            self.upload.offers.clone().unwrap(),
        );
        std::thread::scope(|scope| {
            let worker = std::thread::Builder::new()
                .name("shardis-upload".into())
                .spawn_scoped(scope, move || -> io::Result<()> {
                    let mut pacing = None;
                    while let Some(mut item) = work.blocking_recv() {
                        let (packet, charge) = match self.reply(&mut item) {
                            Ok(prepared) => prepared,
                            Err(error) => {
                                self.finish(item, Err(error));
                                continue;
                            }
                        };
                        if pacing.is_none() {
                            // One frame for each of the host's eight slots.
                            // Additional callers back up at this boundary.
                            let (tx, rx) = std::sync::mpsc::sync_channel(8);
                            std::thread::Builder::new()
                                .name("shardis-upload-pacing".into())
                                .spawn_scoped(scope, move || {
                                    for (job, frame, bytes) in rx {
                                        let result = self.reserve(&job, bytes).map(|()| frame);
                                        self.finish(job, result);
                                    }
                                })?;
                            pacing = Some(tx);
                        }
                        pacing
                            .as_ref()
                            .unwrap()
                            .send((item, packet, charge))
                            .map_err(|_| io::ErrorKind::BrokenPipe)?;
                    }
                    Ok(())
                })?;
            let result = run(Some(source));
            worker
                .join()
                .map_err(|_| io::Error::other("upload worker failed"))??;
            result
        })
    }

    fn finish(&self, item: net::Work, response: io::Result<net::Packet>) {
        let result = match response {
            Ok(packet) => Ok((item.cache, Some(packet))),
            Err(error) if DiskVerified::is_source_error(&error) => {
                self.options
                    .network
                    .monitor
                    .as_ref()
                    .unwrap()
                    .upload_source_failed(error);
                self.options.stop.store(true, Ordering::Release);
                Err(io::ErrorKind::Interrupted.into())
            }
            Err(_) if item.cancelled() => Ok((item.cache, None)),
            Err(error) => Err(error),
        };
        let _ = item.reply.send(result);
    }

    fn reply(&self, work: &mut net::Work) -> io::Result<(net::Packet, u32)> {
        let network = &self.options.network;
        let meta = self.upload.meta;
        let query = work.query;
        let addr = work.addr;
        let (cache, check) = work.read_guard(&self.options.stop);
        check()?;
        network.check_peer(meta.private_scope, addr)?;
        let snapshot;
        let (upload, credit) = match &query {
            net::Query::Piece(b) => {
                if !self.pieces.contains(b.index) {
                    return Err(invalid("unverified upload"));
                }
                (
                    Upload::Piece(*b),
                    meta.piece_len(b.index)?.saturating_sub(b.begin).min(b.len),
                )
            }
            net::Query::Metadata(request) => {
                let info = meta
                    .seed_info(&self.pieces)
                    .ok_or_else(|| invalid("metadata unavailable"))?;
                let (id, body, _) = request.reply(info);
                (Upload::Metadata(codec::extension(id, &body)), 0)
            }
            net::Query::Hashes(req) => {
                snapshot = Availability::Live(&self.pieces).start(meta.hashes.len())?;
                (Upload::Hashes(req, &snapshot.have), 0)
            }
        };
        let (bytes, charge) =
            self.upload
                .response(cache, Some(self), upload, &check, &mut |offset, piece| {
                    self.layout.read(self.io, offset, piece)
                })?;
        check()?;
        Ok((net::Packet { bytes, credit }, charge))
    }

    fn reserve(&self, work: &net::Work, mut charge: u32) -> io::Result<()> {
        let network = &self.options.network;
        let monitor = network.monitor.as_ref().unwrap();
        let check = || {
            if work.reply.is_closed()
                || work.cancelled()
                || self.options.stop.load(Ordering::Acquire)
            {
                return Err(io::ErrorKind::Interrupted.into());
            }
            network.check_peer(self.upload.meta.private_scope, work.addr)
        };
        while charge > 0 {
            check()?;
            let n = charge.min(crate::pieces::BLOCK_SIZE);
            monitor.reserve_upload(n, &|| check().is_err())?;
            charge -= n;
        }
        check()
    }

    /// Report verified pieces as they become available. Outside the protected
    /// read-back handoff, the first uncached request reads and verifies the
    /// whole piece before reserving any upload bandwidth.
    /// Use [`DiskVerified::is_source_error`] to distinguish damaged or
    /// inaccessible data from an individual peer's disconnection.
    pub fn serve(
        &self,
        stream: TcpStream,
        reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        self.serve_peer(stream.into(), false, reserve, observe)
    }

    /// Serve a µTP connection on an ordinary blocking worker thread.
    /// Keep the listener runtime active on its own thread during the call.
    pub fn serve_utp(
        &self,
        peer: crate::wire::UtpPeer,
        reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        self.serve_peer(codec::PeerSocket::Utp(peer), false, reserve, observe)
    }

    /// Serve an incoming TCP connection and use it as a source when useful.
    /// Both directions use the host monitor, including bandwidth reservations.
    pub fn exchange(&self, stream: TcpStream, observe: impl FnMut(UploadEvent)) -> io::Result<u64> {
        self.monitored(stream.into(), observe)
    }

    /// The µTP equivalent of [Self::exchange]. Keep the listener running.
    pub fn exchange_utp(
        &self,
        stream: crate::wire::UtpPeer,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        self.monitored(codec::PeerSocket::Utp(stream), observe)
    }

    fn monitored(
        &self,
        stream: codec::PeerSocket,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        let monitor = self
            .options
            .network
            .monitor
            .as_ref()
            .filter(|_| self.duplex_enabled())
            .ok_or_else(|| invalid("duplex requires a host monitor"))?;
        self.serve_peer(
            stream,
            true,
            |n| monitor.reserve_upload(n, &|| self.options.stop.load(Ordering::Acquire)),
            observe,
        )
    }

    fn serve_peer(
        &self,
        stream: codec::PeerSocket,
        duplex: bool,
        reserve: impl FnMut(u32) -> io::Result<()>,
        observe: impl FnMut(UploadEvent),
    ) -> io::Result<u64> {
        let meta = self.upload.meta;
        self.layout
            .validate(meta.full_hash(), meta.length, self.io)
            .map_err(source_error)?;
        self.upload.serve_checked(
            stream,
            Serving::Live(self),
            duplex,
            |offset, piece| self.layout.read(self.io, offset, piece),
            reserve,
            observe,
        )
    }
}

#[cfg(test)]
#[path = "seed/shared_tests.rs"]
mod shared_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        metainfo::TorrentFile,
        pieces::Block,
        wire::{SwarmOptions, codec},
    };
    use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
    use std::{
        io::{ErrorKind, Read, Write},
        net::{Ipv4Addr, Shutdown, TcpListener},
    };

    struct Disk(Option<&'static [u8; 3]>);

    impl FileIo for Disk {
        fn read(&self, _: u32, _: u64, buf: &mut [u8]) -> io::Result<()> {
            buf.copy_from_slice(self.0.ok_or(ErrorKind::UnexpectedEof)?);
            Ok(())
        }
        fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            panic!("a seed cannot write")
        }
    }

    fn fixture() -> io::Result<TorrentFile> {
        fixture_with(b"abc")
    }

    fn fixture_with(data: &[u8; 3]) -> io::Result<TorrentFile> {
        let mut bytes = b"d4:infod6:lengthi3e4:name3:abc12:piece lengthi16384e6:pieces20:".to_vec();
        bytes.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, data).as_ref());
        bytes.extend_from_slice(b"ee");
        TorrentFile::parse(&bytes)
    }

    struct Shared(MemoryBudget);
    impl crate::network::Monitor for Shared {
        fn memory_budget(&self) -> Option<&MemoryBudget> {
            Some(&self.0)
        }
    }

    // Queue the complete conversation so the second seed can run
    // synchronously inside the first peer's bandwidth callback.
    fn requests(meta: &V1<'_>, count: usize) -> io::Result<(TcpStream, TcpStream)> {
        let timeout = Duration::from_secs(5);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, timeout)?;
        let (socket, _) = listener.accept()?;
        peer.set_read_timeout(Some(timeout))?;
        peer.set_write_timeout(Some(timeout))?;
        peer.write_all(&codec::Geometry::from(meta).handshake(Some([42; 20]))?)?;
        peer.write_all(codec::INTERESTED)?;
        for _ in 0..count {
            peer.write_all(&codec::request(Block {
                index: 0,
                begin: 0,
                len: 1,
            }))?;
        }
        peer.shutdown(Shutdown::Write)?;
        Ok((peer, socket))
    }

    #[test]
    fn disk_seed_shares_piece_memory_only_with_an_explicit_budget() -> io::Result<()> {
        use std::fs;

        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("seed");
        let open = || -> io::Result<_> {
            Ok(vec![Part {
                file: fs::File::open(&path)?,
                len: 3,
                selected: true,
            }])
        };
        for shared in [false, true] {
            fs::write(&path, b"abc")?;
            let mut options = SwarmOptions::default();
            if shared {
                options.network.monitor = Some(Arc::new(Shared(MemoryBudget::for_test(3, 1))));
            }
            let seed = meta
                .download_to_disk(&[], open()?, &options)?
                .verified
                .with_upload_timeout(Duration::from_secs(5))?;
            let (_first, socket) = requests(&meta, 2)?;
            let (_second, other) = requests(&meta, 1)?;
            let mut waiting = Some(other);
            let mut reserved = 0;
            let result = seed.serve_one_paced(socket, open, |len| {
                reserved += len;
                if let Some(other) = waiting.take() {
                    // This connection can evict the original copy only if
                    // both connections draw on the same three-byte pool.
                    assert_eq!(seed.serve_one(other, open)?, 1);
                    fs::write(&path, b"ab!")?;
                }
                Ok(())
            });
            if shared {
                let error = result.unwrap_err();
                assert!(DiskVerified::is_source_error(&error));
                assert_eq!(error.kind(), ErrorKind::InvalidData);
                assert_eq!(reserved, 1);
            } else {
                assert_eq!((result?, reserved), (2, 2));
            }
        }
        Ok(())
    }

    #[test]
    fn live_upload_rechecks_an_evicted_piece_after_pacing() -> io::Result<()> {
        use std::{fs, path::PathBuf};

        struct SourceFile(PathBuf);
        impl FileIo for SourceFile {
            fn read(&self, _: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
                assert_eq!((offset, buf.len()), (0, 3));
                fs::File::open(&self.0)?.read_exact(buf)
            }

            fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
                panic!("a seed cannot write")
            }
        }

        let timeout = Duration::from_secs(5);
        let mut options = SwarmOptions::default();
        options.network.monitor = Some(Arc::new(Shared(MemoryBudget::for_test(3, 1))));
        let dir = tempfile::tempdir()?;
        let file = SourceFile(dir.path().join("a"));
        fs::write(&file.0, b"abc")?;
        let a = fixture()?;
        let b = fixture_with(b"xyz")?;
        let first = Layout::new(&a.info, &[(0, 3)], &[])?;
        let second = Layout::new(&b.info, &[(0, 3)], &[])?;
        let other = Disk(Some(b"xyz"));
        let seed_a = LiveStorage::new(a.info.torrent()?, &first, &file, &options, timeout)?;
        let seed_b = LiveStorage::new(b.info.torrent()?, &second, &other, &options, timeout)?;
        seed_a.download(&[], |_| {})?;
        seed_b.download(&[], |_| {})?;
        let (peer_a, socket_a) = requests(&a.info.torrent()?, 2)?;
        let (peer_b, socket_b) = requests(&b.info.torrent()?, 1)?;
        let mut waiting = Some(socket_b);
        let mut events = Vec::new();
        let error = seed_a
            .serve(
                socket_a,
                |_| {
                    // B needs the entire budget. Changing only the unrequested
                    // tail must invalidate A on its second request, before pacing.
                    let socket = waiting.take().expect("second block reached pacing");
                    assert_eq!(seed_b.serve(socket, |_| Ok(()), |_| {})?, 1);
                    fs::write(&file.0, b"ab!")
                },
                |event| events.push(event),
            )
            .unwrap_err();
        assert!(DiskVerified::is_source_error(&error));
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(events, [UploadEvent::Connected, UploadEvent::Sent(1)]);
        for (mut peer, byte) in [(peer_a, b'a'), (peer_b, b'x')] {
            peer.read_exact(&mut [0; 68 + 6 + 5])?; // handshake, bitfield, unchoke
            let mut frame = [0; 14];
            peer.read_exact(&mut frame)?;
            assert_eq!(frame, [0, 0, 0, 10, 7, 0, 0, 0, 0, 0, 0, 0, 0, byte]);
        }
        Ok(())
    }

    #[test]
    fn fresh_upload_requires_continuous_protection_including_skipped_bytes() -> io::Result<()> {
        use super::super::{Buffer, Clock, disk::Target};
        use std::{sync::atomic::AtomicU32, time::Instant};

        struct Host {
            protected: AtomicBool,
            changed: AtomicBool,
            reads: AtomicU32,
        }
        impl FileIo for Host {
            fn can_reuse_upload(&self, id: u32) -> bool {
                match id {
                    0 => true,
                    2 => self.protected.load(Ordering::Acquire),
                    _ => panic!("padding has no backing file"),
                }
            }

            fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                assert_eq!(offset, 0);
                buf.copy_from_slice(match id {
                    0 => b"ok",
                    2 if self.changed.load(Ordering::Acquire) => b"!!",
                    2 => b"xy",
                    _ => panic!("padding must not be read"),
                });
                Ok(())
            }

            fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
                unreachable!()
            }
        }

        let mut bytes = concat!(
            "d4:infod5:filesl",
            "d6:lengthi2e4:pathl4:keepee",
            "d4:attr1:p6:lengthi1e4:pathl3:padee",
            "d6:lengthi2e4:pathl4:skipee",
            "e4:name4:test12:piece lengthi16384e6:pieces20:",
        )
        .as_bytes()
        .to_vec();
        bytes.extend(digest(&SHA1_FOR_LEGACY_USE_ONLY, b"ok\0xy").as_ref());
        bytes.extend(b"ee");
        let torrent = TorrentFile::parse(&bytes)?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, 2), (2, 2)], &[0])?;
        let mut options = SwarmOptions::default();
        options.network.monitor = Some(Arc::new(Shared(MemoryBudget::for_test(5, 1))));
        let clock = Clock {
            options: &options,
            start: Instant::now(),
        };
        for (during_check, during_upload) in [(true, true), (true, false), (false, true)] {
            let io = Host {
                protected: AtomicBool::new(during_check),
                changed: AtomicBool::new(false),
                reads: AtomicU32::new(0),
            };
            let live = LiveStorage::new(meta, &layout, &io, &options, Duration::from_secs(3))?;
            let mut storage = Target::Host {
                live: Some(&live.pieces),
                layout: &layout,
                io: &io,
                progress: Progress {
                    have: vec![false],
                    file_progress: vec![0; 3],
                    ..Default::default()
                },
                report: &mut |_| {},
            };
            let mut buffer = Buffer::disk(&options);
            assert!(buffer.read_check(meta, 0, &mut storage, &clock)?);
            storage.checked(meta, 0, true)?;
            assert_eq!(io.reads.load(Ordering::Relaxed), 2);
            io.protected.store(during_upload, Ordering::Release);
            if during_check && during_upload {
                let (_peer, socket) = requests(&meta, 1)?;
                assert_eq!(live.serve(socket, |_| Ok(()), |_| {})?, 1);
                assert_eq!(io.reads.load(Ordering::Relaxed), 2);
                // Losing protection also invalidates the shared copy.
                io.protected.store(false, Ordering::Release);
            }
            // Only the unrequested scratch tail changed. The new connection
            // must read both files and reject the entire piece before pacing.
            io.changed.store(true, Ordering::Release);
            let (_peer, socket) = requests(&meta, 1)?;
            let err = live
                .serve(socket, |_| panic!("unexpected credit"), |_| {})
                .unwrap_err();
            assert!(DiskVerified::is_source_error(&err));
            assert_eq!(err.kind(), ErrorKind::InvalidData);
            assert_eq!(io.reads.load(Ordering::Relaxed), 4);
        }
        Ok(())
    }

    #[test]
    fn upload_stop_wakes_partial_handshake_and_idle_connection_without_peer_close() -> io::Result<()>
    {
        use std::{sync::atomic::Ordering, thread, time::Instant};
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let disk = Disk(Some(b"abc"));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        for idle in [false, true] {
            let stop = Arc::new(AtomicBool::new(false));
            let seed = meta
                .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?
                .verified
                .with_upload_stop(stop.clone());
            let mut peer =
                TcpStream::connect_timeout(&listener.local_addr()?, Duration::from_secs(2))?;
            peer.set_read_timeout(Some(Duration::from_secs(3)))?;
            let (socket, _) = listener.accept()?;
            thread::scope(|scope| -> io::Result<()> {
                let server = scope.spawn(|| seed.serve_storage(socket, &layout, &disk, |_| Ok(())));
                let hello = codec::Geometry::from(&meta).handshake(Some([42; 20]))?;
                if idle {
                    peer.write_all(&hello)?;
                    peer.read_exact(&mut [0; 68])?;
                } else {
                    peer.write_all(&hello[..3])?;
                }
                thread::sleep(Duration::from_millis(100));
                let start = Instant::now();
                stop.store(true, Ordering::Release);
                let error = server.join().unwrap().unwrap_err();
                assert_eq!(error.kind(), ErrorKind::ConnectionAborted);
                assert!(start.elapsed() < Duration::from_secs(2));
                Ok(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn incoming_connections_reuse_the_announced_peer_id() -> io::Result<()> {
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        let announced = crate::tracker::Announce::new(torrent.hash, address.port(), 0)?.peer_id;
        let mut options = SwarmOptions::default();
        options.network.peer_id = Some(announced);
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let disk = Disk(Some(b"abc"));
        let host = meta.check_storage(&layout, &disk, &options, |_| {})?;
        let mut file = tempfile::tempfile()?;
        file.write_all(b"abc")?;
        let part = Part {
            file,
            len: 3,
            selected: true,
        };
        let files = meta.download_to_disk(&[], vec![part], &options)?;
        let timeout = Duration::from_secs(3);
        for seed in [&host.verified, &files.verified] {
            for remote in [[42; 20], [43; 20], announced] {
                let mut peer = TcpStream::connect_timeout(&address, timeout)?;
                let (socket, _) = listener.accept()?;
                peer.set_write_timeout(Some(timeout))?;
                peer.set_read_timeout(Some(timeout))?;
                peer.write_all(&codec::Geometry::from(&meta).handshake(Some(remote))?)?;
                peer.shutdown(Shutdown::Write)?;
                let result = match &seed.layout {
                    Source::Host(_) => {
                        let mut events = Vec::new();
                        let result = seed.serve_storage_observed(
                            socket,
                            &layout,
                            &disk,
                            |_| Ok(()),
                            |event| events.push(event),
                        );
                        if remote == announced {
                            assert!(events.is_empty());
                        } else {
                            assert_eq!(events, [UploadEvent::Connected]);
                        }
                        result
                    }
                    Source::Files(_) => seed.serve_one(socket, || panic!("no block requested")),
                };
                if remote == announced {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
                    continue;
                }
                assert_eq!(result?, 0);
                let mut reply = [0; 68];
                peer.read_exact(&mut reply)?;
                assert_eq!(reply[28..48], torrent.hash);
                assert_eq!(reply[48..], announced);
            }
        }
        Ok(())
    }

    #[test]
    fn upload_credits_only_complete_block_writes() -> io::Result<()> {
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let disk = Disk(Some(b"abc"));
        let seed = meta
            .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?
            .verified;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let timeout = Duration::from_secs(3);
        for fail_second in [true, false] {
            let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, timeout)?;
            let (socket, _) = listener.accept()?;
            let control = socket.try_clone()?;
            peer.set_write_timeout(Some(timeout))?;
            peer.write_all(&codec::Geometry::from(&meta).handshake(Some([42; 20]))?)?;
            peer.write_all(codec::INTERESTED)?;
            for (begin, len) in [(0, 1), (1, 2)] {
                peer.write_all(&codec::request(Block {
                    index: 0,
                    begin,
                    len,
                }))?;
            }
            peer.shutdown(Shutdown::Write)?;
            let mut reserved = 0;
            let mut events = Vec::new();
            let result = seed.serve_storage_observed(
                socket,
                &layout,
                &disk,
                |bytes| {
                    reserved += bytes;
                    if fail_second && reserved == 3 {
                        // Fail the write after granting the second reservation.
                        control.shutdown(Shutdown::Write)?;
                    }
                    Ok(())
                },
                |event| events.push(event),
            );
            assert_eq!(reserved, 3);
            if fail_second {
                assert!(!DiskVerified::is_source_error(&result.unwrap_err()));
                assert_eq!(events, [UploadEvent::Connected, UploadEvent::Sent(1)]);
            } else {
                assert_eq!(result?, 3);
                assert_eq!(
                    events,
                    [
                        UploadEvent::Connected,
                        UploadEvent::Sent(1),
                        UploadEvent::Sent(2)
                    ]
                );
            }
        }
        Ok(())
    }

    #[test]
    fn local_data_failures_are_distinct_from_peer_and_budget_errors() -> io::Result<()> {
        let torrent = fixture()?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
        let seed = meta
            .check_storage(
                &layout,
                &Disk(Some(b"abc")),
                &SwarmOptions::default(),
                |_| {},
            )?
            .verified;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let timeout = Duration::from_secs(3);
        for (contents, len, kind, local) in [
            (Some(b"bad"), 3, ErrorKind::InvalidData, true),
            (None, 3, ErrorKind::UnexpectedEof, true),
            // Both the malformed request and the damaged file are InvalidData.
            (Some(b"abc"), 4, ErrorKind::InvalidData, false),
            (Some(b"abc"), 3, ErrorKind::Interrupted, false),
        ] {
            let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, timeout)?;
            let (socket, _) = listener.accept()?;
            peer.set_write_timeout(Some(timeout))?;
            peer.write_all(&codec::Geometry::from(&meta).handshake(Some([42; 20]))?)?;
            peer.write_all(codec::INTERESTED)?;
            peer.write_all(&codec::request(Block {
                index: 0,
                begin: 0,
                len,
            }))?;
            peer.shutdown(Shutdown::Write)?;
            let err = seed
                .serve_storage(socket, &layout, &Disk(contents), |_| {
                    Err(ErrorKind::Interrupted.into())
                })
                .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert_eq!(DiskVerified::is_source_error(&err), local);
        }
        Ok(())
    }
}
