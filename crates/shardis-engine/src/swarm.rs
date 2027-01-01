//! Multiple peers, one owner of piece state and one ordered disk queue.
//! All file handles are released before the result crosses the API boundary.

#[path = "swarm/disk.rs"]
mod disk;
#[path = "swarm/seed.rs"]
mod seed;
#[path = "swarm/session.rs"]
mod session;

pub use seed::{DiskVerified, LiveStorage};

use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{
    network::Network,
    picker::Picker,
    pieces::Piece,
    storage::{FileIo, Layout, Part, Storage},
};

use super::{
    PieceLog, V1, Verified, codec, invalid,
    memory::{Lease, PieceCache},
};

// One picker slot per concurrent connection. Tokens distinguish reuse.
const MAX_PEERS: usize = u32::BITS as usize;

// Bound the scan as well as the socket count. A stale, denied or duplicate
// candidate must not consume one of the group's 32 actual connection slots.
fn extend_candidates(
    meta: &V1<'_>,
    net: &Network,
    known: &mut Vec<SocketAddr>,
    offers: Vec<SocketAddr>,
    batch: usize,
    deferred: &[SocketAddr],
) {
    let end = (known.len() + batch).min(MAX_PEERS);
    for addr in offers.into_iter().take(256) {
        if known.len() >= end {
            break;
        }
        if net.check_peer(meta.private_scope, addr).is_ok()
            && net
                .monitor
                .as_ref()
                .is_none_or(|m| m.allows_candidate(addr))
            && !known
                .iter()
                .chain(deferred)
                .any(|&old| net.scope.same_peer(old, addr))
        {
            known.push(addr);
        }
    }
}

/// Limits for a single transfer (loopback by default). Set `stop` to true to interrupt a
/// running call. Always wait for its return before reusing the files.
#[derive(Clone, Debug)]
pub struct SwarmOptions {
    /// Includes the local check. A blocking disk call may outlast this deadline.
    pub timeout: Duration,
    pub request_timeout: Duration,
    pub stop: Arc<AtomicBool>,
    pub network: Network,
}

impl Default for SwarmOptions {
    fn default() -> Self {
        Self {
            timeout: codec::TRANSFER_LIMIT,
            request_timeout: Duration::from_secs(5),
            stop: Arc::default(),
            network: Network::default(),
        }
    }
}

#[derive(Clone, Copy)]
struct Clock<'a> {
    options: &'a SwarmOptions,
    start: Instant,
}

impl Clock<'_> {
    fn check(&self) -> io::Result<()> {
        self.check_elapsed(self.start.elapsed())
    }

    fn check_elapsed(&self, elapsed: Duration) -> io::Result<()> {
        if self.options.stop.load(Ordering::Acquire) {
            return Err(io::Error::new(ErrorKind::Interrupted, "transfer stopped"));
        }
        if elapsed >= self.options.timeout {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "transfer deadline expired",
            ));
        }
        Ok(())
    }
}

/// Live progress measured only in selected bytes. File slots use original
/// torrent indices, including zeroes for padding and skipped files. A bit in
/// `have` requires a successful full-piece checksum, including scratch bytes.
#[derive(Clone, Debug, Default)]
pub struct Progress {
    pub checking: bool,
    pub checked_bytes: u64,
    pub selected_bytes: u64,
    pub verified_bytes: u64,
    /// Full piece lengths, including the unselected part of boundary pieces.
    pub verified_piece_bytes: u64,
    /// For each newly verified piece after the initial scan, its index and
    /// the range of file slots to refresh. Intermediate skipped slots inside
    /// this range stay zero. None for scan updates and the final scan snapshot.
    pub change: Option<(u32, std::ops::Range<usize>)>,
    pub file_progress: Vec<u64>,
    pub have: Vec<bool>,
}

/// Payload counters exclude protocol headers. Verified useful bytes and
/// bytes received over the wire are deliberately separate.
#[derive(Debug, Default)]
pub struct SwarmStats {
    /// All selected bytes, including locally reused data.
    pub selected_bytes: u64,
    /// Selected intersections that passed the initial full check.
    pub reused_bytes: u64,
    /// Includes boundary bytes, late replies and retries.
    pub network_bytes: u64,
    /// Number of successfully started replacement groups in this run.
    pub reconnections: u32,
    /// Initial addresses and additional peers in the latest group. Keep
    /// this bounded even when a download outlives thousands of connections.
    pub addresses: Vec<SocketAddr>,
    /// Received payload for this group in the order of `addresses`.
    pub by_peer: Vec<u64>,
    pub hash_failures: u32,
    pub peak_disk_jobs: usize,
    /// Highest count of concurrent block requests, including endgame copies.
    pub peak_requests: usize,
}

#[derive(Debug)]
pub struct SwarmResult<'a> {
    pub verified: Verified<'a>,
    pub stats: SwarmStats,
}

/// A checked disk layout and counters. No payload data or file handles survive.
#[derive(Debug)]
pub struct DiskResult<'a> {
    pub verified: DiskVerified<'a>,
    pub stats: SwarmStats,
}

// Only the snapshot API retains the contents of every checked piece. Disk
// transfers reuse the main scratch buffer. A hash helper can borrow a
// second buffer only if the same budget has space and no queued waiters.
enum Buffer<'a> {
    Snapshot(&'a mut [u8]),
    Disk(PieceCache),
}

fn verify_disk(
    meta: V1<'_>,
    index: u32,
    mut bytes: Lease<'_>,
    live: Option<PieceLog>,
) -> io::Result<bool> {
    let valid = meta.check(index, &bytes)?;
    if valid && let Some(live) = live {
        bytes.mark_download(live, index);
    }
    Ok(valid)
}

impl Buffer<'_> {
    fn disk(options: &SwarmOptions) -> Self {
        let memory = options
            .network
            .monitor
            .as_ref()
            .and_then(|m| m.memory_budget());
        Self::Disk(memory.cloned().unwrap_or_default().cache())
    }

    fn read_check(
        &mut self,
        meta: V1<'_>,
        index: u32,
        storage: &mut disk::Target<'_>,
        clock: &Clock<'_>,
    ) -> io::Result<bool> {
        let offset = meta.piece_offset(index);
        let len = meta.piece_len(index)? as usize;
        match self {
            Self::Snapshot(bytes) => {
                let at = offset as usize;
                let slice = &mut bytes[at..at + len];
                storage.read(offset, slice)?;
                meta.check(index, slice)
            }
            Self::Disk(cache) => {
                let mut lease = cache.acquire(len, || clock.check())?;
                let live = storage.read(offset, &mut lease)?;
                verify_disk(meta, index, lease, live)
            }
        }
    }
}

struct Host<'a> {
    source: &'a LiveStorage<'a, 'a>,
    active: Option<&'a mut session::Active>,
}

impl<'a> V1<'a> {
    /// Recheck the selected pieces first, then download only what is missing.
    /// Each unselected file needs separate scratch storage for boundary bytes.
    /// This blocking API takes exclusively owned, already authorized files.
    /// Supply at most 32 distinct permitted endpoints, or none for an offline
    /// check. A failed or interrupted run may have partially written files.
    /// They must be checked again before any data is advertised.
    pub fn download_swarm(
        &self,
        peers: &[SocketAddr],
        files: Vec<Part>,
        options: &SwarmOptions,
    ) -> io::Result<SwarmResult<'a>> {
        let mut bytes = vec![0; self.snapshot_len()?];
        let (have, stats) = self.transfer(
            Some(peers),
            disk::Target::Files(Storage::new(self.length, files)?),
            options,
            &mut Buffer::Snapshot(&mut bytes),
            None,
        )?;
        Ok(SwarmResult {
            verified: Verified {
                meta: *self,
                bytes,
                have,
            },
            stats,
        })
    }

    /// Check existing data and fetch missing pieces using budgeted piece
    /// buffers and bounded network and disk queues. Same selection, ownership
    /// and cancellation rules as [`Self::download_swarm`]. Passing no peers
    /// allows a read-only check, which fails if any selected piece is missing.
    /// Reopen the authorized files and repeat this call to resume after a stop.
    pub fn download_to_disk(
        &self,
        peers: &[SocketAddr],
        files: Vec<Part>,
        options: &SwarmOptions,
    ) -> io::Result<DiskResult<'a>> {
        self.require_flat_layout()?;
        let layout = files.iter().map(|p| (p.len, p.selected)).collect();
        let (have, stats) = self.transfer(
            Some(peers),
            disk::Target::Files(Storage::new(self.length, files)?),
            options,
            &mut Buffer::disk(options),
            None,
        )?;
        Ok(DiskResult {
            verified: DiskVerified {
                upload: seed::Uploader::new(*self, options),
                have,
                layout: seed::Source::Files(layout),
            },
            stats,
        })
    }

    /// Recheck all selected pieces without starting a network worker. Missing
    /// data is reported as incomplete, even if no selected piece is present.
    /// Other disk errors are fatal. The caller owns all handle lifetimes.
    pub fn check_storage(
        &self,
        layout: &Layout,
        io: &dyn FileIo,
        options: &SwarmOptions,
        report: impl FnMut(&Progress),
    ) -> io::Result<DiskResult<'a>> {
        self.host_transfer(None, layout, io, options, None, report)
    }

    /// Recheck the authorized files, then fetch only missing pieces. The
    /// borrowed progress view changes after each resume check, at the end of
    /// checking, and on each newly verified piece. Callbacks run on this thread.
    pub fn download_storage(
        &self,
        peers: &[SocketAddr],
        layout: &Layout,
        io: &dyn FileIo,
        options: &SwarmOptions,
        report: impl FnMut(&Progress),
    ) -> io::Result<DiskResult<'a>> {
        self.host_transfer(Some(peers), layout, io, options, None, report)
    }

    fn host_transfer(
        &self,
        peers: Option<&[SocketAddr]>,
        layout: &Layout,
        io: &dyn FileIo,
        options: &SwarmOptions,
        live: Option<Host<'_>>,
        mut report: impl FnMut(&Progress),
    ) -> io::Result<DiskResult<'a>> {
        layout.validate(self.full_hash(), self.length, io)?;
        let target = disk::Target::Host {
            live: live.as_ref().map(|host| &host.source.pieces),
            layout,
            io,
            progress: Progress {
                checking: true,
                selected_bytes: layout.selected_bytes(),
                file_progress: vec![0; layout.count()],
                have: vec![false; self.hashes.len()],
                ..Default::default()
            },
            report: &mut report,
        };
        let (have, stats) =
            self.transfer(peers, target, options, &mut Buffer::disk(options), live)?;
        Ok(DiskResult {
            verified: DiskVerified {
                upload: seed::Uploader::new(*self, options),
                have,
                layout: seed::Source::Host(layout.clone()),
            },
            stats,
        })
    }

    fn transfer(
        &self,
        peers: Option<&[SocketAddr]>,
        mut storage: disk::Target<'_>,
        options: &SwarmOptions,
        buffer: &mut Buffer<'_>,
        live: Option<Host<'_>>,
    ) -> io::Result<(Vec<bool>, SwarmStats)> {
        let clock = Clock {
            options,
            start: Instant::now(),
        };
        clock.check()?;
        let check_only = peers.is_none();
        let peers = peers.unwrap_or_default();
        if let Some(scope) = self.private_scope
            && !check_only
        {
            // Only a live session may discover private peers. Empty file
            // transfers remain offline checks. Never accept initial hints.
            if !peers.is_empty() {
                return Err(ErrorKind::PermissionDenied.into());
            }
            if let disk::Target::Host { live, .. } = &storage {
                if live.is_none() {
                    return Err(ErrorKind::PermissionDenied.into());
                }
                options.network.private_session(scope)?;
            }
        }
        if peers.len() > MAX_PEERS || options.request_timeout.is_zero() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid swarm limits",
            ));
        }
        for (i, &peer) in peers.iter().enumerate() {
            options.network.scope.check(peer)?;
            if options
                .network
                .monitor
                .as_ref()
                .is_some_and(|m| !m.allows_candidate(peer))
            {
                return Err(ErrorKind::PermissionDenied.into());
            }
            if peer.port() == 0 || peers[..i].contains(&peer) {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "invalid or duplicate peer",
                ));
            }
        }
        let mut stats = SwarmStats {
            by_peer: vec![0; peers.len()],
            addresses: peers.to_vec(),
            ..Default::default()
        };
        let (pieces, mut have) = disk::scan(*self, &clock, &mut storage, buffer, &mut stats)?;
        if !check_only && stats.reused_bytes < stats.selected_bytes {
            let initial;
            // Only download_storage has a discovery phase. Empty address
            // lists in the file APIs are explicitly offline verification.
            let peers = if peers.is_empty()
                && matches!(storage, disk::Target::Host { .. })
                && let Some(monitor) = &options.network.monitor
            {
                initial = {
                    let mut addresses = Vec::new();
                    extend_candidates(
                        self,
                        &options.network,
                        &mut addresses,
                        monitor.candidates(),
                        MAX_PEERS,
                        &[],
                    );
                    addresses
                };
                &initial[..]
            } else {
                peers
            };
            // The only inbound candidate may have disconnected after
            // discovery. A duplex host can retry via the normal backoff.
            let duplex = live.filter(|host| host.source.duplex_enabled());
            let web = if matches!(storage, disk::Target::Host { .. }) {
                session::web::Pool::new(self, &options.network)
            } else {
                None
            };
            if peers.is_empty() && duplex.is_none() && web.is_none() {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "missing data and no peers",
                ));
            }
            let run = |source, active: Option<&mut session::Active>| {
                let mut picker = Picker::new(pieces);
                if let disk::Target::Host { layout, .. } = &storage
                    && let Some(monitor) = &options.network.monitor
                {
                    let (files, edges) = monitor.download_priorities();
                    if !files.is_empty() || edges {
                        picker.prioritize(layout.priorities(files, edges));
                    }
                }
                let mut session = session::Session::new(picker, &mut have, &mut stats);
                session.duplex = source;
                session.active = active;
                session.web = web;
                disk::run(*self, &clock, peers, &mut session, &mut storage, buffer)
            };
            match duplex {
                Some(Host {
                    active: Some(active),
                    ..
                }) => run(Some(active.duplex.clone()), Some(active))?,
                Some(host) => host.source.with_duplex(|source| run(source, None))?,
                None => run(None, None)?,
            }
        }
        clock.check()?;
        // Windows cannot flush read-only handles. No writes were possible
        // for an offline disk check.
        storage.finish(peers.is_empty() && matches!(buffer, Buffer::Disk(_)))?;
        clock.check()?;
        Ok((have, stats))
    }
}

#[test]
fn continuous_transfer_survives_eight_days_and_still_obeys_stop() {
    let elapsed = Duration::from_secs(8 * 86400);
    let mut options = SwarmOptions::default();
    let start = Instant::now();
    assert_eq!(
        Clock {
            options: &options,
            start
        }
        .check_elapsed(elapsed)
        .unwrap_err()
        .kind(),
        ErrorKind::TimedOut
    );
    options.timeout = Duration::MAX;
    let clock = Clock {
        options: &options,
        start,
    };
    clock.check_elapsed(elapsed).unwrap();
    options.stop.store(true, Ordering::Release);
    assert_eq!(
        clock.check_elapsed(elapsed).unwrap_err().kind(),
        ErrorKind::Interrupted
    );
}
