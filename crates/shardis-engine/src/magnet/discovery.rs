//! Explicit sources and consented DHT searches share a bounded BEP 9 race.
//! No worker receives a URL other than its own. Progress is address-free.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{sync::mpsc, task::JoinSet};

use super::{MAX_PEERS, MAX_TRACKERS, Magnet, Resolved};
use crate::{
    metadata,
    network::{Scope, cancel},
    tracker::{self, Announce, Event},
};

const TRACKERS: usize = 4;
const LOOKUPS: usize = 2;
// At most six independent 2 MiB metadata buffers, including completed
// results waiting in the JoinSet. No per-block copies in the event stream.
const FETCHES: usize = 6;
const REPORT_INTERVAL: Duration = Duration::from_millis(150);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiscoveryProgress {
    pub dht: bool,
    pub trackers_total: usize,
    pub trackers_done: usize,
    pub trackers_ok: usize,
    pub peers_found: usize,
    pub peers_tried: usize,
    pub peers_active: usize,
    /// Total successful BitTorrent handshakes supporting extensions.
    pub peers_connected: usize,
    pub utp_attempts: usize,
    /// One candidate, never the sum of duplicate blocks from several peers.
    /// The size is zero until known. Only a verified result reaches 100%.
    pub metadata_bytes: usize,
    pub metadata_size: usize,
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Exhausted(&'static str);

/// A UI may offer a separate, consent-gated public lookup only for this
/// failure. Never infer permission from a timeout, a string or an invalid
/// dictionary whose hash already matched (which could be private).
pub fn can_retry_public(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|e| e.is::<Exhausted>())
}

#[derive(Default)]
struct Candidates {
    seen: HashSet<SocketAddr>,
    direct: Vec<SocketAddr>,
    // Each tracker contributes at most 32 entries. New replies get a turn
    // before more addresses from a single early response are considered.
    groups: Vec<(Vec<SocketAddr>, usize)>,
}

impl Candidates {
    fn add_direct(&mut self, addresses: Vec<SocketAddr>) {
        // Preserve provenance even if a tracker reported this endpoint first.
        // Each of the 32 x.pe hosts resolves to at most 16 scoped addresses.
        for &peer in &addresses {
            if !self.direct.contains(&peer) {
                self.direct.push(peer);
            }
        }
        self.add(addresses);
    }

    fn into_hints(mut self, winner: SocketAddr) -> Vec<SocketAddr> {
        if let Some(index) = self.direct.iter().position(|&peer| peer == winner) {
            self.direct.swap(0, index);
        }
        self.direct.truncate(MAX_PEERS);
        self.direct
    }

    fn add(&mut self, addresses: Vec<SocketAddr>) {
        let fresh: Vec<_> = addresses
            .into_iter()
            .filter(|a| self.seen.insert(*a))
            .collect();
        if !fresh.is_empty() {
            self.groups.push((fresh, 0));
        }
    }

    fn next(&mut self, reserve: bool) -> Option<SocketAddr> {
        let (group, cursor) = self
            .groups
            .iter_mut()
            .filter(|(list, index)| *index < list.len() && (!reserve || *index == 0))
            .min_by_key(|(_, index)| *index)?;
        *cursor += 1;
        Some(group[*cursor - 1])
    }

    fn handoff(&self, scope: Scope, winner: SocketAddr) -> Vec<SocketAddr> {
        // Preserve the bounded handoff to the downloader, distribute it
        // across sources too, and never lose the authenticated peer.
        let mut selected = vec![winner];
        for index in 0..MAX_PEERS {
            for (list, _) in &self.groups {
                if let Some(&peer) = list.get(index) {
                    if scope.same_peer(peer, winner) {
                        continue;
                    }
                    selected.push(peer);
                    if selected.len() == MAX_PEERS {
                        return selected;
                    }
                }
            }
        }
        selected
    }
}

// Dropping a Tokio blocking task does not stop synchronous DNS or tracker I/O.
// Signal them on every exit path, including cancellation by the outer guard.
#[derive(Default)]
struct StopWorkers(Arc<AtomicBool>);

impl Drop for StopWorkers {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

type Lookup = io::Result<Vec<SocketAddr>>;

fn announce(
    scope: Scope,
    url: &url::Url,
    mut request: Announce,
    deadline: Instant,
    stop: &AtomicBool,
    updates: mpsc::Sender<Lookup>,
) {
    let result = super::remaining(deadline).and_then(|budget| {
        tracker::announce_in_with_stop(scope, url, &request, budget, stop).map(|reply| reply.peers)
    });
    let started = result.is_ok();
    if updates.blocking_send(result).is_err() || !started {
        return;
    }
    // Best effort only. Finishing an announce must not hold up the next
    // tracker in another slot, nor extend this worker's original deadline.
    if let Ok(left) = super::remaining(deadline) {
        request.event = Event::Stopped;
        request.num_want = 0;
        let _ = tracker::announce_in_with_stop(
            scope,
            url,
            &request,
            left.min(Duration::from_millis(250)),
            stop,
        );
    }
}

#[derive(Default)]
struct Sources {
    names: VecDeque<(String, u16)>,
    trackers: VecDeque<url::Url>,
    dns: JoinSet<Lookup>,
    announces: JoinSet<()>,
}

impl Sources {
    fn pending(&self) -> bool {
        !self.names.is_empty()
            || !self.dns.is_empty()
            || !self.trackers.is_empty()
            || !self.announces.is_empty()
    }

    fn launch(
        &mut self,
        scope: Scope,
        request: &Announce,
        stop: &StopWorkers,
        left: Duration,
        allow_trackers: bool,
        updates: &mpsc::Sender<Lookup>,
    ) {
        while self.dns.len() < LOOKUPS {
            let Some((name, port)) = self.names.pop_front() else {
                break;
            };
            let stop = stop.0.clone();
            let budget = left.min(Duration::from_secs(2));
            self.dns
                .spawn_blocking(move || scope.resolve_with_stop(&name, port, budget, &stop));
        }
        while allow_trackers && self.announces.len() < TRACKERS {
            let Some(url) = self.trackers.pop_front() else {
                break;
            };
            let request = request.clone();
            let stop = stop.0.clone();
            // Always leave a share for later batches and for metadata.
            let batches = (self.trackers.len() + self.announces.len() + 1).div_ceil(TRACKERS);
            let budget = (left / (batches as u32 + 1)).min(Duration::from_secs(4));
            let until = Instant::now() + budget;
            let updates = updates.clone();
            self.announces
                .spawn_blocking(move || announce(scope, &url, request, until, &stop, updates));
        }
    }
}

type Fetch = (SocketAddr, io::Result<metadata::Fetched>);

#[derive(Default)]
struct Downloads {
    tasks: JoinSet<Fetch>,
    active: HashMap<SocketAddr, Arc<metadata::Status>>,
}

impl Downloads {
    fn start(&mut self, magnet: &Magnet, addr: SocketAddr, peer_id: [u8; 20], deadline: Instant) {
        let (scope, topics) = (magnet.scope, magnet.topics);
        let status = Arc::new(metadata::Status::default());
        self.active.insert(addr, status.clone());
        self.tasks.spawn(async move {
            let result =
                metadata::fetch_until(scope, addr, topics, peer_id, deadline, Some(&status)).await;
            (addr, result)
        });
    }

    fn snapshot(&self, mut progress: DiscoveryProgress) -> DiscoveryProgress {
        progress.peers_active = self.active.len();
        for status in self.active.values() {
            progress.count(status);
            let size = status.size.load(Ordering::Relaxed);
            let bytes = status.bytes.load(Ordering::Relaxed);
            if size > 0 && (progress.metadata_size == 0 || bytes > progress.metadata_bytes) {
                progress.metadata_size = size;
                progress.metadata_bytes = bytes;
            }
        }
        progress
    }
}

impl DiscoveryProgress {
    fn count(&mut self, status: &metadata::Status) {
        self.utp_attempts += usize::from(status.utp.load(Ordering::Relaxed));
        self.peers_connected += usize::from(status.connected.load(Ordering::Relaxed));
    }
}

pub(super) struct Search<'a> {
    magnet: &'a Magnet,
    deadline: Instant,
    request: Option<(Announce, mpsc::Sender<Lookup>)>,
    updates: mpsc::Receiver<Lookup>,
    peer_id: [u8; 20],
    sources: Sources,
    peers: Candidates,
}

impl<'a> Search<'a> {
    pub(super) fn explicit(magnet: &'a Magnet, deadline: Instant, request: Announce) -> Self {
        let mut sources = Sources {
            trackers: magnet.trackers.iter().cloned().collect(),
            ..Default::default()
        };
        let mut peers = Candidates::default();
        let mut direct = Vec::new();
        for (host, port) in &magnet.direct {
            if let Ok(ip) = host.parse() {
                direct.push(SocketAddr::new(ip, *port));
            } else {
                sources.names.push_back((host.clone(), *port));
            }
        }
        peers.add_direct(direct);
        // At most one result per tracker. A worker can always finish even
        // while shutdown waits for blocking tasks and no receiver is polled.
        let (tx, updates) = mpsc::channel(MAX_TRACKERS);
        Self {
            magnet,
            deadline,
            peer_id: request.peer_id,
            request: Some((request, tx)),
            updates,
            sources,
            peers,
        }
    }

    pub(super) fn public(
        magnet: &'a Magnet,
        deadline: Instant,
        peer_id: [u8; 20],
        updates: mpsc::Receiver<Lookup>,
    ) -> Self {
        Self {
            magnet,
            deadline,
            peer_id,
            request: None,
            updates,
            sources: Sources::default(),
            peers: Candidates::default(),
        }
    }

    fn pending(&self) -> bool {
        self.sources.pending()
            || (self.request.is_none() && !self.updates.is_closed())
            || !self.updates.is_empty()
    }

    pub(super) fn resolve(
        mut self,
        guard: cancel::Guard<'_>,
        mut report: impl FnMut(DiscoveryProgress) + Send,
    ) -> io::Result<(Resolved, Vec<SocketAddr>)> {
        let mut stats = DiscoveryProgress {
            trackers_total: self.sources.trackers.len(),
            dht: self.request.is_none(),
            peers_found: self.peers.seen.len(),
            ..Default::default()
        };
        if !stats.dht {
            report(stats);
        }
        let result = guard.run(self.race(guard, &mut stats, &mut report));
        self.updates.close();
        guard.check()?;
        stats.peers_active = 0;
        if let Ok(value) = &result {
            stats.metadata_size = value.raw_info.len();
            stats.metadata_bytes = value.raw_info.len();
        }
        report(stats);
        guard.check()?;
        let resolved = result?;
        let hints = self.peers.into_hints(resolved.peers[0]);
        Ok((resolved, hints))
    }

    fn exhausted(&self, timeout: bool, cause: ErrorKind) -> io::Error {
        let (kind, message) = if timeout {
            (ErrorKind::TimedOut, "magnet discovery deadline expired")
        } else if self.peers.seen.is_empty() && self.request.is_none() {
            (cause, "no peers from DHT")
        } else if self.peers.seen.is_empty() {
            (cause, "no peers from explicit magnet sources")
        } else {
            (cause, "no peer supplied verified magnet metadata")
        };
        if self.request.is_some() {
            io::Error::new(kind, Exhausted(message))
        } else {
            io::Error::new(kind, message)
        }
    }

    async fn race(
        &mut self,
        guard: cancel::Guard<'_>,
        stats: &mut DiscoveryProgress,
        report: &mut (impl FnMut(DiscoveryProgress) + Send),
    ) -> io::Result<Resolved> {
        let stop = StopWorkers::default();
        let mut downloads = Downloads::default();
        let started = Instant::now();
        let mut next_report = started + REPORT_INTERVAL;
        let mut cause = ErrorKind::NotFound;
        // A working direct peer should not disclose the hash to a tracker
        // unnecessarily. Stalled hints get only a short head start.
        let grace =
            (self.deadline.saturating_duration_since(started) / 4).min(Duration::from_millis(750));
        let trackers_after = started + grace;
        loop {
            guard.check()?;
            let now = Instant::now();
            let left = self.deadline.saturating_duration_since(now);
            if left.is_zero() {
                *stats = downloads.snapshot(*stats);
                // A finished but not yet polled peer could already have
                // authenticated a private dictionary at the deadline.
                if downloads
                    .active
                    .values()
                    .any(|s| s.matched.load(Ordering::Acquire))
                {
                    return Err(ErrorKind::TimedOut.into());
                }
                return Err(self.exhausted(true, cause));
            }
            if let Some((request, tx)) = &self.request {
                let allow = now >= trackers_after
                    || (downloads.tasks.is_empty()
                        && self.peers.seen.len() == stats.peers_tried
                        && self.sources.names.is_empty()
                        && self.sources.dns.is_empty());
                self.sources
                    .launch(self.magnet.scope, request, &stop, left, allow, tx);
            }
            while downloads.tasks.len() < FETCHES {
                // Leave two slots available for newly discovered sources.
                let reserve = self.pending() && downloads.tasks.len() >= FETCHES - 2;
                let Some(addr) = self.peers.next(reserve) else {
                    break;
                };
                let more = self.peers.seen.len() > stats.peers_tried + 1 || self.pending();
                let budget = super::allowance(left, 8, more);
                downloads.start(self.magnet, addr, self.peer_id, now + budget);
                stats.peers_tried += 1;
            }
            if downloads.tasks.is_empty() && !self.pending() {
                return Err(self.exhausted(false, cause));
            }
            if now >= next_report {
                report(downloads.snapshot(*stats));
                next_report = now + REPORT_INTERVAL;
            }
            tokio::select! {
                Some(done) = downloads.tasks.join_next(), if !downloads.tasks.is_empty() => {
                    let (peer, result) = done.map_err(io::Error::other)?;
                    let status = downloads.active.remove(&peer).unwrap();
                    stats.count(&status);
                    match result {
                        Ok(fetched) => {
                            // This hash already matched. Invalid or private metadata
                            // is terminal and must never offer a public retry.
                            guard.check()?;
                            // A ready DNS reply may have lost this select! turn.
                            // Drain only finished lookups, without waiting or resolving again.
                            while let Some(done) = self.sources.dns.try_join_next() {
                                if let Ok(Ok(addresses)) = done {
                                    self.peers.add_direct(addresses);
                                }
                            }
                            stats.peers_found = self.peers.seen.len();
                            *stats = downloads.snapshot(*stats);
                            let peers = self.peers.handoff(self.magnet.scope, peer);
                            return self.magnet.verified(peers, fetched, guard);
                        }
                        Err(error) if status.rejected.load(Ordering::Acquire) => return Err(error),
                        Err(error) => cause = error.kind(),
                    }
                }
                Some(done) = self.sources.dns.join_next(), if !self.sources.dns.is_empty() => {
                    if let Ok(addresses) = done.map_err(io::Error::other)? {
                        self.peers.add_direct(addresses);
                    }
                }
                Some(done) = self.sources.announces.join_next(), if !self.sources.announces.is_empty() => {
                    done.map_err(io::Error::other)?;
                }
                update = self.updates.recv(), if !self.updates.is_closed() || !self.updates.is_empty() => {
                    let Some(update) = update else { continue };
                    guard.check()?;
                    if self.request.is_some() {
                        stats.trackers_done += 1;
                        if let Ok(addresses) = update {
                            stats.trackers_ok += 1;
                            self.peers.add(addresses);
                        }
                    } else {
                        self.peers.add(update?);
                    }
                }
                _ = tokio::time::sleep(next_report.min(self.deadline).saturating_duration_since(Instant::now())) => {}
            }
            stats.peers_found = self.peers.seen.len();
        }
    }
}

#[test]
fn handoff_preserves_the_working_port_of_a_public_peer() {
    let a = SocketAddr::from(([8, 8, 8, 8], 4001));
    let b = SocketAddr::from(([8, 8, 8, 8], 4002));
    let c = SocketAddr::from(([1, 1, 1, 1], 4003));
    let mut peers = Candidates::default();
    peers.add(vec![a, b, c]);
    assert_eq!(peers.handoff(Scope::Public, b), [b, c]);
    assert_eq!(peers.handoff(Scope::Loopback, a), [a, b, c]);
}

#[test]
fn direct_dns_answers_keep_provenance_after_tracker_deduplication() {
    let tracker_only = SocketAddr::from(([1, 1, 1, 1], 5000));
    let shared = SocketAddr::from(([8, 8, 8, 8], 6000));
    let mut peers = Candidates::default();
    peers.add(vec![tracker_only, shared]);
    peers.add_direct(vec![shared, shared]);
    assert_eq!(peers.into_hints(tracker_only), [shared]);

    let mut peers = Candidates::default();
    let addresses: Vec<_> = (1..=48)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .collect();
    for answer in addresses.chunks(16) {
        peers.add_direct(answer.to_vec());
    }
    let hints = peers.into_hints(addresses[47]);
    assert_eq!(hints.len(), MAX_PEERS);
    assert_eq!(hints[0], addresses[47]);
}
