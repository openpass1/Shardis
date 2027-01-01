//! Volatile transfer data. Only the scheduler commits verified progress.
#[cfg(test)]
mod budget_tests;
#[cfg(test)]
mod changes;
#[cfg(test)]
mod fair_tests;
#[cfg(test)]
mod lock_probe;
#[cfg(test)]
mod upload_tests;
mod uploads;

use anyhow::{Result, bail};
use shardis_engine::{
    network::{self, Monitor, Scope},
    wire::{MAX_V1_PIECE_SIZE, MemoryBudget, PrivateConnector, Progress},
};
use std::{
    collections::{HashMap, HashSet},
    io,
    net::SocketAddr,
    num::NonZeroU32,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use super::{Peer, Phase, Snapshot, seed};
use crate::{
    engine::{Failure, Sources},
    swarm::Totals,
};
use shardis_engine::pieces::{BLOCK_SIZE, Block};
use uploads::{Queue, ReadBudget, Slots};

const BLOCK_WORDS: usize = MAX_V1_PIECE_SIZE.div_ceil(BLOCK_SIZE * u64::BITS) as usize;

// Work still owed for the last block. One nanosecond at R bytes/s
// pays R units. Carry the exact balance through any number of rate
// changes, rounding only the deadline used for sleeping.
struct Debt {
    since: Instant,
    units: u128,
}

const UNITS_PER_BYTE: u128 = 1_000_000_000;

/// All jobs draw from the same clock. Idle time cannot buy a burst.
#[derive(Default)]
struct Budget {
    rate: Option<NonZeroU32>,
    debt: Option<Debt>,
    #[cfg(test)]
    trace: Option<Vec<(Instant, u32)>>,
}

impl Budget {
    fn set(&mut self, rate: Option<NonZeroU32>, now: Instant) {
        if self.rate == rate {
            return;
        }
        self.debt = match (self.debt.take(), self.rate, rate) {
            (Some(debt), Some(old), Some(_)) => {
                let elapsed = now.saturating_duration_since(debt.since);
                let paid = elapsed.as_nanos() * u128::from(old.get());
                let units = debt.units.saturating_sub(paid);
                (units > 0).then_some(Debt { since: now, units })
            }
            // Turning the limit off explicitly discards the waiting time.
            _ => None,
        };
        self.rate = rate;
    }

    fn deadline(&self) -> Option<Instant> {
        let debt = self.debt.as_ref()?;
        // At most u32::MAX bytes at 1 byte/s fit in u64 nanoseconds.
        let nanos = debt.units.div_ceil(u128::from(self.rate?.get()));
        Some(debt.since + Duration::from_nanos(nanos as u64))
    }

    fn wait(&self) -> Duration {
        self.deadline().map_or(Duration::ZERO, |t| {
            t.saturating_duration_since(Instant::now())
        })
    }

    // The caller checks wait() under the same lock before charging a block.
    fn charge(&mut self, size: u32) {
        if self.rate.is_some() {
            let now = Instant::now();
            #[cfg(test)]
            if let Some(trace) = &mut self.trace {
                trace.push((now, size));
            }
            self.debt = Some(Debt {
                since: now,
                units: u128::from(size) * UNITS_PER_BYTE,
            });
        }
    }
}

struct DhtPermission(Mutex<Arc<AtomicBool>>);

impl Default for DhtPermission {
    fn default() -> Self {
        Self(Mutex::new(Arc::new(AtomicBool::new(true))))
    }
}

#[derive(Default)]
pub(super) struct Limits {
    pub(super) ready: Arc<tokio::sync::Notify>,
    dht: DhtPermission,
    pub(super) map_ports: AtomicBool,
    #[cfg(test)]
    pub(super) test_node: OnceLock<SocketAddr>,
    memory: MemoryBudget,
    down: Mutex<Budget>,
    down_limited: AtomicBool,
    #[cfg(test)]
    probe: lock_probe::Probe,
    turns: network::RequestQueue,
    up: Mutex<Queue<Budget>>,
    reads: Mutex<Queue<ReadBudget>>,
    workers: Slots<40>,
    handlers: Slots<41>,
    rotation: network::UploadSlots,
    handshakes: Slots<16>,
    seed_sockets: Slots<40>,
    standby: Slots<1>,
    next_dial: Mutex<Option<Instant>>,
}
impl Limits {
    pub(super) fn set_dht(&self, enabled: bool) {
        let mut current = self.dht.0.lock().unwrap();
        if !enabled {
            current.store(false, Ordering::Release);
        } else if !current.load(Ordering::Acquire) {
            // Never revive an in-flight query, including a traversal that
            // already has a token but hasn't sent announce_peer yet.
            *current = Arc::new(AtomicBool::new(true));
        }
    }

    pub(super) fn dht_permission(&self) -> Arc<AtomicBool> {
        self.dht.0.lock().unwrap().clone()
    }

    pub fn set(&self, down: Option<NonZeroU32>, up: Option<NonZeroU32>) {
        {
            let mut budget = self.down.lock().unwrap();
            budget.set(down, Instant::now());
            // Publish under the same lock so concurrent updates cannot
            // replace a newer decision with an older one.
            self.down_limited.store(down.is_some(), Ordering::Release);
        }
        self.up.lock().unwrap().set_rate(up, Instant::now());
    }

    fn download_limited(&self) -> bool {
        #[cfg(test)]
        if self.probe.force_slow_path() {
            return true;
        }
        self.down_limited.load(Ordering::Acquire)
    }

    fn down_budget(&self) -> std::sync::MutexGuard<'_, Budget> {
        #[cfg(test)]
        {
            self.probe.acquire(&self.down)
        }
        #[cfg(not(test))]
        {
            self.down.lock().unwrap()
        }
    }
}

#[cfg(test)]
impl Limits {
    pub(super) fn record_reservations(&self) {
        self.down.lock().unwrap().trace = Some(Vec::new());
        self.up.lock().unwrap().budget.trace = Some(Vec::new());
    }

    pub(super) fn last_upload_reservation(&self) -> Option<(Instant, usize)> {
        let up = self.up.lock().unwrap();
        let trace = up.budget.trace.as_ref()?;
        Some((trace.last()?.0, trace.len()))
    }

    pub(super) fn take_reservations(&self) -> [Vec<(Instant, u32)>; 2] {
        let down = self.down.lock().unwrap().trace.take().unwrap();
        let up = self.up.lock().unwrap().budget.trace.take().unwrap();
        [down, up]
    }
}

struct Latest {
    incoming_handshakes: u64,
    seed_uploaded_bytes: u64,
    stats: Snapshot,
    have: Vec<bool>,
    hash_failures: u32,
    unrecovered: HashSet<u32>,
    outgoing: Vec<network::Peer>,
    reverse_uploads: HashMap<SocketAddr, u64>,
    useful: Vec<SocketAddr>,
    uploads: HashMap<SocketAddr, u64>,
    error: Option<Failure>,
    since: Instant,
    last_down: u64,
    last_up: u64,
}

impl Latest {
    fn connected(&self) -> Vec<Peer> {
        // An accepted socket may also be a download source. Preserve its
        // group row (including received bytes) and count the endpoint once.
        self.outgoing
            .iter()
            .filter(|s| s.connected)
            .map(|p| Peer {
                address: p.address.to_string(),
                client: String::new(),
                downloaded: p.received,
                uploaded: self.reverse_uploads.get(&p.address).copied().unwrap_or(0)
                    + self.uploads.get(&p.address).copied().unwrap_or(0),
            })
            .chain(
                self.uploads
                    .iter()
                    .filter(|(addr, _)| {
                        !self
                            .outgoing
                            .iter()
                            .any(|p| p.connected && p.address == **addr)
                    })
                    .map(|(addr, &uploaded)| Peer {
                        address: addr.to_string(),
                        client: String::new(),
                        downloaded: 0,
                        uploaded,
                    }),
            )
            .collect()
    }
}

pub(super) enum Discovery {
    Tracker,
    Dht,
}

pub(super) type Quarantine = HashMap<SocketAddr, Instant>;

// Keep address rotation, quarantine and discovery reports under one lock.
// The pool never takes the snapshot lock and never waits on the network.
#[derive(Default)]
struct Pool {
    // Keep arrival order for eviction, independent of the next poll.
    addresses: Vec<SocketAddr>,
    cursor: usize,
    // First new entry not yet offered since retry_delay began.
    fresh_from: usize,
    quarantine: Quarantine,
    sources: Sources,
    retry_at: Option<Instant>,
}

impl Pool {
    fn remember(&mut self, scope: Scope, addrs: &[SocketAddr], refresh: bool) {
        for &addr in addrs {
            if !scope.allows(addr) {
                continue;
            }
            if let Some(index) = self
                .addresses
                .iter()
                .position(|old| scope.same_peer(*old, addr))
            {
                if !refresh || self.addresses[index] == addr {
                    continue;
                }
                // During retry, only a new endpoint may interrupt backoff.
                // A stale handshake must never replace a newer discovery.
                if self.retry_at.is_none() || index >= self.fresh_from {
                    self.addresses[index] = addr;
                    continue;
                }
                self.addresses.remove(index);
                if index < self.cursor {
                    self.cursor -= 1;
                }
                self.fresh_from -= 1;
            }
            if self.addresses.len() == 256 {
                self.addresses.remove(0);
                self.cursor = self.cursor.saturating_sub(1);
                self.fresh_from = self.fresh_from.saturating_sub(1);
            }
            self.addresses.push(addr);
        }
    }

    fn blocked(&self, addr: SocketAddr, now: Instant) -> bool {
        if self.quarantine.is_empty() {
            return false;
        }
        let current = |a| self.quarantine.get(&a).is_some_and(|until| *until > now);
        current(addr) || current(SocketAddr::new(addr.ip(), 0))
    }

    fn snapshot(&self, now: Instant) -> Sources {
        let quarantined = self
            .addresses
            .iter()
            .filter(|&&addr| self.blocked(addr, now))
            .count() as u32;
        let retry_in = self.retry_at.map(|due| {
            let left = due.saturating_duration_since(now);
            left.as_secs() + u64::from(left.subsec_nanos() != 0)
        });
        Sources {
            quarantined,
            retry_in,
            ..self.sources
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Requests {
    target: u32,
    active: u32,
    peak: u32,
    sample: network::RequestActivity,
}

pub(super) struct State {
    pub stop: Arc<AtomicBool>,
    pub started: AtomicBool,
    pub seed_ready: AtomicBool,
    pub(super) verified_at: OnceLock<Instant>,
    pub(super) ready_at: OnceLock<Instant>,
    // At completion the scheduler must authorize seeding again, after
    // closing writers and applying the user's seed-after-completion option.
    awaiting_seed: AtomicBool,
    #[cfg(all(test, feature = "engine-lab"))]
    pub(super) seed_wait_observed: AtomicBool,
    pub downloaded: AtomicU64,
    recent_rate: AtomicU64,
    requests: Mutex<Requests>,
    pub uploaded: AtomicU64,
    seed_dials: AtomicU64,
    upload_grants: AtomicU64,
    upload_busy: AtomicU64,
    upload_interested: AtomicU64,
    early_requests: AtomicU64,
    seed_requests: AtomicU64,
    upload_cancels: AtomicU64,
    upload_refused: AtomicU64,
    web_attempts: AtomicU64,
    web_failures: AtomicU64,
    web_bytes: AtomicU64,
    pub left: AtomicU64,
    activity: Mutex<Activity>,
    scope: Scope,
    pub(super) private: bool,
    pub(super) original: bool,
    pub(super) rules: crate::engine::Rules,
    pub(super) web_seeds: Vec<String>,
    rare_swarm: AtomicBool,
    // Initialized before discovery. None if our UDP port was busy.
    pub(super) connector: OnceLock<Option<PrivateConnector>>,
    pool: Mutex<Pool>,
    // Count each block towards the idle deadline only once across corrupt
    // retries, including the last block of a maximum-size v1 piece.
    received: Mutex<HashMap<u32, [u64; BLOCK_WORDS]>>,
    limits: Arc<Limits>,
    workers: Slots<{ seed::MAX_UPLOADS }>,
    handlers: Slots<{ seed::MAX_HANDLERS }>,
    handshakes: Slots<{ seed::MAX_UPLOADS }>,
    upload_service: Arc<AtomicU64>,
    read_service: Arc<AtomicU64>,
    latest: Mutex<Latest>,
}

#[derive(Default)]
pub(super) struct Activity {
    pub new_block: bool,
    pub rate_wait: Duration,
}

impl State {
    pub(super) fn take_activity(&self) -> Activity {
        std::mem::take(&mut *self.activity.lock().unwrap())
    }

    #[cfg(test)]
    pub fn new(scope: Scope, limits: Arc<Limits>, length: u64) -> Self {
        Self::for_torrent(scope, limits, length, false)
    }

    pub(super) fn for_torrent(
        scope: Scope,
        limits: Arc<Limits>,
        length: u64,
        private: bool,
    ) -> Self {
        Self {
            private,
            original: false,
            rules: Default::default(),
            web_seeds: Vec::new(),
            rare_swarm: false.into(),
            connector: OnceLock::new(),
            stop: Arc::default(),
            started: false.into(),
            seed_ready: false.into(),
            verified_at: OnceLock::new(),
            ready_at: OnceLock::new(),
            awaiting_seed: false.into(),
            #[cfg(all(test, feature = "engine-lab"))]
            seed_wait_observed: false.into(),
            downloaded: 0.into(),
            recent_rate: 0.into(),
            requests: Mutex::default(),
            uploaded: 0.into(),
            seed_dials: 0.into(),
            upload_grants: 0.into(),
            upload_busy: 0.into(),
            upload_interested: 0.into(),
            early_requests: 0.into(),
            seed_requests: 0.into(),
            upload_cancels: 0.into(),
            upload_refused: 0.into(),
            web_attempts: 0.into(),
            web_failures: 0.into(),
            web_bytes: 0.into(),
            left: length.into(),
            activity: Mutex::default(),
            scope,
            pool: Mutex::default(),
            received: Mutex::default(),
            limits,
            workers: Slots::default(),
            handlers: Slots::default(),
            handshakes: Slots::default(),
            upload_service: Arc::default(),
            read_service: Arc::default(),
            latest: Mutex::new(Latest {
                incoming_handshakes: 0,
                seed_uploaded_bytes: 0,
                stats: Snapshot {
                    phase: Phase::Checking,
                    progress_bytes: 0,
                    finished: false,
                    file_progress: vec![],
                    download_bps: 0,
                    upload_bps: 0,
                    uploaded_bytes: 0,
                    seeds: 0,
                    peers: 0,
                    discovered: 0,
                    sources: None,
                    peer_rows: None,
                    totals: Totals::default(),
                },
                have: vec![],
                hash_failures: 0,
                unrecovered: HashSet::new(),
                outgoing: vec![],
                reverse_uploads: HashMap::new(),
                useful: Vec::new(),
                uploads: HashMap::new(),
                error: None,
                since: Instant::now(),
                last_down: 0,
                last_up: 0,
            }),
        }
    }
    #[cfg(test)]
    pub(super) fn test_nodes(&self) -> &[SocketAddr] {
        self.limits
            .test_node
            .get()
            .map(std::slice::from_ref)
            .unwrap_or_default()
    }
    pub(super) fn dht_permission(&self) -> Arc<AtomicBool> {
        self.limits.dht_permission()
    }
    pub(super) fn mapping_enabled(&self) -> bool {
        self.scope == Scope::Public && self.limits.map_ports.load(Ordering::Acquire)
    }

    pub(super) fn listening(
        &self,
        port: u16,
        utp: bool,
        utp_error: Option<&'static str>,
        mapping: Option<&'static str>,
    ) {
        let mut pool = self.pool.lock().unwrap();
        pool.sources.listen_port = port;
        pool.sources.utp_listening = utp;
        pool.sources.utp_error = utp_error;
        pool.sources.port_mapping = mapping;
    }

    pub fn stopped(&self) -> bool {
        self.stop.load(Ordering::Acquire)
    }
    pub fn fail(&self, message: String) {
        // Source validation can fail in an upload worker. Preserve that
        // cause when the cancelled download subsequently reports Interrupted.
        self.latest
            .lock()
            .unwrap()
            .error
            .get_or_insert(Failure::Transfer(message));
    }
    pub(super) fn invalidate_source(&self, message: String) {
        self.latest.lock().unwrap().error = Some(Failure::Invalidated(message));
    }
    pub(super) fn failure(&self) -> Option<Failure> {
        self.latest.lock().unwrap().error.clone()
    }

    // A failure suppresses normal snapshots. After join we can still read
    // the last verified count, including a final piece waiting for the UI
    // to authorize seeding. A partial initial scan is not authoritative.
    pub(super) fn last_verified(&self) -> Option<u64> {
        let last = self.latest.lock().unwrap();
        match last.stats.phase {
            Phase::Ready => Some(last.stats.progress_bytes),
            Phase::Live if !last.stats.finished => Some(last.stats.progress_bytes),
            _ => None,
        }
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        let mut last = self.latest.lock().unwrap();
        if let Some(e) = &last.error {
            bail!("{}", e.message());
        }
        let up = self.uploaded.load(Ordering::Relaxed);
        let elapsed = last.since.elapsed();
        if elapsed >= Duration::from_millis(500) {
            let down = self.downloaded.load(Ordering::Relaxed);
            last.stats.download_bps =
                ((down - last.last_down) as f64 / elapsed.as_secs_f64()) as u64;
            last.stats.upload_bps = ((up - last.last_up) as f64 / elapsed.as_secs_f64()) as u64;
            last.last_down = down;
            last.last_up = up;
            last.since = Instant::now();
        }
        last.stats.uploaded_bytes = up;
        last.stats.seeds = last
            .outgoing
            .iter()
            .filter(|p| p.connected && p.seed)
            .count() as u32;
        let rows = last.connected();
        last.stats.peers = rows.len() as u32 - last.stats.seeds;
        let mut stats = last.stats.clone();
        stats.peer_rows = Some(rows);
        let pool = self.pool.lock().unwrap();
        stats.discovered = pool.addresses.len() as u32;
        let requests = *self.requests.lock().unwrap();
        let seed_ready = self.seed_ready.load(Ordering::Acquire);
        // Use the same sample for the subset and the total, even as a
        // network worker processes more requests during this snapshot.
        let seed_requests = if seed_ready {
            self.seed_requests.load(Ordering::Relaxed)
        } else {
            0
        };
        let rare = self.rules.rare;
        stats.sources = Some(Sources {
            private: self.private,
            video: self.rules.video,
            high_priority_files: self.rules.high.len(),
            super_seed: self.super_seed(),
            remember_peers: self.rules.remember && !self.private,
            rare,
            rare_priority: rare && seed_ready && self.rare_swarm.load(Ordering::Relaxed),
            web_seeds: self.web_seeds.len(),
            web_attempts: self.web_attempts.load(Ordering::Relaxed),
            web_failures: self.web_failures.load(Ordering::Relaxed),
            web_bytes: self.web_bytes.load(Ordering::Relaxed),
            group_slots: last.outgoing.len() as u32,
            incoming: last.uploads.len() as u32,
            incoming_handshakes: last.incoming_handshakes,
            seed_ready,
            upload_grants: self.upload_grants.load(Ordering::Relaxed),
            upload_busy: self.upload_busy.load(Ordering::Relaxed),
            upload_interested: self.upload_interested.load(Ordering::Relaxed),
            upload_requests: self.early_requests.load(Ordering::Relaxed) + seed_requests,
            seed_requests,
            upload_cancels: self.upload_cancels.load(Ordering::Relaxed),
            upload_refused: self.upload_refused.load(Ordering::Relaxed),
            upload_slots_used: self.workers.used(),
            session_uploads_full: self.limits.workers.is_full(),
            seed_uploaded_bytes: last.seed_uploaded_bytes,
            seed_dials: self.seed_dials.load(Ordering::Relaxed),
            seed_outgoing: if seed_ready {
                last.outgoing.iter().filter(|p| p.connected).count() as u32
            } else {
                0
            },
            accepted_bytes: self.downloaded.load(Ordering::Relaxed),
            request_window: requests.target,
            requests_in_flight: requests.active,
            peak_requests: requests.peak,
            request_activity: requests.sample,
            hash_failures: last.hash_failures,
            unrecovered_pieces: last.unrecovered.len() as u32,
            connecting: last
                .outgoing
                .iter()
                .filter(|p| p.connecting && !last.uploads.contains_key(&p.address))
                .count() as u32,
            ..pool.snapshot(Instant::now())
        });
        Ok(stats)
    }
    pub fn pieces(&self) -> Vec<bool> {
        self.latest.lock().unwrap().have.clone()
    }
    pub(super) fn needs_sources(&self, bytes: u64, elapsed: Duration) -> bool {
        let rate = bytes / elapsed.as_secs().max(1);
        let previous = self.recent_rate.swap(rate, Ordering::Relaxed);
        rate == 0 || (!self.limits.download_limited() && rate < (previous / 2).max(64 * 1024))
    }
    pub fn connected(&self) -> Vec<Peer> {
        self.latest.lock().unwrap().connected()
    }
    pub(super) fn useful(&self) -> Vec<SocketAddr> {
        let mut useful = std::mem::take(&mut self.latest.lock().unwrap().useful);
        useful.retain(|a| self.allows_candidate(*a));
        useful
    }

    fn note_useful(&self, last: &mut Latest, address: SocketAddr) {
        if self.private || !self.rules.remember || self.scope != Scope::Public {
            return;
        }
        last.useful.retain(|a| a.ip() != address.ip());
        if last.useful.len() == 32 {
            last.useful.remove(0);
        }
        last.useful.push(address);
    }

    pub fn totals(&self, totals: Totals) {
        self.rare_swarm.store(matches!((totals.seeds, totals.peers), (Some(n), Some(m)) if m > 0 && (n <= 2 || n.saturating_mul(4) < m)), Ordering::Relaxed);
        self.latest.lock().unwrap().stats.totals = totals;
    }
    pub fn phase(&self, phase: Phase, finished: bool) {
        let mut last = self.latest.lock().unwrap();
        last.stats.finished = finished;
        last.stats.phase = phase;
        drop(last);
        if phase == Phase::Ready {
            // The transfer thread is about to wait for queue permission.
            // Keep a permit even if the desktop is still handling a command.
            self.limits.ready.notify_one();
        }
    }
    pub(super) fn offer_seeding(&self) {
        let mut last = self.latest.lock().unwrap();
        // The scheduler may already have resumed us while a complementary
        // peer was finishing a request on the original connection.
        if !last.stats.finished && !self.stopped() {
            last.stats.finished = true;
            last.stats.phase = Phase::Ready;
            self.ready_at.get_or_init(Instant::now);
            drop(last);
            self.limits.ready.notify_one();
        }
    }

    pub fn await_seed_permission(&self) {
        // Serialize the transition with the last budget reservation. Blocks
        // reserved before this boundary may already be in flight.
        let uploads = self.limits.up.lock().unwrap();
        self.awaiting_seed.store(true, Ordering::Release);
        uploads.wake_front();
    }
    pub fn resume(&self) {
        let mut last = self.latest.lock().unwrap();
        last.stats.phase = Phase::Live;
        self.awaiting_seed.store(false, Ordering::Release);
        self.started.store(true, Ordering::Release);
    }
    pub fn progress(&self, p: &Progress) {
        let mut last = self.latest.lock().unwrap();
        last.stats.progress_bytes = p.verified_bytes;
        if let Some((index, files)) = &p.change {
            // The scan publishes a complete baseline before any network I/O.
            // Keep all three views consistent even if the peer disappears
            // before another piece arrives.
            last.have[*index as usize] = true;
            last.unrecovered.remove(index);
            last.stats.file_progress[files.clone()]
                .copy_from_slice(&p.file_progress[files.clone()]);
            self.received.lock().unwrap().remove(index);
        } else {
            last.stats.file_progress.clone_from(&p.file_progress);
            last.have.clone_from(&p.have);
        }
        if !p.checking && p.verified_bytes == p.selected_bytes {
            self.verified_at.get_or_init(Instant::now);
        }
    }
    pub(super) fn quarantine(&self) -> Quarantine {
        let mut pool = self.pool.lock().unwrap();
        let now = Instant::now();
        pool.quarantine.retain(|_, until| *until > now);
        pool.quarantine.clone()
    }
    pub(super) fn restore_quarantine(&self, blocked: &Quarantine) {
        let mut pool = self.pool.lock().unwrap();
        let now = Instant::now();
        pool.quarantine.extend(
            blocked
                .iter()
                .filter(|(_, until)| **until > now)
                .map(|(&a, &until)| (a, until)),
        );
    }
    pub fn extend(&self, addrs: &[SocketAddr]) {
        // Initial peers, including hints from a magnet, never constitute
        // a tracker authorization. A new private run always starts empty.
        if !self.private {
            self.pool.lock().unwrap().remember(self.scope, addrs, true);
        }
    }

    pub fn discovery(&self, source: Discovery, peers: Option<&[SocketAddr]>) {
        if self.private && !matches!(source, Discovery::Tracker) {
            return;
        }
        let mut pool = self.pool.lock().unwrap();
        let sources = &mut pool.sources;
        let (count, failed) = match source {
            Discovery::Tracker => (&mut sources.tracker, &mut sources.tracker_failed),
            Discovery::Dht => (&mut sources.dht, &mut sources.dht_failed),
        };
        *failed = peers.is_none();
        if let Some(peers) = peers {
            *count = Some(u32::try_from(peers.len()).unwrap_or(u32::MAX));
            pool.remember(self.scope, peers, true);
        }
    }
    pub(super) fn dht_announce_failed(&self, failed: bool) {
        let mut pool = self.pool.lock().unwrap();
        let sources = &mut pool.sources;
        sources.dht_announce_attempts = sources.dht_announce_attempts.saturating_add(1);
        sources.dht_announce_failed = failed;
    }

    pub fn wait_candidates(&self, incoming: impl Fn() -> bool) {
        while self.web_seeds.is_empty() && !self.stopped() && !incoming() {
            let mut pool = self.pool.lock().unwrap();
            pool.quarantine.retain(|_, until| *until > Instant::now());
            if pool
                .addresses
                .iter()
                .any(|&a| !pool.blocked(a, Instant::now()))
            {
                break;
            }
            drop(pool);
            thread::sleep(Duration::from_millis(75));
        }
    }
    pub fn connect(&self, addr: SocketAddr) {
        let mut last = self.latest.lock().unwrap();
        last.incoming_handshakes = last.incoming_handshakes.saturating_add(1);
        last.uploads.insert(addr, 0);
    }
    pub fn disconnect(&self, addr: SocketAddr) {
        self.latest.lock().unwrap().uploads.remove(&addr);
    }
    pub(super) fn try_handler(&self) -> Option<Box<dyn Send>> {
        Some(Box::new((
            self.handlers.acquire()?,
            self.limits.handlers.acquire()?,
        )))
    }

    pub(super) fn try_handshake(&self) -> Option<Box<dyn Send>> {
        if self.stopped() {
            return None;
        }
        // A single torrent cannot occupy the entire session by mixing
        // slow TCP hellos with asynchronous µTP reads.
        Some(Box::new((
            self.handshakes.acquire()?,
            self.limits.handshakes.acquire()?,
        )))
    }

    #[cfg(test)]
    pub fn reserve(&self, bytes: u32) -> io::Result<()> {
        self.reserve_upload(bytes, &|| false)
    }
    fn account_upload(&self, latest: &mut Latest, bytes: u32) {
        self.uploaded.fetch_add(bytes.into(), Ordering::Relaxed);
        if latest.stats.finished && latest.stats.phase == Phase::Live {
            latest.seed_uploaded_bytes += u64::from(bytes);
        }
    }

    pub fn sent(&self, addr: SocketAddr, bytes: u32) {
        let mut latest = self.latest.lock().unwrap();
        self.account_upload(&mut latest, bytes);
        if let Some(sent) = latest.uploads.get_mut(&addr) {
            *sent += u64::from(bytes);
        }
    }
}

impl Monitor for State {
    fn super_seed(&self) -> bool {
        self.rules.super_seed && !self.private
    }

    fn web_seeds(&self) -> Vec<String> {
        self.web_seeds.clone()
    }

    fn web_seed_event(&self, event: network::WebSeedEvent) {
        use network::WebSeedEvent;
        let (counter, value) = match event {
            WebSeedEvent::Attempt => (&self.web_attempts, 1),
            WebSeedEvent::Failed => (&self.web_failures, 1),
            WebSeedEvent::Block(bytes) => (&self.web_bytes, u64::from(bytes)),
        };
        counter.fetch_add(value, Ordering::Relaxed);
    }

    fn download_priorities(&self) -> (Vec<u32>, bool) {
        (self.rules.high.clone(), self.rules.video)
    }

    fn private_connector(&self) -> Option<PrivateConnector> {
        self.connector
            .get()
            .cloned()
            .flatten()
            .filter(|socket| !socket.is_closed())
    }
    fn allows_private_session(&self) -> bool {
        self.private
    }
    fn allows_private_peer(&self, addr: SocketAddr) -> bool {
        self.private
            && self.started.load(Ordering::Acquire)
            && !self.stopped()
            && self.allows_candidate(addr)
    }

    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.limits.memory)
    }

    fn duplex(&self) -> bool {
        true
    }

    fn allow_connection_cache(&self) -> bool {
        // Originals may use only the shared, continuously protected path.
        // A failed identity check must never fall back to a private copy.
        !self.original
    }

    fn ready_to_seed(&self) {
        self.offer_seeding();
    }

    fn try_seed_socket(&self, address: SocketAddr, dial: bool) -> Option<Box<dyn Send>> {
        if self.stopped()
            || !self.scope.allows(address)
            || !self.allows_candidate(address)
            || (self.private && !self.allows_private_peer(address))
        {
            return None;
        }
        let slot = self.limits.seed_sockets.acquire().or_else(|| {
            if dial && self.uploads_full() {
                self.limits.standby.acquire()
            } else {
                None
            }
        })?;
        if dial {
            if !self.seed_ready.load(Ordering::Acquire)
                || self
                    .latest
                    .lock()
                    .unwrap()
                    .uploads
                    .keys()
                    .any(|&a| self.scope.same_peer(a, address))
            {
                return None;
            }
            // One clock across the entire client, no stored burst credits.
            let now = Instant::now();
            let mut next = self.limits.next_dial.lock().unwrap();
            if next.is_some_and(|at| now < at) {
                return None;
            }
            *next = Some(now + Duration::from_millis(250));
            self.seed_dials.fetch_add(1, Ordering::Relaxed);
        }
        Some(Box::new(slot))
    }

    fn seed_uploaded(&self, address: SocketAddr) -> u64 {
        self.latest
            .lock()
            .unwrap()
            .reverse_uploads
            .get(&address)
            .copied()
            .unwrap_or(0)
    }

    fn upload_slots(&self) -> Option<&network::UploadSlots> {
        Some(&self.limits.rotation)
    }

    fn try_upload(&self) -> Option<Box<dyn Send>> {
        if self.stopped() {
            return None;
        }
        let slots = self
            .workers
            .acquire()
            .and_then(|local| self.limits.workers.acquire().map(|global| (local, global)));
        let Some(slots) = slots else {
            self.upload_busy.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        self.upload_grants.fetch_add(1, Ordering::Relaxed);
        Some(Box::new(slots))
    }

    fn uploads_full(&self) -> bool {
        self.workers.is_full() || self.limits.workers.is_full()
    }

    fn incoming_full(&self) -> bool {
        self.uploads_full() || self.limits.handlers.is_full() || self.handlers.is_full()
    }

    fn before_upload_read(&self, bytes: u32, check: &dyn Fn() -> io::Result<()>) -> io::Result<()> {
        self.reserve_read(bytes, check)
    }

    fn reserve_upload(&self, bytes: u32, cancelled: &dyn Fn() -> bool) -> io::Result<()> {
        self.reserve_send(bytes, cancelled)
    }

    fn upload_activity(&self, activity: network::UploadActivity) {
        use network::UploadActivity;
        let counter = match activity {
            UploadActivity::Interested => &self.upload_interested,
            UploadActivity::Request if self.seed_ready.load(Ordering::Acquire) => {
                &self.seed_requests
            }
            UploadActivity::Request => &self.early_requests,
            UploadActivity::Cancel => &self.upload_cancels,
            UploadActivity::Refused => &self.upload_refused,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn uploaded(&self, address: SocketAddr, bytes: u32) {
        let mut last = self.latest.lock().unwrap();
        self.account_upload(&mut last, bytes);
        // Only outbound sockets use Monitor::uploaded. Inbound writes
        // are credited by the listener, without recording the remote port.
        if bytes != 0 && !last.reverse_uploads.contains_key(&address) {
            self.note_useful(&mut last, address);
        }
        *last.reverse_uploads.entry(address).or_default() += u64::from(bytes);
    }

    fn upload_source_failed(&self, error: io::Error) {
        seed::source_failed(self, error);
    }

    fn group_started(&self) {
        let mut pool = self.pool.lock().unwrap();
        pool.sources.groups = pool.sources.groups.saturating_add(1);
        pool.retry_at = None;
    }
    fn pex_added(&self, count: usize) {
        if self.private {
            return;
        }
        let mut pool = self.pool.lock().unwrap();
        pool.sources.pex = pool
            .sources
            .pex
            .saturating_add(u32::try_from(count).unwrap_or(u32::MAX));
    }
    fn candidates(&self) -> Vec<SocketAddr> {
        self.additional_candidates(&[], 8)
    }
    fn additional_candidates(&self, attempted: &[SocketAddr], limit: usize) -> Vec<SocketAddr> {
        if limit == 0 {
            return Vec::new();
        }
        let mut pool = self.pool.lock().unwrap();
        pool.quarantine.retain(|_, until| *until > Instant::now());
        let mut result = Vec::new();
        // Leave the cursor at len until the next poll. Newly appended
        // addresses then get a turn before wrapping to old ones.
        for _ in 0..pool.addresses.len() {
            if pool.cursor == pool.addresses.len() {
                pool.cursor = 0;
            }
            let addr = pool.addresses[pool.cursor];
            pool.cursor += 1;
            if pool.blocked(addr, Instant::now())
                || attempted.iter().any(|old| self.scope.same_peer(*old, addr))
            {
                continue;
            }
            result.push(addr);
            if result.len() == limit.min(8) {
                break;
            }
        }
        result
    }
    fn replacement_candidates(&self, attempted: &[SocketAddr], limit: usize) -> Vec<SocketAddr> {
        self.additional_candidates(attempted, limit)
    }
    fn fresh_candidates(&self) -> Vec<SocketAddr> {
        let mut pool = self.pool.lock().unwrap();
        let mut result = Vec::new();
        if pool.retry_at.is_some() {
            let now = Instant::now();
            while pool.fresh_from < pool.addresses.len() && result.len() < 8 {
                let addr = pool.addresses[pool.fresh_from];
                pool.fresh_from += 1;
                if !pool.blocked(addr, now) {
                    result.push(addr);
                }
            }
        }
        result
    }
    fn allows_candidate(&self, addr: SocketAddr) -> bool {
        let pool = self.pool.lock().unwrap();
        // A shared public IP does not authorize another source port.
        (!self.private || pool.addresses.contains(&addr)) && !pool.blocked(addr, Instant::now())
    }
    fn hash_failed(&self, index: u32) {
        let mut last = self.latest.lock().unwrap();
        last.hash_failures = last.hash_failures.saturating_add(1);
        last.unrecovered.insert(index);
    }
    fn corrupt(&self, mut source: SocketAddr) {
        // Public discovery identifies a peer by IP. Keep the same scope
        // for its quarantine even when a tracker advertises a new port.
        if self.scope == Scope::Public && !self.private {
            source.set_port(0);
        }
        let mut pool = self.pool.lock().unwrap();
        let bad = &mut pool.quarantine;
        if bad.len() >= 256
            && !bad.contains_key(&source)
            && let Some(old) = bad.iter().min_by_key(|(_, time)| **time).map(|(&a, _)| a)
        {
            bad.remove(&old);
        }
        bad.insert(source, Instant::now() + Duration::from_secs(300));
    }
    fn retry_delay(&self, failures: u32) -> Option<Duration> {
        let delay = Duration::from_secs((1u64 << failures.saturating_sub(1).min(6)).min(60));
        let mut pool = self.pool.lock().unwrap();
        pool.fresh_from = pool.addresses.len();
        pool.retry_at = Some(Instant::now() + delay);
        Some(delay)
    }
    fn useful_peer(&self, address: SocketAddr) {
        if self.rules.remember && !self.private {
            self.note_useful(&mut self.latest.lock().unwrap(), address);
        }
    }

    fn peer_connected(&self, address: SocketAddr) {
        if self.private {
            return;
        }
        self.pool
            .lock()
            .unwrap()
            .remember(self.scope, &[address], false);
    }
    fn peers(&self, peers: &[network::Peer]) {
        let mut last = self.latest.lock().unwrap();
        // The socket may send its first block just before the coordinator
        // publishes the handshake. Keep that credit until the slot closes.
        last.reverse_uploads.retain(|address, _| {
            peers
                .iter()
                .any(|p| p.address == *address && (p.connecting || p.connected))
        });
        last.outgoing = peers.to_vec();
    }
    fn can_request(&self) -> bool {
        !self.limits.download_limited() || self.limits.down_budget().wait().is_zero()
    }
    fn request_schedule(&self) -> Option<(&network::RequestQueue, Instant)> {
        if !self.limits.download_limited() {
            return None;
        }
        let budget = self.limits.down_budget();
        budget.rate?;
        Some((
            &self.limits.turns,
            budget.deadline().unwrap_or_else(Instant::now),
        ))
    }
    fn try_reserve_request(&self, bytes: u32) -> bool {
        // The earlier scheduling hint is never a grant. Recheck on every
        // block, even when the last observation was unlimited.
        if !self.limits.download_limited() {
            return !self.stopped();
        }
        // A different torrent can consume the slot while this coordinator
        // picks its block. Check and charge under the shared session lock.
        let mut budget = self.limits.down_budget();
        if self.stopped() || !budget.wait().is_zero() {
            return false;
        }
        budget.charge(bytes);
        true
    }
    fn request_window(&self, limit: usize, active: usize) {
        let mut requests = self.requests.lock().unwrap();
        requests.target = limit as u32;
        requests.active = active as u32;
        requests.peak = requests.peak.max(requests.active);
    }
    fn request_activity(&self, sample: network::RequestActivity) {
        self.requests.lock().unwrap().sample = sample;
    }
    fn request_waited(&self, elapsed: Duration) {
        let mut activity = self.activity.lock().unwrap();
        activity.rate_wait = activity.rate_wait.saturating_add(elapsed);
    }
    fn downloaded(&self, block: Block) {
        self.downloaded
            .fetch_add(block.len.into(), Ordering::Relaxed);
        let position = (block.begin / BLOCK_SIZE) as usize;
        let mut seen = self.received.lock().unwrap();
        let word = &mut seen.entry(block.index).or_default()[position / 64];
        let bit = 1u64 << (position % 64);
        if *word & bit == 0 {
            *word |= bit;
            self.activity.lock().unwrap().new_block = true;
        }
    }
}

#[test]
fn demand_before_and_after_seed_admission_is_counted_once() {
    use network::UploadActivity::{Cancel, Interested, Refused, Request};
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    for event in [Interested, Request, Cancel] {
        state.upload_activity(event);
    }
    let before = state.snapshot().unwrap().sources.unwrap();
    assert_eq!((before.upload_requests, before.seed_requests), (1, 0));
    state.seed_ready.store(true, Ordering::Release);
    for event in [Request, Refused, Request] {
        state.upload_activity(event);
    }
    let after = state.snapshot().unwrap().sources.unwrap();
    assert_eq!((after.upload_requests, after.seed_requests), (3, 2));
    assert_eq!(after.upload_cancels, 1);
    assert_eq!(after.upload_interested, 1);
    assert_eq!(after.upload_refused, 1);
}

#[test]
fn jobs_share_limits_and_changes_clear_only_the_changed_budget() {
    let limits = Arc::new(Limits::default());
    let a = State::new(Scope::Loopback, limits.clone(), 96);
    let b = State::new(Scope::Loopback, limits.clone(), 96);
    assert!(std::ptr::eq(
        a.memory_budget().unwrap(),
        b.memory_budget().unwrap()
    ));
    limits.set(NonZeroU32::new(1024), NonZeroU32::new(1024));
    assert!(a.can_request());
    assert!(a.try_reserve_request(16384));
    assert!(!b.can_request());
    limits.set(NonZeroU32::new(1024), None);
    assert!(!a.can_request());
    limits.set(None, None);
    assert!(b.can_request());
    let addr = SocketAddr::from(([127, 0, 0, 1], 8080));
    limits.set(None, NonZeroU32::new(1024));
    b.reserve(16384).unwrap();
    assert_eq!(b.snapshot().unwrap().uploaded_bytes, 0);
    b.connect(addr);
    b.sent(addr, 16384);
    assert_eq!(b.connected()[0].uploaded, 16384);
    assert_eq!(b.snapshot().unwrap().uploaded_bytes, 16384);
    assert!(!a.limits.up.lock().unwrap().budget.wait().is_zero());
    a.stop.store(true, Ordering::Release);
    assert!(!a.try_reserve_request(32));
    assert_eq!(
        a.reserve(32).unwrap_err().kind(),
        io::ErrorKind::Interrupted
    );
}

#[test]
fn fresh_discovery_replaces_exhausted_candidates_with_a_bounded_pool() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let list = (1..=270)
        .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
        .collect::<Vec<_>>();
    state.corrupt(list[0]);
    state.extend(&list);
    let stats = state.snapshot().unwrap();
    assert_eq!(stats.discovered, 256);
    assert_eq!(stats.sources.unwrap().quarantined, 0);
    let mut peers = Vec::new();
    for _ in 0..32 {
        peers.extend(state.candidates());
    }
    assert_eq!(peers, &list[14..]);
}

#[test]
fn candidate_rotation_preserves_the_next_address_after_eviction() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let list = (1..=257)
        .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
        .collect::<Vec<_>>();
    state.extend(&list[..256]);
    assert_eq!(state.candidates(), list[..8]);
    state.discovery(Discovery::Tracker, Some(&list[256..]));
    let round: Vec<_> = (0..32).flat_map(|_| state.candidates()).collect();
    assert_eq!(round[0], list[8]);
    assert_eq!(round, [&list[8..], &list[1..8]].concat());
    assert_eq!(state.snapshot().unwrap().discovered, 256);
}

#[test]
fn rejected_network_checks_track_distinct_unrecovered_pieces_across_groups() {
    let new_run = || State::new(Scope::Loopback, Arc::default(), 64);
    let state = new_run();
    let counters = |s: &State| {
        let sources = s.snapshot().unwrap().sources.unwrap();
        (
            sources.hash_failures,
            sources.unrecovered_pieces,
            sources.quarantined,
        )
    };
    let mut p = Progress {
        have: vec![false; 3],
        file_progress: vec![0],
        ..Default::default()
    };
    state.progress(&p);
    state.group_started();
    assert_eq!(counters(&state), (0, 0, 0));
    state.hash_failed(0);
    state.hash_failed(0);
    state.hash_failed(2);
    assert_eq!(counters(&state), (3, 2, 0));

    let addr = SocketAddr::from(([127, 0, 0, 1], 1));
    state.extend(&[addr]);
    state.corrupt(addr);
    state.retry_delay(1);
    state.group_started();
    assert_eq!(counters(&state), (3, 2, 1));
    for (index, outstanding) in [(1, 2), (0, 1), (2, 0)] {
        p.change = Some((index, 0..1));
        state.progress(&p);
        assert_eq!(counters(&state), (3, outstanding, 1));
    }
    state
        .pool
        .lock()
        .unwrap()
        .quarantine
        .insert(addr, Instant::now());
    assert_eq!(counters(&state), (3, 0, 0));
    assert_eq!(counters(&new_run()), (0, 0, 0));
}

#[test]
fn queue_retry_preserves_deadlines_without_restoring_stale_peers_or_checks() {
    let active = SocketAddr::from(([127, 0, 0, 1], 1));
    let stale = SocketAddr::from(([127, 0, 0, 1], 2));
    let now = Instant::now();
    let until = now + Duration::from_secs(120);
    let blocked = Quarantine::from([(active, until), (stale, now)]);
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    state.restore_quarantine(&blocked);
    assert_eq!(state.quarantine(), Quarantine::from([(active, until)]));
    assert_eq!(state.snapshot().unwrap().discovered, 0);
    assert_eq!(
        state.snapshot().unwrap().sources.unwrap(),
        Sources::default()
    );
    state.extend(&[active, stale]);
    assert_eq!(state.candidates(), [stale]);
    assert_eq!(state.snapshot().unwrap().sources.unwrap().quarantined, 1);
}

#[test]
fn refreshing_full_quarantine_does_not_release_an_unrelated_source() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let addr = |port| SocketAddr::from(([127, 0, 0, 1], port));
    for port in 1..=256 {
        state.corrupt(addr(port));
    }
    // Give the oldest entry a distinct expiry even on a coarse clock.
    state
        .pool
        .lock()
        .unwrap()
        .quarantine
        .insert(addr(1), Instant::now() + Duration::from_secs(60));
    state.corrupt(addr(256));
    assert!(!state.allows_candidate(addr(1)));
    assert_eq!(state.pool.lock().unwrap().quarantine.len(), 256);
    state.corrupt(addr(257));
    assert!(state.allows_candidate(addr(1)));
    assert!((2..=257).all(|port| !state.allows_candidate(addr(port))));
    assert_eq!(state.pool.lock().unwrap().quarantine.len(), 256);
}

#[test]
fn candidate_rotation_sees_a_new_tail_before_wrapping_even_with_quarantine() {
    let list = (1..=10)
        .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
        .collect::<Vec<_>>();
    for skip in [0, 1] {
        let state = State::new(Scope::Loopback, Arc::default(), 64);
        if skip == 1 {
            state.corrupt(list[0]);
        }
        state.extend(&list[..8 + skip]);
        assert_eq!(state.candidates(), list[skip..8 + skip]);
        state.discovery(Discovery::Dht, Some(&list[9..]));
        let next = state.candidates();
        assert_eq!(next[0], list[9]);
        assert_eq!(&next[1..], &list[skip..7 + skip]);
    }
}

#[test]
fn candidate_rotation_does_not_consume_unused_slots_after_peer_exchange() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let list = (1..=12)
        .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
        .collect::<Vec<_>>();
    state.extend(&list);
    assert!(state.additional_candidates(&[], 0).is_empty());
    assert_eq!(state.additional_candidates(&[], 2), list[..2]);
    assert_eq!(state.candidates(), list[2..10]);
}

#[test]
fn candidate_rotation_skips_a_whole_batch_of_attempted_peers() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let list = (1..=18)
        .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
        .collect::<Vec<_>>();
    state.extend(&list[..17]);
    assert_eq!(state.candidates(), list[..8]);
    assert_eq!(state.additional_candidates(&list[..8], 8), list[8..16]);
    assert_eq!(state.additional_candidates(&list[..16], 8), list[16..17]);
    state.discovery(Discovery::Tracker, Some(&list[17..]));
    assert_eq!(state.additional_candidates(&list[..17], 8), list[17..]);
    assert!(state.additional_candidates(&list, 8).is_empty());
}

#[test]
fn source_reports_preserve_the_last_success_and_deduplicate_the_pool() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let first = SocketAddr::from(([127, 0, 0, 1], 8080));
    let second = SocketAddr::from(([127, 0, 0, 1], 8081));
    let sources = || state.snapshot().unwrap().sources.unwrap();
    assert_eq!(sources(), Sources::default());
    state.discovery(Discovery::Dht, None);
    assert_eq!(sources().dht, None);
    assert!(sources().dht_failed);
    state.discovery(Discovery::Tracker, Some(&[first, second]));
    state.discovery(Discovery::Dht, Some(&[first]));
    state.discovery(Discovery::Tracker, None);
    assert_eq!(state.snapshot().unwrap().discovered, 2);
    assert_eq!(
        sources(),
        Sources {
            tracker: Some(2),
            tracker_failed: true,
            dht: Some(1),
            ..Default::default()
        }
    );
    state.discovery(Discovery::Dht, None);
    state.discovery(Discovery::Tracker, Some(&[]));
    assert_eq!(
        sources(),
        Sources {
            tracker: Some(0),
            dht: Some(1),
            dht_failed: true,
            ..Default::default()
        }
    );
    state.discovery(Discovery::Dht, Some(&[first]));
    state.dht_announce_failed(true);
    assert!(!sources().dht_failed);
    assert!(sources().dht_announce_failed);
    assert_eq!(sources().dht, Some(1));
    state.dht_announce_failed(false);
    assert_eq!(sources().dht_announce_attempts, 2);
    assert!(!sources().dht_announce_failed);
    state.pex_added(2);
    state.pex_added(3);
    assert_eq!(sources().pex, 5);
    state.pex_added(usize::MAX);
    assert_eq!(sources().pex, u32::MAX);
}

#[test]
fn web_counters_and_run_modes_survive_group_rotation() {
    use network::WebSeedEvent;
    let mut state = State::new(Scope::Loopback, Arc::default(), 64);
    state.web_seeds.push("https://example.test/SECRET".into());
    state.rules.high.push(42);
    state.rules.rare = true;
    state.totals(Totals {
        seeds: Some(1),
        peers: Some(3),
    });
    state.web_seed_event(WebSeedEvent::Attempt);
    state.web_seed_event(WebSeedEvent::Block(32));
    state.web_seed_event(WebSeedEvent::Failed);
    state.group_started();
    let sources = state.snapshot().unwrap().sources.unwrap();
    assert_eq!(sources.web_seeds, 1);
    assert_eq!((sources.web_attempts, sources.web_failures), (1, 1));
    assert_eq!(sources.web_bytes, 32);
    assert_eq!(sources.accepted_bytes, 0);
    assert_eq!(sources.high_priority_files, 1);
    assert!(sources.rare && !sources.rare_priority);
    state.seed_ready.store(true, Ordering::Release);
    assert!(state.snapshot().unwrap().sources.unwrap().rare_priority);
}

#[test]
fn window_snapshot_preserves_run_peak_after_shrink_and_group_rotation() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let sample = || {
        let s = state.snapshot().unwrap().sources.unwrap();
        (s.request_window, s.requests_in_flight, s.peak_requests)
    };
    assert_eq!(sample(), (0, 0, 0));
    state.request_window(2048, 2000);
    assert_eq!(sample(), (2048, 2000, 2000));
    state.request_window(64, 1900);
    assert_eq!(sample(), (64, 1900, 2000));
    state.request_window(0, 0);
    state.group_started();
    assert_eq!(sample(), (0, 0, 2000));
}

#[test]
fn source_snapshot_separates_connection_attempts_uploads_and_quarantine() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let peer = |port, connecting, connected| network::Peer {
        address: SocketAddr::from(([127, 0, 0, 1], port)),
        connecting,
        connected,
        seed: connected,
        received: 0,
    };
    let pending = peer(8000, true, false);
    let closed = peer(8001, false, false);
    let seed = peer(8002, false, true);
    state.group_started();
    state.extend(&[seed.address]);
    state.connect(SocketAddr::from(([127, 0, 0, 1], 8003)));
    state.peers(&[pending, closed, seed]);
    state.downloaded(Block {
        index: 0,
        begin: 0,
        len: 4096,
    });
    let stats = state.snapshot().unwrap();
    assert_eq!((stats.discovered, stats.seeds, stats.peers), (1, 1, 1));
    assert_eq!(stats.sources.unwrap().connecting, 1);
    let sources = stats.sources.unwrap();
    assert_eq!(
        (
            sources.incoming,
            sources.group_slots,
            sources.accepted_bytes
        ),
        (1, 3, 4096)
    );
    state.peers(&[]);
    state.corrupt(seed.address);
    state.corrupt(closed.address);
    let sources = state.snapshot().unwrap().sources.unwrap();
    assert_eq!((sources.connecting, sources.quarantined), (0, 1));
    assert_eq!(
        (
            sources.incoming,
            sources.group_slots,
            sources.accepted_bytes
        ),
        (1, 0, 4096)
    );
    let mut pool = state.pool.lock().unwrap();
    pool.quarantine.insert(seed.address, Instant::now());
    drop(pool);
    assert_eq!(state.snapshot().unwrap().sources.unwrap().quarantined, 0);
    assert_eq!(state.candidates(), [seed.address]);
}

#[test]
fn peer_rows_stay_consistent_with_the_tick_that_counted_them() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let seed = network::Peer {
        address: SocketAddr::from(([127, 0, 0, 1], 8000)),
        connecting: false,
        connected: true,
        seed: true,
        received: 42,
    };
    let incoming = SocketAddr::from(([127, 0, 0, 1], 8001));
    state.peers(&[seed]);
    state.connect(incoming);
    state.sent(incoming, 17);
    let tick = state.snapshot().unwrap();

    // Both connections disappear between the tick and the UI reading it.
    state.peers(&[]);
    state.disconnect(incoming);
    assert!(state.connected().is_empty());
    let rows = tick.peer_rows.unwrap();
    assert_eq!(rows.len(), (tick.seeds + tick.peers) as usize);
    assert_eq!(rows[0].address, seed.address.to_string());
    assert_eq!(rows[0].downloaded, 42);
    assert_eq!(rows[1].address, incoming.to_string());
    assert_eq!(rows[1].uploaded, 17);
    let next = state.snapshot().unwrap();
    assert_eq!((next.seeds, next.peers), (0, 0));
    assert!(next.peer_rows.unwrap().is_empty());
    assert_eq!(next.sources.unwrap().incoming_handshakes, 1);
}

#[test]
fn fresh_peers_only_include_new_allowed_offers_during_the_wait() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let addr = |p| SocketAddr::from(([127, 0, 0, 1], p));
    state.extend(&[addr(1), addr(2)]);
    state.group_started();
    assert!(state.fresh_candidates().is_empty());
    state.retry_delay(6);
    state.discovery(Discovery::Tracker, Some(&[addr(1), addr(2), addr(0)]));
    assert!(state.fresh_candidates().is_empty());
    state.corrupt(addr(3));
    state.discovery(Discovery::Dht, Some(&[addr(3), addr(4), addr(4)]));
    assert_eq!(state.fresh_candidates(), [addr(4)]);
    assert!(state.fresh_candidates().is_empty());
    state.discovery(Discovery::Tracker, Some(&[addr(5)]));
    state.group_started();
    assert!(state.fresh_candidates().is_empty());
    state.retry_delay(7);
    assert!(state.fresh_candidates().is_empty());
    assert_eq!(state.candidates(), [addr(1), addr(2), addr(4), addr(5)]);
}

#[test]
fn fresh_peers_handle_evictions_and_bound_the_batch() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let peers = (1..=266)
        .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
        .collect::<Vec<_>>();
    state.extend(&peers[..256]);
    state.group_started();
    state.retry_delay(6);
    state.discovery(Discovery::Tracker, Some(&peers[256..]));
    assert_eq!(state.fresh_candidates(), peers[256..264]);
    assert_eq!(state.fresh_candidates(), peers[264..]);
    assert!(state.fresh_candidates().is_empty());
    assert_eq!(state.snapshot().unwrap().discovered, 256);
}

#[test]
fn retry_counter_rounds_up_then_waits_at_zero_until_the_next_group() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    state.group_started();
    assert_eq!(state.snapshot().unwrap().sources.unwrap().groups, 1);
    assert_eq!(state.retry_delay(2), Some(Duration::from_secs(2)));
    {
        let pool = state.pool.lock().unwrap();
        let due = pool.retry_at.unwrap();
        for (millis, expected) in [(1001, 2), (1000, 1), (1, 1), (0, 0)] {
            assert_eq!(
                pool.snapshot(due - Duration::from_millis(millis)).retry_in,
                Some(expected)
            );
        }
        assert_eq!(
            pool.snapshot(due + Duration::from_secs(1)).retry_in,
            Some(0)
        );
    }
    state.group_started();
    let sources = state.snapshot().unwrap().sources.unwrap();
    assert_eq!((sources.groups, sources.retry_in), (2, None));
}

#[test]
fn retrying_corrupt_blocks_cannot_hold_an_idle_slot() {
    let state = State::new(
        Scope::Loopback,
        Arc::default(),
        u64::from(MAX_V1_PIECE_SIZE),
    );
    let peers = [
        SocketAddr::from(([127, 0, 0, 1], 8080)),
        SocketAddr::from(([127, 0, 0, 1], 8081)),
    ];
    state.extend(&peers);
    let block = Block {
        index: 0,
        begin: 0,
        len: BLOCK_SIZE,
    };
    state.downloaded(block);
    assert!(state.take_activity().new_block);
    state.corrupt(peers[0]);
    assert_eq!(state.candidates(), peers[1..]);
    assert!(!state.allows_candidate(peers[0]));
    state.downloaded(block);
    assert!(!state.take_activity().new_block);
    for begin in [BLOCK_SIZE, MAX_V1_PIECE_SIZE - BLOCK_SIZE] {
        let next = Block { begin, ..block };
        state.downloaded(next);
        assert!(state.take_activity().new_block);
        state.downloaded(next);
        assert!(!state.take_activity().new_block);
    }
}

#[test]
fn only_successful_outbound_transfers_supply_cache_hints() {
    let mut state = State::new(Scope::Public, Arc::default(), 64);
    let first = SocketAddr::from(([1, 1, 1, 1], 8080));
    let other = SocketAddr::from(([8, 8, 8, 8], 8080));
    state.useful_peer(first);
    assert!(state.useful().is_empty());
    state.rules.remember = true;
    state.connect(first);
    state.disconnect(first);
    state.peer_connected(first);
    assert!(state.useful().is_empty());
    state.useful_peer(first);
    state.uploaded(other, 1024);
    state.peers(&[]);
    assert_eq!(state.useful(), [first, other]);
    assert!(state.useful().is_empty());
    state.useful_peer(first);
    state.corrupt(first);
    assert!(state.useful().is_empty());
    let changed = SocketAddr::new(first.ip(), 8181);
    state.retry_delay(1);
    state.extend(&[changed]);
    assert!(!state.allows_candidate(changed));
    assert!(state.candidates().is_empty());
    assert!(state.fresh_candidates().is_empty());
    assert_eq!(state.snapshot().unwrap().sources.unwrap().quarantined, 1);
}

#[test]
fn refreshed_ports_and_connected_pex_peers_survive_group_rotation() {
    // No sockets or DNS are opened here.
    let state = State::new(Scope::Public, Arc::default(), 64);
    let first = SocketAddr::from(([1, 1, 1, 1], 8080));
    let changed = SocketAddr::from(([1, 1, 1, 1], 8181));
    let pex = SocketAddr::from(([8, 8, 8, 8], 9090));
    state.extend(&[first]);
    state.peer_connected(pex);
    state.retry_delay(5);
    state.extend(&[changed]);
    assert_eq!(state.fresh_candidates(), [changed]);
    state.extend(&[changed]);
    assert!(state.fresh_candidates().is_empty());
    state.group_started();
    state.peer_connected(first);
    state.peer_connected(SocketAddr::from(([127, 0, 0, 1], 22)));
    state.peers(&[]);
    assert_eq!(state.candidates(), [pex, changed]);
    state.corrupt(pex);
    state.peer_connected(pex);
    assert_eq!(state.candidates(), [changed]);
    assert_eq!(state.retry_delay(1), Some(Duration::from_secs(1)));
    assert_eq!(state.retry_delay(2), Some(Duration::from_secs(2)));
    assert_eq!(state.retry_delay(u32::MAX), Some(Duration::from_secs(60)));
}

#[test]
fn only_one_reservation_succeeds_after_five_positive_hints() {
    let limits = Arc::new(Limits::default());
    limits.set(NonZeroU32::new(1024), None);
    let jobs: Vec<_> = (0..5)
        .map(|_| State::new(Scope::Loopback, limits.clone(), 2 * u64::from(BLOCK_SIZE)))
        .collect();
    // Model the worst case: all coordinators observed an idle link before
    // selecting a block. Only a successful reservation can authorize sending it.
    assert!(jobs.iter().all(Monitor::can_request));
    let send = || {
        jobs.iter()
            .filter(|job| job.try_reserve_request(BLOCK_SIZE))
            .count()
    };
    assert_eq!(send(), 1);
    assert_eq!(send(), 0);
    limits.set(None, None);
    assert_eq!(send(), jobs.len());
}

#[test]
fn concurrent_reservations_allow_only_one_first_block() {
    use std::sync::Barrier;
    let limits = Arc::new(Limits::default());
    limits.set(NonZeroU32::new(1024), None);
    let start = Barrier::new(5);
    let sent = thread::scope(|scope| {
        let workers: Vec<_> = (0..5)
            .map(|_| {
                let job = State::new(Scope::Loopback, limits.clone(), 2 * u64::from(BLOCK_SIZE));
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    job.try_reserve_request(BLOCK_SIZE)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .filter(|&granted| granted)
            .count()
    });
    assert_eq!(sent, 1);
}
