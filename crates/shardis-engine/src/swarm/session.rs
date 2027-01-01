//! Only this task can schedule a block or publish a successful piece check.

use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    net::SocketAddr,
    time::{Duration, Instant},
};

use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{self, MissedTickBehavior},
};

use super::{
    super::{
        codec::Protocol,
        invalid,
        net::{self, Command, Event},
    },
    Clock, SwarmStats, V1,
    disk::{self, Done, Queue},
};
use crate::{
    network::{self, Network},
    picker::{BASE_REQUESTS, Picker},
};

#[path = "session/active.rs"]
mod active;
pub(super) use active::Active;
#[path = "session/rotation.rs"]
mod rotation;
#[path = "session/web.rs"]
pub(super) mod web;
use rotation::{Origin, Recent, Redial};

const NETWORK_QUEUE: usize = 32;
const REJECT_DELAY_MS: u64 = 250;

enum Outcome {
    Complete,
    Exhausted(io::Error, Vec<SocketAddr>),
}

// A newly discovered peer may start one early group per wait. Keep
// the previous group off limits for its original delay, including PEX,
// ordinary discovery and any subsequent fast handshake failures.
struct Deferred {
    started: Instant,
    delay: Duration,
    addresses: Vec<SocketAddr>,
}

impl Deferred {
    fn active(&self) -> bool {
        self.started.elapsed() < self.delay
    }
}

struct Peer {
    // The slot indexes the picker. The token also identifies the socket
    // generation that produced a queued event, including after abort().
    token: usize,
    incoming: bool,
    useful: bool,
    protocol: Protocol,
    commands: mpsc::Sender<Command>,
    task: JoinHandle<()>,
    // Empty until the first availability report. An all-false bitfield
    // still has one entry for each piece and counts as a report.
    have: Vec<bool>,
    wanted: usize,
    interested: bool,
    missed_have: Option<usize>,
    upload_idle: Option<net::UploadIdle>,
    unchoked: bool,
    // Consecutive refusals that actually revoked outstanding requests.
    refusals: u8,
    retry_after: u64,
    redial: Option<Redial>,
    closed: bool,
    connected: bool,
}

impl Peer {
    fn new(
        token: usize,
        commands: mpsc::Sender<Command>,
        task: JoinHandle<()>,
        incoming: bool,
    ) -> Self {
        Self {
            incoming,
            useful: false,
            token,
            protocol: Protocol::default(),
            commands,
            task,
            // Wait for a bitfield or the first HAVE. Failed handshakes
            // should not allocate a full map of up to 65,536 pieces.
            have: Vec::new(),
            wanted: 0,
            interested: !incoming,
            missed_have: None,
            upload_idle: None,
            unchoked: false,
            refusals: 0,
            retry_after: 0,
            redial: None,
            closed: false,
            connected: incoming,
        }
    }

    fn sync_interest(&mut self) {
        let wanted = self.wanted != 0;
        if !self.closed
            && !self.have.is_empty()
            && wanted != self.interested
            && self.commands.try_send(Command::Interest(wanted)).is_ok()
        {
            self.interested = wanted;
        }
    }

    // Only this connection's BITFIELD or HAVE can establish possession.
    // A picker view may be filtered for isolation, and a new slot starts empty.
    fn has_piece(&self, index: u32) -> bool {
        self.have.get(index as usize) == Some(&true)
    }

    fn verified(&mut self, index: u32, position: usize, live: bool) {
        if self.closed {
            return;
        }
        if self.has_piece(index) {
            // Interest is independent of whether an announcement is needed.
            self.wanted -= 1;
            self.sync_interest();
        } else if !self.incoming {
            // A new offer may renew interest after a previous NOT_INTERESTED.
            // Retain the full grace period even if this HAVE must be retried.
            self.upload_idle = None;
            if self.missed_have.is_none()
                && self.commands.try_send(Command::Have(index)).is_err()
                && live
            {
                self.missed_have = Some(position);
            }
        }
    }

    fn awaiting_return(&self) -> bool {
        self.upload_idle.as_ref().is_none_or(|idle| !idle.drained())
    }

    fn catch_up(&mut self, log: &net::Duplex, verified: usize) {
        let Some(mut pos) = self.missed_have else {
            return;
        };
        // Use the existing append-only disk log only on overflow. Limit
        // catch-up bursts so that REQUEST and CANCEL also get a turn.
        for _ in 0..4 {
            if self.closed || pos >= verified {
                break;
            }
            let Some(index) = log.verified_at(pos) else {
                break;
            };
            // The remote may have announced this piece during the stall.
            if !self.has_piece(index) && self.commands.try_send(Command::Have(index)).is_err() {
                break;
            }
            pos += 1;
        }
        self.missed_have = (pos < verified).then_some(pos);
    }
}

// Keep the replacement for as long as it can serve this piece. On a
// CHOKE or disconnect resume after it, even if an earlier peer returned.
#[derive(Default)]
struct Isolation {
    selected: Option<usize>,
    next: usize,
}

pub(super) struct Session<'a> {
    picker: Picker,
    peers: Vec<Peer>,
    have: &'a mut [bool],
    stats: &'a mut SwarmStats,
    remaining: u64,
    // Only pieces with accepted but not yet checked blocks need an origin.
    contributors: BTreeMap<u32, Origin>,
    verified: usize,
    recent: Recent,
    next_slot: usize,
    last_redial_poll: Option<Instant>,
    spare_pex: Vec<SocketAddr>,
    isolated: BTreeMap<u32, Isolation>,
    cursor: usize,
    last_error: Option<io::Error>,
    deferred: Option<Deferred>,
    network: Network,
    pub(super) duplex: Option<net::Duplex>,
    pub(super) active: Option<&'a mut Active>,
    pub(super) web: Option<web::Pool>,
    changed: bool,
    attempts_changed: bool,
    last_block: Instant,
}

impl<'a> Session<'a> {
    pub fn new(picker: Picker, have: &'a mut [bool], stats: &'a mut SwarmStats) -> Self {
        Self {
            picker,
            peers: Vec::new(),
            contributors: BTreeMap::new(),
            verified: have.iter().filter(|&&b| b).count(),
            recent: Recent::default(),
            next_slot: 0,
            last_redial_poll: None,
            spare_pex: Vec::new(),
            remaining: stats.selected_bytes - stats.reused_bytes,
            have,
            stats,
            isolated: BTreeMap::new(),
            cursor: 0,
            last_error: None,
            deferred: None,
            network: Network::default(),
            duplex: None,
            active: None,
            web: None,
            changed: false,
            attempts_changed: false,
            last_block: Instant::now(),
        }
    }

    fn attach(&mut self, token: usize, meta: &V1<'_>, sender: &mpsc::Sender<(usize, Event)>) {
        let id = token % super::MAX_PEERS;
        let addr = self.stats.addresses[id];
        let idle = self.duplex.as_ref().map(|_| net::UploadIdle::default());
        let duplex = self.duplex.clone().zip(idle.clone());
        let (commands, task) =
            net::spawn_with(token, addr, meta, sender.clone(), &self.network, duplex);
        let mut peer = Peer::new(token, commands, task, false);
        peer.upload_idle = idle;
        if id == self.peers.len() {
            self.peers.push(peer);
        } else {
            debug_assert!(self.peers[id].closed && self.peers[id].task.is_finished());
            self.peers[id] = peer;
        }
        self.attempts_changed = true;
    }

    // Inbound sockets have already completed their handshake. They use
    // normal picker slots, budgets and source attribution. Never publish
    // their ephemeral source ports as listening addresses or dial them.
    fn admit_incoming(&mut self, meta: &V1<'_>, sender: &mpsc::Sender<(usize, Event)>) {
        let Some(source) = &self.duplex else { return };
        let offers = source.offers.take();
        for offer in offers {
            let addr = offer.addr;
            if self.network.check_peer(meta.private_scope, addr).is_err()
                || !self
                    .network
                    .monitor
                    .as_ref()
                    .is_some_and(|m| m.allows_candidate(addr))
            {
                continue;
            }
            // A simultaneous outbound dial can lose the race. Prefer
            // that exact retired slot over adding a second peer by IP.
            let same = self
                .stats
                .addresses
                .iter()
                .position(|&a| self.network.scope.same_peer(a, addr));
            let token = if same.is_none() && self.peers.len() < super::MAX_PEERS {
                self.peers.len()
            } else {
                let Some(next) = self
                    .peers
                    .iter()
                    .enumerate()
                    .find(|(i, p)| {
                        same.is_none_or(|slot| *i == slot) && p.closed && p.task.is_finished()
                    })
                    .and_then(|(_, p)| p.token.checked_add(super::MAX_PEERS))
                else {
                    continue;
                };
                next
            };
            let id = token % super::MAX_PEERS;
            let protocol = offer.protocol;
            let Some((commands, task)) = offer.accept(token, sender, source.work.downgrade())
            else {
                continue;
            };
            let mut peer = Peer::new(token, commands, task, true);
            peer.protocol = protocol;
            if protocol == Protocol::V2 {
                self.picker.require_replies(id);
            }
            if id == self.peers.len() {
                self.stats.addresses.push(addr);
                self.stats.by_peer.push(0);
                self.peers.push(peer);
            } else {
                if !self.peers[id].incoming {
                    self.recent
                        .push_back((Instant::now(), self.stats.addresses[id]));
                }
                self.stats.addresses[id] = addr;
                self.stats.by_peer[id] = 0;
                self.peers[id] = peer;
            }
            self.changed = true;
        }
    }

    fn discover(
        &mut self,
        list: Vec<SocketAddr>,
        meta: &V1<'_>,
        sender: &mpsc::Sender<(usize, Event)>,
    ) -> usize {
        let start = self.stats.addresses.len();
        let deferred = self
            .deferred
            .as_ref()
            .filter(|d| d.active())
            .map_or(&[][..], |d| d.addresses.as_slice());
        super::extend_candidates(
            meta,
            &self.network,
            &mut self.stats.addresses,
            list,
            8,
            deferred,
        );
        self.stats.by_peer.resize(self.stats.addresses.len(), 0);
        for id in start..self.stats.addresses.len() {
            self.attach(id, meta, sender);
        }
        self.stats.addresses.len() - start
    }

    fn publish(&mut self, periodic: bool) {
        // A full command queue must not permanently lose a transition.
        // Retry before PEX and new requests, even for a choked peer.
        for peer in &mut self.peers {
            peer.sync_interest();
            if let Some(log) = self.duplex.as_ref() {
                peer.catch_up(log, self.verified);
            }
        }
        if !self.changed && !periodic && !self.attempts_changed {
            return;
        }
        // Pending or failed handshakes affect the host's counters only.
        if self.network.pex && (self.changed || periodic) {
            let peers: Vec<_> = self
                .peers
                .iter()
                .zip(&self.stats.addresses)
                .filter_map(|(p, a)| (p.connected && !p.incoming).then_some(*a))
                .collect();
            for peer in self.peers.iter().filter(|p| p.connected && !p.incoming) {
                let _ = peer.commands.try_send(Command::Peers(peers.clone()));
            }
        }
        self.changed = false;
        self.attempts_changed = false;
        if let Some(monitor) = &self.network.monitor {
            let report: Vec<_> = self
                .peers
                .iter()
                .enumerate()
                .map(|(id, p)| network::Peer {
                    address: self.stats.addresses[id],
                    connecting: !p.closed && !p.connected,
                    connected: p.connected,
                    seed: p.connected && !p.have.is_empty() && p.have.iter().all(|&b| b),
                    received: self.stats.by_peer[id],
                })
                .collect();
            monitor.peers(&report);
        }
    }

    pub async fn run(
        &mut self,
        meta: &V1<'_>,
        clock: &Clock<'_>,
        addresses: &[SocketAddr],
        mut disk: Queue,
    ) -> io::Result<()> {
        self.network = clock.options.network.clone();
        let result = self
            .groups(meta, clock, addresses.to_vec(), &mut disk)
            .await;
        self.web = None;
        self.picker.stop();
        result
    }

    async fn groups(
        &mut self,
        meta: &V1<'_>,
        clock: &Clock<'_>,
        mut addresses: Vec<SocketAddr>,
        disk: &mut Queue,
    ) -> io::Result<()> {
        let mut failures = 0u32;
        // An early group can fail before the original retry deadline.
        // Keep one-shot offers across that attempt, bounded like a group.
        let mut replacements = Vec::new();
        loop {
            let before = self.remaining;
            let (reason, offers) = match self.group(meta, clock, addresses, disk).await? {
                Outcome::Complete => return Ok(()),
                Outcome::Exhausted(reason, replacements) => (reason, replacements),
            };
            clock.check()?;
            let Some(monitor) = self.network.monitor.clone() else {
                return Err(reason);
            };
            monitor.exhausted();
            replacements.retain(|&addr| {
                !self
                    .stats
                    .addresses
                    .iter()
                    .any(|&used| self.network.scope.same_peer(used, addr))
            });
            super::extend_candidates(meta, &self.network, &mut replacements, offers, 8, &[]);
            failures = if self.remaining < before {
                1
            } else {
                failures.saturating_add(1)
            };
            let Some(delay) = monitor.retry_delay(failures) else {
                return Err(reason);
            };

            // A retry only replaces the network. The disk owner, checked
            // pieces, accepted blocks, cancellation flag and deadline live
            // across groups. No old socket can publish into the new channel.
            let started = Instant::now();
            addresses = loop {
                clock.check()?;
                if self.deferred.as_ref().is_some_and(|d| !d.active()) {
                    self.deferred = None;
                }
                let early = started.elapsed() < delay;
                let mut unique = Vec::new();
                if !early {
                    let deferred = self
                        .deferred
                        .as_ref()
                        .map_or(&[][..], |d| d.addresses.as_slice());
                    // A host may report the spare addresses only once.
                    // Recheck policy after waiting, before using the offer.
                    if self.deferred.is_none() && !replacements.is_empty() {
                        super::extend_candidates(
                            meta,
                            &self.network,
                            &mut unique,
                            std::mem::take(&mut replacements),
                            super::MAX_PEERS,
                            deferred,
                        );
                        if !unique.is_empty() {
                            break unique;
                        }
                    }
                    super::extend_candidates(
                        meta,
                        &self.network,
                        &mut unique,
                        monitor.candidates(),
                        super::MAX_PEERS,
                        deferred,
                    );
                } else if self.deferred.is_none() {
                    // The previous group is drained. Accept a genuinely new
                    // port once during backoff. The normal admission gate
                    // still checks quarantine and deduplicates by public IP.
                    let mut fresh = monitor.fresh_candidates();
                    fresh.retain(|a| !self.stats.addresses.contains(a));
                    super::extend_candidates(meta, &self.network, &mut unique, fresh, 8, &[]);
                    if !unique.is_empty() {
                        self.deferred = Some(Deferred {
                            started,
                            delay,
                            addresses: self.stats.addresses.clone(),
                        });
                    }
                }
                if !unique.is_empty()
                    || (!early && self.web.is_some())
                    || self.duplex.as_ref().is_some_and(|d| d.offers.pending())
                {
                    break unique;
                }
                time::sleep(Duration::from_millis(25)).await;
            };
            clock.check()?;
            disk.revalidate().await?;
            clock.check()?;
            self.stats.reconnections = self.stats.reconnections.saturating_add(1);
        }
    }

    async fn group(
        &mut self,
        meta: &V1<'_>,
        clock: &Clock<'_>,
        addresses: Vec<SocketAddr>,
        disk: &mut Queue,
    ) -> io::Result<Outcome> {
        let (sender, mut events) = mpsc::channel(NETWORK_QUEUE);
        if let Some(web) = &mut self.web {
            web.restart();
        }
        self.stats.addresses = addresses;
        self.stats.by_peer = vec![0; self.stats.addresses.len()];
        self.cursor = 0;
        self.last_block = Instant::now();
        self.last_error = None;
        self.changed = false;
        if let Some(monitor) = &self.network.monitor {
            monitor.group_started();
        }
        for i in 0..self.stats.addresses.len() {
            self.attach(i, meta, &sender);
        }
        let result = self.transfer(clock, disk, &mut events, meta, &sender).await;
        if let Some(monitor) = &self.network.monitor {
            monitor.request_window(0, 0);
            monitor.request_activity(self.picker.totals());
        }
        if matches!(result, Ok(Outcome::Complete))
            && let Some(active) = self.active.take()
        {
            active.capture(self, sender, events).await;
            self.active = Some(active);
            return result;
        }
        drop(sender);
        if matches!(result, Ok(Outcome::Complete)) {
            self.finish_returns(clock, &mut events).await;
        }
        drop(events);
        for peer in &self.peers {
            peer.task.abort();
        }
        let rotate = matches!(result, Ok(Outcome::Exhausted(..)));
        for (id, peer) in self.peers.drain(..).enumerate() {
            let _ = peer.task.await;
            if rotate {
                self.picker.disconnect(id);
            }
        }
        if let Some(monitor) = &self.network.monitor {
            monitor.peers(&[]);
        }
        if rotate {
            // Groups rotate with the disk drained. An unfinished piece
            // will need at least one contributor from the new group too.
            for origin in self.contributors.values_mut() {
                *origin = Origin::Mixed;
            }
            self.recent.clear();
            self.next_slot = 0;
            self.spare_pex.clear();
            for source in self.isolated.values_mut() {
                *source = Isolation::default();
            }
        }
        result
    }

    // Two partial clients can finish in either order. The receiver of our
    // last blocks may still be sending INTERESTED when our disk completes.
    // Allow a short final exchange. Never start a new download or delay
    // Stop. The desktop still gates every reservation on queue permission.
    async fn finish_returns(
        &mut self,
        clock: &Clock<'_>,
        events: &mut mpsc::Receiver<(usize, Event)>,
    ) {
        if self.duplex.is_none() || clock.check().is_err() {
            return;
        }
        let mut partial: Vec<_> = self
            .peers
            .iter()
            .enumerate()
            .filter(|(_, p)| {
                p.connected
                    && !p.incoming
                    && p.have
                        .iter()
                        .zip(self.have.iter())
                        .any(|(&remote, &local)| !remote && local)
            })
            .map(|(i, _)| i)
            .collect();
        if partial.is_empty() {
            return;
        }
        if let Some(monitor) = &self.network.monitor {
            monitor.ready_to_seed();
        }
        let start = Instant::now();
        let mut tick = time::interval(Duration::from_millis(20));
        // A complementary peer may stop requesting after a successful
        // exchange without echoing our initial bitfield as HAVE. Keep its
        // slot while waiting for anyone else, as it can renew interest.
        while partial.iter().any(|&id| self.peers[id].awaiting_return())
            && clock.check().is_ok()
            && start.elapsed() < Duration::from_secs(2)
        {
            tokio::select! {
                _ = tick.tick() => {
                    self.publish(false);
                    partial.retain(|&id| !self.peers[id].task.is_finished());
                }
                next = events.recv() => {
                    let Some((token, event)) = next else { break };
                    let Some(id) = self.live_slot(token) else { continue };
                    if let Event::Have(index) = event && partial.contains(&id) {
                        let map = &mut self.peers[id].have;
                        map[index as usize] = true;
                        if map.iter().zip(self.have.iter()).all(|(&remote, &local)| remote || !local) {
                            partial.retain(|&i| i != id);
                        }
                    }
                }
            }
        }
    }

    async fn transfer(
        &mut self,
        clock: &Clock<'_>,
        disk: &mut Queue,
        events: &mut mpsc::Receiver<(usize, Event)>,
        meta: &V1<'_>,
        sender: &mpsc::Sender<(usize, Event)>,
    ) -> io::Result<Outcome> {
        let start = Instant::now();
        let mut published = start;
        // Scoped to this group. Errors, completion and reconnect all drop
        // the pending turn before tearing down its network workers.
        let mut turn = network::Turn::default();
        let mut timer_only = false;
        let request_ms = clock
            .options
            .request_timeout
            .as_millis()
            .clamp(1, u64::MAX as u128) as u64;
        let mut timer = time::interval(Duration::from_millis(10));
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Check a deadline after the events already queued at that instant.
        // New traffic from one peer must not hide a different peer's timeout.
        let mut expiry: Option<(u64, usize)> = None;
        while self.remaining > 0 {
            clock.check()?;
            if let Some((cutoff, 0)) = expiry {
                expiry = None;
                for id in self.picker.expired(cutoff) {
                    timer_only = false;
                    self.disconnect(
                        id,
                        io::Error::new(ErrorKind::TimedOut, "peer request timed out"),
                    );
                }
            }
            let periodic = published.elapsed() >= Duration::from_millis(500);
            if periodic {
                published = Instant::now();
            }
            self.admit_incoming(meta, sender);
            let resolving = self.poll_web(clock, sender);
            let mut active = resolving || self.peers.iter().any(|p| !p.closed);
            let pending = disk.pending();
            self.stats.peak_disk_jobs = self.stats.peak_disk_jobs.max(pending);
            // A prolonged stall still rotates the entire group and
            // revalidates storage at the drained disk boundary.
            let stalled = periodic
                && self.network.scope == network::Scope::Public
                && self.last_block.elapsed() >= Duration::from_secs(90)
                // Keep the group while a requested reply is already in a
                // reader waiting solely for local buffer space.
                && !self.picker.has_buffer_wait()
                && self
                    .network
                    .monitor
                    .as_ref()
                    .is_some_and(|m| m.request_schedule().is_some() || m.can_request());
            // A whole batch can fail its handshakes before the next periodic
            // discovery tick. Publish those failures, then try unused slots
            // once. After any payload, keep the normal revalidation boundary.
            let refill = !active
                && pending == 0
                && self.peers.len() < super::MAX_PEERS
                && self.stats.by_peer.iter().all(|&n| n == 0);
            if !stalled && ((active && periodic) || refill) {
                if refill {
                    self.publish(false);
                }
                active |= self.refill_slots(clock, meta, sender)?;
            }
            self.publish(periodic);
            let mut replacements = Vec::new();
            if periodic
                && active
                && !stalled
                && pending == 0
                && !turn.waiting()
                && self.can_replace_group()
                && let Some(monitor) = &self.network.monitor
            {
                let mut exclude = self.stats.addresses.clone();
                if let Some(d) = self.deferred.as_ref().filter(|d| d.active()) {
                    exclude.extend_from_slice(&d.addresses);
                }
                super::extend_candidates(
                    meta,
                    &self.network,
                    &mut replacements,
                    monitor.replacement_candidates(&exclude, 8),
                    8,
                    &exclude,
                );
                clock.check()?;
            }
            if (!active || stalled || !replacements.is_empty()) && pending == 0 {
                let reason = self.last_error.take().unwrap_or_else(|| {
                    io::Error::new(ErrorKind::UnexpectedEof, "no peers left for missing pieces")
                });
                return Ok(Outcome::Exhausted(reason, replacements));
            }
            let can_read = active && pending < disk::CAPACITY;
            let elapsed = start.elapsed().as_millis() as u64;
            // Give other local handshakes a brief chance to publish their maps.
            if !can_read || (elapsed < 20 && self.peers.iter().any(|p| !p.closed && !p.unchoked)) {
                turn = network::Turn::default();
            } else if !timer_only
                || self
                    .network
                    .monitor
                    .as_ref()
                    .is_none_or(|m| turn.retry_on_tick(m.as_ref()))
            {
                self.picker.disk_busy(pending > 0);
                self.assign(elapsed, request_ms, &mut turn);
            }
            if periodic && let Some(monitor) = &self.network.monitor {
                monitor.request_activity(self.picker.activity(elapsed, pending));
            }

            // The global limit must not hide a stalled peer. Deduct only
            // time spent waiting for our own turn with no outstanding work.
            let waiting_since = (pending == 0 && self.discount_wait(&turn)).then(Instant::now);
            timer_only = false;
            tokio::select! {
                _ = turn.ready(), if turn.waiting() => {}
                report = disk.next(), if pending > 0 => self.completed(report?, disk)?,
                event = events.recv(), if can_read => {
                    let (token, event) = event.ok_or_else(|| io::Error::new(
                        ErrorKind::UnexpectedEof, "network workers stopped"))?;
                    if let Some((_, left)) = &mut expiry {
                        *left -= 1;
                    }
                    if let Some(id) = self.live_slot(token) {
                        match event{
                            Event::Connected(protocol)=>{
                                self.peers[id].protocol = protocol;
                                if protocol == Protocol::V2 {
                                    self.picker.require_replies(id);
                                }
                                self.peers[id].connected=true;
                                self.changed=true;
                                if !self.peers[id].incoming && let Some(m)=&self.network.monitor {
                                    m.peer_connected(self.stats.addresses[id]);
                                }
                            }
                            Event::Peers(list) if self.network.pex => {
                                if self.peers.len() == super::MAX_PEERS {
                                    // Keep at most one already bounded PEX batch.
                                    // Recheck policy at the normal discovery tick.
                                    if self.spare_pex.is_empty() {
                                        self.spare_pex = list;
                                    }
                                } else {
                                    let added = self.discover(list, meta, sender);
                                    if added > 0 && let Some(monitor) = &self.network.monitor {
                                        monitor.pex_added(added);
                                    }
                                }
                            }
                            other=>self.receive(id,other,disk,start.elapsed().as_millis() as u64)?,
                        }
                    }
                }
                _ = timer.tick() => {
                    timer_only = true;
                    if can_read && expiry.is_none() {
                        expiry = Some((start.elapsed().as_millis() as u64, events.len()));
                    }
                }
            }
            if let Some(before) = waiting_since
                && self.last_block <= before
            {
                let waited = before.elapsed();
                self.last_block += waited;
                if let Some(monitor) = &self.network.monitor {
                    monitor.request_waited(waited);
                }
            }
        }
        Ok(Outcome::Complete)
    }

    fn can_replace_group(&mut self) -> bool {
        // If nobody has useful work, keep the full-group retry contract.
        // Wait for initial availability reports and a quiet interval.
        self.peers.len() == super::MAX_PEERS
            && self.last_block.elapsed() >= Duration::from_secs(1)
            && self
                .peers
                .iter()
                .all(|p| p.closed || (p.connected && !p.have.is_empty()))
            && !self.picker.has_requests()
            && !self.picker.has_unrequested_work()
            // Isolation masks temporarily choked sources in the picker.
            // Inspect their original maps before abandoning the group.
            && !self.isolated.keys().any(|&i| self.peers.iter().any(|p| !p.closed && p.have.get(i as usize) == Some(&true)))
    }

    fn discount_wait(&self, turn: &network::Turn) -> bool {
        // A denied reservation leaves the cursor at the selected peer.
        // Allow a normal CHOKE. Repeatedly revoking granted requests with
        // no payload must not turn the next rate wait into endless credit.
        turn.waiting() && !self.picker.has_requests() && self.peers[self.cursor].refusals < 2
    }

    fn choke(&mut self, id: usize) {
        let peer = &mut self.peers[id];
        let before = self.picker.in_flight(id);
        peer.unchoked = false;
        self.picker.choke(id);
        // CHOKE leaves allowed-fast reservations intact.
        if self.picker.in_flight(id) < before {
            peer.refusals = peer.refusals.saturating_add(1);
        }
    }

    // One reservation per peer per pass. Both the total number of requests
    // and each connection's window are bounded.
    fn assign(&mut self, now: u64, timeout: u64, turn: &mut network::Turn) {
        let n = self.peers.len();
        let in_flight = (0..n).map(|id| self.picker.in_flight(id)).sum::<usize>();
        // Reserve one of the 2,048 requests even before a second source
        // joins. An entirely stalled saturated connection cannot otherwise
        // free a slot for its first recovery probe before the deadline.
        let mut ceiling = self
            .picker
            .request_budget()
            .min(crate::picker::MAX_REQUESTS - 1);
        // Responses in transit do not own receive buffers. Keep at least a
        // quarter of the shared pool free for bursts before growing past
        // the base window. When congested, drain existing requests without
        // cancelling them; every payload must still acquire a real permit.
        if self
            .network
            .monitor
            .as_ref()
            .and_then(|m| m.memory_budget())
            .is_some_and(|memory| memory.blocks.available_permits() < BASE_REQUESTS)
        {
            ceiling = BASE_REQUESTS;
        } else if in_flight == ceiling && self.picker.needs_probe_slot(now) {
            ceiling += 1;
        }
        let budget = ceiling.saturating_sub(in_flight);
        let active = in_flight + self.issue(now, timeout, turn, budget);
        self.stats.peak_requests = self.stats.peak_requests.max(active);
        if let Some(monitor) = &self.network.monitor {
            monitor.request_window(ceiling, active);
        }
    }

    fn issue(&mut self, now: u64, timeout: u64, turn: &mut network::Turn, slots: usize) -> usize {
        let n = self.peers.len();
        let mut budget = slots;
        // Give useful alternatives the next grant before retrying a peer
        // that repeatedly revoked requests. A handshake or UNCHOKE alone
        // does not qualify. The picker must actually find a usable block.
        let mut retry_refused = false;
        while budget > 0 {
            let before = budget;
            let mut skipped = false;
            for _ in 0..n {
                if budget == 0 {
                    *turn = network::Turn::default();
                    return slots - budget;
                }
                let id = self.cursor;
                self.cursor = (id + 1) % n;
                let p = &self.peers[id];
                if p.closed || !p.interested || now < p.retry_after {
                    continue;
                }
                if !retry_refused && p.refusals >= 2 {
                    skipped = true;
                    continue;
                }
                // Obtain a queue slot before choosing or charging a block.
                // A closed channel is drained through the normal peer events.
                let Ok(slot) = p.commands.try_reserve() else {
                    continue;
                };
                let Some(block) = self.picker.next(id, now, timeout) else {
                    continue;
                };
                if self
                    .network
                    .monitor
                    .as_ref()
                    .is_some_and(|m| !turn.reserve(m.as_ref(), p.protocol.on_wire(block).len))
                {
                    // Keep our turn, but never leave an unsent flight to expire.
                    self.picker.withdraw(id, block);
                    self.cursor = id; // no request was issued for this peer
                    return slots - budget;
                }
                slot.send(Command::Request(block));
                budget -= 1;
            }
            if budget == before {
                if !skipped {
                    break;
                }
                // One extra pass allows falling back without reducing
                // the window when there is no alternative.
                retry_refused = true;
            }
        }
        // Choked, no useful pieces, or every window full.
        *turn = network::Turn::default();
        slots - budget
    }

    fn disconnect(&mut self, id: usize, reason: io::Error) {
        let peer = &mut self.peers[id];
        peer.schedule_redial(&reason, Instant::now());
        self.attempts_changed |= !peer.closed && !peer.connected;
        peer.closed = true;
        self.changed |= peer.connected;
        peer.connected = false;
        peer.have = Vec::new();
        peer.task.abort();
        self.picker.disconnect(id);
        self.last_error = Some(reason);
        self.refresh_isolated();
    }

    // After a bad piece with multiple sources, retry it from one available
    // source at a time. Leave all unrelated ranks and requests intact.
    fn refresh_isolated(&mut self) {
        if self.isolated.is_empty() {
            return;
        }
        for (&index, source) in &mut self.isolated {
            let eligible =
                |p: &Peer| !p.closed && p.unchoked && p.have.get(index as usize) == Some(&true);
            if source.selected.is_some_and(|id| eligible(&self.peers[id])) {
                continue;
            }
            let count = self.peers.len();
            source.selected = (source.next..count)
                .chain(0..source.next.min(count))
                .find(|&id| eligible(&self.peers[id]));
            if let Some(id) = source.selected {
                // Do not wrap until the next search. New peers may join.
                source.next = id + 1;
            }
        }
        for (id, peer) in self
            .peers
            .iter()
            .enumerate()
            .filter(|(_, p)| !p.closed && !p.have.is_empty())
        {
            let mut have = peer.have.clone();
            for (&index, source) in &self.isolated {
                have[index as usize] = source.selected == Some(id);
            }
            self.picker.update(id, &have);
        }
    }

    fn rejected(&mut self, id: usize, block: crate::pieces::Block, now: u64) {
        let peer = &mut self.peers[id];
        if !self.picker.reject(id, block) {
            // A CHOKE already counted the refusal. Back off repeated
            // CHOKE/REJECT/UNCHOKE cycles without counting them twice.
            if peer.refusals >= 2 {
                peer.retry_after = now.saturating_add(REJECT_DELAY_MS);
            }
            return;
        }
        // A whole request window may be rejected at once. Count one
        // refusal per burst and give another source the first retry.
        if now >= peer.retry_after {
            peer.refusals = peer.refusals.saturating_add(1);
            peer.retry_after = now.saturating_add(REJECT_DELAY_MS);
        }
        if peer.refusals >= 3 && self.picker.in_flight(id) == 0 {
            self.disconnect(id, io::Error::other("peer repeatedly rejected requests"));
        }
    }

    fn decline(&mut self, id: usize, command: Command) {
        if self.peers[id].commands.try_send(command).is_err() {
            self.disconnect(id, ErrorKind::WouldBlock.into());
        }
    }

    fn receive(&mut self, id: usize, event: Event, disk: &mut Queue, now: u64) -> io::Result<()> {
        match event {
            Event::Connected(_) | Event::Peers(_) => return Ok(()),
            Event::Fast => {
                self.picker.require_replies(id);
                return Ok(());
            }
            Event::AllowedFast(i) => {
                self.picker.allow_fast(id, i);
                return Ok(());
            }
            Event::Suggest(i) => {
                self.picker.suggest(id, i);
                return Ok(());
            }
            Event::Reject(block) => {
                self.rejected(id, block, now);
                return Ok(());
            }
            Event::Decline(block) => {
                self.decline(id, Command::Reject(block));
                return Ok(());
            }
            Event::HashRequest(request) => {
                // Outbound download-only connections never unchoke peers.
                // Hash requests must still receive an explicit answer.
                self.decline(id, Command::HashReject(request));
                return Ok(());
            }
            Event::RequestLimit(limit) => {
                self.picker.request_limit(id, limit);
                return Ok(());
            }
            Event::Closed(error) => {
                self.disconnect(id, error);
                return Ok(());
            }
            Event::Bitfield(map) => {
                if self.isolated.is_empty() {
                    self.picker.update(id, &map);
                }
                self.peers[id].wanted = map
                    .iter()
                    .enumerate()
                    .filter(|&(i, &present)| present && self.picker.wanted(i))
                    .count();
                self.peers[id].have = map;
            }
            Event::Have(i) => {
                let map = &mut self.peers[id].have;
                if map.is_empty() {
                    map.resize(self.have.len(), false);
                }
                if std::mem::replace(&mut map[i as usize], true) {
                    return Ok(());
                }
                if self.picker.wanted(i as usize) {
                    self.peers[id].wanted += 1;
                }
                if self.isolated.is_empty() {
                    self.picker.announce(id, i as usize);
                }
            }
            Event::Choke => self.choke(id),
            Event::Unchoke => {
                self.peers[id].unchoked = true;
                self.picker.unchoke(id);
            }
            Event::WaitingForBuffer(b) => {
                self.picker.begin_buffer_wait(id, b, now);
                return Ok(());
            }
            Event::Block(b, data) => {
                let received = u64::from(self.peers[id].protocol.on_wire(b).len);
                self.stats.network_bytes += received;
                self.stats.by_peer[id] += received;
                if let Some((ticket, cancel)) = self.picker.accept_at(id, b, Some(now)) {
                    if let Some(other) = cancel {
                        // Never quietly lose a cancellation behind a full
                        // command queue. Closing retires the socket too.
                        self.decline(other, Command::Cancel(b));
                    }
                    self.peers[id].refusals = 0;
                    self.peers[id].redial = None;
                    self.contributed(id, b.index);
                    disk.write(ticket, data)?;
                    self.last_block = Instant::now();
                    if let Some(m) = &self.network.monitor {
                        let peer = &mut self.peers[id];
                        if !peer.incoming && !peer.useful {
                            peer.useful = true;
                            m.useful_peer(self.stats.addresses[id]);
                        }
                        m.downloaded(b);
                    }
                }
                return Ok(());
            }
        }
        self.refresh_isolated();
        Ok(())
    }

    fn completed(&mut self, report: Done, disk: &mut Queue) -> io::Result<()> {
        match report {
            Done::Revalidated => return Err(invalid("unexpected reconnect acknowledgement")),
            Done::Written(req) => {
                if let Some(check) = self.picker.piece_mut(req.block.index).written(req) {
                    disk.check(check)?;
                }
            }
            Done::Checked(check, valid) => {
                let index = check.index();
                let piece = self.picker.piece_mut(index);
                if !piece.checked(check, valid) {
                    return Err(invalid("unexpected piece check completion"));
                }
                let origin = self.contributors.remove(&index);
                if !valid {
                    self.stats.hash_failures = self.stats.hash_failures.saturating_add(1);
                    if let Some(monitor) = &self.network.monitor {
                        monitor.hash_failed(index);
                    }
                    if let Some(Origin::Single(token, address)) = origin {
                        self.corrupt(token, address);
                    } else {
                        // Keep a replacement selected after a mid-piece CHOKE.
                        // Resetting to the lowest ID can cycle forever.
                        self.isolated.entry(index).or_default();
                        self.refresh_isolated();
                    }
                } else {
                    self.remaining -= u64::from(piece.progress());
                    self.have[index as usize] = true;
                    self.isolated.remove(&index);
                    for p in &mut self.peers {
                        p.verified(index, self.verified, self.duplex.is_some());
                    }
                    self.verified += 1;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "session/block_tests.rs"]
mod block_tests;
#[cfg(test)]
#[path = "session/turn_tests.rs"]
mod turn_tests;
