//! Per-torrent, deterministic v1 block selection. Connection IDs must be
//! unique while events from an old socket might still arrive. The driver
//! supplies monotonic milliseconds and owns sockets, files and backpressure.

#[cfg(test)]
mod recovery;
#[cfg(test)]
mod strategy;
mod window;

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::network::RequestActivity;
use crate::pieces::{BLOCK_SIZE, Block, Piece, Request, State};

/// Initial per-peer window. The swarm can lend spare session slots to
/// responsive peers, without allocating any additional payload buffers.
pub const WINDOW: usize = 8;
pub(crate) const BASE_REQUESTS: usize = 64;
/// Active block requests per torrent across all peers, including endgame
/// copies and both transports. Retired v2 receipts are tracked separately.
pub(crate) const MAX_REQUESTS: usize = 32 * 1024 * 1024 / BLOCK_SIZE as usize;
pub const ENDGAME_DELAY_MS: u64 = 250;
// Up to two initial windows of backups. Larger tails need evidence
// of a stall before using even one extra request per silent source.
const ENDGAME_BLOCKS: usize = 2 * WINDOW;

type Rank = ((u8, usize), u32); // file priority, number of sources, piece index

struct Flight {
    ticket: Request,
    sent: u64,
    deadline: u64,
    // At most one other connection shares this logical block reservation.
    other: Option<usize>,
    backup: bool,
}

impl Flight {
    fn receipt(&self) -> (Block, u64) {
        // A late CANCEL can arrive right at the original deadline. Allow
        // one more request interval for the mandatory terminal response.
        (
            self.ticket.block,
            self.deadline.saturating_add(self.deadline - self.sent),
        )
    }

    fn ready_to_duplicate(&self, now: u64, delay: u64) -> bool {
        self.other.is_none() && now < self.deadline && self.late(now, delay)
    }

    fn late(&self, now: u64, delay: u64) -> bool {
        let delay = delay.min((self.deadline - self.sent).div_ceil(2));
        now.saturating_sub(self.sent) >= delay
    }
}

#[derive(Default)]
struct Peer {
    have: Vec<bool>,
    require_replies: bool,
    unchoked: bool,
    // Both are bounded by the negotiated BEP 6 decoder. Neither can
    // establish possession or override a filtered availability map.
    allowed: Vec<u32>,
    suggested: Vec<u32>,
    flights: BTreeMap<Block, Flight>,
    // BEPs 6 and 52 require one response after CHOKE or CANCEL. Do not
    // reissue the same range while the previous reply is ambiguous.
    retired: BTreeMap<Block, u64>,
    // One sequential reader per connection, blocked on a complete reply.
    buffer_wait: Option<(Block, u64)>,
    pipeline: window::Window,
    backup_after: u64,
    // BEP 10 reqq can also limit peers to less than the initial window.
    request_limit: Option<usize>,
    // No earlier rank is useful to this peer until a rank is inserted.
    cursor: Rank,
    // A preference, never an exclusive lease. A second peer may help
    // when it has no equally rare alternative.
    focus: Option<u32>,
    adjacent: usize,
    rescue_after: u64,
    last_reply_ms: Option<u64>,
    // Lift the single-probe restriction only if another sender has
    // actually returned the missing data before this one.
    lost_probe: bool,
}

impl Peer {
    fn window(&self) -> usize {
        self.pipeline
            .slots()
            .min(self.request_limit.unwrap_or(MAX_REQUESTS))
    }

    fn delivered(&mut self, now: u64, elapsed: u64, len: u32) {
        // The winner has just left flights. Only a pipeline refilled
        // between replies can be held back by its learned window.
        let full = self.flights.len() + 1 == self.pipeline.slots();
        self.pipeline.accepted(now, elapsed, len, full);
        if let Some(limit) = self.request_limit {
            self.pipeline.limit(limit);
        }
    }

    fn can_request(&self) -> bool {
        (self.unchoked || !self.allowed.is_empty())
            && !self.have.is_empty()
            && self.buffer_wait.is_none()
            && self.retired.is_empty()
    }

    fn offers(&self, index: u32) -> bool {
        self.have.get(index as usize) == Some(&true)
            && (self.unchoked || self.allowed.contains(&index))
    }

    fn focus_on(&mut self, index: u32) {
        let continuing = self
            .focus
            .is_some_and(|last| last == index || last.checked_add(1) == Some(index));
        if !continuing || self.adjacent == 0 {
            self.adjacent = self.pipeline.run_blocks();
        }
        self.focus = Some(index);
        self.adjacent -= 1;
    }

    fn timely(&self, now: u64) -> bool {
        let delay = self.pipeline.backup_delay(false);
        now >= self.backup_after && !self.flights.values().any(|f| f.late(now, delay))
    }

    fn silent(&self, now: u64) -> bool {
        self.buffer_wait.is_none()
            && !self.flights.is_empty()
            && self
                .last_reply_ms
                .is_none_or(|t| now.saturating_sub(t) >= self.pipeline.backup_delay(true))
    }

    fn next_rank(
        &mut self,
        ready: &BTreeSet<Rank>,
        priorities: &[u8],
        sources: &[usize],
    ) -> Option<Rank> {
        if !self.can_request() {
            return None;
        }
        if !self.unchoked {
            return self
                .allowed
                .iter()
                .copied()
                .filter(|&i| self.have[i as usize])
                .map(|i| ((priorities[i as usize], sources[i as usize]), i))
                .filter(|rank| ready.contains(rank))
                .min();
        }
        let rank = ready
            .range(self.cursor..)
            .copied()
            .find(|&(_, index)| self.have[index as usize]);
        self.cursor = rank.unwrap_or(((u8::MAX, usize::MAX), u32::MAX));
        rank
    }

    fn remove(&mut self, block: Block) -> Option<Flight> {
        if self.retired.remove(&block).is_some() {
            return None;
        }
        self.flights.remove(&block)
    }
}

pub struct Picker {
    pieces: Vec<Option<Piece>>,
    peers: BTreeMap<usize, Peer>,
    availability: Vec<usize>,
    priorities: Vec<u8>,
    ready: BTreeSet<Rank>,
    // Subset of ready with work already reserved or written. Recover
    // abandoned pieces before opening more ranges of the same rarity.
    partial: BTreeSet<Rank>,
    dirty: HashSet<u32>,
    rewind: bool,
    outstanding: usize, // distinct blocks, excluding duplicates and disk writes
    copies: usize,
    disk_busy: bool,
    replies: u64,
    reply_time_ms: u64,
    buffer_waits: u32,
    stopped: bool,
}

impl Picker {
    /// Preserve the original torrent indices, including unselected holes.
    /// Each selected piece is freshly made or has undergone a local check.
    pub fn new(pieces: Vec<Option<Piece>>) -> Self {
        for (i, piece) in pieces.iter().enumerate() {
            if let Some(piece) = piece {
                assert_eq!(piece.index() as usize, i, "misindexed piece plan");
            }
        }
        Self {
            availability: vec![0; pieces.len()],
            priorities: vec![0; pieces.len()],
            pieces,
            peers: BTreeMap::new(),
            ready: BTreeSet::new(),
            partial: BTreeSet::new(),
            dirty: HashSet::new(),
            rewind: false,
            outstanding: 0,
            copies: 0,
            disk_busy: false,
            replies: 0,
            reply_time_ms: 0,
            buffer_waits: 0,
            stopped: false,
        }
    }

    /// Apply file preferences before attaching the first socket. Ignore
    /// hints for an incompatible piece layout.
    pub(crate) fn prioritize(&mut self, priorities: Vec<u8>) {
        debug_assert!(self.peers.is_empty());
        if self.pieces.len() == priorities.len() {
            self.priorities = priorities;
        }
    }

    pub(crate) fn allow_fast(&mut self, peer: usize, index: u32) {
        let p = self.peers.entry(peer).or_default();
        if !p.allowed.contains(&index) {
            p.allowed.push(index);
        }
    }

    pub(crate) fn suggest(&mut self, peer: usize, index: u32) {
        let p = self.peers.entry(peer).or_default();
        if !p.suggested.contains(&index) {
            p.suggested.push(index);
        }
    }

    pub(crate) fn require_replies(&mut self, peer: usize) {
        // A hybrid torrent can have both BEP 3 and BEP 52 peers.
        self.peers.entry(peer).or_default().require_replies = true;
    }

    /// Access a selected piece by its original torrent index.
    pub fn piece(&self, index: u32) -> &Piece {
        self.pieces[index as usize]
            .as_ref()
            .expect("selected piece")
    }

    pub(crate) fn wanted(&self, index: usize) -> bool {
        self.pieces[index].as_ref().is_some_and(|p| !p.verified())
    }

    /// The group earns additional slots from useful replies. New or
    /// choked peers cannot inflate it by completing handshakes alone.
    pub(crate) fn request_budget(&self) -> usize {
        let mut earned = 0;
        for peer in self.peers.values() {
            if peer.buffer_wait.is_some() {
                return BASE_REQUESTS;
            }
            // Even a peer with reqq <= 8 can help the aggregate window
            // once it has actually delivered a full block's worth of data.
            if peer.unchoked && peer.pipeline.baseline_ms.is_some() {
                earned += peer.window();
            }
        }
        earned.clamp(BASE_REQUESTS, MAX_REQUESTS)
    }

    /// For disk completions only. Use Picker for all network events. The
    /// next scheduling pass reconciles only pieces touched by the driver.
    /// On a fatal disk error the driver must stop the entire picker.
    pub fn piece_mut(&mut self, index: u32) -> &mut Piece {
        if !self.stopped {
            self.dirty.insert(index);
        }
        self.pieces[index as usize]
            .as_mut()
            .expect("selected piece")
    }

    fn set_source(&mut self, index: usize, present: bool) {
        let Some(piece) = &self.pieces[index] else {
            return;
        };
        let priority = self.priorities[index];
        let count = &mut self.availability[index];
        self.ready.remove(&((priority, *count), piece.index()));
        self.partial.remove(&((priority, *count), piece.index()));
        if present {
            *count += 1;
        } else {
            *count -= 1;
        }
        if *count > 0 && piece.can_request() {
            self.ready.insert(((priority, *count), piece.index()));
            if piece.state() == State::Downloading {
                self.partial.insert(((priority, *count), piece.index()));
            }
            self.rewind = true;
        }
    }

    /// Choked peers count as sources but can only receive allowed-fast
    /// requests. Replaying a validated map does not change rarity.
    pub fn update(&mut self, peer: usize, have: &[bool]) {
        if self.stopped {
            return;
        }
        assert_eq!(have.len(), self.pieces.len(), "invalid peer map");
        let mut p = self.peers.remove(&peer).unwrap_or_default();
        for (_, f) in p
            .flights
            .extract_if(.., |block, _| !have[block.index as usize])
        {
            if p.require_replies {
                p.retired.extend([f.receipt()]);
            }
            self.release(f);
        }
        p.have.resize(have.len(), false);
        for (index, (&old, &new)) in p.have.iter().zip(have).enumerate() {
            if old != new {
                self.set_source(index, new);
            }
        }
        p.have.copy_from_slice(have);
        p.focus = p.focus.filter(|&index| have[index as usize]);
        self.peers.insert(peer, p);
    }

    /// A validated HAVE only adds one source. Don't rescan the entire
    /// bitfield or touch reservations for unrelated pieces on every update.
    pub(crate) fn announce(&mut self, peer: usize, index: usize) {
        let p = self.peers.entry(peer).or_default();
        if p.have.is_empty() {
            p.have.resize(self.pieces.len(), false);
        }
        if !std::mem::replace(&mut p.have[index], true) {
            self.set_source(index, true);
        }
    }

    pub fn disconnect(&mut self, peer: usize) {
        let Some(p) = self.peers.remove(&peer) else {
            return;
        };
        for f in p.flights.into_values() {
            self.release(f);
        }
        for (index, present) in p.have.into_iter().enumerate() {
            if present {
                self.set_source(index, false);
            }
        }
    }

    pub fn choke(&mut self, peer: usize) {
        let Some(mut p) = self.peers.remove(&peer) else {
            return;
        };
        p.unchoked = false;
        p.focus = None;
        p.lost_probe = false;
        p.pipeline = window::Window::default();
        for f in p
            .flights
            .extract_if(.., |b, _| !p.allowed.contains(&b.index))
            .map(|(_, f)| f)
        {
            if p.require_replies {
                p.retired.extend([f.receipt()]);
            }
            self.release(f);
        }
        self.peers.insert(peer, p);
    }

    pub fn unchoke(&mut self, peer: usize) {
        if !self.stopped {
            self.peers.entry(peer).or_default().unchoked = true;
        }
    }

    pub(crate) fn request_limit(&mut self, peer: usize, limit: usize) {
        // A lower limit applies to new requests only. Old replies and their
        // deadlines are still valid even if the handshake was updated late.
        let p = self.peers.entry(peer).or_default();
        p.request_limit = Some(limit.min(MAX_REQUESTS));
        p.pipeline.limit(limit);
    }

    fn release(&mut self, flight: Flight) {
        if let Some(other) = flight.other {
            self.copies -= 1;
            // The surviving copy retains its own original deadline.
            let p = self.peers.get_mut(&other).expect("endgame peer");
            let survivor = p.flights.get_mut(&flight.ticket.block);
            let survivor = survivor.expect("endgame flight");
            survivor.other = None;
            survivor.backup = false;
        } else {
            self.outstanding -= 1;
            self.piece_mut(flight.ticket.block.index)
                .cancel(flight.ticket);
        }
    }

    fn refresh(&mut self) {
        for index in self.dirty.drain() {
            let count = (
                self.priorities[index as usize],
                self.availability[index as usize],
            );
            let piece = self.pieces[index as usize]
                .as_ref()
                .expect("selected piece");
            if count.1 > 0 && piece.can_request() {
                self.rewind |= self.ready.insert((count, index));
                if piece.state() == State::Downloading {
                    self.partial.insert((count, index));
                } else {
                    self.partial.remove(&(count, index));
                }
            } else {
                self.ready.remove(&(count, index));
                self.partial.remove(&(count, index));
            }
        }
        if self.rewind {
            for p in self.peers.values_mut() {
                p.cursor = Rank::default();
            }
            self.rewind = false;
        }
    }

    /// Break ties without changing the rarity cursor. Keep a sender on a
    /// contiguous run, and give new senders different starting points.
    /// Limit speculative searches on fragmented bitfields. The original
    /// rank is always usable, even if everyone must share the last piece.
    fn prefer(&self, id: usize, first: Rank) -> Rank {
        let p = &self.peers[&id];
        let (count, start) = first;
        let available = |i: u32| p.offers(i);
        let end = (count, u32::MAX);
        const LOOKAHEAD: usize = 32;
        // A sender may finish its own piece or an abandoned one. Compare
        // actual completed writes before using locality as a tiebreaker.
        let focus = p
            .focus
            .map(|i| (count, i))
            .filter(|r| available(r.1) && self.partial.contains(r));
        if let Some(rank) = focus
            .into_iter()
            .chain(
                self.partial
                    .range(first..=end)
                    .take(LOOKAHEAD)
                    .copied()
                    .filter(|&(_, i)| {
                        available(i) && !self.peers.values().any(|other| other.focus == Some(i))
                    }),
            )
            .min_by_key(|&(_, i)| self.piece(i).remaining())
        {
            return rank;
        }
        let fresh = |rank: &Rank| available(rank.1) && !self.partial.contains(rank);
        if p.adjacent > 0
            && let Some(next) = p.focus.and_then(|i| i.checked_add(1))
        {
            let neighbor = (count, next);
            if self.ready.contains(&neighbor) && fresh(&neighbor) {
                return neighbor;
            }
        }
        // Suggestions are advisory and may only break ties among fresh
        // pieces of exactly the same priority and rarity.
        if let Some(rank) = p
            .suggested
            .iter()
            .map(|&i| (count, i))
            .find(|r| self.ready.contains(r) && fresh(r))
        {
            return rank;
        }
        if count.1 == 1 || self.ready.len() == 1 {
            return first;
        }
        // Reverse the bits of the number of existing runs to spread new
        // ones across the interval (0, 1/2, 1/4, 3/4, ...). Seek directly
        // into the tree, never scan a whole torrent to find a better tie.
        let runs = self
            .peers
            .values()
            .filter(|other| other.focus.is_some())
            .count() as u32;
        let last = self.ready.range(first..=end).next_back().unwrap().1;
        let width = u64::from(last - start) + 1;
        let split = start + ((width * u64::from(runs.reverse_bits())) >> 32) as u32;
        self.ready
            .range((count, split)..=end)
            .chain(self.ready.range(first..(count, split)))
            .take(LOOKAHEAD)
            .copied()
            .find(fresh)
            .unwrap_or(first)
    }

    /// Reserve a block, rarest available piece first. The cursor saves
    /// rescanning large, disjoint maps between blocks of the same piece.
    pub fn next(&mut self, peer: usize, now_ms: u64, timeout_ms: u64) -> Option<Block> {
        self.refresh();
        let p = self.peers.get_mut(&peer)?;
        if !p.can_request() || p.flights.len() >= p.window() {
            return None;
        }
        let deadline = now_ms.saturating_add(timeout_ms);
        let rank = p.next_rank(&self.ready, &self.priorities, &self.availability);
        let (ticket, other) = if let Some(((priority, _), _)) = rank
            && let Some((other, ticket)) = self.rescue_tail(peer, now_ms, priority)
        {
            self.copies += 1;
            (ticket, Some(other))
        } else if let Some(first) = rank {
            let rank @ (_, index) = self.prefer(peer, first);
            let sender = self.peers.get_mut(&peer)?;
            sender.focus_on(index);
            sender.lost_probe = false;
            let piece = self.pieces[index as usize]
                .as_mut()
                .expect("selected piece");
            let ticket = piece.request(peer as u64, deadline).expect("ready piece");
            if !piece.can_request() {
                self.ready.remove(&rank);
                self.partial.remove(&rank);
            } else {
                self.partial.insert(rank);
            }
            self.outstanding += 1;
            (ticket, None)
        } else {
            if self.outstanding == 0 || self.copies >= ENDGAME_BLOCKS {
                return None;
            }
            let (other, ticket) = self.duplicate(peer, now_ms)?;
            self.copies += 1;
            (ticket, Some(other))
        };
        let old = self.peers.get_mut(&peer)?.flights.insert(
            ticket.block,
            Flight {
                ticket,
                sent: now_ms,
                deadline,
                other,
                backup: other.is_some(),
            },
        );
        debug_assert!(old.is_none());
        Some(ticket.block)
    }

    /// Roll back the block just selected by next, before sending REQUEST
    /// or processing another event. No wire CANCEL is needed for this copy.
    pub(crate) fn withdraw(&mut self, peer: usize, block: Block) {
        let p = self.peers.get_mut(&peer).expect("just selected a peer");
        let flight = p.remove(block).expect("just selected a block");
        // The session could not grant this request at the current rate.
        p.pipeline.end_startup();
        self.release(flight);
    }

    /// REJECT retires one copy only. A CHOKE or an endgame winner
    /// may already have released it while the reply was in transit.
    pub(crate) fn reject(&mut self, peer: usize, block: Block) -> bool {
        let Some(flight) = self.peers.get_mut(&peer).and_then(|p| p.remove(block)) else {
            return false;
        };
        let p = self.peers.get_mut(&peer).unwrap();
        p.pipeline = window::Window::default();
        p.adjacent = 0;
        p.allowed.retain(|&i| i != block.index);
        self.release(flight);
        true
    }

    pub(crate) fn disk_busy(&mut self, busy: bool) {
        self.disk_busy = busy;
    }

    // A silent peer can occupy the entire learned window, e.g. 128
    // requests with reqq=128. Allow the coordinator to lend a single
    // unused slot below the hard ceiling. Never expand a draining window.
    pub(crate) fn needs_probe_slot(&mut self, now: u64) -> bool {
        self.outstanding >= BASE_REQUESTS
            && self.copies == 0
            && !self.disk_busy
            && !self.has_buffer_wait()
            && self
                .peers
                .values()
                .any(|p| p.can_request() && p.flights.is_empty())
            && self.peers.values().any(|p| {
                p.silent(now)
                    && p.flights
                        .values()
                        .any(|f| f.ready_to_duplicate(now, p.pipeline.backup_delay(true)))
            })
            && !self.has_sendable_work()
    }

    // Choked-only pieces still matter to group rotation, but don't
    // prevent an idle connection from backing up another request.
    fn has_sendable_work(&mut self) -> bool {
        self.refresh();
        !self.ready.is_empty()
            && self.peers.values_mut().any(|p| {
                p.flights.len() < p.window()
                    && p.next_rank(&self.ready, &self.priorities, &self.availability)
                        .is_some()
            })
    }

    // Even with fresh work, a proven fast peer may finish a stalled
    // piece. Limit this exception to one duplicate across the torrent,
    // with at most one search per peer per quarter second. The first
    // valid reply wins using the normal cancel and receipt machinery.
    fn rescue_tail(&mut self, peer: usize, now: u64, priority: u8) -> Option<(usize, Request)> {
        let target = self.peers.get_mut(&peer)?;
        if self.copies != 0
            || self.disk_busy
            || now < target.rescue_after
            || !target.unchoked
            || !target.pipeline.responsive()
            || now.saturating_sub(target.last_reply_ms?) > ENDGAME_DELAY_MS
        {
            return None;
        }
        target.rescue_after = now.saturating_add(ENDGAME_DELAY_MS);
        if !target.timely(now) || self.has_buffer_wait() {
            return None;
        }
        let target = &self.peers[&peer];
        let (other, block, _) = self
            .peers
            .iter()
            .filter(|&(&id, p)| id != peer && p.silent(now))
            .flat_map(|(&id, p)| {
                let delay = p.pipeline.backup_delay(true);
                p.flights.iter().filter_map(move |(&block, f)| {
                    (f.ready_to_duplicate(now, delay) && target.offers(block.index))
                        .then_some((id, block, f.sent))
                })
            })
            .filter(|(_, b, _)| {
                self.priorities[b.index as usize] <= priority
                    && self.piece(b.index).last_block_pending()
            })
            .min_by_key(|&(_, _, sent)| sent)?;
        let original = self.peers.get_mut(&other)?.flights.get_mut(&block)?;
        original.other = Some(peer);
        Some((other, original.ticket))
    }

    fn duplicate(&mut self, peer: usize, now: u64) -> Option<(usize, Request)> {
        let large = self.outstanding > ENDGAME_BLOCKS;
        if large && (self.disk_busy || self.has_buffer_wait() || !self.peers[&peer].timely(now)) {
            return None;
        }
        // Avoid walking large flight tables while another peer still has
        // useful fresh work. Choked-only pieces do not block recovery.
        if self.has_sendable_work() {
            return None;
        }
        let target = &self.peers[&peer];
        let (other, i, original) = self
            .peers
            .iter()
            .filter(|&(&id, p)| id != peer && p.buffer_wait.is_none())
            .filter(|(_, p)| {
                !large
                    || (p.silent(now)
                        && (p.lost_probe || !p.flights.values().any(|f| f.other.is_some())))
            })
            .flat_map(|(&id, p)| {
                let delay = p.pipeline.backup_delay(large);
                p.flights.iter().filter_map(move |(&i, f)| {
                    (target.offers(i.index) && f.ready_to_duplicate(now, delay))
                        .then_some((id, i, f))
                })
            })
            .min_by_key(|(_, _, f)| f.sent)?;
        // A cancellation opens a slot on a stalled sender. Don't let it
        // monopolize the only backup of another stalled range while a
        // responsive source is available. Preserve the two-peer fallback.
        let index = original.ticket.block.index;
        if !self.peers[&peer].timely(now)
            && self
                .peers
                .values()
                .any(|p| p.can_request() && p.offers(index) && p.timely(now))
        {
            return None;
        }
        let f = self.peers.get_mut(&other)?.flights.get_mut(&i)?;
        f.other = Some(peer);
        Some((other, f.ticket))
    }

    /// Only a complete reply to a live request can pause this connection.
    /// Unsolicited frames cannot buy a peer more time.
    pub(crate) fn begin_buffer_wait(&mut self, peer: usize, block: Block, now_ms: u64) {
        if let Some(p) = self.peers.get_mut(&peer)
            && p.buffer_wait.is_none()
            && (p.flights.contains_key(&block) || p.retired.contains_key(&block))
        {
            p.buffer_wait = Some((block, now_ms));
            p.pipeline.end_startup();
            self.buffer_waits = self.buffer_waits.saturating_add(1);
        }
    }

    pub(crate) fn has_buffer_wait(&self) -> bool {
        self.peers.values().any(|p| p.buffer_wait.is_some())
    }

    /// Authorize exactly one disk write. If a second copy was pending,
    /// return the losing peer to which the caller should send CANCEL.
    /// BEP 3 identifies replies only by connection and range. A reissued
    /// identical request on the same socket still needs a full piece check.
    pub fn accept(&mut self, peer: usize, block: Block) -> Option<(Request, Option<usize>)> {
        self.accept_at(peer, block, None)
    }

    pub(crate) fn accept_at(
        &mut self,
        peer: usize,
        block: Block,
        now_ms: Option<u64>,
    ) -> Option<(Request, Option<usize>)> {
        let p = self.peers.get_mut(&peer)?;
        // Resume even if an endgame copy already won and removed the
        // reservation. Keep each request's original age and remaining time.
        if let Some((waiting, since)) = p.buffer_wait
            && waiting == block
        {
            p.buffer_wait = None;
            let delay = now_ms.unwrap_or(since).saturating_sub(since);
            for f in p.flights.values_mut() {
                f.sent = f.sent.saturating_add(delay);
                f.deadline = f.deadline.saturating_add(delay);
            }
            for deadline in p.retired.values_mut() {
                *deadline = deadline.saturating_add(delay);
            }
        }
        let f = p.remove(block)?;
        p.backup_after = 0;
        p.lost_probe = false;
        if let Some(other) = f.other {
            self.copies -= 1;
            let loser = self.peers.get_mut(&other)?;
            let copy = loser.remove(block).expect("endgame flight");
            if f.backup {
                loser.lost_probe = true;
            }
            if let Some(now) = now_ms {
                loser.backup_after = now.saturating_add(ENDGAME_DELAY_MS);
            }
            if loser.require_replies {
                loser.retired.extend([copy.receipt()]);
            }
        }
        self.outstanding -= 1;
        let piece = self.pieces[block.index as usize].as_mut()?;
        let winner = piece.receive_from(f.ticket, block, peer as u64)?;
        if let Some(now) = now_ms {
            let p = self.peers.get_mut(&peer)?;
            p.last_reply_ms = Some(now);
            let elapsed = now.saturating_sub(f.sent);
            p.delivered(now, elapsed, block.len);
            if block.len == BLOCK_SIZE {
                self.replies = self.replies.saturating_add(1);
                self.reply_time_ms = self.reply_time_ms.saturating_add(elapsed);
            }
        }
        Some((winner, f.other))
    }

    /// Include choked sources here. A temporary CHOKE should not cause a
    /// whole group to be torn down while its peers have needed pieces.
    pub(crate) fn has_unrequested_work(&mut self) -> bool {
        self.refresh();
        !self.ready.is_empty()
    }

    pub(crate) fn has_requests(&self) -> bool {
        self.outstanding > 0
    }

    pub fn in_flight(&self, peer: usize) -> usize {
        self.peers.get(&peer).map_or(0, |p| p.flights.len())
    }

    pub(crate) fn totals(&self) -> RequestActivity {
        RequestActivity {
            full_replies: self.replies,
            reply_time_ms: self.reply_time_ms,
            buffer_waits: self.buffer_waits,
            ..Default::default()
        }
    }

    // Sample on the slow reporting tick, never enumerate all requests on
    // each received block. Endgame copies count towards only one piece.
    pub(crate) fn activity(&self, now: u64, pending: usize) -> RequestActivity {
        let mut sample = RequestActivity {
            disk_jobs: pending as u32,
            ..self.totals()
        };
        let mut pieces = HashSet::new();
        for p in self.peers.values() {
            sample.unchoked_peers += u32::from(p.unchoked);
            sample.buffer_wait_peers += u32::from(p.buffer_wait.is_some());
            sample.recent_senders += u32::from(
                p.last_reply_ms
                    .is_some_and(|t| now.saturating_sub(t) < 5000),
            );
            if !p.flights.is_empty() {
                sample.requesting_peers += 1;
                sample.reqq_full_peers +=
                    u32::from(p.request_limit.is_some_and(|l| p.flights.len() >= l));
                pieces.extend(p.flights.keys().map(|b| b.index));
            }
        }
        sample.pieces_in_flight = pieces.len() as u32;
        sample
    }

    /// No implicit reassignment. Disconnect these peers before scheduling
    /// again so that late responses cannot consume the next attempt.
    pub fn expired(&self, now_ms: u64) -> Vec<usize> {
        self.peers
            .iter()
            .filter(|(_, p)| p.buffer_wait.is_none())
            .filter_map(|(&id, p)| {
                (p.flights.values().any(|f| now_ms >= f.deadline)
                    || p.retired.values().any(|&deadline| now_ms >= deadline))
                .then_some(id)
            })
            .collect()
    }

    /// Drop network work immediately. Disk operations must still drain.
    pub fn stop(&mut self) {
        self.stopped = true;
        self.peers.clear();
        self.ready.clear();
        self.partial.clear();
        self.dirty.clear();
        self.outstanding = 0;
        self.copies = 0;
        for piece in self.pieces.iter_mut().flatten() {
            piece.stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pieces::BLOCK_SIZE;

    fn connected(len: u32) -> Picker {
        let mut picker = Picker::new(vec![Some(Piece::new(1, 0, len, len).unwrap())]);
        for id in 0..2 {
            picker.update(id, &[true]);
            picker.unchoke(id);
        }
        picker
    }

    #[test]
    fn activity_distinguishes_unchoked_senders_reqq_and_buffer_waits() {
        let mut p = connected(8 * BLOCK_SIZE);
        p.unchoke(2);
        p.request_limit(0, 1);
        let b = p.next(0, 5, 1000).unwrap();
        let other = p.next(1, 10, 1000).unwrap();
        let first = p.activity(20, 2);
        assert_eq!(first.unchoked_peers, 3);
        assert_eq!(first.requesting_peers, 2);
        assert_eq!(first.reqq_full_peers, 1);
        assert_eq!(first.pieces_in_flight, 1);
        assert_eq!(first.disk_jobs, 2);
        assert_eq!(first.recent_senders, 0);
        assert_eq!(first.full_replies, 0);
        p.begin_buffer_wait(0, b, 25);
        assert_eq!(p.activity(30, 0).buffer_wait_peers, 1);
        p.accept_at(1, other, Some(50)).unwrap();
        p.accept_at(0, b, Some(325)).unwrap();
        let second = p.activity(400, 0);
        assert_eq!(second.buffer_waits, 1);
        assert_eq!(second.buffer_wait_peers, 0);
        assert_eq!((second.full_replies, second.reply_time_ms), (2, 60));
        assert_eq!(second.recent_senders, 2);
        assert_eq!(second.pieces_in_flight, 0);
        p.disconnect(1);
        let third = p.activity(500, 0);
        assert_eq!(third.recent_senders, 1);
        assert_eq!((third.full_replies, third.reply_time_ms), (2, 60));
        assert_eq!(third.buffer_waits, 1);
        assert_eq!(p.activity(5325, 0).recent_senders, 0);
        let totals = p.totals();
        assert_eq!(totals.unchoked_peers, 0);
        assert_eq!(totals.buffer_waits, 1);
    }

    #[test]
    fn rejecting_one_copy_preserves_the_other_endgame_deadline() {
        for rejected in [0, 1] {
            let mut picker = connected(BLOCK_SIZE);
            picker.require_replies(0);
            picker.require_replies(1);
            let block = picker.next(0, 0, 1_000).unwrap();
            assert_eq!(picker.next(1, ENDGAME_DELAY_MS, 1_000), Some(block));
            assert!(picker.reject(rejected, block));
            assert!(!picker.reject(rejected, block));
            assert_eq!(picker.outstanding, 1);
            let survivor = 1 - rejected;
            let deadline = if survivor == 0 {
                1_000
            } else {
                1_000 + ENDGAME_DELAY_MS
            };
            assert!(picker.expired(deadline - 1).is_empty());
            assert_eq!(picker.expired(deadline), [survivor]);
            assert_eq!(picker.accept(survivor, block).unwrap().1, None);
            assert_eq!(picker.outstanding, 0);
        }
    }

    #[test]
    fn late_v2_replies_after_choke_and_cancel_cannot_consume_a_retry() {
        let mut picker = connected(BLOCK_SIZE);
        picker.require_replies(0);
        let block = picker.next(0, 0, 1_000).unwrap();
        picker.choke(0);
        picker.unchoke(0);
        assert!(picker.next(0, 1, 1_000).is_none());
        assert_eq!(picker.next(1, 1, 1_000), Some(block));
        assert!(!picker.reject(0, block));
        assert_eq!(picker.in_flight(1), 1);
        assert_eq!(picker.next(0, 1 + ENDGAME_DELAY_MS, 1_000), Some(block));
        let (ticket, cancel) = picker.accept(1, block).unwrap();
        assert_eq!(cancel, Some(0));
        let check = picker.piece_mut(0).written(ticket).unwrap();
        assert!(picker.piece_mut(0).checked(check, false));
        assert!(picker.next(0, 300, 1_000).is_none());
        assert!(picker.accept(0, block).is_none());
        assert_eq!(picker.next(0, 301, 1_000), Some(block));
        assert!(picker.reject(0, block));
        assert_eq!(picker.outstanding, 0);
    }

    #[test]
    fn missing_v2_terminal_reply_cannot_hold_an_unchoked_peer_forever() {
        let mut picker = connected(BLOCK_SIZE);
        picker.require_replies(0);
        picker.next(0, 0, 1_000).unwrap();
        picker.choke(0);
        picker.unchoke(0);
        assert!(!picker.has_requests());
        assert_eq!(picker.expired(2_000), [0]);
    }

    #[test]
    fn only_the_v2_peer_waits_for_a_terminal_reply_in_a_hybrid_swarm() {
        let mut picker = connected(BLOCK_SIZE);
        picker.require_replies(1);
        let block = picker.next(1, 0, 1_000).unwrap();
        picker.choke(1);
        picker.unchoke(1);
        assert_eq!(picker.next(0, 10, 1_000), Some(block));
        picker.choke(0);
        picker.unchoke(0);
        assert!(picker.next(1, 20, 1_000).is_none());
        assert_eq!(picker.next(0, 20, 1_000), Some(block));
        assert!(!picker.reject(1, block));
        assert_eq!(picker.in_flight(0), 1);
        assert!(picker.accept(0, block).is_some());
    }

    #[test]
    fn block_budget_wait_preserves_request_age_and_expires_a_silent_neighbor() {
        let mut picker = connected(4 * BLOCK_SIZE);
        let first = picker.next(0, 0, 1000).unwrap();
        picker.next(0, 10, 1000).unwrap();
        picker.next(1, 20, 1000).unwrap();
        picker.begin_buffer_wait(1, first, 40); // not requested from this peer
        assert!(!picker.has_buffer_wait());
        picker.begin_buffer_wait(0, first, 50);
        assert!(picker.has_buffer_wait());
        assert!(picker.next(0, 60, 1000).is_none());
        assert!(picker.expired(1019).is_empty());
        assert_eq!(picker.expired(1020), [1]);
        picker.disconnect(1);

        assert!(picker.expired(2050).is_empty());
        assert!(picker.accept_at(0, first, Some(2050)).is_some());
        assert!(!picker.has_buffer_wait());
        assert_eq!(picker.peers[&0].window(), WINDOW + 1);
        assert!(picker.next(0, 2050, 1000).is_some());
        assert!(picker.expired(3009).is_empty());
        assert_eq!(picker.expired(3010), [0]);
    }

    #[test]
    fn block_budget_wait_prevents_endgame_copies_until_disconnect() {
        let mut picker = connected(BLOCK_SIZE);
        let block = picker.next(0, 0, 1000).unwrap();
        picker.begin_buffer_wait(0, block, 10);
        assert!(picker.next(1, ENDGAME_DELAY_MS, 1000).is_none());
        picker.disconnect(0);
        assert!(!picker.has_buffer_wait());
        assert_eq!(picker.next(1, ENDGAME_DELAY_MS, 1000), Some(block));
    }

    #[test]
    fn block_budget_wait_resumes_after_a_lost_endgame_race() {
        let mut picker = connected(2 * BLOCK_SIZE);
        let head = picker.next(0, 0, 1000).unwrap();
        let tail = picker.next(0, 100, 1000).unwrap();
        assert_eq!(picker.next(1, ENDGAME_DELAY_MS, 1000), Some(head));
        picker.begin_buffer_wait(0, head, 300);
        assert_eq!(picker.accept_at(1, head, Some(310)).unwrap().1, Some(0));
        assert!(picker.next(1, 500, 1000).is_none());
        assert!(picker.expired(2300).is_empty());
        assert!(picker.accept_at(0, head, Some(2300)).is_none());
        assert!(!picker.has_buffer_wait());
        assert!(picker.next(1, 2349, 1000).is_none());
        assert_eq!(picker.next(1, 2350, 1000), Some(tail));
        assert_eq!(picker.expired(3100), [0]);
    }

    #[test]
    fn timely_replies_fill_the_pipeline_and_slow_replies_return_slots() {
        let mut picker = connected(256 * BLOCK_SIZE);
        let mut now = 0;
        for (window, delay) in [(8, 60), (16, 60), (32, 60), (64, 60), (0, 500), (8, 60)] {
            let requests: Vec<_> = std::iter::from_fn(|| picker.next(0, now, 1000)).collect();
            if delay == 500 {
                assert!(requests.len() > BASE_REQUESTS);
            } else {
                assert_eq!(requests.len(), window);
            }
            now += delay;
            for block in requests {
                let (ticket, cancel) = picker.accept_at(0, block, Some(now)).unwrap();
                assert!(cancel.is_none());
                assert!(picker.accept_at(0, block, Some(now)).is_none());
                assert!(picker.piece_mut(0).written(ticket).is_none());
            }
        }
        assert_eq!(picker.peers[&0].window(), 16);
        assert_eq!(picker.peers[&1].window(), WINDOW);
        picker.choke(0);
        picker.unchoke(0);
        assert_eq!(picker.peers[&0].window(), WINDOW);
    }

    #[test]
    fn synthetic_round_trips_grow_the_budget_only_with_full_block_deliveries() {
        for (rtt, limit, peak) in [
            (0, None, BASE_REQUESTS), // no elapsed time to measure a rate
            (60, None, MAX_REQUESTS),
            (100, Some(usize::MAX), MAX_REQUESTS),
            (200, None, MAX_REQUESTS),
            (200, Some(41), 41),
            (500, None, WINDOW),
        ] {
            let len = 256 * BLOCK_SIZE;
            let mut picker = Picker::new(
                (0..64)
                    .map(|i| Some(Piece::new(1, i, len, len).unwrap()))
                    .collect(),
            );
            picker.update(0, &[true; 64]);
            picker.unchoke(0);
            if let Some(reqq) = limit {
                picker.request_limit(0, reqq);
            }
            assert_eq!(picker.request_budget(), BASE_REQUESTS);
            let mut now = 0;
            let mut previous = WINDOW;
            for round in 0..18 {
                let issued: Vec<_> = std::iter::from_fn(|| picker.next(0, now, 25_000)).collect();
                assert!(issued.len() <= picker.request_budget());
                assert!(issued.len() <= peak);
                assert!(issued.len() <= 2 * previous);
                if round == 0 {
                    assert_eq!(issued.len(), WINDOW);
                }
                previous = issued.len();
                if previous == peak && round > 0 {
                    // A live REJECT drops the learned window, a late one does not.
                    let block = issued[0];
                    let stale = Block {
                        begin: block.begin + 1,
                        ..block
                    };
                    assert!(!picker.reject(0, stale));
                    assert_eq!(picker.peers[&0].window(), peak);
                    assert!(picker.reject(0, block));
                    assert_eq!(picker.peers[&0].window(), WINDOW);
                    break;
                }
                now += rtt;
                for block in issued.into_iter().rev() {
                    let (ticket, _) = picker.accept_at(0, block, Some(now)).unwrap();
                    let piece = picker.piece_mut(block.index);
                    if let Some(check) = piece.written(ticket) {
                        assert!(piece.checked(check, true));
                    }
                }
            }
            assert_eq!(previous, peak, "rtt={rtt} reqq={limit:?}");
            picker.choke(0);
            assert_eq!(picker.request_budget(), BASE_REQUESTS);
            assert!(!picker.has_requests());
        }
    }

    #[test]
    fn a_local_buffer_wait_cannot_inflate_turnaround_and_a_short_reply_cannot_grow_the_window() {
        let mut picker = connected(BLOCK_SIZE + 1);
        let full = picker.next(0, 0, 1_000).unwrap();
        let tail = picker.next(0, 0, 1_000).unwrap();
        picker.begin_buffer_wait(0, full, 50);
        picker.accept_at(0, full, Some(450)).unwrap();
        picker.accept_at(0, tail, Some(451)).unwrap();
        assert_eq!(picker.peers[&0].pipeline.baseline_ms, Some(50));
        assert_eq!(picker.peers[&0].window(), WINDOW + 1);
        assert_eq!(picker.request_budget(), BASE_REQUESTS);
    }

    #[test]
    fn many_small_negotiated_windows_can_fill_a_large_pipe_together() {
        let mut picker = connected(256 * BLOCK_SIZE);
        for id in 0..32 {
            picker.update(id, &[true]);
            picker.unchoke(id);
            picker.request_limit(id, 8);
        }
        assert_eq!(picker.request_budget(), BASE_REQUESTS);
        for id in 0..32 {
            let b = picker.next(id, 0, 1000).unwrap();
            let (ticket, _) = picker.accept_at(id, b, Some(100)).unwrap();
            assert!(picker.piece_mut(0).written(ticket).is_none());
        }
        assert_eq!(picker.request_budget(), 32 * 8);
        for id in 0..32 {
            assert_eq!(picker.peers[&id].window(), 8);
            picker.choke(id);
        }
        assert_eq!(picker.request_budget(), BASE_REQUESTS);
    }

    #[test]
    fn smaller_remote_queue_drains_existing_requests_before_refill() {
        let mut picker = connected(32 * BLOCK_SIZE);
        let issued: Vec<_> = std::iter::from_fn(|| picker.next(0, 0, 1000)).collect();
        picker.request_limit(0, 2);
        for &block in &issued[..7] {
            assert!(picker.next(0, 1, 1000).is_none());
            assert!(picker.accept_at(0, block, Some(2)).is_some());
        }
        assert!(picker.next(0, 3, 1000).is_some());
        assert!(picker.next(0, 3, 1000).is_none());
        assert_eq!(picker.in_flight(0), 2);
        assert!(picker.accept_at(0, issued[7], Some(4)).is_some());
    }

    #[test]
    fn incremental_have_preserves_rarity_and_pending_requests() {
        let mut picker = Picker::new(
            (0..3)
                .map(|i| Some(Piece::new(1, i, 1, 1).unwrap()))
                .collect(),
        );
        picker.unchoke(0);
        picker.announce(0, 2);
        let block = picker.next(0, 0, 1000).unwrap();
        assert_eq!(block.index, 2);
        assert!(picker.next(0, 1, 1000).is_none());
        picker.announce(0, 0);
        picker.announce(0, 1);
        picker.announce(0, 1);
        picker.announce(1, 0);
        assert_eq!(picker.availability, [2, 1, 1]);
        assert_eq!(picker.next(0, 2, 1000).unwrap().index, 1);
        assert!(picker.accept(0, block).is_some());
    }

    #[test]
    fn unsent_short_tail_can_be_selected_again_without_disturbing_its_neighbor() {
        let mut picker = connected(BLOCK_SIZE + 13);
        let head = picker.next(0, 0, 1000).unwrap();
        let tail = picker.next(0, 1, 10).unwrap();
        assert_eq!(tail.len, 13);
        picker.withdraw(0, tail);
        assert_eq!(picker.in_flight(0), 1);
        assert!(picker.expired(11).is_empty());
        assert!(picker.accept(0, tail).is_none());
        assert_eq!(picker.next(1, 12, 1000), Some(tail));
        let (first, cancel) = picker.accept(0, head).unwrap();
        assert!(cancel.is_none());
        assert!(picker.piece_mut(0).written(first).is_none());
        let (last, cancel) = picker.accept(1, tail).unwrap();
        assert!(cancel.is_none());
        assert!(picker.piece_mut(0).written(last).is_some());
        assert_eq!(picker.outstanding, 0);
    }

    #[test]
    fn unsent_endgame_copy_preserves_the_original_ticket_and_deadline() {
        let mut picker = connected(BLOCK_SIZE);
        let block = picker.next(0, 0, 1000).unwrap();
        assert_eq!(picker.next(1, ENDGAME_DELAY_MS, 10), Some(block));
        picker.withdraw(1, block);
        assert_eq!(picker.in_flight(1), 0);
        assert_eq!(picker.outstanding, 1);
        assert!(picker.accept(1, block).is_none());
        assert!(picker.expired(999).is_empty());
        assert_eq!(picker.expired(1000), [0]);
        let (ticket, cancel) = picker.accept(0, block).unwrap();
        assert!(cancel.is_none());
        assert!(picker.piece_mut(0).written(ticket).is_some());
        assert_eq!(picker.outstanding, 0);
    }
}
