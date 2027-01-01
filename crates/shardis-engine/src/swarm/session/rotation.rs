//! Refresh retired sockets in an otherwise useful group. The scheduler
//! owns the slot; queued events and accepted data belong to a connection.
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};

use super::super::{MAX_PEERS, extend_candidates};
use super::{Clock, Event, Peer, Session, V1, invalid, mpsc};
use crate::network::Scope;

const BATCH: usize = 8;
const COOLDOWN: Duration = Duration::from_secs(10);
const REDIAL_INTERVAL: Duration = Duration::from_secs(2);

#[cfg(test)]
#[path = "redial_tests.rs"]
mod redial_tests;

pub(super) type Recent = VecDeque<(Instant, SocketAddr)>;
type Retry = (usize, SocketAddr);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Origin {
    Single(usize, SocketAddr),
    Mixed,
}

#[derive(Clone, Copy)]
pub(super) struct Redial {
    due: Instant,
    refresh: Instant,
    delay: Duration,
}

impl Peer {
    // Keep the backoff across a successful handshake. Only a useful block
    // resets it, so a connection that immediately drops cannot spin.
    pub(super) fn schedule_redial(&mut self, reason: &io::Error, now: Instant) {
        use io::ErrorKind::*;
        use librqbit_utp::Error as UtpError;
        // On a dedicated µTP socket an ICMP port-unreachable response can
        // stop the dispatcher before connect() observes its own timeout.
        // Do not generalize this to arbitrary Other or protocol errors.
        let kind = if !self.connected && reason.kind() == Other {
            match reason.get_ref().and_then(|e| e.downcast_ref::<UtpError>()) {
                Some(UtpError::DispatcherDead) => ConnectionAborted,
                Some(UtpError::ErrorSendingSyn(e)) => e.kind(),
                _ => Other,
            }
        } else {
            reason.kind()
        };
        self.redial = (!self.incoming
            && matches!(
                kind,
                ConnectionRefused
                    | ConnectionReset
                    | ConnectionAborted
                    | TimedOut
                    | HostUnreachable
                    | NetworkUnreachable
                    | BrokenPipe
                    | UnexpectedEof
                    | NotConnected
            ))
        .then(|| {
            let delay = self
                .redial
                .map_or(COOLDOWN, |r| (r.delay * 2).min(Duration::from_secs(300)));
            Redial {
                due: now + delay,
                refresh: now + COOLDOWN,
                delay,
            }
        });
    }
}

impl Session<'_> {
    pub(super) fn live_slot(&self, token: usize) -> Option<usize> {
        let id = token % MAX_PEERS;
        let peer = self.peers.get(id)?;
        (!peer.closed && peer.token == token).then_some(id)
    }

    pub(super) fn contributed(&mut self, id: usize, index: u32) {
        let source = Origin::Single(self.peers[id].token, self.stats.addresses[id]);
        let origin = self.contributors.entry(index).or_insert(source);
        if *origin != source {
            *origin = Origin::Mixed;
        }
    }

    pub(super) fn corrupt(&mut self, token: usize, address: SocketAddr) {
        if let Some(monitor) = &self.network.monitor {
            monitor.corrupt(address);
        }
        // A later peer can already own this slot when a checksum arrives.
        if let Some(id) = self.live_slot(token) {
            self.disconnect(id, invalid("corrupt piece"));
        } else if let Some(peer) = self.peers.get_mut(token % MAX_PEERS)
            && peer.token == token
        {
            peer.redial = None;
        }
    }

    pub(super) fn refill_slots(
        &mut self,
        clock: &Clock<'_>,
        meta: &V1<'_>,
        sender: &mpsc::Sender<(usize, Event)>,
    ) -> io::Result<bool> {
        if self.network.monitor.is_none() && self.spare_pex.is_empty() {
            return Ok(false);
        }
        // A peer with no pieces can omit BITFIELD indefinitely. A choked
        // source for an isolated piece is also hidden from the picker.
        // Keep those sockets for later HAVEs/UNCHOKEs without stranding
        // the closed slots. Fully exhausted groups still follow backoff
        // and revalidation before a full rotation.
        let free = MAX_PEERS - self.peers.len();
        if free == 0
            && !self.picker.has_requests()
            && !self.picker.has_unrequested_work()
            && !self.peers.iter().any(|peer| {
                peer.connected
                    && (peer.have.is_empty()
                        || self.isolated.keys().any(|&i| peer.have[i as usize]))
            })
        {
            return Ok(false);
        }
        let tokens: Vec<_> = if free > 0 {
            (self.peers.len()..MAX_PEERS).take(BATCH).collect()
        } else {
            self.peers[self.next_slot..]
                .iter()
                .chain(&self.peers[..self.next_slot])
                .filter(|p| p.closed && p.task.is_finished())
                .filter_map(|p| p.token.checked_add(MAX_PEERS))
                .take(BATCH)
                .collect()
        };
        if tokens.is_empty() {
            return Ok(false);
        }
        let (accepted, pex, retry) = self.replacement_batch(meta, tokens.len());
        clock.check()?;
        if accepted.is_empty() {
            let Some((token, addr)) = retry else {
                return Ok(false);
            };
            let id = token % MAX_PEERS;
            let backoff = if self.stats.addresses[id] == addr {
                self.peers[id].redial
            } else {
                self.stats.addresses[id] = addr;
                self.stats.by_peer[id] = 0;
                None
            };
            self.attach(token, meta, sender);
            self.peers[id].redial = backoff;
            return Ok(true);
        }
        for (addr, token) in accepted.into_iter().zip(tokens) {
            let id = token % MAX_PEERS;
            if free > 0 {
                self.stats.addresses.push(addr);
                self.stats.by_peer.push(0);
            } else {
                self.next_slot = (id + 1) % MAX_PEERS;
                self.recent
                    .push_back((Instant::now(), self.stats.addresses[id]));
                self.stats.addresses[id] = addr;
                self.stats.by_peer[id] = 0;
            }
            self.attach(token, meta, sender);
        }
        if pex > 0
            && let Some(monitor) = &self.network.monitor
        {
            monitor.pex_added(pex);
        }
        Ok(true)
    }

    // Reopen at most one exclusion in the host's discovery poll. A public
    // peer may restart on a different port during the old endpoint's backoff.
    // Never use a peer's inbound source port or a pending checksum as a
    // reason to trust a replacement. Rotate past withheld addresses too.
    fn redial_slot(&mut self, now: Instant) -> Option<usize> {
        if self
            .last_redial_poll
            .is_some_and(|last| now.duration_since(last) < REDIAL_INTERVAL)
            || !self.peers.iter().any(|p| p.connected)
        {
            return None;
        }
        let peer = self.peers[self.next_slot..]
            .iter()
            .chain(&self.peers[..self.next_slot])
            .find(|p| {
                p.closed
                    && !p.incoming
                    && p.redial.is_some_and(|r| {
                        r.due <= now || (self.network.scope == Scope::Public && r.refresh <= now)
                    })
                    && p.task.is_finished()
            })?;
        self.last_redial_poll = Some(now);
        let id = peer.token % MAX_PEERS;
        self.next_slot = (id + 1) % MAX_PEERS;
        // Let the disk settle a fully reserved piece before reusing its
        // sole source. With a missing block this very endpoint may be the
        // only way to complete it. Data from a new token makes it Mixed.
        if self.contributors.iter().any(|(&index, &origin)| {
            matches!(origin, Origin::Single(token, _) if token == peer.token)
                && !self.picker.piece(index).can_request()
        }) {
            return None;
        }
        Some(id)
    }

    pub(super) fn replacement_batch(
        &mut self,
        meta: &V1<'_>,
        count: usize,
    ) -> (Vec<SocketAddr>, usize, Option<Retry>) {
        let mut exclude = self.stats.addresses.clone();
        if let Some(d) = self.deferred.as_ref().filter(|d| d.active()) {
            exclude.extend_from_slice(&d.addresses);
        }
        // At most eight per 500 ms poll, retained for ten seconds. The
        // same exclusion list applies to host offers and our own checks.
        self.recent.retain(|(when, _)| when.elapsed() < COOLDOWN);
        exclude.extend(self.recent.iter().map(|&(_, addr)| addr));
        let mut accepted = Vec::new();
        let mut retry = None;
        if let Some(monitor) = self.network.monitor.clone() {
            let now = Instant::now();
            let offered = if let Some(id) = self.redial_slot(now) {
                let mut attempted = exclude.clone();
                let addr = attempted.remove(id);
                let offers = monitor.additional_candidates(&attempted, (count + 1).min(BATCH));
                let due = self.peers[id].redial.is_some_and(|r| r.due <= now);
                let scope = self.network.scope;
                if let Some(&next) = offers.iter().take(256).find(|&&a| {
                    let allowed = if a == addr {
                        due
                    } else {
                        meta.private_scope.is_none() && scope.same_peer(a, addr)
                    };
                    allowed
                        && !attempted.iter().any(|&other| scope.same_peer(other, a))
                        && self.network.check_peer(meta.private_scope, a).is_ok()
                        && monitor.allows_candidate(a)
                }) {
                    retry = self.peers[id]
                        .token
                        .checked_add(MAX_PEERS)
                        .map(|token| (token, next));
                }
                offers
            } else {
                monitor.additional_candidates(&exclude, count)
            };
            extend_candidates(meta, &self.network, &mut accepted, offered, count, &exclude);
        }
        let host = accepted.len();
        if host < count && self.network.pex && meta.private_scope.is_none() {
            extend_candidates(
                meta,
                &self.network,
                &mut accepted,
                std::mem::take(&mut self.spare_pex),
                count - host,
                &exclude,
            );
        }
        let pex = accepted.len() - host;
        (accepted, pex, retry)
    }
}
