//! Refresh retired sockets in an otherwise useful group. The scheduler
//! owns the slot; queued events and accepted data belong to a connection.
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};

use super::super::{MAX_PEERS, extend_candidates};
use super::{Clock, Event, Session, V1, invalid, mpsc};

const BATCH: usize = 8;
const COOLDOWN: Duration = Duration::from_secs(10);

pub(super) type Recent = VecDeque<(Instant, SocketAddr)>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Origin {
    Single(usize, SocketAddr),
    Mixed,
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
        }
    }

    pub(super) fn refill_closed(
        &mut self,
        clock: &Clock<'_>,
        meta: &V1<'_>,
        sender: &mpsc::Sender<(usize, Event)>,
    ) -> io::Result<()> {
        if self.network.monitor.is_none() && self.spare_pex.is_empty() {
            return Ok(());
        }
        // A peer with no pieces can omit BITFIELD indefinitely. A choked
        // source for an isolated piece is also hidden from the picker.
        // Keep those sockets for later HAVEs/UNCHOKEs without stranding
        // the closed slots. Fully exhausted groups still follow backoff
        // and revalidation before a full rotation.
        if !self.picker.has_requests()
            && !self.picker.has_unrequested_work()
            && !self.peers.iter().any(|peer| {
                peer.connected
                    && (peer.have.is_empty()
                        || self.isolated.keys().any(|&i| peer.have[i as usize]))
            })
        {
            return Ok(());
        }
        let tokens: Vec<_> = self.peers[self.next_slot..]
            .iter()
            .chain(&self.peers[..self.next_slot])
            .filter(|p| p.closed && p.task.is_finished())
            .filter_map(|p| p.token.checked_add(MAX_PEERS))
            .take(BATCH)
            .collect();
        if tokens.is_empty() {
            return Ok(());
        }
        let (accepted, pex) = self.replacement_batch(meta, tokens.len());
        clock.check()?;
        for (addr, token) in accepted.into_iter().zip(tokens) {
            let id = token % MAX_PEERS;
            self.next_slot = (id + 1) % MAX_PEERS;
            self.recent
                .push_back((Instant::now(), self.stats.addresses[id]));
            self.stats.addresses[id] = addr;
            self.stats.by_peer[id] = 0;
            self.attach(token, meta, sender);
        }
        if pex > 0
            && let Some(monitor) = &self.network.monitor
        {
            monitor.pex_added(pex);
        }
        Ok(())
    }

    pub(super) fn replacement_batch(
        &mut self,
        meta: &V1<'_>,
        count: usize,
    ) -> (Vec<SocketAddr>, usize) {
        let mut exclude = self.stats.addresses.clone();
        if let Some(d) = self.deferred.as_ref().filter(|d| d.active()) {
            exclude.extend_from_slice(&d.addresses);
        }
        // At most eight per 500 ms poll, retained for ten seconds. The
        // same exclusion list applies to host offers and our own checks.
        self.recent.retain(|(when, _)| when.elapsed() < COOLDOWN);
        exclude.extend(self.recent.iter().map(|&(_, addr)| addr));
        let mut accepted = Vec::new();
        if let Some(monitor) = &self.network.monitor {
            let offered = monitor.additional_candidates(&exclude, count);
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
        (accepted, pex)
    }
}
