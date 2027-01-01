//! BEP 16 for new connections to a fully checked, authorized public seed.
//! No second copy of the payload is needed. A peer first sees an empty map,
//! then one HAVE. Prefer pieces without another assignment or a known copy.
use super::codec::Event;
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

// A single receiver cannot demonstrate redistribution. Bound its wait,
// and also make progress when the second peer hides redundant HAVEs.
const PROPAGATION: Duration = Duration::from_secs(30);

#[derive(Debug, Default, Clone)]
struct Piece {
    copies: usize,
    assigned: usize,
    reports: u64,
}

#[derive(Debug)]
struct Swarm {
    pieces: Vec<Piece>,
    cursor: usize,
    peers: usize,
}

#[derive(Debug, Clone)]
pub(super) struct Seeder(Arc<Mutex<Swarm>>);

impl Seeder {
    pub(super) fn new(count: usize) -> Self {
        Self(Arc::new(Mutex::new(Swarm {
            pieces: vec![Piece::default(); count],
            cursor: 0,
            peers: 0,
        })))
    }

    pub(super) fn join(&self) -> Peer {
        let mut swarm = self.0.lock().unwrap();
        swarm.peers += 1;
        let count = swarm.pieces.len();
        Peer {
            seed: self.clone(),
            have: vec![false; count],
            missing: count,
            current: None,
        }
    }
}

struct Offer {
    index: u32,
    received: Option<(Instant, u64)>,
}

pub(super) struct Peer {
    seed: Seeder,
    have: Vec<bool>,
    missing: usize,
    current: Option<Offer>,
}

impl Peer {
    pub(super) fn allows(&self, index: u32) -> bool {
        self.current.as_ref().is_some_and(|p| p.index == index)
    }

    // Only validated wire messages update the map. One peer cannot
    // manufacture evidence of propagation by repeating its own HAVE.
    pub(super) fn observe(&mut self, frame: &Event<'_>) {
        match frame {
            Event::Have(i) => {
                let index = *i as usize;
                if std::mem::replace(&mut self.have[index], true) {
                    return;
                }
                self.missing -= 1;
                let mut swarm = self.seed.0.lock().unwrap();
                let piece = &mut swarm.pieces[index];
                piece.copies += 1;
                piece.reports += 1;
                if let Some(offer) = &mut self.current
                    && offer.index == *i
                {
                    offer.received = Some((Instant::now(), piece.reports));
                }
            }
            Event::Bitfield(bits) => {
                let mut swarm = self.seed.0.lock().unwrap();
                for (i, &present) in bits.iter().enumerate() {
                    if present && !std::mem::replace(&mut self.have[i], true) {
                        swarm.pieces[i].copies += 1;
                        self.missing -= 1;
                    }
                }
            }
            _ => {}
        }
    }

    pub(super) fn next(&mut self, now: Instant) -> Option<u32> {
        let mut swarm = self.seed.0.lock().unwrap();
        if let Some(offer) = &self.current {
            let i = offer.index as usize;
            if !self.have[i] {
                return None;
            }
            // An initial bitfield can cross our first HAVE. In that case
            // there was nothing for us to send. Choose another immediately.
            if let Some((at, before)) = offer.received
                && swarm.peers > 1
                && swarm.pieces[i].reports == before
                && now.saturating_duration_since(at) < PROPAGATION
            {
                return None;
            }
            swarm.pieces[i].assigned -= 1;
            self.current = None;
        }
        if self.missing == 0 {
            return None;
        }
        let count = self.have.len();
        let rank = |i: usize| {
            let p = &swarm.pieces[i];
            (p.assigned, p.copies)
        };
        let mut best = None;
        for i in (swarm.cursor..count).chain(0..swarm.cursor) {
            if !self.have[i] && best.is_none_or(|old| rank(i) < rank(old)) {
                best = Some(i);
                if rank(i) == (0, 0) {
                    break;
                }
            }
        }
        let i = best?;
        swarm.cursor = (i + 1) % count;
        swarm.pieces[i].assigned += 1;
        self.current = Some(Offer {
            index: i as u32,
            received: None,
        });
        Some(i as u32)
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let mut swarm = self.seed.0.lock().unwrap();
        swarm.peers -= 1;
        if let Some(offer) = &self.current {
            swarm.pieces[offer.index as usize].assigned -= 1;
        }
        for (&have, p) in self.have.iter().zip(&mut swarm.pieces) {
            if have {
                p.copies -= 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_second_peer_can_confirm_redistribution() {
        let swarm = Seeder::new(4);
        let mut a = swarm.join();
        let mut b = swarm.join();
        let now = Instant::now();
        assert_eq!(a.next(now), Some(0));
        assert_eq!(b.next(now), Some(1));
        assert!(a.allows(0));
        assert!(!a.allows(1));
        assert_eq!(a.next(now + PROPAGATION), None);
        a.observe(&Event::Have(0));
        a.observe(&Event::Have(0));
        assert_eq!(a.next(now), None);
        b.observe(&Event::Have(0));
        assert_eq!(a.next(now), Some(2));
        assert!(!a.allows(0));
        a.observe(&Event::Have(2));
        assert_eq!(a.next(Instant::now() + PROPAGATION), Some(3));
        drop(b);
        a.observe(&Event::Have(3));
        assert_eq!(a.next(now), Some(1));
    }

    #[test]
    fn crossing_bitfield_and_disconnect_release_assignments() {
        let swarm = Seeder::new(3);
        let mut a = swarm.join();
        let mut b = swarm.join();
        let now = Instant::now();
        assert_eq!(a.next(now), Some(0));
        a.observe(&Event::Bitfield(vec![true, false, false]));
        assert_eq!(a.next(now), Some(1));
        assert_eq!(b.next(now), Some(2));
        drop(a);
        drop(b);
        let book = swarm.0.lock().unwrap();
        assert_eq!(book.peers, 0);
        assert!(book.pieces.iter().all(|p| p.assigned == 0 && p.copies == 0));
    }
}
