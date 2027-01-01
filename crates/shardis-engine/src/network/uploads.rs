//! A single optimistic upload turn inside the existing sender limits.
//! Only peers that declared interest participate. Socket owners retain
//! their permits and perform CHOKE at a frame boundary.
use super::Monitor;
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const PERIOD: Duration = Duration::from_secs(30);
const HANDOFF: Duration = Duration::from_secs(5);

/// Share this schedule between torrents that use the same upload pool.
/// The host's `try_upload` still limits every actual grant, including
/// one-off metadata, Fast and hash responses.
#[derive(Clone, Default)]
pub struct UploadSlots(Arc<Mutex<Schedule>>);

struct Candidate {
    id: u64,
    task: usize,
    since: Instant,
    active: bool,
    total: u64,
    baseline: u64,
}

struct Handoff {
    outgoing: u64,
    incoming: u64,
    local: Option<usize>,
    until: Instant,
}

#[derive(Default)]
struct Schedule {
    next_id: u64,
    review: Option<Instant>,
    handoff: Option<Handoff>,
    peers: Vec<Candidate>,
}

impl Schedule {
    fn join(&mut self, task: usize, total: u64, now: Instant) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.review.get_or_insert(now + PERIOD);
        self.peers.push(Candidate {
            id,
            task,
            since: now,
            active: false,
            total,
            baseline: total,
        });
        id
    }

    fn remove(&mut self, id: u64) {
        self.peers.retain(|p| p.id != id);
        if self.handoff.as_ref().is_some_and(|h| h.incoming == id) {
            self.handoff = None;
        }
        if self.peers.is_empty() {
            self.review = None;
        }
    }

    fn rotate(&mut self, now: Instant) {
        if self.handoff.as_ref().is_some_and(|h| now >= h.until) {
            self.handoff = None;
        }
        if self.review.is_none_or(|at| at > now) {
            return;
        }
        self.review = Some(now + PERIOD);
        // Prefer the longest waiting interested peer. Reclaim a slot on
        // its own torrent when full locally, or across the pool at 40.
        let active = self.peers.iter().filter(|p| p.active).count();
        let waiting = self
            .peers
            .iter()
            .filter(|p| !p.active)
            .min_by_key(|p| (p.since, p.id));
        if let Some(waiting) = waiting {
            let local = self
                .peers
                .iter()
                .filter(|p| p.active && p.task == waiting.task)
                .count();
            if (local >= 8 || active >= 40)
                && let Some(slowest) = self
                    .peers
                    .iter()
                    .filter(|p| p.active && (local < 8 || p.task == waiting.task))
                    .min_by_key(|p| {
                        let elapsed = now.saturating_duration_since(p.since).min(PERIOD);
                        let bytes = u128::from(p.total.saturating_sub(p.baseline));
                        (
                            bytes * 1_000_000 / elapsed.as_micros().max(1),
                            p.since,
                            p.id,
                        )
                    })
            {
                self.handoff = Some(Handoff {
                    outgoing: slowest.id,
                    incoming: waiting.id,
                    local: (local >= 8).then_some(waiting.task),
                    until: now + HANDOFF,
                });
            }
        }
        for p in &mut self.peers {
            p.baseline = p.total;
        }
    }

    fn eligible(&mut self, id: u64, total: u64, active: bool, now: Instant) -> bool {
        let peer = self.peers.iter_mut().find(|p| p.id == id).unwrap();
        let task = peer.task;
        peer.total = total;
        if active != peer.active {
            peer.active = active;
            peer.since = now;
            peer.baseline = total;
        }
        self.rotate(now);
        if let Some(h) = &self.handoff {
            if h.incoming == id && active {
                self.handoff = None;
            } else if h.outgoing == id
                || (!active && h.incoming != id && h.local.is_none_or(|t| t == task))
            {
                return false;
            }
        }
        true
    }
}

pub(crate) struct Ticket {
    schedule: UploadSlots,
    id: u64,
    next: Instant,
}

impl Ticket {
    pub(crate) fn new(monitor: &Arc<dyn Monitor>, total: u64) -> Option<Self> {
        let schedule = monitor.upload_slots()?.clone();
        let now = Instant::now();
        // Network holds this monitor for the lifetime of the socket.
        // Cloned networks on the same torrent share its identity.
        let task = Arc::as_ptr(monitor).cast::<()>() as usize;
        let id = schedule.0.lock().unwrap().join(task, total, now);
        Some(Self {
            schedule,
            id,
            next: now,
        })
    }

    pub(crate) fn eligible(&mut self, active: bool, total: impl FnOnce() -> u64) -> bool {
        let now = Instant::now();
        if active && now < self.next {
            return true;
        }
        self.next = now + Duration::from_millis(250);
        let total = total();
        self.schedule
            .0
            .lock()
            .unwrap()
            .eligible(self.id, total, active, now)
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.schedule.0.lock().unwrap().remove(self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_review_retains_productive_senders_and_reserves_one_turn() {
        let start = Instant::now();
        let mut pool = Schedule::default();
        for i in 0..8 {
            let id = pool.join(1, 0, start);
            assert!(pool.eligible(id, 0, true, start));
            let amount = if i == 3 { 1 } else { 1000 };
            assert!(pool.eligible(id, amount, true, start + PERIOD / 2));
        }
        let first = pool.join(1, 0, start);
        let second = pool.join(1, 0, start);
        let other = pool.join(2, 0, start);
        let now = start + PERIOD;
        assert!(pool.eligible(3, 1, true, now - Duration::from_secs(1)));
        assert!(!pool.eligible(3, 1, true, now));
        assert!(pool.eligible(0, 1000, true, now));
        assert!(!pool.eligible(second, 0, false, now));
        assert!(pool.eligible(other, 0, false, now));
        assert!(pool.eligible(first, 0, false, now));
        pool.eligible(3, 1, false, now);
        assert!(pool.eligible(first, 0, true, now));
        assert!(pool.handoff.is_none());
        assert_eq!(pool.peers.iter().filter(|p| p.active).count(), 8);
    }

    #[test]
    fn global_review_admits_another_torrent_and_recovers_on_disconnect() {
        let start = Instant::now();
        let mut pool = Schedule::default();
        for i in 0..40 {
            let id = pool.join(i / 8, 0, start);
            assert!(pool.eligible(id, 0, true, start));
        }
        let waiting = pool.join(6, 0, start);
        let now = start + PERIOD;
        assert!(!pool.eligible(0, 0, true, now));
        assert!(pool.eligible(waiting, 0, false, now));
        pool.remove(waiting);
        assert!(pool.eligible(0, 0, true, now));
    }
}
