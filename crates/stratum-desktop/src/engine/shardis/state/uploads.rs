//! Shared admission, upload pacing and quota for verifying cold pieces.
use super::{BLOCK_SIZE, Budget, State, UNITS_PER_BYTE};
use std::{
    collections::VecDeque,
    io,
    num::NonZeroU32,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const POLL: Duration = Duration::from_millis(20);

/// Never queue sockets or wait on a listener thread.
pub(super) struct Slots<const N: usize>(Arc<Semaphore>);

impl<const N: usize> Default for Slots<N> {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(N)))
    }
}

impl<const N: usize> Slots<N> {
    pub(super) fn acquire(&self) -> Option<OwnedSemaphorePermit> {
        self.0.clone().try_acquire_owned().ok()
    }

    pub(super) fn used(&self) -> u32 {
        (N - self.0.available_permits()) as u32
    }

    pub(super) fn is_full(&self) -> bool {
        self.0.available_permits() == 0
    }
}

#[test]
fn upload_pressure_tracks_both_limits_and_clears_on_release() {
    use super::{Monitor, Scope, seed::MAX_UPLOADS};

    let limits = Arc::default();
    let jobs: Vec<_> = (0..6)
        .map(|_| State::new(Scope::Loopback, Arc::clone(&limits), 1))
        .collect();
    let mut leases = Vec::new();
    for job in &jobs[..5] {
        for _ in 0..MAX_UPLOADS {
            assert!(!job.uploads_full());
            assert!(!jobs[5].uploads_full());
            leases.push(job.try_upload().unwrap());
        }
        assert!(job.uploads_full());
    }
    // The sixth job has no workers of its own.
    assert!(jobs[5].uploads_full());
    assert!(jobs[5].try_upload().is_none());
    let first = jobs[0].snapshot().unwrap().sources.unwrap();
    assert_eq!(first.upload_slots_used, MAX_UPLOADS as u32);
    assert_eq!(first.upload_grants, MAX_UPLOADS as u64);
    let waiting = jobs[5].snapshot().unwrap().sources.unwrap();
    assert!(waiting.session_uploads_full);
    assert_eq!((waiting.upload_slots_used, waiting.upload_busy), (0, 1));
    drop(leases.pop());
    assert!(jobs[0].uploads_full());
    assert!(!jobs[4].uploads_full());
    assert!(!jobs[5].uploads_full());
    drop(leases);
    assert!(jobs.iter().all(|job| !job.uploads_full()));
}

pub(super) struct Waiter {
    pub(super) wake: Arc<Condvar>,
    // All workers on this torrent use the same counter. Only the owner
    // of the queue mutex accesses it, including on an immediate grant.
    served: Arc<AtomicU64>,
}

#[derive(Default)]
pub(super) struct Queue<B> {
    pub(super) budget: B,
    pub(super) waiters: VecDeque<Waiter>,
    floor: u64,
}

impl<B> Queue<B> {
    // Least bytes granted per torrent, with FIFO ties (including peers
    // on the same torrent). At most one entry per active upload worker.
    fn next(&self) -> Option<&Waiter> {
        self.waiters
            .iter()
            .min_by_key(|w| w.served.load(Ordering::Relaxed))
    }

    pub(super) fn wake_front(&self) {
        if let Some(next) = self.next() {
            next.wake.notify_one();
        }
    }

    fn register(&mut self, served: &Arc<AtomicU64>) -> Arc<Condvar> {
        let wake = Arc::new(Condvar::new());
        self.waiters.push_back(Waiter {
            wake: wake.clone(),
            served: served.clone(),
        });
        wake
    }

    fn withdraw(&mut self, wake: &Arc<Condvar>) {
        self.waiters.retain(|w| !Arc::ptr_eq(&w.wake, wake));
        self.wake_front();
    }
}

impl Queue<Budget> {
    pub(super) fn set_rate(&mut self, rate: Option<NonZeroU32>, now: Instant) {
        if self.budget.rate != rate {
            self.budget.set(rate, now);
            self.wake_front();
        }
    }
}

trait Meter {
    /// Charge only on success. A pending request never reserves future work.
    fn grant_or_wait(&mut self, bytes: u32) -> Duration;
}

impl Meter for Budget {
    fn grant_or_wait(&mut self, bytes: u32) -> Duration {
        let delay = self.wait();
        if delay.is_zero() {
            self.charge(bytes);
        }
        delay
    }
}

// Limit the bytes read and hashed on misses independently of the payload
// sent. A cold read must fit into one burst even for the largest v1 piece.
const READ_BURST: u32 = 16 * 1024 * 1024;
const _: () = assert!(super::MAX_V1_PIECE_SIZE <= READ_BURST);
const READ_RATE: u128 = 128 * 1024 * 1024;
const FULL: u128 = READ_BURST as u128 * UNITS_PER_BYTE;

pub(super) struct ReadBudget {
    since: Instant,
    available: u128,
}

impl Default for ReadBudget {
    fn default() -> Self {
        Self {
            since: Instant::now(),
            available: FULL,
        }
    }
}

impl ReadBudget {
    fn request(&mut self, bytes: u32, now: Instant) -> Duration {
        let elapsed = now.saturating_duration_since(self.since);
        self.since = now;
        self.available = FULL.min(self.available + elapsed.as_nanos() * READ_RATE);
        let cost = u128::from(bytes) * UNITS_PER_BYTE;
        if self.available >= cost {
            self.available -= cost;
            Duration::ZERO
        } else {
            Duration::from_nanos((cost - self.available).div_ceil(READ_RATE) as u64)
        }
    }
}

impl Meter for ReadBudget {
    fn grant_or_wait(&mut self, bytes: u32) -> Duration {
        self.request(bytes, Instant::now())
    }
}

#[test]
fn verification_budget_bounds_cold_work_and_caps_idle_credit() {
    let mut budget = ReadBudget::default();
    let start = budget.since;
    let piece = 4 * 1024 * 1024;
    for _ in 0..4 {
        assert!(budget.request(piece, start).is_zero());
    }
    let delay = Duration::from_micros(31_250);
    assert_eq!(budget.request(piece, start), delay);
    let tick = Duration::from_nanos(1);
    assert_eq!(budget.request(piece, start + delay - tick), tick);
    assert!(budget.request(piece, start + delay).is_zero());
    let after_idle = start + Duration::from_secs(60);
    assert!(budget.request(READ_BURST, after_idle).is_zero());
    assert_eq!(budget.request(piece, after_idle), delay);
}

#[test]
fn peer_timeout_withdraws_an_ungranted_cache_miss() {
    use super::{Monitor, Scope};

    let job = State::new(Scope::Loopback, Arc::default(), 1);
    let queue = &job.limits.reads;
    {
        let mut q = queue.lock().unwrap();
        // No credit can accrue before the first wait. The peer deadline
        // expires as soon as the worker is registered.
        q.budget.available = 0;
        q.budget.since = Instant::now() + Duration::from_secs(60);
    }
    let result = job.before_upload_read(4 * 1024 * 1024, &|| {
        if queue.try_lock().unwrap().waiters.is_empty() {
            Ok(())
        } else {
            Err(io::ErrorKind::TimedOut.into())
        }
    });
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(job.read_service.load(Ordering::Relaxed), 0);
    assert!(queue.lock().unwrap().waiters.is_empty());
}

impl State {
    pub(super) fn reserve_send(&self, bytes: u32, cancelled: &dyn Fn() -> bool) -> io::Result<()> {
        self.wait_for(&self.limits.up, &self.upload_service, bytes, &|| {
            if cancelled() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            Ok(())
        })
    }

    pub(super) fn reserve_read(
        &self,
        bytes: u32,
        check: &dyn Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        if bytes > READ_BURST {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        // Even a tiny tail needs a disk operation and checksum setup.
        self.wait_for(
            &self.limits.reads,
            &self.read_service,
            bytes.max(BLOCK_SIZE),
            check,
        )
    }

    fn wait_for<B: Meter>(
        &self,
        queue: &Mutex<Queue<B>>,
        served: &Arc<AtomicU64>,
        bytes: u32,
        check: &dyn Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        let mut waiting = None;
        loop {
            // External checks can take other locks. Never invoke them
            // while holding a quota or waiting for the other queue.
            let result = check();
            let mut q = queue.lock().unwrap();
            let stopped = self.stopped();
            if result.is_err() || stopped || self.awaiting_seed.load(Ordering::Acquire) {
                if let Some(w) = waiting.take() {
                    q.withdraw(&w);
                }
                result?;
                if stopped {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                // Rejoin after scheduler authorization, without blocking
                // unrelated torrents. Cancellation also comes from disk.
                #[cfg(all(test, feature = "engine-lab"))]
                self.seed_wait_observed.store(true, Ordering::Release);
                drop(q);
                thread::sleep(POLL);
                continue;
            }

            if waiting.is_none() {
                // An idle or newly started torrent accrues no credit.
                served.fetch_max(q.floor, Ordering::Relaxed);
                if !q.waiters.is_empty() {
                    waiting = Some(q.register(served));
                }
            }
            let turn = match (&waiting, q.next()) {
                (Some(me), Some(next)) => Arc::ptr_eq(me, &next.wake),
                (None, None) => true,
                _ => false,
            };
            let delay = if turn {
                q.budget.grant_or_wait(bytes)
            } else {
                POLL
            };
            if delay.is_zero() {
                // Advance the virtual clock to the start of this grant.
                // A competing torrent can be behind by at most one block.
                q.floor = served.load(Ordering::Relaxed);
                // A rare swarm receives twice as many useful upload bytes
                // per fair turn. Charge the real bytes to both physical limits.
                let priority = Arc::ptr_eq(served, &self.upload_service)
                    && self.rules.rare
                    && self.seed_ready.load(Ordering::Acquire)
                    && self.rare_swarm.load(Ordering::Relaxed);
                let cost = if priority { bytes.div_ceil(2) } else { bytes };
                served.store(q.floor.saturating_add(u64::from(cost)), Ordering::Relaxed);
                if let Some(w) = waiting {
                    q.withdraw(&w);
                }
                return Ok(());
            }
            let wake = waiting.get_or_insert_with(|| q.register(served));
            if turn && delay <= POLL {
                // Preserve sub-tick sleeps for high rates on Windows.
                drop(q);
                thread::sleep(delay);
            } else {
                drop(wake.wait_timeout(q, delay.min(POLL)).unwrap());
            }
        }
    }
}
