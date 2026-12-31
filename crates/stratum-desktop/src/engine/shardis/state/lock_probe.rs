//! Per-session counters for the ignored loopback comparison. Ordinary tests
//! use the same blocking acquisition as the application.
use std::{
    sync::{
        Mutex, MutexGuard, OnceLock, TryLockError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use super::{Budget, Limits};

#[derive(Default)]
pub(super) struct Probe {
    slow_path: OnceLock<bool>,
    acquisitions: AtomicUsize,
    conflicts: AtomicUsize,
    wait_ns: AtomicU64,
}

impl Probe {
    pub(super) fn force_slow_path(&self) -> bool {
        self.slow_path.get() == Some(&true)
    }

    pub(super) fn acquire<'a>(&self, down: &'a Mutex<Budget>) -> MutexGuard<'a, Budget> {
        if self.slow_path.get().is_none() {
            return down.lock().unwrap();
        }
        self.acquisitions.fetch_add(1, Ordering::Relaxed);
        match down.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => {
                self.conflicts.fetch_add(1, Ordering::Relaxed);
                // Time only the fallback after an observed conflict. This
                // includes scheduling delay and is independent of rate waits.
                let start = Instant::now();
                let guard = down.lock().unwrap();
                self.wait_ns
                    .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                guard
            }
            Err(TryLockError::Poisoned(err)) => panic!("{err}"),
        }
    }
}

impl Limits {
    // Configure once, before starting the first job on this shared budget.
    pub(in crate::engine::shardis) fn track_request_locks(&self, slow_path: bool) {
        self.probe.slow_path.set(slow_path).unwrap();
    }

    pub(in crate::engine::shardis) fn request_locks(&self) -> (usize, usize, Duration) {
        (
            self.probe.acquisitions.load(Ordering::Relaxed),
            self.probe.conflicts.load(Ordering::Relaxed),
            Duration::from_nanos(self.probe.wait_ns.load(Ordering::Relaxed)),
        )
    }
}
