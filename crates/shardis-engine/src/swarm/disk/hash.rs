//! At most one hash in flight per disk owner. The scoped worker only sees
//! immutable metadata and an already-filled, budgeted piece. The disk owner
//! consumes the result before publishing either operation in queue order.
use std::{
    io,
    sync::{
        LazyLock,
        mpsc::{self, Receiver, SyncSender},
    },
    thread,
    time::{Duration, Instant},
};

use tokio::sync::Semaphore;

use super::super::{PieceLog, verify_disk};
use super::{Buffer, Clock, Target, V1};
use crate::wire::memory::{Lease, PieceCache};

pub(super) const LARGE: u32 = 512 * 1024;
struct Policy {
    slots: Semaphore,
    bytes_per_microsecond: u32,
}

static POLICY: LazyLock<Policy> = LazyLock::new(|| {
    let cpus = thread::available_parallelism().map_or(1, usize::from);
    Policy {
        slots: Semaphore::new(cpus.saturating_sub(1).min(2)),
        bytes_per_microsecond: 256,
    }
});

type Check<'a> = (u32, Lease<'a>, Option<PieceLog>);

struct Worker<'a> {
    jobs: SyncSender<Check<'a>>,
    results: Receiver<io::Result<bool>>,
}

pub(super) struct Pipeline<'a, 'env> {
    scope: &'a thread::Scope<'a, 'env>,
    meta: V1<'a>,
    scratch: Option<&'a PieceCache>,
    policy: &'a Policy,
    worker: Option<Worker<'a>>,
}

pub(super) fn scratch(buffer: &Buffer<'_>) -> Option<PieceCache> {
    match buffer {
        Buffer::Disk(cache) => Some(cache.scratch()),
        Buffer::Snapshot(_) => None,
    }
}

impl<'a, 'env> Pipeline<'a, 'env> {
    pub(super) fn new(
        scope: &'a thread::Scope<'a, 'env>,
        meta: V1<'a>,
        scratch: Option<&'a PieceCache>,
    ) -> Self {
        Self {
            scope,
            meta,
            scratch,
            policy: &POLICY,
            worker: None,
        }
    }

    fn spawn(&self) -> Option<Worker<'a>> {
        let permit = self.policy.slots.try_acquire().ok()?;
        // A rendezvous makes retirement atomic with handoff: the sender
        // either gets the bytes back or knows the worker accepted them.
        let (jobs, input) = mpsc::sync_channel::<Check<'a>>(0);
        let (output, results) = mpsc::sync_channel(1);
        let meta = self.meta;
        thread::Builder::new()
            .name("shardis-hash".into())
            .spawn_scoped(self.scope, move || {
                let _permit = permit;
                // Do not monopolize a worker while a swarm waits for peers.
                while let Ok((index, bytes, live)) = input.recv_timeout(Duration::from_millis(100))
                {
                    let result = verify_disk(meta, index, bytes, live);
                    if output.send(result).is_err() {
                        break;
                    }
                }
            })
            .ok()?;
        Some(Worker { jobs, results })
    }

    // Only the caller knows which operations are independent. If the
    // speculative path is unavailable, leave that work in its usual place.
    pub(super) fn check(
        &mut self,
        index: u32,
        storage: &mut Target<'_>,
        buffer: &mut Buffer<'_>,
        clock: &Clock<'_>,
        independent: impl FnOnce(&mut Target<'_>, &mut Buffer<'_>),
    ) -> io::Result<bool> {
        let len = self.meta.piece_len(index)?;
        let Some(mut bytes) = self
            .scratch
            .filter(|_| {
                len >= LARGE
                    && (self.worker.is_some() || self.policy.slots.available_permits() != 0)
            })
            .and_then(|cache| cache.try_spare(len as usize))
        else {
            return buffer.read_check(self.meta, index, storage, clock);
        };
        clock.check()?;
        let start = Instant::now();
        let live = storage.read(self.meta.piece_offset(index), &mut bytes)?;
        clock.check()?;
        // A slow read dominates the checksum. Avoid extra threads for
        // cold disks, absent data and small pieces.
        if start.elapsed()
            >= Duration::from_micros(u64::from(len / self.policy.bytes_per_microsecond))
        {
            return verify_disk(self.meta, index, bytes, live);
        }
        if self.worker.is_none() {
            self.worker = self.spawn();
        }
        let Some(worker) = &self.worker else {
            return verify_disk(self.meta, index, bytes, live);
        };
        if let Err(mpsc::SendError((_, bytes, live))) = worker.jobs.send((index, bytes, live)) {
            // The helper may have retired while the disk owner was idle.
            self.worker = None;
            return verify_disk(self.meta, index, bytes, live);
        }
        independent(storage, buffer);
        // The owner checks Stop before publishing, after retaining any
        // real I/O failure from the independent operation.
        worker
            .results
            .recv()
            .map_err(|_| io::Error::other("hash worker stopped"))?
    }
}

#[cfg(test)]
#[path = "hash_tests.rs"]
mod tests;
