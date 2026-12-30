//! Per-client memory for whole pieces and queued block payloads. Keep these
//! pools independent: a disk Check must be able to run even when all the
//! block tokens belong to Writes queued behind it.
use std::{
    collections::VecDeque,
    io,
    ops::{Deref, DerefMut},
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};
use tokio::sync::Semaphore;

use super::PieceLog;
use crate::pieces::BLOCK_SIZE;

#[path = "wire_memory/blocks.rs"]
mod blocks;
pub(super) use blocks::Payload;

#[path = "wire_memory/reads.rs"]
mod reads;
pub(super) use reads::SharedReads;

const MIB: usize = 1024 * 1024;
const PIECE_POOL_BYTES: usize = 16 * MIB;
const _: () = assert!(super::MAX_V1_PIECE_SIZE as usize <= PIECE_POOL_BYTES);

/// Share one budget between the client's disk transfers via
/// [`Monitor::memory_budget`](crate::network::Monitor::memory_budget).
/// At most 16 MiB of checked pieces (including idle upload copies) and
/// 4 MiB of received blocks including up to 512 KiB of idle buffers. This is
/// not an RSS limit. Socket frames, metadata and snapshots are separate.
#[derive(Clone, Debug)]
pub struct MemoryBudget {
    pieces: Arc<Mutex<Pool>>,
    pub(crate) blocks: Arc<Semaphore>,
    spares: Arc<Mutex<blocks::Spares>>,
}

impl Default for MemoryBudget {
    fn default() -> Self {
        Self::new(PIECE_POOL_BYTES, 4 * MIB / BLOCK_SIZE as usize)
    }
}

impl MemoryBudget {
    fn new(piece_bytes: usize, block_slots: usize) -> Self {
        Self {
            pieces: Arc::new(Mutex::new(Pool {
                limit: piece_bytes,
                ..Pool::default()
            })),
            blocks: Arc::new(Semaphore::new(block_slots)),
            spares: Arc::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(piece_bytes: usize, block_slots: usize) -> Self {
        Self::new(piece_bytes, block_slots)
    }

    pub(super) fn cache(&self) -> PieceCache {
        PieceCache {
            pool: self.pieces.clone(),
            owner: Arc::default(),
        }
    }
}

#[derive(Default)]
struct Pool {
    limit: usize,
    bytes: usize,
    idle: VecDeque<CopyBuffer>,
    waiting: VecDeque<Arc<Condvar>>,
    readers: VecDeque<reads::Waiter>,
}

// Avoid dumping cached file data into debug logs.
impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool")
            .field("limit", &self.limit)
            .field("bytes", &self.bytes)
            .field("idle", &self.idle.len())
            .field("waiting", &self.waiting.len())
            .finish()
    }
}

#[derive(Default)]
enum Content {
    #[default]
    Scratch,
    Peer(u32),
    // A protected, verified copy from the disk worker or a live upload.
    // The session identity prevents cross-job and cross-run reuse.
    Download(PieceLog, u32),
}

struct CopyBuffer {
    owner: Arc<Condvar>,
    content: Content,
    bytes: Box<[u8]>,
}

impl Pool {
    fn take(&mut self, owner: &Arc<Condvar>) -> Option<CopyBuffer> {
        let i = self
            .idle
            .iter()
            .position(|b| Arc::ptr_eq(&b.owner, owner))?;
        self.idle.remove(i)
    }

    fn wake(&self) {
        if let Some(next) = self.waiting.front() {
            next.notify_one();
        }
    }
}

// One owner per worker, connection or active protected read. Only copies
// explicitly marked for the same live session can change owners.
pub(super) struct PieceCache {
    pool: Arc<Mutex<Pool>>,
    owner: Arc<Condvar>,
}

impl PieceCache {
    // A private copy cannot outlive a transition to shared reads. The
    // file may lose protection again while this connection remains open.
    pub(super) fn clear(&mut self) {
        let mut pool = self.pool.lock().unwrap();
        if let Some(old) = pool.take(&self.owner) {
            pool.bytes -= old.bytes.len();
            pool.wake();
        }
    }

    // A hint only: another owner may evict the idle copy before acquire.
    pub(super) fn is_cached(&self, index: u32) -> bool {
        self.pool.lock().unwrap().idle.iter().any(|copy| {
            Arc::ptr_eq(&copy.owner, &self.owner)
                && matches!(copy.content, Content::Peer(i) if i == index)
        })
    }

    // Move one idle protected buffer to the active reader. Recheck
    // both eligibility and ownership after the host callback, which must
    // never run under the pool lock. Other peers and waiters retain their
    // normal admission order. No new buffer, payload copy or pinned lease.
    pub(super) fn take_download(
        &mut self,
        live: &PieceLog,
        index: u32,
        size: usize,
        protected: impl FnOnce() -> bool,
    ) -> bool {
        let eligible = |b: &CopyBuffer| {
            b.bytes.len() == size
                && matches!(&b.content, Content::Download(source, i)
                    if *i == index && live.same_session(source))
        };
        {
            let pool = self.pool.lock().unwrap();
            if !pool.waiting.is_empty() || !pool.idle.iter().any(eligible) {
                return false;
            }
        }
        if !live.contains(index) || !protected() {
            return false;
        }
        let mut pool = self.pool.lock().unwrap();
        if !pool.waiting.is_empty() {
            return false;
        }
        let Some(i) = pool.idle.iter().position(eligible) else {
            return false;
        };
        let mut copy = pool.idle.remove(i).unwrap();
        if let Some(mut old) = pool.take(&self.owner) {
            // Return a usable scratch buffer to the disk owner in exchange.
            old.owner = copy.owner;
            old.content = Content::Scratch;
            pool.idle.push_back(old);
        }
        copy.owner = self.owner.clone();
        copy.content = Content::Peer(index);
        pool.idle.push_back(copy);
        true
    }

    pub(super) fn revoke_downloads(&self, live: &PieceLog) {
        let mut pool = self.pool.lock().unwrap();
        pool.revoke_reads(live);
        for b in &mut pool.idle {
            if matches!(&b.content, Content::Download(source, _) if live.same_session(source)) {
                b.content = Content::Scratch;
            }
        }
    }

    // A separate owner lets a scoped hash worker borrow a second buffer
    // without borrowing the disk worker's primary cache.
    pub(super) fn scratch(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            owner: Arc::default(),
        }
    }

    // Speculative hashing may only consume spare capacity. Never queue,
    // evict someone else's checked copy or pass a waiting reader.
    pub(super) fn try_spare(&self, size: usize) -> Option<Lease<'_>> {
        let mut pool = self.pool.try_lock().ok()?;
        if !pool.waiting.is_empty() || size > pool.limit / 2 {
            return None;
        }
        let copy = match pool.take(&self.owner) {
            Some(copy) if copy.bytes.len() == size => copy,
            previous => {
                if let Some(old) = previous {
                    pool.bytes -= old.bytes.len();
                    drop(old);
                }
                // This shared borrow can cross a channel. Do not issue
                // another lease while the first one still owns a buffer.
                if Arc::strong_count(&self.owner) != 1 || pool.bytes > pool.limit - size {
                    return None;
                }
                let owner = self.owner.clone();
                pool.bytes += size;
                drop(pool);
                CopyBuffer {
                    owner,
                    content: Content::Scratch,
                    bytes: vec![0; size].into_boxed_slice(),
                }
            }
        };
        Some(Lease { cache: self, copy })
    }

    // Optional scratch space for joining queued writes. Only borrow our
    // own idle scan buffer. Never evict another owner or get ahead of a
    // queued reader. A busy pool simply means writing individual blocks.
    pub(super) fn try_reuse(&mut self) -> Option<Lease<'_>> {
        let mut pool = self.pool.try_lock().ok()?;
        if !pool.waiting.is_empty() {
            return None;
        }
        let copy = pool.take(&self.owner)?;
        drop(pool);
        Some(Lease { cache: self, copy })
    }

    // Only the synchronous disk and upload workers may wait here. No mutex
    // is held across allocation, disk I/O, hashing, callbacks or network I/O.
    pub(super) fn acquire(
        &mut self,
        size: usize,
        check: impl Fn() -> io::Result<()>,
    ) -> io::Result<Lease<'_>> {
        let mut pool = self.pool.lock().unwrap();
        if size > pool.limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "piece exceeds buffer budget",
            ));
        }
        pool.waiting.push_back(self.owner.clone());
        loop {
            // Only local atomic stop flags and monotonic deadlines.
            if let Err(error) = check() {
                pool.waiting.retain(|w| !Arc::ptr_eq(w, &self.owner));
                pool.wake();
                return Err(error);
            }
            if pool
                .waiting
                .front()
                .is_some_and(|w| Arc::ptr_eq(w, &self.owner))
            {
                let mut hit = pool.take(&self.owner);
                if let Some(previous) = &hit
                    && previous.bytes.len() != size
                {
                    pool.bytes -= previous.bytes.len();
                    hit = None;
                }
                while hit.is_none() && pool.bytes > pool.limit - size {
                    let Some(old) = pool.idle.pop_front() else {
                        break;
                    };
                    pool.bytes -= old.bytes.len();
                }
                if hit.is_some() || pool.bytes <= pool.limit - size {
                    if hit.is_none() {
                        pool.bytes += size;
                    }
                    pool.waiting.pop_front();
                    pool.wake();
                    drop(pool);
                    let copy = hit.unwrap_or_else(|| CopyBuffer {
                        owner: self.owner.clone(),
                        content: Content::Scratch,
                        bytes: vec![0; size].into_boxed_slice(),
                    });
                    return Ok(Lease { cache: self, copy });
                }
            }
            pool = self
                .owner
                .wait_timeout(pool, Duration::from_millis(20))
                .unwrap()
                .0;
        }
    }
}

impl Drop for PieceCache {
    fn drop(&mut self) {
        self.clear();
    }
}

pub(super) struct Lease<'a> {
    cache: &'a PieceCache,
    copy: CopyBuffer,
}

impl Lease<'_> {
    pub(super) fn verified(&self) -> Option<u32> {
        match self.copy.content {
            Content::Peer(index) => Some(index),
            _ => None,
        }
    }

    pub(super) fn mark_verified(&mut self, index: u32) {
        self.copy.content = Content::Peer(index);
    }

    pub(super) fn mark_download(&mut self, live: PieceLog, index: u32) {
        self.copy.content = Content::Download(live, index);
    }
}

impl Deref for Lease<'_> {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        &self.copy.bytes
    }
}

impl DerefMut for Lease<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.copy.content = Content::Scratch;
        &mut self.copy.bytes
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut pool = self.cache.pool.lock().unwrap();
        pool.idle.push_back(CopyBuffer {
            owner: self.copy.owner.clone(),
            content: std::mem::take(&mut self.copy.content),
            bytes: std::mem::take(&mut self.copy.bytes),
        });
        pool.wake();
    }
}

#[cfg(test)]
#[path = "wire_memory_tests.rs"]
mod tests;
