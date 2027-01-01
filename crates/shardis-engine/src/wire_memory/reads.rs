//! Serialize misses for one protected piece, never for a whole torrent.
//! An active reader borrows an ordinary cache owner. The session owns
//! the idle checked copies, so even the last peer may close immediately.
use super::{Arc, Condvar, Content, Duration, MemoryBudget, PieceCache, PieceLog, Pool, io};

// Bound metadata even if a torrent contains many tiny pieces. The pool's
// byte limit and normal eviction order still apply across all sessions.
// Accommodate interleaved small pieces (up to 2 MiB at 16 KiB each).
// The 16 MiB pool remains the hard limit, including all larger pieces.
const MAX_IDLE: usize = 128;

pub(in crate::wire) struct SharedReads {
    memory: MemoryBudget,
    owner: Arc<Condvar>,
}

pub(super) struct Waiter {
    signal: Arc<Condvar>,
    source: PieceLog,
    index: u32,
    revoked: bool,
}

impl Waiter {
    fn matches(&self, source: &PieceLog, index: u32) -> bool {
        self.index == index && self.source.same_session(source)
    }
}

impl Pool {
    pub(super) fn revoke_reads(&mut self, source: &PieceLog) {
        for reader in &mut self.readers {
            if source.same_session(&reader.source) {
                reader.revoked = true;
            }
        }
    }
}

pub(in crate::wire) struct ReadTurn<'a> {
    shared: &'a SharedReads,
    pub(in crate::wire) cache: PieceCache,
}

impl SharedReads {
    pub(in crate::wire) fn new(memory: MemoryBudget) -> Self {
        Self {
            memory,
            owner: Arc::default(),
        }
    }

    // Wait without a piece lease, a bandwidth reservation or a socket lock.
    // The wait is interruptible even if the current reader is inside FileIo.
    pub(in crate::wire) fn begin(
        &self,
        source: &PieceLog,
        index: u32,
        check: &dyn Fn() -> io::Result<()>,
    ) -> io::Result<ReadTurn<'_>> {
        let turn = ReadTurn {
            shared: self,
            cache: self.memory.cache(),
        };
        let signal = &turn.cache.owner;
        let mut pool = self.memory.pieces.lock().unwrap();
        pool.readers.push_back(Waiter {
            signal: signal.clone(),
            source: source.clone(),
            index,
            revoked: false,
        });
        drop(pool);
        loop {
            check()?;
            let mut pool = self.memory.pieces.lock().unwrap();
            let head = pool
                .readers
                .iter_mut()
                .find(|r| r.matches(source, index))
                .unwrap();
            if Arc::ptr_eq(&head.signal, signal) {
                // A waiting peer has no old data. Only a read already in
                // progress at a revalidation barrier must be discarded.
                head.revoked = false;
                drop(pool);
                return Ok(turn);
            }
            drop(
                signal
                    .wait_timeout(pool, Duration::from_millis(20))
                    .unwrap(),
            );
        }
    }
}

impl Drop for SharedReads {
    fn drop(&mut self) {
        let mut pool = self.memory.pieces.lock().unwrap();
        while let Some(copy) = pool.take(&self.owner) {
            pool.bytes -= copy.bytes.len();
        }
        pool.wake();
    }
}

impl ReadTurn<'_> {
    fn active<'a>(&self, pool: &'a Pool) -> io::Result<&'a Waiter> {
        let reader = pool
            .readers
            .iter()
            .find(|r| Arc::ptr_eq(&r.signal, &self.cache.owner))
            .unwrap();
        if reader.revoked {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(reader)
    }

    pub(in crate::wire) fn ensure_current(&self) -> io::Result<()> {
        let pool = self.cache.pool.lock().unwrap();
        self.active(&pool).map(|_| ())
    }

    // The lease was returned before publication. Eviction in between is a
    // normal miss for the next reader. Revalidation also cancels this result.
    pub(in crate::wire) fn publish(&self) -> io::Result<()> {
        let mut pool = self.cache.pool.lock().unwrap();
        let reader = self.active(&pool)?;
        let index = reader.index;
        let source = reader.source.clone();
        let Some(mut copy) = pool.take(&self.cache.owner) else {
            return Ok(());
        };
        if !matches!(copy.content, Content::Peer(i) if i == index) {
            pool.bytes -= copy.bytes.len();
            pool.wake();
            return Err(io::Error::other("upload copy was not verified"));
        }
        let owner = &self.shared.owner;
        let count = pool
            .idle
            .iter()
            .filter(|b| Arc::ptr_eq(&b.owner, owner))
            .count();
        if count >= MAX_IDLE {
            let old = pool.take(owner).unwrap();
            pool.bytes -= old.bytes.len();
            pool.wake();
        }
        copy.owner = owner.clone();
        copy.content = Content::Download(source, index);
        pool.idle.push_back(copy);
        Ok(())
    }
}

impl Drop for ReadTurn<'_> {
    fn drop(&mut self) {
        let mut pool = self.cache.pool.lock().unwrap();
        let pos = pool
            .readers
            .iter()
            .position(|r| Arc::ptr_eq(&r.signal, &self.cache.owner))
            .unwrap();
        let me = pool.readers.remove(pos).unwrap();
        let source = &me.source;
        if let Some(next) = pool.readers.iter().find(|r| r.matches(source, me.index)) {
            next.signal.notify_one();
        }
    }
}
