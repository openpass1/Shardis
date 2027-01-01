//! The caller's thread is the sole disk executor. A scoped network thread
//! cannot outlive this run, even on a write failure or cancellation.

#[path = "disk/hash.rs"]
mod hash;
#[path = "disk/scan.rs"]
mod scan;
pub(super) use scan::scan;

use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::mpsc::{self as sync, SyncSender},
    thread,
    time::{Duration, Instant},
};

use tokio::{runtime::Builder, sync::mpsc};

use super::{Buffer, Clock, Progress, V1, session::Session};
use crate::{
    pieces::{Check, Request},
    storage::{FileIo, Layout, Storage},
};

// One credit covers a queued operation, the running operation or a completion
// still waiting to be processed. The network stops reading events at this cap.
pub(super) const CAPACITY: usize = 16;

// Host callbacks run exclusively on the caller's disk thread. Neither the
// network runtime nor its pending messages can retain the host's storage.
pub(super) enum Target<'a> {
    Files(Storage),
    Host {
        live: Option<&'a crate::wire::PieceLog>,
        layout: &'a Layout,
        io: &'a dyn FileIo,
        progress: Progress,
        report: &'a mut dyn FnMut(&Progress),
    },
}

impl<'a> Target<'a> {
    pub(super) fn resume(&self, meta: V1<'_>) -> Option<&'a [bool]> {
        match self {
            Self::Host {
                live: Some(_),
                io,
                layout,
                ..
            } => io.resume_map()?.for_layout(layout, meta),
            _ => None,
        }
    }

    pub(super) fn selected(&self, offset: u64, len: u32) -> io::Result<u32> {
        match self {
            Self::Files(storage) => Ok(storage.selected(offset, len)),
            Self::Host { layout, .. } => layout.selected(offset, len, |_, _| {}),
        }
    }

    // A read-back may be passed to one uploader only while its full
    // storage range stays protected. Scans, resume maps and snapshots
    // never supply upload buffers. The checksum must still pass.
    pub(super) fn read(
        &mut self,
        offset: u64,
        buf: &mut [u8],
    ) -> io::Result<Option<crate::wire::PieceLog>> {
        match self {
            Self::Files(storage) => {
                storage.read(offset, buf)?;
                Ok(None)
            }
            Self::Host {
                layout,
                io,
                live,
                progress,
                ..
            } => {
                let protected = live.filter(|_| {
                    !progress.checking && layout.protects_upload(*io, offset, buf.len())
                });
                layout.read(*io, offset, buf)?;
                Ok(protected.cloned())
            }
        }
    }

    // With no hash in flight this also reaches the speculative buffer.
    fn revoke_downloads(&self, buffer: &Buffer<'_>) {
        if let (
            Self::Host {
                live: Some(log), ..
            },
            Buffer::Disk(cache),
        ) = (self, buffer)
        {
            cache.revoke_downloads(log);
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Files(storage) => storage.write(offset, data),
            Self::Host { layout, io, .. } => layout.write(*io, offset, data),
        }
    }

    pub(super) fn checked(&mut self, meta: V1<'_>, index: u32, valid: bool) -> io::Result<()> {
        let Self::Host {
            live,
            layout,
            progress,
            report,
            ..
        } = self
        else {
            return Ok(());
        };
        let present = &mut progress.have[index as usize];
        if *present {
            return Ok(());
        }
        // The layout visits selected spans in increasing file order.
        let mut files = 0..0;
        let bytes = layout.selected(
            meta.piece_offset(index),
            meta.piece_len(index)?,
            |id, size| {
                if valid {
                    progress.file_progress[id] += size;
                    if files.is_empty() {
                        files.start = id;
                    }
                    files.end = id + 1;
                }
            },
        )?;
        if progress.checking {
            progress.checked_bytes += u64::from(bytes);
        }
        if valid {
            *present = true;
            progress.verified_bytes += u64::from(bytes);
            progress.verified_piece_bytes += u64::from(meta.piece_len(index)?);
        }
        progress.change = (valid && !progress.checking).then_some((index, files));
        report(progress);
        // Only a successful full-piece hash may publish availability.
        // The !present guard above keeps this append-only log bounded by
        // the torrent's piece count, including across peer group changes.
        if valid && let Some(live) = live {
            live.push(index);
        }
        Ok(())
    }

    pub(super) fn checked_all(&mut self) {
        if let Self::Host {
            progress, report, ..
        } = self
        {
            progress.checking = false;
            progress.change = None;
            report(progress);
        }
    }

    pub(super) fn finish(&mut self, read_only: bool) -> io::Result<()> {
        match self {
            Self::Files(storage) if read_only => storage.validate_complete(),
            Self::Files(storage) => storage.finish(),
            // The desktop finalizes each file under its own close barrier.
            Self::Host { .. } => Ok(()),
        }
    }
}

enum Job {
    Revalidate,
    Write(Request, crate::wire::net::Payload),
    Check(Check),
}

pub(super) enum Done {
    Revalidated,
    Written(Request),
    Checked(Check, bool),
}

pub(super) struct Queue {
    jobs: SyncSender<Job>,
    reports: mpsc::Receiver<io::Result<Done>>,
    pending: usize,
}

// Returning an operation to this mailbox does not return its credit. The
// coordinator releases it only when the corresponding report is consumed.
struct Worker {
    jobs: sync::Receiver<Job>,
    reports: mpsc::Sender<io::Result<Done>>,
}

// Stop can close the network receiver before it consumes a disk failure.
struct DiskExit(Option<io::Error>);

impl DiskExit {
    fn finish(self, network: io::Result<()>) -> io::Result<()> {
        if let Some(error) = self.0
            && network
                .as_ref()
                .is_err_and(|e| e.kind() == io::ErrorKind::Interrupted)
        {
            return Err(error);
        }
        network
    }
}

fn channel() -> (Queue, Worker) {
    let (writer, jobs) = sync::sync_channel(CAPACITY);
    let (reports, reader) = mpsc::channel(CAPACITY);
    let queue = Queue {
        jobs: writer,
        reports: reader,
        pending: 0,
    };
    (queue, Worker { jobs, reports })
}

impl Queue {
    #[cfg(test)]
    pub(super) fn with_test_worker<T>(f: impl FnOnce(&mut Self) -> T) -> T {
        let (mut queue, _worker) = channel();
        f(&mut queue)
    }

    pub fn pending(&self) -> usize {
        self.pending
    }

    fn send(&mut self, job: Job) -> io::Result<()> {
        self.jobs
            .try_send(job)
            .map_err(|_| io::Error::other("disk queue unavailable"))?;
        self.pending += 1;
        Ok(())
    }

    pub fn write(&mut self, req: Request, data: crate::wire::net::Payload) -> io::Result<()> {
        self.send(Job::Write(req, data))
    }

    pub fn check(&mut self, check: Check) -> io::Result<()> {
        self.send(Job::Check(check))
    }

    pub async fn revalidate(&mut self) -> io::Result<()> {
        if self.pending != 0 {
            return Err(io::Error::other("pending disk jobs before reconnect"));
        }
        self.send(Job::Revalidate)?;
        match self.next().await? {
            Done::Revalidated => Ok(()),
            _ => Err(io::Error::other(
                "stale disk acknowledgement during reconnect",
            )),
        }
    }

    pub async fn next(&mut self) -> io::Result<Done> {
        let result = self
            .reports
            .recv()
            .await
            .ok_or_else(|| io::Error::other("disk worker stopped"))?;
        self.pending -= 1;
        result
    }
}

fn execute(
    clock: &Clock<'_>,
    meta: V1<'_>,
    job: Job,
    storage: &mut Target<'_>,
    buffer: &mut Buffer<'_>,
) -> io::Result<Done> {
    match job {
        Job::Revalidate => {
            storage.revoke_downloads(buffer);
            if let Target::Host { layout, io, .. } = storage {
                layout.validate(meta.full_hash(), meta.length, *io)?;
                io.validate_cached()?;
            }
            Ok(Done::Revalidated)
        }
        Job::Write(req, data) => {
            storage.write(meta.offset(req.block), data.as_slice())?;
            Ok(Done::Written(req))
        }
        Job::Check(check) => {
            let valid = buffer.read_check(meta, check.index(), storage, clock)?;
            Ok(Done::Checked(check, valid))
        }
    }
}

// Keep all payloads and their permits until the single host write returns.
// Look only at the ready prefix, preserving order across gaps, retries,
// checks and reconnect barriers. Never wait for the next block.
fn join_writes(
    meta: V1<'_>,
    jobs: &VecDeque<Job>,
    storage: &mut Target<'_>,
    buffer: &mut Buffer<'_>,
) -> io::Result<usize> {
    let (Some(Job::Write(first, _)), Buffer::Disk(cache)) = (jobs.front(), buffer) else {
        return Ok(0);
    };
    let Some(mut scratch) = cache.try_reuse() else {
        return Ok(0);
    };
    let mut len = 0;
    let mut count = 0;
    for job in jobs {
        let Job::Write(req, payload) = job else { break };
        let block = req.block;
        if block.index != first.block.index
            || block.begin != first.block.begin + len as u32
            || block.len as usize != payload.as_slice().len()
            || len + block.len as usize > scratch.len()
        {
            break;
        }
        len += block.len as usize;
        count += 1;
    }
    if count < 2 {
        return Ok(0);
    }
    let mut cursor = 0;
    for job in jobs.iter().take(count) {
        let Job::Write(_, payload) = job else {
            unreachable!()
        };
        let bytes = payload.as_slice();
        scratch[cursor..cursor + bytes.len()].copy_from_slice(bytes);
        cursor += bytes.len();
    }
    storage.write(meta.offset(first.block), &scratch[..len])?;
    Ok(count)
}

// Copying blocks is counterproductive on a fast cached volume. A single
// stall (opening a file, for example) should not change the policy. Only
// time completed write operations, never network waits or verification.
#[derive(Default)]
struct WriteCost(u8);

impl WriteCost {
    fn observe(&mut self, elapsed: Duration) {
        if elapsed >= Duration::from_micros(250) {
            self.0 = (self.0 + 1).min(5);
        } else {
            self.0 = self.0.saturating_sub(1);
        }
    }

    fn join(&self) -> bool {
        self.0 >= 2
    }
}

impl Worker {
    fn work(
        &self,
        clock: &Clock<'_>,
        meta: V1<'_>,
        storage: &mut Target<'_>,
        buffer: &mut Buffer<'_>,
        cost: WriteCost,
    ) -> DiskExit {
        let scratch = hash::scratch(buffer);
        thread::scope(|scope| {
            let mut pipeline = hash::Pipeline::new(scope, meta, scratch.as_ref());
            self.process(clock, meta, storage, buffer, cost, &mut pipeline)
        })
    }

    fn process(
        &self,
        clock: &Clock<'_>,
        meta: V1<'_>,
        storage: &mut Target<'_>,
        buffer: &mut Buffer<'_>,
        mut cost: WriteCost,
        pipeline: &mut hash::Pipeline<'_, '_>,
    ) -> DiskExit {
        let join = matches!(storage, Target::Host { io, .. } if io.coalesce_writes());
        let mut ready = VecDeque::with_capacity(CAPACITY);
        loop {
            if ready.is_empty() {
                let Ok(job) = self.jobs.recv() else { break };
                ready.push_back(job);
            }
            if self.reports.is_closed() {
                break;
            }
            let result = clock.check().and_then(|_| {
                let start =
                    (join && matches!(ready.front(), Some(Job::Write(..)))).then(Instant::now);
                if let Some(start) = start
                    && cost.join()
                {
                    ready.extend(self.jobs.try_iter().take(CAPACITY - ready.len()));
                    if ready.len() >= 2 {
                        let written = join_writes(meta, &ready, storage, buffer)?;
                        if written != 0 {
                            cost.observe(start.elapsed());
                            clock.check()?;
                            // One credit and one original ticket per block.
                            for job in ready.drain(..written) {
                                let Job::Write(req, _) = job else {
                                    unreachable!()
                                };
                                self.report(Done::Written(req))?;
                            }
                            return Ok(());
                        }
                    }
                }
                let job = ready.pop_front().unwrap();
                let mut writes = Vec::new();
                let mut write_error = None;
                let done = if let Job::Check(check) = job
                    && meta.piece_size >= hash::LARGE
                    && matches!(buffer, Buffer::Disk(_))
                    && !cost.join()
                {
                    // Never wait on the network with a piece lease. Only
                    // overlap the independent write prefix already enqueued.
                    ready.extend(self.jobs.try_iter().take(CAPACITY - 1 - ready.len()));
                    let independent = |job: &Job| {
                        matches!(job, Job::Write(req, _)
                        if req.block.index != check.index())
                    };
                    let valid = if ready.front().is_some_and(independent) {
                        let prefix = |storage: &mut Target<'_>, buffer: &mut Buffer<'_>| {
                            while ready.front().is_some_and(independent)
                                && !self.reports.is_closed()
                                && clock.check().is_ok()
                            {
                                let start = Instant::now();
                                let job = ready.pop_front().unwrap();
                                let result = execute(clock, meta, job, storage, buffer);
                                if join {
                                    cost.observe(start.elapsed());
                                }
                                match result {
                                    Ok(done) => writes.push(done),
                                    Err(error) => {
                                        write_error = Some(error);
                                        break;
                                    }
                                }
                                if cost.join() {
                                    break;
                                }
                            }
                        };
                        pipeline.check(check.index(), storage, buffer, clock, prefix)?
                    } else {
                        buffer.read_check(meta, check.index(), storage, clock)?
                    };
                    Done::Checked(check, valid)
                } else {
                    execute(clock, meta, job, storage, buffer)?
                };
                if let Some(start) = start {
                    cost.observe(start.elapsed());
                }
                if write_error.is_some() {
                    storage.revoke_downloads(buffer);
                }
                // Preserve both ticket order and write errors across a hash.
                let published = std::iter::once(done).chain(writes).try_for_each(|done| {
                    clock.check()?;
                    if let Done::Checked(check, true) = &done
                        && !self.reports.is_closed()
                    {
                        storage.checked(meta, check.index(), true)?;
                    }
                    self.report(done)
                });
                write_error.map_or(published, Err)
            });
            if let Err(error) = result {
                storage.revoke_downloads(buffer);
                let retained = (!matches!(
                    error.kind(),
                    io::ErrorKind::Interrupted | io::ErrorKind::TimedOut
                ))
                .then(|| io::Error::new(error.kind(), error.to_string()));
                let _ = self.reports.try_send(Err(error));
                return DiskExit(retained);
            }
        }
        DiskExit(None)
    }

    fn report(&self, done: Done) -> io::Result<()> {
        self.reports.try_send(Ok(done)).map_err(|err| match err {
            mpsc::error::TrySendError::Closed(_) => io::ErrorKind::Interrupted.into(),
            mpsc::error::TrySendError::Full(_) => io::Error::other("disk report unavailable"),
        })
    }
}

pub(super) fn run(
    meta: V1<'_>,
    clock: &Clock<'_>,
    peers: &[SocketAddr],
    session: &mut Session<'_>,
    storage: &mut Target<'_>,
    buffer: &mut Buffer<'_>,
) -> io::Result<()> {
    let (queue, worker) = channel();
    thread::scope(|scope| {
        let network = thread::Builder::new()
            .name("shardis-swarm".into())
            .spawn_scoped(scope, move || {
                let runtime = Builder::new_current_thread().enable_all().build()?;
                runtime.block_on(session.run(&meta, clock, peers, queue))?;
                if let Some(active) = &mut session.active {
                    // The single-thread reactor is now paused. The caller
                    // resumes it only after successful disk finalization
                    // and the host's decision to continue seeding.
                    active.runtime = Some(runtime);
                }
                Ok(())
            })?;
        let disk = worker.work(clock, meta, storage, buffer, WriteCost::default());
        // A successful completion queued just before a write failure can
        // still enqueue its hash check. Keep jobs open until the network
        // consumes the real error instead of seeing a disconnected queue.
        drop(worker.reports);
        disk.finish(
            network
                .join()
                .map_err(|_| io::Error::other("network thread failed"))?,
        )
    })
}

#[cfg(test)]
#[path = "pressure.rs"]
mod pressure;

#[cfg(test)]
#[path = "joined.rs"]
mod joined;
