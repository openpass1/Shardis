//! A rolling repair in one five-torrent queue. The controller bounds each
//! step with a deadline and owns the temporary profile and engine lifetime.
use std::{
    io::{Seek, SeekFrom, Write},
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::{Arc, atomic::AtomicU64},
};

use shardis_engine::{metainfo::TorrentFile, network::Scope};
use stratum_core::Entry;
use tokio::net::TcpListener;

use super::super::{Limits, Phase, live_upload::await_tail_request};
use super::*;
use crate::metainfo::Meta;

const SIZE: u64 = (BLOCK + TAIL) as u64;

struct Job {
    key: String,
    hash: [u8; 20],
    path: PathBuf,
    data: Vec<u8>,
}

impl Job {
    // Resume moves the queue entry to the back. The original fixture order
    // stays fixed, even if the controller reopens the queue between cycles.
    fn entry<'a>(&self, engine: &'a Engine) -> Result<&'a Entry> {
        let entry = engine
            .queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == self.key)
            .context("missing soak torrent")?;
        if let Status::Failed(reason) = entry.status() {
            bail!("soak job {} failed: {reason}", self.key);
        }
        Ok(entry)
    }

    fn verify(&self) -> Result<()> {
        assert_available(&self.path)?;
        ensure!(fs::read(&self.path)? == self.data, "soak data mismatch");
        Ok(())
    }

    fn damage(&self, round: u64) -> Result<()> {
        self.verify()?;
        let offset = BLOCK + (round % TAIL as u64) as usize;
        let mut file = fs::OpenOptions::new().write(true).open(&self.path)?;
        file.seek(SeekFrom::Start(offset as u64))?;
        file.write_all(&[self.data[offset] ^ 1])?;
        file.sync_all()?;
        Ok(())
    }
}

struct Counters {
    run: RunId,
    downloaded: u64,
    uploaded: u64,
}

// No task, listener or session survives here when the controller restarts.
pub(super) struct Soak {
    jobs: Vec<Job>,
    completed: AtomicU64,
}

fn limits(engine: &Engine) -> Result<Arc<Limits>> {
    let Backend::Shardis(session) = &engine.backend else {
        bail!("soak requires Shardis");
    };
    ensure!(
        session.scope == Scope::Loopback,
        "loopback session required"
    );
    Ok(session.limits.clone())
}

pub(super) async fn start(engine: &mut Engine, folder: &Path) -> Result<Soak> {
    let limits = limits(engine)?;
    ensure!(engine.queue.entries().is_empty() && engine.active.is_empty());
    exercise(engine, folder, JOBS).await?;
    let mut jobs = Vec::with_capacity(JOBS);
    for (id, entry) in engine.queue.entries().iter().enumerate() {
        let (_, raw) = Meta::load(entry.torrent())?;
        let path = folder.join(format!("job-{id}.bin"));
        jobs.push(Job {
            key: entry.torrent().key.clone(),
            hash: TorrentFile::parse(&raw)?.hash,
            data: fs::read(&path)?,
            path,
        });
    }
    let soak = Soak {
        jobs,
        completed: AtomicU64::new(0),
    };
    for (id, counts) in soak.idle(engine).await?.iter().enumerate() {
        ensure!(counts.downloaded == SIZE);
        ensure!(counts.uploaded == if id + 1 == JOBS { SIZE } else { BLOCK as u64 });
    }
    // exercise consumed the initial traces. Start with empty per-cycle buffers.
    limits.record_reservations();
    Ok(soak)
}

impl Soak {
    // Waiting for the server to retire each socket also synchronizes its
    // final accounting callback, which may run after the peer read the reply.
    async fn idle(&self, engine: &mut Engine) -> Result<Vec<Counters>> {
        ensure!(engine.queue.entries().len() == JOBS && self.jobs.len() == JOBS);
        let mut ticks = interval(Duration::from_millis(10));
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let mut counts = Vec::with_capacity(JOBS);
            for job in &self.jobs {
                let entry = job.entry(engine)?;
                ensure!(entry.complete() && entry.downloaded() == SIZE);
                ensure!(entry.status() == Status::Seeding);
                let run = entry.run_id().context("missing soak seed")?;
                let client = task(engine, run);
                let stats = client.snapshot()?;
                // Use peers and byte counters from the same locked snapshot.
                if stats.phase != Phase::Live || stats.peers != 0 || stats.seeds != 0 {
                    continue;
                }
                ensure!(stats.finished && stats.file_progress == [SIZE]);
                ensure!(stats.progress_bytes == SIZE && engine.pieces(run)? == [true, true]);
                ensure!(client.state.left.load(Ordering::Acquire) == 0);
                counts.push(Counters {
                    run,
                    downloaded: client.state.downloaded.load(Ordering::Acquire),
                    uploaded: stats.uploaded_bytes,
                });
            }
            if counts.len() == JOBS {
                ensure!(engine.active.len() == JOBS);
                for job in &self.jobs {
                    job.verify()?;
                }
                return Ok(counts);
            }
        }
    }

    pub(super) async fn resumed(&self, engine: &mut Engine) -> Result<()> {
        let limits = limits(engine)?;
        limits.record_reservations();
        for counts in self.idle(engine).await? {
            ensure!(counts.downloaded == 0 && counts.uploaded == 0);
        }
        let [down, up] = limits.take_reservations();
        ensure!(
            down.is_empty() && up.is_empty(),
            "traffic after clean restart"
        );
        limits.record_reservations();
        Ok(())
    }

    pub(super) async fn cycle(&self, engine: &mut Engine, number: u64) -> Result<()> {
        let step = number.checked_sub(1).context("soak cycles start at one")?;
        ensure!(
            step == self.completed.load(Ordering::Relaxed),
            "out of order soak cycle"
        );
        let limits = limits(engine)?;
        let before = self.idle(engine).await?;
        let index = (step % JOBS as u64) as usize;
        let job = &self.jobs[index];
        engine.apply(Input::Stop(job.key.clone())).await?;
        ensure!(job.entry(engine)?.status() == Status::Stopped);
        ensure!(engine.active.len() == JOBS - 1 && !engine.active.contains_key(&before[index].run));
        job.damage(step / JOBS as u64)?;

        // A fresh peer offers both pieces. Withhold its only reply until
        // the checked prefix and the exact missing range are observable.
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        engine
            .peers
            .insert(job.key.clone(), vec![listener.local_addr()?]);
        engine.apply(Input::Resume(job.key.clone())).await?;
        let mut ticks = interval(Duration::from_millis(10));
        let request = await_tail_request(&listener, job.hash);
        tokio::pin!(request);
        let mut source = loop {
            tokio::select! {
                result = &mut request => break result?,
                _ = ticks.tick() => {
                    engine.tick().await?;
                    job.entry(engine)?;
                }
            }
        };
        engine.tick().await?;
        let entry = job.entry(engine)?;
        ensure!(entry.status() == Status::Downloading && !entry.complete());
        ensure!(entry.downloaded() == BLOCK as u64);
        let run = entry.run_id().context("missing soak download")?;
        let client = task(engine, run);
        let stats = client.snapshot()?;
        ensure!(!stats.finished && stats.progress_bytes == BLOCK as u64);
        ensure!(stats.file_progress == [BLOCK as u64] && engine.pieces(run)? == [true, false]);
        ensure!(client.state.downloaded.load(Ordering::Acquire) == 0);
        ensure!(client.state.left.load(Ordering::Acquire) == TAIL as u64);

        // All five new readers see the right bitfield before any payload.
        // Keep the repaired job's original reader across the seed decision.
        let mut readers = Vec::with_capacity(JOBS);
        for (i, sibling) in self.jobs.iter().enumerate() {
            let (id, bits) = if i == index {
                (run, 0x80)
            } else {
                ensure!(sibling.entry(engine)?.run_id() == Some(before[i].run));
                (before[i].run, 0xc0)
            };
            readers.push(receiver(task(engine, id).address, sibling.hash, bits).await?);
        }
        send_piece(&mut source, 1, &job.data[BLOCK..]).await?;
        let state = &task(engine, run).state;
        ensure!(!state.seed_wait_observed.load(Ordering::Acquire));
        ask_tail(&mut readers[index]).await?;
        // Wait for the real upload worker to reach the permission gate.
        // Sending REQUEST alone cannot prove that it was processed before
        // the queue's next tick.
        while !state.seed_wait_observed.load(Ordering::Acquire) {
            ensure!(limits.last_upload_reservation().is_none());
            ticks.tick().await;
        }
        ensure!(limits.last_upload_reservation().is_none());
        while !job.entry(engine)?.complete() {
            ticks.tick().await;
            engine.tick().await?;
        }
        ensure!(job.entry(engine)?.run_id() == Some(run));
        drop(source);
        engine.peers.remove(&job.key);

        for reader in &mut readers {
            ask(reader, 0, BLOCK).await?;
        }
        for (i, mut reader) in readers.into_iter().enumerate() {
            let data = &self.jobs[i].data;
            if i == index {
                expect_piece(&mut reader, 1, &data[BLOCK..]).await?;
            }
            expect_piece(&mut reader, 0, &data[..BLOCK]).await?;
            if i != index {
                ask(&mut reader, 1, TAIL).await?;
                expect_piece(&mut reader, 1, &data[BLOCK..]).await?;
            }
        }
        let after = self.idle(engine).await?;
        for (i, (old, new)) in before.iter().zip(after).enumerate() {
            if i == index {
                ensure!(new.run == run && new.run != old.run);
                ensure!(new.downloaded == TAIL as u64 && new.uploaded == SIZE);
            } else {
                ensure!(new.run == old.run && new.downloaded == old.downloaded);
                ensure!(new.uploaded == old.uploaded + SIZE);
            }
        }
        let [down, up] = limits.take_reservations();
        ensure!(down.len() == 1 && down[0].1 == TAIL as u32);
        ensure!(up.len() == 2 * JOBS);
        for size in [BLOCK, TAIL] {
            ensure!(up.iter().filter(|e| e.1 as usize == size).count() == JOBS);
        }
        for pair in up.windows(2) {
            let (start, bytes) = pair[0];
            let gap = Duration::from_secs_f64(f64::from(bytes) / UP_BPS as f64);
            ensure!(pair[1].0 >= start + gap, "early soak upload");
        }
        limits.record_reservations();
        self.completed.store(number, Ordering::Relaxed);
        Ok(())
    }
}
