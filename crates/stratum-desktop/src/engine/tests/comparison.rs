//! One fresh process per case. The external loopback peer and resource
//! sampler live in docs/engine-2b/lab and never run in the measured process.
use super::*;
use anyhow::bail;
use serde::{Deserialize, Serialize};
use std::{
    io::{Read, Seek, Write},
    time::Instant,
};
use tokio::time::{sleep, timeout};

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Full,
    Resume,
    Changed,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    engine: EngineKind,
    mode: Mode,
    jobs: usize,
    mib: u64,
    port: u16,
    #[serde(default)]
    wake: bool,
    #[serde(default)]
    start_probe: Option<StartProbe>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StartProbe {
    resume_first: bool,
    tracker_port: u16,
}

#[derive(Default, Serialize)]
struct Times {
    libtorrent_version: String,
    // Time from the first Resume to the last job reaching the common
    // checkpoint (full file for Full, verified first half otherwise).
    download_ms: f64,
    // Initial transfer only, up to the same checkpoint as download_ms.
    // Tick spans overlap background networking. Queue and file costs
    // are subsets of tick time, not extra phases after the last block.
    initial_start_ms: f64,
    initial_polls: u64,
    initial_tick_ms: f64,
    initial_queue_us: u128,
    initial_finish_us: u128,
    // Overlapping work, outside the queue tick budget.
    initial_finish_worker_us: u128,
    initial_finish_ready_us: u128,
    initial_finish_submit_us: u128,
    initial_finish_dispatch_us: u128,
    initial_finish_recheck_us: u128,
    initial_finish_pickup_us: u128,
    initial_finish_report_us: u128,
    initial_peak_requests: Option<u32>,
    initial_usn_attempts: Option<u64>,
    initial_usn_valid: Option<u64>,
    initial_usn_us: Option<u64>,
    initial_usn_max_us: Option<u64>,
    initial_sync_us: Option<u64>,
    stop_ms: Option<f64>,
    release_checked_ms: Option<f64>,
    resume_first_ms: Option<f64>,
    resume_all_ms: Option<f64>,
    resume_complete_ms: Option<f64>,
}

fn elapsed(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

async fn wait_signal(root: &Path, name: &str) -> Result<()> {
    timeout(Duration::from_secs(15), async {
        while !root.join(name).try_exists()? {
            sleep(Duration::from_millis(5)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .with_context(|| format!("driver did not send {name}"))?
}

async fn setup(root: &Path, case: &Case) -> Result<Engine> {
    ensure!(matches!(case.jobs, 1 | 5));
    ensure!((1..=128).contains(&case.mib) && case.mib * case.jobs as u64 <= 256);
    let tracker_only = matches!(&case.start_probe, Some(p) if p.tracker_port != 0);
    ensure!((case.port == 0) == tracker_only);
    let profile = root.join("profile");
    let target = root.join("files");
    fs::create_dir(&profile)?;
    fs::create_dir(&target)?;
    let mut queue = Queue::open(profile.join("queue.sqlite"))?;
    let mut prefs = queue.settings().clone();
    prefs.engine = case.engine;
    prefs.max_downloads = NonZeroU32::new(case.jobs as u32);
    prefs.auto_start = false;
    prefs.smart_queue = false;
    prefs.seed_after_completion = true;
    prefs.upload = stratum_core::UploadLimit::Unlimited;
    queue.apply(now(), Input::Configure(prefs))?;
    // Creating an idle librqbit session for the other engines would inflate
    // their working sets. Never use the public discovery configuration here.
    let peers = if tracker_only {
        Vec::new()
    } else {
        vec![SocketAddr::from(([127, 0, 0, 1], case.port))]
    };
    let backend = if let Some(probe) = &case.start_probe {
        ensure!(case.engine == EngineKind::Libtorrent && case.mode == Mode::Full);
        ensure!(!tracker_only || probe.tracker_port >= 1024);
        Backend::Libtorrent(shardis_libtorrent::Session::start_probe(
            probe.resume_first,
            probe.tracker_port,
        )?)
    } else {
        match case.engine {
            EngineKind::Rqbit => Backend::Rqbit(local(&target).await?),
            other => Backend::open(other, &profile, true).await?,
        }
    };
    let mut engine = Engine::with_backend(queue, backend, profile.join("torrents"))?;
    for id in 0..case.jobs {
        let data = fs::read(root.join(format!("case-{id}.torrent")))?;
        let preview = crate::metainfo::preview(data, peers.clone(), None)?;
        ensure!(!preview.meta.multi && preview.meta.trackers.is_empty());
        ensure!(preview.meta.name == format!("case-{id}.bin"));
        ensure!(preview.meta.files[0].size == case.mib * 1024 * 1024);
        engine.add(&preview, &target, vec![0]).await?;
    }
    ensure!(engine.active.is_empty() && engine.running_engine() == case.engine);
    Ok(engine)
}

async fn start(engine: &mut Engine, keys: &[String]) -> Result<Instant> {
    let started = Instant::now();
    for key in keys {
        engine.apply(Input::Resume(key.clone())).await?;
    }
    ensure!(engine.active.len() == keys.len(), "missing active download");
    Ok(started)
}

// Count the first verified piece in the previously unavailable half. A
// restored progress counter or rereading an old piece cannot satisfy this.
async fn transfer(
    engine: &mut Engine,
    start: Instant,
    size: u64,
    half: bool,
    resumed: bool,
    wake: bool,
    times: &mut Times,
) -> Result<()> {
    let signal = engine.finish_signal();
    let mut progressed = vec![false; engine.queue.entries().len()];
    loop {
        if resumed {
            engine.tick().await?;
        } else {
            let at = Instant::now();
            let (result, tick) = engine.timed_tick().await;
            result?;
            times.initial_polls += 1;
            times.initial_tick_ms += elapsed(at);
            times.initial_queue_us += tick.queue_apply;
            times.initial_finish_us += tick.finish_files;
            times.initial_finish_worker_us += tick.finish_worker;
            times.initial_finish_ready_us += tick.finish_ready;
            times.initial_finish_submit_us += tick.finish_submit;
            times.initial_finish_dispatch_us += tick.finish_dispatch;
            times.initial_finish_recheck_us += tick.finish_recheck;
            times.initial_finish_pickup_us += tick.finish_pickup;
            times.initial_finish_report_us += tick.finish_report;
        }
        let mut ready = true;
        for (i, entry) in engine.queue.entries().iter().enumerate() {
            if let Status::Failed(reason) = entry.status() {
                bail!("job {i} failed: {reason}");
            }
            let run = entry.run_id().context("job left the active queue")?;
            if !resumed && let Some(s) = engine.snapshot(run).and_then(|s| s.sources) {
                let prior = times.initial_peak_requests;
                times.initial_peak_requests = prior.max(Some(s.peak_requests));
            }
            if half {
                ensure!(entry.status() == Status::Downloading && entry.downloaded() <= size / 2);
                if entry.downloaded() != size / 2 {
                    ready = false;
                } else {
                    let bits = engine.pieces(run)?;
                    ensure!(bits.len() as u64 == size / 262_144);
                    ensure!(
                        bits.iter()
                            .enumerate()
                            .all(|(j, &v)| v == (j < bits.len() / 2))
                    );
                }
                continue;
            }
            if resumed
                && !progressed[i]
                // Shardis can finish between polls. Its final snapshot may
                // still be Ready while the queue transitions to Seeding.
                && engine.snapshot(run).is_some_and(|s| s.phase != Phase::Checking)
            {
                let bits = engine.pieces(run)?;
                ensure!(bits.len() as u64 == size / 262_144);
                if bits[bits.len() / 2..].contains(&true) {
                    times.resume_first_ms.get_or_insert_with(|| elapsed(start));
                    progressed[i] = true;
                }
            }
            if entry.status() == Status::Seeding {
                ensure!(entry.complete() && entry.downloaded() == size);
            } else {
                ready = false;
            }
        }
        if resumed && progressed.iter().all(|&yes| yes) {
            times.resume_all_ms.get_or_insert_with(|| elapsed(start));
        }
        if ready {
            if resumed {
                ensure!(
                    times.resume_all_ms.is_some(),
                    "no verified progress on resume"
                );
                times.resume_complete_ms = Some(elapsed(start));
            } else {
                times.download_ms = elapsed(start);
            }
            return Ok(());
        }
        // Preserve the original polling interval in both arms. Only the
        // opt-in trial can wake sooner when the service receives a permit.
        tokio::select! {
            _ = sleep(Duration::from_millis(5)) => {}
            _ = signal.notified(), if wake => {}
        }
    }
}

async fn run_case(engine: &mut Engine, root: &Path, case: &Case) -> Result<Times> {
    let keys: Vec<_> = engine
        .queue
        .entries()
        .iter()
        .map(|e| e.torrent().key.clone())
        .collect();
    let size = case.mib * 1024 * 1024;
    let mut times = Times {
        libtorrent_version: shardis_libtorrent::version(),
        ..Times::default()
    };
    let pause = case.mode != Mode::Full;
    #[cfg(windows)]
    {
        use crate::handles::close_probe as probe;
        use std::sync::atomic::Ordering::Relaxed;

        probe::ATTEMPTS.store(0, Relaxed);
        probe::VALID.store(0, Relaxed);
        probe::TOTAL_US.store(0, Relaxed);
        probe::LONGEST_US.store(0, Relaxed);
        probe::SYNC_US.store(0, Relaxed);
    }
    let begin = start(engine, &keys).await?;
    times.initial_start_ms = elapsed(begin);
    transfer(engine, begin, size, pause, false, case.wake, &mut times).await?;
    #[cfg(windows)]
    {
        use crate::handles::close_probe as probe;
        use std::sync::atomic::Ordering::Relaxed;

        // Snapshot before Stop can write a separate close record.
        times.initial_usn_attempts = Some(probe::ATTEMPTS.load(Relaxed));
        times.initial_usn_valid = Some(probe::VALID.load(Relaxed));
        times.initial_usn_us = Some(probe::TOTAL_US.load(Relaxed));
        times.initial_usn_max_us = Some(probe::LONGEST_US.load(Relaxed));
        times.initial_sync_us = Some(probe::SYNC_US.load(Relaxed));
    }
    if pause {
        let stop = Instant::now();
        for key in &keys {
            engine.apply(Input::Stop(key.clone())).await?;
        }
        times.stop_ms = Some(elapsed(stop));
        ensure!(engine.active.is_empty());
        for (i, entry) in engine.queue.entries().iter().enumerate() {
            ensure!(entry.status() == Status::Stopped && entry.downloaded() == size / 2);
            assert_available(&root.join(format!("files/case-{i}.bin")))?;
        }
        times.release_checked_ms = Some(elapsed(stop));
        if case.mode == Mode::Changed {
            for i in 0..case.jobs {
                let path = root.join(format!("files/case-{i}.bin"));
                let mut file = fs::OpenOptions::new().read(true).write(true).open(path)?;
                let mut byte = [0u8];
                file.read_exact(&mut byte)?;
                file.rewind()?;
                file.write_all(&[byte[0] ^ 1])?;
                file.sync_data()?;
            }
        }
        fs::File::create_new(root.join("resume"))?;
        let resume = start(engine, &keys).await?;
        transfer(engine, resume, size, false, true, case.wake, &mut times).await?;
    }
    Ok(times)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement subprocess for docs/engine-2b/lab/compare.py"]
async fn measure_engine() -> Result<()> {
    ensure!(
        !cfg!(debug_assertions),
        "use a release build for comparisons"
    );
    let root = PathBuf::from(std::env::var_os("SHARDIS_LAB_CASE").context("use compare.py")?);
    ensure!(root.is_absolute());
    let case = serde_json::from_slice(&fs::read(root.join("case.json"))?)?;
    let mut engine = setup(&root, &case).await?;
    fs::File::create_new(root.join("ready"))?;
    wait_signal(&root, "go").await?;
    let result = timeout(
        Duration::from_secs(120),
        run_case(&mut engine, &root, &case),
    )
    .await;
    if result.is_err() {
        // Only read the last observed state. No extra FFI calls, identifiers,
        // paths, tracker URLs or peer addresses in the timeout report.
        for (i, entry) in engine.queue.entries().iter().enumerate() {
            let active = entry.run_id().and_then(|id| engine.active.get(&id));
            let finishing = active.is_some_and(|a| a.finishing.is_some());
            let downloaded = entry.downloaded();
            let Some(s) = active.and_then(|a| a.latest.as_ref()) else {
                eprintln!("job={i} downloaded={downloaded} finishing={finishing} snapshot=none");
                continue;
            };
            let phase = match s.phase {
                Phase::Checking => "checking",
                Phase::Ready => "ready",
                Phase::Live => "live",
            };
            eprintln!(
                "job={i} downloaded={downloaded} finishing={finishing} phase={phase} progress={} finished={} discovered={} seeds={} peers={}",
                s.progress_bytes, s.finished, s.discovered, s.seeds, s.peers
            );
        }
    }
    let measured = async {
        let times = result.context("transfer timed out")??;
        fs::write(root.join("times.json"), serde_json::to_vec(&times)?)?;
        fs::File::create_new(root.join("done"))?;
        wait_signal(&root, "ack").await
    }
    .await;
    engine.shutdown().await?;
    measured
}
