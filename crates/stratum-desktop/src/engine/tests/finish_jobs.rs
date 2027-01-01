//! Exercise the desktop barrier with real storage and a controlled delay.
use super::*;
use crate::handles::{HandleControl, Handles};
use std::sync::{Mutex, mpsc};
use tokio::time::{sleep, timeout};

#[derive(Debug)]
enum Outcome {
    Success,
    Error,
    Panic,
}

struct Gate {
    inner: Handles,
    started: mpsc::Sender<()>,
    release: Mutex<mpsc::Receiver<Outcome>>,
    closed: mpsc::Sender<()>,
}

impl HandleControl for Gate {
    fn flush_writers(&self) -> Result<bool> {
        self.inner.flush_writers()
    }

    fn validate_released(&self) -> Result<()> {
        self.inner.validate_released()
    }

    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()> {
        if finished {
            self.started.send(())?;
            // Bound even an accidental synchronous call on the runtime thread.
            let wait = self.release.lock().unwrap();
            let outcome = wait.recv_timeout(Duration::from_secs(30))?;
            drop(wait);
            match outcome {
                Outcome::Success => {}
                Outcome::Error => anyhow::bail!("injected finish error"),
                Outcome::Panic => panic!("injected finish panic"),
            }
        }
        self.inner.finish_verified(finished, progress)
    }

    fn close(&self) {
        self.inner.close();
        let _ = self.closed.send(());
    }
}

struct Blocked {
    engine: Engine,
    run: RunId,
    release: mpsc::Sender<Outcome>,
    closed: mpsc::Receiver<()>,
}

struct FullVolume(Handles);

impl HandleControl for FullVolume {
    fn flush_writers(&self) -> Result<bool> {
        anyhow::bail!("injected disk full")
    }

    fn validate_released(&self) -> Result<()> {
        self.0.validate_released()
    }

    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()> {
        self.0.finish_verified(finished, progress)
    }

    fn close(&self) {
        self.0.close();
    }
}

async fn poll_until(engine: &mut Engine, mut ready: impl FnMut(&Engine) -> bool) -> Result<()> {
    timeout(Duration::from_secs(15), async {
        while !ready(engine) {
            engine.tick().await?;
            sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    })
    .await?
}

async fn blocked(root: &Path) -> Result<Blocked> {
    use librqbit_sha1_wrapper::{ISha1, Sha1};

    let output = root.join("out");
    fs::create_dir(&output)?;
    let data = vec![1; 16384];
    fs::write(output.join("one"), &data)?;
    let mut sha = Sha1::new();
    sha.update(&data);
    let info = b"d4:infod6:lengthi16384e4:name3:one12:piece lengthi16384e6:pieces20:";
    let mut bytes = info.to_vec();
    bytes.extend_from_slice(&sha.finish());
    bytes.extend_from_slice(b"ee");
    let preview = crate::metainfo::preview(bytes, vec![], None)?;
    let mut engine = Engine::with_backend(
        Queue::open(root.join("queue.db"))?,
        Backend::Shardis(shardis::Session::new(true)),
        root.join("profile/torrents"),
    )?;
    let plan = engine.plan(&preview, &output, vec![0], false)?;
    engine.commit(&preview, plan).await?;
    let run = engine.queue.entries()[0].run_id().unwrap();
    let active = engine.active.get_mut(&run).unwrap();
    let (started, entered) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let (closed, observed) = mpsc::channel();
    active.handles = Arc::new(Gate {
        inner: active.handles.clone(),
        started,
        release: Mutex::new(wait),
        closed,
    });
    // Do not poll for the initial Ready. The permit must survive a completed
    // local scan, and the next wake must be the result of the blocked pass.
    timeout(Duration::from_secs(5), engine.finish_signal().notified()).await?;
    engine.tick().await?;
    timeout(Duration::from_secs(5), async {
        while entered.try_recv().is_err() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(engine.active[&run].finishing.is_some());
    Ok(Blocked {
        engine,
        run,
        release,
        closed: observed,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_finish_hides_completion_but_a_neighbour_can_download_and_seed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut job = blocked(root).await?;
    let engine = &mut job.engine;
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = None;
    engine.apply(Input::Configure(settings)).await?;

    let origin = root.join("seed");
    fs::create_dir(&origin)?;
    let seed = local(&origin).await?;
    let file = origin.join("two");
    fs::write(&file, vec![2; 65539])?;
    let (torrent, handle) = seed
        .create_and_serve_torrent(&file, CreateTorrentOptions::default())
        .await?;
    handle.wait_until_completed().await?;
    let source = root.join("two.torrent");
    fs::write(&source, torrent.as_bytes()?)?;
    let mut preview = engine.preview(Source::File(source)).await?;
    preview.peers.push(seed.listen_addr().unwrap());
    engine.add(&preview, &root.join("out"), vec![0]).await?;

    // Only real notifications drive the second task through a successful
    // check, network transfer and finalization. No periodic fallback.
    let signal = engine.finish_signal();
    timeout(Duration::from_secs(15), async {
        loop {
            signal.notified().await;
            engine.tick().await?;
            let entries = engine.queue.entries();
            assert_eq!(entries[0].status(), Status::Downloading);
            assert!(!entries[0].complete());
            assert!(engine.snapshot(job.run).is_none_or(|s| !s.finished));
            match entries[1].status() {
                Status::Seeding => break Ok::<_, anyhow::Error>(()),
                Status::Failed(reason) => panic!("{reason}"),
                _ => {}
            }
        }
    })
    .await??;
    assert_eq!(fs::read(root.join("out/two"))?, fs::read(file)?);
    job.release.send(Outcome::Success).unwrap();
    timeout(Duration::from_secs(5), wait_for_seed(engine)).await??;
    assert!(engine.snapshot(job.run).unwrap().finished);
    assert_available(&root.join("out/one"))?;
    engine.shutdown().await?;
    seed.stop().await;
    Ok(())
}

#[tokio::test]
async fn flush_failure_closes_files_but_prevents_a_clean_exit_and_update() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut job = blocked(home.path()).await?;
    let active = job.engine.active.get_mut(&job.run).unwrap();
    active.handles = Arc::new(FullVolume(active.handles.clone()));
    job.release.send(Outcome::Success).unwrap();
    let error = job.engine.shutdown().await.unwrap_err();
    assert!(error.to_string().contains("injected disk full"));
    job.closed.try_recv()?;
    assert!(job.engine.active.is_empty());
    assert!(job.engine.shutdown().await.is_err());
    assert_available(&home.path().join("out/one"))?;
    drop(job);
    let mut queue = Queue::open(home.path().join("queue.db"))?;
    assert_eq!(
        queue.previous_session(),
        stratum_core::SessionOutcome::Failed
    );
    assert!(queue.take_shardis_checkpoints().is_empty());
    assert!(!queue.entries()[0].complete());
    Ok(())
}

#[tokio::test]
async fn finish_error_wakes_the_queue_and_invalidates_the_run() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut job = blocked(dir.path()).await?;
    let signal = job.engine.finish_signal();
    let wake = signal.notified();
    tokio::pin!(wake);
    let _ = wake.as_mut().enable();
    job.release.send(Outcome::Error).unwrap();
    timeout(Duration::from_secs(5), wake).await?;
    job.engine.tick().await?;
    let entry = &job.engine.queue.entries()[0];
    assert!(matches!(entry.status(), Status::Failed(s) if s.contains("injected finish error")));
    assert!(!entry.complete());
    assert_eq!(entry.downloaded(), 0);
    assert!(job.engine.active.is_empty());
    job.closed.try_recv()?;
    job.engine.shutdown().await
}

#[tokio::test]
async fn interrupted_stop_and_shutdown_retain_the_job_and_reject_bad_checkpoints() -> Result<()> {
    for shutdown in [false, true] {
        let dir = tempfile::tempdir()?;
        let mut job = blocked(dir.path()).await?;
        let engine = &mut job.engine;
        let key = engine.queue.entries()[0].torrent().key.clone();
        // A plain failure would leave the previous provisional counter intact.
        let prior = Report::Progress { downloaded: 16384 };
        engine.apply(Input::Report(job.run, prior)).await?;
        assert_eq!(engine.queue.entries()[0].downloaded(), 16384);
        let stop = async {
            if shutdown {
                engine.shutdown().await
            } else {
                engine.apply(Input::Stop(key.clone())).await
            }
        };
        tokio::select! {
            biased;
            _ = stop => panic!("closed a run while file completion was pending"),
            _ = std::future::ready(()) => {}
        }
        assert!(engine.active[&job.run].finishing.is_some());
        assert_eq!(job.closed.try_recv(), Err(mpsc::TryRecvError::Empty));
        if shutdown {
            job.release.send(Outcome::Panic).unwrap();
            engine.shutdown().await?;
        } else {
            assert_eq!(engine.queue.entries()[0].status(), Status::Stopping);
            job.release.send(Outcome::Error).unwrap();
            poll_until(engine, |e| e.active.is_empty()).await?;
            engine.shutdown().await?;
        }
        job.closed.try_recv()?;
        assert!(engine.active.is_empty());
        assert!(engine.checkpoints.take(&key).is_none());
        let entry = &engine.queue.entries()[0];
        if shutdown {
            assert!(matches!(entry.status(), Status::Failed(_)));
        } else {
            assert_eq!(entry.status(), Status::Stopped);
        }
        assert!(!entry.complete());
        assert_eq!(entry.downloaded(), 0);
        assert_available(&dir.path().join("out/one"))?;
    }
    Ok(())
}
