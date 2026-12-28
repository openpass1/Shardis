//! Real queue, two verified blocks and no UI poll between the second and
//! Stop. Do not infer a successful resume from the saved byte counter.
use super::*;
use crate::engine::{Phase, now};
use std::io::Write;
use stratum_core::EngineKind;

async fn partial(home: &Path, end: End) -> Result<(Engine, Job, String)> {
    {
        let mut queue = Queue::open(home.join("queue.sqlite"))?;
        let mut settings = queue.settings().clone();
        settings.engine = EngineKind::Shardis;
        queue.apply(now(), Input::Configure(settings))?;
    }
    let mut engine = open(home)?;
    let job = add(&mut engine, home, 0).await?;
    let key = engine.queue.entries()[0].torrent().key.clone();
    timeout(Duration::from_secs(12), interrupt(&mut engine, &job, end)).await??;
    Ok((engine, job, key))
}

async fn scan(engine: &mut Engine, key: &str, expected: u64) -> Result<usize> {
    if engine.queue.entries()[0].status() == Status::Stopped {
        engine.apply(Input::Resume(key.into())).await?;
    } else {
        engine.tick().await?;
    }
    let id = engine.queue.entries()[0].run_id().context("no run")?;
    let Running::Shardis(task) = &engine.active[&id].handle else {
        unreachable!()
    };
    timeout(Duration::from_secs(6), async {
        let mut ticks = interval(Duration::from_millis(10));
        while task.snapshot()?.phase == Phase::Checking {
            ticks.tick().await;
        }
        let snapshot = task.snapshot()?;
        assert!(!snapshot.finished);
        assert_eq!(snapshot.progress_bytes, expected);
        assert_eq!(snapshot.file_progress, [expected]);
        assert_eq!(
            task.pieces().iter().filter(|&&b| b).count() as u64 * BLOCK as u64,
            expected
        );
        Ok(task.restored)
    })
    .await?
}

fn check_reuse(restored: usize) {
    if cfg!(all(unix, not(feature = "engine-lab")))
        || std::env::var_os("SHARDIS_TEST_JOURNAL").is_some()
    {
        assert_eq!(restored, PREFIX);
    } else if cfg!(unix) {
        assert_eq!(restored, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_then_clean_restart_reuses_only_confirmed_pieces() -> Result<()> {
    for end in [End::Stop, End::Exit] {
        let home = tempfile::tempdir()?;
        let (mut engine, job, key) = partial(home.path(), end).await?;
        if matches!(end, End::Stop) {
            let restored = scan(&mut engine, &key, VERIFIED).await?;
            println!("verified map after Stop: {restored}/{PREFIX}");
            check_reuse(restored);
            engine.shutdown().await?;
        }
        drop(engine);
        let mut reopened = open(home.path())?;
        let restored = scan(&mut reopened, &key, VERIFIED).await?;
        println!("verified map after restart: {restored}/{PREFIX}");
        check_reuse(restored);
        reopened.shutdown().await?;
        assert_available(&job.path)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacing_editing_or_losing_the_file_invalidates_the_map() -> Result<()> {
    for action in ["missing", "replaced", "edited", "truncated"] {
        let home = tempfile::tempdir()?;
        let (engine, job, key) = partial(home.path(), End::Exit).await?;
        drop(engine);
        let modified = fs::metadata(&job.path)?.modified()?;
        if matches!(action, "missing" | "replaced") {
            fs::rename(&job.path, home.path().join("original"))?;
        }
        if action != "missing" {
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create(action == "replaced")
                .open(&job.path)?;
            match action {
                "edited" => file.write_all(&[job.data[0] ^ 1])?,
                "replaced" => file.write_all(&vec![0; VERIFIED as usize])?,
                "truncated" => file.set_len(0)?,
                _ => unreachable!(),
            }
            file.set_modified(modified)?;
            file.sync_all()?;
        }
        let mut reopened = open(home.path())?;
        if matches!(action, "missing" | "replaced") {
            // A new file identity also revokes the original write consent.
            reopened.tick().await?;
            assert!(reopened.active.is_empty());
            if action == "missing" {
                assert!(!job.path.exists());
            } else {
                assert_eq!(fs::read(&job.path)?, vec![0; VERIFIED as usize]);
            }
            assert!(matches!(
                reopened.queue.entries()[0].status(),
                Status::Failed(_)
            ));
            assert!(!reopened.queue.entries()[0].complete());
        } else {
            let expected = if action == "edited" { BLOCK as u64 } else { 0 };
            assert_eq!(scan(&mut reopened, &key, expected).await?, 0, "{action}");
        }
        reopened.shutdown().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damaged_checkpoint_and_intervening_engine_revert_to_verification() -> Result<()> {
    for scenario in ["damaged", "switch", "crash", "error"] {
        let home = tempfile::tempdir()?;
        let (mut engine, _job, key) = partial(home.path(), End::Stop).await?;
        if scenario == "switch" {
            let mut settings = engine.queue.settings().clone();
            settings.engine = EngineKind::Libtorrent;
            engine.apply(Input::Configure(settings.clone())).await?;
            settings.engine = EngineKind::Shardis;
            engine.apply(Input::Configure(settings)).await?;
            engine.shutdown().await?;
        } else if scenario == "error" {
            engine.shutdown_after_error().await?;
        } else if scenario == "damaged" {
            let mut bytes = engine.checkpoints.take(&key).unwrap_or_default();
            #[cfg(all(unix, not(feature = "engine-lab")))]
            assert!(!bytes.is_empty());
            if let Some(byte) = bytes.first_mut() {
                *byte ^= 0x80;
            }
            engine
                .queue
                .save_shardis_checkpoints(&[(key.clone(), bytes)].into())?;
        } else {
            engine.shutdown().await?;
            drop(engine);
            // Consume the one-use SQLite row, then abandon this session
            // before any clean shutdown or new per-file certification.
            engine = open(home.path())?;
        }
        drop(engine);
        let mut reopened = open(home.path())?;
        assert_eq!(scan(&mut reopened, &key, VERIFIED).await?, 0, "{scenario}");
        reopened.shutdown().await?;
    }
    Ok(())
}
