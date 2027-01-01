//! Hold a real file until the test releases the reader. Avoid depending on
//! disk speed or the timing of a cancellation between two piece reads.
use super::*;
use crate::engine::{Backend, shardis, tests::assert_available};
use std::{fs, future::Future, path::Path, sync::mpsc};
use stratum_core::Queue;
use tokio::sync::oneshot;

async fn open(dir: &Path) -> Result<Engine> {
    let mut engine = Engine::with_backend(
        Queue::open(dir.join("queue.db"))?,
        Backend::Shardis(shardis::Session::new(true)),
        dir.join("torrents"),
    )?;
    let mut settings = engine.queue.settings().clone();
    settings.auto_start = false;
    engine.apply(Input::Configure(settings)).await?;
    engine
        .apply(Input::Add(Torrent::new("a", "unused.torrent")))
        .await?;
    Ok(engine)
}

async fn hold(engine: &mut Engine, dir: &Path, key: &str) -> Result<mpsc::Sender<Result<Audit>>> {
    let file = fs::File::create(dir.join(key))?;
    let (release, wait) = mpsc::channel();
    let (ready, started) = oneshot::channel();
    let scan = Scan::spawn(move |_| {
        let _ = ready.send(());
        let result = wait.recv_timeout(Duration::from_secs(10))?;
        drop(file);
        result
    });
    started.await?;
    engine.integrity.checks.insert(
        key.into(),
        Check {
            after: AfterCheck::Resume,
            scan,
            resume_on_exit: false,
        },
    );
    Ok(release)
}

async fn interrupt(future: impl Future) {
    tokio::select! {
        biased;
        _ = future => panic!("operation completed while a reader still held the file"),
        _ = std::future::ready(()) => {}
    }
}

#[tokio::test]
async fn interrupted_stop_keeps_the_reader_registered_and_ignores_late_results() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = open(home.path()).await?;
    for result in [Ok(Audit::default()), Err(anyhow::anyhow!("cancelled"))] {
        let release = hold(&mut engine, home.path(), "a").await?;
        interrupt(engine.apply(Input::Stop("a".into()))).await;
        assert!(engine.checking("a"));
        assert!(engine.apply(Input::Resume("a".into())).await.is_err());
        assert!(
            engine
                .apply(Input::SetForced {
                    key: "a".into(),
                    enabled: true
                })
                .await
                .is_err()
        );
        release.send(result).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while engine.checking("a") {
                engine.tick().await?;
                tokio::task::yield_now().await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        assert_available(&home.path().join("a"))?;
        assert!(engine.active.is_empty());
        assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
        assert!(engine.pending.is_empty());
        assert!(engine.audit("a").is_none());
        assert!(engine.log.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn forget_waits_for_the_reader_after_an_interrupted_stop() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = open(home.path()).await?;
    let release = hold(&mut engine, home.path(), "a").await?;
    interrupt(engine.apply(Input::Stop("a".into()))).await;
    interrupt(engine.apply(Input::Forget("a".into()))).await;
    assert_eq!(engine.queue.entries().len(), 1);
    release.send(Ok(Audit::default())).unwrap();
    engine.apply(Input::Forget("a".into())).await?;
    assert!(engine.queue.entries().is_empty());
    assert!(!engine.checking("a"));
    assert_available(&home.path().join("a"))
}

#[tokio::test]
async fn shutdown_signals_all_readers_before_joining_and_can_be_retried() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = open(home.path()).await?;
    let a = hold(&mut engine, home.path(), "a").await?;
    let b = hold(&mut engine, home.path(), "b").await?;
    let (release, wait) = mpsc::channel();
    engine.integrity.probe = Some(Scan::spawn(move |_| {
        let _ = wait.recv_timeout(Duration::from_secs(10));
        Vec::new()
    }));
    interrupt(engine.shutdown()).await;
    assert_eq!(engine.integrity.checks.len(), 2);
    assert!(engine.apply(Input::Resume("a".into())).await.is_err());
    assert!(engine.active.is_empty());
    assert!(
        engine
            .integrity
            .checks
            .values()
            .all(|job| job.scan.cancel.load(Ordering::Relaxed))
    );
    assert!(
        engine
            .integrity
            .probe
            .as_ref()
            .unwrap()
            .cancel
            .load(Ordering::Relaxed)
    );
    a.send(Ok(Audit::default())).unwrap();
    b.send(Ok(Audit::default())).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while engine
            .integrity
            .checks
            .values()
            .any(|job| !job.scan.task.is_finished())
        {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    interrupt(engine.shutdown()).await;
    assert!(engine.integrity.checks.is_empty());
    assert!(engine.integrity.probe.is_some());
    release.send(()).unwrap();
    engine.shutdown().await?;
    assert!(engine.integrity.probe.is_none());
    assert_available(&home.path().join("a"))?;
    assert_available(&home.path().join("b"))
}

#[tokio::test]
async fn stop_commits_a_pending_check_without_starting_a_seed() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = open(home.path()).await?;
    // State immediately after a failed commit. A start would try to load
    // this deliberately absent source and produce a log entry.
    engine.pending.push_back(Input::Checked {
        key: "a".into(),
        downloaded: 100,
        problem: None,
        seed: true,
    });
    engine.apply(Input::Stop("a".into())).await?;
    assert!(engine.log.is_empty(), "{:?}", engine.log);
    assert!(engine.pending.is_empty());
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.status(), Status::Stopped);
    assert_eq!(entry.downloaded(), 100);
    assert!(entry.complete());
    Ok(())
}

#[tokio::test]
async fn sqlite_commit_failure_preserves_pending_reports_and_blocks_restart() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("queue.db");
    drop(Queue::open(&path)?);
    rusqlite::Connection::open(&path)?.execute_batch(
        "CREATE TRIGGER no_space BEFORE UPDATE OF outcome ON queue_session
         WHEN NEW.outcome = 'clean' BEGIN SELECT RAISE(ABORT, 'out of disk space'); END;",
    )?;
    let mut engine = open(home.path()).await?;
    engine.pending.push_back(Input::Checked {
        key: "a".into(),
        downloaded: 200,
        problem: None,
        seed: true,
    });
    let error = engine.shutdown().await.unwrap_err();
    assert!(error.to_string().contains("out of disk space"));
    assert_eq!(engine.pending.len(), 1);
    assert!(engine.active.is_empty());
    assert!(engine.apply(Input::Tick).await.is_err());
    drop(engine);
    let queue = Queue::open(&path)?;
    assert_eq!(
        queue.previous_session(),
        stratum_core::SessionOutcome::Interrupted
    );
    assert_eq!(queue.entries()[0].downloaded(), 0);
    assert_eq!(queue.entries()[0].status(), Status::Stopped);
    Ok(())
}

#[tokio::test]
async fn interrupted_checks_restore_active_intent_but_never_override_a_user_stop() -> Result<()> {
    for stop in [false, true] {
        let home = tempfile::tempdir()?;
        let mut engine = open(home.path()).await?;
        let release = hold(&mut engine, home.path(), "a").await?;
        engine.integrity.checks.get_mut("a").unwrap().resume_on_exit = true;
        if stop {
            interrupt(engine.apply(Input::Stop("a".into()))).await;
        }
        interrupt(engine.shutdown()).await;
        release.send(Ok(Audit::default())).unwrap();
        engine.shutdown().await?;
        assert!(engine.active.is_empty());
        drop(engine);
        let queue = Queue::open(home.path().join("queue.db"))?;
        let expected = if stop {
            Status::Stopped
        } else {
            Status::Queued
        };
        assert_eq!(queue.entries()[0].status(), expected);
    }
    Ok(())
}
