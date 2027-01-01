//! Releasing a finished file must not authorize seeding it after a change.
//! Hold the same source connection open, bypassing reconnect validation.
use super::*;
use crate::engine::tests::assert_available;
use std::{path::Path, sync::atomic::Ordering};

#[derive(Debug, Clone, Copy)]
enum Change {
    None,
    Truncate,
    Replace,
    StopBeforeTick,
    ExitBeforeTick,
}

fn open(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.join("profile/torrents"),
    )
}

async fn add_pair(engine: &mut Engine, home: &Path, files: Vec<u32>) -> Result<Fixture> {
    let mut data = vec![42; BLOCK + TAIL];
    data[BLOCK..].fill(43);
    let mut raw = format!(
        "d4:infod5:filesld6:lengthi{BLOCK}e4:pathl5:a.bineed6:lengthi{TAIL}e4:pathl5:b.bineee\
         4:name4:pair12:piece lengthi{BLOCK}e6:pieces40:"
    )
    .into_bytes();
    for piece in data.chunks(BLOCK) {
        let mut hash = Sha1::new();
        hash.update(piece);
        raw.extend_from_slice(&hash.finish());
    }
    raw.extend_from_slice(b"ee");
    let hash = TorrentFile::parse(&raw)?.hash;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let preview = metainfo::preview(raw, vec![listener.local_addr()?], None)?;
    engine.add(&preview, home, files).await?;
    Ok(Fixture {
        key: preview.meta.key.clone(),
        path: home.join("pair/a.bin"),
        data,
        hash,
        listener,
    })
}

fn assert_failed(engine: &Engine) {
    let entry = &engine.queue.entries()[0];
    assert!(matches!(entry.status(), Status::Failed(_)));
    assert!(!entry.complete());
    assert_eq!(entry.downloaded(), 0);
    assert_eq!(entry.run_id(), None);
    assert!(engine.active.is_empty());
}

async fn finish_pair(home: &Path, change: Change) -> Result<()> {
    let mut engine = open(home)?;
    let mut settings = engine.queue.settings().clone();
    settings.engine = engine.running_engine();
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let job = add_pair(&mut engine, home, vec![0, 1]).await?;
    let run = engine.queue.entries()[0].run_id().context("missing run")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let state = task.state.clone();
    let address = task.address;
    let ((mut source, mut receiver), ()) =
        tokio::try_join!(first_piece(&job, address), first_upload(&mut engine, run))?;
    assert_eq!(
        engine.snapshot(run).unwrap().file_progress,
        [BLOCK as u64, 0]
    );
    assert_available(&job.path)?;
    let second = job.path.with_file_name("b.bin");
    let saved = job.path.with_file_name("saved.bin");
    let mut expected = job.data[..BLOCK].to_vec();
    match change {
        Change::None => {}
        Change::Truncate | Change::StopBeforeTick | Change::ExitBeforeTick => {
            fs::OpenOptions::new()
                .write(true)
                .open(&job.path)?
                .set_len(1)?;
            expected.truncate(1);
        }
        Change::Replace => {
            fs::rename(&job.path, &saved)?;
            expected[0] ^= 1;
            fs::write(&job.path, &expected)?;
        }
    }

    // B is the only outstanding request. No replacement source or new run
    // should be needed to observe that A changed after its first upload.
    send_piece(&mut source, 1, &job.data[BLOCK..]).await?;
    let mut ticks = interval(Duration::from_millis(10));
    if matches!(change, Change::StopBeforeTick | Change::ExitBeforeTick) {
        while !state.snapshot()?.finished {
            ticks.tick().await;
        }
        if matches!(change, Change::StopBeforeTick) {
            engine.apply(Input::Stop(job.key.clone())).await?;
        } else {
            engine.shutdown().await?;
        }
    } else {
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            if matches!(entry.status(), Status::Failed(_) | Status::Seeding) {
                break;
            }
            assert!(!entry.complete());
            assert_eq!(entry.run_id(), Some(run));
        }
    }
    match change {
        Change::StopBeforeTick => {
            let entry = &engine.queue.entries()[0];
            assert_eq!(entry.status(), Status::Stopped);
            assert!(!entry.complete());
            assert_eq!(entry.downloaded(), 0);
        }
        Change::None => {
            let entry = &engine.queue.entries()[0];
            assert_eq!(entry.status(), Status::Seeding);
            assert_eq!(entry.run_id(), Some(run));
            assert!(entry.complete());
            ask_tail(&mut receiver).await?;
            receive_tail(receiver, &job.data, &state).await?;
            engine.apply(Input::Stop(job.key.clone())).await?;
        }
        Change::Truncate | Change::Replace | Change::ExitBeforeTick => {
            assert_failed(&engine);
            assert_eq!(state.uploaded.load(Ordering::Acquire), BLOCK as u64);
        }
    }
    assert_available(&job.path)?;
    assert_available(&second)?;
    ensure!(fs::read(&job.path)? == expected, "A overwritten");
    ensure!(fs::read(&second)? == job.data[BLOCK..], "B incomplete");
    if matches!(change, Change::Replace) {
        ensure!(fs::read(saved)? == job.data[..BLOCK], "moved A overwritten");
    }
    if !matches!(change, Change::ExitBeforeTick) {
        engine.shutdown().await?;
    }
    drop(engine);
    let mut reopened = open(home)?;
    reopened.tick().await?;
    if matches!(change, Change::StopBeforeTick) {
        let entry = &reopened.queue.entries()[0];
        assert_eq!(entry.status(), Status::Stopped);
        assert!(!entry.complete());
        assert_eq!(entry.downloaded(), 0);
    } else if matches!(change, Change::None) {
        let entry = &reopened.queue.entries()[0];
        assert_eq!(entry.status(), Status::Stopped);
        assert!(entry.complete());
    } else {
        assert_failed(&reopened);
    }
    reopened.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completion_rechecks_files_released_during_the_same_connection() -> Result<()> {
    for change in [
        Change::None,
        Change::Truncate,
        Change::Replace,
        Change::StopBeforeTick,
        Change::ExitBeforeTick,
    ] {
        let home = tempfile::tempdir()?;
        timeout(Duration::from_secs(15), finish_pair(home.path(), change))
            .await
            .with_context(|| format!("stalled after {change:?}"))?
            .with_context(|| format!("finishing after {change:?}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rqbit_completion_allows_an_empty_skipped_neighbor() -> Result<()> {
    let home = tempfile::tempdir()?;
    let session = crate::engine::tests::local(home.path()).await?;
    let mut engine = Engine::new(
        Queue::open(home.path().join("queue.sqlite"))?,
        session,
        home.path().join("profile/torrents"),
    );
    let mut settings = engine.queue.settings().clone();
    settings.engine = engine.running_engine();
    settings.auto_start = false;
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let job = add_pair(&mut engine, home.path(), vec![0]).await?;
    engine.peers.remove(&job.key);
    fs::write(&job.path, &job.data[..BLOCK])?;
    engine.apply(Input::Resume(job.key.clone())).await?;
    let result = timeout(Duration::from_secs(15), async {
        let mut ticks = interval(Duration::from_millis(20));
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            match entry.status() {
                Status::Failed(reason) => bail!("{reason}"),
                Status::Seeding => {
                    assert!(entry.complete());
                    assert_eq!(entry.downloaded(), BLOCK as u64);
                    let scratch = Path::new(&entry.torrent().source)
                        .with_extension("parts")
                        .join("1");
                    assert_eq!(fs::metadata(scratch)?.len(), 0);
                    assert!(!job.path.with_file_name("b.bin").try_exists()?);
                    assert_available(&job.path)?;
                    break Ok::<_, anyhow::Error>(());
                }
                _ => {}
            }
        }
    })
    .await;
    engine.shutdown().await?;
    result?
}
async fn offline_pair(home: &Path) -> Result<(Engine, Fixture)> {
    {
        let mut queue = Queue::open(home.join("queue.sqlite"))?;
        let mut settings = queue.settings().clone();
        settings.engine = stratum_core::EngineKind::Shardis;
        settings.auto_start = false;
        settings.seed_after_completion = true;
        queue.apply(crate::engine::now(), Input::Configure(settings))?;
    }
    let mut engine = open(home)?;
    let job = add_pair(&mut engine, home, vec![0, 1]).await?;
    engine.peers.remove(&job.key);
    fs::write(&job.path, &job.data[..BLOCK])?;
    fs::write(home.join("pair/b.bin"), &job.data[BLOCK..])?;
    engine.apply(Input::Resume(job.key.clone())).await?;
    offline_ready(&mut engine).await?;
    Ok((engine, job))
}

async fn offline_ready(engine: &mut Engine) -> Result<usize> {
    timeout(Duration::from_secs(8), async {
        let mut ticks = interval(Duration::from_millis(10));
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            if let Status::Failed(reason) = entry.status() {
                bail!("seed did not resume: {reason}");
            }
            if entry.complete()
                && let Some(id) = entry.run_id()
                && let Running::Shardis(task) = &engine.active[&id].handle
                && task.snapshot()?.phase == crate::engine::Phase::Live
            {
                return Ok(task.restored);
            }
        }
    })
    .await?
}

fn assert_restored(actual: usize, expected: usize) {
    if cfg!(all(unix, not(feature = "engine-lab")))
        || std::env::var_os("SHARDIS_TEST_JOURNAL").is_some()
    {
        assert_eq!(actual, expected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_seed_rechecks_locally_and_saves_the_result_across_restarts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let (mut engine, job) = offline_pair(home).await?;
    let modified = job.path.metadata()?.modified()? + Duration::from_secs(60);
    fs::OpenOptions::new()
        .write(true)
        .open(&job.path)?
        .set_modified(modified)?;
    engine.shutdown().await?;
    drop(engine);
    let mut engine = open(home)?;
    assert!(engine.entry_needs_recheck(&engine.queue.entries()[0]));
    assert_eq!(
        engine.queue.entries()[0].last_known_downloaded(),
        Some(job.data.len() as u64)
    );
    assert_restored(offline_ready(&mut engine).await?, 1);
    assert!(!engine.entry_needs_recheck(&engine.queue.entries()[0]));
    assert_eq!(fs::read(&job.path)?, job.data[..BLOCK]);

    // The dedicated NTFS run is serial, so its process-wide observation
    // cannot pick up another fixture with the same torrent key.
    let journal = std::env::var_os("SHARDIS_TEST_JOURNAL").is_some();
    let capture = || crate::recheck::Capture::begin([7; 32], std::time::Instant::now());
    let before = journal.then(capture);
    engine.shutdown().await?;
    drop(engine);
    let after = journal.then(capture);
    let mut engine = open(home)?;
    assert_restored(offline_ready(&mut engine).await?, 2);
    if let (Some(before), Some(after)) = (before, after) {
        let task = before.task(&job.key);
        assert_eq!(task, after.task(&job.key));
        let events = |log: &crate::recheck::Capture| {
            let (rows, missed) = log.take();
            assert_eq!(missed, 0);
            serde_json::to_value(rows).unwrap()
        };
        let first = events(&before);
        let last = events(&after);
        let has = |rows: &serde_json::Value, stage: &str, reason: &str| {
            rows.as_array()
                .unwrap()
                .iter()
                .any(|r| r["task"] == task && r["stage"] == stage && r["reason"] == reason)
        };
        assert!(has(&first, "exit", "release"));
        assert!(has(&first, "save", "committed"));
        for (events, stage, reason) in [
            (&first, "shutdown", "files_flushed"),
            (&first, "shutdown", "queue_saved"),
            (&first, "shutdown", "session_clean"),
            (&last, "startup", "previous_clean"),
        ] {
            assert!(
                events.as_array().unwrap().iter().any(|r| {
                    r["task"].is_null() && r["stage"] == stage && r["reason"] == reason
                })
            );
        }
        assert!(has(&last, "restore", "accepted"));
        assert!(last.as_array().unwrap().iter().any(|r| {
            r["task"] == task
                && r["stage"] == "scan_result"
                && r["reason"] == "verified"
                && r["bytes_read"] == 0
                && r["pieces_read"] == 0
                && r["pieces_restored"] == 2
                && r["bytes_restored"] == job.data.len() as u64
                && r["mismatched_pieces"] == 0
        }));
    }
    engine.shutdown().await?;
    drop(engine);

    let mut damaged = job.data[..BLOCK].to_vec();
    damaged[0] ^= 1;
    fs::write(&job.path, &damaged)?;
    fs::OpenOptions::new()
        .write(true)
        .open(&job.path)?
        .set_modified(modified)?;
    let mut engine = open(home)?;
    timeout(Duration::from_secs(8), async {
        let mut ticks = interval(Duration::from_millis(10));
        loop {
            ticks.tick().await;
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            assert_ne!(entry.status(), Status::Downloading);
            if matches!(entry.status(), Status::Failed(_)) {
                assert_eq!(entry.downloaded(), TAIL as u64);
                assert_eq!(entry.last_known_downloaded(), Some(job.data.len() as u64));
                break;
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    assert!(engine.active.is_empty());
    assert_eq!(fs::read(&job.path)?, damaged);
    engine.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_batch_checks_only_eligible_failures_and_resumes_verified_seeds() -> Result<()> {
    for reason in [
        "Не удалось подтвердить готовый файл — local: Файл изменился после проверки",
        "Shardis · Не удалось проверить файлы раздачи. Файл изменился после проверки",
        "Shardis · Could not verify the torrent files. The file changed after verification",
    ] {
        check_saved_failure(reason).await?;
    }
    Ok(())
}

async fn check_saved_failure(reason: &str) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let (mut engine, job) = offline_pair(home).await?;
    let id = engine.queue.entries()[0].run_id().unwrap();
    engine.release(id, false).await?;
    engine
        .apply(Input::Report(
            id,
            stratum_core::Report::Invalidated(reason.into()),
        ))
        .await?;
    engine.shutdown().await?;
    drop(engine);
    let mut engine = open(home)?;
    assert_eq!(engine.suspect_count(), 1);
    assert_eq!(engine.verify_suspect().await?, 1);
    assert_eq!(engine.verify_suspect().await?, 0);
    timeout(Duration::from_secs(8), async {
        let mut ticks = interval(Duration::from_millis(10));
        while engine.checking(&job.key) {
            ticks.tick().await;
            engine.tick().await?;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    assert_restored(offline_ready(&mut engine).await?, 2);
    let entry = &engine.queue.entries()[0];
    assert!(entry.complete());
    assert_eq!(entry.status(), Status::Seeding);
    let audit = engine.audit(&job.key).unwrap();
    assert_eq!(audit.bytes_read, job.data.len() as u64);
    assert_eq!(audit.mismatched_pieces, 0);
    engine.apply(Input::Stop(job.key.clone())).await?;
    engine.shutdown().await?;
    drop(engine);
    let mut engine = open(home)?;
    engine.tick().await?;
    assert!(engine.active.is_empty());
    engine.apply(Input::Resume(job.key)).await?;
    assert_restored(offline_ready(&mut engine).await?, 2);
    engine.shutdown().await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_resume_never_discards_a_new_trailing_range() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut engine, job) = offline_pair(dir.path()).await?;
    engine.apply(Input::Stop(job.key.clone())).await?;
    let mut extended = job.data[..BLOCK].to_vec();
    extended.extend_from_slice(b"keep");
    fs::write(&job.path, &extended)?;
    engine.apply(Input::Resume(job.key.clone())).await?;
    let entry = &engine.queue.entries()[0];
    assert!(matches!(entry.status(), Status::Failed(_)));
    assert_eq!(entry.last_known_downloaded(), Some(job.data.len() as u64));
    assert!(!entry.complete());
    assert!(engine.active.is_empty());
    assert_eq!(fs::read(&job.path)?, extended);
    assert!(engine.apply(Input::Resume(job.key)).await.is_err());
    engine.shutdown().await
}

async fn check_and_wait(engine: &mut Engine, key: &str) -> Result<()> {
    engine.verify_and_resume(key.into()).await?;
    timeout(Duration::from_secs(8), async {
        let mut ticks = interval(Duration::from_millis(10));
        while engine.checking(key) {
            ticks.tick().await;
            engine.tick().await?;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_check_follows_settings_and_resumes_selected_data_only() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut engine, job) = offline_pair(dir.path()).await?;
    engine.apply(Input::Stop(job.key.clone())).await?;
    let mut settings = engine.queue.settings().clone();
    settings.seed_after_completion = false;
    engine.apply(Input::Configure(settings.clone())).await?;
    check_and_wait(&mut engine, &job.key).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
    assert!(engine.queue.entries()[0].complete());
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    check_and_wait(&mut engine, &job.key).await?;
    offline_ready(&mut engine).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
    engine.apply(Input::Stop(job.key.clone())).await?;
    let mut data = job.data[..BLOCK].to_vec();
    data[0] ^= 1;
    fs::write(&job.path, &data)?;
    check_and_wait(&mut engine, &job.key).await?;
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.status(), Status::Downloading);
    assert!(!entry.complete());
    assert!(engine.audit(&job.key).is_none());
    engine.apply(Input::Stop(job.key.clone())).await?;
    fs::remove_file(&job.path)?;
    check_and_wait(&mut engine, &job.key).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Downloading);
    assert!(job.path.is_file());
    assert_eq!(fs::read(dir.path().join("pair/b.bin"))?, job.data[BLOCK..]);
    engine.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_never_truncates_an_extended_file_or_replaces_a_new_owner() -> Result<()> {
    for replace in [false, true] {
        let dir = tempfile::tempdir()?;
        let (mut engine, job) = offline_pair(dir.path()).await?;
        engine.apply(Input::Stop(job.key.clone())).await?;
        let mut data = job.data[..BLOCK].to_vec();
        if replace {
            fs::rename(&job.path, dir.path().join("previous.bin"))?;
            data[0] ^= 1;
        } else {
            data.extend_from_slice(b"keep");
        }
        fs::write(&job.path, &data)?;
        check_and_wait(&mut engine, &job.key).await?;
        assert!(matches!(
            engine.queue.entries()[0].status(),
            Status::Failed(_)
        ));
        assert!(engine.active.is_empty());
        assert_eq!(fs::read(&job.path)?, data);
        engine.shutdown().await?;
    }
    Ok(())
}
