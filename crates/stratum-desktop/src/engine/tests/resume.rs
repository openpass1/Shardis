use super::*;

pub(super) async fn wait_live(engine: &mut Engine) -> Result<RunId> {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            if let Status::Failed(reason) = entry.status() {
                anyhow::bail!("resume: {reason}");
            }
            if let Some(run) = entry.run_id()
                && engine.snapshot(run).is_some_and(|s| s.phase == Phase::Live)
            {
                return Ok(run);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rqbit_stop_invalidates_a_replaced_file_before_caching_the_pause() -> Result<()> {
    released_file_change(ReleaseCase::BeforeStop).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rqbit_stop_invalidates_a_replaced_file_before_the_first_resumed_poll() -> Result<()> {
    released_file_change(ReleaseCase::AfterResume).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_file_probe_keeps_the_invalidated_counter() -> Result<()> {
    released_file_change(ReleaseCase::Missing).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rqbit_stop_rechecks_a_release_before_the_queue_has_consumed_it() -> Result<()> {
    released_file_change(ReleaseCase::BeforePublish).await
}

enum ReleaseCase {
    BeforePublish,
    BeforeStop,
    AfterResume,
    Missing,
}

async fn released_file_change(case: ReleaseCase) -> Result<()> {
    const PIECE: usize = 32768;
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let db = home.join("queue.db");
    let seed = home.join("source");
    let target = home.join("out");
    fs::create_dir(&seed)?;
    fs::create_dir(&target)?;
    // Both files span two whole pieces, independent of directory order.
    let bytes = vec![44u8; 2 * PIECE];
    for name in ["a.bin", "b.bin"] {
        fs::write(seed.join(name), &bytes)?;
    }
    let server = local(&seed).await?;
    let (torrent, _) = server
        .create_and_serve_torrent(
            &seed,
            CreateTorrentOptions {
                piece_length: Some(PIECE as u32),
                ..Default::default()
            },
        )
        .await?;
    let path = home.join("sample.torrent");
    fs::write(&path, torrent.as_bytes()?)?;
    server.stop().await;

    let receiver = local(&target).await?;
    let mut engine = client(
        &db,
        &receiver,
        home.join("profile/torrents"),
        EngineKind::Rqbit,
    )?;
    let preview = engine.preview(Source::File(path)).await?;
    let key = preview.meta.key.clone();
    let mut prefs = engine.queue.settings().clone();
    prefs.auto_start = false;
    engine.apply(Input::Configure(prefs)).await?;
    engine.add(&preview, &target, vec![0, 1]).await?;
    let folder = files::output(engine.queue.entries()[0].torrent())?;
    let first = folder.join(&preview.meta.files[0].name);
    let second = folder.join(&preview.meta.files[1].name);
    fs::write(&first, &bytes)?;
    let mut incomplete = bytes;
    incomplete[PIECE] ^= 1;
    fs::write(&second, &incomplete)?;
    engine.apply(Input::Resume(key.clone())).await?;
    if matches!(case, ReleaseCase::BeforePublish) {
        let run = engine.queue.entries()[0].run_id().unwrap();
        let ready = engine.finish_signal();
        tokio::time::timeout(Duration::from_secs(10), async {
            while engine.active[&run].finishing.is_none() {
                engine.tick().await?;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            // The writer is closed, but tick hasn't consumed the reply.
            ready.notified().await;
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        assert!(
            engine
                .snapshot(run)
                .is_none_or(|s| s.phase == Phase::Checking)
        );
    } else {
        wait_live(&mut engine).await?;
        assert_eq!(engine.queue.entries()[0].downloaded(), (3 * PIECE) as u64);
    }
    assert_available(&first)?;
    if matches!(case, ReleaseCase::AfterResume) {
        engine.apply(Input::Stop(key.clone())).await?;
        #[cfg(unix)]
        assert!(engine.paused.is_some());
        // A filesystem without a journal always performs a fresh check.
        if engine.paused.is_none() {
            return engine.shutdown().await;
        }
        engine.apply(Input::Resume(key.clone())).await?;
        let run = engine.queue.entries()[0].run_id().unwrap();
        assert!(engine.active[&run].latest.is_none());
        assert_available(&first)?;
    }

    if matches!(case, ReleaseCase::Missing) {
        fs::remove_file(&first)?;
        tokio::time::timeout(Duration::from_secs(10), async {
            while !engine.audit(&key).is_some_and(|a| a.missing.contains(&0)) {
                engine.tick().await?;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        assert_eq!(engine.audit(&key).unwrap().verified, 0);
    } else {
        // Replace the released file without changing its size or timestamp.
        // No poll between the replacement and Stop may catch it for us.
        let modified = first.metadata()?.modified()?;
        fs::rename(&first, home.join("original.bin"))?;
        fs::write(&first, &incomplete)?;
        fs::File::options()
            .write(true)
            .open(&first)?
            .set_modified(modified)?;
        engine.apply(Input::Stop(key)).await?;
    }
    assert!(engine.active.is_empty());
    assert!(engine.paused.is_none());
    assert_available(&second)?;
    let check = |queue: &Queue| {
        let entry = &queue.entries()[0];
        if matches!(case, ReleaseCase::Missing) {
            assert!(matches!(entry.status(), Status::Failed(_)));
        } else {
            assert_eq!(entry.status(), Status::Stopped);
        }
        assert_eq!(entry.downloaded(), 0);
        assert!(!entry.complete());
    };
    check(&engine.queue);
    engine.shutdown().await?;
    drop(engine);
    check(&Queue::open(db)?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rqbit_reuses_only_an_unchanged_paused_download() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let target = home.join("out");
    let origin = home.join("sample.bin");
    fs::create_dir(&target)?;
    let mut bytes = vec![44u8; 3 * 32768];
    fs::write(&origin, &bytes)?;
    let server = local(home).await?;
    let (torrent, _) = server
        .create_and_serve_torrent(
            &origin,
            CreateTorrentOptions {
                piece_length: Some(32768),
                ..Default::default()
            },
        )
        .await?;
    let path = home.join("sample.torrent");
    fs::write(&path, torrent.as_bytes()?)?;
    server.stop().await;
    let receiver = local(&target).await?;
    let mut engine = client(
        &home.join("queue.db"),
        &receiver,
        home.join("profile/torrents"),
        EngineKind::Rqbit,
    )?;
    let preview = engine.preview(Source::File(path)).await?;
    let key = preview.meta.key.clone();
    let mut prefs = engine.queue.settings().clone();
    prefs.auto_start = false;
    engine.apply(Input::Configure(prefs)).await?;
    engine.add(&preview, &target, vec![0]).await?;
    let dest = target.join("sample.bin");
    bytes[32768] ^= 1;
    fs::write(&dest, &bytes)?;
    engine.apply(Input::Resume(key.clone())).await?;
    let run = wait_live(&mut engine).await?;
    assert_eq!(engine.queue.entries()[0].downloaded(), 65536);
    let initial = engine.handle(run).unwrap().clone();

    // Serve some of the verified data before the next engine tick. The
    // parked handle reports zero once librqbit has discarded its live state.
    let peer_dir = home.join("peer");
    fs::create_dir(&peer_dir)?;
    let peer = local(&peer_dir).await?;
    peer.add_torrent(
        librqbit::AddTorrent::from_bytes(torrent.as_bytes()?),
        Some(librqbit::AddTorrentOptions {
            initial_peers: Some(vec![listen_addr(&engine)]),
            ..Default::default()
        }),
    )
    .await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while initial.stats().uploaded_bytes == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    engine.apply(Input::Stop(key.clone())).await?;
    let sent = engine.queue.entries()[0].uploaded();
    assert!(sent > 0);
    peer.stop().await;
    assert!(engine.active.is_empty());
    assert_available(&dest)?;
    let cached = engine.paused.is_some();
    // NTFS journal availability can vary. Unix ctime is always present.
    #[cfg(unix)]
    assert!(cached);
    engine.apply(Input::Resume(key.clone())).await?;
    let resumed = wait_live(&mut engine).await?;
    assert_ne!(resumed, run);
    assert_eq!(
        Arc::ptr_eq(&initial, engine.handle(resumed).unwrap()),
        cached
    );
    assert_eq!(engine.queue.entries()[0].downloaded(), 65536);
    assert_eq!(engine.queue.entries()[0].uploaded(), sent);
    engine.apply(Input::Stop(key.clone())).await?;
    assert_available(&dest)?;
    // Overwrite one byte and deliberately restore length and mtime.
    let modified = dest.metadata()?.modified()?;
    tokio::time::sleep(Duration::from_millis(25)).await;
    bytes[0] ^= 1;
    fs::write(&dest, &bytes)?;
    fs::File::options()
        .write(true)
        .open(&dest)?
        .set_modified(modified)?;
    engine.apply(Input::Resume(key.clone())).await?;
    let checked = wait_live(&mut engine).await?;
    assert!(!Arc::ptr_eq(&initial, engine.handle(checked).unwrap()));
    assert_eq!(engine.queue.entries()[0].downloaded(), 32768);
    engine.apply(Input::Stop(key.clone())).await?;
    fs::remove_file(&dest)?;
    engine.apply(Input::Resume(key.clone())).await?;
    assert!(matches!(
        engine.queue.entries()[0].status(),
        Status::Failed(_)
    ));
    assert!(!dest.exists());
    assert!(engine.paused.is_none());
    engine.shutdown().await
}
