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
    engine.apply(Input::Stop(key.clone())).await?;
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
