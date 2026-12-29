use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn forced_download_runs_alongside_the_normal_slot_on_all_engines() -> Result<()> {
    for kind in [
        EngineKind::Rqbit,
        EngineKind::Libtorrent,
        EngineKind::Shardis,
    ] {
        tokio::time::timeout(Duration::from_secs(30), exercise(kind))
            .await
            .with_context(|| format!("force download timeout {kind:?}"))??;
    }
    Ok(())
}

async fn exercise(kind: EngineKind) -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path();
    let origin = root.join("source");
    let output = root.join("out");
    fs::create_dir(&origin)?;
    fs::create_dir(&output)?;
    let seed = local(&origin).await?;
    let rq = local(&output).await?;
    let mut engine = client(
        &root.join("queue.db"),
        &rq,
        root.join("profile/torrents"),
        kind,
    )?;

    // Neither job knows the seed yet. The first download must keep its
    // running worker for the entire test, even when the second finishes.
    for (name, value) in [("first", 1), ("second", 2)] {
        let file = origin.join(name);
        fs::write(&file, vec![value; 65539])?;
        let (torrent, handle) = seed
            .create_and_serve_torrent(&file, CreateTorrentOptions::default())
            .await?;
        handle.wait_until_completed().await?;
        let source = root.join(format!("{name}.torrent"));
        fs::write(&source, torrent.as_bytes()?)?;
        let preview = engine.preview(Source::File(source)).await?;
        engine.add(&preview, &output, vec![0]).await?;
    }
    let entries = engine.queue.entries();
    let first = entries[0].run_id().unwrap();
    let key = entries[1].torrent().key.clone();
    let force = |enabled| Input::SetForced {
        key: key.clone(),
        enabled,
    };
    assert_eq!(entries[1].status(), Status::Queued);
    engine.apply(force(true)).await?;
    assert_eq!(engine.active.len(), 2);
    engine.apply(force(false)).await?;
    assert_eq!(engine.active.len(), 1);
    assert_eq!(engine.queue.entries()[1].status(), Status::Queued);
    assert!(engine.active.contains_key(&first));

    engine
        .peers
        .insert(key.clone(), vec![seed.listen_addr().unwrap()]);
    engine.apply(force(true)).await?;
    assert_eq!(engine.queue.settings().max_downloads.unwrap().get(), 1);
    loop {
        engine.tick().await?;
        let entries = engine.queue.entries();
        assert_eq!(entries[0].run_id(), Some(first));
        assert_eq!(entries[0].status(), Status::Downloading);
        match entries[1].status() {
            Status::Seeding => break,
            Status::Downloading => assert!(entries[1].forced()),
            other => anyhow::bail!("unexpected second transfer {kind:?} {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(!engine.queue.entries()[1].forced());
    assert_eq!(
        fs::read(output.join("second"))?,
        fs::read(origin.join("second"))?
    );
    engine.shutdown().await?;
    seed.stop().await;
    Ok(())
}
