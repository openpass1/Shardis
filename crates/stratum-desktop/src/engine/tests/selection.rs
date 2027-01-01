use super::*;

#[tokio::test]
async fn flat_v1_paths_in_an_existing_queue_keep_their_files_reserved() -> Result<()> {
    use crate::metainfo::{Admission, inspect_file};

    let home = tempfile::tempdir()?;
    let cache = home.path().join("torrents");
    let target = home.path().join("data");
    fs::create_dir(&cache)?;
    fs::create_dir(&target)?;
    fs::write(target.join("ok"), b"a")?;
    // An alpha.34 queue with a normal selected file and a deep skipped file.
    let raw = format!(
        "d4:infod5:filesld6:lengthi1e4:pathl2:okeed6:lengthi1e4:pathl{}eee4:name4:demo12:piece lengthi16384e6:pieces20:12345678901234567890ee",
        "1:x".repeat(101)
    );
    let key = librqbit::torrent_from_bytes(raw.as_bytes())?
        .info_hash
        .as_string();
    let source = cache.join(format!("{key}.v2.torrent"));
    fs::write(&source, &raw)?;
    assert!(inspect_file(&source).is_err());
    let mut torrent = Torrent::new(&key, source.to_string_lossy());
    torrent.files = vec![0];
    torrent.directory = Some(target.to_string_lossy().into_owned());
    let db = home.path().join("queue.sqlite");
    {
        let mut queue = Queue::open(&db)?;
        let mut settings = queue.settings().clone();
        settings.auto_start = false;
        settings.engine = EngineKind::Shardis;
        queue.apply(now(), Input::Configure(settings))?;
        queue.apply(now(), Input::Add(torrent.clone()))?;
    }

    let mut engine = Engine::with_backend(
        Queue::open(&db)?,
        Backend::Shardis(shardis::Session::new(true)),
        cache,
    )?;
    let meta = engine.meta.get(&key).expect("queued metadata");
    assert_eq!(meta.files.len(), 2);
    assert_eq!(engine.occupied("")?.len(), 1);
    engine
        .backend
        .validate(meta, raw.as_bytes(), Admission::Queued(&key))?;
    assert!(
        engine
            .backend
            .validate(meta, raw.as_bytes(), Admission::New)
            .is_err()
    );

    let changed = raw.replace("4:demo", "4:swap");
    fs::write(&source, &changed)?;
    assert!(Meta::load(&torrent).is_err());
    assert!(
        Admission::Queued(&key)
            .parse(changed.as_bytes(), shardis_engine::network::Scope::Loopback)
            .is_err()
    );
    fs::write(&source, &raw)?;
    engine.remove(key, false).await?;
    assert_eq!(fs::read(target.join("ok"))?, b"a");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn edit_selection_across_engines() -> Result<()> {
    for kind in [
        EngineKind::Rqbit,
        EngineKind::Libtorrent,
        EngineKind::Shardis,
    ] {
        tokio::time::timeout(Duration::from_secs(40), exercise(kind))
            .await
            .with_context(|| format!("selection timeout {kind:?}"))??;
    }
    Ok(())
}

async fn exercise(kind: EngineKind) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let db = home.join("queue.sqlite");
    let cache = home.join("profile/torrents");
    let seed = home.join("seed");
    let target = home.join("downloads");
    fs::create_dir(&seed)?;
    fs::create_dir(&target)?;
    fs::write(seed.join("a.bin"), vec![1; 32768 + 55])?;
    fs::write(seed.join("b.bin"), vec![2; 65536 + 77])?;
    let server = local(&seed).await?;
    let (torrent, handle) = server
        .create_and_serve_torrent(
            &seed,
            CreateTorrentOptions {
                piece_length: Some(32768),
                ..Default::default()
            },
        )
        .await?;
    handle.wait_until_completed().await?;
    let path = home.join("sample.torrent");
    fs::write(&path, torrent.as_bytes()?)?;
    let session = local(&target).await?;
    let preview = inspect(
        session.clone(),
        Source::File(path),
        vec![server.listen_addr().unwrap()],
    )
    .await?;
    let key = preview.meta.key.clone();
    let folder = target.join("seed");
    let first = folder.join(&preview.meta.files[0].name);
    let second = folder.join(&preview.meta.files[1].name);
    let mut engine = client(&db, &session, cache.clone(), kind)?;
    engine.add(&preview, &target, vec![0]).await?;
    let original = engine.queue.entries()[0].run_id();
    assert!(engine.set_files(&key, vec![], true).await.is_err());
    assert!(engine.set_files(&key, vec![3], true).await.is_err());
    assert!(engine.set_files(&key, vec![0], false).await.is_err());
    fs::write(&second, b"unrelated")?;
    assert!(engine.set_files(&key, vec![1], true).await.is_err());
    assert_eq!(fs::read(&second)?, b"unrelated");
    assert_eq!(engine.queue.entries()[0].run_id(), original);
    fs::remove_file(&second)?;
    wait_for_seed(&mut engine).await?;
    engine.apply(Input::Stop(key.clone())).await?;
    engine.set_files(&key, vec![1, 1], true).await?;
    assert!(engine.queue.entries()[0].torrent().files.is_empty());
    assert!(!engine.queue.entries()[0].complete());
    wait_for_seed(&mut engine).await?;
    let one = fs::read(seed.join(&preview.meta.files[0].name))?;
    let two = fs::read(seed.join(&preview.meta.files[1].name))?;
    assert_eq!(fs::read(&first)?, one);
    assert_eq!(fs::read(&second)?, two);
    server.stop().await;
    engine.peers.clear();

    // Both halves of the shared piece must still verify offline.
    engine.set_files(&key, vec![1], false).await?;
    wait_for_seed(&mut engine).await?;
    assert_eq!(engine.queue.entries()[0].downloaded(), one.len() as u64);
    assert_eq!(fs::read(&second)?, two);
    engine.set_files(&key, vec![1], true).await?;
    wait_for_seed(&mut engine).await?;
    engine.apply(Input::Stop(key.clone())).await?;
    engine.set_files(&key, vec![0], false).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
    assert!(engine.active.is_empty());
    engine.shutdown().await?;
    drop(engine);

    let session = local(&target).await?;
    let mut engine = client(&db, &session, cache, kind)?;
    assert_eq!(engine.queue.entries()[0].torrent().files, [1]);
    // The row is already part of the selection. Download still needs to
    // restart the paused transfer after a session change.
    engine.set_files(&key, vec![1], true).await?;
    wait_for_seed(&mut engine).await?;
    assert_eq!(engine.queue.entries()[0].downloaded(), two.len() as u64);
    fs::write(&first, b"external edit")?;
    assert!(engine.set_files(&key, vec![0, 1], true).await.is_err());
    assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
    engine.remove(key, true).await?;
    assert!(!second.exists());
    assert_eq!(fs::read(&first)?, b"external edit");
    engine.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expanding_shared_piece_reuses_private_bytes_offline() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let seed = home.join("source");
    let target = home.join("out");
    fs::create_dir(&seed)?;
    fs::create_dir(&target)?;
    fs::write(seed.join("a"), vec![7; 728])?;
    fs::write(seed.join("b"), vec![9; 131])?;
    let server = local(&seed).await?;
    let (torrent, _) = server
        .create_and_serve_torrent(
            &seed,
            CreateTorrentOptions {
                piece_length: Some(32768),
                ..Default::default()
            },
        )
        .await?;
    let path = home.join("sample.torrent");
    fs::write(&path, torrent.as_bytes()?)?;
    let session = local(&target).await?;
    let preview = inspect(
        session.clone(),
        Source::File(path),
        vec![server.listen_addr().unwrap()],
    )
    .await?;
    let key = preview.meta.key.clone();
    let mut engine = client(
        &home.join("queue.db"),
        &session,
        home.join("profile/cache"),
        EngineKind::Rqbit,
    )?;
    engine.add(&preview, &target, vec![0]).await?;
    tokio::time::timeout(Duration::from_secs(15), wait_for_seed(&mut engine)).await??;
    let second = target.join("source").join(&preview.meta.files[1].name);
    assert!(!second.exists());
    server.stop().await;
    engine.peers.clear();
    engine.set_files(&key, vec![0, 1], true).await?;
    tokio::time::timeout(Duration::from_secs(8), wait_for_seed(&mut engine)).await??;
    assert_eq!(engine.queue.entries()[0].downloaded(), 859);
    assert_eq!(
        fs::read(second)?,
        fs::read(seed.join(&preview.meta.files[1].name))?
    );
    engine.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn edit_an_unfinished_download_without_keeping_its_old_worker() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let seed = home.join("source");
    let target = home.join("out");
    fs::create_dir(&seed)?;
    fs::create_dir(&target)?;
    for name in ["a", "b"] {
        fs::write(seed.join(name), vec![3; 65536])?;
    }
    let server = local(&seed).await?;
    let (torrent, _) = server
        .create_and_serve_torrent(
            &seed,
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
        home.join("profile/cache"),
        EngineKind::Rqbit,
    )?;
    let preview = engine.preview(Source::File(path)).await?;
    let key = preview.meta.key.clone();
    engine.add(&preview, &target, vec![0, 1]).await?;
    let old = super::resume::wait_live(&mut engine).await?;
    engine.set_files(&key, vec![0], false).await?;
    let new = super::resume::wait_live(&mut engine).await?;
    assert_ne!(old, new);
    assert!(!engine.active.contains_key(&old));
    assert!(engine.paused.is_none());
    assert_eq!(engine.queue.entries()[0].torrent().files, [1]);
    let first = target.join("source").join(&preview.meta.files[0].name);
    assert_available(&first)?;
    engine.shutdown().await
}
