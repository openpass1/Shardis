use super::*;
use crate::metainfo;
use data_encoding::{BASE32_NOPAD, HEXLOWER};
use sha2::{Digest, Sha256};

fn torrent(passkey: &str) -> Vec<u8> {
    let url = format!("http://127.0.0.1:8123/announce?passkey={passkey}");
    format!(
        "d8:announce{}:{url}4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:123456789012345678907:privatei1eee",
        url.len()
    ).into_bytes()
}

fn shardis(home: &Path) -> Result<Engine> {
    let mut queue = Queue::open(home.join("queue.db"))?;
    let mut settings = queue.settings().clone();
    settings.auto_start = false;
    settings.engine = EngineKind::Shardis;
    queue.apply(now(), Input::Configure(settings))?;
    Engine::with_backend(
        queue,
        Backend::Shardis(shardis::Session::new(true)),
        home.join("profile/torrents"),
    )
}

#[tokio::test]
async fn private_requires_original_file_and_pins_the_announce_before_restart() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let input = dir.join("input.torrent");
    let raw = torrent("first-secret");
    fs::write(&input, &raw)?;
    assert!(metainfo::inspect_file(&input).is_err());
    assert!(metainfo::preview(raw.clone(), vec![], None).is_err());
    let mut engine = shardis(dir)?;
    let mut preview = engine.preview(Source::File(input)).await?;
    let key = preview.meta.key.clone();
    assert!(preview.meta.private && preview.meta.magnet().is_empty());
    let debug = format!("{:?}", preview.meta);
    assert!(!debug.contains("first-secret") && !debug.contains(&key));
    preview.peers.push(([127, 0, 0, 1], 12345).into());
    engine.add(&preview, dir, vec![0]).await?;
    assert!(!engine.peers.contains_key(&key));
    let saved = engine.queue.entries()[0].torrent().clone();
    let expected = format!("{key}.{:x}.private.torrent", Sha256::digest(&raw));
    assert_eq!(Path::new(&saved.source), engine.cache.join(expected));
    files::check_source(&saved, &engine.cache)?;
    assert!(Meta::load(&saved)?.0.private);
    // Neither the public cache name nor a path outside the profile is trusted.
    let mut other = saved.clone();
    let public = engine.cache.join(format!("{key}.v2.torrent"));
    fs::copy(&saved.source, &public)?;
    other.source = public.to_string_lossy().into_owned();
    assert!(Meta::load(&other).is_err());
    for bad in ["extra", "0", "01", "+1", "65536", "1.2"] {
        other.source = saved
            .source
            .replace(".private.", &format!(".{bad}.private."));
        assert!(files::check_source(&other, &engine.cache).is_err());
    }
    assert!(files::check_source(&saved, dir).is_err());
    engine.shutdown().await?;
    drop(engine);

    fs::write(&saved.source, torrent("other-secret"))?;
    let swapped = metainfo::inspect_shardis_file(Path::new(&saved.source))?;
    assert_eq!(swapped.meta.key, key);
    assert!(Meta::load(&saved).is_err());
    let mut restored = shardis(dir)?;
    assert!(!restored.meta.contains_key(&key));
    assert!(restored.repair(key.clone(), None).await.is_err());
    restored.apply(Input::Resume(key.clone())).await?;
    assert!(matches!(
        restored.queue.entries()[0].status(),
        Status::Failed(_)
    ));
    assert!(restored.active.is_empty());
    assert!(
        restored
            .log
            .iter()
            .all(|line| !line.contains("secret") && !line.contains(&key))
    );
    restored.remove(key, false).await?;
    assert_eq!(fs::read(&saved.source)?, torrent("other-secret"));
    restored.shutdown().await
}

#[tokio::test]
async fn private_cache_rolls_back_without_removing_unrelated_files() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let mut engine = shardis(dir)?;
    let input = dir.join("input.torrent");
    fs::write(&input, torrent("private-token"))?;
    let preview = metainfo::inspect_shardis_file(&input)?;
    let plan = || engine.plan(&preview, dir, vec![0], false);
    let mut rejected = plan()?;
    let source = PathBuf::from(&rejected.torrent.source);
    let manifest = source.with_extension("targets");
    fs::create_dir_all(&engine.cache)?;
    fs::write(&manifest, b"sentinel")?;
    assert!(rejected.reserve(&preview, &engine.cache).is_err());
    assert!(!source.exists() && !dir.join("x").exists());
    assert_eq!(fs::read(&manifest)?, b"sentinel");
    fs::remove_file(&manifest)?;
    let guard = plan()?.reserve(&preview, &engine.cache)?;
    fs::remove_file(&source)?;
    fs::write(&source, b"replacement")?;
    drop(guard);
    assert!(!manifest.exists());
    assert!(rejected.reserve(&preview, &engine.cache).is_err());
    assert_eq!(fs::read(&source)?, b"replacement");
    fs::remove_file(&source)?;
    // Invalid settings fail Input::AddAt after both files are in place.
    rejected.parent.clear();
    assert!(engine.commit(&preview, rejected).await.is_err());
    assert!(!dir.join("x").exists() && fs::read_dir(&engine.cache)?.next().is_none());
    assert!(engine.queue.entries().is_empty());
    engine.add(&preview, dir, vec![0]).await?;
    engine.remove(preview.meta.key.clone(), false).await?;
    assert!(!source.exists() && !manifest.exists() && input.exists());
    engine.shutdown().await
}

#[tokio::test]
async fn private_readd_after_losing_metadata_leaves_the_old_manifest_alone() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let mut engine = shardis(dir)?;
    let input = dir.join("input.torrent");
    fs::write(&input, torrent("private-token"))?;
    let preview = metainfo::inspect_shardis_file(&input)?;
    engine.add(&preview, dir, vec![0]).await?;
    let old = PathBuf::from(&engine.queue.entries()[0].torrent().source);
    let manifest = old.with_extension("targets");
    let original = fs::read(&manifest)?;
    fs::remove_file(&old)?;
    engine.remove(preview.meta.key.clone(), false).await?;
    fs::remove_dir(old.with_extension("parts"))?;
    assert_eq!(fs::read(&manifest)?, original);

    let plan = engine.plan(&preview, dir, vec![0], false)?;
    engine.commit(&preview, plan).await?;
    let saved = engine.queue.entries()[0].torrent().clone();
    assert_ne!(Path::new(&saved.source), old);
    files::check_source(&saved, &engine.cache)?;
    assert_eq!(Meta::load(&saved)?.1, preview.bytes);
    assert_eq!(metainfo::fallback_name(&saved), "Приватная раздача");
    assert_eq!(fs::read(&manifest)?, original);
    fs::write(&saved.source, torrent("other-token"))?;
    assert!(Meta::load(&saved).is_err());
    engine.shutdown().await
}

#[tokio::test]
async fn private_cache_collisions_require_a_new_plan_for_all_three_paths() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let mut engine = shardis(dir)?;
    let input = dir.join("input.torrent");
    fs::write(&input, torrent("private-token"))?;
    let preview = metainfo::inspect_shardis_file(&input)?;
    fs::create_dir_all(&engine.cache)?;
    let mut sentinels = Vec::new();
    let mut plan = engine.plan(&preview, dir, vec![0], false)?;
    for ext in ["parts", "targets", "torrent"] {
        let source = PathBuf::from(&plan.torrent.source);
        let mut path = source.with_extension(ext);
        if ext == "parts" {
            fs::create_dir(&path)?;
            path.push("0");
        }
        fs::write(&path, b"sentinel")?;
        sentinels.push(path);
        assert!(engine.commit(&preview, plan).await.is_err());
        assert!(engine.queue.entries().is_empty() && !dir.join("x").exists());
        plan = engine.plan(&preview, dir, vec![0], false)?;
        assert_ne!(Path::new(&plan.torrent.source), source);
    }
    let source = PathBuf::from(&plan.torrent.source);
    engine.commit(&preview, plan).await?;
    assert!(source.with_extension("parts").is_dir());
    assert!(Meta::load(engine.queue.entries()[0].torrent())?.0.private);
    engine.remove(preview.meta.key.clone(), false).await?;
    for path in sentinels {
        assert_eq!(fs::read(path)?, b"sentinel");
    }
    assert!(!source.exists() && !source.with_extension("parts").exists());
    engine.shutdown().await
}

#[tokio::test]
async fn adding_a_private_hash_revokes_an_unpolled_future() -> Result<()> {
    use std::net::{Ipv4Addr, UdpSocket};

    for at in [false, true] {
        let home = tempfile::tempdir()?;
        let dir = home.path();
        let input = dir.join("private.torrent");
        fs::write(&input, torrent("test-only"))?;
        let mut engine = shardis(dir)?;
        let router = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
        router.set_nonblocking(true)?;
        engine.lookups.nodes.push(router.local_addr()?);
        let preview = engine.preview(Source::File(input)).await?;
        let uri = format!("magnet:?xt=urn:btih:{}", preview.meta.key);
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let explicit = engine.preview(Source::Magnet(format!(
            "{uri}&x.pe={}",
            listener.local_addr()?
        )));
        let token = engine.public_lookup(&Source::Magnet(uri))?.unwrap();
        let future = engine.preview_public(token);
        let plan = engine.plan(&preview, dir, vec![0], false)?;
        let command = if at {
            Input::AddAt {
                torrent: plan.torrent,
                parent: plan.parent,
                subfolder: plan.subfolder,
            }
        } else {
            Input::Add(plan.torrent)
        };
        engine.apply(command).await?;
        assert!(future.await.is_err());
        assert!(explicit.await.is_err());
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert_eq!(
            router.recv_from(&mut [0; 512]).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        engine.shutdown().await?;
    }
    Ok(())
}

// Both admission paths check the durable queue on every backend.
pub(super) async fn assert_known_magnet_blocked(engine: &Engine, uri: String) {
    let source = Source::Magnet(uri);
    let error = engine.public_lookup(&source).err().unwrap();
    assert_eq!(error.to_string(), "Торрент уже в списке");
    let error = engine.preview(source).await.err().unwrap();
    assert_eq!(error.to_string(), "Торрент уже в списке");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_never_transfers_to_another_backend_or_resolves_a_known_magnet() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let input = dir.join("input.torrent");
    fs::write(&input, torrent("private-token"))?;
    let preview = metainfo::inspect_shardis_file(&input)?;
    let key = preview.meta.key.clone();
    let base32 = BASE32_NOPAD.encode(&HEXLOWER.decode(key.as_bytes())?);
    let cache = dir.join("profile/torrents");
    let db = dir.join("queue.db");
    let local_session = local(dir).await?;
    for kind in [EngineKind::Libtorrent, EngineKind::Rqbit] {
        let mut engine = client(&db, &local_session, cache.clone(), kind)?;
        assert!(engine.preview(Source::File(input.clone())).await.is_err());
        let plan = engine.plan(&preview, dir, vec![0], false)?;
        assert!(engine.commit(&preview, plan).await.is_err());
        assert!(!cache.exists() && !dir.join("x").exists());
    }

    let mut engine = shardis(dir)?;
    // The file can arrive while a one-time consent dialog is open.
    let bare = Source::Magnet(format!("magnet:?xt=urn:btih:{key}"));
    let token = engine
        .public_lookup(&bare)?
        .context("fresh bare BTIH should offer DHT discovery")?;
    engine.add(&preview, dir, vec![0]).await?;
    let error = engine.preview_public(token).await.err().unwrap();
    assert_eq!(error.to_string(), "Торрент уже в списке");
    let source = engine.queue.entries()[0].torrent().source.clone();
    engine.shutdown().await?;
    drop(engine);
    for kind in [
        EngineKind::Shardis,
        EngineKind::Libtorrent,
        EngineKind::Rqbit,
    ] {
        // The check applies even if the cached file cannot be parsed on open.
        fs::remove_file(&source)?;
        let mut engine = client(&db, &local_session, cache.clone(), kind)?;
        assert!(engine.meta.is_empty());
        for encoded in [key.clone(), key.to_uppercase(), base32.clone()] {
            let uri = format!("magnet:?%78t=urn%3Abtih%3A{encoded}");
            let explicit = Source::Magnet(format!("{uri}&x.pe=127.0.0.1:8124"));
            assert_known_magnet_blocked(&engine, uri).await;
            let err = engine.preview(explicit).await.err().unwrap();
            assert_eq!(err.to_string(), "Торрент уже в списке");
        }
        fs::copy(&input, &source)?;
        if kind != EngineKind::Shardis {
            assert!(engine.repair(key.clone(), None).await.is_err());
            engine.apply(Input::Resume(key.clone())).await?;
            let Status::Failed(reason) = engine.queue.entries()[0].status() else {
                anyhow::bail!("private job was not refused");
            };
            assert!(reason.contains("Shardis"));
            assert!(engine.active.is_empty());
        }
        engine.shutdown().await?;
    }
    Ok(())
}
