use super::*;
use crate::metainfo;
use data_encoding::{BASE32_NOPAD, HEXLOWER};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use sha2::{Digest, Sha256};

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut hash = Sha1::new();
    hash.update(data);
    hash.finish()
}

// The v1 list puts the first pad before the empty file. Pure v2 would put
// the implicit gap after that file. Include a final explicit pad as well.
fn fixture(private: bool, wrong: Option<u8>) -> (Vec<u8>, String, [u8; 20]) {
    let mut info = b"d9:file treed1:ad0:d6:lengthi3e11:pieces root32:".to_vec();
    info.extend(Sha256::digest(b"abc"));
    info.extend(b"ee1:bd0:d6:lengthi0eee1:cd0:d6:lengthi2e11:pieces root32:");
    info.extend(Sha256::digest(if wrong == Some(2) { b"no" } else { b"ok" }));
    info.extend(
        concat!(
            "eee5:filesl",
            "d6:lengthi3e4:pathl1:aee",
            "d4:attr1:p6:lengthi16381e4:pathl4:.pad5:16381ee",
            "d6:lengthi0e4:pathl1:bee",
            "d6:lengthi2e4:pathl1:cee",
            "d4:attr1:p6:lengthi16382e4:pathl4:.pad5:16382ee",
            "e12:meta versioni2e4:name4:demo12:piece lengthi16384e6:pieces40:"
        )
        .bytes(),
    );
    let mut piece = vec![0; 16384];
    piece[..3].copy_from_slice(b"abc");
    info.extend(sha1(&piece));
    piece.fill(0);
    piece[..2].copy_from_slice(if wrong == Some(1) { b"no" } else { b"ok" });
    info.extend(sha1(&piece));
    let mut raw = vec![b'd'];
    if private {
        info.extend(b"7:privatei1e");
        let url = "http://127.0.0.1:8123/announce?passkey=original";
        raw.extend(format!("8:announce{}:{url}", url.len()).bytes());
    }
    info.push(b'e');
    let key = format!("{:x}", Sha256::digest(&info));
    let btih = sha1(&info);
    raw.extend(b"4:info");
    raw.extend(info);
    raw.extend(b"12:piece layersdee");
    (raw, key, btih)
}

#[tokio::test]
async fn hybrid_audit_requires_both_hashes_and_uses_v1_file_indices() -> Result<()> {
    for wrong in [None, Some(1), Some(2)] {
        let dir = tempfile::tempdir()?;
        let home = dir.path();
        let input = home.join("input.torrent");
        let (raw, key, btih) = fixture(false, wrong);
        fs::write(&input, &raw)?;
        assert!(metainfo::inspect_file(&input).is_err());
        assert!(metainfo::preview(raw, vec![], None).is_err());
        let mut engine = v2::open(home)?;
        let preview = engine.preview(Source::File(input)).await?;
        assert_eq!(preview.meta.key, key);
        assert_eq!(preview.hybrid_btih, Some(btih));
        assert_eq!(preview.selected, [0, 2, 3]);
        assert_eq!(preview.meta.selected_size(&[]), 5);
        assert!(
            preview
                .meta
                .magnet()
                .contains(&format!("urn:btmh:1220{key}"))
        );
        assert!(engine.plan(&preview, home, vec![1], false).is_err());
        let plan = engine.plan(&preview, home, preview.selected.clone(), false)?;
        engine.commit(&preview, plan).await?;
        let t = engine.queue.entries()[0].torrent().clone();
        files::check_source(&t, &engine.cache)?;
        assert!(
            preview
                .meta
                .magnet_for(&t)
                .contains(&format!("urn:btih:{}", HEXLOWER.encode(&btih)))
        );
        assert_eq!(
            cache_binding(&t).unwrap().btih.unwrap(),
            HEXLOWER.encode(&btih)
        );
        assert!(home.join("b").is_file() && !home.join(".pad").exists());
        fs::write(home.join("a"), b"abc")?;
        fs::write(home.join("c"), b"ok")?;
        v2::audit(&mut engine, &key).await?;
        let report = engine.audit(&key).unwrap();
        if wrong.is_some() {
            assert_eq!(report.mismatched, [3].into());
            assert_eq!(report.verified, 3);
            assert!(!engine.queue.entries()[0].complete());
        } else {
            assert!(report.problem().is_none());
            assert_eq!(report.verified, 5);
            engine.set_files(&key, vec![0, 2], false).await?;
            fs::remove_file(home.join("a"))?;
            v2::audit(&mut engine, &key).await?;
            let report = engine.audit(&key).unwrap();
            assert!(report.problem().is_none());
            assert_eq!(report.verified, 2);
            assert!(engine.repair(key.clone(), Some(4)).await.is_err());
        }
        engine.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn hybrid_checks_the_saved_alias_and_rechecks_conflicts_at_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let input = home.join("input.torrent");
    let (raw, key, btih) = fixture(false, None);
    fs::write(&input, raw)?;
    let mut engine = v2::open(home)?;
    let mut preview = engine.preview(Source::File(input)).await?;
    let alias = HEXLOWER.encode(&btih);
    preview.hybrid_btih = None;
    let forged = engine.plan(&preview, home, vec![0], false)?;
    assert!(engine.commit(&preview, forged).await.is_err());
    assert!(!engine.cache.exists());
    preview.hybrid_btih = Some(btih);
    for id in [&alias, &key[..40]] {
        let stale = engine.plan(&preview, home, vec![0], false)?;
        engine
            .apply(Input::Add(Torrent::new(id, "missing.torrent")))
            .await?;
        assert!(engine.plan(&preview, home, vec![0], false).is_err());
        assert!(engine.commit(&preview, stale).await.is_err());
        assert!(!engine.cache.exists());
        engine.apply(Input::Forget(id.to_owned())).await?;
    }
    engine.add(&preview, home, vec![0]).await?;
    let saved = engine.queue.entries()[0].torrent().clone();
    assert!(engine.plan(&preview, home, vec![0], false).is_err());
    for replacement in [
        format!("{key}.v2.torrent"),
        format!("{key}.{}.hybrid.torrent", "0".repeat(40)),
    ] {
        let mut other = saved.clone();
        other.source = engine
            .cache
            .join(replacement)
            .to_string_lossy()
            .into_owned();
        fs::copy(&saved.source, &other.source)?;
        files::check_source(&other, &engine.cache)?;
        assert!(Meta::load(&other).is_err());
    }
    for invalid in [
        alias.to_uppercase(),
        "0".repeat(39),
        "0".repeat(41),
        "z".repeat(40),
    ] {
        let mut other = saved.clone();
        other.source = saved.source.replace(&alias, &invalid);
        assert!(files::check_source(&other, &engine.cache).is_err());
    }
    engine.shutdown().await
}

#[tokio::test]
async fn private_cache_failures_hide_both_ids_in_status_and_log() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let input = home.join("input.torrent");
    let (raw, key, btih) = fixture(true, None);
    fs::write(&input, raw)?;
    let mut engine = v2::open(home)?;
    let preview = engine.preview(Source::File(input)).await?;
    engine.add(&preview, home, vec![0]).await?;
    let source = PathBuf::from(&engine.queue.entries()[0].torrent().source);
    let alias = HEXLOWER.encode(&btih);
    for path in [source.with_extension("targets"), source] {
        let link = home.join("other");
        fs::hard_link(&path, &link)?;
        for directory in [false, true] {
            if directory {
                fs::remove_file(&path)?;
                fs::create_dir(&path)?;
            }
            engine.apply(Input::Resume(key.clone())).await?;
            let Status::Failed(reason) = engine.queue.entries()[0].status() else {
                anyhow::bail!("unsafe cache file was not refused");
            };
            assert!(engine.active.is_empty());
            assert!(reason.contains(if directory {
                "папка"
            } else {
                "жёстких ссылок"
            }));
            assert!(engine.log.front().is_some_and(|line| line.contains(reason)));
            for line in std::iter::once(reason).chain(engine.log.iter().map(String::as_str)) {
                assert!(!line.contains(&key) && !line.contains(&alias));
                assert!(!line.contains(".private.") && !line.contains("passkey"));
            }
        }
        fs::remove_dir(&path)?;
        fs::rename(link, path)?;
    }
    engine.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_hybrid_blocks_both_wire_ids_without_cache_across_backends() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path().join("profile".repeat(12));
    fs::create_dir(&home)?;
    let input = home.join("input.torrent");
    let (raw, key, btih) = fixture(true, None);
    fs::write(&input, &raw)?;
    let mut engine = v2::open(&home)?;
    let preview = engine.preview(Source::File(input.clone())).await?;
    assert!(preview.meta.private && preview.meta.magnet().is_empty());
    engine.add(&preview, &home, vec![0]).await?;
    engine.set_files(&key, vec![3], true).await?;
    engine.apply(Input::Stop(key.clone())).await?;
    let saved = engine.queue.entries()[0].torrent().clone();
    assert!(saved.source.encode_utf16().count() > 260);
    assert!(!saved.source.contains("original"));
    assert_eq!(metainfo::fallback_name(&saved), "Приватная раздача");
    assert_eq!(Meta::load(&saved)?.1, raw);
    let cache = engine.cache.clone();
    engine.shutdown().await?;
    drop(engine);
    let rq = local(&home).await?;
    for kind in [
        EngineKind::Shardis,
        EngineKind::Libtorrent,
        EngineKind::Rqbit,
    ] {
        fs::remove_file(&saved.source)?;
        let mut engine = client(&home.join("queue.db"), &rq, cache.clone(), kind)?;
        assert!(engine.meta.is_empty());
        for id in [
            HEXLOWER.encode(&btih),
            BASE32_NOPAD.encode(&btih),
            key[..40].to_owned(),
        ] {
            let uri = format!("magnet:?xt=urn:btih:{id}");
            private::assert_known_magnet_blocked(&engine, uri).await;
        }
        assert!(engine.plan(&preview, &home, vec![0], false).is_err());
        fs::copy(&input, &saved.source)?;
        if kind != EngineKind::Shardis {
            assert!(engine.preview(Source::File(input.clone())).await.is_err());
            assert!(engine.repair(key.clone(), None).await.is_err());
            engine.apply(Input::Resume(key.clone())).await?;
            assert!(matches!(
                engine.queue.entries()[0].status(),
                Status::Failed(_)
            ));
            assert!(engine.active.is_empty());
        }
        engine.shutdown().await?;
    }
    let mut tampered = raw;
    let index = tampered.windows(8).position(|v| v == b"original").unwrap();
    tampered[index] = b'x';
    fs::write(&saved.source, tampered)?;
    assert!(Meta::load(&saved).is_err());
    let mut engine = v2::open(&home)?;
    assert!(engine.repair(key.clone(), None).await.is_err());
    engine.remove(key, false).await?;
    assert!(Path::new(&saved.source).exists());
    Ok(())
}

// The independent v1 seed enforces its own piece and block geometry. It
// rejects a short request for the last real bytes before a BEP 47 gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn hybrid_from_a_strict_librqbit_seed_downloads_only_real_file_bytes() -> Result<()> {
    use librqbit::{AddTorrent, AddTorrentOptions};
    use tokio::time::timeout;

    let origin = tempfile::tempdir()?;
    let target = tempfile::tempdir()?;
    let (raw, key, _) = fixture(false, None);
    fs::write(origin.path().join("a"), b"abc")?;
    fs::write(origin.path().join("b"), [])?;
    fs::write(origin.path().join("c"), b"ok")?;
    let input = origin.path().join("hybrid.torrent");
    fs::write(&input, &raw)?;
    let seed = local(origin.path()).await?;
    let options = AddTorrentOptions {
        overwrite: true,
        output_folder: Some(origin.path().to_str().unwrap().to_owned()),
        ..Default::default()
    };
    let handle = seed
        .add_torrent(AddTorrent::from_bytes(raw), Some(options))
        .await?
        .into_handle()
        .context("missing seed")?;
    let limit = Duration::from_secs(15);
    timeout(limit, handle.wait_until_completed())
        .await
        .context("legacy seed did not verify")??;
    let mut engine = v2::open(target.path())?;
    let mut settings = engine.queue.settings().clone();
    settings.seed_after_completion = true;
    settings.auto_start = true;
    engine.apply(Input::Configure(settings)).await?;
    let mut preview = engine.preview(Source::File(input)).await?;
    preview.peers.push(seed.listen_addr().unwrap());
    let plan = engine.plan(&preview, target.path(), preview.selected.clone(), false)?;
    engine.commit(&preview, plan).await?;
    timeout(limit, wait_for_seed(&mut engine))
        .await
        .context("legacy transfer stalled")??;
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.torrent().key, key);
    assert_eq!(entry.downloaded(), 5);
    assert_eq!(fs::read(target.path().join("a"))?, b"abc");
    assert_eq!(fs::read(target.path().join("c"))?, b"ok");
    assert!(!target.path().join(".pad").exists());
    engine.shutdown().await?;
    seed.stop().await;
    Ok(())
}
