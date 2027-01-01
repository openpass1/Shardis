//! Original files enter the queue only after an explicit, verified seed request.
use std::{io::ErrorKind, net::Ipv4Addr, sync::atomic::AtomicBool};

use librqbit_sha1_wrapper::{ISha1, Sha1};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpSocket, UdpSocket},
    time::timeout,
};

use super::*;

fn open(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.db"))?,
        Backend::Shardis(shardis::Session::new(true)),
        home.join("profile/torrents"),
    )
}

fn create(path: &Path, ids: &[u32], output: &Path) -> Result<Preview> {
    let stop = AtomicBool::new(false);
    files::creator::Source::scan(path, &stop)?
        .prepare(ids, &Default::default())?
        .save(output, &stop, |_| {})
}

#[tokio::test]
async fn fast_import_rechecks_changed_time_and_reuses_only_verified_content() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let data = home.join("source.bin");
    fs::write(&data, b"original")?;
    let source = home.join("source.torrent");
    create(&data, &[0], &source)?;
    let preview = Preview::import_original(fs::read(&source)?)?;
    let key = preview.meta.key.clone();
    let mut engine = open(home)?;
    let checked =
        engine
            .original_context()?
            .check(preview, &data, &AtomicBool::new(false), |_| {})?;
    engine.import_original(checked, false, true).await?;

    let modified = data.metadata()?.modified()? + Duration::from_secs(60);
    fs::OpenOptions::new()
        .write(true)
        .open(&data)?
        .set_modified(modified)?;
    engine.apply(Input::Resume(key.clone())).await?;
    let id = super::resume::wait_live(&mut engine).await?;
    let Running::Shardis(task) = &engine.active[&id].handle else {
        unreachable!()
    };
    assert_eq!(task.restored, 0);
    engine.shutdown().await?;
    drop(engine);

    let mut engine = open(home)?;
    let id = super::resume::wait_live(&mut engine).await?;
    let Running::Shardis(task) = &engine.active[&id].handle else {
        unreachable!()
    };
    if cfg!(all(unix, not(feature = "engine-lab")))
        || std::env::var_os("SHARDIS_TEST_JOURNAL").is_some()
    {
        assert_eq!(task.restored, 1);
    }
    engine.apply(Input::Stop(key.clone())).await?;
    fs::write(&data, b"modified")?;
    fs::OpenOptions::new()
        .write(true)
        .open(&data)?
        .set_modified(modified)?;
    engine.apply(Input::Resume(key.clone())).await?;
    assert!(super::resume::wait_live(&mut engine).await.is_err());
    assert!(matches!(
        engine.queue.entries()[0].status(),
        Status::Failed(_)
    ));
    assert!(engine.active.is_empty());
    assert!(engine.repair(key.clone(), None).await.is_err());
    assert!(engine.remove(key, true).await.is_err());
    assert_eq!(fs::read(data)?, b"modified");
    engine.shutdown().await
}

#[tokio::test]
async fn fast_import_rejects_replacement_and_length_change_before_seeding() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let data = home.join("source.bin");
    fs::write(&data, b"original")?;
    let preview = create(&data, &[0], &home.join("source.torrent"))?;
    let meta = preview.meta.clone();
    let mut engine = open(home)?;
    let checked =
        engine
            .original_context()?
            .check(preview, &data, &AtomicBool::new(false), |_| {})?;
    engine.import_original(checked, false, true).await?;
    let torrent = engine.queue.entries()[0].torrent();
    let modified = data.metadata()?.modified()?;
    fs::write(&data, b"original+tail")?;
    assert!(files::original::Original::open(torrent, &meta).is_err());
    assert_eq!(fs::read(&data)?, b"original+tail");
    fs::rename(&data, home.join("old"))?;
    fs::write(&data, b"original")?;
    fs::OpenOptions::new()
        .write(true)
        .open(&data)?
        .set_modified(modified)?;
    assert!(files::original::Original::open(torrent, &meta).is_err());
    assert_eq!(fs::read(data)?, b"original");
    engine.shutdown().await
}

#[tokio::test]
async fn paused_import_never_starts_or_owns_payload_even_after_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let data = home.join("оригинал.bin");
    fs::write(&data, b"imported")?;
    let source = home.join("source.torrent");
    create(&data, &[0], &source)?;
    let preview = Preview::import_original(fs::read(&source)?)?;
    let key = preview.meta.key.clone();
    let renamed = home.join("другое имя.bin");
    fs::rename(&data, &renamed)?;
    let mut engine = open(home)?;
    let context = engine.original_context()?;
    let stop = AtomicBool::new(false);
    let checked = context.check(preview.clone(), &renamed, &stop, |_| {})?;
    engine.import_original(checked, false, true).await?;
    assert!(engine.active.is_empty());
    assert!(engine.original_context()?.contains(&key));
    let duplicate = context.check(preview, &renamed, &stop, |_| {})?;
    assert!(engine.import_original(duplicate, true, true).await.is_err());
    engine.shutdown().await?;
    drop(engine);
    let mut engine = open(home)?;
    engine.tick().await?;
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.status(), Status::Stopped);
    assert_eq!(entry.last_known_downloaded(), Some(8));
    assert_eq!(entry.downloaded(), 0);
    assert!(!entry.complete() && engine.active.is_empty());
    engine.apply(Input::Resume(key.clone())).await?;
    super::resume::wait_live(&mut engine).await?;
    engine.apply(Input::Stop(key.clone())).await?;
    engine.remove(key, false).await?;
    assert_eq!(fs::read(renamed)?, b"imported");
    assert!(source.exists());
    engine.shutdown().await
}

#[tokio::test]
async fn v2_creation_verifies_each_file_and_seeds_read_only_after_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let root = home.join("набор");
    fs::create_dir(&root)?;
    let first = root.join("a");
    let last = root.join("данные");
    let bytes = vec![47; 32769];
    fs::write(&first, b"ab")?;
    fs::write(root.join("b"), b"")?;
    fs::write(&last, &bytes)?;
    let stop = AtomicBool::new(false);
    let source = files::creator::Source::scan(&root, &stop)?;
    let options = files::creator::Options {
        v2: true,
        piece_size: Some(16384),
        ..Default::default()
    };
    let single = source
        .prepare(&[2], &options)?
        .save(&home.join("one.torrent"), &stop, |_| {})?;
    assert!(!single.meta.multi && single.meta.is_v2());
    assert_eq!(single.meta.name, "данные");
    let output = home.join("many.torrent");
    let plan = source.prepare(&[2, 0, 1], &options)?;
    assert_eq!(plan.total(), bytes.len() as u64 + 2);
    let preview = plan.save(&output, &stop, |_| {})?;
    assert!(preview.meta.multi && preview.meta.is_v2());
    assert!(preview.hybrid_btih.is_none());
    let key = preview.meta.key.clone();
    let mut engine = open(home)?;
    let context = engine.original_context()?;
    context.check(single, &last, &stop, |_| {})?;
    let mut checked_bytes = 0;
    let checked = context.check(Preview::open_original(&output)?, &root, &stop, |n| {
        checked_bytes = n
    })?;
    assert_eq!(checked_bytes, plan.total());
    engine.seed_original(checked).await?;
    super::resume::wait_live(&mut engine).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
    engine.shutdown().await?;
    drop(engine);
    let mut restored = open(home)?;
    super::resume::wait_live(&mut restored).await?;
    let entry = &restored.queue.entries()[0];
    assert_eq!(entry.torrent().key, key);
    assert_eq!(entry.status(), Status::Seeding);
    assert!(entry.torrent().original.is_some());
    assert!(restored.set_files(&key, vec![0], false).await.is_err());
    restored.shutdown().await?;
    assert_eq!(fs::read(first)?, b"ab");
    assert_eq!(fs::read(last)?, bytes);
    Ok(())
}

#[tokio::test]
async fn original_survives_stop_and_restart_and_cannot_be_edited_or_deleted() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let root = home.join("pair");
    fs::create_dir(&root)?;
    let first = root.join("a");
    let last = root.join("b");
    fs::write(&first, b"ab")?;
    fs::write(&last, b"c")?;
    let preview = create(&root, &[0, 1], &home.join("pair.torrent"))?;
    let key = preview.meta.key.clone();
    let stop = AtomicBool::new(false);
    let mut engine = open(home)?;
    let context = engine.original_context()?;
    let checked = context.check(preview, &root, &stop, |_| {})?;
    engine.tick().await?;
    assert!(engine.active.is_empty() && engine.queue.entries().is_empty());
    assert!(engine.meta.is_empty());
    engine.seed_original(checked).await?;
    super::resume::wait_live(&mut engine).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
    engine.apply(Input::Stop(key.clone())).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
    assert_available(&first)?;
    assert_available(&last)?;
    engine.apply(Input::Resume(key.clone())).await?;
    super::resume::wait_live(&mut engine).await?;
    engine.shutdown().await?;
    drop(engine);

    let mut restored = open(home)?;
    super::resume::wait_live(&mut restored).await?;
    let entry = &restored.queue.entries()[0];
    assert_eq!(entry.status(), Status::Seeding);
    assert_eq!(entry.torrent().key, key);
    assert!(entry.torrent().original.is_some());
    restored.apply(Input::Stop(key.clone())).await?;
    assert!(restored.set_files(&key, vec![0], true).await.is_err());
    assert!(restored.repair(key.clone(), Some(0)).await.is_err());
    assert!(restored.repair(key.clone(), None).await.is_err());
    assert!(restored.remove(key.clone(), true).await.is_err());
    assert_eq!(restored.queue.entries().len(), 1);
    assert_eq!(fs::read(&last)?, b"c");

    fs::rename(&last, home.join("saved"))?;
    fs::write(&last, b"z")?;
    restored.apply(Input::Resume(key.clone())).await?;
    let deadline = Instant::now() + Duration::from_secs(8);
    while !matches!(restored.queue.entries()[0].status(), Status::Failed(_)) {
        restored.tick().await?;
        ensure!(Instant::now() < deadline, "accepted a changed file");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(restored.active.is_empty());
    restored.remove(key, false).await?;
    assert!(restored.queue.entries().is_empty());
    assert_eq!(fs::read(first)?, b"ab");
    assert_eq!(fs::read(last)?, b"z");
    restored.shutdown().await
}

#[tokio::test]
async fn only_shardis_can_start_and_must_recheck_permission_and_identity() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let source = home.join("data");
    let input = home.join("data.torrent");
    fs::write(&source, b"abc")?;
    let preview = create(&source, &[0], &input)?;
    let stop = AtomicBool::new(false);
    let mut engine = open(home)?;
    let context = engine.original_context()?;
    let checked = context.check(preview, &source, &stop, |_| {})?;
    let mut settings = engine.queue.settings().clone();
    settings.seed_after_completion = false;
    engine.apply(Input::Configure(settings.clone())).await?;
    assert!(engine.original_context().is_err());
    assert!(engine.seed_original(checked).await.is_err());
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;

    let preview = engine.preview(Source::File(input.clone())).await?;
    let context = engine.original_context()?;
    let checked = context.check(preview, &source, &stop, |_| {})?;
    fs::rename(&source, home.join("saved"))?;
    fs::write(&source, b"xyz")?;
    assert!(engine.seed_original(checked).await.is_err());
    let wrong = engine.preview(Source::File(input)).await?;
    let context = engine.original_context()?;
    assert!(context.check(wrong, &source, &stop, |_| {}).is_err());
    assert!(engine.queue.entries().is_empty() && engine.active.is_empty());
    assert_eq!(fs::read(source)?, b"xyz");
    engine.shutdown().await?;
    drop(engine);

    let local_session = local(home).await?;
    let db = home.join("queue.db");
    let cache = home.join("profile/torrents");
    for kind in [EngineKind::Libtorrent, EngineKind::Rqbit] {
        let mut other = client(&db, &local_session, cache.clone(), kind)?;
        assert!(other.original_context().is_err());
        other.shutdown().await?;
    }
    Ok(())
}

const LOCAL: (Ipv4Addr, u16) = (Ipv4Addr::LOCALHOST, 0);

// A BEP 15 tracker authorizes exactly the TCP source port we reserved.
async fn announce(tracker: &UdpSocket, hash: &[u8], port: u16) -> Result<()> {
    let mut packet = [0; 256];
    let (n, from) = tracker.recv_from(&mut packet).await?;
    assert_eq!(n, 16);
    assert_eq!(&packet[8..12], &[0; 4]);
    let mut reply = [0; 26];
    reply[..8].copy_from_slice(&packet[8..16]);
    reply[8..16].fill(42);
    tracker.send_to(&reply[..16], from).await?;
    let (n, client) = tracker.recv_from(&mut packet).await?;
    assert!(n >= 98 && client == from);
    assert_eq!(&packet[8..12], &1_u32.to_be_bytes());
    assert_eq!(&packet[16..36], hash);
    assert_eq!(&packet[64..72], &[0; 8]); // left
    reply[..8].copy_from_slice(&packet[8..16]);
    reply[8..12].copy_from_slice(&300_u32.to_be_bytes());
    reply[12..16].copy_from_slice(&1_u32.to_be_bytes());
    reply[20..24].copy_from_slice(&Ipv4Addr::LOCALHOST.octets());
    reply[24..].copy_from_slice(&port.to_be_bytes());
    tracker.send_to(&reply, from).await?;
    Ok(())
}

async fn read_private(engine: &mut Engine, tracker: &UdpSocket, hash: &[u8]) -> Result<()> {
    let socket = TcpSocket::new_v4()?;
    socket.bind(LOCAL.into())?;
    let run = super::resume::wait_live(engine).await?;
    announce(tracker, hash, socket.local_addr()?.port()).await?;
    loop {
        engine.tick().await?;
        let sources = engine.snapshot(run).unwrap().sources.unwrap();
        if sources.tracker == Some(1) {
            assert!(sources.private && sources.dht.is_none() && sources.pex == 0);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut peer = socket.connect(listen_addr(engine)).await?;
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
    hello[25] = 0x10; // Offer extended messaging (including PEX) and DHT.
    hello[27] = 1;
    hello[28..48].copy_from_slice(hash);
    hello[48..].fill(42);
    peer.write_all(&hello).await?;
    peer.read_exact(&mut hello).await?;
    assert_eq!(hello[20..28], [0; 8]);
    assert_eq!(&hello[28..48], hash);
    let mut bitfield = [0; 6];
    peer.read_exact(&mut bitfield).await?;
    assert_eq!(bitfield, [0, 0, 0, 2, 5, 0x80]);
    peer.write_all(&[0, 0, 0, 1, 2]).await?;
    let mut unchoke = [0; 5];
    peer.read_exact(&mut unchoke).await?;
    assert_eq!(unchoke, [0, 0, 0, 1, 1]);
    let mut request = [0; 17];
    request[3] = 13;
    request[4] = 6;
    request[16] = 3;
    peer.write_all(&request).await?;
    let mut piece = [0; 16];
    peer.read_exact(&mut piece).await?;
    assert_eq!(&piece, b"\0\0\0\x0c\x07\0\0\0\0\0\0\0\0abc");
    Ok(())
}

#[tokio::test]
async fn private_original_has_no_public_discovery_and_pins_the_announce() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let tracker = UdpSocket::bind(LOCAL).await?;
    let node = std::net::UdpSocket::bind(LOCAL)?;
    node.set_nonblocking(true)?;
    let mut engine = open(home)?;
    let Backend::Shardis(session) = &engine.backend else {
        unreachable!()
    };
    assert!(session.dht_enabled());
    session.use_test_node(node.local_addr()?);
    let url = format!("udp://{}/announce", tracker.local_addr()?);
    let mut raw = format!(
        "d8:announce{}:{url}4:infod6:lengthi3e4:name10:remote.bin12:piece lengthi16384e6:pieces20:",
        url.len()
    )
    .into_bytes();
    let mut sha = Sha1::new();
    sha.update(b"abc");
    raw.extend_from_slice(&sha.finish());
    raw.extend_from_slice(b"7:privatei1eee");
    let input = home.join("private.torrent");
    fs::write(&input, &raw)?;
    let source = home.join("local.bin");
    fs::write(&source, b"abc")?;
    let conflict = create(&source, &[0], &home.join("local.torrent"))?;
    engine.plan(&conflict, home, vec![0], false)?;
    let preview = engine.preview(Source::File(input)).await?;
    let key = preview.meta.key.clone();
    let hash = data_encoding::HEXLOWER.decode(key.as_bytes())?;
    let stop = AtomicBool::new(false);
    let context = engine.original_context()?;
    let checked = context.check(preview, &source, &stop, |_| {})?;
    let silent = tracker.try_recv_from(&mut [0]).unwrap_err();
    assert_eq!(silent.kind(), ErrorKind::WouldBlock);
    engine.seed_original(checked).await?;
    let transfer = read_private(&mut engine, &tracker, &hash);
    timeout(Duration::from_secs(15), transfer).await??;
    assert!(engine.plan(&conflict, home, vec![0], false).is_err());
    let saved = engine.queue.entries()[0].torrent().clone();
    engine.shutdown().await?;
    drop(engine);
    let silent = node.recv_from(&mut [0]).unwrap_err();
    assert_eq!(silent.kind(), ErrorKind::WouldBlock);
    assert!(!home.join("remote.bin").exists());

    // The info hash still matches after the tracker alone has changed.
    let at = raw.windows(9).position(|w| w == b"/announce").unwrap();
    raw[at + 1] = b'x';
    fs::write(&saved.source, &raw)?;
    let swapped = crate::metainfo::inspect_shardis_file(Path::new(&saved.source))?;
    assert_eq!(swapped.meta.key, key);
    assert!(Meta::load(&saved).is_err());
    let mut restored = open(home)?;
    restored.tick().await?;
    assert!(restored.active.is_empty() && !restored.meta.contains_key(&key));
    assert_eq!(fs::read(source)?, b"abc");
    restored.shutdown().await
}

#[tokio::test]
async fn original_seeds_the_full_padding_piece_without_counting_it_as_user_data() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let root = home.join("local");
    fs::create_dir(&root)?;
    fs::write(root.join("a"), b"abc")?;
    fs::write(root.join("b"), b"def")?;
    fs::write(root.join(".pad"), b"untouched")?;
    let mut raw = b"d4:infod5:filesl\
        d6:lengthi3e4:pathl1:aee\
        d4:attr1:p6:lengthi32765e4:pathl4:.pad5:32765ee\
        d6:lengthi3e4:pathl1:beee\
        4:name4:site12:piece lengthi16384e6:pieces60:"
        .to_vec();
    let mut bytes = b"abc".to_vec();
    bytes.resize(32 * 1024, 0);
    bytes.extend_from_slice(b"def");
    for part in bytes.chunks(16 * 1024) {
        let mut hash = Sha1::new();
        hash.update(part);
        raw.extend(hash.finish());
    }
    raw.extend_from_slice(b"ee");
    let file = home.join("from-site.torrent");
    fs::write(&file, raw)?;
    let preview = Preview::open_original(&file)?;
    let stop = AtomicBool::new(false);
    let mut engine = open(home)?;
    let context = engine.original_context()?;
    let checked = context.check(preview, &root, &stop, |_| {})?;
    engine.seed_original(checked).await?;
    let run = super::resume::wait_live(&mut engine).await?;
    assert_eq!(engine.pieces(run)?, [true; 3]);
    assert_eq!(engine.queue.entries()[0].downloaded(), 6);
    assert_eq!(fs::read(root.join(".pad"))?, b"untouched");
    engine.shutdown().await
}

#[tokio::test]
async fn import_preflight_matches_wire_prefix_and_hybrid_alias_without_metadata() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let file = home.join("data");
    fs::write(&file, b"abc")?;
    let preview = create(&file, &[0], &home.join("data.torrent"))?;
    let id = &preview.meta.key;
    let mut engine = open(home)?;
    let mut settings = engine.queue.settings().clone();
    settings.auto_start = false;
    engine.apply(Input::Configure(settings)).await?;
    let hybrid = "ab".repeat(32);
    let source = format!("{hybrid}.{id}.hybrid.torrent");
    engine
        .apply(Input::Add(Torrent::new(&hybrid, source)))
        .await?;
    let context = engine.original_context()?;
    for key in [
        id.to_ascii_uppercase(),
        hybrid[..40].to_string(),
        format!("{id}{}", "00".repeat(12)),
    ] {
        assert!(context.contains(&key));
        assert!(engine.check_identity(&key, None, false).is_err());
    }
    let failure = context.preview_import(&preview, &file).unwrap_err();
    assert_eq!(
        files::OriginalPlan::problem_code(&failure),
        Some("already_added")
    );
    assert!(!CheckedOriginal::saved(&failure));
    // Missing metadata must not let an unrelated path bypass reservations.
    let other = home.join("other");
    fs::write(&other, b"def")?;
    let different = create(&other, &[0], &home.join("other.torrent"))?;
    let failure = context.preview_import(&different, &other).unwrap_err();
    assert_eq!(
        files::OriginalPlan::problem_code(&failure),
        Some("unverified_paths")
    );
    engine.shutdown().await
}

#[tokio::test]
async fn saved_original_with_a_failed_start_cannot_be_imported_twice() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let file = home.join("data");
    fs::write(&file, b"abc")?;
    let preview = create(&file, &[0], &home.join("data.torrent"))?;
    let key = preview.meta.key.clone();
    let mut engine = open(home)?;
    let checked = engine.original_context()?.check(
        preview.clone(),
        &file,
        &AtomicBool::new(false),
        |_| {},
    )?;
    engine.import_original(checked, false, false).await?;
    // Force the same start/report/drain path as an immediate launch. The
    // service sees Ok from apply even though opening the task has failed.
    fs::remove_file(&engine.queue.entries()[0].torrent().source)?;
    engine.apply(Input::Resume(key.clone())).await?;
    let error = engine.check_import_start(&key).unwrap_err();
    assert!(CheckedOriginal::saved(&error));
    assert_eq!(
        files::OriginalPlan::problem_code(&error),
        Some("start_failed")
    );
    assert!(
        engine
            .original_context()?
            .preview_import(&preview, &file)
            .is_err()
    );
    assert_eq!(engine.queue.entries().len(), 1);
    assert_eq!(fs::read(&file)?, b"abc");
    engine.shutdown().await
}
