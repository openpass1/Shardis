use super::*;
use crate::metainfo;
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicBool;

const PIECE: usize = 16 * 1024;
const TOKEN: &str = "tracker-secret";

fn leaf(data: &mut Vec<u8>, size: usize, root: &[u8]) {
    data.extend(format!("d0:d6:lengthi{size}e11:pieces root32:").bytes());
    data.extend_from_slice(root);
    data.extend(b"ee");
}

// Independently encode three files. The first and last are each shorter than
// a piece. The middle file has two leaves, including a one-byte tail.
fn fixture(private: bool) -> (Vec<u8>, String) {
    let mut layer = Sha256::digest([7; PIECE]).to_vec();
    layer.extend(Sha256::digest(b"!"));
    let root = Sha256::digest(&layer);
    let mut info = b"d9:file treed1:a".to_vec();
    leaf(&mut info, 3, &Sha256::digest(b"abc"));
    info.extend(b"1:dd1:b");
    leaf(&mut info, PIECE + 1, &root);
    info.extend(b"e1:z");
    leaf(&mut info, 2, &Sha256::digest(b"zz"));
    info.extend(b"e12:meta versioni2e4:name4:demo12:piece lengthi16384e");
    let mut raw = vec![b'd'];
    if private {
        info.extend(b"7:privatei1e");
        let url = format!("http://127.0.0.1:8123/announce?passkey={TOKEN}");
        raw.extend(format!("8:announce{}:{url}", url.len()).bytes());
    }
    info.push(b'e');
    let key = format!("{:x}", Sha256::digest(&info));
    raw.extend(b"4:info");
    raw.extend(info);
    raw.extend(b"12:piece layersd32:");
    raw.extend(root);
    raw.extend(b"64:");
    raw.extend(layer);
    raw.extend(b"ee");
    (raw, key)
}

#[tokio::test]
async fn v2_single_file_uses_the_leaf_path_and_refuses_an_incomplete_hybrid() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("input.torrent");
    let mut raw = b"d4:infod9:file treed5:a.bin".to_vec();
    leaf(&mut raw, 3, &Sha256::digest(b"abc"));
    raw.extend(b"e12:meta versioni2e4:name4:demo12:piece lengthi16384ee12:piece layersdee");
    fs::write(&path, raw)?;
    let file = metainfo::inspect_shardis_file(&path)?;
    assert!(!file.meta.multi);
    assert_eq!(file.meta.name, "demo");
    assert_eq!(file.meta.files[0].name, "a.bin");
    assert_eq!(file.selected, [0]);
    let data = dir.path().join("a.bin");
    fs::write(&data, b"abc")?;
    let mut engine = open(dir.path())?;
    let context = engine.original_context()?;
    let checked = context.check(file.clone(), &data, &AtomicBool::new(false), |_| {})?;
    engine.seed_original(checked).await?;
    super::resume::wait_live(&mut engine).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
    engine.shutdown().await?;
    // A v1 deserializer alone accepts unknown fields, so use an otherwise
    // valid v1 payload whose tree and version declare a hybrid.
    let hybrid = b"d4:infod9:file treede6:lengthi1e12:meta versioni2e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890ee";
    fs::write(&path, hybrid)?;
    assert!(metainfo::inspect_file(&path).is_err());
    assert!(metainfo::inspect_shardis_file(&path).is_err());
    for topic in ["xt=urn:btmh:", "XT=URN:BTMH:", "%58t=UrN%3ABtMh%3A"] {
        let magnet = format!(
            "magnet:?xt=urn:btih:{}&{topic}1220{}",
            "a".repeat(40),
            file.meta.key
        );
        use shardis_engine::{magnet::Magnet, network::Scope};
        for scope in [Scope::Loopback, Scope::Public] {
            assert!(Magnet::parse_in(scope, &magnet).is_ok());
        }
    }
    Ok(())
}

#[test]
fn v1_detection_skips_opaque_values_and_bounds_untrusted_numbers_and_depth() -> Result<()> {
    let info = "d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890e";
    let extension = "d12:meta versioni2e9:file treedee";
    let raw = format!(
        "d4:info{info}7:comment{}:{extension}5:extra{extension}e",
        extension.len()
    );
    let v1 = metainfo::preview(raw.into_bytes(), vec![], None)?;
    assert!(!v1.meta.is_v2());
    assert!(!v1.meta.magnet().is_empty());
    for raw in [
        format!("d4:info{info}4:info{info}e"),
        format!("d4:info{info}12:piece layersdee"),
        format!("d4:info{info}1:x10000000000000000000000:ae"),
        format!("d4:info{info}1:xi92233720368547758080ee"),
        format!("d4:info{info}1:x{}{}e", "l".repeat(256), "e".repeat(256)),
        format!("d4:info{}e", info.replace("i16384e", "i4294967296e")),
    ] {
        assert!(metainfo::preview(raw.into_bytes(), vec![], None).is_err());
    }
    Ok(())
}

#[test]
fn v1_counts_blocks_per_piece_and_limits_the_librqbit_empty_hash_exception() {
    use librqbit_sha1_wrapper::{ISha1, Sha1};
    let parses = |size: u64, piece: u32, hashes: &[u8]| {
        let mut raw = format!(
            "d4:infod6:lengthi{size}e4:name1:x12:piece lengthi{piece}e6:pieces{}:",
            hashes.len()
        )
        .into_bytes();
        raw.extend(hashes);
        raw.extend(b"ee");
        metainfo::preview(raw, vec![], None).is_ok()
    };
    let mut hashes = vec![7; 40];
    assert!(!parses(16384, 16384, &hashes));
    hashes[20..].copy_from_slice(&Sha1::new().finish());
    assert!(parses(16384, 16384, &hashes));
    assert!(!parses(16383, 16384, &hashes));
    hashes.extend(Sha1::new().finish());
    assert!(!parses(16384, 16384, &hashes));
    // 32768 pieces, each containing 131072 blocks even though the
    // allocation is shorter than 2^32 * 16 KiB.
    let piece = (1 << 31) - 4096u32;
    assert!(!parses(
        u64::from(piece) * 32768,
        piece,
        &vec![1; 20 * 32768]
    ));
}

pub(super) fn open(home: &Path) -> Result<Engine> {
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

pub(super) async fn audit(engine: &mut Engine, key: &str) -> Result<()> {
    engine.verify(key.to_owned()).await?;
    tokio::time::timeout(Duration::from_secs(8), async {
        while engine.checking(key) {
            engine.poll_integrity().await?;
            tokio::task::yield_now().await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(engine.audit(key).is_some());
    Ok(())
}

#[tokio::test]
async fn per_torrent_rules_follow_the_job_and_ignore_private_peer_hints() -> Result<()> {
    for private in [false, true] {
        let dir = tempfile::tempdir()?;
        let home = dir.path();
        let input = home.join("input.torrent");
        let (raw, key) = fixture(private);
        fs::write(&input, &raw)?;
        let mut engine = open(home)?;
        let preview = engine.preview(Source::File(input)).await?;
        engine.add(&preview, home, vec![0]).await?;
        let mut rules = engine.rules(&key)?;
        rules.high = vec![1];
        assert!(engine.set_rules(&key, rules.clone()).is_err());
        rules.high = vec![4, 0, 0];
        rules.remember = true;
        rules.super_seed = true;
        rules.ratio_percent = 125;
        engine.set_rules(&key, rules)?;
        drop(engine);
        let mut reopened = open(home)?;
        let rules = reopened.rules(&key)?;
        assert_eq!(rules.high, [0, 4]);
        assert_eq!(rules.remember, !private);
        assert_eq!(rules.super_seed, !private);
        assert_eq!(rules.ratio_percent, 125);
        reopened.remove(key.clone(), false).await?;
        assert!(reopened.rules(&key).is_err());
        assert!(!reopened.policies.contains_key(&key));
    }
    Ok(())
}

#[tokio::test]
async fn aligned_selection_audit_and_repair_survive_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let input = home.join("input.torrent");
    let (raw, key) = fixture(false);
    fs::write(&input, &raw)?;
    let mut engine = open(home)?;
    let preview = engine.preview(Source::File(input)).await?;
    assert!(
        preview.meta.is_v2()
            && preview.meta.multi
            && preview
                .meta
                .magnet()
                .starts_with(&format!("magnet:?xt=urn:btmh:1220{key}"))
    );
    assert_eq!(preview.meta.key, key);
    assert_eq!(preview.selected, [0, 2, 4]);
    assert_eq!(preview.meta.files[1].name, "d/b");
    assert_eq!(preview.meta.selected_size(&[]), (PIECE + 6) as u64);
    assert_eq!(
        preview.meta.payload_sizes(&[2, 4]),
        ((PIECE + 6) as u64, (PIECE + 3) as u64)
    );
    assert!(engine.plan(&preview, home, vec![1], false).is_err());
    // A skipped user path must not be inspected, even if it is not a file.
    fs::create_dir(home.join("a"))?;
    let plan = engine.plan(&preview, home, vec![2], false)?;
    engine.commit(&preview, plan).await?;
    engine.set_files(&key, vec![4], true).await?;
    engine.apply(Input::Stop(key.clone())).await?;
    let t = engine.queue.entries()[0].torrent().clone();
    assert_eq!(t.files, [2, 4]);
    assert!(!Path::new(&t.source).with_extension("parts").exists());
    let mut middle = vec![7; PIECE];
    middle.push(b'!');
    fs::write(home.join("d/b"), &middle)?;
    fs::write(home.join("z"), b"zz")?;
    assert!(files::verify(&t, &engine.cache, &AtomicBool::new(true)).is_err());
    audit(&mut engine, &key).await?;
    assert!(engine.queue.entries()[0].complete());
    assert_eq!(engine.audit(&key).unwrap().verified, (PIECE + 3) as u64);
    engine.shutdown().await?;
    drop(engine);

    let mut engine = open(home)?;
    assert_eq!(engine.queue.entries()[0].torrent(), &t);
    assert!(engine.meta[&key].is_v2());
    middle[PIECE] ^= 1;
    fs::write(home.join("d/b"), &middle)?;
    fs::remove_file(home.join("z"))?;
    audit(&mut engine, &key).await?;
    let report = engine.audit(&key).unwrap();
    assert_eq!(report.verified, PIECE as u64);
    assert_eq!(report.mismatched, [2].into());
    assert_eq!(report.missing, [4].into());
    assert!(engine.repair(key.clone(), Some(0)).await.is_err());
    assert!(engine.repair(key.clone(), Some(3)).await.is_err());
    engine.repair(key.clone(), Some(4)).await?;
    assert_eq!(engine.queue.entries()[0].repair_file(), Some(4));
    assert!(home.join("z").is_file());
    engine.apply(Input::Stop(key.clone())).await?;
    assert_eq!(fs::read(home.join("d/b"))?, middle);
    assert!(home.join("a").is_dir());
    fs::hard_link(home.join("d/b"), home.join("linked"))?;
    assert!(files::verify(&t, &engine.cache, &AtomicBool::new(false)).is_err());
    engine.shutdown().await
}

#[tokio::test]
async fn cache_checks_full_hash_piece_layers_and_private_announce() -> Result<()> {
    for private in [false, true] {
        let dir = tempfile::tempdir()?;
        let home = dir.path();
        let input = home.join("input.torrent");
        let (raw, key) = fixture(private);
        fs::write(&input, &raw)?;
        let mut engine = open(home)?;
        let preview = engine.preview(Source::File(input)).await?;
        assert_eq!(preview.meta.private, private);
        assert_eq!(preview.meta.key, key);
        assert_eq!(preview.meta.magnet().is_empty(), private);
        assert!(!format!("{:?}", preview.meta).contains(TOKEN));
        engine.add(&preview, home, vec![0]).await?;
        let t = engine.queue.entries()[0].torrent().clone();
        files::check_source(&t, &engine.cache)?;
        assert!(Meta::load(&t)?.0.is_v2());
        assert!(!t.source.contains(TOKEN));
        let uri = format!("magnet:?xt=urn:btih:{}", &key[..40]);
        private::assert_known_magnet_blocked(&engine, uri).await;
        let mut wrong = t.clone();
        wrong.files = vec![1];
        assert!(Meta::load(&wrong).is_err());
        wrong.source = engine
            .cache
            .join(format!("{key}.torrent"))
            .to_string_lossy()
            .into_owned();
        assert!(files::check_source(&wrong, &engine.cache).is_err());
        let mut tampered = raw.clone();
        if private {
            assert_eq!(metainfo::fallback_name(&t), "Приватная раздача");
            let i = tampered
                .windows(TOKEN.len())
                .position(|s| s == TOKEN.as_bytes())
                .unwrap();
            tampered[i] = b'x';
        } else {
            let mut other = t.clone();
            other
                .key
                .replace_range(62.., if key.ends_with("00") { "11" } else { "00" });
            other.source = t.source.replace(&key, &other.key);
            fs::copy(&t.source, &other.source)?;
            files::check_source(&other, &engine.cache)?;
            assert!(Meta::load(&other).is_err());
            // This changes a piece layer without modifying info.
            let i = tampered.len() - 3;
            tampered[i] ^= 1;
        }
        fs::write(&t.source, tampered)?;
        assert!(Meta::load(&t).is_err());
        assert!(engine.repair(key.clone(), None).await.is_err());
        engine.apply(Input::Resume(key)).await?;
        assert!(engine.active.is_empty());
        assert!(matches!(
            engine.queue.entries()[0].status(),
            Status::Failed(_)
        ));
        engine.shutdown().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn other_backends_refuse_v2_previews_and_saved_jobs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let input = home.join("input.torrent");
    let (raw, key) = fixture(false);
    fs::write(&input, &raw)?;
    let preview = metainfo::inspect_shardis_file(&input)?;
    assert!(metainfo::preview(raw, vec![], None).is_err());
    let rq = local(home).await?;
    let db = home.join("queue.db");
    let cache = home.join("profile/torrents");
    for kind in [EngineKind::Libtorrent, EngineKind::Rqbit] {
        let mut engine = client(&db, &rq, cache.clone(), kind)?;
        assert!(engine.preview(Source::File(input.clone())).await.is_err());
        let plan = engine.plan(&preview, home, vec![0], false)?;
        assert!(engine.commit(&preview, plan).await.is_err());
        assert!(!cache.exists() && !home.join("a").exists());
    }
    let mut engine = open(home)?;
    engine.add(&preview, home, vec![0]).await?;
    let saved = engine.queue.entries()[0].torrent().source.clone();
    engine.shutdown().await?;
    drop(engine);

    // Pure v2 has no independent v1 alias. Its 20-byte wire prefix alone
    // must block a fresh BTIH lookup after the metadata cache is lost.
    fs::remove_file(&saved)?;
    for kind in [
        EngineKind::Shardis,
        EngineKind::Libtorrent,
        EngineKind::Rqbit,
    ] {
        let mut engine = client(&db, &rq, cache.clone(), kind)?;
        assert!(engine.meta.is_empty());
        let uri = format!("magnet:?xt=urn:btih:{}", &key[..40]);
        private::assert_known_magnet_blocked(&engine, uri).await;
        engine.shutdown().await?;
    }
    fs::copy(&input, &saved)?;
    let rq = local(home).await?;
    for kind in [EngineKind::Libtorrent, EngineKind::Rqbit] {
        let mut engine = client(&db, &rq, cache.clone(), kind)?;
        assert!(engine.repair(key.clone(), None).await.is_err());
        assert!(engine.set_files(&key, vec![2], true).await.is_err());
        engine.apply(Input::Resume(key.clone())).await?;
        let Status::Failed(reason) = engine.queue.entries()[0].status() else {
            anyhow::bail!("v2 job was not refused");
        };
        assert!(reason.contains("Shardis"));
        assert!(engine.active.is_empty());
        engine.shutdown().await?;
    }
    Ok(())
}
