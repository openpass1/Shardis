use std::fs;

use librqbit_sha1_wrapper::{ISha1, Sha1};
use shardis_engine::{metainfo::TorrentFile, network::Scope};
use stratum_core::OriginalSource;

use super::*;
use crate::metainfo;

// A public folder with a BEP 47 gap, or a private single file whose
// original local name differs from the name published by the tracker.
fn fixture(home: &Path, multi: bool) -> Result<(Torrent, Arc<Meta>)> {
    let root = home.join("local");
    let cache = home.join("cache");
    fs::create_dir(&root)?;
    fs::create_dir(&cache)?;
    let fields = if multi {
        fs::create_dir(root.join("nested"))?;
        fs::write(root.join("first"), b"ab")?;
        fs::write(root.join("nested/last.bin"), b"tail")?;
        fs::write(root.join("empty"), [])?;
        concat!(
            "5:filesl",
            "d6:lengthi2e4:pathl5:firstee",
            "d4:attr1:p6:lengthi1e4:pathl3:padee",
            "d6:lengthi4e4:pathl6:nested8:last.binee",
            "d6:lengthi0e4:pathl5:emptyeee",
            "4:name6:bundle"
        )
    } else {
        fs::write(root.join("local-marker.bin"), b"payload")?;
        fs::write(root.join("remote.bin"), b"foreign")?;
        "6:lengthi7e4:name10:remote.bin"
    };
    let url = "http://127.0.0.1:8080/announce";
    let header = format!(
        "d8:announce{}:{url}4:infod{fields}12:piece lengthi16384e6:pieces20:",
        url.len()
    );
    let mut raw = header.into_bytes();
    let mut sha = Sha1::new();
    sha.update(if multi { b"ab\0tail" } else { b"payload" });
    raw.extend_from_slice(&sha.finish());
    if !multi {
        raw.extend_from_slice(b"7:privatei1e");
    }
    raw.extend_from_slice(b"ee");
    let parsed = TorrentFile::parse_for_session(&raw, Scope::Loopback)?;
    let key = data_encoding::HEXLOWER.encode(&parsed.hash);
    let digest = metainfo::metadata_digest(&raw);
    let suffix = if multi { ".7" } else { "" };
    let path = cache.join(format!("{key}.{digest}{suffix}.original.torrent"));
    fs::write(&path, raw)?;
    let meta = metainfo::inspect_shardis_file(&path)?.meta;
    let mut files = Vec::new();
    let mut map = Ownership::default();
    for file in &meta.files {
        let name = if multi {
            file.name.clone()
        } else {
            "local-marker.bin".into()
        };
        let stamp = inspect_file(&root.join(&name))?.unwrap();
        map.files.insert(file.id, stamp);
        map.reused.insert(file.id);
        files.push(name);
    }
    let mut t = Torrent::new(key, path.to_string_lossy());
    t.directory = Some(root.to_string_lossy().into_owned());
    let data = serde_json::to_vec(&map)?;
    t.original = Some(OriginalSource {
        files,
        digest,
        manifest_digest: metainfo::metadata_digest(&data),
    });
    fs::write(Ownership::path(&t), data)?;
    Ok((t, meta))
}

#[test]
fn forgetting_an_original_preserves_a_replaced_manifest() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (t, meta) = fixture(home.path(), true)?;
    let source = Path::new(&t.source);
    let target = Ownership::path(&t);
    let mut changed = fs::read(&target)?;
    changed.push(b' ');
    fs::write(&target, &changed)?;
    assert!(Original::open(&t, &meta).is_err());
    crate::files::forget(source.parent().unwrap(), &t, Some(&meta));
    assert_eq!(fs::read(target)?, changed);
    assert!(!source.exists());
    Ok(())
}

#[test]
fn reads_only_original_ids_and_never_touches_padding_or_ownership() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (t, meta) = fixture(home.path(), true)?;
    let before = fs::read(Ownership::path(&t))?;
    let storage = Original::open(&t, &meta)?;
    assert_eq!(storage.info_hash(), t.key);
    assert_eq!(storage.layout(), [(0, 2), (2, 4), (3, 0)]);
    assert_eq!(storage.can_reuse_upload(0), cfg!(windows));
    assert!(!storage.can_reuse_upload(1));
    let mut bytes = [0; 3];
    storage.read(2, 1, &mut bytes)?;
    assert_eq!(&bytes, b"ail");
    storage.read(3, 0, &mut [])?;
    assert!(storage.read(1, 0, &mut []).is_err());
    assert!(storage.read(2, u64::MAX, &mut bytes).is_err());
    assert!(storage.read(2, 2, &mut bytes).is_err());
    assert!(storage.write(0, 0, b"xx").is_err());
    assert!(storage.write(3, 0, &[]).is_err());
    storage.finish_verified(false, &[])?;
    storage.finish_verified(true, &[2, 0, 4, 0])?;
    let stop = AtomicBool::new(true);
    let interrupted = storage.validate_cached(&stop).unwrap_err();
    let kind = interrupted.downcast_ref::<io::Error>().unwrap().kind();
    assert_eq!(kind, io::ErrorKind::Interrupted);
    stop.store(false, Ordering::Release);
    storage.validate_cached(&stop)?;
    assert!(!storage.park() && !storage.reopen());
    storage.close();
    storage.close();
    assert!(storage.read(0, 0, &mut [0; 2]).is_err());
    assert!(!storage.can_reuse_upload(0));
    assert!(storage.validate_cached(&stop).is_err());
    assert!(storage.finish_verified(true, &[]).is_err());
    assert_eq!(fs::read(Ownership::path(&t))?, before);
    assert_eq!(fs::read(output(&t)?.join("first"))?, b"ab");
    assert!(!output(&t)?.join("pad").exists());
    assert!(!Path::new(&t.source).with_extension("parts").exists());
    Ok(())
}

#[test]
fn private_single_uses_the_mapped_name_and_releases_only_on_stop() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (t, meta) = fixture(home.path(), false)?;
    assert!(meta.private);
    let path = output(&t)?.join("local-marker.bin");
    let backup = home.path().join("backup");
    let storage = Original::open(&t, &meta)?;
    let mut data = [0; 7];
    storage.read(0, 0, &mut data)?;
    assert_eq!(&data, b"payload");
    storage.finish_verified(true, &[])?;
    #[cfg(windows)]
    {
        assert!(fs::OpenOptions::new().write(true).open(&path).is_err());
        assert!(fs::rename(&path, &backup).is_err());
    }
    storage.close();
    fs::rename(&path, &backup)?;
    let error = Original::open(&t, &meta).err().unwrap();
    assert!(!format!("{error:#}").contains("local-marker"));
    assert!(!path.exists());
    fs::write(&path, b"payload")?;
    let writer = fs::OpenOptions::new().write(true).open(&path)?;
    writer.set_modified(fs::metadata(&backup)?.modified()?)?;
    drop(writer);
    assert!(Original::open(&t, &meta).is_err());
    assert_eq!(fs::read(output(&t)?.join("remote.bin"))?, b"foreign");
    Ok(())
}

// These cases exercise the contents of an authenticated manifest.
// The replacement test above deliberately keeps the original digest.
fn write_manifest(t: &mut Torrent, data: Vec<u8>) -> Result<()> {
    fs::write(Ownership::path(t), &data)?;
    t.original.as_mut().unwrap().manifest_digest = metainfo::metadata_digest(&data);
    Ok(())
}

#[test]
fn a_matching_stamp_cannot_authorize_truncation_or_extension() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (mut t, meta) = fixture(home.path(), false)?;
    let path = output(&t)?.join("local-marker.bin");
    for len in [6, 1024 * 1024] {
        let mut bytes = b"payload".to_vec();
        bytes.resize(len, 7);
        fs::write(&path, &bytes)?;
        let mut map = manifest(&t, 1)?;
        map.files.insert(0, inspect_file(&path)?.unwrap());
        write_manifest(&mut t, serde_json::to_vec(&map)?)?;
        assert!(owns_manifest(&t));
        assert!(Original::open(&t, &meta).is_err());
        assert_eq!(fs::read(&path)?, bytes);
    }
    Ok(())
}

#[test]
fn require_an_exact_mapping_and_a_closed_reused_only_manifest() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (mut t, meta) = fixture(home.path(), true)?;
    t.files = vec![0];
    assert!(Original::open(&t, &meta).is_err());
    t.files.clear();
    t.original.as_mut().unwrap().files.swap(0, 1);
    assert!(Original::open(&t, &meta).is_err());
    t.original.as_mut().unwrap().files.swap(0, 1);
    let path = Ownership::path(&t);
    let mut map = manifest(&t, 3)?;
    map.owns_root = true;
    write_manifest(&mut t, serde_json::to_vec(&map)?)?;
    assert!(Original::open(&t, &meta).is_err());
    map.owns_root = false;
    map.reused.remove(&2);
    write_manifest(&mut t, serde_json::to_vec(&map)?)?;
    assert!(Original::open(&t, &meta).is_err());
    map.reused.insert(2);
    let mut raw = serde_json::to_vec(&map)?;
    raw.extend_from_slice(b"\n[1]");
    write_manifest(&mut t, raw)?;
    assert!(Original::open(&t, &meta).is_err());
    fs::remove_file(&path)?;
    assert!(Original::open(&t, &meta).is_err());
    assert!(!path.exists());
    Ok(())
}

#[test]
fn a_single_original_must_stay_a_basename_even_when_the_stamp_matches() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (mut t, meta) = fixture(home.path(), false)?;
    let root = output(&t)?.to_owned();
    let moved = root.join("folder");
    fs::create_dir(&moved)?;
    let old = root.join("local-marker.bin");
    let new = moved.join("local-marker.bin");
    fs::rename(old, &new)?;
    let mut map = manifest(&t, 1)?;
    map.files.insert(0, inspect_file(&new)?.unwrap());
    write_manifest(&mut t, serde_json::to_vec(&map)?)?;
    assert!(owns_manifest(&t));
    for name in [
        "folder/local-marker.bin",
        r"folder\local-marker.bin",
        "../local/folder/local-marker.bin",
        new.to_str().unwrap(),
    ] {
        t.original.as_mut().unwrap().files[0] = name.into();
        assert!(Original::open(&t, &meta).is_err());
    }
    Ok(())
}

#[cfg(windows)]
#[test]
fn an_existing_writer_prevents_publication() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (t, meta) = fixture(home.path(), false)?;
    let path = output(&t)?.join("local-marker.bin");
    let writer = fs::OpenOptions::new().write(true).open(&path)?;
    assert!(Original::open(&t, &meta).is_err());
    drop(writer);
    Original::open(&t, &meta)?.close();
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_missing_file_stops_reads_even_if_its_old_handle_is_valid() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (t, meta) = fixture(home.path(), false)?;
    let path = output(&t)?.join("local-marker.bin");
    let storage = Original::open(&t, &meta)?;
    fs::rename(&path, home.path().join("moved"))?;
    assert!(storage.read(0, 0, &mut [0; 7]).is_err());
    assert!(storage.finish_verified(true, &[]).is_err());
    assert!(!path.exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_changed_path_invalidates_the_entire_set_even_with_open_handles() -> Result<()> {
    let home = tempfile::tempdir()?;
    let (t, meta) = fixture(home.path(), true)?;
    let storage = Original::open(&t, &meta)?;
    let root = output(&t)?;
    let nested = root.join("nested");
    let moved = root.join("moved");
    fs::rename(&nested, &moved)?;
    std::os::unix::fs::symlink(&moved, &nested)?;
    assert!(storage.validate_cached(&AtomicBool::new(false)).is_err());
    fs::remove_file(&nested)?;
    fs::rename(&moved, &nested)?;
    assert!(storage.read(0, 0, &mut [0; 2]).is_err());
    assert!(storage.finish_verified(true, &[]).is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn edits_with_restored_length_and_mtime_invalidate_reads() -> Result<()> {
    use std::time::{Duration, Instant};

    let home = tempfile::tempdir()?;
    let (t, meta) = fixture(home.path(), false)?;
    let path = output(&t)?.join("local-marker.bin");
    let storage = Original::open(&t, &meta)?;
    let stamp = inspect_file(&path)?.unwrap();
    let old = revision(&File::open(&path)?);
    fs::write(&path, b"changed")?;
    let writer = fs::OpenOptions::new().write(true).open(&path)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        writer.set_modified(stamp.modified)?;
        if revision(&writer) != old {
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(writer);
    assert_eq!(inspect_file(&path)?, Some(stamp));
    let mut bytes = [1; 7];
    assert!(storage.read(0, 0, &mut bytes).is_err());
    assert_eq!(bytes, [0; 7]);
    assert!(storage.validate_released().is_err());
    assert_eq!(fs::read(&path)?, b"changed");
    Ok(())
}
