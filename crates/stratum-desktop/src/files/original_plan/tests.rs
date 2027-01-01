use librqbit_sha1_wrapper::{ISha1, Sha1};

use super::*;
use crate::metainfo::inspect_shardis_file;

const PIECE: usize = 16 * 1024;
const MULTI: &str = "5:filesld6:lengthi3e4:pathl1:zee\
                     d4:attr1:p6:lengthi32765e4:pathl4:.pad5:32765ee\
                     d6:lengthi2e4:pathl6:nested1:aee\
                     d6:lengthi1e4:pathl1:aee\
                     d6:lengthi0e4:pathl5:emptyeee";

fn fixture(dir: &Path, layout: &str, data: &[u8], key: Option<&str>) -> Result<Preview> {
    let mut bytes = vec![b'd'];
    if let Some(key) = key {
        let url = format!("http://127.0.0.1:8123/announce?passkey={key}");
        bytes.extend(format!("8:announce{}:{url}", url.len()).bytes());
    }
    let size = data.len().div_ceil(PIECE) * 20;
    let header = format!("4:infod{layout}4:name8:site.bin12:piece lengthi{PIECE}e6:pieces{size}:");
    bytes.extend(header.bytes());
    for chunk in data.chunks(PIECE) {
        let mut sha = Sha1::new();
        sha.update(chunk);
        bytes.extend(sha.finish());
    }
    if key.is_some() {
        bytes.extend(b"7:privatei1e");
    }
    bytes.extend(b"ee");
    let path = dir.join("site.torrent");
    fs::write(&path, bytes)?;
    inspect_shardis_file(&path)
}

fn plan(preview: &Preview, path: &Path, cache: &Path) -> Result<OriginalPlan> {
    let stop = AtomicBool::new(false);
    OriginalPlan::new(preview, path, cache, &HashSet::new(), &stop, |_| {})
}

#[test]
fn renamed_file_uses_its_local_name_and_keeps_the_site_metadata_intact() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let cache = dir.join("profile/torrents");
    let input = dir.join("Мой файл.bin");
    for len in [PIECE - 1, PIECE, PIECE + 1] {
        let data = vec![42; len];
        fs::write(&input, &data)?;
        let preview = fixture(dir, &format!("6:lengthi{len}e"), &data, None)?;
        let plan = plan(&preview, &input, &cache)?;
        let torrent = plan.torrent();
        let original = torrent.original.as_ref().unwrap();
        assert_eq!(output(torrent)?, dir);
        assert!(torrent.files.is_empty());
        assert_eq!(original.files, ["Мой файл.bin"]);
        assert_eq!(original.digest, metadata_digest(&preview.bytes));
        let source = Path::new(&torrent.source);
        assert!(!source.exists());
        let guard = plan.reserve(&preview, &cache, &HashSet::new())?;
        assert_eq!(fs::read(source)?, preview.bytes);
        assert_eq!(fs::read(dir.join("site.torrent"))?, preview.bytes);
        assert!(!source.with_extension("parts").exists());
        assert!(Ownership::load(torrent)?.reused.contains(&0));
        drop(guard);
        assert!(!source.exists() && !Ownership::path(torrent).exists());
        assert_eq!(fs::read(&input)?, data);
    }
    Ok(())
}

#[test]
fn alternate_root_preserves_wire_ids_and_checks_even_pad_only_pieces() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let root = dir.join("local");
    let cache = dir.join("profile/torrents");
    fs::create_dir_all(root.join("nested"))?;
    fs::write(root.join("z"), b"abc")?;
    fs::write(root.join("nested/a"), b"de")?;
    fs::write(root.join("a"), b"f")?;
    fs::write(root.join("empty"), [])?;
    fs::write(root.join("extra"), b"unrelated")?;
    // Even an existing file in place of the declared padding directory
    // must not be opened or used to validate a piece.
    fs::write(root.join(".pad"), b"unrelated")?;
    let mut data = b"abc".to_vec();
    data.resize(2 * PIECE, 0);
    data.extend(b"def");
    let preview = fixture(dir, MULTI, &data, None)?;
    let busy = HashSet::from([normalized(&root.join("extra"))]);
    let stop = AtomicBool::new(false);
    let mut read = Vec::new();
    let record = |n| read.push(n);
    let mapped = OriginalPlan::new(&preview, &root, &cache, &busy, &stop, record)?;
    assert_eq!(read, [3, 5, 6]);
    assert!(!cache.exists());
    let torrent = mapped.torrent();
    assert_eq!(output(torrent)?, root);
    let files = &torrent.original.as_ref().unwrap().files;
    assert_eq!(files, &["z", "nested/a", "a", "empty"]);
    let guard = mapped.reserve(&preview, &cache, &busy)?;
    let index = Ownership::load(torrent)?;
    assert!(!index.owns_root);
    let expected = std::collections::BTreeSet::from([0, 2, 3, 4]);
    assert_eq!(index.reused, expected);
    let ids = index.files.keys().copied().collect::<Vec<_>>();
    assert_eq!(ids, [0, 2, 3, 4]);
    drop(guard);
    data[PIECE] = 1;
    let bad = fixture(dir, MULTI, &data, None)?;
    let error = plan(&bad, &root, &cache).err().unwrap().to_string();
    assert!(error.contains("части № 2"));
    fs::remove_file(root.join("empty"))?;
    fs::write(root.join("a"), b"x")?;
    let error = plan(&preview, &root, &cache).err().unwrap().to_string();
    assert!(error.contains("части № 3") && error.contains("empty"));
    assert_eq!(fs::read(root.join(".pad"))?, b"unrelated");
    assert_eq!(fs::read(root.join("a"))?, b"x");
    assert!(!root.join("empty").exists());
    Ok(())
}

#[test]
fn private_announce_is_pinned_and_cache_collisions_are_never_overwritten() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let cache = dir.join("profile/torrents");
    let file = dir.join("local.bin");
    fs::write(&file, b"abc")?;
    let first = fixture(dir, "6:lengthi3e", b"abc", Some("first-secret"))?;
    let next = fixture(dir, "6:lengthi3e", b"abc", Some("second-secret"))?;
    assert!(first.meta.private);
    assert_eq!(first.meta.key, next.meta.key);
    let difference = next.differences(&first)?;
    assert!(difference.contains("Хеш info совпадает"));
    assert!(difference.contains("адреса трекеров"));
    assert!(!difference.contains("secret"));
    let public = fixture(dir, "6:lengthi3e", b"abc", None)?;
    let difference = next.differences(&public)?;
    assert!(difference.contains("другая раздача"));
    assert!(difference.contains("приватность"));
    assert!(!difference.contains("secret"));
    assert_ne!(public.meta.key, next.meta.key);
    assert!(plan(&public, &file, &cache).is_ok());
    let stem = format!("{}.{}", first.meta.key, metadata_digest(&first.bytes));
    fs::create_dir_all(&cache)?;
    let occupied = cache.join(format!("{stem}.original.targets"));
    fs::write(&occupied, b"keep")?;
    let mapped = plan(&first, &file, &cache)?;
    let source = cache.join(format!("{stem}.1.original.torrent"));
    assert_eq!(source, Path::new(&mapped.torrent().source));
    let busy = HashSet::new();
    let error = mapped.reserve(&next, &cache, &busy).err().unwrap();
    assert!(!format!("{error:#}").contains("secret"));
    assert!(!source.exists());
    let guard = mapped.reserve(&first, &cache, &busy)?;
    assert_eq!(fs::read(&source)?, first.bytes);
    assert!(!source.with_extension("parts").exists());
    drop(guard);
    fs::write(&source, b"new owner")?;
    assert!(mapped.reserve(&first, &cache, &busy).is_err());
    assert_eq!(fs::read(&source)?, b"new owner");
    assert_eq!(fs::read(&occupied)?, b"keep");
    Ok(())
}

#[test]
fn changed_busy_or_aliased_files_cannot_be_reserved() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let cache = dir.join("profile/torrents");
    let file = dir.join("local.bin");
    let mut preview = fixture(dir, "6:lengthi3e", b"abc", None)?;
    fs::write(&file, b"abc")?;
    let mapped = plan(&preview, &file, &cache)?;
    let stop = AtomicBool::new(false);
    for name in [normalized(&file), normalized(&file.canonicalize()?)] {
        let busy = HashSet::from([name]);
        assert!(OriginalPlan::new(&preview, &file, &cache, &busy, &stop, |_| {}).is_err());
        assert!(mapped.reserve(&preview, &cache, &busy).is_err());
    }
    let alias = dir.join("alias");
    fs::hard_link(&file, &alias)?;
    let busy = HashSet::new();
    assert!(mapped.reserve(&preview, &cache, &busy).is_err());
    assert!(plan(&preview, &file, &cache).is_err());
    fs::remove_file(&alias)?;
    fs::rename(&file, &alias)?;
    fs::write(&file, b"abc")?;
    assert!(mapped.reserve(&preview, &cache, &busy).is_err());
    assert!(!cache.exists());
    fs::create_dir(dir.join("profile"))?;
    let private = dir.join("profile/queue.sqlite");
    fs::write(&private, b"abc")?;
    assert!(plan(&preview, &private, &cache).is_err());
    let meta = std::sync::Arc::get_mut(&mut preview.meta).unwrap();
    meta.files[0].name = "../other".into();
    assert!(plan(&preview, &file, &cache).is_err());
    Ok(())
}

#[test]
fn cancellation_and_bounded_problem_list_leave_no_profile_files() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let cache = dir.join("profile/torrents");
    let file = dir.join("local");
    fs::write(&file, b"abc")?;
    let preview = fixture(dir, "6:lengthi3e", b"abc", None)?;
    let stop = AtomicBool::new(false);
    let busy = HashSet::new();
    let result = OriginalPlan::new(&preview, &file, &cache, &busy, &stop, |_| {
        stop.store(true, Ordering::Release);
    });
    assert!(result.is_err());
    let mut layout = String::from("5:filesl");
    for n in 0..10 {
        layout.push_str(&format!("d6:lengthi1e4:pathl2:f{n}ee"));
    }
    layout.push('e');
    let preview = fixture(dir, &layout, &[0; 10], None)?;
    let error = plan(&preview, dir, &cache).err().unwrap().to_string();
    assert!(error.contains("проблем — 10") && error.lines().count() == 9);
    assert!(!error.contains("f8") && !error.contains("f9"));
    assert!(!cache.exists());
    Ok(())
}

#[test]
fn replacing_a_parent_with_a_directory_link_blocks_reservation() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let cache = dir.join("profile/torrents");
    let root = dir.join("data");
    fs::create_dir(&root)?;
    let path = root.join("payload");
    fs::write(&path, b"abc")?;
    let preview = fixture(dir, "6:lengthi3e", b"abc", None)?;
    let mapped = plan(&preview, &path, &cache)?;
    fs::rename(&root, dir.join("real"))?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(dir.join("real"), &root)?;
    #[cfg(windows)]
    {
        let junction = std::process::Command::new("cmd.exe")
            .current_dir(dir)
            .args(["/D", "/C", "mklink", "/J", "data", "real"])
            .output()?;
        assert!(junction.status.success());
    }
    assert!(path.is_file());
    assert!(plan(&preview, &path, &cache).is_err());
    assert!(mapped.reserve(&preview, &cache, &HashSet::new()).is_err());
    assert!(!cache.exists());
    Ok(())
}

#[test]
fn import_proof_requires_fresh_files_and_reservations_before_queue_handoff() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let cache = root.join("profile/torrents");
    let file = root.join("movie");
    let preview = fixture(root, "6:lengthi3e", b"abc", None)?;
    fs::write(&file, b"abc")?;
    let plan = plan(&preview, &file, &cache)?;
    let stop = AtomicBool::new(false);
    let busy = HashSet::new();
    assert_eq!(
        plan.confirm(&preview, &cache, &busy, &stop).is_ok(),
        plan.reusable()
    );
    let mut read = 0;
    let readers = plan.lock_for_import(&preview, &cache, &busy, &stop, |n| read = n)?;
    assert_eq!(read, if plan.reusable() { 0 } else { 3 });
    assert_eq!(readers.len(), 1);
    #[cfg(windows)]
    {
        assert!(fs::write(&file, b"def").is_err());
        assert!(fs::rename(&file, root.join("old")).is_err());
    }
    drop(readers);
    let claimed = HashSet::from([normalized(&file)]);
    let error = plan
        .lock_for_import(&preview, &cache, &claimed, &stop, |_| {})
        .unwrap_err();
    assert_eq!(OriginalPlan::problem_code(&error), Some("path_conflict"));
    let modified = file.metadata()?.modified()?;
    fs::rename(&file, root.join("old"))?;
    fs::write(&file, b"xyz")?;
    fs::OpenOptions::new()
        .write(true)
        .open(&file)?
        .set_modified(modified)?;
    assert!(plan.confirm(&preview, &cache, &busy, &stop).is_err());
    let error = plan
        .lock_for_import(&preview, &cache, &busy, &stop, |_| {})
        .unwrap_err();
    assert_eq!(OriginalPlan::problem_code(&error), Some("file_changed"));
    assert!(!cache.exists());
    Ok(())
}

#[test]
fn stable_verification_reasons_do_not_depend_on_file_names_or_locale() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cache = dir.path().join("profile/torrents");
    let file = dir.path().join("sensitive-name");
    let preview = fixture(dir.path(), "6:lengthi3e", b"abc", None)?;
    for (bytes, code, expected_read) in [
        (None, "file_missing", 0),
        (Some(&b"ab"[..]), "size_mismatch", 0),
        (Some(&b"xyz"[..]), "hash_mismatch", 3),
    ] {
        if let Some(data) = bytes {
            fs::write(&file, data)?;
        }
        let mut read = 0;
        let error = OriginalPlan::new(
            &preview,
            &file,
            &cache,
            &HashSet::new(),
            &AtomicBool::new(false),
            |n| read = n,
        )
        .err()
        .unwrap();
        assert_eq!(OriginalPlan::problem_code(&error), Some(code));
        assert_eq!(read, expected_read);
        assert!(error.to_string().contains("sensitive-name"));
    }
    Ok(())
}
