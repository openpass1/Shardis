use std::fs;

use rusqlite::{Connection, params};

use super::*;

const SINGLE: &[u8] =
    b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890ee";
const MULTI: &[u8] = b"d4:infod5:filesld6:lengthi1e4:pathl1:aeed6:lengthi1e4:pathl1:beee\
    4:name4:root12:piece lengthi16384e6:pieces20:12345678901234567890ee";

fn blob(bytes: &[u8]) -> Vec<u8> {
    let mut encoded = format!("{}:", bytes.len()).into_bytes();
    encoded.extend_from_slice(bytes);
    encoded
}

fn dict(fields: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut bytes = vec![b'd'];
    for (name, value) in fields {
        bytes.extend(blob(name.as_bytes()));
        bytes.extend(value);
    }
    bytes.push(b'e');
    bytes
}

fn path_bytes(path: &Path) -> Vec<u8> {
    blob(path.to_str().unwrap().as_bytes())
}

fn scan(client: Client, path: &Path) -> Result<Vec<Candidate>> {
    scan_with_torrents(client, path, None, &AtomicBool::new(false))
}

fn scan_with_torrents(
    client: Client,
    profile: &Path,
    torrents: Option<&Path>,
    cancel: &AtomicBool,
) -> Result<Vec<Candidate>> {
    Ok(scan_profile(client, profile, torrents, cancel)?.rows)
}

fn classic_resume(key: &str, path: Vec<u8>, priority: u8) -> Result<Vec<u8>> {
    let hash = TorrentFile::parse(SINGLE)?.hash;
    let entry = dict(&[
        ("info", blob(&hash)),
        ("path", path),
        ("prio", blob(&[priority])),
        ("started", b"i0e".to_vec()),
        ("downloaded", b"i999999e".to_vec()),
    ]);
    Ok(dict(&[
        (".fileguard", blob(b"ignored")),
        ("rec", b"i4e".to_vec()),
        (key, entry),
    ]))
}

#[test]
fn classic_external_folder_renamed_source_and_stopped_job() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let external = tempfile::tempdir()?;
    let source = profile.path().join("Данные").join("Новое имя.bin");
    let torrent = external.path().join("имя.torrent");
    let bytes = classic_resume(torrent.to_str().unwrap(), path_bytes(&source), 4)?;
    fs::write(profile.path().join("resume.dat"), &bytes)?;
    fs::write(&torrent, SINGLE)?;
    for client in [Client::Utorrent, Client::Bittorrent] {
        let missing = scan(client, profile.path())?;
        assert!(missing[0].issue.is_some());
        assert_eq!(missing[0].source, source);
        assert!(missing[0].metadata.is_empty());
        let rows = scan_with_torrents(
            client,
            profile.path(),
            Some(external.path()),
            &AtomicBool::new(false),
        )?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].issue, None);
        assert_eq!(rows[0].source, source);
        assert!(rows[0].paused);
        assert_eq!(rows[0].metadata, SINGLE);
    }
    assert_eq!(fs::read(profile.path().join("resume.dat"))?, bytes);
    assert!(!source.exists());
    Ok(())
}

#[test]
fn classic_single_file_target_keeps_the_original_info_hash() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let hash = TorrentFile::parse(SINGLE)?.hash;
    fs::write(root.join("x.torrent"), SINGLE)?;
    for (name, accepted) in [("other", true), ("../outside", false)] {
        let target = [b"lli0e".to_vec(), blob(name.as_bytes()), b"ee".to_vec()].concat();
        let entry = dict(&[
            ("info", blob(&hash)),
            ("path", path_bytes(&root.join("x"))),
            ("targets", target),
            ("started", b"i2e".to_vec()),
        ]);
        fs::write(root.join("resume.dat"), dict(&[("x.torrent", entry)]))?;
        let rows = scan(Client::Utorrent, root)?;
        assert_eq!(rows[0].issue.is_none(), accepted);
        if accepted {
            assert_eq!(rows[0].source, root.join("other"));
            assert_eq!(rows[0].metadata, SINGLE);
            assert!(!rows[0].paused);
        }
    }
    Ok(())
}

#[test]
fn bittorrent_classic_uses_the_exact_saved_file_and_folder_across_locations() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let profile = dir.path().join("BitTorrent");
    fs::create_dir(&profile)?;
    assert!(!present(Client::Bittorrent, &profile));
    let first = tempfile::tempdir()?;
    let second = tempfile::tempdir()?;
    let file = first.path().join("Переименованный файл.bin");
    let folder = second.path().join("Moved");
    let single = dict(&[
        ("info", blob(&TorrentFile::parse(SINGLE)?.hash)),
        ("path", path_bytes(&file)),
        ("rootdir", path_bytes(first.path())),
        ("targets", b"lli0e1:xee".to_vec()),
        ("trackers", b"le".to_vec()),
        ("prio", blob(&[8])),
    ]);
    let multi = dict(&[
        ("info", blob(&TorrentFile::parse(MULTI)?.hash)),
        ("path", path_bytes(&folder)),
        ("prio", blob(&[8, 8])),
        ("started", b"i1e".to_vec()),
    ]);
    // An old absolute torrent key never grants access to the old folder.
    let key = first.path().join("x.torrent");
    fs::write(&key, b"wrong metadata")?;
    let records = dict(&[
        (".fileguard", blob(b"ignored")),
        ("rec", b"i4e".to_vec()),
        (key.to_str().unwrap(), single),
        ("root.torrent", multi),
    ]);
    fs::write(profile.join("resume.dat"), &records)?;
    fs::write(profile.join("x.torrent"), SINGLE)?;
    fs::write(profile.join("root.torrent"), MULTI)?;
    assert!(present(Client::Bittorrent, &profile));
    let rows = scan(Client::Bittorrent, &profile)?;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.issue.is_none()));
    assert!(rows.iter().any(|row| row.source == file && row.paused));
    assert!(rows.iter().any(|row| row.source == folder && !row.paused));
    assert!(!file.exists() && !folder.exists());
    fs::write(&file, b"x")?;
    fs::create_dir(&folder)?;
    check_source(&profile, &file, false)?;
    check_source(&profile, &folder, true)?;
    assert!(check_source(&profile, &profile.join("resume.dat"), false).is_err());
    assert!(check_source(&profile, dir.path(), true).is_err());
    assert!(check_source(&profile, &folder.join("../Moved"), true).is_err());
    assert_eq!(fs::read(profile.join("resume.dat"))?, records);
    assert_eq!(fs::read(file)?, b"x");
    Ok(())
}

#[test]
fn classic_single_file_retarget_can_use_another_local_directory() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let data = tempfile::tempdir()?;
    let target = data.path().join("new.bin");
    // Make the one-byte fixture verifiable all the way through OriginalPlan.
    let mut metadata = SINGLE[..SINGLE.len() - 22].to_vec();
    let piece = data_encoding::HEXLOWER.decode(b"11f6ad8ec52a2984abaafd7c3b516503785c2072")?;
    metadata.extend(piece);
    metadata.extend_from_slice(b"ee");
    let paths = [b"lli0e".to_vec(), path_bytes(&target), b"ee".to_vec()].concat();
    let entry = dict(&[
        ("info", blob(&TorrentFile::parse(&metadata)?.hash)),
        ("path", path_bytes(&root.join("old.bin"))),
        ("targets", paths),
    ]);
    fs::write(root.join("x.torrent"), &metadata)?;
    fs::write(root.join("resume.dat"), dict(&[("x.torrent", entry)]))?;
    let rows = scan(Client::Bittorrent, root)?;
    assert_eq!(rows[0].issue, None);
    assert_eq!(rows[0].source, target);
    assert!(!target.exists());
    fs::write(&target, b"x")?;
    check_source(root, &rows[0].source, false)?;
    let preview = shardis::metainfo::Preview::import_original(rows[0].metadata.clone())?;
    let cache = root.join("cache");
    let plan = shardis::files::OriginalPlan::new(
        &preview,
        &rows[0].source,
        &cache,
        &std::collections::HashSet::new(),
        &AtomicBool::new(false),
        |_| {},
    )?;
    assert!(plan.torrent().original.is_some());
    assert_eq!(fs::read(target)?, b"x");
    assert!(!cache.exists());
    Ok(())
}

#[cfg(windows)]
#[test]
fn classic_can_replace_disconnected_metadata_and_data_drives() -> Result<()> {
    use windows_sys::Win32::Storage::FileSystem::GetLogicalDrives;

    // SAFETY: this call has no arguments and returns a drive-letter mask.
    #[allow(unsafe_code)]
    let drives = unsafe { GetLogicalDrives() };
    assert_ne!(drives, 0);
    let Some(index) = (0..26u8).rev().find(|&n| drives & (1 << n) == 0) else {
        return Ok(());
    };
    let letter = char::from(b'A' + index);
    let key = format!(r"{letter}:\old\x.torrent");
    let old = PathBuf::from(format!(r"{letter}:\old\x"));
    snapshot::path_syntax(&old)?;
    assert!(local(&old).is_err());

    let profile = tempfile::tempdir()?;
    let external = tempfile::tempdir()?;
    let root = profile.path();
    let data = external.path().join("new.bin");
    let hash = TorrentFile::parse(SINGLE)?.hash;
    let record = |name: &str, path: &Path, target: &Path, trackers: bool| {
        let targets = [b"lli0e".to_vec(), path_bytes(target), b"ee".to_vec()].concat();
        let mut fields = vec![
            ("info", blob(&hash)),
            ("path", path_bytes(path)),
            ("targets", targets),
        ];
        if trackers {
            fields.push(("trackers", b"le".to_vec()));
        }
        dict(&[(name, dict(&fields))])
    };
    let resume = root.join("resume.dat");
    fs::write(root.join("x.torrent"), SINGLE)?;
    fs::write(external.path().join("x.torrent"), SINGLE)?;
    for client in [Client::Utorrent, Client::Bittorrent] {
        fs::write(&resume, record(&key, &old, &data, true))?;
        let auto = scan(client, root)?;
        assert_eq!(auto[0].issue, None);
        assert_eq!(auto[0].source, data);
        assert_eq!(auto[0].metadata, SINGLE);

        fs::write(&resume, record(&key, &old, &data, false))?;
        assert!(scan(client, root)?[0].issue.is_some());
        let manual =
            scan_with_torrents(client, root, Some(external.path()), &AtomicBool::new(false))?;
        assert_eq!(manual[0].issue, None);
        assert_eq!(manual[0].source, data);

        let remote = Path::new(r"\\server\share\x");
        for (invalid, expected, code) in [
            (
                record(&key, &old, Path::new("x"), true),
                DRIVE_UNAVAILABLE,
                "drive_unavailable",
            ),
            (
                record(&key, &data, &old, true),
                DRIVE_UNAVAILABLE,
                "drive_unavailable",
            ),
            (record(&key, &data, remote, true), UNSAFE, "unsafe_path"),
            (record(&key, remote, &data, true), UNSAFE, "unsafe_path"),
            (
                record(r"\\server\share\x.torrent", &old, &data, true),
                UNSAFE,
                "unsafe_path",
            ),
        ] {
            fs::write(&resume, invalid)?;
            let rows = scan(client, root)?;
            assert_eq!(rows[0].issue.as_deref(), Some(expected.message));
            assert_eq!((rows[0].stage, rows[0].code), ("path", code));
            assert!(rows[0].metadata.is_empty());
        }
    }
    assert!(!data.exists());
    Ok(())
}

#[cfg(windows)]
#[test]
fn network_device_and_drive_relative_sources_are_rejected() {
    for name in [
        r"\\server\share\x",
        r"\\?\UNC\server\share\x",
        r"\\.\pipe\x",
        r"C:relative",
        r"\rooted",
    ] {
        assert!(snapshot::path_syntax(Path::new(name)).is_err());
        assert!(local(Path::new(name)).is_err());
    }
}

#[test]
fn classic_priority_and_path_checks_and_cp1251() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let root = profile.path();
    assert_eq!(string(&[0xd4, 0xe0, 0xe9, 0xeb], true)?, "Файл");
    assert!(string(&[0xd4, 0xe0, 0xe9, 0xeb], false).is_err());
    fs::write(root.join("x.torrent"), SINGLE)?;
    for (path, priority, issue) in [
        ("x", 0, SELECTED),
        ("x", 128, SELECTED),
        ("x.!ut", 4, PARTIAL),
        ("x.!bt", 4, PARTIAL),
        ("../outside", 4, UNSAFE),
    ] {
        let bytes = classic_resume("x.torrent", path_bytes(&root.join(path)), priority)?;
        fs::write(root.join("resume.dat"), bytes)?;
        let rows = scan(Client::Utorrent, root)?;
        assert_eq!(rows[0].issue.as_deref(), Some(issue.message));
        assert!(rows[0].metadata.is_empty());
    }
    let bytes = classic_resume("magnet:?xt=private-key", path_bytes(&root.join("x")), 4)?;
    fs::write(root.join("resume.dat"), bytes)?;
    let rows = scan(Client::Utorrent, root)?;
    assert_eq!(rows[0].issue.as_deref(), Some(MAGNET.message));
    assert!(!rows[0].name.contains("private-key"));
    Ok(())
}

fn resume(root: &Path, hash: &[u8], extra: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut fields = vec![
        ("file-format", blob(b"libtorrent resume file")),
        ("file-version", b"i1e".to_vec()),
        ("info-hash", blob(hash)),
        ("save_path", path_bytes(root)),
        ("paused", b"i1e".to_vec()),
    ];
    fields.extend_from_slice(extra);
    dict(&fields)
}

fn backup(root: &Path, metadata: &[u8], extra: &[(&str, Vec<u8>)]) -> Result<Candidate> {
    let backup = root.join("BT_backup");
    fs::create_dir_all(&backup)?;
    let hash = TorrentFile::parse(metadata)?.hash;
    let id = data_encoding::HEXLOWER.encode(&hash);
    fs::write(backup.join(format!("{id}.torrent")), metadata)?;
    fs::write(
        backup.join(format!("{id}.fastresume")),
        resume(root, &hash, extra),
    )?;
    let mut rows = scan(Client::Qbittorrent, root)?;
    assert_eq!(rows.len(), 1);
    Ok(rows.remove(0))
}

#[test]
fn fastresume_honors_mapping_layout_and_selection() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let root = profile.path();
    let row = backup(
        root,
        MULTI,
        &[("mapped_files", b"l5:new/a5:new/be".to_vec())],
    )?;
    assert_eq!(row.issue, None);
    assert_eq!(row.source, root.join("new"));
    assert!(row.paused);
    let row = backup(root, MULTI, &[("qBt-contentLayout", blob(b"NoSubfolder"))])?;
    assert_eq!(row.source, root);
    for (key, value, issue) in [
        ("mapped_files", b"l6:root/ze".to_vec(), RENAMED),
        ("mapped_files", b"l4:../ae".to_vec(), UNSAFE),
        ("mapped_files", b"l10:root/a.!qBe".to_vec(), PARTIAL),
        ("file_priority", b"li4ei0ee".to_vec(), SELECTED),
        ("pieces", blob(&[0]), PARTIAL),
    ] {
        let row = backup(root, MULTI, &[(key, value)])?;
        assert_eq!(row.issue.as_deref(), Some(issue.message));
    }
    Ok(())
}

#[test]
fn fastresume_requires_id_resume_and_torrent_to_agree() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let row = backup(root, SINGLE, &[("mapped_files", b"l5:othere".to_vec())])?;
    assert_eq!(row.source, root.join("other"));
    let hash = TorrentFile::parse(SINGLE)?.hash;
    let id = data_encoding::HEXLOWER.encode(&hash);
    let backup = root.join("BT_backup");
    let metadata = backup.join(format!("{id}.torrent"));
    fs::write(&metadata, MULTI)?;
    assert_eq!(
        scan(Client::Qbittorrent, &backup)?[0].issue.as_deref(),
        Some(HASH.message)
    );
    fs::remove_file(metadata)?;
    assert_eq!(
        scan(Client::Qbittorrent, &backup)?[0].issue.as_deref(),
        Some(MAGNET.message)
    );
    Ok(())
}

#[test]
fn private_tracker_tiers_are_restored_without_transplanting_peer_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let backup = root.join("BT_backup");
    fs::create_dir(&backup)?;
    let metadata = b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:123456789012345678907:privatei1eee";
    let mut complete = b"d8:announce17:http://127.0.0.1/".to_vec();
    complete.extend_from_slice(&metadata[1..]);
    let hash = TorrentFile::parse_for_session(&complete, Scope::Loopback)?.hash;
    let id = data_encoding::HEXLOWER.encode(&hash);
    fs::write(backup.join(format!("{id}.torrent")), metadata)?;
    let path = backup.join(format!("{id}.fastresume"));
    fs::write(&path, resume(root, &hash, &[]))?;
    assert!(scan(Client::Qbittorrent, root)?[0].issue.is_some());
    let fields = [
        ("trackers", b"ll17:http://127.0.0.1/ee".to_vec()),
        ("peers", blob(b"privatepeer")),
    ];
    fs::write(path, resume(root, &hash, &fields))?;
    let rows = scan(Client::Qbittorrent, root)?;
    assert_eq!(rows[0].issue, None);
    let file = TorrentFile::parse_for_session(&rows[0].metadata, Scope::Loopback)?;
    assert!(file.info.is_private());
    assert_eq!(file.hash, hash);
    assert_eq!(file.trackers.len(), 1);
    assert!(!String::from_utf8_lossy(&rows[0].metadata).contains("privatepeer"));
    Ok(())
}

#[test]
fn current_trackers_replace_stale_tiers_and_preserve_raw_info() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    // Deliberately unsorted info, including a field unknown to the importer.
    let info = b"d4:name1:x6:lengthi1e12:piece lengthi16384e6:pieces20:123456789012345678901:zi1ee";
    let stale = dict(&[
        ("announce", blob(b"http://127.0.0.1/old")),
        ("announce-list", b"ll20:http://127.0.0.1/oldee".to_vec()),
        ("info", info.to_vec()),
    ]);
    let current = b"ll18:http://127.0.0.1/a18:http://127.0.0.1/bel18:http://127.0.0.1/cee";
    let expected = dict(&[("announce-list", current.to_vec()), ("info", info.to_vec())]);
    let row = backup(root, &stale, &[("trackers", current.to_vec())])?;
    assert_eq!(row.issue, None);
    assert_eq!(row.metadata, expected);
    let lines = b"http://127.0.0.1/a\r\nhttp://127.0.0.1/b\r\n\r\nhttp://127.0.0.1/c";
    let profile = dict(&[("trackers", blob(lines))]);
    let mut copy = stale.clone();
    restore_trackers(&mut copy, &parse_resume(&profile)?, true)?;
    assert_eq!(copy, expected);
    let row = backup(root, &stale, &[("trackers", b"le".to_vec())])?;
    assert_eq!(row.issue, None);
    assert!(TorrentFile::parse(&row.metadata)?.trackers.is_empty());
    let row = backup(root, &stale, &[("trackers", b"l4:oopse".to_vec())])?;
    assert_eq!(row.issue.as_deref(), Some(TRACKERS.message));
    assert!(row.metadata.is_empty());
    Ok(())
}

#[test]
fn classic_mixed_tracker_groups_keep_all_28_public_jobs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut profile = vec![b'd'];
    let mut expected = std::collections::HashSet::new();
    let c = blob(b"http://127.0.0.1/c");
    let group = [
        b"l".to_vec(),
        blob(b"udp://tracker.local:8080/SECRET"),
        blob(b"http://127.0.0.1/a"),
        blob(b"\xff"),
        b"i1el".to_vec(),
        blob(b"http://127.0.0.1/b"),
        b"ee".to_vec(),
    ]
    .concat();
    for (i, &name) in b"abcdefghijklmnopqrstuvwxyz01".iter().enumerate() {
        let file = format!("{i}.torrent");
        let mut metadata = b"d8:announce23:http://127.0.0.1/SECRET".to_vec();
        metadata.extend_from_slice(&SINGLE[1..]);
        let at = metadata.iter().position(|&b| b == b'x').unwrap();
        metadata[at] = name;
        let hash = TorrentFile::parse(&metadata)?.hash;
        assert!(expected.insert(hash));
        fs::write(root.join(&file), metadata)?;
        let mut trackers = vec![b'l'];
        if i % 2 == 0 {
            trackers.extend_from_slice(&c);
        }
        trackers.extend_from_slice(&group);
        trackers.extend_from_slice(&c);
        trackers.push(b'e');
        let entry = dict(&[
            ("info", blob(&hash)),
            ("path", path_bytes(&root.join(format!("{i}.bin")))),
            ("prio", blob(&[8])),
            ("trackers", trackers),
        ]);
        profile.extend(blob(file.as_bytes()));
        profile.extend(entry);
    }
    profile.push(b'e');
    fs::write(root.join("resume.dat"), &profile)?;
    for client in [Client::Utorrent, Client::Bittorrent] {
        let rows = scan(client, root)?;
        assert_eq!(rows.len(), 28);
        let mut hashes = std::collections::HashSet::new();
        for row in rows {
            assert_eq!(row.issue, None);
            let file = TorrentFile::parse(&row.metadata)?;
            assert!(hashes.insert(file.hash));
            assert_eq!(file.trackers.len(), 3);
            assert!(!String::from_utf8_lossy(&row.metadata).contains("SECRET"));
            let fields = parse_resume(&row.metadata)?;
            let tiers = list(&fields, b"announce-list")?;
            assert_eq!(tiers.len(), 2);
            let sizes: Vec<_> = tiers.iter().map(|t| t.list().unwrap().len()).collect();
            assert!(sizes == [1, 2] || sizes == [2, 1]);
            assert!(!row.source.exists());
        }
        assert_eq!(hashes, expected);
    }
    assert_eq!(fs::read(root.join("resume.dat"))?, profile);
    Ok(())
}

#[test]
fn classic_public_hints_never_restore_removed_urls_or_change_identity() -> Result<()> {
    let mut stale = b"d8:announce23:http://127.0.0.1/SECRET".to_vec();
    stale.extend_from_slice(&SINGLE[1..]);
    for value in [
        b"le".to_vec(),
        blob(b"wss://tracker.example.org/SECRET\r\n\xff\nhttp://tracker.local/"),
        blob(b"# http://127.0.0.1/SECRET\nhttp:///127.0.0.1/SECRET"),
        blob(&[b'a'; 2049]),
    ] {
        let profile = dict(&[("trackers", value)]);
        let mut metadata = stale.clone();
        restore_trackers(&mut metadata, &parse_resume(&profile)?, true)?;
        assert_eq!(metadata, SINGLE);
    }
    let mut lines = vec![0xff, b'\n'];
    for i in 0..40 {
        lines.extend(format!("http://127.0.0.1/{i}\r\n").bytes());
    }
    let profile = dict(&[("trackers", blob(&lines))]);
    restore_trackers(&mut stale, &parse_resume(&profile)?, true)?;
    let file = TorrentFile::parse(&stale)?;
    assert_eq!(file.trackers.len(), 32);
    assert_eq!(file.trackers[31].path(), "/31");
    assert_eq!(file.hash, TorrentFile::parse(SINGLE)?.hash);
    let row = Candidate::read(0, |row| {
        row.metadata = stale;
        row.validate(&[0; 20])?;
        Ok(())
    });
    assert_eq!(row.issue.as_deref(), Some(HASH.message));
    assert!(row.metadata.is_empty());
    Ok(())
}

#[test]
fn classic_private_trackers_are_authoritative_and_never_merged() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut old = b"d8:announce20:http://127.0.0.1/old".to_vec();
    old.extend_from_slice(&SINGLE[1..SINGLE.len() - 2]);
    old.extend_from_slice(b"7:privatei1eee");
    let hash = TorrentFile::parse_for_session(&old, Scope::Loopback)?.hash;
    fs::write(root.join("x.torrent"), &old)?;
    for (trackers, count) in [
        (blob(b"http://127.0.0.1/new"), 1),
        (b"l20:http://127.0.0.1/newe".to_vec(), 1),
        (b"ll20:http://127.0.0.1/newee".to_vec(), 1),
        (
            b"l20:http://127.0.0.1/newl18:http://127.0.0.1/bee".to_vec(),
            2,
        ),
        (b"le".to_vec(), 0),
        (b"l20:http://127.0.0.1/newlee".to_vec(), 0),
        (blob(b"http://127.0.0.1/new\nftp://127.0.0.1/SECRET"), 0),
    ] {
        let entry = dict(&[
            ("info", blob(&hash)),
            ("path", path_bytes(&root.join("x"))),
            ("trackers", trackers),
        ]);
        fs::write(root.join("resume.dat"), dict(&[("x.torrent", entry)]))?;
        for client in [Client::Utorrent, Client::Bittorrent] {
            let rows = scan(client, root)?;
            let row = &rows[0];
            if count > 0 {
                assert_eq!(row.issue, None);
                let file = TorrentFile::parse_for_session(&row.metadata, Scope::Loopback)?;
                assert!(file.info.is_private());
                assert_eq!(file.hash, hash);
                assert_eq!(file.trackers.len(), count);
                assert_eq!(file.trackers[0].path(), "/new");
                assert!(!String::from_utf8_lossy(&row.metadata).contains("/old"));
            } else {
                assert_eq!(row.issue.as_deref(), Some(PRIVATE_TRACKERS.message));
                assert!(row.metadata.is_empty());
            }
        }
    }
    assert_eq!(fs::read(root.join("x.torrent"))?, old);
    Ok(())
}

fn database(root: &Path, version: i64) -> Result<()> {
    let db = Connection::open(root.join("torrents.db"))?;
    db.execute_batch(
        "CREATE TABLE meta (name TEXT, value BLOB);
         CREATE TABLE torrents (torrent_id BLOB, metadata BLOB, libtorrent_resume_data BLOB,
                                stopped INTEGER, content_layout TEXT, target_save_path TEXT,
                                download_path TEXT);",
    )?;
    db.execute("INSERT INTO meta VALUES ('version', ?1)", [version])?;
    let hash = TorrentFile::parse(SINGLE)?.hash;
    db.execute(
        "INSERT INTO torrents VALUES (?1, ?2, ?3, 0, 'Original', NULL, NULL)",
        params![
            data_encoding::HEXLOWER.encode(&hash),
            SINGLE,
            resume(root, &hash, &[])
        ],
    )?;
    Ok(())
}

// qBittorrent stores the same libtorrent record beside the torrent in
// BT_backup or in its own SQLite column, independently of the metadata.
fn qb_trackers(metadata: &[u8], trackers: Option<&[u8]>) -> Result<[Candidate; 2]> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let hash = TorrentFile::parse_for_session(metadata, Scope::Loopback)?.hash;
    let id = data_encoding::HEXLOWER.encode(&hash);
    let mut fields = vec![
        ("pieces", blob(&[1])),
        ("file_priority", b"li4ee".to_vec()),
        ("auto_managed", b"i0e".to_vec()),
    ];
    if let Some(value) = trackers {
        fields.push(("trackers", value.to_vec()));
    }
    let record = resume(root, &hash, &fields);
    let backup = root.join("BT_backup");
    fs::create_dir(&backup)?;
    let torrent = backup.join(format!("{id}.torrent"));
    let fastresume = backup.join(format!("{id}.fastresume"));
    fs::write(&torrent, metadata)?;
    fs::write(&fastresume, &record)?;
    database(root, 11)?;
    let path = root.join("torrents.db");
    Connection::open(&path)?.execute(
        "UPDATE torrents SET torrent_id = ?1, metadata = ?2, libtorrent_resume_data = ?3",
        params![id, metadata, record],
    )?;
    let original = fs::read(&path)?;
    let mut files = scan(Client::Qbittorrent, &backup)?;
    let mut db = scan(Client::Qbittorrent, root)?;
    assert_eq!(files.len(), 1);
    assert_eq!(db.len(), 1);
    assert_eq!(fs::read(torrent)?, metadata);
    assert_eq!(fs::read(fastresume)?, record);
    assert_eq!(fs::read(path)?, original);
    assert!(!root.join("x").exists());
    Ok([files.remove(0), db.remove(0)])
}

#[test]
fn qb_trackers_distinguish_absent_empty_and_sparse_tiers_in_both_stores() -> Result<()> {
    for private in [false, true] {
        let mut metadata = b"d8:announce23:http://127.0.0.1/SECRET".to_vec();
        metadata.extend_from_slice(&SINGLE[1..SINGLE.len() - 2]);
        if private {
            metadata.extend_from_slice(b"7:privatei1e");
        }
        metadata.extend_from_slice(b"ee");
        let hash = TorrentFile::parse_for_session(&metadata, Scope::Loopback)?.hash;
        for row in qb_trackers(&metadata, None)? {
            assert_eq!(row.issue, None);
            assert_eq!(row.metadata, metadata);
        }
        for trackers in [b"le".as_slice(), b"llelee"] {
            for row in qb_trackers(&metadata, Some(trackers))? {
                if private {
                    assert_eq!(row.issue.as_deref(), Some(PRIVATE_TRACKERS.message));
                    assert!(row.metadata.is_empty());
                } else {
                    assert_eq!(row.issue, None);
                    assert_eq!(row.metadata, SINGLE);
                }
            }
        }
        let sparse = b"llel20:http://127.0.0.1/newee";
        for row in qb_trackers(&metadata, Some(sparse))? {
            assert_eq!(row.issue, None);
            assert!(!String::from_utf8_lossy(&row.metadata).contains("SECRET"));
            let file = TorrentFile::parse_for_session(&row.metadata, Scope::Loopback)?;
            assert_eq!(file.hash, hash);
            assert_eq!(file.info.is_private(), private);
            assert_eq!(file.trackers.len(), 1);
            assert_eq!(file.trackers[0].path(), "/new");
        }
    }
    Ok(())
}

#[test]
fn qb_skips_only_unsupported_public_urls_and_limits_unique_trackers() -> Result<()> {
    let mut old = b"d8:announce23:http://127.0.0.1/SECRET".to_vec();
    old.extend_from_slice(&SINGLE[1..]);
    let bad = [
        blob(b"wss://tracker.example.org/SECRET"),
        blob(b"http:/127.0.0.1/SECRET?next=https://example.com/"),
        blob(&[0xff]),
    ]
    .concat();
    let mut tier = b"ll".to_vec();
    tier.extend(bad);
    let invalid = [tier.as_slice(), b"ee"].concat();
    for row in qb_trackers(&old, Some(&invalid))? {
        assert_eq!(row.issue, None);
        assert_eq!(row.metadata, SINGLE);
    }
    tier.extend(blob(b"http://127.0.0.1/0"));
    let mixed = [tier.as_slice(), b"ee"].concat();
    tier.extend_from_slice(b"elel");
    for i in 0..40 {
        tier.extend(blob(format!("http://127.0.0.1/{i}").as_bytes()));
    }
    tier.extend_from_slice(b"ee");
    for row in qb_trackers(&old, Some(&tier))? {
        assert_eq!(row.issue, None);
        assert!(!String::from_utf8_lossy(&row.metadata).contains("SECRET"));
        let file = TorrentFile::parse(&row.metadata)?;
        assert_eq!(file.hash, TorrentFile::parse(SINGLE)?.hash);
        assert_eq!(file.trackers.len(), 32);
        assert_eq!(file.trackers[31].path(), "/31");
    }
    for row in qb_trackers(&old, Some(b"lli0eee"))? {
        assert_eq!(row.issue.as_deref(), Some(TRACKERS.message));
        assert!(row.metadata.is_empty());
    }
    old.truncate(old.len() - 2);
    old.extend_from_slice(b"7:privatei1eee");
    for row in qb_trackers(&old, Some(&mixed))? {
        assert_eq!(row.issue.as_deref(), Some(PRIVATE_TRACKERS.message));
        assert!(row.metadata.is_empty());
    }
    Ok(())
}

#[test]
fn sqlite_reads_only_a_clean_supported_copy() -> Result<()> {
    for version in [2, 7, 11, 99] {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        database(root, version)?;
        let original = fs::read(root.join("torrents.db"))?;
        let result = scan(Client::Qbittorrent, root);
        if version == 99 {
            assert!(result.is_err());
        } else {
            let rows = result?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].issue, None);
            assert_eq!(rows[0].source, root.join("x"));
            assert!(!rows[0].paused);
        }
        assert_eq!(fs::read(root.join("torrents.db"))?, original);
        assert_eq!(fs::read_dir(root)?.count(), 1);
        fs::write(root.join("torrents.db-wal"), b"open")?;
        assert!(scan(Client::Qbittorrent, root).is_err());
    }
    Ok(())
}

#[test]
fn cancellation_changed_snapshot_and_size_limit_are_fail_closed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let path = root.join("resume.dat");
    fs::write(&path, b"de")?;
    let stop = AtomicBool::new(true);
    assert!(scan_with_torrents(Client::Utorrent, root, None, &stop).is_err());
    let cancel = AtomicBool::new(false);
    let mut snapshot = Snapshot::new(&cancel);
    assert!(snapshot.read(&path, 1).is_err());
    assert_eq!(snapshot.read(&path, 2)?, b"de");
    fs::write(path, b"d1:xi3ee")?;
    assert!(snapshot.check().is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn symlink_in_profile_is_never_followed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    fs::write(root.join("foreign"), b"de")?;
    std::os::unix::fs::symlink(root.join("foreign"), root.join("resume.dat"))?;
    assert!(scan(Client::Utorrent, root).is_err());
    assert!(!present(Client::Bittorrent, root));
    assert!(check_source(root, &root.join("resume.dat"), false).is_err());
    Ok(())
}

#[test]
fn classic_path_hint_does_not_blame_payload_or_expose_record() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let root = profile.path();
    let path = root.join("SECRET-video.mkv");
    let key = "SECRET-entry.torrent";
    let hash = TorrentFile::parse(SINGLE)?.hash;
    for (field, torrent, stage, code) in [
        (None, SINGLE, "profile", "missing_info_hash"),
        (Some(blob(b"bad")), SINGLE, "profile", "invalid_info_hash"),
        (Some(blob(&hash)), b"broken", "metadata", "invalid_bencode"),
        (Some(blob(&hash)), b"de", "metadata", "invalid_info"),
        (
            Some(blob(&hash)),
            b"d4:infod7:privatei2eee",
            "metadata",
            "invalid_private",
        ),
        (
            Some(blob(&hash)),
            b"d4:infod12:meta versioni2eee",
            "metadata",
            "unsupported_format",
        ),
        (Some(blob(&hash)), MULTI, "metadata", "hash_mismatch"),
    ] {
        let mut fields = vec![
            ("path", path_bytes(&path)),
            ("trackers", blob(b"http://127.0.0.1/SECRET")),
        ];
        if let Some(value) = field {
            fields.push(("info", value));
        }
        fs::write(root.join(key), torrent)?;
        fs::write(root.join("resume.dat"), dict(&[(key, dict(&fields))]))?;
        for client in [Client::Utorrent, Client::Bittorrent] {
            let rows = scan(client, root)?;
            let row = &rows[0];
            assert_eq!(row.source, path);
            assert!(row.metadata.is_empty());
            assert_eq!((row.stage, row.code), (stage, code));
            assert!(!row.name.contains("SECRET"));
            assert!(!row.issue.as_deref().unwrap().contains("SECRET"));
        }
    }
    assert!(!path.exists());
    Ok(())
}

fn replace_preserving_mtime(path: &Path, bytes: &[u8]) -> Result<()> {
    let original = path.metadata()?;
    assert_eq!(original.len(), bytes.len() as u64);
    fs::write(path, bytes)?;
    fs::File::options()
        .write(true)
        .open(path)?
        .set_modified(original.modified()?)?;
    Ok(())
}

#[test]
fn classic_revalidates_status_path_trackers_and_metadata_before_each_phase() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let root = profile.path();
    let resume = root.join("resume.dat");
    let torrent = root.join("x.torrent");
    let cancel = AtomicBool::new(false);
    let hash = TorrentFile::parse(SINGLE)?.hash;
    let record = |name: &str, started: u8, tracker: &str| {
        dict(&[(
            "x.torrent",
            dict(&[
                ("info", blob(&hash)),
                ("path", path_bytes(&root.join(name))),
                ("started", vec![b'i', started, b'e']),
                ("trackers", blob(tracker.as_bytes())),
            ]),
        )])
    };
    fs::write(&torrent, SINGLE)?;
    let original = record("x", b'0', "http://127.0.0.1/a");
    for changed in [
        record("x", b'1', "http://127.0.0.1/a"),
        record("y", b'0', "http://127.0.0.1/a"),
        record("x", b'0', "http://127.0.0.1/b"),
    ] {
        fs::write(&resume, &original)?;
        let scan = scan_profile(Client::Utorrent, root, None, &cancel)?;
        assert_eq!(scan.source, "resume.dat");
        assert_eq!(scan.rows[0].code, "ok");
        let verify = scan.stamp.begin(&cancel)?;
        assert_eq!(verify.check(0)?.held(), 1);
        drop(verify);
        replace_preserving_mtime(&resume, &changed)?;
        let error = scan.stamp.begin(&cancel).err().unwrap();
        assert_eq!(diagnostic(&error), ("profile", "profile_changed"));
    }

    fs::write(&resume, &original)?;
    let scan = scan_profile(Client::Bittorrent, root, None, &cancel)?;
    let session = scan.stamp.begin(&cancel)?;
    assert!(session.check(1).is_err());
    let mut stale = SINGLE.to_vec();
    let name = stale.iter().position(|&b| b == b'x').unwrap();
    stale[name] = b'y';
    replace_preserving_mtime(&torrent, &stale)?;
    let error = session.check(0).err().unwrap();
    assert_eq!(diagnostic(&error), ("profile", "profile_changed"));
    Ok(())
}

#[test]
fn qbit_store_priority_and_pair_freshness_cover_both_phases() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let root = profile.path();
    let cancel = AtomicBool::new(false);
    let scan_store = |path| scan_profile(Client::Qbittorrent, path, None, &cancel);
    backup(root, SINGLE, &[])?;
    let files = scan_store(root)?;
    assert_eq!(files.source, "BT_backup");
    assert_eq!(files.stamp.begin(&cancel)?.check(0)?.held(), 2);
    let hash = TorrentFile::parse(SINGLE)?.hash;
    let id = data_encoding::HEXLOWER.encode(&hash);
    let backup_dir = root.join("BT_backup");
    let fast = backup_dir.join(format!("{id}.fastresume"));
    fs::write(
        &fast,
        resume(root, &hash, &[("auto_managed", b"i1e".to_vec())]),
    )?;
    assert!(
        files
            .stamp
            .begin(&cancel)
            .and_then(|session| session.check(0).map(|_| ()))
            .is_err()
    );

    let files = scan_store(root)?;
    let commit = files.stamp.begin(&cancel)?;
    let row = commit.check(0)?;
    row.confirm()?;
    database(root, 11)?;
    assert_eq!(
        diagnostic(&row.confirm().unwrap_err()),
        ("profile", "profile_changed")
    );
    drop(row);
    drop(commit);
    assert!(files.stamp.begin(&cancel).is_err());
    let db = scan_store(root)?;
    assert_eq!(db.source, "torrents.db");
    assert_eq!(db.rows.len(), 1);
    assert_eq!(db.stamp.begin(&cancel)?.check(0)?.held(), 0);
    assert_eq!(scan_store(&backup_dir)?.source, "BT_backup");
    let commit = db.stamp.begin(&cancel)?;
    let row = commit.check(0)?;
    fs::write(root.join("torrents.db-wal"), b"open")?;
    assert_eq!(
        diagnostic(&row.confirm().unwrap_err()),
        ("profile", "profile_changed")
    );
    drop(row);
    drop(commit);
    assert!(db.stamp.begin(&cancel).is_err());
    let error = scan_store(root).err().unwrap();
    assert_eq!(diagnostic(&error), ("profile", "database_open"));
    assert_eq!(source_on_error(Client::Qbittorrent, &error), "torrents.db");
    fs::remove_file(root.join("torrents.db-wal"))?;
    fs::write(root.join("torrents.db"), b"broken")?;
    let error = scan_store(root).err().unwrap();
    assert_eq!(diagnostic(&error), ("profile", "database_read"));
    assert_eq!(source_on_error(Client::Qbittorrent, &error), "torrents.db");
    assert_eq!(scan_store(&backup_dir)?.source, "BT_backup");
    Ok(())
}

#[test]
fn source_checks_distinguish_missing_unsafe_and_conflicting_paths() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let root = profile.path();
    for (path, code) in [
        (root.join("missing"), "unavailable"),
        (root.join("../file"), "unsafe_path"),
        (root.to_owned(), "profile_overlap"),
    ] {
        let error = check_source(root, &path, true).unwrap_err();
        assert_eq!(diagnostic(&error), ("path", code));
    }
    Ok(())
}

#[test]
fn thousand_classic_rows_share_a_single_resume_file_per_phase() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let root = profile.path();
    let cancel = AtomicBool::new(false);
    let mut records = vec![b'd'];
    for i in 0..1000 {
        let name = format!("file-{i:04}");
        let key = format!("{name}.torrent");
        let torrent = dict(&[(
            "info",
            dict(&[
                ("length", b"i1e".to_vec()),
                ("name", blob(name.as_bytes())),
                ("piece length", b"i16384e".to_vec()),
                ("pieces", blob(b"12345678901234567890")),
            ]),
        )]);
        let hash = TorrentFile::parse(&torrent)?.hash;
        fs::write(root.join(&key), torrent)?;
        records.extend(blob(key.as_bytes()));
        records.extend(dict(&[
            ("info", blob(&hash)),
            ("path", path_bytes(&root.join(name))),
        ]));
    }
    records.push(b'e');
    fs::write(root.join("resume.dat"), &records)?;
    let scan = scan_profile(Client::Utorrent, root, None, &cancel)?;
    assert_eq!(scan.rows.len(), 1000);
    for _ in 0..2 {
        let phase = scan.stamp.begin(&cancel)?;
        for (i, row) in scan.rows.iter().enumerate() {
            assert_eq!(row.code, "ok");
            assert_eq!(phase.check(i)?.held(), 1);
        }
    }
    assert_eq!(fs::read(root.join("resume.dat"))?, records);
    Ok(())
}
