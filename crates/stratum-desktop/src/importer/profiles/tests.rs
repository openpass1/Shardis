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
        assert!(scan(client, profile.path())?[0].issue.is_some());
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
        assert_eq!(rows[0].issue.as_deref(), Some(issue));
        assert!(rows[0].metadata.is_empty());
    }
    let bytes = classic_resume("magnet:?xt=private-key", path_bytes(&root.join("x")), 4)?;
    fs::write(root.join("resume.dat"), bytes)?;
    let rows = scan(Client::Utorrent, root)?;
    assert_eq!(rows[0].issue.as_deref(), Some(MAGNET));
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
        assert_eq!(row.issue.as_deref(), Some(issue));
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
        Some(HASH)
    );
    fs::remove_file(metadata)?;
    assert_eq!(
        scan(Client::Qbittorrent, &backup)?[0].issue.as_deref(),
        Some(MAGNET)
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
    assert_eq!(row.issue.as_deref(), Some(TRACKERS));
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
    for (trackers, valid) in [
        (blob(b"http://127.0.0.1/new"), true),
        (b"l20:http://127.0.0.1/newe".to_vec(), true),
        (b"ll20:http://127.0.0.1/newee".to_vec(), true),
        (b"le".to_vec(), false),
        (b"l20:http://127.0.0.1/newlee".to_vec(), false),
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
            if valid {
                assert_eq!(row.issue, None);
                let file = TorrentFile::parse_for_session(&row.metadata, Scope::Loopback)?;
                assert!(file.info.is_private());
                assert_eq!(file.hash, hash);
                assert_eq!(file.trackers.len(), 1);
                assert_eq!(file.trackers[0].path(), "/new");
            } else {
                assert!(row.issue.is_some());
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
    Ok(())
}
