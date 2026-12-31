use std::{fs, io};

use super::*;

const PIECE: usize = 16 * 1024;

fn fixed() -> Options {
    Options {
        piece_size: Some(PIECE as u32),
        ..Default::default()
    }
}

fn verify(preview: &Preview, payload: &[u8]) -> Result<()> {
    let file = TorrentFile::parse(&preview.bytes)?;
    assert_eq!(file.info.payload_length(), payload.len() as u64);
    assert!(!file.info.is_private() && !file.info.is_v2());
    let size = file.info.piece_size() as usize;
    for (i, chunk) in payload.chunks(size).enumerate() {
        assert!(file.info.check_piece(i as u32, chunk));
    }
    assert!(
        !file
            .info
            .check_piece(payload.len().div_ceil(size) as u32, &[])
    );
    assert_eq!(preview.meta.key, data_encoding::HEXLOWER.encode(&file.hash));
    // The ordinary desktop parser is based on librqbit. Require the native
    // libtorrent adapter to accept exactly the same file IDs and sizes too.
    shardis_libtorrent::validate(
        &preview.bytes,
        &preview.meta.key,
        preview.meta.files.iter().map(|f| (f.id, f.size)).collect(),
    )?;
    Ok(())
}

#[test]
fn single_file_boundaries_round_trip_on_all_three_engines() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let root = folder.path();
    let path = root.join("проверка.bin");
    let stop = AtomicBool::new(false);
    for size in [1, 2 * PIECE - 1, 2 * PIECE, 2 * PIECE + 1] {
        let bytes: Vec<_> = (0..size).map(|n| (n % 253) as u8).collect();
        fs::write(&path, &bytes)?;
        let source = Source::scan(&path, &stop)?;
        let selection = source.prepare(&[0], &fixed())?;
        assert_eq!(selection.total(), size as u64);
        let out = root.join(format!("case-{size}.torrent"));
        let mut offsets = vec![];
        let result = selection.save(&out, &stop, |n| offsets.push(n))?;
        assert_eq!(offsets.last().copied(), Some(size as u64));
        assert!(offsets.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(result.bytes, fs::read(&out)?);
        assert!(!result.meta.multi && result.meta.trackers.is_empty());
        assert_eq!(result.meta.name, "проверка.bin");
        assert_eq!(fs::read(&path)?, bytes);
        verify(&result, &bytes)?;
    }
    Ok(())
}

#[test]
fn selected_files_are_hashed_in_path_order_across_boundaries() -> Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("Данные");
    fs::create_dir_all(folder.join("b"))?;
    let a = vec![31; PIECE - 3];
    let b = vec![7; 2 * PIECE + 5];
    fs::write(folder.join("z"), [])?;
    fs::write(folder.join("omit"), b"secret")?;
    fs::write(folder.join("b/file"), &b)?;
    fs::write(folder.join("a"), &a)?;
    let stop = AtomicBool::new(false);
    let source = Source::scan(&folder, &stop)?;
    for ids in [&[][..], &[0, 0], &[4]] {
        assert!(source.prepare(ids, &fixed()).is_err());
    }
    let options = Options {
        tracker: "https://tracker.example.org/announce".into(),
        comment: "Тест".into(),
        ..fixed()
    };
    let one = root.path().join("one.torrent");
    let two = root.path().join("two.torrent");
    let selected = source.prepare(&[3, 1, 0], &options)?;
    let within = folder.join("self.torrent");
    assert!(selected.save(&within, &stop, |_| {}).is_err());
    let first = selected.save(&one, &stop, |_| {})?;
    let sorted = source.prepare(&[0, 1, 3], &options)?;
    let second = sorted.save(&two, &stop, |_| {})?;
    assert_eq!(first.bytes, second.bytes);
    assert_eq!(first.meta.files.len(), 3);
    assert_eq!(first.meta.files[1].name, "b/file");
    assert_eq!(first.meta.files[2].size, 0);
    assert_eq!(first.meta.trackers.len(), 1);
    for hidden in ["secret", "omit", &root.path().to_string_lossy()] {
        let mut windows = first.bytes.windows(hidden.len());
        assert!(!windows.any(|s| s == hidden.as_bytes()));
    }
    verify(&first, &[a, b].concat())
}

#[test]
fn cancelled_or_failed_writes_do_not_publish_an_unverified_torrent() -> Result<()> {
    let root = tempfile::tempdir()?;
    let input = root.path().join("original");
    let out = root.path().join("out.torrent");
    let data = vec![7; 256 * 1024];
    fs::write(&input, &data)?;
    let stop = AtomicBool::new(false);
    let source = Source::scan(&input, &stop)?;
    let plan = source.prepare(&[0], &Options::default())?;
    let cancelled = plan.save(&out, &stop, |_| stop.store(true, Ordering::Release));
    assert!(cancelled.is_err() && !out.exists());
    stop.store(false, Ordering::Release);
    for fail in [true, false] {
        let result = plan.publish(
            &out,
            &stop,
            |_| {},
            |file, bytes| {
                file.write_all(&bytes[..bytes.len() - 1])?;
                if fail {
                    return Err(io::Error::from(io::ErrorKind::StorageFull).into());
                }
                Ok(())
            },
        );
        assert!(result.is_err() && !out.exists());
        assert_eq!(fs::read_dir(root.path())?.count(), 1);
    }
    let result = plan.publish(
        &out,
        &stop,
        |_| {},
        |file, bytes| {
            file.write_all(bytes)?;
            stop.store(true, Ordering::Release);
            Ok(())
        },
    );
    assert!(result.is_err() && !out.exists());
    assert_eq!(fs::read(&input)?, data);
    Ok(())
}

#[test]
fn new_destination_or_changed_source_wins_over_pending_publication() -> Result<()> {
    let root = tempfile::tempdir()?;
    let input = root.path().join("original");
    let out = root.path().join("out.torrent");
    let stop = AtomicBool::new(false);
    fs::write(&input, b"abc")?;
    let source = Source::scan(&input, &stop)?;
    let plan = source.prepare(&[0], &fixed())?;
    let result = plan.publish(
        &out,
        &stop,
        |_| {},
        |file, bytes| {
            file.write_all(bytes)?;
            fs::write(&out, b"keep")?;
            Ok(())
        },
    );
    assert!(result.is_err());
    assert!(plan.save(&out, &stop, |_| {}).is_err());
    assert_eq!(fs::read(&out)?, b"keep");
    fs::write(&input, b"changed")?;
    let other = root.path().join("second.torrent");
    assert!(plan.save(&other, &stop, |_| {}).is_err());
    assert!(!other.exists());
    assert_eq!(fs::read(&input)?, b"changed");
    Ok(())
}

#[test]
fn sources_stay_protected_or_invalidate_publication_while_hashing() -> Result<()> {
    let root = tempfile::tempdir()?;
    let originals = root.path().join("originals");
    fs::create_dir(&originals)?;
    let first = originals.join("a");
    fs::write(&first, b"abc")?;
    fs::write(originals.join("b"), b"def")?;
    let stop = AtomicBool::new(false);
    let source = Source::scan(&originals, &stop)?;
    let out = root.path().join("result.torrent");
    let mut changed = None;
    let plan = source.prepare(&[0, 1], &fixed())?;
    let result = plan.save(&out, &stop, |n| {
        if n == 6 {
            changed = Some(fs::write(&first, b"longer").is_ok());
        }
    });
    let changed = changed.expect("missing progress for second file");
    #[cfg(windows)]
    assert!(!changed, "Windows must retain the first read lock");
    if changed {
        assert!(result.is_err() && !out.exists());
    } else {
        verify(&result?, b"abcdef")?;
    }
    Ok(())
}

#[test]
fn oversized_directory_can_be_trimmed_before_hashing() -> Result<()> {
    let root = tempfile::tempdir()?;
    let folder = root.path().join("many");
    fs::create_dir(&folder)?;
    for i in 0..11_000 {
        fs::write(folder.join(format!("{i:05}")), [i as u8])?;
    }
    let stop = AtomicBool::new(false);
    let source = Source::scan(&folder, &stop)?;
    assert_eq!(source.items().len(), 11_000);
    let ids: Vec<_> = (0..11_000).collect();
    assert!(source.prepare(&ids, &fixed()).is_err());
    let small = source.prepare(&ids[..2], &fixed())?;
    let preview = small.save(&root.path().join("small.torrent"), &stop, |_| {})?;
    verify(&preview, &[0, 1])
}
