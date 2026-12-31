use std::io::Read;

use super::*;

fn scan(path: &Path) -> Result<Source> {
    Source::scan(path, &AtomicBool::new(false))
}

#[test]
fn preview_uses_relative_components_in_stable_order_and_keeps_empty_files() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path().join("Набор");
    fs::create_dir_all(root.join("a"))?;
    let empty = root.join("пустой");
    fs::write(&empty, [])?;
    fs::write(root.join("a.x"), b"last")?;
    fs::write(root.join("a/z"), b"first")?;

    let source = scan(&root)?;
    assert_eq!(source.root(), root);
    assert_eq!(source.name(), "Набор");
    assert!(source.is_multi());
    let expected = [("a/z", 5), ("a.x", 4), ("пустой", 0)];
    assert_eq!(source.items().len(), expected.len());
    for (item, (path, size)) in source.items().iter().zip(expected) {
        assert_eq!(item.path().join("/"), path);
        assert_eq!(item.size(), size);
    }
    let mut file = source.open(0)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    source.check(0, &file)?;
    assert_eq!(bytes, b"first");
    assert!(source.open(3).is_err());
    assert!(source.check(1, &file).is_err());

    let single = scan(&empty)?;
    assert!(!single.is_multi());
    assert_eq!(single.items().len(), 1);
    assert_eq!(single.items()[0].path(), ["пустой"]);
    single.check(0, &single.open(0)?)
}

#[test]
fn preview_rejects_empty_directories_and_honors_cancel_and_budgets() -> Result<()> {
    let home = tempfile::tempdir()?;
    assert!(scan(home.path()).is_err());
    fs::write(home.path().join("payload"), b"x")?;
    let stop = AtomicBool::new(true);
    let error = Source::scan(home.path(), &stop).err().unwrap();
    let cause = error.downcast_ref::<io::Error>().unwrap();
    assert_eq!(cause.kind(), io::ErrorKind::Interrupted);
    stop.store(false, Ordering::Release);
    for (remaining_entries, remaining_bytes) in [(0, MAX_PATH_BYTES), (MAX_ENTRIES, 1)] {
        let mut scan = Scan {
            stop: &stop,
            remaining_entries,
            remaining_bytes,
            items: Vec::new(),
        };
        let error = scan.walk(home.path(), &mut Vec::new()).unwrap_err();
        assert!(error.to_string().contains("подпапку"));
    }
    Ok(())
}

#[test]
fn output_must_be_new_and_outside_the_entire_source() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path().join("data");
    let sibling = home.path().join("data-extra");
    fs::create_dir_all(root.join("nested"))?;
    fs::create_dir(&sibling)?;
    let input = root.join("payload");
    fs::write(&input, b"original")?;
    let occupied = sibling.join("taken.torrent");
    fs::write(&occupied, b"old")?;
    let source = scan(&root)?;
    for path in [
        root.join("new.torrent"),
        root.join("nested/new.torrent"),
        root.join("../new.torrent"),
        sibling.join("missing/new.torrent"),
        occupied.clone(),
    ] {
        assert!(source.check_output(&path).is_err());
    }
    let output = sibling.join("new.torrent");
    source.check_output(&output)?;
    assert!(!output.exists());
    assert!(scan(&input)?.check_output(&input).is_err());
    assert_eq!(fs::read(&input)?, b"original");
    assert_eq!(fs::read(&occupied)?, b"old");
    Ok(())
}

#[test]
fn replacement_and_disappearance_invalidate_the_preview_without_disclosing_paths() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("hidden-marker");
    let old = home.path().join("backup");
    fs::write(&path, b"one")?;
    let source = scan(&path)?;
    let held = source.open(0)?;
    #[cfg(windows)]
    {
        assert!(fs::write(&path, b"two").is_err());
        assert!(fs::rename(&path, &old).is_err());
        drop(held);
    }
    fs::rename(&path, &old)?;
    let error = source.open(0).unwrap_err();
    assert!(!format!("{error:#}").contains("hidden-marker"));
    fs::write(&path, b"two")?;
    let writer = fs::OpenOptions::new().write(true).open(&path)?;
    writer.set_modified(fs::metadata(&old)?.modified()?)?;
    drop(writer);
    assert!(source.open(0).is_err());
    assert!(source.check(0, &File::open(&path)?).is_err());
    #[cfg(unix)]
    assert!(source.check(0, &held).is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn changing_an_open_file_invalidates_the_result() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("input");
    fs::write(&path, b"start")?;
    let source = scan(&path)?;
    let held = source.open(0)?;
    fs::write(&path, b"edited")?;
    assert!(source.check(0, &held).is_err());
    assert!(source.open(0).is_err());
    Ok(())
}

#[test]
fn multiple_hard_links_are_rejected_even_if_added_after_preview() -> Result<()> {
    let home = tempfile::tempdir()?;
    let input = home.path().join("original");
    fs::write(&input, b"payload")?;
    let source = scan(&input)?;
    fs::hard_link(&input, home.path().join("alias"))?;
    assert!(source.open(0).is_err());
    assert!(scan(&input).is_err());
    assert!(scan(home.path()).is_err());
    Ok(())
}

#[test]
fn directory_links_are_rejected_as_roots_ancestors_and_descendants() -> Result<()> {
    let home = tempfile::tempdir()?;
    let real = home.path().join("real");
    fs::create_dir(&real)?;
    fs::write(real.join("payload"), b"data")?;
    let single = scan(&real.join("payload"))?;
    let alias = home.path().join("alias");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&real, &alias)?;
    #[cfg(windows)]
    {
        let result = std::process::Command::new("cmd.exe")
            .current_dir(home.path())
            .args(["/D", "/C", "mklink", "/J", "alias", "real"])
            .output()?;
        assert!(result.status.success());
    }
    assert!(alias.join("payload").is_file());
    assert!(scan(&alias).is_err());
    assert!(scan(&alias.join("payload")).is_err());
    assert!(scan(home.path()).is_err());
    assert!(single.check_output(&alias.join("new.torrent")).is_err());
    Ok(())
}

#[cfg(windows)]
#[test]
fn unreadable_files_are_not_silently_skipped() -> Result<()> {
    use std::os::windows::fs::OpenOptionsExt;

    let home = tempfile::tempdir()?;
    let path = home.path().join("locked-marker");
    fs::write(&path, b"data")?;
    let _locked = fs::OpenOptions::new()
        .read(true)
        .share_mode(0)
        .open(&path)?;
    let error = scan(home.path()).err().unwrap();
    assert!(!format!("{error:#}").contains("locked-marker"));
    Ok(())
}

#[cfg(unix)]
#[test]
fn links_to_files_and_dangling_output_links_are_rejected() -> Result<()> {
    use std::os::unix::fs::symlink;

    let home = tempfile::tempdir()?;
    let path = home.path().join("payload");
    let alias = home.path().join("alias");
    let target = home.path().join("missing.torrent");
    fs::write(&path, b"data")?;
    let source = scan(&path)?;
    symlink(&path, &alias)?;
    symlink(home.path().join("absent"), &target)?;
    assert!(scan(&alias).is_err());
    assert!(source.check_output(&target).is_err());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn incompatible_names_are_rejected_before_hashing() -> Result<()> {
    use std::os::unix::ffi::OsStrExt;

    for name in [OsStr::new("NUL.txt"), OsStr::from_bytes(b"invalid\xff")] {
        let home = tempfile::tempdir()?;
        fs::write(home.path().join(name), b"data")?;
        assert!(scan(home.path()).is_err());
    }
    for (first_dir, second_dir) in [(false, false), (true, false), (true, true)] {
        let home = tempfile::tempdir()?;
        for (name, dir) in [("Имя", first_dir), ("имя", second_dir)] {
            let path = home.path().join(name);
            if dir {
                fs::create_dir(&path)?;
                fs::write(path.join(name), b"x")?;
            } else {
                fs::write(path, b"x")?;
            }
        }
        assert!(scan(home.path()).is_err());
    }
    Ok(())
}
