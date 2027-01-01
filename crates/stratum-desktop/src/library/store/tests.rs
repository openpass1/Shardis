use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};

use anyhow::Result;

use super::Store;
use crate::library::{Movie, Provider, QueueFile, Snapshot, scan};

fn video(folder: &Path, name: &str) -> Result<PathBuf> {
    let path = folder.join(name);
    fs::create_dir_all(folder)?;
    fs::write(&path, b"movie")?;
    // This copy predates our first scan.
    File::options()
        .write(true)
        .open(&path)?
        .set_modified(UNIX_EPOCH + Duration::from_secs(1_600_000_000))?;
    Ok(path)
}

fn ready(path: &Path) -> QueueFile {
    QueueFile {
        root: path.parent().unwrap().into(),
        path: path.into(),
        ready: true,
        private: false,
        size: 5,
        original: false,
    }
}

fn movie() -> Movie {
    Movie {
        provider: Provider::Tmdb,
        id: "550".into(),
        title_ru: "Бойцовский клуб".into(),
        title_en: "Fight Club".into(),
        year: Some(1999),
        ..Movie::default()
    }
}

#[cfg(windows)]
#[test]
fn extended_drive_and_unc_spellings_match_the_same_queue_entry() {
    let resolve = |path: &str| super::key(Path::new(path));
    assert_eq!(
        resolve(r"\\?\C:\Films\Ёлки.mkv"),
        resolve("c:/films/ёлки.mkv")
    );
    assert_eq!(
        resolve(r"\\?\UNC\server\Films\One.mp4"),
        resolve(r"\\SERVER\films\one.mp4")
    );
}

#[test]
fn del_keeps_only_the_download_across_restart_until_file_deletion() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("Downloads");
    let path = video(&folder, "Fight.Club.1999.mkv")?;
    let neighbour = video(&folder, "Dune.mkv")?;
    let mut store = Store::open(home.path())?;
    let mut file = ready(&path);
    file.private = true;
    store.sync(std::slice::from_ref(&file))?;
    assert_eq!(store.snapshot()?, Snapshot::default());
    store.downloads(true)?;
    store.sync(&[file])?;
    let saved = store.snapshot()?;
    assert_eq!(saved.cards.len(), 1);
    let card = &saved.cards[0];
    assert!(card.private);
    store.sync(&[])?;
    assert_eq!(store.snapshot()?, saved);
    drop(store);

    let mut store = Store::open(home.path())?;
    store.sync(&[])?;
    assert_eq!(store.snapshot()?, saved);
    drop(store);
    fs::remove_file(&path)?;
    let mut store = Store::open(home.path())?;
    assert!(!store.apply(card.id, card.revision, &movie(), true)?);
    store.sync(&[])?;
    assert!(store.snapshot()?.cards.is_empty());
    assert!(neighbour.is_file());
    Ok(())
}

#[test]
fn del_then_removing_the_whole_movie_subdirectory_is_detected_on_restart() -> Result<()> {
    let home = tempfile::tempdir()?;
    let downloads = home.path().join("Downloads");
    let folder = downloads.join("Library").join("Film");
    let path = video(&folder, "Fight.Club.1999.mkv")?;
    let mut store = Store::open(home.path())?;
    store.downloads(true)?;
    let mut task = ready(&path);
    task.root = downloads.clone();
    store.sync(&[task])?;
    store.sync(&[])?;
    assert_eq!(store.snapshot()?.cards.len(), 1);
    drop(store);

    let offline = home.path().join("offline");
    fs::rename(&downloads, &offline)?;
    let mut store = Store::open(home.path())?;
    store.sync(&[])?;
    assert!(!store.snapshot()?.cards[0].files[0].available);
    drop(store);
    fs::rename(&offline, &downloads)?;
    fs::remove_dir_all(&folder)?;
    let mut store = Store::open(home.path())?;
    store.sync(&[])?;
    assert!(store.snapshot()?.cards.is_empty());
    Ok(())
}

#[test]
fn overlapping_roots_and_queue_have_independent_lifetimes() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("films");
    let sub = folder.join("hd");
    let path = video(&sub, "Dune.2021.mkv")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(&folder, false)?;
    store.sync(&[])?;
    assert!(store.snapshot()?.cards.is_empty());
    store.add_folder(&folder, true)?;
    store.add_folder(&sub, true)?;
    store.sync(&[])?;
    let initial = store.snapshot()?;
    assert_eq!(initial.folders.len(), 2);
    assert!(initial.folders.iter().all(|f| f.available && f.count == 1));
    assert_eq!(initial.cards[0].files.len(), 1);
    let writes = store.db.total_changes();
    store.sync(&[])?;
    assert_eq!(writes, store.db.total_changes());
    store.detach_folder(initial.folders[0].id)?;
    store.sync(&[])?;
    assert_eq!(store.snapshot()?.cards, initial.cards);
    store.downloads(true)?;
    store.sync(&[ready(&path)])?;
    store.detach_folder(initial.folders[1].id)?;
    store.sync(&[])?;
    assert_eq!(store.snapshot()?.cards[0].id, initial.cards[0].id);
    store.downloads(false)?;
    store.sync(&[])?;
    assert!(store.snapshot()?.cards.is_empty());
    assert!(path.is_file());
    Ok(())
}

#[test]
fn missing_root_keeps_unavailable_cards_but_a_missing_video_does_not() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("films");
    let offline = home.path().join("offline");
    let path = video(&folder, "Dune.1984.mkv")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(&folder, true)?;
    store.sync(&[])?;
    let id = store.snapshot()?.cards[0].id;
    fs::rename(&folder, &offline)?;
    store.sync(&[])?;
    let snapshot = store.snapshot()?;
    assert!(!snapshot.folders[0].available);
    assert!(!snapshot.cards[0].files[0].available);
    fs::rename(offline, folder)?;
    store.sync(&[])?;
    let snapshot = store.snapshot()?;
    assert_eq!(snapshot.cards[0].id, id);
    assert!(snapshot.cards[0].files[0].available);
    fs::remove_file(path)?;
    store.sync(&[])?;
    assert!(store.snapshot()?.cards.is_empty());
    Ok(())
}

#[cfg(unix)]
#[test]
fn inaccessible_child_keeps_its_card_without_disabling_the_whole_root() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path().join("films");
    let child = root.join("child");
    let offline = home.path().join("offline");
    video(&child, "Dune.1984.mkv")?;
    let removable = video(&root, "Dune.2021.mkv")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(&root, true)?;
    store.sync(&[])?;
    fs::rename(&child, &offline)?;
    std::os::unix::fs::symlink(&offline, &child)?;
    fs::remove_file(removable)?;
    store.sync(&[])?;
    let snapshot = store.snapshot()?;
    assert!(snapshot.folders[0].available);
    assert_eq!(snapshot.cards.len(), 1);
    assert_eq!(snapshot.cards[0].year, Some(1984));
    assert!(!snapshot.cards[0].files[0].available);
    Ok(())
}

#[test]
fn originals_need_a_folder_and_an_incomplete_torrent_blocks_a_folder_hit() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("films");
    let path = video(&folder, "Fight.Club.1999.mkv")?;
    let mut store = Store::open(home.path())?;
    let mut task = ready(&path);
    task.original = true;
    task.private = true;
    store.downloads(true)?;
    store.sync(std::slice::from_ref(&task))?;
    assert!(store.snapshot()?.cards.is_empty());
    store.add_folder(&folder, false)?;
    task.ready = false;
    store.sync(&[task.clone(), ready(&path)])?;
    assert!(store.snapshot()?.cards.is_empty());
    task.ready = true;
    task.size += 1;
    store.sync(std::slice::from_ref(&task))?;
    assert!(store.snapshot()?.cards.is_empty());
    task.size -= 1;
    store.sync(std::slice::from_ref(&task))?;
    let snapshot = store.snapshot()?;
    assert!(snapshot.cards[0].private);
    task.ready = false;
    store.sync(&[task])?;
    let checking = store.snapshot()?;
    assert_eq!(checking.cards[0].id, snapshot.cards[0].id);
    assert!(!checking.cards[0].files[0].available);
    store.detach_folder(snapshot.folders[0].id)?;
    store.sync(&[])?;
    assert!(store.snapshot()?.cards.is_empty());
    Ok(())
}

#[test]
fn del_does_not_promote_a_partial_private_file_to_an_external_movie() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("films");
    let path = video(&folder, "Private.2001.mkv")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(&folder, true)?;
    let mut task = ready(&path);
    task.ready = false;
    task.private = true;
    store.sync(std::slice::from_ref(&task))?;
    assert!(store.snapshot()?.cards.is_empty());
    store.sync(&[])?;
    assert!(store.snapshot()?.cards.is_empty());
    drop(store);

    let mut store = Store::open(home.path())?;
    store.sync(&[])?;
    let blocked = store.snapshot()?;
    assert!(blocked.cards.is_empty());
    assert_eq!(blocked.folders[0].count, 0);
    task.ready = true;
    store.sync(&[task])?;
    store.sync(&[])?;
    let snapshot = store.snapshot()?;
    assert!(snapshot.cards[0].private);
    fs::remove_file(path)?;
    store.sync(&[])?;
    video(&folder, "Private.2001.mkv")?;
    store.sync(&[])?;
    assert!(!store.snapshot()?.cards[0].private);
    Ok(())
}

#[test]
fn missing_metainfo_only_restricts_the_target_tree_and_keeps_privacy_after_del() -> Result<()> {
    let home = tempfile::tempdir()?;
    let private = home.path().join("movies");
    let path = video(&private.join("hd"), "One.2001.mkv")?;
    video(&home.path().join("movies2"), "Two.2002.mkv")?;
    let mut store = Store::open(home.path())?;
    store.private_roots(&[private]);
    store.add_folder(home.path(), true)?;
    store.sync(&[])?;
    store.private_roots(&[]);
    store.sync(&[])?;
    let snapshot = store.snapshot()?;
    assert_eq!(snapshot.cards.len(), 2);
    for card in snapshot.cards {
        assert_eq!(card.private, card.files[0].path == path);
    }
    Ok(())
}

#[test]
fn touching_a_retained_download_does_not_clear_a_pinned_match() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = video(home.path(), "One.2001.mkv")?;
    let scan::Status::Present(file) = scan::probe(&path) else {
        panic!("missing fixture")
    };
    if file.identity.is_none() {
        return Ok(());
    }
    let mut store = Store::open(home.path())?;
    store.downloads(true)?;
    store.sync(&[ready(&path)])?;
    let saved = &store.snapshot()?.cards[0];
    assert!(store.apply(saved.id, saved.revision, &movie(), true)?);
    File::options()
        .write(true)
        .open(&path)?
        .set_modified(UNIX_EPOCH + Duration::from_secs(1_600_000_010))?;
    store.sync(&[])?;
    let card = &store.snapshot()?.cards[0];
    assert_eq!(card.id, saved.id);
    assert!(card.manual && card.files[0].available);
    assert_eq!(card.movie, Some(movie()));
    Ok(())
}

#[test]
fn changing_external_copy_waits_for_a_stable_stamp() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("Dune.1984.mkv");
    fs::write(&path, b"first")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(home.path(), true)?;
    store.sync(&[])?;
    assert!(store.pending() && store.snapshot()?.cards.is_empty());
    for pending in store.waiting.values_mut() {
        pending.since -= Duration::from_secs(3);
    }
    fs::write(&path, b"first and second")?;
    store.sync(&[])?;
    assert!(store.pending() && store.snapshot()?.cards.is_empty());
    for pending in store.waiting.values_mut() {
        pending.since -= Duration::from_secs(3);
    }
    store.sync(&[])?;
    assert!(!store.pending());
    assert_eq!(store.snapshot()?.cards[0].files[0].size, 16);
    Ok(())
}

#[test]
fn variants_share_a_card_only_with_a_year_or_confirmed_external_id() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    video(dir, "Dune.mkv")?;
    video(dir, "Dune.mp4")?;
    video(dir, "Dune.1984.mp4")?;
    video(dir, "Dune.2021.mkv")?;
    let hd = video(dir, "Fight.Club.1999.1080p.mkv")?;
    let uhd = video(dir, "Fight.Club.1999.2160p.mp4")?;
    let mut store = Store::open(dir)?;
    store.add_folder(dir, false)?;
    store.sync(&[])?;
    let snapshot = store.snapshot()?;
    assert_eq!(snapshot.cards.len(), 5);
    assert!(
        snapshot
            .cards
            .windows(2)
            .all(|pair| pair[0].id > pair[1].id)
    );
    let card = snapshot.cards.iter().find(|c| c.files.len() == 2).unwrap();
    assert!(store.apply(card.id, card.revision, &movie(), true)?);
    fs::remove_file(hd)?;
    store.sync(&[])?;
    let after = store.snapshot()?;
    let kept = after.cards.iter().find(|c| c.id == card.id).unwrap();
    assert_eq!(kept.movie, Some(movie()));
    assert_eq!(kept.files.len(), 1);
    assert_eq!(kept.files[0].path, uhd);
    fs::remove_file(uhd)?;
    store.sync(&[])?;
    assert_eq!(store.snapshot()?.cards.len(), 4);
    let dunes = snapshot.cards.iter().filter(|c| c.year.is_none());
    for dune in dunes {
        let selected = Movie {
            provider: Provider::Tmdb,
            id: "438631".into(),
            ..Movie::default()
        };
        assert!(store.apply(dune.id, dune.revision, &selected, true)?);
    }
    store.sync(&[])?;
    assert_eq!(store.snapshot()?.cards.len(), 3);
    Ok(())
}

#[test]
fn source_changes_manual_selection_replacement_and_clear_reject_late_results() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("films");
    let path = video(&folder, "Film.1999.mkv")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(&folder, true)?;
    store.sync(&[])?;
    let initial = &store.snapshot()?.cards[0];
    assert!(!store.apply(initial.id, initial.revision, &movie(), false)?);
    store.source(Provider::Tmdb)?;
    assert!(store.apply(initial.id, initial.revision, &movie(), false)?);
    assert!(!store.apply(initial.id, initial.revision, &movie(), true)?);
    let auto = &store.snapshot()?.cards[0];
    assert!(store.apply(auto.id, auto.revision, &movie(), true)?);
    store.source(Provider::Kinopoisk)?;
    drop(store);
    let mut store = Store::open(home.path())?;
    store.sync(&[])?;
    let saved = store.snapshot()?;
    let pinned = &saved.cards[0];
    assert_eq!(saved.provider, Provider::Kinopoisk);
    assert!(pinned.manual);
    assert_eq!(pinned.movie, Some(movie()));
    store.source(Provider::Tmdb)?;
    assert!(!store.apply(pinned.id, pinned.revision, &movie(), false)?);
    fs::write(&path, b"an unrelated movie")?;
    assert!(!store.apply(pinned.id, pinned.revision, &movie(), true)?);
    store.downloads(true)?;
    let mut replacement = ready(&path);
    replacement.size = 18;
    store.sync(std::slice::from_ref(&replacement))?;
    let new = &store.snapshot()?.cards[0];
    assert_ne!(new.id, pinned.id);
    assert!(new.movie.is_none());
    store.clear()?;
    assert_eq!(store.snapshot()?, Snapshot::default());
    assert!(path.is_file());
    store.downloads(true)?;
    store.sync(&[replacement])?;
    assert!(store.snapshot()?.cards[0].id > new.id);
    assert!(!store.apply(new.id, new.revision, &movie(), true)?);
    Ok(())
}

#[test]
fn rename_inside_a_root_keeps_the_manual_match_when_identity_is_known() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = video(home.path(), "First.mkv")?;
    let scan::Status::Present(file) = scan::probe(&path) else {
        panic!("missing fixture")
    };
    if file.identity.is_none() {
        return Ok(());
    }
    let mut store = Store::open(home.path())?;
    store.add_folder(home.path(), true)?;
    store.sync(&[])?;
    let initial = &store.snapshot()?.cards[0];
    assert!(store.apply(initial.id, initial.revision, &movie(), true)?);
    let new_path = home.path().join("Second.mkv");
    fs::rename(path, &new_path)?;
    store.sync(&[])?;
    let after = &store.snapshot()?.cards[0];
    assert_eq!(after.id, initial.id);
    assert_eq!(after.files[0].path, new_path);
    assert_eq!(after.movie, Some(movie()));
    Ok(())
}
