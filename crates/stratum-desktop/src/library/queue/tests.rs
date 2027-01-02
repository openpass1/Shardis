use std::{fs, path::Path, sync::atomic::AtomicBool};

use anyhow::Result;
use stratum_core::{Input, Queue};

use super::*;
use crate::library::store::Store;

async fn open(home: &Path) -> Result<Engine> {
    let mut queue = Queue::open(home.join("queue.db"))?;
    let mut settings = queue.settings().clone();
    settings.shardis_dht = false;
    settings.shardis_port_mapping = false;
    queue.apply(0, Input::Configure(settings))?;
    Engine::open(queue, &home.join("profile")).await
}

fn paused(engine: &Engine) -> Selection {
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.status(), Status::Stopped);
    assert!(entry.run_id().is_none() && !entry.complete());
    selection(engine, entry)
}

async fn imported(home: &Path, fast: bool) -> Result<Engine> {
    let mut engine = open(home).await?;
    let stop = AtomicBool::new(false);
    let original = home.join("source.bin");
    fs::write(&original, b"example")?;
    let preview = files::creator::Source::scan(&original, &stop)?
        .prepare(&[0], &Default::default())?
        .save(&home.join("source.torrent"), &stop, |_| {})?;
    // A foreign client may have renamed a single-file torrent locally.
    let path = home.join("Arrival.2016.mkv");
    fs::rename(original, &path)?;
    let verified = engine
        .original_context()?
        .check(preview, &path, &stop, |_| {})?;
    engine.import_original(verified, false, fast).await?;
    Ok(engine)
}

#[tokio::test]
async fn stopped_import_survives_restart_without_starting_or_scanning_siblings() -> Result<()> {
    for fast in [false, true] {
        let home = tempfile::tempdir()?;
        let root = home.path();
        let mut engine = imported(root, fast).await?;
        fs::write(root.join("Moon.2009.mkv"), b"unrelated")?;
        let items = [paused(&engine)];
        let totals = stats(&items);
        assert_eq!(
            (totals.torrents, totals.originals, totals.stopped_originals),
            (1, 1, 1)
        );
        assert_eq!(
            (totals.not_ready, totals.no_video, totals.missing_metadata),
            (0, 0, 0)
        );
        let (files, _) = expand(&items);
        assert_eq!(files.len(), 1);
        assert!(files[0].original && files[0].ready && files[0].proof.is_some());
        let mut store = Store::open(root)?;
        store.opened()?;
        store.sync(&files)?;
        let saved = store.snapshot()?;
        assert_eq!(saved.cards.len(), 1);
        assert_eq!(saved.cards[0].files[0].path, root.join("Arrival.2016.mkv"));
        assert!(saved.cards[0].files[0].available);
        engine.shutdown().await?;
        drop(engine);
        drop(store);

        let mut engine = open(root).await?;
        let mut store = Store::open(root)?;
        store.sync(&expand(&[paused(&engine)]).0)?;
        assert_eq!(store.snapshot()?, saved);
        assert!(!engine.checking(&engine.queue.entries()[0].torrent().key));
        engine.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn stopped_import_needs_full_history_and_its_own_unchanged_file_and_manifest() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path();
    let mut engine = imported(root, true).await?;
    let item = paused(&engine);
    let manifest = Path::new(&item.entry.torrent().source).with_extension("targets");
    let unavailable = root.join("unavailable");
    let (files, _) = expand(std::slice::from_ref(&item));
    let mut store = Store::open(root)?;
    store.opened()?;

    let mut partial = Queue::open(root.join("partial.db"))?;
    partial.apply(0, Input::ImportPaused(item.entry.torrent().clone(), 6))?;
    let partial = [selection(&engine, &partial.entries()[0])];
    assert_eq!(stats(&partial).not_ready, 1);
    store.sync(&expand(&partial).0)?;
    assert!(store.snapshot()?.cards.is_empty());

    fs::rename(&manifest, &unavailable)?;
    store.sync(&files)?;
    assert!(store.snapshot()?.cards.is_empty());
    fs::rename(unavailable, manifest)?;
    store.sync(&files)?;
    assert!(store.snapshot()?.cards[0].files[0].available);

    // Leave the original allocated so the replacement cannot reuse its ID.
    let path = &files[0].path;
    let modified = path.metadata()?.modified()?;
    fs::rename(path, root.join("saved.bin"))?;
    fs::write(path, b"changed")?;
    fs::File::options()
        .write(true)
        .open(path)?
        .set_modified(modified)?;
    store.sync(&files)?;
    assert!(
        store
            .snapshot()?
            .cards
            .iter()
            .all(|c| c.files.iter().all(|f| !f.available))
    );
    assert_eq!(fs::read(path)?, b"changed");
    assert!(paused(&engine) == item);
    engine.shutdown().await
}

#[tokio::test]
async fn only_a_rechecked_fast_import_can_use_a_new_mtime_on_the_same_file() -> Result<()> {
    for fast in [false, true] {
        let home = tempfile::tempdir()?;
        let mut engine = imported(home.path(), fast).await?;
        let item = paused(&engine);
        assert!(!item.rechecked_original);
        let files = expand(std::slice::from_ref(&item)).0;
        let path = &files[0].path;
        let changed = path.metadata()?.modified()? + std::time::Duration::from_secs(60);
        fs::File::options()
            .write(true)
            .open(path)?
            .set_modified(changed)?;
        let mut checks = files::OriginalChecks::default();
        assert!(!files[0].proof.as_ref().unwrap().matches(path, &mut checks));
        // Supply the live-check result at the catalog boundary. No
        // network session or seeding is required to exercise the rule.
        let rechecked =
            files::original_stamps(item.entry.torrent(), item.meta.as_ref().unwrap(), true)
                .unwrap();
        assert_eq!(rechecked[0].matches(path, &mut checks), fast);
        fs::rename(path, home.path().join("previous.bin"))?;
        fs::write(path, b"example")?;
        assert!(!rechecked[0].matches(path, &mut checks));
        engine.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn stopped_multifile_import_probes_only_the_video_paths_in_the_manifest() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path();
    let folder = root.join("Collection");
    let nested = folder.join("Disc");
    fs::create_dir_all(&nested)?;
    let first = folder.join("Arrival.2016.mkv");
    let second = nested.join("Solaris.1972.mp4");
    let audio = folder.join("Music.flac");
    for path in [&first, &second, &audio] {
        fs::write(path, b"example")?;
    }
    let stop = AtomicBool::new(false);
    let preview = files::creator::Source::scan(&folder, &stop)?
        .prepare(&[0, 1, 2], &Default::default())?
        .save(&root.join("collection.torrent"), &stop, |_| {})?;
    let mut engine = open(root).await?;
    let verified = engine
        .original_context()?
        .check(preview, &folder, &stop, |_| {})?;
    engine.import_original(verified, false, false).await?;
    let mut item = paused(&engine);
    let (queue, _) = expand(std::slice::from_ref(&item));
    assert_eq!(queue.len(), 2);
    fs::remove_file(audio)?;
    let mut store = Store::open(root)?;
    store.opened()?;
    store.sync(&queue)?;
    assert_eq!(store.snapshot()?.cards.len(), 2);
    fs::remove_file(first)?;
    store.sync(&queue)?;
    let remaining = store.snapshot()?;
    assert_eq!(remaining.cards.len(), 1);
    assert_eq!(remaining.cards[0].files[0].path, second);
    assert!(remaining.cards[0].files[0].available);

    // Unknown privacy must not be interpreted as a known public film.
    item.meta = None;
    let items = [item];
    assert_eq!(stats(&items).missing_metadata, 1);
    assert_eq!(stats(&items).no_video, 0);
    let (files, private_roots) = expand(&items);
    assert!(files.is_empty());
    assert_eq!(private_roots, [folder]);
    engine.shutdown().await
}
