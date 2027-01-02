mod cache;
mod enrich;

use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};

use anyhow::Result;

use super::Store;
use crate::library::{AttemptReason, Movie, Provider, QueueFile, Snapshot, scan};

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
        proof: None,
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
fn only_the_first_library_visit_enables_import_in_a_new_catalog() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("Downloads");
    let first = ready(&video(&folder, "Fight.Club.1999.1080p.mkv")?);
    let mut second = ready(&video(&folder, "Fight.Club.1999.2160p.mp4")?);
    second.private = true;
    let mut partial = ready(&video(&folder, "Dune.1984.mkv")?);
    partial.ready = false;
    let mut original = ready(&video(&folder, "Arrival.2016.mkv")?);
    original.original = true;
    let queue = [first.clone(), first, second, partial, original];
    let mut store = Store::open(home.path())?;
    store.sync(&queue)?;
    let fresh = store.snapshot()?;
    assert!(!fresh.downloads && fresh.cards.is_empty());
    assert_eq!(fresh.provider, Provider::Wikimedia);
    drop(store);

    let mut store = Store::open(home.path())?;
    store.sync(&queue)?;
    assert_eq!(store.snapshot()?, fresh);
    assert!(store.opened()?);
    store.sync(&queue)?;
    let imported = store.snapshot()?;
    assert!(imported.downloads);
    assert_eq!(imported.cards.len(), 1);
    let card = &imported.cards[0];
    assert!(card.private && card.movie.is_none());
    assert_eq!(card.files.len(), 2);
    let writes = store.db.total_changes();
    assert!(!store.opened()?);
    assert_eq!(store.db.total_changes(), writes);
    drop(store);

    let mut store = Store::open(home.path())?;
    assert!(!store.opened()?);
    store.sync(&queue)?;
    assert_eq!(store.snapshot()?, imported);
    Ok(())
}

#[test]
fn explicit_import_and_source_preferences_survive_visits_and_restarts() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    store.source(Provider::Local)?;
    assert!(store.opened()?);
    assert_eq!(store.snapshot()?.provider, Provider::Local);
    store.downloads(false)?;
    drop(store);
    let mut store = Store::open(home.path())?;
    assert!(!store.opened()?);
    assert!(!store.snapshot()?.downloads);
    assert_eq!(store.snapshot()?.provider, Provider::Local);

    for enabled in [false, true] {
        let fresh = tempfile::tempdir()?;
        let mut store = Store::open(fresh.path())?;
        store.downloads(enabled)?;
        drop(store);
        let mut store = Store::open(fresh.path())?;
        assert!(!store.opened()?);
        assert_eq!(store.snapshot()?.downloads, enabled);
    }
    Ok(())
}

#[test]
fn clearing_before_first_visit_does_not_repopulate_the_catalog() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    store.clear()?;
    drop(store);
    let mut store = Store::open(home.path())?;
    assert!(!store.opened()?);
    store.sync(&[ready(&video(home.path(), "Arrival.2016.mkv")?)])?;
    let data = store.snapshot()?;
    assert!(!data.downloads && data.cards.is_empty());
    assert_eq!(data.provider, Provider::Local);
    Ok(())
}

#[test]
fn version_one_migration_keeps_the_provider_import_choice_and_pinned_movies() -> Result<()> {
    for (provider, downloads) in [
        (Provider::Local, false),
        (Provider::Tmdb, true),
        (Provider::Kinopoisk, false),
    ] {
        let home = tempfile::tempdir()?;
        let path = video(home.path(), "Fight.Club.1999.mkv")?;
        let mut store = Store::open(home.path())?;
        store.add_folder(home.path(), false)?;
        store.downloads(downloads)?;
        store.source(provider)?;
        store.sync(&[ready(&path)])?;
        let card = &store.snapshot()?.cards[0];
        assert!(store.apply(card.id, card.revision, &movie(), true)?);
        let before = store.snapshot()?;
        // A v1 movie had no wiki links or separate Kinopoisk cross-reference.
        let mut details = serde_json::to_value(movie())?;
        for field in ["kp_id", "wiki_ru", "wiki_en"] {
            details.as_object_mut().unwrap().remove(field);
        }
        store
            .db
            .execute("UPDATE movies SET details=?1", [details.to_string()])?;
        store.db.execute_batch(
            "DROP TABLE wiki_settings;
             DROP TABLE automatic_settings;
             DROP TABLE automatic_attempts;
             ALTER TABLE settings DROP COLUMN import_on_open;
             ALTER TABLE movies DROP COLUMN custom_poster;
             PRAGMA user_version=1;",
        )?;
        drop(store);
        for _ in 0..2 {
            let mut store = Store::open(home.path())?;
            let version: i64 = store
                .db
                .pragma_query_value(None, "user_version", |r| r.get(0))?;
            assert_eq!(version, 2);
            assert!(!store.opened()?);
            store.sync(&[ready(&path)])?;
            assert_eq!(store.snapshot()?, before);
        }
    }
    Ok(())
}

#[test]
fn automatic_settings_and_decisions_persist_without_mutating_a_v2_movie() -> Result<()> {
    let home = tempfile::tempdir()?;
    let file = ready(&video(home.path(), "Arrival.2016.mkv")?);
    let mut store = Store::open(home.path())?;
    store.opened()?;
    store.sync(std::slice::from_ref(&file))?;
    let before = store.snapshot()?;
    assert!(before.automatic);
    assert!(!before.wiki_posters);
    let id = before.cards[0].id;
    // The original v2 catalog predates both automatic search and the poster opt-in.
    store.db.execute_batch(
        "DROP TABLE wiki_settings;
         DROP TABLE automatic_settings;
         DROP TABLE automatic_attempts;",
    )?;
    drop(store);

    let mut store = Store::open(home.path())?;
    assert!(!store.snapshot()?.automatic);
    assert!(!store.opened()?);
    assert_eq!(store.snapshot()?, before);
    let version: i64 = store
        .db
        .pragma_query_value(None, "user_version", |r| r.get(0))?;
    assert_eq!(version, 2);
    let wiki = Provider::Wikimedia;
    let tmdb = Provider::Tmdb;
    store.remember_attempt(id, wiki, false, None, AttemptReason::Empty)?;
    store.remember_attempt(id, wiki, true, Some(12), AttemptReason::Unavailable)?;
    store.remember_attempt(id, tmdb, false, None, AttemptReason::Uncertain)?;
    let writes = store.db.total_changes();
    store.remember_attempt(id, wiki, false, None, AttemptReason::Empty)?;
    assert_eq!(store.db.total_changes(), writes);
    assert_eq!(store.snapshot()?, before);
    store.configure(tmdb, false, true)?;
    drop(store);

    let mut store = Store::open(home.path())?;
    assert!(!store.snapshot()?.automatic);
    assert!(store.snapshot()?.wiki_posters);
    assert_eq!(store.snapshot()?.provider, tmdb);
    assert_eq!(store.snapshot()?.cards, before.cards);
    assert_eq!(
        store.completed_attempts(wiki, 11)?,
        [
            ((id, false), AttemptReason::Empty),
            ((id, true), AttemptReason::Unavailable)
        ]
        .into()
    );
    assert_eq!(
        store.completed_attempts(wiki, 12)?,
        [((id, false), AttemptReason::Empty)].into()
    );
    assert_eq!(
        store.completed_attempts(tmdb, 12)?,
        [((id, false), AttemptReason::Uncertain)].into()
    );
    assert!(store.completed_attempts(Provider::Kinopoisk, 0)?.is_empty());
    store.remember_attempt(id, wiki, true, None, AttemptReason::Saved)?;
    assert_eq!(
        store.completed_attempts(wiki, i64::MAX)?[&(id, true)],
        AttemptReason::Saved
    );
    store.configure(wiki, true, false)?;
    assert_eq!(store.snapshot()?, before);
    fs::remove_file(file.path)?;
    store.sync(&[])?;
    store.remember_attempt(id, wiki, false, None, AttemptReason::Saved)?;
    assert!(store.completed_attempts(wiki, 0)?.is_empty());
    assert!(store.completed_attempts(tmdb, 0)?.is_empty());
    Ok(())
}

#[test]
fn upgrading_automatic_v2_retries_only_unlinked_public_wiki_misses_once() -> Result<()> {
    use AttemptReason::{Empty, ItemError, NoDescription, Saved, Unavailable, Uncertain};

    for automatic in [false, true] {
        let home = tempfile::tempdir()?;
        let mut store = Store::open(home.path())?;
        let wiki = Provider::Wikimedia;
        store.configure(wiki, automatic, false)?;
        // Card 4 has both public and private copies. Card 5 is pinned, and
        // card 6 already contains data. None of those should be retried.
        store.db.execute_batch(
            "INSERT INTO movies(id,manual) VALUES
                 (1,0),(2,0),(3,0),(4,0),(5,1),(6,0),(7,0),(8,0),(9,0),(10,0);
             INSERT INTO files(name,path,card,title,size,modified,private,available)
                 SELECT id||'.mkv',id||'.mkv',id,'Film',5,0,0,1 FROM movies;
             INSERT INTO files(name,path,card,title,size,modified,private,available)
                 VALUES('private.mp4','private.mp4',4,'Film',5,0,1,1);",
        )?;
        store.db.execute(
            "UPDATE movies SET details=?1 WHERE id=6",
            [serde_json::to_string(&movie())?],
        )?;
        for (id, reason, deadline) in [
            (1, Empty, None),
            (2, Uncertain, None),
            (3, Unavailable, Some(20)),
            (4, Empty, None),
            (5, Uncertain, None),
            (6, Empty, None),
            (7, Saved, None),
            (8, NoDescription, None),
            (9, ItemError, Some(20)),
            (10, Uncertain, Some(20)),
        ] {
            store.remember_attempt(id, wiki, false, deadline, reason)?;
        }
        store.remember_attempt(1, wiki, true, Some(20), Unavailable)?;
        store.remember_attempt(2, Provider::Tmdb, false, None, Empty)?;
        let before = store.snapshot()?;
        store.db.execute_batch("DROP TABLE wiki_settings;")?;
        drop(store);

        let mut store = Store::open(home.path())?;
        assert_eq!(store.snapshot()?, before);
        assert_eq!(store.automatic_settings()?, (automatic, false));
        assert_eq!(
            store.completed_attempts(wiki, 10)?,
            [
                ((1, true), Unavailable),
                ((3, false), Unavailable),
                ((4, false), Empty),
                ((5, false), Uncertain),
                ((6, false), Empty),
                ((7, false), Saved),
                ((8, false), NoDescription),
                ((9, false), ItemError),
                ((10, false), Uncertain),
            ]
            .into()
        );
        assert_eq!(store.completed_attempts(wiki, 20)?.len(), 5);
        assert_eq!(
            store.completed_attempts(Provider::Tmdb, 10)?[&(2, false)],
            Empty
        );
        store.remember_attempt(1, wiki, false, None, Empty)?;
        drop(store);
        let store = Store::open(home.path())?;
        assert_eq!(store.completed_attempts(wiki, 10)?[&(1, false)], Empty);
    }
    Ok(())
}

#[test]
fn temporary_card_errors_are_readable_by_the_previous_v2_client() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    let wiki = Provider::Wikimedia;
    store
        .db
        .execute_batch("INSERT INTO movies(id) VALUES(1),(2),(3);")?;
    store.remember_attempt(1, wiki, false, Some(20), AttemptReason::ItemError)?;
    store.remember_attempt(2, wiki, false, Some(20), AttemptReason::Unavailable)?;
    store.remember_attempt(3, wiki, false, None, AttemptReason::Empty)?;
    let legacy: (String, i64) = store.db.query_row(
        "SELECT reason,wait_until FROM automatic_attempts WHERE card=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(legacy, (serde_json::to_string(&AttemptReason::Empty)?, 20));
    drop(store);
    let store = Store::open(home.path())?;
    assert_eq!(
        store.completed_attempts(wiki, 19)?,
        [
            ((1, false), AttemptReason::ItemError),
            ((2, false), AttemptReason::Unavailable),
            ((3, false), AttemptReason::Empty),
        ]
        .into()
    );
    assert_eq!(
        store.completed_attempts(wiki, 20)?,
        [((3, false), AttemptReason::Empty)].into()
    );
    Ok(())
}

#[test]
fn configuring_source_and_automatic_lookup_is_atomic() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    let before = store.snapshot()?;
    store.db.execute_batch(
        "CREATE TEMP TRIGGER fail_config BEFORE UPDATE ON wiki_settings
         BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
    )?;
    assert!(store.configure(Provider::Tmdb, false, true).is_err());
    assert_eq!(store.snapshot()?, before);
    Ok(())
}

#[test]
fn merged_cards_keep_existing_attempts_and_clear_forgets_all_decisions() -> Result<()> {
    for manual in [true, false] {
        let home = tempfile::tempdir()?;
        video(home.path(), "Fight.Club.1999.mkv")?;
        video(home.path(), "Бойцовский.клуб.1999.avi")?;
        let mut store = Store::open(home.path())?;
        let source = Provider::Tmdb;
        store.source(source)?;
        store.add_folder(home.path(), false)?;
        store.sync(&[])?;
        let cards = store.snapshot()?.cards;
        let keep = cards[usize::from(manual)].id;
        let other = cards[usize::from(!manual)].id;
        store.remember_attempt(keep, source, false, None, AttemptReason::Saved)?;
        store.remember_attempt(other, source, false, None, AttemptReason::NoDescription)?;
        store.remember_attempt(other, source, true, Some(10), AttemptReason::Unavailable)?;
        for card in cards {
            assert!(store.apply(card.id, card.revision, &movie(), manual)?);
        }
        assert_eq!(
            store.completed_attempts(source, 5)?,
            [
                ((keep, false), AttemptReason::Saved),
                ((keep, true), AttemptReason::Unavailable)
            ]
            .into()
        );
        assert_eq!(store.completed_attempts(source, 10)?.len(), 1);
        store.configure(source, false, false)?;
        store.clear()?;
        drop(store);
        let store = Store::open(home.path())?;
        assert!(!store.snapshot()?.automatic);
        assert!(store.completed_attempts(source, 0)?.is_empty());
    }
    Ok(())
}

#[test]
fn custom_poster_requires_an_existing_copy_current_revision_and_valid_cache_key() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = video(home.path(), "Fight.Club.1999.mkv")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(home.path(), false)?;
    store.sync(&[])?;
    let initial = &store.snapshot()?.cards[0];
    let key = format!("user:{}", "a1".repeat(32));
    for rejected in [
        path.to_string_lossy().into_owned(),
        key.to_uppercase(),
        format!("user:{}", "C".repeat(64)),
        format!("user:{}", "x".repeat(64)),
        format!("user:{}", "a".repeat(63)),
        format!("{key}0"),
        format!("user:../{}", "1".repeat(61)),
        "https://image.tmdb.org.example/t/p/w342/abc.jpg".into(),
        "https://image.tmdb.org/t/p/w342/abc.jpg?key=private".into(),
    ] {
        assert!(!store.set_poster(initial.id, initial.revision, &rejected)?);
    }
    assert!(!store.set_poster(initial.id, initial.revision + 1, &key)?);
    assert!(store.set_poster(initial.id, initial.revision, &key)?);
    assert!(!store.apply(initial.id, initial.revision, &movie(), true)?);
    let customized = &store.snapshot()?.cards[0];
    assert_eq!(customized.revision, initial.revision + 1);
    assert_eq!(customized.custom_poster.as_ref(), Some(&key));
    assert!(store.apply(customized.id, customized.revision, &movie(), true)?);
    drop(store);

    let mut store = Store::open(home.path())?;
    store.sync(&[])?;
    let persisted = &store.snapshot()?.cards[0];
    assert_eq!(persisted.custom_poster.as_ref(), Some(&key));
    assert_eq!(persisted.movie, Some(movie()));
    fs::remove_file(path)?;
    assert!(!store.set_poster(persisted.id, persisted.revision, &key)?);
    // A corrupted or externally edited database must never supply a path.
    store
        .db
        .execute("UPDATE movies SET custom_poster='../x'", [])?;
    assert!(store.snapshot()?.cards[0].custom_poster.is_none());
    store.clear()?;
    assert!(store.snapshot()?.cards.is_empty());
    Ok(())
}

#[test]
fn poster_from_another_provider_does_not_replace_the_movie_or_its_source() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = video(home.path(), "Fight.Club.1999.mkv")?;
    let mut store = Store::open(home.path())?;
    assert!(store.opened()?);
    store.sync(&[ready(&path)])?;
    let initial = &store.snapshot()?.cards[0];
    let wiki = Movie {
        provider: Provider::Wikimedia,
        id: "Q190050".into(),
        overview_en: "Saved description".into(),
        ..movie()
    };
    assert!(store.apply(initial.id, initial.revision, &wiki, false)?);
    let card = &store.snapshot()?.cards[0];
    let source = "https://image.tmdb.org/t/p/w342/abc123.jpg";
    assert!(store.set_poster(card.id, card.revision, source)?);
    drop(store);

    let store = Store::open(home.path())?;
    let data = store.snapshot()?;
    let card = &data.cards[0];
    assert_eq!(data.provider, Provider::Wikimedia);
    assert_eq!(card.movie.as_ref(), Some(&wiki));
    assert_eq!(card.custom_poster.as_deref(), Some(source));
    assert!(!card.manual);
    Ok(())
}

#[test]
fn refreshing_details_keeps_a_missing_poster_only_for_the_same_film() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = video(home.path(), "Fight.Club.1999.mkv")?;
    let mut store = Store::open(home.path())?;
    store.opened()?;
    store.sync(&[ready(&path)])?;
    let initial = &store.snapshot()?.cards[0];
    let mut film = movie();
    let url = "https://image.tmdb.org/t/p/w342/abc123.jpg";
    film.poster_url = url.into();
    assert!(store.apply(initial.id, initial.revision, &film, true)?);
    film.poster_url.clear();
    film.overview_ru = "Обновление".into();
    let saved = &store.snapshot()?.cards[0];
    assert!(store.apply(saved.id, saved.revision, &film, true)?);
    let refreshed = &store.snapshot()?.cards[0];
    let details = refreshed.movie.as_ref().unwrap();
    assert_eq!(details.poster_url, url);
    assert_eq!(details.overview_ru, "Обновление");
    film.id = "551".into();
    assert!(store.apply(refreshed.id, refreshed.revision, &film, true)?);
    assert_eq!(store.snapshot()?.cards[0].movie.as_ref(), Some(&film));
    Ok(())
}

#[test]
fn merging_cards_preserves_the_surviving_poster_or_inherits_the_other_one() -> Result<()> {
    let first = format!("user:{}", "a".repeat(64));
    let second = format!("user:{}", "b".repeat(64));
    for (manual, both) in [(true, false), (true, true), (false, false), (false, true)] {
        let home = tempfile::tempdir()?;
        video(home.path(), "Fight.Club.1999.mkv")?;
        video(home.path(), "Бойцовский.клуб.1999.avi")?;
        let mut store = Store::open(home.path())?;
        store.add_folder(home.path(), false)?;
        store.sync(&[])?;
        store.source(Provider::Tmdb)?;
        let data = store.snapshot()?;
        assert_eq!(data.cards.len(), 2);
        // Applying the same TMDB ID twice keeps the second card for explicit
        // selections and the original destination for automatic matches.
        let keep = &data.cards[usize::from(manual)];
        let other = &data.cards[usize::from(!manual)];
        if both {
            assert!(store.set_poster(keep.id, keep.revision, &first)?);
        } else if manual {
            // An unrecognized old key is not a usable poster.
            store.db.execute(
                "UPDATE movies SET custom_poster='bad' WHERE id=?1",
                [keep.id],
            )?;
        }
        assert!(store.set_poster(other.id, other.revision, &second)?);
        for card in store.snapshot()?.cards {
            assert!(store.apply(card.id, card.revision, &movie(), manual)?);
        }
        let merged = store.snapshot()?;
        assert_eq!(merged.cards.len(), 1);
        assert_eq!(merged.cards[0].id, keep.id);
        assert_eq!(merged.cards[0].files.len(), 2);
        let expected = if both { &first } else { &second };
        assert_eq!(merged.cards[0].custom_poster.as_ref(), Some(expected));
    }
    Ok(())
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
    assert_eq!(
        store.snapshot()?,
        Snapshot {
            provider: Provider::Wikimedia,
            automatic: true,
            ..Snapshot::default()
        }
    );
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
fn unverified_originals_and_incomplete_torrents_block_a_folder_hit() -> Result<()> {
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
    store.sync(std::slice::from_ref(&task))?;
    assert!(store.snapshot()?.cards.is_empty());
    assert_eq!(store.file_stats.originals_unverified, 1);
    store.downloads(false)?;
    task.original = false;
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
    assert_eq!(
        store.snapshot()?,
        Snapshot {
            provider: Provider::Local,
            automatic: true,
            ..Snapshot::default()
        }
    );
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
