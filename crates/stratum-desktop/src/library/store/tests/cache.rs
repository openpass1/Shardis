use super::*;
use AttemptReason::{Empty, ItemError, NoDescription, Saved, Unavailable, Uncertain};
use Provider::{Kinopoisk, Local, Mixed, Poiskkino, Tmdb, Wikimedia};

#[test]
fn v2_settings_and_movies_have_a_safe_legacy_representation() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    assert!(store.opened()?);
    store.sync(&[ready(&video(home.path(), "Fight.Club.1999.mkv")?)])?;
    for mode in [Mixed, Poiskkino] {
        store.configure(mode, true, false)?;
        let legacy: String = store
            .db
            .query_row("SELECT provider FROM settings", [], |r| r.get(0))?;
        assert_eq!(serde_json::from_str::<Provider>(&legacy)?, Local);
        drop(store);
        store = Store::open(home.path())?;
        assert_eq!(store.snapshot()?.provider, mode);
    }
    let film = Movie {
        provider: Poiskkino,
        overview_ru: "Сюжет".into(),
        ..movie()
    };
    let card = &store.snapshot()?.cards[0];
    assert!(store.enrich(card.id, card.revision, &film)?);
    let raw: String = store
        .db
        .query_row("SELECT details FROM movies", [], |r| r.get(0))?;
    let legacy: Movie = serde_json::from_str(&raw)?;
    assert_eq!(legacy.provider, Local);
    assert_eq!(legacy.overview_ru, "Сюжет");
    drop(store);
    let mut store = Store::open(home.path())?;
    assert_eq!(store.snapshot()?.cards[0].movie.as_ref(), Some(&film));
    // A previous client changing the source must revoke the extended choice.
    store.db.execute(
        "UPDATE settings SET provider=?1",
        [serde_json::to_string(&Tmdb)?],
    )?;
    assert_eq!(store.snapshot()?.provider, Tmdb);
    store.configure(Mixed, true, false)?;
    store.clear()?;
    assert_eq!(store.snapshot()?.provider, Local);
    Ok(())
}

#[test]
fn provider_pauses_do_not_follow_cards_or_expire_early() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    store.pause_search(Kinopoisk, 120)?;
    store.pause_search(Kinopoisk, 90)?;
    store.pause_search(Wikimedia, 60)?;
    store.pause_search(Wikimedia, 80)?;
    store.pause_search(Mixed, 150)?;
    store.configure(Poiskkino, true, false)?;
    store.reset_search_failures(Kinopoisk)?;
    store.clear()?;
    drop(store);
    let store = Store::open(home.path())?;
    assert_eq!(
        store.search_pauses(70)?,
        [(Kinopoisk, 120), (Wikimedia, 80)].into()
    );
    assert_eq!(store.search_pauses(80)?, [(Kinopoisk, 120)].into());
    assert!(store.search_pauses(120)?.is_empty());
    Ok(())
}

#[test]
fn upgrading_title_matching_only_invalidates_permanent_unresolved_misses() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    store.db.execute_batch(
        "INSERT INTO movies(id,manual) VALUES (1,0),(2,0),(3,0),(4,0),(5,0),(6,0),(7,1),(8,0);
         INSERT INTO files(name,path,card,title,size,modified,private,available)
             VALUES ('private.mkv','private.mkv',8,'Private',5,0,1,1);",
    )?;
    let mut linked = movie();
    store.db.execute(
        "UPDATE movies SET details=?1 WHERE id=2",
        [serde_json::to_string(&linked)?],
    )?;
    linked.overview_en = "Existing text".into();
    store.db.execute(
        "UPDATE movies SET details=?1 WHERE id=3",
        [serde_json::to_string(&linked)?],
    )?;
    for (id, reason, until) in [
        (1, Empty, None),
        (2, Uncertain, None),
        (3, Empty, None),
        (4, ItemError, Some(20)),
        (5, Unavailable, Some(20)),
        (6, Saved, None),
        (7, Empty, None),
        (8, Uncertain, None),
    ] {
        store.remember_attempt(id, Kinopoisk, false, until, reason)?;
    }
    store
        .db
        .execute_batch("ALTER TABLE automatic_attempts DROP COLUMN cache_until;")?;
    drop(store);
    let mut store = Store::open(home.path())?;
    assert_eq!(store.search_pauses(10)?, [(Kinopoisk, 20)].into());
    assert!(store.search_pauses(20)?.is_empty());
    assert_eq!(
        store.completed_attempts(Kinopoisk, 10)?,
        [
            ((3, false), Empty),
            ((4, false), ItemError),
            ((5, false), Unavailable),
            ((6, false), Saved),
            ((7, false), Empty),
            ((8, false), Uncertain),
        ]
        .into()
    );
    store.remember_attempt(1, Kinopoisk, false, Some(30), Empty)?;
    store.remember_attempt(2, Kinopoisk, false, Some(40), Uncertain)?;
    drop(store);
    let store = Store::open(home.path())?;
    let active = store.completed_attempts(Kinopoisk, 29)?;
    assert_eq!(active[&(1, false)], Empty);
    assert_eq!(active[&(2, false)], Uncertain);
    assert!(
        !store
            .completed_attempts(Kinopoisk, 30)?
            .contains_key(&(1, false))
    );
    assert!(
        !store
            .completed_attempts(Kinopoisk, 40)?
            .contains_key(&(2, false))
    );
    Ok(())
}

#[test]
fn new_query_rules_expire_unresolved_title_misses_once_and_preserve_backoff() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    store.db.execute_batch(
        "INSERT INTO movies(id,manual) VALUES (1,0),(2,0),(3,1),(4,0),(5,0),(6,0),(7,0),(8,0);
         INSERT INTO files(name,path,card,title,size,modified,private,available)
             VALUES ('private.mkv','private.mkv',4,'Private',5,0,1,1);
         DROP TABLE title_search_version;",
    )?;
    store.db.execute(
        "UPDATE movies SET details=?1 WHERE id=5",
        [serde_json::to_string(&movie())?],
    )?;
    for (id, reason) in [
        (1, Empty),
        (2, Uncertain),
        (3, Empty),
        (4, Uncertain),
        (5, Empty),
        (6, ItemError),
        (7, Unavailable),
        (8, Saved),
    ] {
        store.remember_attempt(id, Tmdb, false, Some(99), reason)?;
    }
    store.remember_attempt(1, Tmdb, true, Some(99), Empty)?;
    store.pause_search(Tmdb, 88)?;
    drop(store);
    let mut store = Store::open(home.path())?;
    assert_eq!(
        store.completed_attempts(Tmdb, 42)?,
        [
            ((1, true), Empty),
            ((3, false), Empty),
            ((4, false), Uncertain),
            ((5, false), Empty),
            ((6, false), ItemError),
            ((7, false), Unavailable),
            ((8, false), Saved),
        ]
        .into()
    );
    assert_eq!(store.search_pauses(42)?, [(Tmdb, 88)].into());
    store.remember_attempt(1, Tmdb, false, Some(100), Empty)?;
    drop(store);
    let store = Store::open(home.path())?;
    assert_eq!(
        store.completed_attempts(Tmdb, 99)?,
        [((1, false), Empty)].into()
    );
    Ok(())
}

#[test]
fn selective_card_matches_snapshot_and_skips_unrelated_details() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    store.opened()?;
    let first = ready(&video(home.path(), "Fight.Club.1999.1080p.mkv")?);
    let mut second = ready(&video(home.path(), "Fight.Club.1999.2160p.mp4")?);
    second.private = true;
    store.sync(&[first, second])?;
    let initial = &store.snapshot()?.cards[0];
    assert!(store.apply(initial.id, initial.revision, &movie(), true)?);
    let card = store.card(initial.id)?.unwrap();
    assert!(card.private && card.manual && card.files.len() == 2);
    assert_eq!(store.snapshot()?.cards[0], card);
    store
        .db
        .execute_batch("INSERT INTO movies(details) VALUES('not JSON');")?;
    assert_eq!(store.card(initial.id)?, Some(card));
    assert!(store.card(i64::MAX)?.is_none());
    Ok(())
}

#[test]
fn index_upgrades_multiple_pages_of_existing_movies() -> Result<()> {
    let home = tempfile::tempdir()?;
    let store = Store::open(home.path())?;
    store.db.execute(
        "WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id<257)
         INSERT INTO movies(id,details) SELECT id,json_set(?1,'$.id',CAST(id AS TEXT)) FROM seq",
        [serde_json::to_string(&movie())?],
    )?;
    drop(store);
    let store = Store::open(home.path())?;
    let count: i64 = store.db.query_row(
        "SELECT count(*) FROM movie_ids WHERE source='tmdb'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(count, 257);
    assert_eq!(store.card(257)?.unwrap().movie.unwrap().id, "257");
    Ok(())
}

#[test]
fn correcting_a_filename_forgets_title_misses_but_not_server_backoff() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = video(home.path(), "Arrivall.2016.mkv")?;
    let mut store = Store::open(home.path())?;
    store.add_folder(home.path(), false)?;
    store.sync(&[])?;
    let id = store.snapshot()?.cards[0].id;
    store.remember_attempt(id, Kinopoisk, false, Some(90), Empty)?;
    store.remember_attempt(id, Wikimedia, false, Some(90), Unavailable)?;
    store.remember_attempt(id, Tmdb, false, None, Saved)?;
    store.sync(&[])?;
    assert_eq!(
        store.completed_attempts(Kinopoisk, 30)?[&(id, false)],
        Empty
    );
    fs::rename(path, home.path().join("Arrival.2016.mkv"))?;
    store.sync(&[])?;
    assert!(store.completed_attempts(Kinopoisk, 30)?.is_empty());
    if store.snapshot()?.cards[0].id == id {
        assert_eq!(
            store.completed_attempts(Wikimedia, 30)?[&(id, false)],
            Unavailable
        );
        assert_eq!(store.completed_attempts(Tmdb, 30)?[&(id, false)], Saved);
    }
    Ok(())
}

#[test]
fn acquiring_an_id_only_invalidates_relevant_title_misses() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = Store::open(home.path())?;
    store.opened()?;
    store.sync(&[ready(&video(home.path(), "Fight.Club.1999.mkv")?)])?;
    let card = &store.snapshot()?.cards[0];
    for (source, reason) in [
        (Kinopoisk, Empty),
        (Wikimedia, NoDescription),
        (Tmdb, Uncertain),
        (Poiskkino, ItemError),
        (Provider::Fanart, Unavailable),
    ] {
        store.remember_attempt(card.id, source, false, Some(30), reason)?;
    }
    store.remember_attempt(card.id, Tmdb, true, Some(30), Empty)?;
    let film = Movie {
        provider: Wikimedia,
        id: "Q123".into(),
        imdb: "tt0137523".into(),
        ..movie()
    };
    assert!(store.enrich(card.id, card.revision, &film)?);
    assert_eq!(
        store.completed_attempts(Tmdb, 10)?,
        [((card.id, true), Empty)].into()
    );
    for source in [Kinopoisk, Wikimedia, Poiskkino, Provider::Fanart] {
        assert!(
            store
                .completed_attempts(source, 10)?
                .contains_key(&(card.id, false))
        );
    }
    Ok(())
}
