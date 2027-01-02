use super::*;
use crate::library::{Rating, RatingSource};
use Provider::{Fanart, Kinopoisk, Mixed, Poiskkino, Tmdb, Wikimedia};

fn catalog(home: &Path) -> Result<Store> {
    let mut store = Store::open(home)?;
    store.opened()?;
    store.configure(Mixed, true, false)?;
    store.sync(&[ready(&video(home, "Fight.Club.1999.mkv")?)])?;
    Ok(store)
}

fn wiki() -> Movie {
    Movie {
        provider: Wikimedia,
        id: "Q123".into(),
        kp_id: "361".into(),
        overview_en: "Original text".into(),
        wiki_en: "Fight Club".into(),
        ..movie()
    }
}

fn kp() -> Movie {
    Movie {
        provider: Kinopoisk,
        id: "361".into(),
        imdb: "tt0137523".into(),
        overview_ru: "Сюжет".into(),
        overview_en: "Another text".into(),
        ..movie()
    }
}

#[test]
fn complementary_sources_preserve_full_text_ratings_and_custom_art_after_restart() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let first = &store.snapshot()?.cards[0];
    let key = format!("user:{}", "ab".repeat(32));
    assert!(store.set_poster(first.id, first.revision, &key)?);
    let mut wiki = wiki();
    wiki.genres = vec!["Драма".into()];
    wiki.short_ru = true;
    wiki.overview_ru = "Аннотация".into();
    let card = &store.snapshot()?.cards[0];
    assert!(store.enrich(card.id, card.revision, &wiki)?);
    let mut kp = kp();
    kp.genres = vec!["драма".into(), "Триллер".into()];
    let rating = Rating::new(RatingSource::Kinopoisk, 8.6, Some(40)).unwrap();
    kp.ratings.push(rating.clone());
    assert!(!store.enrich(card.id, card.revision, &kp)?);
    let card = &store.snapshot()?.cards[0];
    assert!(store.enrich(card.id, card.revision, &kp)?);
    let extra = Movie {
        provider: Poiskkino,
        id: "123".into(),
        imdb: kp.imdb.clone(),
        tmdb_id: "550".into(),
        ratings: vec![
            Rating::new(RatingSource::Kinopoisk, 6.0, Some(2)).unwrap(),
            Rating::new(RatingSource::Imdb, 8.8, Some(100)).unwrap(),
        ],
        ..Movie::default()
    };
    let card = &store.snapshot()?.cards[0];
    assert!(store.enrich(card.id, card.revision, &extra)?);
    let card = &store.snapshot()?.cards[0];
    assert!(!store.enrich(card.id, card.revision, &extra)?);
    drop(store);

    let store = Store::open(home.path())?;
    let saved = &store.snapshot()?.cards[0];
    assert_eq!(saved, card);
    assert_eq!(saved.custom_poster.as_ref(), Some(&key));
    let movie = saved.movie.as_ref().unwrap();
    assert_eq!(movie.provider, Wikimedia);
    assert_eq!(movie.wiki_id(), "Q123");
    assert_eq!(movie.kinopoisk_id(), "361");
    assert_eq!(movie.tmdb_id(), "550");
    assert_eq!(movie.poiskkino_id(), "123");
    assert_eq!(movie.imdb, "tt0137523");
    assert_eq!(movie.overview_en, "Original text");
    assert_eq!(movie.wiki_en, "Fight Club");
    assert_eq!(movie.overview_ru, "Сюжет");
    assert!(!movie.short_ru);
    assert_eq!(movie.source_ru, Some(Kinopoisk));
    assert_eq!(movie.genres, ["Драма", "Триллер"]);
    assert_eq!(movie.ratings, [rating, extra.ratings[1].clone()]);
    Ok(())
}

#[test]
fn rejects_conflicting_links_parts_stale_files_and_unselected_providers() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let mut wiki = wiki();
    wiki.title_en = "Example Part II".into();
    wiki.imdb = kp().imdb;
    let card = &store.snapshot()?.cards[0];
    assert!(store.enrich(card.id, card.revision, &wiki)?);
    let before = store.snapshot()?;
    let card = &before.cards[0];
    for bad in [
        Movie {
            kp_id: "777".into(),
            ..kp()
        },
        Movie {
            id: "999".into(),
            ..kp()
        },
        Movie {
            imdb: "tt0000001".into(),
            ..kp()
        },
        Movie {
            year: Some(2005),
            ..kp()
        },
        Movie {
            title_ru: "Пример. Часть 1".into(),
            ..kp()
        },
    ] {
        assert!(!store.enrich(card.id, card.revision, &bad)?);
    }
    assert_eq!(store.snapshot()?, before);
    store.configure(Tmdb, true, false)?;
    assert!(!store.enrich(card.id, card.revision, &kp())?);
    store.configure(Kinopoisk, true, false)?;
    fs::remove_file(&card.files[0].path)?;
    assert!(!store.enrich(card.id, card.revision, &kp())?);
    Ok(())
}

#[test]
fn private_and_pinned_movies_are_not_changed_in_the_background() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let card = &store.snapshot()?.cards[0];
    assert!(store.apply(card.id, card.revision, &wiki(), true)?);
    let pinned = &store.snapshot()?.cards[0];
    assert!(!store.enrich(pinned.id, pinned.revision, &kp())?);
    let mut private = ready(&video(home.path(), "Private.1999.mkv")?);
    private.private = true;
    store.sync(&[private])?;
    let data = store.snapshot()?;
    let private = data.cards.iter().find(|c| c.private).unwrap();
    assert!(!store.enrich(private.id, private.revision, &kp())?);
    assert_eq!(store.snapshot()?, data);
    Ok(())
}

#[test]
fn fanart_can_only_supply_art_for_an_already_verified_movie() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let card = &store.snapshot()?.cards[0];
    let mut image = Movie {
        provider: Fanart,
        tmdb_id: "550".into(),
        poster_provider: Some(Fanart),
        poster_url: "https://assets.fanart.tv/fanart/movies/550/movieposter/fight-club.jpg".into(),
        overview_en: "Ignored".into(),
        ..Movie::default()
    };
    assert!(!store.enrich(card.id, card.revision, &image)?);
    assert!(store.enrich(card.id, card.revision, &movie())?);
    let card = &store.snapshot()?.cards[0];
    assert!(store.enrich(card.id, card.revision, &image)?);
    let card = &store.snapshot()?.cards[0];
    assert_eq!(card.poster_provider(), Some(Fanart));
    let saved = card.movie.as_ref().unwrap();
    assert_eq!(saved.provider, Tmdb);
    assert!(saved.overview_en.is_empty());
    assert_eq!(saved.poster_url, image.poster_url);
    image.tmdb_id = "551".into();
    assert!(!store.enrich(card.id, card.revision, &image)?);
    Ok(())
}

#[test]
fn fanart_replacement_checks_original_dynamic_kp_url_and_keeps_its_cache_key() -> Result<()> {
    use crate::library::provider;
    for mut known in [wiki(), kp()] {
        let home = tempfile::tempdir()?;
        let mut store = catalog(home.path())?;
        known.imdb = "tt0137523".into();
        let first = &store.snapshot()?.cards[0];
        assert!(store.enrich(first.id, first.revision, &known)?);
        let card = &store.snapshot()?.cards[0];
        let mut rendered = known.clone();
        provider::restore_poster(&mut rendered);
        let failed_url = provider::linked_kp_url(&known).unwrap_or(rendered.poster_url);
        let image = Movie {
            provider: Fanart,
            imdb: known.imdb.clone(),
            poster_provider: Some(Fanart),
            poster_url: "https://assets.fanart.tv/fanart/movies/550/movieposter/fight-club.jpg"
                .into(),
            ..Movie::default()
        };
        assert!(!store.replace_failed_cover(card.id, card.revision, &image, "another")?);
        assert!(store.replace_failed_cover(card.id, card.revision, &image, &failed_url)?);
        let after = &store.snapshot()?.cards[0];
        known.poster_url = image.poster_url.clone();
        known.poster_provider = Some(Fanart);
        known.cached_poster = failed_url.clone();
        assert_eq!(after.movie.as_ref(), Some(&known));
        assert!(!store.replace_failed_cover(card.id, after.revision, &image, &failed_url)?);
    }
    Ok(())
}

#[test]
fn joining_files_requires_a_shared_id_in_the_same_namespace() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let first = &store.snapshot()?.cards[0];
    let tmdb = Movie {
        imdb: "tt0137523".into(),
        overview_en: "Original".into(),
        ..movie()
    };
    assert!(store.enrich(first.id, first.revision, &tmdb)?);
    store.sync(&[ready(&video(home.path(), "Бойцовский.клуб.1999.mp4")?)])?;
    let second = store
        .snapshot()?
        .cards
        .into_iter()
        .find(|c| c.id != first.id)
        .unwrap();
    let mut other = Movie {
        id: tmdb.id.clone(),
        imdb: String::new(),
        ..kp()
    };
    assert!(store.enrich(second.id, second.revision, &other)?);
    assert_eq!(store.snapshot()?.cards.len(), 2);
    // Simulate an existing catalog and exercise its initial ID indexing.
    store.db.execute_batch("DELETE FROM movie_ids;")?;
    drop(store);
    let mut store = Store::open(home.path())?;
    let card = store
        .snapshot()?
        .cards
        .into_iter()
        .find(|c| c.id == second.id)
        .unwrap();
    other.imdb = tmdb.imdb;
    assert!(store.enrich(card.id, card.revision, &other)?);
    assert_eq!(store.merged_id(card.id, &other)?, first.id);
    let data = store.snapshot()?;
    assert_eq!(data.cards.len(), 1);
    let merged = &data.cards[0];
    assert_eq!(merged.files.len(), 2);
    let film = merged.movie.as_ref().unwrap();
    assert_eq!(film.overview_en, "Original");
    assert_eq!(film.overview_ru, "Сюжет");
    assert_eq!(film.kinopoisk_id(), "550");
    assert_eq!(film.tmdb_id(), "550");
    Ok(())
}

#[test]
fn newly_guessed_id_cannot_bridge_two_previously_unrelated_movies() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let first = &store.snapshot()?.cards[0];
    let mut unknown = wiki();
    unknown.kp_id.clear();
    assert!(store.enrich(first.id, first.revision, &unknown)?);
    store.sync(&[ready(&video(home.path(), "Бойцовский.клуб.1999.mp4")?)])?;
    let other = store
        .snapshot()?
        .cards
        .into_iter()
        .find(|card| card.id != first.id)
        .unwrap();
    assert!(store.enrich(other.id, other.revision, &kp())?);
    let before = store.snapshot()?;
    let current = before
        .cards
        .iter()
        .find(|card| card.id == first.id)
        .unwrap();
    assert!(!store.enrich(current.id, current.revision, &kp())?);
    assert_eq!(store.snapshot()?, before);
    Ok(())
}

#[test]
fn explicit_ratings_update_accepts_only_verified_ids_and_keeps_all_other_fields() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let mut original = wiki();
    let score = |source, value, votes| Rating::new(source, value, Some(votes)).unwrap();
    let nfo = score(RatingSource::Nfo, 8.0, 3);
    let tmdb = score(RatingSource::Tmdb, 7.2, 5);
    original.ratings = vec![
        nfo.clone(),
        tmdb.clone(),
        score(RatingSource::Kinopoisk, 6.1, 10),
    ];
    let first = &store.snapshot()?.cards[0];
    assert!(store.enrich(first.id, first.revision, &original)?);
    let updated = score(RatingSource::Kinopoisk, 7.0, 20);
    let imdb = score(RatingSource::Imdb, 7.9, 30);
    let mut response = kp();
    response.ratings = vec![
        updated.clone(),
        imdb.clone(),
        score(RatingSource::Nfo, 5.0, 7),
    ];
    let card = &store.snapshot()?.cards[0];
    store.configure(Mixed, false, false)?;
    assert!(!store.refresh_ratings(card.id, card.revision, &response)?);
    store.configure(Mixed, true, false)?;
    let mut wrong = response.clone();
    wrong.id = "999".into();
    assert!(!store.refresh_ratings(card.id, card.revision, &wrong)?);
    assert!(!store.refresh_ratings(card.id, card.revision - 1, &response)?);
    assert!(store.refresh_ratings(card.id, card.revision, &response)?);
    let refreshed = &store.snapshot()?.cards[0];
    original.ratings = vec![nfo, tmdb, updated, imdb];
    assert_eq!(refreshed.movie.as_ref(), Some(&original));
    assert!(!store.refresh_ratings(card.id, refreshed.revision, &response)?);
    assert!(store.apply(refreshed.id, refreshed.revision, &original, true)?);
    let pinned = &store.snapshot()?.cards[0];
    response.ratings = vec![score(RatingSource::Imdb, 9.0, 50)];
    assert!(!store.refresh_ratings(pinned.id, pinned.revision, &response)?);
    Ok(())
}
