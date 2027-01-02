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
fn manual_candidates_keep_distinct_ids_and_only_offer_verified_poster_links() {
    let (a, b) = posters();
    assert!(Store::same_movie(&a, &b));
    let both = Store::compose(&a, &b).unwrap();
    assert_eq!(both.provider, Tmdb);
    assert_eq!(both.kinopoisk_id(), "361");
    assert_eq!(both.overview_en, "Original");
    assert_eq!(both.overview_ru, "Сюжет");
    assert_eq!(both.source_ru, Some(Kinopoisk));
    assert_eq!(both.poster_url, a.poster_url);
    assert_eq!(
        both.poster_alternatives,
        [
            (Kinopoisk, b.poster_url.clone()),
            (Kinopoisk, KP_PREVIEW.into()),
        ]
    );
    assert_eq!(Store::compose(&both, &b), Some(both));
    assert!(Store::same_movie(
        &a,
        &Movie {
            year: None,
            ..b.clone()
        }
    ));
    for candidate in [
        Movie {
            imdb: String::new(),
            ..b.clone()
        },
        Movie {
            imdb: "tt9999999".into(),
            ..b.clone()
        },
        Movie {
            year: Some(2000),
            ..b.clone()
        },
        Movie {
            tmdb_id: "551".into(),
            ..b.clone()
        },
    ] {
        assert!(Store::compose(&a, &candidate).is_none());
    }
}

const KP_PREVIEW: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/361.jpg";

fn posters() -> (Movie, Movie) {
    let a = Movie {
        poster_url: "https://image.tmdb.org/t/p/w342/Fight.jpg".into(),
        overview_en: "Original".into(),
        imdb: "tt0137523".into(),
        ..movie()
    };
    let mut b = kp();
    b.overview_en.clear();
    b.poster_url = "https://kinopoiskapiunofficial.tech/images/posters/kp/361.jpg".into();
    b.poster_alternatives = vec![
        (Kinopoisk, b.poster_url.clone()),
        (Kinopoisk, KP_PREVIEW.into()),
        (Kinopoisk, KP_PREVIEW.into()),
        (Kinopoisk, KP_PREVIEW.replace("361", "999")),
        (Tmdb, KP_PREVIEW.into()),
        (Kinopoisk, "https://unknown.example/361.jpg".into()),
    ];
    (a, b)
}

#[test]
fn late_poster_can_follow_an_enrichment_but_not_another_cover_or_movie() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let (a, b) = posters();
    let initial = &store.snapshot()?.cards[0];
    assert!(store.enrich(initial.id, initial.revision, &a)?);
    let original = store.card(initial.id)?.unwrap();
    assert!(store.enrich(initial.id, original.revision, &b)?);
    drop(store);
    let mut store = Store::open(home.path())?;
    let current = store.card(initial.id)?.unwrap();
    assert!(current.revision > original.revision);
    let mut chosen = current.movie.clone().unwrap();
    assert_eq!(chosen.poster_url, a.poster_url);
    assert_eq!(chosen.poster_alternatives.len(), 2);
    chosen.poster_provider = Some(Kinopoisk);
    chosen.poster_url = b.poster_url.clone();
    let mut changed = chosen.clone();
    changed.imdb = "tt0000001".into();
    assert!(!store.replace_failed_cover(initial.id, original.revision, &changed, &a.poster_url)?);
    assert!(!store.replace_failed_cover(
        initial.id,
        current.revision + 1,
        &chosen,
        &a.poster_url
    )?);
    assert!(store.replace_failed_cover(initial.id, original.revision, &chosen, &a.poster_url)?);
    let saved = store.card(initial.id)?.unwrap().movie.unwrap();
    assert_eq!(saved.poster_url, b.poster_url);
    assert_eq!(saved.cached_poster, a.poster_url);
    assert_eq!(
        saved.poster_alternatives,
        [(Kinopoisk, KP_PREVIEW.to_owned())]
    );
    assert_eq!(saved.overview_ru, "Сюжет");
    assert_eq!(saved.overview_en, "Original");
    let mut next = chosen;
    next.poster_url = KP_PREVIEW.into();
    assert!(!store.replace_failed_cover(initial.id, original.revision, &next, &a.poster_url)?);
    Ok(())
}

#[test]
fn same_film_manual_selection_preserves_the_original_cover_and_prior_language() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let (a, b) = posters();
    let first = &store.snapshot()?.cards[0];
    assert!(store.enrich(first.id, first.revision, &a)?);
    let before = store.card(first.id)?.unwrap();
    assert!(store.apply(first.id, before.revision, &b, true)?);
    let card = store.card(first.id)?.unwrap();
    assert!(card.manual);
    let saved = card.movie.unwrap();
    assert_eq!(saved.provider, Kinopoisk);
    assert_eq!(saved.poster_url, a.poster_url);
    assert_eq!(saved.poster_provider, Some(Tmdb));
    assert_eq!(saved.overview_en, "Original");
    assert_eq!(saved.source_en, Some(Tmdb));
    assert!(
        saved
            .poster_alternatives
            .contains(&(Kinopoisk, b.poster_url.clone()))
    );
    assert!(!store.replace_failed_cover(first.id, card.revision, &b, &a.poster_url)?);
    Ok(())
}

#[test]
fn initial_decoded_fanart_fills_only_an_empty_unchanged_url() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let first = &store.snapshot()?.cards[0];
    let mut known = movie();
    known.cached_poster = KP_PREVIEW.into();
    assert!(store.enrich(first.id, first.revision, &known)?);
    let card = store.card(first.id)?.unwrap();
    let image = Movie {
        provider: Fanart,
        tmdb_id: "550".into(),
        poster_url: "https://assets.fanart.tv/fanart/movies/550/movieposter/fight-club.jpg".into(),
        ..Movie::default()
    };
    assert!(store.replace_failed_cover(card.id, card.revision, &image, "")?);
    let saved = store.card(card.id)?.unwrap().movie.unwrap();
    assert_eq!(saved.poster_url, image.poster_url);
    assert_eq!(saved.cached_poster, KP_PREVIEW);
    assert!(!store.replace_failed_cover(card.id, card.revision, &image, "")?);
    Ok(())
}

#[test]
fn manual_selection_uses_a_decoded_alternative_in_either_provider_order() -> Result<()> {
    let (tmdb, kp) = posters();
    for (old, chosen) in [(&tmdb, &kp), (&kp, &tmdb)] {
        let home = tempfile::tempdir()?;
        let mut store = catalog(home.path())?;
        let first = &store.snapshot()?.cards[0];
        assert!(store.enrich(first.id, first.revision, old)?);
        let previous = store.card(first.id)?.unwrap();
        assert!(store.apply_selected(
            first.id,
            previous.revision,
            chosen,
            Some(&chosen.poster_url)
        )?);
        drop(store);
        let store = Store::open(home.path())?;
        let selected = store.card(first.id)?.unwrap();
        assert!(selected.manual);
        assert_eq!(selected.poster_provider(), Some(chosen.provider));
        let saved = selected.movie.unwrap();
        assert_eq!(saved.poster_url, chosen.poster_url);
        assert!(
            saved
                .poster_alternatives
                .contains(&(old.provider, old.poster_url.clone()))
        );
        assert_eq!(saved.overview_en, "Original");
        assert_eq!(saved.overview_ru, "Сюжет");
    }
    Ok(())
}

#[test]
fn selection_preserves_a_decoded_legacy_preview_without_granting_new_network_access() -> Result<()>
{
    for mut old in [wiki(), kp()] {
        let home = tempfile::tempdir()?;
        let mut store = catalog(home.path())?;
        let first = &store.snapshot()?.cards[0];
        let (chosen, _) = posters();
        old.imdb.clone_from(&chosen.imdb);
        assert!(store.enrich(first.id, first.revision, &old)?);
        let previous = store.card(first.id)?.unwrap();
        assert!(store.apply_selected(first.id, previous.revision, &chosen, Some(KP_PREVIEW))?);
        let saved = store.card(first.id)?.unwrap().movie.unwrap();
        if old.provider == Wikimedia {
            assert!(saved.poster_url.is_empty());
            assert_eq!(saved.cached_poster, KP_PREVIEW);
        } else {
            assert_eq!(saved.poster_url, KP_PREVIEW);
            assert_eq!(saved.poster_provider, Some(Kinopoisk));
        }
        assert!(
            saved
                .poster_alternatives
                .contains(&(Tmdb, chosen.poster_url))
        );
    }
    Ok(())
}

#[test]
fn manual_selection_can_promote_a_verified_secondary_without_replacing_custom_art() -> Result<()> {
    let (tmdb, kp) = posters();
    let chosen = Store::compose(&kp, &tmdb).unwrap();
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let first = &store.snapshot()?.cards[0];
    assert!(store.apply_selected(first.id, first.revision, &chosen, Some(&tmdb.poster_url))?);
    let selected = store.card(first.id)?.unwrap();
    assert_eq!(selected.poster_provider(), Some(Tmdb));
    let saved = selected.movie.unwrap();
    assert_eq!(saved.provider, Kinopoisk);
    assert_eq!(saved.poster_url, tmdb.poster_url);
    let custom = format!("user:{}", "ab".repeat(32));
    assert!(store.set_poster(selected.id, selected.revision, &custom)?);
    let local = store.card(first.id)?.unwrap();
    assert!(store.apply_selected(first.id, local.revision, &kp, Some(&kp.poster_url))?);
    let updated = store.card(first.id)?.unwrap();
    assert_eq!(updated.custom_poster, Some(custom));
    assert_eq!(updated.movie.unwrap().poster_url, tmdb.poster_url);
    Ok(())
}

#[test]
fn decoded_keys_from_unrelated_movies_or_unlisted_urls_do_not_override_the_selection() -> Result<()>
{
    let (old, mut chosen) = posters();
    chosen.imdb = "tt0000123".into();
    let home = tempfile::tempdir()?;
    let mut store = catalog(home.path())?;
    let first = &store.snapshot()?.cards[0];
    assert!(store.enrich(first.id, first.revision, &old)?);
    for url in [
        old.poster_url.as_str(),
        "https://image.tmdb.org/t/p/w342/Other.jpg",
    ] {
        let before = store.card(first.id)?.unwrap();
        assert!(store.apply_selected(before.id, before.revision, &chosen, Some(url))?);
        let after = store.card(first.id)?.unwrap().movie.unwrap();
        assert_eq!(after.poster_url, chosen.poster_url);
        assert_eq!(after.imdb, chosen.imdb);
    }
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
