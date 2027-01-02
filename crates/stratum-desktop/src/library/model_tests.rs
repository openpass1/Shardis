use super::*;

fn ready_card() -> Card {
    Card {
        title: "Winter rain".into(),
        year: Some(2024),
        files: vec![CopyFile {
            available: true,
            ..Default::default()
        }],
        movie: Some(Movie {
            provider: Provider::Wikimedia,
            id: "Q123".into(),
            imdb: "tt1234567".into(),
            kp_id: "42".into(),
            overview_ru: "Описание".into(),
            overview_en: "Overview".into(),
            poster_url: "https://image.tmdb.org/t/p/w780/sample.jpg".into(),
            poster_provider: Some(Provider::Tmdb),
            ratings: [
                RatingSource::Imdb,
                RatingSource::Kinopoisk,
                RatingSource::Tmdb,
            ]
            .into_iter()
            .map(|r| Rating::new(r, 7.0, Some(100)).unwrap())
            .collect(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn complete_remote_and_custom_covers_both_stop_background_lookups() {
    let mut card = ready_card();
    for source in [
        Provider::Mixed,
        Provider::Wikimedia,
        Provider::Kinopoisk,
        Provider::Tmdb,
        Provider::Fanart,
        Provider::Poiskkino,
    ] {
        assert!(!card.needs_lookup(source));
    }
    card.movie.as_mut().unwrap().poster_url.clear();
    assert!(card.needs_lookup(Provider::Mixed));
    card.custom_poster = Some("local".into());
    assert!(!card.needs_lookup(Provider::Mixed));
    assert!(!card.can_supplement(Provider::Fanart));
    assert!(!card.can_download_poster());
}

#[test]
fn missing_rating_uses_only_services_that_can_supply_it() {
    let mut card = ready_card();
    card.movie
        .as_mut()
        .unwrap()
        .ratings
        .retain(|r| r.source != RatingSource::Imdb);
    assert!(card.needs_lookup(Provider::Mixed));
    assert!(card.can_supplement(Provider::Kinopoisk));
    assert!(card.can_supplement(Provider::Poiskkino));
    assert!(!card.can_supplement(Provider::Fanart));
    assert!(!card.can_supplement(Provider::Tmdb));
    card.private = true;
    assert!(!card.needs_lookup(Provider::Mixed));
    card.private = false;
    card.manual = true;
    assert!(!card.needs_lookup(Provider::Mixed));
}

#[test]
fn direct_lookup_uses_valid_service_scoped_identifiers() {
    let mut movie = Movie {
        provider: Provider::Kinopoisk,
        id: "87654".into(),
        tmdb_id: "0".into(),
        imdb: "tt1234567&query=foo".into(),
        poiskkino_id: "../123".into(),
        ..Default::default()
    };
    assert!(movie.direct_lookup(Provider::Kinopoisk));
    for source in [
        Provider::Tmdb,
        Provider::Fanart,
        Provider::Poiskkino,
        Provider::Wikimedia,
    ] {
        assert!(!movie.direct_lookup(source));
    }
    movie.provider = Provider::Poiskkino;
    assert!(movie.direct_lookup(Provider::Poiskkino));
    assert!(!movie.direct_lookup(Provider::Kinopoisk));
    movie.imdb = "tt0123456".into();
    for source in [Provider::Tmdb, Provider::Poiskkino, Provider::Fanart] {
        assert!(movie.direct_lookup(source));
    }
    assert!(!movie.direct_lookup(Provider::Kinopoisk));
}
