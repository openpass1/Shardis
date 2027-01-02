use std::sync::mpsc;

use super::*;
use crate::{
    library::Folder,
    ui_tests::{capture, click},
};
use i_slint_backend_testing::{TestingBackend, TestingBackendOptions};
use slint::LogicalSize;

fn snapshot() -> Snapshot {
    let titles = [
        ("The Lighthouse", 2019),
        ("1917", 2019),
        ("Arrival", 2016),
        ("Dune", 1984),
        ("The Secret Life of Walter Mitty", 2013),
        ("Солярис", 1972),
        ("Dune", 2021),
        ("The Grand Budapest Hotel", 2014),
    ];
    let mut cards: Vec<_> = titles
        .into_iter()
        .enumerate()
        .map(|(i, (name, year))| Card {
            id: 8 - i as i64,
            revision: 3,
            title: name.into(),
            year: Some(year),
            private: i == 2,
            files: vec![CopyFile {
                path: format!("D:/Movies/{name}.{year}.1080p.mkv").into(),
                size: 6_000_000_000,
                available: i != 3,
            }],
            ..Default::default()
        })
        .collect();
    cards[0].files.push(CopyFile {
        path: "D:/Movies/Маяк.2019.2160p.mkv".into(),
        size: 11_000_000_000,
        available: true,
    });
    cards[4].year = None;
    cards[4].files[0].path = "D:/Movies/The Secret Life of Walter Mitty.mkv".into();
    cards[0].movie = Some(Movie {
        provider: Provider::Tmdb,
        id: "123".into(),
        title_ru: "Маяк".into(),
        title_en: "The Lighthouse".into(),
        original: "The Lighthouse".into(),
        year: Some(2019),
        overview_ru:
            "Два смотрителя остаются на отдалённом острове. Шторм мешает им вернуться на материк."
                .into(),
        overview_en: "Two keepers are stranded on a remote island.".into(),
        runtime: Some(109),
        genres: vec!["Драма".into(), "Триллер".into()],
        ..Default::default()
    });
    cards[5].movie = Some(Movie {
        provider: Provider::Kinopoisk,
        id: "987".into(),
        title_ru: "Солярис".into(),
        title_en: "Solaris".into(),
        overview_ru: "Психолог прибывает на станцию над загадочной планетой.".into(),
        year: Some(1972),
        genres: vec!["Фантастика".into()],
        poster_url: "https://example.invalid/solaris.jpg".into(),
        ..Default::default()
    });
    Snapshot {
        downloads: true,
        automatic: true,
        wiki_posters: false,
        provider: Provider::Tmdb,
        tmdb_key: true,
        kp_key: true,
        poiskkino_key: false,
        fanart_key: false,
        folders: vec![Folder {
            path: "D:/Movies".into(),
            recursive: true,
            available: true,
            id: 1,
            count: 9,
        }],
        cards,
    }
}

// A simple scan without interrupted translations, retries or paused services.
fn scanned(data: &Snapshot) -> Event {
    Event::Scanned {
        lookups: data
            .cards
            .iter()
            .filter(|card| card.needs_lookup(data.provider))
            .map(|card| (card.id, card.revision))
            .collect(),
    }
}

pub(in crate::library) fn tick() {
    i_slint_backend_testing::testing_backend::mock_elapsed_time(100);
    slint::platform::update_timers_and_animations();
}

pub(in crate::library) fn example_app() -> Result<App> {
    slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
        renderer_name: Some("software".into()),
        mock_time: true,
        threading: false,
    })))
    .unwrap();
    let app = App::new()?;
    slint::select_bundled_translation("ru").unwrap();
    app.set_prefs(crate::Options {
        theme: 1,
        motion: false,
        ..view::prefs(&stratum_core::Settings::default())
    });
    app.set_counts(view::model(vec![0; 6]));
    app.set_down("0 Б/с".into());
    app.set_up("0 Б/с".into());
    app.set_space("186 ГБ".into());
    app.show()?;
    app.window().set_size(LogicalSize::new(1240., 762.));
    app.set_library_open(true);
    Ok(app)
}

#[test]
fn local_plot_resolves_the_card_and_genres_and_countries_are_searchable() {
    let mut card = Card {
        title: "Metropolis".into(),
        movie: Some(Movie {
            genres: vec!["Фантастика".into(), "Драма".into()],
            countries: vec!["Германия".into()],
            ..Movie::default()
        }),
        ..Card::default()
    };
    assert!(Row::new(card.clone()).matches(1, &[]));
    card.movie.as_mut().unwrap().overview_ru = "Город будущего".into();
    let row = Row::new(card);
    assert!(!row.matches(1, &[]));
    assert!(row.matches(0, &["германия", "драма", "будущего"]));
    assert!(!row.matches(0, &["драма", "комедия"]));
}

#[test]
fn rating_labels_preserve_source_scale_and_optional_vote_counts() {
    let score = |votes| Rating::new(RatingSource::Kinopoisk, 7.8, Some(votes)).unwrap();
    assert_eq!(rating_line(&score(1), true), "Kinopoisk 7.8/10 · 1 vote");
    assert_eq!(
        rating_line(&score(1_234_567), true),
        "Kinopoisk 7.8/10 · 1,234,567 votes"
    );
    assert_eq!(
        rating_line(&score(12_343), false),
        "Кинопоиск 7,8/10 · 12\u{202f}343 голоса"
    );
    for (count, label) in [
        (1, "голос"),
        (11, "голосов"),
        (14, "голосов"),
        (21, "голос"),
        (102, "голоса"),
    ] {
        assert!(rating_line(&score(count), false).ends_with(label));
    }
    let nfo = Rating::new(RatingSource::Nfo, 10.0, None).unwrap();
    assert_eq!(rating_line(&nfo, false), "NFO 10,0/10");
    let mut movie = Movie {
        provider: Provider::Kinopoisk,
        short_en: true,
        overview_en: "Brief synopsis.".into(),
        overview_ru: "Подробный сюжет.".into(),
        poster_url:
            "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Test.jpg/240px-Test.jpg"
                .into(),
        ..Default::default()
    };
    assert!(description(&movie, true).starts_with(text("Краткая аннотация", "Short summary")));
    assert_eq!(description(&movie, false).as_str(), movie.overview_ru);
    assert!(
        card_detail(
            &movie,
            movie.provider,
            true,
            crate::library::provider::poster_source(&movie.poster_url)
        )
        .contains(text("Викисклад", "Wikimedia Commons"))
    );
    movie.overview_en.clear();
    assert!(description(&movie, true).is_empty());
}

#[test]
fn movie_and_results_label_only_the_summary_actually_displayed() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = snapshot();
    // Synthetic demonstration data, deliberately unrelated to any provider entry.
    let example = Movie {
        provider: Provider::Kinopoisk,
        id: "123".into(),
        title_ru: "Полярная смена".into(),
        title_en: "Polar Shift".into(),
        original: "Polar Shift".into(),
        year: Some(2024),
        runtime: Some(114),
        genres: vec!["Драма".into(), "Триллер".into()],
        countries: vec!["Канада".into(), "Норвегия".into()],
        age_rating: "16+ · MPAA PG-13".into(),
        ratings: vec![
            Rating::new(RatingSource::Kinopoisk, 7.8, Some(12_345)).unwrap(),
            Rating::new(RatingSource::Imdb, 8.0, Some(21_001)).unwrap(),
        ],
        short_ru: true,
        overview_ru: "Во время полярной ночи радистка ловит сигнал со станции, которую закрыли десять лет назад.".into(),
        ..Default::default()
    };
    let row = &mut data.cards[0];
    row.title.clone_from(&example.original);
    row.year = example.year;
    row.files.truncate(1);
    row.files[0].path = "D:/Movies/Polar.Shift.2024.1080p.mkv".into();
    row.movie = Some(example.clone());
    state.snapshot(&app, data);
    state.command(&app, "select", "8", "", "")?;
    state.command(&app, "language", "ru", "", "")?;
    app.set_library_details(true);
    app.set_library_status("Тестовые данные. Фильм, описания и оценки вымышлены.".into());
    let card = app.get_library_current();
    let label = text("Краткая аннотация", "Short summary");
    assert_eq!(
        card.description.as_str(),
        format!("{label}\n{}", example.overview_ru)
    );
    let lines: Vec<_> = card.detail.lines().collect();
    assert_eq!(lines.len(), 5);
    assert!(lines[0].contains("Драма · Триллер · 114"));
    assert_eq!(lines[1], "Канада, Норвегия");
    assert!(lines[2].ends_with("16+ · MPAA PG-13"));
    assert!(lines[3].starts_with(text("Кинопоиск", "Kinopoisk")));
    assert!(lines[4].starts_with("IMDb"));
    capture(&app, "library-ratings-example")?;

    // The card falls back to the available Russian text. In a comparison,
    // the missing English text and the full Russian plot stay distinct.
    state.command(&app, "language", "en", "", "")?;
    assert_eq!(app.get_library_current().description, card.description);
    app.set_library_compare(true);
    app.set_library_dialog(4);
    let full = Movie {
        provider: Provider::Tmdb,
        age_rating: String::new(),
        ratings: vec![Rating::new(RatingSource::Tmdb, 7.4, Some(782)).unwrap()],
        overview_ru: "Радистка Анна готовит полярную станцию к зимовке. Каждую ночь в эфире звучит новый набор координат. За ледником Анна и её напарник находят следы недавней экспедиции.".into(),
        overview_en: "A radio operator follows a mysterious transmission across the glacier.".into(),
        short_ru: false,
        ..example.clone()
    };
    let Request::Lookup {
        ticket,
        card: id,
        revision,
        ..
    } = state.search(&app, &example.original, "2024", "compare")?
    else {
        panic!("expected both services");
    };
    for movie in [full.clone(), example] {
        state.event(
            &app,
            Event::Results {
                ticket,
                card: id,
                revision,
                provider: movie.provider,
                result: Ok(vec![movie]),
            },
        );
    }
    let rows = app.get_library_candidates();
    assert_eq!(
        rows.row_data(0).unwrap().description.as_str(),
        full.overview_en
    );
    assert!(rows.row_data(1).unwrap().description.is_empty());
    state.command(&app, "language", "ru", "", "")?;
    let rows = app.get_library_candidates();
    let tmdb = rows.row_data(0).unwrap();
    assert_eq!(tmdb.description.as_str(), full.overview_ru);
    assert!(tmdb.detail.contains("TMDB"));
    assert!(!tmdb.detail.contains("16+"));
    let kp = rows.row_data(1).unwrap();
    assert_eq!(kp.description, card.description);
    assert_eq!(kp.detail, card.detail);
    capture(&app, "library-ratings-compare")?;
    app.hide()?;
    Ok(())
}

#[test]
fn browsing_is_local_and_batch_excludes_newly_discovered_files() -> Result<()> {
    let app = example_app()?;
    let (tx, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let _timer = bind(&app, tx, rx);
    let action = |name: &str, a: &str| {
        app.invoke_library_action(name.into(), a.into(), "".into(), "".into())
    };
    action("open", "");
    assert!(matches!(requests.try_recv(), Ok(Request::Opened)));
    action("close", "");
    action("open", "");
    assert!(matches!(requests.try_recv(), Ok(Request::Opened)));
    assert!(requests.try_recv().is_err());
    capture(&app, "library-empty")?;
    let mut data = snapshot();
    data.automatic = false;
    events.send(Event::Snapshot(data.clone()))?;
    tick();
    assert_eq!(app.get_library_total(), 8);
    assert_eq!(app.get_library_dialog(), 0);
    assert_eq!(app.get_library_cards().row_count(), 8);
    capture(&app, "library-grid")?;
    click(&app, 274., 269.);
    assert_eq!(app.get_library_current().id.as_str(), "8");
    assert_eq!(app.get_library_en(), i18n::english());
    assert_eq!(app.get_library_files().row_count(), 2);
    let copy = app.get_library_files().row_data(0).unwrap();
    assert_eq!(copy.folder.as_str(), "D:/Movies");
    assert_eq!(copy.name.as_str(), "The Lighthouse.2019.1080p.mkv");
    assert!(copy.detail.contains("1080p"));
    action("language", "ru");
    assert_eq!(app.get_library_current().title.as_str(), "Маяк");
    capture(&app, "library-details")?;
    action("language", "en");
    assert!(app.get_library_current().description.contains("keepers"));
    app.window().set_size(LogicalSize::new(930., 600.));
    let prefs = app.get_prefs();
    app.set_prefs(crate::Options {
        theme: 2,
        accent: 1,
        ..prefs.clone()
    });
    capture(&app, "library-compact-details")?;
    app.invoke_library_back();
    capture(&app, "library-compact")?;
    app.set_prefs(prefs);
    for (id, name) in [
        (1, "library-folders"),
        (2, "library-source"),
        (3, "library-identify"),
        (6, "library-confirm"),
        (7, "library-clear"),
    ] {
        if id == 6 {
            events.send(scanned(&data))?;
            tick();
            assert_eq!(app.get_library_dialog(), 6);
            // Matched, private, unavailable and undated movies are excluded.
            assert_eq!(app.get_library_missing(), 3);
        } else {
            app.set_library_dialog(id);
        }
        capture(&app, name)?;
        if id == 1 {
            click(&app, 667., 282.);
            assert_eq!(app.get_library_dialog(), 5);
            capture(&app, "library-disconnect")?;
        }
        app.invoke_library_back();
    }
    for query in [
        "ОТДАЛЕННОМ",
        "keepers",
        "Маяк.2019.2160p",
        "lighthouse шторм",
    ] {
        action("query", query);
        assert_eq!(app.get_library_cards().row_count(), 1);
        assert_eq!(
            app.get_library_cards().row_data(0).unwrap().id.as_str(),
            "8"
        );
    }
    action("query", "");
    action("filter", "2");
    assert_eq!(app.get_library_cards().row_count(), 1);
    assert!(app.get_library_current().id.is_empty());
    action("filter", "1");
    assert_eq!(app.get_library_cards().row_count(), 6);
    action("filter", "0");
    for (order, expected) in [("1", "7"), ("2", "2"), ("0", "8")] {
        action("order", order);
        assert_eq!(
            app.get_library_cards().row_data(0).unwrap().id.as_str(),
            expected
        );
    }
    assert!(requests.try_recv().is_err());
    action("select", "3");
    action("language", "en");
    let current = app.get_library_current();
    assert!(!current.has_en && current.has_ru);
    assert!(current.description.contains("станцию"));
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("poster.png");
    image::RgbImage::new(12, 18).save(&path)?;
    events.send(Event::Poster(
        "https://example.invalid/solaris.jpg".into(),
        path,
    ))?;
    tick();
    assert_eq!(app.get_library_current().poster.size().width, 12);
    assert_eq!(
        app.get_library_cards()
            .row_data(5)
            .unwrap()
            .poster
            .size()
            .height,
        18
    );
    events.send(scanned(&data))?;
    tick();
    let mut new = data.cards[1].clone();
    new.id = 9;
    data.cards.push(new);
    events.send(Event::Snapshot(data))?;
    tick();
    assert_eq!(app.get_library_missing(), 3);
    action("metadata", "all");
    let Request::Metadata {
        provider,
        targets,
        single,
        posters,
    } = requests.try_recv()?
    else {
        panic!("expected a metadata request");
    };
    assert_eq!(provider, Provider::Tmdb);
    assert!(!single);
    assert!(posters.is_empty());
    assert_eq!(targets, [(7, 3), (2, 3), (1, 3)]);
    app.set_library_dialog(0);
    events.send(Event::Busy(false))?;
    events.send(Event::BatchStarted)?;
    tick();
    assert!(app.get_library_batch());
    action("cancel-batch", "");
    assert!(matches!(requests.try_recv(), Ok(Request::CancelBatch)));
    events.send(Event::Busy(false))?;
    tick();
    assert!(!app.get_library_batch());
    slint::select_bundled_translation("en").unwrap();
    app.window().set_size(LogicalSize::new(1240., 762.));
    app.set_library_dialog(2);
    capture(&app, "library-source-en")?;
    slint::select_bundled_translation("ru").unwrap();
    app.hide()?;
    Ok(())
}

#[test]
fn one_batch_confirms_missing_descriptions_and_saved_links_across_sources() -> Result<()> {
    let app = example_app()?;
    let (tx, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let _timer = bind(&app, tx, rx);
    let action =
        |name: &str| app.invoke_library_action(name.into(), "".into(), "".into(), "".into());
    let confirm =
        || app.invoke_library_action("metadata".into(), "all".into(), "".into(), "".into());
    let show = |snapshot: Snapshot| {
        events.send(Event::Snapshot(snapshot)).unwrap();
        tick();
    };
    let rescan = |data: &Snapshot| -> Result<()> {
        click(&app, 326., 44.);
        assert!(matches!(requests.try_recv(), Ok(Request::Sync { .. })));
        // No service request or prompt until the file scan is complete.
        assert_eq!(app.get_library_dialog(), 0);
        assert!(requests.try_recv().is_err());
        events.send(Event::Busy(true))?;
        events.send(scanned(data))?;
        tick();
        events.send(Event::Busy(false))?;
        tick();
        Ok(())
    };
    let mut data = snapshot();
    data.automatic = false;
    data.tmdb_key = false;
    data.kp_key = false;
    data.cards[0].movie.as_mut().unwrap().poster_url =
        "https://image.tmdb.org/t/p/w342/example.jpg".into();
    data.cards[5].movie.as_mut().unwrap().poster_url =
        "https://kinopoiskapiunofficial.tech/images/posters/kp_small/987.jpg".into();
    data.cards[5].manual = true;
    let wiki = Movie {
        provider: Provider::Wikimedia,
        poster_url:
            "https://upload.wikimedia.org/wikipedia/commons/thumb/a/ab/Cover.jpg/330px-Cover.jpg"
                .into(),
        ..Movie::default()
    };
    // Neither a private nor an unavailable movie can disclose its link.
    data.cards[2].movie = Some(wiki.clone());
    data.cards[3].movie = Some(wiki.clone());
    data.provider = Provider::Local;
    show(data.clone());
    rescan(&data)?;
    assert_eq!(app.get_library_dialog(), 0);
    confirm();
    assert!(requests.try_recv().is_err());

    data.provider = Provider::Wikimedia;
    show(data.clone());
    app.window().set_size(LogicalSize::new(1042., 600.));
    capture(&app, "library-posters")?;
    rescan(&data)?;
    assert_eq!(app.get_library_dialog(), 6);
    assert_eq!(app.get_library_poster_count(), 2);
    assert_eq!(app.get_library_missing(), 3);
    let services = app.get_library_poster_services();
    assert!(services.contains("TMDB"));
    assert!(services.contains(text("Яндекс", "Yandex")));
    assert!(!services.contains(text("Викисклад", "Wikimedia Commons")));
    capture(&app, "library-posters-confirm")?;
    app.invoke_library_back();
    confirm();
    assert!(requests.try_recv().is_err());

    // A cached image stays out of the request. New discoveries after
    // confirmation opens must not expand the list or contact a new service.
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("poster.png");
    image::RgbImage::new(12, 18).save(&path)?;
    events.send(Event::Poster(
        data.cards[0].movie.as_ref().unwrap().poster_url.clone(),
        path,
    ))?;
    tick();
    app.invoke_library_action("filter".into(), "1".into(), "".into(), "".into());
    rescan(&data)?;
    assert_eq!(app.get_library_dialog(), 6);
    assert_eq!(app.get_library_poster_count(), 1);
    assert!(!app.get_library_poster_services().contains("TMDB"));
    data.cards[1].movie = Some(wiki);
    data.cards[1].revision += 1;
    show(data.clone());
    assert_eq!(app.get_library_poster_count(), 1);
    assert!(
        !app.get_library_poster_services()
            .contains(text("Викисклад", "Wikimedia Commons"))
    );
    assert!(requests.try_recv().is_err());
    click(&app, 704., 469.);
    assert_eq!(app.get_library_dialog(), 0);
    let Request::Metadata {
        provider,
        targets,
        single,
        posters,
    } = requests.try_recv()?
    else {
        panic!("expected both confirmed lists");
    };
    assert_eq!(provider, Provider::Wikimedia);
    assert!(!single);
    assert_eq!(targets, [(7, 3), (2, 3), (1, 3)]);
    assert_eq!(posters, [(3, 3)]);
    events.send(Event::BatchStarted)?;
    tick();
    action("cancel-batch");
    assert!(matches!(requests.try_recv(), Ok(Request::CancelBatch)));
    events.send(Event::Busy(false))?;
    tick();
    rescan(&data)?;
    assert_eq!(app.get_library_poster_count(), 2);
    data.provider = Provider::Local;
    show(data);
    confirm();
    assert!(requests.try_recv().is_err());
    app.hide()?;
    Ok(())
}

#[test]
fn missing_api_key_still_allows_confirmed_saved_links_without_a_title_lookup() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = snapshot();
    data.provider = Provider::Kinopoisk;
    data.automatic = false;
    data.tmdb_key = false;
    data.kp_key = false;
    let movie = data.cards[5].movie.as_mut().unwrap();
    movie.provider = Provider::Wikimedia;
    movie.id = "Q123".into();
    movie.kp_id = "987".into();
    movie.poster_url = crate::library::provider::linked_kp_url(movie).unwrap();
    data.cards[5].linked_poster = true;
    state.snapshot(&app, data.clone());
    state.command(&app, "select", "3", "", "")?;
    assert_eq!(
        app.get_library_current().source.as_str(),
        source(Provider::Wikimedia)
    );
    assert_eq!(
        app.get_library_current().poster_service.as_str(),
        poster_service(Provider::Kinopoisk, "")
    );
    assert!(app.get_library_current().can_retry_poster);
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 6);
    assert_eq!(app.get_library_missing(), 0);
    assert_eq!(app.get_library_poster_count(), 1);
    let services = app.get_library_poster_services();
    assert!(services.contains(text("Яндекс", "Yandex")));
    assert!(!services.contains(text("Викисклад", "Wikimedia Commons")));
    app.window().set_size(LogicalSize::new(930., 600.));
    capture(&app, "library-poster-only-confirm")?;
    let Some(Request::RetryPosters { targets }) = state.command(&app, "metadata", "all", "", "")?
    else {
        panic!("expected only saved poster links");
    };
    assert_eq!(targets, [(3, 3)]);
    app.hide()?;
    Ok(())
}

#[test]
fn missing_poster_requires_an_explicit_click_for_the_selected_movie() -> Result<()> {
    let app = example_app()?;
    let (tx, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let _timer = bind(&app, tx, rx);
    let mut data = snapshot();
    let url = "https://image.tmdb.org/t/p/w342/example.jpg";
    data.tmdb_key = false;
    data.cards[0].movie.as_mut().unwrap().poster_url = url.into();
    let show = |snapshot: Snapshot| {
        events.send(Event::Snapshot(snapshot)).unwrap();
        tick();
    };
    show(data.clone());
    app.invoke_library_action("select".into(), "8".into(), "".into(), "".into());
    app.set_library_details(true);
    assert_eq!(app.get_library_current().source.as_str(), "TMDB");
    assert!(app.get_library_current().can_retry_poster);
    for provider in [Provider::Local, Provider::Kinopoisk] {
        show(Snapshot {
            provider,
            ..data.clone()
        });
        assert!(!app.get_library_current().can_retry_poster);
    }
    let mut private = data.clone();
    private.cards[0].private = true;
    show(private);
    assert!(!app.get_library_current().can_retry_poster);
    let mut offline = data.clone();
    for copy in &mut offline.cards[0].files {
        copy.available = false;
    }
    show(offline);
    assert!(!app.get_library_current().can_retry_poster);
    show(data);
    // Keep a valid PNG header, but truncate the first image data chunk. Such a
    // cache entry has valid dimensions, yet Slint cannot decode a poster.
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("poster.png");
    image::RgbImage::new(12, 18).save(&path)?;
    let valid = std::fs::read(&path)?;
    let data_start = valid.windows(4).position(|w| w == b"IDAT").unwrap() + 4;
    std::fs::write(&path, &valid[..data_start + 1])?;
    let modified = path.metadata()?.modified()?;
    assert_eq!(image::image_dimensions(&path)?, (12, 18));
    events.send(Event::Poster(url.into(), path.clone()))?;
    tick();
    assert_eq!(app.get_library_current().poster.size().width, 0);
    assert!(app.get_library_current().can_retry_poster);
    app.invoke_library_action("sync".into(), "".into(), "".into(), "".into());
    assert!(
        matches!(requests.try_recv(), Ok(Request::Sync { failed_posters }) if failed_posters == [url])
    );
    capture(&app, "library-retry-poster")?;
    events.send(Event::Busy(true))?;
    tick();
    click(&app, 1076., 282.);
    assert!(requests.try_recv().is_err());
    events.send(Event::Busy(false))?;
    tick();
    click(&app, 1076., 282.);
    assert!(matches!(
        requests.try_recv(),
        Ok(Request::RetryPoster {
            card: 8,
            revision: 3
        })
    ));
    assert!(app.get_library_busy());
    // Force the same path and modification time to exercise Slint's cache key.
    std::fs::write(&path, valid)?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_modified(modified)?;
    events.send(Event::Poster(url.into(), path))?;
    events.send(Event::Busy(false))?;
    tick();
    assert_eq!(app.get_library_current().poster.size().width, 12);
    assert_eq!(
        app.get_library_cards()
            .row_data(0)
            .unwrap()
            .poster
            .size()
            .height,
        18
    );
    assert!(!app.get_library_current().can_retry_poster);
    app.invoke_library_action("sync".into(), "".into(), "".into(), "".into());
    assert!(
        matches!(requests.try_recv(), Ok(Request::Sync { failed_posters }) if failed_posters.is_empty())
    );
    assert!(requests.try_recv().is_err());
    app.hide()?;
    Ok(())
}

#[test]
fn automatic_lookup_is_saved_with_the_source_and_unmatched_movies_explain_why() -> Result<()> {
    let app = example_app()?;
    let (tx, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let _timer = bind(&app, tx, rx);
    app.window().set_size(LogicalSize::new(930., 600.));
    let mut data = snapshot();
    let note = "Нашлось несколько фильмов. Уточните название или год.";
    data.cards[1].lookup_note = note.into();
    events.send(Event::Snapshot(data.clone()))?;
    tick();
    assert!(app.get_library_automatic());
    assert!(!app.get_library_wiki_posters());
    app.set_library_dialog(2);
    capture(&app, "library-auto-source")?;
    click(&app, 207., 192.);
    assert!(app.get_library_automatic());
    assert!(requests.try_recv().is_err());
    app.invoke_library_back();
    tick();
    assert!(app.get_library_automatic());
    assert!(requests.try_recv().is_err());

    // Choose Wikipedia, disable automatic lookup and opt in to linked images.
    // No title should be submitted while reviewing the choices.
    app.set_library_dialog(2);
    tick();
    click(&app, 410., 158.);
    capture(&app, "library-auto-wikipedia")?;
    click(&app, 207., 192.);
    tick();
    click(&app, 207., 238.);
    assert!(!app.get_library_wiki_posters());
    capture(&app, "library-auto-disabled")?;
    assert!(requests.try_recv().is_err());
    click(&app, 666., 544.);
    assert!(matches!(
        requests.try_recv(),
        Ok(Request::Configure {
            provider: Provider::Wikimedia,
            automatic: false,
            wiki_posters: true
        })
    ));
    data.provider = Provider::Wikimedia;
    data.automatic = false;
    data.wiki_posters = true;
    events.send(Event::Snapshot(data))?;
    tick();
    assert!(!app.get_library_automatic());
    assert!(app.get_library_wiki_posters());
    app.invoke_library_action("select".into(), "7".into(), "".into(), "".into());
    app.set_library_details(true);
    let card = app.get_library_current();
    assert!(card.unresolved && card.description.is_empty());
    assert_eq!(card.lookup_note.as_str(), note);
    capture(&app, "library-lookup-note")?;
    app.invoke_library_action("select".into(), "2".into(), "".into(), "".into());
    assert!(app.get_library_current().lookup_note.is_empty());
    assert!(requests.try_recv().is_err());
    app.hide()?;
    Ok(())
}

#[test]
fn wikipedia_has_keyless_search_and_fixed_attribution_links() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = snapshot();
    data.provider = Provider::Wikimedia;
    data.tmdb_key = false;
    data.kp_key = false;
    let mut movie = data.cards[0].movie.take().unwrap();
    movie.provider = Provider::Wikimedia;
    movie.id = "Q12345".into();
    movie.wiki_ru = "Маяк (фильм, 2019)".into();
    movie.wiki_en = "The Lighthouse (2019 film)".into();
    state.snapshot(&app, data.clone());
    assert_eq!(app.get_library_source(), 3);
    assert!(matches!(
        state.command(&app, "provider", "3", "1", "")?,
        Some(Request::Configure {
            provider: Provider::Wikimedia,
            automatic: true,
            wiki_posters: false
        })
    ));
    assert!(state.command(&app, "save-key", "3", "unused", "").is_err());
    app.set_library_dialog(2);
    capture(&app, "library-wikipedia-source")?;
    app.invoke_library_back();
    state.command(&app, "select", "8", "", "")?;
    app.set_library_details(true);
    app.set_library_dialog(3);
    capture(&app, "library-wikipedia-lookup")?;
    app.set_library_dialog(4);
    let Request::Lookup {
        ticket,
        card,
        revision,
        providers,
        ..
    } = state.search(&app, "The Lighthouse", "2019", "3")?
    else {
        panic!("expected Wikipedia search");
    };
    assert_eq!(providers, [Provider::Wikimedia]);
    state.event(
        &app,
        Event::Results {
            ticket,
            card,
            revision,
            provider: Provider::Wikimedia,
            result: Ok(vec![movie.clone()]),
        },
    );
    let candidate = app.get_library_candidates().row_data(0).unwrap();
    assert!(candidate.article_en && candidate.article_ru);
    assert_eq!(candidate.source, 3);
    assert_eq!(
        state
            .article_link(&candidate.id, "en", "candidate")
            .as_deref(),
        Some("https://en.wikipedia.org/wiki/The_Lighthouse_(2019_film)")
    );
    capture(&app, "library-wikipedia-results")?;
    assert!(matches!(
        state.apply(&app, &candidate.id, false)?,
        Request::Apply { .. }
    ));
    assert!(
        state
            .article_link(&candidate.id, "en", "candidate")
            .is_none()
    );
    app.set_library_dialog(0);
    data.cards[0].movie = Some(movie.clone());
    data.cards[0].revision += 1;
    state.snapshot(&app, data);
    let current = app.get_library_current();
    assert!(current.wikimedia && current.article_en && current.article_ru);
    assert!(
        state
            .article_link("8", "ru", "movie")
            .unwrap()
            .starts_with("https://ru.wikipedia.org/wiki/")
    );
    assert_eq!(
        state.article_link("8", "license", "movie").as_deref(),
        Some("https://creativecommons.org/licenses/by-sa/4.0/")
    );
    assert_eq!(
        state.article_link("8", "data", "movie").as_deref(),
        Some("https://www.wikidata.org/wiki/Q12345")
    );
    assert!(state.article_link("7", "ru", "movie").is_none());
    assert!(
        state
            .article_link("8", "https://example.invalid", "movie")
            .is_none()
    );
    movie.wiki_en = "https://example.invalid".into();
    movie.id = "Q42/../".into();
    assert!(article(&movie, "en").is_none());
    assert!(article(&movie, "data").is_none());
    capture(&app, "library-wikipedia-card")?;
    app.set_library_compare(true);
    app.set_library_dialog(8);
    capture(&app, "library-wikipedia-improve")?;
    assert_eq!(app.get_library_dialog(), 3);
    app.hide()?;
    Ok(())
}

#[test]
fn rescan_skips_completed_descriptions_and_only_prompts_in_manual_online_mode() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = snapshot();
    data.cards[0].movie.as_mut().unwrap().provider = Provider::Wikimedia;
    data.cards[1].movie = Some(Movie {
        provider: Provider::Local,
        title_en: "1917".into(),
        overview_ru: "Сюжет из файла NFO".into(),
        ..Default::default()
    });
    data.cards[5].movie.as_mut().unwrap().provider = Provider::Wikimedia;
    data.cards[5].manual = true;
    state.snapshot(&app, data.clone());
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 0);
    data.automatic = false;
    state.snapshot(&app, data.clone());
    app.set_library_open(false);
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 0);
    app.set_library_open(true);
    app.set_modal(4);
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 0);
    app.set_modal(0);
    app.set_library_dialog(2);
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 2);
    app.invoke_library_back();
    assert!(state.batch.is_none());

    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 6);
    assert_eq!(app.get_library_missing(), 2);
    let Some(Request::Metadata { targets, .. }) = state.command(&app, "metadata", "all", "", "")?
    else {
        panic!("expected only empty descriptions");
    };
    assert_eq!(targets, [(2, 3), (1, 3)]);
    app.set_library_dialog(0);
    state.event(&app, Event::Busy(false));
    data.cards.truncate(6);
    state.snapshot(&app, data.clone());
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 0);
    assert!(state.batch.is_none());
    app.hide()?;
    Ok(())
}

#[test]
fn key_links_send_only_the_selected_provider_without_opening_a_browser_in_tests() -> Result<()> {
    let app = example_app()?;
    let (tx, actions) = mpsc::channel();
    app.on_library_action(move |name, provider, b, c| {
        tx.send((name, provider, b, c)).unwrap();
    });
    app.window().set_size(LogicalSize::new(930., 600.));
    let mut state = Library::default();
    state.snapshot(
        &app,
        Snapshot {
            provider: Provider::Mixed,
            automatic: false,
            tmdb_key: false,
            kp_key: false,
            ..snapshot()
        },
    );
    app.set_library_dialog(2);
    capture(&app, "library-auto-no-keys")?;
    click(&app, 659., 100.);
    assert_eq!(app.get_library_dialog(), 9);
    for (provider, x, name) in [
        (Provider::Tmdb, 234., "library-tmdb-key"),
        (Provider::Kinopoisk, 363., "library-kp-key"),
        (Provider::Poiskkino, 530., "library-poiskkino-key"),
        (Provider::Fanart, 674., "library-fanart-key"),
    ] {
        click(&app, x, 158.);
        capture(&app, name)?;
        click(&app, 664., 251.);
        let (action, selected, b, c) = actions.try_recv()?;
        assert_eq!(action.as_str(), "get-key");
        assert_eq!(selected.as_str(), (provider as i32).to_string());
        assert!(b.is_empty() && c.is_empty());
        assert_eq!(app.get_library_dialog(), 9);
        assert!(actions.try_recv().is_err());
    }
    slint::select_bundled_translation("en").unwrap();
    capture(&app, "library-fanart-key-en")?;
    slint::select_bundled_translation("ru").unwrap();
    click(&app, 644., 544.);
    assert_eq!(app.get_library_dialog(), 2);
    assert_eq!(app.get_library_source(), Provider::Mixed as i32);
    assert!(actions.try_recv().is_err());
    click(&app, 665., 544.);
    let (action, service, automatic, linked) = actions.try_recv()?;
    assert_eq!(action.as_str(), "provider");
    assert_eq!(
        (service.as_str(), automatic.as_str(), linked.as_str()),
        ("6", "0", "0")
    );
    assert_eq!(app.get_library_dialog(), 0);
    tick();
    state.snapshot(
        &app,
        Snapshot {
            provider: Provider::Kinopoisk,
            ..snapshot()
        },
    );
    app.set_library_status("Соединение установлено.\nКлюч доступа сохранён.".into());
    app.set_library_dialog(2);
    capture(&app, "library-auto-kp-status")?;
    app.hide()?;
    Ok(())
}

#[test]
fn mixed_mode_is_explicit_and_credentials_cannot_expand_a_confirmed_batch() -> Result<()> {
    let app = example_app()?;
    app.window().set_size(LogicalSize::new(930., 600.));
    let mut state = Library::default();
    let mut data = Snapshot {
        provider: Provider::Mixed,
        poiskkino_key: true,
        fanart_key: true,
        ..snapshot()
    };
    data.cards[5].manual = true;
    data.cards[5].movie.as_mut().unwrap().poster_url =
        "https://kinopoiskapiunofficial.tech/images/posters/kp_small/987.jpg".into();
    state.snapshot(&app, data.clone());
    assert!(app.get_library_poiskkino() && app.get_library_fanart());
    app.set_library_dialog(2);
    capture(&app, "library-mixed-source")?;
    slint::select_bundled_translation("en").unwrap();
    capture(&app, "library-mixed-source-en")?;
    slint::select_bundled_translation("ru").unwrap();
    app.invoke_library_back();
    state.snapshot(
        &app,
        Snapshot {
            kp_key: false,
            wiki_posters: true,
            ..data.clone()
        },
    );
    app.set_library_status("Соединение установлено.\nКлюч доступа сохранён.".into());
    app.set_library_dialog(2);
    capture(&app, "library-mixed-linked-posters")?;
    app.invoke_library_back();
    app.set_library_status(Default::default());
    assert!(matches!(
        state.command(&app, "provider", "6", "0", "1")?,
        Some(Request::Configure {
            provider: Provider::Mixed,
            automatic: false,
            wiki_posters: true
        })
    ));
    assert!(state.command(&app, "provider", "5", "1", "").is_err());
    data.automatic = false;
    state.snapshot(&app, data.clone());
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 6);
    capture(&app, "library-mixed-confirm")?;
    slint::select_bundled_translation("en").unwrap();
    capture(&app, "library-mixed-confirm-en")?;
    slint::select_bundled_translation("ru").unwrap();
    let Some(Request::Metadata {
        provider: Provider::Mixed,
        targets,
        posters,
        single: false,
    }) = state.command(&app, "metadata", "all", "", "")?
    else {
        panic!("expected a mixed batch");
    };
    assert!(targets.contains(&(7, 3)));
    assert!(targets.iter().all(|(id, _)| ![6, 5, 4, 3].contains(id)));
    assert_eq!(posters, [(3, 3)]);
    app.set_library_dialog(0);
    state.event(&app, Event::Busy(false));
    data.fanart_key = false;
    state.snapshot(&app, data.clone());
    state.event(&app, scanned(&data));
    assert_eq!(app.get_library_dialog(), 6);
    data.fanart_key = true;
    state.snapshot(&app, data);
    assert_eq!(app.get_library_dialog(), 0);
    assert!(state.command(&app, "metadata", "all", "", "")?.is_none());
    app.hide()?;
    Ok(())
}

#[test]
fn confirmed_clear_works_before_open_and_completed_downloads_can_be_reconnected() -> Result<()> {
    let app = example_app()?;
    app.set_library_open(false);
    app.set_modal(4);
    let (tx, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let _timer = bind(&app, tx, rx);
    let action = |name: &str, a: &str| {
        app.invoke_library_action(name.into(), a.into(), "".into(), "".into())
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("Metropolis.1927.mkv");
    std::fs::write(&path, b"video")?;
    let queue = [crate::library::QueueFile {
        root: dir.path().into(),
        path: path.clone(),
        ready: true,
        size: 5,
        ..Default::default()
    }];
    let mut store = crate::library::store::Store::open(dir.path())?;
    store.downloads(true)?;
    store.sync(&queue)?;
    events.send(Event::Snapshot(store.snapshot()?))?;
    tick();
    assert_eq!(app.get_library_total(), 1);
    app.set_library_status("Old message".into());
    action("clear", "");
    assert!(matches!(requests.try_recv(), Ok(Request::Clear)));
    assert!(app.get_library_busy() && app.get_library_status().is_empty());
    action("clear", "");
    assert!(requests.try_recv().is_err());
    store.clear()?;
    events.send(Event::Snapshot(store.snapshot()?))?;
    events.send(Event::Status("Library cleared".into()))?;
    events.send(Event::Busy(false))?;
    tick();
    assert_eq!(app.get_library_total(), 0);
    assert!(!app.get_library_busy() && !app.get_library_shardis());
    assert_eq!(app.get_library_status().as_str(), "Library cleared");
    assert!(path.exists());
    app.set_modal(0);
    app.set_library_open(true);
    action("open", "");
    assert!(matches!(requests.try_recv(), Ok(Request::Opened)));
    assert!(!store.opened()?);
    store.sync(&queue)?;
    assert!(store.snapshot()?.cards.is_empty());
    action("downloads", "1");
    assert!(matches!(requests.try_recv(), Ok(Request::Downloads(true))));
    store.downloads(true)?;
    store.sync(&queue)?;
    events.send(Event::Snapshot(store.snapshot()?))?;
    tick();
    assert_eq!(app.get_library_total(), 1);
    assert!(app.get_library_shardis());
    app.hide()?;
    Ok(())
}

#[test]
fn the_scan_plan_excludes_recent_attempts_paused_services_and_stale_revisions() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = Snapshot {
        provider: Provider::Mixed,
        automatic: false,
        ..snapshot()
    };
    data.cards[5].manual = true;
    state.snapshot(&app, data);
    state.event(
        &app,
        Event::Scanned {
            lookups: HashSet::new(),
        },
    );
    assert_eq!(app.get_library_dialog(), 0);
    assert!(state.batch.is_none());

    state.event(
        &app,
        Event::Scanned {
            lookups: HashSet::from([(7, 2), (6, 3), (5, 3), (3, 3), (2, 3), (50, 3)]),
        },
    );
    assert_eq!(app.get_library_dialog(), 6);
    assert_eq!(app.get_library_missing(), 1);
    let Some(Request::Metadata { targets, .. }) = state.command(&app, "metadata", "all", "", "")?
    else {
        panic!("expected a filtered batch");
    };
    assert_eq!(targets, [(2, 3)]);
    app.hide()?;
    Ok(())
}

#[test]
fn a_planned_second_wikipedia_language_survives_the_first_saved_description() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = Snapshot {
        provider: Provider::Wikimedia,
        automatic: false,
        ..snapshot()
    };
    data.cards.truncate(1);
    let movie = data.cards[0].movie.as_mut().unwrap();
    movie.provider = Provider::Wikimedia;
    movie.id = "Q123".into();
    movie.overview_en.clear();
    assert!(!data.cards[0].needs_lookup(Provider::Wikimedia));
    state.snapshot(&app, data);
    state.event(
        &app,
        Event::Scanned {
            lookups: HashSet::from([(8, 3)]),
        },
    );
    assert_eq!(app.get_library_dialog(), 6);
    let Some(Request::Metadata { targets, .. }) = state.command(&app, "metadata", "all", "", "")?
    else {
        panic!("expected a resumed Wikipedia request");
    };
    assert_eq!(targets, [(8, 3)]);
    app.hide()?;
    Ok(())
}

#[test]
fn only_configured_movie_providers_can_search_by_title() -> Result<()> {
    let app = example_app()?;
    app.window().set_size(LogicalSize::new(930., 600.));
    let mut state = Library::default();
    let mut data = Snapshot {
        provider: Provider::Poiskkino,
        ..snapshot()
    };
    state.snapshot(&app, data.clone());
    state.command(&app, "select", "8", "", "")?;
    assert!(state.search(&app, "Solaris", "1972", "4").is_err());
    assert!(state.search(&app, "Solaris", "1972", "5").is_err());
    assert!(state.search(&app, "Solaris", "1972", "6").is_err());
    app.set_library_dialog(3);
    capture(&app, "library-poiskkino-no-key")?;
    click(&app, 665., 425.);
    assert_eq!(app.get_library_dialog(), 9);
    capture(&app, "library-poiskkino-keys-from-search")?;
    click(&app, 645., 544.);
    assert_eq!(app.get_library_dialog(), 3);
    app.invoke_library_back();
    data.poiskkino_key = true;
    data.fanart_key = true;
    state.snapshot(&app, data);
    assert!(state.search(&app, "Solaris", "1972", "5").is_err());
    assert!(state.search(&app, "Solaris", "1972", "6").is_err());
    let Request::Lookup { providers, .. } = state.search(&app, "Solaris", "1972", "4")? else {
        panic!("expected a manual title search");
    };
    assert_eq!(providers, [Provider::Poiskkino]);
    for (value, provider) in [("4", Provider::Poiskkino), ("5", Provider::Fanart)] {
        assert!(
            matches!(state.command(&app, "save-key", value, " test ", "")?,
            Some(Request::SaveKey(p, key)) if p == provider && key == "test")
        );
        assert!(matches!(state.command(&app, "check-key", value, "", "")?,
            Some(Request::CheckKey(p, key)) if p == provider && key.is_empty()));
        assert!(matches!(state.command(&app, "remove-key", value, "", "")?,
            Some(Request::RemoveKey(p)) if p == provider));
    }
    for value in ["0", "3", "6"] {
        assert!(state.command(&app, "save-key", value, "test", "").is_err());
        assert!(state.command(&app, "remove-key", value, "", "").is_err());
    }
    app.hide()?;
    Ok(())
}

#[test]
fn selected_movie_uses_language_credit_and_large_cover_without_expanding_tiles() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = snapshot();
    let m = data.cards[0].movie.as_mut().unwrap();
    m.source_ru = Some(Provider::Poiskkino);
    m.source_en = Some(Provider::Wikimedia);
    m.wiki_id = "Q123".into();
    m.wiki_en = "The Lighthouse (2019 film)".into();
    let url = "https://image.tmdb.org/t/p/w342/TheLighthouse.jpg";
    m.poster_url = url.into();
    assert_eq!(
        article(m, "data").as_deref(),
        Some("https://www.wikidata.org/wiki/Q123")
    );
    state.snapshot(&app, data);
    let dir = tempfile::tempdir()?;
    let cache = crate::library::posters::Cache::new(dir.path());
    let mut bytes = std::io::Cursor::new(Vec::new());
    image::RgbImage::new(500, 750).write_to(&mut bytes, image::ImageFormat::Png)?;
    let path = cache.put(url, bytes.get_ref())?;
    let large = crate::library::posters::detail_path(&path).unwrap();
    state.event(&app, Event::Poster(url.into(), path));
    state.command(&app, "select", "8", "", "")?;
    state.command(&app, "language", "ru", "", "")?;
    let card = app.get_library_current();
    assert_eq!(card.source.as_str(), source(Provider::Poiskkino));
    assert!(!card.wikimedia);
    assert_eq!(card.poster.size().width, 500);
    assert!(card.detail.contains("TMDB"));
    assert_eq!(
        app.get_library_cards()
            .row_data(0)
            .unwrap()
            .poster
            .size()
            .width,
        300
    );
    std::fs::remove_file(large)?;
    state.command(&app, "language", "en", "", "")?;
    let card = app.get_library_current();
    assert_eq!(card.source.as_str(), source(Provider::Wikimedia));
    assert!(card.wikimedia && card.article_en);
    assert_eq!(card.poster.size().width, 300);
    app.hide()?;
    Ok(())
}

#[test]
fn existing_kinopoisk_summary_can_keep_its_text_and_choose_a_cover() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = snapshot();
    data.provider = Provider::Local;
    let original = data.cards[5].movie.as_mut().unwrap();
    original.poster_url.clear();
    original.imdb = "tt0069293".into();
    let summary = original.overview_ru.clone();
    state.snapshot(&app, data.clone());
    state.command(&app, "select", "3", "", "")?;
    app.set_library_details(true);
    assert!(!app.get_library_current().can_retry_poster);
    assert!(
        state
            .poster_request(&app, "choose-poster", "3", || None)
            .is_none()
    );
    assert!(!app.get_library_busy());
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("cover.png");
    image::RgbImage::new(12, 18).save(&path)?;
    assert!(matches!(
        state.poster_request(&app, "choose-poster", "3", || Some(path.clone())),
        Some(Request::SetPoster { card: 3, revision: 3, path: selected }) if selected == path
    ));
    state.event(&app, Event::Busy(false));
    let local = "user:example";
    data.cards[5].custom_poster = Some(local.into());
    data.cards[5].movie.as_mut().unwrap().poster_url = local.into();
    state.snapshot(&app, data.clone());
    state.event(&app, Event::Poster(local.into(), path.clone()));
    assert!(
        app.get_library_current()
            .detail
            .contains(text("Обложка с диска", "Local cover"))
    );
    assert!(
        state
            .poster_request(&app, "choose-poster", "3", || panic!())
            .is_none()
    );
    assert!(matches!(
        state.command(&app, "reset-poster", "3", "", "")?,
        Some(Request::ResetPoster {
            card: 3,
            revision: 3
        })
    ));
    state.event(&app, Event::Busy(false));

    // Alternative path: only reuse the downloaded artwork of a compatible match.
    data.provider = Provider::Tmdb;
    data.cards[5].custom_poster = None;
    data.cards[5].movie.as_mut().unwrap().poster_url.clear();
    state.snapshot(&app, data.clone());
    app.set_library_dialog(4);
    let Request::Lookup {
        ticket,
        card,
        revision,
        ..
    } = state.search(&app, "Solaris", "1972", "1")?
    else {
        panic!("expected TMDB search");
    };
    let movie = Movie {
        provider: Provider::Tmdb,
        title_ru: "Солярис".into(),
        title_en: "Solaris".into(),
        year: Some(1972),
        imdb: "tt0069293".into(),
        id: "593".into(),
        poster_url: "https://image.tmdb.org/t/p/w342/example.jpg".into(),
        ..Default::default()
    };
    let mut conflict = movie.clone();
    conflict.year = Some(2002);
    state.event(
        &app,
        Event::Results {
            ticket,
            card,
            revision,
            provider: Provider::Tmdb,
            result: Ok(vec![movie.clone(), conflict]),
        },
    );
    let candidate = app.get_library_candidates().row_data(0).unwrap();
    assert!(!candidate.can_use_poster);
    assert!(state.apply(&app, &candidate.id, true).is_err());
    state.event(&app, Event::Poster(movie.poster_url.clone(), path));
    let candidates = app.get_library_candidates();
    assert!(candidates.row_data(0).unwrap().can_use_poster);
    let conflict = candidates.row_data(1).unwrap();
    assert!(!conflict.can_use_poster);
    assert!(state.apply(&app, &conflict.id, true).is_err());
    capture(&app, "library-cover-only")?;
    assert!(matches!(
        state.command(&app, "apply-poster", &candidate.id, "", "")?,
        Some(Request::UsePoster { ticket: t, card: 3, revision: 3, movie: m })
            if t == ticket && *m == movie
    ));
    assert!(state.apply(&app, &candidate.id, true).is_err());
    data.cards[5].movie.as_mut().unwrap().poster_url = movie.poster_url;
    data.cards[5].revision += 1;
    state.snapshot(&app, data);
    let current = app.get_library_current();
    assert_eq!(current.description.as_str(), summary);
    assert_eq!(current.source.as_str(), source(Provider::Kinopoisk));
    assert_eq!(current.poster.size().width, 12);
    assert!(current.detail.contains("TMDB"));
    app.hide()?;
    Ok(())
}

#[test]
fn comparison_keeps_each_language_and_rejects_stale_results() -> Result<()> {
    let app = example_app()?;
    let mut state = Library::default();
    let mut data = snapshot();
    let mut movie = data.cards[0].movie.clone().unwrap();
    movie.provider = Provider::Kinopoisk;
    movie.id = "456".into();
    movie.overview_ru =
        "Новый смотритель приезжает на маяк. У его напарника свои правила жизни на острове.".into();
    movie.overview_en.clear();
    state.snapshot(&app, data.clone());
    state.command(&app, "select", "8", "", "")?;
    app.set_library_details(true);
    app.set_library_compare(true);
    app.set_library_dialog(3);
    capture(&app, "library-lookup")?;
    app.set_library_dialog(4);
    assert!(
        state
            .search(&app, "The Lighthouse", "invalid", "compare")
            .is_err()
    );
    app.set_library_kp(false);
    let restricted = state.search(&app, "The Lighthouse", "2019", "compare")?;
    assert!(
        matches!(restricted, Request::Lookup { providers, .. } if providers == [Provider::Tmdb])
    );
    let missing = app.get_library_candidates().row_data(1).unwrap();
    assert!(!missing.selectable);
    assert_eq!(missing.title.as_str(), text("Нет ключа", "No API key"));
    app.set_library_kp(true);
    let request = state.search(&app, "The Lighthouse", "2019", "compare")?;
    let Request::Lookup {
        ticket,
        card,
        revision,
        providers,
        ..
    } = request
    else {
        panic!("expected a comparison");
    };
    assert_eq!(providers, [Provider::Tmdb, Provider::Kinopoisk]);
    let response = |provider, result| Event::Results {
        ticket,
        card,
        revision,
        provider,
        result,
    };
    state.event(&app, response(Provider::Kinopoisk, Ok(vec![movie.clone()])));
    state.event(
        &app,
        response(
            Provider::Tmdb,
            Ok(vec![data.cards[0].movie.clone().unwrap()]),
        ),
    );
    capture(&app, "library-compare")?;
    state.event(&app, response(Provider::Tmdb, Err("Quota exceeded".into())));
    state.command(&app, "language", "en", "", "")?;
    let results = app.get_library_candidates();
    assert_eq!(results.row_count(), 2);
    let other = results.row_data(0).unwrap();
    assert!(!other.selectable);
    assert_eq!(other.title.as_str(), "Quota exceeded");
    let first = results.row_data(1).unwrap();
    assert!(first.selectable && first.has_ru && !first.has_en);
    assert!(first.description.is_empty());
    assert!(state.apply(&app, &other.id, false).is_err());
    state.command(&app, "language", "ru", "", "")?;
    assert_eq!(
        app.get_library_candidates()
            .row_data(1)
            .unwrap()
            .description
            .as_str(),
        movie.overview_ru
    );
    let request = state.apply(&app, &first.id, false)?;
    assert!(
        matches!(request, Request::Apply { card: 8, revision: 3, movie: chosen } if *chosen == movie)
    );
    state.search(&app, "Another", "", "1")?;
    state.event(&app, response(Provider::Tmdb, Ok(vec![movie.clone()])));
    assert!(!app.get_library_candidates().row_data(0).unwrap().selectable);
    let cancel = state.command(&app, "clear-candidates", "", "", "")?;
    assert!(matches!(cancel, Some(Request::CancelLookup(t)) if t != ticket));
    state.search(&app, "Another", "", "2")?;
    state.command(&app, "remove-key", "2", "", "")?;
    assert_eq!(app.get_library_candidates().row_count(), 0);
    state.search(&app, "Another", "", "1")?;
    state.command(&app, "provider", "0", "", "")?;
    assert_eq!(app.get_library_candidates().row_count(), 0);
    state.search(&app, "Another", "", "1")?;
    data.cards.remove(0);
    state.snapshot(&app, data);
    state.event(&app, response(Provider::Kinopoisk, Ok(vec![movie])));
    assert!(app.get_library_current().id.is_empty());
    assert!(!app.get_library_details());
    assert_eq!(app.get_library_files().row_count(), 0);
    assert_eq!(app.get_library_candidates().row_count(), 0);
    assert!(state.apply(&app, &first.id, false).is_err());
    app.hide()?;
    Ok(())
}
