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
        provider: Provider::Tmdb,
        tmdb_key: true,
        kp_key: true,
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

fn tick() {
    i_slint_backend_testing::testing_backend::mock_elapsed_time(100);
    slint::platform::update_timers_and_animations();
}

fn example_app() -> Result<App> {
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
fn browsing_is_local_and_batch_excludes_newly_discovered_files() -> Result<()> {
    let app = example_app()?;
    let (tx, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let _timer = bind(&app, tx, rx);
    let action = |name: &str, a: &str| {
        app.invoke_library_action(name.into(), a.into(), "".into(), "".into())
    };
    action("open", "");
    assert!(matches!(requests.try_recv(), Ok(Request::Sync)));
    capture(&app, "library-empty")?;
    let mut data = snapshot();
    events.send(Event::Snapshot(data.clone()))?;
    tick();
    assert_eq!(app.get_library_total(), 8);
    // Exclude the matched, private, unavailable and undated movies.
    assert_eq!(app.get_library_missing(), 3);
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
        app.set_library_dialog(id);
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
    action("prepare-metadata", "");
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
    } = requests.try_recv()?
    else {
        panic!("expected a metadata request");
    };
    assert_eq!(provider, Provider::Tmdb);
    assert!(!single);
    assert_eq!(targets, [(7, 3), (2, 3), (1, 3)]);
    assert_eq!(app.get_library_missing(), 4);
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
    assert!(requests.try_recv().is_err());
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
            .search(&app, "The Lighthouse", "invalid", "3")
            .is_err()
    );
    app.set_library_kp(false);
    let restricted = state.search(&app, "The Lighthouse", "2019", "3")?;
    assert!(
        matches!(restricted, Request::Lookup { providers, .. } if providers == [Provider::Tmdb])
    );
    let missing = app.get_library_candidates().row_data(1).unwrap();
    assert!(!missing.selectable);
    assert_eq!(missing.title.as_str(), text("Нет ключа", "No API key"));
    app.set_library_kp(true);
    let request = state.search(&app, "The Lighthouse", "2019", "3")?;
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
    assert!(state.apply(&app, &other.id).is_err());
    state.command(&app, "language", "ru", "", "")?;
    assert_eq!(
        app.get_library_candidates()
            .row_data(1)
            .unwrap()
            .description
            .as_str(),
        movie.overview_ru
    );
    let request = state.apply(&app, &first.id)?;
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
    assert!(state.apply(&app, &first.id).is_err());
    app.hide()?;
    Ok(())
}
