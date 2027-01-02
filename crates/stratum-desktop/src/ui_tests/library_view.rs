use super::*;
use slint::platform::{Key, WindowEvent};
use stratum_core::Queue;

fn test_app() -> Result<App> {
    slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
        renderer_name: Some("software".into()),
        mock_time: true,
        threading: false,
    })))
    .unwrap();
    let app = App::new()?;
    slint::select_bundled_translation("ru").unwrap();
    app.set_counts(view::model(vec![0; 6]));
    Ok(app)
}

#[test]
fn clearing_the_library_from_settings_requires_confirmation_and_keeps_the_draft() -> Result<()> {
    let app = test_app()?;
    let prefs = Options {
        motion: false,
        ..view::prefs(&stratum_core::Settings::default())
    };
    app.set_running_engine(prefs.engine);
    app.set_prefs(prefs.clone());
    let (tx, actions) = std::sync::mpsc::channel();
    app.on_library_action(move |name, a, b, c| tx.send((name, a, b, c)).unwrap());
    app.show()?;
    app.window().set_size(LogicalSize::new(930., 600.));
    let settings = || -> Result<()> {
        app.invoke_show_settings();
        app.window().take_snapshot()?;
        click(&app, 685., 128.);
        Ok(())
    };
    let ask = || click(&app, 280., 435.);
    let confirm = || click(&app, 648., 427.);

    // The global settings work before the first visit to the library.
    settings()?;
    app.set_library_busy(true);
    capture(&app, "library-clear-busy")?;
    ask();
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 0);
    app.set_library_busy(false);
    settings()?;
    click(&app, 590., 278.);
    let draft = app.get_draft();
    assert!(draft.library_full);
    ask();
    capture(&app, "library-settings-clear")?;
    ask(); // A second click at the original position must not confirm.
    click(&app, 490., 427.);
    assert_eq!(app.get_modal(), 4);
    assert_eq!(app.get_draft(), draft);
    ask();
    slint::select_bundled_translation("en").unwrap();
    capture(&app, "library-settings-clear-en")?;
    slint::select_bundled_translation("ru").unwrap();
    app.invoke_cancel(); // Esc returns to the same settings tab.
    assert_eq!(app.get_modal(), 4);
    assert_eq!(app.get_library_dialog(), 0);
    assert!(!app.get_library_open());
    assert!(actions.try_recv().is_err());

    // A scan can start while the confirmation is visible.
    ask();
    app.set_library_busy(true);
    confirm();
    assert!(actions.try_recv().is_err());
    app.set_library_busy(false);
    confirm();
    let (name, a, b, c) = actions.try_recv()?;
    assert_eq!(name, "clear");
    assert!(a.is_empty() && b.is_empty() && c.is_empty());
    assert_eq!(app.get_modal(), 4);
    assert_eq!(app.get_draft(), draft);
    assert_eq!(app.get_prefs(), prefs);
    app.set_library_status("Медиатека очищена".into());
    capture(&app, "library-settings-cleared")?;
    confirm();
    assert!(actions.try_recv().is_err());
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 0);
    assert_eq!(app.get_prefs(), prefs);
    Ok(())
}

fn check_poster_edges(app: &App) -> Result<()> {
    use slint::{Rgb8Pixel, SharedPixelBuffer};

    // Both ends of a wide or tall poster must survive in the full view.
    let original = app.get_library_current();
    let edges = [Rgb8Pixel::new(251, 11, 101), Rgb8Pixel::new(8, 201, 97)];
    for (width, height) in [(120, 35), (45, 140)] {
        let mut pixels = SharedPixelBuffer::new(width, height);
        for (i, pixel) in pixels.make_mut_slice().iter_mut().enumerate() {
            let position = if width > height {
                i % width as usize
            } else {
                i / width as usize
            };
            if position < 5 {
                *pixel = edges[0];
            } else if position >= width.max(height) as usize - 5 {
                *pixel = edges[1];
            }
        }
        app.set_library_current(LibraryCard {
            poster: slint::Image::from_rgb8(pixels),
            ..original.clone()
        });
        let screen = app.window().take_snapshot()?;
        for edge in edges {
            assert!(
                screen
                    .as_slice()
                    .iter()
                    .any(|p| (p.r, p.g, p.b) == (edge.r, edge.g, edge.b)),
                "clipped poster edge at {width}×{height}"
            );
        }
    }
    app.set_library_current(original);
    Ok(())
}

fn demo_ratings(english: bool) -> slint::ModelRc<LibraryRating> {
    let rows = if english {
        [
            ("Kinopoisk", "7.9", "1,059,149 votes"),
            ("IMDb", "7.8", "444,745 votes"),
            ("TMDB", "8.4", "8,084 votes"),
        ]
    } else {
        [
            ("Кинопоиск", "7,9", "1 059 149 голосов"),
            ("IMDb", "7,8", "444 745 голосов"),
            ("TMDB", "8,4", "8 084 голоса"),
        ]
    };
    view::model(
        rows.map(|(source, value, votes)| LibraryRating {
            source: source.into(),
            value: value.into(),
            votes: votes.into(),
        })
        .into(),
    )
}

fn check_recording_badge(app: &App) -> Result<()> {
    // A cached diagnostic number must disappear immediately on stop, even
    // before the next library snapshot. Ignore the sidebar recording button.
    let badge = || -> Result<_> {
        slint::platform::update_timers_and_animations();
        let screen = app.window().take_snapshot()?;
        Ok(screen
            .as_slice()
            .chunks_exact(screen.width() as usize)
            .skip(135)
            .take(215)
            .flat_map(|line| line[520..1140].iter().copied())
            .collect::<Vec<_>>())
    };
    let off = badge()?;
    app.set_recording(true);
    assert!(badge()? != off, "diagnostic number did not appear");
    capture(app, "library-ratings-full-ru")?;
    app.set_recording(false);
    assert!(badge()? == off, "diagnostic number remained on the card");
    Ok(())
}

fn english_card(app: &App, filename: &str) -> Result<()> {
    let original = app.get_library_current();
    slint::select_bundled_translation("en").unwrap();
    app.set_library_en(true);
    app.set_library_current(LibraryCard {
        title: original.original.clone(),
        detail: "Documentary · 52 min\nCanada, United States, Norway".into(),
        description: "As polar night falls on a northern island, the keepers prepare the lighthouse for winter and wait for the last ship of the season.".into(),
        has_en: true,
        ratings: demo_ratings(true),
        poster_note: "The poster service is unavailable. Retrying in 15 minutes.".into(),
        ..original.clone()
    });
    capture(app, filename)?;
    app.set_library_current(original);
    app.set_library_en(false);
    slint::select_bundled_translation("ru").unwrap();
    Ok(())
}

#[test]
fn library_detail_layout() -> Result<()> {
    let profile = tempfile::tempdir()?;
    let database = profile.path().join("queue.sqlite");
    // A profile created before this preference existed opens in the side-panel mode.
    Queue::open(&database)?;
    rusqlite::Connection::open(&database)?.execute(
        "UPDATE profile SET settings = json_remove(settings, '$.library_full')",
        [],
    )?;
    let mut prefs = view::prefs(Queue::open(&database)?.settings());
    assert!(!prefs.library_full);
    prefs.folder = profile.path().to_string_lossy().as_ref().into();
    prefs.motion = false;
    prefs.theme = 1;

    let app = test_app()?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    bind(&app, tx);
    app.set_running_engine(prefs.engine);
    app.set_prefs(prefs);
    app.show()?;
    app.window().set_size(LogicalSize::new(1240., 762.));

    // From the transfer list, the library has its own tab. Cancel discards the draft.
    app.invoke_show_settings();
    app.window().take_snapshot()?;
    click(&app, 840., 210.);
    capture(&app, "library-settings-default")?;
    click(&app, 750., 350.);
    assert!(app.get_draft().library_full);
    app.invoke_cancel();
    assert!(!app.get_prefs().library_full);

    app.set_library_open(true);
    app.set_library_source(6);
    app.set_library_query("Маяк".into());
    app.set_library_filter(1);
    app.set_library_order(2);
    app.set_library_total(36);
    app.set_library_cards(view::model(
        (1..=36)
            .map(|id| LibraryCard {
                id: id.to_string().into(),
                title: format!("Маяк · серия {id}").into(),
                year: "2024".into(),
                available: true,
                unresolved: true,
                ..Default::default()
            })
            .collect(),
    ));
    let weak = app.as_weak();
    app.on_library_action(move |action, id, _, _| {
        if action == "select" {
            let app = weak.unwrap();
            let card = app.get_library_cards().iter().find(|c| c.id == id).unwrap();
            app.set_library_current(LibraryCard {
                original: "The Lighthouse".into(),
                source: "NFO".into(),
                can_retry_poster: true,
                poster_service: "Fanart.tv".into(),
                detail: "Документальный · 52 мин\nКанада, США, Норвегия".into(),
                ratings: demo_ratings(false),
                diagnostic: "4821".into(),
                poster_note: "Сервис постеров недоступен. Повтор через 15 мин.".into(),
                has_ru: true,
                description: "На северном острове наступает полярная ночь. Смотрителям предстоит подготовить маяк к зиме и встретить последний корабль до весны.".into(),
                ..card
            });
            app.set_library_files(view::model(vec![LibraryFile {
                name: format!("Lighthouse.S01E{id}.1080p.mkv").into(),
                folder: "D:/Movies".into(),
                available: true,
                detail: "1080p · 2,8 ГБ".into(),
                ..Default::default()
            }]));
        }
    });

    // From the library toolbar the same settings open directly on this tab.
    app.window().take_snapshot()?;
    click(&app, 1180., 38.);
    assert_eq!(app.get_modal(), 4);
    assert!(!app.get_draft().library_full);
    click(&app, 750., 350.);
    capture(&app, "library-settings")?;
    assert!(app.get_draft().library_full);
    assert!(!app.get_prefs().library_full);
    click(&app, 840., 600.);
    let Command::Save(saved) = rx.try_recv()? else {
        panic!("missing library layout preference");
    };
    Queue::open(&database)?.apply(0, Input::Configure(view::settings(saved)?))?;
    app.set_prefs(view::prefs(Queue::open(&database)?.settings()));
    assert!(app.get_prefs().library_full);
    app.set_pending_action(false);
    app.invoke_cancel();

    // Activate a movie below the first row and check the same tile after returning.
    app.window().take_snapshot()?;
    app.window()
        .dispatch_event(slint::platform::WindowEvent::PointerScrolled {
            position: slint::LogicalPosition::new(275., 300.),
            delta_x: 0.,
            delta_y: -320.,
        });
    i_slint_backend_testing::testing_backend::mock_elapsed_time(350);
    slint::platform::update_timers_and_animations();
    click(&app, 274., 269.);
    assert!(app.get_library_details());
    let selected = app.get_library_current().id;
    assert!(!selected.is_empty() && selected != "1");
    capture(&app, "library-full")?;
    check_recording_badge(&app)?;
    english_card(&app, "library-ratings-full-en")?;
    check_poster_edges(&app)?;
    app.window().dispatch_event(WindowEvent::PointerMoved {
        position: slint::LogicalPosition::new(270., 120.),
    });
    capture(&app, "library-back-hover")?;
    click(&app, 224., 120.);
    assert!(app.get_library_open() && !app.get_library_details());
    assert_eq!(app.get_library_query(), "Маяк");
    assert_eq!(app.get_library_filter(), 1);
    assert_eq!(app.get_library_order(), 2);
    assert_eq!(app.get_library_current().id, selected);

    // Enter reopens the selected tile and gives keyboard focus to Back.
    let enter = || {
        app.window().dispatch_event(WindowEvent::KeyPressed {
            text: Key::Return.into(),
        });
        app.window().dispatch_event(WindowEvent::KeyReleased {
            text: Key::Return.into(),
        });
        slint::platform::update_timers_and_animations();
    };
    enter();
    assert!(app.get_library_details());
    assert_eq!(app.get_library_current().id, selected);
    capture(&app, "library-back-focus")?;
    enter();
    assert!(app.get_library_open() && !app.get_library_details());
    click(&app, 274., 269.);
    assert_eq!(app.get_library_current().id, selected);

    // Apply the other mode to the open card. Narrow windows still use Back and Esc.
    click(&app, 1180., 38.);
    click(&app, 480., 350.);
    click(&app, 840., 600.);
    let Command::Save(saved) = rx.try_recv()? else {
        panic!("missing panel preference");
    };
    assert!(!saved.library_full);
    app.set_prefs(saved);
    app.set_pending_action(false);
    app.invoke_cancel();
    assert!(app.get_library_details());
    assert_eq!(app.get_library_current().id, selected);
    capture(&app, "library-panel")?;
    english_card(&app, "library-ratings-panel-en")?;
    app.window().set_size(LogicalSize::new(930., 600.));
    app.set_library_source(4);
    capture(&app, "library-full-compact")?;
    app.invoke_library_back();
    assert!(app.get_library_open() && !app.get_library_details());
    assert_eq!(app.get_library_query(), "Маяк");
    Ok(())
}
