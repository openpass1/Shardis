use super::*;
use stratum_core::Queue;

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

    slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
        renderer_name: Some("software".into()),
        mock_time: true,
        threading: false,
    })))
    .unwrap();
    let app = App::new()?;
    slint::select_bundled_translation("ru").unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    bind(&app, tx);
    app.set_running_engine(prefs.engine);
    app.set_prefs(prefs);
    app.set_counts(view::model(vec![0; 6]));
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
                detail: "Документальный · 52 мин".into(),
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
    click(&app, 270., 120.);
    assert!(app.get_library_open() && !app.get_library_details());
    assert_eq!(app.get_library_query(), "Маяк");
    assert_eq!(app.get_library_filter(), 1);
    assert_eq!(app.get_library_order(), 2);
    assert_eq!(app.get_library_current().id, selected);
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
    app.window().set_size(LogicalSize::new(930., 600.));
    capture(&app, "library-full-compact")?;
    app.invoke_library_back();
    assert!(app.get_library_open() && !app.get_library_details());
    assert_eq!(app.get_library_query(), "Маяк");
    Ok(())
}
