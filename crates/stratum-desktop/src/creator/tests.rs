use super::*;
use crate::ui_tests::{capture, click};
use slint::Model;

#[test]
fn shortcut_includes_the_russian_keyboard_layout() {
    let n = PhysicalKey::Code(KeyCode::KeyN);
    for key in ["n", "N", "т"] {
        let key = Key::Character(key.into());
        assert!(shortcut(&key, n, ModifiersState::CONTROL));
        assert!(!shortcut(&key, n, ModifiersState::empty()));
        let extra = ModifiersState::CONTROL | ModifiersState::SHIFT;
        assert!(!shortcut(&key, n, extra));
    }
    let other = Key::Character("o".into());
    let o = PhysicalKey::Code(KeyCode::KeyO);
    assert!(!shortcut(&other, o, ModifiersState::CONTROL));
}

fn wait(app: &App) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while app.get_create_busy() {
        i_slint_backend_testing::testing_backend::mock_elapsed_time(120);
        slint::platform::update_timers_and_animations();
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(5));
    }
}

// Reuse the single Slint testing platform. Native pickers and the confirmation
// prompt are replaced by explicit temporary paths. Nothing enters the queue.
pub(crate) fn exercise(app: &App) -> Result<()> {
    use crate::ChoiceAction;

    let state = Rc::new(RefCell::new(Dialog::default()));
    bind_state(app, state.clone());
    assert_eq!(app.get_modal(), 1);
    app.set_magnet("magnet:?tr=private-marker".into());
    click(app, 300., 390.);
    assert_eq!(app.get_modal(), MODAL);
    assert!(app.get_magnet().is_empty());
    assert!(app.get_create_tracker().is_empty());
    assert_eq!(app.get_create_piece(), 0);
    capture(app, "create-compact")?;
    let home = tempfile::tempdir()?;
    let root = home.path().join("Исходники");
    std::fs::create_dir_all(root.join("a"))?;
    std::fs::write(root.join("a/one"), b"test")?;
    std::fs::write(root.join("omit"), b"skip")?;
    state
        .borrow_mut()
        .start(app, "Просмотр", move |p| scan(root, p))?;
    tick(app.as_weak(), state.clone());
    assert!(app.get_create_busy());
    wait(app);
    assert_eq!(selection::ids(app), [0, 1]);
    assert_eq!(app.get_choices().row_count(), 3);
    app.invoke_choose(ChoiceAction::Toggle, 2, false, false);
    assert_eq!(selection::ids(app), [0]);
    assert!(app.get_selection().contains("1 из 2"));
    app.set_create_piece(11);
    assert_eq!(options(app)?.piece_size, Some(16 * 1024 * 1024));
    app.set_create_tracker("https://tracker.example.org/announce?token=private".into());
    app.invoke_creator("save".into());
    assert!(!app.get_create_error().is_empty());
    assert!(!app.get_create_error().contains("private"));
    app.set_create_error("".into());
    assert!(!app.get_create_busy());
    app.set_create_tracker("https://tracker.example.org:443/announce".into());
    app.set_create_comment("Тест".into());
    app.set_create_piece(1);
    let settings = options(app)?;
    assert_eq!(settings.piece_size, Some(16 * 1024));
    assert_eq!(settings.tracker, "https://tracker.example.org/announce");
    capture(app, "create-files")?;
    let out = home.path().join("result.torrent");
    let src = state.borrow().source.clone().unwrap();
    state
        .borrow_mut()
        .save_at(app, src, selection::ids(app), settings, out.clone())?;
    tick(app.as_weak(), state.clone());
    app.invoke_choose(ChoiceAction::All, 0, false, false);
    assert_eq!(selection::ids(app), [0]);
    capture(app, "create-busy")?;
    wait(app);
    assert!(app.get_create_done(), "{}", app.get_create_error());
    assert!(app.get_create_status().contains("result.torrent"));
    assert!(app.get_create_error().is_empty());
    let bytes = std::fs::read(out)?;
    let meta = shardis_engine::metainfo::TorrentFile::parse(&bytes)?;
    assert_eq!(meta.info.files().len(), 1);
    assert!(meta.info.check_piece(0, b"test"));
    assert_eq!(meta.trackers.len(), 1);
    capture(app, "create-saved")?;
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 0);
    assert!(app.get_create_tracker().is_empty());
    assert!(app.get_create_comment().is_empty());
    assert!(selection::ids(app).is_empty());

    app.invoke_creator("open".into());
    state.borrow_mut().start(app, "Отмена", |p| {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !p.stop.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        anyhow::bail!("Отмена")
    })?;
    tick(app.as_weak(), state.clone());
    app.invoke_cancel();
    assert!(app.get_create_busy());
    wait(app);
    assert_eq!(app.get_modal(), 0);
    assert!(!app.get_create_busy());
    Ok(())
}
