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
    assert!(!options(app)?.v2);
    app.set_create_v2(true);
    app.set_create_piece(9);
    assert!(options(app)?.v2);
    app.set_create_piece(10);
    assert!(options(app).is_err());
    app.set_create_piece(0);
    app.set_create_v2(false);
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
    seed_dialog(app, &state, home.path())?;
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

fn next_command(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<crate::service::Command>,
) -> crate::service::Command {
    let until = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(command) = rx.try_recv() {
            return command;
        }
        assert!(std::time::Instant::now() < until);
        thread::sleep(Duration::from_millis(5));
    }
}

fn seed_dialog(app: &App, state: &Rc<RefCell<Dialog>>, home: &std::path::Path) -> Result<()> {
    use crate::service::Command;
    use shardis::engine::Engine;
    use stratum_core::Queue;

    let profile = home.join("profile");
    std::fs::create_dir(&profile)?;
    let db = Queue::open(profile.join("queue.sqlite"))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let engine = runtime.block_on(Engine::open(db, &profile))?;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    state.borrow_mut().channel = Some(tx);

    click(app, 486., 535.);
    assert_eq!(app.get_modal(), original::MODAL);
    assert!(!app.get_origin_path().is_empty());
    assert!(!app.get_origin_ready());
    assert!(rx.try_recv().is_err());
    capture(app, "original-unchecked")?;
    app.invoke_creator("seed".into());
    assert!(rx.try_recv().is_err());
    app.invoke_creator("check".into());
    let Command::OriginalContext(reply) = next_command(&mut rx) else {
        panic!("unexpected registration before approval");
    };
    assert!(reply.send(engine.original_context()).is_ok());
    wait(app);
    assert!(app.get_origin_ready(), "{}", app.get_create_error());
    capture(app, "original-checked")?;
    assert!(rx.try_recv().is_err());
    assert!(engine.queue.entries().is_empty());

    // Changing the source consumes the previous proof. Neither a stale
    // button event nor closing the dialog may send a register command.
    state.borrow_mut().choose_original(app, home.to_owned())?;
    assert!(!app.get_origin_ready());
    app.invoke_creator("seed".into());
    assert!(rx.try_recv().is_err());
    assert!(!app.get_create_error().is_empty());
    capture(app, "original-changed")?;
    state
        .borrow_mut()
        .choose_original(app, home.join("Исходники"))?;
    app.invoke_creator("check".into());
    let Command::OriginalContext(reply) = next_command(&mut rx) else {
        panic!("expected a second local check");
    };
    assert!(reply.send(engine.original_context()).is_ok());
    wait(app);
    assert!(app.get_origin_ready());
    capture(app, "original-confirm")?;
    click(app, 700., 535.);
    assert!(app.get_origin_committing());
    let Command::SeedOriginal(checked, reply) = next_command(&mut rx) else {
        panic!("missing one-time consent");
    };
    assert_eq!(checked.key().len(), 40);
    app.invoke_creator("seed".into());
    app.invoke_cancel();
    assert_eq!(app.get_modal(), original::MODAL);
    assert!(rx.try_recv().is_err());
    // The real service is covered by engine::tests::original. This view
    // test only acknowledges its message, without creating a network task.
    assert!(reply.send(Ok(())).is_ok());
    wait(app);
    assert_eq!(app.get_modal(), 0);
    assert!(!app.get_origin_ready());
    assert!(app.get_origin_path().is_empty());
    assert!(rx.try_recv().is_err());
    Ok(())
}
