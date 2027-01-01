use super::{App, ImportRow, MODAL, bind_profiles, tests::wait_for_scan};
use crate::{
    ui_tests::{capture, click},
    view,
};
use anyhow::Result;
use i_slint_backend_testing::{TestingBackend, TestingBackendOptions};
use slint::{
    ComponentHandle, LogicalSize, Model,
    platform::{Key, WindowEvent},
};
use std::{fs, path::Path};

// 28 rows, deliberately more than the viewport. The second row lacks a
// hash, the third is unfinished and the fourth repeats the first torrent.
fn classic(profile: &Path) -> Result<()> {
    fs::create_dir(profile)?;
    let mut resume = vec![b'd'];
    for i in 0..28 {
        let name = format!("{i:02}.torrent");
        let id = if i == 3 { 0 } else { i };
        let data = format!(
            "d4:infod6:lengthi1e4:name2:{id:02}12:piece lengthi16384e6:pieces20:12345678901234567890ee"
        );
        resume.extend(format!("{}:{name}d", name.len()).bytes());
        if i != 1 {
            resume.extend_from_slice(b"4:info20:");
            resume.extend(shardis_engine::metainfo::TorrentFile::parse(data.as_bytes())?.hash);
        }
        fs::write(profile.join(name), data)?;
        let path = profile.parent().unwrap().join(if i == 2 {
            "unfinished.!ut".to_string()
        } else {
            format!("Файл {i:02}.bin")
        });
        let path = path.to_str().unwrap();
        resume.extend(format!("4:path{}:{path}e", path.len()).bytes());
    }
    resume.push(b'e');
    fs::write(profile.join("resume.dat"), resume)?;
    Ok(())
}

fn ctrl(app: &App, key: &str) {
    for event in [
        WindowEvent::KeyPressed {
            text: Key::Control.into(),
        },
        WindowEvent::KeyPressed { text: key.into() },
        WindowEvent::KeyReleased { text: key.into() },
        WindowEvent::KeyReleased {
            text: Key::Control.into(),
        },
    ] {
        app.window().dispatch_event(event);
    }
    slint::platform::update_timers_and_animations();
}

fn press(app: &App, key: Key) {
    app.window()
        .dispatch_event(WindowEvent::KeyPressed { text: key.into() });
    app.window()
        .dispatch_event(WindowEvent::KeyReleased { text: key.into() });
    slint::platform::update_timers_and_animations();
}

// Exercise the controls after the worker has returned. This callback
// records UI requests without starting verification or touching the queue.
fn verified_controls(app: &App, mut rows: Vec<ImportRow>) {
    let (tx, rx) = std::sync::mpsc::channel();
    app.on_import_command(move |command, _| tx.send(command).unwrap());
    app.set_modal(MODAL);
    app.set_import_client(1);
    rows[0].available = false;
    rows[0].has_message = true;
    rows[0].detail = "Already added".into();
    for row in &mut rows {
        row.selected = row.available;
        row.verified = row.selected;
    }
    app.set_import_rows(view::model(rows));
    app.set_import_available(24);
    app.set_import_count(24);
    app.set_import_ready(24);
    click(app, 77., 228.); // Already added, checkbox disabled
    click(app, 95., 151.); // All available rows are already selected
    click(app, 785., 537.);
    assert_eq!(rx.try_recv().unwrap(), "commit");
    app.set_import_ready(23);
    click(app, 785., 537.); // One unchecked result disables Import
    click(app, 187., 151.);
    assert_eq!(rx.try_recv().unwrap(), "none");
    app.set_import_count(0);
    app.set_import_ready(0);
    click(app, 187., 151.); // Nothing to deselect
    assert!(rx.try_recv().is_err());
    for work in [2, 3] {
        app.set_import_work(work);
        click(app, 95., 151.); // Selection locked while processing.
        click(app, 131., 537.);
        click(app, 264., 537.);
        assert_eq!(rx.try_recv().unwrap(), "pause");
        assert_eq!(rx.try_recv().unwrap(), "cancel");
        assert!(rx.try_recv().is_err());
    }
    app.set_import_work(0);
}

#[test]
fn import_buttons_shortcuts_and_copy() -> Result<()> {
    // Rust-side messages and the Slint catalog have to use the same
    // language. Run English in a child to leave other tests in Russian.
    const ENGLISH: &str = "SHARDIS_TEST_IMPORT_ENGLISH";
    let language = if std::env::var_os(ENGLISH).is_some() {
        crate::i18n::init(stratum_core::Language::English);
        "en"
    } else {
        let result = std::process::Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .env(ENGLISH, "1")
            .status()?;
        assert!(result.success());
        "ru"
    };
    slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
        renderer_name: Some("software".into()),
        mock_time: true,
        threading: false,
    })))
    .unwrap();
    let app = App::new()?;
    slint::select_bundled_translation(language).unwrap();
    let mut prefs = view::prefs(&stratum_core::Settings::default());
    prefs.seed = true;
    prefs.motion = false;
    app.set_running_engine(prefs.engine);
    app.set_prefs(prefs);
    app.set_counts(view::model(vec![0; 6]));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let home = tempfile::tempdir()?;
    let qb = home.path().join("qBittorrent");
    let ut = home.path().join("uTorrent");
    classic(&ut)?;
    bind_profiles(&app, tx, [Some(qb.clone()), Some(ut), None]);
    app.show()?;
    app.set_modal(1);
    app.invoke_import_command("open".into(), 0);
    assert_eq!(app.get_modal(), MODAL);
    wait_for_scan(&app);
    assert_eq!(app.get_import_rows().row_count(), 28);
    assert_eq!(app.get_import_available(), 25);
    assert_eq!(app.get_import_count(), 0);
    let rows = app.get_import_rows().iter().collect::<Vec<_>>();
    let reason = &rows[1];
    assert!(reason.has_message && !reason.available && !reason.detail.is_empty());
    assert_eq!(reason.detail.is_ascii(), language == "en");
    assert!(reason.detail.contains("resume.dat"));

    // Click through the rendered Slint tree at the minimum logical window
    // size. The last row is never instantiated by ListView during this test.
    for scale_factor in [1., 2., 1.5] {
        // The testing adapter stores set_size at scale 1. Supply its physical
        // buffer size, then the matching logical resize as a real backend does.
        let size = LogicalSize::new(930., 600.);
        app.window().set_size(size.to_physical(scale_factor));
        app.window()
            .dispatch_event(WindowEvent::ScaleFactorChanged { scale_factor });
        app.window().dispatch_event(WindowEvent::Resized { size });
        capture(&app, &format!("import-{language}-{scale_factor}"))?;
        click(&app, 95., 151.); // All
        assert_eq!(app.get_import_count(), 25);
        assert_eq!(app.get_import_ready(), 0);
        assert_eq!(app.get_import_work(), 0);
        for (i, row) in app.get_import_rows().iter().enumerate() {
            assert_eq!(row.selected, !(1..=3).contains(&i));
            assert!(!row.verified);
        }
        click(&app, 187., 151.); // Deselect all
        assert!(app.get_import_rows().iter().all(|row| !row.selected));
        assert_eq!(app.get_import_count(), 0);
    }

    // Backtab from the list visits the last enabled header button. Both
    // actions return focus to the list when they disable themselves.
    press(&app, Key::Backtab);
    press(&app, Key::Space);
    assert_eq!(app.get_import_count(), 25);
    press(&app, Key::Backtab);
    press(&app, Key::Return);
    assert_eq!(app.get_import_count(), 0);
    click(&app, 77., 217.);
    assert_eq!(app.get_import_count(), 1);
    ctrl(&app, "a");
    assert_eq!(app.get_import_count(), 25);
    click(&app, 187., 151.);

    // A copyable path owns Ctrl+A. The row title gives focus to the list.
    for key in ["a", "ф"] {
        click(&app, 175., 217.);
        ctrl(&app, key);
        assert_eq!(app.get_import_count(), 0);
        click(&app, 175., 199.);
        ctrl(&app, key);
        assert_eq!(app.get_import_count(), 25);
        click(&app, 187., 151.);
    }
    click(&app, 829., 293.); // Copy the explanation on row 2.
    assert_eq!(app.get_import_count(), 0);
    click(&app, 95., 151.);
    assert_eq!(app.get_import_count(), 25);

    fs::create_dir_all(qb.join("BT_backup"))?;
    click(&app, 125., 110.);
    assert_eq!(app.get_import_client(), 0);
    assert_eq!(app.get_import_count(), 0);
    wait_for_scan(&app);
    assert_eq!(app.get_import_storage(), "BT_backup");
    assert_eq!(app.get_import_available(), 0);
    let empty = app.get_import_status();
    click(&app, 95., 151.);
    click(&app, 187., 151.);
    assert_eq!(app.get_import_status(), empty);
    click(&app, 790., 110.);
    capture(&app, &format!("import-empty-manual-{language}"))?;
    // Both stores now exist. Even a failed database scan must identify
    // the selected store and must not silently show an empty backup.
    fs::write(qb.join("torrents.db"), b"broken")?;
    click(&app, 835., 152.); // Auto, with manual setup still open.
    wait_for_scan(&app);
    assert_eq!(app.get_import_storage(), "torrents.db");
    assert_ne!(app.get_import_status(), empty);
    capture(&app, &format!("import-database-error-manual-{language}"))?;

    // Read the testing backend's clipboard through a local text field.
    click(&app, 235., 62.);
    assert_eq!(app.get_modal(), 1);
    ctrl(&app, "v");
    assert_eq!(app.get_magnet(), reason.detail);
    assert!(
        rx.try_recv().is_err(),
        "selection must not contact the queue"
    );
    let path = rows[0].path.clone();
    verified_controls(&app, rows);
    click(&app, 175., 217.);
    ctrl(&app, "ф");
    ctrl(&app, "с");
    app.set_magnet("".into());
    app.set_modal(1);
    slint::platform::update_timers_and_animations();
    ctrl(&app, "v");
    assert_eq!(app.get_magnet(), path);
    app.hide()?;
    Ok(())
}
