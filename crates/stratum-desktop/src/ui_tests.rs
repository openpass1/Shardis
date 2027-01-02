use super::*;
use i_slint_backend_testing::{TestingBackend, TestingBackendOptions};
use shardis::metainfo::File;
use slint::{LogicalSize, Model};

mod library_view;

pub(super) fn capture(app: &impl ComponentHandle, name: &str) -> Result<()> {
    slint::platform::update_timers_and_animations();
    let buffer = app.window().take_snapshot()?;
    assert!(buffer.width() >= 930 && buffer.height() >= 600);
    if let Some(directory) = std::env::var_os("STRATUM_SCREENSHOTS") {
        let path = std::path::Path::new(&directory).join(format!("{name}.png"));
        let mut png = png::Encoder::new(
            std::fs::File::create(path)?,
            buffer.width(),
            buffer.height(),
        );
        png.set_color(png::ColorType::Rgba);
        png.set_depth(png::BitDepth::Eight);
        png.write_header()?.write_image_data(buffer.as_bytes())?;
    }
    Ok(())
}

pub(super) fn click(app: &App, x: f32, y: f32) {
    pointer(app, x, y, slint::platform::PointerEventButton::Left);
}

pub(super) fn right(app: &App, x: f32, y: f32) {
    pointer(app, x, y, slint::platform::PointerEventButton::Right);
}

fn pointer(app: &App, x: f32, y: f32, button: slint::platform::PointerEventButton) {
    use slint::platform::WindowEvent;
    let position = slint::LogicalPosition::new(x, y);
    for event in [
        WindowEvent::PointerMoved { position },
        WindowEvent::PointerPressed { position, button },
        WindowEvent::PointerReleased { position, button },
    ] {
        app.window().dispatch_event(event);
    }
    slint::platform::update_timers_and_animations();
}

pub(super) fn drag(app: &App, from: f32, to: f32) {
    use slint::platform::{PointerEventButton, WindowEvent};
    let button = PointerEventButton::Left;
    let at = |y| slint::LogicalPosition::new(280., y);
    for event in [
        WindowEvent::PointerMoved { position: at(from) },
        WindowEvent::PointerPressed {
            position: at(from),
            button,
        },
        WindowEvent::PointerMoved { position: at(to) },
        WindowEvent::PointerReleased {
            position: at(to),
            button,
        },
    ] {
        app.window().dispatch_event(event);
    }
    slint::platform::update_timers_and_animations();
    assert!(!app.get_dragging());
}

fn contrast(a: [u8; 3], b: [u8; 3]) -> f32 {
    let luminance = |rgb: [u8; 3]| {
        let [r, g, b] = rgb.map(|channel| {
            let c = f32::from(channel) / 255.;
            if c <= 0.04045 {
                c / 12.92
            } else {
                ((c + 0.055) / 1.055).powf(2.4)
            }
        });
        0.2126 * r + 0.7152 * g + 0.0722 * b
    };
    let a = luminance(a);
    let b = luminance(b);
    (a.max(b) + 0.05) / (a.min(b) + 0.05)
}

fn progress_tracks(app: &App) -> Result<()> {
    let prefs = app.get_prefs();
    let examples = [(0, 1), (59, 1), (100, 1), (50, 2)];
    let rows = examples.map(|(pct, state)| Row {
        key: pct.to_string().into(),
        state,
        progress: pct as f32 / 100.,
        percent: format!("{pct}%").into(),
        ..Default::default()
    });
    app.set_current(rows[1].clone());
    app.set_rows(view::model(rows.into()));
    for theme in [1, 2] {
        for accent in 0..5 {
            app.set_prefs(Options {
                theme,
                accent,
                ..prefs.clone()
            });
            slint::platform::update_timers_and_animations();
            let image = app.window().take_snapshot()?;
            let pixel = |x: usize, y: usize| {
                let p = image.as_slice()[y * image.width() as usize + x];
                [p.r, p.g, p.b]
            };
            // Locate the meter in the full row, excluding the icon and inspector.
            let ink = app.global::<Colors>().get_ink();
            let fill = [ink.red(), ink.green(), ink.blue()];
            let meter: Vec<_> = (320..930)
                .skip_while(|&x| pixel(x, 242) != fill)
                .take_while(|&x| pixel(x, 242) == fill)
                .collect();
            assert!(meter.len() > 35);
            assert!(meter.iter().all(|&x| pixel(x, 154) != fill));
            let filled = meter.iter().filter(|&&x| pixel(x, 198) == fill).count();
            let percent = 100 * filled / meter.len();
            assert!((55..=63).contains(&percent), "{theme}/{accent}: {percent}%");

            // The unfilled tail needs a visible boundary against selection, too.
            let x = meter[3 * meter.len() / 4];
            let track = pixel(x, 198);
            assert_eq!(track, pixel(x, 154));
            assert!(contrast(fill, track) >= 3.);
            assert!((193..198).any(|y| contrast(pixel(x, y), pixel(x, 190)) >= 3.));
            // Queued transfers use a translucent fill.
            assert!(contrast(pixel(meter[meter.len() / 4], 286), pixel(x, 286)) >= 3.);
        }
    }
    app.set_prefs(prefs);
    Ok(())
}

#[test]
fn desktop_views() -> Result<()> {
    slint::platform::set_platform(Box::new(TestingBackend::new(TestingBackendOptions {
        renderer_name: Some("software".into()),
        mock_time: true,
        threading: false,
    })))
    .unwrap();
    let app = App::new()?;
    slint::select_bundled_translation("en").unwrap();
    assert_eq!(app.get_add_title(), "Add torrent — Shardis");
    slint::select_bundled_translation("ru").unwrap();
    assert_eq!(app.get_add_title(), "Добавить торрент — Shardis");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    bind_documents(&app, tx.clone());
    bind(&app, tx.clone());
    let mut prefs = view::prefs(&stratum_core::Settings::default());
    assert_eq!(prefs.engine, EngineChoice::Shardis);
    // Exercise both alternatives starting from an existing libtorrent profile.
    prefs.engine = EngineChoice::Libtorrent;
    app.set_running_engine(prefs.engine);
    prefs.folder = r"C:\Downloads".into();
    prefs.card = true;
    prefs.motion = false;
    app.set_prefs(prefs.clone());
    app.set_active_upload(view::upload_label(
        stratum_core::UploadLimit::Auto.bytes_per_second(false),
    ));
    app.set_version(update::VERSION.into());
    app.set_counts(view::model(vec![0; 6]));
    app.set_space("186 ГБ".into());
    app.set_down("0 Б/с".into());
    app.set_up("0 Б/с".into());
    app.set_summary("Активных загрузок   0 из 1".into());
    app.show()?;
    app.window().set_size(LogicalSize::new(1240., 762.));
    capture(&app, "empty")?;
    click(&app, 245., 40.);
    assert_eq!(app.get_modal(), 1);
    capture(&app, "add")?;
    app.set_magnet("magnet:?tr=private-marker".into());
    app.invoke_cancel();
    assert!(app.get_magnet().is_empty());
    importer::tests::exercise(&app, tx)?;
    assert!(rx.try_recv().is_err());
    // Explorer must not replace the current preview or approve any download.
    app.set_modal(3);
    assert!(app.invoke_open_document("Один файл.torrent".into()));
    assert!(app.invoke_open_document("Второй.TORRENT".into()));
    app.invoke_next_document();
    assert_eq!(app.get_modal(), 3);
    assert!(rx.try_recv().is_err());
    let mut previous = app.get_preview_request();
    for file in ["Один файл.torrent", "Второй.TORRENT"] {
        app.invoke_cancel();
        assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
        app.set_pending_action(true);
        app.invoke_next_document();
        assert!(rx.try_recv().is_err());
        app.set_pending_action(false);
        app.invoke_next_document();
        assert_eq!(app.get_modal(), 2);
        let Ok(Command::Inspect(Source::File(path), request)) = rx.try_recv() else {
            panic!("expected preview");
        };
        assert_eq!(path, std::path::Path::new(file));
        assert_ne!(request, previous);
        previous = request;
    }
    app.invoke_cancel();
    assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
    assert!(!app.get_waiting_documents());
    let link = format!("magnet:?xt=urn:btih:{}", "ab".repeat(20));
    assert!(app.invoke_open_document(link.as_str().into()));
    app.invoke_next_document();
    assert_eq!(app.get_modal(), 1);
    assert_eq!(app.get_magnet().as_str(), link);
    app.invoke_cancel();
    assert!(rx.try_recv().is_err());
    progress_tracks(&app)?;
    let data = [
        (
            "Ubuntu 24.04.2 LTS",
            "5,9 ГБ",
            68,
            1,
            "24,8 МБ/с",
            "1,3 МБ/с",
            "1 м 17 с",
        ),
        ("Sintel · 4K", "8,1 ГБ", 34, 2, "—", "—", "—"),
        ("Fedora Workstation", "2,3 ГБ", 0, 2, "—", "—", "—"),
        ("Iceland · OpenStreetMap", "1,2 ГБ", 12, 2, "—", "—", "—"),
        ("Tears of Steel", "2,6 ГБ", 0, 2, "—", "—", "—"),
        ("Blender 4.3", "345 МБ", 100, 3, "—", "2,1 МБ/с", "—"),
        ("Debian 12.9 DVD", "3,7 ГБ", 100, 3, "—", "1,8 МБ/с", "—"),
        ("LibreOffice 25.2", "362 МБ", 12, 4, "—", "—", "—"),
    ];
    let rows: Vec<_> = data
        .into_iter()
        .enumerate()
        .map(|(i, (name, size, pct, state, down, up, eta))| Row {
            number: i as i32 + 1,
            key: i.to_string().into(),
            name: name.into(),
            size: size.into(),
            selected_size: size.into(),
            progress: pct as f32 / 100.,
            state,
            status: ["", "Загрузка", "В очереди", "Раздача", "Остановлено"][state as usize].into(),
            percent: format!("{pct}%").into(),
            down: down.into(),
            up: up.into(),
            eta: eta.into(),
            downloaded: [
                "4,0 ГБ", "2,8 ГБ", "0 Б", "147 МБ", "0 Б", "345 МБ", "3,7 ГБ", "43 МБ",
            ][i]
                .into(),
            path: prefs.folder.clone(),
            note: "Папка загрузки   ·   C:\\Downloads".into(),
            seeds: ["12 (158)", "—", "—", "—", "—", "0 (94)", "0 (27)", "—"][i].into(),
            peers: ["32 (86)", "—", "—", "—", "—", "9 (23)", "5 (—)", "—"][i].into(),
            file_count: 2,
            can_choose: true,
            magnet: "magnet:?xt=urn:btih:example".into(),
            stop: true,
            can_force: state != 3,
            raise: i > 0 && state == 2,
            lower: i < 4,
            ..Default::default()
        })
        .collect();
    app.set_current(rows[0].clone());
    assert!(table_rows::sync(&app, &rows, &rows[0]));
    app.set_rows(view::model(rows));
    app.set_history(view::model(
        (0..60)
            .map(|i| {
                let x = i as f32;
                Sample {
                    down: (0.71 + 0.12 * (x * 0.52).sin() + 0.09 * (x * 1.83).cos())
                        * (x / 10.).min(1.),
                    up: 0.14 + 0.07 * (x * 0.51).cos(),
                }
            })
            .collect(),
    ));
    app.set_pieces(view::model(
        (0..320)
            .map(|i| {
                if i % 17 == 0 {
                    0.5
                } else if (i * 37) % 31 < 21 {
                    1.0
                } else {
                    0.0
                }
            })
            .collect(),
    ));
    app.set_counts(view::model(vec![8, 1, 4, 2, 1, 0]));
    app.set_down("24,8 МБ/с".into());
    app.set_up("5,2 МБ/с".into());
    app.set_summary("Активных загрузок   1 из 1".into());
    capture(&app, "light")?;
    app.window().set_size(LogicalSize::new(1480., 762.));
    app.window().take_snapshot()?;
    click(&app, 1160., 115.);
    assert!(matches!(rx.try_recv(), Ok(Command::Sort(9))));
    app.set_sort_column(9);
    capture(&app, "remaining-hover")?;
    slint::select_bundled_translation("en").unwrap();
    capture(&app, "remaining-en")?;
    slint::select_bundled_translation("ru").unwrap();
    app.set_sort_column(0);
    app.window().set_size(LogicalSize::new(1240., 762.));
    app.window().take_snapshot()?;
    let first = app.get_current();
    click(&app, 620., 42.);
    assert!(matches!(rx.try_recv(),Ok(Command::Verify(key)) if key=="0"));
    click(&app, 330., 115.);
    assert!(matches!(rx.try_recv(), Ok(Command::Sort(1))));
    app.set_sort_column(1);
    drag(&app, 242., 154.);
    assert!(rx.try_recv().is_err());
    click(&app, 225., 115.);
    assert!(matches!(rx.try_recv(), Ok(Command::Sort(0))));
    app.set_sort_column(0);
    let original_pieces = app.get_pieces();
    app.set_lines(view::model(vec![Line {
        name: "peer from first row".into(),
        ..Default::default()
    }]));
    drag(&app, 242., 154.);
    assert_eq!(app.get_lines().row_count(), 0);
    assert_eq!(app.get_pieces().row_count(), 0);
    app.set_pieces(original_pieces);
    assert!(matches!(rx.try_recv(), Ok(Command::Select(k)) if k=="2"));
    assert!(
        matches!(rx.try_recv(),Ok(Command::Queue(Input::Reorder{key,target})) if key=="2" && target=="0")
    );
    app.set_current(first.clone());
    click(&app, 65., 41.);
    assert_eq!(app.get_modal(), 7);
    capture(&app, "about")?;
    click(&app, 620., 520.);
    assert_eq!(app.get_modal(), 10);
    assert_eq!(
        app.get_licenses().as_str(),
        include_str!("../../../THIRD_PARTY.txt")
    );
    capture(&app, "licenses")?;
    let top = app.window().take_snapshot()?;
    app.window()
        .dispatch_event(slint::platform::WindowEvent::PointerScrolled {
            position: slint::LogicalPosition::new(575., 305.),
            delta_x: 0.,
            delta_y: -250.,
        });
    i_slint_backend_testing::testing_backend::mock_elapsed_time(350);
    capture(&app, "licenses-scrolled")?;
    assert!(top.as_bytes() != app.window().take_snapshot()?.as_bytes());
    click(&app, 911., 600.);
    assert_eq!(app.get_modal(), 7);
    app.invoke_cancel();
    right(&app, 353., 198.);
    assert_eq!(app.get_menu(), 1);
    assert_eq!(app.get_current().key.as_str(), "1");
    assert!(matches!(rx.try_recv(),Ok(Command::Select(k)) if k=="1"));
    capture(&app, "menu")?;
    click(&app, 460., 290.);
    assert_eq!(app.get_menu(), 0);
    assert!(
        matches!(rx.try_recv(), Ok(Command::Queue(Input::SetForced{key,enabled:true})) if key=="1")
    );
    right(&app, 353., 198.);
    assert!(matches!(rx.try_recv(),Ok(Command::Select(k)) if k=="1"));
    let mut row = app.get_menu_row();
    row.forced = true;
    app.set_menu_row(row);
    click(&app, 460., 290.);
    assert!(
        matches!(rx.try_recv(), Ok(Command::Queue(Input::SetForced{key,enabled:false})) if key=="1")
    );
    right(&app, 353., 198.);
    assert!(matches!(rx.try_recv(),Ok(Command::Select(k)) if k=="1"));
    click(&app, 460., 646.);
    assert_eq!(app.get_modal(), 6);
    assert_eq!(app.get_remove_row().key.as_str(), "1");
    assert!(!app.get_with_files());
    use slint::platform::{Key as UiKey, WindowEvent as UiEvent};
    let press = |key: UiKey| {
        app.window()
            .dispatch_event(UiEvent::KeyPressed { text: key.into() });
        app.window()
            .dispatch_event(UiEvent::KeyReleased { text: key.into() });
    };
    // A held Enter must not confirm a newly opened removal dialog.
    app.window().dispatch_event(UiEvent::KeyPressRepeated {
        text: UiKey::Return.into(),
    });
    app.window().dispatch_event(UiEvent::KeyPressed {
        text: UiKey::Control.into(),
    });
    press(UiKey::Return);
    app.window().dispatch_event(UiEvent::KeyReleased {
        text: UiKey::Control.into(),
    });
    assert!(!app.get_pending_action());
    assert_eq!(app.get_modal(), 6);
    press(UiKey::Tab);
    press(UiKey::Return);
    assert_eq!(app.get_modal(), 0);
    assert!(rx.try_recv().is_err());
    right(&app, 353., 198.);
    assert!(matches!(rx.try_recv(),Ok(Command::Select(k)) if k=="1"));
    // A worker refresh during confirmation must not retarget deletion.
    assert!(delete_shortcut(&app, ModifiersState::SHIFT));
    assert!(app.get_with_files());
    assert_eq!(app.get_modal(), 6);
    capture(&app, "remove")?;
    app.set_current(first.clone());
    // Replace the selection as well as the details while confirmation is open.
    app.set_task_marks(TaskMarks::default());
    let rows: Vec<_> = app.get_rows().iter().collect();
    assert!(table_rows::sync(&app, &rows, &first));
    press(UiKey::Return);
    assert!(app.get_pending_action());
    assert!(matches!(rx.try_recv(), Ok(Command::Remove(k, true)) if k == "1"));
    press(UiKey::Return);
    app.invoke_action("remove".into());
    assert!(rx.try_recv().is_err());
    app.set_pending_action(false);
    app.invoke_cancel();
    assert!(delete_shortcut(&app, ModifiersState::empty()));
    assert!(!app.get_with_files());
    press(UiKey::Tab);
    press(UiKey::Backtab);
    press(UiKey::Return);
    assert!(matches!(rx.try_recv(), Ok(Command::Remove(k, false)) if k == "0"));
    app.set_pending_action(false);
    app.invoke_cancel();
    // Neither the native shortcut nor a key propagated into Slint may
    // operate on a torrent selected before opening the library.
    app.set_library_open(true);
    assert!(!delete_shortcut(&app, ModifiersState::empty()));
    assert!(!delete_shortcut(&app, ModifiersState::SHIFT));
    press(UiKey::Delete);
    app.window().dispatch_event(UiEvent::KeyPressed {
        text: UiKey::Control.into(),
    });
    for key in ["a", "s", "r", "e"] {
        app.window()
            .dispatch_event(UiEvent::KeyPressed { text: key.into() });
        app.window()
            .dispatch_event(UiEvent::KeyReleased { text: key.into() });
    }
    app.window().dispatch_event(UiEvent::KeyReleased {
        text: UiKey::Control.into(),
    });
    assert_eq!(app.get_modal(), 0);
    assert!(rx.try_recv().is_err());
    app.set_library_open(false);
    right(&app, 318., 115.);
    assert_eq!(app.get_menu(), 3);
    capture(&app, "columns")?;
    click(&app, 343., 350.);
    assert!(matches!(rx.try_recv(), Ok(Command::Column(6))));
    click(&app, 389., 445.);
    assert!(matches!(rx.try_recv(), Ok(Command::Column(-1))));
    assert_eq!(app.get_menu(), 0);
    let mut files = vec![Line {
        name: "Ubuntu 24.04.2 LTS.iso".into(),
        value: "Загрузка".into(),
        size: "5,9 ГБ".into(),
        progress: "68%".into(),
        file: true,
        selected: true,
        path: r"C:\Downloads\ubuntu.iso".into(),
        ..Default::default()
    }];
    for i in 1..16 {
        let missing = i == 1;
        files.push(Line {
            name: format!("Документация / Выпуск {i:02} · Руководство по настройке и использованию системы с дополнительными материалами.pdf").into(),
            id: if missing { 1 } else { i * 2 }, size:"14,2 МБ".into(),progress:"—".into(),file:true,selected:missing,missing,problem:missing,
            value:if missing {"Отсутствует"} else {"Пропущен"}.into(),
            ..Default::default()
        });
    }
    app.set_lines(view::model(files));
    app.set_tab(1);
    file_rows::sync(&app);
    capture(&app, "files")?;
    file_row_selection(&app, &mut rx)?;
    file_selection(&app, &mut rx)?;
    app.window().set_size(LogicalSize::new(930., 600.));
    capture(&app, "files-compact")?;
    app.window().set_size(LogicalSize::new(1240., 762.));
    slint::platform::update_timers_and_animations();
    right(&app, 329., 646.);
    assert_eq!(app.get_menu(), 2);
    capture(&app, "files-menu")?;
    assert!(!delete_shortcut(&app, ModifiersState::empty()));
    click(&app, 430., 619.);
    assert_eq!(app.get_modal(), 9);
    assert!(
        matches!(rx.try_recv(),Ok(Command::Locks(path,1)) if path.to_string_lossy()==r"C:\Downloads\ubuntu.iso")
    );
    assert!(app.get_scanning());
    app.set_scanning(false);
    app.set_lock_users(view::model(vec!["Проводник   ·   PID 4820".into()]));
    capture(&app, "locks")?;
    app.invoke_cancel();
    right(&app, 329., 676.);
    assert_eq!(app.get_menu(), 2);
    click(&app, 430., 653.);
    assert!(matches!(rx.try_recv(),Ok(Command::Repair(k,Some(1))) if k=="0"));
    app.set_tab(0);
    file_rows::sync(&app);
    assert!(app.get_file_marks().key.is_empty());
    click(&app, 419., 42.);
    assert!(matches!(rx.try_recv(),Ok(Command::Queue(Input::Stop(key))) if key=="0"));
    click(&app, 1180., 38.);
    assert_eq!(app.get_modal(), 4);
    assert_eq!(app.get_draft().limit, 1);
    capture(&app, "settings")?;
    preview_appearance(&app)?;
    assert!(rx.try_recv().is_err());
    app.invoke_show_settings();
    network_controls(&app, &mut rx)?;
    prefs.theme = 2;
    app.set_prefs(prefs);
    app.window().set_size(LogicalSize::new(982., 650.));
    capture(&app, "dark")?;
    assert!(!app.get_recording() && !app.get_has_logs());
    click(&app, 95., 585.);
    assert_eq!(app.get_modal(), 11);
    capture(&app, "monitor")?;
    click(&app, 664., 490.);
    click(&app, 664., 490.);
    assert!(matches!(rx.try_recv(), Ok(Command::Monitor(true))));
    assert!(rx.try_recv().is_err());
    app.set_monitor_busy(false);
    app.set_recording(true);
    app.set_has_logs(true);
    app.set_monitor_note("Идёт запись. Можно закрыть это окно и свернуть клиент в трей.".into());
    app.invoke_cancel();
    assert!(app.get_recording());
    click(&app, 95., 585.);
    capture(&app, "recording")?;
    click(&app, 310., 490.);
    assert!(matches!(rx.try_recv(), Ok(Command::ShowLog)));
    click(&app, 664., 490.);
    assert!(matches!(rx.try_recv(), Ok(Command::Monitor(false))));
    app.set_monitor_busy(false);
    app.set_recording(false);
    app.invoke_cancel();

    assert_eq!(app.get_version().as_str(), env!("CARGO_PKG_VERSION"));
    app.set_rules(TransferRules {
        key: "job".into(),
        name: "test".into(),
        ratio: 125,
        video: true,
        ..Default::default()
    });
    app.set_rule_files(view::model(vec![RuleFile {
        name: "video".into(),
        id: 3,
        high: true,
    }]));
    app.set_modal(15);
    for tab in 0..3 {
        app.set_rule_tab(tab);
        capture(&app, &format!("rules-{tab}"))?;
    }
    app.invoke_action("save-rules".into());
    app.invoke_action("save-rules".into());
    assert!(matches!(rx.try_recv(), Ok(Command::SaveRules(key, rules))
        if key == "job" && rules.video && rules.ratio_percent == 125 && rules.high == [3]));
    assert!(rx.try_recv().is_err());
    app.set_pending_action(false);
    app.invoke_cancel();
    click(&app, 99., 620.);
    assert_eq!(app.get_modal(), 5);
    assert!(app.get_installed_engines().contains(librqbit::version()));
    app.set_update_ready(true);
    app.set_available_version("1.0.1".into());
    app.set_update_text("Доступна версия 1.0.1 · Stable\nlibrqbit 9.1.0 → 9.1.1   ·   libtorrent 2.0.16 → 2.0.17\nПосле проверки SHA-256 клиент перезапустится и восстановит очередь.".into());
    capture(&app, "engine-update")?;
    app.set_waiting_documents(true);
    app.invoke_action("install".into());
    assert!(!app.get_updating());
    assert!(app.get_error_message().contains("Проводника"));
    assert!(rx.try_recv().is_err());
    app.set_waiting_documents(false);
    app.invoke_cancel();
    app.window().set_size(LogicalSize::new(930., 600.));
    capture(&app, "update-notice")?;
    // Opening the highlighted button is never permission to install.
    app.invoke_action("install".into());
    assert!(rx.try_recv().is_err());
    click(&app, 95., 570.);
    assert_eq!(app.get_modal(), 5);
    assert!(!app.get_updating());
    assert!(rx.try_recv().is_err());
    click(&app, 613., 466.);
    assert!(app.get_updating());
    assert!(matches!(rx.try_recv(), Ok(Command::Install(v)) if v == "1.0.1"));
    app.invoke_action("install".into());
    assert!(rx.try_recv().is_err());
    app.set_updating(false);
    app.window().set_size(LogicalSize::new(982., 650.));
    app.set_update_ready(false);
    app.set_update_text("Новых сборок для этого канала нет.".into());
    capture(&app, "updates")?;
    click(&app, 700., 209.);
    assert!(matches!(
        rx.try_recv(),
        Ok(Command::Channel(UpdateChannel::PreRelease))
    ));
    app.invoke_cancel();
    app.set_incoming("Файлы для проверки".into());
    app.set_folder(r"C:\Downloads".into());
    selection::Tree::new(
        &[
            File {
                name: "data.bin".into(),
                size: 2 * 1024 * 1024,
                id: 0,
            },
            File {
                name: "index.txt".into(),
                size: 1024,
                id: 2,
            },
        ],
        None,
    )
    .show(&app);
    app.invoke_choose(ChoiceAction::Toggle, 0, false, false);
    app.set_modal(8);
    app.set_conflict_root(r"C:\Downloads\Example".into());
    app.set_conflicts(view::model(vec!["index.txt".into()]));
    assert!(!delete_shortcut(&app, ModifiersState::SHIFT));
    capture(&app, "overwrite")?;
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 3);
    assert!(matches!(rx.try_recv(), Ok(Command::Decline)));
    app.set_modal(3);
    app.set_subfolder_name("Файлы для проверки".into());
    capture(&app, "choose-flat")?;
    click(&app, 138., 184.);
    assert!(app.get_subfolder());
    i_slint_backend_testing::testing_backend::mock_elapsed_time(350);
    capture(&app, "choose")?;
    app.invoke_action("confirm".into());
    assert!(matches!(rx.try_recv(),Ok(Command::Confirm(_,ids,true)) if ids==vec![2]));
    app.set_pending_action(false);
    app.set_modal(8);
    app.invoke_action("overwrite".into());
    app.invoke_action("overwrite".into());
    assert!(matches!(rx.try_recv(), Ok(Command::Overwrite)));
    assert!(rx.try_recv().is_err());
    app.set_modal(0);
    app.set_pending_action(false);
    let (events, actions) = std::sync::mpsc::channel();
    app.on_row_action(move |name, row, _| events.send((name, row.key)).unwrap());
    capture(&app, "compact")?;
    click(&app, 280., 198.);
    click(&app, 280., 198.);
    assert!(matches!(actions.try_recv(),Ok((name,key)) if name=="folder" && key=="1"));
    let failed = Row {
        key: "failed".into(),
        state: 5,
        note: "Ошибка проверки на диске".into(),
        ..first.clone()
    };
    app.set_tab(0);
    app.set_current(failed);
    capture(&app, "copy-error")?;
    click(&app, 860., 463.);
    assert!(matches!(actions.try_recv(),Ok((name,key)) if name=="copy-error" && key=="failed"));
    peer_examples(&app, first)?;
    app.hide()?;
    table_rows::tests::exercise()?;
    Ok(())
}

fn file_row_selection(
    app: &App,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Command>,
) -> Result<()> {
    use slint::platform::{Key as UiKey, WindowEvent as Event};

    let down = |key: UiKey| {
        app.window()
            .dispatch_event(Event::KeyPressed { text: key.into() })
    };
    let up = |key: UiKey| {
        app.window()
            .dispatch_event(Event::KeyReleased { text: key.into() })
    };
    let press = |key: UiKey| {
        down(key);
        up(key);
    };
    let marked = || {
        app.get_file_marks()
            .rows
            .iter()
            .filter(|m| m.marked)
            .map(|m| m.id)
            .collect::<Vec<_>>()
    };

    // The skipped rows have sparse IDs 4 and 6. A selection does not itself
    // change the download set or trigger a queue operation.
    click(app, 329., 706.);
    assert_eq!(marked(), [4]);
    down(UiKey::Control);
    click(app, 329., 732.);
    up(UiKey::Control);
    assert_eq!(marked(), [4, 6]);
    assert!(app.get_file_marks().can_download);
    assert!(!app.get_file_marks().can_skip);
    assert!(!app.get_lines().row_data(2).unwrap().selected);
    assert!(!delete_shortcut(app, ModifiersState::SHIFT));
    assert!(rx.try_recv().is_err());
    capture(app, "files-marked")?;
    right(app, 329., 706.);
    assert_eq!(marked(), [4, 6]);
    click(app, 430., 511.);
    assert!(matches!(
        rx.try_recv(),
        Ok(Command::SetFiles(key, ids, true)) if key == "0" && ids == [4, 6]
    ));
    app.invoke_set_files("0".into(), true);
    assert!(rx.try_recv().is_err());
    app.set_pending_action(false);

    click(app, 329., 646.);
    down(UiKey::Shift);
    click(app, 329., 706.);
    up(UiKey::Shift);
    assert_eq!(marked(), [0, 1, 4]);
    // All currently included files are highlighted. Never skip the last one.
    assert!(!app.get_file_marks().can_skip);
    app.invoke_set_files("0".into(), false);
    assert!(rx.try_recv().is_err());
    down(UiKey::Control);
    click(app, 329., 676.);
    press(UiKey::DownArrow);
    up(UiKey::Control);
    assert_eq!(marked(), [0, 4]);
    press(UiKey::Space);
    assert_eq!(marked(), [0]);
    assert!(app.get_file_marks().can_skip);
    let lines = app.get_lines();
    let mut last = lines.row_data(1).unwrap();
    last.empty_file = true;
    lines.set_row_data(1, last.clone());
    file_rows::sync(app);
    assert!(!app.get_file_marks().can_skip);
    last.empty_file = false;
    lines.set_row_data(1, last);
    file_rows::sync(app);
    assert!(app.get_file_marks().can_skip);
    click(app, 875., 575.);
    assert!(matches!(
        rx.try_recv(),
        Ok(Command::SetFiles(key, ids, false)) if key == "0" && ids == [0]
    ));
    app.set_pending_action(false);

    for letter in ["a", "ф"] {
        click(app, 329., 646.);
        down(UiKey::Control);
        app.window().dispatch_event(Event::KeyPressed {
            text: letter.into(),
        });
        app.window().dispatch_event(Event::KeyReleased {
            text: letter.into(),
        });
        up(UiKey::Control);
        assert_eq!(app.get_file_marks().count, 16);
    }
    press(UiKey::End);
    assert_eq!(marked(), [30]);
    press(UiKey::Home);
    press(UiKey::DownArrow);
    press(UiKey::DownArrow);
    down(UiKey::Shift);
    press(UiKey::DownArrow);
    up(UiKey::Shift);
    assert_eq!(marked(), [4, 6]);
    let mut lines: Vec<_> = app.get_lines().iter().collect();
    lines[0].progress = "71%".into();
    app.set_lines(view::model(lines));
    file_rows::sync(app);
    assert_eq!(marked(), [4, 6]);
    assert!(rx.try_recv().is_err());
    click(app, 690., 575.);
    assert!(matches!(
        rx.try_recv(),
        Ok(Command::SetFiles(key, ids, true)) if key == "0" && ids == [4, 6]
    ));
    app.set_pending_action(false);
    press(UiKey::Home);
    let current = app.get_current();
    app.set_current(Row {
        resume: true,
        ..current.clone()
    });
    file_rows::sync(app);
    assert!(app.get_file_marks().can_download);
    for original in [true, false] {
        app.set_current(Row {
            original,
            auditing: !original,
            ..current.clone()
        });
        file_rows::sync(app);
        assert!(!app.get_file_marks().can_download && !app.get_file_marks().can_skip);
        app.invoke_set_files("0".into(), false);
    }
    app.set_current(app.get_rows().row_data(1).unwrap());
    app.invoke_set_files("0".into(), true);
    file_rows::sync(app);
    assert_eq!(app.get_file_marks().count, 0);
    assert!(rx.try_recv().is_err());
    app.set_current(current);
    file_rows::sync(app);
    Ok(())
}

fn file_selection(app: &App, rx: &mut tokio::sync::mpsc::UnboundedReceiver<Command>) -> Result<()> {
    let files = [
        File {
            id: 0,
            name: "readme.txt".into(),
            size: 123,
        },
        File {
            id: 2,
            name: "docs/B.pdf".into(),
            size: 100_000,
        },
        File {
            id: 3,
            name: "docs/A.pdf".into(),
            size: 530_200,
        },
        File {
            id: 6,
            name: "docs/examples/demo.rs".into(),
            size: 2300,
        },
    ];
    app.set_incoming("Документация".into());
    selection::Tree::new(&files, Some(&[0, 3])).show(app);
    let rows = app.get_choices();
    assert!(rows.row_data(0).unwrap().partial);
    assert_eq!(rows.row_count(), 6);
    capture(app, "file-selection")?;
    app.invoke_choose(ChoiceAction::Fold, 0, false, false);
    assert_eq!(rows.row_count(), 2);
    app.invoke_choose(ChoiceAction::Toggle, 0, false, false);
    assert_eq!(selection::ids(app), [0, 2, 3, 6]);
    app.invoke_choose(ChoiceAction::NoneChecked, 0, false, false);
    assert!(!app.get_has_data());
    app.invoke_action("confirm".into());
    assert!(rx.try_recv().is_err());
    app.invoke_choose(ChoiceAction::Fold, 0, false, false);
    app.invoke_choose(ChoiceAction::Mark, 1, false, false);
    assert_eq!(app.get_marked(), 1);
    app.invoke_choose(ChoiceAction::Mark, 2, false, true);
    app.invoke_choose(ChoiceAction::Mark, 5, true, false);
    assert_eq!(app.get_marked(), 3);
    app.invoke_choose(ChoiceAction::Include, 0, false, false);
    assert_eq!(selection::ids(app), [0, 2, 3]);
    app.invoke_choose(ChoiceAction::Exclude, 0, false, false);
    assert!(selection::ids(app).is_empty());
    app.invoke_choose(ChoiceAction::Toggle, 1, false, false);
    assert_eq!(selection::ids(app), [0, 2, 3]);
    capture(app, "file-selection-marked")?;
    app.invoke_action("confirm".into());
    app.invoke_action("confirm".into());
    assert!(matches!(rx.try_recv(), Ok(Command::Confirm(_, ids, _)) if ids == [0, 2, 3]));
    assert!(rx.try_recv().is_err());
    app.set_pending_action(false);
    app.invoke_cancel();
    assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
    assert_eq!(app.get_choices().row_count(), 0);
    Ok(())
}

fn peer_examples(app: &App, first: Row) -> Result<()> {
    let mut prefs = app.get_prefs();
    prefs.theme = 1;
    app.set_prefs(prefs.clone());
    app.window().set_size(LogicalSize::new(1240., 762.));
    let active = Row {
        seeds: "5 (158)".into(),
        peers: "2 (86)".into(),
        live_seeds: "5".into(),
        live_peers: "2".into(),
        estimate_seeds: "158".into(),
        estimate_peers: "86".into(),
        known: "76".into(),
        peer_status: "Загрузка идёт · группа пиров №2".into(),
        peer_sources: "Трекер  38   ·   DHT  21   ·   PEX за сеанс  7".into(),
        ..first
    };
    app.get_rows().set_row_data(0, active.clone());
    app.set_current(active.clone());
    app.set_tab(2);
    // Synthetic labels only. No addresses, tracker URLs or credentials.
    let clients = ["Transmission 4.0", "qBittorrent 5.0", "Deluge 2.1"];
    app.set_lines(view::model(
        (0..7)
            .map(|i| Line {
                name: format!("Пир {:02}    {}", i + 1, clients[i % clients.len()]).into(),
                value: format!("↓ {} МБ     ↑ {} КБ", 112 - i, 674 - i * 8).into(),
                ..Default::default()
            })
            .collect(),
    ));
    // Resize at the full window size so the splitter stays clear of the
    // sidebar's minimum height, which depends on system font metrics.
    app.window().take_snapshot()?;
    drag(app, 550., 538.);
    capture(app, "peers")?;
    drag(app, 538., 610.); // Clamp the details panel to its 155 px minimum.

    prefs.theme = 2;
    app.set_prefs(prefs);
    app.window().set_size(LogicalSize::new(930., 600.));
    let waiting = Row {
        seeds: "0 (—)".into(),
        peers: "0 (—)".into(),
        live_seeds: "0".into(),
        live_peers: "0".into(),
        estimate_seeds: "—".into(),
        estimate_peers: "—".into(),
        known: "12".into(),
        peer_status: "Связь потеряна · новая попытка через 8 с".into(),
        peer_sources: "Трекер  ошибка   ·   DHT  0   ·   PEX за сеанс  3   ·   Исключено  2".into(),
        down: "0 Б/с".into(),
        up: "—".into(),
        eta: "—".into(),
        ..active
    };
    app.get_rows().set_row_data(0, waiting.clone());
    app.set_current(waiting);
    app.set_down("0 Б/с".into());
    app.set_up("3,9 МБ/с".into());
    app.set_lines(view::model(vec![Line {
        name: "Нет подключённых пиров".into(),
        ..Default::default()
    }]));
    capture(app, "peers-compact")?;
    let mut retry = app.get_current();
    retry.peer_integrity = "Ошибок хеша  4   ·   Ждут докачки  2".into();
    app.get_rows().set_row_data(0, retry.clone());
    app.set_current(retry);
    capture(app, "peers-recovery")
}

fn preview_appearance(app: &App) -> Result<()> {
    let colors = app.global::<Colors>();
    let original = app.get_prefs();
    let before = (colors.get_bg(), colors.get_paper(), colors.get_motion());
    let settings = app.window().take_snapshot()?.as_slice()[0];
    click(app, 730., 210.);
    assert_eq!(app.window().take_snapshot()?.as_slice()[0], settings);
    click(app, 362., 355.);
    assert_ne!(colors.get_motion(), original.motion);
    for theme in [1, 2] {
        click(app, 800., 272.);
        click(app, 800., 276. + 40. * theme as f32);
        assert_eq!(app.get_draft().theme, theme);
        let mut backgrounds = Vec::new();
        let mut panels = Vec::new();
        for accent in 0..5 {
            click(app, 800., 318.);
            click(app, 800., 321. + 40. * accent as f32);
            assert_eq!(colors.get_dark(), theme == 2);
            assert_eq!(colors.get_accent(), accent);
            assert_ne!(colors.get_motion(), original.motion);
            assert_eq!(app.get_prefs(), original);
            assert!(!backgrounds.contains(&colors.get_bg()));
            assert!(!panels.contains(&colors.get_paper()));
            backgrounds.push(colors.get_bg());
            panels.push(colors.get_paper());
            if accent == 1 || accent == 4 {
                let bg = colors.get_bg();
                assert_eq!(bg.red() == bg.blue(), accent == 4);
                i_slint_backend_testing::testing_backend::mock_elapsed_time(350);
                capture(app, &format!("appearance-{theme}-{accent}"))?;
            }
        }
    }
    // Nested dialogs and a worker refresh must leave the preview in place.
    let draft = app.get_draft();
    // In the dark preview the corner shows the window background under 20% black.
    let preview = app.window().take_snapshot()?.as_slice()[0];
    let expected = (f32::from(colors.get_bg().red()) * 0.8).round() as u8;
    assert!(preview.r.abs_diff(expected) <= 1);
    click(app, 400., 600.);
    assert_eq!(app.get_modal(), 5);
    assert_eq!(app.window().take_snapshot()?.as_slice()[0], preview);
    let mut refreshed = original;
    refreshed.automatic = !refreshed.automatic;
    app.set_prefs(refreshed.clone());
    slint::platform::update_timers_and_animations();
    assert_eq!(colors.get_accent(), draft.accent);
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 4);
    assert_eq!(app.get_draft(), draft);
    app.invoke_cancel();
    slint::platform::update_timers_and_animations();
    assert_eq!(app.get_modal(), 0);
    assert_eq!(app.get_prefs(), refreshed);
    assert_eq!(
        (colors.get_bg(), colors.get_paper(), colors.get_motion()),
        before
    );
    Ok(())
}

fn network_controls(
    app: &App,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Command>,
) -> Result<()> {
    click(app, 620., 210.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Auto);
    assert_eq!(app.get_draft().engine, EngineChoice::Libtorrent);
    let mut language_only = app.get_draft();
    language_only.language = 2;
    app.set_waiting_documents(true);
    app.invoke_save(language_only);
    assert!(!app.get_pending_action());
    assert!(app.get_error_message().contains("Проводника"));
    assert!(rx.try_recv().is_err());
    app.set_waiting_documents(false);
    app.set_error_message("".into());
    capture(app, "network-auto")?;
    click(app, 835., 274.);
    assert_eq!(app.get_draft().engine, EngineChoice::Shardis);
    assert_eq!(app.get_running_engine(), EngineChoice::Libtorrent);
    capture(app, "network-shardis")?;
    app.window().set_size(LogicalSize::new(930., 600.));
    capture(app, "network-shardis-compact")?;
    assert!(app.get_draft().shardis_dht);
    click(app, 210., 312.);
    assert!(!app.get_draft().shardis_dht);
    assert!(app.get_prefs().shardis_dht);
    click(app, 440., 193.);
    assert_eq!(app.get_draft().engine, EngineChoice::Libtorrent);
    capture(app, "network-compact")?;
    // The same switch controls opening bare magnets with either backend.
    click(app, 210., 253.);
    assert!(app.get_draft().shardis_dht);
    click(app, 560., 193.);
    assert_eq!(app.get_draft().engine, EngineChoice::Rqbit);
    assert_eq!(app.get_running_engine(), EngineChoice::Libtorrent);
    click(app, 210., 253.);
    assert!(!app.get_draft().shardis_dht);
    click(app, 460., 367.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Manual);
    // A worker update must leave the unsaved choices alone.
    app.set_active_upload("50 Мбит/с".into());
    click(app, 691., 412.);
    assert_eq!(app.get_draft().upload_mbps, 11);
    capture(app, "network-manual")?;
    click(app, 650., 367.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Unlimited);
    click(app, 462., 367.);
    assert_eq!(app.get_draft().upload_mbps, 11);
    click(app, 650., 367.);
    click(app, 677., 520.);
    assert!(app.get_pending_action());
    assert!(!app.invoke_open_document("during-restart.torrent".into()));
    app.invoke_save(app.get_draft());
    assert!(
        matches!(rx.try_recv(), Ok(Command::Save(p)) if p.engine == EngineChoice::Rqbit
        && !p.shardis_dht && p.upload_mode == UploadMode::Unlimited && p.download == 0)
    );
    assert!(rx.try_recv().is_err());
    app.set_pending_action(false);
    app.invoke_cancel();
    assert_eq!(app.get_prefs().engine, EngineChoice::Libtorrent);

    let mut previous = app.get_prefs();
    previous.upload_mode = UploadMode::Legacy;
    previous.legacy_kib = "17".into();
    previous.theme = 2;
    app.set_prefs(previous);
    app.set_active_upload("17 КиБ/с".into());
    app.invoke_show_settings();
    click(app, 465., 128.);
    capture(app, "network-legacy")?;
    click(app, 390., 368.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Manual);
    click(app, 669., 368.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Legacy);
    assert_eq!(app.get_draft().legacy_kib.as_str(), "17");
    click(app, 680., 193.);
    click(app, 677., 520.);
    let Ok(Command::Save(saved)) = rx.try_recv() else {
        panic!("engine selection was not saved");
    };
    assert_eq!(saved.engine, EngineChoice::Shardis);
    assert!(saved.shardis_dht);
    assert_eq!(saved.upload_mode, UploadMode::Legacy);
    assert_eq!(saved.legacy_kib.as_str(), "17");
    app.set_pending_action(false);
    app.invoke_cancel();
    // Saving a preference must not switch the currently running engine.
    app.set_prefs(saved);
    app.invoke_show_settings();
    click(app, 465., 128.);
    assert_eq!(app.get_draft().engine, EngineChoice::Shardis);
    assert_eq!(app.get_running_engine(), EngineChoice::Libtorrent);
    app.set_running_engine(EngineChoice::Shardis);
    capture(app, "network-shardis-active")?;
    click(app, 390., 415.);
    assert_eq!(app.get_draft().upload_mode, UploadMode::Manual);
    capture(app, "network-shardis-manual")?;
    click(app, 210., 312.);
    assert!(!app.get_draft().shardis_dht);
    click(app, 440., 193.);
    assert_eq!(app.get_draft().engine, EngineChoice::Libtorrent);
    assert_eq!(app.get_running_engine(), EngineChoice::Shardis);
    app.invoke_cancel();
    assert_eq!(app.get_prefs().engine, EngineChoice::Shardis);
    app.invoke_show_settings();
    assert!(app.get_draft().shardis_dht);
    app.invoke_cancel();
    app.set_modal(1);
    capture(app, "add-shardis")?;
    creator::tests::exercise(app)?;
    assert!(rx.try_recv().is_err());
    magnet_without_sources(app, rx)?;
    assert!(app.get_magnet().is_empty());
    app.set_running_engine(EngineChoice::Libtorrent);
    Ok(())
}

fn magnet_without_sources(
    app: &App,
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<Command>,
) -> Result<()> {
    use shardis::engine::Engine;
    use stratum_core::{EngineKind, Queue};

    const HASH: &str = "0123456789abcdef0123456789abcdef01234567";
    let uri = format!("MAGNET:?xt=urn:btih:{HASH}");
    let clipboard = format!(" {uri} ");
    assert_eq!(super::pasted_magnet(&clipboard), Some(uri.as_str()));
    assert!(super::pasted_magnet("https://example.org/").is_none());
    let profile = tempfile::tempdir()?;
    let database = profile.path().join("queue.sqlite");
    let mut prefs = app.get_prefs();
    prefs.folder = profile.path().to_string_lossy().as_ref().into();
    Queue::open(&database)?.apply(0, Input::Configure(view::settings(prefs)?))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let engine = runtime.block_on(Engine::open(Queue::open(&database)?, profile.path()))?;
    assert_eq!(engine.running_engine(), EngineKind::Shardis);

    // Drive the dialog and the real preflight, but never start a network future.
    let submit = |rx: &mut tokio::sync::mpsc::UnboundedReceiver<Command>| {
        app.set_modal(1);
        app.set_magnet(format!(" {uri} ").into());
        click(app, 665., 390.);
        assert_eq!(app.get_modal(), 2);
        let Ok(Command::Inspect(source, request)) = rx.try_recv() else {
            panic!("magnet was not submitted");
        };
        let lookup = engine.public_lookup(&source).unwrap().unwrap();
        assert_eq!(lookup.hash(), HASH);
        assert!(lookup.matches(&uri));
        (request, lookup)
    };
    let proceed = |request| app.invoke_continue_lookup(request, uri.as_str().into());
    app.set_modal(1);
    app.set_magnet(uri.as_str().into());
    capture(app, "add-shardis-public-lookup")?;
    assert!(rx.try_recv().is_err());
    let (first, _) = submit(rx);
    app.invoke_cancel();
    assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
    proceed(first);
    assert_eq!(app.get_modal(), 0);
    assert!(app.get_magnet().is_empty());
    assert!(rx.try_recv().is_err());

    let (second, lookup) = submit(rx);
    proceed(first);
    assert!(rx.try_recv().is_err());
    let changed = format!("{uri}&dn=other");
    app.set_magnet(changed.as_str().into());
    proceed(second);
    assert_eq!(app.get_modal(), 1);
    assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
    let mut pending = Some((second, lookup));
    assert!(service::take_lookup(&mut pending, second, &changed).is_err());
    assert!(service::take_lookup(&mut pending, second, &uri)?.is_none());

    // No second click. DHT is still bound to this request and consumed once.
    let (current, lookup) = submit(rx);
    proceed(current);
    assert_eq!(app.get_modal(), 2);
    let Ok(Command::ContinueLookup(request, link)) = rx.try_recv() else {
        panic!("one click should start the public lookup");
    };
    assert_eq!(request, current);
    assert_eq!(link, uri);
    let mut pending = Some((current, lookup));
    assert!(service::take_lookup(&mut pending, first, &link)?.is_none());
    assert!(service::take_lookup(&mut pending, request, &link)?.is_some());
    assert!(service::take_lookup(&mut pending, request, &link)?.is_none());
    assert!(rx.try_recv().is_err());
    app.invoke_cancel();
    assert!(matches!(rx.try_recv(), Ok(Command::Cancel)));
    Ok(())
}

#[test]
fn restarted_process_can_lock_the_profile() -> Result<()> {
    use std::{env, fs::File, process::Command};

    const CHILD: &str = "SHARDIS_TEST_RESTART_LOCK";
    if let Some(path) = env::var_os(CHILD) {
        let file = File::options().read(true).write(true).open(path)?;
        fs2::FileExt::try_lock_exclusive(&file)?;
        return Ok(());
    }

    let profile = tempfile::tempdir()?;
    let path = profile.path().join("session.lock");
    let guard = File::create(&path)?;
    fs2::FileExt::try_lock_exclusive(&guard)?;
    let mut command = Command::new(env::current_exe()?);
    command
        .args([
            "--exact",
            "ui_tests::restarted_process_can_lock_the_profile",
        ])
        .env(CHILD, &path);
    assert!(restart(guard, command)?.wait()?.success());

    let guard = File::open(&path)?;
    fs2::FileExt::try_lock_exclusive(&guard)?;
    let missing = Command::new(profile.path().join("missing.exe"));
    assert!(restart(guard, missing).is_err());
    fs2::FileExt::try_lock_exclusive(&File::open(path)?)?;
    Ok(())
}

#[tokio::test]
async fn restart_only_after_saving_a_different_engine_or_language() -> Result<()> {
    use stratum_core::{EngineKind, Queue, Settings, Theme};

    for (choice, language, invalid) in [
        (EngineKind::Shardis, 0, false),
        (EngineKind::Shardis, 1, false),
        (EngineKind::Shardis, 2, false),
        (EngineKind::Rqbit, 2, true),
        (EngineKind::Rqbit, 0, false),
        (EngineKind::Libtorrent, 0, false),
    ] {
        let profile = tempfile::tempdir()?;
        let database = profile.path().join("queue.sqlite");
        let settings = Settings {
            default_directory: Some(profile.path().to_string_lossy().into_owned()),
            engine: EngineKind::Shardis,
            check_updates: false,
            ..Default::default()
        };
        Queue::open(&database)?.apply(0, Input::Configure(settings.clone()))?;
        let mut draft = view::prefs(&settings);
        draft.engine = choice.into();
        draft.language = language;
        draft.shardis_dht = false;
        draft.theme = 2;
        draft.library_full = true;
        if invalid {
            draft.folder = "".into();
        }
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tx.send(Command::Save(draft)).unwrap();
        tx.send(Command::Quit).unwrap();
        let exit = service::start(
            profile.path().into(),
            slint::Weak::default(),
            rx,
            Queue::open(&database)?,
            None,
        )
        .await?;
        if !invalid && (choice != settings.engine || language != 0) {
            assert!(matches!(exit, service::Exit::Restart));
        } else {
            assert!(matches!(exit, service::Exit::Quit));
        }
        let reopened = Queue::open(&database)?;
        if invalid {
            assert_eq!(reopened.settings(), &settings);
        } else {
            assert_eq!(reopened.settings().engine, choice);
            assert_eq!(view::prefs(reopened.settings()).language, language);
            assert!(view::prefs(reopened.settings()).library_full);
            assert!(!reopened.settings().shardis_dht);
            assert_eq!(reopened.settings().theme, Theme::Dark);
        }
    }
    Ok(())
}

#[test]
fn network_preferences_roundtrip() -> Result<()> {
    use std::num::NonZeroU32;
    use stratum_core::{EngineKind, Settings, UploadLimit};

    let home = tempfile::tempdir()?;
    let folder = Some(home.path().to_string_lossy().into_owned());
    let nonzero = |v| NonZeroU32::new(v).unwrap();
    for engine in [
        EngineKind::Libtorrent,
        EngineKind::Rqbit,
        EngineKind::Shardis,
    ] {
        for upload in [
            UploadLimit::Auto,
            UploadLimit::Unlimited,
            UploadLimit::Mbps(nonzero(100)),
            UploadLimit::Mbps(nonzero(UploadLimit::MAX_MBPS)),
            UploadLimit::LegacyKib(nonzero(17)),
            UploadLimit::LegacyKib(nonzero(u32::MAX)),
        ] {
            for download_kib_per_sec in [None, NonZeroU32::new(16), NonZeroU32::new(1000)] {
                let mut settings = Settings {
                    default_directory: folder.clone(),
                    engine,
                    upload,
                    download_kib_per_sec,
                    ..Default::default()
                };
                for enabled in [true, false] {
                    settings.shardis_dht = enabled;
                    settings.shardis_port_mapping = enabled;
                    settings.shardis_port = if enabled { 65535 } else { 0 };
                    let draft = view::prefs(&settings);
                    assert_eq!(draft.shardis_dht, enabled);
                    assert_eq!(view::settings(draft)?, settings);
                }
            }
        }
    }

    let mut draft = view::prefs(&Settings {
        default_directory: folder,
        ..Default::default()
    });
    assert!(!draft.shardis_port_mapping);
    for port in [-1, 1, 1023, 65536] {
        draft.shardis_port = port;
        assert!(view::settings(draft.clone()).is_err());
    }
    draft.shardis_port = 1024;
    draft.upload_mode = UploadMode::Manual;
    for bad in [-1, 0, UploadLimit::MAX_MBPS as i32 + 1] {
        draft.upload_mbps = bad;
        assert!(view::settings(draft.clone()).is_err());
    }
    draft.upload_mode = UploadMode::Unlimited;
    draft.download = 15;
    assert!(view::settings(draft).is_err());

    for (rate, expected) in [
        (UploadLimit::Auto.bytes_per_second(false), "10 Мбит/с"),
        (UploadLimit::Auto.bytes_per_second(true), "50 Мбит/с"),
        (NonZeroU32::new(17 * 1024), "17 КиБ/с"),
        (None, "без ограничений"),
    ] {
        assert_eq!(view::upload_label(rate).as_str(), expected);
    }
    Ok(())
}

#[test]
fn saved_engine_names_remain_compatible() -> Result<()> {
    use stratum_core::{EngineKind, Settings};

    for (profile, expected) in [
        ("{}", EngineKind::Rqbit),
        (r#"{"engine":"Libtorrent"}"#, EngineKind::Libtorrent),
        (r#"{"engine":"Rqbit"}"#, EngineKind::Rqbit),
        (r#"{"engine":"Shardis"}"#, EngineKind::Shardis),
    ] {
        let settings: Settings = serde_json::from_str(profile)?;
        assert_eq!(settings.engine, expected);
        assert_eq!(view::prefs(&settings).engine, EngineChoice::from(expected));
        assert_eq!(
            serde_json::from_slice::<Settings>(&serde_json::to_vec(&settings)?)?,
            settings
        );
    }
    Ok(())
}

#[test]
fn previous_queue_keeps_its_absolute_cache_paths() -> Result<()> {
    let home = tempfile::tempdir()?;
    let old = home.path().join("StratumBiT");
    assert_eq!(profile_dir(home.path()), home.path().join("Shardis"));
    std::fs::create_dir(&old)?;
    stratum_core::Queue::open(old.join("queue.sqlite"))?;
    assert_eq!(profile_dir(home.path()), old);
    let s: stratum_core::Settings = serde_json::from_str(
        r#"{"brand":"Sparsis","auto_start":false,"columns":[true,true,true,true,true,true,true,true,false]}"#,
    )?;
    assert!(!s.auto_start);
    Ok(())
}
