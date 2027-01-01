#![cfg_attr(windows, windows_subsystem = "windows")]

mod creator;
mod file_rows;
mod importer;
mod launch;
mod library;
mod locks;
mod monitor;
mod paste;
mod selection;
mod service;
mod table_rows;
mod view;

use anyhow::{Context, Result, ensure};
use shardis::{i18n, metainfo::Source, tr_format, update};
use slint::{
    ComponentHandle,
    winit_030::{
        EventResult, WinitWindowAccessor,
        winit::{
            event::{ElementState, WindowEvent},
            keyboard::{Key, ModifiersState, NamedKey},
        },
    },
};
use stratum_core::{Direction, Input, UpdateChannel};

use service::{Command, Sender};

slint::include_modules!();

fn pasted_magnet(text: &str) -> Option<&str> {
    let uri = text.trim();
    let scheme = uri.get(..8)?;
    scheme.eq_ignore_ascii_case("magnet:?").then_some(uri)
}

fn inspect(app: &App, tx: &Sender, source: Source) {
    app.set_error_message("".into());
    app.set_lookup_status("".into());
    app.set_lookup_progress(0.);
    app.set_modal(2);
    let request = app.get_preview_request().wrapping_add(1);
    app.set_preview_request(request);
    let _ = tx.send(Command::Inspect(source, request));
}

fn show_in_explorer(path: &str, select: bool) -> Result<()> {
    let path = std::path::Path::new(path);
    ensure!(path.is_absolute(), crate::i18n::text("Папка не указана"));
    ensure!(
        if select {
            path.is_file()
        } else {
            path.is_dir()
        },
        crate::i18n::text("Файл или папка недоступны")
    );
    let mut command = std::process::Command::new("explorer.exe");
    if select {
        command.arg("/select,");
    }
    command
        .arg(path)
        .spawn()
        .context(crate::i18n::text("Не удалось открыть Проводник"))?;
    Ok(())
}

fn menu_action(tx: &Sender, name: &str, row: Row, file: Line) -> Result<()> {
    let key = row.key.to_string();
    let input = match name {
        "resume" => Input::Resume(key),
        "force" | "unforce" => Input::SetForced {
            key,
            enabled: name == "force",
        },
        "stop" => Input::Stop(key),
        "up" => Input::Move(key, Direction::Up),
        "down" => Input::Move(key, Direction::Down),
        "reconnect" => {
            let Some(folder) = rfd::FileDialog::new()
                .set_title(crate::i18n::text(
                    "Выберите прежнюю папку раздачи на подключённом диске",
                ))
                .pick_folder()
            else {
                return Ok(());
            };
            let confirmation = crate::tr_format!(
                "Использовать эту папку для «{}»?\n\n{}\n\nShardis проверит диск и файлы. Ничего перемещать не нужно. После проверки нажмите «Продолжить».",
                "Use this folder for “{}”?\n\n{}\n\nShardis will check the drive and files. No files will be moved. Click Resume after the check.",
                row.name,
                folder.display()
            );
            if rfd::MessageDialog::new()
                .set_title("Shardis")
                .set_description(confirmation)
                .set_buttons(rfd::MessageButtons::YesNo)
                .show()
                == rfd::MessageDialogResult::Yes
            {
                let _ = tx.send(Command::Reconnect(key, folder));
            }
            return Ok(());
        }
        "verify" | "repair" | "repair-file" => {
            let cmd = if name == "verify" {
                Command::Verify(key)
            } else {
                Command::Repair(key, (name == "repair-file").then_some(file.id as u32))
            };
            let _ = tx.send(cmd);
            return Ok(());
        }
        "rules" => {
            let _ = tx.send(Command::Rules(key));
            return Ok(());
        }
        "folder" => return show_in_explorer(&row.path, false),
        "reveal" => return show_in_explorer(&file.path, true),
        "magnet" | "file-path" | "file-name" | "copy-error" => {
            let value = match name {
                "magnet" => row.magnet,
                "copy-error" => row.note,
                "file-path" => file.path,
                _ => file.name.rsplit('/').next().unwrap_or_default().into(),
            };
            ensure!(
                !value.is_empty(),
                crate::i18n::text("Нет данных для копирования")
            );
            arboard::Clipboard::new()?.set_text(value.to_string())?;
            return Ok(());
        }
        "files" => {
            let _ = tx.send(Command::Select(key));
            let _ = tx.send(Command::Tab(1));
            return Ok(());
        }
        _ => return Ok(()),
    };
    let _ = tx.send(Command::Queue(input));
    Ok(())
}

fn delete_shortcut(app: &App, modifiers: ModifiersState) -> bool {
    if app.get_library_open()
        || app.get_modal() != 0
        || app.get_pending_action()
        || (app.get_menu() != 1 && !app.get_table_focused())
        || modifiers
            .intersects(ModifiersState::CONTROL | ModifiersState::ALT | ModifiersState::SUPER)
    {
        return false;
    }
    let marks = app.get_task_marks();
    if marks.count == 0 || app.get_menu() > 1 || (modifiers.shift_key() && !marks.can_purge) {
        return false;
    }
    app.invoke_request_remove(modifiers.shift_key());
    true
}

fn action(app: &App, tx: &Sender, name: &str) {
    app.set_error_message("".into());
    let cmd = match name {
        "resume" | "stop" | "verify" | "up" | "down" => return table_rows::dispatch(app, tx, name),
        "suspect" if app.get_suspect_count() > 0 => Command::VerifySuspect,
        "remove" => {
            if app.get_pending_action() || app.get_modal() != 6 {
                return;
            }
            if app.get_batch_remove() {
                if let Err(e) = service::batch::confirm(app, tx) {
                    app.set_error_message(format!("{e:#}").into());
                }
                return;
            }
            app.set_pending_action(true);
            Command::Remove(app.get_remove_row().key.to_string(), app.get_with_files())
        }
        "decline" => Command::Decline,
        "overwrite" => {
            if app.get_pending_action() || app.get_modal() != 8 {
                return;
            }
            app.set_pending_action(true);
            Command::Overwrite
        }
        "locks" if app.get_modal() == 9 => {
            let request = app.get_lock_request().wrapping_add(1);
            app.set_lock_request(request);
            app.set_scanning(true);
            app.set_lock_users(view::model(vec![]));
            Command::Locks(app.get_lock_path().as_str().into(), request)
        }
        "card" => Command::Card,
        "monitor" if app.get_modal() == 11 && !app.get_monitor_busy() => {
            app.set_monitor_busy(true);
            if app.get_monitor_restart() && !app.get_recording() {
                Command::MonitorRestart
            } else {
                Command::Monitor(!app.get_recording())
            }
        }
        "show-log" if app.get_modal() == 11 => Command::ShowLog,
        "file" => {
            if let Some(path) = rfd::FileDialog::new()
                .add_filter("BitTorrent", &["torrent"])
                .pick_file()
            {
                inspect(app, tx, Source::File(path));
            }
            return;
        }
        "magnet" if app.get_modal() == 1 => {
            let uri = app.get_magnet().trim().to_owned();
            app.set_magnet(uri.as_str().into());
            return inspect(app, tx, Source::Magnet(uri));
        }
        "continue-lookup" if app.get_modal() == 2 => {
            app.set_lookup_status(crate::i18n::text("Публичный поиск в DHT…").into());
            app.set_lookup_progress(0.);
            Command::ContinueLookup(app.get_preview_request(), app.get_magnet().to_string())
        }
        "folder" => {
            let initial = if app.get_modal() == 4 {
                app.get_draft().folder
            } else {
                app.get_folder()
            };
            if let Some(path) = rfd::FileDialog::new()
                .set_directory(initial.as_str())
                .pick_folder()
            {
                let folder = path.to_string_lossy().as_ref().into();
                if app.get_modal() == 4 {
                    let mut p = app.get_draft();
                    p.folder = folder;
                    app.set_draft(p);
                } else {
                    app.set_folder(folder);
                }
            }
            return;
        }
        "confirm" => {
            if app.get_pending_action() || app.get_modal() != 3 || !app.get_has_data() {
                return;
            }
            app.set_pending_action(true);
            let ids = selection::ids(app);
            Command::Confirm(app.get_folder().as_str().into(), ids, app.get_subfolder())
        }
        "save-rules" if app.get_modal() == 15 && !app.get_pending_action() => {
            use slint::Model;
            let draft = app.get_rules();
            app.set_pending_action(true);
            Command::SaveRules(
                draft.key.to_string(),
                shardis::engine::Rules {
                    ratio_percent: draft.ratio.max(0) as u32,
                    seed_minutes: draft.seed.max(0) as u32,
                    idle_minutes: draft.idle.max(0) as u32,
                    video: draft.video,
                    rare: draft.rare,
                    super_seed: draft.super_seed,
                    remember: draft.remember,
                    high: app
                        .get_rule_files()
                        .iter()
                        .filter(|row| row.high)
                        .map(|row| row.id as u32)
                        .collect(),
                },
            )
        }
        "cancel" => Command::Cancel,
        "auto" => Command::Auto,
        "stable" => Command::Channel(UpdateChannel::Stable),
        "preview" => Command::Channel(UpdateChannel::PreRelease),
        "check" => Command::Check,
        "install"
            if app.get_modal() == 5
                && app.get_update_ready()
                && !app.get_updating()
                && !app.get_checking() =>
        {
            if app.get_waiting_documents() {
                app.set_error_message(
                    crate::i18n::text("Сначала просмотрите торренты из Проводника.").into(),
                );
                return;
            }
            // Lock the button synchronously, including a possible second click.
            app.set_updating(true);
            app.set_update_progress(0.);
            Command::Install(app.get_available_version().to_string())
        }
        _ => return,
    };
    let _ = tx.send(cmd);
}

fn bind(app: &App, tx: Sender) {
    app.on_graph(view::graph);
    app.set_version(update::VERSION.into());
    app.set_libtorrent_version(shardis_libtorrent::version().into());
    app.set_rqbit_version(librqbit::version().into());
    app.set_installed_engines(update::installed_engines().into());
    app.set_licenses(include_str!("../../../THIRD_PARTY.txt").into());
    app.set_max_upload_mbps(stratum_core::UploadLimit::MAX_MBPS as i32);
    app.set_update_text(crate::i18n::text("Нажмите «Проверить», чтобы найти новую версию.").into());
    app.set_counts(view::model(vec![0; 6]));
    app.set_columns(view::model(stratum_core::DEFAULT_COLUMNS.to_vec()));
    let send = tx.clone();
    app.on_sort(move |i| {
        let _ = send.send(Command::Sort(i));
    });
    let send = tx.clone();
    app.on_reorder(move |key, target| {
        let _ = send.send(Command::Queue(Input::Reorder {
            key: key.to_string(),
            target: target.to_string(),
        }));
    });
    let send = tx.clone();
    app.on_column(move |i| {
        let _ = send.send(Command::Column(i));
    });
    let weak = app.as_weak();
    let send = tx.clone();
    app.on_row_action(move |name, row, file| {
        if let Some(app) = weak.upgrade() {
            app.set_error_message("".into());
            let key = row.key.clone();
            if let Err(e) = menu_action(&send, &name, row, file) {
                app.set_error_message(format!("{e:#}").into());
            } else if name == "copy-error" {
                app.set_copied_error(key);
            }
        }
    });
    selection::bind(app);
    creator::bind(app, tx.clone());
    importer::bind(app, tx.clone());
    file_rows::bind(app, tx.clone());
    table_rows::bind(app, tx.clone());
    let send = tx.clone();
    app.on_set_limit(move |n| {
        let _ = send.send(Command::Limit(n));
    });
    let send = tx.clone();
    app.on_set_filter(move |n| {
        let _ = send.send(Command::Filter(n));
    });
    let send = tx.clone();
    app.on_set_tab(move |n| {
        let _ = send.send(Command::Tab(n));
    });
    let weak = app.as_weak();
    let send = tx.clone();
    app.on_save(move |p| {
        let Some(app) = weak.upgrade() else { return };
        if app.get_modal() != 4 || app.get_pending_action() || app.get_updating() {
            return;
        }
        if (p.engine != app.get_running_engine() || p.language != app.get_prefs().language)
            && app.get_waiting_documents()
        {
            app.set_error_message(
                crate::i18n::text(
                    "Сначала закройте настройки и просмотрите торренты из Проводника.",
                )
                .into(),
            );
            return;
        }
        app.set_error_message("".into());
        if send.send(Command::Save(p)).is_ok() {
            app.set_pending_action(true);
        }
    });
    let send = tx.clone();
    app.on_select(move |key| {
        let _ = send.send(Command::Select(key.to_string()));
    });
    let weak = app.as_weak();
    let send = tx.clone();
    app.on_action(move |name| {
        if let Some(app) = weak.upgrade() {
            action(&app, &send, &name);
        }
    });
    let weak = app.as_weak();
    let mut modifiers = ModifiersState::empty();
    app.window().on_winit_window_event(move |_, event| {
        let Some(app) = weak.upgrade() else {
            return EventResult::Propagate;
        };
        match event {
            WindowEvent::DroppedFile(path)
                if app.get_modal() == 0 && app.get_library_dialog() == 0 =>
            {
                app.set_menu(0);
                if path
                    .extension()
                    .is_some_and(|s| s.eq_ignore_ascii_case("torrent"))
                {
                    inspect(&app, &tx, Source::File(path.clone()));
                } else {
                    app.set_error_message(crate::i18n::text("Перетащите файл .torrent").into());
                }
            }
            WindowEvent::ModifiersChanged(m) => modifiers = m.state(),
            WindowEvent::Focused(false) => {
                modifiers = ModifiersState::empty();
                app.set_menu(0);
            }
            WindowEvent::KeyboardInput {
                event,
                is_synthetic,
                ..
            } if event.state == ElementState::Pressed && !event.repeat => {
                match &event.logical_key {
                    Key::Named(NamedKey::Escape) if app.get_menu() != 0 => app.set_menu(0),
                    Key::Named(NamedKey::Escape) if app.get_modal() != 0 => app.invoke_cancel(),
                    Key::Named(NamedKey::Escape) if app.get_library_open() => {
                        app.invoke_library_back()
                    }
                    // Let the focused editor handle Delete and paste. The torrent
                    // shortcuts below must not operate on a hidden selection.
                    _ if app.get_library_open() && app.get_modal() == 0 => {
                        return EventResult::Propagate;
                    }
                    Key::Named(NamedKey::Delete) if delete_shortcut(&app, modifiers) => (),
                    _ if creator::shortcut(&event.logical_key, event.physical_key, modifiers)
                        && matches!(app.get_modal(), 0 | 1)
                        && app.get_menu() == 0 =>
                    {
                        app.invoke_creator("open".into());
                    }
                    key if !*is_synthetic
                        && paste::shortcut(&app, key, event.physical_key, modifiers) =>
                    {
                        let text = arboard::Clipboard::new().and_then(|mut c| c.get_text());
                        paste::open(&app, text);
                    }
                    Key::Character(c)
                        if modifiers.control_key()
                            && app.get_modal() == 0
                            && app.get_menu() == 0
                            && c.eq_ignore_ascii_case("o") =>
                    {
                        action(&app, &tx, "file")
                    }
                    _ => return EventResult::Propagate,
                }
                return EventResult::PreventDefault;
            }
            _ => (),
        }
        EventResult::Propagate
    });
}

fn restore(app: &App) {
    let _ = app.show();
    app.window().with_winit_window(|w| {
        w.set_minimized(false);
        w.focus_window();
    });
}

fn open_document(app: &App, tx: &Sender, path: std::path::PathBuf) {
    if let Some(uri) = path.to_str().and_then(pasted_magnet) {
        app.set_magnet(uri.into());
        app.set_modal(1);
    } else {
        inspect(app, tx, Source::File(path));
    }
}

fn bind_documents(app: &App, tx: Sender) {
    use std::{cell::RefCell, collections::VecDeque, rc::Rc};
    let waiting = Rc::new(RefCell::new(VecDeque::<std::path::PathBuf>::new()));
    let documents = waiting.clone();
    let weak = app.as_weak();
    app.on_open_document(move |path| {
        let Some(app) = weak.upgrade() else {
            return false;
        };
        if app.get_updating() || (app.get_modal() == 4 && app.get_pending_action()) {
            return false;
        }
        restore(&app);
        if !path.is_empty() {
            let mut queue = documents.borrow_mut();
            if queue.len() >= 64 {
                return false;
            }
            queue.push_back(path.as_str().into());
            app.set_waiting_documents(true);
        }
        true
    });
    let weak = app.as_weak();
    app.on_next_document(move || {
        let Some(app) = weak.upgrade() else { return };
        if app.get_modal() != 0 || app.get_pending_action() || app.get_updating() {
            return;
        }
        let path = waiting.borrow_mut().pop_front();
        app.set_waiting_documents(!waiting.borrow().is_empty());
        if let Some(path) = path {
            app.set_menu(0);
            open_document(&app, &tx, path);
        }
    });
}

#[cfg(windows)]
mod tray {
    use super::*;
    slint::slint! {
        #[edition = "1.19"]
        export component Tray inherits SystemTrayIcon {
            icon: @image-url("../ui/icons/shardis.svg");
            tooltip: "Shardis";
            in property <bool> english;
            callback restore();
            callback quit();
            clicked => { root.restore(); }
            Menu {
                MenuItem { title: root.english ? "Open Shardis" : "Открыть Shardis"; activated => { root.restore(); } }
                MenuItem { title: root.english ? "Exit" : "Выход"; activated => { root.quit(); } }
            }
        }
    }
    pub fn setup(app: &App) -> Result<Tray> {
        let tray = Tray::new()?;
        tray.set_english(shardis::i18n::english());
        let weak = app.as_weak();
        tray.on_restore(move || {
            if let Some(app) = weak.upgrade() {
                restore(&app);
            }
        });
        tray.on_quit(|| {
            let _ = slint::quit_event_loop();
        });
        let weak = app.as_weak();
        app.window().on_close_requested(move || {
            if let Some(app) = weak.upgrade() {
                if app.get_prefs().tray {
                    return slint::CloseRequestResponse::HideWindow;
                }
                if app.get_updating() {
                    return slint::CloseRequestResponse::KeepWindowShown;
                }
            }
            let _ = slint::quit_event_loop();
            slint::CloseRequestResponse::HideWindow
        });
        Ok(tray)
    }
}

fn profile_dir(base: &std::path::Path) -> std::path::PathBuf {
    // Older entries have absolute paths to cached metadata. Use the same
    // profile and single-instance lock when upgrading an existing queue.
    let old = base.join("StratumBiT");
    if old.join("queue.sqlite").is_file() {
        old
    } else {
        base.join("Shardis")
    }
}

fn restart(
    guard: std::fs::File,
    mut command: std::process::Command,
) -> Result<std::process::Child> {
    // On Windows a lock released implicitly by closing a handle can linger.
    fs2::FileExt::unlock(&guard).context(crate::i18n::text(
        "Не удалось освободить профиль для перезапуска",
    ))?;
    drop(guard);
    command.spawn().context(crate::i18n::text(
        "Настройки сохранены. Не удалось перезапустить Shardis. Запустите клиент вручную",
    ))
}

fn run() -> Result<()> {
    let document = launch::argument(std::env::args_os().skip(1))?;
    let profile =
        profile_dir(&dirs::data_local_dir().context(crate::i18n::text("Нет папки профиля"))?);
    std::fs::create_dir_all(&profile)?;
    let guard = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(profile.join("session.lock"))?;
    if let Err(e) = fs2::FileExt::try_lock_exclusive(&guard) {
        #[cfg(windows)]
        if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
            return launch::pipe::forward(&profile, document.as_deref());
        }
        return Err(e).context(crate::i18n::text(
            "Не удалось заблокировать профиль. Проверьте значок Shardis в трее",
        ));
    }
    let queue = stratum_core::Queue::open(profile.join("queue.sqlite"))?;
    i18n::init(queue.settings().language);
    let app = App::new()?;
    slint::select_bundled_translation(if i18n::english() { "en" } else { "ru" })
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    bind(&app, tx.clone());
    bind_documents(&app, tx.clone());
    let (_library_timer, library) = library::bind(&app);
    app.set_prefs(view::prefs(queue.settings()));
    app.set_running_engine(queue.settings().engine.into());
    #[cfg(windows)]
    let _tray = tray::setup(&app)?;
    app.show()?;
    if let Some(path) = document {
        open_document(&app, &tx, path);
    }
    let ui = app.as_weak();
    let worker = std::thread::spawn(move || {
        let result = tokio::runtime::Runtime::new()
            .map_err(anyhow::Error::from)
            .and_then(|rt| {
                rt.block_on(service::start(
                    profile,
                    ui.clone(),
                    rx,
                    queue,
                    Some(library),
                ))
            });
        if !matches!(result, Ok(service::Exit::Quit)) {
            let _ = ui.upgrade_in_event_loop(|_| {
                let _ = slint::quit_event_loop();
            });
        }
        result
    });
    let event_loop = slint::run_event_loop();
    let _ = tx.send(Command::Quit);
    app.invoke_import_command("shutdown".into(), 0);
    app.invoke_creator("shutdown".into());
    let exit = worker
        .join()
        .map_err(|_| anyhow::anyhow!(crate::i18n::text("Поток загрузок завершился с ошибкой")))??;
    event_loop?;
    match exit {
        service::Exit::Quit => {
            #[cfg(windows)]
            launch::confirm_setup_exit();
        }
        service::Exit::Restart => {
            // The engine, SQLite session and pipe are gone. Never replay a .torrent argument.
            let exe =
                std::env::current_exe().context(crate::i18n::text("Не найден путь к Shardis"))?;
            restart(guard, std::process::Command::new(exe))?;
        }
        service::Exit::Install(package) => {
            update::install(package, guard)?;
        }
    }
    Ok(())
}

fn main() {
    i18n::init(stratum_core::Language::System);
    if let Err(e) = run() {
        let _ = rfd::MessageDialog::new()
            .set_title("Shardis")
            .set_level(rfd::MessageLevel::Error)
            .set_description(format!("{e:#}"))
            .show();
    }
}

#[cfg(test)]
mod ui_tests;
