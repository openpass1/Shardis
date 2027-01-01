//! The offline creator owns one worker. Only the UI thread accesses the
//! selection model. No queue, discovery client or monitor receives a path.
mod original;

use std::{
    cell::RefCell,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use shardis::{
    files::creator::{Options, Source},
    metainfo::File,
};
use shardis_engine::create::PublicTracker;
use slint::{
    ComponentHandle, Timer,
    winit_030::winit::keyboard::{Key, KeyCode, ModifiersState, PhysicalKey},
};

use crate::{App, selection, service::Sender, view};

pub const MODAL: i32 = 13;

pub fn shortcut(key: &Key, physical: PhysicalKey, modifiers: ModifiersState) -> bool {
    modifiers == ModifiersState::CONTROL
        && (matches!(key, Key::Character(c) if c.eq_ignore_ascii_case("n"))
            || physical == PhysicalKey::Code(KeyCode::KeyN))
}

#[derive(Default)]
struct Progress {
    stop: AtomicBool,
    done: AtomicU64,
    total: AtomicU64,
}

enum Finished {
    Scanned(Arc<Source>, selection::Tree),
    Saved(PathBuf, u32, Box<original::Input>),
    Checked(Box<shardis::engine::CheckedOriginal>),
    Started,
}

struct Job {
    progress: Arc<Progress>,
    worker: JoinHandle<Result<Finished>>,
}

#[derive(Default)]
struct Dialog {
    source: Option<Arc<Source>>,
    job: Option<Job>,
    channel: Option<Sender>,
    original: original::State,
}

impl Drop for Dialog {
    fn drop(&mut self) {
        if let Some(job) = self.job.take() {
            job.progress.stop.store(true, Ordering::Release);
            let _ = job.worker.join();
        }
    }
}

fn scan(path: PathBuf, progress: &Progress) -> Result<Finished> {
    let source = Source::scan(&path, &progress.stop)?;
    let files = source
        .items()
        .iter()
        .enumerate()
        .map(|(i, item)| File {
            id: i as u32,
            name: item.path().join("/"),
            size: item.size(),
        })
        .collect::<Vec<_>>();
    ensure!(
        !progress.stop.load(Ordering::Acquire),
        crate::i18n::text("Просмотр отменён")
    );
    let tree = selection::Tree::new(&files, None);
    Ok(Finished::Scanned(Arc::new(source), tree))
}

fn options(app: &App) -> Result<Options> {
    let v2 = app.get_create_v2();
    let piece_size = match app.get_create_piece() {
        0 => None,
        i @ 1..=11 if !v2 || i <= 9 => Some((16 * 1024) << (i - 1)),
        _ => anyhow::bail!(crate::i18n::text("Выберите размер части")),
    };
    let url = app.get_create_tracker();
    let tracker = if url.trim().is_empty() {
        String::new()
    } else {
        PublicTracker::parse(url.trim())
            .context(crate::i18n::text(
                "Нужен публичный HTTP(S) или UDP с путём / или /announce без параметров",
            ))?
            .as_str()
            .to_owned()
    };
    Ok(Options {
        v2,
        piece_size,
        tracker,
        comment: app.get_create_comment().to_string(),
    })
}

fn confirm(options: &Options) -> bool {
    let note = if options.tracker.is_empty() {
        crate::i18n::text("Без трекера получатель может не найти первого сида.").to_owned()
    } else {
        crate::tr_format!(
            "Всем получателям будет виден полный адрес трекера.\n{}\n\nУбедитесь, что домен и порт не персональные.",
            "Everyone who receives the torrent can see the full tracker URL.\n{}\n\nCheck that the domain and port contain no personal information.",
            options.tracker
        )
    };
    let message = crate::tr_format!(
        "{note}\n\nИмена и комментарий также будут доступны получателям. Сохранить публичный .torrent без запуска раздачи?",
        "{note}\n\nFile names and the comment will also be visible. Save a public .torrent file without starting to seed?"
    );
    rfd::MessageDialog::new()
        .set_title(crate::i18n::text("Создать раздачу"))
        .set_description(message)
        .set_buttons(rfd::MessageButtons::YesNo)
        .show()
        == rfd::MessageDialogResult::Yes
}

impl Dialog {
    fn start(
        &mut self,
        app: &App,
        label: &str,
        work: impl FnOnce(&Progress) -> Result<Finished> + Send + 'static,
    ) -> Result<()> {
        ensure!(
            self.job.is_none(),
            crate::i18n::text("Дождитесь завершения операции")
        );
        let progress = Arc::new(Progress::default());
        let shared = progress.clone();
        let worker = thread::Builder::new()
            .name("create-torrent".into())
            .spawn(move || work(&shared))?;
        self.job = Some(Job { progress, worker });
        app.set_create_progress(0.);
        app.set_create_status(label.into());
        app.set_create_busy(true);
        Ok(())
    }

    fn save(&mut self, app: &App) -> Result<()> {
        let source = self
            .source
            .clone()
            .context(crate::i18n::text("Выберите файл или папку"))?;
        let ids = selection::ids(app);
        ensure!(
            app.get_has_data(),
            crate::i18n::text("Выберите хотя бы один непустой файл")
        );
        ensure!(
            ids.len() <= shardis_engine::create::MAX_FILES,
            crate::i18n::text("Слишком много файлов для .torrent. Исключите часть файлов.")
        );
        let options = options(app)?;
        if !confirm(&options) {
            return Ok(());
        }
        let Some(output) = rfd::FileDialog::new()
            .set_title(crate::i18n::text(
                "Сохранить новый .torrent вне исходной папки",
            ))
            .set_file_name(format!("{}.torrent", source.name()))
            .add_filter("BitTorrent", &["torrent"])
            .save_file()
        else {
            return Ok(());
        };
        self.save_at(app, source, ids, options, output)
    }

    fn save_at(
        &mut self,
        app: &App,
        source: Arc<Source>,
        ids: Vec<u32>,
        options: Options,
        output: PathBuf,
    ) -> Result<()> {
        self.start(
            app,
            crate::i18n::text("Проверяем выбранные файлы…"),
            move |progress| {
                let plan = source.prepare(&ids, &options)?;
                progress.total.store(plan.total(), Ordering::Release);
                let preview = plan.save(&output, &progress.stop, |n| {
                    progress.done.store(n, Ordering::Release);
                })?;
                let path = if source.is_multi() && !preview.meta.multi {
                    source.root().join(&preview.meta.files[0].name)
                } else {
                    source.root().to_owned()
                };
                let data = original::Input {
                    preview,
                    path: Some(path),
                };
                Ok(Finished::Saved(output, plan.piece_size(), Box::new(data)))
            },
        )
    }

    fn reset(&mut self, app: &App) {
        self.source = None;
        self.original = Default::default();
        app.set_origin_path("".into());
        app.set_origin_summary("".into());
        app.set_origin_ready(false);
        app.set_origin_committing(false);
        app.set_choices(Default::default());
        app.set_marked(0);
        app.set_has_data(false);
        app.set_selection("".into());
        app.set_create_name("".into());
        app.set_create_tracker("".into());
        app.set_create_comment("".into());
        app.set_create_piece(0);
        app.set_create_v2(false);
        app.set_create_error("".into());
        app.set_create_status("".into());
        app.set_create_progress(0.);
        app.set_create_done(false);
        app.set_create_busy(false);
    }

    fn command(&mut self, app: &App, name: &str) -> Result<()> {
        if name == "shutdown" {
            *self = Self::default();
            return Ok(());
        }
        if name == "open"
            && matches!(app.get_modal(), 0 | 1)
            && !app.get_pending_action()
            && !app.get_updating()
            && self.job.is_none()
        {
            self.reset(app);
            app.set_magnet("".into());
            app.set_error_message("".into());
            app.set_modal(MODAL);
            return Ok(());
        }
        if matches!(name, "own" | "site")
            && (app.get_modal() == 1 || (app.get_modal() == MODAL && app.get_create_done()))
            && self.job.is_none()
            && !app.get_pending_action()
            && !app.get_updating()
        {
            return self.open_original(app, name);
        }
        if !matches!(app.get_modal(), MODAL | original::MODAL) || app.get_origin_committing() {
            return Ok(());
        }
        if name == "cancel" {
            if let Some(job) = &self.job {
                job.progress.stop.store(true, Ordering::Release);
                app.set_create_status(crate::i18n::text("Завершаем операцию…").into());
            } else {
                self.reset(app);
                app.set_modal(0);
            }
            return Ok(());
        }
        if app.get_modal() == original::MODAL && self.job.is_none() {
            return self.original_command(app, name);
        }
        if self.job.is_some() || app.get_create_done() {
            return Ok(());
        }
        app.set_create_error("".into());
        match name {
            "file" | "folder" => {
                let picker = rfd::FileDialog::new();
                let path = if name == "file" {
                    picker.pick_file()
                } else {
                    picker.pick_folder()
                };
                if let Some(path) = path {
                    self.source = None;
                    app.set_choices(Default::default());
                    app.set_create_name("".into());
                    app.set_has_data(false);
                    self.start(
                        app,
                        crate::i18n::text("Проверяем имена и размеры…"),
                        move |progress| scan(path, progress),
                    )?;
                }
            }
            "save" => self.save(app)?,
            _ => (),
        }
        Ok(())
    }

    fn finish(&mut self, app: &App, result: Result<Finished>, cancelled: bool) {
        app.set_create_busy(false);
        app.set_origin_committing(false);
        app.set_create_status("".into());
        match result {
            // A cancellation requested after the exclusive rename cannot
            // retract the published file. Always show its actual outcome.
            Ok(Finished::Saved(path, size, data)) => {
                self.original.input = Some(*data);
                app.set_create_done(true);
                app.set_create_progress(1.);
                let piece = view::bytes(u64::from(size));
                let label = crate::tr_format!(
                    "Сохранено • часть {piece}\n{}",
                    "Saved • piece size {piece}\n{}",
                    path.display()
                );
                app.set_create_status(label.into());
                app.set_choices(Default::default());
                self.source = None;
            }
            Ok(Finished::Started) => {
                self.reset(app);
                app.set_modal(0);
            }
            _ if cancelled => {
                self.reset(app);
                app.set_modal(0);
            }
            Ok(Finished::Checked(checked)) => {
                self.original.checked = Some(checked);
                app.set_origin_ready(true);
                app.set_create_progress(1.);
                app.set_create_status(
                    crate::i18n::text("Файлы совпадают. Можно начать раздачу.").into(),
                );
            }
            Ok(Finished::Scanned(source, tree)) => {
                app.set_create_name(source.name().into());
                tree.attach(app);
                self.source = Some(source);
            }
            Err(err) => app.set_create_error(format!("{err:#}").into()),
        }
    }

    fn poll(&mut self, app: &App) -> bool {
        let Some(job) = &self.job else {
            return false;
        };
        if !job.worker.is_finished() {
            let p = &job.progress;
            let total = p.total.load(Ordering::Acquire);
            if total != 0 && !p.stop.load(Ordering::Acquire) {
                let done = p.done.load(Ordering::Acquire);
                app.set_create_progress(done as f32 / total as f32);
                let status = if done == total {
                    crate::i18n::text("Проверяем файл .torrent…").to_owned()
                } else {
                    let size = view::bytes(total);
                    crate::tr_format!(
                        "Хеширование   {} из {size}",
                        "Hashing   {} of {size}",
                        view::bytes(done)
                    )
                };
                app.set_create_status(status.into());
            }
            return true;
        }
        let job = self.job.take().unwrap();
        let cancelled = job.progress.stop.load(Ordering::Acquire);
        let outcome = job.worker.join().unwrap_or_else(|_| {
            Err(anyhow::anyhow!(crate::i18n::text(
                "Ошибка потока создания раздачи"
            )))
        });
        self.finish(app, outcome, cancelled);
        false
    }
}

// The worker never posts one UI event per block. Poll only while there is
// outstanding work, including the short interval after a cancel request.
fn tick(ui: slint::Weak<App>, state: Rc<RefCell<Dialog>>) {
    Timer::single_shot(Duration::from_millis(100), move || {
        let Some(app) = ui.upgrade() else { return };
        let repeat = state.borrow_mut().poll(&app);
        if repeat {
            tick(ui, state);
        }
    });
}

pub fn bind(app: &App, sender: Sender) {
    let dialog = Dialog {
        channel: Some(sender),
        source: None,
        job: None,
        original: Default::default(),
    };
    bind_state(app, Rc::new(RefCell::new(dialog)));
}

fn bind_state(app: &App, state: Rc<RefCell<Dialog>>) {
    let weak = app.as_weak();
    app.on_creator(move |name| {
        let Some(app) = weak.upgrade() else { return };
        let Ok(mut dialog) = state.try_borrow_mut() else {
            return;
        };
        let idle = dialog.job.is_none();
        if let Err(err) = dialog.command(&app, name.as_str()) {
            app.set_create_error(format!("{err:#}").into());
        }
        if idle && dialog.job.is_some() {
            tick(app.as_weak(), state.clone());
        }
    });
}

#[cfg(test)]
pub(super) mod tests;
