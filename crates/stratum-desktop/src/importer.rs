//! Offline profile preview, local verification and explicit queue admission.
//! The client UI owns each checked plan until the user confirms the batch.
mod profiles;
#[cfg(test)]
pub(crate) mod tests;

use std::{
    cell::RefCell,
    collections::HashSet,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use shardis::{
    engine::{CheckedOriginal, OriginalContext},
    metainfo::Preview,
};
use slint::{ComponentHandle, Timer};

use crate::{
    App, ImportRow,
    service::{Command, Sender},
    view,
};
use profiles::{Candidate, Client};

const MODAL: i32 = 16;
const OFFLINE: &str = "Служба очереди недоступна";
const SCANNING: &str = "Читаем профиль без подключения к сети…";
const HINT: &str =
    "Проверьте пути и отметьте раздачи. Проверка читает только выбранные файлы и не изменяет их.";

struct Row {
    label: String,
    path: PathBuf,
    paused: bool,
    selected: bool,
    preview: Option<Preview>,
    checked: Option<Box<CheckedOriginal>>,
    message: String,
}

impl Row {
    fn new(item: Candidate, seen: &mut HashSet<String>) -> Self {
        let mut row = Self {
            label: item.name,
            path: item.source,
            paused: item.paused,
            selected: false,
            preview: None,
            checked: None,
            message: String::new(),
        };
        if let Some(reason) = item.issue {
            row.message = reason;
            return row;
        }
        let Ok(preview) = Preview::import_original(item.metadata) else {
            row.message = crate::i18n::text("Нужны полные и совместимые метаданные v1").into();
            return row;
        };
        row.label.clone_from(&preview.meta.name);
        if !seen.insert(preview.meta.key.clone()) {
            row.message = crate::i18n::text("Повтор в профиле").into();
        } else {
            row.preview = Some(preview);
        }
        row
    }

    fn size(&self) -> u64 {
        self.preview
            .as_ref()
            .map_or(0, |p| p.meta.selected_size(&[]))
    }

    fn display(&self) -> ImportRow {
        let mut detail = self.message.clone();
        let size = if let Some(p) = &self.preview {
            if detail.is_empty() {
                let state = if self.paused {
                    crate::i18n::text("На паузе")
                } else {
                    crate::i18n::text("Активна")
                };
                let kind = if p.meta.private {
                    crate::i18n::text("Приватная")
                } else {
                    crate::i18n::text("Публичная")
                };
                let verified = if self.checked.is_some() {
                    crate::i18n::text("Проверено")
                } else {
                    crate::i18n::text("Ожидает проверки")
                };
                detail = crate::tr_format!(
                    "{verified}  ·  {state}  ·  {kind}  ·  файлов {}",
                    "{verified}  ·  {state}  ·  {kind}  ·  {} files",
                    p.meta.files.len()
                );
            }
            view::bytes(self.size())
        } else {
            String::new()
        };
        ImportRow {
            name: self.label.as_str().into(),
            path: self.path.to_string_lossy().as_ref().into(),
            detail: detail.into(),
            size: size.into(),
            selected: self.selected,
            available: self.preview.is_some(),
            verified: self.checked.is_some(),
        }
    }
}

#[derive(Default)]
struct Progress {
    cancel: AtomicBool,
    paused: AtomicBool,
    done: AtomicU64,
    total: AtomicU64,
    index: AtomicUsize,
}

impl Progress {
    fn wait(&self) -> bool {
        while self.paused.load(Ordering::Acquire) && !self.cancel.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(80));
        }
        !self.cancel.load(Ordering::Acquire)
    }
}

fn context(tx: &Sender) -> Result<OriginalContext> {
    let (reply, result) = mpsc::channel();
    tx.send(Command::OriginalContext(reply))
        .map_err(|_| anyhow::anyhow!(crate::i18n::text(OFFLINE)))?;
    result.recv().context(crate::i18n::text(OFFLINE))?
}

fn verify(rows: &mut [Row], profile: &Path, tx: &Sender, p: &Progress) -> Result<()> {
    // Even a queue error at the start of a repeat check must invalidate
    // earlier results for this batch.
    for row in rows.iter_mut() {
        row.checked = None;
    }
    let context = context(tx)?;
    let total = rows
        .iter()
        .filter(|r| r.selected)
        .fold(0u64, |n, r| n.saturating_add(r.size()));
    p.total.store(total, Ordering::Release);
    let mut previous = 0u64;
    let mut paths = HashSet::new();
    for (i, row) in rows.iter_mut().enumerate().filter(|(_, row)| row.selected) {
        if !p.wait() {
            break;
        }
        let preview = row
            .preview
            .as_ref()
            .context(crate::i18n::text("Нет метаданных"))?;
        p.index.store(i + 1, Ordering::Release);
        row.message.clear();
        let planned = context
            .preview_import(preview, &row.path)
            .and_then(|_| profiles::check_source(profile, &row.path, preview.meta.multi));
        if let Err(e) = planned {
            row.selected = false;
            row.message = e.to_string();
            continue;
        }
        let targets = preview.meta.files.iter().map(|file| {
            let target = if preview.meta.multi {
                row.path.join(&file.name)
            } else {
                row.path.clone()
            };
            target
                .components()
                .collect::<PathBuf>()
                .to_string_lossy()
                .to_uppercase()
        });
        if targets.clone().any(|name| paths.contains(&name)) {
            row.selected = false;
            row.message = crate::i18n::text("Путь выбран в другой задаче").into();
            continue;
        }
        let checked = context.check(preview.clone(), &row.path, &p.cancel, |bytes| {
            p.done
                .store(previous.saturating_add(bytes), Ordering::Release);
            p.wait();
        });
        if p.cancel.load(Ordering::Acquire) {
            break;
        }
        match checked {
            Ok(checked) => {
                paths.extend(targets);
                row.checked = Some(Box::new(checked));
            }
            Err(e) => {
                row.message = e.to_string();
                row.selected = false;
            }
        }
        previous = previous.saturating_add(row.size());
    }
    Ok(())
}

fn commit(
    rows: &mut [Row],
    profile: &Path,
    tx: &Sender,
    start: bool,
    fast: bool,
    p: &Progress,
) -> Result<String> {
    ensure!(
        rows.iter().all(|r| !r.selected || r.checked.is_some()),
        crate::i18n::text("Проверьте выбранные файлы")
    );
    let mut added = 0;
    let mut failed = 0;
    for (i, row) in rows.iter_mut().enumerate().filter(|(_, row)| row.selected) {
        if !p.wait() {
            break;
        }
        p.index.store(i + 1, Ordering::Release);
        let checked = row
            .checked
            .take()
            .context(crate::i18n::text("Нет результата проверки"))?;
        let preview = row
            .preview
            .as_ref()
            .context(crate::i18n::text("Нет метаданных"))?;
        if let Err(e) = profiles::check_source(profile, &row.path, preview.meta.multi) {
            failed += 1;
            row.selected = false;
            row.message = e.to_string();
            continue;
        }
        let (reply, result) = mpsc::channel();
        let active = start && !row.paused;
        tx.send(Command::ImportOriginal(checked, active, fast, reply))
            .map_err(|_| anyhow::anyhow!(crate::i18n::text(OFFLINE)))?;
        row.selected = false;
        match result.recv().context(crate::i18n::text(OFFLINE))? {
            Ok(()) => {
                added += 1;
                row.preview = None;
                row.message = if active {
                    crate::i18n::text("Добавлено в очередь")
                } else {
                    crate::i18n::text("Добавлено на паузе")
                }
                .into();
            }
            Err(e) => {
                failed += 1;
                row.message = e.to_string();
            }
        }
    }
    Ok(crate::tr_format!(
        "Добавлено {added}. Ошибок {failed}. Исходные файлы и профиль сохранены.",
        "Added {added}. Failed {failed}. Original files and profile preserved."
    ))
}

type Work = (Vec<Row>, Result<String>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    Scan = 1,
    Verify = 2,
    Commit = 3,
}

struct Job {
    progress: Arc<Progress>,
    thread: JoinHandle<Work>,
}

struct Dialog {
    service: Sender,
    defaults: [Option<PathBuf>; 3],
    pending_scan: bool,
    profile: Option<PathBuf>,
    torrents: Option<PathBuf>,
    rows: Vec<Row>,
    job: Option<Job>,
}

impl Drop for Dialog {
    fn drop(&mut self) {
        self.cancel_job();
    }
}

fn client(index: i32) -> Client {
    match index {
        1 => Client::Utorrent,
        2 => Client::Bittorrent,
        _ => Client::Qbittorrent,
    }
}

impl Dialog {
    fn show(&self, app: &App) {
        let selected = self.rows.iter().filter(|row| row.selected);
        app.set_import_count(selected.clone().count() as i32);
        app.set_import_ready(selected.filter(|row| row.checked.is_some()).count() as i32);
        app.set_import_rows(view::model(self.rows.iter().map(Row::display).collect()));
    }

    fn reset(&mut self, app: &App) {
        self.rows.clear();
        app.set_import_start(false);
        app.set_import_progress(0.);
        app.set_import_profile(
            self.profile
                .as_ref()
                .map(|p| p.to_string_lossy().as_ref().into())
                .unwrap_or_default(),
        );
        app.set_import_torrents(
            self.torrents
                .as_ref()
                .map(|p| p.to_string_lossy().as_ref().into())
                .unwrap_or_default(),
        );
        self.show(app);
        app.set_import_status(crate::i18n::text("Закройте исходный клиент. Для импорта включите движок Shardis и раздачу после завершения.").into());
    }

    fn cancel_job(&mut self) {
        self.pending_scan = false;
        if let Some(job) = &self.job {
            job.progress.cancel.store(true, Ordering::Release);
        }
    }

    fn scan(&mut self, app: &App) -> Result<()> {
        self.reset(app);
        // Keep one worker and one polling timer. Rapid changes replace the pending
        // request, so the next scan always reads the latest client and folders.
        if let Some(job) = &self.job {
            job.progress.cancel.store(true, Ordering::Release);
            self.pending_scan = true;
            app.set_import_work(Operation::Scan as i32);
            app.set_import_status(crate::i18n::text(SCANNING).into());
            return Ok(());
        }
        self.start(app, Operation::Scan)
    }

    fn select_client(&mut self, app: &App, index: i32) -> Result<()> {
        self.profile = self.defaults[index as usize].clone();
        self.torrents = None;
        app.set_import_client(index);
        self.scan(app)
    }

    fn command(&mut self, app: &App, cmd: &str, index: i32) -> Result<()> {
        if cmd == "shutdown" {
            self.cancel_job();
            return Ok(());
        }
        if cmd == "open" && app.get_modal() == 1 && app.get_import_work() < Operation::Verify as i32
        {
            app.set_error_message("".into());
            app.set_import_proof(true);
            app.set_modal(MODAL);
            let default = self
                .defaults
                .iter()
                .enumerate()
                .position(|(i, dir)| {
                    dir.as_ref()
                        .is_some_and(|p| profiles::present(client(i as i32), p))
                })
                .unwrap_or(0);
            return self.select_client(app, default as i32);
        }
        if app.get_modal() != MODAL {
            return Ok(());
        }
        let work = app.get_import_work();
        if work < Operation::Verify as i32 {
            match cmd {
                "cancel" | "back" => {
                    self.cancel_job();
                    self.profile = None;
                    self.torrents = None;
                    self.reset(app);
                    app.set_import_work(0);
                    if cmd == "back" {
                        app.set_modal(1);
                    } else {
                        app.set_magnet("".into());
                        app.set_modal(0);
                    }
                    return Ok(());
                }
                "client" if (0..3).contains(&index) && index != app.get_import_client() => {
                    return self.select_client(app, index);
                }
                "auto" if work == 0 => return self.select_client(app, app.get_import_client()),
                _ => (),
            }
        }
        if let Some(job) = &self.job {
            match cmd {
                "cancel" if work == Operation::Verify as i32 => {
                    job.progress.cancel.store(true, Ordering::Release);
                    app.set_import_status(crate::i18n::text("Останавливаем проверку…").into());
                }
                "pause" if work == Operation::Verify as i32 => {
                    let pause = !app.get_import_paused();
                    job.progress.paused.store(pause, Ordering::Release);
                    app.set_import_paused(pause);
                }
                _ => (),
            }
            return Ok(());
        }
        match cmd {
            "profile" | "torrents" => {
                let folder = rfd::FileDialog::new()
                    .set_title(if cmd == "profile" {
                        crate::i18n::text("Папка профиля торрент-клиента")
                    } else {
                        crate::i18n::text("Папка с файлами .torrent")
                    })
                    .pick_folder();
                if let Some(folder) = folder {
                    if cmd == "profile" {
                        self.profile = Some(folder);
                        self.torrents = None;
                    } else {
                        self.torrents = Some(folder);
                    }
                    self.scan(app)?;
                }
            }
            "toggle" | "all" | "none" => {
                let mut changed = false;
                for (i, row) in self
                    .rows
                    .iter_mut()
                    .enumerate()
                    .filter(|(_, row)| row.preview.is_some())
                {
                    if cmd == "toggle" && i as i32 != index {
                        continue;
                    }
                    let selected = cmd == "all" || (cmd == "toggle" && !row.selected);
                    changed |= row.selected != selected;
                    row.selected = selected;
                }
                if changed {
                    for row in &mut self.rows {
                        row.checked = None;
                    }
                    app.set_import_progress(0.);
                }
                self.show(app);
                app.set_import_status(crate::i18n::text(HINT).into());
            }
            "verify" if app.get_import_count() > 0 => self.start(app, Operation::Verify)?,
            "commit" => self.start(app, Operation::Commit)?,
            _ => (),
        }
        Ok(())
    }

    fn start(&mut self, app: &App, operation: Operation) -> Result<()> {
        let source = client(app.get_import_client());
        let profile = self
            .profile
            .clone()
            .context(crate::i18n::text("Выберите профиль"))?;
        let torrents = self.torrents.clone();
        let tx = self.service.clone();
        let start = app.get_import_start();
        let fast = app.get_import_proof();
        if operation == Operation::Commit {
            ensure!(
                app.get_import_count() > 0 && app.get_import_ready() == app.get_import_count(),
                crate::i18n::text("Проверьте выбранные файлы")
            );
        }
        let progress = Arc::new(Progress::default());
        let p = progress.clone();
        let mut rows = std::mem::take(&mut self.rows);
        let worker = thread::Builder::new().name("shardis-import".into()).spawn(move || {
            let result = (|| -> Result<String> {
                match operation {
                    Operation::Scan => {
                        rows.clear();
                        let list = profiles::scan_with_torrents(source, &profile, torrents.as_deref(), &p.cancel)?;
                        // Discovery has no queue access and never opens data paths.
                        // Check reservations against a fresh queue only on Verify.
                        let mut seen = HashSet::new();
                        for item in list {
                            if !p.wait() {
                                break;
                            }
                            rows.push(Row::new(item, &mut seen));
                        }
                        Ok(if rows.is_empty() {
                            crate::i18n::text("Раздач в этой папке нет.")
                        } else {
                            crate::i18n::text(HINT)
                        }.into())
                    }
                    Operation::Verify => {
                        verify(&mut rows, &profile, &tx, &p)?;
                        let ready = rows.iter().filter(|r| r.selected && r.checked.is_some()).count();
                        Ok(crate::tr_format!("Проверено и готово к импорту {ready}. После импорта остановленные задачи останутся на паузе.", "Verified and ready to import {ready}. Paused torrents will stay paused."))
                    }
                    Operation::Commit => commit(&mut rows, &profile, &tx, start, fast, &p),
                }
            })();
            (rows, result)
        })?;
        self.job = Some(Job {
            thread: worker,
            progress,
        });
        app.set_import_work(operation as i32);
        app.set_import_progress(0.);
        app.set_import_status(
            match operation {
                Operation::Scan => crate::i18n::text(SCANNING),
                Operation::Verify => crate::i18n::text("Проверяем файлы на диске…"),
                Operation::Commit => crate::i18n::text("Сохраняем проверенные раздачи…"),
            }
            .into(),
        );
        Ok(())
    }

    fn poll(&mut self, app: &App) -> bool {
        let Some(job) = &self.job else { return false };
        if !job.thread.is_finished() {
            let p = &job.progress;
            let total = p.total.load(Ordering::Acquire);
            if total > 0 && !p.cancel.load(Ordering::Acquire) {
                let done = p.done.load(Ordering::Acquire);
                let item = p.index.load(Ordering::Acquire);
                let label = if app.get_import_paused() {
                    crate::i18n::text("Пауза")
                } else {
                    crate::i18n::text("Сверка")
                };
                app.set_import_progress(done as f32 / total as f32);
                app.set_import_status(
                    crate::tr_format!(
                        "{label}  ·  № {item}  ·  {} из {}",
                        "{label}  ·  #{item}  ·  {} of {}",
                        view::bytes(done),
                        view::bytes(total)
                    )
                    .into(),
                );
            }
            return true;
        }
        let job = self.job.take().unwrap();
        let cancelled = job.progress.cancel.load(Ordering::Acquire);
        let (mut rows, result) = job.thread.join().unwrap_or_else(|_| {
            (
                vec![],
                Err(anyhow::anyhow!(crate::i18n::text(
                    "Поток импорта остановлен"
                ))),
            )
        });
        if app.get_modal() != MODAL {
            return false;
        }
        if std::mem::take(&mut self.pending_scan) {
            app.set_import_work(0);
            if let Err(e) = self.start(app, Operation::Scan) {
                app.set_import_status(e.to_string().into());
            }
            return self.job.is_some();
        }
        let status = if cancelled {
            for row in &mut rows {
                row.checked = None;
            }
            crate::i18n::text("Отменено. Раздачи не добавлены.").into()
        } else {
            if result.is_ok() && app.get_import_work() == Operation::Verify as i32 {
                app.set_import_progress(1.);
            }
            result.unwrap_or_else(|e| e.to_string())
        };
        self.rows = rows;
        self.show(app);
        app.set_import_status(status.into());
        app.set_import_work(0);
        app.set_import_paused(false);
        false
    }
}

fn tick(ui: slint::Weak<App>, state: Rc<RefCell<Dialog>>) {
    Timer::single_shot(Duration::from_millis(100), move || {
        let Some(app) = ui.upgrade() else { return };
        let repeat = state.borrow_mut().poll(&app);
        if repeat {
            tick(ui, state);
        }
    });
}

pub fn bind(app: &App, service: Sender) {
    bind_profiles(
        app,
        service,
        [0, 1, 2].map(|i| profiles::default_dir(client(i))),
    );
}

fn bind_profiles(app: &App, service: Sender, defaults: [Option<PathBuf>; 3]) {
    let state = Rc::new(RefCell::new(Dialog {
        service,
        defaults,
        pending_scan: false,
        profile: None,
        torrents: None,
        rows: Vec::new(),
        job: None,
    }));
    let ui = app.as_weak();
    app.on_import_command(move |cmd, index| {
        let Some(app) = ui.upgrade() else { return };
        let Ok(mut dialog) = state.try_borrow_mut() else {
            return;
        };
        let idle = dialog.job.is_none();
        if let Err(e) = dialog.command(&app, cmd.as_str(), index) {
            app.set_import_status(e.to_string().into());
            dialog.show(&app);
        }
        if idle && dialog.job.is_some() {
            tick(ui.clone(), state.clone());
        }
    });
}
