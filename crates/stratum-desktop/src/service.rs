use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use shardis::{
    engine::{CheckedOriginal, Engine, OriginalContext, PublicLookup},
    files::Plan,
    metainfo::{Preview, Source},
    update::{self, Update},
};
use shardis_engine::magnet::DiscoveryProgress;
use slint::Weak;
use stratum_core::{Input, Queue, UpdateChannel};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender},
    task::JoinSet,
};

use crate::{
    App, Options,
    monitor::{End, Recorder, ordinary_path},
    selection::Tree,
    view::{self, View},
};

pub mod batch;

pub type Sender = UnboundedSender<Command>;

pub enum Exit {
    Quit,
    Restart,
    Install(update::Package),
}

pub enum Command {
    Queue(Input),
    Limit(i32),
    Save(Options),
    Card,
    Select(String),
    Tab(i32),
    Filter(i32),
    Inspect(Source, i32),
    OriginalContext(std::sync::mpsc::Sender<Result<OriginalContext>>),
    SeedOriginal(Box<CheckedOriginal>, std::sync::mpsc::Sender<Result<()>>),
    ImportOriginal(
        Box<CheckedOriginal>,
        bool,
        bool,
        std::sync::mpsc::Sender<Result<()>>,
    ),
    ContinueLookup(i32, String),
    Cancel,
    Confirm(PathBuf, Vec<u32>, bool),
    Rules(String),
    SaveRules(String, shardis::engine::Rules),
    SetFiles(String, Vec<u32>, bool),
    Sort(i32),
    Verify(String),
    Repair(String, Option<u32>),
    Reconnect(String, PathBuf),
    Overwrite,
    Decline,
    Batch(batch::Request),
    Remove(String, bool),
    Column(i32),
    Locks(PathBuf, i32),
    Channel(UpdateChannel),
    Auto,
    Check,
    Install(String),
    Monitor(bool),
    MonitorRestart,
    VerifySuspect,
    ShowLog,
    Quit,
}

impl Command {
    // Keep diagnostics independent of the command's payload, even on errors.
    fn event(&self) -> Option<&'static str> {
        Some(match self {
            Self::Queue(Input::Resume(_)) => "resume",
            Self::Queue(Input::SetForced { enabled: true, .. }) => "force",
            Self::Queue(Input::SetForced { enabled: false, .. }) => "unforce",
            Self::Queue(Input::Stop(_)) => "stop",
            Self::Confirm(..) | Self::Overwrite => "add",
            Self::Batch(request) => return request.event(),
            Self::Remove(..) => "remove",
            Self::SeedOriginal(..) => "seed_original",
            Self::ImportOriginal(..) => "import_original",
            Self::SaveRules(..) => "rules",
            Self::Verify(_) => "verify",
            Self::VerifySuspect => "verify_suspect",
            Self::Repair(..) => "repair",
            Self::Reconnect(..) => "reconnect",
            Self::SetFiles(..) => "selection",
            Self::Save(_) | Self::Limit(_) => "settings",
            Self::Quit => "quit",
            _ => return None,
        })
    }
}

struct Worker {
    engine: Engine,
    library: crate::library::Feed,
    ui: Weak<App>,
    view: View,
    pending: Option<Preview>,
    lookup: Option<(i32, PublicLookup)>,
    replacement: Option<Plan>,
    batch: Option<batch::Group>,
    previews: JoinSet<(i32, Result<Preview>)>,
    checks: JoinSet<Result<Option<Update>>>,
    last_check: Instant,
    update: Option<Update>,
    downloads: JoinSet<Result<update::Package>>,
    log_dir: PathBuf,
    log_file: Option<PathBuf>,
    recorder: Option<Recorder>,
    before_restart: bool,
    after_restart: bool,
    closing_logs: JoinSet<Result<End>>,
}

// A delayed callback must not consume a newer search. Only one public
// lookup may follow an explicit submission of this exact magnet.
pub(super) fn take_lookup(
    pending: &mut Option<(i32, PublicLookup)>,
    request: i32,
    uri: &str,
) -> Result<Option<PublicLookup>> {
    let Some((_, lookup)) = pending.take_if(|(id, _)| *id == request) else {
        return Ok(None);
    };
    ensure!(
        lookup.matches(uri),
        crate::i18n::text("Magnet-ссылка изменилась.")
    );
    Ok(Some(lookup))
}

fn error(ui: &Weak<App>, err: anyhow::Error) {
    let _ = ui.upgrade_in_event_loop(move |app| app.set_error_message(format!("{err:#}").into()));
}

impl Worker {
    fn monitor_status(&self, note: &'static str) {
        let recording = self.recorder.is_some();
        let restart = self.before_restart || self.after_restart;
        let exists = ordinary_path(&self.log_dir, true);
        let _ = self.ui.upgrade_in_event_loop(move |app| {
            app.set_recording(recording);
            app.set_monitor_restart(restart);
            app.set_monitor_busy(false);
            app.set_monitor_note(note.into());
            app.set_has_logs(exists);
        });
    }

    fn stop_recording(&mut self, exiting: bool) {
        if self.before_restart
            && !exiting
            && let Err(e) = Recorder::disarm(&self.log_dir)
        {
            self.monitor_status(crate::i18n::text(
                "Не удалось отменить запись следующего запуска. Повторите остановку.",
            ));
            error(&self.ui, e.into());
            return;
        }
        self.before_restart = false;
        self.after_restart = false;
        if let Some(mut recorder) = self.recorder.take() {
            recorder.record(&self.engine, "final", Duration::ZERO, false, None);
            self.closing_logs.spawn(recorder.finish());
        }
    }

    fn monitor_error(&self, err: anyhow::Error) {
        self.monitor_status(crate::i18n::text(
            "Не удалось записать журнал. Проверьте доступ и место на диске.",
        ));
        error(&self.ui, err);
    }

    fn check(&mut self) {
        let channel = self.engine.queue.settings().update_channel;
        self.last_check = Instant::now();
        self.checks = JoinSet::new();
        self.update = None;
        let _ = self.ui.upgrade_in_event_loop(|app| {
            app.set_update_text(crate::i18n::text("Проверяем выпуски на GitHub…").into());
            app.set_checking(true);
            app.set_update_ready(false);
        });
        self.checks.spawn(update::check(channel));
    }

    fn checked(&mut self, result: Result<Option<Update>>) {
        let text = match result {
            Ok(Some(update)) => {
                let channel = if update.preview {
                    "Pre-release"
                } else {
                    "Stable"
                };
                let message = crate::tr_format!(
                    "Доступна версия {} · {channel}\n{}\nПосле проверки SHA-256 клиент перезапустится и восстановит очередь.",
                    "Version {} available · {channel}\n{}\nAfter verifying SHA-256, Shardis will restart and restore the queue.",
                    update.version,
                    update.engine_summary()
                );
                self.update = Some(update);
                message
            }
            Ok(None) => crate::i18n::text("Новых сборок для этого канала нет.").to_owned(),
            Err(e) => crate::tr_format!(
                "Не удалось проверить обновления. {e}",
                "Could not check for updates. {e}"
            ),
        };
        let available = self.update.as_ref().map(|u| u.version.to_string());
        let _ = self.ui.upgrade_in_event_loop(move |app| {
            app.set_update_text(text.into());
            app.set_update_ready(available.is_some());
            app.set_available_version(available.unwrap_or_default().into());
            app.set_checking(false);
        });
    }

    fn continue_lookup(&mut self, request: i32, uri: String, lookup: PublicLookup) {
        self.lookup = Some((request, lookup));
        let _ = self.ui.upgrade_in_event_loop(move |app| {
            app.invoke_continue_lookup(request, uri.into());
        });
    }

    fn cancel_preview(&mut self) {
        self.previews = JoinSet::new();
        if let Some(recorder) = &mut self.recorder {
            recorder.end_lookup(&self.engine, "magnet_cancelled", false);
            if self.lookup.is_some() {
                recorder.record(
                    &self.engine,
                    "magnet_cancelled",
                    Duration::ZERO,
                    false,
                    None,
                );
            }
        }
        self.lookup = None;
    }

    fn progress(
        &mut self,
        request: i32,
        dht: Option<bool>,
    ) -> Box<dyn FnMut(DiscoveryProgress) + Send> {
        let ui = self.ui.clone();
        let metrics = dht.and_then(|dht| {
            self.recorder
                .as_mut()
                .map(|r| r.begin_lookup(&self.engine, dht))
        });
        Box::new(move |p| {
            if let Some(metrics) = &metrics {
                let _ = metrics.send(p);
            }
            let _ = ui.upgrade_in_event_loop(move |app| {
                if app.get_modal() != 2 || app.get_preview_request() != request {
                    return;
                }
                let source = if p.dht {
                    crate::i18n::text("Публичный поиск в DHT").to_owned()
                } else if p.trackers_total == 0 {
                    crate::i18n::text("Прямое подключение").to_owned()
                } else {
                    crate::tr_format!(
                        "Трекеры {}/{} · ответили {}",
                        "Trackers {}/{} · responded {}",
                        p.trackers_done,
                        p.trackers_total,
                        p.trackers_ok
                    )
                };
                let mut status = crate::tr_format!(
                    "{source} · найдено адресов {}\nПопыток {} · подключено {} · µTP {}",
                    "{source} · {} addresses found\nAttempts {} · connected {} · µTP {}",
                    p.peers_found,
                    p.peers_tried,
                    p.peers_connected,
                    p.utp_attempts
                );
                if p.metadata_size > 0 {
                    status.push_str(&crate::tr_format!(
                        "\nМетаданные {} из {}",
                        "\nMetadata {} of {}",
                        view::bytes(p.metadata_bytes as u64),
                        view::bytes(p.metadata_size as u64)
                    ));
                }
                app.set_lookup_status(status.into());
                app.set_lookup_progress(if p.metadata_size > 0 {
                    (p.metadata_bytes as f32 / p.metadata_size as f32).min(1.)
                } else {
                    0.
                });
            });
        })
    }

    fn preview(&mut self, request: i32, result: Result<Preview>) {
        match result {
            Ok(p) => {
                if let Some(recorder) = &mut self.recorder {
                    recorder.end_lookup(&self.engine, "magnet_success", false);
                }
                let title = p.meta.name.clone();
                let tree = Tree::new(&p.meta.files, Some(&p.selected));
                let subfolder = self
                    .engine
                    .queue
                    .settings()
                    .create_subfolder
                    .unwrap_or(p.meta.multi);
                let name = p.meta.folder_name();
                self.pending = Some(p);
                let _ = self.ui.upgrade_in_event_loop(move |app| {
                    if app.get_modal() != 2 || app.get_preview_request() != request {
                        return;
                    }
                    app.set_incoming(title.into());
                    app.set_folder(app.get_prefs().folder);
                    app.set_subfolder(subfolder);
                    app.set_subfolder_name(name.into());
                    tree.show(&app);
                });
            }
            Err(e) => {
                if let Some((uri, lookup)) = self.engine.retry_lookup(&e) {
                    if let Some(recorder) = &mut self.recorder {
                        recorder.end_lookup(&self.engine, "magnet_fallback", true);
                    }
                    self.continue_lookup(request, uri, lookup);
                    return;
                }
                if let Some(recorder) = &mut self.recorder {
                    recorder.end_lookup(&self.engine, "magnet_failed", true);
                }
                let _ = self.ui.upgrade_in_event_loop(move |app| {
                    if app.get_modal() == 2 && app.get_preview_request() == request {
                        app.set_modal(1);
                        app.set_error_message(format!("{e:#}").into());
                    }
                });
            }
        }
    }

    async fn finish_add(&mut self, plan: Plan) -> Result<()> {
        let preview = self
            .pending
            .as_ref()
            .context(crate::i18n::text("Снова откройте торрент"))?;
        self.engine.commit(preview, plan).await?;
        self.view.key = preview.meta.key.clone();
        self.view.filter = 0;
        self.pending = None;
        self.replacement = None;
        Ok(())
    }

    async fn command(&mut self, cmd: Command) -> Result<Option<Exit>> {
        let mut settings = self.engine.queue.settings().clone();
        let mut save = false;
        let mut saved_prefs = None;
        let mut close = false;
        let mut recheck = false;
        match cmd {
            Command::Quit => return Ok(Some(Exit::Quit)),
            Command::OriginalContext(reply) => {
                let _ = reply.send(self.engine.original_context());
            }
            Command::ImportOriginal(checked, start, fast, reply) => {
                let key = checked.key().to_owned();
                let result = self.engine.import_original(*checked, start, fast).await;
                if result.as_ref().err().is_none_or(CheckedOriginal::saved) {
                    self.view.key = key;
                    self.view.filter = 0;
                }
                let _ = reply.send(result);
            }
            Command::SeedOriginal(checked, reply) => {
                let key = checked.key().to_owned();
                let result = self.engine.seed_original(*checked).await;
                if result.is_ok() {
                    // Even a failed re-open has a durable row with the exact
                    // cause. Do not hide it behind a downloads-only filter.
                    self.view.key = key;
                    self.view.filter = 0;
                }
                let _ = reply.send(result);
            }
            Command::VerifySuspect => {
                if self.engine.verify_suspect().await? != 0 {
                    self.view.filter = 0;
                }
            }
            Command::Monitor(_) | Command::MonitorRestart => {
                let across = matches!(cmd, Command::MonitorRestart);
                let enabled = !matches!(cmd, Command::Monitor(false));
                if !self.closing_logs.is_empty() {
                    // The writer's completion will re-enable the button.
                    return Ok(None);
                }
                if enabled && self.recorder.is_none() {
                    match Recorder::start(self.log_dir.clone(), self.engine.running_engine()).await
                    {
                        Ok((mut recorder, path)) => {
                            if let Err(e) = recorder.enable_checks(&self.log_dir, across) {
                                self.monitor_error(e.into());
                                return Ok(None);
                            }
                            self.before_restart = across;
                            recorder.record(&self.engine, "initial", Duration::ZERO, false, None);
                            self.library.report();
                            self.log_file = Some(path);
                            self.recorder = Some(recorder);
                            self.monitor_status(if across {
                                crate::i18n::text("Запись продолжится при следующем запуске. Сохраните оба файла JSONL.")
                            } else {
                                crate::i18n::text("Идёт запись. Можно закрыть это окно и свернуть клиент в трей.")
                            });
                        }
                        Err(e) => self.monitor_error(e),
                    }
                } else if !enabled && self.recorder.is_some() {
                    self.stop_recording(false);
                } else {
                    let _ = self
                        .ui
                        .upgrade_in_event_loop(|app| app.set_monitor_busy(false));
                }
            }
            Command::ShowLog => {
                ensure!(
                    ordinary_path(&self.log_dir, true),
                    crate::i18n::text("Папка журналов недоступна")
                );
                let path = self.log_file.as_deref().filter(|p| ordinary_path(p, false));
                crate::show_in_explorer(
                    &path.unwrap_or(&self.log_dir).to_string_lossy(),
                    path.is_some(),
                )?;
            }
            Command::Batch(request) => self.batch_command(request).await,
            Command::Remove(key, files) => {
                // Remember completed files even when Del races the next periodic tick.
                self.library.refresh(&self.engine);
                self.engine.remove(key, files).await?;
                close = true;
            }
            Command::Locks(path, request) => {
                let ui = self.ui.clone();
                tokio::task::spawn_blocking(move || {
                    let names = match crate::locks::users(&path) {
                        Ok(owners) if owners.is_empty() => {
                            vec![
                                crate::i18n::text("Windows не сообщила об открытых приложениях.")
                                    .to_string(),
                            ]
                        }
                        Ok(owners) => owners,
                        Err(e) => vec![crate::tr_format!(
                            "Проверка не удалась. {e:#}",
                            "Check failed. {e:#}"
                        )],
                    };
                    let _ = ui.upgrade_in_event_loop(move |app| {
                        if app.get_modal() == 9 && app.get_lock_request() == request {
                            app.set_lock_users(view::model(
                                names.into_iter().map(Into::into).collect(),
                            ));
                            app.set_scanning(false);
                        }
                    });
                });
            }
            Command::Sort(index) => self.view.sort(index),
            Command::Verify(key) => {
                self.engine.verify_and_resume(key.clone()).await?;
                // Keep Stop targeting the same task while it changes state.
                self.view.key = key;
                self.view.filter = 0;
            }
            Command::Repair(key, file) => {
                self.engine.repair(key, file).await?;
            }
            Command::Reconnect(key, folder) => {
                self.engine.reconnect(key.clone(), folder).await?;
                self.view.key = key;
                self.view.filter = 0;
            }
            Command::Column(index) => {
                if index == -1 {
                    settings.columns = stratum_core::DEFAULT_COLUMNS;
                } else if let Some(flag) = settings.columns.get_mut(index as usize) {
                    *flag = !*flag;
                }
                save = true;
            }
            Command::Queue(input) => {
                self.engine.apply(input).await?;
            }
            Command::Select(key) => self.view.key = key,
            Command::Tab(n) => self.view.tab = n,
            Command::Filter(n) => self.view.filter = n,
            Command::Limit(n) => {
                settings.max_downloads = std::num::NonZeroU32::new(n as u32);
                save = true;
            }
            Command::Card => {
                settings.show_card = !settings.show_card;
                save = true;
            }
            Command::Save(p) => {
                ensure!(
                    self.downloads.is_empty(),
                    crate::i18n::text("Уже идёт установка обновления")
                );
                let mut draft = view::settings(p)?;
                draft.update_channel = settings.update_channel;
                draft.check_updates = settings.check_updates;
                draft.columns = settings.columns;
                draft.create_subfolder = settings.create_subfolder;
                self.engine.apply(Input::Configure(draft)).await?;
                let saved = self.engine.queue.settings();
                if saved.engine != self.engine.running_engine()
                    || saved.language != settings.language
                {
                    return Ok(Some(Exit::Restart));
                }
                saved_prefs = Some(view::prefs(saved));
                close = true;
            }
            Command::Inspect(source, request) => {
                self.replacement = None;
                self.pending = None;
                self.cancel_preview();
                let check = self.engine.public_lookup(&source);
                match (source, check) {
                    (Source::Magnet(uri), Ok(Some(lookup))) => {
                        self.continue_lookup(request, uri, lookup);
                    }
                    (source, Ok(None)) => {
                        let magnet = matches!(source, Source::Magnet(_));
                        let progress = self.progress(request, magnet.then_some(false));
                        let preview = self.engine.preview_with_progress(source, progress);
                        self.previews.spawn(async move { (request, preview.await) });
                    }
                    (source, Err(e)) => {
                        if matches!(source, Source::Magnet(_))
                            && let Some(recorder) = &mut self.recorder
                        {
                            recorder.record(
                                &self.engine,
                                "magnet_rejected",
                                Duration::ZERO,
                                true,
                                None,
                            );
                        }
                        self.preview(request, Err(e));
                    }
                    (Source::File(_), Ok(Some(_))) => {
                        self.preview(
                            request,
                            Err(anyhow::anyhow!(crate::i18n::text(
                                "Ожидалась magnet-ссылка"
                            ))),
                        );
                    }
                }
            }
            Command::ContinueLookup(request, uri) => {
                let consent = take_lookup(&mut self.lookup, request, &uri);
                match consent {
                    Ok(Some(lookup)) => {
                        let progress = self.progress(request, Some(true));
                        let preview = self.engine.preview_public_with_progress(lookup, progress);
                        self.previews.spawn(async move { (request, preview.await) });
                    }
                    Ok(None) => (),
                    Err(e) => self.preview(request, Err(e)),
                }
            }
            Command::Cancel => {
                self.batch = None;
                self.cancel_preview();
                self.replacement = None;
                self.pending = None;
            }
            Command::Decline => self.replacement = None,
            Command::SaveRules(key, rules) => {
                self.engine.set_rules(&key, rules)?;
                close = true;
            }
            Command::Rules(key) => {
                let rules = self.engine.rules(&key)?;
                let meta = self
                    .engine
                    .meta
                    .get(&key)
                    .context(crate::i18n::text("Нет метаданных торрента"))?
                    .clone();
                let _ = self.ui.upgrade_in_event_loop(move |app| {
                    if app.get_modal() != 0 || app.get_updating() || app.get_pending_action() {
                        return;
                    }
                    app.set_rules(crate::TransferRules {
                        key: key.into(),
                        name: meta.name.as_str().into(),
                        restricted: meta.private,
                        seed: rules.seed_minutes as i32,
                        idle: rules.idle_minutes as i32,
                        ratio: rules.ratio_percent as i32,
                        video: rules.video,
                        rare: rules.rare,
                        remember: rules.remember,
                        super_seed: rules.super_seed,
                    });
                    app.set_rule_files(view::model(
                        meta.files
                            .iter()
                            .map(|f| crate::RuleFile {
                                id: f.id as i32,
                                name: f.name.as_str().into(),
                                high: rules.high.binary_search(&f.id).is_ok(),
                            })
                            .collect(),
                    ));
                    app.set_rule_tab(0);
                    app.set_modal(15);
                });
            }
            Command::SetFiles(key, ids, download) => {
                self.engine.set_files(&key, ids, download).await?;
                if download && self.view.key == key {
                    self.view.filter = 0;
                }
                let _ = self
                    .ui
                    .upgrade_in_event_loop(|app| app.set_pending_action(false));
            }
            Command::Confirm(folder, files, subfolder) => {
                let preview = self
                    .pending
                    .as_ref()
                    .context(crate::i18n::text("Снова откройте торрент"))?;
                let plan = self.engine.plan(preview, &folder, files, subfolder)?;
                let conflicts = plan.conflicts(&preview.meta);
                if conflicts.is_empty() {
                    self.finish_add(plan).await?;
                    close = true;
                } else {
                    let root = plan.folder().to_owned();
                    self.replacement = Some(plan);
                    let _ = self.ui.upgrade_in_event_loop(move |app| {
                        if app.get_modal() == 3 {
                            app.set_pending_action(false);
                            app.set_conflict_root(root.into());
                            app.set_conflicts(view::model(
                                conflicts.into_iter().map(Into::into).collect(),
                            ));
                            app.set_modal(8);
                        }
                    });
                }
            }
            Command::Overwrite => {
                let plan = self
                    .replacement
                    .take()
                    .context(crate::i18n::text("Повторите выбор папки"))?;
                if let Err(e) = self.finish_add(plan).await {
                    let _ = self.ui.upgrade_in_event_loop(|app| app.set_modal(3));
                    return Err(e);
                }
                close = true;
            }
            Command::Auto => {
                settings.check_updates = !settings.check_updates;
                recheck = settings.check_updates && self.downloads.is_empty();
                save = true;
            }
            Command::Channel(channel) => {
                ensure!(
                    self.downloads.is_empty(),
                    crate::i18n::text("Уже идёт установка")
                );
                settings.update_channel = channel;
                save = true;
                recheck = true;
            }
            Command::Check => {
                if self.downloads.is_empty() {
                    self.check();
                }
            }
            Command::Install(version) => {
                let update = self
                    .update
                    .clone()
                    .context(crate::i18n::text("Сначала проверьте обновления"))?;
                ensure!(
                    self.downloads.is_empty(),
                    crate::i18n::text("Загрузка уже запущена")
                );
                ensure!(
                    update.version.to_string() == version,
                    crate::i18n::text("Выпуск изменился")
                );
                ensure!(
                    !update.preview || settings.update_channel == UpdateChannel::PreRelease,
                    crate::i18n::text("Канал изменён")
                );
                let ui = self.ui.clone();
                let _ = ui.upgrade_in_event_loop(|app| {
                    app.set_update_text(
                        crate::i18n::text("Скачиваем и проверяем файл обновления…").into(),
                    );
                });
                self.downloads.spawn(async move {
                    update
                        .download(|percent| {
                            let _ = ui.upgrade_in_event_loop(move |app| {
                                app.set_update_progress(percent as f32 / 100.)
                            });
                        })
                        .await
                });
            }
        }
        if save {
            self.engine.apply(Input::Configure(settings)).await?;
        }
        if recheck {
            self.check();
        }
        if close {
            self.lookup = None;
            let _ = self.ui.upgrade_in_event_loop(move |app| {
                // End the live preview and publish the saved colors in a single frame.
                if let Some(prefs) = saved_prefs {
                    app.set_prefs(prefs);
                }
                app.set_pending_action(false);
                app.set_magnet("".into());
                app.set_choices(Default::default());
                app.set_modal(0);
                app.set_error_message("".into());
            });
        }
        Ok(None)
    }

    async fn run(&mut self, mut rx: UnboundedReceiver<Command>) -> Result<Exit> {
        if let Some(recorder) = &mut self.recorder {
            recorder.record(&self.engine, "initial", Duration::ZERO, false, None);
            self.monitor_status(crate::i18n::text(
                "Идёт запись второго запуска. После сверки запись остановится.",
            ));
        } else {
            self.monitor_status(crate::i18n::text("Запись выключена."));
        }
        self.engine.tick().await?;
        self.library.refresh(&self.engine);
        // Scope the opt-in to work already admitted at startup. A new task
        // or a later manual check must not extend the recording.
        let startup_runs: std::collections::HashSet<_> = self
            .engine
            .queue
            .entries()
            .iter()
            .filter(|_| self.after_restart)
            .filter_map(|entry| entry.run_id())
            .collect();
        if self.engine.queue.settings().check_updates {
            self.check();
        }
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let queue_ready = self.engine.finish_signal();
        loop {
            let mut install_requested = false;
            let mut sample = false;
            let mut event = None;
            let mut started = None;
            let mut tick_us = None;
            let result = tokio::select! {
                cmd=rx.recv()=>{
                    let cmd = cmd.unwrap_or(Command::Quit);
                    install_requested = matches!(cmd, Command::Install(_));
                    event = cmd.event();
                    started = Some(Instant::now());
                    self.command(cmd).await
                },
                periodic=async {
                    tokio::select! {
                        _ = timer.tick() => true,
                        _ = queue_ready.notified() => false,
                    }
                }=>{
                    if periodic
                        && self.engine.queue.settings().check_updates
                        && self.last_check.elapsed() >= Duration::from_secs(6 * 3600)
                        && self.checks.is_empty()
                        && self.downloads.is_empty()
                    {
                        self.check();
                    }
                    // Only the one-second clock advances the speed graph.
                    sample = periodic;
                    event = Some("tick");
                    started = Some(Instant::now());
                    if self.recorder.is_some() {
                        let (result, timings) = self.engine.timed_tick().await;
                        tick_us = Some(timings);
                        result.map(|()| None)
                    } else {
                        self.engine.tick().await.map(|()| None)
                    }
                },
                Some(p)=self.previews.join_next(), if !self.previews.is_empty()=>{let (request, result) = p?;self.preview(request, result);continue},
                Some(c)=self.checks.join_next(), if !self.checks.is_empty()=>{self.checked(c?);continue},
                Some(log)=self.closing_logs.join_next(), if !self.closing_logs.is_empty()=>{
                    match log.map_err(anyhow::Error::from).and_then(|r| r) {
                        Ok(End::Saved) => self.monitor_status(crate::i18n::text("Журнал сохранён. Проводник выделит файл последнего сеанса.")),
                        Ok(End::Limit) => self.monitor_status(crate::i18n::text("Достигнут предел 64 МиБ. Журнал сохранён, запись остановлена.")),
                        Err(e) => self.monitor_error(e),
                    }
                    continue
                },
                Some(d)=self.downloads.join_next(), if !self.downloads.is_empty()=>match d? {
                    Ok(file)=>{
                        let _=self.ui.upgrade_in_event_loop(|app|{
                            app.set_update_text(crate::i18n::text("Сохраняем очередь и перезапускаем клиент…").into());
                        });
                        return Ok(Exit::Install(file))
                    }
                    Err(e)=>{
                        let _=self.ui.upgrade_in_event_loop(|app|{
                            app.set_updating(false);app.set_update_text(crate::i18n::text("Обновление не установлено. Можно повторить попытку.").into());
                        });
                        Err(e)
                    }
                }
            };
            if let Some(recorder) = &mut self.recorder {
                if let Some(name) = event.or(result.is_err().then_some("error")) {
                    recorder.record(
                        &self.engine,
                        name,
                        started.map_or(Duration::ZERO, |t| t.elapsed()),
                        result.is_err(),
                        tick_us,
                    );
                }
                let restored = self.after_restart
                    && sample
                    && recorder.elapsed() >= Duration::from_secs(5)
                    && !self.engine.queue.entries().iter().any(|entry| {
                        entry.run_id().is_some_and(|id| {
                            startup_runs.contains(&id)
                                && (self.engine.entry_needs_recheck(entry)
                                    || self.engine.snapshot(id).is_none_or(|s| {
                                        matches!(
                                            s.phase,
                                            shardis::engine::Phase::Checking
                                                | shardis::engine::Phase::Ready
                                        )
                                    }))
                        })
                    });
                if recorder.finished() || restored {
                    self.stop_recording(false);
                }
            }
            match result {
                Ok(Some(reason)) => return Ok(reason),
                Ok(None) => (),
                Err(e) => {
                    // An earlier command may finish after the UI has already
                    // locked the install button. Only its own failure releases it.
                    let install_failed = install_requested && self.downloads.is_empty();
                    let _ = self.ui.upgrade_in_event_loop(move |app| {
                        app.set_pending_action(false);
                        if install_failed {
                            app.set_updating(false);
                        }
                    });
                    error(&self.ui, e);
                }
            }
            if event.is_some() {
                self.library.refresh(&self.engine);
            }
            self.view.render(&self.engine, &self.ui, sample);
        }
    }
}

pub async fn start(
    profile: PathBuf,
    ui: Weak<App>,
    rx: UnboundedReceiver<Command>,
    queue: Queue,
    library: Option<crate::library::Port>,
) -> Result<Exit> {
    #[cfg(windows)]
    let _documents = crate::launch::pipe::serve(&profile, ui.clone())?;
    // Consume the opt-in before opening the engine. Opening it can already
    // restore failed jobs and take the one-use verified piece maps.
    let log_dir = profile.join("diagnostics");
    let (recorder, log_file) = match Recorder::resume(&log_dir, queue.settings().engine).await {
        Ok(Some((recorder, path))) => (Some(recorder), Some(path)),
        Ok(None) => (None, None),
        Err(e) => {
            error(&ui, e);
            (None, None)
        }
    };
    let mut engine = Engine::open(queue, &profile).await?;
    if engine.queue.settings().default_directory.is_none() {
        let folder = dirs::download_dir()
            .or_else(|| dirs::home_dir().map(|dir| dir.join("Downloads")))
            .context(crate::i18n::text("Не удалось определить папку загрузок"))?;
        std::fs::create_dir_all(&folder)?;
        let mut s = engine.queue.settings().clone();
        s.default_directory = Some(folder.to_string_lossy().into_owned());
        engine.apply(Input::Configure(s)).await?;
    }
    let mut worker = Worker {
        library: crate::library::Feed::start(library, profile),
        engine,
        ui,
        view: View::default(),
        pending: None,
        lookup: None,
        replacement: None,
        batch: None,
        previews: JoinSet::new(),
        checks: JoinSet::new(),
        last_check: Instant::now(),
        update: None,
        downloads: JoinSet::new(),
        log_dir,
        log_file,
        before_restart: false,
        after_restart: recorder.is_some(),
        recorder,
        closing_logs: JoinSet::new(),
    };
    let result = worker.run(rx).await;
    worker.library.stop();
    worker.previews.shutdown().await;
    let reason = match &result {
        #[cfg(windows)]
        Ok(Exit::Quit) if crate::launch::setup_requested() => "setup",
        Ok(Exit::Quit) => "quit",
        Ok(Exit::Install(_)) => "install",
        Ok(Exit::Restart) => "restart",
        Err(_) => "error",
    };
    shardis::recheck::event("", "shutdown", reason, None, 0, None);
    let saved = if result.is_ok() {
        worker.engine.shutdown().await
    } else {
        worker.engine.shutdown_after_error().await
    };
    worker.stop_recording(true);
    worker.library.finish().await;
    // Saving a diagnostic file must never delay stopping transfers or saving the queue.
    while let Some(log) = worker.closing_logs.join_next().await {
        if let Err(e) = log.map_err(anyhow::Error::from).and_then(|r| r) {
            error(&worker.ui, e);
        }
    }
    if matches!(result, Ok(Exit::Install(_))) {
        saved.context(crate::i18n::text(
            "Установка обновления отменена из-за ошибки завершения работы",
        ))?;
    } else {
        saved?;
    }
    result
}
