use std::collections::HashSet;

use anyhow::{Result, anyhow, bail};
use shardis::{
    engine::{Engine, PurgePlan},
    metainfo::fallback_name,
};
use stratum_core::{Entry, Input, Status};

use super::{Command, Sender, Worker};
use crate::{App, view};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Resume,
    Stop,
    Verify,
    Remove,
    Purge,
}

pub(crate) enum Request {
    Submit {
        token: i32,
        action: Action,
        filter: i32,
        keys: Vec<String>,
    },
    Confirm {
        token: i32,
        purge: bool,
    },
}

impl Request {
    pub(super) fn event(&self) -> Option<&'static str> {
        match self {
            Self::Submit { action, .. } => match action {
                Action::Resume => Some("batch_resume"),
                Action::Stop => Some("batch_stop"),
                Action::Verify => Some("batch_verify"),
                Action::Remove | Action::Purge => None,
            },
            Self::Confirm { purge: true, .. } => Some("batch_purge"),
            Self::Confirm { purge: false, .. } => Some("batch_remove"),
        }
    }
}

fn send(app: &App, tx: &Sender, request: Request) -> Result<()> {
    tx.send(Command::Batch(request))
        .map_err(|_| anyhow!(crate::i18n::text("Служба очереди недоступна")))?;
    app.set_pending_action(true);
    app.set_error_message("".into());
    app.set_menu(0);
    Ok(())
}

pub fn submit(app: &App, tx: &Sender, keys: Vec<String>, action: &str) -> Result<()> {
    if app.get_pending_action() || app.get_modal() != 0 || keys.is_empty() {
        return Ok(());
    }
    let action = match action {
        "resume" => Action::Resume,
        "stop" => Action::Stop,
        "verify" => Action::Verify,
        "remove" => Action::Remove,
        "purge" => Action::Purge,
        _ => bail!(crate::tr_format!("Неизвестная команда", "Unknown command")),
    };
    let token = app.get_batch_token().wrapping_add(1);
    send(
        app,
        tx,
        Request::Submit {
            token,
            action,
            filter: app.get_filter(),
            keys,
        },
    )?;
    app.set_batch_token(token);
    app.set_batch_remove(false);
    Ok(())
}

pub fn confirm(app: &App, tx: &Sender) -> Result<()> {
    if app.get_pending_action() || app.get_modal() != 6 || !app.get_batch_remove() {
        return Ok(());
    }
    send(
        app,
        tx,
        Request::Confirm {
            token: app.get_batch_token(),
            purge: app.get_with_files(),
        },
    )
}

fn visible(status: Status<'_>, filter: i32) -> bool {
    filter == 0
        || filter
            == match status {
                Status::Downloading => 1,
                Status::Queued | Status::RetryAt(_) => 2,
                Status::Seeding => 3,
                Status::Stopping | Status::Stopped => 4,
                Status::Failed(_) => 5,
            }
}

impl Action {
    fn available(self, engine: &Engine, entry: &Entry) -> bool {
        let t = entry.torrent();
        let status = entry.status();
        let checking = engine.checking(&t.key);
        match self {
            Self::Resume => {
                !checking
                    && matches!(
                        status,
                        Status::Stopped | Status::RetryAt(_) | Status::Failed(_)
                    )
                    && !engine
                        .audit(&t.key)
                        .is_some_and(|audit| audit.problem().is_some())
            }
            Self::Stop => {
                checking
                    || matches!(
                        status,
                        Status::Downloading | Status::Queued | Status::RetryAt(_) | Status::Seeding
                    )
            }
            Self::Verify => !checking && t.original.is_none() && status != Status::Stopping,
            Self::Remove => true,
            // Never turn a prohibited deletion into an unrequested list removal.
            Self::Purge => t.original.is_none(),
        }
    }

    async fn apply(self, engine: &mut Engine, key: String) -> Result<()> {
        match self {
            Self::Resume => {
                engine.apply(Input::Resume(key.clone())).await?;
                // A failed worker start may be recorded in the queue by an
                // otherwise successful Resume. Legacy checks keep their old
                // failure visible until the verification result arrives.
                if !engine.checking(&key)
                    && let Some(entry) = engine
                        .queue
                        .entries()
                        .iter()
                        .find(|e| e.torrent().key == key)
                    && let Status::Failed(message) = entry.status()
                {
                    bail!(crate::i18n::saved_message(message));
                }
                Ok(())
            }
            Self::Stop => engine.apply(Input::Stop(key)).await,
            Self::Verify => engine.verify_in_batch(key).await,
            Self::Remove => engine.remove(key, false).await,
            Self::Purge => unreachable!("a purge requires a single-use file approval"),
        }
    }
}

#[derive(Default)]
struct Report {
    accepted: usize,
    skipped: usize,
    failed: usize,
    errors: Vec<String>,
}

impl Report {
    fn failure(&mut self, count: usize, reason: String) {
        self.failed += count;
        if self.errors.len() < 100 {
            self.errors.push(reason);
        }
    }

    fn result(&mut self, name: &str, result: Result<()>) {
        match result {
            Ok(()) => self.accepted += 1,
            Err(error) => self.failure(1, format!("{name} · {error:#}")),
        }
    }

    fn publish(self, engine: &mut Engine) -> String {
        let summary = crate::tr_format!(
            "Принято {} · пропущено {} · ошибок {}",
            "Accepted {} · skipped {} · errors {}",
            self.accepted,
            self.skipped,
            self.failed
        );
        let mut message = if self.failed + self.skipped > 0 {
            summary.clone()
        } else {
            String::new()
        };
        if let Some(first) = self.errors.first() {
            message.push('\n');
            message.extend(first.chars().take(110));
        }
        for error in self.errors.into_iter().rev() {
            engine.record(error);
        }
        engine.record(summary);
        message
    }
}

struct Target {
    entry: Entry,
    name: String,
    purge: Option<PurgePlan>,
}

pub(super) struct Group {
    token: i32,
    action: Action,
    filter: i32,
    targets: Vec<Target>,
    report: Report,
}

impl Group {
    fn select(
        engine: &mut Engine,
        token: i32,
        action: Action,
        filter: i32,
        keys: Vec<String>,
    ) -> Self {
        let keys: HashSet<_> = keys.into_iter().collect();
        let mut targets: Vec<_> = engine
            .queue
            .entries()
            .iter()
            .filter(|entry| {
                keys.contains(&entry.torrent().key)
                    && visible(entry.status(), filter)
                    && action.available(engine, entry)
            })
            .map(|entry| {
                let t = entry.torrent();
                let name = engine
                    .meta
                    .get(&t.key)
                    .map_or_else(|| fallback_name(t).to_owned(), |m| m.name.clone());
                Target {
                    entry: entry.clone(),
                    name,
                    purge: None,
                }
            })
            .collect();

        // Stop waiting jobs first. Otherwise each stopped download could
        // immediately start a selected neighbour that is about to be stopped.
        if matches!(action, Action::Stop | Action::Remove | Action::Purge) {
            targets.sort_by_key(|target| target.entry.run_id().is_some());
        }
        let mut report = Report {
            skipped: keys.len() - targets.len(),
            ..Default::default()
        };
        if action == Action::Purge && !targets.is_empty() {
            match engine.purge_scope() {
                Ok(scope) => targets.retain_mut(|target| match scope.plan(&target.entry) {
                    Ok(plan) => {
                        target.purge = Some(plan);
                        true
                    }
                    Err(error) => {
                        report.result(&target.name, Err(error));
                        false
                    }
                }),
                Err(error) => {
                    report.failure(targets.len(), format!("{error:#}"));
                    targets.clear();
                }
            }
        }
        Self {
            token,
            action,
            filter,
            targets,
            report,
        }
    }

    fn prompt(&self, engine: &Engine) -> (String, String) {
        let count = self.targets.len();
        let summary = crate::tr_format!(
            "К удалению {count} · пропущено {} · ошибок {}",
            "To remove {count} · skipped {} · errors {}",
            self.report.skipped,
            self.report.failed
        );
        let detail = if self.action == Action::Purge {
            let bytes = self
                .targets
                .iter()
                .filter_map(|t| t.purge.as_ref())
                .fold(0u64, |sum, plan| sum.saturating_add(plan.bytes()));
            crate::tr_format!(
                "Удаление с диска · до {}",
                "Delete from disk · up to {}",
                view::bytes(bytes)
            )
        } else {
            let mut unknown = 0;
            let bytes = self.targets.iter().fold(0u64, |sum, target| {
                let t = target.entry.torrent();
                if let Some(meta) = engine.meta.get(&t.key) {
                    sum.saturating_add(meta.selected_size(&t.files))
                } else {
                    unknown += 1;
                    sum
                }
            });
            if unknown == 0 {
                crate::tr_format!(
                    "Размер выбранных файлов · {}",
                    "Selected file size · {}",
                    view::bytes(bytes)
                )
            } else {
                crate::tr_format!(
                    "Известный размер · {} · без сведений о размере {unknown}",
                    "Known size · {} · unknown size for {unknown}",
                    view::bytes(bytes)
                )
            }
        };
        (summary, detail)
    }

    async fn execute(mut self, engine: &mut Engine, filter: i32) -> Report {
        // Re-evaluate visibility and stable identity once at confirmation.
        // Changes caused by this command cannot enlarge or shrink its scope.
        let previous = self.targets.len();
        self.targets.retain(|target| {
            self.filter == filter
                && engine.queue.entries().iter().any(|entry| {
                    std::ptr::eq(entry.torrent(), target.entry.torrent())
                        && visible(entry.status(), filter)
                        && self.action.available(engine, entry)
                })
        });
        self.report.skipped += previous - self.targets.len();
        if self.action == Action::Purge && !self.targets.is_empty() {
            match engine.purge_scope() {
                Ok(mut scope) => {
                    for target in self.targets {
                        let plan = target.purge.expect("preflight excludes unapproved jobs");
                        self.report.result(&target.name, scope.remove(plan).await);
                    }
                }
                Err(error) => self
                    .report
                    .failure(self.targets.len(), format!("{error:#}")),
            }
        } else {
            for target in self.targets {
                let key = target.entry.torrent().key.clone();
                self.report
                    .result(&target.name, self.action.apply(engine, key).await);
            }
        }
        self.report
    }
}

// Consume an approval before touching the first job. A double click, stale
// confirmation or partial failure can never replay a preceding operation.
fn take_approval(pending: &mut Option<Group>, token: i32, purge: bool) -> Option<Group> {
    pending.take_if(|group| {
        group.token == token && group.action == if purge { Action::Purge } else { Action::Remove }
    })
}

impl Worker {
    pub(super) async fn batch_command(&mut self, request: Request) {
        let group = match request {
            Request::Submit {
                token,
                action,
                filter,
                keys,
            } => {
                self.batch = None;
                let group = Group::select(&mut self.engine, token, action, filter, keys);
                if matches!(action, Action::Remove | Action::Purge)
                    && self.view.filter == filter
                    && !group.targets.is_empty()
                {
                    let (summary, detail) = group.prompt(&self.engine);
                    self.batch = Some(group);
                    let _ = self.ui.upgrade_in_event_loop(move |app| {
                        if app.get_batch_token() != token {
                            return;
                        }
                        app.set_pending_action(false);
                        if app.get_modal() == 0 {
                            app.set_batch_remove(true);
                            app.set_batch_summary(summary.into());
                            app.set_batch_detail(detail.into());
                            app.set_with_files(action == Action::Purge);
                            app.set_modal(6);
                        }
                    });
                    return;
                }
                group
            }
            Request::Confirm { token, purge } => {
                let Some(group) = take_approval(&mut self.batch, token, purge) else {
                    self.finish_batch(
                        token,
                        crate::i18n::text("Файлы изменились, удаление остановлено").to_owned(),
                    );
                    return;
                };
                group
            }
        };
        let token = group.token;
        let report = group.execute(&mut self.engine, self.view.filter).await;
        let message = report.publish(&mut self.engine);
        self.finish_batch(token, message);
    }

    fn finish_batch(&self, token: i32, message: String) {
        let _ = self.ui.upgrade_in_event_loop(move |app| {
            if app.get_batch_token() != token {
                return;
            }
            if app.get_modal() == 6 && app.get_batch_remove() {
                app.set_modal(0);
            }
            app.set_batch_remove(false);
            app.set_pending_action(false);
            app.set_error_message(message.into());
        });
    }
}
