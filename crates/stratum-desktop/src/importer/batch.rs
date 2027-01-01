//! Freeze the reviewed list for one background operation. Profile guards
//! and data readers are never kept while the user is deciding what to add.
use super::*;
use crate::monitor::{ImportCounts, ImportLog};
use shardis::files::OriginalPlan;

pub(super) const REVERIFY: &str = "Диск не подтверждает неизменность файлов. Повторите проверку.";
const RECHECK: &str = "При добавлении ещё раз прочитаем файлы без журнала изменений.";

#[derive(Default)]
pub(super) struct Batch {
    pub(super) rows: Vec<Row>,
    pub(super) source: &'static str,
    stamp: Option<profiles::ProfileStamp>,
    log: ImportLog,
}

impl Batch {
    // Selecting rows is entirely local. An old proof still has to pass
    // fresh disk, profile and queue checks in the worker.
    pub(super) fn select(&mut self, cmd: &str, index: i32) -> bool {
        let mut changed = false;
        for (i, row) in self.rows.iter_mut().enumerate() {
            if row.preview.is_none() || (cmd == "toggle" && i as i32 != index) {
                continue;
            }
            let selected = cmd == "all" || (cmd == "toggle" && !row.selected);
            changed |= row.selected != selected;
            row.selected = selected;
        }
        if changed {
            for row in &mut self.rows {
                if row
                    .checked
                    .as_ref()
                    .is_some_and(|checked| !checked.reusable())
                {
                    row.checked = None;
                    row.reverify = true;
                    row.message = crate::i18n::text(REVERIFY).into();
                }
            }
        }
        changed
    }

    fn counts(&self) -> ImportCounts {
        let selected = self.rows.iter().filter(|row| row.selected).count();
        ImportCounts {
            found: self.rows.len(),
            available: self.rows.iter().filter(|r| r.preview.is_some()).count(),
            selected,
            skipped: self.rows.len() - selected,
            ..Default::default()
        }
    }

    pub(super) fn scan(
        &mut self,
        client: Client,
        profile: &Path,
        torrents: Option<&Path>,
        p: &Progress,
    ) -> Result<String> {
        *self = Self::default();
        self.log = ImportLog::new(match client {
            Client::Utorrent => "utorrent",
            Client::Bittorrent => "bittorrent",
            Client::Qbittorrent => "qbittorrent",
        });
        self.log.begin("scan", "unknown");
        let result = profiles::scan_profile(client, profile, torrents, &p.cancel);
        let mut summary = ImportCounts::default();
        match result {
            Ok(scan) => {
                self.source = scan.source;
                self.log.begin("source", self.source);
                self.stamp = Some(scan.stamp);
                // No queue access and no payload reads during discovery.
                let mut seen = HashSet::new();
                for (i, item) in scan.rows.into_iter().enumerate() {
                    if !p.wait() {
                        break;
                    }
                    let (row, stage, code) = Row::new(item, &mut seen);
                    self.log.row(i + 1, stage, code, 0);
                    self.rows.push(row);
                }
                summary.found = self.rows.len();
                summary.available = self.rows.iter().filter(|r| r.preview.is_some()).count();
                summary.skipped = summary.found - summary.available;
                summary.cancelled = p.cancel.load(Ordering::Acquire);
                self.log.finish("scan", summary);
                Ok(if self.rows.is_empty() {
                    crate::i18n::text("Раздач в этой папке нет.").into()
                } else if summary.skipped > 0 {
                    crate::tr_format!(
                        "Доступно {} · Пропущено {}. Причины указаны в списке.",
                        "Available {} · Skipped {}. See individual entries for details.",
                        summary.available,
                        summary.skipped
                    )
                } else {
                    crate::i18n::text(HINT).into()
                })
            }
            Err(error) => {
                self.source = profiles::source_on_error(client, &error);
                self.log.begin("source", self.source);
                summary.cancelled = p.cancel.load(Ordering::Acquire);
                summary.failed = usize::from(!summary.cancelled);
                let (stage, code) = profiles::diagnostic(&error);
                self.log.row(0, stage, code, 0);
                self.log.finish("scan", summary);
                Err(error)
            }
        }
    }

    pub(super) fn process(
        &mut self,
        op: Operation,
        profile: &Path,
        tx: &Sender,
        p: &Progress,
        start: bool,
        fast: bool,
    ) -> Result<String> {
        let phase = if op == Operation::Commit {
            "commit"
        } else {
            "verify"
        };
        self.log.begin(phase, self.source);
        let mut task = Task {
            profile,
            tx,
            p,
            log: self.log,
            counts: self.counts(),
            start,
            fast,
            reused: HashSet::new(),
        };
        p.total.store(task.counts.selected, Ordering::Release);
        let outcome = task.run(self, op);
        let cancelled = p.cancel.load(Ordering::Acquire);
        if cancelled || outcome.is_err() {
            for row in &mut self.rows {
                row.checked = None;
            }
        }
        let mut counts = task.counts;
        counts.cancelled = cancelled;
        counts.bytes_read = p.done.load(Ordering::Acquire);
        self.log.finish(phase, counts);
        let bytes = view::bytes(counts.bytes_read);
        if op == Operation::Commit {
            let status = crate::tr_format!(
                "Добавлено {} · На паузе {} · Не запущено {} · Пропущено {} · Ошибок {}",
                "Added {} · Paused {} · Start failed {} · Skipped {} · Failed {}",
                counts.added,
                counts.paused,
                counts.start_failed,
                counts.skipped,
                counts.failed
            );
            if cancelled {
                let left = counts
                    .selected
                    .saturating_sub(p.processed.load(Ordering::Acquire));
                return Ok(crate::tr_format!(
                    "{status}\nОстановлено · Осталось {left} · Прочитано {bytes}",
                    "{status}\nStopped · Remaining {left} · Read {bytes}"
                ));
            }
            if let Err(error) = outcome {
                return Err(anyhow::anyhow!("{status}\n{error}"));
            }
            let detail = if counts.post_save_failed > 0 {
                crate::tr_format!(
                    "Ошибок после сохранения {} · Прочитано {bytes}",
                    "Errors after saving {} · Read {bytes}",
                    counts.post_save_failed
                )
            } else {
                crate::tr_format!("Прочитано {bytes}", "Read {bytes}")
            };
            Ok(format!("{status}\n{detail}"))
        } else {
            outcome?;
            let detail = if self.rows.iter().any(|r| {
                r.selected
                    && r.checked
                        .as_ref()
                        .is_some_and(|checked| !checked.reusable())
            }) {
                crate::i18n::text(RECHECK).to_owned()
            } else {
                crate::tr_format!(
                    "Использовано прежних проверок {}",
                    "Previous checks reused {}",
                    counts.reused
                )
            };
            Ok(crate::tr_format!(
                "Готово {} · Пропущено {} · Ошибок {} · Прочитано {bytes}\n{detail}",
                "Ready {} · Skipped {} · Failed {} · Read {bytes}\n{detail}",
                counts.verified,
                counts.skipped,
                counts.failed
            ))
        }
    }
}

struct Task<'a> {
    profile: &'a Path,
    tx: &'a Sender,
    p: &'a Progress,
    log: ImportLog,
    counts: ImportCounts,
    start: bool,
    fast: bool,
    reused: HashSet<usize>,
}

impl Task<'_> {
    fn run(&mut self, batch: &mut Batch, op: Operation) -> Result<()> {
        if op == Operation::Commit {
            ensure!(
                batch
                    .rows
                    .iter()
                    .all(|r| !r.selected || r.checked.is_some()),
                crate::i18n::text("Проверьте выбранные файлы")
            );
        }
        let stamp = batch
            .stamp
            .clone()
            .context(crate::i18n::text("Выберите профиль"))?;
        let session = stamp
            .begin(&self.p.cancel)
            .inspect_err(|error| self.stale(batch, 0, error))?;
        let mut context = context(self.tx).inspect_err(|_| {
            self.log.row(0, "queue", "unavailable", 0);
            self.counts.failed = self.counts.selected;
        })?;
        for i in 0..batch.rows.len() {
            if !self.p.wait() {
                break;
            }
            let number = i + 1;
            let row = &batch.rows[i];
            if !row.selected {
                let code = if row.preview.is_none() {
                    "unavailable"
                } else {
                    "not_selected"
                };
                self.log.row(number, "selection", code, 0);
                continue;
            }
            self.p.index.store(number, Ordering::Release);
            let guard = session
                .check(i)
                .inspect_err(|error| self.stale(batch, number, error))?;
            let row = &mut batch.rows[i];
            row.message.clear();
            row.reverify = false;
            let preview = row
                .preview
                .as_ref()
                .context(crate::i18n::text("Нет метаданных"))?;
            let previous = self.p.done.load(Ordering::Acquire);
            let result = context
                .preview_import(preview, &row.path)
                .and_then(|_| profiles::check_source(self.profile, &row.path, preview.meta.multi))
                .and_then(|_| match op {
                    Operation::Verify => self
                        .verify(row, &mut context, number, previous)
                        .and_then(|_| guard.confirm()),
                    Operation::Commit => self.commit(row, &context, number, previous, &guard),
                    Operation::Scan => unreachable!(),
                });
            let read = self.p.done.load(Ordering::Acquire).saturating_sub(previous);
            if self.p.cancel.load(Ordering::Acquire) && (op == Operation::Verify || result.is_err())
            {
                self.log.row(number, "verify", "cancelled", read);
                break;
            }
            if let Err(error) = result {
                let (stage, code) = diagnostic(&error, op);
                if code == "profile_changed" {
                    self.stale(batch, number, &error);
                    return Err(error);
                }
                self.log.row(number, stage, code, read);
                row.message = error.to_string();
                self.reject(row, code);
            }
            self.p.processed.fetch_add(1, Ordering::Release);
        }
        if op == Operation::Verify && self.counts.verified > 0 && self.p.wait() {
            self.review_queue(batch)?;
        }
        Ok(())
    }

    fn reject(&mut self, row: &mut Row, code: &str) {
        row.checked = None;
        row.selected = false;
        if matches!(code, "already_added" | "path_conflict") {
            self.counts.skipped += 1;
            if code == "already_added" {
                row.preview = None;
            }
        } else {
            self.counts.failed += 1;
        }
    }

    // One fresh queue snapshot after the last file has been read catches
    // additions made during a long scan. Commit validates against the
    // live queue again, without relying on this snapshot for admission.
    fn review_queue(&mut self, batch: &mut Batch) -> Result<()> {
        let queue = context(self.tx).inspect_err(|_| {
            self.log.row(0, "queue", "unavailable", 0);
            self.counts.failed += self.counts.verified;
            self.counts.verified = 0;
            self.counts.reused = 0;
        })?;
        for (index, row) in batch
            .rows
            .iter_mut()
            .enumerate()
            .filter(|(_, row)| row.selected)
        {
            let Some(preview) = row.preview.as_ref() else {
                continue;
            };
            if let Err(error) = queue.preview_import(preview, &row.path) {
                let (stage, code) = diagnostic(&error, Operation::Verify);
                self.log.row(index + 1, stage, code, 0);
                self.counts.verified -= 1;
                self.counts.reused -= usize::from(self.reused.contains(&(index + 1)));
                row.message = error.to_string();
                self.reject(row, code);
            }
        }
        Ok(())
    }

    fn stale(&mut self, batch: &mut Batch, number: usize, error: &anyhow::Error) {
        if self.p.cancel.load(Ordering::Acquire) {
            return;
        }
        let (stage, code) = profiles::diagnostic(error);
        self.log.row(number, stage, code, 0);
        // Keep saved rows visible but never reuse the old path, tracker
        // list or paused state for another operation after a profile change.
        batch.stamp = None;
        for row in &mut batch.rows {
            if row.preview.take().is_some() {
                self.counts.failed += usize::from(row.selected);
                row.selected = false;
                row.reverify = false;
                row.message = error.to_string();
            }
        }
        self.counts.verified = self.counts.added;
        self.counts.reused = self.counts.reused.min(self.counts.added);
    }

    fn verify(
        &mut self,
        row: &mut Row,
        context: &mut OriginalContext,
        number: usize,
        previous: u64,
    ) -> Result<()> {
        let preview = row
            .preview
            .as_ref()
            .context(crate::i18n::text("Нет метаданных"))?;
        let old = row.checked.take().filter(|checked| {
            if !checked.reusable() {
                self.log.row(number, "verify", "no_journal", 0);
                false
            } else if context.confirm_import(checked, &self.p.cancel).is_err() {
                self.log.row(number, "verify", "stale", 0);
                false
            } else {
                true
            }
        });
        let checked = if let Some(checked) = old {
            self.reused.insert(number);
            self.counts.reused += 1;
            self.log.row(number, "verify", "reused", 0);
            checked
        } else {
            let checked = context.check(preview.clone(), &row.path, &self.p.cancel, |bytes| {
                self.p.advance(previous, bytes);
            })?;
            let read = self.p.done.load(Ordering::Acquire).saturating_sub(previous);
            self.log.row(number, "verify", "ok", read);
            Box::new(checked)
        };
        context.claim_import(&checked)?;
        row.checked = Some(checked);
        self.counts.verified += 1;
        Ok(())
    }

    fn commit(
        &mut self,
        row: &mut Row,
        context: &OriginalContext,
        number: usize,
        previous: u64,
        guard: &profiles::RowGuard<'_>,
    ) -> Result<()> {
        let checked = row
            .checked
            .take()
            .context(crate::i18n::text("Нет результата проверки"))?;
        let recheck = !checked.reusable();
        if recheck {
            self.log.row(number, "verify", "no_journal", 0);
        }
        self.p.recheck.store(recheck, Ordering::Release);
        let readers = context.lock_for_import(&checked, &self.p.cancel, |bytes| {
            self.p.advance(previous, bytes);
        });
        self.p.recheck.store(false, Ordering::Release);
        let _readers = readers?;
        let preview = row
            .preview
            .as_ref()
            .context(crate::i18n::text("Нет метаданных"))?;
        profiles::check_source(self.profile, &row.path, preview.meta.multi)?;
        ensure!(self.p.wait(), crate::i18n::text("Проверка отменена"));
        guard.confirm()?;
        let (reply, result) = mpsc::channel();
        let active = self.start && !row.paused;
        self.tx
            .send(Command::ImportOriginal(checked, active, self.fast, reply))
            .map_err(|_| anyhow::anyhow!(crate::i18n::text(OFFLINE)))?;
        let saved = result.recv().context(crate::i18n::text(OFFLINE))?;
        if let Err(error) = &saved
            && !CheckedOriginal::saved(error)
        {
            return saved;
        }
        let read = self.p.done.load(Ordering::Acquire).saturating_sub(previous);
        self.log.added(number, read, &preview.meta.key);
        self.counts.added += 1;
        self.counts.verified += 1;
        self.counts.reused += usize::from(!recheck);
        row.selected = false;
        row.preview = None;
        let failure = saved.as_ref().err().and_then(OriginalPlan::problem_code);
        let (stage, code, message) =
            saved_status(&mut self.counts, self.start, row.paused, failure);
        self.log.row(number, stage, code, 0);
        let label = crate::i18n::text(message);
        row.message = match saved {
            Ok(()) => label.into(),
            Err(error) => format!("{label} · {error}"),
        };
        Ok(())
    }
}

fn saved_status(
    counts: &mut ImportCounts,
    start: bool,
    paused: bool,
    failure: Option<&str>,
) -> (&'static str, &'static str, &'static str) {
    if !start || paused {
        counts.paused += 1;
    }
    match failure {
        Some("start_failed") => {
            counts.start_failed += 1;
            ("start", "start_failed", "Добавлено, запуск не удался")
        }
        Some(_) => {
            counts.post_save_failed += 1;
            (
                "save",
                "post_save_failed",
                "Добавлено, произошла ошибка после сохранения",
            )
        }
        None if start && !paused => {
            counts.started += 1;
            ("start", "started", "Добавлено в очередь")
        }
        None => {
            let code = if paused {
                "paused_at_source"
            } else {
                "paused_by_user"
            };
            ("start", code, "Добавлено на паузе")
        }
    }
}

fn diagnostic(error: &anyhow::Error, op: Operation) -> (&'static str, &'static str) {
    match OriginalPlan::problem_code(error) {
        Some(code @ ("already_added" | "unverified_paths")) => ("queue", code),
        Some(code @ ("hash_mismatch" | "read_error" | "verification_failed")) => ("verify", code),
        Some(code) => ("path", code),
        None => match profiles::diagnostic(error) {
            (_, "unknown") if op == Operation::Commit => ("save", "save_failed"),
            (_, "unknown") => ("verify", "verification_failed"),
            tag => tag,
        },
    }
}

#[test]
fn saved_but_paused_is_never_an_unsuccessful_launch() {
    let mut counts = ImportCounts::default();
    let status = saved_status(&mut counts, false, false, Some("post_save_failed"));
    assert_eq!((status.0, status.1), ("save", "post_save_failed"));
    assert_eq!(
        (counts.paused, counts.post_save_failed, counts.start_failed),
        (1, 1, 0)
    );
    let status = saved_status(&mut counts, true, true, None);
    assert_eq!(status.1, "paused_at_source");
    let status = saved_status(&mut counts, true, false, Some("start_failed"));
    assert_eq!(status.1, "start_failed");
    assert_eq!(
        (counts.paused, counts.started, counts.start_failed),
        (2, 0, 1)
    );
}
