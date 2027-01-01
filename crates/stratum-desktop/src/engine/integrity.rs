use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use stratum_core::{Entry, Input, Status, Torrent};
use tokio::task::JoinHandle;

use super::Engine;
use crate::{
    files::{self, Audit},
    metainfo::Meta,
};

struct Scan<T> {
    cancel: Arc<AtomicBool>,
    task: JoinHandle<T>,
}

impl<T: Send + 'static> Scan<T> {
    fn spawn(run: impl FnOnce(&AtomicBool) -> T + Send + 'static) -> Self {
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = cancel.clone();
        let task = tokio::task::spawn_blocking(move || run(&flag));
        Self { cancel, task }
    }
}

impl<T> Drop for Scan<T> {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
}

enum AfterCheck {
    Inspect { seed: bool },
    Resume,
}

struct Check {
    after: AfterCheck,
    scan: Scan<Result<Audit>>,
    // A manual check temporarily stops the previous worker. An interrupted
    // check must not turn a previously active job into a user pause.
    resume_on_exit: bool,
}

const MAX_BATCH_CHECKS: usize = 2;

enum Change {
    Disconnected,
    Missing(BTreeSet<u32>),
}

type Probe = Vec<(Arc<Meta>, Change)>;

#[derive(Default)]
pub(super) struct Integrity {
    reports: HashMap<String, Audit>,
    pub(super) protected: HashSet<String>,
    pending: BTreeSet<String>,
    // Keep an Arc to the exact torrent/selection the user chose. A key
    // alone could target a later import of the same torrent.
    batch: BTreeMap<String, Entry>,
    checks: HashMap<String, Check>,
    probe: Option<Scan<Probe>>,
    next_probe: Option<Instant>,
}

impl Integrity {
    pub(super) fn interrupted_checks(&self) -> impl Iterator<Item = Input> + '_ {
        self.checks
            .iter()
            .filter(|(_, job)| job.resume_on_exit && !job.scan.cancel.load(Ordering::Relaxed))
            .map(|(key, _)| Input::Resume(key.clone()))
    }

    // Keep ownership across await, even if a Stop or shutdown future is
    // dropped. Removing a live spawn_blocking handle detaches the reader.
    async fn stop_check(&mut self, key: &str) {
        self.pending.remove(key);
        self.batch.remove(key);
        if let Some(check) = self.checks.get_mut(key) {
            check.scan.cancel.store(true, Ordering::Relaxed);
            let _ = (&mut check.scan.task).await;
            self.checks.remove(key);
        }
    }

    pub(super) async fn shutdown(&mut self) {
        self.pending.clear();
        self.batch.clear();
        for check in self.checks.values() {
            check.scan.cancel.store(true, Ordering::Relaxed);
        }
        if let Some(probe) = &self.probe {
            probe.cancel.store(true, Ordering::Relaxed);
        }
        for key in self.checks.keys().cloned().collect::<Vec<_>>() {
            self.stop_check(&key).await;
        }
        if let Some(probe) = &mut self.probe {
            let _ = (&mut probe.task).await;
            self.probe = None;
        }
    }

    pub(super) async fn before_command(&mut self, input: &Input) -> Result<()> {
        match input {
            Input::Stop(key) | Input::Forget(key) => self.stop_check(key).await,
            Input::Resume(key) | Input::SetForced { key, enabled: true } => {
                ensure!(
                    !self.checking(key),
                    crate::i18n::text("Дождитесь окончания проверки")
                );
                ensure!(
                    !self.reports.get(key).is_some_and(|r| r.problem().is_some()),
                    crate::i18n::text("Проверьте файлы или выберите «Восстановить»")
                );
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn clear(&mut self, key: &str) {
        self.reports.remove(key);
        self.protected.remove(key);
        self.pending.remove(key);
        self.batch.remove(key);
        self.next_probe = None;
    }

    fn checking(&self, key: &str) -> bool {
        self.checks.contains_key(key) || self.pending.contains(key) || self.batch.contains_key(key)
    }
}

impl Engine {
    fn transfer(&self, key: &str) -> Result<Torrent> {
        self.queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == key)
            .map(|e| e.torrent().clone())
            .context(crate::i18n::text("Торрент уже удалён"))
    }

    pub fn checking(&self, key: &str) -> bool {
        self.integrity.checking(key)
    }

    pub fn entry_needs_recheck(&self, entry: &stratum_core::Entry) -> bool {
        self.integrity.protected.contains(&entry.torrent().key)
            || entry.needs_verification()
            || Self::legacy_error(entry)
    }

    pub(super) fn legacy_error(entry: &stratum_core::Entry) -> bool {
        crate::recheck::failure::can_audit(entry)
    }

    pub(super) fn restore_checks(&mut self) {
        for entry in self.queue.entries() {
            let key = &entry.torrent().key;
            if entry.needs_verification() {
                crate::recheck::event(key, "startup", "pending_check", None, 0, None);
            } else if let Some(reason) = crate::recheck::failure::reason(entry) {
                crate::recheck::event(key, "saved_error", reason, None, 0, None);
            } else if entry.torrent().original.is_none()
                && entry.complete()
                && entry.status() == Status::Queued
            {
                self.integrity.protected.insert(key.clone());
                crate::recheck::event(key, "startup", "active_seed", None, 0, None);
            }
        }
    }

    pub(super) fn check_legacy_request(&mut self, key: &str) -> Result<bool> {
        let Some(entry) = self.queue.entries().iter().find(|e| e.torrent().key == key) else {
            return Ok(false);
        };
        if Self::legacy_error(entry) {
            self.integrity.pending.insert(key.to_owned());
            self.start_suspects()?;
            return Ok(true);
        }
        // A pre-upgrade failure may have no previous byte count at all.
        // Do not mistake a failed offline check for permission to download.
        let failed_check = crate::recheck::failure::failed_check(entry);
        ensure!(
            entry.torrent().original.is_some()
                || entry.complete()
                || (entry.last_known_downloaded().is_none() && !failed_check)
                || entry.needs_verification(),
            crate::i18n::text("Сначала проверьте файлы или выберите «Восстановить»")
        );
        Ok(false)
    }

    pub fn suspect_count(&self) -> usize {
        self.queue
            .entries()
            .iter()
            .filter(|e| Self::legacy_error(e) && !self.checking(&e.torrent().key))
            .count()
    }

    /// A manual batch authorizes the same follow-up as a single manual check.
    pub async fn verify_suspect(&mut self) -> Result<usize> {
        self.drain().await?;
        let keys: Vec<_> = self
            .queue
            .entries()
            .iter()
            .filter(|e| Self::legacy_error(e) && !self.checking(&e.torrent().key))
            .map(|e| e.torrent().key.clone())
            .collect();
        let count = keys.len();
        self.integrity.pending.extend(keys);
        self.start_suspects()?;
        Ok(count)
    }

    fn start_suspects(&mut self) -> Result<()> {
        while self.integrity.checks.len() < MAX_BATCH_CHECKS {
            let Some(key) = self.integrity.pending.pop_first() else {
                break;
            };
            if self
                .queue
                .entries()
                .iter()
                .any(|e| e.torrent().key == key && Self::legacy_error(e))
            {
                crate::recheck::event(&key, "check", "legacy_batch", None, 0, None);
                // These jobs own no live storage. Leave their saved error
                // intact until an actual audit result commits, including if
                // shutdown cancels a batch halfway through.
                let t = self.transfer(&key)?;
                let cache = self.cache.clone();
                self.checkpoints.take(&key);
                let scan = Scan::spawn(move |cancel| files::verify(&t, &cache, cancel));
                self.integrity.checks.insert(
                    key,
                    Check {
                        after: AfterCheck::Resume,
                        scan,
                        resume_on_exit: false,
                    },
                );
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn check_ready(&self, key: &str) -> bool {
        self.integrity
            .checks
            .get(key)
            .is_some_and(|job| job.scan.task.is_finished())
    }

    pub fn audit(&self, key: &str) -> Option<&Audit> {
        self.integrity.reports.get(key)
    }

    /// Validate new paths before disturbing a running download. Stop just
    /// that run and swap its selection in one queue transition so the next
    /// waiting download doesn't start and immediately get preempted.
    pub async fn set_files(&mut self, key: &str, mut ids: Vec<u32>, download: bool) -> Result<()> {
        self.drain().await?;
        ensure!(
            !self.checking(key),
            crate::i18n::text("Дождитесь окончания проверки")
        );
        let entry = self
            .queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == key)
            .context(crate::i18n::text("Торрент уже удалён"))?;
        ensure!(
            entry.status() != Status::Stopping,
            crate::i18n::text("Дождитесь остановки")
        );
        ensure!(
            entry.torrent().original.is_none(),
            crate::i18n::text("Состав оригиналов менять нельзя")
        );
        ensure!(
            entry.repair_file().is_none() && !self.entry_needs_recheck(entry),
            crate::i18n::text("Дождитесь завершения операции")
        );
        let t = entry.torrent().clone();
        let released = entry.run_id();
        files::check_source(&t, &self.cache)?;
        let (meta, _) = Meta::load(&t)?;
        self.backend.check_format(&meta)?;
        // Apply only the marked rows to the latest selection. File IDs can
        // have gaps (v2 padding), and an empty stored selection means all.
        ids.sort_unstable();
        ids.dedup();
        ensure!(
            !ids.is_empty()
                && ids
                    .iter()
                    .all(|id| meta.files.binary_search_by_key(id, |f| f.id).is_ok()),
            crate::i18n::text("Выберите файлы для загрузки")
        );
        if ids
            .iter()
            .all(|id| files::selected(&t.files, *id) == download)
        {
            if download
                && !entry.complete()
                && matches!(
                    entry.status(),
                    Status::Stopped | Status::RetryAt(_) | Status::Failed(_)
                )
            {
                return self.apply(Input::Resume(key.to_owned())).await;
            }
            return Ok(());
        }
        let next = meta
            .files
            .iter()
            .filter(|f| {
                if ids.binary_search(&f.id).is_ok() {
                    download
                } else {
                    files::selected(&t.files, f.id)
                }
            })
            .map(|f| f.id)
            .collect();
        let selection = files::Selection::plan(&t, &meta, next, &self.cache, &self.occupied(key)?)?;
        // A legacy counter can include whole pieces shared with skipped
        // files. Recompute the completed subset from its payload lengths.
        let retained_bytes = if download
            && entry.complete()
            && released.is_none_or(|run| {
                self.snapshot(run)
                    .is_some_and(|s| s.finished && s.phase != super::Phase::Checking)
            }) {
            meta.selected_size(&t.files)
        } else {
            0
        };
        self.discard_paused(Some(key)).await?;
        self.checkpoints.take(key);
        crate::recheck::event(key, "restore", "selection_changed", None, 0, None);
        let last = match released {
            Some(run) => self.release(run, false).await?.failure,
            None => None,
        };
        let edit = selection.reserve(&t, &meta).and_then(|mut guard| {
            let effects = self.queue.apply(
                super::now(),
                Input::ChangeFiles {
                    key: key.to_owned(),
                    files: selection.files,
                    released,
                    retained_bytes: if last.is_none() { retained_bytes } else { 0 },
                    resume: download,
                },
            )?;
            guard.committed = true;
            Ok(effects)
        });
        let effects = match edit {
            Ok(effects) => effects,
            Err(e) => {
                if let Some(run) = released {
                    // The old selection remains durable, but its worker is
                    // gone. Keep this notification across SQLite failures.
                    let report = match last {
                        Some(super::Failure::Invalidated(reason)) => {
                            stratum_core::Report::Invalidated(reason)
                        }
                        _ => stratum_core::Report::Failed(crate::tr_format!(
                            "Не удалось изменить выбор файлов — {e:#}",
                            "Could not change the file selection — {e:#}"
                        )),
                    };
                    self.pending.push_back(Input::Report(run, report));
                    self.drain().await?;
                }
                return Err(e);
            }
        };
        self.integrity.clear(key);
        self.record(crate::tr_format!(
            "Изменён выбор файлов · {}",
            "File selection changed · {}",
            meta.name
        ));
        self.meta.insert(key.to_owned(), Arc::new(meta));
        self.effects(effects).await?;
        self.drain().await
    }

    pub async fn verify(&mut self, key: String) -> Result<()> {
        crate::recheck::event(&key, "check", "manual", None, 0, None);
        let seed = self
            .queue
            .entries()
            .iter()
            .any(|e| e.torrent().key == key && e.status() == Status::Seeding);
        self.begin_check(key, seed).await
    }

    /// Toolbar and torrent menu. A single-file repair never authorizes
    /// downloading the other files, even if the full check finds a mismatch.
    pub async fn verify_and_resume(&mut self, key: String) -> Result<()> {
        crate::recheck::event(&key, "check", "manual", None, 0, None);
        let single = self
            .queue
            .entries()
            .iter()
            .any(|e| e.torrent().key == key && e.repair_file().is_some());
        if single {
            self.begin_check(key, self.queue.settings().seed_after_completion)
                .await
        } else {
            self.start_check(key, AfterCheck::Resume).await
        }
    }

    /// Do not start a blocking hash reader per selected row, or issue a
    /// durable Stop for work that may still be waiting at shutdown.
    pub async fn verify_in_batch(&mut self, key: String) -> Result<()> {
        if self.integrity.checks.len() < MAX_BATCH_CHECKS {
            return self.verify_and_resume(key).await;
        }
        let entry = self.validate_check(&key)?.clone();
        self.integrity.batch.insert(key, entry);
        Ok(())
    }

    fn validate_check(&self, key: &str) -> Result<&Entry> {
        ensure!(
            !self.checking(key),
            crate::i18n::text("Проверка уже запущена")
        );
        let entry = self
            .queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == key)
            .context(crate::i18n::text("Торрент уже удалён"))?;
        ensure!(
            entry.torrent().original.is_none(),
            crate::i18n::text("Оригиналы полностью проверяются при каждом запуске раздачи")
        );
        let current = entry.torrent();
        files::check_source(current, &self.cache)?;
        if let Some(error) = files::volumes::disconnected(current) {
            error.record(key);
            return Err(error.into());
        }
        Ok(entry)
    }

    async fn start_batch_checks(&mut self) -> Result<()> {
        while self.integrity.checks.len() < MAX_BATCH_CHECKS {
            let Some((key, selected)) = self.integrity.batch.pop_first() else {
                break;
            };
            if self.queue.entries().iter().any(|e| {
                std::ptr::eq(e.torrent(), selected.torrent()) && e.status() != Status::Stopping
            }) {
                self.verify_and_resume(key).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn begin_check(&mut self, key: String, seed: bool) -> Result<()> {
        self.start_check(key, AfterCheck::Inspect { seed }).await
    }

    async fn start_check(&mut self, key: String, after: AfterCheck) -> Result<()> {
        let entry = self.validate_check(&key)?;
        let was_complete = entry.complete();
        let resume_on_exit = entry.repair_file().is_none()
            && match entry.status() {
                Status::Seeding => was_complete,
                Status::Downloading => matches!(after, AfterCheck::Resume),
                _ => false,
            };
        self.stop_for_edit(&key).await?;
        // A release can revoke a previous proof. Never reinterpret that
        // transition as permission to repair a former seed.
        let resume_on_exit = resume_on_exit
            && self.queue.entries().iter().any(|entry| {
                entry.torrent().key == key
                    && entry.status() == Status::Stopped
                    && entry.complete() == was_complete
                    && entry.last_known_downloaded().is_none()
                    && !entry.needs_verification()
            });
        self.integrity.protected.remove(&key);
        let t = self.transfer(&key)?;
        let cache = self.cache.clone();
        let scan = Scan::spawn(move |cancel| files::verify(&t, &cache, cancel));
        self.integrity.checks.insert(
            key,
            Check {
                after,
                scan,
                resume_on_exit,
            },
        );
        Ok(())
    }

    pub async fn repair(&mut self, key: String, file: Option<u32>) -> Result<()> {
        ensure!(
            !self.checking(&key),
            crate::i18n::text("Дождитесь окончания проверки")
        );
        let t = self.transfer(&key)?;
        files::writable(&t)?;
        files::check_source(&t, &self.cache)?;
        let (meta, bytes) = Meta::load(&t)?;
        self.backend
            .validate(&meta, &bytes, crate::metainfo::Admission::Queued(&t.key))?;
        let file = if let Some(id) = file {
            ensure!(
                files::selected(&t.files, id) && meta.files.iter().any(|f| f.id == id),
                crate::i18n::text("Файл не выбран для загрузки")
            );
            if meta.files.len() > 1 && t.files.len() != 1 {
                Some(id)
            } else {
                None
            }
        } else {
            None
        };
        self.stop_for_edit(&key).await?;
        let mut guard = files::reserve_repair(&t, &meta, file)?;
        // Repeating the file menu command resumes the previous selection
        // unless we just had to create a new, empty file on disk.
        let command = if file.is_some()
            && !guard.created_files()
            && self
                .queue
                .entries()
                .iter()
                .any(|entry| entry.torrent().key == key && entry.repair_file() == file)
        {
            Input::Resume(key.clone())
        } else {
            Input::Repair {
                key: key.clone(),
                file,
            }
        };
        let effects = self.queue.apply(super::now(), command)?;
        guard.committed = true;
        self.integrity.clear(&key);
        // Existing scans refer to the old reservations.
        self.meta.insert(key, Arc::new(meta));
        self.effects(effects).await?;
        self.drain().await
    }

    async fn publish_check(&mut self, key: String, mut audit: Audit, seed: bool) -> Result<()> {
        let problem = audit.problem();
        if problem.is_none() {
            let t = self.transfer(&key)?;
            self.checkpoints.audited(&t, &mut audit);
        }
        let name = self.meta.get(&key).map_or(
            if crate::i18n::english() {
                "Torrent"
            } else {
                "Раздача"
            },
            |m| m.name.as_str(),
        );
        self.record(format!(
            "{} · {name}",
            problem
                .as_deref()
                .unwrap_or(crate::i18n::text("Проверено, расхождений нет"))
        ));
        let downloaded = audit.verified;
        self.integrity.reports.insert(key.clone(), audit);
        // The check worker is gone. Keep its result until SQLite commits
        // it, just as we do for a terminated transfer.
        self.pending.push_back(Input::Checked {
            key,
            downloaded,
            problem,
            seed,
        });
        self.drain().await
    }

    fn prepare_checked_download(&self, key: &str) -> Result<(Meta, files::Reservations)> {
        let t = self.transfer(key)?;
        files::check_source(&t, &self.cache)?;
        let (meta, bytes) = Meta::load(&t)?;
        self.backend
            .validate(&meta, &bytes, crate::metainfo::Admission::Queued(key))?;
        let audit = self
            .audit(key)
            .context(crate::i18n::text("Сбой задачи проверки"))?;
        let guard = files::reserve_checked_download(&t, &meta, audit, &self.occupied(key)?)?;
        Ok((meta, guard))
    }

    async fn finish_check(&mut self, key: String, audit: Audit, after: AfterCheck) -> Result<()> {
        let ok = audit.missing.is_empty() && audit.mismatched.is_empty();
        let seed = match after {
            AfterCheck::Inspect { seed } => seed,
            AfterCheck::Resume => self.queue.settings().seed_after_completion,
        };
        let resume = matches!(after, AfterCheck::Resume);
        // Persist the actual outcome first. A failed transaction must never
        // leave a delayed download behind a Stop, Forget or shutdown.
        self.publish_check(key.clone(), audit, ok && seed).await?;
        if !resume {
            return Ok(());
        }
        if ok {
            let action = match self.queue.entries().iter().find(|e| e.torrent().key == key) {
                Some(e) if e.status() == Status::Seeding => "seed",
                Some(e) if e.status() == Status::Stopped && e.complete() => "complete",
                _ => "blocked",
            };
            crate::recheck::event(&key, "after_check", action, None, 0, None);
            return Ok(());
        }

        // The check has already stopped the old run. Another Stop here
        // would erase the recorded failure if reservation were refused.
        let (meta, mut guard) = match self.prepare_checked_download(&key) {
            Ok(plan) => plan,
            Err(error) => {
                crate::recheck::event(&key, "after_check", "blocked", None, 0, None);
                let label = crate::i18n::text("Не удалось безопасно начать докачку");
                let reason = format!("{label} · {error:#}");
                self.record(reason.clone());
                self.pending.push_back(Input::CheckFailed { key, reason });
                return self.drain().await;
            }
        };
        let effects = self
            .queue
            .apply(super::now(), Input::ResumeChecked(key.clone()))?;
        guard.committed = true;
        self.integrity.clear(&key);
        self.checkpoints.take(&key);
        self.meta.insert(key.clone(), Arc::new(meta));
        self.effects(effects).await?;
        self.drain().await?;
        let started = self.queue.entries().iter().any(|e| {
            e.torrent().key == key
                && matches!(
                    e.status(),
                    Status::Downloading | Status::Queued | Status::RetryAt(_)
                )
        });
        let action = if started { "download" } else { "blocked" };
        crate::recheck::event(&key, "after_check", action, None, 0, None);
        Ok(())
    }

    pub(super) async fn poll_integrity(&mut self) -> Result<()> {
        let ready: Vec<_> = self
            .integrity
            .checks
            .iter()
            .filter(|(_, job)| job.scan.task.is_finished())
            .map(|(key, _)| key.clone())
            .collect();
        for key in ready {
            let check = self.integrity.checks.get_mut(&key).unwrap();
            let outcome = (&mut check.scan.task).await;
            let check = self.integrity.checks.remove(&key).unwrap();
            // A cancelled reader can still finish the last hash successfully.
            // Never restart seeding or publish a spurious failure after Stop.
            if check.scan.cancel.load(Ordering::Relaxed) {
                continue;
            }
            if let Some(error) = files::volumes::disconnected(&self.transfer(&key)?) {
                error.record(&key);
                self.pending.push_back(Input::CheckFailed {
                    key,
                    reason: error.to_string(),
                });
                self.drain().await?;
                continue;
            }
            match outcome
                .context(crate::i18n::text("Сбой задачи проверки"))
                .and_then(|r| r)
            {
                Ok(result) => self.finish_check(key, result, check.after).await?,
                Err(error) => {
                    let reason = crate::tr_format!(
                        "Проверка не удалась · {error:#}",
                        "Verification failed · {error:#}"
                    );
                    self.record(reason.clone());
                    self.pending.push_back(Input::CheckFailed { key, reason });
                    self.drain().await?;
                }
            }
        }
        self.start_suspects()?;
        self.start_batch_checks().await?;
        if self
            .integrity
            .probe
            .as_ref()
            .is_some_and(|p| p.task.is_finished())
        {
            let probe = self.integrity.probe.as_mut().unwrap();
            let outcome = (&mut probe.task).await;
            let probe = self.integrity.probe.take().unwrap();
            let results = if probe.cancel.load(Ordering::Relaxed) {
                Vec::new()
            } else {
                outcome?
            };
            for (meta, change) in results {
                let key = &meta.key;
                if !self.meta.get(key).is_some_and(|m| Arc::ptr_eq(&meta, m)) {
                    continue;
                }
                let Some(entry) = self
                    .queue
                    .entries()
                    .iter()
                    .find(|e| e.torrent().key == *key)
                else {
                    continue;
                };
                let Change::Missing(missing) = change else {
                    if let Some(run) = entry.run_id()
                        && let Some(error) = self.disconnected_run(run)
                    {
                        self.integrity.batch.remove(key);
                        self.end_run(run, Some(error.to_string())).await?;
                        self.drain().await?;
                    }
                    continue;
                };
                if self.checking(key) || entry.repair_file().is_some() {
                    continue;
                }
                let t = entry.torrent();
                // Confirm disappearance before stopping a live job. A disk
                // access error is not proof that a file has been deleted.
                if files::missing(t, &meta, || false).as_ref() != Some(&missing)
                    || files::volumes::disconnected(t).is_some()
                {
                    continue;
                }
                let remaining = meta
                    .files
                    .iter()
                    .filter(|f| files::selected(&t.files, f.id) && !missing.contains(&f.id))
                    .map(|f| f.size)
                    .sum::<u64>();
                // Stop may revoke the entire checkpoint when a released file
                // disappears. Never publish the older, pre-stop counter.
                self.stop_for_edit(key).await?;
                let verified = self
                    .queue
                    .entries()
                    .iter()
                    .find(|e| e.torrent().key == *key)
                    .context(crate::i18n::text("Торрент уже удалён"))?
                    .downloaded()
                    .min(remaining);
                let mut report = self.integrity.reports.remove(key).unwrap_or_default();
                // Files returned from outside have unknown contents until rechecked.
                report
                    .mismatched
                    .extend(report.missing.difference(&missing).copied());
                report.missing = missing;
                report.verified = verified;
                self.publish_check(key.clone(), report, false).await?;
            }
        }
        if self.integrity.probe.is_none()
            && self
                .integrity
                .next_probe
                .is_none_or(|at| Instant::now() >= at)
        {
            let tasks: Vec<_> = self
                .queue
                .entries()
                .iter()
                .filter_map(|entry| {
                    let t = entry.torrent();
                    let volume = entry
                        .run_id()
                        .and_then(|run| self.active.get(&run))
                        .map(|active| active.volume.clone());
                    let watch_files = t.original.is_none()
                        && entry.repair_file().is_none()
                        && !self.checking(&t.key);
                    if !watch_files && volume.is_none() {
                        return None;
                    }
                    let prior = self
                        .audit(&t.key)
                        .map(|a| a.missing.clone())
                        .unwrap_or_default();
                    Some((
                        t.clone(),
                        self.meta.get(&t.key)?.clone(),
                        prior,
                        volume,
                        watch_files,
                    ))
                })
                .collect();
            self.integrity.next_probe = Some(Instant::now() + Duration::from_secs(3));
            if !tasks.is_empty() {
                self.integrity.probe = Some(Scan::spawn(move |cancel| {
                    let mut changes = Vec::new();
                    for (t, meta, prior, volume, watch_files) in tasks {
                        if cancel.load(Ordering::Relaxed) {
                            break;
                        }
                        if let Some(volume) = volume
                            && let Ok(root) = files::output(&t)
                            && volume.check(root).is_err()
                        {
                            changes.push((meta, Change::Disconnected));
                            continue;
                        }
                        if !watch_files {
                            continue;
                        }
                        let Some(missing) =
                            files::missing(&t, &meta, || cancel.load(Ordering::Relaxed))
                        else {
                            break;
                        };
                        if missing != prior && files::volumes::disconnected(&t).is_none() {
                            changes.push((meta, Change::Missing(missing)));
                        }
                    }
                    changes
                }));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod shutdown;
