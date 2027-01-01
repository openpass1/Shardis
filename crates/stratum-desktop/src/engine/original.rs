//! A checked set of originals cannot enter the download reservation path.
//! The UI owns the check until an explicit command transfers it to the queue.
use std::sync::atomic::AtomicBool;

use super::*;
use crate::files::OriginalPlan;

pub struct OriginalContext {
    cache: PathBuf,
    busy: Result<HashSet<String>>,
    keys: HashSet<String>,
}

pub struct CheckedOriginal {
    preview: Preview,
    plan: OriginalPlan,
}

impl CheckedOriginal {
    pub fn key(&self) -> &str {
        &self.preview.meta.key
    }

    pub fn reusable(&self) -> bool {
        self.plan.reusable()
    }

    pub fn saved(error: &anyhow::Error) -> bool {
        matches!(
            OriginalPlan::problem_code(error),
            Some("start_failed" | "post_save_failed")
        )
    }
}

impl OriginalContext {
    // An unresolved queue entry must prevent a new path reservation.
    // Its known swarm IDs still explain exact duplicates in the wizard.
    fn busy(&self) -> Result<&HashSet<String>> {
        self.busy
            .as_ref()
            .map_err(|error| OriginalPlan::issue("unverified_paths", error.to_string()))
    }

    pub fn contains(&self, key: &str) -> bool {
        self.keys
            .contains(&key.get(..40).unwrap_or(key).to_ascii_lowercase())
    }

    /// Check queue reservations without opening any data from a foreign profile.
    pub fn preview_import(&self, preview: &Preview, path: &Path) -> Result<()> {
        ensure!(
            !self.contains(&preview.meta.key)
                && !preview
                    .hybrid_btih
                    .is_some_and(|alias| self.contains(&data_encoding::HEXLOWER.encode(&alias))),
            OriginalPlan::issue("already_added", crate::i18n::text("Уже есть в Shardis"))
        );
        let busy = self.busy()?;
        for file in &preview.meta.files {
            let target = if preview.meta.multi {
                path.join(&file.name)
            } else {
                path.to_owned()
            };
            ensure!(
                !busy.contains(&files::normalized(&target)),
                OriginalPlan::issue(
                    "path_conflict",
                    crate::i18n::text("Путь занят другой раздачей")
                )
            );
        }
        Ok(())
    }

    /// Claims only this offline snapshot. A second selection must see the
    /// same lexical and canonical path aliases as the live queue would.
    pub fn claim_import(&mut self, checked: &CheckedOriginal) -> Result<()> {
        let busy = self
            .busy
            .as_mut()
            .map_err(|error| OriginalPlan::issue("unverified_paths", error.to_string()))?;
        files::mark_busy(busy, checked.plan.torrent(), None)
    }

    pub fn confirm_import(&self, checked: &CheckedOriginal, stop: &AtomicBool) -> Result<()> {
        checked
            .plan
            .confirm(&checked.preview, &self.cache, self.busy()?, stop)
    }

    pub fn lock_for_import(
        &self,
        checked: &CheckedOriginal,
        stop: &AtomicBool,
        progress: impl FnMut(u64),
    ) -> Result<Vec<std::fs::File>> {
        checked
            .plan
            .lock_for_import(&checked.preview, &self.cache, self.busy()?, stop, progress)
    }

    /// Run on the creator's background thread, without a live session.
    pub fn check(
        &self,
        preview: Preview,
        path: &Path,
        stop: &AtomicBool,
        progress: impl FnMut(u64),
    ) -> Result<CheckedOriginal> {
        ensure!(
            preview.hybrid_btih.is_none() && !(preview.meta.is_v2() && preview.meta.private),
            crate::i18n::text("Выберите .torrent v1 или публичный v2 без гибридной разметки")
        );
        let plan = OriginalPlan::new(&preview, path, &self.cache, self.busy()?, stop, progress)?;
        Ok(CheckedOriginal { preview, plan })
    }
}

impl Engine {
    pub(super) fn allow_original(&self) -> Result<()> {
        ensure!(
            self.running_engine() == EngineKind::Shardis
                && self.queue.settings().engine == EngineKind::Shardis,
            crate::i18n::text("Для раздачи исходных файлов выберите движок Shardis")
        );
        ensure!(
            self.queue.settings().seed_after_completion,
            crate::i18n::text("Включите раздачу после завершения в настройках")
        );
        Ok(())
    }

    // Recheck again on an ordinary launch. An old plan must never authorize
    // an overwrite after the same path has been reserved as an original.
    pub(super) fn protect_originals(&self, torrent: &Torrent, meta: &Meta) -> Result<()> {
        let mut busy = HashSet::new();
        for entry in self.queue.entries() {
            let t = entry.torrent();
            if t.original.is_some() {
                files::mark_busy(&mut busy, t, None)?;
            }
        }
        if !busy.is_empty() {
            let root = files::output(torrent)?;
            for file in &meta.files {
                if files::selected(&torrent.files, file.id) {
                    ensure!(
                        files::available(&root.join(&file.name), &busy)?,
                        crate::i18n::text("Путь занят исходной раздачей")
                    );
                }
            }
        }
        Ok(())
    }

    pub fn original_context(&self) -> Result<OriginalContext> {
        self.allow_original()?;
        let busy = self
            .queue
            .entries()
            .iter()
            .try_fold(HashSet::new(), |mut busy, entry| {
                let t = entry.torrent();
                files::mark_busy(&mut busy, t, self.meta.get(&t.key).map(Arc::as_ref))?;
                Ok(busy)
            });
        let mut keys = HashSet::new();
        for entry in self.queue.entries() {
            let t = entry.torrent();
            // Same identities as check_identity, including a hybrid's
            // independent v1 alias when its .torrent is unavailable.
            keys.insert(t.key.get(..40).unwrap_or(&t.key).to_ascii_lowercase());
            if let Some(alias) = cache_binding(t).and_then(|binding| binding.btih) {
                keys.insert(alias.to_ascii_lowercase());
            }
        }
        Ok(OriginalContext {
            keys,
            cache: self.cache.clone(),
            busy,
        })
    }

    /// A local check by itself is never permission to announce. Consume this
    /// particular result, recheck conflicts and persist the original mode in
    /// the same transaction as the new entry. The worker rehashes on startup.
    pub async fn seed_original(&mut self, checked: CheckedOriginal) -> Result<()> {
        self.commit_original(checked, true).await
    }

    pub async fn import_original(
        &mut self,
        mut checked: CheckedOriginal,
        start: bool,
        fast: bool,
    ) -> Result<()> {
        if fast {
            checked.plan.keep_proof()?;
        }
        let key = checked.key().to_owned();
        self.commit_original(checked, start).await?;
        if start {
            self.check_import_start(&key)?;
        }
        Ok(())
    }

    pub(super) fn check_import_start(&self, key: &str) -> Result<()> {
        // effects() converts an unsuccessful open to a report. drain()
        // commits that report even though both calls may return Ok(()).
        if let Some(entry) = self.queue.entries().iter().find(|e| e.torrent().key == key)
            && let Status::Failed(reason) = entry.status()
        {
            return Err(OriginalPlan::issue("start_failed", reason));
        }
        Ok(())
    }

    async fn commit_original(&mut self, checked: CheckedOriginal, start: bool) -> Result<()> {
        self.drain().await?;
        let CheckedOriginal { preview, plan } = checked;
        self.ensure_new(&preview)
            .map_err(|error| OriginalPlan::issue("already_added", error.to_string()))?;
        let context = self.original_context()?;
        self.backend.validate(
            &preview.meta,
            &preview.bytes,
            crate::metainfo::Admission::New,
        )?;
        let key = preview.meta.key.clone();
        let torrent = plan.torrent();
        ensure!(
            torrent.key == key && torrent.original.is_some() && torrent.files.is_empty(),
            crate::i18n::text("Проверьте исходные файлы повторно")
        );
        let mut guard = plan.reserve(&preview, &context.cache, context.busy()?)?;
        self.checkpoints.take(&key);
        let input = if start {
            Input::Add(torrent.clone())
        } else {
            // Commit directly as stopped. Adding then stopping can already
            // start discovery and can leave an enabled job after a crash.
            Input::ImportPaused(torrent.clone(), preview.meta.selected_size(&[]))
        };
        let effects = self.queue.apply(now(), input)?;
        guard.committed = true;
        self.invalidate_lookups();
        self.meta.insert(key, preview.meta);
        // Never allow an error *after* queue.apply() to make a durable
        // original look like an eligible row for a second import.
        let saved =
            |error: anyhow::Error| OriginalPlan::issue("post_save_failed", error.to_string());
        self.effects(effects).await.map_err(saved)?;
        self.drain().await.map_err(saved)
    }
}
