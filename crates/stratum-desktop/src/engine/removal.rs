use std::collections::HashSet;

use anyhow::{Context, Result, ensure};
use stratum_core::{Entry, Input, Status};

use super::Engine;
use crate::{files, metainfo::Meta};

/// An approval covers one incarnation of the job and its owned files.
pub struct PurgePlan {
    entry: Entry,
    files: files::Removal,
}

impl PurgePlan {
    pub fn bytes(&self) -> u64 {
        self.files.bytes
    }
}

/// Index aliases once for the selection, including other selected jobs.
/// The exclusive borrow prevents additions or edits while using the index.
/// Confirmation gets a fresh index after the user has reviewed the dialog.
pub struct PurgeScope<'a> {
    engine: &'a mut Engine,
    shared: HashSet<String>,
    unknown: HashSet<String>,
}

impl Engine {
    pub fn purge_scope(&mut self) -> Result<PurgeScope<'_>> {
        let mut occupied = HashSet::new();
        let mut shared = HashSet::new();
        let mut unknown = HashSet::new();
        for entry in self.queue.entries() {
            let t = entry.torrent();
            let meta = self.meta.get(&t.key);
            if t.original.is_none() && meta.is_none() {
                // A missing cache file cannot prove that the directory is free.
                let root = files::output(t)?;
                let real = root.canonicalize().context(crate::i18n::text(
                    "Не удалось проверить занятые файлы другой раздачи",
                ))?;
                unknown.insert(files::normalized(root));
                unknown.insert(files::normalized(&real));
                continue;
            }
            let mut names = HashSet::new();
            files::mark_busy(&mut names, t, meta.map(AsRef::as_ref))?;
            for name in names {
                if occupied.contains(&name) {
                    shared.insert(name);
                } else {
                    occupied.insert(name);
                }
            }
        }
        Ok(PurgeScope {
            engine: self,
            shared,
            unknown,
        })
    }

    fn removal_entry(&self, key: &str) -> Result<&Entry> {
        self.queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == key)
            .context(crate::i18n::text("Торрент уже удалён"))
    }

    fn removal_meta(&self, entry: &Entry) -> Result<Meta> {
        let t = entry.torrent();
        files::check_source(t, &self.cache)?;
        let (meta, _) = Meta::load(t).context(crate::i18n::text(
            "Не удалось проверить список файлов. Данные сохранены",
        ))?;
        Ok(meta)
    }

    async fn stop_for_removal(&mut self, key: &str, with_files: bool) -> Result<()> {
        if with_files {
            files::writable(self.removal_entry(key)?.torrent())?;
        }
        // Acknowledge the stop and drop all open handles before touching data.
        self.stop_for_edit(key).await?;
        ensure!(
            self.removal_entry(key)?.run_id().is_none(),
            crate::i18n::text("Сначала дождитесь остановки")
        );
        Ok(())
    }

    pub async fn remove(&mut self, key: String, with_files: bool) -> Result<()> {
        self.stop_for_removal(&key, with_files).await?;
        if with_files {
            let entry = self.removal_entry(&key)?;
            let meta = self.removal_meta(entry)?;
            files::remove_selected(entry.torrent(), &meta, &self.occupied(&key)?)?;
        }
        self.apply(Input::Forget(key)).await
    }
}

impl PurgeScope<'_> {
    fn current(&self, selected: &Entry) -> Result<&Entry> {
        let entry = self.engine.removal_entry(&selected.torrent().key)?;
        ensure!(
            std::ptr::eq(entry.torrent(), selected.torrent()),
            crate::i18n::text("Файлы изменились, удаление остановлено")
        );
        Ok(entry)
    }

    pub fn plan(&self, selected: &Entry) -> Result<PurgePlan> {
        let entry = self.current(selected)?;
        let t = entry.torrent();
        files::writable(t)?;
        let meta = self.engine.removal_meta(entry)?;
        if !self.unknown.is_empty() {
            let root = files::output(t)?;
            for f in meta
                .files
                .iter()
                .filter(|f| files::selected(&t.files, f.id))
            {
                let path = root.join(&f.name);
                let real = files::inspect_file(&path)?
                    .map(|_| path.canonicalize())
                    .transpose()?;
                ensure!(
                    !path
                        .ancestors()
                        .chain(real.iter().flat_map(|p| p.ancestors()))
                        .any(|dir| self.unknown.contains(&files::normalized(dir))),
                    crate::i18n::text("Не удалось проверить занятые файлы другой раздачи")
                );
            }
        }
        let files = files::plan_removal(
            t,
            &meta,
            &self.shared,
            entry.status() == Status::Downloading,
        )?;
        Ok(PurgePlan {
            entry: entry.clone(),
            files,
        })
    }

    pub async fn remove(&mut self, plan: PurgePlan) -> Result<()> {
        let active = self.current(&plan.entry)?;
        let key = active.torrent().key.clone();
        // Only uninterrupted downloads can be writing to an approved file.
        // A seed, a completed job, a pause or a fresh run must match exactly.
        let writing = active.status() == Status::Downloading
            && plan.entry.status() == Status::Downloading
            && active.run_id() == plan.entry.run_id();
        self.engine.stop_for_removal(&key, true).await?;
        let current = self.plan(&plan.entry)?;
        ensure!(
            current.files.matches(&plan.files, writing),
            crate::i18n::text("Файлы изменились, удаление остановлено")
        );
        current.files.delete()?;
        self.engine.apply(Input::Forget(key)).await
    }
}
