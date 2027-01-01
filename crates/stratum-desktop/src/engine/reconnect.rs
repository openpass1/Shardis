//! An unavailable volume is distinct from deleted or corrupt content.
//! Preserve the queue's last observation, discard transient write authority
//! and require an ordinary checked start after the medium is returned.
use super::*;
use crate::files::volumes::{self, Disconnected};

#[cfg(test)]
mod tests;

impl Engine {
    pub(super) fn disconnected_run(&self, run: RunId) -> Option<Disconnected> {
        let active = self.active.get(&run)?;
        let t = self
            .queue
            .entries()
            .iter()
            .find(|e| e.run_id() == Some(run))?
            .torrent();
        let error = active.volume.check(files::output(t).ok()?).err()?;
        error.record(&t.key);
        Some(error)
    }

    pub async fn reconnect(&mut self, key: String, folder: PathBuf) -> Result<()> {
        self.drain().await?;
        let entry = self
            .queue
            .entries()
            .iter()
            .find(|entry| entry.torrent().key == key)
            .context(crate::i18n::text("Торрент уже удалён"))?;
        ensure!(
            matches!(entry.status(), Status::Stopped | Status::Failed(_)) && !self.checking(&key),
            crate::i18n::text("Дождитесь остановки")
        );
        let clear_volume_error = match entry.status() {
            Status::Failed(message) => [Disconnected::Changed, Disconnected::Absent]
                .iter()
                .any(|error| error.to_string() == crate::i18n::saved_message(message)),
            _ => false,
        };
        let mut candidate = entry.torrent().clone();
        let directory = folder
            .into_os_string()
            .into_string()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Выберите существующую папку")))?;
        candidate.directory = Some(directory.clone());
        files::check_source(&candidate, &self.cache)?;
        let (meta, _) = Meta::load(&candidate)?;
        let busy = self.occupied(&key)?;
        self.discard_paused(Some(&key)).await?;
        volumes::reconnect(&candidate, &meta, &self.cache, &busy)?;
        self.apply(Input::Reconnect {
            key: key.clone(),
            directory,
            clear_volume_error,
        })
        .await?;
        // A probe that started under the previous letter must be ignored.
        self.meta.insert(key.clone(), Arc::new(meta));
        crate::recheck::event(&key, "volume", "reconnected", None, 0, None);
        self.record(
            crate::i18n::text(
                "Папка найдена. Чтобы проверить данные и запустить раздачу, нажмите «Продолжить»",
            )
            .into(),
        );
        Ok(())
    }
}
