//! Keep at most one paused librqbit piece map in memory. An explicit Stop
//! always releases the data files. No bitfield is trusted across processes.
use super::*;

pub(super) struct Paused {
    torrent: Torrent,
    active: Active,
}

// A pause in librqbit 9.1 can land between take_inflight and hash
// completion (rqbit #773). Re-selecting while paused puts every missing
// piece back in its queue, without throwing away verified pieces.
pub(super) async fn requeue_unverified(
    session: &Arc<Session>,
    handle: &Arc<ManagedTorrent>,
    files: &[u32],
) -> Result<()> {
    let stats = handle.stats();
    ensure!(
        matches!(stats.state, librqbit::TorrentStatsState::Paused),
        crate::i18n::text("Ожидалась пауза")
    );
    // A second race can leave per-file byte counts behind the piece map.
    // In that case only a fresh check may release the file handles.
    let (bits, _) = librqbit::Api::new(session.clone(), None).api_dump_haves(handle.id().into())?;
    let selected = handle.with_metadata(|meta| -> Result<HashSet<usize>> {
        let lengths = meta.info.lengths();
        let mut selected = HashSet::new();
        for (i, f) in meta.file_infos.iter().enumerate() {
            if f.attrs.padding || !files::selected(files, i as u32) {
                continue;
            }
            let bytes = f
                .piece_range
                .clone()
                .filter(|&p| bits[p as usize])
                .map(|p| lengths.size_of_piece_in_file(p, f.offset_in_torrent, f.len))
                .sum::<u64>();
            ensure!(
                stats.file_progress.get(i) == Some(&bytes),
                crate::i18n::text("Неполные счётчики файлов")
            );
            selected.insert(i);
        }
        ensure!(
            !selected.is_empty(),
            crate::i18n::text("Нет выбранных файлов")
        );
        Ok(selected)
    })??;
    session.update_only_files(handle, &HashSet::new()).await?;
    session.update_only_files(handle, &selected).await
}

impl Paused {
    async fn restore(&self, t: &Torrent, meta: &Meta) -> Result<()> {
        let Running::Rqbit(session, handle) = &self.active.handle else {
            anyhow::bail!(crate::i18n::text("Пауза другого движка"))
        };
        files::check_resume(t, meta)?;
        ensure!(
            self.active.handles.reopen(),
            crate::i18n::text("Изменились файлы")
        );
        requeue_unverified(session, handle, &t.files).await
    }
}

impl Engine {
    pub(super) fn pause_candidate(&self, key: &str) -> Option<(RunId, Torrent)> {
        if !matches!(self.backend, Backend::Rqbit(_)) {
            return None;
        }
        let entry = self
            .queue
            .entries()
            .iter()
            .find(|e| e.torrent().key == key)?;
        if entry.status() != Status::Downloading || entry.repair_file().is_some() {
            return None;
        }
        Some((entry.run_id()?, entry.torrent().clone()))
    }

    /// The queue has committed Stop. On any failure leave the ordinary
    /// release path in charge, including its final verified-byte report.
    pub(super) async fn try_pause(&mut self, run: RunId, torrent: Torrent) -> bool {
        let Some(active) = self.active.get(&run) else {
            return false;
        };
        // A pending file operation must drain in release() before Stop
        // can checkpoint, close or publish the run for reuse.
        if active.finishing.is_some() || active.invalidated.is_some() {
            return false;
        }
        let Running::Rqbit(session, handle) = &active.handle else {
            return false;
        };
        // A paused librqbit handle no longer reports uploaded bytes.
        // Retain the old live state until pause has stopped its peers.
        let Some(live) = handle.live() else {
            return false;
        };
        let stats = handle.stats();
        if !matches!(stats.state, librqbit::TorrentStatsState::Live)
            || stats.finished
            || stats.progress_bytes == 0
            || session.pause(handle).await.is_err()
        {
            return false;
        }
        // pause() transfers storage ownership under librqbit's write barrier.
        // Old peer tasks can no longer touch even partially written blocks.
        self.queue.note_uploaded(run, live.get_uploaded_bytes());
        let Some(bytes) = self.integrated_checkpoint(run, &active.handle).verified else {
            return false;
        };
        // The warm path skips release(). Apply the same invalidation
        // barrier before accepting a checkpoint for a partial download.
        if let Err(error) = active.handles.validate_released() {
            let active = self.active.get_mut(&run).expect("just paused this run");
            active.invalidated = Some(format!("{error:#}"));
            return false;
        }
        if !active.handles.park() || self.discard_paused(None).await.is_err() {
            return false;
        }
        let mut active = self.active.remove(&run).expect("just paused this run");
        active.latest = None;
        self.paused = Some(Paused { torrent, active });
        self.pending
            .push_back(Input::Report(run, terminal(Some(bytes), None)));
        true
    }

    pub(super) async fn resume_paused(
        &mut self,
        t: &Torrent,
        meta: &Meta,
        repair: Option<u32>,
    ) -> Result<Option<Active>> {
        let Some(paused) = self.paused.as_ref().filter(|p| p.torrent.key == t.key) else {
            return Ok(None);
        };
        if repair.is_none() && paused.torrent == *t && paused.restore(t, meta).await.is_ok() {
            // Leave it paused until tick grants the download slot, just like
            // an ordinary start that has completed its initial verification.
            self.record(crate::tr_format!(
                "Продолжение без повторного чтения · {}",
                "Resuming without rereading files · {}",
                meta.name
            ));
            return Ok(self.paused.take().map(|p| p.active));
        }
        self.discard_paused(Some(&t.key)).await?;
        self.record(crate::tr_format!(
            "Повторная проверка файлов · {}",
            "Rechecking files · {}",
            meta.name
        ));
        Ok(None)
    }

    pub(super) async fn discard_paused(&mut self, key: Option<&str>) -> Result<()> {
        if let Some(paused) = &self.paused
            && key.is_none_or(|k| k == paused.torrent.key)
        {
            paused.active.handles.close();
            paused.active.handle.stop().await?;
            self.paused = None;
        }
        Ok(())
    }

    pub(super) async fn stop_for_edit(&mut self, key: &str) -> Result<()> {
        self.apply_inner(Input::Stop(key.into()), false).await?;
        self.checkpoints.take(key);
        self.discard_paused(Some(key)).await
    }
}
