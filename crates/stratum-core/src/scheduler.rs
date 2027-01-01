use std::time::Duration;

use crate::{
    Direction, Effect, Entry, Error, Input, Intent, Job, Report, Run, RunId, Settings, Transfer,
};

#[derive(Clone)]
pub(crate) struct State {
    pub settings: Settings,
    pub entries: Vec<Entry>,
    pub session: i64,
    pub sequence: u64,
}

impl Entry {
    fn finish_run(&mut self) {
        self.job.uploaded = self.uploaded();
        self.run = None;
    }

    fn eligible(&self) -> bool {
        !self.is_original()
            && !self.forced
            && !self.job.complete
            && !self.job.rechecking
            && self.job.intent == Intent::Enabled
    }

    fn due(&self, now: u64, smart: bool) -> bool {
        matches!(self.job.intent, Intent::RetryAt(at) if !smart || now >= at)
    }
}

impl State {
    fn index(&self, key: &str) -> Result<usize, Error> {
        self.entries
            .iter()
            .position(|e| e.torrent().key == key)
            .ok_or(Error::NotFound)
    }

    fn ordinary(&mut self, key: &str) -> Result<&mut Entry, Error> {
        let i = self.index(key)?;
        let entry = &mut self.entries[i];
        if entry.is_original() {
            return Err(Error::Invalid("read-only originals cannot be modified"));
        }
        Ok(entry)
    }

    fn allow_original(&self) -> Result<(), Error> {
        if !self.settings.can_seed_originals() {
            return Err(Error::Invalid("originals require Shardis seeding"));
        }
        Ok(())
    }

    fn limit(&self) -> usize {
        self.settings
            .max_downloads
            .map_or(usize::MAX, |n| n.get() as usize)
    }

    pub fn progress(&self, id: RunId, downloaded: u64, now: u64) -> Option<(usize, Entry)> {
        let i = self.entries.iter().position(|e| e.run_id() == Some(id))?;
        let current = &self.entries[i];
        if current.is_original()
            || current.job.complete
            || downloaded <= current.transfer_downloaded()
        {
            return None;
        }
        let mut next = current.clone();
        *next.job.transfer_counter() = downloaded;
        next.run.as_mut()?.idle_since = Duration::from_secs(now);
        Some((i, next))
    }

    pub fn step(&mut self, now: u64, input: Input) -> Result<Vec<Effect>, Error> {
        let check_stalls = matches!(input, Input::Tick);
        let paused_size = match &input {
            Input::ImportPaused(t, size) if t.original.is_some() => Some(*size),
            Input::ImportPaused(..) => return Err(Error::Invalid("expected a read-only import")),
            _ => None,
        };
        match input {
            Input::AddAt {
                torrent,
                parent,
                subfolder,
            } => {
                if torrent.original.is_some() {
                    return Err(Error::Invalid("originals require an explicit add"));
                }
                self.settings.default_directory = Some(parent);
                self.settings.create_subfolder = Some(subfolder);
                self.settings.validate()?;
                return self.step(now, Input::Add(torrent));
            }
            Input::Add(mut torrent) | Input::ImportPaused(mut torrent, _) => {
                torrent.validate()?;
                if self.index(&torrent.key).is_ok() {
                    return Err(Error::Duplicate);
                }
                let original = torrent.original.is_some();
                if original {
                    self.allow_original()?;
                }
                if torrent.directory.is_none() {
                    torrent
                        .directory
                        .clone_from(&self.settings.default_directory);
                }
                torrent.files.sort_unstable();
                torrent.files.dedup();
                self.entries.push(Entry {
                    job: Job {
                        torrent: torrent.into(),
                        downloaded: 0,
                        uploaded: 0,
                        last_known_downloaded: paused_size,
                        rechecking: false,
                        repair_file: None,
                        repair_downloaded: None,
                        complete: false,
                        intent: if paused_size.is_some() {
                            Intent::Stopped
                        } else if original || self.settings.auto_start {
                            Intent::Enabled
                        } else {
                            Intent::Stopped
                        },
                    },
                    run: None,
                    forced: false,
                });
            }
            Input::Reconnect {
                key,
                directory,
                clear_volume_error,
            } => {
                let i = self.index(&key)?;
                let entry = &mut self.entries[i];
                if entry.run.is_some()
                    || !matches!(entry.job.intent, Intent::Stopped | Intent::Failed(_))
                {
                    return Err(Error::Busy);
                }
                let target = std::sync::Arc::make_mut(&mut entry.job.torrent);
                target.directory = Some(directory);
                target.validate()?;
                if clear_volume_error {
                    entry.job.intent = Intent::Stopped;
                }
            }
            Input::ChangeFiles {
                key,
                mut files,
                released,
                retained_bytes,
                resume,
            } => {
                let entry = self.ordinary(&key)?;
                if entry.run_id() != released || entry.run.is_some_and(|run| run.stopping) {
                    return Err(Error::Busy);
                }
                files.sort_unstable();
                files.dedup();
                entry.finish_run();
                let job = &mut entry.job;
                let old = &job.torrent.files;
                let expanded = resume
                    && job.complete
                    && !old.is_empty()
                    && (files.is_empty()
                        || (files.len() > old.len()
                            && old.iter().all(|id| files.binary_search(id).is_ok())));
                std::sync::Arc::make_mut(&mut job.torrent).files = files;
                // Preserve only the display count of a verified subset. The
                // next verification can lower it and alone can enable seeding.
                job.downloaded = if expanded { retained_bytes } else { 0 };
                job.complete = false;
                job.rechecking = false;
                job.last_known_downloaded = None;
                job.repair_file = None;
                job.repair_downloaded = None;
                if resume {
                    // Resume previously paused work at the tail without
                    // displacing an unrelated download in the last slot.
                    return self.step(now, Input::Resume(key));
                }
                if matches!(job.intent, Intent::Failed(_)) {
                    job.intent = Intent::Stopped;
                }
            }
            Input::Reorder { key, target } => {
                let from = self.index(&key)?;
                let to = self.index(&target)?;
                if self.entries[from].eligible() && self.entries[to].eligible() {
                    let mut pos = from;
                    while pos != to {
                        let next = if pos < to {
                            (pos + 1..=to).find(|&n| self.entries[n].eligible())
                        } else {
                            (to..pos).rev().find(|&n| self.entries[n].eligible())
                        }
                        .expect("eligible target");
                        self.entries.swap(pos, next);
                        pos = next;
                    }
                }
            }
            Input::Checked {
                key,
                downloaded,
                problem,
                seed,
            } => {
                let entry = self.ordinary(&key)?;
                if entry.run.is_some() {
                    return Err(Error::Busy);
                }
                entry.job.repair_file = None;
                entry.job.repair_downloaded = None;
                if problem.is_some() && entry.job.complete {
                    entry
                        .job
                        .last_known_downloaded
                        .get_or_insert(entry.job.downloaded);
                }
                entry.job.downloaded = downloaded;
                entry.job.complete = problem.is_none();
                entry.job.rechecking = false;
                if entry.job.complete {
                    entry.job.last_known_downloaded = None;
                }
                entry.job.intent = match problem {
                    Some(reason) => Intent::Failed(reason),
                    None if seed => Intent::Enabled,
                    None => Intent::Stopped,
                };
            }
            Input::CheckFailed { key, reason } => {
                let entry = self.ordinary(&key)?;
                if entry.run.is_some() {
                    return Err(Error::Busy);
                }
                entry.job.complete = false;
                entry.job.intent = Intent::Failed(reason);
            }
            Input::ResumeChecked(key) => {
                let entry = self.ordinary(&key)?;
                if entry.run.is_some()
                    || entry.job.complete
                    || entry.job.rechecking
                    || entry.job.repair_file.is_some()
                    || !matches!(entry.job.intent, Intent::Failed(_))
                {
                    return Err(Error::Invalid("expected a partial verification result"));
                }
                entry.forced = false;
                entry.job.last_known_downloaded = None;
                entry.job.intent = Intent::Enabled;
            }
            Input::Repair { key, file } => {
                let entry = self.ordinary(&key)?;
                if entry.run.is_some() {
                    return Err(Error::Busy);
                }
                let selected = &entry.torrent().files;
                if !selected.is_empty() && file.is_some_and(|id| !selected.contains(&id)) {
                    return Err(Error::Invalid("repair file is outside the selection"));
                }
                entry.job.repair_file = file;
                entry.job.rechecking = false;
                entry.job.last_known_downloaded = None;
                entry.forced = false;
                entry.job.repair_downloaded = file.map(|_| 0);
                entry.job.complete = false;
                if file.is_none() {
                    entry.job.downloaded = 0;
                }
                entry.job.intent = Intent::Enabled;
            }
            Input::Stop(key) => {
                let i = self.index(&key)?;
                self.entries[i].job.intent = Intent::Stopped;
            }
            Input::SetForced { key, enabled } => {
                let entry = self.ordinary(&key)?;
                // A context menu can outlive a completion or an explicit
                // stop request. Never revive a draining run or a seed.
                if entry.job.complete || entry.run.is_some_and(|run| run.stopping) {
                    return Ok(vec![]);
                }
                entry.forced = enabled;
                if enabled {
                    entry.job.intent = Intent::Enabled;
                }
            }
            Input::Resume(key) => {
                let i = self.index(&key)?;
                if self.entries[i].is_original() {
                    self.allow_original()?;
                }
                if self.entries[i].job.intent != Intent::Enabled {
                    let mut entry = self.entries.remove(i);
                    entry.job.intent = Intent::Enabled;
                    self.entries.push(entry);
                }
            }
            Input::Move(key, direction) => {
                let i = self.index(&key)?;
                if self.entries[i].eligible() {
                    let adjacent = match direction {
                        Direction::Up => (0..i).rev().find(|&j| self.entries[j].eligible()),
                        Direction::Down => {
                            (i + 1..self.entries.len()).find(|&j| self.entries[j].eligible())
                        }
                    };
                    if let Some(j) = adjacent {
                        self.entries.swap(i, j);
                    }
                }
            }
            Input::Forget(key) => {
                let i = self.index(&key)?;
                if self.entries[i].run.is_some() {
                    return Err(Error::Busy);
                }
                self.entries.remove(i);
            }
            Input::Configure(settings) => {
                settings.validate()?;
                self.settings = settings;
            }
            Input::Report(id, report) => {
                let Some(entry) = self.entries.iter_mut().find(|e| e.run_id() == Some(id)) else {
                    return Ok(vec![]); // Old run or duplicate acknowledgement.
                };
                let original = entry.is_original();
                let run = entry.run.as_mut().expect("matched an existing run");
                // A final checkpoint is valid only for a real termination.
                // A seed's counter was committed by the completion report.
                let report = if let Report::Interrupted {
                    downloaded,
                    failure,
                } = report
                {
                    if !run.stopping && failure.is_none() {
                        return Ok(vec![]);
                    }
                    if run.transfer == Transfer::Download && !entry.job.complete {
                        *entry.job.transfer_counter() = downloaded;
                    }
                    failure.map_or(Report::Stopped, Report::Failed)
                } else {
                    report
                };
                match report {
                    Report::Checking if !run.stopping => {
                        if original {
                            entry.job.clear_verification();
                        }
                        run.idle_since = Duration::from_secs(now);
                    }
                    Report::VerifiedIncomplete { .. } | Report::Completed { downloaded: 0 }
                        if original && !run.stopping =>
                    {
                        // This worker is still alive. Reconcile requests its
                        // release without ever switching to download mode.
                        let reason = "Исходные файлы раздачи не прошли проверку";
                        entry.job.intent = Intent::Failed(reason.into());
                    }
                    Report::Completed { .. } if original && run.stopping => return Ok(vec![]),
                    Report::VerifiedIncomplete { downloaded } if !run.stopping => {
                        entry.job.complete = false;
                        *entry.job.transfer_counter() = downloaded;
                        run.idle_since = Duration::from_secs(now);
                        // A former seed needs a download slot before it can
                        // connect to peers again. Reconcile will restart it.
                    }
                    Report::Stopped if run.stopping => entry.finish_run(),
                    Report::NeedsRecheck | Report::RecheckMismatch { .. }
                        if !original && (entry.job.complete || entry.job.rechecking) =>
                    {
                        let job = &mut entry.job;
                        job.last_known_downloaded.get_or_insert(job.downloaded);
                        job.complete = false;
                        job.downloaded = 0;
                        job.rechecking = true;
                        // The terminal report can be the last transaction of
                        // shutdown. Delay admission until a real scheduler tick.
                        if job.intent == Intent::Enabled {
                            job.intent = Intent::Failed(crate::RECHECK_PENDING.into());
                        }
                        if let Report::RecheckMismatch { downloaded } = report {
                            job.downloaded = downloaded;
                            if job.intent != Intent::Stopped {
                                job.intent = Intent::Failed(
                                    "Есть расхождения. Для докачки выберите «Восстановить»".into(),
                                );
                            }
                        }
                        entry.finish_run();
                    }
                    Report::Invalidated(reason) => {
                        if !original && entry.job.repair_file.is_none() && entry.job.downloaded > 0
                        {
                            entry
                                .job
                                .last_known_downloaded
                                .get_or_insert(entry.job.downloaded);
                        }
                        entry.job.complete = false;
                        *entry.job.transfer_counter() = 0;
                        // An explicit Stop takes priority, but it must not
                        // restore a stale completion flag or byte count.
                        if entry.job.intent != Intent::Stopped {
                            entry.job.intent = Intent::Failed(reason);
                        }
                        entry.finish_run();
                    }
                    Report::Failed(reason) => {
                        if !run.stopping {
                            entry.job.intent = Intent::Failed(reason);
                        }
                        entry.finish_run();
                    }
                    Report::Completed { downloaded } if entry.job.repair_file.is_some() => {
                        // Only a check of the original selection can complete the job.
                        entry.job.repair_downloaded = Some(downloaded);
                        if !run.stopping {
                            entry.job.intent = Intent::Stopped;
                        }
                    }
                    Report::Completed { downloaded } if !entry.job.complete => {
                        entry.job.complete = true;
                        entry.job.downloaded = downloaded;
                        let was_seed = std::mem::take(&mut entry.job.rechecking);
                        entry.job.last_known_downloaded = None;
                        // A racing completion must not undo the user's Stop.
                        if !self.settings.seed_after_completion && !was_seed {
                            entry.job.intent = Intent::Stopped;
                        } else if entry.job.intent != Intent::Stopped {
                            entry.job.intent = Intent::Enabled;
                            if !run.stopping {
                                run.transfer = Transfer::Seed;
                            }
                        }
                    }
                    // Duplicate completion, unsolicited acknowledgement or
                    // progress (handled separately by Queue::apply).
                    _ => return Ok(vec![]),
                }
            }
            Input::Tick => {
                for entry in &mut self.entries {
                    if !entry.is_original()
                        && entry.job.rechecking
                        && entry.run.is_none()
                        && matches!(&entry.job.intent, Intent::Failed(s) if s == crate::RECHECK_PENDING)
                    {
                        entry.job.intent = Intent::Enabled;
                    }
                }
            }
        }

        self.release_retries(now);
        if check_stalls && self.settings.smart_queue {
            self.defer_idle(now);
        }
        Ok(self.reconcile(now))
    }

    fn release_retries(&mut self, now: u64) {
        let due = |entry: &Entry| entry.due(now, self.settings.smart_queue);
        if self.entries.iter().any(due) {
            // Stable partition: a retry joins the tail, never preempts a
            // healthy transfer that started during its cooldown.
            self.entries.sort_by_key(due);
            for entry in self.entries.iter_mut().rev().take_while(|e| due(e)) {
                entry.job.intent = Intent::Enabled;
            }
        }
    }

    fn defer_idle(&mut self, now: u64) {
        let limit = self.limit();
        let mut replacements = self
            .entries
            .iter()
            .filter(|e| e.eligible())
            .count()
            .saturating_sub(limit);
        if replacements == 0
            || self
                .entries
                .iter()
                .any(|e| !e.is_original() && e.run.is_some_and(|r| r.stopping))
        {
            return;
        }
        let idle = Duration::from_secs(self.settings.idle_secs.get().into());
        let current = Duration::from_secs(now);
        let retry = now.saturating_add(u64::from(self.settings.retry_secs.get()));
        // Rotate at most one stalled run per actual waiting replacement.
        for entry in self.entries.iter_mut().filter(|e| e.eligible()).take(limit) {
            if let Some(run) = entry.run
                && current.saturating_sub(run.idle_since) >= idle
            {
                entry.job.intent = Intent::RetryAt(retry);
                replacements -= 1;
                if replacements == 0 {
                    break;
                }
            }
        }
    }

    fn reconcile(&mut self, now: u64) -> Vec<Effect> {
        let mut effects = vec![];
        let mut starts = vec![];
        let mut remaining = self.limit();
        let mut stopping_download = false;
        for (index, entry) in self.entries.iter_mut().enumerate() {
            let original = entry.is_original();
            if original {
                if !self.settings.can_seed_originals() && entry.job.intent == Intent::Enabled {
                    // Restoring the previous settings must not grant fresh consent.
                    entry.job.intent = Intent::Stopped;
                }
                if entry.run.is_none() || entry.job.intent != Intent::Enabled {
                    entry.job.clear_verification();
                }
            }
            // Stop, failure and completion all end the exception, including
            // transitions that leave a worker draining or switch to seeding.
            entry.forced &= entry.job.intent == Intent::Enabled && !entry.job.complete;
            let wanted = match entry.job.intent {
                Intent::Enabled if original || entry.job.complete || entry.job.rechecking => {
                    Some(Transfer::Seed)
                }
                Intent::Enabled if entry.forced => Some(Transfer::Download),
                Intent::Enabled if remaining > 0 => {
                    remaining -= 1;
                    Some(Transfer::Download)
                }
                _ => None,
            };
            if let Some(run) = &mut entry.run {
                if !run.stopping && Some(run.transfer) != wanted {
                    run.stopping = true;
                    effects.push(Effect::Stop { run: run.id });
                }
                stopping_download |= run.stopping && run.transfer == Transfer::Download;
            } else if let Some(transfer) = wanted {
                starts.push((index, transfer));
            }
        }

        for (index, transfer) in starts {
            // A stop request doesn't release a slot. Wait for the backend
            // to drain pending writes and acknowledge all outgoing downloads.
            if stopping_download && transfer == Transfer::Download {
                continue;
            }
            let entry = &mut self.entries[index];
            self.sequence += 1;
            let id = RunId {
                session: self.session,
                sequence: self.sequence,
            };
            entry.run = Some(Run {
                id,
                transfer,
                upload_base: entry.job.uploaded,
                uploaded: 0,
                idle_since: Duration::from_secs(now),
                stopping: false,
            });
            effects.push(Effect::Start {
                run: id,
                torrent: entry.job.torrent.clone(),
                transfer,
            });
        }
        effects
    }
}
