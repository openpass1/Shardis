//! Queue, preferences and local session state for Shardis.
//!
//! The application owns one [Queue]. Feed it user commands, backend reports
//! and periodic [Input::Tick]s. Execute the returned [Effect]s in order.
//! There is no network, system clock or async runtime in the scheduler.

mod model;
mod scheduler;
mod store;

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    time::Duration,
};

pub use model::*;
use scheduler::State;
use store::Store;

/// Outcome of the last profile session, independent of bitmap availability.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionOutcome {
    /// A new profile or an older client without session markers.
    Untracked,
    /// Started, but never reached the final durable transaction.
    Interrupted,
    /// All required writes, file flushes and the queue commit succeeded.
    Clean,
    /// Abnormal exit with a successful best-effort queue commit.
    Failed,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("duplicate torrent key")]
    Duplicate,
    #[error("unknown torrent key")]
    NotFound,
    #[error("stop the transfer before forgetting it")]
    Busy,
    #[error("invalid configuration or torrent: {0}")]
    Invalid(&'static str),
    #[error("unsupported session schema version {0}")]
    Schema(i64),
    #[error("SQLite: {0}")]
    Storage(#[from] rusqlite::Error),
    #[error("invalid session data: {0}")]
    Data(#[from] serde_json::Error),
}

/// Single writer. A database belongs to one open queue at a time.
/// Backend workers must not outlive their owning session.
pub struct Queue {
    state: State,
    store: Store,
    shardis_checkpoints: HashMap<String, Vec<u8>>,
}

impl Queue {
    /// Restore settings and the ordered queue before allowing any transfers.
    /// Send a tick once the backend is ready to accept new runs.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let (store, state, shardis_checkpoints) = Store::open(path.as_ref())?;
        Ok(Self {
            state,
            store,
            shardis_checkpoints,
        })
    }

    /// Separate read-only import proofs from writable piece maps.
    pub fn import_checkpoint_key(key: &str) -> String {
        format!("import/v1/{key}")
    }

    /// Take the previous session's opaque snapshots once at startup.
    /// The engine must validate them against the actual files before use.
    pub fn take_shardis_checkpoints(&mut self) -> HashMap<String, Vec<u8>> {
        let mut pending = std::mem::take(&mut self.shardis_checkpoints);
        // A key can be forgotten and added as an original before this call.
        for entry in self.entries().iter().filter(|e| e.is_original()) {
            pending.remove(&entry.torrent().key);
        }
        pending
    }

    pub fn previous_session(&self) -> SessionOutcome {
        self.store.previous.outcome
    }

    /// A previous writer could have stopped between the disk and SQLite
    /// commits. The byte counter is informational, never a proof of content.
    pub fn interrupted_writer(&self, key: &str) -> bool {
        self.store.previous.writers.contains(key)
    }

    /// Persist only the proof of a finalized seed. An interrupted writer's
    /// checkpoint can only be published by the clean shutdown path below.
    pub fn save_seed_proof(&mut self, run: RunId, data: &[u8]) -> Result<bool, Error> {
        self.store.ensure_open()?;
        if self.state.settings.engine != EngineKind::Shardis {
            return Ok(false);
        }
        let entry = self
            .state
            .entries
            .iter()
            .find(|e| e.run_id() == Some(run))
            .ok_or(Error::NotFound)?;
        if entry.repair_file().is_some() || entry.status() == Status::Stopping {
            return Ok(false);
        }
        let key = if entry.is_original() {
            Self::import_checkpoint_key(&entry.torrent().key)
        } else {
            entry.torrent().key.clone()
        };
        self.store
            .save_seed_proof(self.state.session, &entry.torrent().key, &key, data)
    }

    /// Save as the last step of a clean shutdown, after flushing all files.
    /// Only current Shardis jobs fit for the next session are retained, in
    /// queue order, up to 4 MiB per snapshot and 32 MiB for the whole queue.
    pub fn save_shardis_checkpoints(
        &mut self,
        checkpoints: &HashMap<String, Vec<u8>>,
    ) -> Result<(), Error> {
        self.finish_session(0, [], checkpoints, true).map(|_| ())
    }

    /// Final reports, upload totals, intent, resume proofs and the session
    /// outcome commit together. Never publish effects while shutting down.
    /// Retry after an error with the same reports. On success no more
    /// transfers may be started in this session. Returns the saved map keys.
    pub fn finish_session(
        &mut self,
        now: u64,
        pending: impl IntoIterator<Item = Input>,
        checkpoints: &HashMap<String, Vec<u8>>,
        clean: bool,
    ) -> Result<HashSet<String>, Error> {
        self.store.ensure_open()?;
        let mut next = self.state.clone();
        for input in pending {
            if let Input::Report(run, Report::Progress { downloaded }) = input {
                if let Some((index, entry)) = next.progress(run, downloaded, now) {
                    next.entries[index] = entry;
                }
            } else {
                next.step(now, input)?;
            }
        }
        for entry in &mut next.entries {
            entry.job.uploaded = entry.uploaded();
            entry.run = None;
            entry.forced = false;
        }
        let saved = self
            .store
            .finish_session(&self.state, &next, checkpoints, clean)?;
        self.state = next;
        Ok(saved)
    }

    pub fn settings(&self) -> &Settings {
        &self.state.settings
    }

    /// Priority order. Display sorting should be applied to a separate view.
    pub fn entries(&self) -> &[Entry] {
        &self.state.entries
    }

    /// A valid new block keeps a slow transfer alive before a full piece can
    /// be verified. No persistent byte counter changes until verification.
    pub fn note_activity(&mut self, now: u64, id: RunId) {
        if let Some(run) = self.active_download(id) {
            run.idle_since = Duration::from_secs(now);
        }
    }

    /// Exclude only time spent ready to send a request but waiting on a
    /// local rate limit. Report each interval once. Unlike note_activity
    /// this preserves any prior idle time and never updates byte counters.
    pub fn discount_rate_wait(&mut self, now: u64, id: RunId, waited: Duration) {
        if let Some(run) = self.active_download(id) {
            // A progress report may already have reset this timer on the
            // same tick. Never apply an old wait to a future idle interval.
            let elapsed = Duration::from_secs(now).saturating_sub(run.idle_since);
            run.idle_since += waited.min(elapsed);
        }
    }

    fn active_download(&mut self, id: RunId) -> Option<&mut Run> {
        self.run_mut(id)
            .filter(|r| !r.stopping && r.transfer == Transfer::Download)
    }

    fn run_mut(&mut self, id: RunId) -> Option<&mut Run> {
        self.state
            .entries
            .iter_mut()
            .filter_map(|e| e.run.as_mut())
            .find(|r| r.id == id)
    }

    /// Absolute payload sent by this run, including its final sample after
    /// Stop. Ignore stale samples and keep download idle timers independent.
    pub fn note_uploaded(&mut self, id: RunId, bytes: u64) {
        if let Some(run) = self.run_mut(id) {
            run.uploaded = run.uploaded.max(bytes);
        }
    }

    /// Batch periodic and shutdown checkpoints. Terminal reports already
    /// commit this counter together with the rest of the job.
    pub fn flush_uploads(&mut self) -> Result<(), Error> {
        self.store.ensure_open()?;
        let dirty = |entry: &Entry| entry.uploaded() > entry.job.uploaded;
        if !self.entries().iter().any(dirty) {
            return Ok(());
        }
        let mut next = self.state.clone();
        for entry in &mut next.entries {
            entry.job.uploaded = entry.uploaded();
        }
        self.store.save(&self.state, &next, &[])?;
        self.state = next;
        Ok(())
    }

    /// `now` is Unix time in seconds. Use one clock for ticks and reports.
    /// Backend effects are published only after the state change commits.
    /// A failed write leaves the old state intact, so the input can be retried.
    pub fn apply(&mut self, now: u64, input: Input) -> Result<Vec<Effect>, Error> {
        self.store.ensure_open()?;
        // The frequent path only touches the reporting task, not the whole queue.
        if let Input::Report(run, Report::Progress { downloaded }) = input {
            if let Some((index, entry)) = self.state.progress(run, downloaded, now) {
                self.store.save_progress(index, &entry.job)?;
                self.state.entries[index] = entry;
            }
            return Ok(vec![]);
        }

        let mut next = self.state.clone();
        // An explicit resume can authorize repair of a stopped seed.
        // Automatic seed starts remain read-only, even after a crash.
        let resume = match &input {
            Input::Resume(key) => Some(key.clone()),
            _ => None,
        };
        let effects = next.step(now, input)?;
        let writers: Vec<_> = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Start {
                    torrent, transfer, ..
                } if torrent.original.is_none()
                    && (*transfer == Transfer::Download
                        || resume.as_ref() == Some(&torrent.key)) =>
                {
                    Some(torrent.key.as_str())
                }
                _ => None,
            })
            .collect();
        self.store.save(&self.state, &next, &writers)?;
        self.state = next;
        Ok(effects)
    }
}
