mod backend;
mod checkpoint;
use backend::{Backend, Running};
pub use backend::{Peer, Phase, Snapshot, Sources};
mod finish;
mod integrity;
mod magnet;
pub use magnet::PublicLookup;
mod original;
pub use original::{CheckedOriginal, OriginalContext};
mod policy;
mod reconnect;
pub use policy::Rules;
mod removal;
pub use removal::{PurgePlan, PurgeScope};
mod resume;
mod shardis;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Instant, SystemTime},
};

use anyhow::{Context, Result, ensure};
use librqbit::{ManagedTorrent, Session};
use stratum_core::{Effect, EngineKind, Input, Queue, Report, RunId, Status, Torrent, Transfer};

use crate::{
    files::{self, Plan},
    metainfo::{Meta, Preview, cache_binding},
};

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn bps(rate: Option<NonZeroU32>) -> Option<NonZeroU32> {
    rate.and_then(|n| NonZeroU32::new(n.get().saturating_mul(1024)))
}

#[derive(PartialEq, Eq, Clone, Copy)]
struct Limits {
    download: Option<NonZeroU32>,
    upload: Option<NonZeroU32>,
}

struct Active {
    handle: Running,
    volume: files::volumes::Volume,
    // Retain an invalidation across an interrupted stop/join.
    invalidated: Option<String>,
    latest: Option<Snapshot>,
    finishing: Option<finish::Job>,
    ssd: bool,
    handles: crate::handles::Handles,
}

#[derive(Clone)]
enum Failure {
    Transfer(String),
    Invalidated(String),
}

impl Failure {
    fn message(&self) -> &str {
        match self {
            Self::Transfer(message) | Self::Invalidated(message) => message,
        }
    }
}

#[derive(Default)]
struct FinalState {
    lost_seed_proof: bool,
    verified: Option<u64>,
    failure: Option<Failure>,
}

#[derive(Default)]
struct Shutdown {
    started: bool,
    abnormal: bool,
    committed: bool,
    flush_error: Option<String>,
    terminating: HashSet<RunId>,
}

impl Shutdown {
    fn result(&self) -> Result<()> {
        if let Some(message) = &self.flush_error {
            anyhow::bail!("{message}");
        }
        Ok(())
    }
}

fn terminal(verified: Option<u64>, failure: Option<String>) -> Report {
    match verified {
        Some(downloaded) => Report::Interrupted {
            downloaded,
            failure,
        },
        None => failure.map_or(Report::Stopped, Report::Failed),
    }
}

/// Queue worker spans in one tick, plus separate background file timings.
#[derive(Default, serde::Serialize)]
pub struct TickMicros {
    // Recorder reports counts outside tick_us, including sub-microsecond jobs.
    #[serde(skip)]
    pub final_passes: u32,
    #[serde(skip)]
    pub finish_failures: u32,
    #[serde(skip)]
    pub invalidated_sources: u32,
    finish_files: u128,
    // Sum across workers. Can overlap queue time and other file operations.
    finish_worker: u128,
    // Final Shardis handoff. These two spans can overlap a partial pass.
    finish_ready: u128,
    finish_submit: u128,
    // For every successful pass, including early releases of individual files.
    finish_dispatch: u128,
    finish_recheck: u128,
    finish_pickup: u128,
    // Subset of queue_apply used by the final completion reports.
    finish_report: u128,
    queue_apply: u128,
    start_transfer: u128,
}

pub struct Engine {
    pub queue: Queue,
    backend: Backend,
    lookups: magnet::Lookups,
    limits: Option<Limits>,
    default_ssd: bool,
    pub meta: HashMap<String, Arc<Meta>>,
    active: HashMap<RunId, Active>,
    finishes: finish::Pool,
    paused: Option<resume::Paused>,
    checkpoints: shardis::Checkpoints,
    integrity: integrity::Integrity,
    pub log: VecDeque<String>,
    swarms: crate::swarm::Swarms,
    peers: HashMap<String, Vec<SocketAddr>>,
    policies: HashMap<String, policy::Policy>,
    seeding_since: HashMap<RunId, policy::SeedClock>,
    cache: PathBuf,
    pending: VecDeque<Input>,
    shutdown: Shutdown,
    measuring: Option<TickMicros>,
    last_upload_save: Instant,
}

impl Engine {
    /// Choose a single owner at startup. A preference edit only takes effect
    /// after closing the previous session and rechecking the files on disk.
    pub async fn open(queue: Queue, profile: &Path) -> Result<Self> {
        let backend = Backend::open(queue.settings().engine, profile, false).await?;
        let mut engine = Self::with_backend(queue, backend, profile.join("torrents"))?;
        engine.lookups.scope = shardis_engine::network::Scope::Public;
        Ok(engine)
    }

    /// Inject an existing librqbit session for local test swarms.
    pub fn new(queue: Queue, session: Arc<Session>, cache: PathBuf) -> Self {
        Self::with_backend(queue, Backend::Rqbit(session), cache)
            .expect("librqbit rate setters are infallible")
    }

    fn with_backend(mut queue: Queue, backend: Backend, cache: PathBuf) -> Result<Self> {
        let meta = queue
            .entries()
            .iter()
            .filter_map(|e| {
                files::check_source(e.torrent(), &cache).ok()?;
                let (m, _) = Meta::load(e.torrent()).ok()?;
                Some((m.key.clone(), Arc::new(m)))
            })
            .collect();
        let mut engine = Self {
            checkpoints: shardis::Checkpoints::new(
                &mut queue,
                matches!(backend, Backend::Shardis(_)),
            ),
            default_ssd: Self::default_ssd(&queue),
            queue,
            finishes: finish::Pool::new(&backend),
            backend,
            lookups: magnet::Lookups::local(),
            limits: None,
            cache,
            meta,
            active: HashMap::new(),
            paused: None,
            integrity: integrity::Integrity::default(),
            swarms: crate::swarm::Swarms::new(),
            peers: HashMap::new(),
            policies: HashMap::new(),
            seeding_since: HashMap::new(),
            pending: VecDeque::new(),
            shutdown: Shutdown::default(),
            measuring: None,
            last_upload_save: Instant::now(),
            log: VecDeque::new(),
        };
        let resume_capability = match engine.running_engine() {
            EngineKind::Shardis => "verified_file_proofs",
            EngineKind::Rqbit => "rqbit_full_scan",
            EngineKind::Libtorrent => "libtorrent_full_scan",
        };
        crate::recheck::event("", "resume_support", resume_capability, None, 0, None);
        engine.restore_checks();
        engine.load_policies();
        engine.sync_dht();
        engine.sync_limits()?;
        Ok(engine)
    }

    pub fn running_engine(&self) -> EngineKind {
        match self.backend {
            Backend::Shardis(_) => EngineKind::Shardis,
            Backend::Rqbit(_) => EngineKind::Rqbit,
            Backend::Libtorrent(_) => EngineKind::Libtorrent,
        }
    }

    fn default_ssd(queue: &Queue) -> bool {
        queue
            .settings()
            .default_directory
            .as_deref()
            .is_some_and(|path| crate::drive::is_ssd(Path::new(path)))
    }

    pub fn upload_limit_bps(&self) -> Option<NonZeroU32> {
        self.limits.and_then(|l| l.upload)
    }

    fn invalidate_lookups(&mut self) {
        // An old future may not have started yet. Never let it use a
        // decision made before the queue learned a new identity.
        self.lookups.revoke();
        self.lookups.set_enabled(self.queue.settings().shardis_dht);
    }

    fn sync_dht(&mut self) {
        self.lookups.set_enabled(self.queue.settings().shardis_dht);
        if let Backend::Shardis(session) = &mut self.backend {
            let settings = self.queue.settings();
            session.set_dht(settings.shardis_dht);
            session.set_ports(settings.shardis_port, settings.shardis_port_mapping);
        }
    }

    fn sync_limits(&mut self) -> Result<()> {
        // Both uploads from incomplete files and seeds consume the same
        // session budget. Prefer the slowest active volume in automatic mode.
        let all_ssd = crate::drive::all_ssd(self.default_ssd, self.active.values().map(|a| a.ssd));
        let settings = self.queue.settings();
        let limits = Limits {
            download: bps(settings.download_kib_per_sec),
            upload: settings.upload.bytes_per_second(all_ssd),
        };
        if self.limits != Some(limits) {
            self.backend.limits(limits.download, limits.upload)?;
            self.limits = Some(limits);
        }
        Ok(())
    }

    /// An abnormal service exit still has to drain the workers and queue.
    /// Only a clean exit can publish a new set of resume maps.
    pub async fn shutdown_after_error(&mut self) -> Result<()> {
        self.shutdown.abnormal = true;
        self.checkpoints.disable();
        self.shutdown().await
    }

    pub async fn shutdown(&mut self) -> Result<()> {
        if self.shutdown.committed {
            return self.shutdown.result();
        }
        if !self.shutdown.started {
            self.shutdown.started = true;
            self.lookups.revoke();
            if !self.shutdown.abnormal {
                self.pending.extend(self.integrity.interrupted_checks());
            }
            // Notify every worker before waiting for any joins. Preserve
            // this distinction if the shutdown future is interrupted.
            for (&run, active) in &self.active {
                if let Running::Shardis(task) = &active.handle {
                    let failed = task.failure().is_some();
                    if task.cancel() || failed {
                        self.shutdown.terminating.insert(run);
                    }
                }
            }
        }
        self.integrity.shutdown().await;
        let mut stop_error = None;
        for run in self.active.keys().copied().collect::<Vec<_>>() {
            self.release_event(run, "exit");
            let terminating = self.shutdown.terminating.contains(&run);
            let last = match self.release(run, !terminating).await {
                Ok(last) => last,
                Err(error) => {
                    self.release_event(run, "stop_failed");
                    stop_error.get_or_insert(error);
                    continue;
                }
            };
            if let Some(Failure::Invalidated(reason)) = last.failure {
                let report = self.released_error(run, reason, last.lost_seed_proof);
                self.pending.push_back(Input::Report(run, report));
            } else if terminating && let Some(Failure::Transfer(reason)) = last.failure {
                let report = terminal(last.verified, Some(reason));
                self.pending.push_back(Input::Report(run, report));
            } else if let Some(downloaded) = last.verified
                && let Some(entry) = self
                    .queue
                    .entries()
                    .iter()
                    .find(|e| e.run_id() == Some(run))
                && entry.status() == Status::Downloading
                && (entry.transfer_downloaded() != downloaded || !self.pending.is_empty())
            {
                // A recheck may have found less than the saved byte count.
                // A pending recheck can also lower it before this report
                // is applied, even if it still looks current here.
                let report = if downloaded < entry.transfer_downloaded() {
                    Report::VerifiedIncomplete { downloaded }
                } else {
                    Report::Progress { downloaded }
                };
                self.pending.push_back(Input::Report(run, report));
            }
        }
        if let Err(error) = self.discard_paused(None).await {
            stop_error.get_or_insert(error);
        }
        if let Backend::Rqbit(s) = &self.backend {
            s.stop().await;
        }
        if let Some(error) = stop_error {
            crate::recheck::event("", "shutdown", "stop_failed", None, 0, None);
            return Err(error);
        }
        let flushed = self.shutdown.flush_error.is_none();
        crate::recheck::event(
            "",
            "shutdown",
            if flushed {
                "files_flushed"
            } else {
                "flush_failed"
            },
            None,
            0,
            None,
        );
        // Keep pending reports until the transaction commits. Shutdown
        // never executes the scheduler's newly admitted work.
        let clean = flushed && !self.shutdown.abnormal;
        if let Err(error) = self.checkpoints.save(&mut self.queue, &self.pending, clean) {
            crate::recheck::event("", "shutdown", "save_failed", None, 0, None);
            anyhow::bail!(crate::tr_format!(
                "Не удалось сохранить очередь и состояние сеанса в SQLite · {error}",
                "Could not save the queue and session state in SQLite · {error}"
            ));
        }
        self.pending.clear();
        self.shutdown.committed = true;
        crate::recheck::event("", "shutdown", "queue_saved", None, 0, None);
        crate::recheck::event(
            "",
            "shutdown",
            if clean {
                "session_clean"
            } else {
                "session_failed"
            },
            None,
            0,
            None,
        );
        self.shutdown.result()
    }

    pub fn record(&mut self, message: String) {
        self.log.push_front(message);
        self.log.truncate(100);
    }

    fn occupied(&self, except: &str) -> Result<HashSet<String>> {
        let mut names = HashSet::new();
        for entry in self.queue.entries() {
            let t = entry.torrent();
            if t.key == except {
                continue;
            }
            if t.original.is_some() {
                files::mark_busy(&mut names, t, None)?;
            } else if let Some(meta) = self.meta.get(&t.key) {
                names.extend(files::names(t, meta)?);
            }
        }
        Ok(names)
    }

    // v2 has a 20-byte wire prefix. A hybrid also has an independent v1
    // info hash. Neither swarm ID can belong to another job in this queue.
    fn check_identity(&self, key: &str, btih: Option<&str>, existing: bool) -> Result<()> {
        let wire = key.get(..40).unwrap_or(key);
        for entry in self.queue.entries() {
            let other = entry.torrent();
            if existing && other.key == key {
                continue;
            }
            let prefix = other.key.get(..40).unwrap_or(&other.key);
            let alias = cache_binding(other).and_then(|binding| binding.btih);
            let conflict = |id: &str| {
                prefix.eq_ignore_ascii_case(id)
                    || alias.is_some_and(|hash| hash.eq_ignore_ascii_case(id))
            };
            ensure!(
                !conflict(wire) && !btih.is_some_and(conflict),
                crate::i18n::text("Торрент уже в списке")
            );
        }
        Ok(())
    }

    fn ensure_new(&self, preview: &Preview) -> Result<()> {
        let btih = preview
            .hybrid_btih
            .map(|hash| data_encoding::HEXLOWER.encode(&hash));
        self.check_identity(&preview.meta.key, btih.as_deref(), false)
    }

    pub fn plan(
        &self,
        preview: &Preview,
        parent: &Path,
        ids: Vec<u32>,
        subfolder: bool,
    ) -> Result<Plan> {
        self.ensure_new(preview)?;
        Plan::new(
            preview,
            &self.cache,
            parent,
            ids,
            subfolder,
            &self.occupied("")?,
        )
    }

    pub async fn commit(&mut self, preview: &Preview, plan: Plan) -> Result<()> {
        self.drain().await?;
        let key = &preview.meta.key;
        self.ensure_new(preview)?;
        ensure!(
            &plan.torrent.key == key,
            crate::i18n::text("Список изменился, повторите добавление")
        );
        ensure!(
            self.backend.validate(
                &preview.meta,
                &preview.bytes,
                crate::metainfo::Admission::New
            )? == preview.hybrid_btih,
            crate::i18n::text("Изменился хеш v1 гибридной раздачи")
        );
        self.checkpoints.take(key);
        self.protect_originals(&plan.torrent, &preview.meta)?;
        let mut reserved = plan.reserve(preview, &self.cache)?;
        let effects = self.queue.apply(
            now(),
            Input::AddAt {
                torrent: plan.torrent,
                parent: plan.parent,
                subfolder: plan.subfolder,
            },
        )?;
        reserved.committed = true;
        self.invalidate_lookups();
        self.default_ssd = Self::default_ssd(&self.queue);
        self.meta.insert(key.clone(), preview.meta.clone());
        self.import_hints(preview);
        if !preview.meta.private {
            self.peers.insert(key.clone(), preview.peers.clone());
        }
        self.effects(effects).await?;
        self.drain().await
    }

    #[cfg(test)]
    async fn add(&mut self, preview: &Preview, parent: &Path, ids: Vec<u32>) -> Result<()> {
        let plan = self.plan(preview, parent, ids, preview.meta.multi)?;
        ensure!(
            plan.conflicts(&preview.meta).is_empty(),
            crate::i18n::text("Требуется подтверждение")
        );
        self.commit(preview, plan).await
    }

    pub fn handle(&self, run: RunId) -> Option<&Arc<ManagedTorrent>> {
        match &self.active.get(&run)?.handle {
            Running::Rqbit(_, h) => Some(h),
            Running::Libtorrent(_) | Running::Shardis(_) => None,
        }
    }

    pub fn snapshot(&self, run: RunId) -> Option<&Snapshot> {
        self.active.get(&run)?.latest.as_ref()
    }

    pub fn pieces(&self, run: RunId) -> Result<Vec<bool>> {
        self.active
            .get(&run)
            .context(crate::i18n::text("Передача остановлена"))?
            .handle
            .pieces()
    }

    pub fn connected_peers(&self, run: RunId) -> Result<Vec<Peer>> {
        self.active
            .get(&run)
            .context(crate::i18n::text("Передача остановлена"))?
            .handle
            .peers()
    }

    async fn start(&mut self, t: &Torrent, repair: Option<u32>, seed: bool) -> Result<Active> {
        // Consume before opening or changing any file. Failed launches and
        // alternate repair scopes must never leave an old map for a retry.
        let checkpoint = self.checkpoints.take(&t.key).filter(|_| repair.is_none());
        if t.original.is_some() {
            self.allow_original()?;
            ensure!(
                repair.is_none(),
                crate::i18n::text("Восстановление оригинала запрещено")
            );
        }
        files::check_source(t, &self.cache)?;
        let (meta, bytes) = Meta::load(t)?;
        let volume = files::volumes::bound(t)?;
        self.check_identity(
            &t.key,
            cache_binding(t).and_then(|binding| binding.btih),
            true,
        )?;
        self.backend.check_format(&meta)?;
        if t.original.is_none() {
            self.protect_originals(t, &meta)?;
            if !seed {
                let files = if repair.is_some() {
                    repair.as_slice()
                } else {
                    &t.files
                };
                files::volumes::check_space(t, &meta, files, 0)?;
            }
        }
        if let Some(active) = self.resume_paused(t, &meta, repair).await? {
            self.meta.insert(t.key.clone(), Arc::new(meta));
            return Ok(active);
        }
        let mut scope;
        let t = if let Some(id) = repair {
            ensure!(
                files::selected(&t.files, id) && meta.files.iter().any(|f| f.id == id),
                crate::i18n::text("Неверный файл для восстановления")
            );
            scope = t.clone();
            scope.files = vec![id];
            &scope
        } else {
            t
        };
        let ssd = crate::drive::is_ssd(files::output(t)?);
        let mut peers = self.peers.get(&t.key).cloned().unwrap_or_default();
        let policy = self.policies.get(&t.key).cloned().unwrap_or_default();
        if !meta.private && self.lookups.scope == shardis_engine::network::Scope::Public {
            peers = policy.initial_peers(now(), &peers);
        }
        if let Backend::Shardis(session) = &mut self.backend {
            session.next_policy = policy;
        }
        let (handle, handles) = self
            .backend
            .start(
                t,
                &meta,
                bytes,
                &peers,
                checkpoint,
                seed.then(|| self.integrity.protected.contains(&t.key)),
            )
            .await?;
        if seed && let Running::Shardis(task) = &handle {
            task.protect_seed()?;
        }
        if let Running::Shardis(task) = &handle
            && task.restored > 0
        {
            self.record(crate::tr_format!(
                "Быстрое продолжение · {} · подтверждено частей {}",
                "Fast resume · {} · Verified pieces — {}",
                meta.name,
                task.restored
            ));
        }
        self.meta.insert(t.key.clone(), Arc::new(meta));
        Ok(Active {
            handle,
            volume,
            invalidated: None,
            handles,
            latest: None,
            finishing: None,
            ssd,
        })
    }

    async fn release(&mut self, run: RunId, checkpoint: bool) -> Result<FinalState> {
        self.seeding_since.remove(&run);
        self.cache_useful(run);
        let Some(active) = self.active.get_mut(&run) else {
            return Ok(FinalState::default());
        };
        if active.finishing.is_some()
            && let Running::Shardis(task) = &active.handle
        {
            // Stop network traffic before waiting on a slow flush.
            task.cancel();
        }
        active.drain_finish().await;
        let active = &self.active[&run];
        // The integrated backends remove the torrent on stop. Their last
        // available verified counters must be sampled before that boundary.
        let rqbit_live = self.handle(run).and_then(|handle| handle.live());
        let counters = match &active.handle {
            Running::Shardis(_) => checkpoint::Counters::default(),
            handle => self.integrated_checkpoint(run, handle),
        };
        if counters.uploaded != 0 {
            self.queue.note_uploaded(run, counters.uploaded);
        }
        active.handle.stop().await?;
        if let Some(live) = rqbit_live {
            self.queue.note_uploaded(run, live.get_uploaded_bytes());
        }
        if let (Backend::Shardis(session), Running::Shardis(task)) =
            (&mut self.backend, &active.handle)
        {
            // The final send may have completed while Stop was joining the
            // workers. The counter remains readable even after invalidation.
            self.queue.note_uploaded(run, task.uploaded_bytes());
            session.remember_quarantine(task);
        }
        // The disk worker may already have finished the last piece before
        // the next tick. Do not checkpoint bytes from a changed release.
        // A restored librqbit run already has released files even before
        // its first poll. A fresh run has none to check at that point.
        // A quiet Shardis seed may have lost a released file without any
        // new peer asking for it. Never persist its old completion on Stop.
        let check_released = matches!(active.handle, Running::Shardis(_))
            || match active.latest.as_ref() {
                Some(s) => s.phase != Phase::Checking && !s.finished,
                None => true,
            };
        let entry = self
            .queue
            .entries()
            .iter()
            .find(|e| e.run_id() == Some(run));
        let flush = active.handles.flush_writers();
        let reason = match &flush {
            Ok(true) => "files_flushed",
            Ok(false) => "no_open_writers",
            Err(_) => "flush_failed",
        };
        if let Some(entry) = entry {
            crate::recheck::event(&entry.torrent().key, "release", reason, None, 0, None);
        }
        let flush_error = flush.err().map(|error| {
            let message = crate::tr_format!(
                "Не удалось записать изменения файлов на диск · {error}",
                "Could not flush file changes to disk · {error}"
            );
            if self.shutdown.started {
                self.shutdown.flush_error.get_or_insert(message.clone());
            }
            message
        });
        // A former seed can finish its local scan just before Stop or exit,
        // before a scheduler tick publishes VerifiedIncomplete.
        let incomplete = match &active.handle {
            Running::Shardis(task) => task
                .snapshot()
                .is_ok_and(|s| s.phase == Phase::Ready && !s.finished),
            _ => counters.incomplete,
        };
        let changed = if incomplete && entry.is_some_and(|e| e.complete()) {
            Some(anyhow::anyhow!(crate::i18n::text(
                "Повторная проверка обнаружила неполную раздачу"
            )))
        } else if check_released {
            active.handles.validate_released().err()
        } else {
            None
        };
        // Only after all writes and uploads have stopped, while the file
        // owner can still flush its own writers and prove file identity.
        // A quiet seed may have lost just one NTFS proof. seal_available
        // independently certifies every remaining file. Never reuse a
        // snapshot from a failed writer, reader or upload worker.
        let salvage = entry.is_some_and(|e| e.complete() && e.torrent().original.is_none())
            && changed.is_some()
            && !incomplete;
        if checkpoint
            && flush_error.is_none()
            && active.invalidated.is_none()
            && (changed.is_none() || salvage)
            && let Running::Shardis(task) = &active.handle
            && entry.is_some_and(|e| e.repair_file().is_none())
        {
            self.checkpoints.remember(task);
        }
        active.handles.close();
        let mut last = match &active.handle {
            Running::Shardis(task) => FinalState {
                lost_seed_proof: false,
                verified: task.last_verified(),
                failure: task.failure(),
            },
            _ => FinalState {
                lost_seed_proof: false,
                verified: counters.verified,
                failure: None,
            },
        };
        let lost_seed_proof = changed.is_some()
            && entry.is_some_and(|e| e.complete() && e.torrent().original.is_none());
        if let Some(entry) = entry
            && self.integrity.protected.remove(&entry.torrent().key)
            && let Some(Failure::Transfer(reason)) = &last.failure
        {
            // An unreadable seed was never confirmed, even if shutdown
            // preempted the scheduler before it observed the failure.
            last.failure = Some(Failure::Invalidated(reason.clone()));
        }
        let invalidated = self
            .active
            .remove(&run)
            .and_then(|a| a.invalidated)
            .or(flush_error);
        // The upload worker can report a source failure before the final
        // check notices the same edit. Preserve the original diagnostic.
        if !matches!(last.failure, Some(Failure::Invalidated(_)))
            && let Some(reason) = invalidated.or_else(|| changed.map(|error| format!("{error:#}")))
        {
            last.lost_seed_proof = lost_seed_proof;
            last.failure = Some(Failure::Invalidated(reason));
        }
        // Failed sources no longer have a live snapshot. Count each released
        // run once, without recording a path or the diagnostic from the OS.
        if matches!(last.failure, Some(Failure::Invalidated(_)))
            && let Some(t) = &mut self.measuring
        {
            t.invalidated_sources += 1;
        }
        Ok(last)
    }

    fn release_event(&self, run: RunId, stage: &'static str) {
        if let Some(entry) = self
            .queue
            .entries()
            .iter()
            .find(|e| e.run_id() == Some(run))
        {
            crate::recheck::event(&entry.torrent().key, stage, "release", None, 0, None);
        }
    }

    fn released_error(&self, run: RunId, reason: String, lost_seed_proof: bool) -> Report {
        if let Some(entry) = self
            .queue
            .entries()
            .iter()
            .find(|e| e.run_id() == Some(run))
        {
            let key = &entry.torrent().key;
            if let Some(error) = files::volumes::disconnected(entry.torrent()) {
                error.record(key);
                return Report::Failed(error.to_string());
            }
            if lost_seed_proof {
                crate::recheck::event(key, "release", "recheck_required", None, 0, None);
                return Report::NeedsRecheck;
            }
            crate::recheck::event(key, "release", "invalidated", None, 0, None);
        }
        Report::Invalidated(reason)
    }

    async fn end_run(&mut self, run: RunId, failure: Option<String>) -> Result<()> {
        self.release_event(run, if failure.is_some() { "failure" } else { "stop" });
        let checking_seed = self.queue.entries().iter().any(|entry| {
            entry.run_id() == Some(run) && self.integrity.protected.contains(&entry.torrent().key)
        });
        let disconnected = failure.as_ref().and_then(|_| self.disconnected_run(run));
        let last = self.release(run, failure.is_none()).await?;
        let report = match (disconnected, last.failure, failure) {
            (Some(error), _, _) => Report::Failed(error.to_string()),
            (_, Some(Failure::Invalidated(reason)), _) => {
                self.released_error(run, reason, last.lost_seed_proof)
            }
            (_, _, Some(reason)) if checking_seed => Report::Invalidated(reason),
            (_, _, failure) => terminal(last.verified, failure),
        };
        self.pending.push_back(Input::Report(run, report));
        Ok(())
    }

    /// Keep terminal acknowledgements across transient SQLite failures. A new
    /// command may only run once every prior side effect has been consumed.
    pub async fn apply(&mut self, input: Input) -> Result<()> {
        self.apply_inner(input, true).await
    }

    async fn apply_inner(&mut self, input: Input, allow_pause: bool) -> Result<()> {
        // A check awaiting a SQLite retry still owns its verified count, but
        // a newer Stop must supersede its request to resume seeding.
        if let Input::Stop(target) | Input::Forget(target) = &input {
            for pending in &mut self.pending {
                if let Input::Checked { key, seed, .. } = pending
                    && key == target
                {
                    *seed = false;
                }
            }
        }
        self.drain().await?;
        self.integrity.before_command(&input).await?;
        // Cancelling a check should preserve the last failure, including
        // a refusal to repair. There is no live transfer to stop in that case.
        if let Input::Stop(key) = &input
            && self.queue.entries().iter().any(|e| {
                e.torrent().key == *key
                    && e.run_id().is_none()
                    && (Self::legacy_error(e) || crate::recheck::failure::failed_check(e))
            })
        {
            return Ok(());
        }
        if let Input::Resume(key) | Input::SetForced { key, enabled: true } = &input
            && self.check_legacy_request(key)?
        {
            return Ok(());
        }
        // Only this explicit Resume may repair a previously stopped,
        // known-complete download. A restart, retry or unrelated command
        // never confers consent to write over an incomplete seed.
        let resume = if let Input::Resume(key) = &input
            && self.queue.entries().iter().any(|e| {
                e.torrent().key == *key
                    && e.status() == Status::Stopped
                    && e.complete()
                    && !e.needs_verification()
            }) {
            Some(key.clone())
        } else {
            None
        };
        let changed_folder = matches!(&input, Input::Configure(s)
            if s.default_directory != self.queue.settings().default_directory)
            || matches!(&input, Input::AddAt { .. });
        let forgotten = if let Input::Forget(key) = &input {
            self.queue
                .entries()
                .iter()
                .map(|e| e.torrent())
                .find(|t| &t.key == key)
                .cloned()
        } else {
            None
        };
        let at = now();
        if matches!(input, Input::Tick) {
            // Collect after potentially slow stops or file checks. Use the same
            // second for all observations and the idle decision that follows.
            for (&run, active) in &self.active {
                if active.finishing.is_some() {
                    self.queue.note_activity(at, run);
                }
                if let Running::Shardis(t) = &active.handle {
                    t.report_activity(&mut self.queue, at, run);
                }
            }
        }
        let pause = match &input {
            Input::Stop(key) if allow_pause => self.pause_candidate(key),
            _ => None,
        };
        let previous = self.queue.settings().engine;
        match &input {
            Input::Repair { key, .. }
            | Input::Reconnect { key, .. }
            | Input::ResumeChecked(key)
            | Input::ChangeFiles { key, .. }
            | Input::Checked { key, .. }
            | Input::CheckFailed { key, .. }
            | Input::Forget(key) => {
                self.checkpoints.take(key);
            }
            _ => {}
        }
        let configure = matches!(input, Input::Configure(_));
        let adding = matches!(input, Input::Add(_) | Input::AddAt { .. });
        let mut effects = self.queue_effects(at, input)?;
        if adding {
            self.invalidate_lookups();
        }
        if configure {
            // Apply the saved choice before any newly admitted tasks start.
            self.sync_dht();
        }
        if previous != self.queue.settings().engine {
            self.checkpoints.disable();
        }
        if let Some((run, torrent)) = pause
            && effects.contains(&Effect::Stop { run })
            && self.try_pause(run, torrent).await
        {
            effects.retain(|effect| effect != &Effect::Stop { run });
        }
        if changed_folder {
            self.default_ssd = Self::default_ssd(&self.queue);
        }
        if let Some(t) = forgotten {
            self.discard_paused(Some(&t.key)).await?;
            let meta = self.meta.remove(&t.key);
            self.integrity.clear(&t.key);
            self.peers.remove(&t.key);
            self.drop_policy(&t.key);
            self.swarms.forget(&t.key);
            if let Backend::Shardis(session) = &mut self.backend {
                session.forget(&t.key);
            }
            files::forget(&self.cache, &t, meta.as_deref());
        }
        self.effects_with_resume(effects, resume.as_deref()).await?;
        self.drain().await
    }

    fn queue_effects(&mut self, at: u64, input: Input) -> Result<Vec<Effect>> {
        let start = self.measuring.as_ref().map(|_| Instant::now());
        let completing = matches!(input, Input::Report(_, Report::Completed { .. }));
        let effects = self.queue.apply(at, input);
        if let (Some(t), Some(start)) = (&mut self.measuring, start) {
            let micros = start.elapsed().as_micros();
            t.queue_apply += micros;
            if completing {
                t.finish_report += micros;
            }
        }
        Ok(effects?)
    }

    async fn drain(&mut self) -> Result<()> {
        ensure!(
            !self.shutdown.started,
            crate::i18n::text("Передача остановлена")
        );
        while let Some(input) = self.pending.front() {
            let effects = self.queue_effects(now(), input.clone())?;
            self.pending.pop_front();
            self.effects(effects).await?;
        }
        Ok(())
    }

    async fn effects(&mut self, effects: Vec<Effect>) -> Result<()> {
        self.effects_with_resume(effects, None).await
    }

    async fn effects_with_resume(
        &mut self,
        effects: Vec<Effect>,
        resume: Option<&str>,
    ) -> Result<()> {
        for effect in effects {
            match effect {
                Effect::Start {
                    run,
                    torrent,
                    transfer,
                } => {
                    let name = self
                        .meta
                        .get(&torrent.key)
                        .map(|m| m.name.clone())
                        .unwrap_or_else(|| crate::metainfo::fallback_name(&torrent).to_owned());
                    let repair = self
                        .queue
                        .entries()
                        .iter()
                        .find(|e| e.run_id() == Some(run))
                        .and_then(|e| e.repair_file());
                    let seed = transfer == Transfer::Seed && torrent.original.is_none();
                    if seed && resume != Some(torrent.key.as_str()) {
                        self.integrity.protected.insert(torrent.key.clone());
                        crate::recheck::event(&torrent.key, "check", "automatic", None, 0, None);
                    }
                    let start = self.measuring.as_ref().map(|_| Instant::now());
                    let result = self.start(&torrent, repair, seed).await;
                    if let (Some(t), Some(start)) = (&mut self.measuring, start) {
                        t.start_transfer += start.elapsed().as_micros();
                    }
                    match result {
                        Ok(handle) => {
                            self.active.insert(run, handle);
                            let action = if transfer == Transfer::Seed {
                                crate::i18n::text("Раздача")
                            } else {
                                crate::i18n::text("Загрузка")
                            };
                            self.record(format!("{action} · {name}"));
                        }
                        Err(e) => {
                            self.integrity.protected.remove(&torrent.key);
                            crate::recheck::event(
                                &torrent.key,
                                "start",
                                "access_or_metadata",
                                None,
                                0,
                                None,
                            );
                            self.record(format!("{name} · {e:#}"));
                            let failure = if let Some(error) =
                                e.downcast_ref::<files::volumes::Disconnected>()
                            {
                                error.record(&torrent.key);
                                Report::Failed(error.to_string())
                            } else if transfer == Transfer::Seed {
                                // A saved seed that no longer opens cannot
                                // certify completion of its current files.
                                Report::Invalidated(format!("{e:#}"))
                            } else {
                                Report::Failed(format!("{e:#}"))
                            };
                            self.pending.push_back(Input::Report(run, failure));
                        }
                    }
                }
                Effect::Stop { run } => self.end_run(run, None).await?,
            }
        }
        self.sync_limits()
    }

    pub fn totals(&self, key: &str) -> crate::swarm::Totals {
        self.swarms.totals(key)
    }

    /// Called only while a diagnostic recording is active.
    pub async fn timed_tick(&mut self) -> (Result<()>, TickMicros) {
        self.measuring = Some(TickMicros::default());
        let result = self.tick().await;
        (result, self.measuring.take().unwrap_or_default())
    }

    pub async fn tick(&mut self) -> Result<()> {
        if let Backend::Shardis(session) = &mut self.backend {
            session.expire_quarantines(std::time::Instant::now());
        }
        self.swarms.refresh(|key| self.meta.contains_key(key));
        self.drain().await?;
        self.poll_integrity().await?;
        let runs: Vec<_> = self.active.keys().copied().collect();
        for run in runs {
            let Some(active) = self.active.get_mut(&run) else {
                continue;
            };
            let Some(entry) = self
                .queue
                .entries()
                .iter()
                .find(|e| e.run_id() == Some(run))
            else {
                continue;
            };
            let Some(completed) = active.poll_finish(&mut self.measuring) else {
                continue;
            };
            // A cancelled Stop may be resumed by a tick. Preserve the
            // release barrier even if the worker has since succeeded.
            if entry.status() == Status::Stopping {
                if !matches!(completed, Ok(None)) {
                    active.latest = None;
                }
                self.end_run(run, None).await?;
                self.drain().await?;
                continue;
            }
            // Resample after a successful pass. A transfer can fail or
            // complete more files while the disk worker holds its snapshot.
            let protected = self.integrity.protected.contains(&entry.torrent().key);
            let stats = completed.and_then(|previous| {
                let s = active.handle.snapshot()?;
                if s.phase == Phase::Checking {
                    return Ok(Some((s, 0))); // No byte report during the scan.
                }
                let meta = self
                    .meta
                    .get(&entry.torrent().key)
                    .context(crate::i18n::text("Нет списка файлов"))?;
                let bytes = |snapshot: &Snapshot| {
                    if matches!(active.handle, Running::Shardis(_)) {
                        // The Shardis disk worker counts only selected spans.
                        Ok(snapshot.progress_bytes)
                    } else {
                        checkpoint::selected_bytes(meta, entry, snapshot).context(
                            crate::i18n::text("Движок вернул неполные сведения о файлах"),
                        )
                    }
                };
                let downloaded = bytes(&s)?;
                if protected && s.phase == Phase::Ready && !s.finished {
                    // Nothing may acquire a writer, finalize a partial file
                    // or resume network activity on a failed seed check.
                    return Ok(Some((s, downloaded)));
                }
                let start = self.measuring.as_ref().map(|_| Instant::now());
                let prior = previous.as_ref().or(active.latest.as_ref());
                let result = if finish::needed(meta, prior, &s) {
                    // Continuous small files can finish during every pass.
                    // Publish the prior verified subset while the next runs.
                    let ready = match previous {
                        Some(old) if finish::covered(&old, &s) => {
                            let count = bytes(&old)?;
                            Some((old, count))
                        }
                        _ => None,
                    };
                    active.finishing = Some(self.finishes.submit(active.handles.clone(), s));
                    ready
                } else {
                    Some((s, downloaded))
                };
                if let (Some(t), Some(start)) = (&mut self.measuring, start) {
                    t.finish_files += start.elapsed().as_micros();
                }
                Ok(result)
            });
            let first_completion = active
                .latest
                .as_ref()
                .is_none_or(|s| !s.finished || s.phase == Phase::Checking);
            let prior_upload = active.latest.as_ref().map_or(0, |s| s.uploaded_bytes);
            let (stats, downloaded) = match stats {
                Ok(None) => continue,
                Ok(Some((stats, downloaded))) => (active.latest.insert(stats), downloaded),
                Err(err) => {
                    self.end_run(run, Some(format!("{err:#}"))).await?;
                    self.drain().await?;
                    continue;
                }
            };
            if entry.repair_file().is_some() && stats.finished && stats.phase != Phase::Checking {
                let key = entry.torrent().key.clone();
                self.begin_check(key, self.queue.settings().seed_after_completion)
                    .await?;
                continue;
            }
            if protected && stats.phase != Phase::Checking {
                let key = &entry.torrent().key;
                if !stats.finished {
                    crate::recheck::event(key, "check_end", "repair_required", None, 0, None);
                    let _ = self.release(run, false).await?;
                    self.pending
                        .push_back(Input::Report(run, Report::RecheckMismatch { downloaded }));
                    self.drain().await?;
                    continue;
                }
                self.integrity.protected.remove(key);
                crate::recheck::event(key, "check_end", "verified", None, 0, None);
            }
            let already_complete = entry.complete();
            let rechecking = entry.needs_verification();
            if first_completion
                && stats.finished
                && stats.phase != Phase::Checking
                && active.invalidated.is_none()
                && let Running::Shardis(task) = &active.handle
            {
                self.checkpoints.persist_seed(&mut self.queue, run, task);
            }
            if stats.uploaded_bytes > prior_upload {
                self.queue.note_uploaded(run, stats.uploaded_bytes);
            }
            let report = match stats.phase {
                Phase::Checking => Report::Checking,
                Phase::Ready if already_complete && !stats.finished => {
                    Report::VerifiedIncomplete { downloaded }
                }
                Phase::Ready
                    if stats.finished
                        && !already_complete
                        && !rechecking
                        && !self.queue.settings().seed_after_completion =>
                {
                    Report::Completed { downloaded }
                }
                Phase::Ready => match active.handle.resume().await {
                    Err(e) => Report::Failed(format!("{e:#}")),
                    Ok(()) if !stats.finished => Report::VerifiedIncomplete { downloaded },
                    Ok(()) if !already_complete => Report::Completed { downloaded },
                    Ok(()) => continue,
                },
                Phase::Live if stats.finished && !already_complete => {
                    Report::Completed { downloaded }
                }
                Phase::Live if !already_complete => Report::Progress { downloaded },
                Phase::Live => continue,
            };
            match report {
                Report::Failed(error) => self.end_run(run, Some(error)).await?,
                other => self.pending.push_back(Input::Report(run, other)),
            }
            self.drain().await?;
        }
        self.apply_seed_rules().await?;
        self.apply(Input::Tick).await?;
        if self.last_upload_save.elapsed().as_secs() >= 60 {
            for run in self.active.keys().copied().collect::<Vec<_>>() {
                self.cache_useful(run);
            }
            self.expire_hints();
            self.queue.flush_uploads()?;
            self.last_upload_save = Instant::now();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "engine-lab")]
    mod comparison;
    mod finish_jobs;
    mod force;
    mod hash_pause;
    mod hybrid;
    mod magnet;
    mod magnet_roundtrip;
    mod original;
    mod private;
    mod resume;
    mod selection;
    mod v2;
    use super::*;
    use crate::metainfo::{Source, inspect};
    use librqbit::{CreateTorrentOptions, ListenerOptions, SessionOptions};
    use std::{fs, time::Duration};

    pub(super) async fn local(path: &Path) -> Result<Arc<Session>> {
        Session::new_with_opts(
            path.into(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                ipv4_only: true,
                listen: Some(ListenerOptions {
                    listen_addr: ([127, 0, 0, 1], 0).into(),
                    ipv4_only: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
    }

    fn client(db: &Path, rq: &Arc<Session>, cache: PathBuf, choice: EngineKind) -> Result<Engine> {
        let mut queue = Queue::open(db)?;
        if queue.settings().engine != choice {
            let mut settings = queue.settings().clone();
            settings.engine = choice;
            queue.apply(now(), Input::Configure(settings))?;
        }
        let backend = match choice {
            EngineKind::Libtorrent => Backend::Libtorrent(shardis_libtorrent::Session::new(true)?),
            EngineKind::Shardis => Backend::Shardis(shardis::Session::new(true)),
            EngineKind::Rqbit => Backend::Rqbit(rq.clone()),
        };
        Engine::with_backend(queue, backend, cache)
    }

    fn listen_addr(engine: &Engine) -> SocketAddr {
        match &engine.backend {
            Backend::Shardis(_) => engine
                .active
                .values()
                .find_map(|active| match &active.handle {
                    Running::Shardis(t) => Some(t.address),
                    _ => None,
                })
                .unwrap(),
            Backend::Rqbit(s) => s.listen_addr().unwrap(),
            Backend::Libtorrent(s) => ([127, 0, 0, 1], s.listen_port()).into(),
        }
    }

    #[tokio::test]
    async fn dht_setting_reaches_the_session_before_start_and_after_saving() -> Result<()> {
        let home = tempfile::tempdir()?;
        let db = home.path().join("queue.sqlite");
        let mut queue = Queue::open(&db)?;
        let mut settings = queue.settings().clone();
        settings.shardis_dht = false;
        queue.apply(now(), Input::Configure(settings.clone()))?;
        drop(queue);

        let mut engine = Engine::open(Queue::open(&db)?, home.path()).await?;
        let enabled = |engine: &Engine| match &engine.backend {
            Backend::Shardis(session) => session.dht_enabled(),
            _ => panic!("unexpected backend"),
        };
        assert!(!enabled(&engine));
        for value in [true, false] {
            settings.shardis_dht = value;
            engine.apply(Input::Configure(settings.clone())).await?;
            assert_eq!(enabled(&engine), value);
        }
        engine.shutdown().await
    }

    #[tokio::test]
    async fn fresh_profile_opens_shardis_without_a_preference_edit() -> Result<()> {
        let home = tempfile::tempdir()?;
        for _ in 0..2 {
            let queue = Queue::open(home.path().join("queue.sqlite"))?;
            let mut engine = Engine::open(queue, home.path()).await?;
            assert_eq!(engine.running_engine(), EngineKind::Shardis);
            engine.shutdown().await?;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn preference_waits_for_restart_but_upload_limit_is_live() -> Result<()> {
        use stratum_core::UploadLimit;
        let home = tempfile::tempdir()?;
        let db = home.path().join("queue.sqlite");
        let cache = home.path().join("torrents");
        let rq = local(home.path()).await?;
        let mut queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Shardis);
        let mut pref = queue.settings().clone();
        pref.engine = EngineKind::Libtorrent;
        queue.apply(now(), Input::Configure(pref))?;
        let backend = Backend::open(queue.settings().engine, home.path(), true).await?;
        let mut engine = Engine::with_backend(queue, backend, cache.clone())?;
        let assert_rate = |engine: &Engine, expected: u32| -> Result<()> {
            let actual = match &engine.backend {
                Backend::Shardis(_) => unreachable!(),
                Backend::Libtorrent(s) => s.limits()?.1,
                Backend::Rqbit(s) => s.ratelimits.get_upload_bps().map_or(0, NonZeroU32::get),
            };
            assert_eq!(actual, expected);
            assert_eq!(
                engine.upload_limit_bps().map_or(0, NonZeroU32::get),
                expected
            );
            Ok(())
        };
        assert_rate(&engine, 1_250_000)?;
        let mut pref = engine.queue.settings().clone();
        pref.engine = EngineKind::Rqbit;
        pref.upload = UploadLimit::Mbps(NonZeroU32::new(100).unwrap());
        engine.apply(Input::Configure(pref.clone())).await?;
        assert_eq!(engine.running_engine(), EngineKind::Libtorrent);
        assert_rate(&engine, 12_500_000)?;
        pref.upload = UploadLimit::Unlimited;
        engine.apply(Input::Configure(pref)).await?;
        assert_rate(&engine, 0)?;
        engine.shutdown().await?;
        drop(engine);
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Rqbit);
        let mut engine = Engine::new(queue, rq, cache);
        assert_eq!(engine.running_engine(), EngineKind::Rqbit);
        assert_rate(&engine, 0)?;
        for (limit, expected) in [
            (UploadLimit::Auto, 1_250_000),
            (UploadLimit::Mbps(NonZeroU32::new(50).unwrap()), 6_250_000),
            (
                UploadLimit::LegacyKib(NonZeroU32::new(119).unwrap()),
                121_856,
            ),
            (UploadLimit::Unlimited, 0),
        ] {
            let mut pref = engine.queue.settings().clone();
            pref.upload = limit;
            engine.apply(Input::Configure(pref)).await?;
            assert_rate(&engine, expected)?;
        }
        engine.shutdown().await
    }

    pub(super) fn assert_available(path: &Path) -> Result<()> {
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .share_mode(0)
                .open(path)
                .context("Windows refused exclusive access to completed file")?;
        }
        #[cfg(target_os = "linux")]
        {
            let path = path.canonicalize()?;
            for fd in fs::read_dir("/proc/self/fd")? {
                assert_ne!(
                    fs::read_link(fd?.path()).ok().as_ref(),
                    Some(&path),
                    "a file handle survived"
                );
            }
        }
        Ok(())
    }

    // Build the fixture ourselves, verify it byte-for-byte, then ask Windows
    // to run and delete it without stopping the torrent.
    #[cfg(windows)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn launch_and_delete_during_seeding() -> Result<()> {
        launch(EngineKind::Shardis).await?;
        launch(EngineKind::Libtorrent).await?;
        launch(EngineKind::Rqbit).await
    }

    #[cfg(windows)]
    async fn launch(choice: EngineKind) -> Result<()> {
        let home = tempfile::tempdir()?;
        let source = home.path().join("seed");
        let target = home.path().join("downloads");
        fs::create_dir(&source)?;
        fs::create_dir(&target)?;
        fs::write(
            source.join("fixture.rs"),
            r#"fn main(){println!("test fixture");}"#,
        )?;
        let compiled = std::process::Command::new("rustc")
            .current_dir(&source)
            .args(["fixture.rs", "-o", "fixture.exe"])
            .status()?;
        ensure!(compiled.success(), "test fixture did not compile");
        let exe = source.join("fixture.exe");
        let bytes = fs::read(&exe)?;
        let seed = local(&source).await?;
        let (torrent, handle) = seed
            .create_and_serve_torrent(&exe, CreateTorrentOptions::default())
            .await?;
        handle.wait_until_completed().await?;
        let path = home.path().join("fixture.torrent");
        fs::write(&path, torrent.as_bytes()?)?;
        let session = local(&target).await?;
        let preview = inspect(
            session.clone(),
            Source::File(path),
            vec![seed.listen_addr().unwrap()],
        )
        .await?;
        let mut engine = client(
            &home.path().join("queue.db"),
            &session,
            home.path().join("profile/metadata"),
            choice,
        )?;
        engine.add(&preview, &target, vec![0]).await?;
        tokio::time::timeout(Duration::from_secs(40), async {
            loop {
                engine.tick().await?;
                match engine.queue.entries()[0].status() {
                    Status::Failed(e) => anyhow::bail!("transfer failed: {e}"),
                    Status::Seeding => break,
                    _ => tokio::time::sleep(Duration::from_millis(80)).await,
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let copy = target.join("fixture.exe");
        assert_available(&copy)?;
        assert_eq!(fs::read(&copy)?, bytes);
        let output = std::process::Command::new(&copy)
            .current_dir(&target)
            .output()?;
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "test fixture"
        );
        assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
        fs::remove_file(&copy)?;
        engine.tick().await?;
        assert!(!copy.exists());
        engine.remove(preview.meta.key.clone(), false).await?;
        session.stop().await;
        seed.stop().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn local_swarm() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(60), transfer(EngineKind::Rqbit)).await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shardis_two_torrents_share_a_live_upload_limit() -> Result<()> {
        use librqbit_sha1_wrapper::{ISha1, Sha1};
        use shardis_engine::metainfo::TorrentFile;
        use std::{
            io::{Read, Seek},
            time::Instant,
        };

        let home = tempfile::tempdir()?;
        let root = home.path().join("files");
        fs::create_dir(&root)?;
        let mut engine = Engine::with_backend(
            Queue::open(home.path().join("queue.sqlite"))?,
            Backend::Shardis(shardis::Session::new(true)),
            home.path().join("profile/torrents"),
        )?;
        let mut jobs = Vec::new();
        for name in ["one", "two"] {
            let data = vec![name.as_bytes()[0]; 131072];
            fs::write(root.join(name), &data)?;
            let mut bytes =
                format!("d4:infod6:lengthi131072e4:name3:{name}12:piece lengthi131072e6:pieces20:")
                    .into_bytes();
            let mut digest = Sha1::new();
            digest.update(&data);
            bytes.extend_from_slice(&digest.finish());
            bytes.extend_from_slice(b"ee");
            let torrent = TorrentFile::parse(&bytes)?;
            let preview = crate::metainfo::preview(bytes, vec![], None)?;
            let plan = engine.plan(&preview, &root, vec![0], false)?;
            engine.commit(&preview, plan).await?;
            let deadline = Instant::now() + Duration::from_secs(8);
            loop {
                engine.tick().await?;
                let entry = engine
                    .queue
                    .entries()
                    .iter()
                    .find(|e| e.torrent().key == preview.meta.key)
                    .unwrap();
                if let Status::Failed(message) = entry.status() {
                    anyhow::bail!("{message}");
                }
                if entry.status() == Status::Seeding {
                    let run = entry.run_id().unwrap();
                    let Running::Shardis(task) = &engine.active[&run].handle else {
                        unreachable!()
                    };
                    jobs.push((task.address, torrent, data));
                    break;
                }
                ensure!(Instant::now() < deadline, "seed did not start");
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        let mut settings = engine.queue.settings().clone();
        settings.upload = stratum_core::UploadLimit::Mbps(NonZeroU32::new(1).unwrap());
        engine.apply(Input::Configure(settings)).await?;
        let transfer = |(addr, torrent, data): (SocketAddr, TorrentFile, Vec<u8>)| {
            tokio::task::spawn_blocking(move || -> Result<()> {
                let mut file = tempfile::tempfile()?;
                torrent.info.torrent()?.download(addr, &mut file)?;
                file.rewind()?;
                let mut saved = Vec::new();
                file.read_to_end(&mut saved)?;
                ensure!(data == saved, "corrupt file");
                Ok(())
            })
        };
        let start = Instant::now();
        let a = transfer(jobs.pop().unwrap());
        let b = transfer(jobs.pop().unwrap());
        let (first, second) = tokio::join!(a, b);
        first??;
        second??;
        // The first of sixteen blocks can start immediately. At 125,000
        // bytes/s the other fifteen must take at least 1.966 seconds.
        assert!(start.elapsed() >= Duration::from_millis(1900));
        // A receiving thread can finish between write_all and the seeder's
        // accounting callback. Let the next UI tick observe both completions.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            engine.tick().await?;
            let sent = engine
                .active
                .values()
                .map(|a| a.latest.as_ref().unwrap().uploaded_bytes)
                .sum::<u64>();
            if sent == 262144 {
                break;
            }
            ensure!(
                sent < 262144 && Instant::now() < deadline,
                "unexpected upload count {sent}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        for entry in engine.queue.entries() {
            assert_eq!(entry.uploaded(), 131072);
        }
        engine.shutdown().await?;
        drop(engine);
        let reopened = Queue::open(home.path().join("queue.sqlite"))?;
        assert_eq!(reopened.entries().len(), 2);
        for entry in reopened.entries() {
            assert_eq!(entry.uploaded(), 131072);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shardis_rejects_mismatched_paths_and_stops_serving_changed_bytes() -> Result<()> {
        use librqbit_sha1_wrapper::{ISha1, Sha1};
        use std::{io::Write, net::TcpStream};
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let target = home.path().join("downloads");
        fs::create_dir(&target)?;
        let mut engine = Engine::with_backend(
            Queue::open(home.path().join("queue.sqlite"))?,
            Backend::Shardis(shardis::Session::new(true)),
            cache.clone(),
        )?;
        let mut bytes = b"d4:infod6:lengthi3e4:name3:abc12:piece lengthi16384e6:pieces20:".to_vec();
        let mut piece = Sha1::new();
        piece.update(b"abc");
        bytes.extend_from_slice(&piece.finish());
        bytes.extend_from_slice(b"ee");
        let hash = shardis_engine::metainfo::TorrentFile::parse(&bytes)?.hash;
        let mut wrong = crate::metainfo::preview(bytes.clone(), vec![], None)?;
        Arc::get_mut(&mut wrong.meta).unwrap().files[0].name = "xyz".into();
        let plan = engine.plan(&wrong, &target, vec![0], false)?;
        assert!(engine.commit(&wrong, plan).await.is_err());
        assert!(!cache.exists() && !target.join("xyz").exists());

        let path = target.join("abc");
        fs::write(&path, b"abc")?;
        let preview = crate::metainfo::preview(bytes, vec![], None)?;
        let plan = engine.plan(&preview, &target, vec![0], false)?;
        engine.commit(&preview, plan).await?;
        tokio::time::timeout(Duration::from_secs(8), wait_for_seed(&mut engine))
            .await
            .context("offline verification timed out")??;
        assert_available(&path)?;
        let addr = listen_addr(&engine);
        // Keep a second connection in a partial handshake. It must not be
        // counted as a peer, and cannot keep the seeder alive after failure.
        let _quiet = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let run = engine.queue.entries()[0].run_id().unwrap();
        assert!(engine.connected_peers(run)?.is_empty());
        fs::write(&path, b"bad")?;
        let mut peer = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
        peer.set_write_timeout(Some(Duration::from_secs(2)))?;
        peer.write_all(b"\x13BitTorrent protocol\0\0\0\0\0\0\0\0")?;
        peer.write_all(&hash)?;
        peer.write_all(&[42; 20])?;
        peer.write_all(&[
            0, 0, 0, 1, 2, 0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3,
        ])?;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                engine.tick().await?;
                if let Status::Failed(message) = engine.queue.entries()[0].status() {
                    ensure!(message.contains("проверить файлы"), "{message}");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("seeder did not finish shutting down after local read failure")??;
        assert!(engine.active.is_empty());
        assert_available(&path)?;
        assert_eq!(fs::read(path)?, b"bad");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn shardis_swarm() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(90), transfer(EngineKind::Shardis)).await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn libtorrent_swarm() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(90), transfer(EngineKind::Libtorrent)).await?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn switch_backends_keeps_the_saved_queue_and_rechecks_data() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(60), switch_backends()).await?
    }

    async fn switch_backends() -> Result<()> {
        use stratum_core::UploadLimit;
        let home = tempfile::tempdir()?;
        let profile = home.path().join("profile");
        fs::create_dir(&profile)?;
        let db = profile.join("queue.sqlite");
        let cache = profile.join("torrents");
        let origin = home.path().join("origin");
        let output = home.path().join("выбрано");
        fs::create_dir(&origin)?;
        fs::create_dir(&output)?;
        let bytes = vec![71u8; 32768 + 811];
        let path = origin.join("clip.bin");
        fs::write(&path, &bytes)?;
        let seed = local(&origin).await?;
        let (meta, h) = seed
            .create_and_serve_torrent(
                &path,
                CreateTorrentOptions {
                    piece_length: Some(32768),
                    ..Default::default()
                },
            )
            .await?;
        h.wait_until_completed().await?;
        let source = home.path().join("clip.torrent");
        fs::write(&source, meta.as_bytes()?)?;
        let rq = local(&output).await?;
        let mut engine = client(&db, &rq, cache.clone(), EngineKind::Libtorrent)?;
        let mut preview = engine.preview(Source::File(source)).await?;
        preview.peers.push(seed.listen_addr().unwrap());
        let key = preview.meta.key.clone();
        engine.add(&preview, &output, vec![0]).await?;
        wait_for_seed(&mut engine).await?;
        let dest = output.join("clip.bin");
        assert_eq!(fs::read(&dest)?, bytes);
        seed.stop().await;
        let mut settings = engine.queue.settings().clone();
        settings.engine = EngineKind::Rqbit;
        settings.upload = UploadLimit::Mbps(NonZeroU32::new(27).unwrap());
        engine.apply(Input::Configure(settings)).await?;
        assert_eq!(engine.running_engine(), EngineKind::Libtorrent);
        assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
        engine.shutdown().await?;
        drop(engine);
        assert_available(&dest)?;

        // No peer is available to refill a discarded or truncated download.
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Rqbit);
        let mut engine = Engine::new(queue, rq, cache.clone());
        assert_eq!(engine.upload_limit_bps().unwrap().get(), 3_375_000);
        engine.tick().await?;
        loop {
            engine.tick().await?;
            let entry = &engine.queue.entries()[0];
            assert_eq!(entry.torrent().key, key);
            if let Status::Failed(reason) = entry.status() {
                anyhow::bail!("handoff failed: {reason}");
            }
            if entry
                .run_id()
                .and_then(|id| engine.snapshot(id))
                .is_some_and(|s| s.phase == Phase::Live && s.finished)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        let mut settings = engine.queue.settings().clone();
        settings.engine = EngineKind::Shardis;
        engine.apply(Input::Configure(settings)).await?;
        engine.shutdown().await?;
        drop(engine);
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Shardis);
        let backend = Backend::open(queue.settings().engine, &profile, true).await?;
        let mut engine = Engine::with_backend(queue, backend, cache.clone())?;
        loop {
            engine.tick().await?;
            let e = &engine.queue.entries()[0];
            if let Status::Failed(reason) = e.status() {
                anyhow::bail!("Shardis handoff failed: {reason}");
            }
            if e.run_id()
                .and_then(|id| engine.snapshot(id))
                .is_some_and(|s| s.phase == Phase::Live && s.finished)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        assert_available(&dest)?;
        let mut settings = engine.queue.settings().clone();
        settings.engine = EngineKind::Libtorrent;
        engine.apply(Input::Configure(settings)).await?;
        engine.shutdown().await?;
        drop(engine);
        assert_available(&dest)?;
        let mut edited = bytes.clone();
        edited[32768] ^= 1;
        fs::write(&dest, &edited)?;

        // The new engine may not keep the old completion bit after an edit.
        let queue = Queue::open(&db)?;
        assert_eq!(queue.settings().engine, EngineKind::Libtorrent);
        let backend = Backend::open(queue.settings().engine, &profile, true).await?;
        let mut engine = Engine::with_backend(queue, backend, cache)?;
        loop {
            engine.tick().await?;
            let e = &engine.queue.entries()[0];
            assert_ne!(e.status(), Status::Downloading);
            if matches!(e.status(), Status::Failed(_)) {
                assert!(!e.complete());
                assert_eq!(e.downloaded(), 32768);
                assert_eq!(e.last_known_downloaded(), Some(bytes.len() as u64));
                assert!(engine.active.is_empty());
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        engine.remove(key, false).await?;
        assert_eq!(fs::read(dest)?, edited);
        Ok(())
    }

    async fn wait_for_seed(engine: &mut Engine) -> Result<()> {
        loop {
            engine.tick().await?;
            match engine.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("download failed: {e}"),
                Status::Seeding => return Ok(()),
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
    }

    async fn transfer(choice: EngineKind) -> Result<()> {
        let home = tempfile::tempdir()?;
        let seed = home.path().join("seed");
        let target = home.path().join("downloads");
        let db = home.path().join("queue.db");
        let cache = home.path().join("profile").join("metadata");
        fs::create_dir(&seed)?;
        fs::create_dir(&target)?;
        let data = vec![71u8; 512 * 1024 + 777];
        fs::write(seed.join("test.bin"), &data)?;
        fs::write(seed.join("other.bin"), vec![1; 128 * 1024 + 511])?;
        let seeder = local(&seed).await?;
        let (torrent, handle) = seeder
            .create_and_serve_torrent(
                &seed,
                CreateTorrentOptions {
                    piece_length: Some(32768),
                    ..Default::default()
                },
            )
            .await?;
        handle.wait_until_completed().await?;
        let peer = seeder.listen_addr().unwrap();
        let receiver = local(&target).await?;
        let path = home.path().join("test.torrent");
        fs::write(&path, torrent.as_bytes()?)?;
        let preview = inspect(receiver.clone(), Source::File(path.clone()), vec![peer]).await?;
        let magnet = inspect(
            receiver.clone(),
            Source::Magnet(torrent.as_magnet().to_string()),
            vec![peer],
        )
        .await?;
        assert_eq!(preview.meta.key, magnet.meta.key);
        assert_eq!(preview.meta.files.len(), 2);
        let id = preview
            .meta
            .files
            .iter()
            .find(|f| f.name == "test.bin")
            .unwrap()
            .id;
        let key = preview.meta.key.clone();
        let mut engine = client(&db, &receiver, cache.clone(), choice)?;
        // Explicit x.pe goes through the same bounded metadata resolver,
        // regardless of which engine will receive the verified file.
        {
            let from_file = engine.preview(Source::File(path.clone())).await?;
            let from_magnet = engine
                .preview(Source::Magnet(format!(
                    "{}&x.pe={peer}&%73o={id}",
                    torrent.as_magnet()
                )))
                .await?;
            assert_eq!(from_file.meta.key, from_magnet.meta.key);
            assert_eq!(from_magnet.selected, [id]);
            assert!(from_magnet.peers.contains(&peer));
        }
        let folder = target.join("seed");
        fs::create_dir(&folder)?;
        let skipped = folder.join("other.bin");
        let extra = folder.join("unrelated.txt");
        fs::write(&skipped, b"do not touch")?;
        fs::write(&extra, b"keep me")?;
        engine.add(&preview, &target, vec![id]).await?;
        assert!(engine.add(&magnet, &target, vec![id]).await.is_err());
        fs::remove_file(path)?;
        engine.apply(Input::Stop(key.clone())).await?;
        assert!(engine.active.is_empty());
        engine.apply(Input::Resume(key.clone())).await?;
        loop {
            engine.tick().await?;
            match engine.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("transfer failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        let dest = target.join("seed").join("test.bin");
        assert_eq!(fs::read(&dest)?, data);
        assert_eq!(engine.queue.entries()[0].downloaded(), data.len() as u64);
        assert_available(&dest)?;

        // A third client can still get the file from us (including a boundary
        // piece) after we have dropped all write handles.
        let third_dir = home.path().join("third");
        fs::create_dir(&third_dir)?;
        let third = local(&third_dir).await?;
        let mut downstream = Engine::new(
            Queue::open(home.path().join("third.db"))?,
            third.clone(),
            home.path().join("third-profile/metadata"),
        );
        let mut downstream_preview = magnet;
        let seed_addr = listen_addr(&engine);
        ensure!(
            seed_addr.port() != 0,
            "{choice:?} has no loopback listener for the third peer (listen_port == 0)"
        );
        downstream_preview.peers = vec![seed_addr];
        let run = engine.queue.entries()[0].run_id().unwrap();
        assert_eq!(
            engine.snapshot(run).unwrap().file_progress[id as usize],
            data.len() as u64
        );
        assert!(engine.pieces(run)?.into_iter().any(|bit| bit));
        engine.connected_peers(run)?;
        downstream
            .add(&downstream_preview, &third_dir, vec![id])
            .await?;
        loop {
            downstream.tick().await?;
            match downstream.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("on-demand seeding failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        assert_eq!(fs::read(third_dir.join("seed/test.bin"))?, data);
        // No UI tick on the seed since this peer joined. Stop must sample
        // the backend even though the download has already been completed.
        let sent = engine.active[&run].handle.snapshot()?.uploaded_bytes;
        assert!(sent > 0);
        downstream.remove(key.clone(), true).await?;
        third.stop().await;
        assert_available(&dest)?;
        engine.apply(Input::Stop(key.clone())).await?;
        let uploaded = engine.queue.entries()[0].uploaded();
        assert!(uploaded >= sent);
        assert_available(&dest)?;
        drop(engine);
        let mut restored = client(&db, &receiver, cache.clone(), choice)?;
        restored.tick().await?;
        assert_eq!(restored.queue.entries()[0].status(), Status::Stopped);
        assert_eq!(restored.queue.entries()[0].uploaded(), uploaded);
        assert_eq!(
            restored.queue.settings().default_directory.as_deref(),
            target.to_str()
        );
        assert_eq!(restored.queue.settings().create_subfolder, Some(true));
        assert_eq!(restored.queue.entries()[0].torrent().files, vec![id]);
        // The persisted counter still says "complete". A changed file must
        // get a new download slot, then return to seeding after repair.
        fs::write(&dest, [])?;
        restored.peers.insert(key.clone(), vec![peer]);
        restored.apply(Input::Resume(key.clone())).await?;
        let mut redownloaded = false;
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("repair failed: {e}"),
                Status::Downloading => redownloaded = true,
                Status::Seeding if redownloaded => break,
                _ => (),
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        assert_eq!(fs::read(&dest)?, data);
        // A manual check reads boundary data from scratch, never the skipped neighbour.
        restored.verify(key.clone()).await?;
        while restored.checking(&key) {
            tokio::time::sleep(Duration::from_millis(30)).await;
            restored.tick().await?;
        }
        assert!(
            restored.queue.entries()[0].complete(),
            "{:?}",
            restored.audit(&key)
        );
        restored.apply(Input::Stop(key.clone())).await?;
        let mut corrupt = data.clone();
        corrupt[70_000] ^= 1;
        fs::write(&dest, &corrupt)?;
        restored.verify(key.clone()).await?;
        while restored.checking(&key) {
            tokio::time::sleep(Duration::from_millis(30)).await;
            restored.tick().await?;
        }
        assert!(restored.audit(&key).unwrap().mismatched.contains(&id));
        assert_eq!(fs::read(&dest)?, corrupt);
        assert!(restored.active.is_empty());
        fs::remove_file(&dest)?;
        loop {
            restored.tick().await?;
            if restored
                .audit(&key)
                .is_some_and(|a| a.missing.contains(&id))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(restored.apply(Input::Resume(key.clone())).await.is_err());
        assert!(
            restored
                .apply(Input::SetForced {
                    key: key.clone(),
                    enabled: true
                })
                .await
                .is_err()
        );
        assert!(!dest.exists() && !restored.queue.entries()[0].complete());
        assert!(restored.repair(key.clone(), Some(1 - id)).await.is_err());
        drop(restored);
        let mut restored = client(&db, &receiver, cache, choice)?;
        restored.peers.insert(key.clone(), vec![peer]);
        restored.tick().await?;
        assert!(!dest.exists());
        assert!(restored.apply(Input::Resume(key.clone())).await.is_err());
        assert!(matches!(
            restored.queue.entries()[0].status(),
            Status::Failed(_)
        ));
        assert!(!dest.exists());
        restored.repair(key.clone(), Some(id)).await?;
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("single recovery failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        assert_eq!(fs::read(&dest)?, data);
        // Del on an active seed keeps everything, including skipped neighbours.
        restored.remove(key.clone(), false).await?;
        assert!(restored.active.is_empty() && restored.queue.entries().is_empty());
        assert_eq!(fs::read(&dest)?, data);
        assert_eq!(fs::read(&skipped)?, b"do not touch");
        // A dismissed overwrite and a stale confirmation must be harmless.
        let plan = restored.plan(&preview, &target, vec![id], true)?;
        assert_eq!(plan.conflicts(&preview.meta), ["test.bin"]);
        drop(plan);
        assert!(restored.add(&preview, &target, vec![id]).await.is_err());
        assert_eq!(fs::read(&dest)?, data);
        let stale = restored.plan(&preview, &target, vec![id], true)?;
        fs::write(&dest, b"another version")?;
        assert!(restored.commit(&preview, stale).await.is_err());
        assert!(restored.queue.entries().is_empty());
        assert_eq!(fs::read(&dest)?, b"another version");
        // Rechecking a file already on disk must not claim it as a new download.
        fs::write(&dest, &data)?;
        let matching = restored.plan(&preview, &target, vec![id], true)?;
        restored.commit(&preview, matching).await?;
        assert_eq!(restored.queue.entries()[0].uploaded(), 0);
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("recheck failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        restored.remove(key.clone(), true).await?;
        assert_eq!(fs::read(&dest)?, data);
        fs::write(&dest, b"another version")?;
        // Explicit overwrite repairs the data. Shift+Del only removes that file.
        let confirmed = restored.plan(&preview, &target, vec![id], true)?;
        restored.commit(&preview, confirmed).await?;
        loop {
            restored.tick().await?;
            match restored.queue.entries()[0].status() {
                Status::Failed(e) => anyhow::bail!("overwrite failed: {e}"),
                Status::Seeding => break,
                _ => tokio::time::sleep(Duration::from_millis(80)).await,
            }
        }
        assert_eq!(fs::read(&dest)?, data);
        restored.remove(key.clone(), true).await?;
        assert!(restored.active.is_empty() && restored.queue.entries().is_empty());
        assert!(!dest.exists());
        assert_eq!(fs::read(&skipped)?, b"do not touch");
        // Recover exactly one of two deleted files. No recreation of its neighbour.
        let both = home.path().join("both");
        fs::create_dir(&both)?;
        let plan = restored.plan(&preview, &both, preview.selected.clone(), false)?;
        restored.commit(&preview, plan).await?;
        wait_for_seed(&mut restored).await?;
        let one = both.join("test.bin");
        let two = both.join("other.bin");
        fs::remove_file(&one)?;
        fs::remove_file(&two)?;
        while !restored
            .audit(&key)
            .is_some_and(|report| report.missing.len() == 2)
        {
            restored.tick().await?;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(restored.active.is_empty());
        restored.repair(key.clone(), Some(id)).await?;
        loop {
            restored.tick().await?;
            if let Status::Failed(reason) = restored.queue.entries()[0].status() {
                ensure!(
                    restored
                        .audit(&key)
                        .is_some_and(|a| a.missing.contains(&(1 - id))),
                    "{reason}"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!two.exists());
        assert_eq!(fs::read(&one)?, data);
        restored.repair(key.clone(), None).await?;
        wait_for_seed(&mut restored).await?;
        assert_eq!(fs::read(&one)?, data);
        assert_eq!(fs::read(&two)?, fs::read(seed.join("other.bin"))?);
        // Stop after a recheck, before the next UI poll. The denominator
        // must not keep the previous 100% once the backend found bad data.
        restored.apply(Input::Stop(key.clone())).await?;
        let sent = restored.queue.entries()[0].uploaded();
        fs::write(&one, &corrupt)?;
        restored.apply(Input::Resume(key.clone())).await?;
        let run = restored.queue.entries()[0].run_id().context("no run")?;
        loop {
            let stats = restored.active[&run].handle.snapshot()?;
            if stats.phase == Phase::Ready {
                assert!(!stats.finished);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        restored.apply(Input::Stop(key.clone())).await?;
        let entry = &restored.queue.entries()[0];
        assert!(!entry.complete());
        assert_eq!(entry.downloaded(), 0);
        assert_eq!(entry.uploaded(), sent);
        restored.remove(key, true).await?;
        assert!(both.is_dir());
        assert_eq!(fs::read(extra)?, b"keep me");
        receiver.stop().await;
        seeder.stop().await;
        Ok(())
    }
}
