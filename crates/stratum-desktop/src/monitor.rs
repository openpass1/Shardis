//! Opt-in recordings for one session or a linked restart. Build a whitelist of
//! metrics on the queue worker. Only those values cross to the file writer.
mod import;
pub(crate) mod media;
mod process;
mod restart;

pub(crate) use import::{ImportCounts, ImportLog};

use shardis::recheck::{self, Capture, Decision};

use std::{
    collections::HashMap,
    fs::File,
    io::{self, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use serde::Serialize;
use shardis::{
    engine::{Engine, Phase, Snapshot, Sources, TickMicros},
    update,
};
use shardis_engine::magnet::DiscoveryProgress;
use stratum_core::{EngineKind, Entry, RunId, Status};
use tokio::{
    sync::{mpsc, watch},
    task,
};

const PERIOD: Duration = Duration::from_secs(5);
const IDLE_PERIOD: Duration = Duration::from_secs(60);
const MAX_TASKS: usize = 128;
const MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Default, PartialEq, Eq, Serialize)]
struct Counts {
    downloading: usize,
    seeding: usize,
    checking: usize,
    stopping: usize,
    stopped: usize,
    queued: usize,
    retry: usize,
    failed: usize,
}

#[derive(Serialize)]
struct Sample {
    #[serde(skip)]
    decisions: Vec<Decision>,
    #[serde(skip)]
    imports: Vec<import::Observation>,
    #[serde(skip)]
    library: Vec<media::Observation>,
    event: &'static str,
    elapsed_ms: u128,
    operation_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    tick_us: Option<TickMicros>,
    final_passes: u32,
    finish_failures: u32,
    invalidated_sources: u32,
    error: bool,
    missed: u64,
    missed_rechecks: u64,
    missed_imports: u64,
    missed_library: u64,
    process: process::Process,
    download_limit_kib_s: Option<u32>,
    upload_limit_bytes_per_s: Option<u32>,
    max_downloads: Option<u32>,
    shardis_dht: bool,
    shardis_port_mapping: bool,
    seed_after_completion: bool,
    smart_queue: bool,
    idle_secs: u32,
    retry_secs: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    magnet: Option<Magnet>,
    counts: Counts,
    omitted: usize,
    tasks: Vec<Transfer>,
}

#[derive(Serialize)]
struct Transfer {
    #[serde(skip_serializing_if = "Option::is_none")]
    recheck_task: Option<u64>,
    id: u64,
    state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure_reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    previous_state: Option<&'static str>,
    state_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    inactive_ms: Option<u128>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run: Option<u64>,
    uploaded_total_bytes: u64,
    forced: bool,
    progress_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_known_downloaded: Option<u64>,
    original: bool,
    repair: bool,
    complete: bool,
    stats: Option<Stats>,
}

#[derive(Serialize)]
struct Stats {
    phase: &'static str,
    finished: bool,
    swarm_seeds: Option<u64>,
    swarm_peers: Option<u64>,
    download_bytes_per_s: u64,
    upload_bytes_per_s: u64,
    uploaded_bytes: u64,
    seeds: u32,
    peers: u32,
    discovered: u32,
    shardis: Option<Health>,
}

#[derive(Serialize)]
struct Web {
    sources: usize,
    attempts: u64,
    failures: u64,
    block_bytes: u64,
}

#[derive(Serialize)]
struct Modes {
    video: bool,
    high_priority_files: usize,
    super_seed: bool,
    remember_peers: bool,
    rare: bool,
    rare_priority: bool,
}

#[derive(Serialize)]
struct Health {
    #[serde(skip_serializing_if = "Option::is_none")]
    web: Option<Web>,
    #[serde(skip_serializing_if = "Option::is_none")]
    modes: Option<Modes>,
    incoming_handshakes: u64,
    seed_ready: bool,
    upload_grants: u64,
    upload_busy: u64,
    upload_interested: u64,
    upload_requests: u64,
    seed_requests: u64,
    upload_cancels: u64,
    upload_refused: u64,
    upload_slots_used: u32,
    session_uploads_full: bool,
    tracker: Option<u32>,
    dht: Option<u32>,
    pex: u32,
    dht_announce_attempts: u32,
    dht_announce_failed: bool,
    incoming: u32,
    seed_dials: u64,
    seed_outgoing: u32,
    seed_uploaded_bytes: u64,
    listening: bool,
    utp_listening: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    utp_error: Option<&'static str>,
    port_mapping: Option<&'static str>,
    group_slots: u32,
    accepted_bytes: u64,
    request_window: u32,
    requests_in_flight: u32,
    peak_requests: u32,
    unchoked_peers: u32,
    requesting_peers: u32,
    recent_senders: u32,
    pieces_in_flight: u32,
    reqq_full_peers: u32,
    disk_jobs: u32,
    buffer_waits: u32,
    buffer_wait_peers: u32,
    full_replies: u64,
    reply_time_ms: u64,
    connecting: u32,
    quarantined: u32,
    hash_failures: u32,
    unrecovered_pieces: u32,
    groups: u32,
    retry_in_s: Option<u64>,
    tracker_failed: bool,
    dht_failed: bool,
}

impl From<Sources> for Health {
    fn from(s: Sources) -> Self {
        let custom =
            s.video || s.high_priority_files > 0 || s.super_seed || s.remember_peers || s.rare;
        Self {
            web: (s.web_seeds > 0).then_some(Web {
                sources: s.web_seeds,
                attempts: s.web_attempts,
                failures: s.web_failures,
                block_bytes: s.web_bytes,
            }),
            modes: custom.then_some(Modes {
                video: s.video,
                high_priority_files: s.high_priority_files,
                super_seed: s.super_seed,
                remember_peers: s.remember_peers,
                rare: s.rare,
                rare_priority: s.rare_priority,
            }),
            incoming: s.incoming,
            incoming_handshakes: s.incoming_handshakes,
            seed_ready: s.seed_ready,
            upload_grants: s.upload_grants,
            upload_busy: s.upload_busy,
            upload_interested: s.upload_interested,
            upload_requests: s.upload_requests,
            seed_requests: s.seed_requests,
            upload_cancels: s.upload_cancels,
            upload_refused: s.upload_refused,
            upload_slots_used: s.upload_slots_used,
            session_uploads_full: s.session_uploads_full,
            tracker: s.tracker,
            dht: s.dht,
            pex: s.pex,
            dht_announce_attempts: s.dht_announce_attempts,
            dht_announce_failed: s.dht_announce_failed,
            seed_dials: s.seed_dials,
            seed_outgoing: s.seed_outgoing,
            seed_uploaded_bytes: s.seed_uploaded_bytes,
            listening: s.listen_port != 0,
            utp_listening: s.utp_listening,
            utp_error: s.utp_error,
            port_mapping: s.port_mapping,
            group_slots: s.group_slots,
            accepted_bytes: s.accepted_bytes,
            request_window: s.request_window,
            requests_in_flight: s.requests_in_flight,
            peak_requests: s.peak_requests,
            unchoked_peers: s.request_activity.unchoked_peers,
            requesting_peers: s.request_activity.requesting_peers,
            recent_senders: s.request_activity.recent_senders,
            pieces_in_flight: s.request_activity.pieces_in_flight,
            reqq_full_peers: s.request_activity.reqq_full_peers,
            disk_jobs: s.request_activity.disk_jobs,
            buffer_waits: s.request_activity.buffer_waits,
            buffer_wait_peers: s.request_activity.buffer_wait_peers,
            full_replies: s.request_activity.full_replies,
            reply_time_ms: s.request_activity.reply_time_ms,
            connecting: s.connecting,
            quarantined: s.quarantined,
            hash_failures: s.hash_failures,
            unrecovered_pieces: s.unrecovered_pieces,
            groups: s.groups,
            retry_in_s: s.retry_in,
            tracker_failed: s.tracker_failed,
            dht_failed: s.dht_failed,
        }
    }
}

impl From<&Snapshot> for Stats {
    fn from(s: &Snapshot) -> Self {
        Self {
            phase: match s.phase {
                Phase::Checking => "checking",
                Phase::Ready => "ready",
                Phase::Live => "live",
            },
            finished: s.finished,
            swarm_seeds: s.totals.seeds,
            swarm_peers: s.totals.peers,
            download_bytes_per_s: s.download_bps,
            upload_bytes_per_s: s.upload_bps,
            uploaded_bytes: s.uploaded_bytes,
            seeds: s.seeds,
            peers: s.peers,
            discovered: s.discovered,
            shardis: s.sources.map(Health::from),
        }
    }
}

impl Counts {
    fn observe(&mut self, status: Status<'_>, checking: bool) -> &'static str {
        let (counter, label) = match status {
            Status::Stopping => (&mut self.stopping, "stopping"),
            _ if checking => (&mut self.checking, "checking"),
            Status::Downloading => (&mut self.downloading, "downloading"),
            Status::Seeding => (&mut self.seeding, "seeding"),
            Status::Stopped => (&mut self.stopped, "stopped"),
            Status::Queued => (&mut self.queued, "queued"),
            Status::RetryAt(_) => (&mut self.retry, "retry"),
            Status::Failed(_) => (&mut self.failed, "failed"),
        };
        *counter += 1;
        label
    }
}

// The durable run identifier is never serialized. A new run can begin
// between probes without the sampled state changing.
struct Previous {
    id: u64,
    run: Option<RunId>,
    attempts: u64,
    state: &'static str,
    since: Instant,
    unchanged: Instant,
    progress: u64,
    traffic: u64,
}

// Keys are used only for correlating successive snapshots in memory. Removed
// or omitted entries do not grow the map, and IDs are local to one recording.
#[derive(Default)]
struct Ids {
    capture: Option<Capture>,
    last: u64,
    active: HashMap<String, Previous>,
}

impl Ids {
    fn collect<'a>(
        &mut self,
        entries: &[Entry],
        snapshot: impl Fn(&Entry) -> Option<&'a Snapshot>,
        checking: impl Fn(&str) -> bool,
    ) -> (Counts, Vec<Transfer>) {
        let now = Instant::now();
        let mut previous = std::mem::take(&mut self.active);
        let mut counts = Counts::default();
        let mut rows = Vec::new();
        // Keep live transfers ahead of a large stopped queue.
        for live in [true, false] {
            for e in entries.iter().filter(|e| e.run_id().is_some() == live) {
                let key = e.torrent().key.as_str();
                let s = snapshot(e);
                let state = counts.observe(
                    e.status(),
                    checking(key) || s.is_some_and(|s| s.phase == Phase::Checking),
                );
                if rows.len() == MAX_TASKS {
                    continue;
                }
                let progress = e.transfer_downloaded();
                let traffic = match state {
                    "seeding" => e.uploaded(),
                    _ => s.and_then(|s| s.sources).map_or(0, |s| s.accepted_bytes),
                };
                let (key, mut last) = previous.remove_entry(key).unwrap_or_else(|| {
                    self.last += 1;
                    let first = Previous {
                        id: self.last,
                        run: None,
                        attempts: 0,
                        state,
                        since: now,
                        unchanged: now,
                        progress,
                        traffic,
                    };
                    (key.to_owned(), first)
                });
                let change = (state != last.state).then_some(last.state);
                if change.is_some() || e.run_id() != last.run {
                    last.since = now;
                    last.unchanged = now;
                    if e.run_id() != last.run && live {
                        last.attempts += 1;
                    }
                }
                if progress != last.progress || traffic != last.traffic {
                    last.unchanged = now;
                }
                last.run = e.run_id();
                last.state = state;
                last.progress = progress;
                last.traffic = traffic;
                rows.push(Transfer {
                    recheck_task: self.capture.as_ref().map(|c| c.task(&key)),
                    id: last.id,
                    state,
                    failure_reason: if state == "failed" {
                        recheck::failure::reason(e)
                    } else {
                        None
                    },
                    previous_state: change,
                    state_ms: now.duration_since(last.since).as_millis(),
                    inactive_ms: matches!(state, "downloading" | "seeding")
                        .then(|| now.duration_since(last.unchanged).as_millis()),
                    run: last.run.map(|_| last.attempts),
                    uploaded_total_bytes: e.uploaded(),
                    forced: e.forced(),
                    progress_bytes: progress,
                    last_known_downloaded: e.last_known_downloaded(),
                    original: e.torrent().original.is_some(),
                    repair: e.repair_file().is_some(),
                    complete: e.complete(),
                    stats: s.map(Stats::from),
                });
                self.active.insert(key, last);
            }
        }
        (counts, rows)
    }
}

// Observe the same anonymous, bounded set as the recorder. A short upload
// can start and finish between two ticks, so keep its cumulative counter.
#[derive(PartialEq, Eq)]
struct QuietSeed {
    id: u64,
    uploaded: u64,
    handshakes: u64,
    grants: u64,
    demand: [u64; 5],
    utp: (bool, Option<&'static str>),
    busy: bool,
    publish_attempts: u32,
    discovery_failed: bool,
    incoming: u32,
    outgoing: u32,
    mapping: Option<&'static str>,
}

#[derive(PartialEq, Eq)]
struct Idle {
    counts: Counts,
    seeds: Vec<QuietSeed>,
}

impl Idle {
    fn observe(counts: &Counts, tasks: &[Transfer]) -> Option<Self> {
        if counts.downloading + counts.checking + counts.stopping > 0
            || tasks.iter().any(|row| row.previous_state.is_some())
        {
            return None;
        }
        let mut seeds = Vec::new();
        for row in tasks.iter().filter(|row| row.state == "seeding") {
            let stats = row.stats.as_ref()?;
            if stats.upload_bytes_per_s != 0 || stats.download_bytes_per_s != 0 {
                return None;
            }
            let source = stats.shardis.as_ref();
            seeds.push(QuietSeed {
                id: row.id,
                uploaded: stats.uploaded_bytes,
                handshakes: source.map_or(0, |s| s.incoming_handshakes),
                grants: source.map_or(0, |s| s.upload_grants),
                demand: source.map_or([0; 5], |s| {
                    [
                        s.upload_interested,
                        s.upload_requests,
                        s.upload_cancels,
                        s.upload_refused,
                        s.upload_busy,
                    ]
                }),
                utp: source.map_or((false, None), |s| (s.utp_listening, s.utp_error)),
                busy: source.is_some_and(|s| s.session_uploads_full),
                publish_attempts: source.map_or(0, |s| s.dht_announce_attempts),
                discovery_failed: source.is_some_and(|s| s.tracker_failed || s.dht_failed),
                incoming: source.map_or(0, |s| s.incoming),
                outgoing: source.map_or(0, |s| s.seed_outgoing),
                mapping: source.and_then(|s| s.port_mapping),
            });
        }
        // Never extrapolate idleness to transfers beyond MAX_TASKS.
        (counts.seeding == seeds.len()).then(|| Self {
            counts: counts.clone(),
            seeds,
        })
    }
}

// One value per lookup. A late resolver callback can only update its
// own channel, never a later request or another recording.
struct Lookup {
    id: u64,
    started: Instant,
    progress: watch::Receiver<DiscoveryProgress>,
}

#[derive(Serialize)]
struct Magnet {
    id: u64,
    elapsed_ms: u128,
    dht: bool,
    trackers_total: usize,
    trackers_done: usize,
    trackers_ok: usize,
    peers_found: usize,
    peers_tried: usize,
    peers_active: usize,
    peers_connected: usize,
    utp_attempts: usize,
    metadata_bytes: usize,
    metadata_size: usize,
}

impl Lookup {
    fn sample(&self) -> Magnet {
        let p = *self.progress.borrow();
        Magnet {
            id: self.id,
            elapsed_ms: self.started.elapsed().as_millis(),
            dht: p.dht,
            trackers_total: p.trackers_total,
            trackers_done: p.trackers_done,
            trackers_ok: p.trackers_ok,
            peers_found: p.peers_found,
            peers_tried: p.peers_tried,
            peers_active: p.peers_active,
            peers_connected: p.peers_connected,
            utp_attempts: p.utp_attempts,
            metadata_bytes: p.metadata_bytes,
            metadata_size: p.metadata_size,
        }
    }
}

pub struct Recorder {
    started: Instant,
    library: Option<std::sync::Arc<media::Sink>>,
    imports: Option<std::sync::Arc<import::Sink>>,
    last: Option<(Instant, Option<Idle>)>,
    last_probe: Option<Instant>,
    ids: Ids,
    lookups: u64,
    lookup: Option<Lookup>,
    missed: u64,
    tx: mpsc::Sender<Sample>,
    writer: task::JoinHandle<io::Result<End>>,
}

#[derive(Debug, PartialEq)]
pub enum End {
    Saved,
    Limit,
}

pub fn ordinary_path(path: &Path, directory: bool) -> bool {
    let Ok(meta) = path.symlink_metadata() else {
        return false;
    };
    #[cfg(windows)]
    let linked = {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    };
    #[cfg(not(windows))]
    let linked = meta.is_symlink();
    !linked
        && if directory {
            meta.is_dir()
        } else {
            meta.is_file()
        }
}

fn create_log(folder: &Path) -> io::Result<(File, PathBuf)> {
    if let Err(e) = std::fs::create_dir(folder)
        && e.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(e);
    }
    if !ordinary_path(folder, true) {
        return Err(io::Error::other(crate::i18n::text(
            "Недопустимая папка журнала",
        )));
    }
    tempfile::Builder::new()
        .prefix("Shardis-")
        .suffix(".jsonl")
        .tempfile_in(folder)?
        .keep()
        .map_err(|e| e.error)
}

impl Recorder {
    pub fn enable_checks(&mut self, folder: &Path, across: bool) -> io::Result<()> {
        let salt = if across {
            restart::arm(folder)?
        } else {
            restart::random()?
        };
        self.attach(salt);
        recheck::event(
            "",
            "capture",
            if across { "before_restart" } else { "current" },
            None,
            0,
            None,
        );
        Ok(())
    }

    fn attach(&mut self, salt: [u8; 32]) {
        let capture = Capture::begin(salt, self.started);
        self.library = Some(media::Sink::subscribe(capture.task(""), self.started));
        self.imports = Some(import::Sink::subscribe(capture.clone(), self.started));
        self.ids.capture = Some(capture);
    }

    pub fn disarm(folder: &Path) -> io::Result<()> {
        restart::disarm(folder)
    }

    pub async fn resume(folder: &Path, engine: EngineKind) -> Result<Option<(Self, PathBuf)>> {
        let Some(salt) = restart::consume(folder)? else {
            return Ok(None);
        };
        let (mut recorder, path) = Self::start(folder.to_owned(), engine).await?;
        recorder.attach(salt);
        recheck::event("", "capture", "after_restart", None, 0, None);
        Ok(Some((recorder, path)))
    }

    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    pub async fn start(folder: PathBuf, engine: EngineKind) -> Result<(Self, PathBuf)> {
        let (file, path) = task::spawn_blocking(move || create_log(&folder)).await??;
        let (tx, rx) = mpsc::channel(5);
        let writer = task::spawn_blocking(move || write_log(file, engine, rx, MAX_BYTES));
        Ok((
            Self {
                started: Instant::now(),
                imports: None,
                library: None,
                last: None,
                last_probe: None,
                ids: Ids::default(),
                lookups: 0,
                lookup: None,
                missed: 0,
                tx,
                writer,
            },
            path,
        ))
    }

    pub fn begin_lookup(&mut self, engine: &Engine, dht: bool) -> watch::Sender<DiscoveryProgress> {
        let (tx, progress) = watch::channel(DiscoveryProgress {
            dht,
            ..Default::default()
        });
        self.lookups += 1;
        self.lookup = Some(Lookup {
            id: self.lookups,
            started: Instant::now(),
            progress,
        });
        self.record(engine, "magnet_start", Duration::ZERO, false, None);
        tx
    }

    pub fn end_lookup(&mut self, engine: &Engine, event: &'static str, error: bool) {
        if self.lookup.is_some() {
            self.record(engine, event, Duration::ZERO, error, None);
            self.lookup = None;
        }
    }

    pub fn record(
        &mut self,
        engine: &Engine,
        event: &'static str,
        duration: Duration,
        error: bool,
        tick_us: Option<TickMicros>,
    ) {
        // Final-pass timings belong to a single tick. A fast notification
        // can arrive inside either sampling interval and cannot be replayed.
        let (final_passes, finish_failures) = tick_us
            .as_ref()
            .map_or((0, 0), |t| (t.final_passes, t.finish_failures));
        let invalidated_sources = tick_us.as_ref().map_or(0, |t| t.invalidated_sources);
        let periodic = event == "tick"
            && !self.ids.capture.as_ref().is_some_and(Capture::pending)
            && !self.imports.as_ref().is_some_and(|s| s.pending())
            && invalidated_sources == 0
            && final_passes == 0
            && finish_failures == 0
            && !error
            && duration < Duration::from_secs(1);
        if periodic && self.last_probe.is_some_and(|t| t.elapsed() < PERIOD) {
            return;
        }
        // The worker is the sole producer. Reserve the last slot for the final
        // sample so a slow disk cannot hide how many samples were skipped.
        if event != "final" && self.tx.capacity() <= 1 {
            self.missed += 1;
            return;
        }
        let Ok(slot) = self.tx.try_reserve() else {
            return;
        };
        let queue = &engine.queue;
        let settings = queue.settings();
        let (counts, tasks) = self.ids.collect(
            queue.entries(),
            |entry| entry.run_id().and_then(|run| engine.snapshot(run)),
            |key| engine.checking(key),
        );
        // Idle stretches still probe at the ordinary sampling interval,
        // never on every scheduler tick or file completion.
        self.last_probe = Some(Instant::now());
        let idle = if self.lookup.is_some() {
            None
        } else {
            Idle::observe(&counts, &tasks)
        };
        if periodic
            && idle.is_some()
            && !self.library.as_ref().is_some_and(|s| s.pending())
            && self
                .last
                .as_ref()
                .is_some_and(|(t, previous)| t.elapsed() < IDLE_PERIOD && previous == &idle)
        {
            return;
        }
        self.last = Some((Instant::now(), idle));
        let (decisions, lost) = self
            .ids
            .capture
            .as_ref()
            .map(Capture::take)
            .unwrap_or_default();
        let (imports, missed_imports) = self.imports.as_ref().map(|s| s.take()).unwrap_or_default();
        let (library, missed_library) = self
            .library
            .as_ref()
            .map(|s| s.take(event == "final"))
            .unwrap_or_default();
        slot.send(Sample {
            library,
            missed_library,
            imports,
            missed_imports,
            missed_rechecks: lost,
            decisions,
            event,
            elapsed_ms: self.started.elapsed().as_millis(),
            operation_ms: duration.as_millis(),
            tick_us,
            final_passes,
            finish_failures,
            invalidated_sources,
            error,
            missed: std::mem::take(&mut self.missed),
            process: process::read(),
            download_limit_kib_s: settings.download_kib_per_sec.map(Into::into),
            upload_limit_bytes_per_s: engine.upload_limit_bps().map(Into::into),
            max_downloads: settings.max_downloads.map(Into::into),
            shardis_dht: settings.shardis_dht,
            shardis_port_mapping: settings.shardis_port_mapping,
            seed_after_completion: settings.seed_after_completion,
            smart_queue: settings.smart_queue,
            idle_secs: settings.idle_secs.get(),
            retry_secs: settings.retry_secs.get(),
            magnet: self.lookup.as_ref().map(Lookup::sample),
            counts,
            omitted: queue.entries().len() - tasks.len(),
            tasks,
        });
    }

    pub fn finished(&self) -> bool {
        self.writer.is_finished()
    }

    pub async fn finish(self) -> Result<End> {
        drop(self.ids);
        drop(self.library);
        drop(self.imports);
        drop(self.tx);
        self.writer
            .await?
            .context(crate::i18n::text("Ошибка записи журнала"))
    }
}

fn write_record(
    file: &mut File,
    value: &impl Serialize,
    line: &mut Vec<u8>,
    size: &mut usize,
    limit: usize,
) -> io::Result<bool> {
    line.clear();
    serde_json::to_writer(&mut *line, value)?;
    line.push(b'\n');
    // Leave room for a complete footer, even on a large profile.
    if *size + line.len() + 32 > limit {
        return Ok(false);
    }
    file.write_all(line)?;
    *size += line.len();
    Ok(true)
}

fn write_log(
    mut file: File,
    engine: EngineKind,
    mut rx: mpsc::Receiver<Sample>,
    limit: usize,
) -> io::Result<End> {
    let header = serde_json::json!({
        "event": "start",
        "schema": 1,
        "version": update::VERSION,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "engine": engine,
        "librqbit": librqbit::version(),
        "libtorrent": shardis_libtorrent::version(),
        "period_s": PERIOD.as_secs(),
        "idle_period_s": IDLE_PERIOD.as_secs(),
    });
    let mut line = serde_json::to_vec(&header)?;
    line.push(b'\n');
    file.write_all(&line)?;
    let mut size = line.len();
    let mut end = End::Saved;
    'records: while let Some(sample) = rx.blocking_recv() {
        for decision in &sample.decisions {
            if !write_record(&mut file, decision, &mut line, &mut size, limit)? {
                end = End::Limit;
                break 'records;
            }
        }
        for observation in &sample.imports {
            if !write_record(&mut file, observation, &mut line, &mut size, limit)? {
                end = End::Limit;
                break 'records;
            }
        }
        for observation in &sample.library {
            if !write_record(&mut file, observation, &mut line, &mut size, limit)? {
                end = End::Limit;
                break 'records;
            }
        }
        if !write_record(&mut file, &sample, &mut line, &mut size, limit)? {
            end = End::Limit;
            break;
        }
    }
    let footer: &[u8] = match end {
        End::Saved => b"{\"event\":\"end\"}\n",
        End::Limit => b"{\"event\":\"size_limit\"}\n",
    };
    file.write_all(footer)?;
    file.sync_all()?;
    Ok(end)
}

#[cfg(test)]
mod tests;
