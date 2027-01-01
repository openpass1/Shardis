//! Opt-in recordings for a single process lifetime. Build a whitelist of
//! metrics on the queue worker. Only those values cross to the file writer.
mod process;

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
use stratum_core::{EngineKind, Entry, Status};
use tokio::{sync::mpsc, task};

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
    event: &'static str,
    elapsed_ms: u128,
    operation_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    tick_us: Option<TickMicros>,
    error: bool,
    missed: u64,
    process: process::Process,
    download_limit_kib_s: Option<u32>,
    upload_limit_bytes_per_s: Option<u32>,
    max_downloads: Option<u32>,
    counts: Counts,
    omitted: usize,
    tasks: Vec<Transfer>,
}

#[derive(Serialize)]
struct Transfer {
    id: u64,
    state: &'static str,
    forced: bool,
    progress_bytes: u64,
    repair: bool,
    complete: bool,
    stats: Option<Stats>,
}

#[derive(Serialize)]
struct Stats {
    download_bytes_per_s: u64,
    upload_bytes_per_s: u64,
    uploaded_bytes: u64,
    seeds: u32,
    peers: u32,
    discovered: u32,
    shardis: Option<Health>,
}

#[derive(Serialize)]
struct Health {
    incoming: u32,
    seed_dials: u64,
    seed_outgoing: u32,
    seed_uploaded_bytes: u64,
    listening: bool,
    utp_listening: bool,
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
        Self {
            incoming: s.incoming,
            seed_dials: s.seed_dials,
            seed_outgoing: s.seed_outgoing,
            seed_uploaded_bytes: s.seed_uploaded_bytes,
            listening: s.listen_port != 0,
            utp_listening: s.utp_listening,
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

// Keys are used only for correlating successive snapshots in memory. Removed
// or omitted entries do not grow the map, and IDs are local to one recording.
#[derive(Default)]
struct Ids {
    last: u64,
    active: HashMap<String, u64>,
}

impl Ids {
    fn collect<'a>(
        &mut self,
        entries: &[Entry],
        snapshot: impl Fn(&Entry) -> Option<&'a Snapshot>,
        checking: impl Fn(&str) -> bool,
    ) -> (Counts, Vec<Transfer>) {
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
                let (key, id) = previous.remove_entry(key).unwrap_or_else(|| {
                    self.last += 1;
                    (key.to_owned(), self.last)
                });
                self.active.insert(key, id);
                rows.push(Transfer {
                    id,
                    state,
                    forced: e.forced(),
                    progress_bytes: e.transfer_downloaded(),
                    repair: e.repair_file().is_some(),
                    complete: e.complete(),
                    stats: s.map(Stats::from),
                });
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
        if counts.downloading + counts.checking + counts.stopping > 0 {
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

pub struct Recorder {
    started: Instant,
    last: Option<(Instant, Option<Idle>)>,
    last_probe: Option<Instant>,
    ids: Ids,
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
        return Err(io::Error::other("Недопустимая папка журнала"));
    }
    tempfile::Builder::new()
        .prefix("Shardis-")
        .suffix(".jsonl")
        .tempfile_in(folder)?
        .keep()
        .map_err(|e| e.error)
}

impl Recorder {
    pub async fn start(folder: PathBuf, engine: EngineKind) -> Result<(Self, PathBuf)> {
        let (file, path) = task::spawn_blocking(move || create_log(&folder)).await??;
        let (tx, rx) = mpsc::channel(5);
        let writer = task::spawn_blocking(move || write_log(file, engine, rx, MAX_BYTES));
        Ok((
            Self {
                started: Instant::now(),
                last: None,
                last_probe: None,
                ids: Ids::default(),
                missed: 0,
                tx,
                writer,
            },
            path,
        ))
    }

    pub fn record(
        &mut self,
        engine: &Engine,
        event: &'static str,
        duration: Duration,
        error: bool,
        tick_us: Option<TickMicros>,
    ) {
        let periodic = event == "tick" && !error && duration < Duration::from_secs(1);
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
        let idle = Idle::observe(&counts, &tasks);
        if periodic
            && idle.is_some()
            && self
                .last
                .as_ref()
                .is_some_and(|(t, previous)| t.elapsed() < IDLE_PERIOD && previous == &idle)
        {
            return;
        }
        self.last = Some((Instant::now(), idle));
        slot.send(Sample {
            event,
            elapsed_ms: self.started.elapsed().as_millis(),
            operation_ms: duration.as_millis(),
            tick_us,
            error,
            missed: std::mem::take(&mut self.missed),
            process: process::read(),
            download_limit_kib_s: settings.download_kib_per_sec.map(Into::into),
            upload_limit_bytes_per_s: engine.upload_limit_bps().map(Into::into),
            max_downloads: settings.max_downloads.map(Into::into),
            counts,
            omitted: queue.entries().len() - tasks.len(),
            tasks,
        });
    }

    pub fn finished(&self) -> bool {
        self.writer.is_finished()
    }

    pub async fn finish(self) -> Result<End> {
        drop(self.tx);
        self.writer.await?.context("Ошибка записи журнала")
    }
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
    while let Some(sample) = rx.blocking_recv() {
        line.clear();
        serde_json::to_writer(&mut line, &sample)?;
        line.push(b'\n');
        if size + line.len() + 32 > limit {
            end = End::Limit;
            break;
        }
        file.write_all(&line)?;
        size += line.len();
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
