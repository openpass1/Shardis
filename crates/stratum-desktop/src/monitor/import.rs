//! One subscription per opt-in recording. The wizard runs outside the queue,
//! so rejected profile entries must reach the writer even without a task ID.
use std::{
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use serde::Serialize;
use shardis::recheck::Capture;

// Bound unflushed observations, not the number of torrents in the profile.
// A row can have multiple outcomes. Reserve space for summaries on overflow.
const ROW_LIMIT: usize = 32_768;
const LIMIT: usize = ROW_LIMIT + 64;
static ACTIVE: Mutex<Weak<Sink>> = Mutex::new(Weak::new());
static NEXT: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct ImportCounts {
    pub found: usize,
    pub available: usize,
    pub selected: usize,
    pub verified: usize,
    pub reused: usize,
    pub skipped: usize,
    pub failed: usize,
    pub added: usize,
    pub paused: usize,
    pub started: usize,
    pub start_failed: usize,
    pub post_save_failed: usize,
    pub bytes_read: u64,
    pub cancelled: bool,
}

#[derive(Serialize)]
pub(super) struct Observation {
    event: &'static str,
    elapsed_ms: u128,
    session: u64,
    operation: u64,
    client: &'static str,
    source: &'static str,
    phase: &'static str,
    stage: &'static str,
    code: &'static str,
    row: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recheck_task: Option<u64>,
    bytes_read: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    counts: Option<Box<ImportCounts>>,
}

#[derive(Default)]
struct Pending {
    current: u64,
    operation: u64,
    source: &'static str,
    phase: &'static str,
    rows: Vec<Observation>,
    lost: u64,
}

pub(super) struct Sink {
    capture: Capture,
    session: u64,
    started: Instant,
    pending: Mutex<Pending>,
}

impl Sink {
    pub fn subscribe(capture: Capture, started: Instant) -> Arc<Self> {
        let sink = Arc::new(Self {
            session: capture.task(""),
            capture,
            started,
            pending: Mutex::default(),
        });
        if let Ok(mut active) = ACTIVE.lock() {
            *active = Arc::downgrade(&sink);
        }
        sink
    }

    pub fn pending(&self) -> bool {
        self.pending.lock().is_ok_and(|p| !p.rows.is_empty())
    }

    pub fn take(&self) -> (Vec<Observation>, u64) {
        let Ok(mut pending) = self.pending.lock() else {
            return (Vec::new(), 1);
        };
        (
            std::mem::take(&mut pending.rows),
            std::mem::take(&mut pending.lost),
        )
    }
}

// Only static machine-readable tags are accepted. Never format a parser
// error, profile key, file path, tracker, or magnet into a diagnostic tag.
fn tag(value: &'static str) -> &'static str {
    if (1..=48).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        value
    } else {
        "unknown"
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ImportLog {
    serial: u64,
    client: &'static str,
}

enum Detail<'a> {
    Source(&'static str),
    Row,
    Saved(&'a str),
    Summary(ImportCounts),
}

impl ImportLog {
    pub fn new(client: &'static str) -> Self {
        Self {
            serial: NEXT.fetch_add(1, Ordering::Relaxed),
            client: match client {
                "utorrent" | "bittorrent" | "qbittorrent" => client,
                _ => "unknown",
            },
        }
    }

    pub fn begin(self, phase: &'static str, source: &'static str) {
        let source = match source {
            "resume.dat" | "BT_backup" | "torrents.db" => source,
            _ => "unknown",
        };
        self.send(0, phase, "begin", 0, Detail::Source(source));
    }

    pub fn row(self, index: usize, stage: &'static str, code: &'static str, read_bytes: u64) {
        self.send(index, stage, code, read_bytes, Detail::Row);
    }

    pub fn added(self, index: usize, read_bytes: u64, key: &str) {
        self.send(index, "save", "added", read_bytes, Detail::Saved(key));
    }

    pub fn finish(self, phase: &'static str, counts: ImportCounts) {
        self.send(
            0,
            phase,
            "finish",
            counts.bytes_read,
            Detail::Summary(counts),
        );
    }

    fn send(
        self,
        index: usize,
        stage: &'static str,
        code: &'static str,
        bytes_read: u64,
        detail: Detail<'_>,
    ) {
        let Some(sink) = ACTIVE.lock().ok().and_then(|active| active.upgrade()) else {
            return;
        };
        let Ok(mut p) = sink.pending.lock() else {
            return;
        };
        // The import dialog runs one worker at a time. Number its scans
        // within this log, without disclosing any scans before recording.
        if self.serial != p.current || p.operation == 0 {
            p.current = self.serial;
            p.operation += 1;
            p.source = "unknown";
            p.phase = "unknown";
        }
        if let Detail::Source(source) = detail {
            p.source = source;
            if stage != "source" {
                p.phase = tag(stage);
            }
        }
        if p.rows.len() >= if index == 0 { LIMIT } else { ROW_LIMIT } {
            p.lost += 1;
            return;
        }
        let row = Observation {
            event: "import",
            elapsed_ms: sink.started.elapsed().as_millis(),
            session: sink.session,
            operation: p.operation,
            client: tag(self.client),
            source: p.source,
            phase: p.phase,
            stage: tag(stage),
            code: tag(code),
            row: (index != 0).then_some(index),
            // Only the existing per-recording alias crosses to the writer.
            recheck_task: match detail {
                Detail::Saved(key) => Some(sink.capture.task(key)),
                _ => None,
            },
            bytes_read,
            counts: match detail {
                Detail::Summary(counts) => Some(Box::new(counts)),
                _ => None,
            },
        };
        p.rows.push(row);
    }
}
