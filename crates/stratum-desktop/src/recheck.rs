//! Observations at the decision point, including before the first queue tick
//! and after the last one. No file names or torrent identifiers leave here.
pub mod failure;

use std::{
    sync::{Arc, Mutex, Weak},
    time::Instant,
};

use serde::Serialize;
use sha2::{Digest, Sha256};

const LIMIT: usize = 16_384;
static ACTIVE: Mutex<Weak<Sink>> = Mutex::new(Weak::new());

#[derive(Serialize)]
pub struct Decision {
    event: &'static str,
    version: &'static str,
    session: u64,
    task: Option<u64>,
    elapsed_ms: u128,
    stage: &'static str,
    reason: &'static str,
    file: Option<u32>,
    bytes_read: u64,
    mismatched_pieces: Option<u64>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    scan: Option<ScanCounts>,
}

#[derive(Serialize)]
pub(crate) struct ScanCounts {
    pub pieces_read: u64,
    pub pieces_restored: u64,
    pub bytes_restored: u64,
}

#[derive(Default)]
struct Pending {
    rows: Vec<Decision>,
    lost: u64,
}

struct Sink {
    salt: [u8; 32],
    started: Instant,
    buffer: Mutex<Pending>,
}

// Shardis has one queue worker per desktop process. The weak subscription
// cannot keep a log, a file, or the user's consent alive on its own.
#[derive(Clone)]
pub struct Capture(Arc<Sink>);

impl Capture {
    pub fn begin(salt: [u8; 32], started: Instant) -> Self {
        let sink = Arc::new(Sink {
            salt,
            started,
            buffer: Mutex::default(),
        });
        if let Ok(mut active) = ACTIVE.lock() {
            *active = Arc::downgrade(&sink);
        }
        Self(sink)
    }

    pub fn task(&self, key: &str) -> u64 {
        self.0.alias(key)
    }

    pub fn pending(&self) -> bool {
        self.0.buffer.lock().is_ok_and(|b| !b.rows.is_empty())
    }

    pub fn take(&self) -> (Vec<Decision>, u64) {
        let Ok(mut buffer) = self.0.buffer.lock() else {
            return (Vec::new(), 1);
        };
        let batch = std::mem::take(&mut *buffer);
        (batch.rows, batch.lost)
    }
}

impl Sink {
    fn alias(&self, key: &str) -> u64 {
        let value = Sha256::new()
            .chain_update(self.salt)
            .chain_update(key)
            .finalize();
        // Keep numbers exactly representable in JSON readers using doubles.
        u64::from_le_bytes(value[..8].try_into().unwrap()) >> 11
    }
}

pub fn event(
    key: &str,
    stage: &'static str,
    reason: &'static str,
    file: Option<u32>,
    bytes: u64,
    mismatched: Option<u64>,
) {
    record(key, stage, reason, file, bytes, mismatched, None);
}

pub(crate) fn scan_result(
    key: &str,
    reason: &'static str,
    file: Option<u32>,
    bytes: u64,
    mismatched: u64,
    counts: ScanCounts,
) {
    record(
        key,
        "scan_result",
        reason,
        file,
        bytes,
        Some(mismatched),
        Some(counts),
    );
}

fn record(
    key: &str,
    stage: &'static str,
    reason: &'static str,
    file: Option<u32>,
    bytes: u64,
    mismatched: Option<u64>,
    scan: Option<ScanCounts>,
) {
    let Some(sink) = ACTIVE.lock().ok().and_then(|weak| weak.upgrade()) else {
        return;
    };
    let Ok(mut buffer) = sink.buffer.lock() else {
        return;
    };
    // Reserve room for task outcomes, queue save and shutdown even if
    // thousands of individual files are on a volume without a journal.
    let ceiling = if stage.ends_with("_file") {
        LIMIT - 2048
    } else if stage == "shutdown" {
        LIMIT
    } else {
        LIMIT - 16
    };
    if buffer.rows.len() >= ceiling {
        buffer.lost += 1;
        return;
    }
    buffer.rows.push(Decision {
        event: "recheck",
        version: crate::update::VERSION,
        session: sink.alias(""),
        task: (!key.is_empty()).then(|| sink.alias(key)),
        elapsed_ms: sink.started.elapsed().as_millis(),
        stage,
        reason,
        file,
        bytes_read: bytes,
        mismatched_pieces: mismatched,
        scan,
    });
}
