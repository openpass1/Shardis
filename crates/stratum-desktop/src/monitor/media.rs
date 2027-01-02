//! Bounded, opt-in telemetry shared by the catalog, UI and HTTP workers.
//! Never queue paths, titles, IDs, provider responses or formatted errors.
use std::{
    sync::{Arc, Mutex, Weak},
    time::Instant,
};

use serde::Serialize;

const LIMIT: usize = 1024;
static ACTIVE: Mutex<Weak<Sink>> = Mutex::new(Weak::new());

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct QueueStats {
    pub torrents: usize,
    pub originals: usize,
    pub stopped_originals: usize,
    pub missing_metadata: usize,
    pub not_ready: usize,
    pub no_video: usize,
}

#[derive(Clone, Copy, Default, Serialize)]
pub(crate) struct FileStats {
    pub videos: usize,
    pub pending: usize,
    pub originals_verified: usize,
    pub originals_unverified: usize,
    pub missing: usize,
    pub inaccessible: usize,
    pub size_mismatch: usize,
}

#[derive(Default, Serialize)]
pub(crate) struct Counts {
    pub downloads: bool,
    pub automatic: bool,
    pub linked_posters_enabled: bool,
    pub wiki_with_kp_id: usize,
    pub folders: usize,
    pub queue: QueueStats,
    pub files: FileStats,
    pub cards: usize,
    pub unavailable: usize,
    pub private: usize,
    pub with_description: usize,
    pub cached_covers: usize,
    pub retryable_covers: usize,
    pub no_cover_link: usize,
}

#[derive(Serialize)]
pub(super) struct Observation {
    event: &'static str,
    elapsed_ms: u128,
    session: u64,
    action: &'static str,
    provider: &'static str,
    stage: &'static str,
    code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    counts: Option<Box<Counts>>,
}

#[derive(Default)]
struct Pending {
    rows: Vec<Observation>,
    missed: u64,
    closed: bool,
}

pub(super) struct Sink {
    session: u64,
    started: Instant,
    pending: Mutex<Pending>,
}

impl Sink {
    pub(super) fn subscribe(session: u64, started: Instant) -> Arc<Self> {
        let sink = Arc::new(Self {
            session,
            started,
            pending: Mutex::default(),
        });
        if let Ok(mut active) = ACTIVE.lock() {
            *active = Arc::downgrade(&sink);
        }
        sink
    }

    pub(super) fn pending(&self) -> bool {
        self.pending.lock().is_ok_and(|p| !p.rows.is_empty())
    }

    pub(super) fn take(&self, close: bool) -> (Vec<Observation>, u64) {
        let Ok(mut p) = self.pending.lock() else {
            return (Vec::new(), 1);
        };
        p.closed |= close;
        (std::mem::take(&mut p.rows), std::mem::take(&mut p.missed))
    }

    fn push(
        &self,
        action: &'static str,
        provider: &'static str,
        stage: &'static str,
        code: &'static str,
        http_status: Option<u16>,
        counts: Option<Counts>,
    ) {
        let Ok(mut p) = self.pending.lock() else {
            return;
        };
        if p.closed {
            return;
        }
        if p.rows.len() >= LIMIT {
            p.missed = p.missed.saturating_add(1);
            return;
        }
        p.rows.push(Observation {
            event: "library",
            elapsed_ms: self.started.elapsed().as_millis(),
            session: self.session,
            action,
            provider: match provider {
                "local" | "tmdb" | "kinopoisk" | "wikimedia" => provider,
                _ => "unknown",
            },
            stage: tag(stage),
            code: tag(code),
            http_status: http_status.filter(|s| (100..=599).contains(s)),
            counts: counts.map(Box::new),
        });
    }
}

fn tag(value: &'static str) -> &'static str {
    if (1..=40).contains(&value.len()) && value.bytes().all(|c| c.is_ascii_lowercase() || c == b'_')
    {
        value
    } else {
        "unknown"
    }
}

fn active() -> Option<Arc<Sink>> {
    ACTIVE.lock().ok()?.upgrade()
}

pub(crate) fn snapshot(
    provider: &'static str,
    stage: &'static str,
    counts: impl FnOnce() -> Counts,
) {
    if let Some(sink) = active() {
        sink.push("scan", provider, stage, "snapshot", None, Some(counts()));
    }
}

pub(crate) fn operation(provider: &'static str, stage: &'static str, code: &'static str) {
    if let Some(sink) = active() {
        sink.push("catalog", provider, stage, code, None, None);
    }
}

pub(crate) fn lookup(
    provider: &'static str,
    stage: &'static str,
    code: &'static str,
    http: Option<u16>,
) {
    if let Some(sink) = active() {
        sink.push("lookup", provider, stage, code, http, None);
    }
}

pub(crate) fn poster(
    provider: &'static str,
    stage: &'static str,
    code: &'static str,
    http: Option<u16>,
) {
    if let Some(sink) = active() {
        sink.push("poster", provider, stage, code, http, None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_buffer_rejects_untrusted_tags_and_closes_at_the_final_sample() {
        let sink = Sink {
            session: 5,
            started: Instant::now(),
            pending: Mutex::default(),
        };
        for _ in 0..LIMIT + 2 {
            sink.push(
                "poster",
                "SECRET",
                "https://SECRET",
                "SECRET-path",
                Some(999),
                None,
            );
        }
        let (rows, missed) = sink.take(false);
        assert_eq!((rows.len(), missed), (LIMIT, 2));
        assert!(!serde_json::to_string(&rows).unwrap().contains("SECRET"));
        assert_eq!(rows[0].http_status, None);
        assert!(!sink.pending());
        sink.take(true);
        sink.push("lookup", "tmdb", "details", "started", None, None);
        assert!(!sink.pending());
    }
}
