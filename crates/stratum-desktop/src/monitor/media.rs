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

// Numbers and fixed local tags only. Never store raw response headers,
// request parameters or the server-supplied error code in an observation.
#[derive(Default, Serialize)]
pub(crate) struct WikiRequest {
    pub request: &'static str,
    pub started_last_60s: usize,
    pub spacing_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database_lag_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_limit: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_window_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_remaining: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pause_ms: Option<u128>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pause_reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resumed_after: Option<&'static str>,
}

enum Detail {
    Counts(Counts),
    Wiki(WikiRequest),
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
    #[serde(skip_serializing_if = "Option::is_none")]
    wiki: Option<Box<WikiRequest>>,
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
        detail: Option<Detail>,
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
        let (counts, wiki) = match detail {
            Some(Detail::Counts(stats)) => (Some(Box::new(stats)), None),
            Some(Detail::Wiki(mut stats)) => {
                stats.request = tag(stats.request);
                stats.pause_reason = stats.pause_reason.map(tag);
                stats.resumed_after = stats.resumed_after.map(tag);
                (None, Some(Box::new(stats)))
            }
            None => (None, None),
        };
        p.rows.push(Observation {
            event: "library",
            elapsed_ms: self.started.elapsed().as_millis(),
            session: self.session,
            action,
            provider: match provider {
                "local" | "tmdb" | "kinopoisk" | "wikimedia" | "mixed" | "fanart" | "poiskkino" => {
                    provider
                }
                _ => "unknown",
            },
            stage: tag(stage),
            code: tag(code),
            http_status: http_status.filter(|s| (100..=599).contains(s)),
            counts,
            wiki,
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
        sink.push(
            "scan",
            provider,
            stage,
            "snapshot",
            None,
            Some(Detail::Counts(counts())),
        );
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

pub(crate) fn wiki(stage: &'static str, code: &'static str, http: Option<u16>, stats: WikiRequest) {
    if let Some(sink) = active() {
        let action = if stage == "commons" {
            "poster"
        } else {
            "lookup"
        };
        sink.push(
            action,
            "wikimedia",
            stage,
            code,
            http,
            Some(Detail::Wiki(stats)),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wiki_timing_is_numeric_and_the_only_strings_are_fixed_tags() {
        let sink = Sink {
            session: 8,
            started: Instant::now(),
            pending: Mutex::default(),
        };
        let stats = WikiRequest {
            request: "https://SECRET",
            started_last_60s: 127,
            spacing_ms: 420,
            retry_after_s: Some(5),
            database_lag_s: Some(6.75),
            observed_limit: Some(200),
            observed_window_s: Some(60),
            observed_remaining: Some(73),
            pause_ms: Some(5000),
            pause_reason: Some("maxlag"),
            resumed_after: Some("SECRET-path"),
        };
        sink.push(
            "lookup",
            "wikimedia",
            "wikidata",
            "maxlag",
            Some(200),
            Some(Detail::Wiki(stats)),
        );
        for provider in ["mixed", "fanart", "poiskkino"] {
            sink.push(
                "lookup",
                provider,
                "find",
                "service_unavailable",
                None,
                None,
            );
        }
        let rows = serde_json::to_value(sink.take(false).0).unwrap();
        assert!(!rows.to_string().contains("SECRET"));
        let row = &rows[0];
        assert_eq!(row["http_status"], 200);
        assert_eq!(row["wiki"]["started_last_60s"], 127);
        assert_eq!(row["wiki"]["retry_after_s"], 5);
        assert_eq!(row["wiki"]["database_lag_s"], 6.75);
        assert_eq!(row["wiki"]["pause_reason"], "maxlag");
        assert_eq!(row["wiki"]["pause_ms"], 5000);
        assert_eq!(rows[1]["provider"], "mixed");
        assert_eq!(rows[2]["provider"], "fanart");
        assert_eq!(rows[3]["provider"], "poiskkino");
        assert_eq!(rows[1]["code"], "service_unavailable");
    }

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
