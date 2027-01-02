//! Bounded, opt-in telemetry shared by the catalog, UI and HTTP workers.
//! Never queue paths, titles, IDs, provider responses or formatted errors.
mod summary;
mod trace;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Instant,
};

use serde::Serialize;
use summary::Session;
use trace::Numbers;
pub(crate) use trace::{LookupRequest, Trace, card_number};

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

#[derive(Clone, Copy, Default, Serialize)]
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
    pub duration_ms: u128,
    pub bytes_read: u64,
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

#[derive(Default, Serialize)]
pub(crate) struct PosterRequest {
    pub bytes_read: u64,
    pub duration_ms: u128,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_length: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pause_ms: Option<u128>,
}

enum Detail {
    Counts(Counts),
    Wiki(WikiRequest),
    Image(PosterRequest),
    Request(u128),
}

#[derive(Default, Serialize)]
pub(super) struct Observation {
    event: &'static str,
    elapsed_ms: u128,
    session: u64,
    #[serde(flatten)]
    numbers: Numbers,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    image: Option<Box<PosterRequest>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u128>,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<Box<Session>>,
}

#[derive(Default)]
struct Pending {
    rows: Vec<Observation>,
    missed: u64,
    closed: bool,
    cards: HashMap<i64, u64>,
    operations: u64,
    totals: Session,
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
        if close && !p.closed {
            p.closed = true;
            p.cards.clear();
            if p.totals.events != 0 {
                // Reserve this one extra row even when the event buffer is full.
                // The recorder already reserves a channel slot for its final sample.
                let summary = std::mem::take(&mut p.totals);
                p.rows.push(Observation {
                    event: "library",
                    elapsed_ms: self.started.elapsed().as_millis(),
                    session: self.session,
                    action: "summary",
                    provider: "mixed",
                    stage: "session",
                    code: "complete",
                    summary: Some(Box::new(summary)),
                    ..Default::default()
                });
            }
        }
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
        let mut row = Observation {
            event: "library",
            elapsed_ms: self.started.elapsed().as_millis(),
            session: self.session,
            numbers: trace::numbers(),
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
            ..Default::default()
        };
        match detail {
            Some(Detail::Counts(stats)) => row.counts = Some(Box::new(stats)),
            Some(Detail::Wiki(mut stats)) => {
                stats.request = tag(stats.request);
                stats.pause_reason = stats.pause_reason.map(tag);
                stats.resumed_after = stats.resumed_after.map(tag);
                row.wiki = Some(Box::new(stats));
            }
            Some(Detail::Image(stats)) => row.image = Some(Box::new(stats)),
            Some(Detail::Request(ms)) => row.duration_ms = Some(ms),
            None => (),
        }
        p.totals.observe(&row);
        if p.rows.len() >= LIMIT {
            p.missed += 1;
            p.totals.missed += 1;
        } else {
            p.rows.push(row);
        }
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
    let active = ACTIVE.lock().ok()?;
    if trace::matches_recording(&active) {
        active.upgrade()
    } else {
        None
    }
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

pub(crate) fn poster_request(
    provider: &'static str,
    stage: &'static str,
    code: &'static str,
    http: Option<u16>,
    request: PosterRequest,
) {
    if let Some(sink) = active() {
        sink.push(
            "poster",
            provider,
            stage,
            code,
            http,
            Some(Detail::Image(request)),
        );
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
            duration_ms: 142,
            bytes_read: 300,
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
        let summary = serde_json::to_value(sink.take(true).0).unwrap();
        assert_eq!(summary[0]["summary"]["events"], LIMIT + 2);
        assert_eq!(summary[0]["summary"]["missed"], 2);
        assert!(!summary.to_string().contains("SECRET"));
        assert!(sink.take(true).0.is_empty());
        sink.push("lookup", "tmdb", "details", "started", None, None);
        assert!(!sink.pending());
    }

    #[tokio::test]
    async fn anonymous_numbers_follow_the_task_and_expire_with_recording() {
        // The global subscription is also used by recorder integration tests.
        const CHILD: &str = "SHARDIS_TEST_MEDIA_NUMBERS";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(result.status.success(), "{result:?}");
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
            return;
        }

        let id = 987654321;
        let inactive = Trace::new(id);
        assert!(card_number(id).is_none());
        let sink = Sink::subscribe(4, Instant::now());
        let card = card_number(id).unwrap();
        let other = card_number(id + 1).unwrap();
        assert_ne!(card, other);
        let first = Trace::new(id);
        let second = Trace::new(id + 1);
        assert!(first.is_current());
        assert!(!inactive.is_current());
        inactive.run(|| lookup("tmdb", "manual", "stale", None));
        tokio::join!(
            first.scope(async {
                let request = LookupRequest::new("tmdb", "search");
                request.status(200);
                tokio::task::yield_now().await;
                request.report("body_failed", Some(200));
                Trace::current()
                    .candidate(0)
                    .run(|| lookup("tmdb", "year", "match", None));
            }),
            second.scope(async {
                let request = LookupRequest::new("tmdb", "details");
                request.status(200);
                // Drop on cancellation, before the body is available.
            })
        );
        first.run(|| lookup("tmdb", "result", "empty", None));
        let rows = serde_json::to_value(sink.take(false).0).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 4);
        assert!(!rows.to_string().contains(&id.to_string()));
        for row in rows.as_array().unwrap() {
            if row["stage"] == "details" {
                assert_eq!(row["code"], "cancelled");
                assert_eq!(row["http_status"], 200);
                assert_eq!(row["card"], other);
                assert_eq!(row["operation"], 2);
            } else {
                assert_eq!(row["card"], card);
                assert_eq!(row["operation"], 1);
            }
            if row["stage"] == "year" {
                assert_eq!(row["candidate"], 1);
            } else {
                assert!(row.get("candidate").is_none());
            }
        }
        let totals = serde_json::to_value(sink.take(true).0).unwrap();
        let tmdb = &totals[0]["summary"]["providers"]["tmdb"];
        assert_eq!(tmdb["requests"], 2);
        assert_eq!(tmdb["errors"], 1);
        assert_eq!(tmdb["cancelled"], 1);
        assert_eq!(tmdb["empty"], 1);
        assert!(card_number(id).is_none());
        assert!(!first.is_current());
        let next = Sink::subscribe(4, Instant::now());
        assert!(!first.is_current());
        first.run(|| lookup("tmdb", "search", "stale", None));
        assert!(!next.pending());
        Trace::new(id).run(|| lookup("tmdb", "result", "empty", None));
        let rows = serde_json::to_value(next.take(true).0).unwrap();
        assert_eq!(rows[0]["operation"], 1);
        assert_eq!(rows[1]["summary"]["events"], 1);
    }

    #[test]
    fn summary_counts_http_attempts_and_cache_outcomes_separately() {
        let sink = Sink {
            session: 8,
            started: Instant::now(),
            pending: Mutex::default(),
        };
        for (code, bytes) in [
            ("redirect", 0),
            ("body_interrupted", 19),
            ("received", 220),
            ("host_paused", 0),
        ] {
            sink.push(
                "poster",
                "kinopoisk",
                "kp_preview",
                code,
                None,
                Some(Detail::Image(PosterRequest {
                    bytes_read: bytes,
                    duration_ms: 12,
                    ..Default::default()
                })),
            );
        }
        sink.push("poster", "kinopoisk", "cache", "saved", None, None);
        sink.push("poster", "kinopoisk", "retry", "cache_hit", None, None);
        sink.take(false);
        sink.push(
            "lookup",
            "wikimedia",
            "wikidata",
            "api_busy",
            Some(200),
            Some(Detail::Wiki(WikiRequest {
                started_last_60s: 3,
                duration_ms: 32,
                ..Default::default()
            })),
        );
        let rows = serde_json::to_value(sink.take(true).0).unwrap();
        let providers = &rows[1]["summary"]["providers"];
        let kp = &providers["kinopoisk"];
        assert_eq!(kp["requests"], 3);
        assert_eq!(kp["request_ms"], 36);
        assert_eq!(kp["image_ms"], 36);
        assert_eq!(kp["image_errors"], 1);
        assert_eq!(kp["successful"], 1);
        assert_eq!(kp["errors"], 1);
        assert_eq!(kp["redirects"], 1);
        assert_eq!(kp["image_bytes"], 239);
        assert_eq!(kp["posters_saved"], 1);
        assert_eq!(kp["cache_hits"], 1);
        assert_eq!(providers["wikimedia"]["errors"], 1);
        assert_eq!(providers["wikimedia"]["longest_request_ms"], 32);
    }
}
