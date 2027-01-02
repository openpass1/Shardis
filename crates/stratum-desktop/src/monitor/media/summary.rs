//! One summary per recording. A title lookup can involve several HTTP
//! requests, and an image can succeed after redirects and failed sizes.
//! Keep those units separate and count attempts even if a detail row is lost.
use super::{Counts, Observation};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Default, Serialize)]
pub(super) struct Session {
    pub events: u64,
    pub missed: u64,
    providers: BTreeMap<&'static str, Totals>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_scan: Option<Counts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_scan_ms: Option<u128>,
}

#[derive(Default, Serialize)]
struct Totals {
    requests: u64,
    successful: u64,
    errors: u64,
    redirects: u64,
    cancelled: u64,
    request_ms: u128,
    longest_request_ms: u128,
    results: u64,
    empty: u64,
    uncertain: u64,
    saved: u64,
    selections: u64,
    image_requests: u64,
    image_errors: u64,
    image_ms: u128,
    image_bytes: u64,
    posters_saved: u64,
    poster_failures: u64,
    replacements: u64,
    cache_hits: u64,
    decoded: u64,
}

impl Session {
    pub fn observe(&mut self, row: &Observation) {
        self.events += 1;
        if let Some(counts) = row.counts.as_deref() {
            self.last_scan = Some(*counts);
            self.last_scan_ms = Some(row.elapsed_ms);
            return;
        }
        if row.action == "catalog" {
            return;
        }
        let t = self.providers.entry(row.provider).or_default();
        let duration = if let Some(image) = &row.image {
            // A previous response may have put this host on hold.
            if row.code == "host_paused" {
                return;
            }
            t.image_requests += 1;
            t.image_bytes = t.image_bytes.saturating_add(image.bytes_read);
            t.image_ms = t.image_ms.saturating_add(image.duration_ms);
            Some(image.duration_ms)
        } else if let Some(wiki) = &row.wiki {
            (wiki.started_last_60s > 0).then_some(wiki.duration_ms)
        } else {
            row.duration_ms
        };
        if let Some(ms) = duration {
            t.requests += 1;
            t.request_ms = t.request_ms.saturating_add(ms);
            t.longest_request_ms = t.longest_request_ms.max(ms);
            // HTTP 200 can still be a rejected body or an API-level error.
            match row.code {
                "received" | "received_with_pause" => t.successful += 1,
                "redirect" => t.redirects += 1,
                "cancelled" => t.cancelled += 1,
                _ => {
                    t.errors += 1;
                    t.image_errors += u64::from(row.image.is_some());
                }
            }
            return;
        }
        match (row.action, row.stage, row.code) {
            ("lookup", "result", code) => {
                t.results += 1;
                t.empty += u64::from(code == "empty");
            }
            ("lookup", "match", "uncertain") => t.uncertain += 1,
            ("lookup", "match", "saved") => t.saved += 1,
            ("lookup", "selection", "applied" | "poster_only") => t.selections += 1,
            ("poster", "cache", "saved") => t.posters_saved += 1,
            ("poster", "replacement", "saved") => t.replacements += 1,
            ("poster", "download", "failed")
            | ("poster", "cache", "image_too_large" | "decode_error" | "write_failed") => {
                t.poster_failures += 1;
            }
            ("poster", "cache", "hit" | "already_shown")
            | ("poster", "retry", "cache_hit")
            | ("lookup", "manual", "cached") => t.cache_hits += 1,
            ("poster", "display", "decoded") => t.decoded += 1,
            _ => (),
        }
    }
}
