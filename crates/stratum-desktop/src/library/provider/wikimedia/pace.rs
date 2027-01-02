//! One serial queue for every Wikimedia API. Different hosts can alternate
//! more quickly, but share a long-run limit and all server-requested pauses.
use super::{Error, Instant, Value, limited, message, unavailable};
use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

const PER_SITE: Duration = Duration::from_millis(1100);
const ANY_SITE: Duration = Duration::from_millis(650);
// At most 60 starts in any minute, with up to two intervals of credit.
const AVERAGE: Duration = Duration::from_millis(1050);
const CREDIT: Duration = Duration::from_millis(2100);
const DEFAULT_PAUSE: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct Pace {
    site: BTreeMap<&'static str, Instant>,
    any: Option<Instant>,
    average: Option<Instant>,
    pause: Option<(Instant, Duration)>,
    unknown_search: bool,
}

impl Pace {
    pub fn due(&self, site: &'static str, now: Instant) -> Option<Instant> {
        if self
            .pause
            .is_some_and(|(start, delay)| now.saturating_duration_since(start) < delay)
        {
            return None;
        }
        let average = self.average.and_then(|t| t.checked_sub(CREDIT));
        Some(
            now.max(self.site.get(site).copied().unwrap_or(now))
                .max(self.any.unwrap_or(now))
                .max(average.unwrap_or(now)),
        )
    }

    pub fn started(&mut self, site: &'static str, now: Instant) {
        self.any = Some(now + ANY_SITE);
        self.site.insert(site, now + PER_SITE);
        self.average = Some(now.max(self.average.unwrap_or(now)) + AVERAGE);
    }

    pub fn back_off(&mut self, now: Instant, wall: SystemTime, header: Option<&str>) {
        let delay = super::super::retry_delay(wall, header)
            .unwrap_or(DEFAULT_PAUSE)
            .max(Duration::from_secs(2));
        // A shorter subsequent instruction never cancels an active pause.
        if self.pause.is_none_or(|(start, old)| {
            old.saturating_sub(now.saturating_duration_since(start)) <= delay
        }) {
            self.pause = Some((now, delay));
        }
    }

    pub fn search_succeeded(&mut self) {
        self.unknown_search = false;
    }

    // Never log a server-supplied code or message: either can echo the title.
    // Unknown HTTP 200 errors can be title-specific. Allow exactly one such
    // search failure until a valid wbsearchentities result follows.
    pub fn api_failure(
        &mut self,
        search: bool,
        error: &Value,
        now: Instant,
    ) -> (&'static str, Error) {
        let Some(code) = error["code"]
            .as_str()
            .filter(|s| (1..=128).contains(&s.len()))
        else {
            return ("api_error", Error::Service(unavailable()));
        };
        let code = code.to_ascii_lowercase();
        let contains = |keys: &[&str]| keys.iter().any(|key| code.contains(key));
        if contains(&[
            "maxlag",
            "ratelimit",
            "rate-limit",
            "throttl",
            "too-many",
            "quota",
            "busy",
        ]) {
            self.pause = Some((now, DEFAULT_PAUSE));
            let reason = if code == "maxlag" {
                "maxlag"
            } else {
                "rate_limited"
            };
            return (reason, Error::Service(limited()));
        }
        if contains(&[
            "denied",
            "forbid",
            "access",
            "auth",
            "login",
            "log-in",
            "logged",
            "permission",
            "token",
            "block",
            "banned",
            "captcha",
            "abuse",
            "rights",
            "assert",
            "protect",
            "restricted",
            "disabled",
            "readonly",
            "read-only",
            "writeapidisabled",
        ]) {
            return ("api_denied", Error::Service(unavailable()));
        }
        if !search
            || contains(&[
                "internal",
                "server",
                "backend",
                "database",
                "dbquery",
                "exception",
                "timeout",
                "unavailable",
                "network",
                "limit",
                "missingparam",
                "language",
                "badtoken",
            ])
        {
            return ("api_error", Error::Service(unavailable()));
        }
        let search_param = ["name", "param", "parameter"]
            .iter()
            .any(|k| error[*k] == "search" || error["data"][*k] == "search");
        if matches!(
            code.as_str(),
            "badsearch"
                | "bad-query"
                | "invalidquery"
                | "invalidtitle"
                | "badtitle"
                | "invalid-search"
                | "search-too-long"
                | "searchtoolong"
                | "cirrussearch-query-too-long"
                | "paramvalidator-stringtoolong"
                | "stringtoolong"
        ) || (search_param && (code.starts_with("paramvalidator-") || code == "badvalue"))
        {
            return (
                "invalid_search",
                Error::Item(message(
                    "Викиданные отклонили запрос. Попробуйте другое название.",
                    "Wikidata rejected this query. Try a different title.",
                )),
            );
        }
        if self.unknown_search {
            return ("repeated_api_error", Error::Service(unavailable()));
        }
        self.unknown_search = true;
        (
            "search_error",
            Error::Item(message(
                "Викиданные не смогли обработать этот запрос. Попробуйте уточнить название.",
                "Wikidata could not process this query. Try refining the title.",
            )),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stagger_hosts_but_bound_all_requests_together() {
        let start = Instant::now();
        let mut pace = Pace::default();
        let mut starts = Vec::new();
        for site in ["wikidata", "wikidata", "wiki_ru", "wiki_en", "commons"]
            .into_iter()
            .cycle()
            .take(180)
        {
            let now = starts.last().copied().unwrap_or(start);
            let time = pace.due(site, now).unwrap();
            // No hard minute boundary. A busy client will never stall
            // for a long reset or use up a film's 25 s deadline waiting.
            assert!(time - now <= PER_SITE);
            pace.started(site, time);
            starts.push(time);
        }
        assert_eq!(starts[1] - start, PER_SITE);
        assert_eq!(starts[3] - start, PER_SITE + ANY_SITE * 2);
        assert!(starts.windows(2).all(|s| s[1] - s[0] >= ANY_SITE));
        assert!(
            starts
                .windows(61)
                .all(|s| s[60] - s[0] >= Duration::from_secs(60))
        );
    }

    #[test]
    fn seconds_dates_and_maxlag_apply_to_every_site_even_after_partial_success() {
        let wall = SystemTime::UNIX_EPOCH + Duration::from_secs(1_900_000_000);
        let now = Instant::now();
        let date = httpdate::fmt_http_date(wall + Duration::from_secs(125));
        for (header, seconds) in [
            (Some("90"), 90),
            (Some(date.as_str()), 125),
            (Some("invalid"), 60),
            (None, 60),
        ] {
            let mut pace = Pace::default();
            pace.back_off(now, wall, header);
            pace.back_off(now, wall, Some("2"));
            pace.search_succeeded();
            let deadline = now + Duration::from_secs(seconds);
            for site in ["wiki_ru", "wiki_en", "wikidata", "commons"] {
                assert!(
                    pace.due(site, deadline - Duration::from_millis(1))
                        .is_none()
                );
                assert_eq!(pace.due(site, deadline), Some(deadline));
            }
        }
        let mut pace = Pace::default();
        let response = json!({"code":"maxlag"});
        let (tag, problem) = pace.api_failure(false, &response, now);
        assert_eq!(tag, "maxlag");
        assert!(matches!(problem, Error::Service(_)));
        assert!(pace.due("wiki_en", now + Duration::from_secs(59)).is_none());
    }

    #[test]
    fn one_rejected_title_does_not_stop_a_batch_but_service_failures_do() {
        let now = Instant::now();
        let mut pace = Pace::default();
        for code in [
            "badsearch",
            "invalidtitle",
            "search-too-long",
            "paramvalidator-stringtoolong",
        ] {
            let (tag, err) = pace.api_failure(true, &json!({"code":code,"info":"PRIVATE"}), now);
            assert_eq!(tag, "invalid_search");
            assert!(matches!(err, Error::Item(_)));
            assert!(!err.into_message().contains("PRIVATE"));
        }
        let unknown = json!({"code":"PRIVATE","info":"PRIVATE"});
        assert!(matches!(
            pace.api_failure(false, &unknown, now).1,
            Error::Service(_)
        ));
        let (tag, err) = pace.api_failure(true, &unknown, now);
        assert_eq!(tag, "search_error");
        assert!(matches!(err, Error::Item(_)));
        assert!(!err.into_message().contains("PRIVATE"));
        assert!(matches!(
            pace.api_failure(true, &unknown, now).1,
            Error::Service(_)
        ));
        pace.search_succeeded();
        assert!(matches!(
            pace.api_failure(true, &unknown, now).1,
            Error::Item(_)
        ));
        for code in [
            "maxlag",
            "ratelimited",
            "readonly",
            "readapidenied",
            "blocked",
            "badtoken",
            "internal_api_error_DbError",
            "permissiondenied",
        ] {
            let mut pace = Pace::default();
            let (_, err) = pace.api_failure(true, &json!({"code":code}), now);
            assert!(matches!(err, Error::Service(_)), "{code}");
        }
    }
}
