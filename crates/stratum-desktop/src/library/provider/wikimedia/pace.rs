//! One serial queue for all Wikimedia API calls, including both Wikipedia
//! editions and Commons. Count starts, not replies, so cancellations count too.
use super::{Error, Instant, Value, limited, media::WikiRequest, message, unavailable};
use std::{
    collections::VecDeque,
    time::{Duration, SystemTime},
};

const MINUTE: Duration = Duration::from_secs(60);
const MAX_STARTS: usize = 190;
const MIN_SPACING_MS: u64 = 316;
const INITIAL_SPACING_MS: u64 = 500;
const MAX_SPACING_MS: u64 = 2_500;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Reason {
    Rate,
    Maxlag,
    Busy { wikidata: bool },
    Unavailable,
    Quota,
    RetryAfter,
}

impl Reason {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Rate => "rate_limited",
            Self::Maxlag => "maxlag",
            Self::Busy { .. } => "api_busy",
            Self::Unavailable => "service_unavailable",
            Self::Quota => "quota_exhausted",
            Self::RetryAfter => "retry_after",
        }
    }

    fn message(self) -> String {
        match self {
            Self::Rate => limited(),
            Self::Maxlag => message("Викимедиа обновляет данные", "Wikimedia is catching up"),
            Self::Busy { wikidata: true } => message("Викиданные заняты", "Wikidata is busy"),
            Self::Busy { wikidata: false } => message("Викимедиа занята", "Wikimedia is busy"),
            Self::Unavailable => message(
                "Викимедиа временно недоступна",
                "Wikimedia is temporarily unavailable",
            ),
            Self::Quota => message(
                "Лимит запросов Викимедиа исчерпан",
                "Wikimedia request quota exhausted",
            ),
            Self::RetryAfter => {
                message("Викимедиа просит подождать", "Wikimedia requested a pause")
            }
        }
    }

    pub fn from_api(error: &Value, wikidata: bool) -> Option<Self> {
        let code = error["code"]
            .as_str()
            .filter(|s| s.len() <= 128)?
            .to_ascii_lowercase();
        let contains = |keys: &[&str]| keys.iter().any(|key| code.contains(key));
        if contains(&["maxlag"]) {
            Some(Self::Maxlag)
        } else if contains(&["quota"]) {
            Some(Self::Quota)
        } else if contains(&["ratelimit", "rate-limit", "throttl", "too-many"]) {
            Some(Self::Rate)
        } else if contains(&["busy"]) {
            Some(Self::Busy { wikidata })
        } else {
            None
        }
    }

    fn fallback(self, failures: u32) -> Duration {
        let base = match self {
            Self::Maxlag => 5,
            Self::Busy { .. } | Self::Unavailable => 10,
            Self::Rate | Self::Quota | Self::RetryAfter => 60,
        };
        // Add up to one second of jitter only to our own estimates.
        let jitter = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_millis();
        Duration::from_secs(base << failures.min(4)) + Duration::from_millis(jitter.into())
    }
}

pub(super) fn denied() -> Error {
    Error::Service(message(
        "Доступ к Викимедиа запрещён",
        "Wikimedia access denied",
    ))
}

struct Pause {
    start: Instant,
    delay: Duration,
    reason: Reason,
}

impl Pause {
    fn remaining(&self, now: Instant) -> Duration {
        self.delay
            .saturating_sub(now.saturating_duration_since(self.start))
    }
}

pub(super) struct Pace {
    starts: VecDeque<Instant>,
    spacing_ms: u64,
    pause: Option<Pause>,
    failures: u32,
    unknown_search: bool,
}

impl Default for Pace {
    fn default() -> Self {
        Self {
            starts: VecDeque::with_capacity(MAX_STARTS),
            spacing_ms: INITIAL_SPACING_MS,
            pause: None,
            failures: 0,
            unknown_search: false,
        }
    }
}

impl Pace {
    pub fn paused(&self, now: Instant) -> Option<Error> {
        let pause = self.pause.as_ref()?;
        let delay = pause.remaining(now);
        (!delay.is_zero()).then(|| Error::Paused {
            message: pause.reason.message(),
            delay,
        })
    }

    // The response body may take longer than Retry-After. Report what is
    // actually left at response time. An expired pause still describes a
    // temporary failure and must not escalate to a service-wide block.
    pub fn retry_error(&self, now: Instant, stats: &mut WikiRequest) -> Option<Error> {
        let pause = self.pause.as_ref()?;
        stats.pause_ms = Some(pause.remaining(now).as_millis());
        Some(
            self.paused(now)
                .unwrap_or_else(|| Error::Transient(pause.reason.message())),
        )
    }

    pub fn due(&mut self, now: Instant) -> Result<Instant, Error> {
        if let Some(err) = self.paused(now) {
            return Err(err);
        }
        while self
            .starts
            .front()
            .is_some_and(|t| now.duration_since(*t) >= MINUTE)
        {
            self.starts.pop_front();
        }
        let mut due = now;
        if let Some(last) = self.starts.back() {
            due = due.max(*last + Duration::from_millis(self.spacing_ms));
        }
        // This is independent of the adaptive interval. Count the last 60
        // seconds at every start, with no reset at a wall-clock boundary.
        if self.starts.len() >= MAX_STARTS {
            due = due.max(self.starts[0] + MINUTE);
        }
        Ok(due)
    }

    pub fn started(&mut self, now: Instant, request: &'static str) -> WikiRequest {
        debug_assert!(self.starts.len() < MAX_STARTS);
        self.starts.push_back(now);
        WikiRequest {
            request,
            started_last_60s: self.starts.len(),
            spacing_ms: self.spacing_ms,
            resumed_after: self.pause.take().map(|p| p.reason.tag()),
            ..WikiRequest::default()
        }
    }

    pub fn hold(
        &mut self,
        now: Instant,
        reason: Reason,
        retry: Option<Duration>,
        stats: &mut WikiRequest,
    ) {
        // Record the header immediately, before awaiting the response body.
        // JSON (e.g. maxlag) may subsequently make the reason more precise.
        if stats.pause_reason.is_some()
            && let Some(pause) = &mut self.pause
        {
            pause.reason = reason;
            stats.pause_reason = Some(reason.tag());
            return;
        }
        let delay = retry
            .unwrap_or_else(|| reason.fallback(self.failures))
            .max(Duration::from_secs(1));
        self.failures = self.failures.saturating_add(1);
        self.spacing_ms = (self.spacing_ms * 2).min(MAX_SPACING_MS);
        let previous = self
            .pause
            .as_ref()
            .map(|p| p.remaining(now))
            .unwrap_or_default();
        let delay = delay.max(previous);
        self.pause = Some(Pause {
            start: now,
            delay,
            reason,
        });
        stats.pause_ms = Some(delay.as_millis());
        stats.pause_reason = Some(reason.tag());
    }

    pub fn succeeded(&mut self, search: bool) {
        if search {
            self.unknown_search = false;
        }
        if self.pause.is_none() {
            self.failures = 0;
            self.spacing_ms = self.spacing_ms.saturating_sub(20).max(MIN_SPACING_MS);
        }
    }

    // Never log a server-supplied code or message: either can echo the title.
    // Unknown HTTP 200 errors can be title-specific. Allow exactly one such
    // search failure until a valid wbsearchentities result follows.
    pub fn api_failure(&mut self, search: bool, error: &Value) -> (&'static str, Error) {
        let Some(code) = error["code"]
            .as_str()
            .filter(|s| (1..=128).contains(&s.len()))
        else {
            return ("api_error", Error::Service(unavailable()));
        };
        let code = code.to_ascii_lowercase();
        let contains = |keys: &[&str]| keys.iter().any(|key| code.contains(key));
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
            return ("api_denied", denied());
        }
        if contains(&["timeout", "timedout", "timed-out"]) {
            return ("api_timeout", super::wiki_timeout());
        }
        if contains(&["network"]) {
            return ("api_network", Error::Transient(unavailable()));
        }
        if !search
            || contains(&[
                "internal",
                "server",
                "backend",
                "database",
                "dbquery",
                "exception",
                "unavailable",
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
    fn rolling_window_covers_every_api_host_and_cancelled_starts() {
        let mut pace = Pace::default();
        let mut now = Instant::now();
        let mut times = Vec::new();
        for index in 0..1000 {
            // Bypass even the adaptive interval to exercise the independent
            // hard guard at 190 starts, including uncompleted requests.
            pace.spacing_ms = 0;
            now = pace.due(now).unwrap();
            assert_eq!(pace.due(now).unwrap(), now);
            let request = ["search", "entities", "article", "images", "labels"][index % 5];
            let stats = pace.started(now, request);
            assert_eq!(stats.started_last_60s, index % MAX_STARTS + 1);
            times.push(now);
        }
        assert_eq!(times[189], times[0]);
        assert_eq!(times[190] - times[0], MINUTE);
        assert!(times.windows(191).all(|s| s[190] - s[0] >= MINUTE));
    }

    #[test]
    fn adaptive_spacing_recovers_and_explicit_deadlines_apply_to_every_site() {
        let mut pace = Pace::default();
        let start = Instant::now();
        let mut now = start;
        let mut times = Vec::new();
        for _ in 0..600 {
            now = pace.due(now).unwrap();
            assert_eq!(pace.due(now).unwrap(), now);
            pace.started(now, "search");
            pace.succeeded(true);
            times.push(now);
        }
        assert_eq!(pace.spacing_ms, MIN_SPACING_MS);
        assert!(times.windows(191).all(|s| s[190] - s[0] >= MINUTE));
        let delay = Duration::from_secs(125);
        let mut stats = WikiRequest::default();
        pace.hold(now, Reason::RetryAfter, Some(delay), &mut stats);
        pace.hold(now, Reason::Maxlag, None, &mut stats);
        pace.succeeded(true);
        assert_eq!(stats.pause_reason, Some("maxlag"));
        assert_eq!(pace.spacing_ms, MIN_SPACING_MS * 2);
        let deadline = now + delay;
        let remaining = Duration::from_millis(185);
        assert!(
            matches!(pace.due(deadline - remaining), Err(Error::Paused{delay,..}) if delay == remaining)
        );
        assert_eq!(pace.due(deadline).unwrap(), deadline);
        let resumed = pace.started(deadline, "article");
        assert_eq!(resumed.resumed_after, Some("maxlag"));
        pace.succeeded(false);
        assert_eq!(pace.spacing_ms, MIN_SPACING_MS * 2 - 20);
    }

    #[test]
    fn one_rejected_title_does_not_stop_a_batch_but_service_failures_do() {
        let mut pace = Pace::default();
        for code in [
            "badsearch",
            "invalidtitle",
            "search-too-long",
            "paramvalidator-stringtoolong",
        ] {
            let (tag, err) = pace.api_failure(true, &json!({"code":code,"info":"PRIVATE"}));
            assert_eq!(tag, "invalid_search");
            assert!(matches!(err, Error::Item(_)));
            assert!(!err.into_message().contains("PRIVATE"));
        }
        let unknown = json!({"code":"PRIVATE","info":"PRIVATE"});
        assert!(matches!(
            pace.api_failure(false, &unknown).1,
            Error::Service(_)
        ));
        let (tag, err) = pace.api_failure(true, &unknown);
        assert_eq!(tag, "search_error");
        assert!(matches!(err, Error::Item(_)));
        assert!(!err.into_message().contains("PRIVATE"));
        assert!(matches!(
            pace.api_failure(true, &unknown).1,
            Error::Service(_)
        ));
        pace.succeeded(true);
        assert!(matches!(pace.api_failure(true, &unknown).1, Error::Item(_)));
        for code in [
            "readonly",
            "readapidenied",
            "blocked",
            "badtoken",
            "internal_api_error_DbError",
            "permissiondenied",
        ] {
            let mut pace = Pace::default();
            let (_, err) = pace.api_failure(true, &json!({"code":code}));
            assert!(matches!(err, Error::Service(_)), "{code}");
        }
    }
}
