//! Translate HTTP and API responses into a single sanitized observation.
//! Store server pauses before reading the body, even if a deadline cancels it.
use super::super::timed_out as network_timeout;
use super::{
    Error, Instant, Reply, StatusCode, SystemTime, Url, Value, invalid_response, media, message,
    pace::{Pace, Reason, denied},
    unavailable, wiki_timeout,
};
use reqwest::header::{HeaderMap, RETRY_AFTER};
use std::time::Duration;

pub(super) struct Attempt {
    trace: media::Trace,
    sent: Instant,
    budget: usize,
    remaining: usize,
    stage: &'static str,
    code: &'static str,
    status: Option<StatusCode>,
    stats: media::WikiRequest,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        // The attempt begins after the shared pace gate. Interrupted body
        // reads count only chunks accepted within the response budget.
        self.stats.duration_ms = self.sent.elapsed().as_millis();
        self.stats.bytes_read = self.budget.saturating_sub(self.remaining) as u64;
        self.trace.run(|| {
            media::wiki(
                self.stage,
                self.code,
                self.status.map(|s| s.as_u16()),
                std::mem::take(&mut self.stats),
            );
        });
    }
}

fn lag(value: f64) -> Option<f64> {
    (value.is_finite() && value >= 0.0).then_some(value)
}

fn lag_from_api(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.parse().ok())
        .and_then(lag)
}

fn observe_headers(
    headers: &HeaderMap,
    stats: &mut media::WikiRequest,
    wall: SystemTime,
) -> Option<Duration> {
    let get = |key| {
        headers
            .get(key)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
    };
    stats.database_lag_s = get("x-database-lag")
        .and_then(|v| v.parse().ok())
        .and_then(lag);
    // RateLimit-Limit may be either a number or "200, 200;w=60".
    // A window is only recorded if explicitly attached to the same limit.
    if let Some(raw) = get("ratelimit-limit").or_else(|| get("x-ratelimit-limit")) {
        let mut policies = raw.split(',').map(str::trim);
        stats.observed_limit = policies
            .next()
            .and_then(|s| s.split(';').next()?.trim().parse().ok());
        if let Some(limit) = stats.observed_limit {
            stats.observed_window_s = raw.split(',').find_map(|s| {
                let mut parts = s.split(';').map(str::trim);
                if parts.next()?.parse::<u64>().ok()? != limit {
                    return None;
                }
                parts.find_map(|part| part.strip_prefix("w=")?.parse().ok())
            });
        }
    }
    stats.observed_remaining = get("ratelimit-remaining")
        .or_else(|| get("x-ratelimit-remaining"))
        .and_then(|s| s.parse().ok());
    let retry = super::super::retry_delay(wall, get("retry-after"));
    stats.retry_after_s =
        retry.map(|d| d.as_secs().saturating_add(u64::from(d.subsec_nanos() > 0)));
    retry
}

impl Attempt {
    pub fn classify(url: &Url) -> Result<(&'static str, &'static str), Error> {
        match url.host_str() {
            Some("www.wikidata.org") => {
                let has =
                    |name, expected| url.query_pairs().any(|(k, v)| k == name && v == expected);
                let kind = if has("action", "wbsearchentities") {
                    "search"
                } else if has("props", "labels") {
                    "labels"
                } else {
                    "entities"
                };
                Ok(("wikidata", kind))
            }
            Some("ru.wikipedia.org") => Ok(("wiki_ru", "article")),
            Some("en.wikipedia.org") => Ok(("wiki_en", "article")),
            Some("commons.wikimedia.org") => Ok(("commons", "images")),
            _ => Err(invalid_response().into()),
        }
    }

    pub fn start(stage: &'static str, stats: media::WikiRequest) -> Self {
        Self {
            trace: media::Trace::current(),
            sent: Instant::now(),
            budget: 0,
            remaining: 0,
            stage,
            stats,
            status: None,
            code: "cancelled",
        }
    }

    pub fn body_budget(&mut self, budget: usize) -> &mut usize {
        self.budget = budget;
        self.remaining = budget;
        &mut self.remaining
    }

    pub fn failed(&mut self, code: &'static str) -> Error {
        self.code = code;
        match code {
            "timeout" | "body_timeout" => wiki_timeout(),
            "connect_failed" => Error::Transient(message(
                "Не удалось подключиться к Викимедиа",
                "Could not connect to Wikimedia",
            )),
            _ => Error::Transient(message(
                "Сбой сети при обращении к Викимедиа",
                "Network error contacting Wikimedia",
            )),
        }
    }

    pub fn headers(
        &mut self,
        pace: &mut Pace,
        status: StatusCode,
        headers: &HeaderMap,
        now: Instant,
        wall: SystemTime,
    ) {
        self.status = Some(status);
        let retry = observe_headers(headers, &mut self.stats, wall);
        let reason = match status {
            StatusCode::TOO_MANY_REQUESTS => Reason::Rate,
            StatusCode::SERVICE_UNAVAILABLE
                if self.stats.database_lag_s.is_some_and(|s| s >= 5.0) =>
            {
                Reason::Maxlag
            }
            StatusCode::SERVICE_UNAVAILABLE => Reason::Unavailable,
            StatusCode::PAYMENT_REQUIRED => Reason::Quota,
            _ if headers.contains_key(RETRY_AFTER) => Reason::RetryAfter,
            _ if self.stats.observed_remaining == Some(0) => Reason::Rate,
            _ => return,
        };
        // RateLimit-Reset is a delay in seconds. X-RateLimit-Reset is
        // ambiguous (timestamp or interval), so do not guess its unit.
        let reset = || {
            headers
                .get("ratelimit-reset")?
                .to_str()
                .ok()?
                .trim()
                .parse()
                .ok()
                .map(Duration::from_secs)
        };
        let delay = if reason == Reason::Rate {
            retry.or_else(reset)
        } else {
            retry
        };
        pace.hold(now, reason, delay, &mut self.stats);
    }

    pub fn finish(
        &mut self,
        pace: &mut Pace,
        body: Result<Vec<u8>, Error>,
        now: Instant,
    ) -> Result<Reply, Error> {
        let invalid = if body.is_ok() {
            "invalid_json"
        } else if self.budget > 0 {
            "size_limit"
        } else {
            "unexpected_type"
        };
        let reply = body.and_then(|bytes| {
            let mut reply: Reply =
                serde_json::from_slice(&bytes).map_err(|_| invalid_response())?;
            reply.bytes_read = bytes.len();
            Ok(reply)
        });
        let api_error = reply.as_ref().ok().and_then(|r| r.error.as_ref());
        if let Some(error) = api_error {
            self.stats.database_lag_s = lag_from_api(&error["lag"]).or(self.stats.database_lag_s);
        }
        if matches!(
            self.status,
            Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
        ) {
            self.code = "http_denied";
            return Err(denied());
        }
        let api_reason = api_error
            .and_then(|error| Reason::from_api(error, self.stage == "wikidata"))
            .filter(|reason| {
                self.status == Some(StatusCode::OK) || !matches!(reason, Reason::Busy { .. })
            });
        if let Some(reason) = api_reason {
            pace.hold(now, reason, None, &mut self.stats);
        }
        let retry = pace.retry_error(now, &mut self.stats);
        if self.status != Some(StatusCode::OK) {
            if self.stats.pause_reason.is_none()
                && matches!(
                    self.status,
                    Some(StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT)
                )
            {
                return Err(self.failed("timeout"));
            }
            self.code = self.stats.pause_reason.unwrap_or("http_error");
            return Err(retry.unwrap_or_else(|| Error::Service(unavailable())));
        }
        let reply = match reply {
            Ok(reply) => reply,
            Err(err) => {
                let err = match err {
                    Error::Transient(msg) if msg == network_timeout() => {
                        self.failed("body_timeout")
                    }
                    Error::Transient(_) => self.failed("body_failed"),
                    err => {
                        self.code = invalid;
                        err
                    }
                };
                return Err(retry.unwrap_or(err));
            }
        };
        let search = self.stats.request == "search";
        if let Some(error) = &reply.error {
            if let Some(reason) = api_reason {
                self.code = reason.tag();
                return Err(retry.unwrap_or_else(|| Error::Transient(unavailable())));
            }
            let (code, err) = pace.api_failure(search, error);
            self.code = code;
            return Err(if code == "api_denied" {
                err
            } else {
                retry.unwrap_or(err)
            });
        }
        let valid = match self.stats.request {
            "search" => reply.search.is_some(),
            "entities" | "labels" => reply.entities.is_some(),
            _ => reply.query["pages"].is_array(),
        };
        if !valid {
            self.code = "invalid_response";
            return Err(retry.unwrap_or_else(|| Error::Service(invalid_response())));
        }
        self.code = if self.stats.pause_reason.is_some() {
            "received_with_pause"
        } else {
            "received"
        };
        pace.succeeded(search);
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const WALL: SystemTime = SystemTime::UNIX_EPOCH; // dates below are generated relative to this
    fn begin(
        request: &'static str,
        status: StatusCode,
        headers: &[(&'static str, &str)],
        now: Instant,
        pace: &mut Pace,
    ) -> Attempt {
        let mut h = HeaderMap::new();
        for &(name, value) in headers {
            h.insert(name, value.parse().unwrap());
        }
        let mut attempt = Attempt::start("wikidata", pace.started(now, request));
        attempt.headers(pace, status, &h, now, WALL);
        attempt
    }

    fn body(data: Value) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(&data).map_err(|_| Error::Service(invalid_response()))
    }

    #[test]
    fn useful_data_survives_a_successful_reply_with_a_retry_date() {
        let now = Instant::now();
        let date = httpdate::fmt_http_date(WALL + Duration::from_secs(125));
        for (request, data) in [
            ("search", json!({"search":[{"id":"Q42"}]})),
            ("entities", json!({"entities":{"Q42":{"id":"Q42"}}})),
            ("labels", json!({"entities":{}})),
            ("article", json!({"query":{"pages":[{"extract":"sample"}]}})),
            ("images", json!({"query":{"pages":[]}})),
        ] {
            let mut pace = Pace::default();
            let mut attempt = begin(
                request,
                StatusCode::OK,
                &[
                    ("retry-after", &date),
                    ("ratelimit-limit", "200, 200;w=60"),
                    ("ratelimit-remaining", "114"),
                ],
                now,
                &mut pace,
            );
            let finish = now + Duration::from_secs(2);
            let reply = attempt.finish(&mut pace, body(data), finish).unwrap();
            assert!(reply.bytes_read > 0);
            if request == "article" {
                assert_eq!(reply.query["pages"][0]["extract"], "sample");
            }
            assert_eq!(attempt.code, "received_with_pause");
            assert_eq!(attempt.stats.observed_limit, Some(200));
            assert_eq!(attempt.stats.observed_window_s, Some(60));
            assert_eq!(attempt.stats.observed_remaining, Some(114));
            assert_eq!(attempt.stats.retry_after_s, Some(125));
            assert_eq!(attempt.stats.pause_ms, Some(123000));
            assert_eq!(attempt.stats.pause_reason, Some("retry_after"));
            assert!(
                matches!(pace.due(finish), Err(Error::Paused{delay,..}) if delay == Duration::from_secs(123))
            );
        }
    }

    #[test]
    fn maxlag_is_not_a_quota_or_a_rate_limit_even_at_http_ok() {
        let now = Instant::now();
        for status in [StatusCode::OK, StatusCode::SERVICE_UNAVAILABLE] {
            let mut pace = Pace::default();
            let mut attempt = begin(
                "search",
                status,
                &[("retry-after", "5"), ("x-database-lag", "7")],
                now,
                &mut pace,
            );
            assert!(pace.paused(now).is_some());
            let data = json!({"error":{"code":"maxlag","lag":7.125,"info":"PRIVATE"}});
            let err = attempt
                .finish(&mut pace, body(data), now + Duration::from_millis(40))
                .err()
                .unwrap();
            assert_eq!(attempt.code, "maxlag");
            assert_eq!(attempt.stats.pause_reason, Some("maxlag"));
            assert_eq!(attempt.stats.database_lag_s, Some(7.125));
            assert_eq!(attempt.stats.retry_after_s, Some(5));
            assert_eq!(attempt.stats.pause_ms, Some(4960));
            assert!(matches!(err, Error::Paused{delay,..} if delay == Duration::from_millis(4960)));
            assert!(!err.into_message().contains("PRIVATE"));
        }
    }

    #[test]
    fn refusal_quota_rate_and_unavailable_have_distinct_codes_and_retry_rules() {
        let now = Instant::now();
        for (status, api, expected, base) in [
            (429, "", "rate_limited", 60),
            (503, "", "service_unavailable", 10),
            (503, "busy", "service_unavailable", 10),
            (402, "", "quota_exhausted", 60),
            (200, "maxlag", "maxlag", 5),
            (200, "cirrussearch-too-busy-error", "api_busy", 10),
            (200, "ratelimited", "rate_limited", 60),
            (200, "quotaexceeded", "quota_exhausted", 60),
            (403, "", "http_denied", 0),
            (401, "", "http_denied", 0),
            (200, "readapidenied", "api_denied", 0),
            (500, "", "http_error", 0),
        ] {
            let mut pace = Pace::default();
            let mut attempt = begin(
                "search",
                StatusCode::from_u16(status).unwrap(),
                &[],
                now,
                &mut pace,
            );
            let response = if api.is_empty() {
                Err(Error::Service(invalid_response()))
            } else {
                body(json!({"error":{"code":api,"host":"PRIVATE"}}))
            };
            let err = attempt.finish(&mut pace, response, now).err().unwrap();
            assert_eq!(attempt.code, expected);
            if base == 0 {
                assert!(matches!(err, Error::Service(_)));
                assert!(pace.paused(now).is_none());
            } else {
                assert!(matches!(err, Error::Paused{delay,..} if delay.as_secs() == base));
                assert_eq!(attempt.stats.pause_reason, Some(expected));
            }
            assert!(!err.into_message().contains("PRIVATE"));
        }
    }

    #[test]
    fn busy_search_uses_the_server_delay_and_reports_its_precise_remainder() {
        let now = Instant::now();
        let mut pace = Pace::default();
        let mut attempt = begin(
            "search",
            StatusCode::OK,
            &[("retry-after", "11")],
            now,
            &mut pace,
        );
        let data = json!({"error":{"code":"cirrussearch-too-busy-error","info":"PRIVATE"}});
        let received = now + Duration::from_millis(207);
        let err = attempt
            .finish(&mut pace, body(data), received)
            .err()
            .unwrap();
        let Error::Paused {
            message: text,
            delay,
        } = err
        else {
            panic!("busy search must pause")
        };
        assert_eq!(text, message("Викиданные заняты", "Wikidata is busy"));
        assert_eq!(delay, Duration::from_millis(10_793));
        assert_eq!(attempt.code, "api_busy");
        assert_eq!(attempt.stats.pause_reason, Some("api_busy"));
        assert_eq!(attempt.stats.retry_after_s, Some(11));
        assert_eq!(attempt.stats.pause_ms, Some(10_793));
        // A worker waking at a truncated wall-clock second must not
        // consume a permit or cause a second HTTP call before the deadline.
        let early = received + Duration::from_millis(10_258);
        assert!(
            matches!(pace.due(early), Err(Error::Paused{delay,..}) if delay == Duration::from_millis(535))
        );
        let ready = received + delay;
        assert_eq!(pace.due(ready).unwrap(), ready);
        let stats = pace.started(ready, "entities");
        assert_eq!(stats.resumed_after, Some("api_busy"));
        assert_eq!(stats.started_last_60s, 2);
    }

    #[test]
    fn connection_failure_timeout_and_incomplete_body_are_transient() {
        let now = Instant::now();
        let mut pace = Pace::default();
        let mut attempt = Attempt::start("wikidata", pace.started(now, "search"));
        let connection = attempt.failed("connect_failed");
        assert!(matches!(connection, Error::Transient(_)));
        let timeout = attempt.failed("timeout");
        assert!(matches!(timeout, Error::Transient(_)));
        assert_ne!(connection.into_message(), timeout.into_message());
        for (status, error, expected) in [
            (200, Error::Transient(network_timeout()), "body_timeout"),
            (200, Error::Transient("PRIVATE".into()), "body_failed"),
            (408, Error::Service(invalid_response()), "timeout"),
            (504, Error::Service(invalid_response()), "timeout"),
        ] {
            let mut pace = Pace::default();
            let mut attempt = begin(
                "entities",
                StatusCode::from_u16(status).unwrap(),
                &[],
                now,
                &mut pace,
            );
            *attempt.body_budget(1024) -= 300;
            let err = attempt.finish(&mut pace, Err(error), now).err().unwrap();
            assert!(matches!(err, Error::Transient(_)));
            assert_eq!(attempt.code, expected);
            assert!(!err.into_message().contains("PRIVATE"));
            assert!(pace.paused(now).is_none());
        }
    }

    #[test]
    fn api_timeouts_are_transient_but_response_limits_remain_hard_failures() {
        let now = Instant::now();
        let mut pace = Pace::default();
        let mut attempt = begin("search", StatusCode::OK, &[], now, &mut pace);
        let err = attempt.finish(
            &mut pace,
            body(json!({"error":{"code":"search-timeout"}})),
            now,
        );
        assert!(matches!(err, Err(Error::Transient(_))));
        assert_eq!(attempt.code, "api_timeout");
        attempt.body_budget(1024);
        let err = attempt.finish(&mut pace, Err(Error::Service(invalid_response())), now);
        assert!(matches!(err, Err(Error::Service(_))));
        assert_eq!(attempt.code, "size_limit");
        assert!(
            attempt
                .finish(&mut pace, Ok(b"invalid".to_vec()), now)
                .is_err()
        );
        assert_eq!(attempt.code, "invalid_json");
    }

    #[test]
    fn a_server_pause_that_expired_while_reading_the_body_stays_transient() {
        let now = Instant::now();
        let mut pace = Pace::default();
        let mut attempt = begin(
            "search",
            StatusCode::OK,
            &[("retry-after", "1")],
            now,
            &mut pace,
        );
        let end = now + Duration::from_secs(2);
        let err = attempt.finish(&mut pace, body(json!({"error":{"code":"busy"}})), end);
        assert!(matches!(err, Err(Error::Transient(_))));
        assert_eq!(attempt.code, "api_busy");
        assert_eq!(attempt.stats.pause_ms, Some(0));
        assert!(pace.paused(end).is_none());
    }

    #[test]
    fn cancellation_and_bad_headers_cannot_erase_the_server_pause_or_leak_data() {
        let now = Instant::now();
        let mut pace = Pace::default();
        let attempt = begin(
            "entities",
            StatusCode::TOO_MANY_REQUESTS,
            &[
                ("retry-after", "93"),
                ("x-database-lag", "NaN"),
                ("x-ratelimit-limit", "PRIVATE"),
                ("x-ratelimit-remaining", "PRIVATE"),
            ],
            now,
            &mut pace,
        );
        assert!(attempt.stats.database_lag_s.is_none());
        assert!(
            !serde_json::to_string(&attempt.stats)
                .unwrap()
                .contains("PRIVATE")
        );
        drop(attempt);
        assert!(matches!(pace.paused(now), Some(Error::Paused{delay,..}) if delay.as_secs()==93));
        let next = now + Duration::from_secs(93);
        assert_eq!(pace.due(next).unwrap(), next);
        let mut attempt = begin(
            "article",
            StatusCode::OK,
            &[("retry-after", "PRIVATE")],
            next,
            &mut pace,
        );
        assert_eq!(attempt.stats.resumed_after, Some("rate_limited"));
        let err = attempt
            .finish(&mut pace, Err(Error::Service(invalid_response())), next)
            .err()
            .unwrap();
        assert!(matches!(err, Error::Paused{delay,..} if delay.as_secs() == 120));
        assert_eq!(attempt.stats.retry_after_s, None);
        assert!(
            !serde_json::to_string(&attempt.stats)
                .unwrap()
                .contains("PRIVATE")
        );
    }

    #[test]
    fn exhausted_remaining_uses_relative_reset_and_keeps_good_data() {
        let now = Instant::now();
        let mut pace = Pace::default();
        let mut attempt = begin(
            "search",
            StatusCode::OK,
            &[("ratelimit-remaining", "0"), ("ratelimit-reset", "37")],
            now,
            &mut pace,
        );
        assert!(
            attempt
                .finish(&mut pace, body(json!({"search":[]})), now)
                .is_ok()
        );
        assert_eq!(attempt.stats.pause_reason, Some("rate_limited"));
        assert_eq!(attempt.stats.pause_ms, Some(37000));
    }
}
