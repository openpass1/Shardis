//! Translate HTTP and API responses into a single sanitized observation.
//! Store server pauses before reading the body, even if a deadline cancels it.
use super::{
    Error, Instant, Reply, StatusCode, SystemTime, Url, Value, invalid_response, media,
    pace::{Pace, Reason, denied},
    unavailable,
};
use reqwest::header::{HeaderMap, RETRY_AFTER};
use std::time::Duration;

pub(super) struct Attempt {
    stage: &'static str,
    code: &'static str,
    status: Option<StatusCode>,
    stats: media::WikiRequest,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        media::wiki(
            self.stage,
            self.code,
            self.status.map(|s| s.as_u16()),
            std::mem::take(&mut self.stats),
        );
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
            stage,
            stats,
            status: None,
            code: "cancelled",
        }
    }

    pub fn failed(&mut self, timeout: bool) -> Error {
        self.code = if timeout { "timeout" } else { "request_failed" };
        Error::Service(unavailable())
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
        body: Result<Vec<u8>, String>,
        now: Instant,
    ) -> Result<Reply, Error> {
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
        let api_reason = api_error.and_then(Reason::from_api);
        if let Some(reason) = api_reason {
            pace.hold(now, reason, None, &mut self.stats);
        }
        if self.status != Some(StatusCode::OK) {
            self.code = self.stats.pause_reason.unwrap_or("http_error");
            return Err(pace
                .paused(now)
                .unwrap_or_else(|| Error::Service(unavailable())));
        }
        let reply = reply.map_err(|message| {
            self.code = "invalid_response";
            pace.paused(now).unwrap_or(Error::Service(message))
        })?;
        let search = self.stats.request == "search";
        if let Some(error) = &reply.error {
            if let Some(reason) = api_reason {
                self.code = reason.tag();
                return Err(pace
                    .paused(now)
                    .unwrap_or_else(|| Error::Service(unavailable())));
            }
            let (code, err) = pace.api_failure(search, error);
            self.code = code;
            return Err(if code == "api_denied" {
                err
            } else {
                pace.paused(now).unwrap_or(err)
            });
        }
        let valid = match self.stats.request {
            "search" => reply.search.is_some(),
            "entities" | "labels" => reply.entities.is_some(),
            _ => reply.query["pages"].is_array(),
        };
        if !valid {
            self.code = "invalid_response";
            return Err(pace
                .paused(now)
                .unwrap_or_else(|| Error::Service(invalid_response())));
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

    fn body(data: Value) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&data).map_err(|_| invalid_response())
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
            assert_eq!(attempt.stats.pause_ms, Some(125000));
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
            assert_eq!(attempt.stats.pause_ms, Some(5000));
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
            (402, "", "quota_exhausted", 60),
            (200, "maxlag", "maxlag", 5),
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
                Err(invalid_response())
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
            .finish(&mut pace, Err(invalid_response()), next)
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
