//! Network access for movie lookups. Keep untrusted response data,
//! request URLs, and credentials out of errors and diagnostic messages.
mod artwork;
mod data;
mod direct;
mod extra;
mod matching;
pub(super) use matching::confident_titles;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(in crate::library) use tests::simulated_kinopoisk;
mod wikimedia;

use std::{path::Path, time::Duration};

use reqwest::{
    RequestBuilder, StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue},
};
use serde_json::Value;
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until, timeout},
};

use super::{Movie, Provider, keys, scan};
use crate::monitor::media;
pub(super) use artwork::{allowed_poster, linked_kp_url, restore_poster};
pub(super) use wikimedia::article_url;

pub(super) fn poster_source(url: &str) -> Option<Provider> {
    [
        Provider::Tmdb,
        Provider::Kinopoisk,
        Provider::Wikimedia,
        Provider::Poiskkino,
        Provider::Fanart,
    ]
    .into_iter()
    .find(|&p| allowed_poster(p, url))
}

const TMDB: &str = "https://api.themoviedb.org/3";
const KP: &str = "https://kinopoiskapiunofficial.tech/api/v2.2";
const TMDB_POSTERS: &str = "https://image.tmdb.org/t/p/w780/";
const KP_POSTERS: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp/";
const KP_PREVIEWS: &str = "https://kinopoiskapiunofficial.tech/images/posters/kp_small/";
const JSON_LIMIT: usize = 512 * 1024;
const POSTER_LIMIT: usize = 5 * 1024 * 1024;

pub(super) struct Client {
    http: reqwest::Client,
    next_kp: Mutex<Instant>,
    next_extra: Mutex<Instant>,
    next_wiki: Mutex<wikimedia::State>,
}

fn message(ru: &str, en: &str) -> String {
    if crate::i18n::english() { en } else { ru }.to_owned()
}

fn unavailable() -> String {
    message("Сервис недоступен", "Service unavailable")
}

fn invalid_response() -> String {
    message(
        "Некорректный ответ сервиса",
        "Invalid response from service",
    )
}

fn invalid_key() -> String {
    message(
        "Проверьте ключ и права доступа",
        "Check your key and access permissions",
    )
}

fn status(code: StatusCode) -> Result<(), String> {
    match code {
        StatusCode::OK => Ok(()),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(invalid_key()),
        StatusCode::PAYMENT_REQUIRED => Err(message(
            "Лимит запросов исчерпан",
            "Request quota exhausted",
        )),
        StatusCode::TOO_MANY_REQUESTS => Err(message(
            "Слишком много запросов. Повторите позже",
            "Too many requests. Try again later",
        )),
        _ => Err(unavailable()),
    }
}

#[derive(Debug)]
pub(super) enum SearchError {
    // Only the query is invalid. The next film may be processed normally.
    Item(String),
    Service(String),
    Paused { message: String, delay: Duration },
}

impl From<String> for SearchError {
    fn from(message: String) -> Self {
        Self::Service(message)
    }
}

impl SearchError {
    pub(super) fn into_message(self) -> String {
        match self {
            Self::Item(message) | Self::Service(message) | Self::Paused { message, .. } => message,
        }
    }
}

#[derive(Debug)]
pub(super) struct PosterError {
    pub(super) message: String,
    pub(super) pause: Option<Duration>,
}

impl From<String> for PosterError {
    fn from(message: String) -> Self {
        Self {
            message,
            pause: None,
        }
    }
}

fn retry_delay(wall: std::time::SystemTime, header: Option<&str>) -> Option<Duration> {
    header.map(str::trim).and_then(|value| {
        value
            .parse::<u64>()
            .map(Duration::from_secs)
            .ok()
            .or_else(|| {
                httpdate::parse_http_date(value)
                    .ok()?
                    .duration_since(wall)
                    .ok()
            })
    })
}

enum Operation<'a> {
    Check,
    Search(&'a str, Option<i32>),
    Details(u64),
    FindImdb(&'a str),
}

// No file paths or torrent identifiers, including when a user pastes a
// filename into the editable title field. Send only the displayed query.
pub(super) fn valid_title(title: &str) -> bool {
    let lower = title.to_ascii_lowercase();
    title.chars().count() <= 256
        && title.chars().any(char::is_alphanumeric)
        && !title.chars().any(char::is_control)
        && !title.contains(['/', '\\'])
        && !lower.contains("magnet:")
        && !lower.contains("urn:btih:")
        && !lower.contains("urn:btmh:")
        && !lower.split_whitespace().any(|token| {
            let token = token.trim_matches(|c: char| !c.is_alphanumeric());
            token.ends_with(".torrent")
                || token.ends_with(".ts")
                || scan::has_video_extension(Path::new(token))
        })
        && !title
            .split(|c: char| !c.is_ascii_hexdigit())
            .any(|part| part.len() >= 40)
        && !lower
            .split(|c: char| !c.is_ascii_lowercase() && !('2'..='7').contains(&c))
            .any(|part| part.len() == 32)
}

// Both the destination and the authentication scheme come from the same
// provider. No request accepts an API URL from the database or the service.
fn api_url(provider: Provider, operation: Operation<'_>) -> Result<Url, String> {
    use Operation::*;
    let root = match provider {
        Provider::Tmdb => TMDB,
        Provider::Kinopoisk => KP,
        _ => return Err(unavailable()),
    };
    let tmdb = provider == Provider::Tmdb;
    let path = match operation {
        Check if tmdb => "/authentication".to_owned(),
        Check => "/films/filters".to_owned(),
        Search(..) if tmdb => "/search/movie?language=ru-RU".to_owned(),
        Search(..) => "/films?type=FILM".to_owned(),
        FindImdb(id) if tmdb && super::valid_imdb(id) => {
            format!("/find/{id}?external_source=imdb_id")
        }
        FindImdb(_) | Details(0) => return Err(invalid_response()),
        Details(id) if tmdb => {
            let lang = if crate::i18n::english() {
                "en-US"
            } else {
                "ru-RU"
            };
            format!("/movie/{id}?language={lang}&append_to_response=translations,external_ids")
        }
        Details(id) => format!("/films/{id}"),
    };
    let mut url = Url::parse(&format!("{root}{path}")).map_err(|_| unavailable())?;
    if let Search(title, year) = operation {
        if !valid_title(title.trim()) || year.is_some_and(|y| !(1800..=2200).contains(&y)) {
            return Err(message(
                "Укажите название фильма без пути и расширения. Проверьте год",
                "Enter a film title without a path or file extension. Check the year",
            ));
        }
        let mut query = url.query_pairs_mut();
        query.append_pair(if tmdb { "query" } else { "keyword" }, title.trim());
        if let Some(year) = year {
            let year = year.to_string();
            if tmdb {
                query.append_pair("primary_release_year", &year);
            } else {
                query
                    .append_pair("yearFrom", &year)
                    .append_pair("yearTo", &year);
            }
        }
    }
    Ok(url)
}

fn content_type(response: &reqwest::Response) -> &str {
    response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split(';').next())
        .map_or("", str::trim)
}

fn network_failure(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "timeout"
    } else if error.is_connect() {
        "connect_failed"
    } else if error.is_body() {
        "body_failed"
    } else {
        "request_failed"
    }
}

// The API host and credentials are selected by each adapter. Only
// aggregated status and known error classes may cross into the monitor.
async fn fetch_json(
    request: RequestBuilder,
    limit: usize,
    provider: Provider,
    stage: &'static str,
) -> Result<Value, SearchError> {
    let response = request
        .header(ACCEPT, "application/json")
        .send()
        .await
        .map_err(|err| {
            media::lookup(provider.tag(), stage, network_failure(&err), None);
            unavailable()
        })?;
    let code = response.status();
    let report = |event| media::lookup(provider.tag(), stage, event, Some(code.as_u16()));
    if code == StatusCode::NOT_FOUND && matches!(stage, "details" | "find") {
        report("missing");
        return Ok(Value::Null);
    }
    if let Err(message) = status(code) {
        use reqwest::header::RETRY_AFTER;
        let retry = retry_delay(
            std::time::SystemTime::now(),
            response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
        );
        let (event, default) = match code {
            StatusCode::TOO_MANY_REQUESTS => ("rate_limited", 60),
            StatusCode::SERVICE_UNAVAILABLE => ("service_unavailable", 60),
            StatusCode::PAYMENT_REQUIRED => ("quota_exhausted", 3600),
            _ => {
                report("http_error");
                return Err(message.into());
            }
        };
        report(event);
        return Err(SearchError::Paused {
            message,
            delay: retry
                .unwrap_or(Duration::from_secs(default))
                .max(Duration::from_secs(2)),
        });
    }
    if !content_type(&response).eq_ignore_ascii_case("application/json") {
        report("unexpected_type");
        return Err(invalid_response().into());
    }
    let mut remaining = limit;
    let bytes = read_body(response, &mut remaining)
        .await
        .inspect_err(|_| report("body_failed"))?;
    let result = serde_json::from_slice(&bytes).map_err(|_| {
        report("invalid_json");
        invalid_response()
    })?;
    report("received");
    Ok(result)
}

async fn read_body(
    mut response: reqwest::Response,
    remaining: &mut usize,
) -> Result<Vec<u8>, String> {
    if response
        .content_length()
        .is_some_and(|n| n > *remaining as u64)
    {
        return Err(invalid_response());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
        if chunk.len() > *remaining {
            *remaining = 0;
            return Err(invalid_response());
        }
        *remaining -= chunk.len();
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

impl Client {
    pub(super) fn new() -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .user_agent(concat!(
                "Shardis/",
                env!("CARGO_PKG_VERSION"),
                " (+https://github.com/openpass1/Shardis)"
            ))
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(4))
            .timeout(Duration::from_secs(9))
            .build()
            .map_err(|_| anyhow::Error::msg(unavailable()))?;
        Ok(Self {
            http,
            next_kp: Mutex::new(Instant::now()),
            next_extra: Mutex::new(Instant::now()),
            next_wiki: Mutex::new(wikimedia::State::default()),
        })
    }

    fn request(
        &self,
        provider: Provider,
        key: &str,
        operation: Operation<'_>,
    ) -> Result<RequestBuilder, String> {
        let url = api_url(provider, operation)?;
        if key.is_empty() {
            return Err(message("Нет ключа", "No API key"));
        }
        if !keys::valid(key) {
            return Err(invalid_key());
        }
        let (name, value) = match provider {
            Provider::Tmdb => (
                AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {key}")),
            ),
            Provider::Kinopoisk => (
                HeaderName::from_static("x-api-key"),
                HeaderValue::from_str(key),
            ),
            _ => return Err(unavailable()),
        };
        let mut value = value.map_err(|_| invalid_key())?;
        value.set_sensitive(true);
        Ok(self.http.get(url).header(name, value))
    }

    async fn get(
        &self,
        provider: Provider,
        key: &str,
        operation: Operation<'_>,
    ) -> Result<Value, SearchError> {
        let stage = match operation {
            Operation::FindImdb(_) => "find",
            Operation::Search(..) => "search",
            Operation::Details(_) => "details",
            Operation::Check => "check",
        };
        let request = self.request(provider, key, operation).inspect_err(|_| {
            media::lookup(
                provider.tag(),
                stage,
                if key.is_empty() {
                    "no_key"
                } else {
                    "invalid_request"
                },
                None,
            )
        })?;
        if provider == Provider::Kinopoisk {
            // This API allows at most five requests per second per key.
            let mut next = self.next_kp.lock().await;
            sleep_until(*next).await;
            *next = Instant::now() + Duration::from_millis(220);
        }
        fetch_json(request, JSON_LIMIT, provider, stage).await
    }

    pub(super) async fn check(&self, provider: Provider, key: &str) -> Result<(), String> {
        if matches!(provider, Provider::Poiskkino | Provider::Fanart) {
            return self.extra_check(provider, key).await;
        }
        let value = self
            .get(provider, key, Operation::Check)
            .await
            .map_err(SearchError::into_message)?;
        match provider {
            Provider::Tmdb if value["success"] == true => Ok(()),
            Provider::Tmdb if value["success"] == false => Err(invalid_key()),
            Provider::Kinopoisk if value["countries"].is_array() && value["genres"].is_array() => {
                Ok(())
            }
            _ => Err(invalid_response()),
        }
    }

    pub(super) async fn has_resume(&self, title: &str, year: Option<i32>) -> bool {
        wikimedia::has_resume(self, title, year).await
    }

    pub(super) async fn wiki_pause(&self) -> Option<Duration> {
        match wikimedia::paused(self).await {
            Some(SearchError::Paused { delay, .. }) => Some(delay),
            _ => None,
        }
    }

    pub(super) async fn search_for(
        &self,
        provider: Provider,
        key: &str,
        title: &str,
        year: Option<i32>,
        titles: &[String],
        known: Option<&Movie>,
    ) -> Result<Vec<Movie>, SearchError> {
        if known.is_some_and(|m| !m.direct_lookup(provider))
            || (known.is_none()
                && (!valid_title(title.trim())
                    || year.is_some_and(|y| !(1800..=2200).contains(&y))))
        {
            return Err(SearchError::Item(message(
                "Проверьте название фильма и год",
                "Check the film title and year",
            )));
        }
        if provider == Provider::Wikimedia {
            return wikimedia::search(self, title, year).await;
        }
        // Include waits for the provider's limit in the time budget.
        timeout(Duration::from_secs(20), async {
            if matches!(provider, Provider::Poiskkino | Provider::Fanart) {
                return self
                    .extra_search(provider, key, title, year, titles, known)
                    .await;
            }
            if let Some(movie) = known {
                return self.by_id(provider, key, movie).await;
            }
            let page = self
                .get(provider, key, Operation::Search(title, year))
                .await?;
            let candidates = data::candidates_for(provider, &page, title, year, titles)?;
            // A partial page can never establish uniqueness. Only fetch
            // those previews for an interactive picker, not for each scan.
            if !titles.is_empty() && candidates.iter().any(|m| m.incomplete_search) {
                return Ok(candidates);
            }
            let mut movies = Vec::new();
            for candidate in candidates {
                let id = candidate.id.parse().map_err(|_| invalid_response())?;
                let details = self.get(provider, key, Operation::Details(id)).await?;
                if details.is_null() {
                    // A missing candidate must not break a tie in the
                    // remaining results or block unrelated films.
                    movies.push(Movie {
                        incomplete_search: true,
                        ..candidate
                    });
                } else {
                    movies.push(data::details(candidate, &details)?);
                }
            }
            Ok(movies)
        })
        .await
        .map_err(|_| {
            media::lookup(provider.tag(), "request", "timeout", None);
            unavailable()
        })?
    }

    pub(super) async fn poster(
        &self,
        provider: Provider,
        url: &str,
    ) -> Result<Vec<u8>, PosterError> {
        // Create a fresh, unauthenticated GET at each hop. API requests keep
        // their separate redirect policy, which never follows a Location.
        let http = self.http.clone();
        let url = artwork::preferred_url(provider, url);
        timeout(
            Duration::from_secs(12),
            artwork::download(provider, &url, POSTER_LIMIT, async move |target| {
                http.get(target)
                    .header(ACCEPT, "image/jpeg, image/png, image/webp")
                    .send()
                    .await
                    .map_err(|err| {
                        media::poster(provider.tag(), "transport", network_failure(&err), None);
                        unavailable()
                    })
            }),
        )
        .await
        .map_err(|_| {
            media::poster(provider.tag(), "download", "timeout", None);
            message(
                "Истекло время загрузки постера",
                "Poster download timed out",
            )
        })?
    }
}

fn title_matches(movie: &Movie, title: &str) -> bool {
    [&movie.original, &movie.title_ru, &movie.title_en]
        .into_iter()
        .any(|name| !name.is_empty() && scan::same_title(name, title))
}

pub(super) fn confident(movies: &[Movie], title: &str, year: Option<i32>) -> Option<usize> {
    let year = year?;
    if movies.iter().any(|movie| movie.incomplete_search) {
        return None;
    }
    let mut matches = movies
        .iter()
        .enumerate()
        .filter(|(_, movie)| movie.year.is_none_or(|y| y == year) && title_matches(movie, title));
    let (index, movie) = matches.next()?;
    (movie.year == Some(year) && matches.next().is_none()).then_some(index)
}
