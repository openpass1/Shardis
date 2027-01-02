//! Poster URLs may come from the API, a previous installation, or a redirect.
//! Only Kinopoisk images can redirect, and only along known image routes.
mod hosts;
#[cfg(test)]
mod tests;
mod transfer;

use reqwest::{
    Response, StatusCode, Url,
    header::{LOCATION, RETRY_AFTER},
};
use std::time::{Duration, Instant};
use tokio::time::{Instant as Timer, timeout_at};

use super::{KP_POSTERS, KP_PREVIEWS, Movie, PosterError, Provider, TMDB_POSTERS, message};
use crate::monitor::media;
pub(super) use hosts::Hosts;
use transfer::Request;

const IPHONE: &str = "https://st.kp.yandex.net/images/film_iphone/iphone360_";
const LARGE: &str = "https://st.kp.yandex.net/images/film_big/";
const AVATARS: &str = "https://avatars.mds.yandex.net/get-kinopoisk-image/";
const TMDB_PREVIEWS: &str = "https://image.tmdb.org/t/p/w342/";

fn valid_id(id: &str) -> bool {
    (1..=12).contains(&id.len()) && !id.starts_with('0') && id.bytes().all(|b| b.is_ascii_digit())
}

fn film_id(url: &str) -> Option<&str> {
    let stem = url.strip_suffix(".jpg")?;
    [KP_PREVIEWS, KP_POSTERS, IPHONE, LARGE]
        .into_iter()
        .find_map(|prefix| stem.strip_prefix(prefix))
        .filter(|id| valid_id(id))
}

pub(super) fn avatar(url: &str) -> bool {
    let Some(path) = url.strip_prefix(AVATARS) else {
        return false;
    };
    let mut parts = path.split('/');
    let (Some(bucket), Some(image), Some(size), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    // The CDN names sizes "360", "300x", "x1000", "300x450", or "orig".
    let dimension = |s: &str| s.len() <= 4 && valid_id(s);
    valid_id(bucket)
        && (1..=64).contains(&image.len())
        && image
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        && (size == "orig"
            || dimension(size)
            || size.split_once('x').is_some_and(|(w, h)| {
                (dimension(w) && (h.is_empty() || dimension(h))) || (w.is_empty() && dimension(h))
            }))
}

// Never pass a destination, file name, film ID or response text to the monitor.
fn route(provider: Provider, url: &str) -> &'static str {
    match provider {
        Provider::Tmdb if url.starts_with(TMDB_PREVIEWS) => "tmdb_preview",
        Provider::Tmdb => "tmdb",
        Provider::Wikimedia => "commons",
        Provider::Poiskkino => "poiskkino",
        Provider::Fanart if url.contains("/bigpreview/") => "fanart_bigpreview",
        Provider::Fanart if url.contains("/preview/") => "fanart_preview",
        Provider::Fanart => "fanart",
        Provider::Kinopoisk if url.starts_with(KP_PREVIEWS) => "kp_preview",
        Provider::Kinopoisk if url.starts_with(KP_POSTERS) => "kp_full",
        Provider::Kinopoisk if url.starts_with(IPHONE) => "kp_iphone",
        Provider::Kinopoisk if url.starts_with(LARGE) => "kp_large",
        Provider::Kinopoisk if url.starts_with(AVATARS) => "kp_avatars",
        _ => "unknown",
    }
}

fn redirect(from: &str, location: &str, id: Option<&str>) -> Option<String> {
    // Expand only network-path and root-relative references, preserving the
    // raw path for the same checks as absolute URLs. Url::join would remove
    // dot segments before we could reject them.
    let url = if location.starts_with("//") {
        format!("https:{location}")
    } else if location.starts_with('/') {
        let host = from.strip_prefix("https://")?.split_once('/')?.0;
        format!("https://{host}{location}")
    } else {
        location.to_owned()
    };
    // Only the CDN uses an opaque image identifier instead of a film ID.
    (avatar(&url) || (id.is_some() && film_id(&url) == id)).then_some(url)
}

// Check the raw URL, so encoded separators, dot segments, credentials, query
// strings, and unexpected ports cannot be hidden behind URL normalization.
pub(in super::super) fn allowed_poster(provider: Provider, url: &str) -> bool {
    match provider {
        Provider::Tmdb => url
            .strip_prefix(TMDB_POSTERS)
            .or_else(|| url.strip_prefix(TMDB_PREVIEWS))
            .and_then(|path| path.split_once('.'))
            .is_some_and(|(name, ext)| {
                (1..=64).contains(&name.len())
                    && name.bytes().all(|b| b.is_ascii_alphanumeric())
                    && matches!(ext, "jpg" | "png" | "webp")
            }),
        Provider::Kinopoisk => film_id(url).is_some() || avatar(url),
        Provider::Wikimedia => super::wikimedia::allowed_poster(url),
        Provider::Poiskkino | Provider::Fanart => super::extra::allowed_poster(provider, url),
        Provider::Local | Provider::Mixed => false,
    }
}

// Pick a better rendition for the request only. The API's original URL
// remains the cache key so existing cards and previews survive an upgrade.
pub(super) fn preferred_url(provider: Provider, url: &str) -> String {
    if provider == Provider::Kinopoisk
        && let Some(id) = film_id(url)
    {
        if url.starts_with(KP_PREVIEWS) {
            return format!("{KP_POSTERS}{id}.jpg");
        }
        if url.starts_with(IPHONE) {
            return format!("{LARGE}{id}.jpg");
        }
    }
    if provider == Provider::Tmdb
        && let Some(file) = url.strip_prefix(TMDB_PREVIEWS)
        && allowed_poster(provider, url)
    {
        return format!("{TMDB_POSTERS}{file}");
    }
    url.to_owned()
}

pub(in super::super) fn restore_poster(movie: &mut Movie) {
    if movie.provider == Provider::Kinopoisk && movie.poster_url.is_empty() && valid_id(&movie.id) {
        movie.poster_url = format!("{KP_PREVIEWS}{}.jpg", movie.id);
    }
}

// A confirmed Wikidata film can supply this cross-reference. Never parse
// a local NFO, a title, an API credential or a redirect as a film ID.
pub(in super::super) fn linked_kp_url(movie: &Movie) -> Option<String> {
    let id = movie.id.strip_prefix('Q')?;
    (movie.provider == Provider::Wikimedia && valid_id(id) && valid_id(&movie.kp_id))
        .then(|| format!("{KP_PREVIEWS}{}.jpg", movie.kp_id))
}

pub(in super::super) fn kinopoisk_url(id: &str, url: &str) -> Option<String> {
    // Some API examples still use http for the full-size variant. Construct
    // the HTTPS URL locally, without ever making an insecure request.
    let url = if let Some(path) = url.strip_prefix("http://kinopoiskapiunofficial.tech/") {
        format!("https://kinopoiskapiunofficial.tech/{path}")
    } else {
        url.to_owned()
    };
    (valid_id(id) && (film_id(&url) == Some(id) || avatar(&url))).then_some(url)
}

// Keep request URLs, server-provided messages, and raw network errors out of UI.
enum Failure {
    Connection,
    BodyTimeout,
    BodyInterrupted,
    Http(u16),
    Size,
    Dimensions,
    Format,
}

impl Failure {
    fn code(&self) -> &'static str {
        match self {
            Self::Connection => "network",
            Self::BodyTimeout => "body_timeout",
            Self::BodyInterrupted => "body_interrupted",
            Self::Http(_) => "http_error",
            Self::Size => "too_large",
            Self::Dimensions => "image_too_large",
            Self::Format => "rejected_type",
        }
    }

    fn reason(&self) -> String {
        match self {
            Self::Connection => message(
                "Нет связи с сервером постеров",
                "Cannot reach the poster server",
            ),
            Self::BodyTimeout => message(
                "Истекло время загрузки постера",
                "Poster download timed out",
            ),
            Self::BodyInterrupted => message(
                "Загрузка постера прервалась",
                "Poster download was interrupted",
            ),
            Self::Http(code) => format!(
                "{} (HTTP {code})",
                message("Постер недоступен", "Poster unavailable")
            ),
            Self::Size | Self::Dimensions => message(
                "Постер превышает лимит размера",
                "Poster exceeds the size limit",
            ),
            Self::Format => message(
                "Неподдерживаемый формат постера",
                "Unsupported poster format",
            ),
        }
    }
}

fn invalid_address() -> String {
    message("Адрес постера отклонён", "Poster address rejected")
}

// An explicit rate limit pauses the service, not just this image host.
fn service_pause(reply: &Response, request: &mut Request) -> Option<PosterError> {
    let status = reply.status();
    let (code, message) = if matches!(status.as_u16(), 402 | 429) {
        ("http_error", super::status(status).err()?)
    } else if status != StatusCode::OK && reply.headers().contains_key(RETRY_AFTER) {
        ("retry_after", Failure::Http(status.as_u16()).reason())
    } else {
        return None;
    };
    let pause = Some(
        super::retry_delay(
            std::time::SystemTime::now(),
            reply
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
        )
        .unwrap_or(Duration::from_secs(3600))
        .max(Duration::from_secs(2)),
    );
    request.finish(code, pause);
    Some(PosterError {
        message,
        pause,
        host_pause: None,
    })
}

fn unavailable(host_pause: Option<Duration>) -> PosterError {
    if host_pause.is_none() {
        return Failure::Connection.reason().into();
    }
    PosterError {
        message: message(
            "Сервер постеров временно недоступен.",
            "Poster server temporarily unavailable.",
        ),
        pause: None,
        host_pause,
    }
}

// Alternates are derived from the validated original URL, never from a
// rejected Location. They keep the same film ID or image filename.
struct Versions {
    backup: Option<String>,
    thumbnail: Option<String>,
    started_large: bool,
    body_retried: bool,
}

impl Versions {
    fn new(provider: Provider, url: &str, id: Option<&str>) -> Self {
        let backup = match id {
            Some(id) if url.starts_with(KP_PREVIEWS) => Some(format!("{KP_POSTERS}{id}.jpg")),
            Some(id) if url.starts_with(KP_POSTERS) => Some(format!("{KP_PREVIEWS}{id}.jpg")),
            _ => None,
        };
        let thumbnail = match provider {
            Provider::Kinopoisk => id
                .filter(|_| !url.starts_with(IPHONE))
                .map(|id| format!("{IPHONE}{id}.jpg")),
            Provider::Tmdb => url
                .strip_prefix(TMDB_POSTERS)
                .map(|file| format!("{TMDB_PREVIEWS}{file}")),
            _ => None,
        };
        let started_large =
            url.starts_with(KP_POSTERS) || url.starts_with(LARGE) || url.starts_with(TMDB_POSTERS);
        Self {
            backup,
            thumbnail,
            started_large,
            body_retried: false,
        }
    }

    fn direct(&mut self, visited: &[String]) -> Option<String> {
        self.backup = None;
        self.thumbnail.take().filter(|url| !visited.contains(url))
    }

    fn after_response(
        &mut self,
        provider: Provider,
        failure: &Failure,
        visited: &[String],
        redirects: usize,
        budget_untouched: bool,
    ) -> Option<String> {
        match failure {
            // A partial body can use the remaining budget for one smaller
            // rendition. A size rejection must happen before any data.
            Failure::BodyTimeout | Failure::BodyInterrupted if !self.body_retried => {
                self.body_retried = true;
            }
            Failure::Size if budget_untouched => {}
            Failure::Dimensions | Failure::Format | Failure::Http(404 | 410 | 500..=599) => {}
            _ => return None,
        }
        if provider == Provider::Fanart {
            return super::extra::fanart_fallback(visited.last()?);
        }
        match failure {
            Failure::Size if !self.started_large => None,
            Failure::Size
            | Failure::Dimensions
            | Failure::BodyTimeout
            | Failure::BodyInterrupted => self.direct(visited),
            // A second two-hop chain would exceed the shared redirect limit.
            _ if self.started_large && redirects >= 2 => self.direct(visited),
            _ => self
                .backup
                .take()
                .filter(|url| !visited.contains(url))
                .or_else(|| self.direct(visited)),
        }
    }
}

#[cfg(test)]
pub(super) async fn download(
    provider: Provider,
    url: &str,
    remaining: usize,
    mut send: impl AsyncFnMut(Url) -> Result<Response, String>,
) -> Result<Vec<u8>, PosterError> {
    download_with_hosts(
        &Hosts::default(),
        provider,
        url,
        remaining,
        async |target| send(target).await.map_err(|_| "network"),
    )
    .await
}

pub(super) async fn download_with_hosts(
    hosts: &Hosts,
    provider: Provider,
    url: &str,
    mut remaining: usize,
    mut send: impl AsyncFnMut(Url) -> Result<Response, &'static str>,
) -> Result<Vec<u8>, PosterError> {
    // Finish transport accounting before the client's 25 s cancellation
    // guard, even if a slow first transfer leaves a shorter retry window.
    let deadline = Timer::now() + Duration::from_secs(24);
    let initial_budget = remaining;
    let id = (provider == Provider::Kinopoisk)
        .then(|| film_id(url))
        .flatten();
    let mut versions = Versions::new(provider, url, id);
    let mut current = url.to_owned();
    let mut redirects = 0;
    let mut visited = Vec::new();
    let mut failed_host = None;
    loop {
        if !allowed_poster(provider, &current) {
            media::poster(provider.tag(), "unknown", "rejected_address", None);
            return Err(invalid_address().into());
        }
        let stage = route(provider, &current);
        let target = Url::parse(&current).map_err(|_| invalid_address())?;
        let host = target.host_str().ok_or_else(invalid_address)?.to_owned();
        if failed_host.as_ref() == Some(&host) {
            return Err(unavailable(hosts.delay(&host, Instant::now())));
        }
        visited.push(current.clone());
        let mut request = Request::new(provider, stage);
        let response = if let Some(pause) = hosts.delay(&host, Instant::now()) {
            Err(("host_paused", Some(pause)))
        } else {
            timeout_at(deadline, send(target))
                .await
                .unwrap_or(Err("timeout"))
                .map_err(|tag| (tag, hosts.failed(&host, Instant::now())))
        };
        let response = match response {
            Ok(reply) => reply,
            Err((code, pause)) => {
                request.finish(code, pause);
                // Changing the size on a disconnected host cannot help. KP
                // has an independent image origin for the same film ID.
                if provider == Provider::Kinopoisk
                    && Timer::now() < deadline
                    && let Some(next) = versions.direct(&visited)
                    && Url::parse(&next).is_ok_and(|url| url.host_str() != Some(&host))
                {
                    failed_host = Some(host);
                    current = next;
                    continue;
                }
                return Err(unavailable(pause));
            }
        };
        request.headers(&response);
        if response.status() != StatusCode::OK {
            hosts.healthy(&host);
        }
        if let Some(error) = service_pause(&response, &mut request) {
            return Err(error);
        }
        let status = response.status().as_u16();
        if matches!(status, 301 | 302 | 303 | 307 | 308) {
            if redirects >= 3 {
                request.finish("redirect_limit", None);
                return Err(invalid_address().into());
            }
            let next = response
                .headers()
                .get(LOCATION)
                .filter(|_| provider == Provider::Kinopoisk)
                .and_then(|s| s.to_str().ok())
                .and_then(|value| redirect(&current, value, id));
            let Some(next) = next else {
                request.finish("rejected_redirect", None);
                if status == 302
                    && provider == Provider::Kinopoisk
                    && versions.started_large
                    && let Some(direct) = versions.direct(&visited)
                {
                    current = direct;
                    continue;
                }
                return Err(invalid_address().into());
            };
            if visited.contains(&next) {
                request.finish("redirect_loop", None);
                return Err(invalid_address().into());
            }
            request.finish("redirect", None);
            redirects += 1;
            current = next;
            continue;
        }
        let failure = match timeout_at(deadline, request.image(response, &mut remaining))
            .await
            .unwrap_or(Err(Failure::BodyTimeout))
        {
            Ok(bytes) => {
                hosts.healthy(&host);
                request.finish("received", None);
                return Ok(bytes);
            }
            Err(error) => error,
        };

        let next = if remaining > 0 && Timer::now() < deadline {
            versions
                .after_response(
                    provider,
                    &failure,
                    &visited,
                    redirects,
                    remaining == initial_budget,
                )
                .filter(|url| !visited.contains(url))
        } else {
            None
        };
        let interrupted = matches!(failure, Failure::BodyTimeout | Failure::BodyInterrupted);
        // A body failure followed by another size on that same host counts
        // as one failed poster, and only if the alternate fails too.
        let retry_here = next
            .as_ref()
            .is_some_and(|url| Url::parse(url).is_ok_and(|u| u.host_str() == Some(&host)));
        let pause = if interrupted && !retry_here {
            hosts.failed(&host, Instant::now())
        } else {
            if !interrupted && status == 200 {
                hosts.healthy(&host);
            }
            None
        };
        request.finish(failure.code(), pause);
        let Some(next) = next else {
            if pause.is_some() {
                return Err(unavailable(pause));
            }
            return Err(failure.reason().into());
        };
        current = next;
    }
}
