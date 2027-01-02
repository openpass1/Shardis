//! Poster URLs may come from the API, a previous installation, or a redirect.
//! Only Kinopoisk images can redirect, and only along known image routes.
#[cfg(test)]
mod tests;

use image::ImageFormat;
use reqwest::{
    Response, StatusCode, Url,
    header::{LOCATION, RETRY_AFTER},
};

use super::{
    KP_POSTERS, KP_PREVIEWS, Movie, Provider, TMDB_POSTERS, content_type, message, read_body,
};
use crate::monitor::media;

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
        Provider::Tmdb => "tmdb",
        Provider::Wikimedia => "commons",
        Provider::Poiskkino => "poiskkino",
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

pub(super) fn kinopoisk_url(id: &str, url: &str) -> Option<String> {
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
    Http(u16),
    Size,
    Dimensions,
    Format,
}

impl Failure {
    fn code(&self) -> &'static str {
        match self {
            Self::Connection => "network",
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

async fn image(response: Response, remaining: &mut usize) -> Result<Vec<u8>, Failure> {
    if response.status() != StatusCode::OK {
        return Err(Failure::Http(response.status().as_u16()));
    }
    let format = match content_type(&response).to_ascii_lowercase().as_str() {
        "image/jpeg" | "image/jpg" => Some(ImageFormat::Jpeg),
        "image/png" => Some(ImageFormat::Png),
        "image/webp" => Some(ImageFormat::WebP),
        "application/octet-stream" => None,
        _ => return Err(Failure::Format),
    };
    if response
        .content_length()
        .is_some_and(|n| n > *remaining as u64)
    {
        return Err(Failure::Size);
    }
    let bytes = read_body(response, remaining).await.map_err(|_| {
        if *remaining == 0 {
            Failure::Size
        } else {
            Failure::Connection
        }
    })?;
    // Reject a truncated header or ineligible dimensions while a smaller
    // alternative still exists. The cache performs the full bounded decode.
    let detected = image::guess_format(&bytes).map_err(|_| Failure::Format)?;
    if !matches!(
        detected,
        ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP
    ) || format.is_some_and(|expected| expected != detected)
    {
        return Err(Failure::Format);
    }
    let (width, height) = image::ImageReader::with_format(std::io::Cursor::new(&bytes), detected)
        .into_dimensions()
        .map_err(|_| Failure::Format)?;
    if !(1..=2048).contains(&width) || !(1..=2048).contains(&height) {
        return Err(Failure::Dimensions);
    }
    Ok(bytes)
}

pub(super) async fn download(
    provider: Provider,
    url: &str,
    mut remaining: usize,
    mut send: impl AsyncFnMut(Url) -> Result<Response, String>,
) -> Result<Vec<u8>, super::PosterError> {
    if !allowed_poster(provider, url) {
        media::poster(provider.tag(), "unknown", "rejected_address", None);
        return Err(invalid_address().into());
    }
    let initial_budget = remaining;
    let id = if provider == Provider::Kinopoisk {
        film_id(url)
    } else {
        None
    };
    let mut backup = match id {
        Some(id) if url.starts_with(KP_PREVIEWS) => Some(format!("{KP_POSTERS}{id}.jpg")),
        Some(id) if url.starts_with(KP_POSTERS) => Some(format!("{KP_PREVIEWS}{id}.jpg")),
        _ => None,
    };
    let mut thumbnail = id
        .filter(|_| !url.starts_with(IPHONE))
        .map(|id| format!("{IPHONE}{id}.jpg"));
    if provider == Provider::Tmdb
        && let Some(file) = url.strip_prefix(TMDB_POSTERS)
    {
        thumbnail = Some(format!("{TMDB_PREVIEWS}{file}"));
    }
    let started_large =
        url.starts_with(KP_POSTERS) || url.starts_with(LARGE) || url.starts_with(TMDB_POSTERS);
    let mut current = url.to_owned();
    let mut redirects = 0;
    let mut visited = Vec::new();
    loop {
        let stage = route(provider, &current);
        let Ok(target) = Url::parse(&current) else {
            media::poster(provider.tag(), stage, "rejected_address", None);
            return Err(invalid_address().into());
        };
        let response = send(target).await;
        let http = response.as_ref().ok().map(|r| r.status().as_u16());
        let report = |code| media::poster(provider.tag(), stage, code, http);
        if let Ok(reply) = &response {
            let pause = || {
                Some(
                    super::retry_delay(
                        std::time::SystemTime::now(),
                        reply
                            .headers()
                            .get(RETRY_AFTER)
                            .and_then(|value| value.to_str().ok()),
                    )
                    .unwrap_or(std::time::Duration::from_secs(3600))
                    .max(std::time::Duration::from_secs(2)),
                )
            };
            if matches!(reply.status().as_u16(), 402 | 429)
                && let Err(message) = super::status(reply.status())
            {
                report("http_error");
                return Err(super::PosterError {
                    message,
                    pause: pause(),
                });
            }
            if reply.status() != StatusCode::OK && reply.headers().contains_key(RETRY_AFTER) {
                report("retry_after");
                return Err(super::PosterError {
                    message: Failure::Http(reply.status().as_u16()).reason(),
                    pause: pause(),
                });
            }
        }
        let failure = match response {
            Ok(response) if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) => {
                if redirects >= 3 {
                    report("redirect_limit");
                    return Err(invalid_address().into());
                }
                let Some(next) = response
                    .headers()
                    .get(LOCATION)
                    .filter(|_| provider == Provider::Kinopoisk)
                    .and_then(|s| s.to_str().ok())
                    .and_then(|value| redirect(&current, value, id))
                else {
                    report("rejected_redirect");
                    return Err(invalid_address().into());
                };
                if next == current || visited.contains(&next) {
                    report("redirect_loop");
                    return Err(invalid_address().into());
                }
                report("redirect");
                redirects += 1;
                visited.push(current);
                current = next;
                continue;
            }
            Ok(response) => match image(response, &mut remaining).await {
                Ok(bytes) => {
                    report("received");
                    return Ok(bytes);
                }
                Err(error) => error,
            },
            Err(_) => Failure::Connection,
        };
        report(failure.code());
        visited.push(current);
        // A full KP request may already have followed two redirects. In that
        // case use the thumbnail host directly: a second two-hop chain would
        // exceed the common three-hop limit. All retries share the byte budget.
        let unused = |candidate: &String| !visited.contains(candidate);
        let next = match failure {
            // Only if the declared length was rejected before reading any
            // image bytes. A partially consumed budget must stay bounded.
            Failure::Size if started_large && remaining == initial_budget => thumbnail.take(),
            Failure::Connection | Failure::Dimensions => {
                thumbnail.take().filter(unused).or_else(|| backup.take())
            }
            Failure::Format | Failure::Http(404 | 410 | 500..=599)
                if started_large && redirects >= 2 =>
            {
                thumbnail.take()
            }
            Failure::Format | Failure::Http(404 | 410 | 500..=599) => {
                backup.take().filter(unused).or_else(|| thumbnail.take())
            }
            _ => None,
        };
        if remaining == 0 {
            return Err(failure.reason().into());
        }
        current = next.filter(unused).ok_or_else(|| failure.reason())?;
    }
}
