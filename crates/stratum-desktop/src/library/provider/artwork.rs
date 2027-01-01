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

const IPHONE: &str = "https://st.kp.yandex.net/images/film_iphone/iphone360_";
const LARGE: &str = "https://st.kp.yandex.net/images/film_big/";
const AVATARS: &str = "https://avatars.mds.yandex.net/get-kinopoisk-image/";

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

fn avatar(url: &str) -> bool {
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

// Check the raw URL, so encoded separators, dot segments, credentials, query
// strings, and unexpected ports cannot be hidden behind URL normalization.
pub(in super::super) fn allowed_poster(provider: Provider, url: &str) -> bool {
    match provider {
        Provider::Tmdb => url
            .strip_prefix(TMDB_POSTERS)
            .and_then(|path| path.split_once('.'))
            .is_some_and(|(name, ext)| {
                (1..=64).contains(&name.len())
                    && name.bytes().all(|b| b.is_ascii_alphanumeric())
                    && matches!(ext, "jpg" | "png" | "webp")
            }),
        Provider::Kinopoisk => film_id(url).is_some() || avatar(url),
        Provider::Wikimedia => super::wikimedia::allowed_poster(url),
        Provider::Local => false,
    }
}

pub(in super::super) fn restore_poster(movie: &mut Movie) {
    if movie.provider == Provider::Kinopoisk && movie.poster_url.is_empty() && valid_id(&movie.id) {
        movie.poster_url = format!("{KP_PREVIEWS}{}.jpg", movie.id);
    }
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
    Format,
}

impl Failure {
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
            Self::Size => message(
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
    // Full decoding and dimension limits belong to the thumbnail cache.
    let detected = image::guess_format(&bytes).map_err(|_| Failure::Format)?;
    if !matches!(
        detected,
        ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP
    ) || format.is_some_and(|expected| expected != detected)
    {
        return Err(Failure::Format);
    }
    Ok(bytes)
}

pub(super) async fn download(
    provider: Provider,
    url: &str,
    mut remaining: usize,
    mut send: impl AsyncFnMut(Url) -> Result<Response, String>,
) -> Result<Vec<u8>, String> {
    if !allowed_poster(provider, url) {
        return Err(invalid_address());
    }
    let id = film_id(url);
    let mut backup = id
        .filter(|_| url.starts_with(KP_PREVIEWS))
        .map(|id| format!("{KP_POSTERS}{id}.jpg"));
    let mut thumbnail = id
        .filter(|_| url.starts_with(KP_PREVIEWS) || url.starts_with(KP_POSTERS))
        .map(|id| format!("{IPHONE}{id}.jpg"));
    let mut current = url.to_owned();
    let mut redirects = 0;
    let mut visited = Vec::new();
    loop {
        if visited.contains(&current) {
            return Err(invalid_address());
        }
        let target = Url::parse(&current).map_err(|_| invalid_address())?;
        visited.push(current);
        let response = send(target).await;
        if let Ok(reply) = &response {
            if matches!(reply.status().as_u16(), 402 | 429) {
                super::status(reply.status())?;
            }
            if reply.status() != StatusCode::OK && reply.headers().contains_key(RETRY_AFTER) {
                return Err(Failure::Http(reply.status().as_u16()).reason());
            }
        }
        let failure = match response {
            Ok(response) if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) => {
                if provider != Provider::Kinopoisk || redirects >= 3 {
                    return Err(invalid_address());
                }
                let location = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|s| s.to_str().ok())
                    .ok_or_else(invalid_address)?;
                // Preserve the film ID where the destination uses one. The
                // final avatar URL instead carries an opaque image identifier.
                if !avatar(location) && (id.is_none() || film_id(location) != id) {
                    return Err(invalid_address());
                }
                redirects += 1;
                current = location.to_owned();
                continue;
            }
            Ok(response) => match image(response, &mut remaining).await {
                Ok(bytes) => return Ok(bytes),
                Err(error) => error,
            },
            Err(_) => Failure::Connection,
        };
        // A missing preview may still have a full-size image. If the host
        // itself cannot be reached, try the same ID on the known thumbnail
        // host directly. Every attempt shares the time, byte and hop limits.
        let unused = |candidate: &String| !visited.contains(candidate);
        let next = match failure {
            Failure::Connection => thumbnail.take().filter(unused).or_else(|| backup.take()),
            Failure::Http(404 | 410 | 500..=599) => {
                backup.take().filter(unused).or_else(|| thumbnail.take())
            }
            Failure::Format => backup.take(),
            _ => None,
        };
        if remaining == 0 {
            return Err(failure.reason());
        }
        current = next.filter(unused).ok_or_else(|| failure.reason())?;
    }
}
