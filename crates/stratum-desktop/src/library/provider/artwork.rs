//! Poster URLs may come from the API, a previous installation, or a redirect.
//! Only Kinopoisk images can redirect, and only along known image routes.
use image::ImageFormat;
use reqwest::{Response, StatusCode, Url, header::LOCATION};

use super::{
    KP_POSTERS, KP_PREVIEWS, Movie, Provider, TMDB_POSTERS, content_type, invalid_response,
    read_body, unavailable,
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

async fn image(response: Response, remaining: &mut usize) -> Result<Vec<u8>, String> {
    if response.status() != StatusCode::OK {
        return Err(unavailable());
    }
    let format = match content_type(&response).to_ascii_lowercase().as_str() {
        "image/jpeg" => ImageFormat::Jpeg,
        "image/png" => ImageFormat::Png,
        "image/webp" => ImageFormat::WebP,
        _ => return Err(invalid_response()),
    };
    let bytes = read_body(response, remaining).await?;
    // Full decoding and dimension limits belong to the thumbnail cache.
    if image::guess_format(&bytes).ok() != Some(format) {
        return Err(invalid_response());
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
        return Err(invalid_response());
    }
    let id = film_id(url);
    let mut backup = id
        .filter(|_| url.starts_with(KP_PREVIEWS))
        .map(|id| format!("{KP_POSTERS}{id}.jpg"));
    let mut current = url.to_owned();
    let mut redirects = 0;
    let mut visited = Vec::new();
    loop {
        if visited.contains(&current) {
            return Err(invalid_response());
        }
        let target = Url::parse(&current).map_err(|_| invalid_response())?;
        visited.push(current);
        let result = match send(target).await {
            Ok(response) if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) => {
                if provider != Provider::Kinopoisk || redirects >= 3 {
                    return Err(invalid_response());
                }
                let location = response
                    .headers()
                    .get(LOCATION)
                    .and_then(|s| s.to_str().ok())
                    .ok_or_else(invalid_response)?;
                // Preserve the film ID where the destination uses one. The
                // final avatar URL instead carries an opaque image identifier.
                if !avatar(location) && (id.is_none() || film_id(location) != id) {
                    return Err(invalid_response());
                }
                redirects += 1;
                current = location.to_owned();
                continue;
            }
            Ok(response) => {
                // Changing the size won't lift a provider quota or retry delay.
                if matches!(response.status().as_u16(), 402 | 429)
                    || response
                        .headers()
                        .contains_key(reqwest::header::RETRY_AFTER)
                {
                    super::status(response.status())?;
                }
                image(response, &mut remaining).await
            }
            Err(error) => Err(error),
        };
        // The small and full poster endpoints can fail independently. Keep
        // the original cache key, deadline, byte and redirect limits for both.
        if result.is_err()
            && remaining > 0
            && let Some(url) = backup.take()
        {
            current = url;
            continue;
        }
        return result;
    }
}
