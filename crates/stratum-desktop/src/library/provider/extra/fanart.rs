//! fanart.tv v3.2 movie artwork. A background or a logo is not a poster.
use super::{
    Movie, Provider, TEST_MOVIE, Value, invalid_response, message, number, valid_imdb, valid_number,
};
use crate::monitor::media;
use std::cmp::Reverse;

const ASSETS: &str = "https://assets.fanart.tv/";

fn asset(url: &str) -> Option<(&str, Option<&str>)> {
    let (size, path) = url.strip_prefix(ASSETS)?.split_once('/')?;
    if !matches!(size, "fanart" | "preview" | "bigpreview") {
        return None;
    }
    let (file, id) = if let Some(rest) = path.strip_prefix("movies/") {
        let (id, file) = rest.split_once("/movieposter/")?;
        if !valid_number(id) {
            return None;
        }
        (file, Some(id))
    } else {
        (path, None)
    };
    let (name, ext) = file.split_once('.')?;
    ((1..=240).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
        && matches!(ext, "jpg" | "jpeg" | "png" | "webp"))
    .then_some((path, id))
}

pub(super) fn allowed(url: &str) -> bool {
    asset(url).is_some()
}

// The v3.2 SDK names the full image and two previews by the leading
// path segment. Only replace that segment on already validated assets.
pub(super) fn fallback(url: &str) -> Option<String> {
    let (path, _) = asset(url)?;
    let (current, _) = url.strip_prefix(ASSETS)?.split_once('/')?;
    let size = match current {
        "fanart" => "bigpreview",
        "bigpreview" => "preview",
        _ => return None,
    };
    Some(format!("{ASSETS}{size}/{path}"))
}

fn integer(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

pub(super) fn poster(reply: &Value, known: &Movie, english: bool) -> Option<Movie> {
    // Match the exact ID used for this request, then cross-check the second
    // external identifier if supplied. No identification by name or by year.
    let tmdb = number(&reply["tmdb_id"]).unwrap_or_default();
    let imdb = reply["imdb_id"].as_str().unwrap_or_default();
    if (!imdb.is_empty() && !valid_imdb(imdb))
        || (!known.imdb.is_empty() && !imdb.is_empty() && known.imdb != imdb)
        || if valid_number(known.tmdb_id()) {
            known.tmdb_id() != tmdb
        } else {
            !valid_imdb(&known.imdb) || known.imdb != imdb
        }
    {
        return None;
    }
    let preferred = if english { "en" } else { "ru" };
    let mut candidates: Vec<_> = reply["movieposter"]
        .as_array()?
        .iter()
        .filter_map(|row| {
            let (path, owner) = asset(row["url"].as_str()?)?;
            if owner.is_some_and(|id| id != tmdb) {
                return None;
            }
            let width = integer(&row["width"]).unwrap_or(1000);
            let height = integer(&row["height"]).unwrap_or(1426);
            if width == 0 || width >= height || height > 2048 {
                return None;
            }
            let lang = match row["lang"].as_str().unwrap_or_default() {
                s if s == preferred => 3,
                "" | "00" | "none" => 2,
                "ru" | "en" => 1,
                _ => 0,
            };
            let likes = integer(&row["likes"]).unwrap_or_default();
            Some(((lang, width, likes), path))
        })
        .collect();
    candidates.sort_by_key(|(score, _)| Reverse(*score));
    let (_, path) = *candidates.first()?;
    let primary = format!("{ASSETS}fanart/{path}");
    let mut alternatives = Vec::new();
    for (_, path) in candidates.into_iter().skip(1) {
        let url = format!("{ASSETS}fanart/{path}");
        if url != primary && !alternatives.iter().any(|(_, known)| known == &url) {
            alternatives.push((Provider::Fanart, url));
            if alternatives.len() == 2 {
                break;
            }
        }
    }
    // The CDN accepts the same asset path under preview, bigpreview, fanart.
    Some(Movie {
        provider: Provider::Fanart,
        id: if tmdb.is_empty() {
            imdb.to_owned()
        } else {
            tmdb.clone()
        },
        tmdb_id: tmdb,
        imdb: imdb.to_owned(),
        poster_provider: Some(Provider::Fanart),
        poster_url: primary,
        poster_alternatives: alternatives,
        ..Movie::default()
    })
}

/// Only used for an explicit connection test. A valid API reply and a
/// working image host are separate outcomes, especially on filtered networks.
pub(super) async fn check<F>(
    reply: &Value,
    fetch: impl FnOnce(String) -> F,
) -> Result<Option<String>, String>
where
    F: Future<Output = Option<Vec<u8>>>,
{
    if number(&reply["tmdb_id"]).as_deref() != Some(TEST_MOVIE) {
        return Err(invalid_response());
    }
    let sample = Movie {
        provider: Provider::Tmdb,
        id: TEST_MOVIE.into(),
        ..Movie::default()
    };
    let report = |event| media::poster(Provider::Fanart.tag(), "check_image", event, None);
    let Some(movie) = poster(reply, &sample, crate::i18n::english()) else {
        report("no_poster");
        return Ok(Some(message(
            "Ключ Fanart.tv работает. В тестовом ответе нет подходящего постера для проверки.",
            "The Fanart.tv key works. The test response contains no suitable poster to check.",
        )));
    };
    let Some(bytes) = fetch(movie.poster_url).await else {
        report("download_failed");
        return Ok(Some(message(
            "Ключ Fanart.tv работает. Не удалось загрузить тестовый постер. Проверьте доступ к assets.fanart.tv.",
            "The Fanart.tv key works. Could not download the test poster. Check access to assets.fanart.tv.",
        )));
    };
    if !tokio::task::spawn_blocking(move || crate::library::posters::validate(&bytes).is_ok())
        .await
        .unwrap_or(false)
    {
        report("decode_failed");
        return Ok(Some(message(
            "Ключ Fanart.tv работает. Не удалось прочитать изображение тестового постера. Повторите проверку позже.",
            "The Fanart.tv key works. Could not decode the test poster. Try again later.",
        )));
    }
    report("decoded");
    Ok(None)
}
