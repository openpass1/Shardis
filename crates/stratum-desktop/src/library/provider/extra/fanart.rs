//! fanart.tv v3.2 movie artwork. A background or a logo is not a poster.
use super::{Movie, Provider, Value, number, valid_imdb, valid_number};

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
    let (_, path) = reply["movieposter"]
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
        .max_by_key(|(score, _)| *score)?;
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
        poster_url: format!("{ASSETS}fanart/{path}"),
        ..Movie::default()
    })
}
