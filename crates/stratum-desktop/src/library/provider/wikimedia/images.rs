//! A Wikidata filename is only a hint. Verify the Commons file's own rights
//! before using its thumbnail. Never fetch local Wikipedia fair-use images.
use super::{COMMONS, Candidate, Movie, Url, Value, api, valid_page};
use crate::monitor::media;

const THUMB: &str = "https://upload.wikimedia.org/wikipedia/commons/thumb/";
const ORIGINAL: &str = "https://upload.wikimedia.org/wikipedia/commons/";
const MAX_URL: usize = 2048;
// Two poster claims, one lead image per language and two general images.
pub(super) const MAX_FILES_PER_FILM: usize = 6;

pub(super) fn file_name(name: &str) -> bool {
    valid_page(name)
        && !name.contains([':', '/', '?', '%'])
        && name.rsplit_once('.').is_some_and(|(stem, ext)| {
            !stem.is_empty()
                && matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "jpg" | "jpeg" | "png" | "webp" | "svg"
                )
        })
}

// PageImages can return e.g. a portrait of the director. Require both a
// poster marker and the exact film title, allowing only known qualifiers.
pub(super) fn article_poster(movie: &Movie, file: &str) -> bool {
    // Called after file_name has checked the candidate's format.
    let tokens = |s: &str| {
        s.to_lowercase()
            .replace('ё', "е")
            .split(|c: char| !c.is_alphanumeric())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let words = tokens(file.rsplit_once('.').unwrap().0);
    let marker = |s: &str| {
        matches!(
            s,
            "poster" | "постер" | "афиша" | "киноафиша" | "плакат" | "киноплакат"
        )
    };
    for title in [&movie.title_en, &movie.title_ru, &movie.original] {
        let title = tokens(title);
        if title.is_empty() || title.len() >= words.len() {
            continue;
        }
        let Some(i) = words.windows(title.len()).position(|w| w == title) else {
            continue;
        };
        let mut extra = words[..i].iter().chain(&words[i + title.len()..]);
        if extra.clone().any(|w| marker(w))
            && extra.all(|w| {
                marker(w)
                    || matches!(
                        w.as_str(),
                        "film"
                            | "movie"
                            | "theatrical"
                            | "release"
                            | "official"
                            | "фильм"
                            | "фильма"
                            | "фильму"
                            | "к"
                            | "года"
                    )
                    || movie.year.is_some_and(|year| w.parse::<i32>() == Ok(year))
            })
        {
            return true;
        }
    }
    false
}

// Inspect the raw string before URL normalization. Both the directory and
// the thumbnail must name the same file, including encoded non-ASCII names.
fn file_from_url(url: &str) -> Option<String> {
    if url.len() > MAX_URL || !url.is_ascii() {
        return None;
    }
    let path = url.strip_prefix(ORIGINAL)?;
    let mut parts = path.strip_prefix("thumb/").unwrap_or(path).split('/');
    let (a, ab, file) = (parts.next()?, parts.next()?, parts.next()?);
    if a.len() != 1
        || ab.len() != 2
        || !ab.starts_with(a)
        || !ab.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    // Keep the extension literal so a percent-encoded SVG suffix can
    // never turn a source file into an apparently raster-only URL.
    let ext = file.rsplit_once('.')?.1;
    if ext.contains('%') {
        return None;
    }
    let svg = ext.eq_ignore_ascii_case("svg");
    if url.starts_with(THUMB) {
        let (width, rendered) = parts.next()?.split_once("px-")?;
        // Never fetch or decode SVG. Commons can render a PNG thumbnail.
        let raster = if svg {
            rendered.strip_suffix(".png")?
        } else {
            rendered
        };
        if raster != file
            || width.len() > 4
            || !width.bytes().all(|b| b.is_ascii_digit())
            || !(32..=1024).contains(&width.parse::<u16>().ok()?)
        {
            return None;
        }
    } else if svg {
        return None;
    }
    if parts.next().is_some() {
        return None;
    }
    let mut raw = file;
    let mut decoded = Vec::new();
    while let Some(&byte) = raw.as_bytes().first() {
        if byte == b'%' {
            let pair = raw.get(1..3)?;
            if !pair.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            let value = u8::from_str_radix(pair, 16).ok()?;
            if value == b'.' {
                return None;
            }
            decoded.push(value);
            raw = &raw[3..];
        } else {
            if !byte.is_ascii_graphic() {
                return None;
            }
            decoded.push(byte);
            raw = &raw[1..];
        }
    }
    let name = String::from_utf8(decoded).ok()?;
    file_name(&name).then_some(name)
}

pub(in super::super) fn allowed_poster(url: &str) -> bool {
    file_from_url(url).is_some()
}

// Use the original result position before filtering. The worker reports
// the same candidate number for the year check and any manual selection.
fn report(index: usize, code: &'static str) {
    media::Trace::current()
        .candidate(index)
        .run(|| media::poster("wikimedia", "commons", code, None));
}

pub(super) fn query(items: &[Candidate]) -> Result<Option<Url>, String> {
    for (index, item) in items
        .iter()
        .enumerate()
        .filter(|(_, item)| item.images.is_empty())
    {
        let code = if item.unverified_page_image {
            "unverified_page_image"
        } else if item.unsupported_file {
            "unsupported_file"
        } else {
            "no_candidates"
        };
        report(index, code);
    }
    let mut url = api(COMMONS, "query")?;
    url.query_pairs_mut().extend_pairs([
        ("prop", "imageinfo"), ("iiprop", "url|size|mime|extmetadata"), ("iiurlwidth", "330"),
        ("iiextmetadatalanguage", "en"),
        ("iiextmetadatafilter", "LicenseShortName|LicenseUrl|Copyrighted|AttributionRequired|Attribution|NonFree|Restrictions|DeletionReason"),
    ]);
    // Fit one request even with long, percent-encoded filenames. Give
    // every movie's first choice priority over its alternatives.
    let mut files = Vec::new();
    let mut result = None;
    for index in 0..MAX_FILES_PER_FILM {
        for name in items
            .iter()
            .take(3)
            .filter_map(|item| item.images.get(index))
        {
            let file = format!("File:{name}");
            if files.contains(&file) {
                continue;
            }
            files.push(file);
            let mut request = url.clone();
            request
                .query_pairs_mut()
                .append_pair("titles", &files.join("|"));
            if request.as_str().len() <= MAX_URL {
                result = Some(request);
            } else {
                files.pop();
            }
        }
    }
    Ok(result)
}

fn permitted(metadata: &Value) -> bool {
    // Missing optional flags are empty. A malformed flag is never proof
    // that the image is unrestricted.
    let field = |key: &str| {
        metadata
            .get(key)
            .map_or("", |v| v["value"].as_str().unwrap_or("?").trim())
    };
    if !field("AttributionRequired").eq_ignore_ascii_case("false")
        || !field("Attribution").is_empty()
        || (!field("NonFree").is_empty() && !field("NonFree").eq_ignore_ascii_case("false"))
        || !field("Restrictions").is_empty()
        || !field("DeletionReason").is_empty()
    {
        return false;
    }
    match field("LicenseShortName") {
        "CC0" | "CC0 1.0" => {
            field("LicenseUrl") == "https://creativecommons.org/publicdomain/zero/1.0/"
        }
        "Public domain" => {
            field("Copyrighted").eq_ignore_ascii_case("false")
                && matches!(
                    field("LicenseUrl"),
                    "" | "https://creativecommons.org/publicdomain/mark/1.0/"
                )
        }
        _ => false,
    }
}

fn image_url(info: &Value) -> Option<&str> {
    if let Some(url) = info["thumburl"]
        .as_str()
        .filter(|url| url.starts_with(THUMB))
    {
        return Some(url);
    }
    // Commons may omit the thumbnail or reuse the original URL when a
    // raster is already small. Keep the download and decoder limits too.
    if !(1..=330).contains(&info["width"].as_u64()?)
        || !(1..=2048).contains(&info["height"].as_u64()?)
        || !(1..=super::super::POSTER_LIMIT as u64).contains(&info["size"].as_u64()?)
        || !matches!(
            info["mime"].as_str()?,
            "image/jpeg" | "image/png" | "image/webp"
        )
    {
        return None;
    }
    info["url"]
        .as_str()
        .filter(|url| url.starts_with(ORIGINAL) && !url.starts_with(THUMB))
}

fn select<'a>(item: &Candidate, query: &'a Value) -> Result<&'a str, &'static str> {
    let pages = query["pages"].as_array().ok_or("invalid_response")?;
    let mut reason = "no_match";
    for name in &item.images {
        let Some(info) = pages
            .iter()
            .find(|p| {
                p["ns"] == 6
                    && p.get("missing").is_none()
                    && p.get("invalid").is_none()
                    && p["title"]
                        .as_str()
                        .and_then(|s| s.strip_prefix("File:"))
                        .is_some_and(|s| s.replace(' ', "_") == *name)
            })
            .and_then(|p| p["imageinfo"].get(0))
        else {
            continue;
        };
        if !permitted(&info["extmetadata"]) {
            reason = "rights_restricted";
        } else if let Some(url) = image_url(info)
            && file_from_url(url).is_some_and(|s| s.replace(' ', "_") == *name)
        {
            return Ok(url);
        } else {
            reason = "unsupported_url";
        }
    }
    Err(reason)
}

pub(super) fn apply(items: &mut [Candidate], query: &Value) {
    for (index, item) in items
        .iter_mut()
        .enumerate()
        .filter(|(_, item)| !item.images.is_empty())
    {
        let code = match select(item, query) {
            Ok(url) => {
                item.movie.poster_url = url.to_owned();
                "selected"
            }
            Err(reason) => reason,
        };
        report(index, code);
    }
}
