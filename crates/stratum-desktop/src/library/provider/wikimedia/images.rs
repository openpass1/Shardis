//! A Wikidata filename is only a hint. Verify the Commons file's own rights
//! before using its thumbnail. Never fetch local Wikipedia fair-use images.
use super::{COMMONS, Candidate, Url, Value, api, valid_page};

const THUMB: &str = "https://upload.wikimedia.org/wikipedia/commons/thumb/";

pub(super) fn file_name(name: &str) -> bool {
    valid_page(name)
        && !name.contains([':', '/', '?', '%'])
        && name.rsplit_once('.').is_some_and(|(stem, ext)| {
            !stem.is_empty()
                && matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "jpg" | "jpeg" | "png" | "webp"
                )
        })
}

// Inspect the raw string before URL normalization. Both the directory and
// the thumbnail must name the same file, including encoded non-ASCII names.
fn thumbnail(url: &str) -> Option<String> {
    if url.len() > 2048 || !url.is_ascii() {
        return None;
    }
    let mut parts = url.strip_prefix(THUMB)?.split('/');
    let (a, ab, file, thumb) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some()
        || a.len() != 1
        || ab.len() != 2
        || !ab.starts_with(a)
        || !ab.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    let (width, rendered) = thumb.split_once("px-")?;
    if rendered != file
        || width.len() > 4
        || !width.bytes().all(|b| b.is_ascii_digit())
        || !(32..=1024).contains(&width.parse::<u16>().ok()?)
    {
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
    thumbnail(url).is_some()
}

pub(super) fn query(items: &[Candidate]) -> Result<Option<Url>, String> {
    let mut files = Vec::new();
    for name in items.iter().flat_map(|item| &item.images) {
        let file = format!("File:{name}");
        if !files.contains(&file) {
            files.push(file);
        }
    }
    if files.is_empty() {
        return Ok(None);
    }
    let mut url = api(COMMONS, "query")?;
    url.query_pairs_mut().extend_pairs([
        ("prop", "imageinfo"), ("iiprop", "url|extmetadata"), ("iiurlwidth", "330"),
        ("iiextmetadatalanguage", "en"),
        ("iiextmetadatafilter", "LicenseShortName|LicenseUrl|Copyrighted|AttributionRequired|Attribution|NonFree|Restrictions|DeletionReason"),
        ("titles", files.join("|").as_str()),
    ]);
    Ok(Some(url))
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

pub(super) fn apply(items: &mut [Candidate], query: &Value) {
    let Some(pages) = query["pages"].as_array() else {
        return;
    };
    for item in items {
        for name in &item.images {
            let expected = name.replace(' ', "_");
            let Some(page) = pages.iter().find(|p| {
                p["ns"] == 6
                    && p["title"]
                        .as_str()
                        .and_then(|s| s.strip_prefix("File:"))
                        .is_some_and(|s| s.replace(' ', "_") == expected)
            }) else {
                continue;
            };
            let info = &page["imageinfo"][0];
            if let Some(url) = info["thumburl"].as_str()
                && permitted(&info["extmetadata"])
                && thumbnail(url).is_some_and(|s| s.replace(' ', "_") == expected)
            {
                item.movie.poster_url = url.to_owned();
                break;
            }
        }
    }
}
