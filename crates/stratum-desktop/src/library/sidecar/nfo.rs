use super::{Movie, NFO_LIMIT};
use crate::library::{Rating, RatingSource};
use roxmltree::{Document, Node, ParsingOptions};

// Only direct, plain text fields. Ignore Kodi's artwork URLs, scraper IDs,
// paths, trailers, actors and nested markup regardless of their attributes.
fn plain<'a>(node: Node<'a, '_>) -> Option<&'a str> {
    let mut children = node.children();
    let first = children.next()?;
    if !first.is_text() || children.next().is_some() {
        return None;
    }
    let value = first.text()?.trim();
    let lower = value.to_ascii_lowercase();
    if value.is_empty()
        || value.contains(['<', '>', '\\'])
        || ["//", "file:", "javascript:", "data:", "magnet:"]
            .iter()
            .any(|s| lower.contains(s))
        || value
            .chars()
            .any(|c| matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
    {
        return None;
    }
    Some(value)
}

fn localized(node: Node<'_, '_>, ru: &mut String, en: &mut String) {
    let Some(value) = plain(node) else {
        return;
    };
    let language = node
        .attribute(("http://www.w3.org/XML/1998/namespace", "lang"))
        .or_else(|| node.attribute("lang"))
        .and_then(|s| s.split(['-', '_']).next());
    let russian = match language {
        Some(s) if s.eq_ignore_ascii_case("ru") => true,
        Some(s) if s.eq_ignore_ascii_case("en") => false,
        Some(_) => return,
        None => value.chars().any(|c| matches!(c, 'А'..='я' | 'ё' | 'Ё')),
    };
    let slot = if russian { ru } else { en };
    if slot.is_empty() {
        if node.has_tag_name("title") {
            slot.extend(value.chars().take(512));
        } else {
            // The NFO byte limit already bounds the full plot or outline.
            slot.push_str(value);
        }
    }
}

fn labels(node: Node<'_, '_>, labels: &mut Vec<String>) {
    let Some(value) = plain(node) else { return };
    for label in value.split('/').map(str::trim) {
        if labels.len() >= 16 {
            break;
        }
        if (1..=128).contains(&label.len()) && !labels.iter().any(|s| s.eq_ignore_ascii_case(label))
        {
            labels.push(label.to_owned());
        }
    }
}

fn child<'a, 'b>(node: Node<'a, 'b>, name: &str) -> Option<Node<'a, 'b>> {
    node.children()
        .find(|n| n.has_tag_name(name) && n.tag_name().namespace().is_none())
}

// Older exports often use thousands separators in the vote count.
fn votes(node: Node<'_, '_>) -> Option<u64> {
    let text = plain(node)?;
    if text.bytes().all(|b| b.is_ascii_digit()) {
        return text.parse().ok();
    }
    let mut groups = text.split([',', ' ', '\u{a0}', '\u{202f}']);
    let first = groups.next()?;
    if !(1..=3).contains(&first.len()) {
        return None;
    }
    groups.try_fold(first.parse::<u64>().ok()?, |total, group| {
        if group.len() != 3 || !group.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        total.checked_mul(1000)?.checked_add(group.parse().ok()?)
    })
}

fn rating(node: Node<'_, '_>, value: Node<'_, '_>, count: Option<Node<'_, '_>>) -> Option<Rating> {
    let name = node
        .attribute("name")
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let source = match name.as_str() {
        "imdb" => RatingSource::Imdb,
        "themoviedb" | "tmdb" => RatingSource::Tmdb,
        "kinopoisk" | "кинопоиск" => RatingSource::Kinopoisk,
        _ => RatingSource::Nfo,
    };
    let value = plain(value)?.parse::<f64>().ok()?;
    let max = node
        .attribute("max")
        .unwrap_or("10")
        .trim()
        .parse::<f64>()
        .ok()?;
    if !max.is_finite() || max <= 0.0 || value > max {
        return None;
    }
    let votes = if let Some(count) = count {
        Some(votes(count)?)
    } else {
        None
    };
    Rating::new(source, value * 10.0 / max, votes)
}

fn ratings(root: Node<'_, '_>) -> Vec<Rating> {
    let mut result = Vec::new();
    if let Some(list) = child(root, "ratings") {
        for node in list
            .children()
            .filter(|n| n.has_tag_name("rating") && n.tag_name().namespace().is_none())
        {
            if let Some(value) = child(node, "value")
                && let Some(item) = rating(node, value, child(node, "votes"))
                && !result.iter().any(|r: &Rating| r.source == item.source)
            {
                result.push(item);
            }
        }
    }
    // Kodi's legacy field can repeat the default modern rating.
    if result.is_empty()
        && let Some(node) = child(root, "rating")
        && let Some(item) = rating(node, node, child(root, "votes"))
    {
        result.push(item);
    }
    result
}

pub(super) fn parse(bytes: &[u8]) -> Option<Movie> {
    if bytes.len() as u64 > NFO_LIMIT {
        return None;
    }
    let document = Document::parse_with_options(
        str::from_utf8(bytes).ok()?,
        ParsingOptions {
            allow_dtd: false,
            nodes_limit: 4096,
            entity_resolver: None,
        },
    )
    .ok()?;
    let root = document.root_element();
    if !root.has_tag_name("movie")
        || document
            .descendants()
            .any(|n| n.is_pi() || n.tag_name().name().eq_ignore_ascii_case("script"))
    {
        return None;
    }
    let mut movie = Movie {
        ratings: ratings(root),
        ..Movie::default()
    };
    let (mut outline_ru, mut outline_en) = (String::new(), String::new());
    for node in root
        .children()
        .filter(|n| n.is_element() && n.tag_name().namespace().is_none())
    {
        match node.tag_name().name() {
            "title" => localized(node, &mut movie.title_ru, &mut movie.title_en),
            "originaltitle" => {
                movie.original = plain(node).unwrap_or_default().chars().take(512).collect()
            }
            "year" => {
                movie.year = plain(node)
                    .and_then(|s| s.parse().ok())
                    .filter(|y| (1888..=2200).contains(y))
            }
            "runtime" => {
                movie.runtime = plain(node)
                    .and_then(|s| s.parse().ok())
                    .filter(|m| (1..=1440).contains(m))
            }
            "plot" => localized(node, &mut movie.overview_ru, &mut movie.overview_en),
            "outline" => localized(node, &mut outline_ru, &mut outline_en),
            "genre" => labels(node, &mut movie.genres),
            "country" => labels(node, &mut movie.countries),
            "mpaa" => {
                movie.age_rating = plain(node)
                    .filter(|s| s.len() <= 128)
                    .unwrap_or_default()
                    .to_owned()
            }
            _ => (),
        }
    }
    if movie.overview_ru.is_empty() && !outline_ru.is_empty() {
        movie.overview_ru = outline_ru;
        movie.short_ru = true;
    }
    if movie.overview_en.is_empty() && !outline_en.is_empty() {
        movie.overview_en = outline_en;
        movie.short_en = true;
    }
    (movie != Movie::default()).then_some(movie)
}
