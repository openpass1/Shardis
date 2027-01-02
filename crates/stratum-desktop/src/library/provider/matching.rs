//! Validate results against the complete release names, independent of the
//! keyword used to discover them. A series prefix is never proof of identity.
use super::{Movie, scan, title_matches};
use crate::monitor::media;

pub(super) fn any_title(movie: &Movie, titles: &[String]) -> bool {
    titles.iter().any(|name| title_matches(movie, name))
}

// A translation can omit the part number. In that case return None until
// another name (e.g. original title from details) confirms the number.
pub(super) fn matching_parts(movie: &Movie, titles: &[String]) -> Option<bool> {
    let mut parts = titles.iter().flat_map(|s| scan::part_numbers(s));
    let expected = parts.next();
    let mut actual = [&movie.original, &movie.title_ru, &movie.title_en]
        .into_iter()
        .flat_map(|s| scan::part_numbers(s));
    let first = actual.next();
    if parts.chain(actual).any(|n| Some(n) != expected) {
        return Some(false);
    }
    if expected.is_some() && first.is_none() {
        return None;
    }
    Some(expected == first)
}

fn plausible(movie: &Movie, titles: &[String], year: Option<i32>) -> bool {
    (movie.year.is_none() || movie.year == year) && any_title(movie, titles)
}

// A second keyword must not silently replace a matching candidate from
// an incomplete result for the full title.
pub(in crate::library) fn has_plausible_match(
    movies: &[Movie],
    titles: &[String],
    year: Option<i32>,
) -> bool {
    movies.iter().any(|movie| plausible(movie, titles, year))
}

// Truncating a page cannot disambiguate two films with the same title and year.
pub(in crate::library) fn competing(
    movies: &[Movie],
    titles: &[String],
    year: Option<i32>,
) -> bool {
    movies
        .iter()
        .filter(|movie| plausible(movie, titles, year))
        .nth(1)
        .is_some()
}

pub(super) const DETAIL_LIMIT: usize = 3;

// A same-name film without a year can sort below three unrelated films
// from the right year. Keep it visible to both the picker and the automatic
// alias guard. Uniqueness is always checked before limiting this list.
pub(super) fn shortlist<T>(
    rows: &mut Vec<T>,
    titles: &[String],
    year: Option<i32>,
    movie: impl Fn(&T) -> &Movie,
) {
    rows.sort_by_key(|row| rank(movie(row), titles, year));
    if rows.len() <= DETAIL_LIMIT {
        return;
    }
    if let Some(first) = rows
        .iter()
        .position(|row| plausible(movie(row), titles, year))
        && first >= DETAIL_LIMIT
    {
        rows.swap(first, DETAIL_LIMIT - 1);
    }
    rows.truncate(DETAIL_LIMIT);
}

// Rank before limiting detail requests, and again after combining sources.
// The first field is the UI group: requested year, missing year, other years.
// Without a year filter all results share a group. Rank is never proof of a match.
pub(in crate::library) fn rank(
    movie: &Movie,
    titles: &[String],
    year: Option<i32>,
) -> (u8, bool, bool, u32) {
    let group = match (year, movie.year) {
        (Some(_), None) => 1,
        (Some(a), Some(b)) if a != b => 2,
        _ => 0,
    };
    let distance = year.zip(movie.year).map_or(0, |(a, b)| a.abs_diff(b));
    (
        group,
        matching_parts(movie, titles) == Some(false),
        !any_title(movie, titles),
        distance,
    )
}

fn selection(
    movies: &[Movie],
    titles: &[String],
    year: Option<i32>,
) -> Result<usize, &'static str> {
    let year = year.ok_or("year_required")?;
    if movies.iter().any(|movie| movie.incomplete_search) {
        return Err("incomplete");
    }
    // Both translations must point to a single candidate. A second result
    // matching only the other language is still a competing identity.
    let mut found = None;
    let mut missing = "title_mismatch";
    for (index, movie) in movies.iter().enumerate() {
        if !any_title(movie, titles) {
            continue;
        }
        let Some(actual) = movie.year else {
            return Err("year_unknown");
        };
        if actual != year {
            missing = "year_mismatch";
            continue;
        }
        match matching_parts(movie, titles) {
            Some(false) => return Err("part_conflict"),
            None => return Err("part_missing"),
            Some(true) => {}
        }
        if found.replace(index).is_some() {
            return Err("ambiguous");
        }
    }
    found.ok_or(missing)
}

pub(in crate::library) fn confident_titles(
    movies: &[Movie],
    titles: &[String],
    year: Option<i32>,
) -> Option<usize> {
    selection(movies, titles, year).ok()
}

// Only report the final decision. Providers can run the same check on
// summaries before they request details, which may supply a missing title.
pub(in crate::library) fn reported_match(
    movies: &[Movie],
    titles: &[String],
    year: Option<i32>,
) -> Option<usize> {
    let provider = movies.first()?.provider;
    selection(movies, titles, year)
        .map_err(|reason| {
            media::lookup(provider.tag(), "selection", reason, None);
        })
        .ok()
}
