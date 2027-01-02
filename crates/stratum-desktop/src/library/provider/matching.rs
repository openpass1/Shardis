//! Validate results against the complete release names, independent of the
//! keyword used to discover them. A series prefix is never proof of identity.
use super::{Movie, scan, title_matches};

pub(super) fn any_title(movie: &Movie, titles: &[String]) -> bool {
    titles.iter().any(|name| title_matches(movie, name))
}

fn consistent_parts(movie: &Movie, titles: &[String]) -> bool {
    let mut parts = titles.iter().flat_map(|s| scan::part_numbers(s));
    let expected = parts.next();
    parts.all(|n| Some(n) == expected)
        && [&movie.original, &movie.title_ru, &movie.title_en]
            .into_iter()
            .flat_map(|s| scan::part_numbers(s))
            .all(|n| Some(n) == expected)
}

pub(in crate::library) fn confident_titles(
    movies: &[Movie],
    titles: &[String],
    year: Option<i32>,
) -> Option<usize> {
    let year = year?;
    if movies.iter().any(|movie| movie.incomplete_search) {
        return None;
    }
    // Both translations must point to a single candidate. A second result
    // matching only the other language is still a competing identity.
    let mut matches = movies
        .iter()
        .enumerate()
        .filter(|(_, movie)| movie.year.is_none_or(|y| y == year) && any_title(movie, titles));
    let (index, movie) = matches.next()?;
    (movie.year == Some(year) && matches.next().is_none() && consistent_parts(movie, titles))
        .then_some(index)
}
