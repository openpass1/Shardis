//! Convert the two providers' JSON envelopes to film records. Missing text
//! stays empty so that the UI can distinguish a fallback from a translation.
#[cfg(test)]
mod tests;

#[cfg(test)]
use super::confident;
use super::{
    Movie, Provider, TMDB_POSTERS, Value, allowed_poster, artwork, invalid_response,
    matching::{DETAIL_LIMIT, any_title, competing, confident_titles, matching_parts, shortlist},
};
use crate::library::{Rating, RatingSource};
use crate::monitor::media;

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default().trim()
}

fn title(value: &Value) -> String {
    text(value).chars().take(512).collect()
}

fn names(rows: &Value, field: &str) -> Vec<String> {
    let mut names = Vec::new();
    for row in rows.as_array().into_iter().flatten() {
        let name = text(&row[field]);
        if !name.is_empty() && name.len() <= 128 && !names.iter().any(|n| n == name) {
            names.push(name.to_owned());
            if names.len() == 16 {
                break;
            }
        }
    }
    names
}

fn rating(item: &Value, source: RatingSource, average: &str, count: &str) -> Option<Rating> {
    let votes = match &item[count] {
        Value::Null => None,
        n => Some(n.as_u64()?),
    };
    Rating::new(source, item[average].as_f64()?, votes)
}

fn year(value: &Value) -> Option<i32> {
    let raw = value.as_i64().or_else(|| {
        let raw = text(value).split('-').next()?;
        (raw.len() == 4).then(|| raw.parse().ok())?
    })?;
    (1800..=2200).contains(&raw).then_some(raw as i32)
}

fn summary(provider: Provider, item: &Value) -> Option<Movie> {
    let mut movie = Movie {
        provider,
        ..Movie::default()
    };
    let (id, date) = match provider {
        Provider::Tmdb => {
            if item.get("media_type").is_some_and(|kind| kind != "movie") {
                return None;
            }
            movie.original = title(&item["original_title"]);
            // Search always requests ru-RU. The details endpoint can also
            // provide a translated title for non-English originals.
            movie.title_ru = title(&item["title"]);
            (item["id"].as_u64()?, &item["release_date"])
        }
        Provider::Kinopoisk => {
            if item["type"] != "FILM" || item["serial"] == true {
                return None;
            }
            movie.title_ru = title(&item["nameRu"]);
            movie.title_en = title(&item["nameEn"]);
            movie.original = title(&item["nameOriginal"]);
            (item["kinopoiskId"].as_u64()?, &item["year"])
        }
        _ => return None,
    };
    if id == 0
        || (movie.title_ru.is_empty() && movie.title_en.is_empty() && movie.original.is_empty())
    {
        return None;
    }
    movie.id = id.to_string();
    if provider == Provider::Tmdb {
        movie.tmdb_id.clone_from(&movie.id);
    }
    movie.year = year(date);
    // An omitted date may be supplied by the details endpoint. Invalid
    // values must not silently be treated as missing dates.
    movie.incomplete_search = movie.year.is_none()
        && !date.is_null()
        && !date.as_str().is_some_and(|s| s.trim().is_empty());
    if provider == Provider::Kinopoisk {
        let link = |field: &str| artwork::kinopoisk_url(&movie.id, text(&item[field]));
        // A numbered preview can be upgraded at download time. An opaque
        // CDN path cannot, so prefer an explicitly supplied original there.
        let preview = link("posterUrlPreview");
        movie.poster_url = match preview {
            Some(url) if !artwork::avatar(&url) => url,
            other => link("posterUrl").or(other).unwrap_or_default(),
        };
    }
    Some(movie)
}

#[cfg(test)]
pub(super) fn candidates(
    provider: Provider,
    page: &Value,
    title: &str,
    year: Option<i32>,
) -> Result<Vec<Movie>, String> {
    candidates_for(provider, page, title, year, &[])
}

pub(super) fn candidates_for(
    provider: Provider,
    page: &Value,
    title: &str,
    year: Option<i32>,
    titles: &[String],
) -> Result<Vec<Movie>, String> {
    let (list, total, pages) = match provider {
        Provider::Tmdb => ("results", "total_results", "total_pages"),
        Provider::Kinopoisk => ("items", "total", "totalPages"),
        _ => return Err(invalid_response()),
    };
    // An interactive query has no catalog aliases. For every automatic
    // request, including shortened keywords, use the original full names.
    let manual;
    let titles = if titles.is_empty() {
        manual = [title.to_owned()];
        &manual[..]
    } else {
        titles
    };
    let items = page[list]
        .as_array()
        .filter(|items| items.len() <= 20)
        .ok_or_else(invalid_response)?;
    let mut movies: Vec<Movie> = items
        .iter()
        .filter_map(|item| summary(provider, item))
        .collect();
    // Decide uniqueness before limiting detail requests. Truncated, malformed
    // or ambiguous pages must never become certain just by dropping entries.
    let complete = page[pages] == 1
        && page[total].as_u64() == Some(movies.len() as u64)
        && items.len() == movies.len()
        && movies.iter().enumerate().all(|(i, m)| {
            !m.incomplete_search && !movies[..i].iter().any(|other| other.id == m.id)
        });
    let report = |code| media::lookup(provider.tag(), "candidates", code, None);
    if complete && let Some(index) = confident_titles(&movies, titles, year) {
        report("unique");
        return Ok(vec![movies.swap_remove(index)]);
    }
    // A translated or original title may only appear in the details. Let
    // confident() re-evaluate the *whole* result after enrichment, but never
    // resolve an existing tie just because one title changes in the details.
    let ambiguous = competing(&movies, titles, year);
    let part_conflict = movies.iter().any(|m| {
        (m.year.is_none() || m.year == year)
            && any_title(m, titles)
            && matching_parts(m, titles) == Some(false)
    });
    let recheck =
        complete && movies.len() <= DETAIL_LIMIT && year.is_some() && !ambiguous && !part_conflict;
    report(if items.is_empty() {
        "raw_empty"
    } else if movies.is_empty() {
        "all_filtered"
    } else if items.len() != movies.len() {
        "filtered"
    } else if !complete {
        "incomplete"
    } else if ambiguous {
        "ambiguous"
    } else if part_conflict {
        "part_conflict"
    } else if movies.len() > DETAIL_LIMIT {
        "too_many"
    } else {
        "recheck"
    });
    shortlist(&mut movies, titles, year, |m| m);
    if !recheck {
        for candidate in &mut movies {
            candidate.incomplete_search = true;
        }
    }
    Ok(movies)
}

// For each field independently, prefer ru-RU/en-US and then nonempty text
// explicitly tagged with the same language from another region.
fn translated<'a>(rows: &'a [Value], lang: &str, region: &str, field: &str) -> &'a str {
    rows.iter()
        .filter(|row| row["iso_639_1"] == lang && !text(&row["data"][field]).is_empty())
        .max_by_key(|row| row["iso_3166_1"] == region)
        .map_or("", |row| text(&row["data"][field]))
}

fn tmdb(movie: &mut Movie, item: &Value) -> Result<(), String> {
    let translations = &item["translations"];
    if translations.get("id").is_some_and(|id| id != &item["id"]) {
        return Err(invalid_response());
    }
    let rows = translations["translations"]
        .as_array()
        .ok_or_else(invalid_response)?;
    for (lang, region, title, overview) in [
        ("ru", "RU", &mut movie.title_ru, &mut movie.overview_ru),
        ("en", "US", &mut movie.title_en, &mut movie.overview_en),
    ] {
        let localized = translated(rows, lang, region, "title");
        if !localized.is_empty() {
            *title = localized.chars().take(512).collect();
        } else if item["original_language"] == lang && !movie.original.is_empty() {
            title.clone_from(&movie.original);
        }
        *overview = translated(rows, lang, region, "overview").to_owned();
    }
    movie.countries = names(&item["production_countries"], "name");
    movie.ratings = rating(item, RatingSource::Tmdb, "vote_average", "vote_count")
        .into_iter()
        .collect();
    let path = text(&item["poster_path"]);
    if let Some(name) = path.strip_prefix('/') {
        let url = format!("{TMDB_POSTERS}{name}");
        if allowed_poster(movie.provider, &url) {
            movie.poster_url = url;
        }
    }
    Ok(())
}

fn kinopoisk(movie: &mut Movie, item: &Value) {
    // nameEn is only a title. This API has no English plot field.
    let description = text(&item["description"]);
    let short = text(&item["shortDescription"]);
    movie.short_ru = description.is_empty() && !short.is_empty();
    movie.overview_ru = if movie.short_ru { short } else { description }.to_owned();
    movie.countries = names(&item["countries"], "country");
    movie.ratings = [
        rating(
            item,
            RatingSource::Kinopoisk,
            "ratingKinopoisk",
            "ratingKinopoiskVoteCount",
        ),
        rating(
            item,
            RatingSource::Imdb,
            "ratingImdb",
            "ratingImdbVoteCount",
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    movie.age_rating = age_rating(item);
}

fn age_rating(item: &Value) -> String {
    let mut labels = Vec::new();
    if let Some(age) = text(&item["ratingAgeLimits"])
        .strip_prefix("age")
        .and_then(|n| n.parse::<u8>().ok())
        .filter(|&n| n <= 21)
    {
        labels.push(format!("{age}+"));
    }
    let mpaa = text(&item["ratingMpaa"]).to_ascii_uppercase();
    let code = match mpaa.as_str() {
        "PG13" => "PG-13",
        "NC17" => "NC-17",
        "G" | "PG" | "PG-13" | "R" | "NC-17" => &mpaa,
        _ => return labels.join(" · "),
    };
    labels.push(format!("MPAA {code}"));
    labels.join(" · ")
}

pub(super) fn details(mut movie: Movie, item: &Value) -> Result<Movie, String> {
    let updated = summary(movie.provider, item).ok_or_else(invalid_response)?;
    if updated.id != movie.id {
        return Err(invalid_response());
    }
    if movie.year != updated.year {
        // A known release year cannot disappear or change during lookup.
        movie.incomplete_search |= movie.year.is_some();
        movie.year = updated.year.or(movie.year);
    }
    movie.incomplete_search |= updated.incomplete_search;
    if !updated.original.is_empty() {
        movie.original = updated.original;
    }
    let (runtime, genre, imdb) = match movie.provider {
        Provider::Tmdb => {
            tmdb(&mut movie, item)?;
            movie.tmdb_id = updated.tmdb_id;
            let imdb = text(&item["imdb_id"]);
            let ids = &item["external_ids"];
            let external = text(&ids["imdb_id"]);
            if ids.get("id").is_some_and(|id| id != &item["id"])
                || !external.is_empty() && !imdb.is_empty() && external != imdb
            {
                return Err(invalid_response());
            }
            (
                "runtime",
                "name",
                if imdb.is_empty() { external } else { imdb },
            )
        }
        Provider::Kinopoisk => {
            if !updated.poster_url.is_empty() {
                movie.poster_url = updated.poster_url;
            }
            artwork::restore_poster(&mut movie);
            if !updated.title_ru.is_empty() {
                movie.title_ru = updated.title_ru;
            }
            if !updated.title_en.is_empty() {
                movie.title_en = updated.title_en;
            }
            kinopoisk(&mut movie, item);
            ("filmLength", "genre", text(&item["imdbId"]))
        }
        _ => return Err(invalid_response()),
    };
    if imdb
        .strip_prefix("tt")
        .is_some_and(|id| (7..=12).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_digit()))
    {
        movie.imdb = imdb.to_owned();
    }
    movie.runtime = item[runtime]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .filter(|n| *n > 0);
    movie.genres = names(&item["genres"], genre);
    Ok(movie)
}
