//! PoiskKino v1.5. Its own movie ID and the Kinopoisk ID are distinct
//! namespaces. In particular, externalId.kpHD is not a Kinopoisk film ID.
use super::{Movie, Provider, SearchError, Target, Value, invalid_response, number, valid_imdb};
use crate::library::{
    Rating, RatingSource,
    provider::{
        artwork, confident_titles,
        matching::{DETAIL_LIMIT, shortlist},
    },
};
use crate::monitor::media;

const YANDEX_CDN: &str = "https://cdnrrviubnyuntopbez5.svc.cdn.yandex.net/get-kinopoisk-image/";

pub(super) fn allowed(url: &str) -> bool {
    if let Some(path) = url
        .strip_prefix("https://image.openmoviedb.com/kinopoisk-images/")
        .or_else(|| url.strip_prefix(YANDEX_CDN))
    {
        // Only these two exact hosts share the avatar bucket/id/size
        // scheme. Never allow the entire Yandex CDN or arbitrary redirects.
        return artwork::avatar(&format!(
            "https://avatars.mds.yandex.net/get-kinopoisk-image/{path}"
        ));
    }
    artwork::avatar(url)
}

fn report(stage: &'static str, event: &'static str) {
    media::lookup(Provider::Poiskkino.tag(), stage, event, None);
}

pub(super) fn token_status(value: &Value) -> bool {
    value["error"].is_null()
        && value["success"] != false
        && ["requestsLimit", "requestsUsed", "requestsRemaining"]
            .iter()
            .any(|k| value[*k].is_u64())
}

fn text(field: &Value) -> &str {
    field.as_str().unwrap_or_default().trim()
}

fn label(field: &Value) -> String {
    text(field).chars().take(512).collect()
}

fn localized(row: &Value, key: &str, language: &str) -> String {
    let title = label(&row[key]);
    if !title.is_empty() {
        return title;
    }
    row["names"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|name| {
            text(&name["language"]).eq_ignore_ascii_case(language)
                && !text(&name["name"]).is_empty()
        })
        .map(|name| label(&name["name"]))
        .unwrap_or_default()
}

fn labels(rows: &Value) -> Vec<String> {
    let mut result = Vec::new();
    for row in rows.as_array().into_iter().flatten() {
        let name = text(&row["name"]);
        if (1..=128).contains(&name.len()) && !result.iter().any(|other| other == name) {
            result.push(name.to_owned());
            if result.len() == 16 {
                break;
            }
        }
    }
    result
}

fn rating(value: &Value, name: &str, source: RatingSource) -> Option<Rating> {
    let votes = match &value["votes"][name] {
        Value::Null => None,
        n => Some(n.as_u64()?),
    };
    Rating::new(source, value["rating"][name].as_f64()?, votes)
}

fn film(row: &Value) -> Result<Movie, &'static str> {
    let kind = text(&row["type"]);
    if row["isSeries"] == true || matches!(kind, "tv-series" | "animated-series" | "tv-show") {
        return Err("series");
    }
    if !matches!(kind, "movie" | "cartoon" | "anime") {
        return Err("unknown_type");
    }
    let id = number(&row["id"]).ok_or("missing_id")?;
    let title_ru = localized(row, "name", "ru");
    let title_en = localized(row, "enName", "en");
    let original = label(&row["alternativeName"]);
    if title_ru.is_empty() && title_en.is_empty() && original.is_empty() {
        return Err("missing_title");
    }
    let external = &row["externalId"];
    let imdb = text(&external["imdb"]);
    let overview = text(&row["description"]);
    let short = text(&row["shortDescription"]);
    let full = text(&row["poster"]["url"]);
    let preview = text(&row["poster"]["previewUrl"]);
    let mut posters = [full, preview].into_iter().filter(|url| allowed(url));
    let poster = posters.next();
    let poster_alternatives = posters
        .filter(|url| Some(*url) != poster)
        .map(|url| (Provider::Poiskkino, url.to_owned()))
        .collect();
    if poster.is_none() {
        report(
            "fields",
            if full.is_empty() && preview.is_empty() {
                "poster_missing"
            } else {
                "poster_rejected"
            },
        );
    } else if poster != Some(full) {
        report("fields", "preview_only");
    }
    let ratings = [
        rating(row, "kp", RatingSource::Kinopoisk),
        rating(row, "imdb", RatingSource::Imdb),
        rating(row, "tmdb", RatingSource::Tmdb),
    ]
    .into_iter()
    .flatten()
    .collect();
    let overview_ru = if overview.is_empty() { short } else { overview };
    if overview_ru.is_empty() {
        report("fields", "description_missing");
    }
    Ok(Movie {
        provider: Provider::Poiskkino,
        id,
        title_ru,
        title_en,
        original,
        imdb: if valid_imdb(imdb) {
            imdb.to_owned()
        } else {
            String::new()
        },
        tmdb_id: number(&external["tmdb"]).unwrap_or_default(),
        kp_id: number(&external["kp"]).unwrap_or_default(),
        year: row["year"]
            .as_u64()
            .filter(|n| (1800..=2200).contains(n))
            .map(|n| n as i32),
        runtime: row["movieLength"]
            .as_u64()
            .filter(|n| (1..=1440).contains(n))
            .map(|n| n as i32),
        age_rating: row["ageRating"]
            .as_u64()
            .filter(|n| *n <= 21)
            .map(|n| format!("{n}+"))
            .unwrap_or_default(),
        genres: labels(&row["genres"]),
        countries: labels(&row["countries"]),
        ratings,
        overview_ru: overview_ru.to_owned(),
        source_ru: (!overview_ru.is_empty()).then_some(Provider::Poiskkino),
        short_ru: overview.is_empty() && !short.is_empty(),
        poster_provider: poster.map(|_| Provider::Poiskkino),
        poster_url: poster.unwrap_or_default().to_owned(),
        poster_alternatives,
        ..Movie::default()
    })
}

// v1.5 may supply numbered pages or cursor flags. A contradictory marker,
// an unknown pagination scheme or a truncated page forbids auto-selection.
fn full_page(reply: &Value, count: usize) -> bool {
    let cursor = reply.get("hasNext").is_some() || reply.get("hasPrev").is_some();
    let numbered = reply["pages"] == 1 && reply["total"].is_u64();
    let issue = if !reply["next"].is_null()
        || !reply["prev"].is_null()
        || reply["hasNext"] == true
        || reply["hasPrev"] == true
    {
        Some("cursor_partial")
    } else if cursor && (reply["hasNext"] != false || reply["hasPrev"] != false) {
        Some("cursor_missing_flags")
    } else if reply.get("page").is_some_and(|page| *page != 1)
        || reply.get("pages").is_some_and(|pages| *pages != 1)
    {
        Some("other_pages")
    } else if reply
        .get("total")
        .is_some_and(|n| n.as_u64() != Some(count as u64))
    {
        Some("total_mismatch")
    } else if !cursor && !numbered {
        Some("unknown_pagination")
    } else {
        None
    };
    report(
        "pagination",
        issue.unwrap_or(if cursor {
            "cursor_complete"
        } else {
            "numbered_complete"
        }),
    );
    issue.is_none()
}

fn candidates(reply: &Value) -> Result<(Vec<Movie>, bool), String> {
    let Some(rows) = reply["docs"].as_array() else {
        report("candidates", "missing_docs");
        return Err(invalid_response());
    };
    if rows.len() > 20 {
        report("candidates", "too_many_docs");
        return Err(invalid_response());
    }
    let mut complete = full_page(reply, rows.len());
    let mut movies = Vec::<Movie>::new();
    for row in rows {
        // A series can share a TMDB number with a movie. Unknown or
        // malformed objects may be competing films, so keep the guard.
        match film(row) {
            Ok(movie) if !movies.iter().any(|old| old.id == movie.id) => movies.push(movie),
            Ok(_) => {
                report("candidate_filter", "duplicate_id");
                complete = false;
            }
            Err(reason) => {
                report("candidate_filter", reason);
                complete &= reason == "series";
            }
        }
    }
    if rows.is_empty() {
        report("candidates", "raw_empty");
    } else if movies.is_empty() {
        report("candidates", "all_filtered");
    }
    Ok((movies, complete))
}

fn consistent(old: &Movie, movie: &Movie) -> bool {
    let conflicts = |a: &str, b: &str| !a.is_empty() && !b.is_empty() && a != b;
    if conflicts(old.poiskkino_id(), &movie.id)
        || conflicts(old.kinopoisk_id(), &movie.kp_id)
        || conflicts(old.tmdb_id(), &movie.tmdb_id)
        || conflicts(&old.imdb, &movie.imdb)
    {
        report("identity", "id_conflict");
        false
    } else if old
        .year
        .zip(movie.year)
        .is_some_and(|(a, b)| a.abs_diff(b) > 1)
    {
        report("identity", "year_conflict");
        false
    } else {
        true
    }
}

fn details(reply: &Value, old: &Movie, id: &str) -> Option<Movie> {
    if reply.is_null() {
        report("identity", "details_missing");
        return None;
    }
    let movie = film(reply)
        .map_err(|why| report("candidate_filter", why))
        .ok()?;
    if movie.id != id {
        report("identity", "id_conflict");
        return None;
    }
    consistent(old, &movie).then_some(movie)
}

pub(super) async fn by_id<F>(
    reply: &Value,
    target: Target<'_>,
    known: &Movie,
    fetch_details: impl FnOnce(String) -> F,
) -> Result<Vec<Movie>, SearchError>
where
    F: Future<Output = Result<Value, SearchError>>,
{
    let (requested, imdb) = match target {
        Target::Poiskkino(id) => {
            return Ok(details(reply, known, id).into_iter().collect());
        }
        Target::Imdb(id) => (id, true),
        Target::Tmdb(id) => (id, false),
        _ => return Err(SearchError::Item(invalid_response())),
    };
    let (mut movies, complete) = candidates(reply).map_err(SearchError::Item)?;
    if !complete || movies.len() != 1 {
        if !complete {
            report("identity", "incomplete");
        } else if movies.len() > 1 {
            report("identity", "ambiguous");
        }
        return Ok(Vec::new());
    }
    let seed = movies.swap_remove(0);
    if !consistent(known, &seed) {
        return Ok(Vec::new());
    }
    // /movie?externalId.* can omit externalId even on an exact match.
    // Ask for at most one detail record, then require the exact filter
    // value. A server ignoring the filter must never bind a wrong title.
    let movie = if (imdb && seed.imdb.is_empty()) || (!imdb && seed.tmdb_id.is_empty()) {
        report("identity", "verify_missing_external_id");
        let reply = fetch_details(seed.id.clone()).await?;
        let Some(movie) = details(&reply, known, &seed.id).filter(|m| consistent(&seed, m)) else {
            return Ok(Vec::new());
        };
        movie
    } else {
        seed
    };
    let actual = if imdb { &movie.imdb } else { &movie.tmdb_id };
    if actual != requested {
        report(
            "identity",
            if actual.is_empty() {
                "external_id_missing"
            } else {
                "id_conflict"
            },
        );
        return Ok(Vec::new());
    }
    report("identity", "verified");
    Ok(vec![movie])
}

pub(super) fn by_title(
    reply: &Value,
    query: &str,
    year: Option<i32>,
    titles: &[String],
) -> Result<Vec<Movie>, String> {
    let (mut movies, complete) = candidates(reply)?;
    if movies.is_empty() {
        return Ok(movies);
    }
    let manual;
    let names = if titles.is_empty() {
        manual = [query.to_owned()];
        &manual[..]
    } else {
        titles
    };
    if complete && let Some(index) = confident_titles(&movies, names, year) {
        report("candidates", "unique");
        return Ok(vec![movies.swap_remove(index)]);
    }
    report(
        "candidates",
        if complete { "uncertain" } else { "incomplete" },
    );
    let truncated = movies.len() > DETAIL_LIMIT;
    shortlist(&mut movies, names, year, |m| m);
    if !complete || truncated {
        for movie in &mut movies {
            movie.incomplete_search = true;
        }
    }
    Ok(movies)
}
