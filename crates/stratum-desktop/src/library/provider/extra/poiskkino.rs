//! PoiskKino v1.5. Its own movie ID and the Kinopoisk ID are distinct
//! namespaces. In particular, externalId.kpHD is not a Kinopoisk film ID.
use super::{Movie, Provider, Target, Value, invalid_response, number, valid_imdb};
use crate::library::{
    Rating, RatingSource,
    provider::{artwork, confident_titles, matching::any_title},
};
use crate::monitor::media;

pub(super) fn allowed(url: &str) -> bool {
    if let Some(path) = url.strip_prefix("https://image.openmoviedb.com/kinopoisk-images/") {
        // The proxy and its origin use the same validated bucket/id/size.
        return artwork::avatar(&format!(
            "https://avatars.mds.yandex.net/get-kinopoisk-image/{path}"
        ));
    }
    artwork::avatar(url)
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

fn film(row: &Value) -> Option<Movie> {
    if row["isSeries"] == true || !matches!(text(&row["type"]), "movie" | "cartoon" | "anime") {
        return None;
    }
    let id = number(&row["id"])?;
    let title_ru = label(&row["name"]);
    let title_en = label(&row["enName"]);
    let original = label(&row["alternativeName"]);
    if title_ru.is_empty() && title_en.is_empty() && original.is_empty() {
        return None;
    }
    let external = &row["externalId"];
    let imdb = text(&external["imdb"]);
    let overview = text(&row["description"]);
    let short = text(&row["shortDescription"]);
    let poster = ["url", "previewUrl"]
        .into_iter()
        .map(|field| text(&row["poster"][field]))
        .find(|url| allowed(url));
    let ratings = [
        rating(row, "kp", RatingSource::Kinopoisk),
        rating(row, "imdb", RatingSource::Imdb),
        rating(row, "tmdb", RatingSource::Tmdb),
    ]
    .into_iter()
    .flatten()
    .collect();
    let overview_ru = if overview.is_empty() { short } else { overview };
    Some(Movie {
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
        ..Movie::default()
    })
}

fn same_film(known: &Movie, target: Target<'_>, movie: &Movie) -> bool {
    let matches_target = match target {
        Target::Poiskkino(id) => id == movie.id,
        Target::Imdb(id) => id == movie.imdb,
        Target::Tmdb(id) => id == movie.tmdb_id,
        _ => false,
    };
    let conflicts = |a: &str, b: &str| !a.is_empty() && !b.is_empty() && a != b;
    matches_target
        && !conflicts(known.poiskkino_id(), &movie.id)
        && !conflicts(known.kinopoisk_id(), &movie.kp_id)
        && !conflicts(known.tmdb_id(), &movie.tmdb_id)
        && !conflicts(&known.imdb, &movie.imdb)
        && known
            .year
            .zip(movie.year)
            .is_none_or(|(a, b)| a.abs_diff(b) <= 1)
}

pub(super) fn results(
    reply: &Value,
    target: Target<'_>,
    year: Option<i32>,
    titles: &[String],
    known: Option<&Movie>,
) -> Result<Vec<Movie>, String> {
    if let (Target::Poiskkino(_), Some(old)) = (target, known) {
        return Ok(film(reply)
            .filter(|m| same_film(old, target, m))
            .into_iter()
            .collect());
    }
    let rows = reply["docs"]
        .as_array()
        .filter(|rows| rows.len() <= 20)
        .ok_or_else(invalid_response)?;
    let full = reply["pages"] == 1 && reply["total"].as_u64() == Some(rows.len() as u64);
    if let Some(old) = known {
        // An external ID filter that the endpoint silently ignored must
        // never cause an unrelated record to overwrite the known identity.
        if !full || rows.len() != 1 {
            return Ok(Vec::new());
        }
        return Ok(film(&rows[0])
            .filter(|m| same_film(old, target, m))
            .into_iter()
            .collect());
    }
    let Target::Title(query) = target else {
        return Err(invalid_response());
    };
    let mut complete = full;
    let mut movies = Vec::<Movie>::new();
    for row in rows {
        // A series cannot compete with a film. A malformed record of
        // unknown type can, so it blocks unattended title selection.
        if matches!(
            text(&row["type"]),
            "tv-series" | "animated-series" | "tv-show"
        ) || row["isSeries"] == true
        {
            continue;
        }
        if let Some(movie) = film(row)
            && !movies.iter().any(|old| old.id == movie.id)
        {
            movies.push(movie);
        } else {
            complete = false;
        }
    }
    let manual;
    let names = if titles.is_empty() {
        manual = [query.to_owned()];
        &manual[..]
    } else {
        titles
    };
    let report = |event| media::lookup(Provider::Poiskkino.tag(), "candidates", event, None);
    if complete && let Some(index) = confident_titles(&movies, names, year) {
        report("unique");
        return Ok(vec![movies.swap_remove(index)]);
    }
    report(if rows.is_empty() {
        "raw_empty"
    } else if movies.is_empty() {
        "all_filtered"
    } else if !complete {
        "incomplete"
    } else {
        "uncertain"
    });
    movies.sort_by_key(|m| (!any_title(m, names), m.year != year));
    if !complete || movies.len() > 3 {
        movies.truncate(3);
        for movie in &mut movies {
            movie.incomplete_search = true;
        }
    }
    Ok(movies)
}
