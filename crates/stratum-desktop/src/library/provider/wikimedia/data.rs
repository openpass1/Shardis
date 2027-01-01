use std::collections::BTreeSet;

use super::super::{confident, scan, title_matches};
use super::{
    Deserialize, Movie, Provider, Reply, Url, Value, WIKIDATA, api, invalid_response, language,
    valid_page,
};

const MAX_ENTITIES: usize = 6;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Coverage {
    Full,
    // The result page was long, but every potential competitor on it was checked.
    Relevant,
    Partial,
}

pub(super) struct Candidate {
    pub movie: Movie,
    /// Ordered by specificity. A Commons image (P18) is not always a poster.
    pub images: Vec<String>,
    genres: Vec<String>,
    countries: Vec<String>,
}

impl Candidate {
    pub fn article(&self, english: bool) -> &str {
        if english {
            &self.movie.wiki_en
        } else {
            &self.movie.wiki_ru
        }
    }
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default().trim()
}

fn number(s: &str) -> bool {
    (1..=12).contains(&s.len()) && !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit())
}

// Wikidata searches include books, people and disambiguation pages. The
// search hint helps pick the batch only. Never trust it for the actual match.
pub(super) fn select_ids(
    reply: &Reply,
    title: &str,
    year: Option<i32>,
) -> Result<(Vec<String>, Coverage), String> {
    let rows = reply
        .search
        .as_ref()
        .filter(|a| a.len() <= 20)
        .ok_or_else(invalid_response)?;
    let year = year.map(|y| y.to_string());
    let mut ranked = Vec::new();
    for row in rows {
        let id = text(&row["id"]);
        if !id.strip_prefix('Q').is_some_and(number) {
            return Err(invalid_response());
        }
        let hint = text(&row["description"]).to_lowercase();
        let film = hint.contains("film") || hint.contains("фильм") || hint.contains("movie");
        let date = year.as_ref().is_some_and(|y| hint.contains(y));
        let exact = scan::same_title(title, text(&row["label"]))
            || scan::same_title(title, text(&row["match"]["text"]));
        let unrelated = !film
            && hint.split(|c: char| !c.is_alphabetic()).any(|word| {
                matches!(
                    word,
                    "song"
                        | "album"
                        | "band"
                        | "novel"
                        | "book"
                        | "city"
                        | "town"
                        | "village"
                        | "disambiguation"
                        | "песня"
                        | "альбом"
                        | "город"
                        | "роман"
                )
            });
        let contender = !unrelated && (exact || (film && date));
        ranked.push(((!contender, !film, !exact, !date), id, contender));
    }
    ranked.sort_by_key(|r| r.0);
    let mut ids = Vec::new();
    let mut coverage = if reply.warnings.is_some() {
        Coverage::Partial
    } else if rows.len() > MAX_ENTITIES || reply.more.is_some() {
        Coverage::Relevant
    } else {
        Coverage::Full
    };
    for (_, id, contender) in ranked {
        if ids.iter().any(|other| other == id) {
            continue;
        }
        if ids.len() < MAX_ENTITIES {
            ids.push(id.to_owned());
        } else if contender {
            coverage = Coverage::Partial;
        }
    }
    Ok((ids, coverage))
}

// Ignore potentially very large reference lists, qualifiers and unrelated
// properties while decoding. Missing or deprecated statements are not facts.
#[derive(Deserialize)]
struct Statement {
    rank: String,
    mainsnak: Value,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Claims {
    #[serde(rename = "P31")]
    kind: Vec<Statement>,
    #[serde(rename = "P577")]
    release: Vec<Statement>,
    #[serde(rename = "P1476")]
    title: Vec<Statement>,
    #[serde(rename = "P345")]
    imdb: Vec<Statement>,
    #[serde(rename = "P2603")]
    kinopoisk: Vec<Statement>,
    #[serde(rename = "P2047")]
    duration: Vec<Statement>,
    #[serde(rename = "P136")]
    genres: Vec<Statement>,
    #[serde(rename = "P495")]
    countries: Vec<Statement>,
    #[serde(rename = "P3383")]
    poster: Vec<Statement>,
    #[serde(rename = "P18")]
    image: Vec<Statement>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct Entity {
    id: String,
    labels: Value,
    sitelinks: Value,
    claims: Claims,
}

fn values(rows: &[Statement]) -> impl Iterator<Item = &Value> {
    rows.iter()
        .filter(|s| {
            matches!(s.rank.as_str(), "preferred" | "normal") && s.mainsnak["snaktype"] == "value"
        })
        .filter_map(|s| s.mainsnak["datavalue"].get("value"))
}

// Up to three candidates, two properties and eight values per property fit
// in one anonymous wbgetentities call (50 IDs). Keep the original order.
fn refs(rows: &[Statement]) -> Vec<String> {
    let mut ids = Vec::new();
    for value in values(rows) {
        let id = text(&value["id"]);
        if id.strip_prefix('Q').is_some_and(number) && !ids.iter().any(|other| other == id) {
            ids.push(id.to_owned());
            if ids.len() == 8 {
                break;
            }
        }
    }
    ids
}

pub(super) fn label_query(items: &[Candidate]) -> Option<Url> {
    let ids = items
        .iter()
        .flat_map(|item| item.genres.iter().chain(&item.countries))
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if ids.is_empty() {
        return None;
    }
    let mut url = api(WIKIDATA, "wbgetentities").ok()?;
    let ids = ids.into_iter().collect::<Vec<_>>().join("|");
    url.query_pairs_mut().extend_pairs([
        ("ids", ids.as_str()),
        ("props", "labels"),
        ("languages", "ru|en"),
        ("redirects", "no"),
    ]);
    Some(url)
}

pub(super) fn apply_labels(items: &mut [Candidate], reply: &Reply, english: bool) {
    let Some(entities) = &reply.entities else {
        return;
    };
    for item in items {
        for (ids, names) in [
            (&item.genres, &mut item.movie.genres),
            (&item.countries, &mut item.movie.countries),
        ] {
            for id in ids {
                let Some(entity) = entities.get(id).filter(|e| &e.id == id) else {
                    continue;
                };
                for lang in [language(english), language(!english)] {
                    let label = &entity.labels[lang];
                    let name = text(&label["value"]);
                    if label["language"] == lang
                        && !name.is_empty()
                        && name.chars().count() <= 128
                        && !name.chars().any(char::is_control)
                    {
                        if !names.iter().any(|s| s == name) {
                            names.push(name.to_owned());
                        }
                        break;
                    }
                }
            }
        }
    }
}

// For foreign identifiers, a conflict means neither one can be trusted
// to associate artwork or metadata from another provider.
fn unique(rows: &[Statement], valid: impl Fn(&str) -> bool) -> String {
    let mut ids = values(rows).map(text).filter(|s| valid(s));
    let Some(id) = ids.next() else {
        return String::new();
    };
    if ids.all(|other| other == id) {
        id.to_owned()
    } else {
        String::new()
    }
}

fn release_year(value: &Value) -> Option<i32> {
    if value["precision"].as_u64()? < 9 {
        return None;
    }
    let (year, _) = value["time"].as_str()?.strip_prefix('+')?.split_once('-')?;
    year.parse().ok().filter(|y| (1888..=2200).contains(y))
}

fn minutes(value: &Value) -> Option<i32> {
    let amount = value["amount"].as_str()?.parse::<f64>().ok()?;
    let unit = value["unit"].as_str()?;
    let unit = unit
        .strip_prefix("http://www.wikidata.org/entity/")
        .or_else(|| unit.strip_prefix("https://www.wikidata.org/entity/"))?;
    let minutes = match unit {
        "Q7727" => amount,
        "Q11574" => amount / 60.0,
        "Q25235" => amount * 60.0,
        _ => return None,
    }
    .round();
    (1.0..=9999.0).contains(&minutes).then_some(minutes as i32)
}

fn film(entity: &Entity) -> Option<Candidate> {
    let claims = &entity.claims;
    // Film, feature, documentary, animation, TV movie, short. Never admit a
    // TV series, episode, film series or disambiguation entry as a film.
    let kinds = values(&claims.kind)
        .map(|v| text(&v["id"]))
        .collect::<Vec<_>>();
    if !kinds.iter().any(|q| {
        matches!(
            *q,
            "Q11424" | "Q24869" | "Q93204" | "Q202866" | "Q506240" | "Q24862"
        )
    }) || kinds
        .iter()
        .any(|q| matches!(*q, "Q5398426" | "Q21191270" | "Q209163" | "Q4167410"))
    {
        return None;
    }
    let mut movie = Movie {
        provider: Provider::Wikimedia,
        id: entity.id.clone(),
        year: values(&claims.release).filter_map(release_year).min(),
        runtime: values(&claims.duration).find_map(minutes),
        imdb: unique(&claims.imdb, |s| {
            s.strip_prefix("tt").is_some_and(|n| {
                (7..=12).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_digit())
            })
        }),
        kp_id: unique(&claims.kinopoisk, number),
        original: values(&claims.title)
            .map(|v| text(&v["text"]))
            .find(|s| !s.is_empty())
            .unwrap_or_default()
            .chars()
            .take(512)
            .collect(),
        ..Movie::default()
    };
    for (lang, site, title, source) in [
        ("ru", "ruwiki", &mut movie.title_ru, &mut movie.wiki_ru),
        ("en", "enwiki", &mut movie.title_en, &mut movie.wiki_en),
    ] {
        let label = &entity.labels[lang];
        if label["language"] == lang {
            *title = text(&label["value"]).chars().take(512).collect();
        }
        let link = text(&entity.sitelinks[site]["title"]);
        if valid_page(link) {
            *source = link.to_owned();
        }
    }
    if movie.title_ru.is_empty() && movie.title_en.is_empty() && movie.original.is_empty() {
        return None;
    }
    let images = [&claims.poster, &claims.image]
        .into_iter()
        .filter_map(|rows| values(rows).map(text).find(|s| super::images::file_name(s)))
        .map(str::to_owned)
        .collect();
    Some(Candidate {
        movie,
        images,
        genres: refs(&claims.genres),
        countries: refs(&claims.countries),
    })
}

pub(super) fn candidates(
    reply: Reply,
    ids: &[String],
    mut coverage: Coverage,
    title: &str,
    year: Option<i32>,
) -> Result<Vec<Candidate>, String> {
    let entities = reply.entities.ok_or_else(invalid_response)?;
    if reply.warnings.is_some() {
        coverage = Coverage::Partial;
    }
    let mut items = Vec::new();
    for id in ids {
        let Some(entity) = entities.get(id).filter(|e| &e.id == id) else {
            coverage = Coverage::Partial;
            continue;
        };
        if values(&entity.claims.kind).next().is_none() {
            coverage = Coverage::Partial;
        }
        if let Some(item) = film(entity) {
            items.push(item);
        }
    }
    // Evaluate uniqueness across the whole batch before narrowing the UI.
    if coverage != Coverage::Partial {
        let movies = items.iter().map(|c| c.movie.clone()).collect::<Vec<_>>();
        if let Some(index) = confident(&movies, title, year) {
            let m = &movies[index];
            // On a noisy page require a literal title (not a transliteration)
            // plus a verified external film identifier, as well as the year.
            let exact = [&m.original, &m.title_ru, &m.title_en]
                .into_iter()
                .any(|s| s.to_lowercase() == title.to_lowercase());
            if coverage == Coverage::Full || (exact && (!m.imdb.is_empty() || !m.kp_id.is_empty()))
            {
                return Ok(vec![items.swap_remove(index)]);
            }
        }
    }
    items.sort_by_key(|c| (!title_matches(&c.movie, title), c.movie.year != year));
    items.truncate(3);
    for item in &mut items {
        item.movie.incomplete_search = true;
    }
    Ok(items)
}

pub(super) fn apply_excerpts(items: &mut [Candidate], query: &Value, english: bool) {
    let Some(pages) = query["pages"].as_array() else {
        return;
    };
    for page in pages {
        if page["ns"] != 0
            || page["pageprops"].get("disambiguation").is_some()
            || page["pagelanguage"] != language(english)
        {
            continue;
        }
        let Some(item) = items.iter_mut().find(|c| {
            !c.article(english).is_empty()
                && c.article(english) == text(&page["title"])
                && c.movie.id == text(&page["pageprops"]["wikibase_item"])
        }) else {
            continue;
        };
        let overview = if english {
            &mut item.movie.overview_en
        } else {
            &mut item.movie.overview_ru
        };
        *overview = page["extract"].as_str().unwrap_or_default().to_owned();
    }
}
