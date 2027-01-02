use std::collections::{BTreeMap, BTreeSet};

use super::super::{confident, matching::shortlist, scan};
use super::{
    Deserialize, Movie, Provider, Reply, Url, Value, WIKIDATA, api, invalid_response, language,
    valid_page,
};

pub(super) const MAX_ENTITIES: usize = 6;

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
    pub unsupported_file: bool,
    pub unverified_page_image: bool,
    posters: usize,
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
            // Only keep a second group if one extra query can settle the
            // entire page. A partial set can never establish uniqueness.
            if ids.len() == 2 * MAX_ENTITIES || year.is_none() || coverage == Coverage::Partial {
                if ids.len() == 2 * MAX_ENTITIES {
                    super::media::lookup("wikimedia", "wikidata", "too_many_contenders", None);
                }
                ids.truncate(MAX_ENTITIES);
                coverage = Coverage::Partial;
                break;
            }
            ids.push(id.to_owned());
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
    // TMDB movie ID. P4983 is for TV series and cannot be substituted.
    #[serde(rename = "P4947")]
    tmdb: Vec<Statement>,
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

// Only small, public genre and country labels are retained. The client
// never caches a search term, film ID, article or URL here.
#[derive(Default)]
pub(super) struct Labels(BTreeMap<String, [String; 2]>);

fn label_ids(items: &[Candidate]) -> BTreeSet<&str> {
    items
        .iter()
        .flat_map(|item| item.genres.iter().chain(&item.countries))
        .map(String::as_str)
        .collect()
}

impl Labels {
    pub fn query(&self, items: &[Candidate]) -> Option<Url> {
        let ids = label_ids(items)
            .into_iter()
            .filter(|id| !self.0.contains_key(*id))
            .collect::<Vec<_>>()
            .join("|");
        if ids.is_empty() {
            return None;
        }
        let mut url = api(WIKIDATA, "wbgetentities").ok()?;
        url.query_pairs_mut().extend_pairs([
            ("ids", ids.as_str()),
            ("props", "labels"),
            ("languages", "ru|en"),
            ("redirects", "no"),
        ]);
        Some(url)
    }

    pub fn remember(&mut self, items: &[Candidate], reply: &Reply) {
        let Some(entities) = &reply.entities else {
            return;
        };
        let wanted = label_ids(items);
        // At most 48 requested IDs. Evict old entries without losing the
        // current films' cached labels when the bounded dictionary is full.
        if self.0.len() + wanted.len() > 512 {
            self.0.retain(|id, _| wanted.contains(id.as_str()));
        }
        for id in wanted {
            if self.0.contains_key(id) {
                continue;
            }
            let Some(entity) = entities.get(id).filter(|e| e.id == id) else {
                continue;
            };
            let names = ["ru", "en"].map(|lang| {
                let label = &entity.labels[lang];
                let name = text(&label["value"]);
                if label["language"] == lang
                    && name.chars().count() <= 128
                    && !name.chars().any(char::is_control)
                {
                    name.to_owned()
                } else {
                    String::new()
                }
            });
            if names.iter().any(|name| !name.is_empty()) {
                self.0.insert(id.to_owned(), names);
            }
        }
    }

    pub fn apply(&self, items: &mut [Candidate], english: bool) {
        for item in items {
            for (ids, names) in [
                (&item.genres, &mut item.movie.genres),
                (&item.countries, &mut item.movie.countries),
            ] {
                for id in ids {
                    let Some(pair) = self.0.get(id) else {
                        continue;
                    };
                    let preferred = &pair[english as usize];
                    let name = if preferred.is_empty() {
                        &pair[(!english) as usize]
                    } else {
                        preferred
                    };
                    if !names.contains(name) {
                        names.push(name.clone());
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

// Keep an alternate when the first Commons file is unavailable or
// requires attribution. Skip duplicate and deprecated statements.
fn add_files(images: &mut Vec<String>, rows: &[Statement]) {
    let start = images.len();
    for name in values(rows)
        .map(text)
        .filter(|s| super::images::file_name(s))
    {
        let name = name.replace(' ', "_");
        if !images.contains(&name) {
            images.push(name);
            if images.len() == start + 2 {
                break;
            }
        }
    }
}

fn film(entity: &Entity, coverage: &mut Coverage) -> Option<Candidate> {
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
        tmdb_id: unique(&claims.tmdb, number),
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
            // Some films have an article in this language but no label.
            // Only strip a film-specific suffix with the independently
            // verified release year. Never infer the year from a title.
            if entity.labels.get(lang).is_none()
                && let Some(year) = movie.year
            {
                let suffix = if lang == "en" {
                    format!(" ({year} film)")
                } else {
                    format!(" (фильм, {year})")
                };
                if let Some(name) = link.strip_suffix(&suffix).filter(|name| valid_page(name)) {
                    *title = name.to_owned();
                }
            }
        }
    }
    if movie.title_ru.is_empty() && movie.title_en.is_empty() && movie.original.is_empty() {
        // A retrieved film without any comparable title cannot be ruled
        // out as an alternative, even if another result is an exact match.
        *coverage = Coverage::Partial;
        return None;
    }
    let mut images = Vec::new();
    add_files(&mut images, &claims.poster);
    let posters = images.len();
    add_files(&mut images, &claims.image);
    let unsupported_file = images.is_empty()
        && values(&claims.poster)
            .chain(values(&claims.image))
            .any(|v| !text(v).is_empty());
    Some(Candidate {
        movie,
        images,
        unsupported_file,
        unverified_page_image: false,
        posters,
        genres: refs(&claims.genres),
        countries: refs(&claims.countries),
    })
}

pub(super) fn collect_candidates(
    reply: Reply,
    ids: &[String],
    coverage: &mut Coverage,
) -> Result<Vec<Candidate>, String> {
    let entities = reply.entities.ok_or_else(invalid_response)?;
    if reply.warnings.is_some() {
        *coverage = Coverage::Partial;
    }
    let mut items = Vec::new();
    for id in ids {
        let Some(entity) = entities.get(id).filter(|e| &e.id == id) else {
            *coverage = Coverage::Partial;
            continue;
        };
        if values(&entity.claims.kind).next().is_none() {
            *coverage = Coverage::Partial;
        }
        if let Some(item) = film(entity, coverage) {
            items.push(item);
        }
    }
    Ok(items)
}

pub(super) fn confirmed(
    items: &[Candidate],
    coverage: Coverage,
    title: &str,
    year: Option<i32>,
) -> Option<usize> {
    if coverage == Coverage::Partial {
        return None;
    }
    let movies = items.iter().map(|c| c.movie.clone()).collect::<Vec<_>>();
    let index = confident(&movies, title, year)?;
    let m = &movies[index];
    // On a noisy page require the full title in its original alphabet,
    // plus one unambiguous external film identifier and the release year.
    if coverage == Coverage::Relevant {
        if m.imdb.is_empty() && m.kp_id.is_empty() && m.tmdb_id.is_empty() {
            super::media::lookup("wikimedia", "wikidata", "missing_external_id", None);
            return None;
        }
        let normalized = scan::normalize(title);
        if normalized.is_empty()
            || ![&m.original, &m.title_ru, &m.title_en]
                .into_iter()
                .any(|s| scan::normalize(s) == normalized)
        {
            super::media::lookup("wikimedia", "wikidata", "literal_title_required", None);
            return None;
        }
    }
    Some(index)
}

pub(super) fn finish(
    mut items: Vec<Candidate>,
    coverage: Coverage,
    title: &str,
    year: Option<i32>,
) -> Vec<Candidate> {
    if let Some(index) = confirmed(&items, coverage, title, year) {
        return vec![items.swap_remove(index)];
    }
    let names = [title.to_owned()];
    shortlist(&mut items, &names, year, |c| &c.movie);
    for item in &mut items {
        item.movie.incomplete_search = true;
    }
    items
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
        // A lead image can be a person, a location or an unrelated logo.
        // Only promote a named poster for this exact film and article.
        if let Some(file) = page["pageimage"].as_str().filter(|s| !s.is_empty()) {
            if !super::images::file_name(file) {
                item.unsupported_file = true;
            } else if !super::images::article_poster(&item.movie, file) {
                item.unverified_page_image = true;
            } else if item.images.len() < super::images::MAX_FILES_PER_FILM {
                let file = file.replace(' ', "_");
                match item.images.iter().position(|name| name == &file) {
                    Some(i) if i < item.posters => (),
                    previous => {
                        if let Some(i) = previous {
                            item.images.remove(i);
                        }
                        item.images.insert(item.posters, file);
                        item.posters += 1;
                    }
                }
            }
        }
        let overview = if english {
            &mut item.movie.overview_en
        } else {
            &mut item.movie.overview_ru
        };
        *overview = page["extract"].as_str().unwrap_or_default().to_owned();
    }
}
