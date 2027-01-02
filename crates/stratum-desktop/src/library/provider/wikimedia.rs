//! Public Action APIs only. Wikidata supplies the shared film ID (CC0).
//! Each Wikipedia excerpt retains its own source title for CC BY-SA credit.
mod data;
mod images;
mod pace;
#[cfg(test)]
mod tests;

use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

use reqwest::{
    StatusCode, Url,
    header::{ACCEPT, RETRY_AFTER},
};
use serde::Deserialize;
use serde_json::Value;
use tokio::time::{Instant, sleep_until, timeout_at};

use super::{
    Client, JSON_LIMIT, Movie, Provider, SearchError as Error, content_type, invalid_response,
    message, read_body, unavailable, valid_title,
};
use crate::monitor::media;
use data::{Candidate, Entity};
pub(super) use images::allowed_poster;

// wbgetentities returns ALL statements and references, even when only a
// handful are wanted. Deserialize just the useful fields (see data.rs).
const ENTITIES_LIMIT: usize = 12 * 1024 * 1024;
const WIKIDATA: &str = "https://www.wikidata.org";
const COMMONS: &str = "https://commons.wikimedia.org";
const RU: &str = "https://ru.wikipedia.org";
const EN: &str = "https://en.wikipedia.org";

#[derive(Default)]
pub(super) struct State {
    pace: pace::Pace,
    labels: data::Labels,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Reply {
    search: Option<Vec<Value>>,
    #[serde(rename = "search-continue")]
    more: Option<Value>,
    entities: Option<BTreeMap<String, Entity>>,
    query: Value,
    error: Option<Value>,
    warnings: Option<Value>,
    #[serde(skip)]
    bytes_read: usize,
}

fn language(english: bool) -> &'static str {
    if english { "en" } else { "ru" }
}

fn wikipedia(english: bool) -> &'static str {
    if english { EN } else { RU }
}

fn valid_page(title: &str) -> bool {
    (1..=255).contains(&title.len())
        && title.trim() == title
        && !matches!(title, "." | "..")
        && !title.starts_with(':')
        && !title.contains("://")
        && !title.contains(['#', '|', '[', ']', '{', '}', '<', '>', '\\'])
        && !title.chars().any(char::is_control)
}

pub(in crate::library) fn article_url(title: &str, english: bool) -> Option<String> {
    if !valid_page(title) {
        return None;
    }
    let mut url = Url::parse(wikipedia(english)).ok()?;
    url.path_segments_mut()
        .ok()?
        .push("wiki")
        .push(&title.replace(' ', "_"));
    Some(url.into())
}

fn api(site: &str, action: &str) -> Result<Url, String> {
    if !matches!(site, WIKIDATA | COMMONS | RU | EN) {
        return Err(invalid_response());
    }
    let mut url = Url::parse(site).map_err(|_| unavailable())?;
    url.set_path("/w/api.php");
    url.query_pairs_mut().extend_pairs([
        ("action", action),
        ("format", "json"),
        ("formatversion", "2"),
        ("maxlag", "5"),
    ]);
    Ok(url)
}

fn search_url(title: &str, english: bool) -> Result<Url, String> {
    let mut url = api(WIKIDATA, "wbsearchentities")?;
    url.query_pairs_mut().extend_pairs([
        ("type", "item"),
        ("language", language(english)),
        ("uselang", "en"),
        ("search", title),
        ("limit", "20"),
    ]);
    Ok(url)
}

fn limited() -> String {
    message(
        "Слишком много запросов. Повторите позже",
        "Too many requests. Try again later",
    )
}

// Serialize requests across all lookups, including both language editions.
// Never expose the response's diagnostic text (it may contain the query).
async fn get(client: &Client, url: Url, limit: usize) -> Result<Reply, Error> {
    let stage = match url.host_str() {
        Some("www.wikidata.org") => "wikidata",
        Some("ru.wikipedia.org") => "wiki_ru",
        Some("en.wikipedia.org") => "wiki_en",
        Some("commons.wikimedia.org") => "commons",
        _ => return Err(invalid_response().into()),
    };
    let search = stage == "wikidata"
        && url
            .query_pairs()
            .any(|(key, value)| key == "action" && value == "wbsearchentities");
    let report = |code: &'static str, http| {
        if stage == "commons" {
            media::poster("wikimedia", stage, code, http);
        } else {
            media::lookup("wikimedia", stage, code, http);
        }
    };
    let mut state = client.next_wiki.lock().await;
    let Some(next) = state.pace.due(stage, Instant::now()) else {
        report("rate_limited", None);
        return Err(limited().into());
    };
    sleep_until(next).await;
    state.pace.started(stage, Instant::now());
    let response = client
        .http
        .get(url)
        .header(ACCEPT, "application/json")
        .send()
        .await
        .map_err(|e| {
            report(
                if e.is_timeout() {
                    "timeout"
                } else {
                    "request_failed"
                },
                None,
            );
            unavailable()
        })?;
    let http = Some(response.status().as_u16());
    if response.status() == StatusCode::TOO_MANY_REQUESTS
        || response.headers().contains_key(RETRY_AFTER)
    {
        let retry = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|h| h.to_str().ok());
        state
            .pace
            .back_off(Instant::now(), SystemTime::now(), retry);
        report("rate_limited", http);
        return Err(limited().into());
    }
    if response.status() != StatusCode::OK {
        report("http_error", http);
        return Err(unavailable().into());
    }
    if !content_type(&response).eq_ignore_ascii_case("application/json") {
        report("invalid_response", http);
        return Err(invalid_response().into());
    }
    let mut remaining = limit;
    let body = read_body(response, &mut remaining)
        .await
        .inspect_err(|_| report("invalid_response", http))?;
    let mut reply: Reply = serde_json::from_slice(&body).map_err(|_| {
        report("invalid_response", http);
        invalid_response()
    })?;
    if let Some(error) = &reply.error {
        let (code, reason) = state.pace.api_failure(search, error, Instant::now());
        report(code, http);
        return Err(reason);
    }
    if search && reply.search.is_some() {
        state.pace.search_succeeded();
    }
    reply.bytes_read = body.len();
    Ok(reply)
}

fn entity_query(ids: &[String]) -> Result<Url, String> {
    let mut url = api(WIKIDATA, "wbgetentities")?;
    url.query_pairs_mut().extend_pairs([
        ("ids", ids.join("|").as_str()),
        ("props", "labels|sitelinks|claims"),
        ("languages", "ru|en"),
        ("sitefilter", "ruwiki|enwiki"),
        ("redirects", "no"),
    ]);
    Ok(url)
}

async fn check_candidates<F: Future<Output = Result<Reply, Error>>>(
    ids: &[String],
    mut coverage: data::Coverage,
    title: &str,
    year: Option<i32>,
    mut fetch: impl FnMut(Url, usize) -> F,
) -> Result<Vec<Candidate>, Error> {
    let (first, extra) = ids.split_at(ids.len().min(data::MAX_ENTITIES));
    let reply = fetch(entity_query(first)?, ENTITIES_LIMIT).await?;
    let remaining = ENTITIES_LIMIT.saturating_sub(reply.bytes_read);
    let mut items = data::collect_candidates(reply, first, &mut coverage)?;
    // Only spend a second request to VERIFY a unique, exact, dated film
    // already found in the first group. Never approve a partial result.
    if !extra.is_empty() {
        if remaining > 0 && data::confirmed(&items, coverage, title, year).is_some() {
            media::lookup("wikimedia", "wikidata", "checking_contenders", None);
            let checked = fetch(entity_query(extra)?, remaining).await.and_then(|r| {
                data::collect_candidates(r, extra, &mut coverage).map_err(Error::from)
            });
            match checked {
                Ok(others) => items.extend(others),
                Err(_) => coverage = data::Coverage::Partial,
            }
            if coverage == data::Coverage::Partial {
                media::lookup("wikimedia", "wikidata", "contenders_unverified", None);
            }
        } else {
            coverage = data::Coverage::Partial;
        }
    }
    Ok(data::finish(items, coverage, title, year))
}

async fn find(client: &Client, title: &str, year: Option<i32>) -> Result<Vec<Candidate>, Error> {
    let english = !title
        .chars()
        .any(|c| ('\u{0400}'..='\u{04ff}').contains(&c));
    let mut checked = Vec::new();
    for locale in [english, !english] {
        let search = get(client, search_url(title, locale)?, JSON_LIMIT).await?;
        let (mut ids, coverage) = data::select_ids(&search, title, year)?;
        ids.retain(|id| !checked.contains(id));
        if ids.is_empty() {
            continue;
        }
        let items = check_candidates(&ids, coverage, title, year, |url, limit| {
            get(client, url, limit)
        })
        .await?;
        if !items.is_empty() {
            return Ok(items);
        }
        // The first locale may only have found books or music. Try the
        // other locale without fetching the same entities twice.
        ids.truncate(data::MAX_ENTITIES);
        checked = ids;
    }
    Ok(Vec::new())
}

fn article_query(items: &[Candidate], english: bool) -> Result<Option<Url>, String> {
    let titles = items
        .iter()
        .map(|c| c.article(english))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();
    if titles.is_empty() {
        return Ok(None);
    }
    let mut url = api(wikipedia(english), "query")?;
    url.query_pairs_mut().extend_pairs([
        ("prop", "info|extracts|pageprops|pageimages"),
        ("ppprop", "wikibase_item|disambiguation"),
        // Only ask for a candidate name. The per-wiki thumbnail URL is
        // never used. Commons must confirm both the file and its licence.
        ("piprop", "name"),
        ("pilicense", "free"),
        ("pilimit", "3"),
        ("exintro", "1"),
        ("explaintext", "1"),
        ("exlimit", "3"),
        ("titles", titles.join("|").as_str()),
    ]);
    Ok(Some(url))
}

pub(super) async fn search(
    client: &Client,
    title: &str,
    year: Option<i32>,
) -> Result<Vec<Movie>, Error> {
    let title = title.trim();
    if !valid_title(title) || year.is_some_and(|y| !(1800..=2200).contains(&y)) {
        return Err(Error::Item(message(
            "Проверьте название фильма и год",
            "Check the film title and year",
        )));
    }
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut items = timeout_at(deadline, find(client, title, year))
        .await
        .map_err(|_| {
            media::lookup("wikimedia", "wikidata", "timeout", None);
            unavailable()
        })??;
    let mut failure = None;
    let preferred = crate::i18n::english();
    for english in [preferred, !preferred] {
        if let Some(url) = article_query(&items, english)? {
            let stage = if english { "wiki_en" } else { "wiki_ru" };
            match timeout_at(deadline, get(client, url, JSON_LIMIT)).await {
                Ok(Ok(reply)) if reply.query["pages"].is_array() => {
                    data::apply_excerpts(&mut items, &reply.query, english)
                }
                Ok(Ok(_)) => {
                    media::lookup("wikimedia", stage, "invalid_response", Some(200));
                    failure = Some(Error::Service(invalid_response()));
                }
                Ok(Err(err)) => failure = Some(err),
                Err(_) => {
                    media::lookup("wikimedia", stage, "timeout", None);
                    failure = Some(Error::Service(unavailable()));
                }
            }
        }
    }
    // Keep an available language when its counterpart or optional artwork
    // fails. A failed text request must not masquerade as an empty translation.
    if let Some(err) = failure
        && items
            .iter()
            .all(|c| c.movie.overview_ru.is_empty() && c.movie.overview_en.is_empty())
    {
        return Err(err);
    }
    if let Some(url) = images::query(&items)? {
        match timeout_at(deadline, get(client, url, JSON_LIMIT)).await {
            Ok(Ok(reply)) => images::apply(&mut items, &reply.query),
            Ok(Err(_)) => (), // get already recorded the failure.
            Err(_) => media::poster("wikimedia", "commons", "timeout", None),
        }
    }
    // Commons can run between two Wikidata requests. Only fetch label IDs
    // not yet verified in this client and retain the cached part on failure.
    let labels = async {
        let query = client.next_wiki.lock().await.labels.query(&items);
        if let Some(url) = query
            && let Ok(reply) = get(client, url, JSON_LIMIT).await
        {
            client
                .next_wiki
                .lock()
                .await
                .labels
                .remember(&items, &reply);
        }
    };
    if timeout_at(deadline, labels).await.is_err() {
        media::lookup("wikimedia", "wikidata", "timeout", None);
    }
    if let Ok(state) = client.next_wiki.try_lock() {
        state.labels.apply(&mut items, preferred);
    }
    Ok(items.into_iter().map(|c| c.movie).collect())
}
