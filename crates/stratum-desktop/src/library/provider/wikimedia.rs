//! Public Action APIs only. Wikidata supplies the shared film ID (CC0).
//! Each Wikipedia excerpt retains its own source title for CC BY-SA credit.
mod data;
mod exchange;
mod images;
mod pace;
mod resume;
#[cfg(test)]
mod tests;

use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

use reqwest::{StatusCode, Url, header::ACCEPT};
use serde::Deserialize;
use serde_json::Value;
use tokio::time::{Instant, sleep_until, timeout_at};

use super::{
    Client, JSON_LIMIT, Movie, Provider, SearchError as Error, content_type, invalid_response,
    message, network_failure, read_body, unavailable, valid_title,
};
use crate::monitor::media;
use data::{Candidate, Entity};
use exchange::Attempt;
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
    resume: resume::Cache,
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
        "Слишком много запросов к Викимедиа",
        "Too many requests to Wikimedia",
    )
}

fn wiki_timeout() -> Error {
    Error::Transient(message(
        "Превышено время ожидания ответа Викимедиа",
        "Wikimedia request timed out",
    ))
}

pub(super) async fn paused(client: &Client) -> Option<Error> {
    client.next_wiki.lock().await.pace.paused(Instant::now())
}

pub(super) async fn has_resume(client: &Client, title: &str, year: Option<i32>) -> bool {
    client
        .next_wiki
        .lock()
        .await
        .resume
        .position(title.trim(), year, Instant::now())
        .is_some()
}

// Hold a single permit through the response body. There is no separate
// fast path for posters, labels, language fallbacks or manual requests.
async fn get(client: &Client, url: Url, limit: usize) -> Result<Reply, Error> {
    let (stage, request) = Attempt::classify(&url)?;
    let mut state = client.next_wiki.lock().await;
    let stats = loop {
        let now = Instant::now();
        let due = state.pace.due(now)?;
        if due <= now {
            break state.pace.started(now, request);
        }
        sleep_until(due).await;
    };
    let mut attempt = Attempt::start(stage, stats);
    let response = client
        .http
        .get(url)
        .header(ACCEPT, "application/json")
        .send()
        .await
        .map_err(|e| attempt.failed(network_failure(&e)))?;
    let status = response.status();
    attempt.headers(
        &mut state.pace,
        status,
        response.headers(),
        Instant::now(),
        SystemTime::now(),
    );
    let body = if content_type(&response).eq_ignore_ascii_case("application/json") {
        // Error envelopes are tiny. Do not fetch a large HTML/JSON error
        // page against the more generous wbgetentities payload budget.
        let budget = if status == StatusCode::OK {
            limit
        } else {
            limit.min(64 * 1024)
        };
        read_body(response, attempt.body_budget(budget)).await
    } else {
        Err(Error::Service(invalid_response()))
    };
    attempt.finish(&mut state.pace, body, Instant::now())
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
    batch: &mut Option<resume::Batch>,
    title: &str,
    year: Option<i32>,
    mut fetch: impl FnMut(Url, usize) -> F,
) -> Result<Vec<Candidate>, Error> {
    let (first, extra) = ids.split_at(ids.len().min(data::MAX_ENTITIES));
    let (mut items, remaining) = if let Some(saved) = batch.take() {
        coverage = saved.coverage;
        (saved.candidates, saved.remaining)
    } else {
        let reply = fetch(entity_query(first)?, ENTITIES_LIMIT).await?;
        let remaining = ENTITIES_LIMIT.saturating_sub(reply.bytes_read);
        (
            data::collect_candidates(reply, first, &mut coverage)?,
            remaining,
        )
    };
    // Only spend a second request to VERIFY a unique, exact, dated film
    // already found in the first group. Never approve a partial result.
    if !extra.is_empty() {
        if remaining > 0 && data::confirmed(&items, coverage, title, year).is_some() {
            media::lookup("wikimedia", "wikidata", "checking_contenders", None);
            // Save before awaiting: the outer deadline may cancel this
            // future without giving it a chance to handle the error.
            *batch = Some(resume::Batch {
                candidates: items,
                coverage,
                remaining,
            });
            let checked = fetch(entity_query(extra)?, remaining).await.and_then(|r| {
                data::collect_candidates(r, extra, &mut coverage).map_err(Error::from)
            });
            let checked = match checked {
                Err(err @ (Error::Paused { .. } | Error::Transient(_))) => return Err(err),
                result => result,
            };
            items = batch.take().ok_or_else(invalid_response)?.candidates;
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

async fn find<F: Future<Output = Result<Reply, Error>>>(
    state: &mut resume::Lookup,
    title: &str,
    year: Option<i32>,
    mut fetch: impl FnMut(Url, usize) -> F,
) -> Result<Vec<Candidate>, Error> {
    let english = !title
        .chars()
        .any(|c| ('\u{0400}'..='\u{04ff}').contains(&c));
    for alternate in [false, true] {
        if !alternate && state.alternate {
            continue;
        }
        state.alternate = alternate;
        let (ids, coverage) = match &mut state.selected {
            Some(selected) => selected,
            slot => {
                let search = fetch(search_url(title, english != alternate)?, JSON_LIMIT).await?;
                let (mut ids, coverage) = data::select_ids(&search, title, year)?;
                ids.retain(|id| !state.checked.contains(id));
                slot.insert((ids, coverage))
            }
        };
        if !ids.is_empty() {
            let items =
                check_candidates(ids, *coverage, &mut state.batch, title, year, &mut fetch).await?;
            if !items.is_empty() {
                return Ok(items);
            }
            // The first locale may only have found books or music. Try
            // the other locale without fetching the same entities twice.
            state.checked = ids.iter().take(data::MAX_ENTITIES).cloned().collect();
        }
        state.selected = None;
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
    search_with(client, title, year, |url, limit| get(client, url, limit)).await
}

async fn search_with<F: Future<Output = Result<Reply, Error>>>(
    client: &Client,
    title: &str,
    year: Option<i32>,
    mut fetch: impl FnMut(Url, usize) -> F,
) -> Result<Vec<Movie>, Error> {
    let deadline = Instant::now() + Duration::from_secs(25);
    let mut progress = {
        let mut state = client.next_wiki.lock().await;
        let now = Instant::now();
        if let Some(err) = state.pace.paused(now) {
            return Err(err);
        }
        let saved = state.resume.take(title, year, now);
        if saved.is_some() {
            media::lookup("wikimedia", "continuation", "resumed", None);
        }
        saved.unwrap_or_default()
    };
    let result = async {
        if progress.items.is_empty() {
            let lookup = find(&mut progress.lookup, title, year, &mut fetch);
            progress.items = match timeout_at(deadline, lookup).await {
                Ok(result) => result?,
                Err(_) => {
                    media::lookup("wikimedia", "wikidata", "timeout", None);
                    return Err(paused(client).await.unwrap_or_else(wiki_timeout));
                }
            };
            progress.lookup = resume::Lookup::default();
        }
        if progress.items.is_empty() {
            return Ok(());
        }
        enrich(client, &mut progress, deadline, |url| {
            fetch(url, JSON_LIMIT)
        })
        .await
    }
    .await;
    if progress.unfinished()
        && (matches!(result, Err(Error::Transient(_) | Error::Paused { .. }))
            || result.is_ok() && progress.retry_pending()
            || paused(client).await.is_some())
    {
        // Only verified candidates can reach the UI. Retain the current
        // batch and byte budget across pauses, never approve a subset.
        let movies = result.map(|()| progress.items.iter().map(|c| c.movie.clone()).collect());
        client
            .next_wiki
            .lock()
            .await
            .resume
            .save(title, year, Instant::now(), progress);
        media::lookup("wikimedia", "continuation", "saved", None);
        return movies;
    }
    result?;
    Ok(progress.items.into_iter().map(|c| c.movie).collect())
}

async fn optional<F: Future<Output = Result<Reply, Error>>>(
    deadline: Instant,
    stage: &'static str,
    request: impl FnOnce() -> F,
) -> Result<Reply, Error> {
    if Instant::now() < deadline
        && let Ok(result) = timeout_at(deadline, request()).await
    {
        return result;
    }
    if stage == "commons" {
        media::poster("wikimedia", stage, "timeout", None);
    } else {
        media::lookup("wikimedia", stage, "timeout", None);
    }
    Err(wiki_timeout())
}

async fn enrich<F: Future<Output = Result<Reply, Error>>>(
    client: &Client,
    progress: &mut resume::Progress,
    deadline: Instant,
    mut fetch: impl FnMut(Url) -> F,
) -> Result<(), Error> {
    let items = &mut progress.items;
    let mut failure = None;
    let preferred = crate::i18n::english();
    for english in [preferred, !preferred] {
        let step = &mut progress.articles[usize::from(english)];
        if *step == resume::Step::Done {
            continue;
        }
        if paused(client).await.is_some() {
            break;
        }
        if let Some(url) = article_query(items, english)? {
            let stage = if english { "wiki_en" } else { "wiki_ru" };
            let reply = optional(deadline, stage, || fetch(url)).await;
            step.record(&reply);
            match reply {
                Ok(reply) => data::apply_excerpts(items, &reply.query, english),
                Err(err) => failure = Some(err),
            }
        }
    }
    // During a pause keep verified film IDs, titles and available text.
    // The worker can read the remaining delay after accepting these data.
    let on_hold = paused(client).await.is_some();
    if let Some(err) = failure
        && !on_hold
        && items
            .iter()
            .all(|c| c.movie.overview_ru.is_empty() && c.movie.overview_en.is_empty())
    {
        return Err(err);
    }
    if !on_hold
        && progress.commons != resume::Step::Done
        && let Some(url) = images::query(items)?
    {
        let reply = optional(deadline, "commons", || fetch(url)).await;
        progress.commons.record(&reply);
        if let Ok(reply) = reply {
            images::apply(items, &reply.query);
        }
    }
    // Retain cached labels even when the previous call required a pause.
    let labels = async {
        if Instant::now() >= deadline || paused(client).await.is_some() {
            return;
        }
        let query = client.next_wiki.lock().await.labels.query(items);
        if let Some(url) = query
            && let Ok(reply) = fetch(url).await
        {
            client.next_wiki.lock().await.labels.remember(items, &reply);
        }
    };
    if timeout_at(deadline, labels).await.is_err() {
        media::lookup("wikimedia", "wikidata", "timeout", None);
    }
    if let Ok(state) = client.next_wiki.try_lock() {
        state.labels.apply(items, preferred);
    }
    Ok(())
}
