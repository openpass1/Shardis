//! Background jobs use exactly the same queue, validators, rate limits and
//! result handlers as a confirmed lookup. Only the admission rules differ.
use std::{
    collections::{HashMap, HashSet},
    time::UNIX_EPOCH,
};

use super::{Event, Job, Poster, Provider, Query, Result, Snapshot, Worker, media, text};
use crate::library::{AttemptReason, Card, provider, scan};

const SOURCES: [Provider; 5] = [
    Provider::Kinopoisk,
    Provider::Tmdb,
    Provider::Poiskkino,
    Provider::Fanart,
    Provider::Wikimedia,
];
const RETRY_SECONDS: i64 = 3600;
const MISS_SECONDS: i64 = 24 * 3600;

pub(super) fn now() -> i64 {
    UNIX_EPOCH.elapsed().unwrap_or_default().as_secs() as i64
}

// Round the absolute deadline up. Rounding just the duration can wake
// the database queue before the provider's sub-second monotonic gate.
pub(super) fn deadline(delay: std::time::Duration) -> i64 {
    let end = UNIX_EPOCH
        .elapsed()
        .unwrap_or_default()
        .saturating_add(delay);
    end.as_secs()
        .saturating_add(u64::from(end.subsec_nanos() != 0))
        .min(i64::MAX as u64) as i64
}

impl Query {
    pub(super) fn catalog(card: &Card, provider: Provider, single: bool) -> Self {
        // Only pass validated names to the client. A broad alias used to
        // discover candidates is never evidence for accepting one of them.
        let by_id = !single
            && card
                .movie
                .as_ref()
                .is_some_and(|m| m.direct_lookup(provider));
        let titles: Vec<String> = if by_id || !provider::valid_title(&card.title) {
            Vec::new()
        } else {
            scan::lookup_titles(&card.title)
                .into_iter()
                .filter(|s| provider::valid_title(s))
                .collect()
        };
        let mut queries = if provider == Provider::Wikimedia || titles.is_empty() {
            titles.clone()
        } else {
            scan::lookup_queries(&card.title, card.year)
        }
        .into_iter()
        .filter(|title| provider::valid_title(title));
        let title = queries.next().unwrap_or_default();
        Self {
            id: card.id,
            revision: card.revision,
            provider,
            title,
            alternatives: queries.collect(),
            titles,
            by_id,
            ratings_only: false,
            uncertain: false,
            year: card.year,
            ticket: None,
            single,
        }
    }
}

impl Card {
    pub(in crate::library) fn can_supplement(&self, source: Provider) -> bool {
        if matches!(source, Provider::Mixed | Provider::Local) {
            return false;
        }
        let direct = self.movie.as_ref().is_some_and(|m| m.direct_lookup(source));
        if source == Provider::Fanart && (!direct || self.custom_poster.is_some()) {
            return false;
        }
        (direct || (self.year.is_some() && provider::valid_title(&self.title)))
            && self.movie.as_ref().is_none_or(|m| {
                (m.provider != source || source == Provider::Wikimedia && !m.has_description())
                    && m.needs_fields(source, self.custom_poster.is_some())
            })
    }
}

impl Snapshot {
    pub(super) fn allow_linked_posters(&self) -> bool {
        self.provider == Provider::Kinopoisk
            || (self.provider == Provider::Wikimedia && self.wiki_posters)
            || (self.provider == Provider::Mixed && (self.kp_key || self.wiki_posters))
    }

    fn connected(&self, source: Provider) -> bool {
        match source {
            Provider::Tmdb => self.tmdb_key,
            Provider::Kinopoisk => self.kp_key,
            Provider::Poiskkino => self.poiskkino_key,
            Provider::Fanart => self.fanart_key,
            Provider::Wikimedia => true,
            Provider::Local | Provider::Mixed => false,
        }
    }

    pub(super) fn includes(&self, source: Provider) -> bool {
        self.provider == source || (self.provider == Provider::Mixed && self.connected(source))
    }
}

#[derive(Default)]
pub(super) struct State {
    pub(super) dirty: bool,
    new_searches: bool,
    pub(super) rescan: bool,
    pub(super) running: bool,
    failed_posters: HashSet<(i64, Provider)>,
    pub(super) stopped: HashSet<i64>,
    attempts: HashMap<(i64, Provider), AttemptReason>,
    blocked: HashSet<Provider>,
    // The title is used only in memory to resume a second-language lookup.
    interrupted: HashMap<(i64, Provider), (u8, String)>,
    pauses: HashMap<Provider, i64>,
    pub(super) reasons: HashMap<Provider, String>,
    transient: HashMap<(i64, Provider), u8>,
    partial: HashSet<(i64, Provider)>,
    failures: HashMap<Provider, u8>,
    retry_at: HashMap<(i64, Provider, bool), i64>,
    pub(super) reviewed: HashSet<i64>,
}

impl State {
    pub(super) fn note(&self, card: &Card, source: Provider) -> &'static str {
        if card.movie.as_ref().is_some_and(|m| m.has_description()) {
            return "";
        }
        if card.private {
            return text(
                "Для приватной раздачи доступен только ручной поиск.",
                "Private torrents require a manual lookup.",
            );
        }
        if card.year.is_none() {
            return text(
                "Не удалось определить год. Уточните фильм вручную.",
                "Year unknown. Identify this movie manually.",
            );
        }
        let reason = if source == Provider::Mixed {
            SOURCES
                .iter()
                .filter_map(|&p| self.attempts.get(&(card.id, p)))
                .max_by_key(|r| match r {
                    AttemptReason::Uncertain => 4,
                    AttemptReason::NoDescription => 3,
                    AttemptReason::ItemError | AttemptReason::Unavailable => 2,
                    AttemptReason::Empty => 1,
                    AttemptReason::Saved => 0,
                })
        } else {
            self.attempts.get(&(card.id, source))
        };
        match reason {
            Some(AttemptReason::Empty) => text(
                "Источник не нашёл фильм. Проверьте название и год.",
                "No results. Check the title and year.",
            ),
            Some(AttemptReason::Uncertain) => text(
                "Нет однозначного совпадения. Выберите фильм вручную.",
                "No unique match. Choose the movie manually.",
            ),
            Some(AttemptReason::NoDescription) => text(
                "У источника нет описания. Попробуйте другой источник.",
                "No description available. Try another provider.",
            ),
            Some(AttemptReason::ItemError | AttemptReason::Unavailable) => text(
                "Поиск не удался. Проверьте подключение и настройки источника.",
                "Lookup failed. Check the connection and provider settings.",
            ),
            _ => "",
        }
    }
}

impl Worker {
    pub(super) fn refresh_attempts(&mut self) -> Result<()> {
        self.refresh_at(now())
    }

    fn refresh_at(&mut self, time: i64) -> Result<()> {
        let pauses = self.store.search_pauses(time)?;
        let mut attempts = HashMap::new();
        let mut failed_posters = HashSet::new();
        let mut blocked = HashSet::new();
        for source in SOURCES {
            for ((id, poster), reason) in self.store.completed_attempts(source, time)? {
                if poster {
                    if reason == AttemptReason::Unavailable {
                        failed_posters.insert((id, source));
                    }
                } else {
                    if reason == AttemptReason::Unavailable {
                        blocked.insert(source);
                    }
                    attempts.insert((id, source), reason);
                }
            }
        }
        self.auto.reasons.retain(|p, _| pauses.contains_key(p));
        self.auto.retry_at.retain(|_, until| *until > time);
        self.auto.pauses = pauses;
        self.auto.blocked = blocked;
        self.auto.attempts = attempts;
        self.auto.failed_posters = failed_posters;
        self.auto.dirty = true;
        self.auto.new_searches = true;
        Ok(())
    }

    pub(super) fn resume_due(&mut self, time: i64) -> Result<()> {
        if self
            .auto
            .pauses
            .values()
            .chain(self.auto.retry_at.values())
            .any(|&until| until <= time)
        {
            self.refresh_at(time)?;
            if self.lookup.is_none() && self.idle() && self.jobs.is_empty() {
                self.status(self.wait_status().unwrap_or_default());
            }
            media::operation(self.data.provider.tag(), "queue", "pause_ended");
        }
        Ok(())
    }

    // Server-requested waits are scoped to a service, independently of
    // individual matches. Expiry wakes the queue without another scan.
    pub(super) fn pause(
        &mut self,
        provider: Provider,
        duration: std::time::Duration,
    ) -> Result<()> {
        let until = deadline(duration);
        self.store.pause_search(provider, until)?;
        let expiry = self.auto.pauses.entry(provider).or_default();
        *expiry = (*expiry).max(until);
        self.replan_blocked(provider);
        Ok(())
    }

    pub(super) fn pause_message(&self, source: Provider) -> Option<String> {
        let until = *self.auto.pauses.get(&source)?;
        let seconds = until.saturating_sub(now()).max(1);
        let reason = self
            .auto
            .reasons
            .get(&source)
            .map(String::as_str)
            .unwrap_or_else(|| text("Источник на паузе", "Provider paused"));
        Some(crate::tr_format!(
            "{}. Повторите через {} с.",
            "{}. Retry in {} s.",
            reason.trim_end_matches('.'),
            seconds
        ))
    }

    pub(super) fn wait_status(&self) -> Option<String> {
        let (&source, &until) = self
            .auto
            .pauses
            .iter()
            .filter(|(source, _)| self.data.includes(**source))
            .min_by_key(|(_, until)| **until)?;
        let label = match source {
            Provider::Wikimedia => text("Викимедиа", "Wikimedia"),
            Provider::Kinopoisk => text("Кинопоиск", "Kinopoisk"),
            Provider::Tmdb => "TMDB",
            Provider::Poiskkino => text("ПоискКино", "PoiskKino"),
            Provider::Fanart => "Fanart.tv",
            Provider::Local | Provider::Mixed => return None,
        };
        let label = self
            .auto
            .reasons
            .get(&source)
            .map(|s| s.trim_end_matches('.'))
            .unwrap_or(label);
        let seconds = until.saturating_sub(now()).max(1);
        Some(if self.data.automatic {
            crate::tr_format!(
                "{} — пауза. Автоповтор через {} с.",
                "{} paused. Auto retry in {} s.",
                label,
                seconds
            )
        } else {
            crate::tr_format!(
                "{} — пауза. Повторите сверку через {} с.",
                "{} paused. Rescan in {} s.",
                label,
                seconds
            )
        })
    }

    // A series of Retry-After responses may interrupt different stages of
    // the same lookup. Bound retries per card so the next open window can
    // also serve other cards. Never shorten the service-wide pause.
    pub(super) fn interrupted_lookup(&mut self, query: &Query) -> Result<()> {
        let key = (query.id, query.provider);
        let (rounds, title) = self.auto.interrupted.entry(key).or_default();
        *rounds += 1;
        title.clone_from(&query.title);
        if *rounds >= 8 {
            self.auto.interrupted.remove(&key);
            let after = self
                .auto
                .pauses
                .get(&query.provider)
                .copied()
                .unwrap_or_default()
                .max(now());
            self.store.remember_attempt(
                query.id,
                query.provider,
                false,
                Some(after.saturating_add(300)),
                AttemptReason::ItemError,
            )?;
            self.auto.attempts.insert(key, AttemptReason::ItemError);
            media::lookup(query.provider.tag(), "resume", "deferred", None);
        }
        Ok(())
    }

    // A timeout belongs to the individual movie. Only repeated transport
    // failures across requests justify briefly yielding a whole service.
    pub(super) fn transient(&mut self, query: &Query) -> Result<()> {
        let key = (query.id, query.provider);
        let count = self.auto.transient.entry(key).or_default();
        *count = count.saturating_add(1);
        let wait = match *count {
            1 => 30,
            2 => 120,
            _ => 900,
        };
        let until = deadline(std::time::Duration::from_secs(wait));
        self.store.remember_attempt(
            query.id,
            query.provider,
            false,
            Some(until),
            AttemptReason::ItemError,
        )?;
        self.auto.attempts.insert(key, AttemptReason::ItemError);
        self.auto
            .retry_at
            .insert((query.id, query.provider, false), until);
        let failures = self.auto.failures.entry(query.provider).or_default();
        *failures += 1;
        if *failures >= 3 {
            *failures = 0;
            self.pause(query.provider, std::time::Duration::from_secs(30))?;
        }
        Ok(())
    }

    // A partial article/image timeout affects just this card. Keep its
    // confirmed fields visible while the client holds the remaining work.
    pub(super) fn defer_partial(&mut self, query: &Query) -> Result<bool> {
        let key = (query.id, query.provider);
        if !self.auto.partial.insert(key) {
            return Ok(false);
        }
        let until = deadline(std::time::Duration::from_secs(30));
        self.store.remember_attempt(
            query.id,
            query.provider,
            false,
            Some(until),
            AttemptReason::ItemError,
        )?;
        self.auto.attempts.insert(key, AttemptReason::ItemError);
        self.auto
            .retry_at
            .insert((query.id, query.provider, false), until);
        media::lookup(query.provider.tag(), "continuation", "deferred", None);
        Ok(true)
    }

    pub(super) fn completed_lookup(&mut self, query: &Query) {
        self.auto.partial.remove(&(query.id, query.provider));
        self.auto.failures.remove(&query.provider);
        self.auto.transient.remove(&(query.id, query.provider));
        self.auto
            .retry_at
            .remove(&(query.id, query.provider, false));
        self.auto.interrupted.remove(&(query.id, query.provider));
    }

    pub(super) fn blocked(&self, provider: Provider) -> bool {
        self.auto.blocked.contains(&provider) || self.auto.pauses.contains_key(&provider)
    }

    // Do not discard other sources when one is unavailable. Replan only
    // jobs previously admitted by automation or a confirmed manual list.
    pub(super) fn replan_blocked(&mut self, provider: Provider) {
        let pending = std::mem::take(&mut self.jobs);
        for job in pending {
            match job {
                Job::Search(q) if q.provider == provider && q.ticket.is_none() => {
                    if self.data.provider == Provider::Mixed && self.current_query(&q) {
                        self.next_source(q.id);
                    }
                }
                other => self.jobs.push_back(other),
            }
        }
    }

    pub(super) fn defer_poster(
        &mut self,
        id: i64,
        source: Provider,
        delay: std::time::Duration,
    ) -> Result<()> {
        let until = deadline(delay.max(std::time::Duration::from_secs(5)));
        self.store
            .remember_attempt(id, source, true, Some(until), AttemptReason::Unavailable)?;
        self.auto.failed_posters.insert((id, source));
        self.auto.retry_at.insert((id, source, true), until);
        Ok(())
    }

    pub(super) fn remember(
        &mut self,
        id: i64,
        source: Provider,
        poster: bool,
        reason: AttemptReason,
    ) -> Result<()> {
        let deadline = match reason {
            AttemptReason::Unavailable | AttemptReason::ItemError => Some(now() + RETRY_SECONDS),
            AttemptReason::Empty | AttemptReason::Uncertain => Some(now() + MISS_SECONDS),
            _ => None,
        };
        self.store
            .remember_attempt(id, source, poster, deadline, reason)?;
        if poster {
            self.auto.retry_at.remove(&(id, source, true));
            if reason == AttemptReason::Unavailable {
                self.auto.failed_posters.insert((id, source));
            } else {
                self.auto.failed_posters.remove(&(id, source));
            }
        } else {
            if reason == AttemptReason::Unavailable {
                self.auto.blocked.insert(source);
            }
            self.auto.attempts.insert((id, source), reason);
        }
        Ok(())
    }

    pub(super) fn new_ids(&mut self, id: i64, old: Option<&super::Movie>, new: &super::Movie) {
        for source in SOURCES {
            if new.direct_lookup(source)
                && !old.is_some_and(|m| m.direct_lookup(source))
                && matches!(
                    self.auto.attempts.get(&(id, source)),
                    Some(AttemptReason::Empty | AttemptReason::Uncertain)
                )
            {
                self.auto.attempts.remove(&(id, source));
            }
        }
    }

    pub(super) fn failed_cover(&self, card: &Card) -> bool {
        card.poster_provider()
            .is_some_and(|p| self.auto.failed_posters.contains(&(card.id, p)))
    }

    pub(super) fn recovery_allowed(&self, card: &Card, source: Provider) -> bool {
        source == Provider::Fanart
            && self.data.provider == Provider::Mixed
            && self.data.automatic
            && self.data.fanart_key
            && !card.manual
            && card.can_download_poster()
            && card
                .poster_provider()
                .is_some_and(|p| p != source && self.auto.failed_posters.contains(&(card.id, p)))
            && card.movie.as_ref().is_some_and(|m| {
                m.provider != Provider::Local
                    && m.direct_lookup(source)
                    && !self.shown.contains(&m.poster_url)
            })
    }

    pub(super) fn recover_missing(&mut self, id: i64) {
        if self.auto.running
            && !self.searching(id)
            && let Some(card) = self.data.cards.iter().find(|c| c.id == id)
            && (self.known_replacement(card).is_some()
                || self.recovery_allowed(card, Provider::Fanart))
        {
            self.next_source(id);
        }
    }

    // A Wikimedia continuation may still have a second article or a
    // Commons query to finish. Do not resume a fully populated card.
    pub(super) fn continuing(&self, card: &Card, source: Provider) -> bool {
        source == Provider::Wikimedia
            && self.auto.interrupted.contains_key(&(card.id, source))
            && !card.private
            && !card.manual
            && card.files.iter().any(|f| f.available)
            && card.movie.as_ref().is_some_and(|m| {
                !m.wiki_id().is_empty()
                    && (m.overview_ru.is_empty()
                        || m.overview_en.is_empty()
                        || (m.poster_url.is_empty() && card.custom_poster.is_none()))
            })
    }

    // One query per card at a time. Always prefer a verified external ID
    // before submitting another title. Skip providers with no useful fields.
    pub(super) fn plan(&self, card: &Card, confirmed: bool) -> Option<Query> {
        let mode = self.data.provider;
        let movie = card.movie.as_ref();
        let needs_lookup = card.needs_lookup(mode);
        let source = SOURCES
            .into_iter()
            .filter(|&source| {
                self.data.includes(source)
                    && (self.data.connected(source) || (confirmed && source == mode))
                    && !self.blocked(source)
                    && (source != Provider::Fanart
                        || (!self.posters_paused(source) && !self.replacing(card.id)))
                    && !self.auto.attempts.contains_key(&(card.id, source))
                    && (self.continuing(card, source)
                        || self.recovery_allowed(card, source)
                        || (needs_lookup
                            && (mode != Provider::Mixed || card.can_supplement(source))))
            })
            .min_by_key(|&source| !movie.is_some_and(|m| m.direct_lookup(source)))?;
        let mut query = Query::catalog(card, source, false);
        if !query.by_id
            && let Some((_, title)) = self.auto.interrupted.get(&(card.id, source))
            && let Some(position) = query.alternatives.iter().position(|name| name == title)
        {
            query.title.clone_from(title);
            query.alternatives.drain(..=position);
        }
        (query.by_id || !query.titles.is_empty()).then_some(query)
    }

    // A completed card never enters a background lookup. An explicit
    // Sync may refresh scores from one connected service by its own ID.
    pub(super) fn rating_source(&self, card: &Card) -> Option<Provider> {
        if self.data.provider != Provider::Mixed
            || !self.data.automatic
            || card.private
            || card.manual
            || !card.files.iter().any(|f| f.available)
        {
            return None;
        }
        let movie = card.movie.as_ref()?;
        if movie.provider == Provider::Local
            || movie.needs_fields(Provider::Mixed, card.custom_poster.is_some())
        {
            return None;
        }
        [Provider::Kinopoisk, Provider::Tmdb, Provider::Poiskkino]
            .into_iter()
            .filter(|&p| self.data.connected(p) && !self.blocked(p) && movie.direct_lookup(p))
            .filter(|&p| {
                !matches!(
                    self.auto.attempts.get(&(card.id, p)),
                    Some(
                        AttemptReason::ItemError
                            | AttemptReason::Unavailable
                            | AttemptReason::Uncertain
                            | AttemptReason::Empty
                    )
                )
            })
            .filter(|&p| match p {
                Provider::Kinopoisk => true,
                Provider::Tmdb => crate::library::valid_number(movie.tmdb_id()),
                Provider::Poiskkino => crate::library::valid_number(movie.poiskkino_id()),
                _ => false,
            })
            .min_by_key(|&p| p != movie.provider)
    }

    fn ratings_query(&self, card: &Card) -> Option<Query> {
        let source = self.rating_source(card)?;
        let mut query = Query::catalog(card, source, false);
        query.ratings_only = true;
        Some(query)
    }

    pub(super) fn next_source(&mut self, id: i64) {
        if self.data.provider == Provider::Mixed
            && !self.searching(id)
            && let Some(card) = self.data.cards.iter().find(|c| c.id == id)
        {
            if !self.replacing(id)
                && let Some(poster) = self.known_replacement(card)
            {
                self.jobs.push_front(Job::Poster(poster));
            }
            if let Some(query) = self.plan(card, false) {
                self.jobs.push_front(Job::Search(query));
            }
        }
    }

    // Called only by the catalog loop after the current command. No network
    // on the scheduler or UI thread and no automatic changes to a review.
    pub(super) fn prepare_auto(&mut self) -> bool {
        // A filesystem notification or expired deadline can introduce
        // new work while a slow CDN is still serving an older image.
        if self.auto.running
            && self.auto.new_searches
            && self.active.is_none()
            && self.picture.is_some()
            && self.lookup.is_none()
            && self.retries.is_none()
            && !self.jobs.iter().any(|job| matches!(job, Job::Search(_)))
        {
            self.auto.new_searches = false;
            let mut added = false;
            for card in &self.data.cards {
                if !self.auto.stopped.contains(&card.id)
                    && let Some(query) = self.plan(card, false)
                {
                    self.jobs.push_back(Job::Search(query));
                    added = true;
                }
            }
            return added;
        }
        if !self.auto.dirty
            || !self.idle()
            || !self.jobs.is_empty()
            || self.lookup.is_some()
            || self.retries.is_some()
        {
            return false;
        }
        self.auto.dirty = false;
        self.auto.new_searches = false;
        let rescan = std::mem::take(&mut self.auto.rescan);
        let source = self.data.provider;
        if source == Provider::Local || !self.data.automatic {
            return false;
        }
        // Known image links cost no title lookups and are independent of
        // the search service. Fetch them first, once per URL.
        let mut queued = HashSet::new();
        for card in &self.data.cards {
            if !self.auto.stopped.contains(&card.id)
                && let Some(poster) = self
                    .next_cover(card, rescan)
                    .or_else(|| self.known_replacement(card))
                && queued.insert(poster.url.clone())
            {
                self.jobs.push_back(Job::Poster(poster));
            }
        }
        for card in &self.data.cards {
            if !self.auto.stopped.contains(&card.id)
                && let Some(query) = self.plan(card, false).or_else(|| {
                    if rescan {
                        self.ratings_query(card)
                    } else {
                        None
                    }
                })
            {
                self.jobs.push_back(Job::Search(query));
            }
        }
        if self.jobs.is_empty() {
            return false;
        }
        if !self.auto.interrupted.is_empty() {
            self.jobs.make_contiguous().sort_by_key(|job| match job {
                Job::Poster(_) => 0,
                Job::Search(q) if self.auto.interrupted.contains_key(&(q.id, q.provider)) => 1,
                _ => 2,
            });
        }
        self.auto.running = true;
        self.auto.reviewed.clear();
        self.reviewed = 0;
        self.skipped = 0;
        self.matched = 0;
        media::operation(source.tag(), "automatic", "started");
        self.report("queued");
        self.send(Event::Busy(true));
        self.send(Event::BatchStarted);
        self.status(text(
            "Ищем описания и постеры…",
            "Looking up descriptions and posters…",
        ));
        true
    }

    pub(super) fn next_cover(&self, card: &Card, rescan: bool) -> Option<Poster> {
        if self.data.provider == Provider::Local || !card.can_download_poster() {
            return None;
        }
        let source = card.poster_provider()?;
        let url = &card.movie.as_ref()?.poster_url;
        if self.posters_paused(source)
            || (self.auto.running && self.downloading(url))
            || (self.shown.contains(url) && !(rescan && self.posters.legacy(url)))
            || (!rescan && self.auto.failed_posters.contains(&(card.id, source)))
        {
            return None;
        }
        Some(Poster {
            provider: source,
            url: url.clone(),
            replacement: None,
            trace: None,
            retry: Some((card.id, card.revision)),
        })
    }

    pub(super) fn finish_auto(&mut self) {
        if self.auto.running && self.idle() && self.jobs.is_empty() {
            self.auto.running = false;
            media::operation(self.data.provider.tag(), "automatic", "finished");
            self.report("automatic");
        }
    }
}
