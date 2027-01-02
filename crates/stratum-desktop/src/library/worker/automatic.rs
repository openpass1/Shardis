//! Background jobs use exactly the same queue, validators, rate limits and
//! result handlers as a confirmed lookup. Only the admission rules differ.
use std::{
    collections::{HashMap, HashSet},
    time::UNIX_EPOCH,
};

use super::{Event, Job, Poster, Provider, Query, Result, Snapshot, Worker, media, text};
use crate::library::{AttemptReason, Card, provider, scan};

impl Query {
    pub(super) fn catalog(card: &Card, provider: Provider, single: bool) -> Self {
        // Never sanitize a path or a magnet into a query. An invalid original
        // is rejected by the same checks as a manually entered search.
        let mut titles = if provider::valid_title(&card.title) {
            scan::lookup_titles(&card.title)
        } else {
            Vec::new()
        }
        .into_iter()
        .filter(|title| provider::valid_title(title));
        Self {
            id: card.id,
            revision: card.revision,
            provider,
            title: titles.next().unwrap_or_else(|| card.title.clone()),
            alternative: titles.next(),
            year: card.year,
            ticket: None,
            single,
        }
    }
}

impl Snapshot {
    pub(super) fn allow_linked_posters(&self) -> bool {
        self.provider == Provider::Kinopoisk
            || (self.provider == Provider::Wikimedia && self.wiki_posters)
    }
}

const RETRY_SECONDS: i64 = 3600;

fn now() -> i64 {
    UNIX_EPOCH.elapsed().unwrap_or_default().as_secs() as i64
}

#[derive(Default)]
pub(super) struct State {
    pub(super) dirty: bool,
    pub(super) rescan: bool,
    pub(super) running: bool,
    failed_posters: HashSet<(i64, Provider)>,
    pub(super) stopped: HashSet<i64>,
    attempts: HashMap<(i64, bool), AttemptReason>,
}

impl State {
    pub(super) fn note(&self, card: &Card) -> &'static str {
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
        match self.attempts.get(&(card.id, false)) {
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
    pub(super) fn refresh_attempts(&mut self, data: &Snapshot) -> Result<()> {
        let time = now();
        self.auto.attempts = self.store.completed_attempts(data.provider, time)?;
        self.auto.failed_posters.clear();
        // Cover cooldowns follow the actual service, even after switching
        // text sources. A deleted cache file can be recreated after success.
        for source in [Provider::Wikimedia, Provider::Kinopoisk, Provider::Tmdb] {
            let other;
            let attempts = if source == data.provider {
                &self.auto.attempts
            } else {
                other = self.store.completed_attempts(source, time)?;
                &other
            };
            for (&(id, poster), &reason) in attempts {
                if poster && reason == AttemptReason::Unavailable {
                    self.auto.failed_posters.insert((id, source));
                }
            }
        }
        self.auto.dirty = true;
        Ok(())
    }

    pub(super) fn remember(
        &mut self,
        id: i64,
        source: Provider,
        poster: bool,
        reason: AttemptReason,
    ) -> Result<()> {
        let deadline = matches!(
            reason,
            AttemptReason::Unavailable | AttemptReason::ItemError
        )
        .then(|| now() + RETRY_SECONDS);
        self.store
            .remember_attempt(id, source, poster, deadline, reason)?;
        if poster {
            if reason == AttemptReason::Unavailable {
                self.auto.failed_posters.insert((id, source));
            } else {
                self.auto.failed_posters.remove(&(id, source));
            }
        }
        if self.data.provider == source {
            self.auto.attempts.insert((id, poster), reason);
        }
        Ok(())
    }

    // Called only by the catalog loop after the current command. No network
    // on the scheduler or UI thread and no automatic changes to a review.
    pub(super) fn prepare_auto(&mut self) -> bool {
        if !self.auto.dirty
            || self.active.is_some()
            || !self.jobs.is_empty()
            || self.lookup.is_some()
            || self.retries.is_some()
        {
            return false;
        }
        self.auto.dirty = false;
        let rescan = std::mem::take(&mut self.auto.rescan);
        let source = self.data.provider;
        if source == Provider::Local || !self.data.automatic {
            return false;
        }
        let has_key = match source {
            Provider::Tmdb => self.data.tmdb_key,
            Provider::Kinopoisk => self.data.kp_key,
            Provider::Wikimedia => true,
            Provider::Local => false,
        };
        // A search outage affects the whole provider. Avoid retrying one
        // more title on every filesystem notification or application start.
        let blocked = self
            .auto
            .attempts
            .iter()
            .any(|((_, poster), reason)| !*poster && *reason == AttemptReason::Unavailable);
        // Known image links cost no title lookups and are independent of
        // the search service. Fetch them first, once per URL.
        let mut queued = HashSet::new();
        for card in &self.data.cards {
            if !self.auto.stopped.contains(&card.id)
                && let Some(poster) = self.next_cover(card, rescan)
                && queued.insert(poster.url.clone())
            {
                self.jobs.push_back(Job::Poster(poster));
            }
        }
        for card in &self.data.cards {
            if !self.auto.stopped.contains(&card.id)
                && has_key
                && !blocked
                && card.needs_lookup(source)
                && self
                    .auto
                    .attempts
                    .get(&(card.id, false))
                    .is_none_or(|reason| {
                        rescan
                            && matches!(
                                reason,
                                AttemptReason::Empty
                                    | AttemptReason::Uncertain
                                    | AttemptReason::NoDescription
                            )
                    })
            {
                self.jobs
                    .push_back(Job::Search(Query::catalog(card, source, false)));
            }
        }
        if self.jobs.is_empty() {
            return false;
        }
        self.auto.running = true;
        self.reviewed = 0;
        self.skipped = 0;
        self.matched = 0;
        media::operation(source.tag(), "automatic", "started");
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
            || self.shown.contains(url)
            || (!rescan && self.auto.failed_posters.contains(&(card.id, source)))
        {
            return None;
        }
        Some(Poster {
            provider: source,
            url: url.clone(),
            retry: Some((card.id, card.revision)),
        })
    }

    pub(super) fn finish_auto(&mut self) {
        if self.auto.running && self.active.is_none() && self.jobs.is_empty() {
            self.auto.running = false;
            media::operation(self.data.provider.tag(), "automatic", "finished");
            self.report("automatic");
        }
    }
}
