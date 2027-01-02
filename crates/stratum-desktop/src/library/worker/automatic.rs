//! Background jobs use exactly the same queue, validators, rate limits and
//! result handlers as a confirmed lookup. Only the admission rules differ.
use std::{
    collections::{HashMap, HashSet},
    time::UNIX_EPOCH,
};

use super::{Event, Job, Poster, Provider, Query, Result, Snapshot, Worker, media, text};
use crate::library::{AttemptReason, Card};

const RETRY_SECONDS: i64 = 3600;

fn now() -> i64 {
    UNIX_EPOCH.elapsed().unwrap_or_default().as_secs() as i64
}

#[derive(Default)]
pub(super) struct State {
    pub(super) dirty: bool,
    pub(super) running: bool,
    pub(super) paused: bool,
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
            Some(AttemptReason::Unavailable) => text(
                "Поиск не удался. Проверьте подключение и настройки источника.",
                "Lookup failed. Check the connection and provider settings.",
            ),
            _ => "",
        }
    }
}

impl Worker {
    pub(super) fn refresh_attempts(&mut self, data: &Snapshot) -> Result<()> {
        self.auto.attempts = self.store.completed_attempts(data.provider, now())?;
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
        let deadline = (reason == AttemptReason::Unavailable).then(|| now() + RETRY_SECONDS);
        self.store
            .remember_attempt(id, source, poster, deadline, reason)?;
        if self.data.provider == source {
            self.auto.attempts.insert((id, poster), reason);
        }
        Ok(())
    }

    // Called only by the catalog loop after the current command. No network
    // on the scheduler or UI thread and no automatic changes to a review.
    pub(super) fn prepare_auto(&mut self) -> bool {
        if !self.auto.dirty
            || self.auto.paused
            || self.active.is_some()
            || !self.jobs.is_empty()
            || self.lookup.is_some()
            || self.retries.is_some()
        {
            return false;
        }
        self.auto.dirty = false;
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
        for card in &self.data.cards {
            if self.auto.stopped.contains(&card.id) {
                continue;
            }
            if has_key
                && !blocked
                && card.needs_lookup(source)
                && !self.auto.attempts.contains_key(&(card.id, false))
            {
                self.jobs.push_back(Job::Search(Query {
                    id: card.id,
                    revision: card.revision,
                    provider: source,
                    title: card.title.clone(),
                    year: card.year,
                    ticket: None,
                    single: false,
                }));
            } else if card.can_retry_poster(source)
                && !self.auto.attempts.contains_key(&(card.id, true))
                && let Some(movie) = &card.movie
                && !self.shown.contains(&movie.poster_url)
            {
                self.jobs.push_back(Job::Poster(Poster {
                    provider: source,
                    url: movie.poster_url.clone(),
                    retry: Some((card.id, card.revision)),
                }));
            }
        }
        if self.jobs.is_empty() {
            return false;
        }
        self.auto.running = true;
        self.reviewed = 0;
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

    pub(super) fn finish_auto(&mut self) {
        if self.auto.running && self.active.is_none() && self.jobs.is_empty() {
            self.auto.running = false;
            media::operation(self.data.provider.tag(), "automatic", "finished");
            self.report("automatic");
        }
    }
}
