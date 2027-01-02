//! Candidate lists are private to the current session, card, revision,
//! provider, full query and year. Never persist search words or credentials.
use super::{
    Duration, Event, HashMap, Instant, Job, Movie, Provider, Query, Result, VecDeque, Worker, media,
};

#[derive(Default)]
pub(super) struct History {
    pub(super) target: Option<(i64, i64, bool)>,
    recent: VecDeque<Entry>,
    pub(super) traces: HashMap<(Provider, String), media::Trace>,
    pub(super) pending: HashMap<Provider, Vec<Movie>>,
}

struct Entry {
    card: i64,
    revision: i64,
    provider: Provider,
    year: Option<i32>,
    title: String,
    saved: Instant,
    movies: Vec<Movie>,
}

impl Entry {
    fn matches(&self, q: &Query) -> bool {
        self.card == q.id
            && self.revision == q.revision
            && self.provider == q.provider
            && self.year == q.year
            && self.title == q.title
    }
}

impl History {
    pub(super) fn choice(&self, id: i64, movie: &Movie) -> media::Trace {
        self.traces
            .get(&(movie.provider, movie.id.clone()))
            .filter(|t| t.is_current())
            .cloned()
            .unwrap_or_else(|| media::Trace::new(id))
    }

    pub(super) fn remember(&mut self, q: &Query, movies: &[Movie]) {
        if q.by_id
            || movies.is_empty()
            || movies.iter().any(|m| m.incomplete_search)
            || self.recent.iter().any(|row| row.matches(q))
        {
            return;
        }
        self.recent.push_front(Entry {
            card: q.id,
            revision: q.revision,
            provider: q.provider,
            title: q.title.clone(),
            year: q.year,
            saved: Instant::now(),
            movies: movies.to_vec(),
        });
        self.recent.truncate(32);
    }

    pub(super) fn advance(&mut self, id: i64, from: i64, to: i64) {
        for row in &mut self.recent {
            if row.card == id && row.revision == from {
                row.revision = to;
            }
        }
    }

    fn cached(&mut self, q: &Query) -> Option<Vec<Movie>> {
        self.recent
            .retain(|row| row.saved.elapsed() < Duration::from_secs(300));
        self.recent
            .iter()
            .find(|row| row.matches(q))
            .map(|row| row.movies.clone())
    }
}

impl Worker {
    // Prefer a working current cover for the same film. A valid-looking
    // PNG header alone is not evidence that the thumbnail can be shown.
    pub(super) fn selected_cover(&self, id: i64, movie: &Movie) -> Option<String> {
        let card = self.data.cards.iter().find(|c| c.id == id)?;
        if card.custom_poster.is_some() {
            return None;
        }
        let current = card
            .movie
            .as_ref()
            .filter(|old| super::Store::same_movie(old, movie));
        current
            .into_iter()
            .chain(std::iter::once(movie))
            .map(|m| &m.poster_url)
            .chain(movie.poster_alternatives.iter().map(|(_, url)| url))
            .chain(
                current
                    .into_iter()
                    .flat_map(|m| m.poster_alternatives.iter().map(|(_, url)| url)),
            )
            .find(|url| {
                !url.is_empty()
                    && self
                        .posters
                        .get(url)
                        .is_some_and(|p| image::open(p).is_ok())
            })
            .cloned()
    }

    pub(super) fn manual_search(&mut self, q: Query) -> Result<()> {
        let Some(ticket) = q.ticket else {
            return Ok(());
        };
        if self.current_query(&q)
            && self
                .data
                .cards
                .iter()
                .any(|card| card.id == q.id && !card.private)
            && let Some(movies) = self.manual.cached(&q)
        {
            return media::Trace::new(q.id).run(|| {
                media::lookup(q.provider.tag(), "manual", "cached", None);
                self.search_result(q, Ok(movies), false)
            });
        }
        if let Some(message) = self.pause_message(q.provider) {
            self.send(Event::Results {
                ticket,
                card: q.id,
                revision: q.revision,
                provider: q.provider,
                result: Err(message),
            });
        } else {
            self.jobs.push_back(Job::Search(q));
        }
        Ok(())
    }

    // Manual Auto can show alternative years, but search the other
    // spelling first. No additional queries for an exact year.
    pub(super) fn manual_results(
        &mut self,
        mut q: Query,
        mut result: Result<Vec<Movie>, String>,
    ) -> Result<()> {
        let Some(ticket) = q.ticket else {
            return Ok(());
        };
        let source = q.provider;
        if let Ok(movies) = &result
            && !movies.iter().any(|m| q.year.is_none() || q.year == m.year)
            && !self.blocked(source)
            && let Some(alias) = q.alternatives.pop_front()
        {
            self.manual
                .pending
                .entry(source)
                .or_default()
                .extend(movies.iter().cloned());
            q.title = alias;
            return self.manual_search(q);
        }
        if let Some(earlier) = self.manual.pending.remove(&source)
            && !earlier.is_empty()
            && self.current_query(&q)
        {
            let mut movies = result.unwrap_or_default();
            for movie in earlier {
                if !movies.iter().any(|m| m.id == movie.id) {
                    movies.push(movie);
                }
            }
            result = Ok(movies);
        }
        self.send(Event::Results {
            ticket,
            card: q.id,
            revision: q.revision,
            provider: source,
            result: result.clone(),
        });
        if let Ok(movies) = result
            && self.data.provider != Provider::Local
            && self.data.cards.iter().any(|c| c.id == q.id && !c.private)
        {
            for movie in movies {
                self.manual
                    .choice(q.id, &movie)
                    .run(|| self.artwork(&movie));
            }
        }
        Ok(())
    }

    pub(super) fn report_candidates(&mut self, q: &Query, movies: &[Movie], resume: bool) {
        if !resume && self.data.cards.iter().any(|c| c.id == q.id && !c.private) {
            self.manual.remember(q, movies);
        }
        for (index, movie) in movies.iter().enumerate() {
            let trace = media::Trace::current().candidate(index);
            let code = match (q.year, movie.year) {
                (Some(a), Some(b)) if a == b => "match",
                (Some(_), Some(_)) => "wrong_year",
                (None, _) => "unspecified",
                _ => "missing_year",
            };
            trace.run(|| media::lookup(q.provider.tag(), "year", code, None));
            if q.ticket.is_some() {
                self.manual
                    .traces
                    .insert((movie.provider, movie.id.clone()), trace);
            }
        }
    }
}
