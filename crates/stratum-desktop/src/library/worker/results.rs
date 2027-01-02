//! Commit one verified response before choosing another provider. A secondary
//! source cannot replace the primary movie or the user's explicit selection.
use super::{
    AttemptReason, Event, Job, Movie, Provider, Query, Result, Worker, changed, media, provider,
};
use provider::SearchError;

impl Worker {
    pub(super) fn search_result(
        &mut self,
        mut query: Query,
        result: Result<Vec<Movie>, SearchError>,
        resume: bool,
    ) -> Result<()> {
        let id = query.id;
        let source = query.provider;
        let valid = self.current_query(&query);
        let code = match &result {
            _ if !valid => "stale",
            Err(SearchError::Paused { .. }) => "paused",
            Err(SearchError::Item(_)) => "item_error",
            Err(_) => "failed",
            Ok(items) if items.is_empty() => "empty",
            Ok(items) if items.iter().all(|m| m.poster_url.is_empty()) => "no_cover_link",
            Ok(_) => "results",
        };
        media::lookup(source.tag(), "result", code, None);
        if let Err(SearchError::Paused { delay, .. }) = &result {
            self.pause(source, *delay)?;
        }
        if let Some(ticket) = query.ticket {
            let result = if valid {
                result.map_err(SearchError::into_message)
            } else {
                Err(changed().into())
            };
            self.send(Event::Results {
                ticket,
                card: id,
                revision: query.revision,
                provider: source,
                result: result.clone(),
            });
            if let Ok(movies) = result {
                for movie in movies.iter().rev() {
                    self.artwork(movie);
                }
            }
            return Ok(());
        }
        if !valid {
            return Ok(());
        }
        let movies = match result {
            Err(SearchError::Paused { message, .. }) => {
                if !query.ratings_only {
                    self.interrupted_lookup(&query)?;
                }
                self.next_source(id);
                self.status(self.wait_status().unwrap_or(message));
                return Ok(());
            }
            Err(SearchError::Service(message)) => {
                self.remember(id, source, false, AttemptReason::Unavailable)?;
                self.replan_blocked(source);
                self.next_source(id);
                self.publish()?;
                self.status(message);
                return Ok(());
            }
            Err(SearchError::Item(_)) => {
                if self.try_alternative(&mut query) {
                    self.jobs.push_front(Job::Search(query));
                    return Ok(());
                }
                self.skipped += 1;
                self.count_review(id);
                self.remember(id, source, false, AttemptReason::ItemError)?;
                self.publish()?;
                self.next_source(id);
                self.batch_status();
                return Ok(());
            }
            Ok(movies) => movies,
        };
        let matched = if query.by_id {
            (movies.len() == 1 && !movies[0].incomplete_search).then_some(0)
        } else {
            provider::confident_titles(&movies, &query.titles, query.year)
        };
        if query.ratings_only {
            let updated = if let Some(new) = matched
                .and_then(|i| movies.get(i))
                .filter(|m| m.provider == source)
            {
                self.store.refresh_ratings(id, query.revision, new)?
            } else {
                false
            };
            media::lookup(
                source.tag(),
                "ratings",
                if updated { "updated" } else { "unchanged" },
                None,
            );
            if updated {
                self.publish()?;
            }
            self.count_review(id);
            self.batch_status();
            return Ok(());
        }
        // Retry-After can interrupt a successful Wikidata lookup before
        // all entities or articles have arrived. Keep a verified ID, but
        // do not cache the interrupted stage as a completed lookup.
        let interrupted = resume;
        if interrupted {
            self.interrupted_lookup(&query)?;
        } else {
            self.completed_lookup(&query);
        }
        if interrupted && matched.is_none() {
            self.next_source(id);
            self.batch_status();
            return Ok(());
        }
        if matched.is_none() && !query.alternatives.is_empty() {
            query.uncertain |= !movies.is_empty();
            if self.try_alternative(&mut query) {
                self.jobs.push_front(Job::Search(query));
            } else {
                // The first variant finished, but a server pause kept us
                // from starting the next. Resume on the second name.
                if let Some(next) = query.alternatives.pop_front() {
                    query.title = next;
                    self.interrupted_lookup(&query)?;
                }
                self.next_source(id);
                self.batch_status();
            }
            return Ok(());
        }
        self.count_review(id);
        let mut reason = if movies.is_empty() && !query.uncertain {
            AttemptReason::Empty
        } else {
            AttemptReason::Uncertain
        };
        let mut saved = None;
        let mut current_id = id;
        if let Some(new) = matched
            .and_then(|index| movies.get(index))
            .filter(|m| m.provider == source)
        {
            if self.start_replacement(&query, new)? {
                return Ok(());
            }
            let old = self
                .data
                .cards
                .iter()
                .find(|c| c.id == id)
                .and_then(|c| c.movie.clone());
            let supplement = !query.single
                && old.as_ref().is_some_and(|m| m.provider != Provider::Local)
                && (self.data.provider == Provider::Mixed
                    || query.by_id
                    || source == Provider::Wikimedia
                        && old.as_ref().is_some_and(|m| m.provider == source));
            let accepted = if supplement {
                self.store.enrich(id, query.revision, new)?
            } else {
                self.can_apply(&query, new) && self.store.apply(id, query.revision, new, false)?
            };
            if accepted {
                current_id = self.store.merged_id(id, new)?;
                if current_id != id {
                    self.refresh_attempts()?;
                } else {
                    self.new_ids(id, old.as_ref(), new);
                }
                if new.has_description() && !old.as_ref().is_some_and(Movie::has_description) {
                    self.matched += 1;
                }
                reason = if new.has_description() || source == Provider::Fanart {
                    AttemptReason::Saved
                } else {
                    AttemptReason::NoDescription
                };
                saved = Some(new);
            }
        }
        let code = match reason {
            AttemptReason::Saved => "saved",
            AttemptReason::NoDescription => "no_description",
            AttemptReason::Empty => "empty",
            _ => "uncertain",
        };
        media::lookup(source.tag(), "match", code, None);
        if !interrupted {
            self.remember(current_id, source, false, reason)?;
        }
        self.publish()?;
        self.next_source(current_id);
        if let Some(movie) = saved {
            self.saved_artwork(current_id, movie);
        }
        self.batch_status();
        Ok(())
    }

    fn count_review(&mut self, id: i64) {
        if self.auto.reviewed.insert(id) {
            self.reviewed += 1;
        }
    }

    fn try_alternative(&self, query: &mut Query) -> bool {
        if !self.blocked(query.provider)
            && let Some(title) = query.alternatives.pop_front()
        {
            query.title = title;
            media::lookup(query.provider.tag(), "alternative", "started", None);
            return true;
        }
        false
    }
}
