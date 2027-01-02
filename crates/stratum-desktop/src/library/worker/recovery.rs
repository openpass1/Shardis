//! A failed source URL stays on the card until a verified alternative
//! has actually been downloaded, decoded and written to the cache.
use super::{AttemptReason, Job, Movie, Poster, Provider, Query, Result, Worker, media};
use crate::library::Card;

fn same_movie(card: &Card, image: &Movie) -> bool {
    card.can_use_poster(image)
        && card.movie.as_ref().is_some_and(|known| {
            (!known.tmdb_id().is_empty() && known.tmdb_id() == image.tmdb_id())
                || (!known.imdb.is_empty() && known.imdb == image.imdb)
        })
}

impl Worker {
    pub(super) fn current_poster(&self, id: i64, revision: i64, poster: &Poster) -> bool {
        let Ok(current) = self.saved_poster(id, revision) else {
            return false;
        };
        let Some(image) = &poster.replacement else {
            return current == (poster.provider, poster.url.as_str());
        };
        image.provider == poster.provider
            && image.poster_url == poster.url
            && self.data.cards.iter().any(|c| {
                c.id == id
                    && c.revision == revision
                    && self.recovery_allowed(c, image.provider)
                    && same_movie(c, image)
            })
    }

    pub(super) fn start_replacement(&mut self, query: &Query, image: &Movie) -> Result<bool> {
        if query.provider != Provider::Fanart || !query.by_id {
            return Ok(false);
        }
        let Some(card) = self.data.cards.iter().find(|c| c.id == query.id) else {
            return Ok(false);
        };
        if !self.recovery_allowed(card, query.provider) {
            return Ok(false);
        }
        if !same_movie(card, image) {
            self.remember(query.id, query.provider, false, AttemptReason::Uncertain)?;
            self.next_source(query.id);
            return Ok(true);
        }
        if self
            .posters
            .get(&image.poster_url)
            .is_some_and(|path| image::open(path).is_ok())
        {
            self.finish_replacement(query.id, image, true)?;
        } else {
            self.jobs.push_front(Job::Poster(Poster {
                provider: query.provider,
                url: image.poster_url.clone(),
                retry: Some((query.id, query.revision)),
                replacement: Some(Box::new(image.clone())),
            }));
        }
        Ok(true)
    }

    pub(super) fn finish_replacement(
        &mut self,
        id: i64,
        image: &Movie,
        cached: bool,
    ) -> Result<()> {
        let Some(card) = self.data.cards.iter().find(|c| c.id == id) else {
            return Ok(());
        };
        let Some(previous) = &card.movie else {
            return Ok(());
        };
        let accepted = cached
            && self
                .store
                .replace_failed_cover(id, card.revision, image, &previous.poster_url)?;
        let reason = if accepted {
            AttemptReason::Saved
        } else {
            AttemptReason::ItemError
        };
        self.remember(id, Provider::Fanart, false, reason)?;
        media::poster(
            "fanart",
            "replacement",
            if accepted { "saved" } else { "failed" },
            None,
        );
        if accepted {
            self.publish()?;
        }
        self.next_source(id);
        self.batch_status();
        Ok(())
    }
}
