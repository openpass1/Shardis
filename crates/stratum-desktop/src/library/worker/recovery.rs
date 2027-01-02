//! Keep the current cover unchanged until an allowed replacement has been
//! fetched and decoded. Known links are cheaper than a new API request.
use super::{
    AttemptReason, Job, Movie, Poster, Provider, Query, Result, Store, Worker, media, provider,
};
use crate::library::Card;

impl Worker {
    fn replaceable(&self, card: &Card) -> bool {
        self.data.provider == Provider::Mixed
            && self.data.automatic
            && !card.private
            && !card.manual
            && card.custom_poster.is_none()
            && card.files.iter().any(|file| file.available)
            && card.movie.as_ref().is_some_and(|m| {
                m.provider != Provider::Local
                    && (m.poster_url.is_empty() || self.failed_cover(card))
                    && !self.shown.contains(&m.poster_url)
            })
    }

    pub(super) fn current_poster(&self, id: i64, revision: i64, poster: &Poster) -> bool {
        let Some(image) = &poster.replacement else {
            return self.saved_poster(id, revision).ok()
                == Some((poster.provider, poster.url.as_str()));
        };
        let Some(card) = self
            .data
            .cards
            .iter()
            .find(|c| c.id == id && c.revision == revision)
        else {
            return false;
        };
        let Some(movie) = &card.movie else {
            return false;
        };
        self.replaceable(card)
            && self.store.still_present(id).unwrap_or(false)
            && image.poster_provider.unwrap_or(image.provider) == poster.provider
            && image.poster_url == poster.url
            && image.poster_url != movie.poster_url
            && provider::allowed_poster(poster.provider, &poster.url)
            && Store::same_movie(movie, image)
            && (movie
                .poster_alternatives
                .iter()
                .any(|(p, u)| *p == poster.provider && u == &poster.url)
                || (self.data.fanart_key
                    && image.provider == Provider::Fanart
                    && movie.direct_lookup(Provider::Fanart)))
    }

    pub(super) fn known_replacement(&self, card: &Card) -> Option<Poster> {
        if !self.replaceable(card) {
            return None;
        }
        let movie = card.movie.as_ref()?;
        let (source, url) = movie.poster_alternatives.iter().find(|(source, url)| {
            !self.posters_paused(*source)
                && *url != movie.poster_url
                && provider::allowed_poster(*source, url)
                && !self.tried_images.contains(&(card.id, url.clone()))
        })?;
        let mut candidate = movie.clone();
        candidate.poster_url.clone_from(url);
        candidate.poster_provider = Some(*source);
        Some(Poster {
            provider: *source,
            url: url.clone(),
            trace: None,
            retry: Some((card.id, card.revision)),
            replacement: Some(Box::new(candidate)),
        })
    }

    pub(super) fn start_replacement(&mut self, query: &Query, image: &Movie) -> Result<bool> {
        if query.provider != Provider::Fanart || !query.by_id || !self.data.automatic {
            return Ok(false);
        }
        let Some(card) = self.data.cards.iter().find(|c| c.id == query.id) else {
            return Ok(false);
        };
        if !self.replaceable(card) || !self.data.fanart_key {
            return Ok(false);
        }
        if !card.can_use_poster(image)
            || !card
                .movie
                .as_ref()
                .is_some_and(|old| Store::same_movie(old, image))
        {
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
                trace: Some(media::Trace::current()),
            }));
            // The fanart URL is provisional. Look for a missing translation
            // now while the CDN serves it, but never start a second art job.
            if card.movie.as_ref().is_some_and(|m| {
                m.overview_ru.trim().is_empty()
                    || m.overview_en.trim().is_empty()
                    || m.short_ru
                    || m.short_en
            }) {
                self.next_source(query.id);
            }
        }
        Ok(true)
    }

    // A Fanart reply can contain two more verified links. Consume them
    // without another metadata lookup and never retry a failed URL.
    pub(super) fn next_image(&mut self, poster: &Poster) -> bool {
        let (Some((id, _)), Some(image)) = (poster.retry, poster.replacement.as_ref()) else {
            return false;
        };
        if image.provider != Provider::Fanart || self.posters_paused(Provider::Fanart) {
            return false;
        }
        self.tried_images.insert((id, poster.url.clone()));
        let mut next = image.clone();
        next.poster_alternatives.retain(|(source, url)| {
            *source == Provider::Fanart
                && provider::allowed_poster(*source, url)
                && !self.tried_images.contains(&(id, url.clone()))
        });
        if next.poster_alternatives.is_empty() {
            return false;
        }
        let (source, url) = next.poster_alternatives.remove(0);
        next.poster_url.clone_from(&url);
        media::poster(source.tag(), "alternative", "queued", None);
        self.jobs.push_front(Job::Poster(Poster {
            provider: source,
            url,
            retry: poster.retry,
            replacement: Some(next),
            trace: poster.trace.clone(),
        }));
        true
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
        let source = image.poster_provider.unwrap_or(image.provider);
        if image.provider == Provider::Fanart {
            let reason = if accepted {
                AttemptReason::Saved
            } else {
                AttemptReason::ItemError
            };
            self.remember(id, Provider::Fanart, false, reason)?;
        }
        media::poster(
            source.tag(),
            "replacement",
            if accepted { "saved" } else { "failed" },
            None,
        );
        if accepted {
            self.poster_notes.remove(&id);
            self.publish_card(id)?;
        } else {
            self.tried_images.insert((id, image.poster_url.clone()));
        }
        self.next_source(id);
        self.batch_status();
        Ok(())
    }
}
