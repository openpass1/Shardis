//! Build the view from saved matches, files next to the video, and explicitly
//! selected pictures. A scan must never send a local key or an NFO to a server.
use super::{Movie, Path, Provider, Query, Result, Worker, changed, ensure, provider, text};
use crate::library::Card;

impl Worker {
    pub(super) fn attach_local_data(&mut self, card: &mut Card, linked: bool) {
        let local = self.sidecars.get(card);
        if card.movie.is_none() {
            card.movie = local.and_then(|data| data.movie.clone());
        }
        if let Some(movie) = &mut card.movie {
            // Older Kinopoisk matches can have an ID but no URL.
            provider::restore_poster(movie);
        }
        // An explicitly picked cover wins. Import adjacent artwork only
        // when it is a valid image, so a bad file cannot hide a remote one.
        let cached = |key: &str| self.shown.contains(key) || self.posters.get(key).is_some();
        let key = card
            .custom_poster
            .as_deref()
            .filter(|key| cached(key))
            .or_else(|| {
                let file = local?.poster.as_ref()?;
                let key = file.key();
                if self.failed_covers.contains(key) {
                    return None;
                }
                if !cached(key)
                    && file
                        .read()
                        .and_then(|bytes| self.posters.put(key, &bytes).ok())
                        .is_none()
                {
                    // A failed decode should not be repeated after every network
                    // response in a batch. File scans retry on the next pass.
                    self.failed_covers.insert(key.to_owned());
                    return None;
                }
                Some(key)
            });
        if let Some(key) = key {
            let movie = card.movie.get_or_insert_with(Movie::default);
            movie.poster_url = key.to_owned();
        } else if !card.private
            && card.custom_poster.is_none()
            && let Some(movie) = &mut card.movie
            && movie.poster_url.is_empty()
            && let Some(url) = provider::linked_kp_url(movie)
            && (linked || cached(&url))
        {
            // Derive the link only for this snapshot. Revoking permission
            // leaves an existing thumbnail visible but prevents new requests.
            card.linked_poster = linked;
            movie.poster_url = url;
        } else if let Some(movie) = &mut card.movie
            && movie.poster_url.is_empty()
            && !movie.cached_poster.is_empty()
            && provider::poster_source(&movie.cached_poster).is_some_and(|p| p != movie.provider)
            && cached(&movie.cached_poster)
        {
            movie.poster_url.clone_from(&movie.cached_poster);
        }
    }

    pub(super) fn select_local_cover(
        &mut self,
        card: i64,
        revision: i64,
        path: &Path,
    ) -> Result<()> {
        ensure!(
            self.data
                .cards
                .iter()
                .any(|c| c.id == card && c.revision == revision)
                && self.store.still_present(card)?,
            changed()
        );
        let key = self.posters.import(path).map_err(|_| {
            anyhow::anyhow!(text(
                "Не удалось открыть обложку. Выберите JPEG, PNG или WebP до 5 МиБ и 2048 × 2048.",
                "Could not open cover. Choose a JPEG, PNG or WebP up to 5 MiB and 2048 × 2048.",
            ))
        })?;
        self.shown.remove(&key);
        self.select_cover(card, revision, &key)
    }

    pub(super) fn use_candidate_cover(
        &mut self,
        ticket: u64,
        card: i64,
        revision: i64,
        movie: &Movie,
    ) -> Result<()> {
        ensure!(
            self.lookup == Some(ticket)
                && self
                    .data
                    .cards
                    .iter()
                    .any(|c| c.id == card && c.revision == revision && c.can_use_poster(movie))
                && self.posters.get(&movie.poster_url).is_some(),
            changed()
        );
        let trace = self.manual.choice(card, movie);
        self.select_cover(card, revision, &movie.poster_url)?;
        trace.run(|| {
            crate::monitor::media::lookup(movie.provider.tag(), "selection", "poster_only", None)
        });
        Ok(())
    }

    fn select_cover(&mut self, card: i64, revision: i64, key: &str) -> Result<()> {
        self.cancel();
        ensure!(self.store.set_poster(card, revision, key)?, changed());
        self.poster_notes.remove(&card);
        self.publish_card(card)?;
        self.report("selection");
        self.status(text("Обложка сохранена", "Cover saved"));
        Ok(())
    }

    // A selected local cover can override a provider's proposed image.
    // Don't request an unused image after saving a successful match.
    pub(super) fn saved_artwork(&mut self, id: i64, movie: &Movie) {
        let Some(card) = self.data.cards.iter().find(|c| c.id == id) else {
            return;
        };
        if card.private || self.data.provider == Provider::Local {
            return;
        }
        if self.auto.running || card.linked_poster || self.data.provider == Provider::Mixed {
            if let Some(mut poster) = self.next_cover(card, false) {
                poster.trace = Some(crate::monitor::media::Trace::current());
                if card.linked_poster {
                    crate::monitor::media::poster(poster.provider.tag(), "linked", "queued", None);
                }
                self.jobs.push_front(super::Job::Poster(poster));
            }
            return;
        }
        if card
            .movie
            .as_ref()
            .is_some_and(|saved| saved.poster_url == movie.poster_url)
        {
            self.artwork(movie);
        }
    }

    // Never trade an existing translation or a confirmed identity for a
    // weaker automatic match. Manual selections are reviewed in the dialog.
    pub(super) fn can_apply(&self, query: &Query, new: &Movie) -> bool {
        if new.provider != query.provider
            || (new.provider == Provider::Wikimedia
                && !new.has_description()
                && !self.blocked(Provider::Wikimedia)
                && new.poster_url.is_empty()
                && !(self.data.provider == Provider::Mixed && new.direct_lookup(Provider::Mixed))
                && !(self.data.allow_linked_posters() && provider::linked_kp_url(new).is_some()))
        {
            return false;
        }
        let Some(old) = self
            .data
            .cards
            .iter()
            .find(|c| c.id == query.id)
            .and_then(|c| c.movie.as_ref())
        else {
            return true;
        };
        if old.provider == Provider::Wikimedia
            && (!new.has_description() || (new.provider == Provider::Wikimedia && new.id != old.id))
        {
            return false;
        }
        (old.imdb.is_empty() || new.imdb.is_empty() || old.imdb == new.imdb)
            && (old.kinopoisk_id().is_empty()
                || new.kinopoisk_id().is_empty()
                || old.kinopoisk_id() == new.kinopoisk_id())
            && old.year.zip(new.year).is_none_or(|(a, b)| a == b)
            && (old.overview_ru.is_empty()
                || (!new.overview_ru.is_empty() && (old.short_ru || !new.short_ru)))
            && (old.overview_en.is_empty()
                || (!new.overview_en.is_empty() && (old.short_en || !new.short_en)))
    }
}
