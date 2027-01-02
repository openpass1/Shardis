//! A confirmed poster batch can include several saved providers. It never
//! issues a title search, uses a metadata key, or changes the matched film.
use super::{Event, HashSet, Job, Poster, Provider, Result, Worker, ensure, media, text};

#[derive(Default)]
pub(super) struct Progress {
    loaded: usize,
    failed: usize,
    last_error: String,
}

impl Worker {
    pub(super) fn retry_posters(&mut self, targets: Vec<(i64, i64)>) -> Result<()> {
        ensure!(self.data.provider != Provider::Local, super::changed());
        ensure!(
            self.active.is_none() && self.jobs.is_empty(),
            text(
                "Дождитесь окончания загрузки",
                "Wait for the current download to finish"
            )
        );
        self.add_posters(targets);
        if self.jobs.is_empty() {
            self.status(text("Нет постеров для загрузки", "No posters to download"));
        } else {
            self.lookup = None;
            self.send(Event::BatchStarted);
            self.status(text("Загружаем постеры…", "Loading posters…"));
        }
        Ok(())
    }

    pub(super) fn add_posters(&mut self, targets: Vec<(i64, i64)>) {
        let approved: HashSet<_> = targets.into_iter().collect();
        let mut queued = HashSet::new();
        for card in &self.data.cards {
            let key = (card.id, card.revision);
            if !approved.contains(&key) || !card.can_download_poster() {
                continue;
            }
            let Some(provider) = card.poster_provider() else {
                continue;
            };
            let Some(movie) = &card.movie else { continue };
            let url = &movie.poster_url;
            if self.posters_paused(provider) || !queued.insert(url) {
                continue;
            }
            // The UI can be catching up with a long list of cached images.
            if let Some(path) = self.posters.get(url)
                && image::open(&path).is_ok()
            {
                self.shown.insert(url.clone());
                self.send(Event::Poster(url.clone(), path));
                media::poster(provider.tag(), "retry", "cache_hit", None);
                continue;
            }
            self.jobs.push_back(Job::Poster(Poster {
                provider,
                url: url.clone(),
                retry: Some(key),
            }));
        }
        if self.jobs.is_empty() {
            media::poster(self.data.provider.tag(), "batch", "no_eligible", None);
            return;
        }
        self.retries = Some(Progress::default());
        media::poster(self.data.provider.tag(), "batch", "confirmed", None);
    }

    pub(super) fn poster_finished(&mut self, error: Option<&str>) {
        let Some(progress) = &mut self.retries else {
            if self.reviewed > 0 && error.is_none() {
                self.batch_status();
            } else {
                self.status(error.unwrap_or_else(|| text("Постер загружен", "Poster loaded")));
            }
            return;
        };
        if let Some(reason) = error {
            progress.failed += 1;
            progress.last_error = reason.to_owned();
        } else {
            progress.loaded += 1;
        }
        let status = crate::tr_format!(
            "Постеры загружены — {}. Ошибок — {}. {}",
            "Posters loaded: {}. Failed: {}. {}",
            progress.loaded,
            progress.failed,
            progress.last_error
        );
        if !matches!(self.jobs.front(), Some(Job::Poster(_))) {
            self.retries = None;
            self.report("posters");
        }
        self.status(status.trim());
    }
}
