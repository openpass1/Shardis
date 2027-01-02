//! A confirmed poster batch can include several saved providers. It never
//! issues a title search, uses a metadata key, or changes the matched film.
use super::{
    AttemptReason, Event, HashSet, Instant, Job, Poster, Provider, Result, Worker, changed, ensure,
    media, provider, text,
};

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
            self.idle() && self.jobs.is_empty(),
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
                self.send(Event::Poster(url.clone(), path, media::Trace::new(card.id)));
                media::poster(provider.tag(), "retry", "cache_hit", None);
                continue;
            }
            self.jobs.push_back(Job::Poster(Poster {
                provider,
                url: url.clone(),
                replacement: None,
                trace: None,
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
        if !self.jobs.iter().any(|job| matches!(job, Job::Poster(_))) {
            self.retries = None;
            self.report("posters");
        }
        self.status(status.trim());
    }

    pub(super) fn receive_poster(
        &mut self,
        poster: Poster,
        result: Result<Result<crate::library::posters::Prepared>, provider::PosterError>,
    ) -> Result<()> {
        let pause = result.as_ref().err().and_then(|e| e.pause.or(e.host_pause));
        let result = result.map_err(|error| {
            if let Some(delay) = error.pause {
                // A CDN quota concerns that service's images only.
                // Preserve text searches and independent providers.
                self.jobs
                    .retain(|job| !matches!(job, Job::Poster(p) if p.provider == poster.provider));
                self.poster_pauses
                    .insert(poster.provider, (Instant::now(), delay));
                media::poster(poster.provider.tag(), "queue", "rate_limited", None);
                return crate::tr_format!(
                    "Загрузка приостановлена. {}",
                    "Downloads paused. {}",
                    error.message
                );
            }
            error.message
        });
        if let Some((id, revision)) = poster.retry
            && !self.current_poster(id, revision, &poster)
        {
            media::poster(poster.provider.tag(), "retry", "stale", None);
            if self.retries.is_some() {
                self.poster_finished(Some(changed()));
                return Ok(());
            }
            anyhow::bail!(changed());
        }
        let saved = result
            .inspect_err(|_| media::poster(poster.provider.tag(), "download", "failed", None))
            .and_then(|prepared| {
                prepared
                    .and_then(|image| self.posters.put_prepared(&poster.url, image))
                    .map_err(|err| {
                        let code = match err.downcast_ref::<image::ImageError>() {
                            Some(image::ImageError::Limits(_)) => "image_too_large",
                            Some(
                                image::ImageError::Decoding(_) | image::ImageError::Unsupported(_),
                            ) => "decode_error",
                            _ => "write_failed",
                        };
                        media::poster(poster.provider.tag(), "cache", code, None);
                        text(
                            "Не удалось прочитать или сохранить постер",
                            "Could not read or save the poster",
                        )
                        .to_owned()
                    })
            });
        if let Some((id, _)) = poster.retry {
            let reason = if saved.is_ok() {
                AttemptReason::Saved
            } else {
                AttemptReason::Unavailable
            };
            if let Some(delay) = pause {
                self.defer_poster(id, poster.provider, delay)?;
            } else {
                self.remember(id, poster.provider, true, reason)?;
            }
            let changed_note = if let Err(message) = &saved {
                let note = if let Some(delay) = pause {
                    crate::tr_format!(
                        "{} Повтор через {} с.",
                        "{} Retry in {} s.",
                        message,
                        delay.as_secs().max(1)
                    )
                } else {
                    message.clone()
                };
                self.poster_notes.insert(id, note);
                true
            } else {
                self.poster_notes.remove(&id).is_some()
            };
            if changed_note && let Some(card) = self.data.cards.iter_mut().find(|c| c.id == id) {
                card.poster_note = self.poster_notes.get(&id).cloned().unwrap_or_default();
                let update = card.clone();
                self.send(Event::Cards(vec![update]));
            }
            if let Some(replacement) = poster.replacement.as_ref() {
                if saved.is_err() && pause.is_none() && self.next_image(&poster) {
                    return Ok(());
                }
                self.finish_replacement(id, replacement, saved.is_ok())?;
                return Ok(());
            }
            if saved.is_err() {
                self.recover_missing(id);
            }
        }
        match saved {
            Ok(path) => {
                media::poster(poster.provider.tag(), "cache", "saved", None);
                self.shown.insert(poster.url.clone());
                self.send(Event::Poster(poster.url, path, media::Trace::current()));
                if poster.retry.is_some() {
                    self.poster_finished(None);
                }
            }
            Err(message) if poster.retry.is_some() => self.poster_finished(Some(&message)),
            Err(message) if self.lookup.is_none() && self.jobs.is_empty() => {
                self.status(crate::tr_format!(
                    "Постер не загружен. {}",
                    "Poster unavailable. {}",
                    message
                ));
            }
            Err(_) => (),
        }

        Ok(())
    }
}
