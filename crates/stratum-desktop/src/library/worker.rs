//! Serial owner of the catalog database. External I/O never runs in the Slint
//! event loop or in the scheduler. Manual and automatic lookups share a queue.
mod automatic;
mod local;
mod posters;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, mpsc::RecvTimeoutError},
    time::{Duration, Instant},
};

use crate::monitor::media;
use anyhow::{Result, ensure};
use tokio::{runtime::Handle, task::JoinHandle};

use super::{
    AttemptReason, Event, Movie, Port, Provider, QueueFile, Request, Snapshot,
    keys::Keys,
    posters::Cache,
    provider::{self, Client},
    queue, sidecar,
    store::Store,
    text,
    watch::Watch,
};

pub(super) struct Query {
    id: i64,
    revision: i64,
    provider: Provider,
    title: String,
    alternative: Option<String>,
    year: Option<i32>,
    // Interactive results are always reviewed before applying. Automatic
    // matches must be unambiguous and never replace manually chosen data.
    ticket: Option<u64>,
    single: bool,
}

enum Job {
    Check(Provider, String),
    Search(Query),
    Poster(Poster),
}

pub(super) struct Poster {
    provider: Provider,
    url: String,
    // Explicit retries are tied to the saved card, including its revision.
    retry: Option<(i64, i64)>,
}

pub(super) enum Response {
    Check(Result<(), String>),
    Search(Query, Result<Vec<Movie>, provider::SearchError>),
    Poster(Poster, Result<Vec<u8>, provider::PosterError>),
}

struct Worker {
    port: Port,
    store: Store,
    keys: Keys,
    watch: Watch,
    posters: Cache,
    poster_pauses: HashMap<Provider, (Instant, Duration)>,
    sidecars: sidecar::Index,
    failed_covers: HashSet<String>,
    shown: HashSet<String>,
    queue: Vec<QueueFile>,
    queue_stats: media::QueueStats,
    retries: Option<posters::Progress>,
    auto: automatic::State,
    data: Snapshot,
    runtime: Handle,
    client: Option<Arc<Client>>,
    jobs: VecDeque<Job>,
    generation: u64,
    lookup: Option<u64>,
    active: Option<JoinHandle<()>>,
    next_scan: Instant,
    matched: usize,
    reviewed: usize,
    skipped: usize,
    published: bool,
}

fn changed() -> &'static str {
    text(
        "Карточка изменилась. Повторите поиск.",
        "The item changed. Search again.",
    )
}

fn local_error() -> &'static str {
    text(
        "Не удалось обновить медиатеку. Проверьте доступ к профилю и папкам.",
        "Could not update the library. Check access to the profile and folders.",
    )
}

pub(super) fn run(profile: PathBuf, port: Port, runtime: Handle) {
    let events = port.events.clone();
    let Ok(mut worker) = Worker::open(&profile, port, runtime) else {
        media::operation("local", "open", "failed");
        let _ = events.send(Event::Status(local_error().into()));
        return;
    };
    // Wait for the first queue snapshot before reading configured folders.
    // Otherwise an in-progress download could be indexed as an external file.
    let mut pending = Vec::new();
    loop {
        match worker.port.requests.recv() {
            Ok(Request::Stop) | Err(_) => return,
            Ok(Request::Queue(items)) => {
                worker.dispatch(Request::Queue(items));
                break;
            }
            Ok(request) => pending.push(request),
        }
    }
    for request in pending {
        worker.dispatch(request);
    }
    loop {
        if worker.prepare_auto() {
            worker.schedule();
            if worker.active.is_none() {
                worker.send(Event::Busy(false));
            }
        }
        match worker
            .port
            .requests
            .recv_timeout(Duration::from_millis(500))
        {
            Ok(Request::Stop) | Err(RecvTimeoutError::Disconnected) => break,
            Ok(request) => worker.dispatch(request),
            Err(RecvTimeoutError::Timeout) => (),
        }
        if worker.watch.changed() {
            worker.next_scan = worker
                .next_scan
                .min(Instant::now() + Duration::from_millis(700));
        }
        if Instant::now() >= worker.next_scan && worker.sync().is_err() {
            worker.status(local_error());
        }
    }
    worker.cancel();
}

impl Worker {
    fn open(profile: &Path, port: Port, runtime: Handle) -> Result<Self> {
        Ok(Self {
            port,
            store: Store::open(profile)?,
            keys: Keys::new(profile),
            watch: Watch::default(),
            posters: Cache::new(profile),
            poster_pauses: HashMap::new(),
            sidecars: sidecar::Index::default(),
            failed_covers: HashSet::new(),
            shown: HashSet::new(),
            queue: Vec::new(),
            queue_stats: Default::default(),
            retries: None,
            auto: Default::default(),
            data: Snapshot::default(),
            runtime,
            client: None,
            jobs: VecDeque::new(),
            generation: 0,
            active: None,
            lookup: None,
            next_scan: Instant::now(),
            matched: 0,
            reviewed: 0,
            skipped: 0,
            published: false,
        })
    }

    fn send(&self, event: Event) {
        let _ = self.port.events.send(event);
    }
    fn status(&self, s: impl Into<String>) {
        self.send(Event::Status(s.into()));
    }

    fn report(&self, stage: &'static str) {
        media::snapshot(self.data.provider.tag(), stage, || {
            let mut counts = media::Counts {
                downloads: self.data.downloads,
                automatic: self.data.automatic && self.data.provider != Provider::Local,
                linked_posters_enabled: self.data.allow_linked_posters(),
                folders: self.data.folders.len(),
                queue: self.queue_stats,
                files: self.store.file_stats,
                cards: self.data.cards.len(),
                ..Default::default()
            };
            for card in &self.data.cards {
                counts.private += usize::from(card.private);
                counts.unavailable += usize::from(!card.files.iter().any(|f| f.available));
                if let Some(movie) = &card.movie {
                    counts.with_description += usize::from(movie.has_description());
                    counts.wiki_with_kp_id += usize::from(provider::linked_kp_url(movie).is_some());
                    if self.shown.contains(&movie.poster_url) {
                        counts.cached_covers += 1;
                        continue;
                    }
                    if card.can_download_poster() {
                        counts.retryable_covers += 1;
                    }
                    if card.poster_provider().is_some() {
                        continue;
                    }
                }
                counts.no_cover_link += 1;
            }
            counts
        });
    }

    fn sync(&mut self) -> Result<()> {
        let result = self.sync_files();
        if result.is_ok() {
            self.report("sync");
        } else {
            media::operation("local", "sync", "failed");
        }
        result
    }

    fn sync_files(&mut self) -> Result<()> {
        self.next_scan = Instant::now() + Duration::from_secs(60);
        self.store.sync(&self.queue)?;
        let data = self.store.snapshot()?;
        self.refresh_attempts(&data)?;
        self.sidecars.refresh(&data.cards);
        self.failed_covers.clear();
        self.publish_snapshot(data)?;
        if self.store.pending() {
            self.next_scan = Instant::now() + Duration::from_secs(2);
        }
        Ok(())
    }

    fn publish(&mut self) -> Result<()> {
        self.publish_snapshot(self.store.snapshot()?)
    }

    fn publish_snapshot(&mut self, mut data: Snapshot) -> Result<()> {
        let linked = data.allow_linked_posters();
        for card in &mut data.cards {
            self.attach_local_data(card, linked);
            card.lookup_note = self.auto.note(card).into();
        }
        data.tmdb_key = self.keys.load(Provider::Tmdb).ok().flatten().is_some();
        data.kp_key = self.keys.load(Provider::Kinopoisk).ok().flatten().is_some();
        if self.published && self.data == data {
            return Ok(());
        }
        self.published = true;
        self.watch.update(&data);
        self.send(Event::Snapshot(data.clone()));
        for movie in data.cards.iter().filter_map(|c| c.movie.as_ref()) {
            let url = &movie.poster_url;
            if !url.is_empty()
                && !self.shown.contains(url)
                && let Some(path) = self.posters.get(url)
            {
                self.shown.insert(url.clone());
                self.send(Event::Poster(url.clone(), path));
            }
        }
        self.data = data;
        Ok(())
    }

    fn cancel(&mut self) {
        if self.active.is_some() || !self.jobs.is_empty() {
            media::operation(self.data.provider.tag(), "queue", "cancelled");
        }
        self.retries = None;
        if self.auto.running {
            self.auto.dirty = true;
            self.auto.running = false;
        }
        self.generation = self.generation.wrapping_add(1);
        self.jobs.clear();
        self.lookup = None;
        if let Some(task) = self.active.take() {
            task.abort();
        }
        self.reviewed = 0;
        self.skipped = 0;
        self.matched = 0;
    }

    fn dispatch(&mut self, request: Request) {
        if let Request::Report = request {
            self.report("recording");
            return;
        }
        let busy = !matches!(request, Request::Queue(_) | Request::Finished(..));
        if busy {
            self.send(Event::Busy(true));
        }
        if let Err(err) = self.request(request) {
            media::operation(self.data.provider.tag(), "command", "failed");
            // Do not surface raw database, network, or filesystem diagnostics.
            self.status(
                if err.is::<rusqlite::Error>()
                    || err.is::<std::io::Error>()
                    || err.is::<serde_json::Error>()
                {
                    local_error().to_owned()
                } else {
                    err.to_string()
                },
            );
        }
        self.schedule();
        if self.active.is_none() {
            self.send(Event::Busy(false));
        }
    }

    fn schedule(&mut self) {
        while self.active.is_none() {
            let Some(job) = self.jobs.pop_front() else {
                break;
            };
            if let Job::Poster(poster) = &job
                && let Some((id, revision)) = poster.retry
                && self.saved_poster(id, revision).ok()
                    != Some((poster.provider, poster.url.as_str()))
            {
                media::poster(poster.provider.tag(), "retry", "stale", None);
                self.poster_finished(Some(changed()));
                continue;
            }
            if let Job::Search(query) = &job
                && !self.current_query(query)
            {
                if let Some(ticket) = query.ticket {
                    self.send(Event::Results {
                        ticket,
                        card: query.id,
                        revision: query.revision,
                        provider: query.provider,
                        result: Err(changed().into()),
                    });
                }
                continue;
            }
            if self.client.is_none() {
                let _guard = self.runtime.enter();
                self.client = Client::new().ok().map(Arc::new);
            }
            let client = self.client.clone();
            let key = match &job {
                Job::Check(_, s) if !s.is_empty() => s.clone(),
                Job::Check(p, _) | Job::Search(Query { provider: p, .. }) => {
                    self.keys.load(*p).ok().flatten().unwrap_or_default()
                }
                Job::Poster(..) => String::new(),
            };
            let input = self.port.input.clone();
            let generation = self.generation;
            let automatic = self.auto.running;
            self.active = Some(self.runtime.spawn(async move {
                let unavailable =
                    || text("Сетевой клиент недоступен", "Network client unavailable").to_owned();
                let response = match job {
                    Job::Search(query) => {
                        media::lookup(
                            query.provider.tag(),
                            if automatic {
                                "automatic"
                            } else if query.ticket.is_some() {
                                "manual"
                            } else {
                                "batch"
                            },
                            "started",
                            None,
                        );
                        let result = match client {
                            Some(c) => {
                                c.search(query.provider, &key, &query.title, query.year)
                                    .await
                            }
                            None => Err(unavailable().into()),
                        };
                        Response::Search(query, result)
                    }
                    Job::Check(p, _) => Response::Check(match client {
                        Some(c) => c.check(p, &key).await,
                        None => Err(unavailable()),
                    }),
                    Job::Poster(poster) => {
                        media::poster(
                            poster.provider.tag(),
                            if automatic {
                                "automatic"
                            } else if poster.retry.is_some() {
                                "retry"
                            } else {
                                "download"
                            },
                            "started",
                            None,
                        );
                        let bytes = match client {
                            Some(c) => c.poster(poster.provider, &poster.url).await,
                            None => Err(unavailable().into()),
                        };
                        Response::Poster(poster, bytes)
                    }
                };
                let _ = input.send(Request::Finished(generation, response));
            }));
        }
        self.finish_auto();
    }

    fn current_query(&self, query: &Query) -> bool {
        self.data.cards.iter().any(|c| {
            c.id == query.id
                && c.revision == query.revision
                && c.eligible(query.single, query.provider)
        }) && self.store.still_present(query.id).unwrap_or(false)
    }

    fn posters_paused(&self, source: Provider) -> bool {
        self.poster_pauses
            .get(&source)
            .is_some_and(|(start, delay)| start.elapsed() < *delay)
    }

    fn artwork(&mut self, movie: &Movie) {
        let url = &movie.poster_url;
        if !provider::allowed_poster(movie.provider, url) {
            media::poster(
                movie.provider.tag(),
                "link",
                if url.is_empty() {
                    "missing"
                } else {
                    "rejected"
                },
                None,
            );
            return;
        }
        if self.shown.contains(url) {
            media::poster(movie.provider.tag(), "cache", "already_shown", None);
            return;
        }
        if let Some(path) = self.posters.get(url) {
            media::poster(movie.provider.tag(), "cache", "hit", None);
            self.shown.insert(url.clone());
            self.send(Event::Poster(url.clone(), path));
        } else if !self.posters_paused(movie.provider) {
            let job = Job::Poster(Poster {
                provider: movie.provider,
                url: url.clone(),
                retry: None,
            });
            if self.lookup.is_some() {
                self.jobs.push_back(job);
            } else {
                self.jobs.push_front(job);
            }
        }
    }

    fn saved_poster(&self, id: i64, revision: i64) -> Result<(Provider, &str)> {
        let card = self
            .data
            .cards
            .iter()
            .find(|c| c.id == id && c.revision == revision);
        let Some(card) = card.filter(|c| {
            if self.auto.running || self.retries.is_some() {
                self.data.provider != Provider::Local && c.can_download_poster()
            } else {
                c.can_retry_poster(self.data.provider)
            }
        }) else {
            anyhow::bail!(changed());
        };
        ensure!(self.store.still_present(id)?, changed());
        card.poster_provider()
            .zip(card.movie.as_ref().map(|m| m.poster_url.as_str()))
            .ok_or_else(|| anyhow::anyhow!(changed()))
    }

    fn retry_poster(&mut self, card: i64, revision: i64) -> Result<()> {
        ensure!(
            self.active.is_none() && self.jobs.is_empty(),
            text(
                "Дождитесь окончания загрузки",
                "Wait for the current download to finish"
            )
        );
        let (provider, url) = self.saved_poster(card, revision)?;
        ensure!(
            !self.posters_paused(provider),
            text(
                "Сервис постеров попросил подождать. Повторите позже.",
                "The poster service requested a pause. Try again later.",
            )
        );
        let url = url.to_owned();
        // The UI only offers this after the local thumbnail was missing
        // or could not be decoded. A bad PNG can still have a valid header.
        self.jobs.push_back(Job::Poster(Poster {
            provider,
            url,
            retry: Some((card, revision)),
        }));
        self.status(text("Загружаем постер…", "Loading poster…"));
        Ok(())
    }

    fn receive(&mut self, response: Response) -> Result<()> {
        match response {
            Response::Check(result) => {
                self.status(result.err().unwrap_or_else(|| {
                    text("Подключение работает", "Connection successful").into()
                }))
            }
            Response::Poster(poster, result) => {
                let result = result.map_err(|error| {
                    if let Some(delay) = error.pause {
                        // A CDN quota concerns that service's images only.
                        // Preserve text searches and independent providers.
                        self.jobs.retain(
                            |job| !matches!(job, Job::Poster(p) if p.provider == poster.provider),
                        );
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
                    && self.saved_poster(id, revision).ok()
                        != Some((poster.provider, poster.url.as_str()))
                {
                    media::poster(poster.provider.tag(), "retry", "stale", None);
                    if self.retries.is_some() {
                        self.poster_finished(Some(changed()));
                        return Ok(());
                    }
                    anyhow::bail!(changed());
                }
                let saved = result
                    .inspect_err(|_| {
                        media::poster(poster.provider.tag(), "download", "failed", None)
                    })
                    .and_then(|bytes| {
                        self.posters.put(&poster.url, &bytes).map_err(|err| {
                            let code = match err.downcast_ref::<image::ImageError>() {
                                Some(image::ImageError::Limits(_)) => "image_too_large",
                                Some(
                                    image::ImageError::Decoding(_)
                                    | image::ImageError::Unsupported(_),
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
                    self.remember(id, poster.provider, true, reason)?;
                }
                match saved {
                    Ok(path) => {
                        media::poster(poster.provider.tag(), "cache", "saved", None);
                        self.shown.insert(poster.url.clone());
                        self.send(Event::Poster(poster.url, path));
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
            }
            Response::Search(mut query, result) => {
                let id = query.id;
                let revision = query.revision;
                let valid = self.current_query(&query);
                let code = match &result {
                    _ if !valid => "stale",
                    Err(provider::SearchError::Item(_)) => "item_error",
                    Err(_) => "failed",
                    Ok(items) if items.is_empty() => "empty",
                    Ok(items) if items.iter().all(|m| m.poster_url.is_empty()) => "no_cover_link",
                    Ok(_) => "results",
                };
                media::lookup(query.provider.tag(), "result", code, None);
                if let Some(ticket) = query.ticket {
                    let result = if valid {
                        result.map_err(provider::SearchError::into_message)
                    } else {
                        Err(changed().into())
                    };
                    self.send(Event::Results {
                        ticket,
                        card: id,
                        revision,
                        provider: query.provider,
                        result: result.clone(),
                    });
                    if let Ok(movies) = result {
                        for m in movies.iter().rev() {
                            self.artwork(m);
                        }
                    }
                } else if valid {
                    if (matches!(&result, Ok(m) if provider::no_candidate(m, &query.title, query.year))
                        || matches!(&result, Err(provider::SearchError::Item(_))))
                        && let Some(title) = query.alternative.take()
                    {
                        media::lookup(query.provider.tag(), "alternative", "started", None);
                        query.title = title;
                        self.jobs.push_front(Job::Search(query));
                        return Ok(());
                    }
                    self.reviewed += 1;
                    let movies = match result {
                        Err(provider::SearchError::Item(_)) => {
                            self.skipped += 1;
                            self.remember(id, query.provider, false, AttemptReason::ItemError)?;
                            self.publish()?;
                            self.batch_status();
                            return Ok(());
                        }
                        Err(provider::SearchError::Service(error)) => {
                            // Stop calls to this API without losing independent images.
                            self.jobs.retain(
                                |job| matches!(job, Job::Poster(p) if p.provider != query.provider),
                            );
                            self.remember(id, query.provider, false, AttemptReason::Unavailable)?;
                            self.publish()?;
                            self.status(error);
                            return Ok(());
                        }
                        Ok(movies) => movies,
                    };
                    let matched = provider::confident(&movies, &query.title, query.year);
                    if let Some(index) = matched
                        && self.can_apply(&query, &movies[index])
                        && self.store.apply(id, revision, &movies[index], false)?
                    {
                        self.matched += usize::from(movies[index].has_description());
                        media::lookup(query.provider.tag(), "match", "saved", None);
                        let reason = if movies[index].has_description() {
                            AttemptReason::Saved
                        } else {
                            AttemptReason::NoDescription
                        };
                        self.remember(id, query.provider, false, reason)?;
                        self.publish()?;
                        self.saved_artwork(id, &movies[index]);
                    } else {
                        let (reason, code) = if movies.is_empty() {
                            (AttemptReason::Empty, "empty")
                        } else if matched.is_some_and(|i| !movies[i].has_description()) {
                            (AttemptReason::NoDescription, "no_description")
                        } else {
                            (AttemptReason::Uncertain, "uncertain")
                        };
                        media::lookup(query.provider.tag(), "match", code, None);
                        self.remember(id, query.provider, false, reason)?;
                        self.publish()?;
                    }
                    self.batch_status();
                }
            }
        }
        Ok(())
    }

    fn batch_status(&self) {
        let with_description = self
            .data
            .cards
            .iter()
            .filter(|c| c.movie.as_ref().is_some_and(Movie::has_description))
            .count();
        let mut status = crate::tr_format!(
            "Проверено — {}. Новых описаний — {}. Всего с описанием — {} из {}.",
            "Checked {}. New descriptions: {}. With descriptions: {} of {}.",
            self.reviewed,
            self.matched,
            with_description,
            self.data.cards.len()
        );
        if self.skipped != 0 {
            status.push_str(&crate::tr_format!(
                " Ошибок поиска — {}.",
                " Lookup errors: {}.",
                self.skipped
            ));
        }
        self.status(status);
    }

    fn request(&mut self, request: Request) -> Result<()> {
        match request {
            Request::Queue(items) => {
                self.queue_stats = queue::stats(&items);
                let (queue, roots) = queue::expand(&items);
                self.store.private_roots(&roots);
                self.queue = queue;
                self.sync()?;
            }
            Request::Opened => {
                media::operation(self.data.provider.tag(), "open", "started");
                self.store.opened()?;
                self.sync()?;
            }
            Request::Sync { failed_posters } => {
                media::operation(self.data.provider.tag(), "sync", "manual");
                self.sync()?;
                // Only an explicit rescan can retry previously inconclusive
                // matches, never a watch notification or a repeat visit.
                if self.data.automatic && self.data.provider != Provider::Local {
                    // A PNG header may be valid even when decoding failed.
                    // Only remove cache markers. The new snapshot supplies
                    // and authorizes every URL sent to the network.
                    for key in failed_posters {
                        self.shown.remove(&key);
                    }
                    self.auto.rescan = true;
                    self.auto.stopped.clear();
                }
                self.status(crate::tr_format!(
                    "Сверка завершена. Фильмов — {}",
                    "Scan complete. Movies — {}",
                    self.data.cards.len()
                ));
                if !self.data.automatic && self.data.provider != Provider::Local {
                    self.send(Event::Scanned);
                }
            }
            Request::AddFolder(path, recursive) => {
                self.store.add_folder(&path, recursive)?;
                self.sync()?;
                self.status(text("Папка подключена", "Folder added"));
            }
            Request::DetachFolder(id) => {
                self.cancel();
                self.store.detach_folder(id)?;
                self.sync()?;
                self.status(text(
                    "Папка отключена. Файлы остались на диске.",
                    "Folder disconnected. Files stay on disk.",
                ));
            }
            Request::Downloads(enable) => {
                self.cancel();
                self.store.downloads(enable)?;
                self.sync()?;
                self.status("");
            }
            Request::Configure {
                provider,
                automatic,
                wiki_posters,
            } => {
                self.cancel();
                self.store.configure(provider, automatic, wiki_posters)?;
                self.auto = Default::default();
                let data = self.store.snapshot()?;
                self.refresh_attempts(&data)?;
                media::operation(provider.tag(), "source", "selected");
                self.publish_snapshot(data)?;
                self.status(text(
                    "Источник для новых запросов сохранён",
                    "Provider saved for future requests",
                ));
            }
            Request::SaveKey(provider, key) => {
                self.cancel();
                self.keys.save(provider, &key)?;
                self.store.reset_search_failures(provider)?;
                let data = self.store.snapshot()?;
                if provider == data.provider {
                    self.refresh_attempts(&data)?;
                }
                self.publish_snapshot(data)?;
                self.status(text("Ключ сохранён", "Key saved"));
            }
            Request::RemoveKey(provider) => {
                self.cancel();
                self.keys.remove(provider)?;
                self.publish()?;
                self.status(text("Ключ удалён", "Key removed"));
            }
            Request::Clear => {
                self.cancel();
                self.store.clear()?;
                self.auto = Default::default();
                self.shown.clear();
                self.sidecars = sidecar::Index::default();
                self.failed_covers.clear();
                self.publish()?;
                self.posters.clear()?;
                self.status(text("Медиатека очищена", "Library cleared"));
            }
            Request::CheckKey(provider, key) => {
                self.cancel();
                self.jobs.push_back(Job::Check(provider, key));
                self.status(text("Проверяем подключение…", "Checking connection…"));
            }
            Request::Metadata {
                provider,
                targets,
                single,
                posters,
            } => {
                self.cancel();
                self.send(Event::BatchStarted);
                ensure!(
                    provider != Provider::Local && provider == self.data.provider,
                    text("Выберите источник данных", "Select a metadata provider")
                );
                if !posters.is_empty() {
                    self.add_posters(posters);
                }
                let approved = targets.into_iter().collect::<HashSet<_>>();
                for card in &self.data.cards {
                    if approved.contains(&(card.id, card.revision))
                        && card.eligible(single, provider)
                    {
                        self.jobs
                            .push_back(Job::Search(Query::catalog(card, provider, single)));
                    }
                }
                media::lookup(
                    provider.tag(),
                    "batch",
                    if self.jobs.is_empty() {
                        "no_eligible"
                    } else {
                        "confirmed"
                    },
                    None,
                );
                self.status(if self.jobs.is_empty() {
                    text("Нет подходящих фильмов", "No eligible movies")
                } else {
                    text("Поиск описаний…", "Looking up descriptions…")
                });
            }
            Request::RetryPoster { card, revision } => self.retry_poster(card, revision)?,
            Request::RetryPosters { targets } => self.retry_posters(targets)?,
            Request::Report => self.report("recording"),
            Request::ResetPoster { card, revision } => {
                self.cancel();
                ensure!(self.store.reset_poster(card, revision)?, changed());
                self.publish()?;
                self.status(text("Выбор обложки сброшен", "Cover selection reset"));
            }
            Request::SetPoster {
                card,
                revision,
                path,
            } => self.select_local_cover(card, revision, &path)?,
            Request::UsePoster {
                ticket,
                card,
                revision,
                movie,
            } => self.use_candidate_cover(ticket, card, revision, &movie)?,
            Request::Lookup {
                card,
                revision,
                title,
                year,
                providers,
                ticket,
            } => {
                self.cancel();
                self.lookup = Some(ticket);
                for provider in providers {
                    self.jobs.push_back(Job::Search(Query {
                        id: card,
                        revision,
                        title: title.clone(),
                        alternative: None,
                        year,
                        provider,
                        ticket: Some(ticket),
                        single: true,
                    }));
                }
                self.status("");
            }
            Request::Apply {
                card,
                revision,
                movie,
            } => {
                self.cancel();
                ensure!(self.store.apply(card, revision, &movie, true)?, changed());
                self.publish()?;
                self.saved_artwork(card, &movie);
                self.status(text(
                    "Выбор сохранён для этого фильма",
                    "Selection saved for this movie",
                ));
            }
            Request::Finished(epoch, reply) if epoch == self.generation => {
                self.active = None;
                self.receive(reply)?;
            }
            Request::CancelBatch if self.lookup.is_none() => {
                self.cancel();
                // Do not immediately resubmit the same jobs on the next
                // folder refresh. Movies arriving later still get a lookup.
                self.auto
                    .stopped
                    .extend(self.data.cards.iter().map(|c| c.id));
                self.status(text("Поиск остановлен", "Lookup stopped"));
            }
            Request::CancelLookup(ticket) if self.lookup == Some(ticket) => self.cancel(),
            Request::CancelLookup(_)
            | Request::CancelBatch
            | Request::Finished(..)
            | Request::Stop => (),
        }
        Ok(())
    }
}
