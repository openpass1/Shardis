//! Serial owner of the catalog database. External I/O never runs in the Slint
//! event loop or in the scheduler. No automatic scans enqueue web requests.
mod local;
#[cfg(test)]
mod tests;

use std::{
    collections::{HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, mpsc::RecvTimeoutError},
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use tokio::{runtime::Handle, task::JoinHandle};

use super::{
    Event, Movie, Port, Provider, QueueFile, Request, Snapshot,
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
    Search(Query, Result<Vec<Movie>, String>),
    Poster(Poster, Result<Vec<u8>, String>),
}

struct Worker {
    port: Port,
    store: Store,
    keys: Keys,
    watch: Watch,
    posters: Cache,
    sidecars: sidecar::Index,
    failed_covers: HashSet<String>,
    shown: HashSet<String>,
    queue: Vec<QueueFile>,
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
            sidecars: sidecar::Index::default(),
            failed_covers: HashSet::new(),
            shown: HashSet::new(),
            queue: Vec::new(),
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
            published: false,
        })
    }

    fn send(&self, event: Event) {
        let _ = self.port.events.send(event);
    }
    fn status(&self, s: impl Into<String>) {
        self.send(Event::Status(s.into()));
    }

    fn sync(&mut self) -> Result<()> {
        self.next_scan = Instant::now() + Duration::from_secs(60);
        self.store.sync(&self.queue)?;
        let data = self.store.snapshot()?;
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
        for card in &mut data.cards {
            self.attach_local_data(card);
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
        self.generation = self.generation.wrapping_add(1);
        self.jobs.clear();
        self.lookup = None;
        if let Some(task) = self.active.take() {
            task.abort();
        }
        self.reviewed = 0;
        self.matched = 0;
    }

    fn dispatch(&mut self, request: Request) {
        let busy = !matches!(request, Request::Queue(_) | Request::Finished(..));
        if busy {
            self.send(Event::Busy(true));
        }
        if let Err(err) = self.request(request) {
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
            if let Job::Search(query) = &job {
                let current = self.data.cards.iter().find(|c| c.id == query.id);
                if !current.is_some_and(|c| {
                    c.revision == query.revision && c.eligible(query.single, query.provider)
                }) || !self.store.still_present(query.id).unwrap_or(false)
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
            self.active = Some(self.runtime.spawn(async move {
                let unavailable =
                    || text("Сетевой клиент недоступен", "Network client unavailable").to_owned();
                let response = match job {
                    Job::Search(query) => {
                        let result = match client {
                            Some(c) => {
                                c.search(query.provider, &key, &query.title, query.year)
                                    .await
                            }
                            None => Err(unavailable()),
                        };
                        Response::Search(query, result)
                    }
                    Job::Check(p, _) => Response::Check(match client {
                        Some(c) => c.check(p, &key).await,
                        None => Err(unavailable()),
                    }),
                    Job::Poster(poster) => {
                        let bytes = match client {
                            Some(c) => c.poster(poster.provider, &poster.url).await,
                            None => Err(unavailable()),
                        };
                        Response::Poster(poster, bytes)
                    }
                };
                let _ = input.send(Request::Finished(generation, response));
            }));
        }
    }

    fn artwork(&mut self, movie: &Movie) {
        let url = &movie.poster_url;
        if !provider::allowed_poster(movie.provider, url) || self.shown.contains(url) {
            return;
        }
        if let Some(path) = self.posters.get(url) {
            self.shown.insert(url.clone());
            self.send(Event::Poster(url.clone(), path));
        } else {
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

    fn saved_poster(&self, id: i64, revision: i64) -> Result<&str> {
        let card = self
            .data
            .cards
            .iter()
            .find(|c| c.id == id && c.revision == revision);
        let Some(card) = card.filter(|c| c.can_retry_poster(self.data.provider)) else {
            anyhow::bail!(changed());
        };
        ensure!(self.store.still_present(id)?, changed());
        card.movie
            .as_ref()
            .map(|m| m.poster_url.as_str())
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
        let url = self.saved_poster(card, revision)?.to_owned();
        // The UI only offers this after the local thumbnail was missing
        // or could not be decoded. A bad PNG can still have a valid header.
        self.jobs.push_back(Job::Poster(Poster {
            provider: self.data.provider,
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
                if let Some((id, revision)) = poster.retry {
                    ensure!(self.saved_poster(id, revision)? == poster.url, changed());
                }
                let saved = result.and_then(|bytes| {
                    self.posters.put(&poster.url, &bytes).map_err(|_| {
                        text(
                            "Не удалось прочитать или сохранить постер",
                            "Could not read or save the poster",
                        )
                        .to_owned()
                    })
                });
                match saved {
                    Ok(path) => {
                        self.shown.insert(poster.url.clone());
                        self.send(Event::Poster(poster.url, path));
                        if poster.retry.is_some() {
                            self.status(text("Постер загружен", "Poster loaded"));
                        }
                    }
                    Err(message) if poster.retry.is_some() => self.status(message),
                    // A missing candidate thumbnail must not hide search
                    // results or overwrite the status of a batch.
                    Err(_) => (),
                }
            }
            Response::Search(query, result) => {
                let id = query.id;
                let revision = query.revision;
                let valid = self.data.cards.iter().any(|c| {
                    c.id == id && c.revision == revision && c.eligible(query.single, query.provider)
                }) && self.store.still_present(id).unwrap_or(false);
                if let Some(ticket) = query.ticket {
                    let result = if valid { result } else { Err(changed().into()) };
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
                    let movies = match result {
                        Err(error) => {
                            // In particular, never keep spending a rejected key or quota.
                            self.jobs.clear();
                            self.status(error);
                            return Ok(());
                        }
                        Ok(movies) => movies,
                    };
                    self.reviewed += 1;
                    if let Some(index) = provider::confident(&movies, &query.title, query.year)
                        && self.can_apply(&query, &movies[index])
                        && self.store.apply(id, revision, &movies[index], false)?
                    {
                        self.matched += usize::from(movies[index].has_description());
                        self.publish()?;
                        self.saved_artwork(id, &movies[index]);
                    }
                    self.status(crate::tr_format!(
                        "Обработано — {}. Найдено — {}. Остальные можно уточнить вручную.",
                        "Processed {}. Matched {}. You can refine the remaining titles manually.",
                        self.reviewed,
                        self.matched
                    ));
                }
            }
        }
        Ok(())
    }

    fn request(&mut self, request: Request) -> Result<()> {
        match request {
            Request::Queue(items) => {
                let (queue, roots) = queue::expand(&items);
                self.store.private_roots(&roots);
                self.queue = queue;
                self.sync()?;
            }
            Request::Opened => {
                self.store.opened()?;
                self.sync()?;
            }
            Request::Sync => {
                self.sync()?;
                self.status(crate::tr_format!(
                    "Сверка завершена. Фильмов — {}",
                    "Scan complete. Movies — {}",
                    self.data.cards.len()
                ));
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
            Request::Source(provider) => {
                self.cancel();
                self.store.source(provider)?;
                self.publish()?;
                self.status(text(
                    "Источник для новых запросов сохранён",
                    "Provider saved for future requests",
                ));
            }
            Request::SaveKey(provider, key) => {
                self.cancel();
                self.keys.save(provider, &key)?;
                self.publish()?;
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
            } => {
                self.cancel();
                self.send(Event::BatchStarted);
                ensure!(
                    provider != Provider::Local && provider == self.data.provider,
                    text("Выберите источник данных", "Select a metadata provider")
                );
                let approved = targets.into_iter().collect::<HashSet<_>>();
                for card in &self.data.cards {
                    if approved.contains(&(card.id, card.revision))
                        && card.eligible(single, provider)
                    {
                        self.jobs.push_back(Job::Search(Query {
                            id: card.id,
                            revision: card.revision,
                            provider,
                            title: card.title.clone(),
                            year: card.year,
                            ticket: None,
                            single,
                        }));
                    }
                }
                self.status(if self.jobs.is_empty() {
                    text("Нет подходящих фильмов", "No eligible movies")
                } else {
                    text("Поиск описаний…", "Looking up descriptions…")
                });
            }
            Request::RetryPoster { card, revision } => self.retry_poster(card, revision)?,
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
