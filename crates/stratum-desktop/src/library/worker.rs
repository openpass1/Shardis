//! Serial owner of the catalog database. External I/O never runs in the Slint
//! event loop or in the scheduler. Manual and automatic lookups share a queue.
mod automatic;
mod lanes;
mod local;
mod manual;
mod posters;
mod recovery;
mod results;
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
use tokio::runtime::Handle;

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
    alternatives: VecDeque<String>,
    titles: Vec<String>,
    by_id: bool,
    ratings_only: bool,
    uncertain: bool,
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
    replacement: Option<Box<Movie>>,
    trace: Option<media::Trace>,
}

pub(super) enum Response {
    Check(Result<Option<String>, String>),
    Search(Query, Result<Vec<Movie>, provider::SearchError>),
    SearchThenPause(Query, Vec<Movie>, Duration, bool),
    Partial(Query, Vec<Movie>),
    Poster(Poster, Result<Vec<u8>, provider::PosterError>),
    Prepared(Poster, Result<super::posters::Prepared>),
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
    active: Option<lanes::Flight>,
    picture: Option<lanes::Flight>,
    manual: manual::History,
    poster_notes: HashMap<i64, String>,
    tried_images: HashSet<(i64, String)>,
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
        if worker.resume_due(automatic::now()).is_err() {
            worker.status(local_error());
        }
        if worker.prepare_auto() {
            worker.schedule();
            if worker.idle() {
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
            picture: None,
            manual: Default::default(),
            poster_notes: HashMap::new(),
            tried_images: HashSet::new(),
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
        self.refresh_attempts()?;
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

    // A provider reply changes one card, not the configured folders,
    // copy list or provider keys. Only merges require another full snapshot.
    fn publish_card(&mut self, id: i64) -> Result<()> {
        let Some(index) = self.data.cards.iter().position(|c| c.id == id) else {
            return self.publish();
        };
        let Some(mut card) = self.store.card(id)? else {
            return self.publish();
        };
        self.attach_local_data(&mut card, self.data.allow_linked_posters());
        card.lookup_note = self.auto.note(&card, self.data.provider).into();
        card.poster_note = self.poster_notes.get(&id).cloned().unwrap_or_default();
        let old = &self.data.cards[index];
        if &card == old {
            return Ok(());
        }
        let before = old.revision;
        if card.revision != before {
            self.advanced(id, before, card.revision);
            self.manual.advance(id, before, card.revision);
        }
        let cached = card.movie.as_ref().and_then(|m| {
            if m.poster_url.is_empty() || self.shown.contains(&m.poster_url) {
                return None;
            }
            self.posters
                .get(&m.poster_url)
                .map(|p| (m.poster_url.clone(), p))
        });
        self.data.cards[index] = card.clone();
        self.send(Event::Cards(vec![card]));
        if let Some((url, path)) = cached {
            self.shown.insert(url.clone());
            self.send(Event::Poster(url, path, media::Trace::new(id)));
        }
        Ok(())
    }

    fn publish_snapshot(&mut self, mut data: Snapshot) -> Result<()> {
        let saved_key = |p| self.keys.load(p).ok().flatten().is_some();
        data.tmdb_key = saved_key(Provider::Tmdb);
        data.kp_key = saved_key(Provider::Kinopoisk);
        data.poiskkino_key = saved_key(Provider::Poiskkino);
        data.fanart_key = saved_key(Provider::Fanart);
        let linked = data.allow_linked_posters();
        for card in &mut data.cards {
            self.attach_local_data(card, linked);
            card.lookup_note = self.auto.note(card, data.provider).into();
            card.poster_note = self.poster_notes.get(&card.id).cloned().unwrap_or_default();
        }
        if let Some((id, revision, private)) = self.manual.target
            && !data.cards.iter().any(|c| {
                c.id == id
                    && c.revision == revision
                    && c.private == private
                    && c.files.iter().any(|f| f.available)
            })
        {
            self.cancel();
            self.send(Event::Busy(false));
        }
        if self.published && self.data == data {
            return Ok(());
        }
        self.published = true;
        self.watch.update(&data);
        self.send(Event::Snapshot(data.clone()));
        for card in &data.cards {
            let Some(movie) = &card.movie else { continue };
            let url = &movie.poster_url;
            if !url.is_empty()
                && !self.shown.contains(url)
                && let Some(path) = self.posters.get(url)
            {
                self.shown.insert(url.clone());
                self.send(Event::Poster(url.clone(), path, media::Trace::new(card.id)));
            }
        }
        self.data = data;
        Ok(())
    }

    fn cancel(&mut self) {
        if !self.idle() || !self.jobs.is_empty() {
            media::operation(self.data.provider.tag(), "queue", "cancelled");
            self.report("cancelled");
        }
        self.retries = None;
        if self.auto.running {
            self.auto.dirty = true;
            self.auto.running = false;
        }
        self.generation = self.generation.wrapping_add(1);
        self.jobs.clear();
        self.lookup = None;
        self.cancel_lanes();
        self.manual.target = None;
        self.manual.traces.clear();
        self.manual.pending.clear();
        self.auto.reviewed.clear();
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
        if self.idle() {
            self.send(Event::Busy(false));
        }
    }

    fn current_query(&self, query: &Query) -> bool {
        self.data.cards.iter().any(|c| {
            c.id == query.id
                && c.revision == query.revision
                && (if let Some(ticket) = query.ticket {
                    self.lookup == Some(ticket)
                        && self.manual.target == Some((c.id, c.revision, c.private))
                } else {
                    !c.private
                })
                && (if query.ratings_only {
                    self.rating_source(c) == Some(query.provider)
                } else {
                    (c.eligible(query.single, self.data.provider)
                        && (query.single
                            || self.data.provider != Provider::Mixed
                            || c.can_supplement(query.provider)))
                        || self.continuing(c, query.provider)
                        || self.recovery_allowed(c, query.provider)
                })
                && (query.single || self.data.includes(query.provider))
                && (!query.by_id
                    || c.movie
                        .as_ref()
                        .is_some_and(|m| m.direct_lookup(query.provider)))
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
        if self.downloading(url) {
            media::poster(movie.provider.tag(), "queue", "in_flight", None);
            return;
        }
        if self.shown.contains(url) {
            media::poster(movie.provider.tag(), "cache", "already_shown", None);
            return;
        }
        if let Some(path) = self.posters.get(url) {
            media::poster(movie.provider.tag(), "cache", "hit", None);
            self.shown.insert(url.clone());
            self.send(Event::Poster(url.clone(), path, media::Trace::current()));
        } else if !self.posters_paused(movie.provider) {
            let job = Job::Poster(Poster {
                provider: movie.provider,
                url: url.clone(),
                replacement: None,
                trace: Some(media::Trace::current()),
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
            self.idle() && self.jobs.is_empty(),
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
            replacement: None,
            trace: None,
            retry: Some((card, revision)),
        }));
        self.status(text("Загружаем постер…", "Loading poster…"));
        Ok(())
    }

    fn receive(&mut self, response: Response) -> Result<()> {
        match response {
            Response::Check(result) => self.status(match result {
                Ok(None) => text("Подключение работает", "Connection successful").into(),
                Ok(Some(note)) | Err(note) => note,
            }),
            Response::Poster(poster, result) => {
                self.receive_poster(poster, result.map(|bytes| Cache::prepare(&bytes)))?
            }
            Response::Prepared(poster, result) => self.receive_poster(poster, Ok(result))?,
            Response::Search(query, result) => self.search_result(query, result, false)?,
            Response::Partial(query, movies) => self.search_result(query, Ok(movies), true)?,
            Response::SearchThenPause(query, movies, delay, resume) => {
                self.pause(query.provider, delay)?;
                self.search_result(query, Ok(movies), resume)?;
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
        if let Some(wait) = self.wait_status() {
            status.push(' ');
            status.push_str(&wait);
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
                self.sidecars.invalidate_names();
                self.sync()?;
                // Explicit scans retry broken thumbnails, but keep recent
                // negative title results and server-requested pauses.
                if self.data.automatic && self.data.provider != Provider::Local {
                    // A PNG header may be valid even when decoding failed.
                    // Only remove cache markers. The new snapshot supplies
                    // and authorizes every URL sent to the network.
                    for key in failed_posters {
                        self.shown.remove(&key);
                    }
                    self.tried_images.clear();
                    self.auto.rescan = true;
                    self.auto.stopped.clear();
                }
                let mut status = crate::tr_format!(
                    "Проверены файлы. Фильмов — {}.",
                    "Files checked. Movies — {}.",
                    self.data.cards.len()
                );
                if let Some(wait) = self.wait_status() {
                    status.push(' ');
                    status.push_str(&wait);
                }
                self.status(status);
                if !self.data.automatic && self.data.provider != Provider::Local {
                    let lookups = self
                        .data
                        .cards
                        .iter()
                        .filter(|card| self.plan(card, true).is_some())
                        .map(|card| (card.id, card.revision))
                        .collect();
                    self.send(Event::Scanned { lookups });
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
                self.manual = Default::default();
                self.auto = Default::default();
                self.tried_images.clear();
                let data = self.store.snapshot()?;
                self.refresh_attempts()?;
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
                self.manual = Default::default();
                self.store.reset_search_failures(provider)?;
                let data = self.store.snapshot()?;
                if provider == data.provider || data.provider == Provider::Mixed {
                    self.refresh_attempts()?;
                }
                self.publish_snapshot(data)?;
                self.status(text("Ключ сохранён", "Key saved"));
            }
            Request::RemoveKey(provider) => {
                self.cancel();
                self.keys.remove(provider)?;
                self.manual = Default::default();
                self.refresh_attempts()?;
                self.publish()?;
                self.status(text("Ключ удалён", "Key removed"));
            }
            Request::Clear => {
                self.cancel();
                self.poster_notes.clear();
                self.tried_images.clear();
                self.manual = Default::default();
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
                    !matches!(provider, Provider::Local | Provider::Fanart)
                        && provider == self.data.provider,
                    text("Выберите источник данных", "Select a metadata provider")
                );
                if !posters.is_empty() {
                    self.add_posters(posters);
                }
                let approved = targets.into_iter().collect::<HashSet<_>>();
                for card in &self.data.cards {
                    if !approved.contains(&(card.id, card.revision)) {
                        continue;
                    }
                    let query = if single
                        && provider != Provider::Mixed
                        && card.eligible(true, provider)
                        && !self.blocked(provider)
                    {
                        Some(Query::catalog(card, provider, true))
                    } else {
                        self.plan(card, true)
                    };
                    if let Some(query) = query {
                        self.jobs.push_back(Job::Search(query));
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
                if self.jobs.is_empty() {
                    self.status(self.wait_status().unwrap_or_else(|| {
                        text(
                            "Нет новых данных для поиска. Предыдущие результаты сохранены.",
                            "No new lookups. Previous results are cached.",
                        )
                        .into()
                    }));
                } else {
                    self.status(text("Поиск описаний…", "Looking up descriptions…"));
                }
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
                mixed,
                private_consent,
                card,
                revision,
                title,
                year,
                providers,
                ticket,
            } => {
                self.cancel();
                let Some(row) = self.data.cards.iter().find(|c| {
                    c.id == card
                        && c.revision == revision
                        && (!c.private || private_consent)
                        && c.files.iter().any(|f| f.available)
                }) else {
                    for provider in providers {
                        self.send(Event::Results {
                            ticket,
                            card,
                            revision,
                            provider,
                            result: Err(changed().into()),
                        });
                    }
                    return Ok(());
                };
                self.manual.target = Some((card, revision, row.private));
                self.lookup = Some(ticket);
                let mut unique = HashSet::new();
                for provider in providers {
                    if !unique.insert(provider)
                        || matches!(
                            provider,
                            Provider::Mixed | Provider::Local | Provider::Fanart
                        )
                    {
                        continue;
                    }
                    self.manual_search(Query {
                        id: card,
                        revision,
                        title: title.clone(),
                        alternatives: if mixed {
                            super::scan::lookup_queries(&title, year)
                                .into_iter()
                                .filter(|s| s != &title && provider::valid_title(s))
                                .take(2)
                                .collect()
                        } else {
                            VecDeque::new()
                        },
                        titles: Vec::new(),
                        by_id: false,
                        ratings_only: false,
                        uncertain: false,
                        year,
                        provider,
                        ticket: Some(ticket),
                        single: true,
                    })?;
                }
                self.status("");
            }
            Request::Apply {
                card,
                revision,
                movie,
            } => {
                let trace = self.manual.choice(card, &movie);
                self.cancel();
                let decoded = self.selected_cover(card, &movie);
                ensure!(
                    self.store
                        .apply_selected(card, revision, &movie, decoded.as_deref())?,
                    changed()
                );
                trace.run(|| media::lookup(movie.provider.tag(), "selection", "applied", None));
                self.poster_notes.remove(&card);
                self.publish()?;
                self.report("selection");
                trace.run(|| self.saved_artwork(card, &movie));
                self.status(text(
                    "Выбор сохранён для этого фильма",
                    "Selection saved for this movie",
                ));
            }
            Request::Finished(epoch, reply) if epoch == self.generation => {
                self.finished(reply)?;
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
