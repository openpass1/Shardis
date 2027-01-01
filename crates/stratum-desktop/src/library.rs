//! A local video index, independent of torrent lifetime and the scheduler's database.
mod keys;
mod posters;
mod provider;
mod queue;
mod scan;
mod store;
mod ui;
mod watch;
mod worker;

pub(crate) use queue::Feed;

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
enum Provider {
    #[default]
    Local,
    Tmdb,
    Kinopoisk,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Movie {
    provider: Provider,
    id: String,
    imdb: String,
    title_ru: String,
    title_en: String,
    original: String,
    overview_ru: String,
    overview_en: String,
    year: Option<i32>,
    runtime: Option<i32>,
    genres: Vec<String>,
    poster_url: String,
    #[serde(skip)]
    incomplete_search: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CopyFile {
    path: PathBuf,
    size: u64,
    available: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Card {
    id: i64,
    revision: i64,
    title: String,
    year: Option<i32>,
    files: Vec<CopyFile>,
    movie: Option<Movie>,
    private: bool,
    manual: bool,
}

impl Card {
    fn can_retry_poster(&self, source: Provider) -> bool {
        source != Provider::Local
            && !self.private
            && self.files.iter().any(|file| file.available)
            && self.movie.as_ref().is_some_and(|movie| {
                movie.provider == source && provider::allowed_poster(source, &movie.poster_url)
            })
    }

    fn eligible(&self, single: bool) -> bool {
        self.files.iter().any(|f| f.available)
            && (single
                || (!self.private
                    && self.year.is_some()
                    && self.movie.is_none()
                    && !self.manual
                    && provider::valid_title(&self.title)))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Folder {
    id: i64,
    path: PathBuf,
    recursive: bool,
    available: bool,
    count: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Snapshot {
    cards: Vec<Card>,
    folders: Vec<Folder>,
    downloads: bool,
    provider: Provider,
    tmdb_key: bool,
    kp_key: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct QueueFile {
    root: PathBuf,
    path: PathBuf,
    ready: bool,
    private: bool,
    size: u64,
    original: bool,
}

enum Request {
    Queue(Vec<queue::Selection>),
    Finished(u64, worker::Response),
    Stop,
    CancelLookup(u64),
    CancelBatch,
    AddFolder(PathBuf, bool),
    DetachFolder(i64),
    Sync,
    Downloads(bool),
    Source(Provider),
    SaveKey(Provider, String),
    CheckKey(Provider, String),
    RemoveKey(Provider),
    RetryPoster {
        card: i64,
        revision: i64,
    },
    Metadata {
        provider: Provider,
        targets: Vec<(i64, i64)>,
        single: bool,
    },
    Lookup {
        card: i64,
        revision: i64,
        title: String,
        year: Option<i32>,
        providers: Vec<Provider>,
        ticket: u64,
    },
    Apply {
        card: i64,
        revision: i64,
        movie: Box<Movie>,
    },
    Clear,
}

enum Event {
    BatchStarted,
    Busy(bool),
    Snapshot(Snapshot),
    Status(String),
    Results {
        ticket: u64,
        card: i64,
        revision: i64,
        provider: Provider,
        result: Result<Vec<Movie>, String>,
    },
    Poster(String, PathBuf),
}

use std::sync::mpsc::{self, Receiver, Sender};

pub(crate) struct Port {
    input: Sender<Request>,
    requests: Receiver<Request>,
    events: Sender<Event>,
}

pub(crate) fn bind(app: &crate::App) -> (slint::Timer, Port) {
    let (input, requests) = mpsc::channel();
    let (events, rx) = mpsc::channel();
    let timer = ui::bind(app, input.clone(), rx);
    (
        timer,
        Port {
            input,
            requests,
            events,
        },
    )
}

fn text(ru: &'static str, en: &'static str) -> &'static str {
    if crate::i18n::english() { en } else { ru }
}
