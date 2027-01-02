//! A local video index, independent of torrent lifetime and the scheduler's database.
mod key_links;
mod keys;
mod posters;
mod provider;
mod queue;
mod scan;
mod sidecar;
mod store;
mod ui;
mod watch;
mod worker;

pub(crate) use queue::Feed;

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default, Serialize, Deserialize)]
enum Provider {
    #[default]
    Local,
    Tmdb,
    Kinopoisk,
    Wikimedia,
}

impl Provider {
    fn tag(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Tmdb => "tmdb",
            Self::Kinopoisk => "kinopoisk",
            Self::Wikimedia => "wikimedia",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum RatingSource {
    Tmdb,
    Kinopoisk,
    Imdb,
    Nfo,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Rating {
    source: RatingSource,
    tenths: u8,
    votes: Option<u64>,
}

impl Rating {
    fn new(source: RatingSource, value: f64, votes: Option<u64>) -> Option<Self> {
        if !value.is_finite() || !(0.05..=10.0).contains(&value) || votes == Some(0) {
            return None;
        }
        Some(Self {
            source,
            tenths: (value * 10.0).round() as u8,
            votes,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Movie {
    provider: Provider,
    id: String,
    imdb: String,
    // Article titles and external IDs are optional in older saved cards.
    #[serde(default)]
    kp_id: String,
    #[serde(default)]
    wiki_ru: String,
    #[serde(default)]
    wiki_en: String,
    title_ru: String,
    title_en: String,
    original: String,
    overview_ru: String,
    overview_en: String,
    #[serde(default)]
    short_ru: bool,
    #[serde(default)]
    short_en: bool,
    year: Option<i32>,
    runtime: Option<i32>,
    genres: Vec<String>,
    #[serde(default)]
    ratings: Vec<Rating>,
    #[serde(default)]
    countries: Vec<String>,
    #[serde(default)]
    age_rating: String,
    poster_url: String,
    // A prior source's thumbnail is for local display only. Never fetch
    // this field, even when the new source did not return a poster.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    cached_poster: String,
    #[serde(skip)]
    incomplete_search: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CopyFile {
    path: PathBuf,
    size: u64,
    available: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
enum AttemptReason {
    Saved,
    Empty,
    Uncertain,
    NoDescription,
    ItemError,
    Unavailable,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Card {
    id: i64,
    revision: i64,
    title: String,
    year: Option<i32>,
    files: Vec<CopyFile>,
    movie: Option<Movie>,
    custom_poster: Option<String>,
    private: bool,
    manual: bool,
    lookup_note: String,
    // View-only. Recomputed after local cover selection and consent checks.
    linked_poster: bool,
}

impl Card {
    fn can_use_poster(&self, movie: &Movie) -> bool {
        let Some(current) = &self.movie else {
            return false;
        };
        let conflicts = |a: &str, b: &str| !a.is_empty() && !b.is_empty() && a != b;
        self.files.iter().any(|file| file.available)
            && provider::allowed_poster(movie.provider, &movie.poster_url)
            && !conflicts(&current.imdb, &movie.imdb)
            && !conflicts(current.kinopoisk_id(), movie.kinopoisk_id())
            && (current.provider != movie.provider || !conflicts(&current.id, &movie.id))
            && current
                .year
                .or(self.year)
                .zip(movie.year)
                .is_none_or(|(a, b)| a == b)
    }

    fn poster_provider(&self) -> Option<Provider> {
        let movie = self.movie.as_ref()?;
        if provider::allowed_poster(movie.provider, &movie.poster_url) {
            return Some(movie.provider);
        }
        // Never treat an arbitrary URL stored against a Wikipedia movie
        // as a Kinopoisk link.
        if !self.linked_poster {
            return None;
        }
        provider::linked_kp_url(movie)
            .filter(|url| url == &movie.poster_url)
            .map(|_| Provider::Kinopoisk)
    }

    fn can_download_poster(&self) -> bool {
        !self.private
            && self.custom_poster.is_none()
            && self.files.iter().any(|file| file.available)
            && self.poster_provider().is_some()
    }

    fn can_retry_poster(&self, source: Provider) -> bool {
        self.can_download_poster()
            && (self.movie.as_ref().is_some_and(|m| m.provider == source)
                || self.poster_provider() == Some(source))
    }

    fn eligible(&self, single: bool, source: Provider) -> bool {
        if single {
            self.files.iter().any(|file| file.available)
        } else {
            self.needs_lookup(source)
        }
    }

    fn needs_lookup(&self, source: Provider) -> bool {
        source != Provider::Local
            && !self.private
            && !self.manual
            && self.year.is_some()
            && self.files.iter().any(|file| file.available)
            && self.movie.as_ref().is_none_or(|m| {
                !m.has_description() && matches!(m.provider, Provider::Local | Provider::Wikimedia)
            })
            && provider::valid_title(&self.title)
    }
}

impl Movie {
    fn has_description(&self) -> bool {
        !self.overview_ru.trim().is_empty() || !self.overview_en.trim().is_empty()
    }

    fn kinopoisk_id(&self) -> &str {
        if self.provider == Provider::Kinopoisk {
            &self.id
        } else {
            &self.kp_id
        }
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
    automatic: bool,
    wiki_posters: bool,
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
    proof: Option<shardis::files::OriginalStamp>,
}

enum Request {
    Queue(Vec<queue::Selection>),
    Report,
    Finished(u64, worker::Response),
    Stop,
    CancelLookup(u64),
    CancelBatch,
    AddFolder(PathBuf, bool),
    DetachFolder(i64),
    Opened,
    Sync {
        failed_posters: Vec<String>,
    },
    Downloads(bool),
    Configure {
        provider: Provider,
        automatic: bool,
        wiki_posters: bool,
    },
    SaveKey(Provider, String),
    CheckKey(Provider, String),
    RemoveKey(Provider),
    RetryPoster {
        card: i64,
        revision: i64,
    },
    RetryPosters {
        targets: Vec<(i64, i64)>,
    },
    SetPoster {
        card: i64,
        revision: i64,
        path: PathBuf,
    },
    ResetPoster {
        card: i64,
        revision: i64,
    },
    UsePoster {
        ticket: u64,
        card: i64,
        revision: i64,
        movie: Box<Movie>,
    },
    Metadata {
        provider: Provider,
        targets: Vec<(i64, i64)>,
        single: bool,
        posters: Vec<(i64, i64)>,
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
    Scanned,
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
