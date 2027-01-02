//! Slint owns the dialogs. Keep the local search index and in-flight comparison
//! on the UI thread, separate from both network requests and queue selection.
use std::{
    cell::{Cell, RefCell},
    collections::{HashMap, HashSet},
    path::PathBuf,
    rc::Rc,
    sync::mpsc::{Receiver, Sender},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use shardis::{i18n, tr_format};
use slint::{ComponentHandle, Image, Model, ModelExt, ModelRc, Timer, TimerMode, VecModel};

use super::{
    Card, CopyFile, Event, Movie, Provider, Rating, RatingSource, Request, Snapshot, text,
};
use crate::{App, LibraryCandidate, LibraryCard, LibraryFile, LibraryFolder, view};

fn key_provider(value: &str) -> Option<Provider> {
    match value {
        "1" => Some(Provider::Tmdb),
        "2" => Some(Provider::Kinopoisk),
        "4" => Some(Provider::Poiskkino),
        "5" => Some(Provider::Fanart),
        _ => None,
    }
}

fn provider(value: &str) -> Option<Provider> {
    match value {
        "3" => Some(Provider::Wikimedia),
        _ => key_provider(value).filter(|p| *p != Provider::Fanart),
    }
}

fn ready(app: &App, provider: Provider) -> bool {
    match provider {
        Provider::Tmdb => app.get_library_tmdb(),
        Provider::Kinopoisk => app.get_library_kp(),
        Provider::Poiskkino => app.get_library_poiskkino(),
        Provider::Wikimedia | Provider::Mixed => true,
        Provider::Fanart => app.get_library_fanart(),
        Provider::Local => false,
    }
}

fn source(p: Provider) -> &'static str {
    match p {
        Provider::Local => text("Только локально", "Local only"),
        Provider::Tmdb => "TMDB",
        Provider::Kinopoisk => text("Кинопоиск (неоф.)", "Kinopoisk (unofficial)"),
        Provider::Wikimedia => text("Википедия", "Wikipedia"),
        Provider::Poiskkino => text("ПоискКино", "PoiskKino"),
        Provider::Fanart => "Fanart.tv",
        Provider::Mixed => text("Авто", "Auto"),
    }
}

fn poster_service(provider: Provider, url: &str) -> &'static str {
    match provider {
        Provider::Kinopoisk => text(
            "Кинопоиск (неоф.) / Яндекс",
            "Kinopoisk (unofficial) / Yandex",
        ),
        Provider::Poiskkino if url.starts_with("https://image.openmoviedb.com/") => {
            text("ПоискКино / OpenMovieDB", "PoiskKino / OpenMovieDB")
        }
        Provider::Poiskkino => text("ПоискКино / Яндекс", "PoiskKino / Yandex"),
        Provider::Wikimedia => text("Викисклад", "Wikimedia Commons"),
        other => source(other),
    }
}

// Neither Slint nor saved metadata can supply an arbitrary URL. The only
// variable parts are a verified article title or the numeric Wikidata ID.
fn article(movie: &Movie, target: &str) -> Option<String> {
    if movie.provider != Provider::Wikimedia
        && movie.source_ru != Some(Provider::Wikimedia)
        && movie.source_en != Some(Provider::Wikimedia)
    {
        return None;
    }
    match target {
        "ru" => super::provider::article_url(&movie.wiki_ru, false),
        "en" => super::provider::article_url(&movie.wiki_en, true),
        "license" => Some("https://creativecommons.org/licenses/by-sa/4.0/".into()),
        "data" => {
            let id = movie.wiki_id().strip_prefix('Q')?;
            if !(1..=12).contains(&id.len())
                || id.starts_with('0')
                || !id.bytes().all(|b| b.is_ascii_digit())
            {
                return None;
            }
            Some(format!("https://www.wikidata.org/wiki/Q{id}"))
        }
        _ => None,
    }
}

fn fold(value: &str) -> String {
    value
        .chars()
        .flat_map(char::to_lowercase)
        .map(|c| match c {
            'ё' => 'е',
            _ if c.is_alphanumeric() => c,
            _ => ' ',
        })
        .collect()
}

fn title(movie: &Movie, en: bool) -> &str {
    let names = if en {
        [&movie.title_en, &movie.original, &movie.title_ru]
    } else {
        [&movie.title_ru, &movie.title_en, &movie.original]
    };
    names
        .into_iter()
        .find(|s| !s.is_empty())
        .map_or("", String::as_str)
}

fn description(movie: &Movie, english: bool) -> slint::SharedString {
    let (overview, short) = if english {
        (&movie.overview_en, movie.short_en)
    } else {
        (&movie.overview_ru, movie.short_ru)
    };
    if overview.trim().is_empty() {
        return Default::default();
    }
    if short {
        let label = text("Краткая аннотация", "Short summary");
        format!("{label}\n{overview}").into()
    } else {
        overview.as_str().into()
    }
}

fn rating_line(rating: &Rating, english: bool) -> String {
    let name = match rating.source {
        RatingSource::Kinopoisk if english => "Kinopoisk",
        RatingSource::Kinopoisk => "Кинопоиск",
        RatingSource::Imdb => "IMDb",
        RatingSource::Tmdb => "TMDB",
        RatingSource::Nfo => "NFO",
    };
    let decimal = if english { '.' } else { ',' };
    let score = rating.tenths;
    let value = format!("{name} {}{decimal}{}/10", score / 10, score % 10);
    let Some(votes) = rating.votes else {
        return value;
    };
    let mut count = votes.to_string();
    let mut pos = count.len();
    while pos > 3 {
        pos -= 3;
        count.insert(pos, if english { ',' } else { '\u{202f}' });
    }
    let unit = match (english, votes % 100, votes % 10) {
        (true, _, _) if votes == 1 => "vote",
        (true, _, _) => "votes",
        (_, 11..=14, _) => "голосов",
        (_, _, 1) => "голос",
        (_, _, 2..=4) => "голоса",
        _ => "голосов",
    };
    format!("{value} · {count} {unit}")
}

fn detail(movie: &Movie) -> String {
    let mut parts = movie.genres.clone();
    if let Some(minutes) = movie.runtime.filter(|m| *m > 0) {
        parts.push(tr_format!("{minutes} мин", "{minutes} min"));
    }
    let mut lines = Vec::new();
    if !parts.is_empty() {
        lines.push(parts.join(" · "));
    }
    if !movie.countries.is_empty() {
        lines.push(movie.countries.join(", "));
    }
    if !movie.age_rating.is_empty() {
        lines.push(format!(
            "{} · {}",
            text("Возраст", "Age rating"),
            movie.age_rating
        ));
    }
    // Keep each source and its vote count together in the narrow inspector.
    lines.extend(
        movie
            .ratings
            .iter()
            .map(|r| rating_line(r, i18n::english())),
    );
    lines.join("\n")
}

fn card_detail(
    movie: &Movie,
    text_provider: Provider,
    has_poster: bool,
    provider: Option<Provider>,
) -> String {
    let mut info = detail(movie);
    if !has_poster {
        return info;
    }
    let key = &movie.poster_url;
    let credit = if key.starts_with("local:") || key.starts_with("user:") {
        text("Обложка с диска", "Local cover").to_owned()
    } else {
        let by = match provider {
            Some(provider) if provider == Provider::Wikimedia || provider != text_provider => {
                poster_service(provider, key)
            }
            _ => return info,
        };
        format!("{} · {by}", text("Обложка", "Cover"))
    };
    if !info.is_empty() {
        info.push('\n');
    }
    info.push_str(&credit);
    info
}

fn file_row(file: &CopyFile) -> LibraryFile {
    let name = file.path.file_name().unwrap_or_default().to_string_lossy();
    let mut detail = view::bytes(file.size);
    if let Some(resolution) = name.split(|c: char| !c.is_alphanumeric()).find(|s| {
        matches!(
            s.to_ascii_lowercase().as_str(),
            "480p"
                | "576p"
                | "720p"
                | "1080p"
                | "1080i"
                | "1440p"
                | "2160p"
                | "4k"
                | "4320p"
                | "8k"
        )
    }) {
        detail.push_str(" · ");
        detail.push_str(resolution);
    }
    LibraryFile {
        name: name.as_ref().into(),
        path: file.path.to_string_lossy().as_ref().into(),
        folder: file
            .path
            .parent()
            .map_or_else(Default::default, |p| p.to_string_lossy().as_ref().into()),
        detail: detail.into(),
        available: file.available,
    }
}

struct Row {
    card: Card,
    item: LibraryCard,
    sort_title: String,
    search: String,
}

// Only visible ListView delegates request an image. Storing decoded covers
// in every row would pin roughly 500 MiB per thousand 300x450 thumbnails.
struct Thumbnail {
    path: PathBuf,
    failed: Cell<bool>,
    decoded: Cell<bool>,
}

fn poster(thumbnail: Option<&Rc<Thumbnail>>) -> Image {
    let Some(thumbnail) = thumbnail.filter(|t| !t.failed.get()) else {
        return Image::default();
    };
    match Image::load_from_path(&thumbnail.path) {
        Ok(image) if image.size().width > 0 => {
            if !thumbnail.decoded.replace(true) {
                crate::monitor::media::poster("local", "display", "decoded", None);
            }
            image
        }
        _ => {
            // A corrupt cache entry may have a valid header. Mark it for the next scan.
            thumbnail.failed.set(true);
            crate::monitor::media::poster("local", "display", "decode_error", None);
            Image::default()
        }
    }
}

// Only the selected movie uses the optional full-size local image. Shared
// grid thumbnails never retain a decoded detail image or read a second file.
fn detail_poster(thumbnail: Option<&Rc<Thumbnail>>) -> Image {
    if let Some(thumbnail) = thumbnail
        && let Some(path) = super::posters::detail_path(&thumbnail.path)
        && let Ok(image) = Image::load_from_path(&path)
        && image.size().width > 0
    {
        if !thumbnail.decoded.replace(true) {
            crate::monitor::media::poster("local", "display", "decoded", None);
        }
        return image;
    }
    poster(thumbnail)
}

#[derive(Clone)]
struct Tile {
    card: LibraryCard,
    path: Option<Rc<Thumbnail>>,
}

impl Tile {
    fn display(mut self) -> LibraryCard {
        self.card.poster = poster(self.path.as_ref());
        self.card
    }
}

impl Row {
    fn new(card: Card) -> Self {
        let movie = card.movie.as_ref();
        let display = movie
            .map(|m| title(m, i18n::english()))
            .filter(|s| !s.is_empty())
            .unwrap_or(&card.title);
        let year = movie.and_then(|m| m.year).or(card.year);
        let item = LibraryCard {
            id: card.id.to_string().into(),
            title: display.into(),
            query: card.title.as_str().into(),
            year: year.map(|y| y.to_string()).unwrap_or_default().into(),
            detail: movie
                .and_then(|m| m.genres.first())
                .map_or("", String::as_str)
                .into(),
            copies: card.files.len() as i32,
            available: card.files.iter().any(|f| f.available),
            restricted: card.private,
            unresolved: movie.is_none_or(|m| !m.has_description()),
            lookup_note: card.lookup_note.as_str().into(),
            custom_poster: card.custom_poster.is_some(),
            ..Default::default()
        };
        let sort_title = fold(display);
        // Fold both languages once per snapshot. Switching the card language
        // never affects filtering or the order of the poster grid.
        let mut search = format!("{} {}", card.title, item.year);
        if let Some(m) = movie {
            let fields = [
                &m.title_ru,
                &m.title_en,
                &m.original,
                &m.overview_ru,
                &m.overview_en,
            ];
            for value in fields.into_iter().chain(&m.genres).chain(&m.countries) {
                search.push(' ');
                search.push_str(value);
            }
        }
        for file in &card.files {
            if let Some(name) = file.path.file_name() {
                search.push(' ');
                search.push_str(&name.to_string_lossy());
            }
        }
        Self {
            card,
            item,
            sort_title,
            search: fold(&search),
        }
    }

    fn matches(&self, filter: i32, words: &[&str]) -> bool {
        (match filter {
            1 => self.item.unresolved,
            2 => !self.item.available,
            _ => true,
        }) && words.iter().all(|word| self.search.contains(word))
    }

    fn selected(
        &self,
        en: bool,
        provider: Provider,
        posters: &HashMap<String, Rc<Thumbnail>>,
    ) -> LibraryCard {
        let mut item = self.item.clone();
        if let Some(m) = &self.card.movie {
            let localized = title(m, en);
            if !localized.is_empty() {
                item.title = localized.into();
            }
            item.original = m.original.as_str().into();
            item.has_en = !m.overview_en.trim().is_empty();
            item.has_ru = !m.overview_ru.trim().is_empty();
            let english = if en { item.has_en } else { !item.has_ru };
            item.description = description(m, english);
            let text_provider =
                if english { m.source_en } else { m.source_ru }.unwrap_or(m.provider);
            item.source = source(text_provider).into();
            item.wikimedia = text_provider == Provider::Wikimedia;
            item.article_ru = article(m, "ru").is_some();
            item.article_en = article(m, "en").is_some();
            item.poster = detail_poster(posters.get(&m.poster_url));
            let poster_provider = self
                .card
                .poster_provider()
                .or_else(|| super::provider::poster_source(&m.poster_url));
            item.poster_service = poster_provider
                .map(|p| poster_service(p, &m.poster_url))
                .unwrap_or_default()
                .into();
            item.detail = card_detail(
                m,
                text_provider,
                item.poster.size().width > 0,
                poster_provider,
            )
            .into();
            item.can_retry_poster =
                item.poster.size().width == 0 && self.card.can_retry_poster(provider);
        } else {
            item.source = source(Provider::Local).into();
        }
        item
    }
}

struct Reply {
    provider: Provider,
    result: Option<Result<Vec<Movie>, String>>,
}

struct Lookup {
    ticket: u64,
    card: i64,
    revision: i64,
    replies: Vec<Reply>,
}

impl Lookup {
    fn candidate_id(&self, service: Provider, index: usize) -> String {
        format!("{}-{}-{index}", self.ticket, service as i32)
    }

    fn find(&self, id: &str) -> Option<&Movie> {
        self.replies.iter().find_map(|r| {
            let movies = r.result.as_ref()?.as_ref().ok()?;
            movies
                .iter()
                .enumerate()
                .find_map(|(i, m)| (self.candidate_id(r.provider, i) == id).then_some(m))
        })
    }

    fn candidates(
        &self,
        en: bool,
        posters: &HashMap<String, Rc<Thumbnail>>,
        missing_poster: Option<&Card>,
    ) -> Vec<LibraryCandidate> {
        let mut rows = Vec::new();
        for reply in &self.replies {
            let source = reply.provider as i32;
            let status = match &reply.result {
                None => text("Поиск…", "Searching…"),
                Some(Err(error)) => error,
                Some(Ok(movies)) if movies.is_empty() => text("Нет совпадения", "No matches"),
                Some(Ok(movies)) => {
                    for (i, m) in movies.iter().enumerate() {
                        // Keep missing translations visible during comparison.
                        // Only the normal card may fall back to another language.
                        let poster = poster(posters.get(&m.poster_url));
                        rows.push(LibraryCandidate {
                            id: self.candidate_id(reply.provider, i).into(),
                            source,
                            title: title(m, en).into(),
                            year: m.year.map(|y| y.to_string()).unwrap_or_default().into(),
                            description: description(m, en),
                            detail: detail(m).into(),
                            can_use_poster: poster.size().width > 0
                                && missing_poster.is_some_and(|card| card.can_use_poster(m)),
                            poster,
                            selectable: true,
                            has_en: !m.overview_en.trim().is_empty(),
                            has_ru: !m.overview_ru.trim().is_empty(),
                            article_ru: article(m, "ru").is_some(),
                            article_en: article(m, "en").is_some(),
                        });
                    }
                    continue;
                }
            };
            rows.push(LibraryCandidate {
                id: self.candidate_id(reply.provider, 0).into(),
                source,
                title: status.into(),
                ..Default::default()
            });
        }
        rows
    }
}

#[derive(Default)]
struct Library {
    rows: Vec<Row>,
    selected: Option<i64>,
    posters: HashMap<String, Rc<Thumbnail>>,
    tiles: Rc<VecModel<Tile>>,
    positions: HashMap<String, Vec<usize>>,
    ticket: u64,
    lookup: Option<Lookup>,
    provider: Provider,
    batch: Option<Request>,
}

impl Library {
    fn current(&self) -> Option<&Row> {
        let id = self.selected?;
        self.rows.iter().find(|row| row.card.id == id)
    }

    fn show_card(&self, app: &App) {
        let Some(row) = self.current() else {
            app.set_library_current(Default::default());
            app.set_library_files(Default::default());
            return;
        };
        app.set_library_current(row.selected(app.get_library_en(), self.provider, &self.posters));
        app.set_library_files(view::model(row.card.files.iter().map(file_row).collect()));
    }

    fn show_candidates(&self, app: &App) {
        if let Some(lookup) = &self.lookup {
            let missing_poster = self
                .current()
                .filter(|_| app.get_library_current().poster.size().width == 0)
                .map(|r| &r.card);
            app.set_library_candidates(view::model(lookup.candidates(
                app.get_library_en(),
                &self.posters,
                missing_poster,
            )));
        } else {
            app.set_library_candidates(Default::default());
        }
    }

    fn clear_candidates(&mut self, app: &App) {
        self.lookup = None;
        app.set_library_candidates(Default::default());
    }

    fn prepare_batch(&mut self, app: &App, lookups: &HashSet<(i64, i64)>) {
        // Freeze both recipient lists before showing the confirmation.
        // Discovering more files or links cannot expand the approved batch.
        let configured = ready(app, self.provider);
        // Only the worker knows about backoffs, recent attempts and interrupted
        // translations. A partial response may already satisfy needs_lookup.
        let mut targets = Vec::new();
        let mut posters = Vec::new();
        let mut services = Vec::new();
        for row in &self.rows {
            let card = &row.card;
            if configured
                && lookups.contains(&(card.id, card.revision))
                && !card.private
                && !card.manual
                && card.files.iter().any(|file| file.available)
            {
                targets.push((card.id, card.revision));
            }
            if card.can_download_poster()
                && let Some(provider) = card.poster_provider()
                && let Some(movie) = &card.movie
                && self
                    .posters
                    .get(&movie.poster_url)
                    .is_none_or(|t| t.failed.get())
            {
                let service = poster_service(provider, &movie.poster_url);
                if !services.contains(&service) {
                    services.push(service);
                }
                posters.push((card.id, card.revision));
            }
        }
        app.set_library_missing(targets.len() as i32);
        app.set_library_poster_count(posters.len() as i32);
        app.set_library_poster_services(services.join(", ").into());
        self.batch = if targets.is_empty() {
            (!posters.is_empty()).then_some(Request::RetryPosters { targets: posters })
        } else {
            Some(Request::Metadata {
                provider: self.provider,
                targets,
                single: false,
                posters,
            })
        };
    }

    fn reset_requests(&mut self, app: &App) {
        self.clear_candidates(app);
        self.batch = None;
        app.set_library_missing(0);
        app.set_library_poster_count(0);
        app.set_library_poster_services(Default::default());
    }

    fn grid(&mut self, app: &App) {
        let query = fold(&app.get_library_query());
        let words: Vec<_> = query.split_whitespace().collect();
        let filter = app.get_library_filter();
        let mut visible: Vec<_> = self
            .rows
            .iter()
            .filter(|row| row.matches(filter, &words))
            .collect();
        match app.get_library_order() {
            1 => visible.sort_by(|a, b| a.sort_title.cmp(&b.sort_title)),
            2 => visible.sort_by(|a, b| b.item.year.cmp(&a.item.year)),
            _ => (), // The store returns newest first.
        }
        let lost = self
            .selected
            .is_some_and(|id| !visible.iter().any(|r| r.card.id == id));
        self.positions.clear();
        let tiles = visible.into_iter().enumerate().map(|(i, row)| {
            let path = row.card.movie.as_ref().and_then(|movie| {
                let url = &movie.poster_url;
                if !url.is_empty() {
                    self.positions.entry(url.clone()).or_default().push(i);
                }
                self.posters.get(url).cloned()
            });
            Tile {
                card: row.item.clone(),
                path,
            }
        });
        self.tiles = Rc::new(tiles.collect());
        app.set_library_cards(ModelRc::new(self.tiles.clone().map(Tile::display)));
        if lost {
            self.selected = None;
            app.set_library_details(false);
            self.clear_candidates(app);
            self.show_card(app);
        }
    }

    fn snapshot(&mut self, app: &App, data: Snapshot) {
        if self.provider != data.provider
            || app.get_library_automatic() != data.automatic
            || app.get_library_wiki_posters() != data.wiki_posters
            // The currently approved set of services in Auto must not expand.
            || app.get_library_tmdb() != data.tmdb_key
            || app.get_library_kp() != data.kp_key
            || app.get_library_poiskkino() != data.poiskkino_key
            || app.get_library_fanart() != data.fanart_key
        {
            self.reset_requests(app);
            if app.get_library_dialog() == 6 {
                app.set_library_dialog(0);
            }
        }
        self.provider = data.provider;
        app.set_library_source(data.provider as i32);
        app.set_library_automatic(data.automatic);
        app.set_library_wiki_posters(data.wiki_posters);
        app.set_library_shardis(data.downloads);
        app.set_library_tmdb(data.tmdb_key);
        app.set_library_kp(data.kp_key);
        app.set_library_poiskkino(data.poiskkino_key);
        app.set_library_fanart(data.fanart_key);
        app.set_library_folders(view::model(
            data.folders
                .into_iter()
                .map(|f| LibraryFolder {
                    id: f.id.to_string().into(),
                    path: f.path.to_string_lossy().as_ref().into(),
                    count: f.count as i32,
                    available: f.available,
                    recursive: f.recursive,
                })
                .collect(),
        ));
        app.set_library_total(data.cards.len() as i32);
        self.rows = data.cards.into_iter().map(Row::new).collect();
        if let Some(lookup) = &self.lookup
            && self
                .current()
                .is_none_or(|r| r.card.id != lookup.card || r.card.revision != lookup.revision)
        {
            self.clear_candidates(app);
            app.set_library_status(
                text(
                    "Карточка изменилась. Повторите поиск.",
                    "The movie changed. Search again.",
                )
                .into(),
            );
        }
        self.grid(app);
        self.show_card(app);
        if self.lookup.is_some() {
            self.show_candidates(app);
        }
    }

    fn poster(&mut self, app: &App, url: String, path: PathBuf) {
        crate::monitor::media::poster("local", "display", "received", None);
        let path = Rc::new(Thumbnail {
            path,
            failed: Cell::new(false),
            decoded: Cell::new(false),
        });
        self.posters.insert(url.clone(), path.clone());
        for &i in self.positions.get(&url).into_iter().flatten() {
            if let Some(mut tile) = self.tiles.row_data(i) {
                tile.path = Some(path.clone());
                self.tiles.set_row_data(i, tile);
            }
        }
        if self
            .current()
            .and_then(|r| r.card.movie.as_ref())
            .is_some_and(|m| m.poster_url == url)
        {
            self.show_card(app);
        }
        if self.lookup.is_some() {
            self.show_candidates(app);
        }
    }

    fn event(&mut self, app: &App, event: Event) {
        match event {
            Event::BatchStarted => app.set_library_batch(true),
            Event::Busy(busy) => {
                app.set_library_busy(busy);
                if !busy {
                    app.set_library_batch(false);
                }
            }
            Event::Status(status) => app.set_library_status(status.into()),
            Event::Snapshot(data) => self.snapshot(app, data),
            Event::Scanned { lookups } => {
                if app.get_library_open()
                    && app.get_modal() == 0
                    && app.get_library_dialog() == 0
                    && self.provider != Provider::Local
                    && !app.get_library_automatic()
                {
                    self.prepare_batch(app, &lookups);
                    if self.batch.is_some() {
                        app.set_library_dialog(6);
                    }
                }
            }
            Event::Poster(url, path) => self.poster(app, url, path),
            Event::Results {
                ticket,
                card,
                revision,
                provider,
                result,
            } => {
                if let Some(lookup) = &mut self.lookup
                    && (ticket, card, revision) == (lookup.ticket, lookup.card, lookup.revision)
                    && app.get_library_dialog() == 4
                    && let Some(slot) = lookup.replies.iter_mut().find(|r| r.provider == provider)
                {
                    slot.result = Some(result);
                    self.show_candidates(app);
                }
            }
        }
    }

    fn search(&mut self, app: &App, title: &str, year: &str, service: &str) -> Result<Request> {
        self.clear_candidates(app);
        let title = title.trim();
        ensure!(
            !title.is_empty() && title.chars().count() <= 256,
            text(
                "Введите название до 256 символов",
                "Enter a title of up to 256 characters"
            )
        );
        let year = if year.trim().is_empty() {
            None
        } else {
            Some(
                year.trim()
                    .parse::<i32>()
                    .ok()
                    .filter(|y| (1800..=2200).contains(y))
                    .context(text(
                        "Укажите год от 1800 до 2200",
                        "Enter a year from 1800 to 2200",
                    ))?,
            )
        };
        let services = match service {
            "compare" => vec![Provider::Tmdb, Provider::Kinopoisk],
            _ => vec![provider(service).context(text("Выберите источник", "Select a provider"))?],
        };
        // A comparison with one configured service still has two columns.
        // Show the missing key immediately and only queue the configured one.
        let missing = text("Нет ключа", "No API key");
        let mut providers = Vec::new();
        let mut replies = Vec::new();
        for provider in services {
            let ready = ready(app, provider);
            if ready {
                providers.push(provider);
            }
            replies.push(Reply {
                provider,
                result: (!ready).then(|| Err(missing.to_owned())),
            });
        }
        ensure!(!providers.is_empty(), missing);
        let row = self
            .current()
            .context(text("Выберите фильм", "Select a movie"))?;
        let (card, revision) = (row.card.id, row.card.revision);
        self.ticket = self.ticket.wrapping_add(1);
        self.lookup = Some(Lookup {
            ticket: self.ticket,
            card,
            revision,
            replies,
        });
        self.show_candidates(app);
        Ok(Request::Lookup {
            card,
            revision,
            title: title.into(),
            year,
            providers,
            ticket: self.ticket,
        })
    }

    fn apply(&mut self, app: &App, id: &str, poster_only: bool) -> Result<Request> {
        let changed = text("Повторите поиск фильма", "Search for this movie again");
        let lookup = self.lookup.as_ref().context(changed)?;
        let row = self.current().context(changed)?;
        ensure!(
            row.card.id == lookup.card && row.card.revision == lookup.revision,
            changed
        );
        let movie = lookup.find(id).context(changed)?;
        let request = if poster_only {
            ensure!(
                app.get_library_current().poster.size().width == 0
                    && row.card.can_use_poster(movie)
                    && poster(self.posters.get(&movie.poster_url)).size().width > 0,
                changed
            );
            Request::UsePoster {
                ticket: lookup.ticket,
                card: lookup.card,
                revision: lookup.revision,
                movie: Box::new(movie.clone()),
            }
        } else {
            Request::Apply {
                card: lookup.card,
                revision: lookup.revision,
                movie: Box::new(movie.clone()),
            }
        };
        self.clear_candidates(app);
        Ok(request)
    }

    fn article_link(&self, id: &str, target: &str, scope: &str) -> Option<String> {
        let row = self.current()?;
        let movie = match scope {
            "movie" if row.item.id == id => row.card.movie.as_ref()?,
            "candidate" => {
                let lookup = self.lookup.as_ref()?;
                if (lookup.card, lookup.revision) != (row.card.id, row.card.revision) {
                    return None;
                }
                lookup.find(id)?
            }
            _ => return None,
        };
        article(movie, target)
    }

    fn poster_request(
        &self,
        app: &App,
        action: &str,
        id: &str,
        choose: impl FnOnce() -> Option<PathBuf>,
    ) -> Option<Request> {
        let row = self.current()?;
        let item = app.get_library_current();
        if app.get_library_busy()
            || row.item.id != id
            || !item.available
            || (item.poster.size().width != 0 && action != "reset-poster")
        {
            return None;
        }
        let (card, revision) = (row.card.id, row.card.revision);
        let request = match action {
            "retry-poster" if item.can_retry_poster => Request::RetryPoster { card, revision },
            "reset-poster" if item.custom_poster => Request::ResetPoster { card, revision },
            "choose-poster" => Request::SetPoster {
                card,
                revision,
                path: choose()?,
            },
            _ => return None,
        };
        app.set_library_busy(true);
        Some(request)
    }

    fn command(
        &mut self,
        app: &App,
        action: &str,
        a: &str,
        b: &str,
        c: &str,
    ) -> Result<Option<Request>> {
        let invalid = text("Выберите источник", "Select a provider");
        if matches!(action, "save-key" | "remove-key" | "check-key" | "get-key") {
            app.set_library_status(Default::default());
        }
        let request = match action {
            "open" => Request::Opened,
            "sync" => Request::Sync {
                failed_posters: self
                    .posters
                    .iter()
                    .filter(|(_, thumbnail)| thumbnail.failed.get())
                    .map(|(key, _)| key.clone())
                    .collect(),
            },
            "close" | "clear-candidates" | "cancel-confirmation" => {
                let ticket = self.lookup.as_ref().map(|lookup| lookup.ticket);
                self.reset_requests(app);
                return Ok(ticket.map(Request::CancelLookup));
            }
            "cancel-batch" => Request::CancelBatch,
            "query" | "order" | "filter" => {
                match action {
                    "query" => app.set_library_query(a.into()),
                    "order" => app.set_library_order(a.parse().unwrap_or_default()),
                    _ => app.set_library_filter(a.parse().unwrap_or_default()),
                }
                self.grid(app);
                return Ok(None);
            }
            "select" => {
                self.clear_candidates(app);
                self.selected = a.parse().ok();
                app.set_library_en(i18n::english());
                self.show_card(app);
                return Ok(None);
            }
            "language" => {
                app.set_library_en(a == "en");
                self.show_card(app);
                self.show_candidates(app);
                return Ok(None);
            }
            "article" => {
                let link = self
                    .article_link(a, b, c)
                    .context(text("Ссылка недоступна", "Link unavailable"))?;
                arboard::Clipboard::new()
                    .and_then(|mut clipboard| clipboard.set_text(link))
                    .context(text(
                        "Не удалось скопировать ссылку",
                        "Could not copy the link",
                    ))?;
                app.set_library_status(text("Ссылка скопирована", "Link copied").into());
                return Ok(None);
            }
            "retry-poster" | "choose-poster" | "reset-poster" => {
                return Ok(self.poster_request(app, action, a, || {
                    rfd::FileDialog::new()
                        .set_title(text("Выбрать обложку", "Choose cover"))
                        .add_filter("JPEG, PNG, WebP", &["jpg", "jpeg", "png", "webp"])
                        .pick_file()
                }));
            }
            "reveal" => {
                let path = std::path::Path::new(a);
                ensure!(
                    self.current().is_some_and(|row| row
                        .card
                        .files
                        .iter()
                        .any(|f| f.available && f.path == path)),
                    i18n::text("Файл или папка недоступны")
                );
                crate::show_in_explorer(a, true)?;
                return Ok(None);
            }
            "downloads" => Request::Downloads(a == "1"),
            "add-folder" => {
                let Some(path) = rfd::FileDialog::new()
                    .set_title(text("Папка с фильмами", "Movie folder"))
                    .pick_folder()
                else {
                    return Ok(None);
                };
                Request::AddFolder(path, a == "1")
            }
            "detach-folder" => {
                Request::DetachFolder(a.parse().context(i18n::text("Папка не указана"))?)
            }
            "provider" => {
                self.reset_requests(app);
                Request::Configure {
                    provider: match a {
                        "0" => Provider::Local,
                        "6" => Provider::Mixed,
                        _ => provider(a).context(invalid)?,
                    },
                    automatic: b == "1",
                    wiki_posters: c == "1",
                }
            }
            "get-key" => {
                super::key_links::open(key_provider(a).context(invalid)?)?;
                return Ok(None);
            }
            "save-key" => {
                self.reset_requests(app);
                Request::SaveKey(key_provider(a).context(invalid)?, b.trim().into())
            }
            "check-key" => Request::CheckKey(key_provider(a).context(invalid)?, b.trim().into()),
            "remove-key" => {
                self.reset_requests(app);
                Request::RemoveKey(key_provider(a).context(invalid)?)
            }
            "metadata" if a == "all" => {
                if self.provider == Provider::Local
                    || app.get_library_busy()
                    || app.get_library_automatic()
                {
                    self.reset_requests(app);
                    return Ok(None);
                }
                let Some(request) = self.batch.take() else {
                    return Ok(None);
                };
                app.set_library_busy(true);
                request
            }
            "metadata" => {
                ensure!(
                    !matches!(self.provider, Provider::Mixed | Provider::Fanart),
                    invalid
                );
                let card = &self
                    .current()
                    .context(text("Выберите фильм", "Select a movie"))?
                    .card;
                ensure!(
                    a.parse::<i64>().ok() == Some(card.id),
                    text("Выберите фильм", "Select a movie")
                );
                Request::Metadata {
                    provider: self.provider,
                    targets: vec![(card.id, card.revision)],
                    single: true,
                    posters: Vec::new(),
                }
            }
            "lookup" => self.search(app, a, b, c)?,
            "apply" | "apply-poster" => self.apply(app, a, action == "apply-poster")?,
            "clear" => {
                if app.get_library_busy() {
                    return Ok(None);
                }
                // Both confirmation dialogs use the same path, including
                // Settings when the library hasn't been opened this session.
                app.set_library_busy(true);
                app.set_library_status(Default::default());
                app.set_library_query(Default::default());
                app.set_library_filter(0);
                self.reset_requests(app);
                self.posters.clear();
                Request::Clear
            }
            _ => return Ok(None),
        };
        Ok(Some(request))
    }
}

pub(super) fn bind(app: &App, tx: Sender<Request>, rx: Receiver<Event>) -> Timer {
    let state = Rc::new(RefCell::new(Library::default()));
    app.set_library_en(i18n::english());
    let dialog = state.clone();
    let ui = app.as_weak();
    app.on_library_action(move |action, a, b, c| {
        let Some(app) = ui.upgrade() else { return };
        let Ok(mut library) = dialog.try_borrow_mut() else {
            return;
        };
        match library.command(&app, &action, &a, &b, &c) {
            Ok(Some(request)) => {
                if tx.send(request).is_err() {
                    library.clear_candidates(&app);
                    app.set_library_busy(false);
                    app.set_library_batch(false);
                    app.set_library_status(
                        text("Медиатека недоступна", "Media library unavailable").into(),
                    );
                }
            }
            Ok(None) => (),
            Err(error) => app.set_library_status(error.to_string().into()),
        }
    });

    let timer = Timer::default();
    let ui = app.as_weak();
    timer.start(TimerMode::Repeated, Duration::from_millis(80), move || {
        let Some(app) = ui.upgrade() else { return };
        let Ok(mut library) = state.try_borrow_mut() else {
            return;
        };
        // A large cache can deliver many thumbnails at once. Yield to Slint
        // regularly, even while the worker is still filling the channel.
        for event in rx.try_iter().take(16) {
            library.event(&app, event);
        }
    });
    timer
}

#[cfg(test)]
pub(super) mod tests;
