//! Optional, read-only metadata beside an indexed video. Only the video name
//! determines which files can be opened. An NFO cannot name another resource.
mod files;
mod nfo;
#[cfg(test)]
mod tests;

use super::{Card, CopyFile, Movie, scan};
use files::{Input, Stamp};
use image::ImageFormat;
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const NFO_LIMIT: u64 = 256 * 1024;
const POSTER_LIMIT: u64 = 5 * 1024 * 1024;

// Explicit user selections do not have to share a video's name. Apply the
// same local volume, path, link, format and byte limits before decoding.
pub(super) fn read_image(path: &Path) -> Option<Vec<u8>> {
    files::directory(path.parent()?)?;
    image_bytes(&Input::inspect(path, POSTER_LIMIT)?)
}

fn image_bytes(source: &Input) -> Option<Vec<u8>> {
    let bytes = source.read()?;
    matches!(
        image::guess_format(&bytes).ok()?,
        ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP
    )
    .then_some(bytes)
}

pub(super) struct Poster {
    source: Input,
    key: String,
}

impl Poster {
    pub(super) fn key(&self) -> &str {
        &self.key
    }

    // The thumbnail cache handles decoding, size limits and re-encoding.
    // Don't read the original during discovery or on a cache hit.
    pub(super) fn read(&self) -> Option<Vec<u8>> {
        image_bytes(&self.source)
    }
}

#[derive(Default)]
pub(super) struct Data {
    pub movie: Option<Movie>,
    pub poster: Option<Poster>,
}

#[derive(Default)]
struct Entry {
    nfo: Option<Input>,
    data: Data,
}

#[derive(Default)]
struct Names {
    nfo: Option<PathBuf>,
    images: Vec<(usize, PathBuf)>,
}

struct Directory {
    stamp: Stamp,
    scanned: Instant,
    shared_names: bool,
    names: HashMap<String, Names>,
}

fn stem(path: &Path) -> &str {
    // scan::is_video has already required a Unicode file stem.
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
}

impl Directory {
    fn discover(dir: &Path, stamp: Stamp, videos: &[&CopyFile]) -> Option<Self> {
        let mut names: HashMap<_, _> = videos
            .iter()
            .map(|v| (stem(&v.path).to_owned(), Names::default()))
            .collect();
        let mut count = 0;
        let mut first_video = None;
        let mut shared = Names::default();
        // List names once per changed directory. Never stat every possible
        // extension beside every movie, or import other videos from here.
        for item in fs::read_dir(dir).ok()? {
            let path = item.ok()?.path();
            if scan::has_video_extension(&path) {
                count += 1;
                if count == 1 {
                    first_video = Some(path);
                }
                continue;
            }
            let Some(ext) = path.extension().and_then(|s| s.to_str()) else {
                continue;
            };
            let base = stem(&path);
            if ext.eq_ignore_ascii_case("nfo") {
                if base.eq_ignore_ascii_case("movie") {
                    shared.nfo = Some(path);
                } else if let Some(entry) = names.get_mut(base) {
                    entry.nfo = Some(path);
                }
                continue;
            }
            const EXTENSIONS: [&str; 4] = ["jpg", "jpeg", "png", "webp"];
            let Some(rank) = EXTENSIONS.iter().position(|e| ext.eq_ignore_ascii_case(e)) else {
                continue;
            };
            if base.eq_ignore_ascii_case("poster") {
                shared.images.push((rank + 2 * EXTENSIONS.len(), path));
            } else if let Some(entry) = base.strip_suffix("-poster").and_then(|s| names.get_mut(s))
            {
                entry.images.push((rank, path));
            } else if let Some(entry) = names.get_mut(base) {
                entry.images.push((rank + EXTENSIONS.len(), path));
            }
        }
        // Count even skipped episodes, trailers and other unindexed videos.
        // Only a directory with exactly this one video can use Kodi defaults.
        // An unindexed video can temporarily suppress shared names. Remember
        // them even then: Windows can report the same directory timestamp
        // after that extra video is removed and exact sidecars are added.
        let shared_names = shared.nfo.is_some() || !shared.images.is_empty();
        if count == 1
            && let Some(path) = first_video
            && videos.iter().any(|v| v.path == path)
            && let Some(entry) = names.get_mut(stem(&path))
        {
            if entry.nfo.is_none() {
                entry.nfo = shared.nfo;
            }
            entry.images.extend(shared.images);
        }
        for entry in names.values_mut() {
            entry.images.sort_unstable();
        }
        Some(Self {
            stamp,
            scanned: Instant::now(),
            shared_names,
            names,
        })
    }
}

impl Entry {
    fn refresh(&mut self, names: &Names) {
        let nfo = names
            .nfo
            .as_deref()
            .and_then(|p| Input::inspect(p, NFO_LIMIT));
        if self.nfo != nfo {
            self.data.movie = None;
            self.nfo = None;
            if let Some(source) = nfo
                && let Some(bytes) = source.read()
            {
                // Cache malformed XML as well. A temporary open failure, on
                // the other hand, should be retried on the next sync.
                self.data.movie = nfo::parse(&bytes);
                self.nfo = Some(source);
            }
        }
        let image = names
            .images
            .iter()
            .find_map(|(_, path)| Input::inspect(path, POSTER_LIMIT));
        if self.data.poster.as_ref().map(|p| &p.source) != image.as_ref() {
            self.data.poster = image.map(|source| Poster {
                key: source.key(),
                source,
            });
        }
    }
}

#[derive(Default)]
pub(super) struct Index {
    directories: HashMap<PathBuf, Directory>,
    entries: HashMap<PathBuf, Entry>,
}

impl Index {
    // A user-requested scan must see new file names even when the file
    // system's directory timestamp has not advanced. Keep parsed NFOs.
    pub(super) fn invalidate_names(&mut self) {
        self.directories.clear();
    }

    pub(super) fn refresh(&mut self, cards: &[Card]) {
        let mut groups: HashMap<&Path, Vec<&CopyFile>> = HashMap::new();
        for video in cards.iter().flat_map(|c| &c.files) {
            if video.available
                && scan::is_video(&video.path)
                && let Some(dir) = video.path.parent()
            {
                groups.entry(dir).or_default().push(video);
            }
        }
        let mut old_dirs = std::mem::take(&mut self.directories);
        let mut old_entries = std::mem::take(&mut self.entries);
        for (dir, videos) in groups {
            let Some(stamp) = files::directory(dir) else {
                continue;
            };
            // A periodic refresh also works on volumes with coarse timestamps.
            let cached = old_dirs.remove(dir).filter(|old| {
                (!old.shared_names || (old.names.len() > 1 && videos.len() > 1))
                    && old.stamp == stamp
                    && old.scanned.elapsed() < Duration::from_secs(300)
                    && videos.iter().all(|v| old.names.contains_key(stem(&v.path)))
            });
            let Some(folder) = cached.or_else(|| Directory::discover(dir, stamp, &videos)) else {
                continue;
            };
            for video in videos {
                let names = &folder.names[stem(&video.path)];
                if (names.nfo.is_none() && names.images.is_empty()) || !files::video(video) {
                    continue;
                }
                let mut entry = old_entries.remove(&video.path).unwrap_or_default();
                entry.refresh(names);
                self.entries.insert(video.path.clone(), entry);
            }
            self.directories.insert(dir.to_owned(), folder);
        }
    }

    pub(super) fn get(&self, card: &Card) -> Option<&Data> {
        card.files
            .iter()
            .filter(|f| f.available)
            .filter_map(|f| self.entries.get(&f.path).map(|e| &e.data))
            .filter(|d| d.movie.is_some() || d.poster.is_some())
            .min_by_key(|d| (d.movie.is_none(), d.poster.is_none()))
    }
}
