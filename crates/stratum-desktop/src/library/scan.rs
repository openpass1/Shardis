//! Metadata-only discovery. A failed traversal must never look like an empty folder.
mod names;
#[cfg(test)]
mod tests;
mod titles;

use std::{
    fs::{self, Metadata},
    io::ErrorKind,
    path::{Component, Path, PathBuf},
    time::UNIX_EPOCH,
};

pub(super) use names::{normalize, part_numbers, same_title};
pub(super) use titles::{lookup_queries, lookup_titles};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Video {
    pub path: PathBuf,
    pub title: String,
    pub year: Option<i32>,
    pub size: u64,
    /// Milliseconds since the Unix epoch, for detecting ongoing copies.
    pub modified: i64,
    pub identity: Option<String>,
}

#[derive(Debug, Default)]
pub(super) struct Scan {
    pub files: Vec<Video>,
    /// An unreadable root, interrupted subtree or individual unreadable file.
    pub inaccessible: Vec<PathBuf>,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Status {
    Present(Video),
    Missing,
    Inaccessible,
}

pub(super) fn has_video_extension(path: &Path) -> bool {
    // .ts also denotes TypeScript. Don't guess its contents from the suffix.
    const VIDEO: &[&str] = &[
        "mkv", "mp4", "avi", "mov", "m4v", "wmv", "mpg", "mpeg", "webm", "m2ts", "mts", "vob",
        "flv", "ogm", "divx",
    ];
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| VIDEO.iter().any(|e| ext.eq_ignore_ascii_case(e)))
}

/// Pure name filter shared with the queue. Do not stat files on the UI thread.
pub(super) fn is_video(path: &Path) -> bool {
    has_video_extension(path)
        && path
            .file_stem()
            .and_then(|s| s.to_str())
            .is_some_and(names::feature)
        && !path.parent().is_some_and(names::skip_folder)
}

fn linked(meta: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    meta.is_symlink()
}

// Inspect the original spelling, including every ancestor. Canonicalizing first
// would silently accept a junction, including one in a user-selected root.
fn ordinary_directory(dir: &Path) -> bool {
    if !dir.is_absolute() || dir.components().any(|c| matches!(c, Component::ParentDir)) {
        return false;
    }
    let mut at = PathBuf::new();
    for part in dir.components() {
        #[cfg(windows)]
        if let Component::Prefix(prefix) = part {
            use std::path::Prefix;
            if matches!(prefix.kind(), Prefix::DeviceNS(_) | Prefix::Verbatim(_)) {
                return false;
            }
        }
        at.push(part);
        if matches!(part, Component::Prefix(_)) {
            continue;
        }
        if !at
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && !linked(&m))
        {
            return false;
        }
    }
    true
}

// Filesystems can recycle an ID immediately after deletion. Use the optional
// birth time, which survives a rename, to distinguish a newly created file.
fn identity_key(volume: u64, index: u64, meta: &Metadata) -> String {
    let created = meta
        .created()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |time| time.as_nanos());
    format!("{volume}:{index}:{created}")
}

#[cfg(unix)]
fn identity(_: &Path, meta: &Metadata) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    (meta.nlink() == 1 && meta.ino() != 0).then(|| identity_key(meta.dev(), meta.ino(), meta))
}

#[cfg(windows)]
fn identity(path: &Path, meta: &Metadata) -> Option<String> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;

    // Ask for metadata access only. Some volumes don't provide a stable file
    // index. Hard links also cannot be unambiguously tracked by this key.
    let handle = fs::OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
        .ok()?;
    let current = handle.metadata().ok()?;
    if linked(&current)
        || current.len() != meta.len()
        || current.modified().ok() != meta.modified().ok()
    {
        return None;
    }
    let info = winapi_util::file::information(&handle).ok()?;
    (info.number_of_links() == 1 && info.file_index() != 0)
        .then(|| identity_key(info.volume_serial_number(), info.file_index(), meta))
}

fn describe(path: &Path, meta: &Metadata) -> Status {
    if !meta.is_file() || meta.len() == 0 || !is_video(path) {
        return Status::Missing;
    }
    let Ok(timestamp) = meta.modified() else {
        return Status::Inaccessible;
    };
    let modified = match timestamp.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    };
    let (title, year) = names::title_year(path);
    Status::Present(Video {
        path: path.to_owned(),
        title,
        year,
        size: meta.len(),
        modified,
        identity: identity(path, meta),
    })
}

/// A former torrent may have no monitored root. Check just this path, without
/// importing neighbours. Missing storage is not proof of a file deletion.
pub(super) fn probe(path: &Path) -> Status {
    let Some(parent) = path.parent().filter(|dir| ordinary_directory(dir)) else {
        return Status::Inaccessible;
    };
    match path.symlink_metadata() {
        Ok(meta) if !linked(&meta) => describe(path, &meta),
        Err(e) if e.kind() == ErrorKind::NotFound && ordinary_directory(parent) => Status::Missing,
        _ => Status::Inaccessible,
    }
}

/// A former torrent may have lived in its own subfolder. A missing child
/// under an accessible download root confirms deletion. A missing root
/// (for example a disconnected disk) or a junction proves nothing.
pub(super) fn probe_under(path: &Path, root: &Path) -> Status {
    let status = probe(path);
    if status != Status::Inaccessible || !ordinary_directory(root) {
        return status;
    }
    let Ok(relative) = path.strip_prefix(root) else {
        return status;
    };
    let mut at = root.to_path_buf();
    for part in relative.components() {
        let Component::Normal(name) = part else {
            return status;
        };
        at.push(name);
        match at.symlink_metadata() {
            Ok(meta) if meta.is_dir() && !linked(&meta) => (),
            Err(error) if error.kind() == ErrorKind::NotFound && ordinary_directory(root) => {
                return Status::Missing;
            }
            _ => return status,
        }
    }
    status
}

pub(super) fn walk(root: &Path, recursive: bool) -> Scan {
    let mut result = Scan::default();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        if !ordinary_directory(&dir) {
            result.inaccessible.push(dir);
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            result.inaccessible.push(dir);
            continue;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                // We don't know the missing entry's name. Protect this whole
                // directory, and continue scanning the other pending folders.
                result.inaccessible.push(dir);
                break;
            };
            let path = entry.path();
            // DirEntry::metadata does not follow symlinks.
            let Ok(meta) = entry.metadata() else {
                result.inaccessible.push(path);
                continue;
            };
            if linked(&meta) {
                result.inaccessible.push(path);
            } else if meta.is_dir() {
                if recursive && !names::skip_folder(&path) {
                    pending.push(path);
                }
            } else {
                match describe(&path, &meta) {
                    Status::Present(video) => result.files.push(video),
                    Status::Inaccessible => result.inaccessible.push(path),
                    Status::Missing => (),
                }
            }
        }
    }
    result
}
