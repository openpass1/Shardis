use std::{
    fs::{self, File, Metadata},
    io::{ErrorKind, Read},
    path::{Component, Path, PathBuf, Prefix},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use sha2::{Digest, Sha256};
use shardis_engine::create::check_name;

use super::{
    Candidate, Client, LIMIT, MAGNET, UNAVAILABLE, UNSAFE,
    problem::{self, Problem},
};

const CHANGED: Problem = problem::profile(
    "profile_changed",
    "Профиль изменился. Закройте исходный клиент и повторите поиск",
);
const READ: Problem = problem::profile(
    "profile_read",
    "Служебный файл недоступен. Закройте исходный клиент и проверьте папку",
);
const CANCELLED: Problem = problem::profile("cancelled", "Поиск отменён");
const CHUNK: usize = 128 * 1024;

// A copied Classic profile may contain old drive letters. Parse these
// paths without probing any drive, while still rejecting UNC/device paths.
fn parse_drive(path: &Path) -> Result<Option<u8>> {
    ensure!(
        path.is_absolute()
            && path.as_os_str().len() <= 32_767 * 4
            && path.components().take(257).count() <= 256,
        UNSAFE
    );
    let mut drive = None;
    for part in path.components() {
        match part {
            Component::Prefix(prefix) => {
                let (Prefix::Disk(letter) | Prefix::VerbatimDisk(letter)) = prefix.kind() else {
                    bail!(UNSAFE);
                };
                drive = Some(letter);
            }
            Component::Normal(name) => {
                check_name(name.to_str().context(UNSAFE)?).map_err(|_| anyhow!(UNSAFE))?;
            }
            Component::RootDir => (),
            _ => bail!(UNSAFE),
        }
    }
    Ok(drive)
}

pub(super) fn path_syntax(path: &Path) -> Result<()> {
    parse_drive(path).map(|_| ())
}

// Require a current local drive for every path we actually use. inspect()
// repeats this check before the first filesystem operation on each path.
pub(super) fn local(path: &Path) -> Result<()> {
    #[cfg(not(windows))]
    {
        path_syntax(path)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::GetDriveTypeW;
        let drive = parse_drive(path)?.context(UNSAFE)?;
        let root = [drive as u16, b':' as u16, b'\\' as u16, 0];
        // Removable, fixed, optical, or RAM drive. Reject network mappings.
        // SAFETY: root is a NUL-terminated drive root, live until return.
        #[allow(unsafe_code)]
        let kind = unsafe { GetDriveTypeW(root.as_ptr()) };
        ensure!(kind > 1, problem::DRIVE_UNAVAILABLE);
        ensure!(matches!(kind, 2 | 3 | 5 | 6), UNSAFE);
        Ok(())
    }
}

#[derive(Eq, PartialEq)]
struct Stamp {
    len: u64,
    modified: SystemTime,
    created: Option<SystemTime>,
    #[cfg(unix)]
    identity: (u64, u64),
    #[cfg(unix)]
    changed: (i64, i64),
}

fn stamp(meta: &Metadata, directory: bool) -> Result<Stamp> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        ensure!(
            meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
            UNSAFE
        );
    }
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    ensure!(
        if directory {
            meta.is_dir()
        } else {
            meta.is_file()
        },
        UNSAFE
    );
    Ok(Stamp {
        len: meta.len(),
        modified: meta.modified().context(READ)?,
        created: meta.created().ok(),
        #[cfg(unix)]
        identity: (meta.dev(), meta.ino()),
        #[cfg(unix)]
        changed: (meta.ctime(), meta.ctime_nsec()),
    })
}

fn inspect(path: &Path, directory: bool) -> Result<Option<Stamp>> {
    local(path)?;
    let mut at = PathBuf::new();
    for part in path.components() {
        at.push(part);
        if matches!(part, Component::Prefix(_)) {
            continue;
        }
        let meta = match fs::symlink_metadata(&at) {
            Ok(meta) => meta,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(_) => bail!(READ),
        };
        let last = at == path;
        let version = stamp(&meta, !last || directory)?;
        if last {
            return Ok(Some(version));
        }
    }
    bail!(UNSAFE)
}

// Prefer an actual profile over an empty directory left by an old install.
// Apply the same drive and link checks even when choosing the initial tab.
pub(in crate::importer) fn present(client: Client, profile: &Path) -> bool {
    let exists = |name: &str, directory| {
        inspect(&profile.join(name), directory).is_ok_and(|stamp| stamp.is_some())
    };
    match client {
        Client::Utorrent | Client::Bittorrent => exists("resume.dat", false),
        Client::Qbittorrent => exists("torrents.db", false) || exists("BT_backup", true),
    }
}

// Called only for selected rows on Verify and again on Import. Check the
// current drive mapping and each component before resolving local aliases.
// OriginalPlan separately checks every file, its identity and Shardis' cache.
pub(in crate::importer) fn check_source(profile: &Path, source: &Path, multi: bool) -> Result<()> {
    fn resolved(path: &Path, directory: bool) -> Result<PathBuf> {
        inspect(path, directory)
            .map_err(|e| {
                if e.downcast_ref::<Problem>() == Some(&UNSAFE) {
                    e
                } else {
                    anyhow!(UNAVAILABLE)
                }
            })?
            .context(UNAVAILABLE)?;
        let path = path.canonicalize().context(UNAVAILABLE)?;
        local(&path)?;
        #[cfg(windows)]
        let path = PathBuf::from(path.to_str().context(UNAVAILABLE)?.to_uppercase());
        Ok(path)
    }

    let profile = resolved(profile, true)?;
    let source = resolved(source, multi)?;
    ensure!(
        !source.starts_with(&profile) && !profile.starts_with(&source),
        problem::path(
            "profile_overlap",
            "Выберите папку за пределами профиля клиента"
        )
    );
    Ok(())
}

fn open(path: &Path) -> Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
        };
        options
            .share_mode(FILE_SHARE_READ)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    options.open(path).context(READ)
}

struct Watch {
    path: PathBuf,
    directory: bool,
    version: Option<Stamp>,
    digest: Option<[u8; 32]>,
}

impl Watch {
    fn check(&self) -> Result<()> {
        ensure!(
            inspect(&self.path, self.directory).context(CHANGED)? == self.version,
            CHANGED
        );
        Ok(())
    }

    // Hash only the bounded profile files we consumed. Directory and
    // absence probes (including the alternative SQLite store) stay cheap.
    fn pin(&self, cancel: &AtomicBool) -> Result<Option<File>> {
        self.check()?;
        let Some(expected) = self.digest else {
            return Ok(None);
        };
        let mut file = open(&self.path).context(CHANGED)?;
        let version = self.version.as_ref().context(CHANGED)?;
        let mut left = version.len as usize;
        let mut buffer = vec![0; left.min(CHUNK)];
        let mut hash = Sha256::new();
        while left > 0 {
            ensure!(!cancel.load(Ordering::Acquire), CANCELLED);
            let n = left.min(CHUNK);
            file.read_exact(&mut buffer[..n]).context(CHANGED)?;
            hash.update(&buffer[..n]);
            left -= n;
        }
        let digest: [u8; 32] = hash.finalize().into();
        ensure!(
            digest == expected
                && stamp(&file.metadata().context(CHANGED)?, false).context(CHANGED)? == *version,
            CHANGED
        );
        Ok(Some(file))
    }
}

#[derive(Default)]
struct Dependencies {
    common: Vec<Watch>,
    rows: Vec<Vec<Watch>>,
}

#[derive(Clone)]
pub(in crate::importer) struct ProfileStamp(Arc<Dependencies>);

pub(in crate::importer) struct Session<'a> {
    files: &'a Dependencies,
    cancel: &'a AtomicBool,
    _common: Vec<File>,
}

pub(in crate::importer) struct RowGuard<'a> {
    common: &'a [Watch],
    row: &'a [Watch],
    _handles: Vec<File>,
}

impl RowGuard<'_> {
    /// Recheck names and negative probes after a potentially long payload
    /// scan. A read handle cannot prevent a new database or WAL appearing.
    pub(in crate::importer) fn confirm(&self) -> Result<()> {
        for item in self.common.iter().chain(self.row) {
            item.check()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        self._handles.len()
    }
}

impl ProfileStamp {
    /// Once per Verify or Commit. Keep the read-only resume.dat or database
    /// open to exclude writers on Windows, even while the worker is paused.
    pub(in crate::importer) fn begin<'a>(&'a self, cancel: &'a AtomicBool) -> Result<Session<'a>> {
        ensure!(!cancel.load(Ordering::Acquire), CANCELLED);
        let mut handles = Vec::new();
        for item in &self.0.common {
            handles.extend(item.pin(cancel)?);
        }
        Ok(Session {
            files: &self.0,
            cancel,
            _common: handles,
        })
    }
}

impl Session<'_> {
    /// Keep these handles until the selected row has been checked or added.
    /// At most one .torrent and one .fastresume are held per row.
    pub(in crate::importer) fn check(&self, index: usize) -> Result<RowGuard<'_>> {
        ensure!(!self.cancel.load(Ordering::Acquire), CANCELLED);
        let row = self.files.rows.get(index).context(CHANGED)?;
        let mut handles = Vec::new();
        for item in row {
            handles.extend(item.pin(self.cancel)?);
        }
        for item in &self.files.common {
            item.check()?;
        }
        Ok(RowGuard {
            common: &self.files.common,
            row,
            _handles: handles,
        })
    }
}

// Read bounded copies into memory. Revalidate the whole set (including
// absence of SQLite journals) before publishing any results to the UI.
pub(super) struct Snapshot<'a> {
    cancel: &'a AtomicBool,
    remaining: u64,
    files: Dependencies,
}

impl<'a> Snapshot<'a> {
    pub(super) fn new(cancel: &'a AtomicBool) -> Self {
        Self {
            cancel,
            remaining: 256 * 1024 * 1024,
            files: Dependencies::default(),
        }
    }

    pub(super) fn running(&self) -> Result<()> {
        ensure!(!self.cancel.load(Ordering::Acquire), CANCELLED);
        Ok(())
    }

    pub(super) fn row(
        &mut self,
        load: impl FnOnce(&mut Self, &mut Candidate) -> Result<()>,
    ) -> Candidate {
        let index = self.files.rows.len();
        self.files.rows.push(Vec::new());
        Candidate::read(index, |item| load(self, item))
    }

    fn watch(
        &mut self,
        path: &Path,
        directory: bool,
        version: Option<Stamp>,
        digest: Option<[u8; 32]>,
    ) {
        let watches = self.files.rows.last_mut().unwrap_or(&mut self.files.common);
        watches.push(Watch {
            path: path.to_owned(),
            directory,
            version,
            digest,
        });
    }

    pub(super) fn directory(&mut self, path: &Path) -> Result<()> {
        let version = inspect(path, true)?.context(problem::profile(
            "missing_directory",
            "Папка профиля не найдена",
        ))?;
        self.watch(path, true, Some(version), None);
        Ok(())
    }

    pub(super) fn probe(&mut self, path: &Path) -> Result<Option<u64>> {
        let version = inspect(path, false)?;
        let len = version.as_ref().map(|v| v.len);
        self.watch(path, false, version, None);
        Ok(len)
    }

    pub(super) fn read(&mut self, path: &Path, limit: usize) -> Result<Vec<u8>> {
        self.read_bounded(path, limit, READ)
    }

    pub(super) fn torrent(&mut self, path: &Path, limit: usize) -> Result<Vec<u8>> {
        self.read_bounded(path, limit, MAGNET)
    }

    fn read_bounded(&mut self, path: &Path, limit: usize, missing: Problem) -> Result<Vec<u8>> {
        self.running()?;
        let expected = inspect(path, false)?.context(missing)?;
        let len = expected.len;
        ensure!(len <= limit as u64 && len <= self.remaining, LIMIT);
        self.remaining -= len;
        let mut input = open(path)?;
        ensure!(
            stamp(&input.metadata().context(READ)?, false)? == expected,
            CHANGED
        );
        let mut copy = vec![0; len as usize];
        for chunk in copy.chunks_mut(CHUNK) {
            self.running()?;
            input.read_exact(chunk).context(CHANGED)?;
        }
        ensure!(
            stamp(&input.metadata().context(READ)?, false)? == expected,
            CHANGED
        );
        self.watch(
            path,
            false,
            Some(expected),
            Some(Sha256::digest(&copy).into()),
        );
        Ok(copy)
    }

    pub(super) fn check(self) -> Result<ProfileStamp> {
        self.running()?;
        for item in self
            .files
            .common
            .iter()
            .chain(self.files.rows.iter().flatten())
        {
            self.running()?;
            item.check()?;
        }
        Ok(ProfileStamp(Arc::new(self.files)))
    }
}
