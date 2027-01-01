use std::{
    fs::{self, File, Metadata},
    io::{ErrorKind, Read},
    path::{Component, Path, PathBuf, Prefix},
    sync::atomic::{AtomicBool, Ordering},
    time::SystemTime,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use shardis_engine::create::check_name;

use super::{Client, LIMIT, UNSAFE};

const CHANGED: &str = "Профиль изменился. Закройте исходный клиент и повторите поиск";
const READ: &str = "Служебный файл недоступен. Закройте исходный клиент и проверьте папку";

// A copied Classic profile may contain old drive letters. Parse these
// paths without probing any drive, while still rejecting UNC/device paths.
fn parse_drive(path: &Path) -> Result<Option<u8>> {
    ensure!(
        path.is_absolute()
            && path.as_os_str().len() <= 32_767 * 4
            && path.components().take(257).count() <= 256,
        crate::i18n::text(UNSAFE)
    );
    let mut drive = None;
    for part in path.components() {
        match part {
            Component::Prefix(prefix) => {
                let (Prefix::Disk(letter) | Prefix::VerbatimDisk(letter)) = prefix.kind() else {
                    bail!(crate::i18n::text(UNSAFE));
                };
                drive = Some(letter);
            }
            Component::Normal(name) => {
                check_name(name.to_str().context(crate::i18n::text(UNSAFE))?)
                    .map_err(|_| anyhow!(crate::i18n::text(UNSAFE)))?;
            }
            Component::RootDir => (),
            _ => bail!(crate::i18n::text(UNSAFE)),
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
        let drive = parse_drive(path)?.context(crate::i18n::text(UNSAFE))?;
        let root = [drive as u16, b':' as u16, b'\\' as u16, 0];
        // Removable, fixed, optical, or RAM drive. Reject network mappings.
        // SAFETY: root is a NUL-terminated drive root, live until return.
        #[allow(unsafe_code)]
        let kind = unsafe { GetDriveTypeW(root.as_ptr()) };
        ensure!(matches!(kind, 2 | 3 | 5 | 6), crate::i18n::text(UNSAFE));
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
}

fn stamp(meta: &Metadata, directory: bool) -> Result<Stamp> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        ensure!(
            meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
            crate::i18n::text(UNSAFE)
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
        crate::i18n::text(UNSAFE)
    );
    Ok(Stamp {
        len: meta.len(),
        modified: meta.modified().context(crate::i18n::text(READ))?,
        created: meta.created().ok(),
        #[cfg(unix)]
        identity: (meta.dev(), meta.ino()),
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
            Err(_) => bail!(crate::i18n::text(READ)),
        };
        let last = at == path;
        let version = stamp(&meta, !last || directory)?;
        if last {
            return Ok(Some(version));
        }
    }
    bail!(crate::i18n::text(UNSAFE))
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
        let missing = crate::i18n::text("Файл или папка недоступны");
        inspect(path, directory)?.context(missing)?;
        let path = path.canonicalize().context(missing)?;
        local(&path)?;
        #[cfg(windows)]
        let path = PathBuf::from(path.to_str().context(missing)?.to_uppercase());
        Ok(path)
    }

    let profile = resolved(profile, true)?;
    let source = resolved(source, multi)?;
    ensure!(
        !source.starts_with(&profile) && !profile.starts_with(&source),
        crate::i18n::text("Выберите папку за пределами профиля клиента")
    );
    Ok(())
}

// Read bounded copies into memory. Revalidate the whole set (including
// absence of SQLite journals) before publishing any results to the UI.
pub(super) struct Snapshot<'a> {
    cancel: &'a AtomicBool,
    remaining: u64,
    watched: Vec<(PathBuf, bool, Option<Stamp>)>,
}

impl<'a> Snapshot<'a> {
    pub(super) fn new(cancel: &'a AtomicBool) -> Self {
        Self {
            cancel,
            remaining: 256 * 1024 * 1024,
            watched: Vec::new(),
        }
    }

    pub(super) fn running(&self) -> Result<()> {
        ensure!(
            !self.cancel.load(Ordering::Acquire),
            crate::i18n::text("Поиск отменён")
        );
        Ok(())
    }

    pub(super) fn directory(&mut self, path: &Path) -> Result<()> {
        let version =
            inspect(path, true)?.context(crate::i18n::text("Папка профиля не найдена"))?;
        self.watched.push((path.to_owned(), true, Some(version)));
        Ok(())
    }

    pub(super) fn probe(&mut self, path: &Path) -> Result<Option<u64>> {
        let version = inspect(path, false)?;
        let len = version.as_ref().map(|v| v.len);
        self.watched.push((path.to_owned(), false, version));
        Ok(len)
    }

    pub(super) fn read(&mut self, path: &Path, limit: usize) -> Result<Vec<u8>> {
        self.running()?;
        let expected = inspect(path, false)?.context(crate::i18n::text(READ))?;
        let len = expected.len;
        ensure!(
            len <= limit as u64 && len <= self.remaining,
            crate::i18n::text(LIMIT)
        );
        self.remaining -= len;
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
        let mut input = options.open(path).context(crate::i18n::text(READ))?;
        ensure!(
            stamp(&input.metadata().context(crate::i18n::text(READ))?, false)? == expected,
            crate::i18n::text(CHANGED)
        );
        let mut copy = vec![0; len as usize];
        for chunk in copy.chunks_mut(128 * 1024) {
            self.running()?;
            input
                .read_exact(chunk)
                .context(crate::i18n::text(CHANGED))?;
        }
        ensure!(
            stamp(&input.metadata().context(crate::i18n::text(READ))?, false)? == expected,
            crate::i18n::text(CHANGED)
        );
        self.watched.push((path.to_owned(), false, Some(expected)));
        Ok(copy)
    }

    pub(super) fn check(self) -> Result<()> {
        self.running()?;
        for (path, directory, version) in &self.watched {
            self.running()?;
            ensure!(
                inspect(path, *directory)? == *version,
                crate::i18n::text(CHANGED)
            );
        }
        Ok(())
    }
}
