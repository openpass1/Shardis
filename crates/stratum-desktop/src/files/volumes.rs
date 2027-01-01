//! A drive letter is a route to the data, never its identity. The manifest
//! pins the volume GUID (when available) and already contains the volume
//! serial and file ID in every stamp, including pre-1.0.2 manifests.
use super::{
    Meta, Ownership, Torrent, available, check_directory, inspect_file, normalized, output,
    selected,
};
use anyhow::{Context, Result, ensure};
use std::{
    collections::HashSet,
    fmt, fs,
    path::{Path, PathBuf},
};

mod space;
#[cfg(test)]
mod tests;
#[cfg(windows)]
mod windows;
pub(crate) use space::check_space;
pub use space::{Space, estimate};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Volume {
    serial: u64,
    pub(super) guid: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Disconnected {
    Absent,
    Changed,
}

impl std::error::Error for Disconnected {}

impl fmt::Display for Disconnected {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(crate::i18n::text(match self {
            Self::Absent => "Диск недоступен. Подключите его и нажмите «Продолжить». Если буква изменилась, выберите «Указать папку на диске…»",
            Self::Changed => "По этому пути подключён другой диск. Подключите исходный диск или выберите «Указать папку на диске…»",
        }))
    }
}

impl Disconnected {
    pub(crate) fn record(self, key: &str) {
        let reason = match self {
            Self::Absent => "unavailable",
            Self::Changed => "changed",
        };
        crate::recheck::event(key, "volume", reason, None, 0, None);
    }
}

// Only missing leaf directories may be absent. Permission, media and I/O
// errors must never be treated as permission to recreate a directory.
fn existing(path: &Path) -> Result<&Path, Disconnected> {
    for dir in path.ancestors().take_while(|d| d.is_absolute()) {
        match fs::symlink_metadata(dir) {
            Ok(attr) if attr.is_dir() => return Ok(dir),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => break,
        }
    }
    Err(Disconnected::Absent)
}

#[cfg(test)]
fn data_dir() -> std::io::Result<tempfile::TempDir> {
    match std::env::var_os("SHARDIS_TEST_EXFAT") {
        Some(dir) => tempfile::tempdir_in(dir),
        None => tempfile::tempdir(),
    }
}

impl Volume {
    pub(super) fn read(path: &Path) -> Result<Self, Disconnected> {
        let dir = existing(path)?;
        #[cfg(windows)]
        {
            windows::read(dir)
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(Self {
                serial: fs::metadata(dir).map_err(|_| Disconnected::Absent)?.dev(),
                guid: None,
            })
        }
    }

    fn matches(&self, current: &Self) -> bool {
        self.serial == current.serial && (self.guid.is_none() || self.guid == current.guid)
    }

    pub(crate) fn check(&self, dir: &Path) -> Result<(), Disconnected> {
        if self.matches(&Self::read(dir)?) {
            Ok(())
        } else {
            Err(Disconnected::Changed)
        }
    }
}

impl Ownership {
    pub(super) fn volume(&self, t: &Torrent) -> Result<Volume> {
        let volume = Volume::read(output(t)?)?;
        if let Some(first) = self.files.values().next() {
            let pinned = Volume {
                serial: first.identity[0],
                guid: self.volume_guid.clone(),
            };
            ensure!(pinned.matches(&volume), Disconnected::Changed);
        }
        Ok(volume)
    }
}

pub(crate) fn bound(t: &Torrent) -> Result<Volume> {
    if let Some(source) = &t.original {
        super::original::manifest(t, source.files.len())?.volume(t)
    } else {
        Ownership::load(t)?.volume(t)
    }
}

pub(crate) fn disconnected(t: &Torrent) -> Option<Disconnected> {
    bound(t).err()?.downcast().ok()
}

/// Rebinding a folder never grants permission to adopt or recreate a file.
/// Check the same identities as a normal start, including read-only imports.
pub(crate) fn reconnect(
    t: &Torrent,
    meta: &Meta,
    cache: &Path,
    busy: &HashSet<String>,
) -> Result<()> {
    let root = output(t)?;
    check_directory(root)?;
    ensure!(root.is_dir(), Disconnected::Absent);
    let reserved = normalized(
        cache
            .parent()
            .context(crate::i18n::text("Нет папки профиля"))?,
    ) + "/";
    let mut map = if t.original.is_some() {
        super::original::manifest(t, meta.files.len())?
    } else {
        Ownership::load(t)?
    };
    let volume = map.volume(t)?;
    for (index, file) in meta
        .files
        .iter()
        .enumerate()
        .filter(|(_, file)| selected(&t.files, file.id))
    {
        let name = match &t.original {
            Some(source) => source
                .files
                .get(index)
                .context(crate::i18n::text("Неизвестный файл раздачи"))?,
            None => &file.name,
        };
        let path: PathBuf = root.join(name);
        ensure!(
            !normalized(&path).starts_with(&reserved),
            crate::i18n::text("Выберите папку за пределами профиля клиента")
        );
        ensure!(
            available(&path, busy)?,
            crate::tr_format!(
                "Этот файл уже принадлежит другой раздаче — {}",
                "This file already belongs to another torrent — {}",
                name
            )
        );
        let current = inspect_file(&path)?;
        ensure!(
            map.files
                .get(&file.id)
                .zip(current.as_ref())
                .is_some_and(|(old, now)| {
                    old.same_file(now) && (!map.reused.contains(&file.id) || old == now)
                }),
            crate::i18n::text("В выбранной папке нет прежних файлов раздачи. Путь не изменён")
        );
    }
    if t.original.is_some() {
        super::original::Original::open(t, meta)?;
    } else if map.owns_root || map.volume_guid != volume.guid {
        // Choosing a directory is never a grant to delete that directory.
        // It is safe to narrow this permission even if the queue save fails.
        map.owns_root = false;
        map.volume_guid = volume.guid;
        map.save(t)?;
    }
    Ok(())
}
