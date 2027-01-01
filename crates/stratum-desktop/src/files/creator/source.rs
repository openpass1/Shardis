//! Build the file list without reading payloads or retaining file handles.
use std::{
    collections::HashSet,
    ffi::OsStr,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, anyhow, ensure};
use shardis_engine::{create::check_name, metainfo::MAX_V1_PATH_COMPONENTS};

use crate::files::{self, Stamp};
use crate::handles::revision;

#[cfg(test)]
mod tests;

// Bound the preview, including empty directories and repeated long prefixes.
// The metainfo limits apply later, only to the user's selection.
const MAX_ENTRIES: usize = 65_536;
const MAX_PATH_BYTES: usize = 64 * 1024 * 1024;
const TOO_LARGE: &str = "Слишком много объектов или длинных путей. Выберите подпапку.";
const CHANGED: &str = "Исходные данные изменились. Выберите их заново.";

pub struct Source {
    root: PathBuf,
    name: String,
    multi: bool,
    items: Vec<Item>,
}

pub struct Item {
    path: Vec<String>,
    stamp: Stamp,
    revision: Option<i128>,
}

// File helpers also serve the download UI, where errors can contain paths.
// Do not forward those diagnostics or their cause chains to the creator.
fn unavailable<E>(_: E) -> anyhow::Error {
    anyhow!(crate::i18n::text(
        "Нет доступа к данным. Проверьте права, ссылки и занятость файлов."
    ))
}

fn cancelled(stop: &AtomicBool) -> Result<()> {
    if stop.load(Ordering::Acquire) {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            crate::i18n::text("Просмотр отменён"),
        )
        .into());
    }
    Ok(())
}

fn component(name: &OsStr) -> Result<String> {
    let name = name
        .to_str()
        .context(crate::i18n::text("Имя не представимо в UTF-8"))?;
    check_name(name).map_err(|_| anyhow!(crate::i18n::text("Недопустимое имя для Windows")))?;
    Ok(name.to_owned())
}

fn existing(path: &Path) -> Result<fs::Metadata> {
    let parent = path
        .parent()
        .context(crate::i18n::text("Выберите файл или папку"))?;
    files::check_directory(parent).map_err(unavailable)?;
    let attr = files::attributes(path).map_err(unavailable)?;
    attr.context(crate::i18n::text(CHANGED))
}

impl Item {
    pub fn path(&self) -> &[String] {
        &self.path
    }

    pub fn size(&self) -> u64 {
        self.stamp.size
    }

    fn scan(path: &Path, relative: Vec<String>) -> Result<Self> {
        let (file, stamp) = files::open_released(path).map_err(unavailable)?;
        let current = files::inspect_file(path).map_err(unavailable)?;
        ensure!(current.as_ref() == Some(&stamp), crate::i18n::text(CHANGED));
        Ok(Self {
            path: relative,
            stamp,
            revision: revision(&file),
        })
    }

    fn check(&self, path: &Path, file: &File, stamp: &Stamp) -> Result<()> {
        // Check both the open object and its current name. A matching size
        // and mtime alone are insufficient after a rename or replacement.
        ensure!(stamp == &self.stamp, crate::i18n::text(CHANGED));
        ensure!(self.revision == revision(file), crate::i18n::text(CHANGED));
        let current = files::inspect_file(path).map_err(unavailable)?;
        ensure!(current.as_ref() == Some(stamp), crate::i18n::text(CHANGED));
        Ok(())
    }
}

struct Scan<'a> {
    stop: &'a AtomicBool,
    remaining_entries: usize,
    remaining_bytes: usize,
    items: Vec<Item>,
}

impl Scan<'_> {
    fn walk(&mut self, dir: &Path, relative: &mut Vec<String>) -> Result<()> {
        cancelled(self.stop)?;
        files::check_directory(dir).map_err(unavailable)?;
        let entries = fs::read_dir(dir).map_err(unavailable)?;
        files::check_directory(dir).map_err(unavailable)?;
        let prefix: usize = relative.iter().map(|s| size_of::<String>() + s.len()).sum();
        let mut names = Vec::new();
        let mut keys = HashSet::new();
        for entry in entries {
            cancelled(self.stop)?;
            ensure!(
                relative.len() < MAX_V1_PATH_COMPONENTS,
                crate::i18n::text("Слишком глубокий путь. Выберите подпапку.")
            );
            let name = component(&entry.map_err(unavailable)?.file_name())?;
            self.remaining_entries = self
                .remaining_entries
                .checked_sub(1)
                .context(crate::i18n::text(TOO_LARGE))?;
            let cost = prefix + size_of::<String>() + name.len();
            self.remaining_bytes = self
                .remaining_bytes
                .checked_sub(cost)
                .context(crate::i18n::text(TOO_LARGE))?;
            // A file and a directory also compete for the same Windows name.
            ensure!(
                keys.insert(name.to_uppercase()),
                crate::i18n::text("Имена файлов или папок совпадают в Windows")
            );
            names.push(name);
        }
        drop(keys);
        // Sort by UTF-8 components, independent of the filesystem's order.
        cancelled(self.stop)?;
        names.sort_unstable();
        for name in names {
            cancelled(self.stop)?;
            let path = dir.join(&name);
            let attr = existing(&path)?;
            relative.push(name);
            if attr.is_dir() {
                self.walk(&path, relative)?;
            } else {
                ensure!(
                    attr.is_file(),
                    crate::i18n::text("Можно выбрать только обычные файлы")
                );
                self.items.push(Item::scan(&path, relative.clone())?);
            }
            relative.pop();
        }
        Ok(())
    }
}

impl Source {
    pub fn scan(path: &Path, stop: &AtomicBool) -> Result<Self> {
        cancelled(stop)?;
        let name = component(
            path.file_name()
                .context(crate::i18n::text("Выберите файл или папку"))?,
        )?;
        let attr = existing(path)?;
        let items = if attr.is_dir() {
            let mut scan = Scan {
                stop,
                remaining_entries: MAX_ENTRIES,
                remaining_bytes: MAX_PATH_BYTES,
                items: Vec::new(),
            };
            scan.walk(path, &mut Vec::new())?;
            ensure!(
                !scan.items.is_empty(),
                crate::i18n::text("В папке нет файлов")
            );
            scan.items
        } else {
            ensure!(
                attr.is_file(),
                crate::i18n::text("Выберите обычный файл или папку")
            );
            vec![Item::scan(path, vec![name.clone()])?]
        };
        cancelled(stop)?;
        Ok(Self {
            root: path.to_owned(),
            name,
            multi: attr.is_dir(),
            items,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn is_multi(&self) -> bool {
        self.multi
    }

    pub fn items(&self) -> &[Item] {
        &self.items
    }

    fn locate(&self, index: usize) -> Result<(&Item, PathBuf)> {
        let item = self
            .items
            .get(index)
            .context(crate::i18n::text("Неверный номер файла"))?;
        let mut path = self.root.clone();
        if self.multi {
            path.extend(&item.path);
        }
        Ok((item, path))
    }

    pub(super) fn open(&self, index: usize) -> Result<File> {
        let (item, path) = self.locate(index)?;
        let (file, stamp) = files::open_released(&path).map_err(unavailable)?;
        item.check(&path, &file, &stamp)?;
        Ok(file)
    }

    pub(super) fn check(&self, index: usize, file: &File) -> Result<()> {
        let (item, path) = self.locate(index)?;
        let attr = file.metadata().map_err(unavailable)?;
        let stamp = files::read_stamp(&path, &attr, Some(file)).map_err(unavailable)?;
        item.check(&path, file, &stamp)
    }

    pub(super) fn check_output(&self, path: &Path) -> Result<()> {
        let name = component(
            path.file_name()
                .context(crate::i18n::text("Укажите имя нового файла"))?,
        )?;
        let parent = path
            .parent()
            .context(crate::i18n::text("Укажите папку сохранения"))?;
        files::check_directory(parent).map_err(unavailable)?;
        ensure!(
            files::attributes(path).map_err(unavailable)?.is_none(),
            crate::i18n::text("Укажите новое имя. Перезапись запрещена.")
        );
        let attr = existing(&self.root)?;
        let valid = (self.multi && attr.is_dir()) || (!self.multi && attr.is_file());
        ensure!(valid, crate::i18n::text(CHANGED));
        // Resolve aliases such as Windows short names only after rejecting
        // symlinks, junctions and parent traversals in both paths.
        let root = files::normalized(&self.root.canonicalize().map_err(unavailable)?);
        let target = parent.canonicalize().map_err(unavailable)?.join(name);
        for part in target.ancestors() {
            ensure!(
                files::normalized(part) != root,
                crate::i18n::text("Сохраните .torrent вне исходной папки")
            );
        }
        Ok(())
    }
}
