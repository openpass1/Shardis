//! Map a torrent's selected files to a download directory. All disk operations
//! use paths rebuilt from validated metainfo, never strings supplied by a row.
mod audit;
mod catalog;
pub mod creator;
mod native;
pub(crate) mod original;
mod original_plan;
pub(crate) mod scratch;
mod selection;
pub(crate) mod volumes;
pub use audit::Audit;
pub(crate) use audit::verify;
pub use catalog::{OriginalChecks, OriginalStamp, original_stamps};
pub(crate) use native::{
    FileProof, Native, active_options, before_native_start, before_shardis_start, mark_sparse,
    open_released,
};
pub use original_plan::OriginalPlan;
pub(crate) use selection::Selection;
pub use volumes::{Space, estimate};

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs,
    io::{ErrorKind, Write},
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use stratum_core::Torrent;

use crate::metainfo::{Meta, Preview, cache_binding, metadata_digest};

// File errors reach both the persistent queue status and the local log.
// Private cache names contain swarm IDs, including the parent of scratch files.
fn display_path(path: &Path) -> std::path::Display<'_> {
    if path.iter().any(|part| {
        part.to_str().is_some_and(|name| {
            name.ends_with(".original.torrent")
                || name.ends_with(".original.targets")
                || name.ends_with(".private.torrent")
                || name.ends_with(".private.targets")
                || name.ends_with(".private.parts")
        })
    }) {
        Path::new(crate::i18n::text("[кэш приватной раздачи]")).display()
    } else {
        path.display()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Stamp {
    identity: [u64; 2],
    created: Option<SystemTime>,
    pub(crate) size: u64,
    modified: SystemTime,
}

impl Stamp {
    pub(crate) fn update_after_write(
        &mut self,
        path: &Path,
        required_size: Option<u64>,
    ) -> Result<fs::File> {
        // Keep the checked file open until its journal revision is read.
        let (reader, current) = native::open_released(path)?;
        ensure!(
            self.same_file(&current) && required_size.is_none_or(|size| current.size == size),
            crate::tr_format!(
                "Файл изменился во время загрузки — {}",
                "The file changed during download — {}",
                display_path(path)
            )
        );
        *self = current;
        Ok(reader)
    }

    pub(crate) fn same_file(&self, other: &Self) -> bool {
        self.identity == other.identity && self.created == other.created
    }
}

pub(crate) fn read_stamp(
    path: &Path,
    attr: &fs::Metadata,
    _handle: Option<&fs::File>,
) -> Result<Stamp> {
    #[cfg(unix)]
    let (identity, links) = {
        use std::os::unix::fs::MetadataExt;
        ([attr.dev(), attr.ino()], attr.nlink())
    };
    #[cfg(windows)]
    let (identity, links) = {
        let temp;
        let file = if let Some(handle) = _handle {
            handle
        } else {
            temp = fs::File::open(path)?;
            &temp
        };
        let info = winapi_util::file::information(file)?;
        (
            [info.volume_serial_number(), info.file_index()],
            info.number_of_links(),
        )
    };
    ensure!(
        links == 1,
        crate::tr_format!(
            "У файла несколько жёстких ссылок. Выберите другую папку для {}",
            "The file has multiple hard links. Choose a different folder for {}",
            display_path(path)
        )
    );
    Ok(Stamp {
        identity,
        created: attr.created().ok(),
        size: attr.len(),
        modified: attr.modified()?,
    })
}

fn attributes(path: &Path) -> Result<Option<fs::Metadata>> {
    let attr = match path.symlink_metadata() {
        Ok(attr) => attr,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(e).with_context(|| {
                crate::tr_format!(
                    "Не удалось проверить {}",
                    "Could not verify {}",
                    display_path(path)
                )
            });
        }
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        ensure!(
            attr.file_attributes() & 0x400 == 0,
            crate::i18n::text("Путь содержит точку повторного анализа")
        );
    }
    ensure!(
        !attr.is_symlink(),
        crate::i18n::text("В пути обнаружена ссылка")
    );
    Ok(Some(attr))
}

fn check_directory(root: &Path) -> Result<()> {
    ensure!(
        root.is_absolute() && !root.components().any(|c| matches!(c, Component::ParentDir)),
        crate::i18n::text("Укажите полный путь к папке без переходов ..")
    );
    let mut path = PathBuf::new();
    for component in root.components() {
        path.push(component);
        if matches!(component, Component::Prefix(_)) {
            continue;
        }
        if let Some(attr) = attributes(&path)? {
            ensure!(
                attr.is_dir(),
                crate::tr_format!(
                    "Вместо папки найден файл {}",
                    "Expected a folder but found a file at {}",
                    display_path(&path)
                )
            );
        } else {
            break;
        }
    }
    Ok(())
}

pub(crate) fn inspect_file(path: &Path) -> Result<Option<Stamp>> {
    check_directory(
        path.parent()
            .context(crate::i18n::text("У файла нет папки"))?,
    )?;
    let Some(attr) = attributes(path)? else {
        return Ok(None);
    };
    ensure!(
        attr.is_file(),
        crate::tr_format!(
            "Вместо файла найдена папка или устройство {}",
            "Expected a file but found a folder or device at {}",
            display_path(path)
        )
    );
    Ok(Some(read_stamp(path, &attr, None)?))
}

pub fn selected(files: &[u32], id: u32) -> bool {
    files.is_empty() || files.binary_search(&id).is_ok()
}

pub fn output(t: &Torrent) -> Result<&Path> {
    Ok(Path::new(
        t.directory
            .as_deref()
            .context(crate::i18n::text("Не указана папка"))?,
    ))
}

fn legacy(t: &Torrent) -> bool {
    t.key.len() == 40
        && Path::new(&t.source)
            .file_name()
            .is_some_and(|name| name == format!("{}.torrent", t.key).as_str())
}

pub fn check_source(t: &Torrent, cache: &Path) -> Result<()> {
    let path = Path::new(&t.source);
    ensure!(
        matches!(t.key.len(), 40 | 64)
            && t.key.bytes().all(|c| c.is_ascii_hexdigit())
            && path.parent() == Some(cache)
            && (cache_binding(t).is_some()
                || (t.original.is_none()
                    && (legacy(t) || path == cache.join(format!("{}.v2.torrent", t.key))))),
        crate::i18n::text("Неверная папка метаданных")
    );
    check_directory(cache)?;
    inspect_file(path)?;
    Ok(())
}

pub(crate) fn normalized(path: &Path) -> String {
    path.components()
        .collect::<PathBuf>()
        .to_string_lossy()
        .replace('\\', "/")
        .to_uppercase()
}

pub fn names(t: &Torrent, m: &Meta) -> Result<impl Iterator<Item = String>> {
    let root = output(t)?.to_owned();
    Ok(m.files
        .iter()
        .filter(|f| selected(&t.files, f.id))
        .map(move |f| normalized(&root.join(&f.name))))
}

pub(crate) fn writable(t: &Torrent) -> Result<()> {
    ensure!(
        t.original.is_none() && !t.source.ends_with(".original.torrent"),
        crate::i18n::text("Исходные файлы доступны только для чтения")
    );
    Ok(())
}

pub(crate) fn mark_busy(
    busy: &mut HashSet<String>,
    t: &Torrent,
    meta: Option<&Meta>,
) -> Result<()> {
    let root = output(t)?;
    let mut insert = |name: &str| {
        let path = root.join(name);
        busy.insert(normalized(&path));
        if let Ok(Some(_)) = inspect_file(&path)
            && let Ok(real) = path.canonicalize()
        {
            busy.insert(normalized(&real));
        }
    };
    if let Some(original) = &t.original {
        // Keep the paths reserved even when the pinned metadata disappeared.
        for name in &original.files {
            insert(name);
        }
    } else {
        let meta = meta.context(crate::i18n::text(
            "Не удалось проверить занятые файлы другой раздачи",
        ))?;
        for file in &meta.files {
            if selected(&t.files, file.id) {
                insert(&file.name);
            }
        }
    }
    Ok(())
}

pub(crate) fn available(path: &Path, busy: &HashSet<String>) -> Result<bool> {
    if busy.contains(&normalized(path)) {
        return Ok(false);
    }
    if !busy.is_empty() && inspect_file(path)?.is_some() {
        return Ok(!busy.contains(&normalized(&path.canonicalize()?)));
    }
    Ok(true)
}

fn validate_files(meta: &Meta, files: &mut Vec<u32>) -> Result<()> {
    files.sort_unstable();
    files.dedup();
    ensure!(
        !files.is_empty()
            && meta.selected_size(files) > 0
            && files
                .iter()
                .all(|id| meta.files.binary_search_by_key(id, |f| f.id).is_ok()),
        crate::i18n::text("Выберите файлы для загрузки")
    );
    Ok(())
}

fn cache_path(preview: &Preview, cache: &Path) -> Result<PathBuf> {
    let key = &preview.meta.key;
    if !preview.meta.private && preview.hybrid_btih.is_none() {
        return Ok(cache.join(format!("{key}.v2.torrent")));
    }
    // A previous attempt can leave any subset of these three paths behind.
    // Treat even dangling links as occupied without following them.
    check_directory(cache)?;
    let mut stem = key.clone();
    if let Some(btih) = preview.hybrid_btih {
        stem.push_str(&format!(
            ".{}.hybrid",
            data_encoding::HEXLOWER.encode(&btih)
        ));
    }
    let marker = if preview.meta.private {
        stem.push('.');
        stem.push_str(&metadata_digest(&preview.bytes));
        ".private"
    } else {
        ""
    };
    'candidate: for index in 0..=u16::MAX {
        let suffix = if index == 0 {
            String::new()
        } else {
            format!(".{index}")
        };
        let path = cache.join(format!("{stem}{suffix}{marker}.torrent"));
        for ext in ["torrent", "targets", "parts"] {
            match path.with_extension(ext).symlink_metadata() {
                Ok(_) => continue 'candidate,
                Err(e) if e.kind() == ErrorKind::NotFound => (),
                Err(e) => return Err(e.into()),
            }
        }
        return Ok(path);
    }
    bail!(crate::i18n::text(
        "Нет свободного имени для метаданных раздачи"
    ))
}

/// Snapshot of the *specific* files to which an overwrite prompt applies.
#[derive(Debug, PartialEq, Eq)]
pub struct Plan {
    pub(crate) torrent: Torrent,
    pub(crate) parent: String,
    pub(crate) subfolder: bool,
    existing: BTreeMap<u32, Stamp>,
    owns_root: bool,
    volume: volumes::Volume,
}

impl Plan {
    pub fn conflicts(&self, meta: &Meta) -> Vec<String> {
        meta.files
            .iter()
            .filter(|f| self.existing.contains_key(&f.id))
            .map(|f| f.name.clone())
            .collect()
    }
    pub fn folder(&self) -> &str {
        self.torrent.directory.as_deref().unwrap_or_default()
    }
    pub fn new(
        preview: &Preview,
        cache: &Path,
        parent: &Path,
        mut files: Vec<u32>,
        subfolder: bool,
        busy: &HashSet<String>,
    ) -> Result<Self> {
        let meta = &preview.meta;
        validate_files(meta, &mut files)?;
        check_directory(parent)?;
        ensure!(
            parent.is_dir(),
            crate::i18n::text("Выберите существующую папку")
        );
        let root = if subfolder {
            parent.join(meta.folder_name())
        } else {
            parent.to_owned()
        };
        check_directory(&root)?;
        let volume = volumes::Volume::read(parent)?;
        let owns_root = subfolder && !root.try_exists()?;
        let mut existing = BTreeMap::new();
        let forbidden = cache
            .parent()
            .context(crate::i18n::text("Нет папки профиля"))?;
        let reserved = normalized(forbidden) + "/";
        for f in meta.files.iter().filter(|f| selected(&files, f.id)) {
            let path = root.join(&f.name);
            let name = normalized(&path);
            ensure!(
                !name.starts_with(&reserved),
                crate::i18n::text("Выберите папку за пределами профиля клиента")
            );
            ensure!(
                available(&path, busy)?,
                crate::tr_format!(
                    "Этот файл уже принадлежит другой раздаче — {}",
                    "This file already belongs to another torrent — {}",
                    f.name
                )
            );
            if let Some(stamp) = inspect_file(&path)? {
                existing.insert(f.id, stamp);
            }
        }
        let path = cache_path(preview, cache)?;
        let torrent = Torrent {
            key: meta.key.clone(),
            source: path.to_string_lossy().into_owned(),
            directory: Some(root.to_string_lossy().into_owned()),
            original: None,
            files: if files.len() == meta.files.len() {
                vec![]
            } else {
                files
            },
        };
        Ok(Self {
            torrent,
            parent: parent.to_string_lossy().into_owned(),
            subfolder,
            existing,
            owns_root,
            volume,
        })
    }

    // Only reserve new names. Existing data stays in place for the engine to
    // verify before overwriting incomplete or corrupt pieces.
    pub fn reserve(&self, preview: &Preview, cache: &Path) -> Result<Reservations> {
        writable(&self.torrent)?;
        let root = output(&self.torrent)?;
        let source = Path::new(&self.torrent.source);
        ensure!(
            source == cache_path(preview, cache)?,
            crate::i18n::text("Метаданные или папка кэша изменились. Повторите добавление")
        );
        check_directory(cache)?;
        self.volume.check(root)?;
        volumes::check_space(
            &self.torrent,
            &preview.meta,
            &self.torrent.files,
            preview.bytes.len() as u64,
        )?;
        self.volume.check(root)?;
        fs::create_dir_all(cache)?;
        let mut guard = Reservations::default();
        let mut ownership = Ownership {
            owns_root: self.owns_root,
            volume_guid: self.volume.guid.clone(),
            ..Default::default()
        };
        if self.owns_root {
            self.volume.check(root)?;
            fs::create_dir(root)?;
            guard.folders.insert(root.to_owned(), self.volume.clone());
        }
        for f in preview
            .meta
            .files
            .iter()
            .filter(|f| selected(&self.torrent.files, f.id))
        {
            let path = root.join(&f.name);
            let current = inspect_file(&path)?;
            ensure!(
                current.as_ref() == self.existing.get(&f.id),
                crate::i18n::text("Файлы изменились. Проверьте выбор ещё раз")
            );
            let stamp = if let Some(current) = current {
                ownership.reused.insert(f.id);
                current
            } else {
                guard.create(root, &path, &self.volume)?
            };
            ownership.files.insert(f.id, stamp);
        }
        if preview.meta.private || preview.hybrid_btih.is_some() {
            // Reserve the scratch directory exclusively too. A directory
            // created after the preflight cannot supply someone else's data.
            let scratch = source.with_extension("parts");
            let profile = volumes::Volume::read(cache)?;
            fs::create_dir(&scratch)?;
            guard.folders.insert(scratch, profile);
            guard.write_new(source, &preview.bytes)?;
            guard.write_new(
                &Ownership::path(&self.torrent),
                &serde_json::to_vec(&ownership)?,
            )?;
        } else {
            atomic_write(source, &preview.bytes)?;
            ownership.save(&self.torrent)?;
        }
        Ok(guard)
    }
}

fn create_new(path: &Path) -> Result<Stamp> {
    let file = fs::File::create_new(path).with_context(|| {
        crate::tr_format!(
            "Не удалось создать {}",
            "Could not create {}",
            display_path(path)
        )
    })?;
    drop(file);
    inspect_file(path)?.context(crate::i18n::text("Созданный файл недоступен"))
}

// tempfile calls MoveFileExW directly. Use an extended-length path for both
// sides of a long rename, without changing the durable queue's source path.
fn publication_path(path: &Path) -> Result<std::borrow::Cow<'_, Path>> {
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        if path.as_os_str().encode_wide().count() >= 248 {
            let parent = path
                .parent()
                .context(crate::i18n::text("Нет папки метаданных"))?;
            check_directory(parent)?;
            let name = path
                .file_name()
                .context(crate::i18n::text("Нет имени файла метаданных"))?;
            return Ok(std::borrow::Cow::Owned(parent.canonicalize()?.join(name)));
        }
    }
    Ok(std::borrow::Cow::Borrowed(path))
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<()> {
    let path = publication_path(path)?;
    let mut tmp = tempfile::NamedTempFile::new_in(
        path.parent()
            .context(crate::i18n::text("Нет папки метаданных"))?,
    )?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    Ok(())
}

#[derive(Default)]
pub struct Reservations {
    created: Vec<(PathBuf, Stamp, volumes::Volume)>,
    folders: BTreeMap<PathBuf, volumes::Volume>,
    pub committed: bool,
}

impl Reservations {
    // Track both cache files until SQLite commits the job. A failed
    // second write or a queue rollback must not leave the passkey behind.
    fn write_new(&mut self, path: &Path, bytes: &[u8]) -> Result<()> {
        let target = publication_path(path)?;
        let parent = target
            .parent()
            .context(crate::i18n::text("Нет папки метаданных"))?;
        let volume = volumes::Volume::read(parent)?;
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        tmp.write_all(bytes)?;
        tmp.as_file().sync_all()?;
        // Keep a reader on the original object through the rename. Closing
        // the writer first lets Windows finalize LastWriteTime. NTFS can
        // then inherit CreationTime from a previously deleted destination
        // name (file system tunneling). Never adopt a stamp from a new path.
        let reader = fs::File::open(tmp.path())?;
        let written = read_stamp(tmp.path(), &tmp.as_file().metadata()?, Some(tmp.as_file()))?;
        let tmp = tmp.into_temp_path();
        let before = read_stamp(&tmp, &reader.metadata()?, Some(&reader))?;
        ensure!(
            written.same_file(&before) && before.size == bytes.len() as u64,
            crate::i18n::text("Временный файл метаданных изменился")
        );
        volume.check(parent)?;
        tmp.persist_noclobber(target).map_err(|e| e.error)?;
        // Keep a rollback entry even if querying the published handle fails.
        self.created.push((path.to_owned(), before.clone(), volume));
        let stamp = read_stamp(path, &reader.metadata()?, Some(&reader))?;
        ensure!(
            stamp.size == before.size && stamp.modified == before.modified,
            crate::i18n::text("Файл метаданных изменился при сохранении")
        );
        self.created.last_mut().unwrap().1 = stamp.clone();
        ensure!(
            inspect_file(path)?.as_ref() == Some(&stamp),
            crate::i18n::text("После сохранения файл метаданных заменён")
        );
        Ok(())
    }

    fn create(&mut self, root: &Path, path: &Path, volume: &volumes::Volume) -> Result<Stamp> {
        let parent = path
            .parent()
            .context(crate::i18n::text("Не указан каталог файла"))?;
        for dir in parent.ancestors().take_while(|d| *d != root) {
            if dir.try_exists()? {
                break;
            }
            self.folders.insert(dir.to_owned(), volume.clone());
        }
        // A multi-file reservation may span a sleep or media change.
        if !parent.try_exists()? {
            volume.check(parent)?;
            fs::create_dir_all(parent)?;
        }
        check_directory(parent)?;
        volume.check(parent)?;
        let stamp = create_new(path)?;
        self.created
            .push((path.to_owned(), stamp.clone(), volume.clone()));
        Ok(stamp)
    }

    pub(crate) fn created_files(&self) -> bool {
        !self.created.is_empty()
    }
}

impl Drop for Reservations {
    fn drop(&mut self) {
        if !self.committed {
            for (file, stamp, volume) in &self.created {
                if file.parent().is_some_and(|dir| volume.check(dir).is_ok())
                    && inspect_file(file).ok().flatten().as_ref() == Some(stamp)
                {
                    let _ = fs::remove_file(file);
                }
            }
            for (dir, volume) in self.folders.iter().rev() {
                if volume.check(dir).is_ok() {
                    let _ = fs::remove_dir(dir);
                }
            }
        }
    }
}

// A partial overwrite must never grant permission to discard a later edit
// with the same length and last-write time. Prefer the NTFS revision. On
// volumes without a journal, bound the extra work on the shutdown path.
#[derive(Clone, Serialize, Deserialize)]
enum TailProof {
    Revision(u64, i128),
    Digest(String),
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingTrim {
    stamp: Stamp,
    offset: u64,
    proof: TailProof,
}

impl PendingTrim {
    fn digest(file: &fs::File, offset: u64, size: u64) -> Option<String> {
        use librqbit::storage::filesystem::OurFileExt;
        let len = size.checked_sub(offset)?;
        if len > 8 * 1024 * 1024 {
            return None;
        }
        let mut tail = vec![0; len as usize];
        file.pread_exact(offset, &mut tail).ok()?;
        Some(metadata_digest(&tail))
    }

    fn capture(
        file: &fs::File,
        stamp: Stamp,
        offset: u64,
        marker: Option<(u64, i128)>,
    ) -> Option<Self> {
        let proof = match marker {
            Some((journal, revision)) => TailProof::Revision(journal, revision),
            None => TailProof::Digest(Self::digest(file, offset, stamp.size)?),
        };
        Some(Self {
            stamp,
            offset,
            proof,
        })
    }

    fn matches(&self, file: &fs::File, current: &Stamp) -> bool {
        if self.stamp != *current {
            return false;
        }
        match &self.proof {
            TailProof::Revision(journal, revision) => {
                native::verified_marker(file) == Some((*journal, *revision))
            }
            TailProof::Digest(digest) => {
                Self::digest(file, self.offset, current.size).as_ref() == Some(digest)
            }
        }
    }

    fn confirms(&self, path: &Path) -> bool {
        open_released(path).is_ok_and(|(file, current)| self.matches(&file, &current))
    }
}

// File identities are kept out of the frequently written progress row in
// SQLite. A manifest never supplies paths or authorizes additional files.
#[derive(Default, Serialize, Deserialize)]
struct Ownership {
    files: BTreeMap<u32, Stamp>,
    reused: BTreeSet<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    volume_guid: Option<String>,
    // A user-approved oversized target may still have its old tail on
    // Stop. It is no longer an untouched original after the first write.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pending_trims: BTreeMap<u32, PendingTrim>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    imported: Option<Vec<Option<(u64, i128)>>>,
    owns_root: bool,
}

impl Ownership {
    fn path(t: &Torrent) -> PathBuf {
        Path::new(&t.source).with_extension("targets")
    }
    fn load(t: &Torrent) -> Result<Self> {
        inspect_file(&Self::path(t))?;
        match fs::read(Self::path(t)) {
            Ok(raw) => {
                // First line is the original manifest. Subsequent JSON lines
                // record the first real modification of each reused file.
                let mut lines = raw.split(|&byte| byte == b'\n');
                let mut index: Self = serde_json::from_slice(lines.next().unwrap_or_default())?;
                for line in lines.filter(|line| !line.is_empty()) {
                    let [id]: [u32; 1] = serde_json::from_slice(line)?;
                    index.reused.remove(&id);
                }
                ensure!(
                    !index.files.is_empty(),
                    crate::i18n::text("Пустой список файлов. Данные сохранены")
                );
                index.volume(t)?;
                Ok(index)
            }
            // Alpha 1 created all files exclusively, before this index existed.
            Err(e) if e.kind() == ErrorKind::NotFound && legacy(t) => Ok(Self::default()),
            Err(e) if e.kind() == ErrorKind::NotFound => {
                bail!(crate::i18n::text(
                    "Нет списка файлов для проверки. Данные сохранены"
                ))
            }
            Err(e) => Err(e.into()),
        }
    }
    fn save(&self, t: &Torrent) -> Result<()> {
        atomic_write(&Self::path(t), &serde_json::to_vec(self)?)
    }
    fn verify(&self, id: u32, current: &Stamp, path: &Path) -> Result<()> {
        if let Some(old) = self.files.get(&id) {
            ensure!(
                old.same_file(current),
                crate::tr_format!(
                    "Файл подменён после добавления. Операция отменена — {}",
                    "The file was replaced after the torrent was added. Operation canceled — {}",
                    path.display()
                )
            );
        } else if !self.files.is_empty() {
            bail!(crate::i18n::text("Неизвестный файл раздачи"));
        }
        Ok(())
    }
}

/// Only an explicit recovery may replace a missing reservation. Validate the
/// entire scope before creating anything. Existing files are never truncated.
pub(crate) fn reserve_repair(t: &Torrent, meta: &Meta, file: Option<u32>) -> Result<Reservations> {
    reserve_download(t, meta, file, None)
}

/// A user-initiated check permits completing Shardis' own selection. It
/// cannot adopt an older, imported or reused target or trim unrelated bytes.
pub(crate) fn reserve_checked_download(
    t: &Torrent,
    meta: &Meta,
    audit: &Audit,
    busy: &HashSet<String>,
) -> Result<Reservations> {
    reserve_download(t, meta, None, Some((audit, busy)))
}

fn reserve_download(
    t: &Torrent,
    meta: &Meta,
    file: Option<u32>,
    checked: Option<(&Audit, &HashSet<String>)>,
) -> Result<Reservations> {
    writable(t)?;
    let root = output(t)?;
    check_directory(root)?;
    let mut ownership = Ownership::load(t)?;
    let legacy = ownership.files.is_empty();
    let mut guard = Reservations::default();
    let review = crate::i18n::text("Проверьте файлы и разрешения перед восстановлением");
    ensure!(
        checked.is_none() || (!legacy && ownership.imported.is_none()),
        review
    );
    ensure!(
        !legacy || file.is_none(),
        crate::i18n::text("Сначала проверьте всю раздачу старой версии")
    );
    let mut missing = vec![];
    for f in meta
        .files
        .iter()
        .filter(|f| selected(&t.files, f.id) && file.is_none_or(|id| id == f.id))
    {
        let path = root.join(&f.name);
        let current = inspect_file(&path)?;
        if let Some((audit, busy)) = checked {
            ensure!(
                !ownership.reused.contains(&f.id)
                    && ownership.files.contains_key(&f.id)
                    && current.is_none() == audit.missing.contains(&f.id)
                    && current.as_ref().is_none_or(|stamp| stamp.size <= f.size)
                    && available(&path, busy)?,
                review
            );
        }
        if let Some(stamp) = current {
            if legacy {
                ownership.files.insert(f.id, stamp);
            } else {
                ownership.verify(f.id, &stamp, &path)?;
                ensure!(
                    !ownership.reused.contains(&f.id) || ownership.files[&f.id] == stamp,
                    crate::i18n::text("Ранее существовавший файл изменён. Добавьте торрент заново")
                );
            }
        } else {
            ensure!(
                legacy || ownership.files.contains_key(&f.id),
                crate::i18n::text("Нет разрешения на создание файла")
            );
            missing.push((f.id, path));
        }
    }
    ensure!(
        !legacy || !ownership.files.is_empty(),
        crate::i18n::text("Сначала возобновите раздачу для проверки файлов старой версии")
    );
    let scope = file.as_slice();
    volumes::check_space(t, meta, if scope.is_empty() { &t.files } else { scope }, 0)?;
    let volume = ownership.volume(t)?;
    ownership.volume_guid.clone_from(&volume.guid);
    for (id, path) in missing {
        let stamp = guard.create(root, &path, &volume)?;
        ownership.reused.remove(&id);
        ownership.pending_trims.remove(&id);
        ownership.files.insert(id, stamp);
    }
    ownership.save(t)?;
    Ok(guard)
}

pub(crate) fn missing(
    t: &Torrent,
    meta: &Meta,
    cancelled: impl Fn() -> bool,
) -> Option<BTreeSet<u32>> {
    let mut missing = BTreeSet::new();
    if cancelled() {
        return None;
    }
    if let Ok(root) = output(t) {
        for f in &meta.files {
            if cancelled() {
                return None;
            }
            if selected(&t.files, f.id) && matches!(root.join(&f.name).try_exists(), Ok(false)) {
                missing.insert(f.id);
            }
        }
    }
    Some(missing)
}

/// A checked set of paths shared by both adapters. The download folder never
/// contributes paths for skipped files, even when a piece spans both.
#[derive(Clone)]
struct StoragePlan {
    pending_trims: BTreeMap<usize, PendingTrim>,
    paths: BTreeMap<usize, (PathBuf, Stamp)>,
    scratch: PathBuf,
    packed: BTreeMap<usize, scratch::Packed>,
    guard: Option<Arc<WriteLog>>,
}

fn prepare_storage(t: &Torrent, meta: &Meta) -> Result<StoragePlan> {
    writable(t)?;
    ensure!(
        t.key == meta.key,
        crate::i18n::text("Изменился хеш раздачи")
    );
    let root = output(t)?;
    check_directory(root)?;
    let scratch = Path::new(&t.source).with_extension("parts");
    check_directory(&scratch)?;
    let mut ownership = Ownership::load(t)?;
    let legacy = ownership.files.is_empty();
    let mut originals = BTreeMap::new();
    let mut pending_trims = BTreeMap::new();
    let mut paths = BTreeMap::new();
    for f in meta.files.iter().filter(|f| selected(&t.files, f.id)) {
        let path = root.join(&f.name);
        let note = |reason| crate::recheck::event(&t.key, "preflight", reason, Some(f.id), 0, None);
        let current = inspect_file(&path)
            .inspect_err(|_| note("access"))?
            .with_context(|| {
                note("missing");
                crate::tr_format!(
                    "Нет файла {}. Нажмите «Восстановить»",
                    "File {} is missing. Click “Repair”",
                    f.name
                )
            })?;
        // A file can grow after an audit while a job waits in the queue.
        // Only an untouched original (checked below) or the exact version
        // left by our interrupted writer may keep a previously approved tail.
        if current.size > f.size && !ownership.reused.contains(&f.id) {
            let Some(trim) = ownership.pending_trims.get(&f.id).filter(|trim| {
                trim.offset == f.size && trim.stamp == current && trim.confirms(&path)
            }) else {
                note("trim_unconfirmed");
                bail!(crate::i18n::text(
                    "В конце файла есть лишние данные. Сохраните копию и добавьте торрент заново, чтобы подтвердить перезапись"
                ));
            };
            pending_trims.insert(f.id as usize, trim.clone());
        }
        if legacy {
            ownership.files.insert(f.id, current.clone());
        } else {
            ownership.verify(f.id, &current, &path).inspect_err(|_| {
                note(
                    ownership
                        .files
                        .get(&f.id)
                        .and_then(|s| s.difference(&current))
                        .unwrap_or("unknown"),
                );
            })?;
            if ownership.reused.contains(&f.id) {
                if let Some(reason) = ownership
                    .files
                    .get(&f.id)
                    .and_then(|s| s.difference(&current))
                {
                    note(reason);
                }
                ensure!(
                    ownership.files.get(&f.id) == Some(&current),
                    crate::tr_format!(
                        "Файл изменился после подтверждения. Добавьте торрент заново — {}",
                        "The file changed after confirmation. Add the torrent again — {}",
                        path.display()
                    )
                );
                originals.insert(
                    f.id as usize,
                    Original {
                        size: current.size,
                        changed: AtomicBool::new(false),
                    },
                );
            }
        }
        paths.insert(f.id as usize, (path, current));
    }
    ensure!(
        !paths.is_empty() && (t.files.is_empty() || t.files.len() == paths.len()),
        crate::i18n::text("Неверный список выбранных файлов")
    );
    if legacy {
        ownership.volume_guid = ownership.volume(t)?.guid;
        ownership.save(t)?;
    }
    let guard = if originals.is_empty() {
        None
    } else {
        let mut options = fs::OpenOptions::new();
        // FlushFileBuffers needs a writable handle. On Windows use
        // GENERIC_WRITE and seek under the same lock as the append.
        #[cfg(windows)]
        options.write(true);
        #[cfg(not(windows))]
        options.append(true);
        Some(Arc::new(WriteLog {
            originals,
            log: Mutex::new(options.open(Ownership::path(t))?),
        }))
    };
    Ok(StoragePlan {
        pending_trims,
        paths,
        scratch,
        packed: meta
            .files
            .iter()
            .filter(|f| !selected(&t.files, f.id))
            .filter_map(|f| Some((f.id as usize, scratch::Packed::new(meta, f)?)))
            .collect(),
        guard,
    })
}

// Re-run every path and original-file authorization check before using a
// paused piece map. The handle manager additionally checks scratch files.
pub(crate) fn check_resume(t: &Torrent, meta: &Meta) -> Result<()> {
    prepare_storage(t, meta).map(drop)
}

pub(crate) fn before_start(t: &Torrent, meta: &Meta) -> Result<(BoxStorageFactory, Handles)> {
    let handles = Arc::new(RqbitHandles::default());
    Ok((
        Box::new(SelectiveStorage {
            handles: handles.clone(),
            plan: prepare_storage(t, meta)?,
        }),
        handles,
    ))
}

pub fn remove_selected(t: &Torrent, meta: &Meta, busy: &HashSet<String>) -> Result<()> {
    plan_removal(t, meta, busy, false)?.delete()
}

pub(crate) struct Removal {
    volume: volumes::Volume,
    victims: Vec<(PathBuf, Stamp)>,
    dirs: BTreeSet<PathBuf>,
    pub(crate) bytes: u64,
}

pub(crate) fn plan_removal(
    t: &Torrent,
    meta: &Meta,
    busy: &HashSet<String>,
    writing: bool,
) -> Result<Removal> {
    writable(t)?;
    let root = output(t)?;
    check_directory(root)?;
    let ownership = Ownership::load(t)?;
    ensure!(
        !ownership.files.is_empty(),
        crate::i18n::text("Сначала возобновите раздачу для проверки файлов старой версии")
    );
    let mut victims = vec![];
    let mut dirs = BTreeSet::new();
    let mut bytes = 0u64;
    // Validate the entire selection before removing even the first file.
    for f in meta.files.iter().filter(|f| selected(&t.files, f.id)) {
        let path = root.join(&f.name);
        ensure!(
            available(&path, busy)?,
            crate::tr_format!(
                "Файл используется другой раздачей — {}",
                "Another torrent is using this file — {}",
                f.name
            )
        );
        let Some(current) = inspect_file(&path)? else {
            continue;
        };
        ownership.verify(f.id, &current, &path)?;
        if ownership.reused.contains(&f.id) {
            continue;
        }
        if ownership.owns_root {
            dirs.extend(
                path.ancestors()
                    .skip(1)
                    .take_while(|p| p.starts_with(root))
                    .map(Path::to_owned),
            );
        }
        // A live download can grow while the confirmation is visible.
        // Include only owned files, up to their possible final size.
        let size = if writing {
            current.size.max(f.size)
        } else {
            current.size
        };
        bytes = bytes.saturating_add(size);
        victims.push((path, current));
    }
    Ok(Removal {
        volume: ownership.volume(t)?,
        victims,
        dirs,
        bytes,
    })
}

impl Removal {
    pub(crate) fn matches(&self, confirmed: &Self, writing: bool) -> bool {
        self.bytes <= confirmed.bytes
            && self.volume == confirmed.volume
            && self.dirs == confirmed.dirs
            && self.victims.len() == confirmed.victims.len()
            && self
                .victims
                .iter()
                .zip(&confirmed.victims)
                .all(|((path, now), (name, old))| {
                    path == name && (now == old || (writing && now.same_file(old)))
                })
    }

    pub(crate) fn delete(self) -> Result<()> {
        for (path, expected) in self.victims {
            self.volume.check(
                path.parent()
                    .context(crate::i18n::text("Нет папки файла"))?,
            )?;
            ensure!(
                inspect_file(&path)?.as_ref() == Some(&expected),
                crate::i18n::text("Файлы изменились, удаление остановлено")
            );
            fs::remove_file(&path).with_context(|| {
                crate::tr_format!(
                    "Не удалось удалить {}",
                    "Could not delete {}",
                    path.display()
                )
            })?;
        }
        for dir in self.dirs.into_iter().rev() {
            if self.volume.check(&dir).is_ok() {
                let _ = fs::remove_dir(dir);
            }
        }
        Ok(())
    }
}

/// librqbit opens *all* files, because a selected piece can span multiple
/// neighbours. Keep those boundary bytes away from unselected user files.
#[derive(Clone)]
struct SelectiveStorage {
    handles: Arc<RqbitHandles>,
    plan: StoragePlan,
}

use crate::handles::{Handles, RqbitHandles};
use librqbit::{
    ManagedTorrentShared, TorrentMetadata,
    storage::{
        BoxStorageFactory, StorageFactory, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
};

impl StorageFactory for SelectiveStorage {
    type Storage = Box<dyn TorrentStorage>;
    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> Result<Self::Storage> {
        Ok(Box::new(
            FilesystemStorageFactory::default().create(shared, metadata)?,
        ))
    }
    fn create_and_init(
        &self,
        _: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> Result<Self::Storage> {
        check_directory(&self.plan.scratch)?;
        let mut paths = Vec::with_capacity(metadata.file_infos.len());
        for (i, file) in metadata.file_infos.iter().enumerate() {
            if file.attrs.padding {
                paths.push(None);
            } else if let Some((path, stamp)) = self.plan.paths.get(&i) {
                let current = inspect_file(path)?
                    .context(crate::i18n::text("Файл исчез до начала загрузки"))?;
                ensure!(
                    stamp.same_file(&current) && current.size <= stamp.size,
                    crate::i18n::text("Файл заменён до начала загрузки")
                );
                paths.push(Some((path.clone(), current)));
            } else {
                let path = self.plan.scratch.join(i.to_string());
                let stamp = if let Some(stamp) = inspect_file(&path)? {
                    stamp
                } else {
                    fs::create_dir_all(&self.plan.scratch)?;
                    create_new(&path)?
                };
                paths.push(Some((path, stamp)));
            }
        }
        let storage = self.handles.open(
            metadata,
            paths,
            |id| self.plan.paths.contains_key(&id),
            &self.plan.packed,
            |id, file, stamp| {
                self.plan
                    .pending_trims
                    .get(&id)
                    .is_none_or(|trim| trim.matches(file, stamp))
            },
        )?;
        if let Some(log) = self.plan.guard.clone() {
            return Ok(Box::new(CheckedStorage {
                inner: storage,
                log,
            }));
        }
        Ok(storage)
    }
    fn clone_box(&self) -> BoxStorageFactory {
        Box::new(self.clone())
    }
}

// A timestamp is not evidence that the torrent wrote anything. Even
// setting the length to the existing value may update it. Keep a compact
// journal only for files the user already had before adding the torrent.
struct Original {
    size: u64,
    changed: AtomicBool,
}

struct WriteLog {
    originals: BTreeMap<usize, Original>,
    log: Mutex<fs::File>,
}

impl WriteLog {
    fn original(&self, id: usize) -> Option<&Original> {
        self.originals
            .get(&id)
            .filter(|f| !f.changed.load(Ordering::Acquire))
    }

    fn record(&self, id: usize, file: &Original) -> Result<()> {
        let mut log = self
            .log
            .lock()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Ошибка журнала файлов")))?;
        if !file.changed.load(Ordering::Relaxed) {
            // A one-element JSON array makes torn records fail closed.
            #[cfg(windows)]
            {
                use std::io::{Seek, SeekFrom};
                log.seek(SeekFrom::End(0))?;
            }
            log.write_all(format!("\n[{id}]").as_bytes())?;
            // Once per reused file, before any completion or checkpoint
            // can rely on the recorded modification.
            log.sync_all()?;
            file.changed.store(true, Ordering::Release);
        }
        Ok(())
    }
}

struct CheckedStorage {
    inner: Box<dyn TorrentStorage>,
    log: Arc<WriteLog>,
}

impl TorrentStorage for CheckedStorage {
    fn init(&mut self, shared: &ManagedTorrentShared, metadata: &TorrentMetadata) -> Result<()> {
        self.inner.init(shared, metadata)
    }
    fn pread_exact(&self, id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.inner.pread_exact(id, offset, buf)
    }
    fn pwrite_all(&self, id: usize, offset: u64, data: &[u8]) -> Result<()> {
        // An empty slice at EOF must not reopen an already released
        // original, compare its contents or append a write authorization.
        if data.is_empty() {
            return self.inner.pwrite_all(id, offset, data);
        }
        let Some(file) = self.log.original(id) else {
            return self.inner.pwrite_all(id, offset, data);
        };
        // A missing piece may straddle a complete original and an unselected
        // neighbour. Don't write the original half back if it already matches.
        let mut current = vec![0; data.len()];
        if self.inner.pread_exact(id, offset, &mut current).is_ok() && current == data {
            return Ok(());
        }
        self.inner.pwrite_all(id, offset, data)?;
        self.log.record(id, file)
    }
    fn ensure_file_length(&self, id: usize, len: u64) -> Result<()> {
        let Some(file) = self.log.original(id) else {
            return self.inner.ensure_file_length(id, len);
        };
        if file.size == len {
            return Ok(());
        }
        self.inner.ensure_file_length(id, len)?;
        self.log.record(id, file)
    }
    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            inner: self.inner.take()?,
            log: self.log.clone(),
        }))
    }
    fn remove_file(&self, _id: usize, _path: &Path) -> Result<()> {
        bail!(crate::i18n::text(
            "Удаление доступно только через проверку списка файлов"
        ))
    }
    fn remove_directory_if_empty(&self, _path: &Path) -> Result<()> {
        Ok(())
    }
}

pub fn forget(cache: &Path, t: &Torrent, meta: Option<&Meta>) {
    if check_source(t, cache).is_err() || (cache_binding(t).is_some() && Meta::load(t).is_err()) {
        return;
    }
    let path = Path::new(&t.source);
    let scratch = path.with_extension("parts");
    if t.original.is_none()
        && let Some(meta) = meta
        && check_directory(&scratch).is_ok()
        && scratch.is_dir()
    {
        for file in &meta.files {
            let _ = fs::remove_file(scratch.join(file.id.to_string()));
        }
        let _ = fs::remove_dir(&scratch);
    }
    if t.original.is_none() || original::owns_manifest(t) {
        let _ = fs::remove_file(path.with_extension("targets"));
    }
    let _ = fs::remove_file(path);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metainfo::File;

    pub(super) fn preview() -> Preview {
        Preview {
            bytes: vec![],
            hybrid_btih: None,
            direct: vec![],
            web_seeds: vec![],
            peers: vec![],
            selected: vec![0, 1],
            meta: Meta {
                v1_layout: None,
                name: "collection".into(),
                private: false,
                key: "a".repeat(40),
                files: vec![
                    File {
                        id: 0,
                        name: "first.dat".into(),
                        size: 2,
                    },
                    File {
                        id: 1,
                        name: "nested/last.dat".into(),
                        size: 4,
                    },
                ],
                multi: true,
                trackers: vec![],
            }
            .into(),
        }
    }

    pub(super) fn reserve_native(home: &Path, preview: &Preview, ids: Vec<u32>) -> Result<Torrent> {
        let cache = home.join("profile/torrents");
        let plan = Plan::new(preview, &cache, home, ids, false, &HashSet::new())?;
        plan.reserve(preview, &cache)?.committed = true;
        Ok(plan.torrent)
    }

    #[test]
    fn native_keeps_skipped_files_private_and_does_not_claim_unchanged_originals() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let first = dir.path().join("first.dat");
        let last = dir.path().join("nested/last.dat");
        fs::create_dir(dir.path().join("nested"))?;
        fs::write(&first, b"ok")?;
        fs::write(&last, b"mine")?;
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let scratch = Path::new(&t.source).with_extension("parts");
        let mut buf = [0; 4];
        let missing = storage.read(1, 0, &mut buf).unwrap_err();
        assert_eq!(
            missing.downcast_ref::<std::io::Error>().unwrap().kind(),
            ErrorKind::UnexpectedEof
        );
        assert!(!scratch.exists());
        storage.write(0, 0, b"ok")?;
        storage.write(1, 0, b"data")?;
        handles.finish_verified(true, &[2, 4])?;
        storage.read(1, 0, &mut buf)?;
        assert_eq!(&buf, b"data");
        assert_eq!(fs::read(scratch.join("1"))?, b"data");
        handles.close();
        assert!(storage.read(1, 0, &mut buf).is_err());
        let (reopened, handles) = before_native_start(&t, &preview.meta)?;
        reopened.read(1, 0, &mut buf)?;
        assert_eq!(&buf, b"data");
        handles.close();
        remove_selected(&t, &preview.meta, &HashSet::new())?;
        assert_eq!(fs::read(first)?, b"ok");
        assert_eq!(fs::read(last)?, b"mine");
        Ok(())
    }

    #[test]
    fn joined_write_compares_the_entire_original_before_a_scratch_failure() -> Result<()> {
        use crate::handles::HandleControl;
        use shardis_libtorrent::Storage;
        for changed in [false, true] {
            let home = tempfile::tempdir()?;
            let mut preview = preview();
            let mut bytes = vec![27; 16 * 16_384 - 3];
            Arc::get_mut(&mut preview.meta).unwrap().files[0].size = bytes.len() as u64;
            let target = home.path().join("first.dat");
            fs::write(&target, &bytes)?;
            let torrent = reserve_native(home.path(), &preview, vec![0])?;
            let manifest = Path::new(&torrent.source).with_extension("targets");
            let original = fs::read(&manifest)?;
            let storage = before_shardis_start(&torrent, &preview.meta)?;
            if changed {
                *bytes.last_mut().unwrap() ^= 1;
            }
            storage.write(0, 0, &bytes)?;
            let scratch = Path::new(&torrent.source).with_extension("parts");
            fs::create_dir_all(&scratch)?;
            fs::write(scratch.join("1"), b"old")?;
            assert!(storage.write(1, 0, b"new").is_err());
            storage.close();
            assert_eq!(fs::read(&manifest)? != original, changed);
            assert_eq!(fs::read(&target)?, bytes);
            assert_eq!(fs::read(scratch.join("1"))?, b"old");
        }
        Ok(())
    }

    #[test]
    fn native_checks_indices_ranges_and_releases_verified_files_individually() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut preview = preview();
        let meta = Arc::get_mut(&mut preview.meta).unwrap();
        meta.files[1].id = 2; // The index in between is a padding file.
        let t = reserve_native(dir.path(), &preview, vec![0, 2])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        assert_eq!(storage.info_hash(), t.key);
        assert_eq!(storage.layout(), [(0, 2), (2, 4)]);
        assert!(storage.write(1, 0, b"!").is_err());
        assert!(storage.read(2, u64::MAX, &mut [0]).is_err());
        assert!(storage.write(0, 1, b"!!").is_err());
        assert!(storage.read(2, 0, &mut [0; 4]).is_err());
        let last = dir.path().join("nested/last.dat");
        assert_eq!(fs::metadata(&last)?.len(), 0);
        storage.write(2, 2, b"cd")?;
        storage.write(2, 0, b"ab")?;
        handles.finish_verified(false, &[0, 0, 4])?;
        assert_eq!(fs::read(&last)?, b"abcd");
        assert!(storage.write(2, 1, b"!").is_err());
        fs::rename(&last, dir.path().join("saved"))?;
        fs::write(&last, b"mine")?;
        assert!(storage.read(2, 0, &mut [0; 4]).is_err());
        storage.write(0, 0, b"ok")?;
        assert!(handles.finish_verified(true, &[2, 0, 4]).is_err());
        handles.close();
        assert!(storage.write(0, 0, b"no").is_err());
        assert!(before_native_start(&t, &preview.meta).is_err());
        assert_eq!(fs::read(last)?, b"mine");
        Ok(())
    }

    #[test]
    fn native_rechecks_the_actual_handle_before_first_write() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let path = dir.path().join("first.dat");
        fs::rename(&path, dir.path().join("saved"))?;
        fs::write(&path, b"my")?;
        assert!(storage.write(0, 0, b"NO").is_err());
        assert_eq!(fs::read(&path)?, b"my");
        fs::remove_file(&path)?;
        assert!(storage.write(0, 0, b"NO").is_err());
        assert!(!path.exists());
        handles.close();
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn native_windows_excludes_edits_until_the_file_is_verified() -> Result<()> {
        use std::os::windows::fs::OpenOptionsExt;
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let path = dir.path().join("first.dat");
        fs::write(&path, b"aa")?;
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let external_write = || fs::OpenOptions::new().write(true).open(&path);
        storage.read(0, 0, &mut [0; 2])?;
        assert_eq!(external_write().unwrap_err().raw_os_error(), Some(32));
        storage.write(0, 0, b"ab")?;
        assert_eq!(external_write().unwrap_err().raw_os_error(), Some(32));
        assert_eq!(fs::read(&path)?, b"ab");
        handles.finish_verified(false, &[2])?;
        storage.read(0, 0, &mut [0; 2])?;
        drop(
            fs::OpenOptions::new()
                .write(true)
                .share_mode(0)
                .open(path)?,
        );
        handles.close();
        Ok(())
    }

    #[test]
    fn checked_download_rejects_growth_while_waiting_for_a_slot() -> Result<()> {
        let home = tempfile::tempdir()?;
        let preview = preview();
        let path = home.path().join("first.dat");
        let t = reserve_native(home.path(), &preview, vec![0])?;
        let mut audit = Audit::default();
        audit.mismatched.insert(0);
        let mut ready = reserve_checked_download(&t, &preview.meta, &audit, &HashSet::new())?;
        ready.committed = true;
        fs::write(&path, b"ok-and-something-else")?;
        assert!(prepare_storage(&t, &preview.meta).is_err());
        assert_eq!(fs::read(path)?, b"ok-and-something-else");
        Ok(())
    }

    #[test]
    fn interrupted_oversize_overwrite_requires_the_exact_released_file() -> Result<()> {
        use shardis_libtorrent::Storage;
        for external_edit in [false, true] {
            let home = tempfile::tempdir()?;
            let preview = preview();
            let path = home.path().join("first.dat");
            fs::write(&path, b"aa-old")?;
            let t = reserve_native(home.path(), &preview, vec![0])?;
            let (storage, handles) = before_native_start(&t, &preview.meta)?;
            storage.write(0, 0, b"o")?;
            handles.close();
            assert_eq!(fs::read(&path)?, b"oa-old");

            let storage = before_shardis_start(&t, &preview.meta)?;
            storage.write(0, 1, b"k")?;
            let _ = storage.seal();
            assert_eq!(fs::read(&path)?, b"ok-old");
            if external_edit {
                let (late, handles) = before_native_start(&t, &preview.meta)?;
                let modified = path.metadata()?.modified()?;
                #[cfg(unix)]
                std::thread::sleep(std::time::Duration::from_millis(10));
                fs::write(&path, b"ok-new")?;
                fs::OpenOptions::new()
                    .write(true)
                    .open(&path)?
                    .set_modified(modified)?;
                assert!(late.write(0, 0, b"!").is_err());
                handles.close();
                assert!(before_native_start(&t, &preview.meta).is_err());
                assert_eq!(fs::read(&path)?, b"ok-new");
            } else {
                let (_, handles) = before_native_start(&t, &preview.meta)?;
                handles.finish_verified(true, &[2])?;
                handles.close();
                assert_eq!(fs::read(&path)?, b"ok");
                assert!(Ownership::load(&t)?.pending_trims.is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn native_only_truncates_confirmed_oversize_targets_after_verification() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let preview = preview();
        let path = dir.path().join("first.dat");
        fs::write(&path, b"ok-old")?;
        let t = reserve_native(dir.path(), &preview, vec![0])?;
        let (storage, handles) = before_native_start(&t, &preview.meta)?;
        let mut buf = [0; 2];
        storage.read(0, 0, &mut buf)?;
        assert_eq!(&buf, b"ok");
        handles.finish_verified(false, &[1])?;
        assert_eq!(fs::read(&path)?, b"ok-old");
        handles.finish_verified(true, &[2])?;
        assert_eq!(fs::read(&path)?, b"ok");
        handles.close();
        remove_selected(&t, &preview.meta, &HashSet::new())?;
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn folder_choices_keep_parent_and_protect_other_paths() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let mut preview = preview();
        let flat = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![1],
            false,
            &HashSet::new(),
        )?;
        assert_eq!(output(&flat.torrent)?, home.path());
        assert!(!flat.owns_root);
        let meta = Arc::get_mut(&mut preview.meta).unwrap();
        meta.files.truncate(1);
        meta.multi = false;
        for (name, folder) in [
            ("image.iso", "image"),
            ("README", "README - файлы"),
            ("archive.tar.gz", "archive.tar"),
            ("...iso", "...iso - файлы"),
        ] {
            let meta = Arc::get_mut(&mut preview.meta).unwrap();
            meta.name = name.into();
            meta.files[0].name = name.into();
            let nested = Plan::new(
                &preview,
                &cache,
                home.path(),
                vec![0],
                true,
                &HashSet::new(),
            )?;
            assert_eq!(output(&nested.torrent)?, home.path().join(folder));
            assert_eq!(nested.parent, home.path().to_str().unwrap());
            assert!(nested.subfolder && nested.owns_root);
        }
        Ok(())
    }

    #[test]
    fn replacement_or_missing_index_prevents_deleting_any_file() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let preview = preview();
        let plan = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![0, 1],
            true,
            &HashSet::new(),
        )?;
        plan.reserve(&preview, &cache)?.committed = true;
        let t = &plan.torrent;
        let first = output(t)?.join("first.dat");
        let last = output(t)?.join("nested/last.dat");
        fs::write(&first, b"ok")?;
        fs::rename(&last, home.path().join("saved"))?;
        fs::write(&last, b"mine")?;
        assert!(remove_selected(t, &preview.meta, &HashSet::new()).is_err());
        assert!(before_start(t, &preview.meta).is_err());
        assert_eq!(fs::read(&first)?, b"ok");
        assert_eq!(fs::read(&last)?, b"mine");
        fs::remove_file(Ownership::path(t))?;
        assert!(remove_selected(t, &preview.meta, &HashSet::new()).is_err());
        assert!(before_start(t, &preview.meta).is_err());
        assert!(first.exists() && last.exists());
        Ok(())
    }

    #[test]
    fn paths_are_exclusive_and_unchanged_originals_survive() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let preview = preview();
        let root = home.path().join("collection");
        fs::create_dir(&root)?;
        let first = root.join("first.dat");
        let last = root.join("nested/last.dat");
        fs::write(&first, b"ok")?;
        let plan = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![1, 0],
            true,
            &HashSet::new(),
        )?;
        assert_eq!(plan.conflicts(&preview.meta), ["first.dat"]);
        assert!(!last.exists());
        let t = &plan.torrent;
        let busy = names(t, &preview.meta)?.collect();
        assert!(Plan::new(&preview, &cache, home.path(), vec![0], true, &busy).is_err());
        plan.reserve(&preview, &cache)?.committed = true;
        fs::write(&last, b"done")?;
        assert!(remove_selected(t, &preview.meta, &busy).is_err());
        assert!(last.exists());
        fs::write(&first, b"edited after confirmation")?;
        assert!(before_start(t, &preview.meta).is_err());
        remove_selected(t, &preview.meta, &HashSet::new())?;
        assert!(!last.exists());
        assert_eq!(fs::read(first)?, b"edited after confirmation");
        Ok(())
    }

    #[test]
    fn private_cache_rollback_tracks_the_published_file_on_reused_names() -> Result<()> {
        let home = tempfile::tempdir()?;
        for ext in ["torrent", "targets"] {
            let path = home.path().join(format!("job.private.{ext}"));
            fs::write(&path, b"old")?;
            fs::remove_file(&path)?;
            let mut guard = Reservations::default();
            guard.write_new(&path, b"new")?;
            assert_eq!(inspect_file(&path)?.as_ref(), Some(&guard.created[0].1));
            drop(guard);
            assert!(!path.try_exists()?);

            let mut guard = Reservations::default();
            guard.write_new(&path, b"new")?;
            fs::rename(&path, path.with_extension(format!("{ext}.moved")))?;
            fs::write(&path, b"own")?;
            drop(guard);
            assert_eq!(fs::read(&path)?, b"own");
        }
        Ok(())
    }

    #[test]
    fn late_conflict_rolls_back_new_files_without_touching_originals() -> Result<()> {
        let home = tempfile::tempdir()?;
        let cache = home.path().join("profile/torrents");
        let preview = preview();
        let root = home.path().join("collection");
        fs::create_dir_all(root.join("nested"))?;
        let plan = Plan::new(
            &preview,
            &cache,
            home.path(),
            vec![0, 1],
            true,
            &HashSet::new(),
        )?;
        let last = root.join("nested/last.dat");
        fs::write(&last, b"late")?;
        assert!(plan.reserve(&preview, &cache).is_err());
        assert!(!root.join("first.dat").exists());
        assert_eq!(fs::read(&last)?, b"late");
        fs::hard_link(&last, root.join("first.dat"))?;
        assert!(
            Plan::new(
                &preview,
                &cache,
                home.path(),
                vec![0],
                true,
                &HashSet::new()
            )
            .is_err()
        );
        Ok(())
    }
}
