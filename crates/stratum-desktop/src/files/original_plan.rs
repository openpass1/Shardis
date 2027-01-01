//! Match an existing data set to an unchanged torrent. Only the two
//! profile files written by reserve() may be created by this module.
use std::{
    collections::HashSet,
    fs::{self, File},
    io::{ErrorKind, Read},
    path::{Component, Path, PathBuf, Prefix},
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use shardis_engine::{
    create::check_name,
    metainfo::{Info, TorrentFile},
    network::Scope,
};
use stratum_core::{OriginalSource, Torrent};

use super::{
    Ownership, Reservations, Stamp, check_directory, inspect_file, metadata_digest, normalized,
    open_released, output, volumes::Volume,
};
use crate::{handles::revision, metainfo::Preview};

#[cfg(test)]
mod tests;

const CHANGED: &str = "Файлы или метаданные изменились. Повторите проверку.";
const UNSAFE: &str = "Выберите локальный путь без ссылок и переходов к родительской папке.";
const UNAVAILABLE: &str = "нет доступа, ссылка или файл занят";
const CACHE_ERROR: &str = "Не удалось сохранить метаданные в профиле.";

// Never classify by matching the localized problem text. It can contain
// arbitrary user file names and belongs exclusively in the local dialog.
#[derive(Debug)]
struct Problem {
    code: &'static str,
    detail: String,
}

impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for Problem {}

fn running(stop: &AtomicBool) -> Result<()> {
    ensure!(
        !stop.load(Ordering::Acquire),
        crate::i18n::text("Проверка отменена")
    );
    Ok(())
}

// The preview is a view, not authority to open arbitrary paths. In particular
// the alternate root must not alter the original info dictionary or file IDs.
fn validate(preview: &Preview) -> Result<Info> {
    let torrent = TorrentFile::parse_for_session(&preview.bytes, Scope::Public)
        .or_else(|_| TorrentFile::parse_for_session(&preview.bytes, Scope::Loopback))
        .map_err(|_| {
            anyhow!(crate::i18n::text(
                "Выберите .torrent v1 или публичный v2 без гибридной разметки"
            ))
        })?;
    let info = torrent.info;
    let meta = &preview.meta;
    ensure!(
        !info.is_hybrid() && preview.hybrid_btih.is_none() && !(info.is_v2() && info.is_private()),
        crate::i18n::text("Выберите .torrent v1 или публичный v2 без гибридной разметки")
    );
    let files = info.files().iter().enumerate().filter(|(_, f)| !f.padding);
    ensure!(
        data_encoding::HEXLOWER.encode(info.full_hash()) == meta.key
            && info.name() == meta.name
            && info.is_multi() == meta.multi
            && info.is_private() == meta.private
            && files
                .map(|(id, f)| (id, f.path.join("/"), f.len))
                .eq(meta
                    .files
                    .iter()
                    .map(|f| (f.id as usize, f.name.clone(), f.size))),
        crate::i18n::text(CHANGED)
    );
    Ok(info)
}

fn local(path: &Path) -> Result<()> {
    ensure!(path.is_absolute(), crate::i18n::text(UNSAFE));
    for part in path.components() {
        match part {
            Component::Prefix(prefix) => ensure!(
                matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)),
                crate::i18n::text(UNSAFE)
            ),
            Component::Normal(name) => {
                check_name(name.to_str().context(crate::i18n::text(UNSAFE))?)
                    .map_err(|_| anyhow!(crate::i18n::text(UNSAFE)))?;
            }
            Component::RootDir => (),
            _ => bail!(crate::i18n::text(UNSAFE)),
        }
    }
    Ok(())
}

#[derive(PartialEq, Eq)]
struct Snapshot {
    stamp: Stamp,
    revision: Option<i128>,
    marker: Option<(u64, i128)>,
}

struct Paths<'a> {
    root: &'a Path,
    busy: &'a HashSet<String>,
    forbidden: Vec<String>,
}

fn ordinary(name: &str) -> &str {
    // Windows canonicalize() returns a verbatim path, even for a normal drive.
    name.strip_prefix("//?/").unwrap_or(name)
}

impl<'a> Paths<'a> {
    fn new(root: &'a Path, cache: &Path, busy: &'a HashSet<String>) -> Result<Self> {
        local(root)?;
        local(cache)?;
        check_directory(root).map_err(|_| anyhow!(crate::i18n::text(UNSAFE)))?;
        check_directory(cache).map_err(|_| anyhow!(crate::i18n::text(UNSAFE)))?;
        ensure!(
            root.is_dir(),
            crate::i18n::text("Выберите существующую папку с данными")
        );
        let profile = cache
            .parent()
            .context(crate::i18n::text("Нет папки профиля"))?;
        let mut forbidden = vec![normalized(profile)];
        if profile.try_exists()? {
            forbidden.push(normalized(&profile.canonicalize()?));
        }
        Ok(Self {
            root,
            busy,
            forbidden,
        })
    }

    fn available(&self, path: &Path) -> Result<()> {
        let name = normalized(path);
        let plain = ordinary(&name);
        ensure!(
            !self.busy.contains(&name) && !self.busy.contains(plain),
            OriginalPlan::issue(
                "path_conflict",
                crate::i18n::text("файл уже занят другой раздачей")
            )
        );
        for profile in &self.forbidden {
            let prefix = ordinary(profile).trim_end_matches('/');
            ensure!(
                !plain
                    .strip_prefix(prefix)
                    .is_some_and(|tail| tail.is_empty() || tail.starts_with('/')),
                OriginalPlan::issue(
                    "profile_overlap",
                    crate::i18n::text("нельзя раздавать файлы профиля")
                )
            );
        }
        Ok(())
    }

    fn open(&self, name: &str, size: u64) -> Result<(File, Snapshot)> {
        let path = self.root.join(name);
        self.available(&path)?;
        // Reject links and junctions in the original spelling first.
        let prior = inspect_file(&path)
            .map_err(|_| OriginalPlan::issue("file_access", crate::i18n::text(UNAVAILABLE)))?
            .ok_or_else(|| {
                OriginalPlan::issue("file_missing", crate::i18n::text("файл отсутствует"))
            })?;
        self.available(
            &path
                .canonicalize()
                .map_err(|_| OriginalPlan::issue("file_access", crate::i18n::text(UNAVAILABLE)))?,
        )?;
        ensure!(
            prior.size == size,
            OriginalPlan::issue("size_mismatch", crate::i18n::text("размер не совпадает"))
        );
        let (file, stamp) = open_released(&path)
            .map_err(|_| OriginalPlan::issue("file_access", crate::i18n::text(UNAVAILABLE)))?;
        ensure!(
            stamp == prior,
            OriginalPlan::issue("file_changed", crate::i18n::text(CHANGED))
        );
        let revision = revision(&file);
        let marker = super::native::verified_marker(&file);
        Ok((
            file,
            Snapshot {
                stamp,
                revision,
                marker,
            },
        ))
    }
}

#[derive(Default)]
struct Problems {
    total: usize,
    first_code: Option<&'static str>,
    details: Vec<String>,
}

impl Problems {
    fn add(&mut self, code: &'static str, message: String) {
        self.first_code.get_or_insert(code);
        self.total += 1;
        if self.details.len() < 8 {
            self.details.push(message);
        }
    }

    // Only relative names from the user's selection belong in this dialog.
    fn finish(self) -> Result<()> {
        ensure!(
            self.total == 0,
            OriginalPlan::issue(
                self.first_code.unwrap_or("verification_failed"),
                crate::tr_format!(
                    "Обнаружено проблем — {}. Показано — {}.\n{}",
                    "Problems found — {}. Shown — {}.\n{}",
                    self.total,
                    self.details.len(),
                    self.details.join("\n")
                )
            )
        );
        Ok(())
    }
}

// Read in the site's file order. A gap invalidates only its intersecting
// pieces, so a missing file cannot hide unrelated checksum failures.
fn verify(
    info: &Info,
    paths: &Paths<'_>,
    names: &[String],
    stop: &AtomicBool,
    mut progress: impl FnMut(u64),
) -> Result<Vec<Snapshot>> {
    let mut names = names.iter();
    let mut snapshots = Vec::new();
    let mut seen = HashSet::new();
    let mut problems = Problems::default();
    let mut piece = vec![0u8; info.piece_size() as usize];
    let mut index = 0;
    let mut used = 0;
    let mut readable = true;
    let mut first = None;
    let mut last = None;
    let mut checked = 0;
    let mut position = 0;
    for spec in info.files() {
        running(stop)?;
        // v2 starts a fresh Merkle tree for each file. Its virtual padding
        // aligns wire offsets and is never part of a file's final block.
        if info.is_v2() && spec.padding {
            continue;
        }
        let name = if spec.padding {
            None
        } else {
            Some(names.next().context(crate::i18n::text(CHANGED))?)
        };
        let mut reader = name.and_then(|name| match paths.open(name, spec.len) {
            Ok((file, snapshot)) => {
                if !seen.insert(snapshot.stamp.identity) {
                    problems.add(
                        "duplicate_file",
                        crate::tr_format!(
                            "{name:.120} — файл указан дважды",
                            "{name:.120} — file listed twice"
                        ),
                    );
                    return None;
                }
                snapshots.push(snapshot);
                Some(file)
            }
            Err(error) => {
                problems.add(
                    OriginalPlan::problem_code(&error).unwrap_or("file_access"),
                    format!("{name:.120} — {error}"),
                );
                None
            }
        });
        let mut left = spec.len;
        while left > 0 {
            running(stop)?;
            let chunk = (piece.len() - used).min(128 * 1024);
            let n = left.min(chunk as u64) as usize;
            let block = &mut piece[used..used + n];
            if let Some(name) = name {
                first.get_or_insert(name.as_str());
                last = Some(name.as_str());
                if let Some(file) = &mut reader {
                    // A short read followed by an error still consumed bytes.
                    let mut filled = 0;
                    while filled < n {
                        running(stop)?;
                        match file.read(&mut block[filled..]) {
                            Ok(0) => break,
                            Ok(bytes) => {
                                filled += bytes;
                                checked += bytes as u64;
                                progress(checked);
                            }
                            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                            Err(_) => break,
                        }
                    }
                    if filled < n {
                        problems.add(
                            "read_error",
                            crate::tr_format!(
                                "{name:.120} — ошибка чтения",
                                "{name:.120} — read error"
                            ),
                        );
                        reader = None;
                    }
                }
                readable &= reader.is_some();
            } else {
                block.fill(0);
            }
            used += n;
            position += n as u64;
            left -= n as u64;
            if used == piece.len()
                || (info.is_v2() && left == 0)
                || position == info.payload_length()
            {
                if readable && !info.check_piece(index, &piece[..used]) {
                    let part = index + 1;
                    let files = match (first, last) {
                        (Some(a), Some(b)) if a != b => format!("{a:.80} … {b:.80}"),
                        (Some(a), _) => format!("{a:.120}"),
                        _ => crate::i18n::text("заполнение").to_owned(),
                    };
                    problems.add(
                        "hash_mismatch",
                        crate::tr_format!(
                            "Не совпадает хеш части № {part} ({files})",
                            "Hash mismatch for piece {part} ({files})"
                        ),
                    );
                }
                index += 1;
                first = None;
                last = None;
                readable = true;
                used = 0;
            }
        }
    }
    running(stop)?;
    problems.finish()?;
    ensure!(
        position == info.payload_length() && names.next().is_none(),
        crate::i18n::text(CHANGED)
    );
    Ok(snapshots)
}

fn free(path: &Path) -> Result<bool> {
    for extension in ["torrent", "targets", "parts"] {
        match path.with_extension(extension).symlink_metadata() {
            Ok(_) => return Ok(false),
            Err(error) if error.kind() == ErrorKind::NotFound => (),
            Err(_) => bail!(crate::i18n::text(CACHE_ERROR)),
        }
    }
    Ok(true)
}

fn cache_path(cache: &Path, key: &str, digest: &str, stop: &AtomicBool) -> Result<PathBuf> {
    let stem = format!("{key}.{digest}");
    for n in 0..=u16::MAX {
        running(stop)?;
        let suffix = if n == 0 {
            String::new()
        } else {
            format!(".{n}")
        };
        let path = cache.join(format!("{stem}{suffix}.original.torrent"));
        if free(&path)? {
            return Ok(path);
        }
    }
    bail!(crate::i18n::text(CACHE_ERROR))
}

/// A complete offline check. No file handles survive while awaiting consent.
pub struct OriginalPlan {
    torrent: Torrent,
    snapshots: Vec<Snapshot>,
    volume: Volume,
    manifest: Vec<u8>,
}

impl OriginalPlan {
    pub(crate) fn issue(code: &'static str, detail: impl Into<String>) -> anyhow::Error {
        anyhow!(Problem {
            code,
            detail: detail.into()
        })
    }

    /// Only stable reason codes may leave the offline verification dialog.
    pub fn problem_code(error: &anyhow::Error) -> Option<&'static str> {
        error.downcast_ref::<Problem>().map(|issue| issue.code)
    }

    pub(crate) fn reusable(&self) -> bool {
        !self.snapshots.is_empty() && self.snapshots.iter().all(|file| file.marker.is_some())
    }

    /// Re-open each file before reusing a previous result. A timestamp and
    /// length alone cannot establish that the previously read data is intact.
    pub(crate) fn confirm(
        &self,
        preview: &Preview,
        cache: &Path,
        busy: &HashSet<String>,
        stop: &AtomicBool,
    ) -> Result<()> {
        ensure!(self.reusable(), crate::i18n::text(CHANGED));
        let paths = Paths::new(output(&self.torrent)?, cache, busy)?;
        self.recheck(preview, &paths, stop)
    }

    /// Rehash unjournaled data in the import worker, never on the queue
    /// thread. On Windows deny writes and renames until the queue replies.
    /// Rechecking individual files would miss a v1 piece spanning two files.
    pub(crate) fn lock_for_import(
        &self,
        preview: &Preview,
        cache: &Path,
        busy: &HashSet<String>,
        stop: &AtomicBool,
        progress: impl FnMut(u64),
    ) -> Result<Vec<File>> {
        let paths = Paths::new(output(&self.torrent)?, cache, busy)?;
        let original = self
            .torrent
            .original
            .as_ref()
            .context(crate::i18n::text(CHANGED))?;
        self.volume
            .check(paths.root)
            .map_err(|e| OriginalPlan::issue("volume_changed", e.to_string()))?;
        let mut guards = Vec::new();
        for (name, saved) in original.files.iter().zip(&self.snapshots) {
            running(stop)?;
            let (reader, snapshot) = paths.open(name, saved.stamp.size)?;
            ensure!(
                snapshot == *saved,
                OriginalPlan::issue("file_changed", crate::i18n::text(CHANGED))
            );
            guards.push(reader);
        }
        if !self.reusable() {
            let info = validate(preview)?;
            let fresh = verify(&info, &paths, &original.files, stop, progress)?;
            ensure!(
                fresh == self.snapshots,
                OriginalPlan::issue("file_changed", crate::i18n::text(CHANGED))
            );
        }
        Ok(guards)
    }

    /// Select the actual data directory for a multi-file torrent, or the
    /// existing file itself for a single-file torrent. Progress excludes pads.
    pub fn new(
        preview: &Preview,
        path: &Path,
        cache: &Path,
        busy: &HashSet<String>,
        stop: &AtomicBool,
        progress: impl FnMut(u64),
    ) -> Result<Self> {
        running(stop)?;
        let info = validate(preview)?;
        local(path)?;
        let meta = &preview.meta;
        let (root, files) = if info.is_multi() {
            (path, meta.files.iter().map(|f| f.name.clone()).collect())
        } else {
            let name = path
                .file_name()
                .and_then(|s| s.to_str())
                .context(crate::i18n::text(UNSAFE))?;
            (
                path.parent().context(crate::i18n::text(UNSAFE))?,
                vec![name.to_owned()],
            )
        };
        let paths = Paths::new(root, cache, busy)?;
        let volume =
            Volume::read(root).map_err(|e| OriginalPlan::issue("unavailable", e.to_string()))?;
        let snapshots = verify(&info, &paths, &files, stop, progress)?;
        let mut ownership = Ownership {
            volume_guid: volume.guid.clone(),
            ..Default::default()
        };
        for (file, snapshot) in meta.files.iter().zip(&snapshots) {
            ownership.reused.insert(file.id);
            ownership.files.insert(file.id, snapshot.stamp.clone());
        }
        let manifest = serde_json::to_vec(&ownership)?;
        let digest = metadata_digest(&preview.bytes);
        let source = cache_path(cache, &meta.key, &digest, stop)?;
        let plan = Self {
            torrent: Torrent {
                key: meta.key.clone(),
                source: source
                    .to_str()
                    .context(crate::i18n::text(UNSAFE))?
                    .to_owned(),
                directory: Some(root.to_str().context(crate::i18n::text(UNSAFE))?.to_owned()),
                files: vec![],
                original: Some(OriginalSource {
                    files,
                    digest,
                    manifest_digest: metadata_digest(&manifest),
                }),
            },
            snapshots,
            volume,
            manifest,
        };
        plan.recheck(preview, &paths, stop)?;
        Ok(plan)
    }

    /// Only attach evidence gathered by our own full scan. The source
    /// client's bitmap and advertised progress are never persisted.
    pub(crate) fn keep_proof(&mut self) -> Result<()> {
        let markers: Vec<_> = self.snapshots.iter().map(|s| s.marker).collect();
        // Even a volume without a journal can be checked again after a
        // timestamp change. Missing markers never authorize skipping a read.
        let mut ownership: Ownership = serde_json::from_slice(&self.manifest)?;
        ownership.imported = Some(markers);
        self.manifest = serde_json::to_vec(&ownership)?;
        self.torrent
            .original
            .as_mut()
            .context(crate::i18n::text(CHANGED))?
            .manifest_digest = metadata_digest(&self.manifest);
        Ok(())
    }

    pub fn torrent(&self) -> &Torrent {
        &self.torrent
    }

    fn recheck(&self, preview: &Preview, paths: &Paths<'_>, stop: &AtomicBool) -> Result<()> {
        let original = self
            .torrent
            .original
            .as_ref()
            .context(crate::i18n::text(CHANGED))?;
        ensure!(
            original.files.len() == self.snapshots.len()
                && original.files.len() == preview.meta.files.len(),
            crate::i18n::text(CHANGED)
        );
        self.volume
            .check(paths.root)
            .map_err(|e| OriginalPlan::issue("volume_changed", e.to_string()))?;
        for ((name, saved), file) in original
            .files
            .iter()
            .zip(&self.snapshots)
            .zip(&preview.meta.files)
        {
            running(stop)?;
            let (_, current) = paths.open(name, file.size)?;
            ensure!(
                current == *saved,
                OriginalPlan::issue("file_changed", crate::i18n::text(CHANGED))
            );
        }
        running(stop)
    }

    pub(crate) fn reserve(
        &self,
        preview: &Preview,
        cache: &Path,
        busy: &HashSet<String>,
    ) -> Result<Reservations> {
        let original = self
            .torrent
            .original
            .as_ref()
            .context(crate::i18n::text(CHANGED))?;
        let source = Path::new(&self.torrent.source);
        ensure!(
            source.parent() == Some(cache)
                && self.torrent.key == preview.meta.key
                && original.digest == metadata_digest(&preview.bytes),
            crate::i18n::text(CHANGED)
        );
        validate(preview)?;
        let paths = Paths::new(output(&self.torrent)?, cache, busy)?;
        ensure!(free(source)?, crate::i18n::text(CHANGED));
        self.recheck(preview, &paths, &AtomicBool::new(false))?;
        check_directory(cache).map_err(|_| anyhow!(crate::i18n::text(UNSAFE)))?;
        fs::create_dir_all(cache).map_err(|_| anyhow!(crate::i18n::text(CACHE_ERROR)))?;
        check_directory(cache).map_err(|_| anyhow!(crate::i18n::text(UNSAFE)))?;
        let mut guard = Reservations::default();
        guard
            .write_new(source, &preview.bytes)
            .map_err(|_| anyhow!(crate::i18n::text(CACHE_ERROR)))?;
        guard
            .write_new(&Ownership::path(&self.torrent), &self.manifest)
            .map_err(|_| anyhow!(crate::i18n::text(CACHE_ERROR)))?;
        Ok(guard)
    }
}
