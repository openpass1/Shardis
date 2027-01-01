//! Match an existing data set to an unchanged v1 torrent. Only the two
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
    open_released, output,
};
use crate::{handles::revision, metainfo::Preview};

#[cfg(test)]
mod tests;

const CHANGED: &str = "Файлы или метаданные изменились. Повторите проверку.";
const UNSAFE: &str = "Выберите локальный путь без ссылок и переходов к родительской папке.";
const UNAVAILABLE: &str = "нет доступа, ссылка или файл занят";
const CACHE_ERROR: &str = "Не удалось сохранить метаданные в профиле.";

fn running(stop: &AtomicBool) -> Result<()> {
    ensure!(!stop.load(Ordering::Acquire), "Проверка отменена");
    Ok(())
}

// The preview is a view, not authority to open arbitrary paths. In particular
// the alternate root must not alter the original info dictionary or file IDs.
fn validate(preview: &Preview) -> Result<Info> {
    let torrent = TorrentFile::parse_for_session(&preview.bytes, Scope::Public)
        .or_else(|_| TorrentFile::parse_for_session(&preview.bytes, Scope::Loopback))
        .map_err(|_| anyhow!("Нужен корректный файл .torrent v1"))?;
    let info = torrent.info;
    let meta = &preview.meta;
    ensure!(
        !info.is_v2() && preview.hybrid_btih.is_none(),
        "Раздача исходных файлов доступна для торрентов v1"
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
        CHANGED
    );
    Ok(info)
}

fn local(path: &Path) -> Result<()> {
    ensure!(path.is_absolute(), UNSAFE);
    for part in path.components() {
        match part {
            Component::Prefix(prefix) => ensure!(
                matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)),
                UNSAFE
            ),
            Component::Normal(name) => {
                check_name(name.to_str().context(UNSAFE)?).map_err(|_| anyhow!(UNSAFE))?;
            }
            Component::RootDir => (),
            _ => bail!(UNSAFE),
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
        check_directory(root).map_err(|_| anyhow!(UNSAFE))?;
        check_directory(cache).map_err(|_| anyhow!(UNSAFE))?;
        ensure!(root.is_dir(), "Выберите существующую папку с данными");
        let profile = cache.parent().context("Нет папки профиля")?;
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
            "файл уже занят другой раздачей"
        );
        for profile in &self.forbidden {
            let prefix = ordinary(profile).trim_end_matches('/');
            ensure!(
                !plain
                    .strip_prefix(prefix)
                    .is_some_and(|tail| tail.is_empty() || tail.starts_with('/')),
                "нельзя раздавать файлы профиля"
            );
        }
        Ok(())
    }

    fn open(&self, name: &str, size: u64) -> Result<(File, Snapshot)> {
        let path = self.root.join(name);
        self.available(&path)?;
        // Reject links and junctions in the original spelling first.
        let prior = inspect_file(&path)
            .map_err(|_| anyhow!(UNAVAILABLE))?
            .context("файл отсутствует")?;
        self.available(&path.canonicalize().map_err(|_| anyhow!(UNAVAILABLE))?)?;
        ensure!(prior.size == size, "размер не совпадает");
        let (file, stamp) = open_released(&path).map_err(|_| anyhow!(UNAVAILABLE))?;
        ensure!(stamp == prior, CHANGED);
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
    details: Vec<String>,
}

impl Problems {
    fn add(&mut self, message: String) {
        self.total += 1;
        if self.details.len() < 8 {
            self.details.push(message);
        }
    }

    // Only relative names from the user's selection belong in this dialog.
    fn finish(self) -> Result<()> {
        ensure!(
            self.total == 0,
            "Обнаружено проблем — {}. Показано — {}.\n{}",
            self.total,
            self.details.len(),
            self.details.join("\n")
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
        let name = if spec.padding {
            None
        } else {
            Some(names.next().context(CHANGED)?)
        };
        let mut reader = name.and_then(|name| match paths.open(name, spec.len) {
            Ok((file, snapshot)) => {
                if !seen.insert(snapshot.stamp.identity) {
                    problems.add(format!("{name:.120} — файл указан дважды"));
                    return None;
                }
                snapshots.push(snapshot);
                Some(file)
            }
            Err(error) => {
                problems.add(format!("{name:.120} — {error}"));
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
                    if file.read_exact(block).is_ok() {
                        checked += n as u64;
                        progress(checked);
                    } else {
                        problems.add(format!("{name:.120} — ошибка чтения"));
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
            if used == piece.len() || position == info.length() {
                if readable && !info.check_piece(index, &piece[..used]) {
                    let part = index + 1;
                    let files = match (first, last) {
                        (Some(a), Some(b)) if a != b => format!("{a:.80} … {b:.80}"),
                        (Some(a), _) => format!("{a:.120}"),
                        _ => "заполнение".to_owned(),
                    };
                    problems.add(format!("Не совпадает хеш части № {part} ({files})"));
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
    ensure!(position == info.length() && names.next().is_none(), CHANGED);
    Ok(snapshots)
}

fn free(path: &Path) -> Result<bool> {
    for extension in ["torrent", "targets", "parts"] {
        match path.with_extension(extension).symlink_metadata() {
            Ok(_) => return Ok(false),
            Err(error) if error.kind() == ErrorKind::NotFound => (),
            Err(_) => bail!(CACHE_ERROR),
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
    bail!(CACHE_ERROR)
}

/// A complete offline check. No file handles survive while awaiting consent.
pub struct OriginalPlan {
    torrent: Torrent,
    snapshots: Vec<Snapshot>,
    manifest: Vec<u8>,
}

impl OriginalPlan {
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
            let name = path.file_name().and_then(|s| s.to_str()).context(UNSAFE)?;
            (path.parent().context(UNSAFE)?, vec![name.to_owned()])
        };
        let paths = Paths::new(root, cache, busy)?;
        let snapshots = verify(&info, &paths, &files, stop, progress)?;
        let mut ownership = Ownership::default();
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
                source: source.to_str().context(UNSAFE)?.to_owned(),
                directory: Some(root.to_str().context(UNSAFE)?.to_owned()),
                files: vec![],
                original: Some(OriginalSource {
                    files,
                    digest,
                    manifest_digest: metadata_digest(&manifest),
                }),
            },
            snapshots,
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
            .context(CHANGED)?
            .manifest_digest = metadata_digest(&self.manifest);
        Ok(())
    }

    pub fn torrent(&self) -> &Torrent {
        &self.torrent
    }

    fn recheck(&self, preview: &Preview, paths: &Paths<'_>, stop: &AtomicBool) -> Result<()> {
        let original = self.torrent.original.as_ref().context(CHANGED)?;
        ensure!(
            original.files.len() == self.snapshots.len()
                && original.files.len() == preview.meta.files.len(),
            CHANGED
        );
        for ((name, saved), file) in original
            .files
            .iter()
            .zip(&self.snapshots)
            .zip(&preview.meta.files)
        {
            running(stop)?;
            let (_, current) = paths.open(name, file.size)?;
            ensure!(current == *saved, CHANGED);
        }
        running(stop)
    }

    pub(crate) fn reserve(
        &self,
        preview: &Preview,
        cache: &Path,
        busy: &HashSet<String>,
    ) -> Result<Reservations> {
        let original = self.torrent.original.as_ref().context(CHANGED)?;
        let source = Path::new(&self.torrent.source);
        ensure!(
            source.parent() == Some(cache)
                && self.torrent.key == preview.meta.key
                && original.digest == metadata_digest(&preview.bytes),
            CHANGED
        );
        validate(preview)?;
        let paths = Paths::new(output(&self.torrent)?, cache, busy)?;
        ensure!(free(source)?, CHANGED);
        self.recheck(preview, &paths, &AtomicBool::new(false))?;
        check_directory(cache).map_err(|_| anyhow!(UNSAFE))?;
        fs::create_dir_all(cache).map_err(|_| anyhow!(CACHE_ERROR))?;
        check_directory(cache).map_err(|_| anyhow!(UNSAFE))?;
        let mut guard = Reservations::default();
        guard
            .write_new(source, &preview.bytes)
            .map_err(|_| anyhow!(CACHE_ERROR))?;
        guard
            .write_new(&Ownership::path(&self.torrent), &self.manifest)
            .map_err(|_| anyhow!(CACHE_ERROR))?;
        Ok(guard)
    }
}
