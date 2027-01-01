//! Read-only backing for an explicitly matched set of original files.
//! Only a complete piece check on these handles can authorize seeding.
use std::{
    collections::HashSet,
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use librqbit::storage::filesystem::OurFileExt;
use shardis_engine::{create::check_name, metainfo::MAX_V1_PATH_COMPONENTS};
use shardis_libtorrent::Storage;
use stratum_core::Torrent;

use super::{Ownership, Stamp, inspect_file, open_released, output, read_stamp};
use crate::{
    handles::{HandleControl, revision},
    metainfo::Meta,
};

#[cfg(test)]
mod tests;

const CHANGED: &str = "Оригинал изменился или недоступен. Раздача остановлена.";
const INVALID: &str = "Не удалось подтвердить состав исходных файлов.";
const CLOSED: &str = "Раздача оригиналов остановлена.";

// Neither private cache paths nor local filenames belong in saved failures.
// In particular an unexpected EOF here is fatal, not an invitation to repair.
fn unavailable<E>(_: E) -> anyhow::Error {
    anyhow!(crate::i18n::text(CHANGED))
}

struct Reader {
    path: PathBuf,
    file: File,
    stamp: Stamp,
    version: Option<i128>,
}

impl Reader {
    fn open(path: PathBuf) -> Result<Self> {
        let (file, stamp) = open_released(&path).map_err(unavailable)?;
        let version = revision(&file);
        // Windows holds FILE_SHARE_READ even on volumes without a USN journal.
        #[cfg(unix)]
        ensure!(version.is_some(), crate::i18n::text(CHANGED));
        Ok(Self {
            path,
            file,
            stamp,
            version,
        })
    }

    fn check(&self) -> Result<()> {
        let current = inspect_file(&self.path).map_err(unavailable)?;
        ensure!(
            current.as_ref() == Some(&self.stamp),
            crate::i18n::text(CHANGED)
        );
        let attr = self.file.metadata().map_err(unavailable)?;
        let held = read_stamp(&self.path, &attr, Some(&self.file)).map_err(unavailable)?;
        ensure!(held == self.stamp, crate::i18n::text(CHANGED));
        ensure!(
            revision(&self.file) == self.version,
            crate::i18n::text(CHANGED)
        );
        Ok(())
    }

    fn read(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.check()?;
        if !buf.is_empty() {
            self.file.pread_exact(offset, buf).map_err(unavailable)?;
            self.check()?;
        }
        Ok(())
    }
}

pub(super) fn manifest(t: &Torrent, count: usize) -> Result<Ownership> {
    // Unlike writable downloads, an original has a single closed record.
    // Reject append-only write logs, missing targets and legacy empty lists.
    let reader = Reader::open(Ownership::path(t))?;
    // Each stamp contains only two IDs, a length and two timestamps.
    ensure!(
        reader.stamp.size <= 1024 + 512 * count as u64,
        crate::i18n::text(INVALID)
    );
    let original = t.original.as_ref().context(crate::i18n::text(INVALID))?;
    let mut data = vec![0; reader.stamp.size as usize];
    (&reader.file).read_exact(&mut data).map_err(unavailable)?;
    reader.check()?;
    ensure!(
        super::metadata_digest(&data) == original.manifest_digest,
        crate::i18n::text(INVALID)
    );
    let map: Ownership =
        serde_json::from_slice(&data).map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
    ensure!(!map.owns_root, crate::i18n::text(INVALID));
    ensure!(map.files.len() == count, crate::i18n::text(INVALID));
    ensure!(map.reused.len() == count, crate::i18n::text(INVALID));
    Ok(map)
}

pub(super) fn owns_manifest(t: &Torrent) -> bool {
    t.original
        .as_ref()
        .is_some_and(|source| manifest(t, source.files.len()).is_ok())
}

struct Readers {
    files: Vec<Reader>,
    invalidated: bool,
}

pub(crate) type ImportProof = Vec<(u32, std::time::SystemTime, Option<(u64, i128)>)>;

pub(crate) struct Original {
    pub(crate) import_proof: Option<ImportProof>,
    hash: String,
    layout: Vec<(u32, u64)>,
    pub(crate) verified_import: HashSet<u32>,
    readers: Mutex<Option<Readers>>,
}

impl Original {
    // Meta::load_checked already authenticated the exact cached .torrent,
    // including the digest of the tracker fields outside of info.
    pub(crate) fn open(t: &Torrent, meta: &Meta) -> Result<Arc<Self>> {
        Self::open_with_proof(t, meta, None)
    }

    pub(crate) fn open_with_proof(
        t: &Torrent,
        meta: &Meta,
        previous: Option<&ImportProof>,
    ) -> Result<Arc<Self>> {
        let original = t.original.as_ref().context(crate::i18n::text(INVALID))?;
        let source = Path::new(&t.source);
        let cache = source.parent().context(crate::i18n::text(INVALID))?;
        super::check_source(t, cache).map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
        inspect_file(source)
            .map_err(unavailable)?
            .context(crate::i18n::text(INVALID))?;
        let count = meta.files.len();
        ensure!(
            t.key == meta.key && (t.key.len() == 40 || (t.key.len() == 64 && !meta.private)),
            crate::i18n::text(INVALID)
        );
        ensure!(
            t.files.is_empty() && original.files.len() == count,
            crate::i18n::text(INVALID)
        );
        ensure!(
            meta.files.iter().any(|f| f.size != 0),
            crate::i18n::text(INVALID)
        );
        ensure!(
            meta.files.windows(2).all(|p| p[0].id < p[1].id),
            crate::i18n::text(INVALID)
        );
        check_name(&meta.name).map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
        if !meta.multi {
            ensure!(
                count == 1 && meta.files[0].id == 0,
                crate::i18n::text(INVALID)
            );
            // BEP 52 uses the leaf path for a single file. The suggested
            // display name in the info dictionary may differ.
            if !meta.is_v2() {
                ensure!(meta.files[0].name == meta.name, crate::i18n::text(INVALID));
            }
        }
        let root = output(t)?;
        let map = manifest(t, count)?;
        let mut names = HashSet::new();
        let mut files = Vec::with_capacity(count);
        let mut layout = Vec::with_capacity(count);
        let mut verified_import = HashSet::new();
        let mut import_proof = map.imported.as_ref().map(|_| Vec::with_capacity(count));
        for (f, name) in meta.files.iter().zip(&original.files) {
            if meta.multi {
                ensure!(name == &f.name, crate::i18n::text(INVALID));
            } else {
                ensure!(!name.contains('/'), crate::i18n::text(INVALID));
            }
            ensure!(map.reused.contains(&f.id), crate::i18n::text(INVALID));
            let expected = map.files.get(&f.id).context(crate::i18n::text(INVALID))?;
            ensure!(expected.size == f.size, crate::i18n::text(INVALID));
            let mut path = root.to_path_buf();
            for (depth, part) in name.split('/').enumerate() {
                ensure!(depth < MAX_V1_PATH_COMPONENTS, crate::i18n::text(INVALID));
                check_name(part).map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
                path.push(part);
            }
            ensure!(
                names.insert(name.to_uppercase()),
                crate::i18n::text(INVALID)
            );
            let reader = Reader::open(path)?;
            if let (Some(markers), Some(proof)) = (&map.imported, &mut import_proof) {
                ensure!(
                    reader.stamp.same_file(expected) && reader.stamp.size == expected.size,
                    crate::i18n::text(CHANGED)
                );
                ensure!(markers.len() == count, crate::i18n::text(INVALID));
                // The digest of this manifest is pinned in the queue. Certify
                // only the exact file and journal version held by this reader.
                let (modified, saved) = previous
                    .filter(|proof| proof.len() == count)
                    .and_then(|proof| proof.get(files.len()))
                    .filter(|(id, _, _)| *id == f.id)
                    .map(|&(_, time, marker)| (time, marker))
                    .unwrap_or((expected.modified, markers[files.len()]));
                let current = super::native::verified_marker(&reader.file);
                proof.push((f.id, reader.stamp.modified, current));
                if reader.stamp.modified == modified && current.is_some() && current == saved {
                    verified_import.insert(f.id);
                } else {
                    let reason = match (saved, current) {
                        _ if reader.stamp.modified != modified => "mtime",
                        (Some((a, _)), Some((b, _))) if a != b => "journal_changed",
                        (Some(_), Some(_)) => "usn",
                        _ => "journal_unavailable",
                    };
                    crate::recheck::event(&t.key, "restore_file", reason, Some(f.id), 0, None);
                }
            } else {
                ensure!(&reader.stamp == expected, crate::i18n::text(CHANGED));
            }
            files.push(reader);
            layout.push((f.id, f.size));
        }
        let readers = Readers {
            files,
            invalidated: false,
        };
        let storage = Arc::new(Self {
            hash: t.key.clone(),
            layout,
            verified_import,
            import_proof,
            readers: Mutex::new(Some(readers)),
        });
        storage.validate_released()?;
        Ok(storage)
    }

    // Serialize Stop with a single disk operation. Keep the handles until
    // close even after an error, and never resume an invalidated set in place.
    fn with_reader(&self, index: usize, op: impl FnOnce(&Reader) -> Result<()>) -> Result<()> {
        let mut guard = self.readers.lock().map_err(unavailable)?;
        let readers = guard.as_mut().context(crate::i18n::text(CLOSED))?;
        ensure!(!readers.invalidated, crate::i18n::text(CHANGED));
        let result = op(&readers.files[index]);
        if result.is_err() {
            readers.invalidated = true;
        }
        result
    }

    fn check_all(&self, stop: Option<&AtomicBool>) -> Result<()> {
        for index in 0..self.layout.len() {
            if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
                return Err(io::Error::from(io::ErrorKind::Interrupted).into());
            }
            self.with_reader(index, Reader::check)?;
        }
        Ok(())
    }
}

impl Storage for Original {
    fn info_hash(&self) -> String {
        self.hash.clone()
    }

    fn layout(&self) -> Vec<(u32, u64)> {
        self.layout.clone()
    }

    // FILE_SHARE_READ excludes edits to the held original on Windows.
    // Before every shared handoff also prove that its path, identity and
    // available revision still match. Any mismatch invalidates the set.
    #[cfg(windows)]
    fn can_reuse_upload(&self, id: u32) -> bool {
        self.layout
            .binary_search_by_key(&id, |entry| entry.0)
            .is_ok_and(|index| self.with_reader(index, Reader::check).is_ok())
    }

    fn validate_cached(&self, stop: &AtomicBool) -> Result<()> {
        self.check_all(Some(stop))
    }

    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        let index = self
            .layout
            .binary_search_by_key(&id, |entry| entry.0)
            .map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
        let size = self.layout[index].1;
        ensure!(
            offset <= size && buf.len() as u64 <= size - offset,
            crate::i18n::text("Запрос за границей оригинала")
        );
        let result = self.with_reader(index, |reader| reader.read(offset, buf));
        if result.is_err() {
            buf.fill(0);
        }
        result
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> Result<()> {
        bail!(crate::i18n::text("Запись в исходные файлы запрещена"))
    }
}

impl HandleControl for Original {
    fn validate_released(&self) -> Result<()> {
        self.check_all(None)
    }

    fn finish_verified(&self, _: bool, _: &[u64]) -> Result<()> {
        self.validate_released()
    }

    fn close(&self) {
        let mut guard = self.readers.lock().unwrap_or_else(|e| e.into_inner());
        guard.take();
    }
}
