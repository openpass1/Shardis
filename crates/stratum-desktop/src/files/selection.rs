//! Change the visible file set without moving or deleting any user data.
//! Inactive reservations remain in the manifest, but confer no permission
//! to write an existing path unless its last detached stamp still matches.
use super::*;

pub(crate) struct Selection {
    pub files: Vec<u32>,
    added: BTreeMap<u32, Option<Stamp>>,
}

impl Selection {
    pub fn plan(
        t: &Torrent,
        meta: &Meta,
        mut ids: Vec<u32>,
        cache: &Path,
        busy: &HashSet<String>,
    ) -> Result<Self> {
        super::writable(t)?;
        validate_files(meta, &mut ids)?;
        if ids.len() == meta.files.len() {
            ids.clear();
        }
        let root = output(t)?;
        check_directory(root)?;
        let reserved = normalized(
            cache
                .parent()
                .context(crate::i18n::text("Нет папки профиля"))?,
        ) + "/";
        let ownership = Ownership::load(t)?;
        ensure!(
            !ownership.files.is_empty(),
            crate::i18n::text("Сначала возобновите раздачу старой версии для проверки файлов")
        );
        let mut added = BTreeMap::new();
        for f in meta.files.iter().filter(|f| selected(&ids, f.id)) {
            let path = root.join(&f.name);
            let name = normalized(&path);
            ensure!(
                !name.starts_with(&reserved),
                crate::i18n::text("Нельзя загружать файлы в папку профиля")
            );
            ensure!(
                super::available(&path, busy)?,
                crate::tr_format!(
                    "Этот файл уже принадлежит другой раздаче — {}",
                    "This file already belongs to another torrent — {}",
                    f.name
                )
            );
            if selected(&t.files, f.id) {
                continue;
            }
            let stamp = inspect_file(&path)?;
            ensure!(
                stamp.is_none() || ownership.files.get(&f.id) == stamp.as_ref(),
                crate::tr_format!(
                    "На диске уже есть другой файл «{}». Переместите его и повторите выбор",
                    "A different file named “{}” already exists on disk. Move it and select the file again",
                    f.name
                )
            );
            added.insert(f.id, stamp);
        }
        Ok(Self { files: ids, added })
    }

    /// The caller has stopped the previous run. Reload the write journal now,
    /// after all modification records for the old selection are final.
    pub fn reserve(&self, t: &Torrent, meta: &Meta, bytes: &[u8]) -> Result<Reservations> {
        super::writable(t)?;
        let root = output(t)?;
        let mut ownership = Ownership::load(t)?;
        let mut guard = Reservations::default();
        let mut created = BTreeMap::new();
        for f in &meta.files {
            let path = root.join(&f.name);
            if let Some(expected) = self.added.get(&f.id) {
                ensure!(
                    inspect_file(&path)?.as_ref() == expected.as_ref(),
                    crate::i18n::text("Файлы изменились. Повторите выбор")
                );
                if let Some(current) = expected {
                    ensure!(
                        ownership.files.get(&f.id) == Some(current),
                        crate::i18n::text("Файл изменился после исключения из загрузки")
                    );
                } else {
                    created.insert(f.id, guard.created.len());
                    let stamp = guard.create(root, &path)?;
                    ownership.files.insert(f.id, stamp);
                    ownership.reused.remove(&f.id);
                }
            } else if selected(&t.files, f.id)
                && !selected(&self.files, f.id)
                && let Ok(Some(stamp)) = inspect_file(&path)
                && ownership.verify(f.id, &stamp, &path).is_ok()
                && !ownership.reused.contains(&f.id)
            {
                ownership.files.insert(f.id, stamp);
            }
        }
        // A v1 piece can straddle a newly excluded file. Retain just the
        // edges needed by the remaining files, never the entire neighbour.
        // Missing bytes will be fetched normally after the backend recheck.
        let edges = if meta.is_v2() {
            // BEP 52 aligns every non-empty file to its own piece boundary.
            Edges::default()
        } else {
            Edges::new(t, bytes, &self.files)?
        };
        for f in &meta.files {
            if let Some(&index) = created.get(&f.id) {
                let (path, stamp) = &mut guard.created[index];
                let copied = edges.copy(f.id, path, stamp, true);
                // Even a failed copy may update the rollback reservation.
                if let Some(after) = inspect_file(path)?
                    && stamp.same_file(&after)
                {
                    *stamp = after.clone();
                    ownership.files.insert(f.id, after);
                } else {
                    bail!(crate::i18n::text("Новый файл был заменён"));
                }
                copied?;
            } else if selected(&t.files, f.id)
                && !selected(&self.files, f.id)
                && let Some(stamp) = ownership.files.get(&f.id)
            {
                edges.copy(f.id, &root.join(&f.name), stamp, false)?;
            }
        }
        // This is a superset: the old SQLite selection still works if its
        // replacement fails to commit. The guard rolls back new files.
        ownership.save(t)?;
        Ok(guard)
    }
}

/// A shared piece always includes the first or last byte of a selected
/// file. Track those piece indices instead of allocating a full piece map.
#[derive(Default)]
struct Edges {
    scratch: PathBuf,
    ranges: BTreeMap<u32, Vec<std::ops::Range<u64>>>,
}

impl Edges {
    fn new(t: &Torrent, bytes: &[u8], files: &[u32]) -> Result<Self> {
        let raw = librqbit::torrent_from_bytes(bytes)?;
        let info = raw.info.data.validate()?;
        let size = u64::from(info.info().piece_length);
        let mut old_edges = HashSet::new();
        let mut new_edges = HashSet::new();
        let mut changes = vec![];
        for (i, f) in info.iter_file_details_ext().enumerate() {
            if f.details.attrs().padding || f.details.len == 0 {
                continue;
            }
            let id = i as u32;
            let start = f.offset;
            let end = start + f.details.len;
            let first = start / size;
            let last = (end - 1) / size;
            let old = selected(&t.files, id);
            let new = selected(files, id);
            if old {
                old_edges.extend([first, last]);
            }
            if new {
                new_edges.extend([first, last]);
            }
            if old != new {
                changes.push((id, start, end, new, first, last));
            }
        }
        let mut ranges: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for (id, start, end, added, first, last) in changes {
            let edges = if added { &old_edges } else { &new_edges };
            for piece in [Some(first), (first != last).then_some(last)]
                .into_iter()
                .flatten()
            {
                if edges.contains(&piece) {
                    let offset = (piece * size).saturating_sub(start);
                    let limit = end.min((piece + 1).saturating_mul(size)) - start;
                    ranges.entry(id).or_default().push(offset..limit);
                }
            }
        }
        Ok(Self {
            scratch: Path::new(&t.source).with_extension("parts"),
            ranges,
        })
    }

    /// Writes only to private scratch or a newly reserved, empty file.
    /// No bytes become verified until the backend checks the entire piece.
    fn copy(&self, id: u32, path: &Path, stamp: &Stamp, added: bool) -> Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let Some(ranges) = self.ranges.get(&id) else {
            return Ok(());
        };
        let scratch = self.scratch.join(id.to_string());
        let (from, to, target_stamp) = if added {
            (scratch.as_path(), path, Some(stamp.clone()))
        } else {
            check_directory(&self.scratch)?;
            fs::create_dir_all(&self.scratch)?;
            check_directory(&self.scratch)?;
            (path, scratch.as_path(), inspect_file(&scratch)?)
        };
        let Some(current) = inspect_file(from)? else {
            return Ok(());
        };
        if !added && *stamp != current {
            return Ok(());
        }
        let mut source = active_options(false).open(from)?;
        ensure!(
            read_stamp(from, &source.metadata()?, Some(&source))? == current,
            crate::i18n::text("Изменился исходный файл")
        );
        let mut target = active_options(true)
            .create_new(target_stamp.is_none())
            .open(to)?;
        let actual = read_stamp(to, &target.metadata()?, Some(&target))?;
        ensure!(
            target_stamp.is_none_or(|old| old == actual),
            crate::i18n::text("Изменился файл назначения")
        );
        let sparse = mark_sparse(&target);
        for span in ranges {
            let offset = span.start;
            if offset >= current.size || (!sparse && offset > target.metadata()?.len()) {
                continue;
            }
            source.seek(SeekFrom::Start(offset))?;
            target.seek(SeekFrom::Start(offset))?;
            let count = span.end.min(current.size) - offset;
            ensure!(
                std::io::copy(&mut Read::by_ref(&mut source).take(count), &mut target)? == count,
                crate::i18n::text("Изменился размер файла")
            );
        }
        Ok(())
    }
}
