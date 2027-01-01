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
        volumes::check_space(t, meta, &ids, 0)?;
        Ok(Self { files: ids, added })
    }

    /// The caller has stopped the previous run. Reload the write journal now,
    /// after all modification records for the old selection are final.
    pub fn reserve(&self, t: &Torrent, meta: &Meta) -> Result<Reservations> {
        super::writable(t)?;
        let root = output(t)?;
        let mut ownership = Ownership::load(t)?;
        let volume = ownership.volume(t)?;
        ownership.volume_guid.clone_from(&volume.guid);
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
                    let stamp = guard.create(root, &path, &volume)?;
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
        let edges = Edges::new(t, meta, &self.files);
        for f in &meta.files {
            if let Some(&index) = created.get(&f.id) {
                let (path, stamp, _) = &mut guard.created[index];
                let copied = edges.copy(f, path, stamp, true);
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
                edges.copy(f, &root.join(&f.name), stamp, false)?;
            }
        }
        // This is a superset: the old SQLite selection still works if its
        // replacement fails to commit. The guard rolls back new files.
        ownership.save(t)?;
        Ok(guard)
    }
}

struct Edges<'a> {
    meta: &'a Meta,
    scratch: PathBuf,
    ranges: BTreeMap<u32, Vec<std::ops::Range<u64>>>,
}

impl<'a> Edges<'a> {
    fn new(t: &Torrent, meta: &'a Meta, files: &[u32]) -> Self {
        // A newly selected file can reuse fragments of the old selection.
        // A newly skipped file contributes fragments to the new selection.
        let mut ranges = scratch::ranges(meta, &t.files);
        ranges.extend(scratch::ranges(meta, files));
        Self {
            meta,
            scratch: Path::new(&t.source).with_extension("parts"),
            ranges,
        }
    }

    /// Writes only to private scratch or a newly reserved, empty file.
    /// No bytes become verified until the backend checks the entire piece.
    fn copy(
        &self,
        file: &crate::metainfo::File,
        path: &Path,
        stamp: &Stamp,
        added: bool,
    ) -> Result<()> {
        use std::io::{Read, Seek, SeekFrom};
        let id = file.id;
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
        let disk_len = if added { current.size } else { actual.size };
        let packed = scratch::Packed::new(self.meta, file)
            .filter(|layout| layout.compatible(file.size, disk_len));
        for span in ranges {
            let len = span.end - span.start;
            let position = if let Some(layout) = packed {
                layout
                    .physical(span.start, len)
                    .context(crate::i18n::text("Запрос за границей файла"))?
            } else {
                span.start
            };
            let (src, dst) = if added {
                (position, span.start)
            } else {
                (span.start, position)
            };
            if src >= current.size
                || (!sparse && (added || packed.is_none()) && dst > target.metadata()?.len())
            {
                continue;
            }
            source.seek(SeekFrom::Start(src))?;
            target.seek(SeekFrom::Start(dst))?;
            let count = len.min(current.size - src);
            ensure!(
                std::io::copy(&mut Read::by_ref(&mut source).take(count), &mut target)? == count,
                crate::i18n::text("Изменился размер файла")
            );
        }
        // Preserve the boundary before the durable selection can change.
        target.sync_all()?;
        Ok(())
    }
}
