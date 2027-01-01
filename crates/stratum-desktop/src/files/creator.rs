//! Offline v1 creation. This module has no queue or network session. Opening
//! the original files for seeding requires a separate, explicit operation.
mod source;
#[cfg(test)]
mod tests;

use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, ensure};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use shardis_engine::{
    create::{Plan, PublicTracker},
    metainfo::{FileSpec, TorrentFile},
};

use crate::metainfo::{self, Preview};
pub use source::{Item, Source};

#[derive(Default)]
pub struct Options {
    pub piece_size: Option<u32>,
    pub tracker: String,
    pub comment: String,
}

pub struct Selection<'a> {
    source: &'a Source,
    indices: Vec<usize>,
    plan: Plan,
}

fn running(stop: &AtomicBool) -> Result<()> {
    ensure!(
        !stop.load(Ordering::Acquire),
        crate::i18n::text("Создание отменено")
    );
    Ok(())
}

impl Source {
    /// Retain the scanner's order even when the view is sorted differently.
    /// An empty selection never silently expands to the entire directory.
    pub fn prepare(&self, ids: &[u32], options: &Options) -> Result<Selection<'_>> {
        let count = self.items().len();
        ensure!(
            !ids.is_empty() && ids.len() <= count,
            crate::i18n::text("Выберите файлы")
        );
        ensure!(
            ids.len() <= shardis_engine::create::MAX_FILES,
            crate::i18n::text("Слишком много файлов для .torrent. Исключите часть файлов.")
        );
        let mut indices: Vec<_> = ids.iter().map(|&id| id as usize).collect();
        indices.sort_unstable();
        ensure!(
            indices.last().is_some_and(|&id| id < count)
                && indices.windows(2).all(|pair| pair[0] != pair[1]),
            crate::i18n::text("Проверьте выбор файлов")
        );
        let files: Vec<_> = indices
            .iter()
            .map(|&id| {
                let item = &self.items()[id];
                FileSpec {
                    len: item.size(),
                    path: item.path().to_vec(),
                    padding: false,
                }
            })
            .collect();
        let tracker = match options.tracker.trim() {
            "" => None,
            url => Some(
                PublicTracker::parse(url)
                    .context(crate::i18n::text("Нужен публичный адрес трекера"))?,
            ),
        };
        let plan = Plan::new(
            self.name(),
            self.is_multi(),
            &files,
            options.piece_size,
            tracker.as_ref(),
            &options.comment,
        )
        .context(crate::i18n::text("Проверьте размер части и состав раздачи"))?;
        Ok(Selection {
            source: self,
            indices,
            plan,
        })
    }
}

// Hash a single continuous byte stream, including across empty files.
// The final partial piece is emitted exactly once at the end of the set.
struct Pieces {
    digest: Sha1,
    hashes: Vec<[u8; 20]>,
    size: usize,
    used: usize,
}

impl Pieces {
    fn push(&mut self, mut input: &[u8]) {
        while !input.is_empty() {
            let count = input.len().min(self.size - self.used);
            self.digest.update(&input[..count]);
            input = &input[count..];
            self.used += count;
            if self.used == self.size {
                let full = std::mem::replace(&mut self.digest, Sha1::new());
                self.hashes.push(full.finish());
                self.used = 0;
            }
        }
    }

    fn finish(mut self) -> Vec<[u8; 20]> {
        if self.used > 0 {
            self.hashes.push(self.digest.finish());
        }
        self.hashes
    }
}

fn temporary_error<E>(_: E) -> anyhow::Error {
    anyhow::anyhow!(crate::i18n::text(
        "Не удалось проверить временный файл .torrent"
    ))
}

// Keep a reader on the original object across writer close, by-name read
// and no-replace rename. Windows finalizes LastWriteTime on writer close.
fn reopen(temp: &tempfile::TempPath, stamp: &super::Stamp) -> Result<File> {
    ensure!(
        super::inspect_file(temp)?.as_ref() == Some(stamp),
        crate::i18n::text("Временный файл изменился")
    );
    let mut options = File::options();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ};
        options.share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE);
    }
    let file = options.open(temp)?;
    let current = super::read_stamp(temp, &file.metadata()?, Some(&file))?;
    ensure!(
        &current == stamp,
        crate::i18n::text("Временный файл изменился")
    );
    Ok(file)
}

impl Selection<'_> {
    pub fn total(&self) -> u64 {
        self.plan.total()
    }

    pub fn piece_size(&self) -> u32 {
        self.plan.piece_size()
    }

    /// Keep the checked read handles until publication. In particular, the
    /// Windows reader denies other writers and renames throughout this period.
    fn hash(
        &self,
        stop: &AtomicBool,
        mut progress: impl FnMut(u64),
    ) -> Result<(Vec<[u8; 20]>, Vec<File>)> {
        let mut pieces = Pieces {
            digest: Sha1::new(),
            hashes: Vec::new(),
            size: self.piece_size() as usize,
            used: 0,
        };
        let mut readers = Vec::with_capacity(self.indices.len());
        let mut buffer = vec![0u8; 128 * 1024];
        let mut done = 0;
        for &index in &self.indices {
            running(stop)?;
            let mut file = self.source.open(index)?;
            let mut remaining = self.source.items()[index].size();
            while remaining != 0 {
                running(stop)?;
                let size = remaining.min(buffer.len() as u64) as usize;
                file.read_exact(&mut buffer[..size])
                    .context(crate::i18n::text("Не удалось прочитать исходный файл"))?;
                pieces.push(&buffer[..size]);
                done += size as u64;
                remaining -= size as u64;
                progress(done);
            }
            ensure!(
                file.read(&mut [0])? == 0,
                crate::i18n::text("Исходный файл изменился")
            );
            self.source.check(index, &file)?;
            readers.push(file);
        }
        ensure!(
            done == self.plan.total(),
            crate::i18n::text("Размер данных изменился")
        );
        Ok((pieces.finish(), readers))
    }

    pub fn save(
        &self,
        output: &Path,
        stop: &AtomicBool,
        progress: impl FnMut(u64),
    ) -> Result<Preview> {
        self.publish(output, stop, progress, |temp, data| {
            temp.write_all(data)?;
            temp.sync_all()?;
            Ok(())
        })
    }

    fn publish(
        &self,
        output: &Path,
        stop: &AtomicBool,
        progress: impl FnMut(u64),
        write: impl FnOnce(&mut File, &[u8]) -> Result<()>,
    ) -> Result<Preview> {
        running(stop)?;
        self.source.check_output(output)?;
        let name = output
            .file_name()
            .and_then(|n| n.to_str())
            .context(crate::i18n::text("Укажите имя файла .torrent"))?;
        shardis_engine::create::check_name(name)
            .context(crate::i18n::text("Недопустимое имя .torrent"))?;
        ensure!(
            name.to_ascii_lowercase().ends_with(".torrent"),
            crate::i18n::text("Укажите расширение .torrent")
        );
        let (hashes, readers) = self.hash(stop, progress)?;
        running(stop)?;
        let encoded = self.plan.encode(&hashes)?;
        let expected = TorrentFile::parse(&encoded)?;
        self.source.check_output(output)?;
        let path = super::publication_path(output).map_err(temporary_error)?;
        let parent = path
            .parent()
            .context(crate::i18n::text("Выберите папку для сохранения"))?;
        let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(|e| {
            anyhow::anyhow!(crate::tr_format!(
                "Ошибка временного файла ({})",
                "Temporary file error ({})",
                e.kind()
            ))
        })?;
        write(temp.as_file_mut(), &encoded)
            .context(crate::i18n::text("Не удалось записать .torrent"))?;
        running(stop)?;

        let handle = temp.as_file();
        let written = super::read_stamp(temp.path(), &handle.metadata()?, Some(handle))
            .map_err(temporary_error)?;
        let pin = File::open(temp.path()).map_err(temporary_error)?;
        let temp = temp.into_temp_path();
        let stamp =
            super::read_stamp(&temp, &pin.metadata()?, Some(&pin)).map_err(temporary_error)?;
        ensure!(
            written.same_file(&stamp) && stamp.size == encoded.len() as u64,
            crate::i18n::text("Временный файл изменился")
        );
        let reader = reopen(&temp, &stamp).map_err(temporary_error)?;
        let mut checked = Vec::with_capacity(encoded.len());
        (&reader).take(stamp.size + 1).read_to_end(&mut checked)?;
        ensure!(
            checked == encoded,
            crate::i18n::text("Записаны неверные данные .torrent")
        );
        let preview = metainfo::preview(checked, vec![], None)?;
        let hash = data_encoding::HEXLOWER.encode(&expected.hash);
        ensure!(
            preview.meta.key == hash
                && preview.meta.name == self.source.name()
                && preview.meta.multi == self.source.is_multi()
                && preview.meta.files.len() == self.indices.len(),
            crate::i18n::text("Не удалось подтвердить сохранённые метаданные")
        );
        // libtorrent can interpret a path as legacy padding even if the
        // other parsers accept it. Its offline adapter checks every file ID.
        shardis_libtorrent::validate(
            &preview.bytes,
            &preview.meta.key,
            preview.meta.files.iter().map(|f| (f.id, f.size)).collect(),
        )
        .context(crate::i18n::text("Файл .torrent несовместим с libtorrent"))?;
        for ((&index, file), entry) in self.indices.iter().zip(&readers).zip(&preview.meta.files) {
            running(stop)?;
            let item = &self.source.items()[index];
            ensure!(
                entry.name == item.path().join("/") && entry.size == item.size(),
                crate::i18n::text("Состав файлов изменился")
            );
            self.source.check(index, file)?;
        }
        self.source.check_output(output)?;
        ensure!(
            super::inspect_file(&temp)
                .map_err(temporary_error)?
                .as_ref()
                == Some(&stamp),
            crate::i18n::text("Временный файл изменился")
        );
        running(stop)?;
        temp.persist_noclobber(path.as_ref()).map_err(|e| {
            anyhow::anyhow!(crate::tr_format!(
                "Ошибка сохранения .torrent ({})",
                "Could not save the .torrent file ({})",
                e.error.kind()
            ))
        })?;
        Ok(preview)
    }
}
