//! Shared stop and completion contract. Each engine controls its own handles.
use std::{
    fs::File,
    io::IoSlice,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock, RwLock},
};

use anyhow::{Context, Result, bail, ensure};
use librqbit::{
    ManagedTorrentShared, TorrentMetadata,
    storage::{TorrentStorage, filesystem::OurFileExt},
};

use crate::files::{
    Stamp, active_options, inspect_file, mark_sparse, open_released, read_stamp, scratch::Packed,
};

pub(crate) trait HandleControl: Send + Sync {
    /// Called before a backend sees the storage. Even explicit Resume may
    /// not silently discard trailing data from an existing seed.
    fn guard_seed(&self, _read_only: bool) -> Result<()> {
        bail!(crate::i18n::text("Нельзя запустить безопасную проверку"))
    }
    fn park(&self) -> bool {
        false
    }
    fn reopen(&self) -> bool {
        false
    }
    /// Once the backend has stopped, flush every remaining writer even if
    /// another volume has failed. Read-only stores have nothing to flush.
    fn flush_writers(&self) -> Result<bool> {
        Ok(false)
    }
    /// Revalidate earlier releases without finalizing incomplete files.
    fn validate_released(&self) -> Result<()>;
    /// Called once on the transition to complete, not on every seeding tick.
    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()>;
    fn close(&self);
}

pub(crate) type Handles = Arc<dyn HandleControl>;

pub(crate) fn flush_files<'a>(files: impl Iterator<Item = &'a File>) -> Result<bool> {
    let mut any = false;
    let mut failure = None;
    for file in files {
        any = true;
        if let Err(error) = file.sync_all() {
            failure.get_or_insert(error);
        }
    }
    match failure {
        Some(error) => Err(error.into()),
        None => Ok(any),
    }
}

struct Slot {
    path: PathBuf,
    expected: Stamp,
    size: u64,
    selected: bool,
    packed: Option<Packed>,
    read_only: bool,
    writer: Option<File>,
    sparse: OnceLock<bool>,
    finished: bool,
    revision: Option<i128>,
    #[cfg(unix)]
    last_write: std::sync::Mutex<Option<i128>>,
}

impl Slot {
    fn write_at(
        &self,
        offset: u64,
        len: usize,
        op: impl FnOnce(&File, u64) -> Result<usize>,
    ) -> Result<usize> {
        ensure!(
            offset <= self.size && len as u64 <= self.size - offset,
            crate::i18n::text("Запрос за границей файла")
        );
        // librqbit starts a boundary-aligned chunk with an empty write
        // to the preceding file. Keep its verified writer closed. Storage::with
        // has already validated the transfer, file ID and slot.
        if len == 0
            && offset == self.size
            && (self.finished || self.writer.is_some())
            && !self.read_only
        {
            return Ok(0);
        }
        let position = if let Some(layout) = self.packed {
            layout
                .physical(offset, len as u64)
                .context(crate::i18n::text("Запрос за границей файла"))?
        } else {
            offset
        };
        self.write(|file| op(file, position))
    }

    fn write<T>(&self, op: impl FnOnce(&File) -> Result<T>) -> Result<T> {
        ensure!(
            !self.read_only,
            crate::i18n::text("Запись во время проверки запрещена")
        );
        let file = self
            .writer
            .as_ref()
            .context(crate::i18n::text("Файл уже завершён"))?;
        // Unix does not enforce Windows share modes. Don't certify an
        // external edit made between two writes as our own on the next Stop.
        #[cfg(unix)]
        let mut last = self.last_write.lock().unwrap();
        #[cfg(unix)]
        if *last != revision(file) {
            *last = None;
        }
        self.sparse.get_or_init(|| mark_sparse(file));
        #[cfg(unix)]
        {
            let result = op(file);
            if last.is_some() {
                *last = revision(file);
            }
            result
        }
        #[cfg(windows)]
        op(file)
    }

    fn dirty_writer(&self) -> Option<&File> {
        self.writer
            .as_ref()
            .filter(|_| !self.read_only && self.sparse.get().is_some())
    }

    fn release_writer(&mut self, finished: bool) -> Result<()> {
        if let Some(file) = self.dirty_writer() {
            file.sync_all()?;
        }
        // Windows only finalizes LastWriteTime on close. Until then the
        // writer denies concurrent writes and renames.
        #[cfg(unix)]
        let before = *self.last_write.get_mut().unwrap();
        #[cfg(windows)]
        let before = self.writer.as_ref().and_then(|f| {
            if self.sparse.get().is_some() {
                close_revision(f).or_else(|| revision(f))
            } else {
                revision(f)
            }
        });
        self.writer = None;
        // The size contract applies only to a completed selected file.
        // On Stop data may be partial, and scratch holds just shared spans.
        let required = (finished && self.selected).then_some(self.size);
        let reader = self.expected.update_after_write(&self.path, required)?;
        // A Unix writer cannot exclude other processes. If an editor
        // changed a previously verified range, even a successful last
        // piece must not authorize completion of the file.
        self.revision = before.filter(|&value| revision(&reader) == Some(value));
        #[cfg(unix)]
        ensure!(
            self.revision.is_some(),
            crate::tr_format!(
                "Файл изменился во время загрузки — {}",
                "The file changed during download — {}",
                self.path.display()
            )
        );
        self.finished = finished;
        Ok(())
    }

    fn reopen(&mut self) -> Result<()> {
        let expected = self
            .revision
            .context(crate::i18n::text("Нет сведений об изменениях"))?;
        ensure!(
            inspect_file(&self.path)?.as_ref() == Some(&self.expected),
            crate::i18n::text("Файл изменился")
        );
        // Validate the actual handle too, including every skipped neighbour.
        let file = active_options(!self.finished).open(&self.path)?;
        ensure!(
            read_stamp(&self.path, &file.metadata()?, Some(&file))? == self.expected
                && revision(&file) == Some(expected),
            crate::i18n::text("Файл изменился во время остановки")
        );
        if !self.finished {
            self.writer = Some(file);
        }
        Ok(())
    }

    fn read(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        ensure!(
            offset <= self.size && buf.len() as u64 <= self.size - offset,
            crate::i18n::text("Запрос за границей файла")
        );
        // Even a virtual hole belongs to a specific checked file.
        let reader;
        let file = if let Some(writer) = &self.writer {
            writer
        } else {
            reader = File::open(&self.path)?;
            let current = read_stamp(&self.path, &reader.metadata()?, Some(&reader))?;
            ensure!(
                self.expected == current,
                crate::i18n::text("Файл раздачи изменён после проверки")
            );
            &reader
        };
        let offset = if let Some(packed) = self.packed {
            let Some(position) = packed.read(offset, buf, self.expected.size)? else {
                return Ok(());
            };
            position
        } else {
            offset
        };
        file.pread_exact(offset, buf)
    }
}

#[derive(Default)]
pub(crate) struct RqbitHandles(RwLock<Vec<Option<Slot>>>, OnceLock<bool>);

impl HandleControl for RqbitHandles {
    fn flush_writers(&self) -> Result<bool> {
        let slots = self
            .0
            .write()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Сбой записи")))?;
        flush_files(slots.iter().flatten().filter_map(Slot::dirty_writer))
    }

    fn guard_seed(&self, read_only: bool) -> Result<()> {
        ensure!(
            self.1.set(read_only).is_ok(),
            crate::i18n::text("Режим уже выбран")
        );
        Ok(())
    }

    fn park(&self) -> bool {
        let mut slots = self.0.write().unwrap();
        !slots.is_empty()
            && slots.iter_mut().flatten().all(|slot| {
                (slot.finished || slot.release_writer(false).is_ok()) && slot.revision.is_some()
            })
    }

    fn reopen(&self) -> bool {
        let mut slots = self.0.write().unwrap();
        !slots.is_empty() && slots.iter_mut().flatten().all(|slot| slot.reopen().is_ok())
    }

    fn validate_released(&self) -> Result<()> {
        let slots = self
            .0
            .read()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Сбой записи")))?;
        for slot in slots.iter().flatten() {
            if let Some(_writer) = &slot.writer {
                #[cfg(unix)]
                {
                    let last = slot.last_write.lock().unwrap();
                    ensure!(
                        last.is_some() && *last == revision(_writer),
                        crate::tr_format!(
                            "Файл изменился во время загрузки — {}",
                            "The file changed during download — {}",
                            slot.path.display()
                        )
                    );
                }
                continue;
            }
            let (reader, current) = open_released(&slot.path)?;
            // On Windows a volume without a usable USN journal still
            // supports ordinary transfers, but never warm resume.
            let unchanged = match slot.revision {
                Some(value) => revision(&reader) == Some(value),
                None => cfg!(windows),
            };
            ensure!(
                slot.expected == current && unchanged,
                crate::tr_format!(
                    "Готовый файл изменился — {}",
                    "The completed file has changed — {}",
                    slot.path.display()
                )
            );
        }
        Ok(())
    }

    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()> {
        if !finished && progress.is_empty() {
            return Ok(());
        }
        if finished {
            self.validate_released()?;
        }
        let mut slots = self.0.write().unwrap();
        for (i, slot) in slots.iter_mut().enumerate() {
            if let Some(slot) = slot
                && slot.writer.is_some()
                && (finished || progress.get(i) == Some(&slot.size))
            {
                slot.release_writer(true)?;
            }
        }
        Ok(())
    }

    fn close(&self) {
        self.0.write().unwrap_or_else(|e| e.into_inner()).clear();
    }
}

impl RqbitHandles {
    pub fn open(
        self: &Arc<Self>,
        metadata: &TorrentMetadata,
        paths: Vec<Option<(PathBuf, Stamp)>>,
        selected: impl Fn(usize) -> bool,
        packed: &std::collections::BTreeMap<usize, Packed>,
        can_overwrite: impl Fn(usize, &File, &Stamp) -> bool,
    ) -> Result<Box<dyn TorrentStorage>> {
        ensure!(
            paths.len() == metadata.file_infos.len(),
            crate::i18n::text("Изменился список файлов")
        );
        let mut slots = Vec::with_capacity(paths.len());
        for (id, (target, info)) in paths.into_iter().zip(&metadata.file_infos).enumerate() {
            let Some((path, expected)) = target else {
                slots.push(None);
                continue;
            };
            // The reservation already exists. Never silently recreate a
            // deleted path, or accept a writer for an unverified replacement.
            let read_only = self.1.get().copied().unwrap_or(false);
            let writer = active_options(!read_only).open(&path)?;
            if self.1.get().is_some() && selected(id) {
                let size = writer.metadata()?.len();
                ensure!(
                    size <= info.len && (!read_only || size == info.len),
                    crate::i18n::text("Изменился размер файла. Проверьте файлы")
                );
            }
            ensure!(
                read_stamp(&path, &writer.metadata()?, Some(&writer))? == expected
                    && can_overwrite(id, &writer, &expected),
                crate::i18n::text("Файл заменён до начала загрузки")
            );
            slots.push(Some(Slot {
                path,
                packed: packed
                    .get(&id)
                    .copied()
                    .filter(|layout| layout.compatible(info.len, expected.size)),
                expected,
                size: info.len,
                #[cfg(unix)]
                last_write: std::sync::Mutex::new(revision(&writer)),
                selected: selected(id),
                read_only,
                writer: Some(writer),
                sparse: OnceLock::new(),
                finished: false,
                revision: None,
            }));
        }
        *self.0.write().unwrap() = slots;
        Ok(Box::new(Storage(RwLock::new(Some(self.clone())))))
    }
}

// take() transfers the storage to the next rqbit state. Old tasks can no
// longer access the files, even if they still hold a reference to that state.
struct Storage(RwLock<Option<Arc<RqbitHandles>>>);

impl Storage {
    fn with<T>(&self, id: usize, f: impl FnOnce(&Slot) -> Result<T>) -> Result<T> {
        let handle = self.0.read().unwrap();
        let slots = handle
            .as_ref()
            .context(crate::i18n::text("Передача остановлена"))?
            .0
            .read()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Сбой записи")))?;
        f(slots
            .get(id)
            .and_then(Option::as_ref)
            .context(crate::i18n::text("Файл недоступен"))?)
    }
}

impl TorrentStorage for Storage {
    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> Result<()> {
        bail!(crate::i18n::text("Хранилище уже открыто"))
    }
    fn pread_exact(&self, id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.with(id, |slot| slot.read(offset, buf))
    }
    fn pwrite_all(&self, id: usize, offset: u64, buf: &[u8]) -> Result<()> {
        self.with(id, |slot| {
            slot.write_at(offset, buf.len(), |file, position| {
                file.pwrite_all(position, buf)?;
                Ok(buf.len())
            })
            .map(drop)
        })
    }
    fn pwrite_all_vectored(&self, id: usize, offset: u64, bufs: [IoSlice<'_>; 2]) -> Result<usize> {
        self.with(id, |slot| {
            slot.write_at(offset, bufs[0].len() + bufs[1].len(), |file, position| {
                file.pwrite_all_vectored(position, bufs)
            })
        })
    }
    fn ensure_file_length(&self, id: usize, len: u64) -> Result<()> {
        self.with(id, |slot| {
            if slot.read_only || !slot.selected {
                ensure!(
                    !slot.selected || slot.size == len,
                    crate::i18n::text("Изменился размер файла")
                );
                return Ok(());
            }
            slot.write(|f| Ok(f.set_len(len)?))
        })
    }
    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        let handles = self
            .0
            .write()
            .unwrap()
            .take()
            .context(crate::i18n::text("Передача остановлена"))?;
        Ok(Box::new(Self(RwLock::new(Some(handles)))))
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

// Do not infer immutability just from size and LastWriteTime. An editor
// can restore both. No usable filesystem change marker means a full scan.
#[cfg(unix)]
pub(crate) fn revision(file: &File) -> Option<i128> {
    use std::os::unix::fs::MetadataExt;
    let attr = file.metadata().ok()?;
    Some(i128::from(attr.ctime()) * 1_000_000_000 + i128::from(attr.ctime_nsec()))
}

#[cfg(windows)]
#[allow(unsafe_code)]
pub(crate) fn revision(file: &File) -> Option<i128> {
    use std::{
        os::windows::io::AsRawHandle,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::System::{
        IO::DeviceIoControl,
        Ioctl::{FSCTL_READ_FILE_USN_DATA, USN_RECORD_V2},
    };

    // Ask NTFS for the per-file update sequence number. Keep the variable
    // length output as bytes. Accept only an intact, supported V2 record.
    let mut record = [0u8; 1024];
    let mut received = 0;
    // SAFETY: the live file is synchronous, takes no input and the output
    // buffer and byte count are disjoint, writable and valid for this call.
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_READ_FILE_USN_DATA,
            null(),
            0,
            record.as_mut_ptr().cast(),
            record.len() as u32,
            &mut received,
            null_mut(),
        )
    };
    let length = u32::from_le_bytes(record[..4].try_into().ok()?);
    if ok == 0
        || length > received
        || (length as usize) < std::mem::offset_of!(USN_RECORD_V2, FileName)
        || record[4..6] != 2u16.to_le_bytes()
    {
        return None;
    }
    let start = std::mem::offset_of!(USN_RECORD_V2, Usn);
    let usn = i64::from_le_bytes(record[start..start + 8].try_into().ok()?);
    (usn > 0).then_some(i128::from(usn))
}

// The comparison runs one case per test process. No file names or USNs
// enter its report. These counters do not exist in client builds.
#[cfg(all(windows, test, feature = "engine-lab"))]
pub(crate) mod close_probe {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    pub(crate) static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
    pub(crate) static VALID: AtomicU64 = AtomicU64::new(0);
    pub(crate) static TOTAL_US: AtomicU64 = AtomicU64::new(0);
    pub(crate) static LONGEST_US: AtomicU64 = AtomicU64::new(0);
    pub(crate) static SYNC_US: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn completed(start: std::time::Instant) {
        let us = start.elapsed().as_micros() as u64;
        VALID.fetch_add(1, Relaxed);
        TOTAL_US.fetch_add(us, Relaxed);
        LONGEST_US.fetch_max(us, Relaxed);
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
pub(crate) fn close_revision(file: &File) -> Option<i128> {
    use std::{
        os::windows::io::AsRawHandle,
        ptr::{from_mut, null, null_mut},
    };
    use windows_sys::Win32::System::{IO::DeviceIoControl, Ioctl::FSCTL_WRITE_USN_CLOSE_RECORD};

    // Finalize this writer's own NTFS journal entry while it still excludes
    // other writers. An intervening editor will have a different USN.
    let mut usn = 0i64;
    let mut received = 0;
    #[cfg(all(test, feature = "engine-lab"))]
    let start = {
        close_probe::ATTEMPTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::time::Instant::now()
    };
    // SAFETY: this synchronous request accepts no input and returns one
    // signed 64-bit USN. Both output locations outlive the call.
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_WRITE_USN_CLOSE_RECORD,
            null(),
            0,
            from_mut(&mut usn).cast(),
            size_of::<i64>() as u32,
            &mut received,
            null_mut(),
        )
    };
    let valid = ok != 0 && received as usize == size_of::<i64>() && usn > 0;
    // Do not call into the OS on failure before the caller reads LastError.
    #[cfg(all(test, feature = "engine-lab"))]
    if valid {
        close_probe::completed(start);
    }
    valid.then_some(i128::from(usn))
}

#[test]
fn rqbit_empty_boundary_writes_do_not_reopen_or_modify_released_files() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("first");
    std::fs::write(&path, [7; 32768])?;
    let slot = Slot {
        expected: inspect_file(&path)?.unwrap(),
        size: 32768,
        selected: true,
        packed: None,
        read_only: false,
        path: path.clone(),
        writer: None,
        sparse: OnceLock::new(),
        finished: true,
        revision: revision(&File::open(&path)?),
        #[cfg(unix)]
        last_write: std::sync::Mutex::new(None),
    };
    let handles = Arc::new(RqbitHandles(
        RwLock::new(vec![Some(slot), None]),
        OnceLock::new(),
    ));
    let storage = Storage(RwLock::new(Some(handles.clone())));
    let empty = [IoSlice::new(&[]), IoSlice::new(&[])];
    assert_eq!(storage.pwrite_all_vectored(0, 32768, empty)?, 0);
    storage.pwrite_all(0, 32768, &[])?;
    assert!(storage.pwrite_all(0, 32769, &[]).is_err());
    assert!(storage.pwrite_all(0, 32767, &[2]).is_err());
    assert!(
        storage
            .pwrite_all_vectored(0, 32767, [IoSlice::new(&[2]), empty[1]])
            .is_err()
    );
    assert!(storage.pwrite_all_vectored(1, 32768, empty).is_err());
    assert!(storage.pwrite_all(2, 32768, &[]).is_err());
    storage.with(0, |slot| {
        assert!(slot.writer.is_none());
        assert_eq!(Some(slot.expected.clone()), inspect_file(&path)?);
        Ok(())
    })?;
    handles.close();
    assert!(storage.pwrite_all(0, 32768, &[]).is_err());
    assert_eq!(std::fs::read(&path)?, [7; 32768]);
    Ok(())
}

#[test]
fn rqbit_rechecks_earlier_releases_at_completion() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("released.bin");
    std::fs::write(&path, b"original")?;
    let slot = Slot {
        expected: read_stamp(&path, &path.metadata()?, None)?,
        size: 8,
        selected: true,
        packed: None,
        read_only: false,
        path: path.clone(),
        writer: None,
        sparse: OnceLock::new(),
        finished: true,
        revision: revision(&File::open(&path)?),
        #[cfg(unix)]
        last_write: std::sync::Mutex::new(None),
    };
    let mut expected = slot.expected.clone();
    assert!(expected.update_after_write(&path, Some(7)).is_err());
    expected.update_after_write(&path, Some(8))?;
    let handles = RqbitHandles(RwLock::new(vec![Some(slot), None]), OnceLock::new());
    handles.finish_verified(true, &[8, 0])?;
    std::fs::rename(&path, dir.path().join("saved.bin"))?;
    std::fs::write(&path, b"replaced")?;
    assert!(expected.update_after_write(&path, Some(8)).is_err());
    assert!(handles.finish_verified(true, &[8, 0]).is_err());
    handles.close();
    assert_eq!(std::fs::read(&path)?, b"replaced");
    Ok(())
}

#[test]
fn rqbit_partial_scratch_is_allowed_but_replacement_is_not() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("0");
    std::fs::write(&path, [])?;
    let mut expected = read_stamp(&path, &path.metadata()?, None)?;
    std::fs::write(&path, [0; 37])?;
    assert!(expected.update_after_write(&path, Some(16384)).is_err());
    expected.update_after_write(&path, None)?;
    std::fs::rename(&path, dir.path().join("saved"))?;
    std::fs::write(&path, [0; 37])?;
    assert!(expected.update_after_write(&path, None).is_err());
    Ok(())
}

#[cfg(all(test, unix))]
#[test]
fn rqbit_does_not_certify_an_external_edit_between_own_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("partial.bin");
    std::fs::write(&path, b"0000")?;
    let writer = active_options(true).open(&path)?;
    let slot = Slot {
        expected: read_stamp(&path, &writer.metadata()?, Some(&writer))?,
        size: 4,
        selected: true,
        packed: None,
        read_only: false,
        path: path.clone(),
        last_write: std::sync::Mutex::new(revision(&writer)),
        writer: Some(writer),
        sparse: OnceLock::new(),
        finished: false,
        revision: None,
    };
    slot.write(|f| f.pwrite_all(0, b"ab"))?;
    std::thread::sleep(std::time::Duration::from_millis(25));
    std::fs::write(&path, b"xx00")?;
    slot.write(|f| f.pwrite_all(2, b"cd"))?;
    let handles = RqbitHandles(RwLock::new(vec![Some(slot)]), OnceLock::new());
    assert!(handles.validate_released().is_err());
    assert!(handles.finish_verified(false, &[4]).is_err());
    assert!(handles.finish_verified(true, &[4]).is_err());
    Ok(())
}
