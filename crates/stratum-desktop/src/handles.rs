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

use crate::files::{Stamp, active_options, inspect_file, mark_sparse, read_stamp};

pub(crate) trait HandleControl: Send + Sync {
    fn park(&self) -> bool {
        false
    }
    fn reopen(&self) -> bool {
        false
    }
    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()>;
    fn close(&self);
}

pub(crate) type Handles = Arc<dyn HandleControl>;

struct Slot {
    path: PathBuf,
    expected: Stamp,
    size: u64,
    writer: Option<File>,
    sparse: OnceLock<bool>,
    finished: bool,
    revision: Option<i128>,
    #[cfg(unix)]
    last_write: std::sync::Mutex<Option<i128>>,
}

impl Slot {
    fn write<T>(&self, op: impl FnOnce(&File) -> Result<T>) -> Result<T> {
        let file = self.writer.as_ref().context("Файл уже завершён")?;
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

    fn release_writer(&mut self) -> Result<()> {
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
        let reader = active_options(false).open(&self.path)?;
        let attr = reader.metadata()?;
        let current = read_stamp(&self.path, &attr, Some(&reader))?;
        ensure!(self.expected.same_file(&current), "Файл раздачи заменён");
        self.expected.update_after_write(&attr)?;
        // Don't bless a change in the gap between closing and reopening.
        self.revision = before.filter(|&value| revision(&reader) == Some(value));
        Ok(())
    }

    fn reopen(&mut self) -> Result<()> {
        let expected = self.revision.context("Нет сведений об изменениях")?;
        ensure!(
            inspect_file(&self.path)?.as_ref() == Some(&self.expected),
            "Файл изменился"
        );
        // Validate the actual handle too, including every skipped neighbour.
        let file = active_options(!self.finished).open(&self.path)?;
        ensure!(
            read_stamp(&self.path, &file.metadata()?, Some(&file))? == self.expected
                && revision(&file) == Some(expected),
            "Файл изменился во время остановки"
        );
        if !self.finished {
            self.writer = Some(file);
        }
        Ok(())
    }

    fn read(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        if let Some(writer) = &self.writer {
            return writer.pread_exact(offset, buf);
        }
        // Never recreate a deleted file or seed a different file which was
        // moved to the same name. Check the actual handle used for this read.
        let reader = File::open(&self.path)?;
        let current = read_stamp(&self.path, &reader.metadata()?, Some(&reader))?;
        ensure!(
            self.expected == current,
            "Файл раздачи изменён после проверки"
        );
        reader.pread_exact(offset, buf)
    }
}

#[derive(Default)]
pub(crate) struct RqbitHandles(RwLock<Vec<Option<Slot>>>);

impl HandleControl for RqbitHandles {
    fn park(&self) -> bool {
        let mut slots = self.0.write().unwrap();
        !slots.is_empty()
            && slots.iter_mut().flatten().all(|slot| {
                (slot.finished || slot.release_writer().is_ok()) && slot.revision.is_some()
            })
    }

    fn reopen(&self) -> bool {
        let mut slots = self.0.write().unwrap();
        !slots.is_empty() && slots.iter_mut().flatten().all(|slot| slot.reopen().is_ok())
    }

    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()> {
        if !finished && progress.is_empty() {
            return Ok(());
        }
        let mut slots = self.0.write().unwrap();
        for (i, slot) in slots.iter_mut().enumerate() {
            if let Some(slot) = slot
                && slot.writer.is_some()
                && (finished || progress.get(i) == Some(&slot.size))
            {
                slot.release_writer()?;
                slot.finished = true;
            }
        }
        Ok(())
    }

    fn close(&self) {
        self.0.write().unwrap().clear();
    }
}

impl RqbitHandles {
    pub fn open(
        self: &Arc<Self>,
        metadata: &TorrentMetadata,
        paths: Vec<Option<(PathBuf, Stamp)>>,
    ) -> Result<Box<dyn TorrentStorage>> {
        ensure!(
            paths.len() == metadata.file_infos.len(),
            "Изменился список файлов"
        );
        let mut slots = Vec::with_capacity(paths.len());
        for (target, info) in paths.into_iter().zip(&metadata.file_infos) {
            let Some((path, expected)) = target else {
                slots.push(None);
                continue;
            };
            // The reservation already exists. Never silently recreate a
            // deleted path, or accept a writer for an unverified replacement.
            let writer = active_options(true).open(&path)?;
            ensure!(
                read_stamp(&path, &writer.metadata()?, Some(&writer))? == expected,
                "Файл заменён до начала загрузки"
            );
            slots.push(Some(Slot {
                path,
                expected,
                size: info.len,
                #[cfg(unix)]
                last_write: std::sync::Mutex::new(revision(&writer)),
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
            .context("Передача остановлена")?
            .0
            .read()
            .unwrap();
        f(slots
            .get(id)
            .and_then(Option::as_ref)
            .context("Файл недоступен")?)
    }
}

impl TorrentStorage for Storage {
    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> Result<()> {
        bail!("Хранилище уже открыто")
    }
    fn pread_exact(&self, id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.with(id, |slot| slot.read(offset, buf))
    }
    fn pwrite_all(&self, id: usize, offset: u64, buf: &[u8]) -> Result<()> {
        self.with(id, |slot| slot.write(|f| f.pwrite_all(offset, buf)))
    }
    fn pwrite_all_vectored(&self, id: usize, offset: u64, bufs: [IoSlice<'_>; 2]) -> Result<usize> {
        self.with(id, |slot| {
            slot.write(|f| f.pwrite_all_vectored(offset, bufs))
        })
    }
    fn ensure_file_length(&self, id: usize, len: u64) -> Result<()> {
        self.with(id, |slot| slot.write(|f| Ok(f.set_len(len)?)))
    }
    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        let handles = self
            .0
            .write()
            .unwrap()
            .take()
            .context("Передача остановлена")?;
        Ok(Box::new(Self(RwLock::new(Some(handles)))))
    }
    fn remove_file(&self, _id: usize, _path: &Path) -> Result<()> {
        bail!("Удаление доступно только через проверку списка файлов")
    }
    fn remove_directory_if_empty(&self, _path: &Path) -> Result<()> {
        Ok(())
    }
}

// Do not infer immutability just from size and LastWriteTime. An editor
// can restore both. No usable filesystem change marker means a full scan.
#[cfg(unix)]
fn revision(file: &File) -> Option<i128> {
    use std::os::unix::fs::MetadataExt;
    let attr = file.metadata().ok()?;
    Some(i128::from(attr.ctime()) * 1_000_000_000 + i128::from(attr.ctime_nsec()))
}

#[cfg(windows)]
#[allow(unsafe_code)]
fn revision(file: &File) -> Option<i128> {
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

#[cfg(windows)]
#[allow(unsafe_code)]
fn close_revision(file: &File) -> Option<i128> {
    use std::{
        os::windows::io::AsRawHandle,
        ptr::{from_mut, null, null_mut},
    };
    use windows_sys::Win32::System::{IO::DeviceIoControl, Ioctl::FSCTL_WRITE_USN_CLOSE_RECORD};

    // Finalize this writer's own NTFS journal entry while it still excludes
    // other writers. An intervening editor will have a different USN.
    let mut usn = 0i64;
    let mut received = 0;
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
    (ok != 0 && received as usize == size_of::<i64>() && usn > 0).then_some(i128::from(usn))
}
