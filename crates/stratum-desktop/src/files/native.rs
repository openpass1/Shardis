//! Libtorrent receives indices and lengths only. Shardis owns all path
//! resolution, including storage for the skipped half of a shared piece.
mod proof;

pub(super) fn verified_marker(file: &std::fs::File) -> Option<(u64, i128)> {
    proof::verified_marker(file)
}

pub(crate) use proof::FileProof;
use proof::Tracking;
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Error, ErrorKind},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use librqbit::storage::filesystem::OurFileExt;
use shardis_libtorrent::Storage;
use stratum_core::Torrent;

use super::scratch::Packed;
use super::{
    Stamp, WriteLog, attributes, check_directory, display_path, inspect_file, prepare_storage,
    read_stamp,
};
use crate::{
    handles::{HandleControl, Handles},
    metainfo::Meta,
};

pub(crate) fn before_native_start(t: &Torrent, meta: &Meta) -> Result<(Arc<dyn Storage>, Handles)> {
    let storage = prepare_native(t, meta, false)?;
    Ok((storage.clone(), storage))
}

pub(crate) fn before_shardis_start(t: &Torrent, meta: &Meta) -> Result<Arc<Native>> {
    prepare_native(t, meta, true)
}

fn prepare_native(t: &Torrent, meta: &Meta, shardis: bool) -> Result<Arc<Native>> {
    let mut plan = prepare_storage(t, meta)?;
    let mut slots = BTreeMap::new();
    let mut layout = Vec::with_capacity(meta.files.len());
    let scratch_exists = plan.scratch.try_exists()?;
    let mut oversized = false;
    for f in &meta.files {
        layout.push((f.id, f.size));
        let (path, expected, selected) = match plan.paths.remove(&(f.id as usize)) {
            Some((path, stamp)) => {
                oversized |= stamp.size > f.size;
                (path, Some(stamp), true)
            }
            None => {
                let path = plan.scratch.join(f.id.to_string());
                let stamp = if scratch_exists {
                    inspect_file(&path)?
                } else {
                    None
                };
                (path, stamp, false)
            }
        };
        let packed = plan.packed.remove(&(f.id as usize)).filter(|layout| {
            layout.compatible(f.size, expected.as_ref().map_or(0, |stamp| stamp.size))
        });
        slots.insert(
            f.id,
            Slot {
                path,
                expected,
                selected,
                packed,
                size: f.size,
                access: Access::Idle,
                tracking: Tracking::new(shardis),
                trim: plan.pending_trims.remove(&(f.id as usize)),
            },
        );
    }
    Ok(Arc::new(Native {
        hash: meta.key.clone(),
        layout,
        files: Mutex::new(Some(Files {
            read_only: false,
            slots,
            guard: plan.guard,
            oversized: oversized.then(|| t.clone()),
        })),
    }))
}

pub(crate) struct Native {
    hash: String,
    layout: Vec<(u32, u64)>,
    // The disk worker serializes I/O. Share this barrier with the control
    // thread so finishing/closing waits for an in-progress callback.
    files: Mutex<Option<Files>>,
}

struct Files {
    read_only: bool,
    slots: BTreeMap<u32, Slot>,
    guard: Option<Arc<WriteLog>>,
    oversized: Option<Torrent>,
}

impl Native {
    fn with_files(&self, op: impl FnOnce(&mut Files) -> Result<()>) -> Result<()> {
        let mut files = self
            .files
            .lock()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Ошибка дискового потока")))?;
        op(files
            .as_mut()
            .context(crate::i18n::text("Передача остановлена"))?)
    }
}

impl Files {
    fn slot(&mut self, id: u32, offset: u64, len: usize) -> Result<&mut Slot> {
        let slot = self
            .slots
            .get_mut(&id)
            .context(crate::i18n::text("Неизвестный индекс файла"))?;
        ensure!(
            offset <= slot.size && len as u64 <= slot.size - offset,
            crate::i18n::text("Запрос за границей файла")
        );
        Ok(slot)
    }
}

impl Storage for Native {
    fn info_hash(&self) -> String {
        self.hash.clone()
    }
    fn layout(&self) -> Vec<(u32, u64)> {
        self.layout.clone()
    }
    #[cfg(windows)]
    fn can_reuse_upload(&self, id: u32) -> bool {
        self.files.lock().is_ok_and(|mut guard| {
            guard
                .as_mut()
                .and_then(|files| files.slots.get_mut(&id))
                .is_some_and(Slot::protected_upload)
        })
    }
    fn validate_cached(&self, stop: &AtomicBool) -> Result<()> {
        // The layout is immutable. Release the close/finish barrier between
        // files, then use the current access mode when reacquiring it.
        for &(id, _) in &self.layout {
            if stop.load(Ordering::Acquire) {
                return Err(Error::from(ErrorKind::Interrupted).into());
            }
            self.with_files(|files| {
                let slot = files
                    .slots
                    .get_mut(&id)
                    .context(crate::i18n::text("Неизвестный индекс файла"))?;
                slot.validate_cached().with_context(|| {
                    crate::tr_format!(
                        "Не удалось подтвердить состояние файла при смене пиров — {}",
                        "Could not verify the file state when switching peers — {}",
                        display_path(&slot.path)
                    )
                })
            })?;
        }
        Ok(())
    }
    fn read(&self, file: u32, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.with_files(|files| {
            let slot = files.slot(file, offset, buf.len())?;
            let pending = matches!(slot.tracking, Tracking::Pending);
            let result = slot.read_with(offset, buf, |reason| {
                crate::recheck::event(&self.hash, "source_file", reason, Some(file), 0, None);
            });
            if pending && !slot.tracking.enabled() {
                crate::recheck::event(
                    &self.hash,
                    "scan_file",
                    "journal_unavailable",
                    Some(file),
                    0,
                    None,
                );
            }
            result
        })
    }
    fn write(&self, file: u32, offset: u64, data: &[u8]) -> Result<()> {
        self.with_files(|files| {
            ensure!(
                !files.read_only,
                crate::i18n::text("Запись во время проверки запрещена")
            );
            let guard = files.guard.clone();
            let slot = files.slot(file, offset, data.len())?;
            ensure!(
                !matches!(slot.access, Access::Verified),
                crate::i18n::text("Файл уже завершён")
            );
            if data.is_empty() {
                return Ok(());
            }
            // Re-downloading a shared piece may leave the original intact.
            if let Some(original) = guard.as_ref().and_then(|log| log.original(file as usize))
                && offset + data.len() as u64 <= original.size
                && slot.matches_original(offset, data)?
            {
                return Ok(());
            }
            slot.write(offset, data)?;
            record(guard.as_deref(), file)
        })
    }
}

fn record(guard: Option<&WriteLog>, id: u32) -> Result<()> {
    if let Some(log) = guard
        && let Some(original) = log.original(id as usize)
    {
        log.record(id as usize, original)?;
    }
    Ok(())
}

impl HandleControl for Native {
    fn flush_writers(&self) -> Result<bool> {
        let slots = self
            .files
            .lock()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Ошибка дискового потока")))?;
        let Some(files) = slots.as_ref() else {
            return Ok(false);
        };
        crate::handles::flush_files(files.slots.values().filter_map(|slot| match &slot.access {
            Access::Writing { file, .. } => Some(file),
            _ => None,
        }))
    }

    fn guard_seed(&self, read_only: bool) -> Result<()> {
        self.protect_seed()?;
        self.with_files(|files| {
            files.read_only = read_only;
            Ok(())
        })
    }

    fn validate_released(&self) -> Result<()> {
        let mut guard = self
            .files
            .lock()
            .map_err(|_| anyhow::anyhow!(crate::i18n::text("Ошибка дискового потока")))?;
        // A failed writer may already have closed its storage. Merely
        // losing the handle set is not evidence of a changed file.
        let Some(files) = guard.as_mut() else {
            return Ok(());
        };
        for (&id, slot) in &mut files.slots {
            if matches!(slot.access, Access::Verified)
                && (slot.selected || matches!(slot.tracking, Tracking::Known(_)))
            {
                slot.validate_with(|reason| {
                    crate::recheck::event(&self.hash, "release_file", reason, Some(id), 0, None);
                })
                .with_context(|| {
                    crate::tr_format!(
                        "Не удалось подтвердить готовый файл — {}",
                        "Could not verify the completed file — {}",
                        display_path(&slot.path)
                    )
                })?;
            }
        }
        Ok(())
    }

    fn finish_verified(&self, finished: bool, progress: &[u64]) -> Result<()> {
        if finished {
            self.validate_released()?;
        }
        self.with_files(|files| {
            for (&id, slot) in &mut files.slots {
                if !matches!(slot.access, Access::Verified)
                    && (finished
                        || (slot.size > 0 && progress.get(id as usize) == Some(&slot.size)))
                {
                    slot.finish(id, files.guard.as_deref())?;
                }
            }
            Ok(())
        })
    }

    fn close(&self) {
        let mut locked = self.files.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(mut files) = locked.take() {
            files.preserve_oversized();
        }
    }
}

impl Files {
    fn preserve_oversized(&mut self) {
        if let Some(t) = self.oversized.take()
            && self.save_pending_trims(&t).is_err()
        {
            crate::recheck::event(&t.key, "release", "trim_unconfirmed", None, 0, None);
        }
    }

    // Only writers admitted with a confirmed oversized original get here.
    // Close our append log before atomically folding it into the manifest.
    // A failed save leaves the old stamp in place and cannot authorize a trim.
    fn save_pending_trims(&mut self, t: &Torrent) -> Result<()> {
        self.guard = None;
        let mut ownership = super::Ownership::load(t)?;
        let mut changed = false;
        for (&id, slot) in &mut self.slots {
            if !slot.selected || ownership.reused.contains(&id) {
                continue;
            }
            let Some(stamp) = slot.expected.clone() else {
                continue;
            };
            if stamp.size <= slot.size {
                changed |= ownership.pending_trims.remove(&id).is_some();
                continue;
            }
            if !matches!(slot.access, Access::Writing { .. }) {
                continue;
            }
            slot.validate_with(|_| {})?;
            // The writer still excludes edits here. In particular, never
            // take a digest of a tail first seen after releasing the handle.
            if cfg!(windows) && !slot.tracking.enabled() {
                slot.tracking = Tracking::new(true);
            }
            let tracking = slot.before_release()?;
            let Access::Writing { file, .. } = &slot.access else {
                continue;
            };
            let mut trim = super::PendingTrim::capture(file, stamp, slot.size, tracking.marker())
                .context(crate::i18n::text("Файл изменился после проверки"))?;
            slot.tracking = Tracking::Off;
            slot.access = Access::Idle;
            // Windows publishes our last write time on handle close.
            let size = trim.stamp.size;
            let reader = trim.stamp.update_after_write(&slot.path, Some(size))?;
            ensure!(
                trim.matches(&reader, &trim.stamp),
                crate::i18n::text("Файл изменился после проверки")
            );
            ownership.verify(id, &trim.stamp, &slot.path)?;
            slot.expected = Some(trim.stamp.clone());
            slot.tracking = tracking;
            ownership.pending_trims.insert(id, trim);
            changed = true;
        }
        if changed {
            ownership.save(t)?;
        }
        Ok(())
    }
}

struct Slot {
    path: PathBuf,
    // None is permitted only for an unallocated scratch file.
    expected: Option<Stamp>,
    selected: bool,
    packed: Option<Packed>,
    size: u64,
    access: Access,
    tracking: Tracking,
    trim: Option<super::PendingTrim>,
}

enum Access {
    Idle,
    Reading(File),
    Writing { file: File, sparse: bool },
    Verified,
}

// While checking or writing, no external process may edit the earlier
// verified pieces of the same file or rename the target out from under us.
pub(crate) fn active_options(write: bool) -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(write);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
        options.share_mode(FILE_SHARE_READ);
    }
    options
}

// Inspect the actual handle. Exclude editors of released files whose
// LastWriteTime Windows may defer until they close the writer.
fn open_current(path: &Path, writing: bool) -> Result<(File, Stamp)> {
    check_directory(
        path.parent()
            .context(crate::i18n::text("У файла нет папки"))?,
    )?;
    ensure!(
        attributes(path)?.is_some_and(|attr| attr.is_file()),
        crate::i18n::text("Файл отсутствует")
    );
    let file = if writing {
        // A second read handle must allow our existing Windows writer.
        File::open(path)?
    } else {
        active_options(false).open(path)?
    };
    let stamp = read_stamp(path, &file.metadata()?, Some(&file))?;
    Ok((file, stamp))
}

pub(crate) fn open_released(path: &Path) -> Result<(File, Stamp)> {
    open_current(path, false).with_context(|| {
        crate::tr_format!(
            "Не удалось подтвердить готовый файл — {}",
            "Could not verify the completed file — {}",
            display_path(path)
        )
    })
}

impl Stamp {
    pub(super) fn difference(&self, current: &Self) -> Option<&'static str> {
        if self.identity != current.identity {
            Some("file_id")
        } else if self.created != current.created {
            Some("created")
        } else if self.size != current.size {
            Some("size")
        } else if self.modified != current.modified {
            Some("mtime")
        } else {
            None
        }
    }
}

impl Slot {
    #[cfg(any(windows, test))]
    fn protected_upload(&mut self) -> bool {
        // A writer excludes concurrent edits. On a released file require
        // both the original identity and the exact NTFS journal revision.
        // checked_open disables Tracking on journal loss, so recheck it
        // after opening and fall back to a full read when in doubt.
        matches!(self.access, Access::Writing { .. })
            || (matches!(self.access, Access::Verified)
                && matches!(self.tracking, Tracking::Known(_))
                && self.checked_open(false).is_ok()
                && matches!(self.tracking, Tracking::Known(_)))
    }

    // Joining adjacent blocks must not grow the separate original-file
    // comparison buffer. An unchanged original stays outside the write log.
    fn matches_original(&mut self, mut offset: u64, data: &[u8]) -> Result<bool> {
        let mut old = vec![0; data.len().min(shardis_engine::pieces::BLOCK_SIZE as usize)];
        for part in data.chunks(old.len()) {
            let buf = &mut old[..part.len()];
            self.read(offset, buf)?;
            if buf != part {
                return Ok(false);
            }
            offset += part.len() as u64;
        }
        Ok(true)
    }

    // Called at the reconnect barrier with no outstanding disk operations.
    // Follow the authorized path again, even when a handle is still open:
    // on some systems it may now point to an unlinked file.
    fn validate_cached(&mut self) -> Result<()> {
        self.validate_with(|_| {})
    }

    fn validate_with(&mut self, log: impl Fn(&'static str)) -> Result<()> {
        let Some(expected) = &self.expected else {
            // Unallocated scratch contains no cached bytes. Its first write
            // still requires an exclusive create.
            return Ok(());
        };
        let writing = matches!(self.access, Access::Writing { .. });
        let (reader, current) = open_current(&self.path, writing).inspect_err(|_| log("access"))?;
        if matches!(self.access, Access::Verified) {
            let tracked = matches!(self.tracking, Tracking::Known(_));
            self.tracking.check_released(&reader).inspect_err(|_| {
                log(expected.difference(&current).unwrap_or("usn"));
            })?;
            if tracked && !self.tracking.enabled() {
                log("journal_unavailable");
            }
        } else if !writing {
            self.tracking.check(&reader).inspect_err(|_| {
                log(expected.difference(&current).unwrap_or("usn_unconfirmed"));
            })?;
        }
        let unchanged = if cfg!(windows) && writing {
            // The writer already denies external writes and renames. Windows
            // may defer its own LastWriteTime until this handle is closed.
            expected.same_file(&current) && expected.size == current.size
        } else {
            expected == &current
        };
        if !unchanged {
            log(expected.difference(&current).unwrap_or("unknown"));
            anyhow::bail!(crate::i18n::text("Файл изменился после проверки"));
        }
        Ok(())
    }

    fn checked_open(&mut self, write: bool) -> Result<File> {
        self.checked_open_with(write, |_| {})
    }

    fn checked_open_with(&mut self, write: bool, log: impl Fn(&'static str)) -> Result<File> {
        let tracked = self.tracking.enabled();
        if tracked {
            check_directory(
                self.path
                    .parent()
                    .context(crate::i18n::text("У файла нет папки"))?,
            )?;
            ensure!(
                attributes(&self.path)?.is_some_and(|attr| attr.is_file()),
                crate::i18n::text("Файл отсутствует")
            );
        }
        let file = if matches!(self.access, Access::Verified) && !self.tracking.enabled() {
            File::open(&self.path)?
        } else {
            active_options(write).open(&self.path)?
        };
        let stamp = read_stamp(&self.path, &file.metadata()?, Some(&file))?;
        if write
            && self
                .trim
                .as_ref()
                .is_some_and(|p| !p.matches(&file, &stamp))
        {
            log("trim_unconfirmed");
            anyhow::bail!(crate::i18n::text("Файл изменился после проверки"));
        }
        if self.expected.as_ref() != Some(&stamp) {
            log(self
                .expected
                .as_ref()
                .and_then(|s| s.difference(&stamp))
                .unwrap_or("unknown"));
            anyhow::bail!(crate::tr_format!(
                "Файл раздачи изменён — {}",
                "A file in the torrent has changed — {}",
                display_path(&self.path)
            ));
        }
        if matches!(self.access, Access::Verified) {
            self.tracking
                .check_released(&file)
                .inspect_err(|_| log("usn"))?;
            if tracked && !self.tracking.enabled() {
                log("journal_unavailable");
            }
        } else {
            self.tracking
                .check(&file)
                .inspect_err(|_| log("usn_unconfirmed"))?;
        }
        Ok(file)
    }

    fn read(&mut self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.read_with(offset, buf, |_| {})
    }

    fn read_with(&mut self, offset: u64, buf: &mut [u8], log: impl Fn(&'static str)) -> Result<()> {
        let offset = match self.packed {
            Some(packed) => {
                packed.read(offset, buf, self.expected.as_ref().map_or(0, |s| s.size))?
            }
            None => Some(offset),
        };
        // A short read during libtorrent's initial check means a missing
        // piece. Do not invent bytes by sizing a new file to its final length.
        if !matches!(self.access, Access::Writing { .. })
            && self
                .expected
                .as_ref()
                .is_none_or(|s| offset.is_some_and(|pos| pos + buf.len() as u64 > s.size))
        {
            return Err(Error::from(ErrorKind::UnexpectedEof).into());
        }
        // Shardis uses a zero-length read to revalidate an immutable
        // per-connection snapshot without reading or hashing the payload.
        if buf.is_empty() {
            return self.validate_with(log);
        }
        if matches!(self.access, Access::Idle) {
            let file = self.checked_open_with(false, &log)?;
            self.tracking.opened(&file);
            self.access = Access::Reading(file);
        }
        let Some(offset) = offset else {
            // A virtual hole cannot bypass the normal handle checks.
            if matches!(self.access, Access::Verified) {
                self.checked_open_with(false, log)?;
            }
            return Ok(());
        };
        match &self.access {
            Access::Reading(file) | Access::Writing { file, .. } => file.pread_exact(offset, buf),
            // Do not keep a handle between requests while seeding.
            Access::Verified => self.checked_open_with(false, log)?.pread_exact(offset, buf),
            Access::Idle => unreachable!(),
        }
    }

    fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        let offset = if let Some(layout) = self.packed {
            layout
                .physical(offset, data.len() as u64)
                .context(crate::i18n::text("Запрос за границей файла"))?
        } else {
            offset
        };
        let file = self.writer(offset)?;
        file.pwrite_all(offset, data)?;
        #[cfg(not(windows))]
        let modified = file.metadata()?.modified()?;
        let expected = self
            .expected
            .as_mut()
            .context(crate::i18n::text("Нет сведений о файле"))?;
        // Account for our own successful random writes, including sparse
        // scratch tails. Existing oversized targets are trimmed only at finish.
        expected.size = expected.size.max(offset + data.len() as u64);
        #[cfg(not(windows))]
        {
            expected.modified = modified;
        }
        self.record_write();
        Ok(())
    }

    fn writer(&mut self, offset: u64) -> Result<&File> {
        if !matches!(self.access, Access::Writing { .. }) {
            // The read handle also denies writes. Release it first and
            // verify the identity again on the newly opened writer.
            self.access = Access::Idle;
            let file = if self.expected.is_some() {
                self.checked_open(true)?
            } else {
                ensure!(
                    !self.selected,
                    crate::i18n::text("Нет разрешения на создание файла")
                );
                let dir = self
                    .path
                    .parent()
                    .context(crate::i18n::text("Не задана служебная папка"))?;
                check_directory(dir)?;
                fs::create_dir_all(dir)?;
                check_directory(dir)?;
                let file = active_options(true).create_new(true).open(&self.path)?;
                self.expected = Some(read_stamp(&self.path, &file.metadata()?, Some(&file))?);
                file
            };
            let sparse = mark_sparse(&file);
            #[cfg(all(unix, test, not(feature = "engine-lab")))]
            self.tracking.opened(&file);
            self.access = Access::Writing { file, sparse };
        }
        let Access::Writing { file, sparse } = &self.access else {
            unreachable!()
        };
        #[cfg(all(unix, test, not(feature = "engine-lab")))]
        self.tracking.check(file)?;
        // A skipped multi-GB file may contribute just a few trailing bytes.
        // Never allocate its entire prefix on a volume without sparse holes.
        ensure!(
            *sparse || self.selected || self.packed.is_some() || offset <= file.metadata()?.len(),
            crate::i18n::text("Файловая система не поддерживает разреженные служебные файлы")
        );
        Ok(file)
    }

    fn finish(&mut self, id: u32, guard: Option<&WriteLog>) -> Result<()> {
        let Some(expected) = &self.expected else {
            self.access = Access::Verified;
            return Ok(());
        };
        // A correct file prefix can pass all hashes even if it has trailing
        // data. Only shorten a selected target after verification.
        if self.selected && expected.size > self.size {
            let size = self.size;
            self.writer(0)?.set_len(size)?;
            self.record_write();
            record(guard, id)?;
        }
        let wrote = matches!(self.access, Access::Writing { .. });
        self.tracking = self.before_release().with_context(|| {
            crate::tr_format!(
                "Не удалось записать файл — {}",
                "Could not write the file — {}",
                display_path(&self.path)
            )
        })?;
        self.access = Access::Verified; // Windows finalizes last-write time on close.
        let current =
            inspect_file(&self.path)?.context(crate::i18n::text("Файл исчез во время загрузки"))?;
        let expected = self
            .expected
            .as_ref()
            .context(crate::i18n::text("Нет сведений о файле"))?;
        ensure!(
            (if wrote {
                expected.same_file(&current)
            } else {
                expected == &current
            }) && (!self.selected || current.size == self.size),
            crate::tr_format!(
                "Файл изменился во время загрузки — {}",
                "The file changed during download — {}",
                display_path(&self.path)
            )
        );
        self.expected = Some(current);
        Ok(())
    }
}

#[cfg(windows)]
#[allow(unsafe_code)]
pub(crate) fn mark_sparse(file: &File) -> bool {
    use std::{
        os::windows::io::AsRawHandle,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::System::{IO::DeviceIoControl, Ioctl::FSCTL_SET_SPARSE};
    let mut returned = 0;
    // SAFETY: the live File owns this synchronous handle. FSCTL_SET_SPARSE
    // takes no data buffers. The bytes-returned counter is writable.
    let ok = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_SPARSE,
            null(),
            0,
            null_mut(),
            0,
            &mut returned,
            null_mut(),
        )
    };
    ok != 0
}

#[cfg(not(windows))]
pub(crate) fn mark_sparse(_file: &File) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{path::Path, time::Duration};

    fn partial(path: &Path) -> Result<Slot> {
        fs::write(path, b"ab")?;
        Ok(Slot {
            expected: inspect_file(path)?,
            path: path.into(),
            selected: true,
            packed: None,
            size: 6,
            access: Access::Idle,
            tracking: Tracking::new(false),
            trim: None,
        })
    }

    #[test]
    fn reconnect_accepts_own_partial_writes_then_detects_missing_or_replaced_files() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("part");
        let mut slot = partial(&path)?;
        slot.read(0, &mut [0; 2])?;
        slot.validate_cached()?;
        slot.write(4, b"ef")?;
        slot.validate_cached()?;
        slot.write(2, b"cd")?;
        slot.validate_cached()?;
        slot.finish(0, None)?;
        slot.validate_cached()?;
        assert_eq!(fs::read(&path)?, b"abcdef");

        // A fresh object can have the same size, contents and write time.
        let modified = path.metadata()?.modified()?;
        fs::rename(&path, home.path().join("old"))?;
        assert!(slot.validate_cached().is_err());
        fs::write(&path, b"abcdef")?;
        OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_modified(modified)?;
        assert!(slot.validate_cached().is_err());
        Ok(())
    }

    #[test]
    fn released_copies_require_a_current_identity_and_revision() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("part");
        let mut slot = partial(&path)?;
        slot.size = 2;
        slot.tracking = Tracking::new(true);
        slot.read(0, &mut [0; 2])?;
        slot.finish(0, None)?;
        assert_eq!(
            slot.protected_upload(),
            matches!(slot.tracking, Tracking::Known(_))
        );
        let modified = path.metadata()?.modified()?;
        fs::rename(&path, home.path().join("saved"))?;
        fs::write(&path, b"ab")?;
        OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_modified(modified)?;
        assert!(!slot.protected_upload());
        assert!(slot.read(0, &mut []).is_err());
        Ok(())
    }

    #[test]
    fn reconnect_rejects_same_length_edits_to_a_finished_file() -> Result<()> {
        let home = tempfile::tempdir()?;
        let path = home.path().join("part");
        let mut slot = partial(&path)?;
        slot.write(2, b"cdef")?;
        slot.finish(0, None)?;
        slot.validate_cached()?;
        let modified = path.metadata()?.modified()?;
        {
            let editor = OpenOptions::new().write(true).open(&path)?;
            #[cfg(windows)]
            assert!(slot.validate_cached().is_err());
            editor.pwrite_all(0, b"!")?;
            // Remain deterministic on filesystems with coarse timestamps.
            editor.set_modified(modified + Duration::from_secs(60))?;
        }
        assert!(slot.validate_cached().is_err());
        // A cached request checks the source without reading any payload.
        // Both that path and a new read report the actual stamp difference.
        for len in [0, 1] {
            let observed = std::cell::Cell::new("");
            let mut buf = vec![0; len];
            assert!(
                slot.read_with(0, &mut buf, |reason| observed.set(reason))
                    .is_err()
            );
            assert_eq!(observed.get(), "mtime");
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn reconnect_checks_paths_even_when_an_old_descriptor_remains_valid() -> Result<()> {
        let home = tempfile::tempdir()?;
        for (i, writer) in [false, true].into_iter().enumerate() {
            let path = home.path().join(format!("part{i}"));
            let mut slot = partial(&path)?;
            if writer {
                slot.write(2, b"cd")?;
            } else {
                slot.read(0, &mut [0; 2])?;
            }
            slot.validate_cached()?;
            fs::rename(&path, home.path().join(format!("saved{i}")))?;
            fs::write(&path, if writer { b"abcd".as_slice() } else { b"ab" })?;
            assert!(slot.validate_cached().is_err());
        }
        Ok(())
    }
}
