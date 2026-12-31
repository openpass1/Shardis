//! A checkpoint is useful only if all its backing files can be identified
//! again. Paths in the proof are compared, never used to open a file.
#[cfg(test)]
#[path = "proof_tests.rs"]
mod tests;

use super::{Access, File, Native, PathBuf, Slot, Stamp, inspect_file, open_released};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileProof {
    hash: String,
    entries: Vec<Entry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    id: u32,
    path: PathBuf,
    selected: bool,
    size: u64,
    // Only an unallocated scratch file may lack a backing object.
    backing: Option<(Stamp, Marker)>,
}

impl FileProof {
    /// The caller checks all non-padding spans of every claimed piece.
    /// Layout length alone does not establish that a partial file reaches it.
    pub(crate) fn covers(&self, index: u32, end: u64) -> bool {
        let Ok(i) = self.entries.binary_search_by_key(&index, |e| e.id) else {
            return false;
        };
        let entry = &self.entries[i];
        end <= entry.size
            && entry
                .backing
                .as_ref()
                .is_some_and(|(stamp, _)| end <= stamp.size)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Marker {
    journal: u64,
    revision: i128,
}

impl Marker {
    #[cfg(windows)]
    fn read(file: &File) -> Option<Self> {
        let revision = crate::handles::revision(file);
        #[cfg(test)]
        if revision.is_none() {
            eprintln!("No readable file USN: {}", std::io::Error::last_os_error());
        }
        let revision = revision?;
        Some(Self {
            journal: journal(file, revision)?,
            revision,
        })
    }

    // Exercise the state transitions in Unix unit tests. Unix ctime is
    // not a persistent change token, including in the comparison harness.
    #[cfg(all(unix, test, not(feature = "engine-lab")))]
    fn read(file: &File) -> Option<Self> {
        Some(Self {
            journal: 0,
            revision: crate::handles::revision(file)?,
        })
    }

    #[cfg(not(any(windows, all(unix, test, not(feature = "engine-lab")))))]
    fn read(_: &File) -> Option<Self> {
        None
    }
}

// A per-file USN can survive a journal reset. Ask the volume named by the
// open file handle, not a drive letter from a saved path. Unavailable
// journals and non-NTFS or remote volumes always fall back to a scan.
#[cfg(windows)]
#[allow(unsafe_code)]
fn journal(file: &File, revision: i128) -> Option<u64> {
    use std::{
        fs::OpenOptions,
        os::windows::{fs::OpenOptionsExt, io::AsRawHandle},
        ptr::{from_mut, null, null_mut},
    };
    use windows_sys::Win32::{
        Storage::FileSystem::{
            FILE_NAME_OPENED, FILE_TRAVERSE, GetFinalPathNameByHandleW,
            GetVolumeInformationByHandleW, VOLUME_NAME_GUID,
        },
        System::{
            IO::DeviceIoControl,
            Ioctl::{FSCTL_QUERY_USN_JOURNAL, USN_JOURNAL_DATA_V0},
        },
    };

    let handle = file.as_raw_handle();
    let mut name = [0u16; 32];
    // SAFETY: the live file owns the handle. Only the filesystem name is
    // requested, with capacity expressed in UTF-16 code units.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            handle,
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            null_mut(),
            name.as_mut_ptr(),
            name.len() as u32,
        )
    };
    #[cfg(test)]
    if ok == 0 {
        eprintln!(
            "GetVolumeInformationByHandleW failed: {}",
            std::io::Error::last_os_error()
        );
    }
    if ok == 0 || !name[..5].iter().copied().eq("NTFS\0".encode_utf16()) {
        return None;
    }

    let mut path = vec![0u16; 260];
    loop {
        // SAFETY: the writable buffer has the given capacity in code units.
        let length = unsafe {
            GetFinalPathNameByHandleW(
                handle,
                path.as_mut_ptr(),
                path.len() as u32,
                VOLUME_NAME_GUID | FILE_NAME_OPENED,
            )
        } as usize;
        if length == 0 || length > 32_768 {
            #[cfg(test)]
            eprintln!(
                "GetFinalPathNameByHandleW failed: {}",
                std::io::Error::last_os_error()
            );
            return None;
        }
        if length < path.len() {
            path.truncate(length);
            break;
        }
        path.resize(length + 1, 0);
    }
    let end = path.iter().position(|&c| c == u16::from(b'}'))?;
    let volume = String::from_utf16(&path[..=end]).ok()?;
    let guid = volume.strip_prefix(r"\\?\Volume{")?.strip_suffix('}')?;
    if guid.len() != 36 || !guid.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-') {
        return None;
    }
    // A zero-access open of the volume can bypass the filesystem and send
    // this FSCTL to the device (ERROR_INVALID_FUNCTION). Request traversal
    // so NTFS gets the query, without requesting raw data reads or writes.
    let volume = OpenOptions::new()
        .read(true)
        .access_mode(FILE_TRAVERSE)
        .open(volume);
    #[cfg(test)]
    if let Err(e) = &volume {
        eprintln!("open NTFS volume failed: {e}");
    }
    let volume = volume.ok()?;
    let mut data = USN_JOURNAL_DATA_V0::default();
    let mut returned = 0;
    // SAFETY: the synchronous volume handle and both writable output
    // locations outlive the call. The query takes no input buffer.
    let ok = unsafe {
        DeviceIoControl(
            volume.as_raw_handle(),
            FSCTL_QUERY_USN_JOURNAL,
            null(),
            0,
            from_mut(&mut data).cast(),
            size_of::<USN_JOURNAL_DATA_V0>() as u32,
            &mut returned,
            null_mut(),
        )
    };
    #[cfg(test)]
    if ok == 0 {
        eprintln!(
            "FSCTL_QUERY_USN_JOURNAL failed: {}",
            std::io::Error::last_os_error()
        );
    } else if std::env::var_os("SHARDIS_TEST_JOURNAL").is_some() {
        eprintln!(
            "NTFS journal bytes={returned}, version_ok={}, revision_in_range={}",
            data.UsnJournalID != 0,
            (i128::from(data.LowestValidUsn)..i128::from(data.NextUsn)).contains(&revision)
        );
    }
    (ok != 0
        && returned as usize == size_of::<USN_JOURNAL_DATA_V0>()
        && data.UsnJournalID != 0
        && (i128::from(data.LowestValidUsn)..i128::from(data.NextUsn)).contains(&revision))
    .then_some(data.UsnJournalID)
}

#[derive(Clone, Copy)]
pub(super) enum Tracking {
    Off,
    Pending,
    Known(Marker),
}

impl Tracking {
    pub(super) fn new(shardis: bool) -> Self {
        if shardis && cfg!(any(windows, all(unix, test, not(feature = "engine-lab")))) {
            Self::Pending
        } else {
            Self::Off
        }
    }

    pub(super) fn enabled(self) -> bool {
        !matches!(self, Self::Off)
    }

    pub(super) fn opened(&mut self, file: &File) {
        if matches!(*self, Self::Pending) {
            *self = Marker::read(file).map_or(Self::Off, Self::Known);
        }
    }

    pub(super) fn check(self, file: &File) -> Result<()> {
        if let Self::Known(expected) = self {
            ensure!(
                Marker::read(file) == Some(expected),
                "Файл изменился после проверки"
            );
        }
        Ok(())
    }

    pub(super) fn check_released(&mut self, file: &File) -> Result<()> {
        if let Self::Known(expected) = *self {
            // Losing the journal or changing its generation disqualifies
            // the checkpoint. It does not by itself prove a file edit.
            if let Some(current) = Marker::read(file)
                && current.journal == expected.journal
            {
                ensure!(current == expected, "Файл изменился после проверки");
            } else {
                *self = Self::Off;
            }
        }
        Ok(())
    }
}

impl Slot {
    pub(super) fn record_write(&mut self) {
        // Windows holds a writer denying other edits and renames. Only the
        // test stand-in needs a new baseline after each successful write.
        #[cfg(all(unix, test, not(feature = "engine-lab")))]
        if self.tracking.enabled()
            && let Access::Writing { file, .. } = &self.access
        {
            self.tracking = Marker::read(file).map_or(Tracking::Off, Tracking::Known);
        }
    }

    // Capture this writer's own revision while it still excludes other
    // writers. Never certify a newly observed revision after releasing it.
    pub(super) fn before_release(&self) -> std::io::Result<Tracking> {
        let Access::Writing { file, .. } = &self.access else {
            return Ok(self.tracking);
        };
        #[cfg(all(windows, test, feature = "engine-lab"))]
        let sync_start = std::time::Instant::now();
        if !self.tracking.enabled() {
            return Ok(Tracking::Off);
        }
        // A missing journal merely disables fast resume. A failed flush
        // must never turn into a successful completion.
        file.sync_all()?;
        #[cfg(all(windows, test, feature = "engine-lab"))]
        crate::handles::close_probe::SYNC_US.fetch_add(
            sync_start.elapsed().as_micros() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        #[cfg(windows)]
        {
            let Some(revision) = crate::handles::close_revision(file) else {
                #[cfg(test)]
                eprintln!(
                    "No writer close revision: {}",
                    std::io::Error::last_os_error()
                );
                return Ok(Tracking::Off);
            };
            let Some(journal) = journal(file, revision) else {
                return Ok(Tracking::Off);
            };
            Ok(Tracking::Known(Marker { journal, revision }))
        }
        #[cfg(not(windows))]
        Ok(self.tracking)
    }

    fn seal(mut self, id: u32) -> Option<Entry> {
        if !self.tracking.enabled() {
            return None;
        }
        let backing = if let Some(expected) = &self.expected {
            let writing = matches!(self.access, Access::Writing { .. });
            let before = self.before_release().ok()?;
            self.access = Access::Verified;
            let (reader, current) = open_released(&self.path).ok()?;
            // LastWriteTime may be deferred until the writer closes. Its
            // actual length must match the highest successful write.
            if !before.enabled()
                || !expected.same_file(&current)
                || current.size != expected.size
                || (!writing && expected != &current)
            {
                return None;
            }
            let marker = Marker::read(&reader)?;
            if let Tracking::Known(previous) = before
                && previous != marker
            {
                #[cfg(all(test, windows))]
                eprintln!("NTFS file revision changed on close");
                return None;
            }
            Some((current, marker))
        } else {
            if self.selected || inspect_file(&self.path).ok()?.is_some() {
                return None;
            }
            None
        };
        Some(Entry {
            id,
            path: self.path,
            selected: self.selected,
            size: self.size,
            backing,
        })
    }
}

impl Native {
    /// Terminal operation after all workers joined. Failure still releases
    /// all handles, but the next run must scan the selected pieces again.
    pub(crate) fn seal(&self) -> Option<FileProof> {
        let mut guard = self.files.lock().ok()?;
        let files = guard.take()?;
        let entries = files
            .slots
            .into_iter()
            .map(|(id, slot)| slot.seal(id))
            .collect::<Option<_>>()?;
        Some(FileProof {
            hash: self.hash.clone(),
            entries,
        })
    }

    /// Validate under the same barrier as reads, writes and close. A failed
    /// restore leaves every slot untouched for the ordinary initial scan.
    pub(crate) fn restore(&self, proof: &FileProof) -> bool {
        self.with_files(|files| {
            ensure!(
                self.hash == proof.hash && files.slots.len() == proof.entries.len(),
                "Изменился состав раздачи"
            );
            let mut opened = Vec::with_capacity(files.slots.len());
            for ((&id, slot), entry) in files.slots.iter().zip(&proof.entries) {
                ensure!(
                    matches!(slot.access, Access::Idle)
                        && matches!(slot.tracking, Tracking::Pending)
                        && id == entry.id
                        && slot.size == entry.size
                        && slot.selected == entry.selected
                        && slot.path == entry.path,
                    "Изменился состав раздачи"
                );
                let Some((stamp, marker)) = &entry.backing else {
                    ensure!(
                        !slot.selected
                            && slot.expected.is_none()
                            && inspect_file(&slot.path)?.is_none(),
                        "Изменился служебный файл"
                    );
                    opened.push(None);
                    continue;
                };
                let (reader, current) = open_released(&slot.path)?;
                ensure!(
                    slot.expected.as_ref() == Some(stamp)
                        && current == *stamp
                        && Marker::read(&reader) == Some(*marker),
                    "Файл изменился во время остановки"
                );
                opened.push(Some((reader, *marker)));
            }
            for (slot, restored) in files.slots.values_mut().zip(opened) {
                if let Some((reader, marker)) = restored {
                    slot.access = Access::Reading(reader);
                    slot.tracking = Tracking::Known(marker);
                }
            }
            Ok(())
        })
        .is_ok()
    }
}
