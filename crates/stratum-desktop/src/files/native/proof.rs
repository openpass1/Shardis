//! A checkpoint is useful only if all its backing files can be identified
//! again. Paths in the proof are compared, never used to open a file.
#[cfg(test)]
#[path = "proof_tests.rs"]
mod tests;

use super::{Access, File, Native, Packed, PathBuf, Slot, Stamp, inspect_file, open_released};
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    packed: Option<Packed>,
    // None means no reusable bytes. This includes unallocated scratch
    // and files whose individual proof was revoked before shutdown.
    backing: Option<(Stamp, Marker)>,
}

impl FileProof {
    /// Build a read-only audit proof without touching overwrite authorizations.
    pub(crate) fn for_audit(
        t: &stratum_core::Torrent,
        meta: &crate::metainfo::Meta,
    ) -> Result<Self> {
        let root = super::super::output(t)?;
        let scratch = std::path::Path::new(&t.source).with_extension("parts");
        let entries = meta
            .files
            .iter()
            .map(|f| {
                let selected = super::super::selected(&t.files, f.id);
                let path = if selected {
                    root.join(&f.name)
                } else {
                    scratch.join(f.id.to_string())
                };
                Entry {
                    id: f.id,
                    path,
                    selected,
                    size: f.size,
                    packed: if selected { None } else { Packed::new(meta, f) },
                    backing: None,
                }
            })
            .collect();
        Ok(Self {
            hash: t.key.clone(),
            entries,
        })
    }

    /// The caller holds a reader denying writes across the complete audit
    /// of this file. Bind only the revision observed through that handle.
    pub(crate) fn audited(&mut self, id: u32, file: &File, stamp: Stamp) {
        if let Ok(index) = self.entries.binary_search_by_key(&id, |e| e.id) {
            let entry = &mut self.entries[index];
            entry.packed = entry
                .packed
                .filter(|layout| layout.compatible(entry.size, stamp.size));
            entry.backing = Marker::read(file).map(|marker| (stamp, marker));
        }
    }

    pub(crate) fn reusable(&self) -> bool {
        self.entries.iter().any(|e| e.backing.is_some())
    }

    /// The caller checks all non-padding spans of every claimed piece.
    /// Layout length alone does not establish that a partial file reaches it.
    pub(crate) fn covers(&self, index: u32, end: u64) -> bool {
        let Ok(i) = self.entries.binary_search_by_key(&index, |e| e.id) else {
            return false;
        };
        let entry = &self.entries[i];
        if end > entry.size {
            return false;
        }
        let physical_end = match entry.packed {
            Some(packed) if end > 0 => packed.physical(end - 1, 1).map(|n| n + 1),
            _ => Some(end),
        };
        physical_end.is_some_and(|end| {
            entry
                .backing
                .as_ref()
                .is_some_and(|(stamp, _)| end <= stamp.size)
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Marker {
    journal: u64,
    revision: i128,
}

pub(super) fn verified_marker(file: &File) -> Option<(u64, i128)> {
    Marker::read(file).map(|marker| (marker.journal, marker.revision))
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

    pub(super) fn marker(self) -> Option<(u64, i128)> {
        match self {
            Self::Known(marker) => Some((marker.journal, marker.revision)),
            _ => None,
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
                crate::i18n::text("Файл изменился после проверки")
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
                ensure!(
                    current == expected,
                    crate::i18n::text("Файл изменился после проверки")
                );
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
        // A missing journal merely disables fast resume. A failed flush
        // must never turn into a successful completion.
        file.sync_all()?;
        #[cfg(all(windows, test, feature = "engine-lab"))]
        crate::handles::close_probe::SYNC_US.fetch_add(
            sync_start.elapsed().as_micros() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        if !self.tracking.enabled() {
            return Ok(Tracking::Off);
        }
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
            packed: self.packed,
            backing,
        })
    }
}

impl Native {
    /// Capture only the revisions already held at finalization. Do not
    /// reopen files here or replace a missing marker with a newer one.
    /// The upload worker still owns this storage.
    pub(crate) fn seed_proof(&self) -> Option<FileProof> {
        let guard = self.files.lock().ok()?;
        let files = guard.as_ref()?;
        let mut entries = Vec::with_capacity(files.slots.len());
        for (&id, slot) in &files.slots {
            if !matches!(slot.access, Access::Verified) {
                return None;
            }
            let backing = match (&slot.expected, slot.tracking) {
                (Some(stamp), Tracking::Known(marker)) => Some((stamp.clone(), marker)),
                _ => None,
            };
            entries.push(Entry {
                id,
                path: slot.path.clone(),
                selected: slot.selected,
                size: slot.size,
                packed: slot.packed,
                backing,
            });
        }
        let proof = FileProof {
            hash: self.hash.clone(),
            entries,
        };
        proof.reusable().then_some(proof)
    }

    /// Terminal operation after all workers joined. Failure still releases
    /// all handles, but the next run must scan the selected pieces again.
    #[cfg(test)]
    pub(crate) fn seal(&self) -> Option<FileProof> {
        self.seal_available(false)
    }

    pub(crate) fn seal_available(&self, partial: bool) -> Option<FileProof> {
        let mut guard = self.files.lock().ok()?;
        let mut files = guard.take()?;
        files.preserve_oversized();
        let entries = files
            .slots
            .into_iter()
            .map(|(id, slot)| {
                let reason = if slot.tracking.enabled() {
                    "unconfirmed"
                } else {
                    "journal_unavailable"
                };
                let expired = partial.then(|| Entry {
                    id,
                    path: slot.path.clone(),
                    selected: slot.selected,
                    size: slot.size,
                    packed: slot.packed,
                    backing: None,
                });
                slot.seal(id).or_else(|| {
                    crate::recheck::event(&self.hash, "checkpoint_file", reason, Some(id), 0, None);
                    expired
                })
            })
            .collect::<Option<Vec<_>>>()?;
        if entries.iter().all(|e| e.backing.is_none()) {
            return None;
        }
        Some(FileProof {
            hash: self.hash.clone(),
            entries,
        })
    }

    /// Validate under the same barrier as reads, writes and close. A failed
    /// restore leaves every slot untouched for the ordinary initial scan.
    #[cfg(test)]
    pub(crate) fn restore(&self, proof: &FileProof) -> bool {
        self.confirm(proof, false).is_ok()
    }

    pub(crate) fn confirm(
        &self,
        proof: &FileProof,
        partial: bool,
    ) -> Result<std::collections::BTreeSet<u32>> {
        let mut confirmed = std::collections::BTreeSet::new();
        self.with_files(|files| {
            ensure!(
                self.hash == proof.hash && files.slots.len() == proof.entries.len(),
                crate::i18n::text("Изменился состав раздачи")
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
                    crate::i18n::text("Изменился состав раздачи")
                );
                match entry.confirm(slot) {
                    Ok(Some(pair)) => {
                        confirmed.insert(id);
                        opened.push(Some(pair));
                    }
                    Ok(None) => opened.push(None),
                    Err(reason) => {
                        crate::recheck::event(
                            &self.hash,
                            "restore_file",
                            reason,
                            Some(id),
                            0,
                            None,
                        );
                        ensure!(
                            partial,
                            crate::i18n::text("Файл изменился во время остановки")
                        );
                        opened.push(None);
                    }
                }
            }
            for (slot, restored) in files.slots.values_mut().zip(opened) {
                if let Some((reader, marker)) = restored {
                    slot.access = Access::Reading(reader);
                    slot.tracking = Tracking::Known(marker);
                }
            }
            Ok(())
        })?;
        Ok(confirmed)
    }

    /// Check the lengths already captured by the authorized plan. An old
    /// seed must not trim surplus bytes as a freshly downloaded file would.
    pub(crate) fn protect_seed(&self) -> Result<()> {
        self.with_files(|files| {
            for (&id, slot) in &files.slots {
                if slot.selected && slot.expected.as_ref().is_some_and(|s| s.size > slot.size) {
                    crate::recheck::event(&self.hash, "restore_file", "size", Some(id), 0, None);
                    anyhow::bail!(crate::i18n::text(
                        "Размер файла больше ожидаемого. Проверьте файлы"
                    ));
                }
            }
            Ok(())
        })
    }
}

impl Entry {
    fn confirm(&self, slot: &Slot) -> std::result::Result<Option<(File, Marker)>, &'static str> {
        let Some((stamp, marker)) = &self.backing else {
            if !slot.selected
                && slot.expected.is_none()
                && inspect_file(&slot.path).map_err(|_| "access")?.is_none()
            {
                return Ok(None);
            }
            return Err("unconfirmed");
        };
        // A 1.0.1 proof has no packed field. A cached prefix still has
        // identical offsets. Reject only the affected file for any other
        // representation change, retaining unrelated confirmed pieces.
        if self.packed != slot.packed
            && !(self.packed.is_none() && slot.packed.is_some_and(|p| p.prefix_only(stamp.size)))
        {
            return Err("layout_changed");
        }
        let (reader, current) = open_released(&slot.path).map_err(|_| "access")?;
        if let Some(reason) = stamp.difference(&current) {
            return Err(reason);
        }
        if slot.expected.as_ref() != Some(stamp) {
            return Err("preflight_changed");
        }
        let actual = Marker::read(&reader).ok_or("journal_unavailable")?;
        if marker.journal != actual.journal {
            return Err("journal_changed");
        }
        if marker.revision != actual.revision {
            return Err("usn");
        }
        Ok(Some((reader, actual)))
    }
}
