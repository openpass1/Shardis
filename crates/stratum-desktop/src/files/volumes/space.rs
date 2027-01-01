//! Capacity to *finish* a selection. Bytes already verified by the engine
//! are unrelated to the number of allocated filesystem clusters.
use super::{Meta, Torrent, Volume, check_directory, existing, output, selected};
use crate::files::{attributes, scratch};
use anyhow::{Context, Result, ensure};
use std::{fs, ops::Range, path::Path};

pub(super) struct Disk {
    pub(super) volume: Volume,
    pub(super) free: u64,
    pub(super) cluster: u64,
    pub(super) sparse: bool,
}

impl Disk {
    fn open(path: &Path) -> Result<Self> {
        check_directory(path)?;
        let dir = existing(path)?;
        #[cfg(windows)]
        let disk = super::windows::disk(dir)?;
        #[cfg(unix)]
        let disk = {
            let stats = fs2::statvfs(dir)?;
            Self {
                volume: Volume::read(dir)?,
                free: stats.available_space(),
                cluster: stats.allocation_granularity(),
                sparse: true,
            }
        };
        ensure!(
            disk.cluster > 0,
            crate::i18n::text("Не удалось определить размер кластера диска")
        );
        Ok(disk)
    }

    pub(super) fn rounded(&self, len: u64) -> u64 {
        len.div_ceil(self.cluster).saturating_mul(self.cluster)
    }

    fn remaining(&self, path: &Path, length: u64) -> Result<u64> {
        self.remaining_ranges(path, std::slice::from_mut(&mut (0..length)), None)
    }

    fn clusters(&self, span: Range<u64>, previous: u64) -> Range<u64> {
        let first = if self.sparse {
            span.start / self.cluster * self.cluster
        } else {
            0
        };
        first.max(previous)..self.rounded(span.end)
    }

    fn remaining_ranges(
        &self,
        path: &Path,
        spans: &mut [Range<u64>],
        scratch_file: Option<(&Meta, &crate::metainfo::File)>,
    ) -> Result<u64> {
        if spans.is_empty() || spans.iter().all(Range::is_empty) {
            return Ok(0);
        }
        check_directory(
            path.parent()
                .context(crate::i18n::text("Нет папки файла"))?,
        )?;
        let attr = attributes(path)?;
        ensure!(
            attr.as_ref().is_none_or(fs::Metadata::is_file),
            crate::i18n::text("Неверный список выбранных файлов")
        );
        let len = attr.as_ref().map_or(0, fs::Metadata::len);
        if let Some((meta, file)) = scratch_file {
            scratch::required(meta, file, spans, len)?;
        }
        let file = attr.map(|_| fs::File::open(path)).transpose()?;
        let mut previous = 0;
        let mut needed = 0u64;
        #[cfg(windows)]
        let mut allocated = 0u64;
        #[cfg(unix)]
        let mut overlap = 0u64;
        // The two edges may share a cluster. Charge it exactly once.
        for span in spans {
            let range = self.clusters(span.clone(), previous);
            if range.is_empty() {
                continue;
            }
            previous = range.end;
            needed = needed.saturating_add(range.end - range.start);
            #[cfg(windows)]
            if let Some(file) = &file {
                allocated = allocated.saturating_add(super::windows::allocated(file, self, range)?);
            }
            #[cfg(unix)]
            {
                overlap = overlap
                    .saturating_add(range.end.min(self.rounded(len)).saturating_sub(range.start));
            }
        }
        #[cfg(unix)]
        let allocated = if let Some(file) = file {
            // Blocks outside the spans cannot prove allocation inside them.
            fs2::FileExt::allocated_size(&file)?
                .saturating_sub(self.rounded(len).saturating_sub(overlap))
        } else {
            0
        };
        Ok(needed.saturating_sub(allocated))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Space {
    pub data: u64,
    pub profile: u64,
    pub data_free: u64,
    pub profile_free: u64,
    pub same_volume: bool,
}

impl Space {
    fn shortage(&self) -> Option<(&'static str, u64, u64)> {
        if self.data > self.data_free {
            Some(("data_space", self.data, self.data_free))
        } else if self.profile > self.profile_free {
            Some(("profile_space", self.profile, self.profile_free))
        } else if self.same_volume
            && self.data.saturating_add(self.profile) > self.data_free.min(self.profile_free)
        {
            Some((
                "shared_space",
                self.data.saturating_add(self.profile),
                self.data_free.min(self.profile_free),
            ))
        } else {
            None
        }
    }
}

pub fn estimate(t: &Torrent, meta: &Meta) -> Result<Space> {
    super::bound(t)?;
    for_selection(t, meta, &t.files, 0)
}

fn for_selection(t: &Torrent, meta: &Meta, files: &[u32], metadata: u64) -> Result<Space> {
    let root = output(t)?;
    let parts = Path::new(&t.source).with_extension("parts");
    let data_disk = Disk::open(root)?;
    let profile_disk = Disk::open(&parts)?;
    let mut usage = Space {
        data: 0,
        profile: 0,
        data_free: data_disk.free,
        profile_free: profile_disk.free,
        same_volume: data_disk.volume.matches(&profile_disk.volume)
            || profile_disk.volume.matches(&data_disk.volume),
    };
    if t.original.is_some() {
        return Ok(usage);
    }
    for file in meta.files.iter().filter(|file| selected(files, file.id)) {
        let missing = data_disk.remaining(&root.join(&file.name), file.size)?;
        usage.data = usage.data.saturating_add(missing);
    }
    if metadata > 0 {
        // The metadata file and at least one separate manifest cluster
        // are created before handing the torrent to the scheduler.
        usage.profile = profile_disk
            .rounded(metadata)
            .saturating_add(profile_disk.cluster);
    }
    let mut ranges = scratch::ranges(meta, files);
    for file in &meta.files {
        let Some(spans) = ranges.get_mut(&file.id) else {
            continue;
        };
        let missing = profile_disk.remaining_ranges(
            &parts.join(file.id.to_string()),
            spans,
            Some((meta, file)),
        )?;
        usage.profile = usage.profile.saturating_add(missing);
    }
    Ok(usage)
}

pub(crate) fn check_space(t: &Torrent, meta: &Meta, files: &[u32], metadata: u64) -> Result<()> {
    let usage = for_selection(t, meta, files, metadata)?;
    if let Some((reason, need, free)) = usage.shortage() {
        crate::recheck::event(&t.key, "volume", reason, None, 0, None);
        let place = crate::i18n::text(match reason {
            "data_space" => "Недостаточно места на диске загрузки",
            "profile_space" => "Недостаточно места для служебных файлов в профиле",
            _ => "Недостаточно места на общем диске загрузки и профиля",
        });
        anyhow::bail!(crate::tr_format!(
            "{place}. Требуется ещё {need} байт, доступно {free}",
            "{place}. Additional bytes needed — {need}, available — {free}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exfat_tail_is_not_just_one_download_block() {
        let mut disk = Disk {
            volume: Volume {
                serial: 1,
                guid: None,
            },
            cluster: 128 * 1024,
            sparse: false,
            free: 0,
        };
        let end = 64 * 1024 * 1024;
        let write = 16 * 1024;
        assert_eq!(disk.clusters(end - write..end, 0), 0..end);
        disk.sparse = true;
        assert_eq!(disk.clusters(end - write..end, 0), end - disk.cluster..end);
        assert!(disk.clusters(18..4096, disk.cluster).is_empty());
        assert_eq!(disk.rounded(1), 128 * 1024);
        assert_eq!(disk.rounded(0), 0);
        assert_eq!(disk.rounded(u64::MAX), u64::MAX);
    }

    #[test]
    fn data_and_profile_are_independent_only_on_separate_disks() {
        let mut usage = Space {
            data: 12,
            profile: 8,
            data_free: 16,
            profile_free: 16,
            same_volume: false,
        };
        assert_eq!(usage.shortage(), None);
        usage.same_volume = true;
        assert_eq!(usage.shortage(), Some(("shared_space", 20, 16)));
        usage.same_volume = false;
        usage.profile_free = 7;
        assert_eq!(usage.shortage(), Some(("profile_space", 8, 7)));
        usage.profile_free = 20;
        usage.data_free = 11;
        assert_eq!(usage.shortage(), Some(("data_space", 12, 11)));
    }

    #[test]
    fn logical_file_size_does_not_count_as_allocated_space() -> Result<()> {
        use std::io::{Seek, SeekFrom, Write};
        let dir = super::super::data_dir()?;
        let path = dir.path().join("payload");
        let disk = Disk::open(dir.path())?;
        if std::env::var_os("SHARDIS_TEST_EXFAT").is_some() {
            assert!(!disk.sparse);
        }
        let len = 64 * 1024 * 1024;
        assert_eq!(disk.remaining(&path, len)?, len);
        let mut file = fs::File::create_new(&path)?;
        let sparse = crate::files::mark_sparse(&file);
        file.seek(SeekFrom::Start(len - 16 * 1024))?;
        file.write_all(&[1; 16 * 1024])?;
        file.sync_all()?;
        drop(file);
        let remaining = disk.remaining(&path, len)?;
        if disk.sparse && sparse {
            assert!(remaining > 0);
        } else {
            assert_eq!(remaining, 0);
        }
        assert!(remaining < len);
        Ok(())
    }
}
