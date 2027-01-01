//! Windows distinguishes a mounted volume from its current drive letter.
//! Neither a label nor a drive type is sufficient to identify the medium.
#![allow(unsafe_code)]
use std::{
    fs::File,
    io,
    os::windows::{ffi::OsStrExt, fs::MetadataExt, io::AsRawHandle},
    path::Path,
    ptr::{from_mut, from_ref, null_mut},
};

use windows_sys::Win32::{
    Foundation::ERROR_MORE_DATA,
    Storage::FileSystem::{
        FILE_ATTRIBUTE_SPARSE_FILE, GetDiskFreeSpaceExW, GetDiskFreeSpaceW, GetVolumeInformationW,
        GetVolumeNameForVolumeMountPointW, GetVolumePathNameW,
    },
    System::{
        IO::DeviceIoControl,
        Ioctl::{FILE_ALLOCATED_RANGE_BUFFER, FSCTL_QUERY_ALLOCATED_RANGES},
    },
};

use super::{Disconnected, Volume, space::Disk};

fn mounted(dir: &Path) -> Result<(Volume, Vec<u16>, u32), Disconnected> {
    let mut name: Vec<_> = dir.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return Err(Disconnected::Absent);
    }
    name.push(0);
    let mut mount = vec![0u16; 32_768];
    let mut serial = 0;
    let mut flags = 0;
    // SAFETY: name is NUL terminated. The writable mount buffer is sized
    // in UTF-16 code units. Unused optional output arguments are null.
    unsafe {
        if GetVolumePathNameW(name.as_ptr(), mount.as_mut_ptr(), mount.len() as u32) == 0
            || GetVolumeInformationW(
                mount.as_ptr(),
                null_mut(),
                0,
                &mut serial,
                null_mut(),
                &mut flags,
                null_mut(),
                0,
            ) == 0
        {
            return Err(Disconnected::Absent);
        }
    }
    let mut guid = [0u16; 50];
    // SAFETY: GetVolumePathNameW returned a terminated mount path. The
    // output capacity is in UTF-16 code units and includes the terminator.
    let ok = unsafe {
        GetVolumeNameForVolumeMountPointW(mount.as_ptr(), guid.as_mut_ptr(), guid.len() as u32)
    };
    // UNC paths can expose a serial and file IDs without a local GUID.
    let guid = (ok != 0).then(|| {
        let n = guid.iter().position(|&ch| ch == 0).unwrap_or(guid.len());
        String::from_utf16_lossy(&guid[..n])
    });
    Ok((
        Volume {
            serial: serial.into(),
            guid,
        },
        mount,
        flags,
    ))
}

pub(super) fn read(dir: &Path) -> Result<Volume, Disconnected> {
    Ok(mounted(dir)?.0)
}

pub(super) fn disk(dir: &Path) -> io::Result<Disk> {
    // FILE_SUPPORTS_SPARSE_FILES in the GetVolumeInformationW flags.
    const SPARSE: u32 = 0x40;
    let (volume, root, flags) = mounted(dir).map_err(io::Error::other)?;
    let (mut sectors, mut bytes, mut free) = (0, 0, 0);
    let (mut free_clusters, mut total_clusters) = (0, 0);
    // SAFETY: root is terminated and all non-null outputs refer to valid
    // scalars. Use the 64-bit quota-aware query for available bytes.
    unsafe {
        if GetDiskFreeSpaceW(
            root.as_ptr(),
            &mut sectors,
            &mut bytes,
            &mut free_clusters,
            &mut total_clusters,
        ) == 0
            || GetDiskFreeSpaceExW(root.as_ptr(), &mut free, null_mut(), null_mut()) == 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(Disk {
        volume,
        free,
        cluster: u64::from(sectors) * u64::from(bytes),
        sparse: flags & SPARSE != 0,
    })
}

pub(super) fn allocated(
    file: &File,
    disk: &Disk,
    required: std::ops::Range<u64>,
) -> io::Result<u64> {
    let attr = file.metadata()?;
    if !disk.sparse || attr.file_attributes() & FILE_ATTRIBUTE_SPARSE_FILE == 0 {
        // On exFAT a write at the end consumes the entire preceding gap.
        return Ok(fs2::FileExt::allocated_size(file)?
            .min(required.end)
            .saturating_sub(required.start));
    }
    // Ask only about the target prefix. Counting the whole physical file
    // can over-credit a sparse, user-approved oversized tail. A driver may
    // return multiple batches, with the final batch smaller or empty.
    let mut ranges = [FILE_ALLOCATED_RANGE_BUFFER::default(); 128];
    let mut cursor = required.start;
    let mut total = 0u64;
    let end = required.end.min(attr.len()).min(i64::MAX as u64);
    while cursor < end {
        let query = FILE_ALLOCATED_RANGE_BUFFER {
            FileOffset: cursor as i64,
            Length: (end - cursor) as i64,
        };
        let mut bytes = 0;
        // SAFETY: synchronous, non-overlapped handle owned by file. Input,
        // output and byte count live through the call and do not alias.
        let ok = unsafe {
            DeviceIoControl(
                file.as_raw_handle(),
                FSCTL_QUERY_ALLOCATED_RANGES,
                from_ref(&query).cast(),
                size_of_val(&query) as u32,
                ranges.as_mut_ptr().cast(),
                size_of_val(&ranges) as u32,
                from_mut(&mut bytes),
                null_mut(),
            )
        };
        if ok == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(ERROR_MORE_DATA as i32) {
                // Some network file systems advertise sparse files, but do
                // not expose range queries. Do not count unproven allocations.
                return Ok(total);
            }
        }
        let count = bytes as usize / size_of::<FILE_ALLOCATED_RANGE_BUFFER>();
        let previous = cursor;
        for range in ranges.iter().take(count) {
            let start = range.FileOffset.max(0) as u64;
            let limit = start.saturating_add(range.Length.max(0) as u64).min(end);
            total += limit.saturating_sub(cursor.max(start));
            cursor = cursor.max(limit);
        }
        if ok != 0 || cursor == previous {
            break;
        }
    }
    // Windows may clip the final allocated cluster to EOF.
    Ok(disk.rounded(total).min(required.end - required.start))
}
