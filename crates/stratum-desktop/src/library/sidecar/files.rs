use super::CopyFile;
use sha2::{Digest, Sha256};
use shardis_engine::create::check_name;
use std::{
    fs::{File, Metadata},
    io::Read,
    path::{Component, Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(PartialEq, Eq)]
pub(super) struct Stamp {
    size: u64,
    modified: SystemTime,
    created: Option<SystemTime>,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

fn stamp(meta: &Metadata, directory: bool) -> Option<Stamp> {
    if !(if directory {
        meta.is_dir()
    } else {
        meta.is_file()
    }) {
        return None;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_ATTRIBUTE_OFFLINE, FILE_ATTRIBUTE_REPARSE_POINT,
        };
        if meta.file_attributes() & (FILE_ATTRIBUTE_REPARSE_POINT | FILE_ATTRIBUTE_OFFLINE) != 0 {
            return None;
        }
    }
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    #[cfg(unix)]
    if !directory && meta.nlink() != 1 {
        return None;
    }
    Some(Stamp {
        size: meta.len(),
        modified: meta.modified().ok()?,
        created: meta.created().ok(),
        #[cfg(unix)]
        identity: (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()),
    })
}

#[cfg(windows)]
fn local(path: &Path) -> bool {
    use std::path::Prefix;
    use windows_sys::Win32::Storage::FileSystem::GetDriveTypeW;
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        return false;
    };
    let (Prefix::Disk(drive) | Prefix::VerbatimDisk(drive)) = prefix.kind() else {
        return false;
    };
    let root = [drive as u16, b':' as u16, b'\\' as u16, 0];
    // SAFETY: root is a NUL-terminated drive root, live until return.
    #[allow(unsafe_code)]
    let kind = unsafe { GetDriveTypeW(root.as_ptr()) };
    // Removable, fixed, optical, RAM. Never follow a mapped network drive.
    matches!(kind, 2 | 3 | 5 | 6)
}

pub(super) fn directory(dir: &Path) -> Option<Stamp> {
    if !dir.is_absolute() || dir.as_os_str().as_encoded_bytes().starts_with(b"//") {
        return None;
    }
    #[cfg(windows)]
    if !local(dir) {
        return None;
    }
    // Check the original path, starting at its root, before listing anything.
    let mut at = PathBuf::new();
    let mut current = None;
    for part in dir.components() {
        at.push(part);
        match part {
            Component::Prefix(_) => continue,
            Component::RootDir => (),
            Component::Normal(name) => check_name(name.to_str()?).ok()?,
            _ => return None,
        }
        current = Some(stamp(&at.symlink_metadata().ok()?, true)?);
    }
    current
}

fn regular(path: &Path) -> Option<Stamp> {
    check_name(path.file_name()?.to_str()?).ok()?;
    stamp(&path.symlink_metadata().ok()?, false)
}

pub(super) fn video(file: &CopyFile) -> bool {
    file.size != 0 && regular(&file.path).is_some_and(|s| s.size == file.size)
}

#[derive(PartialEq, Eq)]
pub(super) struct Input {
    path: PathBuf,
    stamp: Stamp,
}

impl Input {
    pub(super) fn inspect(path: &Path, limit: u64) -> Option<Self> {
        let stamp = regular(path)?;
        (1..=limit).contains(&stamp.size).then(|| Self {
            path: path.to_owned(),
            stamp,
        })
    }

    pub(super) fn key(&self) -> String {
        // A cache key is neither a path exposed to the UI nor a provider URL.
        let mut hash = Sha256::new();
        hash.update(self.path.as_os_str().as_encoded_bytes());
        hash.update(self.stamp.size.to_le_bytes());
        for time in [Some(self.stamp.modified), self.stamp.created] {
            let t = time.unwrap_or(UNIX_EPOCH);
            let nanos = match t.duration_since(UNIX_EPOCH) {
                Ok(d) => d.as_nanos() as i128,
                Err(e) => -(e.duration().as_nanos() as i128),
            };
            hash.update(nanos.to_le_bytes());
        }
        format!("local:{:x}", hash.finalize())
    }

    pub(super) fn read(&self) -> Option<Vec<u8>> {
        // A poster can be read long after discovery. Check the directory and
        // file again, and compare the open handle before allocating a buffer.
        let parent = self.path.parent()?;
        directory(parent)?;
        if regular(&self.path)? != self.stamp {
            return None;
        }
        let mut options = File::options();
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
            };
            options
                .share_mode(FILE_SHARE_READ)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        }
        let mut file = options.open(&self.path).ok()?;
        #[cfg(windows)]
        if winapi_util::file::information(&file)
            .ok()?
            .number_of_links()
            != 1
        {
            return None;
        }
        if stamp(&file.metadata().ok()?, false)? != self.stamp {
            return None;
        }
        let mut bytes = vec![0; self.stamp.size as usize];
        file.read_exact(&mut bytes).ok()?;
        directory(parent)?;
        (stamp(&file.metadata().ok()?, false)? == self.stamp && regular(&self.path)? == self.stamp)
            .then_some(bytes)
    }
}
