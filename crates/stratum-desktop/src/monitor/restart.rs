//! A single-use opt-in for the next process. Never append to a path read
//! from disk. Each launch creates an independent, size-limited JSONL file.
use super::*;
use std::io::Read;

const MARKER: &str = ".next-recheck-v1";
const MAGIC: &[u8; 8] = b"SHRD-R1\0";

pub(super) fn random() -> io::Result<[u8; 32]> {
    let mut salt = [0; 32];
    #[cfg(windows)]
    getrandom::fill(&mut salt)
        .map_err(|_| io::Error::other(crate::i18n::text("Нет случайных данных")))?;
    #[cfg(not(windows))]
    File::open("/dev/urandom")?.read_exact(&mut salt)?;
    Ok(salt)
}

pub(super) fn arm(folder: &Path) -> io::Result<[u8; 32]> {
    let salt = random()?;
    if !ordinary_path(folder, true) {
        return Err(io::Error::other(crate::i18n::text(
            "Папка журналов недоступна",
        )));
    }
    let mut temp = tempfile::NamedTempFile::new_in(folder)?;
    temp.write_all(MAGIC)?;
    temp.write_all(&salt)?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(folder.join(MARKER))
        .map_err(|e| e.error)?;
    Ok(salt)
}

pub(super) fn disarm(folder: &Path) -> io::Result<()> {
    match folder.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
        Ok(_) if !ordinary_path(folder, true) => {
            return Err(io::Error::other(crate::i18n::text(
                "Папка журналов недоступна",
            )));
        }
        Ok(_) => (),
    }
    match std::fs::remove_file(folder.join(MARKER)) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(super) fn consume(folder: &Path) -> io::Result<Option<[u8; 32]>> {
    let path = folder.join(MARKER);
    if !ordinary_path(folder, true) || !ordinary_path(&path, false) {
        return Ok(None);
    }
    let mut buf = Vec::new();
    File::open(&path)?.take(41).read_to_end(&mut buf)?;
    std::fs::remove_file(path)?;
    if buf.len() != 40 || !buf.starts_with(MAGIC) {
        return Err(io::Error::other(crate::i18n::text(
            "Повреждена отметка мониторинга",
        )));
    }
    Ok(Some(buf[8..40].try_into().unwrap()))
}
