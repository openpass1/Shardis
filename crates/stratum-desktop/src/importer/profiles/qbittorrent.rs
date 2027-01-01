mod database;

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use shardis_engine::{
    bencode::{Value, parse_resume},
    metainfo::{Info, TorrentFile},
};

use super::{
    Candidate, HASH, INVALID, LIMIT, MAGNET, MAX_JOBS, PARTIAL, RENAMED, SELECTED, Snapshot,
    UNSAFE, list, local, string, unfinished,
};

const RESUME_LIMIT: usize = 8 * 1024 * 1024;
const READ: &str = "Не удалось прочитать папку BT_backup";

#[derive(Default)]
struct Pair {
    resume: Option<PathBuf>,
    torrent: Option<PathBuf>,
}

pub(super) fn scan(snapshot: &mut Snapshot<'_>, profile: &Path) -> Result<Vec<Candidate>> {
    if snapshot.probe(&profile.join("torrents.db"))?.is_some() {
        return database::scan(snapshot, profile);
    }

    // Allow selection of BT_backup itself, including when both stores
    // are present during a migration. Never merge stale and current jobs.
    let mut backup = profile.to_owned();
    if !profile
        .file_name()
        .is_some_and(|s| s.eq_ignore_ascii_case("BT_backup"))
    {
        backup.push("BT_backup");
        snapshot.directory(&backup)?;
    }
    let mut pairs = BTreeMap::<String, Pair>::new();
    for (index, entry) in fs::read_dir(&backup)
        .context(crate::i18n::text(READ))?
        .enumerate()
    {
        snapshot.running()?;
        ensure!(index < MAX_JOBS * 4, crate::i18n::text(LIMIT));
        let path = entry.context(crate::i18n::text(READ))?.path();
        let Some(ext) = path.extension() else {
            continue;
        };
        let resume = ext.eq_ignore_ascii_case("fastresume");
        if !resume && !ext.eq_ignore_ascii_case("torrent") {
            continue;
        }
        let id = path
            .file_stem()
            .and_then(|v| v.to_str())
            .context(crate::i18n::text(INVALID))?;
        let pair = pairs.entry(id.to_ascii_lowercase()).or_default();
        let slot = if resume {
            &mut pair.resume
        } else {
            &mut pair.torrent
        };
        ensure!(
            slot.replace(path).is_none(),
            crate::i18n::text("Неоднозначная пара в BT_backup")
        );
        ensure!(pairs.len() <= MAX_JOBS, crate::i18n::text(LIMIT));
    }

    let mut results = Vec::new();
    for (id, pair) in pairs {
        snapshot.running()?;
        results.push(Candidate::read(results.len(), |item| {
            let resume = pair
                .resume
                .context(crate::i18n::text("Нет файла .fastresume"))?;
            let resume = snapshot.read(&resume, RESUME_LIMIT)?;
            let torrent = pair.torrent.context(crate::i18n::text(MAGNET))?;
            item.metadata = snapshot.read(&torrent, TorrentFile::MAX_BYTES)?;
            decode(item, id.as_bytes(), &resume, None)
        }));
    }
    Ok(results)
}

struct Settings<'a> {
    layout: &'a str,
    stopped: bool,
    target: Option<&'a str>,
    temporary: Option<&'a str>,
}

fn text<'a>(resume: &Value<'a>, key: &[u8]) -> Result<Option<&'a str>> {
    resume
        .get(key)
        .map(|value| {
            std::str::from_utf8(value.bytes().context(crate::i18n::text(INVALID))?)
                .context(crate::i18n::text(INVALID))
        })
        .transpose()
}

fn decode(
    item: &mut Candidate,
    id: &[u8],
    bytes: &[u8],
    settings: Option<Settings<'_>>,
) -> Result<()> {
    ensure!(
        bytes.len() <= RESUME_LIMIT && item.metadata.len() <= TorrentFile::MAX_BYTES,
        crate::i18n::text(LIMIT)
    );
    let resume = parse_resume(bytes).context(crate::i18n::text(INVALID))?;
    let version = match resume.get(b"file-version") {
        Some(value) => value.int().context(crate::i18n::text(INVALID))?,
        None => 1,
    };
    ensure!(
        matches!(version, 1 | 2)
            && text(&resume, b"file-format")? == Some("libtorrent resume file"),
        crate::i18n::text("Неподдерживаемый формат .fastresume")
    );
    let hash = resume
        .get(b"info-hash")
        .and_then(Value::bytes)
        .context(crate::i18n::text(HASH))?;
    ensure!(
        hash.len() == 20
            && (id == hash
                || id.eq_ignore_ascii_case(data_encoding::HEXLOWER.encode(hash).as_bytes())),
        crate::i18n::text(HASH)
    );
    super::restore_trackers(&mut item.metadata, &resume, false)?;
    let info = item.validate(hash)?;
    let defaults = Settings {
        layout: text(&resume, b"qBt-contentLayout")?.unwrap_or_else(|| {
            if resume.get(b"qBt-hasRootFolder").and_then(Value::int) == Some(0) {
                "NoSubfolder"
            } else {
                "Original"
            }
        }),
        stopped: match resume.get(b"paused").and_then(Value::int) {
            Some(0) => false,
            Some(1) => resume.get(b"auto_managed").and_then(Value::int) != Some(1),
            _ => true,
        },
        target: text(&resume, b"qBt-savePath")?,
        temporary: text(&resume, b"qBt-downloadPath")?,
    };
    let settings = settings.unwrap_or(defaults);
    item.paused = settings.stopped;
    // The libtorrent path is the current storage location. qBt-savePath
    // can be absent (automatic management), or the final destination.
    let save = text(&resume, b"save_path")?.filter(|s| !s.is_empty());
    let base = Path::new(
        save.or(settings.target)
            .context(crate::i18n::text(UNSAFE))?,
    );
    local(base)?;
    item.set_source(source(base, &info, &resume, settings.layout)?)?;
    if settings.temporary.map(Path::new) == Some(base)
        && settings.target.map(Path::new) != Some(base)
    {
        anyhow::bail!(crate::i18n::text(PARTIAL));
    }
    selection(&resume, &info, version)
}

fn source(base: &Path, info: &Info, resume: &Value<'_>, layout: &str) -> Result<PathBuf> {
    ensure!(
        matches!(layout, "Original" | "NoSubfolder" | "Subfolder"),
        crate::i18n::text(INVALID)
    );
    let mapped = list(resume, b"mapped_files")?;
    ensure!(
        mapped.len() <= info.files().len(),
        crate::i18n::text(INVALID)
    );
    let mut root = None;
    for (id, file) in info
        .files()
        .iter()
        .enumerate()
        .filter(|(_, file)| !file.padding)
    {
        let path = mapped
            .get(id)
            .map(|v| v.bytes().context(crate::i18n::text(INVALID)))
            .transpose()?;
        let relative = PathBuf::from(file.path.join("/"));
        let mut path = match path.filter(|path| !path.is_empty()) {
            Some(path) => base.join(string(path, false)?),
            None if info.is_multi() && layout != "NoSubfolder" => {
                base.join(info.name()).join(&relative)
            }
            None if !info.is_multi() && layout == "Subfolder" => {
                let folder = Path::new(info.name())
                    .file_stem()
                    .context(crate::i18n::text(INVALID))?;
                base.join(folder).join(&relative)
            }
            None => base.join(&relative),
        };
        ensure!(path.starts_with(base), crate::i18n::text(UNSAFE));
        local(&path)?;
        ensure!(!unfinished(&path), crate::i18n::text(PARTIAL));
        if !info.is_multi() {
            return Ok(path);
        }
        // A renamed root is representable by OriginalPlan. Never silently
        // discard a remap of an individual file or a split across roots.
        ensure!(path.ends_with(&relative), crate::i18n::text(RENAMED));
        for _ in &file.path {
            path.pop();
        }
        ensure!(path.starts_with(base), crate::i18n::text(UNSAFE));
        ensure!(
            root.as_ref().is_none_or(|old| old == &path),
            crate::i18n::text(RENAMED)
        );
        root = Some(path);
    }
    root.context(crate::i18n::text(INVALID))
}

fn selection(resume: &Value<'_>, info: &Info, version: i64) -> Result<()> {
    let priorities = list(resume, b"file_priority")?;
    ensure!(
        priorities.len() <= info.files().len(),
        crate::i18n::text(INVALID)
    );
    for (file, priority) in info.files().iter().zip(priorities) {
        ensure!(
            file.padding || matches!(priority.int(), Some(1..=7)),
            crate::i18n::text(SELECTED)
        );
    }
    if let Some(value) = resume.get(b"piece_priority") {
        ensure!(
            !value
                .bytes()
                .context(crate::i18n::text(INVALID))?
                .contains(&0),
            crate::i18n::text(SELECTED)
        );
    }
    ensure!(
        list(resume, b"unfinished")?.is_empty(),
        crate::i18n::text(PARTIAL)
    );
    // Negative hints let us report partial jobs early. No bitfield or
    // status flag ever replaces verification of the bytes on disk.
    if let Some(value) = resume.get(b"pieces") {
        let pieces = value.bytes().context(crate::i18n::text(INVALID))?;
        let count = info.length().div_ceil(u64::from(info.piece_size())) as usize;
        if version == 1 {
            ensure!(
                pieces.len() == count && pieces.iter().all(|p| p & 1 != 0),
                crate::i18n::text(PARTIAL)
            );
        } else {
            ensure!(
                pieces.len() == count.div_ceil(8),
                crate::i18n::text(PARTIAL)
            );
            ensure!(
                (0..count).all(|n| pieces[n / 8] & (0x80 >> (n % 8)) != 0),
                crate::i18n::text(PARTIAL)
            );
        }
    }
    Ok(())
}
