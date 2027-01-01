use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, anyhow, ensure};
use shardis_engine::{
    bencode::{Value, parse_resume},
    create::check_name,
    metainfo::{Info, TorrentFile},
};

use super::{
    Candidate, INVALID, LIMIT, MAGNET, MAX_JOBS, PARTIAL, RENAMED, SELECTED, Snapshot, UNSAFE,
    list, snapshot, string, unfinished,
};

const EXTERNAL: &str = "Выберите дополнительную папку с файлами .torrent";

pub(super) fn scan(
    snapshot: &mut Snapshot<'_>,
    profile: &Path,
    torrents: Option<&Path>,
) -> Result<Vec<Candidate>> {
    let bytes = snapshot.read(&profile.join("resume.dat"), 32 * 1024 * 1024)?;
    let Value::Dict(records) =
        parse_resume(&bytes).context(crate::i18n::text("Не удалось прочитать resume.dat"))?
    else {
        unreachable!();
    };
    let mut result = Vec::new();
    for (key, resume) in records {
        snapshot.running()?;
        if matches!(key, b".fileguard" | b"rec") {
            continue;
        }
        ensure!(result.len() < MAX_JOBS, crate::i18n::text(LIMIT));
        result.push(Candidate::read(result.len(), |item| {
            item.paused = !matches!(resume.get(b"started").and_then(Value::int), Some(1 | 2));
            let key = string(key, true)?;
            ensure!(
                !key.to_ascii_lowercase().starts_with("magnet:"),
                crate::i18n::text(MAGNET)
            );
            let path = resume
                .get(b"path")
                .and_then(Value::bytes)
                .context(crate::i18n::text(INVALID))?;
            let path = PathBuf::from(string(path, true)?);
            snapshot::path_syntax(&path)?;
            ensure!(path.file_name().is_some(), crate::i18n::text(UNSAFE));
            // Keep the saved hint visible if the .torrent is missing.
            // Only the resolved, validated source can be selected.
            item.source = path.clone();
            ensure!(!unfinished(&path), crate::i18n::text(PARTIAL));
            let hash = resume
                .get(b"info")
                .and_then(Value::bytes)
                .context(crate::i18n::text(INVALID))?;
            ensure!(hash.len() == 20, crate::i18n::text(INVALID));
            let metadata = find_torrent(
                snapshot,
                profile,
                torrents,
                Path::new(&key),
                resume.get(b"trackers").is_some(),
            )?;
            item.metadata = snapshot.read(&metadata, TorrentFile::MAX_BYTES)?;
            super::restore_trackers(&mut item.metadata, &resume, true)?;
            let info = item.validate(hash)?;
            // Resolve single-file overrides before checking drive availability.
            item.set_source(targets(path, &info, &resume)?)?;
            if let Some(priority) = resume.get(b"prio") {
                let bytes = priority.bytes().context(crate::i18n::text(INVALID))?;
                ensure!(
                    bytes.is_empty() || bytes.len() == info.files().len(),
                    crate::i18n::text(INVALID)
                );
                for (file, priority) in info.files().iter().zip(bytes) {
                    ensure!(
                        file.padding || (1..=15).contains(priority),
                        crate::i18n::text(SELECTED)
                    );
                }
            }
            Ok(())
        }));
    }
    Ok(result)
}

// Absolute keys occur when the client stores .torrent files elsewhere.
// Never open a directory suggested by resume.dat. Resolve only below a
// user-selected directory, then require the original info hash.
fn find_torrent(
    snapshot: &mut Snapshot<'_>,
    profile: &Path,
    torrents: Option<&Path>,
    key: &Path,
    has_trackers: bool,
) -> Result<PathBuf> {
    let name = key
        .file_name()
        .and_then(|v| v.to_str())
        .context(crate::i18n::text(UNSAFE))?;
    check_name(name).map_err(|_| anyhow!(crate::i18n::text(UNSAFE)))?;
    ensure!(
        name.to_ascii_lowercase().ends_with(".torrent"),
        crate::i18n::text(MAGNET)
    );
    if key.is_absolute() {
        snapshot::path_syntax(key)?;
        if key.parent() != Some(profile) {
            if let Some(dir) = torrents {
                return Ok(dir.join(name));
            }
            // A copied profile may still name the former location. Only
            // use a local copy if resume.dat replaces its tracker list.
            ensure!(has_trackers, crate::i18n::text(EXTERNAL));
        }
    } else {
        ensure!(key.components().count() == 1, crate::i18n::text(UNSAFE));
    }
    let file = profile.join(name);
    if snapshot.probe(&file)?.is_some() {
        return Ok(file);
    }
    Ok(torrents.context(crate::i18n::text(EXTERNAL))?.join(name))
}

fn targets(mut source: PathBuf, info: &Info, resume: &Value<'_>) -> Result<PathBuf> {
    let mut seen = std::collections::HashSet::new();
    for target in list(resume, b"targets")? {
        let [id, name] = target.list().context(crate::i18n::text(INVALID))? else {
            anyhow::bail!(crate::i18n::text(INVALID));
        };
        let index = usize::try_from(id.int().context(crate::i18n::text(INVALID))?)
            .map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
        let file = info
            .files()
            .get(index)
            .context(crate::i18n::text(INVALID))?;
        ensure!(
            !file.padding && seen.insert(index),
            crate::i18n::text(INVALID)
        );
        let target = PathBuf::from(string(
            name.bytes().context(crate::i18n::text(INVALID))?,
            true,
        )?);
        if target.is_absolute() {
            snapshot::path_syntax(&target)?;
        } else {
            // Validate before join, which can normalize parent components
            // when the original path has a Windows verbatim prefix.
            ensure!(
                target.file_name().is_some()
                    && target
                        .components()
                        .all(|part| matches!(part, Component::Normal(_))),
                crate::i18n::text(UNSAFE)
            );
        }
        if info.is_multi() {
            let path = source.join(target);
            ensure!(!unfinished(&path), crate::i18n::text(PARTIAL));
            ensure!(
                path == source.join(file.path.join("/")),
                crate::i18n::text(RENAMED)
            );
        } else if target.is_absolute() {
            // A retargeted single file may be on a different local drive.
            source = target;
        } else if target != Path::new(&file.path.join("/")) {
            // Classic can repeat the original single-file name in targets
            // even when path is the actual renamed file.
            let root = source.parent().context(crate::i18n::text(UNSAFE))?;
            source = root.join(target);
        }
    }
    Ok(source)
}
