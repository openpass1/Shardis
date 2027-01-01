//! Snapshot closed clients' local state for review. The paths in resume
//! records are suggestions only. Never open payloads during discovery.
mod classic;
mod qbittorrent;
mod snapshot;

#[cfg(test)]
mod tests;

use std::{
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};

use anyhow::{Context, Result, anyhow, ensure};
use shardis_engine::{
    bencode::{Value, parse_resume},
    metainfo::{Info, TorrentFile},
    network::Scope,
    tracker,
};

use snapshot::{Snapshot, local};

const MAX_JOBS: usize = 10_000;
const LIMIT: &str = "Профиль слишком большой для импорта за один раз";
const INVALID: &str = "Повреждённая или неподдерживаемая запись профиля";
const TRACKERS: &str = "Не удалось восстановить список трекеров из профиля";
const HASH: &str = "Хеш метаданных не совпадает с записью профиля";
const SELECTED: &str = "Выбраны не все файлы. Нужна полная раздача";
const PARTIAL: &str = "Загрузка не завершена. Закончите её в исходном клиенте";
const RENAMED: &str = "Изменены пути отдельных файлов. Восстановите структуру раздачи";
const UNSAFE: &str = "Нужен локальный путь без ссылок и переходов к родительской папке";
const MAGNET: &str = "Нет метаданных. Сначала получите .torrent в исходном клиенте";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Client {
    Utorrent,
    Bittorrent,
    Qbittorrent,
}

#[derive(Clone)]
pub(super) struct Candidate {
    pub(super) name: String,
    pub(super) source: PathBuf,
    pub(super) metadata: Vec<u8>,
    pub(super) paused: bool,
    pub(super) issue: Option<String>,
}

impl Candidate {
    fn read(index: usize, load: impl FnOnce(&mut Self) -> Result<()>) -> Self {
        // Do not display raw resume keys: they may be magnet links with
        // private tracker URLs. A validated torrent supplies the visible name.
        let mut item = Self {
            name: crate::tr_format!("Раздача № {}", "Torrent #{}", index + 1),
            source: PathBuf::new(),
            metadata: Vec::new(),
            paused: true,
            issue: None,
        };
        if let Err(reason) = load(&mut item) {
            item.issue = Some(reason.to_string());
            item.metadata = Vec::new();
        }
        item
    }

    fn validate(&mut self, hash: &[u8]) -> Result<Info> {
        let file = TorrentFile::parse_for_session(&self.metadata, Scope::Public)
            .or_else(|_| TorrentFile::parse_for_session(&self.metadata, Scope::Loopback))
            .map_err(|_| {
                anyhow!(crate::i18n::text(
                    "Проверьте .torrent, кодировку имён и список трекеров"
                ))
            })?;
        let info = file.info;
        ensure!(
            !info.is_v2(),
            crate::i18n::text("Поддерживаются только раздачи v1")
        );
        ensure!(info.full_hash() == hash, crate::i18n::text(HASH));
        self.name = info.name().to_owned();
        Ok(info)
    }

    fn set_source(&mut self, path: PathBuf) -> Result<()> {
        local(&path)?;
        ensure!(path.file_name().is_some(), crate::i18n::text(UNSAFE));
        self.source = path;
        ensure!(!unfinished(&self.source), crate::i18n::text(PARTIAL));
        Ok(())
    }
}

// An explicit list is the current profile state, even when it is empty.
// The old .torrent may contain removed trackers or obsolete personal URLs.
// Copy only the original encoded info dictionary into the new envelope.
fn restore_trackers(metadata: &mut Vec<u8>, resume: &Value<'_>, classic: bool) -> Result<()> {
    let Some(source) = resume.get(b"trackers") else {
        return Ok(());
    };
    let mut tiers = Vec::new();
    let mut count = 0;
    let mut add = |tier: &mut Vec<u8>, bytes: &[u8]| -> Result<()> {
        count += 1;
        ensure!(
            count <= 32 && bytes.len() <= 2048,
            crate::i18n::text(TRACKERS)
        );
        let text = std::str::from_utf8(bytes).context(crate::i18n::text(TRACKERS))?;
        ensure!(
            !text.contains(char::is_whitespace),
            crate::i18n::text(TRACKERS)
        );
        let url = reqwest::Url::parse(text).context(crate::i18n::text(TRACKERS))?;
        tracker::validate_in(Scope::Public, &url)
            .or_else(|_| tracker::validate_in(Scope::Loopback, &url))
            .context(crate::i18n::text(TRACKERS))?;
        tier.extend(format!("{}:", bytes.len()).bytes());
        tier.extend_from_slice(bytes);
        Ok(())
    };
    // Classic may store tiers as strings, with blank lines separating
    // additional tiers. Reject mixed shapes instead of guessing order.
    let entries = if classic && source.bytes().is_some() {
        std::slice::from_ref(source)
    } else {
        source.list().context(crate::i18n::text(TRACKERS))?
    };
    let flat = classic && entries.first().is_some_and(|v| v.bytes().is_some());
    for entry in entries {
        let start = tiers.len();
        tiers.push(b'l');
        if flat {
            let text = std::str::from_utf8(entry.bytes().context(crate::i18n::text(TRACKERS))?)
                .context(crate::i18n::text(TRACKERS))?;
            let mut separator = false;
            for line in text.lines() {
                if line.trim().is_empty() {
                    separator = true;
                    continue;
                }
                if separator && tiers.len() > start + 1 {
                    tiers.extend_from_slice(b"el");
                }
                separator = false;
                for url in line.split_ascii_whitespace() {
                    add(&mut tiers, url.as_bytes())?;
                }
            }
        } else {
            for value in entry.list().context(crate::i18n::text(TRACKERS))? {
                add(
                    &mut tiers,
                    value.bytes().context(crate::i18n::text(TRACKERS))?,
                )?;
            }
        }
        if tiers.len() == start + 1 {
            tiers.pop();
        } else {
            tiers.push(b'e');
        }
    }

    // Reject malformed dictionaries and v2 layers before discarding fields.
    let fields = parse_resume(metadata).context(crate::i18n::text(INVALID))?;
    ensure!(
        fields.get(b"piece layers").is_none(),
        crate::i18n::text(INVALID)
    );
    let torrent =
        librqbit::torrent_from_bytes(metadata).map_err(|_| anyhow!(crate::i18n::text(INVALID)))?;
    let mut result = vec![b'd'];
    if !tiers.is_empty() {
        result.extend_from_slice(b"13:announce-listl");
        result.extend_from_slice(&tiers);
        result.push(b'e');
    }
    result.extend_from_slice(b"4:info");
    result.extend_from_slice(torrent.info.raw_bytes.as_ref());
    result.push(b'e');
    ensure!(
        result.len() <= TorrentFile::MAX_BYTES,
        crate::i18n::text(LIMIT)
    );
    *metadata = result;
    Ok(())
}

fn unfinished(path: &Path) -> bool {
    path.components().any(|part| {
        let value = part.as_os_str().to_string_lossy().to_ascii_lowercase();
        value == ".unwanted"
            || [".!ut", ".!bt", ".!qb", ".part"]
                .iter()
                .any(|suffix| value.ends_with(suffix))
    })
}

// UTF-8 is used by libtorrent. Older Classic profiles can store local
// Windows-1251 paths. Never transcode the actual info dictionary.
fn string(bytes: &[u8], classic: bool) -> Result<String> {
    ensure!(bytes.len() <= 32_767 * 4, crate::i18n::text(INVALID));
    if let Ok(value) = std::str::from_utf8(bytes) {
        return Ok(value.to_owned());
    }
    ensure!(classic, crate::i18n::text(INVALID));
    encoding_rs::WINDOWS_1251
        .decode_without_bom_handling_and_without_replacement(bytes)
        .map(|s| s.into_owned())
        .context(crate::i18n::text(INVALID))
}

fn list<'a, 'b>(dict: &'b Value<'a>, key: &[u8]) -> Result<&'b [Value<'a>]> {
    match dict.get(key) {
        Some(value) => value.list().context(crate::i18n::text(INVALID)),
        None => Ok(&[]),
    }
}

pub(super) fn default_dir(client: Client) -> Option<PathBuf> {
    let dir = match client {
        Client::Utorrent => dirs::config_dir()?.join("uTorrent"),
        Client::Bittorrent => dirs::config_dir()?.join("BitTorrent"),
        Client::Qbittorrent => dirs::data_local_dir()?.join("qBittorrent"),
    };
    Some(dir)
}

pub(super) fn scan_with_torrents(
    client: Client,
    profile: &Path,
    torrents: Option<&Path>,
    cancel: &AtomicBool,
) -> Result<Vec<Candidate>> {
    let mut snapshot = Snapshot::new(cancel);
    snapshot.running()?;
    snapshot.directory(profile)?;
    let result = match client {
        Client::Utorrent | Client::Bittorrent => {
            if let Some(dir) = torrents {
                snapshot.directory(dir)?;
            }
            classic::scan(&mut snapshot, profile, torrents)?
        }
        Client::Qbittorrent => qbittorrent::scan(&mut snapshot, profile)?,
    };
    snapshot.check()?;
    Ok(result)
}
