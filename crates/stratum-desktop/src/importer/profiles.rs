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
    bencode::Value,
    metainfo::{Info, TorrentFile},
    network::Scope,
};

use snapshot::{Snapshot, local};

const MAX_JOBS: usize = 10_000;
const LIMIT: &str = "Профиль слишком большой для импорта за один раз";
const INVALID: &str = "Повреждённая или неподдерживаемая запись профиля";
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
            name: format!("Раздача № {}", index + 1),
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
            .map_err(|_| anyhow!("Проверьте .torrent, кодировку имён и список трекеров"))?;
        let info = file.info;
        ensure!(!info.is_v2(), "Поддерживаются только раздачи v1");
        ensure!(info.full_hash() == hash, HASH);
        self.name = info.name().to_owned();
        Ok(info)
    }

    fn set_source(&mut self, path: PathBuf) -> Result<()> {
        local(&path)?;
        ensure!(path.file_name().is_some(), UNSAFE);
        self.source = path;
        ensure!(!unfinished(&self.source), PARTIAL);
        Ok(())
    }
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
    ensure!(bytes.len() <= 32_767 * 4, INVALID);
    if let Ok(value) = std::str::from_utf8(bytes) {
        return Ok(value.to_owned());
    }
    ensure!(classic, INVALID);
    encoding_rs::WINDOWS_1251
        .decode_without_bom_handling_and_without_replacement(bytes)
        .map(|s| s.into_owned())
        .context(INVALID)
}

fn list<'a, 'b>(dict: &'b Value<'a>, key: &[u8]) -> Result<&'b [Value<'a>]> {
    match dict.get(key) {
        Some(value) => value.list().context(INVALID),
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
