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
pub(super) use snapshot::{check_source, present};

const MAX_JOBS: usize = 10_000;
const LIMIT: &str = "Профиль слишком большой для импорта за один раз";
const INVALID: &str = "Повреждённая или неподдерживаемая запись профиля";
const TRACKERS: &str = "Не удалось восстановить список трекеров из профиля";
const PRIVATE_TRACKERS: &str = "Приватная раздача. Проверьте трекеры в исходном клиенте";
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

// Check raw delimiters before Url::parse can repair them. Validate host,
// port and query syntax locally, without resolving names or logging input.
fn tracker_url(bytes: &[u8]) -> Option<reqwest::Url> {
    if bytes.len() > 2048 {
        return None;
    }
    let text = std::str::from_utf8(bytes).ok()?;
    let (_, rest) = text.split_once(':')?;
    let address = rest.strip_prefix("//")?;
    let authority = address.split(['/', '?', '#']).next()?;
    if authority.is_empty()
        || authority.contains('@')
        || authority.ends_with(':')
        || text
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || c == '\\')
    {
        return None;
    }
    let url = reqwest::Url::parse(text).ok()?;
    tracker::validate_in(Scope::Public, &url)
        .or_else(|_| tracker::validate_in(Scope::Loopback, &url))
        .ok()?;
    Some(url)
}

// Some Classic versions nest groups inside a tier. The resume decoder
// bounds nesting depth. Only public Classic profiles admit mixed nesting.
fn tracker_group(
    group: &[Value<'_>],
    strict: Option<&'static str>,
    add: &mut impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    if let Some(message) = strict {
        ensure!(!group.is_empty(), message);
    }
    for value in group {
        match value {
            Value::Bytes(bytes) => add(bytes)?,
            Value::List(items) if strict.is_none() => tracker_group(items, strict, add)?,
            _ => {
                if let Some(message) = strict {
                    anyhow::bail!(message);
                }
            }
        }
    }
    Ok(())
}

// Classic mixes individual URLs, groups and pasted text in the same list.
// Each outer item starts a tier. Older multiline values separate tiers by
// blank lines. Split bytes first so one bad encoding cannot hide other URLs.
// libtorrent always writes lists of tiers. Keep its structure strict for
// qBittorrent. In either format only public URLs are optional hints.
fn tracker_tiers(source: &Value<'_>, classic: bool, private: bool) -> Result<Vec<u8>> {
    let flexible = classic && !private;
    let message = if private {
        crate::i18n::text(PRIVATE_TRACKERS)
    } else {
        crate::i18n::text(TRACKERS)
    };
    let entries = if classic && source.list().is_none() {
        std::slice::from_ref(source)
    } else {
        source.list().context(message)?
    };
    let mut tiers = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut count = 0;
    let mut add = |bytes: &[u8], new_tier: &mut bool| -> Result<()> {
        if count == 32 {
            ensure!(!private, message);
            return Ok(());
        }
        let Some(url) = tracker_url(bytes) else {
            ensure!(!private, message);
            return Ok(());
        };
        if !private && !seen.insert(url) {
            return Ok(());
        }
        // Open a tier only after accepting its first URL.
        if *new_tier {
            if !tiers.is_empty() {
                tiers.push(b'e');
            }
            tiers.push(b'l');
            *new_tier = false;
        }
        count += 1;
        tiers.extend(format!("{}:", bytes.len()).bytes());
        tiers.extend_from_slice(bytes);
        Ok(())
    };
    for entry in entries {
        let mut new_tier = true;
        if let Some(text) = entry.bytes().filter(|_| classic) {
            for line in text.split(|&b| b == b'\n') {
                let line = line.trim_ascii();
                if line.is_empty() {
                    new_tier = true;
                    continue;
                }
                if !private && line.starts_with(b"#") {
                    continue;
                }
                let parts = line.split(u8::is_ascii_whitespace);
                for url in parts.filter(|s| !s.is_empty()) {
                    add(url, &mut new_tier)?;
                }
            }
        } else if let Some(group) = entry.list() {
            // libtorrent writes empty lists to fill gaps in tier indices.
            if !classic && group.is_empty() {
                continue;
            }
            tracker_group(group, (!flexible).then_some(message), &mut |bytes| {
                add(bytes, &mut new_tier)
            })?;
        } else {
            ensure!(flexible, message);
        }
    }
    if !tiers.is_empty() {
        tiers.push(b'e');
    }
    ensure!(!private || !tiers.is_empty(), message);
    Ok(tiers)
}

// An explicit list is the current profile state, even when it is empty.
// The old .torrent may contain removed trackers or obsolete personal URLs.
// Copy only the original encoded info dictionary into the new envelope.
fn restore_trackers(metadata: &mut Vec<u8>, resume: &Value<'_>, classic: bool) -> Result<()> {
    let Some(source) = resume.get(b"trackers") else {
        return Ok(());
    };
    // Privacy comes from the original info dictionary. Candidate::validate
    // still checks the exact info hash and the complete session policy.
    let fields = parse_resume(metadata).context(crate::i18n::text(INVALID))?;
    ensure!(
        fields.get(b"piece layers").is_none(),
        crate::i18n::text(INVALID)
    );
    let info = fields.get(b"info").context(crate::i18n::text(INVALID))?;
    let private = match info.get(b"private") {
        None | Some(Value::Int(0)) => false,
        Some(Value::Int(1)) => true,
        _ => anyhow::bail!(crate::i18n::text(INVALID)),
    };
    let tiers = tracker_tiers(source, classic, private)?;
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
