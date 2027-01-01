use std::{
    collections::HashSet,
    fmt, fs,
    io::{self, Read},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use librqbit::torrent_from_bytes;
#[cfg(test)]
use librqbit::{AddTorrent, AddTorrentOptions, AddTorrentResponse, Magnet, Session};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use sha2::{Digest, Sha256};
use shardis_engine::{
    metainfo::{Info, MAX_V1_PATH_COMPONENTS, TorrentFile, V1PathTooDeep},
    network::Scope,
    wire::V1GeometryError,
};
use stratum_core::Torrent;

mod original;

const MAX_META: u64 = 32 * 1024 * 1024;

pub enum Source {
    File(PathBuf),
    Magnet(String),
}

impl fmt::Debug for Source {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::File(_) => "File(…)",
            Self::Magnet(_) => "Magnet(…)",
        })
    }
}

/// A display-only tracker origin. Never store the announce URL in a UI row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrackerLabel(String);

impl TrackerLabel {
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.len() > 2048 || raw.chars().any(|c| c == '\\' || c.is_control()) {
            return None;
        }
        // URL parsing can silently repair an empty authority or decode escapes
        // in HTTP hosts. UDP hosts, by contrast, can contain opaque text.
        let (scheme, rest) = raw.split_once("://")?;
        let authority = rest.split(['/', '?', '#']).next()?.rsplit('@').next()?;
        if authority.is_empty() || authority.contains('%') || authority.ends_with(':') {
            return None;
        }
        let url = reqwest::Url::parse(raw).ok()?;
        let protocol = match url.scheme() {
            "http" => "HTTP",
            "https" => "HTTPS",
            "udp" => "UDP",
            _ => return None,
        };
        if !url.scheme().eq_ignore_ascii_case(scheme) || url.port_or_known_default()? == 0 {
            return None;
        }
        let host = url.host_str()?;
        let host = host.strip_suffix('.').unwrap_or(host);
        let bare = host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host);
        if bare.parse::<IpAddr>().is_err() && !valid_dns_name(host) {
            return None;
        }
        let host = host.to_ascii_lowercase();
        // Url::port omits the standard HTTP and HTTPS ports.
        Some(Self(match url.port() {
            Some(port) => format!("{protocol} · {host}:{port}"),
            None => format!("{protocol} · {host}"),
        }))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn valid_dns_name(host: &str) -> bool {
    host.len() <= 253
        && (host.contains('.') || host.eq_ignore_ascii_case("localhost"))
        && host
            .rsplit('.')
            .next()
            .is_some_and(|s| s.bytes().any(|b| b.is_ascii_alphabetic()))
        && host.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

#[derive(Debug)]
pub struct File {
    pub id: u32,
    pub name: String,
    pub size: u64,
}

/// Offsets in the original v1 byte stream, including padding entries.
/// A selection changes which pieces are needed, never these boundaries.
pub struct V1Layout {
    pub(crate) piece_length: u64,
    pub(crate) offsets: Vec<u64>,
}

pub struct Meta {
    pub v1_layout: Option<V1Layout>,
    pub key: String,
    pub name: String,
    pub files: Vec<File>,
    pub trackers: Vec<TrackerLabel>,
    pub multi: bool,
    pub private: bool,
}

impl fmt::Debug for Meta {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Meta")
            .field("files", &self.files.len())
            .field("trackers", &self.trackers.len())
            .field("private", &self.private)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Preview {
    pub meta: Arc<Meta>,
    pub selected: Vec<u32>,
    pub peers: Vec<SocketAddr>,
    pub(crate) direct: Vec<SocketAddr>,
    pub(crate) web_seeds: Vec<String>,
    pub(crate) bytes: Vec<u8>,
    pub(crate) hybrid_btih: Option<[u8; 20]>,
}

// The info hash does not cover the announce URL. Pin the original bytes
// in the durable queue without copying a passkey into SQLite.
pub(crate) fn metadata_digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Use the same safe label in logs and the UI if the cached file is gone.
pub fn fallback_name(t: &Torrent) -> &str {
    if t.original.is_some() {
        crate::i18n::text("Исходная раздача")
    } else if cache_binding(t).is_some_and(|binding| binding.digest.is_some()) {
        crate::i18n::text("Приватная раздача")
    } else {
        &t.key
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CacheBinding<'a> {
    pub btih: Option<&'a str>,
    digest: Option<&'a str>,
}

// The queue stores the full SHA-256 as its key. A hybrid's independent BTIH
// must remain recognizable even when the cached .torrent has disappeared.
pub(crate) fn cache_binding(t: &Torrent) -> Option<CacheBinding<'_>> {
    fn hex(s: &str, len: usize) -> bool {
        s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }

    let stem = Path::new(&t.source)
        .file_name()?
        .to_str()?
        .strip_prefix(&t.key)?
        .strip_prefix('.')?
        .strip_suffix(".torrent")?;
    let original = stem.strip_suffix(".original");
    if original.is_some() != t.original.is_some() {
        return None;
    }
    let private = original.or_else(|| stem.strip_suffix(".private"));
    let mut fields = private.unwrap_or(stem).split('.').peekable();
    let btih = if t.key.len() == 64 && hex(fields.peek()?, 40) {
        let hash = fields.next()?;
        if fields.next()? != "hybrid" {
            return None;
        }
        Some(hash)
    } else {
        None
    };
    let digest = if private.is_some() {
        Some(fields.next().filter(|s| hex(s, 64))?)
    } else {
        btih?;
        None
    };
    if let Some(source) = &t.original
        && (!matches!(t.key.len(), 40 | 64)
            || btih.is_some()
            || digest != Some(source.digest.as_str()))
    {
        return None;
    }
    // Only the canonical, non-zero suffixes generated by files::cache_path.
    if let Some(suffix) = fields.next() {
        let index = suffix.parse::<u16>().ok()?;
        if index == 0 || index.to_string() != suffix || fields.next().is_some() {
            return None;
        }
    }
    Some(CacheBinding { btih, digest })
}

fn read(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let mut bytes = vec![];
    fs::File::open(path)?
        .take(limit + 1)
        .read_to_end(&mut bytes)?;
    check_metadata_size(&bytes, limit)?;
    Ok(bytes)
}

pub(crate) fn check_metadata_size(bytes: &[u8], limit: u64) -> Result<()> {
    ensure!(
        bytes.len() as u64 <= limit,
        crate::tr_format!(
            "Размер файла .torrent превышает лимит выбранного движка ({} МиБ)",
            "The .torrent file exceeds the selected engine’s limit ({} MiB)",
            limit / (1024 * 1024)
        )
    );
    Ok(())
}

fn check_magnet_query(
    url: &str,
    allow_v2: bool,
    mut select: impl FnMut(std::ops::RangeInclusive<usize>),
) -> Result<()> {
    // librqbit expands each BEP 53 range into a Vec before looking up
    // metadata. Bound the aggregate allocation, including duplicate ranges.
    let parsed = reqwest::Url::parse(url)
        .map_err(|_| anyhow::anyhow!(crate::i18n::text("Некорректная magnet-ссылка")))?;
    let mut remaining = 65_536usize;
    for (key, value) in parsed.query_pairs() {
        // librqbit can ignore differently cased v2 topics and resolve only the BTIH.
        if !allow_v2
            && key.eq_ignore_ascii_case("xt")
            && value
                .get(..9)
                .is_some_and(|s| s.eq_ignore_ascii_case("urn:btmh:"))
        {
            bail!(crate::i18n::text("Для v2 откройте файл .torrent в Shardis"));
        }
        if !key.eq_ignore_ascii_case("so") {
            continue;
        }
        for selection in value.split(',').filter(|v| !v.is_empty()) {
            let (first, last) = selection.split_once('-').unwrap_or((selection, selection));
            let first = first
                .parse::<usize>()
                .context(crate::i18n::text("Неверный номер файла"))?;
            let last = last
                .parse::<usize>()
                .context(crate::i18n::text("Неверный номер файла"))?;
            let count = last
                .checked_sub(first)
                .and_then(|n| n.checked_add(1))
                .context(crate::i18n::text("Неверный диапазон файлов"))?;
            remaining = remaining
                .checked_sub(count)
                .context(crate::i18n::text("В magnet можно выбрать до 65 536 файлов"))?;
            select(first..=last);
        }
    }
    Ok(())
}

// The Shardis resolver returns the original info dictionary and peers.
// BEP 53 only controls the initial selection in the local preview.
pub(crate) fn shardis_magnet_files(url: &str) -> Result<Option<Vec<usize>>> {
    let mut ids = Vec::new();
    check_magnet_query(url, true, |range| ids.extend(range))?;
    Ok((!ids.is_empty()).then_some(ids))
}

#[cfg(test)]
fn parse_magnet(url: &str) -> Result<Magnet> {
    ensure!(
        url.starts_with("magnet:?") && url.len() <= 65536,
        crate::i18n::text("Нужна ссылка magnet:?xt=urn:btih:…")
    );
    check_magnet_query(url, false, |_| {})?;
    // librqbit includes the supplied base32 text in some parsing errors.
    let magnet = Magnet::parse(url)
        .map_err(|_| anyhow::anyhow!(crate::i18n::text("Некорректная magnet-ссылка или BTIH")))?;
    // A hybrid magnet also contains a usable BTIH. Reject it before the
    // metadata-only resolver could publish that hash for a v1 lookup.
    ensure!(
        magnet.as_id32().is_none(),
        crate::i18n::text("Для v2 откройте файл .torrent в Shardis")
    );
    Ok(magnet)
}

// Independent librqbit comparison for a test session with DHT disabled.
// No production metadata import uses list_only or initializes a session.
#[cfg(test)]
pub(crate) async fn inspect(
    session: Arc<Session>,
    source: Source,
    peers: Vec<SocketAddr>,
) -> Result<Preview> {
    match source {
        Source::File(path) => preview(read(&path, MAX_META)?, peers, None),
        Source::Magnet(url) => {
            let hash = parse_magnet(&url)?
                .as_id20()
                .context(crate::i18n::text("Нужен magnet с BTIH (v1)"))?;
            let opts = AddTorrentOptions {
                list_only: true,
                initial_peers: Some(peers),
                ..Default::default()
            };
            let response = tokio::time::timeout(
                std::time::Duration::from_secs(90),
                session.add_torrent(AddTorrent::from_url(url), Some(opts)),
            )
            .await
            .context(crate::i18n::text("Не удалось получить метаданные за 90 с"))??;
            let AddTorrentResponse::ListOnly(list) = response else {
                bail!(crate::i18n::text("Торрент уже добавлен"))
            };
            let result = preview(
                list.torrent_bytes.to_vec(),
                list.seen_peers,
                list.only_files,
            )?;
            ensure!(
                list.info_hash == hash && result.meta.key == hash.as_string(),
                crate::i18n::text("Метаданные не соответствуют magnet")
            );
            Ok(result)
        }
    }
}

pub(crate) fn inspect_file(path: &Path) -> Result<Preview> {
    preview(read(path, MAX_META)?, vec![], None)
}

pub(crate) fn inspect_shardis_file(path: &Path) -> Result<Preview> {
    let bytes = read(path, TorrentFile::MAX_BYTES as u64)?;
    shardis_preview(bytes, Vec::new(), None)
}

pub(crate) fn shardis_preview(
    bytes: Vec<u8>,
    peers: Vec<SocketAddr>,
    only: Option<Vec<usize>>,
) -> Result<Preview> {
    let torrent = parse_offline(&bytes, Admission::New)?;
    let meta = if torrent.info.is_v2() {
        Meta::from_v2(&torrent)?
    } else {
        Meta::parse_v1(&bytes, true, Admission::New)?
    };
    let mut preview = make_preview(meta, bytes, peers, only);
    if torrent.info.is_hybrid() {
        preview.hybrid_btih = Some(
            torrent
                .info
                .v1_hash()
                .context(crate::i18n::text("Нет хеша v1 у гибридной раздачи"))?,
        );
    }
    Ok(preview)
}

// The cache is not a trusted source by itself. Only a matching queue key
// permits paths admitted by an earlier release.
#[derive(Clone, Copy)]
pub(crate) enum Admission<'a> {
    New,
    Queued(&'a str),
}

impl Admission<'_> {
    pub(crate) fn parse(self, bytes: &[u8], scope: Scope) -> io::Result<TorrentFile> {
        match self {
            Self::New => TorrentFile::parse_for_session(bytes, scope),
            Self::Queued(key) => {
                let expected = data_encoding::HEXLOWER
                    .decode(key.as_bytes())
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            crate::i18n::text("Неверный хеш раздачи"),
                        )
                    })?;
                TorrentFile::parse_queued(bytes, scope, &expected)
            }
        }
    }
}

// Cached private torrents may belong to a loopback test session. This parse
// has no network side effects. The active Shardis session validates its own
// scope again before using any tracker, at preview time and on each start.
fn parse_offline(bytes: &[u8], admission: Admission<'_>) -> Result<TorrentFile> {
    admission
        .parse(bytes, Scope::Public)
        .or_else(|_| admission.parse(bytes, Scope::Loopback))
        .map_err(|error| {
            shardis_parse_error(
                error,
                crate::i18n::text(
                    "Для Shardis нужен корректный файл .torrent с разметкой v1, v2 или гибридной",
                ),
            )
        })
}

pub(crate) fn shardis_parse_error(error: std::io::Error, context: &'static str) -> anyhow::Error {
    // Keep diagnostics numeric. Never copy a path or a tracker URL from
    // untrusted metadata into a saved failure.
    if error.get_ref().is_some_and(|e| e.is::<V1PathTooDeep>()) {
        return path_depth_error();
    }
    match error
        .get_ref()
        .and_then(|e| e.downcast_ref::<V1GeometryError>())
    {
        Some(V1GeometryError::Empty) => {
            anyhow!(crate::i18n::text("Нет данных для загрузки в раздаче v1"))
        }
        Some(V1GeometryError::PieceSize(bytes)) => anyhow!(crate::tr_format!(
            "Размер части v1 — {bytes} байт. Shardis поддерживает части от 16 КиБ до 16 МиБ",
            "The v1 piece size is {bytes} bytes. Shardis supports pieces from 16 KiB to 16 MiB"
        )),
        Some(V1GeometryError::TooMany { count, limit }) => {
            anyhow!(crate::tr_format!(
                "Число частей v1 — {count}. Shardis поддерживает до {limit} частей",
                "The v1 piece count is {count}. Shardis supports up to {limit} pieces"
            ))
        }
        Some(V1GeometryError::HashCount { expected, supplied }) => {
            hash_count_error(*expected, *supplied as u64)
        }
        None => anyhow::Error::new(error).context(context),
    }
}

fn path_depth_error() -> anyhow::Error {
    anyhow!(crate::tr_format!(
        "Слишком глубокий путь в торренте v1. Допускается до {MAX_V1_PATH_COMPONENTS} элементов, включая имя файла",
        "The v1 torrent path is too deep. The limit is {MAX_V1_PATH_COMPONENTS} components, including the file name"
    ))
}

fn hash_count_error(expected: u64, supplied: u64) -> anyhow::Error {
    anyhow!(crate::tr_format!(
        "Количество хешей v1 не совпадает с размером раздачи. Ожидалось {expected}, получено {supplied}",
        "The v1 hash count does not match the torrent size. Expected {expected}, got {supplied}"
    ))
}

pub(crate) fn preview(
    bytes: Vec<u8>,
    peers: Vec<SocketAddr>,
    only: Option<Vec<usize>>,
) -> Result<Preview> {
    let meta = Meta::parse_v1(&bytes, false, Admission::New)?;
    Ok(make_preview(meta, bytes, peers, only))
}

fn make_preview(
    meta: Meta,
    bytes: Vec<u8>,
    peers: Vec<SocketAddr>,
    only: Option<Vec<usize>>,
) -> Preview {
    let only = only.map(|ids| ids.into_iter().collect::<HashSet<_>>());
    let selected = meta
        .files
        .iter()
        .filter(|f| {
            only.as_ref()
                .is_none_or(|ids| ids.contains(&(f.id as usize)))
        })
        .map(|f| f.id)
        .collect();
    Preview {
        meta: Arc::new(meta),
        bytes,
        peers,
        selected,
        direct: Vec::new(),
        web_seeds: Vec::new(),
        hybrid_btih: None,
    }
}

fn valid_part(part: &str) -> bool {
    let upper = part
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end()
        .to_ascii_uppercase();
    let reserved = matches!(
        upper.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) || ["COM", "LPT"].iter().any(|prefix| {
        upper
            .strip_prefix(prefix)
            .is_some_and(|s| s.chars().count() == 1 && "0123456789¹²³".contains(s))
    });
    !reserved
        && !part.is_empty()
        && !part.ends_with(['.', ' '])
        && !part
            .chars()
            .any(|c| c.is_control() || r#"<>:"/\|?*"#.contains(c))
}

// librqbit ignores unknown dictionary keys, including BEP 52 fields in a
// hybrid. Check only the relevant fields, skipping byte strings by length
// so tracker text, names and arbitrary piece hashes cannot match.
// The v1 backends also accept metadata larger than Shardis' parser limit.
fn check_v1_envelope(mut input: &[u8], admission: Admission<'_>) -> Result<()> {
    const INVALID: &str = "Некорректная структура файла .torrent";

    fn number(input: &mut &[u8], end: u8) -> Result<i64> {
        let n = input
            .iter()
            .take(21)
            .position(|&b| b == end)
            .context(crate::i18n::text(INVALID))?;
        let value = std::str::from_utf8(&input[..n])
            .ok()
            .and_then(|s| s.parse().ok())
            .context(crate::i18n::text(INVALID))?;
        *input = &input[n + 1..];
        Ok(value)
    }

    fn string<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
        ensure!(
            input.first().is_some_and(u8::is_ascii_digit),
            crate::i18n::text(INVALID)
        );
        let size = usize::try_from(number(input, b':')?).context(crate::i18n::text(INVALID))?;
        let (bytes, rest) = input
            .split_at_checked(size)
            .context(crate::i18n::text(INVALID))?;
        *input = rest;
        Ok(bytes)
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Field {
        Root,
        Info,
        Files,
        File,
        Path,
        Other,
    }

    fn value(input: &mut &[u8], depth: usize, field: Field, new: bool) -> Result<()> {
        ensure!(depth <= 64, crate::i18n::text(INVALID));
        let (&kind, rest) = input.split_first().context(crate::i18n::text(INVALID))?;
        match kind {
            b'd' | b'l' => {
                *input = rest;
                let mut saw_info = false;
                let mut components = 0;
                while !input.starts_with(b"e") {
                    if field == Field::Path && kind == b'l' {
                        components += 1;
                        if components > MAX_V1_PATH_COMPONENTS {
                            return Err(path_depth_error());
                        }
                    }
                    let key = if kind == b'd' {
                        string(input)?
                    } else {
                        &[][..]
                    };
                    // Bound both spellings before deserializing. libtorrent
                    // prefers path.utf-8, while librqbit reads path.
                    let child = match (field, kind, key) {
                        (Field::Root, b'd', b"info") => Field::Info,
                        (Field::Info, b'd', b"files") if new => Field::Files,
                        (Field::Files, b'l', _) => Field::File,
                        (Field::File, b'd', b"path" | b"path.utf-8") => Field::Path,
                        _ => Field::Other,
                    };
                    let child_info = child == Field::Info;
                    let info = field == Field::Info;
                    ensure!(!child_info || !saw_info, crate::i18n::text(INVALID));
                    saw_info |= child_info;
                    ensure!(
                        !(depth == 0 && key == b"piece layers"
                            || info
                                && matches!(key, b"meta version" | b"file tree" | b"piece layers")),
                        crate::i18n::text(
                            "Для v2 и гибридных раздач откройте файл .torrent в Shardis"
                        )
                    );
                    if info && matches!(key, b"piece length" | b"private") {
                        *input = input
                            .strip_prefix(b"i")
                            .context(crate::i18n::text(INVALID))?;
                        let n = number(input, b'e')?;
                        ensure!(
                            if key == b"private" {
                                matches!(n, 0 | 1)
                            } else {
                                n > 0 && u32::try_from(n).is_ok()
                            },
                            crate::i18n::text(INVALID)
                        );
                    } else {
                        value(input, depth + 1, child, new)?;
                    }
                }
                *input = &input[1..];
            }
            b'i' => {
                *input = rest;
                number(input, b'e')?;
            }
            _ => {
                string(input)?;
            }
        }
        Ok(())
    }

    ensure!(input.starts_with(b"d"), crate::i18n::text(INVALID));
    value(
        &mut input,
        0,
        Field::Root,
        matches!(admission, Admission::New),
    )?;
    ensure!(input.is_empty(), crate::i18n::text(INVALID));
    Ok(())
}

impl Meta {
    pub fn is_v2(&self) -> bool {
        self.key.len() == 64
    }

    pub fn folder_name(&self) -> String {
        if self.multi {
            return self.name.clone();
        }
        let stem = Path::new(&self.name)
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        if stem != self.name && valid_part(stem) {
            stem.to_owned()
        } else {
            format!("{} - файлы", self.name)
        }
    }

    fn from_v2(torrent: &TorrentFile) -> Result<Self> {
        let info = &torrent.info;
        ensure!(info.is_v2(), crate::i18n::text("Ожидались метаданные v2"));
        ensure!(
            valid_part(info.name()),
            crate::i18n::text("Недопустимое имя для Windows")
        );
        let mut files = Vec::new();
        for (index, file) in info.files().iter().enumerate() {
            if file.padding {
                continue;
            }
            ensure!(
                !file.path.is_empty() && file.path.iter().all(|part| valid_part(part)),
                crate::i18n::text("Недопустимый путь для Windows")
            );
            files.push(File {
                id: index.try_into()?,
                name: file.path.join("/"),
                size: file.len,
            });
        }
        let mut trackers = Vec::new();
        for endpoint in &torrent.trackers {
            if let Some(label) = TrackerLabel::parse(endpoint.as_str())
                && !trackers.contains(&label)
            {
                trackers.push(label);
            }
        }
        Ok(Self {
            v1_layout: None,
            key: data_encoding::HEXLOWER.encode(info.full_hash()),
            name: info.name().to_owned(),
            files,
            trackers,
            multi: info.is_multi(),
            private: info.is_private(),
        })
    }

    fn parse_v1(bytes: &[u8], allow_private: bool, admission: Admission<'_>) -> Result<Self> {
        ensure!(
            bytes.len() as u64 <= MAX_META,
            crate::i18n::text("Слишком большие метаданные")
        );
        check_v1_envelope(bytes, admission)?;
        let raw = torrent_from_bytes(bytes)
            .context(crate::i18n::text("Нужен файл .torrent с метаданными v1"))?;
        let key = raw.info_hash.as_string();
        if let Admission::Queued(expected) = admission {
            ensure!(key == expected, crate::i18n::text("Изменился хеш раздачи"));
        }
        // Check before librqbit sums file lengths and narrows the piece count
        // to u32. The bounded metadata buffer already limits the hash count.
        let data = &raw.info.data;
        let length = match (data.length, &data.files) {
            (Some(size), None) => size,
            (None, Some(files)) => files
                .iter()
                .try_fold(0u64, |sum, f| sum.checked_add(f.length))
                .context(crate::i18n::text("Слишком большой размер раздачи"))?,
            _ => bail!(crate::i18n::text("Неверная структура раздачи v1")),
        };
        let hashes: &[u8] = data.pieces.as_ref();
        let piece = u64::from(data.piece_length);
        ensure!(
            piece > 0 && length > 0,
            crate::i18n::text("Неверный размер раздачи v1")
        );
        let count = length.div_ceil(piece);
        ensure!(
            hashes.len().is_multiple_of(20),
            crate::i18n::text("Неполный хеш v1. Длина списка хешей должна быть кратна 20 байтам")
        );
        let supplied = (hashes.len() / 20) as u64;
        // librqbit 9.1 may append exactly one empty-piece SHA-1 at a boundary.
        let empty_tail = supplied.checked_sub(1) == Some(count)
            && length.is_multiple_of(piece)
            && hashes.ends_with(&Sha1::new().finish());
        ensure!(
            supplied == count || empty_tail,
            hash_count_error(count, supplied)
        );
        // librqbit numbers 16 KiB blocks in u32, restarting alignment on
        // each piece. The count bound above keeps the calculation in u64.
        const BLOCK: u64 = 16 * 1024;
        let last = length - (count - 1) * piece;
        let blocks = (count - 1) * piece.div_ceil(BLOCK) + last.div_ceil(BLOCK);
        ensure!(
            u32::try_from(blocks).is_ok(),
            crate::i18n::text("Слишком много блоков v1")
        );
        let mut trackers = Vec::new();
        for endpoint in raw.iter_announce() {
            if let Ok(text) = std::str::from_utf8(endpoint.as_ref())
                && let Some(label) = TrackerLabel::parse(text)
                && !trackers.contains(&label)
            {
                trackers.push(label);
                if trackers.len() == 32 {
                    break;
                }
            }
        }
        let info = raw.info.data.validate()?;
        let private = info.info().private;
        ensure!(
            !private || allow_private,
            crate::i18n::text("Для приватной раздачи откройте файл .torrent в движке Shardis")
        );
        let name = info
            .name()
            .context(crate::i18n::text("Нет имени раздачи"))?
            .into_owned();
        ensure!(
            valid_part(&name),
            crate::i18n::text("Недопустимое имя для Windows")
        );
        let mut files = vec![];
        let mut paths = HashSet::new();
        let mut offsets = Vec::new();
        for (i, item) in info.iter_file_details_ext().enumerate() {
            offsets.push(item.offset);
            let file = item.details;
            if file.attrs().padding {
                continue;
            }
            ensure!(
                !file.attrs().symlink && file.symlink_path.is_none(),
                crate::i18n::text("Ссылки на файлы запрещены")
            );
            ensure!(
                file.filename.iter_components().all(|s| valid_part(&s)),
                crate::i18n::text("Недопустимый путь для Windows")
            );
            let name = file.filename.to_vec().join("/");
            ensure!(
                paths.insert(name.to_uppercase()),
                crate::i18n::text("Совпадают имена файлов")
            );
            files.push(File {
                id: i.try_into()?,
                name,
                size: file.len,
            });
        }
        ensure!(!files.is_empty(), crate::i18n::text("Пустая раздача"));
        Ok(Self {
            v1_layout: Some(V1Layout {
                piece_length: piece,
                offsets,
            }),
            key,
            name,
            files,
            trackers,
            multi: info.info().files.is_some(),
            private,
        })
    }

    pub fn load(t: &Torrent) -> Result<(Self, Vec<u8>)> {
        let (meta, bytes, _) = Self::load_checked(t)?;
        Ok((meta, bytes))
    }

    // Keep the authenticated v2 piece layers available to the disk auditor
    // without re-reading the path or re-parsing the file tree.
    pub(crate) fn load_checked(t: &Torrent) -> Result<(Self, Vec<u8>, Option<Info>)> {
        let bytes = read(Path::new(&t.source), MAX_META)?;
        let binding = cache_binding(t);
        let digest = binding.and_then(|b| b.digest);
        ensure!(
            t.original.is_none() || digest.is_some(),
            crate::i18n::text("Не подтверждены метаданные исходной раздачи")
        );
        if let Some(expected) = digest {
            ensure!(
                metadata_digest(&bytes) == expected,
                if t.original.is_some() {
                    crate::i18n::text("Изменились метаданные исходной раздачи")
                } else {
                    crate::i18n::text("Изменились метаданные приватной раздачи")
                }
            );
        }
        let (meta, info) = if t.key.len() == 64 {
            let torrent = parse_offline(&bytes, Admission::Queued(&t.key))?;
            let saved = binding.and_then(|b| b.btih);
            ensure!(
                torrent.info.is_hybrid() == saved.is_some()
                    && torrent
                        .info
                        .v1_hash()
                        .map(|hash| data_encoding::HEXLOWER.encode(&hash))
                        .as_deref()
                        == saved,
                crate::i18n::text("Не совпадает хеш v1 гибридной раздачи")
            );
            (Self::from_v2(&torrent)?, Some(torrent.info))
        } else {
            (
                Self::parse_v1(&bytes, digest.is_some(), Admission::Queued(&t.key))?,
                None,
            )
        };
        // An original pins the full .torrent whether public or private.
        ensure!(
            t.original.is_some() || meta.private == digest.is_some(),
            crate::i18n::text("Изменился тип раздачи")
        );
        ensure!(
            meta.key == t.key,
            crate::i18n::text("Изменился хеш раздачи")
        );
        if meta.is_v2() {
            ensure!(
                t.files.windows(2).all(|pair| pair[0] < pair[1])
                    && meta.selected_size(&t.files) > 0
                    && t.files
                        .iter()
                        .all(|id| meta.files.binary_search_by_key(id, |f| f.id).is_ok()),
                crate::i18n::text("Неверные индексы файлов v2")
            );
        }
        Ok((meta, bytes, info))
    }

    /// Full payload and selected payload. Padding has already been removed
    /// from both v1 and v2 file lists, leaving gaps in the original IDs.
    pub fn payload_sizes(&self, files: &[u32]) -> (u64, u64) {
        let (mut total, mut selected) = (0, 0);
        for file in &self.files {
            total += file.size;
            if files.is_empty() || files.binary_search(&file.id).is_ok() {
                selected += file.size;
            }
        }
        (total, selected)
    }

    pub fn selected_size(&self, files: &[u32]) -> u64 {
        self.payload_sizes(files).1
    }

    pub fn magnet(&self) -> String {
        if self.private {
            return String::new();
        }
        let topic = if self.is_v2() { "btmh:1220" } else { "btih:" };
        let mut uri = reqwest::Url::parse(&format!("magnet:?xt=urn:{topic}{}", self.key))
            .expect("validated torrent hash");
        uri.query_pairs_mut().append_pair("dn", &self.name);
        uri.to_string()
    }

    pub fn magnet_for(&self, torrent: &Torrent) -> String {
        let mut uri = self.magnet();
        if !uri.is_empty()
            && self.is_v2()
            && let Some(alias) = cache_binding(torrent).and_then(|b| b.btih)
        {
            uri.push_str("&xt=urn:btih:");
            uri.push_str(alias);
        }
        uri
    }
}

#[test]
fn v1_hash_count_diagnostics_do_not_include_the_torrent_name() {
    let raw = b"d4:infod6:lengthi16385e4:name6:secret12:piece lengthi16384e6:pieces20:12345678901234567890ee";
    let saved = preview(raw.to_vec(), vec![], None).err().unwrap();
    let added = parse_offline(raw, Admission::New).err().unwrap();
    let message = format!("{saved:#}");
    assert_eq!(format!("{added:#}"), message);
    assert!(message.contains("Ожидалось 2, получено 1"));
    assert!(!message.contains("secret"));
}

#[test]
fn tracker_labels_keep_only_protocol_host_and_non_default_port() {
    for (url, label) in [
        (
            "https://user:pass@Tracker.Example:443/path?key=test#note",
            "HTTPS · tracker.example",
        ),
        (
            "http://tracker.example:80/announce",
            "HTTP · tracker.example",
        ),
        ("http://127.0.0.1:8080/a", "HTTP · 127.0.0.1:8080"),
        ("https://[2001:db8::1]:9443/a", "HTTPS · [2001:db8::1]:9443"),
        (
            "udp://Tracker.Example:6969/announce",
            "UDP · tracker.example:6969",
        ),
    ] {
        assert_eq!(TrackerLabel::parse(url).unwrap().as_str(), label);
    }
}

#[test]
fn tracker_labels_reject_opaque_and_malformed_hosts() {
    for url in [
        "other://tracker.example/announce",
        "https:///tracker.example/announce",
        "https://tracker.example&key=test/announce",
        "udp://tracker.example%3Fkey=test:80/announce",
        "udp://tracker.example%2Ftest:80/announce",
        "udp://test%40tracker.example:80/announce",
        "udp://tracker.example/announce",
        "https://tracker.example:0/announce",
        "https://tracker.\nexample/announce",
        "https://tracker..example/announce",
        "https://-tracker.example/announce",
        "https://tracker-.example/announce",
        "https://tracker_example.org/announce",
        "udp://999.999.999.999:80/announce",
    ] {
        assert!(TrackerLabel::parse(url).is_none());
    }
    let long = format!("https://{}.example/announce", "a".repeat(64));
    assert!(TrackerLabel::parse(&long).is_none());
}

#[test]
fn preview_redacts_tracker_labels_and_keeps_original_metadata() -> Result<()> {
    let urls = [
        "https://tracker.example/announce?key=marker",
        "https://tracker.example/marker",
        "udp://tracker.example%2Fmarker:6969/announce",
    ];
    let mut raw = String::from("d13:announce-listll");
    for url in urls {
        raw.push_str(&format!("{}:{url}", url.len()));
    }
    raw.push_str(
        "ee4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890ee",
    );
    let p = preview(raw.as_bytes().to_vec(), vec![], None)?;
    assert_eq!(p.bytes, raw.as_bytes());
    assert_eq!(p.meta.trackers.len(), 1);
    assert_eq!(p.meta.trackers[0].as_str(), "HTTPS · tracker.example");
    assert!(!format!("{:?}", p.meta).contains("marker"));
    assert!(!p.meta.magnet().contains("marker"));
    Ok(())
}

#[test]
fn magnet_diagnostics_never_echo_an_invalid_btih_or_tracker() {
    let invalid = "z".repeat(32);
    let uri = format!("magnet:?xt=urn:btih:{invalid}&tr=https://tracker.example/marker");
    let error = parse_magnet(&uri).err().unwrap();
    assert_eq!(format!("{error:#}"), "Некорректная magnet-ссылка или BTIH");
    let debug = format!("{:?}", Source::Magnet(uri));
    assert!(!debug.contains(&invalid));
    assert!(!debug.contains("marker"));
}

#[test]
fn magnet_file_selection_is_bounded_before_expansion() {
    let base = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
    let parsed = parse_magnet(&format!("{base}&so=2,5-7&%73o=9")).unwrap();
    assert_eq!(parsed.get_select_only().unwrap(), [2, 5, 6, 7, 9]);
    for suffix in ["so=0-65536", "so=0-32767&%73o=0%2D32768", "so=5-1"] {
        assert!(parse_magnet(&format!("{base}&{suffix}")).is_err());
    }
    assert!(parse_magnet(&format!("{base}&so=0-{}", usize::MAX)).is_err());
}

#[test]
fn shardis_magnet_selection_uses_original_ids_including_padding_gaps() -> Result<()> {
    let base = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
    let bytes = concat!(
        "d4:infod5:filesl",
        "d6:lengthi1e4:pathl1:aee",
        "d4:attr1:p6:lengthi1e4:pathl3:padee",
        "d6:lengthi1e4:pathl1:bee",
        "e4:name4:demo12:piece lengthi16384e6:pieces20:12345678901234567890ee",
    );
    let selected = |suffix: &str| -> Result<_> {
        let ids = shardis_magnet_files(&format!("{base}{suffix}"))?;
        Ok(preview(bytes.as_bytes().to_vec(), vec![], ids)?.selected)
    };
    let meta = preview(bytes.as_bytes().to_vec(), vec![], None)?.meta;
    assert_eq!(meta.payload_sizes(&[]), (2, 2));
    assert_eq!(meta.payload_sizes(&[2]), (2, 1));
    assert_eq!(selected("")?, [0, 2]);
    assert_eq!(selected("&%73o=1%2D2&SO=2,4")?, [2]);
    assert_eq!(selected("&so=0,0&so=2")?, [0, 2]);
    assert!(selected("&so=1,7").unwrap().is_empty());
    assert!(selected("&so=0-32767&%73o=0-32768").is_err());
    assert!(selected("&so=2-1").is_err());
    assert!(selected(&format!("&so=0-{}", usize::MAX)).is_err());
    Ok(())
}

#[test]
fn shardis_file_limit_is_reported_before_decoding() -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("large.torrent");
    let file = fs::File::create(&path)?;
    file.set_len(TorrentFile::MAX_BYTES as u64 + 1)?;
    drop(file);
    let error = inspect_shardis_file(&path)
        .err()
        .expect("oversized file accepted");
    assert!(error.to_string().contains("2 МиБ"));
    assert_eq!(read(&path, MAX_META)?.len(), TorrentFile::MAX_BYTES + 1);
    Ok(())
}

#[test]
fn flat_v1_paths_are_bounded_before_preview_for_all_engines() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("test.torrent");
    for (count, attr) in [(100, ""), (101, ""), (101, "4:attr1:p")] {
        let parts = "1:x".repeat(count);
        let data = format!(
            "d4:infod5:filesld6:lengthi1e4:pathl2:okeed{attr}6:lengthi1e4:pathl{parts}eee4:name4:demo12:piece lengthi16384e6:pieces20:12345678901234567890ee"
        );
        fs::write(&path, data)?;
        for preview in [inspect_file(&path), inspect_shardis_file(&path)] {
            if count == 100 {
                assert_eq!(preview?.meta.files[1].name.split('/').count(), 100);
            } else {
                let error = preview.err().expect("overlong path accepted").to_string();
                assert!(error.contains("100"), "{error}");
            }
        }
    }
    // librqbit ignores path.utf-8, but the libtorrent adapter may use it.
    // A field with that name outside info.files must not affect admission.
    let alias = format!("10:path.utf-8l{}e", "1:y".repeat(101));
    let info = "d5:filesld6:lengthi1e4:pathl2:okeee4:name4:demo12:piece lengthi16384e6:pieces20:12345678901234567890e";
    let outside = format!("d4:info{info}{alias}e");
    assert!(Meta::parse_v1(outside.as_bytes(), false, Admission::New).is_ok());
    let inside = format!(
        "d4:info{}e",
        info.replace("2:oke", &format!("2:oke{alias}"))
    );
    let error = Meta::parse_v1(inside.as_bytes(), false, Admission::New)
        .err()
        .unwrap();
    assert!(error.to_string().contains("100"), "{error}");
    Ok(())
}

#[test]
fn windows_paths_are_restricted_before_disk_access() {
    for s in [
        "",
        ".",
        "..",
        "aux",
        "NUL.txt",
        "a:b",
        "C:\\temp",
        "LPT¹.dat",
        "dir/file",
        "trailing.",
    ] {
        assert!(!valid_part(s), "{s}");
    }
    assert!(valid_part("Тест 01.iso"));
}
