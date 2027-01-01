//! Verified v1 and BEP 52 metadata. This module never opens files. The caller must
//! still verify the chosen directory, file identities and overwrite consent.

mod hybrid;
mod torrent;
pub(crate) mod v2;
pub use torrent::TorrentFile;
pub(crate) use v2::{LayerPlan, V2File, V2Pieces};

use std::{io, str};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

use crate::{
    bencode::{self, Value},
    network::Scope,
    wire::{V1, validate_v1_geometry},
};

/// Same bound as libtorrent 2.1. A v1 path is a flat list, so bencode's
/// nesting limit does not bound its length. Count the filename, not the root.
pub const MAX_V1_PATH_COMPONENTS: usize = 100;

#[derive(Debug, thiserror::Error)]
#[error("v1 file path exceeds {MAX_V1_PATH_COMPONENTS} components")]
pub struct V1PathTooDeep;

// Check the flat v1 list in both v1 and hybrid metadata before allocating
// the owned paths. The v2 tree itself is bounded by the bencode depth.
fn check_new_paths(info: &Value<'_>) -> io::Result<()> {
    if let Some(files) = info.get(b"files").and_then(Value::list) {
        for file in files {
            if let Some(path) = file.get(b"path").and_then(Value::list)
                && path.len() > MAX_V1_PATH_COMPONENTS
            {
                return Err(io::Error::new(io::ErrorKind::InvalidData, V1PathTooDeep));
            }
        }
    }
    Ok(())
}

/// An entry in piece address order. For multi-file torrents, `path` is
/// relative to the torrent root. For a single file it contains its name.
#[derive(Debug, Eq, PartialEq)]
pub struct FileSpec {
    pub len: u64,
    pub path: Vec<String>,
    /// Never materialize or select padding. Pure v2 gaps have no path.
    pub padding: bool,
}

#[derive(Debug)]
enum Digests {
    V1 {
        hash: [u8; 20],
        pieces: Vec<[u8; 20]>,
    },
    V2 {
        hash: [u8; 32],
        pieces: V2Pieces,
    },
}

#[derive(Debug)]
pub struct Info {
    digests: Digests,
    public_v1: Option<crate::metadata::PublicInfo>,
    private_scope: Option<Scope>,
    multi: bool,
    name: String,
    files: Vec<FileSpec>,
    length: u64,
    payload_length: u64,
    piece_size: u32,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl Info {
    /// `raw` is the complete, original bencoded info dictionary. Hash these
    /// exact bytes before interpreting fields, including any unknown keys.
    pub fn parse(expected: [u8; 20], raw: &[u8]) -> io::Result<Self> {
        if raw.len() > bencode::MAX_BYTES {
            return Err(invalid("metadata exceeds 2 MiB"));
        }
        if digest(&SHA1_FOR_LEGACY_USE_ONLY, raw).as_ref() != expected {
            return Err(invalid("metadata does not match the requested info hash"));
        }
        let info = bencode::parse(raw)?;
        check_new_paths(&info)?;
        Self::parse_v1(expected, &info, None)
    }

    fn parse_v1(expected: [u8; 20], info: &Value<'_>, session: Option<Scope>) -> io::Result<Self> {
        let private_scope = private_scope(info, session)?;
        if info.get(b"meta version").is_some()
            || info.get(b"file tree").is_some()
            || info.get(b"piece layers").is_some()
        {
            return Err(invalid("v2 and hybrid torrents require a torrent session"));
        }

        let name = component(field(info, b"name", b"name.utf-8")?)?;
        let (files, length) = v1_layout(info, &name)?;
        let piece_size = piece_size(info)?;
        let hashes = v1_hashes(info)?;
        // librqbit 9.1 may append SHA1("") at an exact piece boundary.
        // Keep the original info hash, but expose only real pieces. Never
        // apply this compatibility rule to the v1 proof of a hybrid.
        let size = u64::from(piece_size);
        let hashes = match hashes.split_last() {
            Some((last, real))
                if size != 0
                    && length.is_multiple_of(size)
                    && length / size == real.len() as u64
                    && last == digest(&SHA1_FOR_LEGACY_USE_ONLY, b"").as_ref() =>
            {
                real
            }
            _ => hashes,
        };
        // Check the same piece size, count and total as the wire engine
        // before copying any hashes or returning paths to the caller.
        validate_v1_geometry(length, piece_size, hashes.len())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Ok(Self {
            digests: Digests::V1 {
                hash: expected,
                pieces: hashes.to_vec(),
            },
            public_v1: None,
            private_scope,
            multi: info.get(b"files").is_some(),
            name,
            files,
            length,
            payload_length: length,
            piece_size,
        })
    }

    pub fn torrent(&self) -> io::Result<V1<'_>> {
        let mut meta = match &self.digests {
            Digests::V1 { hash, pieces } => V1::new(*hash, self.length, self.piece_size, pieces)?,
            Digests::V2 { hash, pieces } => {
                V1::from_v2(*hash, self.length, self.piece_size, pieces)?
            }
        };
        meta.private_scope = self.private_scope;
        if !self.is_private() {
            meta.web_info = Some(self);
        }
        Ok(meta)
    }

    /// Opt in to BEP 9 on a complete public v1 seed. Only session-aware
    /// parsing of an original torrent file retains the authenticated info
    /// dictionary. Hand-built swarms, private, v2 and hybrid torrents never
    /// advertise metadata through this path.
    pub fn torrent_with_metadata(&self) -> io::Result<V1<'_>> {
        let mut meta = self.torrent()?;
        if !self.is_private() && !self.is_v2() {
            meta.public_v1 = self.public_v1.as_ref();
        }
        Ok(meta)
    }

    pub fn is_private(&self) -> bool {
        self.private_scope.is_some()
    }

    /// The full info hash, including all 32 bytes for BEP 52 identities.
    pub fn full_hash(&self) -> &[u8] {
        match &self.digests {
            Digests::V1 { hash, .. } => hash,
            Digests::V2 { hash, .. } => hash,
        }
    }

    pub fn is_v2(&self) -> bool {
        matches!(self.digests, Digests::V2 { .. })
    }

    /// SHA-1 over the original info dictionary for v1 and hybrid torrents.
    pub fn v1_hash(&self) -> Option<[u8; 20]> {
        match &self.digests {
            Digests::V1 { hash, .. } => Some(*hash),
            Digests::V2 { pieces, .. } => pieces.v1_hash(),
        }
    }

    pub fn is_hybrid(&self) -> bool {
        self.is_v2() && self.v1_hash().is_some()
    }

    pub fn is_multi(&self) -> bool {
        self.multi
    }

    pub fn piece_size(&self) -> u32 {
        self.piece_size
    }

    /// Verify a complete piece. A short v2 file tail excludes alignment gaps.
    pub fn check_piece(&self, index: u32, bytes: &[u8]) -> bool {
        match &self.digests {
            Digests::V2 { pieces, .. } => pieces.matches(index, bytes),
            Digests::V1 { pieces, .. } => {
                let Some(hash) = pieces.get(index as usize) else {
                    return false;
                };
                let size = u64::from(self.piece_size);
                bytes.len() as u64 == size.min(self.length - u64::from(index) * size)
                    && digest(&SHA1_FOR_LEGACY_USE_ONLY, bytes).as_ref() == hash
            }
        }
    }

    /// V1 byte-stream length or the sum of actual file lengths in v2.
    pub fn payload_length(&self) -> u64 {
        self.payload_length
    }

    /// Address space including alignment gaps and any declared final v1 pad.
    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn files(&self) -> &[FileSpec] {
        &self.files
    }
}

fn v1_layout(info: &Value<'_>, name: &str) -> io::Result<(Vec<FileSpec>, u64)> {
    let padding = attributes(info)?;
    let files = match (info.get(b"length"), info.get(b"files")) {
        (Some(_), None) => vec![FileSpec {
            len: file_length(info)?,
            path: vec![name.to_owned()],
            padding,
        }],
        (None, Some(entries)) if !padding => {
            let entries = entries.list().ok_or_else(|| invalid("invalid file list"))?;
            let mut files = Vec::with_capacity(entries.len());
            for entry in entries {
                let path = field(entry, b"path", b"path.utf-8")?
                    .list()
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| invalid("missing file path"))?;
                files.push(FileSpec {
                    len: file_length(entry)?,
                    path: path.iter().map(component).collect::<io::Result<_>>()?,
                    padding: attributes(entry)?,
                });
            }
            check_paths(name, &files)?;
            files
        }
        _ => return Err(invalid("expected either a length or a file list")),
    };
    if !files.iter().any(|f| !f.padding && f.len > 0) {
        return Err(invalid("no nonempty data files"));
    }
    let length = files.iter().try_fold(0u64, |sum, f| {
        sum.checked_add(f.len)
            .ok_or_else(|| invalid("file length overflow"))
    })?;
    Ok((files, length))
}

fn v1_hashes<'a>(info: &Value<'a>) -> io::Result<&'a [[u8; 20]]> {
    let (hashes, tail) = info
        .get(b"pieces")
        .and_then(Value::bytes)
        .ok_or_else(|| invalid("invalid piece hashes"))?
        .as_chunks::<20>();
    if !tail.is_empty() {
        return Err(invalid("truncated piece hash"));
    }
    Ok(hashes)
}

fn private_scope(info: &Value<'_>, session: Option<Scope>) -> io::Result<Option<Scope>> {
    match info.get(b"private") {
        None | Some(Value::Int(0)) => Ok(None),
        Some(Value::Int(1)) => session
            .map(Some)
            .ok_or_else(|| invalid("private torrents require a tracker-only session")),
        Some(_) => Err(invalid("invalid private flag")),
    }
}

fn piece_size(info: &Value<'_>) -> io::Result<u32> {
    info.get(b"piece length")
        .and_then(Value::int)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| invalid("missing or invalid piece length"))
}

fn file_length(entry: &Value<'_>) -> io::Result<u64> {
    entry
        .get(b"length")
        .and_then(Value::int)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| invalid("missing or invalid file length"))
}

fn attributes(entry: &Value<'_>) -> io::Result<bool> {
    if entry.get(b"pieces root").is_some() {
        return Err(invalid("v2 file entries are unsupported"));
    }
    padding_attribute(entry)
}

fn padding_attribute(entry: &Value<'_>) -> io::Result<bool> {
    let attr = match entry.get(b"attr") {
        None => &[][..],
        Some(value) => value
            .bytes()
            .ok_or_else(|| invalid("invalid file attributes"))?,
    };
    if attr.contains(&b'l')
        || entry.get(b"symlink path").is_some()
        || entry.get(b"symlink path.utf-8").is_some()
    {
        return Err(invalid("symbolic links are unsupported"));
    }
    Ok(attr.contains(&b'p'))
}

// Legacy alternate names must agree with the UTF-8 fields we actually use.
fn field<'a, 'b>(entry: &'b Value<'a>, key: &[u8], alternate: &[u8]) -> io::Result<&'b Value<'a>> {
    let value = entry
        .get(key)
        .ok_or_else(|| invalid("missing name or path"))?;
    if entry.get(alternate).is_some_and(|alias| alias != value) {
        return Err(invalid("conflicting names or paths"));
    }
    Ok(value)
}

fn component(value: &Value<'_>) -> io::Result<String> {
    let part = value
        .bytes()
        .and_then(|b| str::from_utf8(b).ok())
        .ok_or_else(|| invalid("expected a UTF-8 path component"))?;
    check_name(part)?;
    Ok(part.to_owned())
}

pub(crate) fn check_name(part: &str) -> io::Result<()> {
    if part.is_empty()
        || part.ends_with(['.', ' '])
        || part.encode_utf16().count() > 255
        || part
            .chars()
            .any(|c| c.is_control() || r#"<>:"/\|?*"#.contains(c))
    {
        return Err(invalid("invalid Windows path component"));
    }
    let stem = part
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    if matches!(
        stem.as_str(),
        "AUX" | "NUL" | "CON" | "PRN" | "CONIN$" | "CONOUT$"
    ) || ["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix)
            .is_some_and(|suffix| suffix.chars().count() == 1 && "0123456789¹²³".contains(suffix))
    }) {
        return Err(invalid("reserved Windows device name"));
    }
    Ok(())
}

fn check_paths(name: &str, files: &[FileSpec]) -> io::Result<()> {
    // Sort a separate key list. The order of files on the wire is immutable.
    // Equal paths and a file used as a parent are adjacent in component order.
    let root = name.encode_utf16().count();
    let mut keys = Vec::with_capacity(files.len());
    for file in files {
        let path_len = file
            .path
            .iter()
            .map(|s| 1 + s.encode_utf16().count())
            .sum::<usize>();
        if root + path_len >= 32_767 {
            return Err(invalid("torrent path too long"));
        }
        let path = file
            .path
            .iter()
            .map(|s| s.to_uppercase())
            .collect::<Vec<_>>();
        keys.push((path, file.padding));
    }
    keys.sort_unstable();
    for pair in keys.windows(2) {
        let (a, a_pad) = &pair[0];
        let (b, b_pad) = &pair[1];
        if b.starts_with(a) && !(*a_pad && *b_pad && a == b) {
            return Err(invalid("colliding torrent paths"));
        }
    }
    Ok(())
}
