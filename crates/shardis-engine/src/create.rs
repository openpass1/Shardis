//! Build public BEP 3 or BEP 52 metadata offline. The caller owns the
//! source files, checks their identities and streams them in the given order.

mod hasher;
mod tracker;
mod v2;
pub use hasher::Hasher;
pub use tracker::PublicTracker;

use std::io::{self, Write};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA256, digest};
use url::Url;

use crate::{
    bencode,
    metainfo::{self, FileSpec, Info, MAX_V1_PATH_COMPONENTS, TorrentFile},
    network::Scope,
    pieces::BLOCK_SIZE,
    wire::{MAX_V1_PIECE_SIZE, validate_v1_geometry},
};

/// Upper bound for the selected files only. The outer dictionary and its
/// info entry cost three values, the four info fields another eight. Each
/// file costs a dictionary, two key/value pairs and at least one path part.
/// Longer paths, optional fields and the byte limit can lower this bound.
pub const MAX_FILES: usize = (bencode::MAX_VALUES - 11) / 6;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

/// Validate one component with the same Windows rules as torrent import.
pub fn check_name(name: &str) -> io::Result<()> {
    metainfo::check_name(name).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
}

// libtorrent treats this marker anywhere in the path as a BitComet
// padding file, even if it belongs to a regular file or a directory.
fn public_name(name: &str) -> io::Result<()> {
    check_name(name)?;
    if name.contains("_____padding_file_") {
        return Err(invalid("file name reserved for BitComet padding"));
    }
    Ok(())
}

fn too_large() -> io::Error {
    invalid("torrent metadata exceeds 2 MiB")
}

fn string(out: &mut Vec<u8>, value: &str) -> io::Result<()> {
    write!(out, "{}:", value.len())?;
    if value.len() > TorrentFile::MAX_BYTES.saturating_sub(out.len()) {
        return Err(too_large());
    }
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn header(name: &str, tracker: Option<(Scope, &str)>, comment: &str) -> io::Result<Vec<u8>> {
    public_name(name)?;
    let mut data = vec![b'd'];
    if let Some((scope, text)) = tracker {
        let url = Url::parse(text).map_err(|_| invalid("invalid tracker"))?;
        crate::tracker::validate_in(scope, &url)?;
        data.extend_from_slice(b"8:announce");
        string(&mut data, text)?;
    }
    if !comment.is_empty() {
        data.extend_from_slice(b"7:comment");
        string(&mut data, comment)?;
    }
    data.extend_from_slice(b"4:info");
    Ok(data)
}

fn layout(out: &mut Vec<u8>, multi: bool, files: &[FileSpec]) -> io::Result<u64> {
    if files.is_empty() || (!multi && files.len() != 1) || files.len() > MAX_FILES {
        return Err(invalid("invalid number of selected files"));
    }
    let mut total = 0u64;
    if multi {
        out.extend_from_slice(b"5:filesl");
    }
    for file in files {
        if file.padding {
            return Err(invalid("padding is unsupported in new public torrents"));
        }
        total = total
            .checked_add(file.len)
            .ok_or_else(|| invalid("file length overflow"))?;
        if multi {
            out.push(b'd');
        }
        write!(out, "6:lengthi{}e", file.len)?;
        if multi {
            if !(1..=MAX_V1_PATH_COMPONENTS).contains(&file.path.len()) {
                return Err(invalid("expected 1 to 100 relative path components"));
            }
            out.extend_from_slice(b"4:pathl");
            for part in &file.path {
                public_name(part)?;
                string(out, part)?;
            }
            out.extend_from_slice(b"ee");
        }
    }
    if multi {
        out.push(b'e');
    }
    Ok(total)
}

// Start near 4096 pieces, then enlarge only if the hash list would not
// fit alongside this exact layout and the optional top-level fields.
fn put_pieces(out: &mut Vec<u8>, total: u64, requested: Option<u32>) -> io::Result<(u32, usize)> {
    let mut size = requested.unwrap_or(BLOCK_SIZE);
    if !(BLOCK_SIZE..=MAX_V1_PIECE_SIZE).contains(&size) {
        return Err(invalid("unsupported v1 piece size"));
    }
    let start = out.len();
    loop {
        let count = total.div_ceil(u64::from(size));
        let can_grow = requested.is_none() && size < MAX_V1_PIECE_SIZE;
        if count > 4096 && can_grow {
            size *= 2;
            continue;
        }
        let count = usize::try_from(count).map_err(|_| invalid("too many pieces"))?;
        validate_v1_geometry(total, size, count)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let bytes = count * 20;
        write!(out, "12:piece lengthi{size}e6:pieces{bytes}:")?;
        if out.len() + bytes + 2 <= TorrentFile::MAX_BYTES {
            return Ok((size, count));
        }
        if !can_grow {
            return Err(too_large());
        }
        out.truncate(start);
        size *= 2;
    }
}

/// A checked header and immutable file order. No source path, creation
/// time, client identifier or implicit discovery endpoint is added.
pub struct Plan {
    header: Box<[u8]>,
    info_start: usize,
    count: usize,
    // V2 only. Each nonempty file has a fixed-width root in the header.
    roots: Vec<usize>,
    layout: Info,
}

impl Plan {
    /// Validate the complete v1 metadata budget before hashing any file.
    /// A single file must have exactly the root name as its path.
    pub fn new(
        name: &str,
        multi: bool,
        files: &[FileSpec],
        piece_size: Option<u32>,
        tracker: Option<&PublicTracker>,
        comment: &str,
    ) -> io::Result<Self> {
        Self::build(
            name,
            multi,
            files,
            piece_size,
            tracker.map(|t| (Scope::Public, t.as_str())),
            comment,
        )
    }

    // Only the in-module interoperability test can supply a loopback tracker.
    fn build(
        name: &str,
        multi: bool,
        files: &[FileSpec],
        piece_size: Option<u32>,
        tracker: Option<(Scope, &str)>,
        comment: &str,
    ) -> io::Result<Self> {
        let mut data = header(name, tracker, comment)?;
        let info_start = data.len();
        data.push(b'd');
        let total = layout(&mut data, multi, files)?;
        data.extend_from_slice(b"4:name");
        string(&mut data, name)?;
        let (size, count) = put_pieces(&mut data, total, piece_size)?;

        // The real decoder counts nested values and dictionary keys, checks
        // path collisions, and verifies the wire geometry. The opaque hash
        // list has exactly its final length, even at a decimal boundary.
        let header_len = data.len();
        data.resize(header_len + count * 20, 0);
        data.extend_from_slice(b"ee");
        let parsed = TorrentFile::parse(&data)?;
        let info = parsed.info;
        let endpoints = parsed.trackers.iter().map(Url::as_str);
        if info.name() != name
            || info.is_multi() != multi
            || info.files() != files
            || info.length() != total
            || info.piece_size() != size
            || endpoints.ne(tracker.map(|(_, text)| text))
        {
            return Err(invalid("torrent does not match the selected layout"));
        }
        data.truncate(header_len);
        Ok(Self {
            header: data.into_boxed_slice(),
            info_start,
            count,
            roots: Vec::new(),
            layout: info,
        })
    }

    pub fn piece_size(&self) -> u32 {
        self.layout.piece_size()
    }

    pub fn total(&self) -> u64 {
        self.layout.payload_length()
    }

    /// Supply exactly one SHA-1 per v1 piece, including a nonempty final
    /// fragment. Use [Self::hasher] for streaming either format.
    pub fn encode(&self, pieces: &[[u8; 20]]) -> io::Result<Vec<u8>> {
        if self.layout.is_v2() {
            return Err(invalid("v2 requires per-file SHA-256 trees"));
        }
        if pieces.len() != self.count || pieces.contains(&[0; 20]) {
            return Err(invalid("missing or unexpected piece hashes"));
        }
        let mut data = Vec::with_capacity(self.header.len() + pieces.len() * 20 + 2);
        data.extend_from_slice(&self.header);
        data.extend_from_slice(pieces.as_flattened());
        data.extend_from_slice(b"ee");
        self.verify(&data, data.len() - 1)?;
        Ok(data)
    }

    fn verify(&self, data: &[u8], info_end: usize) -> io::Result<()> {
        let (parsed, algorithm) = if self.layout.is_v2() {
            (
                TorrentFile::parse_for_session(data, Scope::Public)?,
                &SHA256,
            )
        } else {
            (TorrentFile::parse(data)?, &SHA1_FOR_LEGACY_USE_ONLY)
        };
        let raw = &data[self.info_start..info_end];
        if parsed.info.full_hash() != digest(algorithm, raw).as_ref()
            || parsed.info.name() != self.layout.name()
            || parsed.info.is_multi() != self.layout.is_multi()
            || parsed.info.files() != self.layout.files()
            || parsed.info.payload_length() != self.total()
            || parsed.info.piece_size() != self.piece_size()
        {
            return Err(invalid("encoded torrent differs from the checked plan"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod interop;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod v2_tests;
