//! Pure BEP 52 templates. Each nonempty file gets its own Merkle tree.
//! No explicit padding entries are ever added to the published file tree.
use std::{
    collections::BTreeMap,
    io::{self, Write},
};

use url::Url;

use super::{
    BLOCK_SIZE, FileSpec, MAX_FILES, Plan, PublicTracker, Scope, TorrentFile, header, invalid,
    public_name, string, too_large,
};
use crate::{metainfo::v2, wire::MAX_V2_PIECE_SIZE};

type Hash = [u8; 32];

// Retain the common directory prefix between adjacent leaves. This keeps
// memory bounded even if the caller supplies many long paths.
fn tree(out: &mut Vec<u8>, files: &[FileSpec]) -> io::Result<(Vec<usize>, u64)> {
    let mut roots = Vec::new();
    let mut total = 0u64;
    let mut previous: &[String] = &[];
    out.extend_from_slice(b"d9:file treed");
    for file in files {
        let path = file.path.as_slice();
        // Four levels are needed for the envelope, info, file tree and
        // leaf properties in addition to the relative path components.
        if file.padding || !(1..=28).contains(&path.len()) {
            return Err(invalid("expected a v2 path with 1 to 28 components"));
        }
        if !previous.is_empty() && (path <= previous || path.starts_with(previous)) {
            return Err(invalid("expected distinct v2 paths in component order"));
        }
        let pairs = previous.iter().zip(path);
        let shared = pairs.take_while(|(a, b)| a == b).count();
        out.extend(std::iter::repeat_n(b'e', previous.len() - shared));
        for part in &path[shared..] {
            public_name(part)?;
            string(out, part)?;
            out.push(b'd');
        }
        write!(out, "0:d6:lengthi{}e", file.len)?;
        if file.len != 0 {
            total = total
                .checked_add(file.len)
                .ok_or_else(|| invalid("file length overflow"))?;
            out.extend_from_slice(b"11:pieces root32:");
            roots.push(out.len());
            out.extend_from_slice(&[0; 32]);
        }
        out.push(b'e');
        previous = path;
    }
    out.extend(std::iter::repeat_n(b'e', previous.len()));
    out.extend_from_slice(b"e12:meta versioni2e4:name");
    if total == 0 {
        return Err(invalid("no nonempty data files"));
    }
    Ok((roots, total))
}

// Roots occupy fixed-width slots in info. Only the piece layers outside
// info can shrink when two files turn out to have identical contents.
fn encode(
    header: &[u8],
    roots: &[usize],
    files: &[FileSpec],
    size: u32,
    mut pieces: &[Hash],
) -> io::Result<Vec<u8>> {
    let mut data = header.to_vec();
    let mut layers = BTreeMap::new();
    let pad = v2::padding((size / BLOCK_SIZE).ilog2());
    let mut offsets = roots.iter();
    for file in files.iter().filter(|f| !f.padding && f.len > 0) {
        let count = file.len.div_ceil(u64::from(size)) as usize;
        let (hashes, rest) = pieces
            .split_at_checked(count)
            .ok_or_else(|| invalid("missing v2 piece hashes"))?;
        pieces = rest;
        let root = v2::file_root(hashes, pad);
        let &offset = offsets.next().ok_or_else(|| invalid("missing v2 root"))?;
        data[offset..offset + 32].copy_from_slice(&root);
        if count > 1 {
            layers.insert(root, hashes);
        }
    }
    if !pieces.is_empty() || offsets.next().is_some() {
        return Err(invalid("unexpected v2 hashes"));
    }
    let layers = layers.iter().map(|(root, &hashes)| (root, hashes));
    v2::write_layers(&mut data, layers);
    data.push(b'e');
    if data.len() > TorrentFile::MAX_BYTES {
        return Err(too_large());
    }
    Ok(data)
}

impl Plan {
    /// Prepare a pure BEP 52 torrent in UTF-8 path component order. A lone
    /// top-level file must be supplied as a single file with its own name.
    /// Automatic sizing budgets a distinct layer for every multi-piece file.
    pub fn new_v2(
        name: &str,
        multi: bool,
        files: &[FileSpec],
        piece_size: Option<u32>,
        tracker: Option<&PublicTracker>,
        comment: &str,
    ) -> io::Result<Self> {
        if files.is_empty() || files.len() > MAX_FILES {
            return Err(invalid("invalid number of selected files"));
        }
        if !multi && (files.len() != 1 || files[0].path != [name]) {
            return Err(invalid("single v2 file must match its name"));
        }
        let mut size = piece_size.unwrap_or(BLOCK_SIZE);
        if !(BLOCK_SIZE..=MAX_V2_PIECE_SIZE).contains(&size) || !size.is_power_of_two() {
            return Err(invalid("unsupported v2 piece size"));
        }
        let tracker = tracker.map(PublicTracker::as_str);
        let mut data = header(name, tracker.map(|url| (Scope::Public, url)), comment)?;
        let info_start = data.len();
        let (roots, total) = tree(&mut data, files)?;
        string(&mut data, name)?;
        let start = data.len();
        loop {
            let can_grow = piece_size.is_none() && size < MAX_V2_PIECE_SIZE;
            if total.div_ceil(u64::from(size)) > 4096 && can_grow {
                size *= 2;
                continue;
            }
            // Sum rounded lengths separately. The total is checked by tree().
            let width = u64::from(size);
            let count: u64 = files.iter().map(|f| f.len.div_ceil(width)).sum();
            if count > v2::MAX_PIECES as u64 {
                return Err(invalid("too many v2 pieces"));
            }
            let count = count as usize;
            data.truncate(start);
            write!(data, "12:piece lengthi{size}ee")?;

            // Dry-run the exact encoder and session decoder, including value,
            // alignment and expanded-path limits. Distinct placeholders keep
            // identical lengths from sharing a layer before the files are read.
            let mut hashes = vec![[1; 32]; count];
            for (i, hash) in hashes.iter_mut().enumerate() {
                hash[..4].copy_from_slice(&(i as u32).to_be_bytes());
            }
            let trial = encode(&data, &roots, files, size, &hashes)
                .and_then(|bytes| TorrentFile::parse_for_session(&bytes, Scope::Public));
            if trial.is_err() && can_grow && count > roots.len() {
                size *= 2;
                continue;
            }
            let parsed = trial?;
            let info = parsed.info;
            if !info.is_v2()
                || info.is_hybrid()
                || info.name() != name
                || info.is_multi() != multi
                || info.files().iter().filter(|f| !f.padding).ne(files)
                || info.payload_length() != total
                || info.piece_size() != size
                || parsed.trackers.iter().map(Url::as_str).ne(tracker)
            {
                return Err(invalid("torrent does not match the selected v2 layout"));
            }
            return Ok(Self {
                header: data.into_boxed_slice(),
                info_start,
                count,
                roots,
                layout: info,
            });
        }
    }

    pub(super) fn encode_v2(&self, pieces: &[Hash]) -> io::Result<Vec<u8>> {
        let data = encode(
            &self.header,
            &self.roots,
            self.layout.files(),
            self.piece_size(),
            pieces,
        )?;
        self.verify(&data, self.header.len())?;
        Ok(data)
    }
}
