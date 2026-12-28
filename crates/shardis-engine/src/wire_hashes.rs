//! BEP 52 hash requests. Only validated piece layers and blocks from
//! rechecked, advertised pieces may contribute hashes to a reply.
use std::{
    io,
    time::{Duration, Instant},
};

use ring::digest::{Context, SHA256, digest};

use crate::{
    metainfo::{V2File, V2Pieces},
    pieces::BLOCK_SIZE,
};

type Hash = [u8; 32];
pub(super) type Request = [u8; 48];
const MAX_COUNT: u32 = 512;

// Bound CPU work even for tiny requests or peers that never request data.
// Excess requests wait for the next window, including those after a block.
#[derive(Default)]
pub(super) struct Budget {
    start: Option<Instant>,
    used: u8,
}

impl Budget {
    pub(super) fn allow(&mut self) -> bool {
        if self
            .start
            .is_none_or(|t| t.elapsed() >= Duration::from_secs(1))
        {
            self.start = Some(Instant::now());
            self.used = 0;
        }
        self.used = self.used.saturating_add(1);
        self.used <= 8
    }
}

fn frame(request: &Request, hashes: &[Hash]) -> Vec<u8> {
    let len = 1 + request.len() + std::mem::size_of_val(hashes);
    let mut out = Vec::with_capacity(len + 4);
    out.extend((len as u32).to_be_bytes());
    out.push(if hashes.is_empty() { 23 } else { 22 });
    out.extend(request);
    out.extend_from_slice(hashes.as_flattened());
    out
}

pub(super) fn reject(request: &Request) -> Vec<u8> {
    frame(request, &[])
}

pub(super) fn leaves(bytes: &[u8]) -> Vec<Hash> {
    bytes
        .chunks(BLOCK_SIZE as usize)
        .map(|block| digest(&SHA256, block).as_ref().try_into().unwrap())
        .collect()
}

fn pair(a: &Hash, b: &Hash) -> Hash {
    let mut hash = Context::new(&SHA256);
    hash.update(a);
    hash.update(b);
    hash.finish().as_ref().try_into().unwrap()
}

struct Tree<'a, F> {
    file: &'a V2File,
    blocks: u32,
    piece_level: u32,
    load: F,
    cached: Option<(u32, Vec<Hash>)>,
}

impl<F: FnMut(u32) -> io::Result<Vec<Hash>>> Tree<'_, F> {
    // Bounds and depth are checked once against the file's real leaf count.
    // Above the piece layer this visits only the persisted hashes. Below it
    // at most one verified piece's leaf hashes are cached at a time.
    fn node(&mut self, level: u32, index: u32) -> io::Result<Hash> {
        if index << level >= self.blocks {
            let mut pad = [0; 32];
            for _ in 0..level {
                pad = pair(&pad, &pad);
            }
            return Ok(pad);
        }
        if level == self.piece_level {
            return Ok(self.file.hashes[index as usize]);
        }
        if level == 0 {
            let piece = self.file.first_piece + (index >> self.piece_level);
            if self.cached.as_ref().is_none_or(|(n, _)| *n != piece) {
                self.cached = Some((piece, (self.load)(piece)?));
            }
            return Ok(self.cached.as_ref().unwrap().1[(index % (1 << self.piece_level)) as usize]);
        }
        let left = self.node(level - 1, 2 * index)?;
        let right = self.node(level - 1, 2 * index + 1)?;
        Ok(pair(&left, &right))
    }
}

pub(super) fn answer(
    request: &Request,
    pieces: &V2Pieces,
    size: u32,
    have: &[bool],
    load: impl FnMut(u32) -> io::Result<Vec<Hash>>,
) -> io::Result<Vec<u8>> {
    let field = |offset: usize| u32::from_be_bytes(request[offset..offset + 4].try_into().unwrap());
    let (base, index, count, proof) = (field(32), field(36), field(40), field(44));
    let piece_level = (size / BLOCK_SIZE).ilog2();
    if (base != 0 && base != piece_level)
        || !(2..=MAX_COUNT).contains(&count)
        || !count.is_power_of_two()
        || !index.is_multiple_of(count)
    {
        return Ok(reject(request));
    }
    let root: &Hash = request[..32].try_into().unwrap();
    let Some(first) = pieces.file(root) else {
        return Ok(reject(request));
    };
    let available = |f: &V2File| {
        if f.root != request[..32] {
            return false;
        }
        // Neither virtual padding nor a missing, unselected file should
        // cause disk reads. Duplicated files can share a Merkle root.
        if base == 0 && piece_level != 0 {
            let first = index >> piece_level;
            let last =
                (index.saturating_add(count - 1) >> piece_level).min(f.hashes.len() as u32 - 1);
            return first <= last && (first..=last).all(|i| have[(f.first_piece + i) as usize]);
        }
        true
    };
    let file = if available(first) {
        first
    } else if let Some(other) = pieces.files().iter().find(|f| available(f)) {
        other
    } else {
        return Ok(reject(request));
    };
    // Files have at most 65536 pieces of at most 256 leaves each.
    let blocks = file.length.div_ceil(u64::from(BLOCK_SIZE)) as u32;
    let depth = blocks.next_power_of_two().ilog2();
    if base >= depth
        || proof >= depth - base
        || index
            .checked_add(count)
            .is_none_or(|end| end > 1 << (depth - base))
    {
        return Ok(reject(request));
    }
    let mut tree = Tree {
        file,
        blocks,
        piece_level,
        load,
        cached: None,
    };
    let mut hashes = Vec::with_capacity((count + proof) as usize);
    for i in index..index + count {
        hashes.push(tree.node(base, i)?);
    }
    // The subtree formed by count consecutive aligned hashes already
    // supplies its first log2(count) levels. Append one sibling per level.
    for i in count.ilog2()..=proof {
        hashes.push(tree.node(base + i, (index >> i) ^ 1)?);
    }
    Ok(frame(request, &hashes))
}
