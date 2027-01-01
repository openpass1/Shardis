use std::io;

use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY};

use super::{BLOCK_SIZE, Plan, invalid};
use crate::metainfo::v2::piece_root;

/// Accepts the concatenation of the selected files in the checked order.
/// V1 spans file boundaries. V2 splits the stream at every file boundary
/// without reading, buffering or hashing alignment gaps.
pub struct Hasher<'a> {
    plan: &'a Plan,
    remaining: u64,
    state: State,
}

enum State {
    V1 {
        digest: Context,
        hashes: Vec<[u8; 20]>,
    },
    V2 {
        file: usize,
        offset: u64,
        piece: Vec<u8>,
        hashes: Vec<[u8; 32]>,
    },
}

impl Plan {
    /// Start a fresh pass over the checked source files.
    pub fn hasher(&self) -> Hasher<'_> {
        let state = if self.layout.is_v2() {
            State::V2 {
                file: 0,
                offset: 0,
                piece: Vec::new(),
                hashes: Vec::with_capacity(self.count),
            }
        } else {
            State::V1 {
                digest: Context::new(&SHA1_FOR_LEGACY_USE_ONLY),
                hashes: Vec::with_capacity(self.count),
            }
        };
        Hasher {
            plan: self,
            remaining: self.total(),
            state,
        }
    }
}

impl Hasher<'_> {
    /// Chunk sizes are independent of file, block and piece boundaries.
    pub fn update(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        let start = self.plan.total() - self.remaining;
        self.remaining = self
            .remaining
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| invalid("unexpected extra source data"))?;
        let size = self.plan.piece_size() as usize;
        match &mut self.state {
            State::V1 { digest, hashes } => {
                let mut used = (start % size as u64) as usize;
                while !bytes.is_empty() {
                    let n = (size - used).min(bytes.len());
                    digest.update(&bytes[..n]);
                    bytes = &bytes[n..];
                    used += n;
                    if used == size || (bytes.is_empty() && self.remaining == 0) {
                        let next = Context::new(&SHA1_FOR_LEGACY_USE_ONLY);
                        let full = std::mem::replace(digest, next).finish();
                        hashes.push(full.as_ref().try_into().unwrap());
                        used = 0;
                    }
                }
            }
            State::V2 {
                file,
                offset,
                piece,
                hashes,
            } => {
                while !bytes.is_empty() {
                    let spec = &self.plan.layout.files()[*file];
                    if spec.padding || *offset == spec.len {
                        *file += 1;
                        *offset = 0;
                        continue;
                    }
                    let len = (spec.len - *offset).min(size as u64) as usize;
                    let n = (len - piece.len()).min(bytes.len());
                    piece.extend_from_slice(&bytes[..n]);
                    bytes = &bytes[n..];
                    if piece.len() == len {
                        let blocks = size / BLOCK_SIZE as usize;
                        hashes.push(piece_root(piece, blocks, spec.len <= size as u64));
                        piece.clear();
                        *offset += len as u64;
                    }
                }
            }
        }
        Ok(())
    }

    /// Encode and re-parse the torrent only after exactly the planned bytes.
    pub fn finish(self) -> io::Result<Vec<u8>> {
        if self.remaining != 0 {
            return Err(invalid("missing source data"));
        }
        match self.state {
            State::V1 { hashes, .. } => self.plan.encode(&hashes),
            State::V2 { hashes, .. } => self.plan.encode_v2(&hashes),
        }
    }
}
