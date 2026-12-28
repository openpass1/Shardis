//! BEP 52 upgrade path. Share a layout only after both file lists agree.
use std::io;

use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY, digest};

use super::{FileSpec, Value, invalid, v1_hashes, v1_layout};
use crate::pieces::BLOCK_SIZE;

pub(super) struct V1Proof {
    pub(super) hash: [u8; 20],
    pub(super) length: u64,
    piece_size: u32,
    hashes: Vec<[u8; 20]>,
}

pub(super) fn parse(
    info: &Value<'_>,
    raw: &[u8],
    name: &str,
    piece_size: u32,
    tree: &[FileSpec],
    count: usize,
) -> io::Result<(Vec<FileSpec>, V1Proof)> {
    let hashes = v1_hashes(info)?;
    if hashes.len() != count {
        return Err(invalid("inconsistent hybrid piece count"));
    }
    let (files, length) = v1_layout(info, name)?;
    let mut expected = tree.iter().filter(|f| !f.padding);
    let mut offset = 0u64;
    let size = u64::from(piece_size);
    for file in &files {
        // Empty files may occur on either side of the alignment gap.
        // A final pad is optional. Every declared pad must fill one gap.
        let used = offset % size;
        if file.padding {
            if used == 0 || file.len != size - used {
                return Err(invalid("invalid hybrid padding"));
            }
        } else if expected.next() != Some(file) || (file.len != 0 && used != 0) {
            return Err(invalid("inconsistent hybrid files or alignment"));
        }
        offset += file.len; // v1_layout checked the sum for overflow.
    }
    if expected.next().is_some() {
        return Err(invalid("missing hybrid file"));
    }
    let proof = V1Proof {
        hash: digest(&SHA1_FOR_LEGACY_USE_ONLY, raw)
            .as_ref()
            .try_into()
            .unwrap(),
        length,
        piece_size,
        hashes: hashes.to_vec(),
    };
    Ok((files, proof))
}

impl V1Proof {
    // Called with the exact real length and an index already checked by v2.
    // Stream virtual BEP 47 zeroes without allocating another full piece.
    pub(super) fn matches(&self, index: u32, data: &[u8]) -> bool {
        static ZERO: [u8; BLOCK_SIZE as usize] = [0; BLOCK_SIZE as usize];
        let size = u64::from(self.piece_size);
        let span = size.min(self.length - u64::from(index) * size);
        let mut padding = span as usize - data.len();
        let mut ctx = Context::new(&SHA1_FOR_LEGACY_USE_ONLY);
        ctx.update(data);
        while padding > 0 {
            let n = padding.min(ZERO.len());
            ctx.update(&ZERO[..n]);
            padding -= n;
        }
        ctx.finish().as_ref() == self.hashes[index as usize]
    }
}
