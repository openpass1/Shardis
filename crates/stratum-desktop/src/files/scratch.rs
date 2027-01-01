//! A skipped v1 file can contribute the end of one piece and the start
//! of another. Store those two fragments back to back in `.parts/<id>`.
//! The split is derived from immutable metainfo, never the active selection.
//! Consequently changing a neighbouring checkbox cannot move cached bytes.
use super::{Meta, selected};
use crate::metainfo::File;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    io::{Error, ErrorKind},
    ops::Range,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Packed {
    // Logical ranges [0, head) and [tail, file_size).
    head: u64,
    tail: u64,
}

impl Packed {
    pub(super) fn new(meta: &Meta, file: &File) -> Option<Self> {
        let layout = meta.v1_layout.as_ref()?;
        let piece = layout.piece_length;
        let start = layout.offsets[file.id as usize];
        let head = file.size.min((piece - start % piece) % piece);
        let tail = file
            .size
            .saturating_sub((start + file.size) % piece)
            .max(head);
        Some(Self { head, tail })
    }

    /// Old caches store a tail at its original offset. If a middle piece
    /// exists, its length exceeds the packed tail. Even a one-byte legacy
    /// tail therefore makes the file longer than the entire packed layout.
    /// Empty and head-only files have exactly the same bytes in both formats.
    pub(crate) fn compatible(self, size: u64, disk_len: u64) -> bool {
        disk_len <= self.head + (size - self.tail)
    }

    pub(super) fn matches_legacy(self, disk_len: u64) -> bool {
        self.head == self.tail || disk_len <= self.head
    }

    pub(crate) fn physical(self, offset: u64, len: u64) -> Option<u64> {
        if offset >= self.tail {
            Some(offset - self.tail + self.head)
        } else if offset.checked_add(len)? <= self.head {
            Some(offset)
        } else {
            None
        }
    }

    /// rqbit marks the *entire remaining file* unreadable after the first
    /// short read. Mirror a sparse file's zero hole for whole skipped pieces
    /// before a stored tail, otherwise it would never hash that shared tail.
    /// No hole is written to disk or considered proof of a verified piece.
    pub(crate) fn read(
        self,
        offset: u64,
        buf: &mut [u8],
        disk_len: u64,
    ) -> std::io::Result<Option<u64>> {
        if let Some(position) = self.physical(offset, buf.len() as u64) {
            return Ok(Some(position));
        }
        if disk_len > self.head && offset >= self.head && offset + buf.len() as u64 <= self.tail {
            buf.fill(0);
            return Ok(None);
        }
        Err(Error::from(ErrorKind::UnexpectedEof))
    }
}

/// Only the first and last pieces of a chosen file can cross its boundary.
/// Collect indices, not one entry per piece of a potentially huge download.
pub(super) fn ranges(meta: &Meta, files: &[u32]) -> BTreeMap<u32, Vec<Range<u64>>> {
    let mut ranges: BTreeMap<u32, Vec<_>> = BTreeMap::new();
    let Some(layout) = meta.v1_layout.as_ref().filter(|_| !files.is_empty()) else {
        return ranges;
    };
    let size = layout.piece_length;
    let mut wanted = HashSet::new();
    for file in &meta.files {
        if file.size > 0 && selected(files, file.id) {
            let start = layout.offsets[file.id as usize];
            wanted.extend([start / size, (start + file.size - 1) / size]);
        }
    }
    for file in &meta.files {
        if file.size == 0 || selected(files, file.id) {
            continue;
        }
        let start = layout.offsets[file.id as usize];
        let end = start + file.size;
        let first = start / size;
        let last = (end - 1) / size;
        for piece in [Some(first), (first != last).then_some(last)]
            .into_iter()
            .flatten()
        {
            if wanted.contains(&piece) {
                let offset = (piece * size).saturating_sub(start);
                let limit = end.min((piece + 1).saturating_mul(size)) - start;
                ranges.entry(file.id).or_default().push(offset..limit);
            }
        }
    }
    ranges
}

/// Translate the spans into the same compact or legacy layout the writer
/// will use. A sparse volume need not allocate an untouched first edge.
pub(super) fn required(
    meta: &Meta,
    file: &File,
    spans: &mut [Range<u64>],
    disk_len: u64,
) -> std::io::Result<()> {
    if let Some(packed) = Packed::new(meta, file).filter(|p| p.compatible(file.size, disk_len)) {
        for span in spans {
            let len = span.end - span.start;
            let start = packed
                .physical(span.start, len)
                .ok_or(ErrorKind::InvalidData)?;
            *span = start..start + len;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{files::tests::preview, metainfo::V1Layout};
    use std::sync::Arc;

    #[test]
    fn packed_two_edges_ignore_gibibytes_in_the_middle_and_respect_padding() {
        let mut sample = preview();
        let meta = Arc::get_mut(&mut sample.meta).unwrap();
        let piece = 32768;
        let head = piece - 3;
        let tail = head + 8 * 1024 * 1024 * 1024;
        let len = tail + 55;
        meta.files[0].size = 3;
        meta.files[1].size = len;
        meta.files.push(File {
            id: 3,
            name: "end".into(),
            size: 12,
        });
        meta.v1_layout = Some(V1Layout {
            piece_length: piece,
            offsets: vec![0, 3, 3 + len, 3 + len + 11],
        });
        assert!(ranges(meta, &[]).is_empty());
        let mut spans = ranges(meta, &[0, 3]).remove(&1).unwrap();
        required(meta, &meta.files[1], &mut spans, len).unwrap();
        assert_eq!(spans, [0..head, tail..len]);
        required(meta, &meta.files[1], &mut spans, 0).unwrap();
        assert_eq!(spans, [0..head, head..head + 55]);
        assert_eq!(ranges(meta, &[0, 3])[&1], [0..head, tail..len]);
        let layout = Packed::new(meta, &meta.files[1]).unwrap();
        assert_eq!(layout.physical(0, head), Some(0));
        assert_eq!(layout.physical(tail, 55), Some(head));
        assert_eq!(layout.physical(tail - 1, 2), None);
        assert_eq!(layout.physical(head, 1), None);
        assert!(layout.compatible(len, head + 55));
        assert!(!layout.compatible(len, tail + 1));
        let mut block = [9; 16384];
        assert!(layout.read(head, &mut block, head).is_err());
        assert_eq!(layout.read(head, &mut block, head + 55).unwrap(), None);
        assert_eq!(block, [0; 16384]);
        meta.v1_layout = None;
        assert!(ranges(meta, &[0, 3]).is_empty());
    }
}
