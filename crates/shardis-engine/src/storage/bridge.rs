//! Host-owned files. The engine receives ids and byte ranges only. The host
//! keeps its existing path, identity, overwrite consent and scratch checks.

use std::{io, ops::Range, sync::Arc};

use crate::metainfo::Info;

use super::invalid;

/// File ids are original, zero-based indices, including gaps for padding.
/// The host must route unselected ids to private scratch space and serialize
/// operations with finalization and close. A read fills the complete buffer
/// or returns an error. Only UnexpectedEof means absent data during resume.
pub trait FileIo {
    /// Hosts with an identity-bound storage plan should verify the lowercase
    /// hexadecimal info hash before allowing any I/O.
    fn check_torrent(&self, _hash: &str) -> io::Result<()> {
        Ok(())
    }

    /// Revalidate the identity of previously checked files when replacing
    /// a failed peer group. Hosts that permit external changes must reject
    /// stale data here. This runs on the disk owner with no pending writes.
    fn validate_cached(&self) -> io::Result<()> {
        Ok(())
    }

    /// True only when this file stays protected from external edits and
    /// replacement from read-back until upload. Once that protection is lost,
    /// return false for the rest of the session. Called on disk workers for
    /// every non-padding file (including scratch) before a buffer handoff.
    /// Hosts without such protection always re-read on a new upload.
    fn can_reuse_upload(&self, _id: u32) -> bool {
        false
    }

    /// Revalidate a per-connection snapshot before a cache hit. The
    /// default preserves the immutable snapshot semantics of fixed seeds.
    /// Hosts tracking released file identities can fail on replacement.
    fn validate_upload(&self, _id: u32) -> io::Result<()> {
        Ok(())
    }

    /// Optional host-certified pieces for the initial LiveStorage scan only.
    /// Manual checks always read the underlying files. The host must keep
    /// the certified files protected from external changes during the run.
    fn resume_map(&self) -> Option<&ResumeMap> {
        None
    }

    /// Called only when an initial read succeeded but the piece hash failed.
    fn scan_mismatch(&self, _file: Option<u32>) {}

    /// One completed initial piece check, including hash mismatches.
    /// A certified piece reports the file bytes it avoided reading,
    /// including shared unselected ranges but excluding virtual padding.
    fn scanned_piece(&self, _restored_bytes: Option<u32>) {}

    /// Allow one write to cover adjacent queued blocks in the same piece.
    /// The host must support writes of up to 256 KiB. File boundaries,
    /// padding and the final read-back verification still apply.
    fn coalesce_writes(&self) -> bool {
        false
    }

    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()>;
    fn write(&self, id: u32, offset: u64, data: &[u8]) -> io::Result<()>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Entry {
    start: u64,
    end: u64,
    selected: bool,
    padding: bool,
}

/// A checked mapping from the torrent's byte stream to host file ids.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Layout {
    hash: Box<[u8]>,
    piece_size: u32,
    piece_fingerprint: [u8; 32],
    length: u64,
    selected: u64,
    pub(crate) original: bool,
    entries: Arc<[Entry]>,
}

struct Span {
    id: u32,
    offset: u64,
    selected: bool,
    padding: bool,
    bytes: Range<usize>,
}

/// Previously verified parts of a specific layout, including scratch ranges.
/// Only the host that established file continuity may supply this map.
pub struct ResumeMap {
    verified_import: bool,
    layout: Layout,
    have: Vec<bool>,
}

impl ResumeMap {
    pub(crate) fn for_layout(&self, layout: &Layout, meta: crate::wire::V1<'_>) -> Option<&[bool]> {
        ((!layout.original || self.verified_import)
            && &self.layout == layout
            && layout.piece_size == meta.piece_size
            && layout.piece_fingerprint == meta.piece_fingerprint())
        .then_some(&self.have)
    }

    pub fn verified_count(&self) -> usize {
        self.have.iter().filter(|&&v| v).count()
    }
}

impl Layout {
    /// Supply exactly the non-padding (id, length) pairs in original order.
    /// An empty selection means all non-padding entries. Padding contributes
    /// virtual zero bytes to the piece hash, never a request to the host.
    pub fn new(info: &Info, files: &[(u32, u64)], selected: &[u32]) -> io::Result<Self> {
        if info.files().len() > 65_536 || selected.len() > info.files().len() {
            return Err(invalid("too many file ids"));
        }
        let mut requested = selected.to_vec();
        requested.sort_unstable();
        requested.dedup();
        let mut data = files.iter().copied();
        let mut entries = Vec::with_capacity(info.files().len());
        let mut cursor = 0u64;
        let mut useful = 0;
        let mut matched = 0;
        for (i, spec) in info.files().iter().enumerate() {
            let id = i as u32;
            if !spec.padding && data.next() != Some((id, spec.len)) {
                return Err(invalid(
                    "authorized file ids or lengths disagree with metadata",
                ));
            }
            let selected =
                !spec.padding && (requested.is_empty() || requested.binary_search(&id).is_ok());
            if selected {
                matched += 1;
                useful += spec.len;
            }
            // Info includes alignment gaps in the logical address space.
            let end = cursor + spec.len;
            entries.push(Entry {
                start: cursor,
                end,
                selected,
                padding: spec.padding,
            });
            cursor = end;
        }
        if data.next().is_some()
            || (!requested.is_empty() && matched != requested.len())
            || useful == 0
        {
            return Err(invalid("invalid file layout or selection"));
        }
        let torrent = info.torrent()?;
        Ok(Self {
            hash: torrent.full_hash().into(),
            piece_size: torrent.piece_size,
            piece_fingerprint: torrent.piece_fingerprint(),
            length: cursor,
            selected: useful,
            original: false,
            entries: entries.into(),
        })
    }

    /// Require an entire seed, including any v1 padding-only pieces. There is
    /// no selectable subset, ordinary checkpoint or writable fallback.
    pub fn original(info: &Info, files: &[(u32, u64)]) -> io::Result<Self> {
        if info.is_hybrid() || (info.is_v2() && info.is_private()) {
            return Err(invalid("original sources require v1 or public v2"));
        }
        let mut layout = Self::new(info, files, &[])?;
        layout.original = true;
        Ok(layout)
    }

    /// Bind a trusted checkpoint to this exact selection. For each previously
    /// hashed piece, require evidence for every real file up to the exclusive
    /// end of its span. A skipped neighbour needs its own scratch evidence.
    /// Size and mtime alone are insufficient. Reject the whole map on doubt.
    pub fn resume_map(
        &self,
        have: Vec<bool>,
        covered: impl FnMut(u32, u64) -> bool,
    ) -> Option<ResumeMap> {
        self.filter_resume(have, covered, false)
    }

    /// Drop every piece crossing an expired file proof, including private
    /// scratch spans. Structural errors still invalidate the whole map.
    pub fn resume_subset(
        &self,
        have: Vec<bool>,
        covered: impl FnMut(u32, u64) -> bool,
    ) -> Option<ResumeMap> {
        self.filter_resume(have, covered, true)
    }

    /// Only for a locally hashed import with its own immutable manifest.
    /// The caller holds read handles and verifies the identity and journal
    /// generation of every covered file. An ordinary resume map is rejected.
    pub fn verified_import(&self, covered: impl FnMut(u32, u64) -> bool) -> Option<ResumeMap> {
        if !self.original {
            return None;
        }
        let count = self.length.div_ceil(u64::from(self.piece_size)) as usize;
        let mut map = self.resume_subset(vec![true; count], covered)?;
        map.verified_import = true;
        Some(map)
    }

    fn filter_resume(
        &self,
        mut have: Vec<bool>,
        mut covered: impl FnMut(u32, u64) -> bool,
        partial: bool,
    ) -> Option<ResumeMap> {
        let size = u64::from(self.piece_size);
        if have.len() as u64 != self.length.div_ceil(size) {
            return None;
        }
        for (i, present) in have.iter_mut().enumerate() {
            if !*present {
                continue;
            }
            let start = i as u64 * size;
            let len = size.min(self.length - start);
            let mut selected = false;
            for span in self.spans(start, len as usize).ok()? {
                selected |= span.selected;
                if !span.padding && !covered(span.id, span.offset + span.bytes.len() as u64) {
                    if !partial {
                        return None;
                    }
                    *present = false;
                }
            }
            if !selected {
                if partial && self.original {
                    *present = false;
                } else {
                    return None;
                }
            }
        }
        have.contains(&true).then(|| ResumeMap {
            verified_import: false,
            layout: self.clone(),
            have,
        })
    }

    pub(crate) fn validate(&self, hash: &[u8], length: u64, io: &dyn FileIo) -> io::Result<()> {
        if self.hash.as_ref() != hash || self.length != length {
            return Err(invalid("file layout belongs to another torrent"));
        }
        io.check_torrent(&data_encoding::HEXLOWER.encode(&self.hash))
    }

    pub(crate) fn full_selection(&self) -> bool {
        self.entries.iter().all(|e| e.padding || e.selected)
    }

    pub fn selected_bytes(&self) -> u64 {
        self.selected
    }

    // Rank lower numbers first. A shared piece inherits the highest
    // priority of its selected files, including unaligned v1 boundaries.
    pub(crate) fn priorities(&self, mut files: Vec<u32>, edges: bool) -> Vec<u8> {
        files.sort_unstable();
        let size = u64::from(self.piece_size);
        let mut ranks = vec![3; self.length.div_ceil(size) as usize];
        for (id, file) in self.entries.iter().enumerate() {
            if !file.selected || file.start == file.end {
                continue;
            }
            let first = (file.start / size) as usize;
            let last = ((file.end - 1) / size) as usize;
            let normal = if files.binary_search(&(id as u32)).is_ok() {
                1
            } else {
                3
            };
            for rank in &mut ranks[first..=last] {
                *rank = (*rank).min(normal);
            }
            if edges {
                ranks[first] = ranks[first].min(normal - 1);
                ranks[last] = ranks[last].min(normal - 1);
            }
        }
        ranks
    }

    pub(crate) fn count(&self) -> usize {
        self.entries.len()
    }

    fn spans(&self, offset: u64, len: usize) -> io::Result<impl Iterator<Item = Span>> {
        let end = offset
            .checked_add(len as u64)
            .filter(|&n| n <= self.length)
            .ok_or_else(|| invalid("range outside torrent"))?;
        let first = self.entries.partition_point(|entry| entry.end <= offset);
        Ok(self.entries[first..]
            .iter()
            .enumerate()
            .take_while(move |(_, entry)| entry.start < end)
            .filter(move |(_, entry)| entry.start < entry.end && len != 0)
            .map(move |(i, entry)| {
                let start = offset.max(entry.start);
                let limit = end.min(entry.end);
                Span {
                    id: (first + i) as u32,
                    offset: start - entry.start,
                    selected: entry.selected,
                    padding: entry.padding,
                    bytes: (start - offset) as usize..(limit - offset) as usize,
                }
            }))
    }

    pub(crate) fn selected(
        &self,
        offset: u64,
        len: u32,
        mut visit: impl FnMut(usize, u64),
    ) -> io::Result<u32> {
        let mut selected = 0;
        for span in self.spans(offset, len as usize)?.filter(|s| s.selected) {
            let bytes = span.bytes.len();
            selected += bytes as u32;
            visit(span.id as usize, bytes as u64);
        }
        Ok(selected)
    }

    pub(crate) fn file_bytes(&self, offset: u64, len: u32) -> io::Result<u32> {
        Ok(self
            .spans(offset, len as usize)?
            .filter(|s| !s.padding)
            .map(|s| s.bytes.len() as u32)
            .sum())
    }

    pub(crate) fn validate_upload(
        &self,
        io: &dyn FileIo,
        offset: u64,
        len: usize,
    ) -> io::Result<()> {
        for span in self.spans(offset, len)? {
            if !span.padding {
                io.validate_upload(span.id)?;
            }
        }
        Ok(())
    }

    pub(crate) fn protects_upload(&self, io: &dyn FileIo, offset: u64, len: usize) -> bool {
        self.spans(offset, len)
            .is_ok_and(|mut spans| spans.all(|span| span.padding || io.can_reuse_upload(span.id)))
    }

    pub(crate) fn read(&self, io: &dyn FileIo, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        for span in self.spans(offset, buf.len())? {
            let dst = &mut buf[span.bytes];
            if span.padding {
                dst.fill(0);
            } else {
                io.read(span.id, span.offset, dst)?;
            }
        }
        Ok(())
    }

    pub(crate) fn write(&self, io: &dyn FileIo, offset: u64, data: &[u8]) -> io::Result<()> {
        if self.original {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        for span in self.spans(offset, data.len())?.filter(|s| !s.padding) {
            io.write(span.id, span.offset, &data[span.bytes])?;
        }
        Ok(())
    }
}

#[test]
fn file_priorities_follow_unaligned_selection_and_ignore_skipped_spans() {
    let layout = Layout {
        hash: Box::default(),
        piece_size: 16,
        piece_fingerprint: [0; 32],
        length: 112,
        selected: 100,
        original: false,
        entries: [(0, 49, true), (49, 61, false), (61, 112, true)]
            .map(|(start, end, selected)| Entry {
                start,
                end,
                selected,
                padding: false,
            })
            .into(),
    };
    assert_eq!(layout.priorities(vec![2], true), [2, 3, 3, 0, 1, 1, 0]);
    assert_eq!(layout.priorities(vec![1], false), [3; 7]);
    assert_eq!(layout.priorities(vec![0], false), [1, 1, 1, 1, 3, 3, 3]);
}
