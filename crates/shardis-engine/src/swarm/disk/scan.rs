use std::{
    io::{self, ErrorKind},
    thread,
};

use super::super::{Piece, SwarmStats, invalid};
use super::{Buffer, Clock, Target, V1, hash};

pub(in crate::wire::swarm) fn scan(
    meta: V1<'_>,
    clock: &Clock<'_>,
    storage: &mut Target<'_>,
    buffer: &mut Buffer<'_>,
    stats: &mut SwarmStats,
) -> io::Result<(Vec<Option<Piece>>, Vec<bool>)> {
    let count = meta.hashes.len();
    let original = matches!(storage, Target::Host { layout, .. } if layout.original);
    // ResumeMap::for_layout rejects ordinary checkpoints for read-only
    // originals. Only a pinned, independently verified import may resume.
    let resume = storage.resume(meta).filter(|map| map.len() == count);
    let mut pieces = Vec::with_capacity(count);
    let mut have = vec![false; count];
    let scratch = hash::scratch(buffer);
    thread::scope(|scope| {
        let mut pipeline = hash::Pipeline::new(scope, meta, scratch.as_ref());
        let mut ahead = None;
        // A prefetched failure survives Stop even if a progress callback
        // requests cancellation. Missing data is normal during a scan.
        let check_scan = |ahead: &mut Option<io::Result<bool>>| {
            clock.check().map_err(|stop| match ahead.take() {
                Some(Err(e))
                    if !matches!(e.kind(), ErrorKind::UnexpectedEof | ErrorKind::Interrupted) =>
                {
                    e
                }
                _ => stop,
            })
        };
        for (i, present) in have.iter_mut().enumerate() {
            check_scan(&mut ahead)?;
            let index = i as u32;
            let len = meta.piece_len(index)?;
            let selected = storage.selected(meta.piece_offset(index), len)?;
            if selected == 0 {
                if original {
                    // The original layout selects every real file. An entire
                    // padding piece still needs a verified hash and HAVE,
                    // but contributes zero useful bytes and no request.
                    if !buffer.read_check(meta, index, storage, clock)? {
                        return Err(invalid("invalid original padding piece"));
                    }
                    check_scan(&mut ahead)?;
                    *present = true;
                    storage.checked(meta, index, true)?;
                }
                pieces.push(None);
                continue;
            }
            stats.selected_bytes += u64::from(selected);
            let mut piece =
                Piece::new(1, index, len, selected).map_err(|_| invalid("invalid selection"))?;
            let check = piece.recheck().expect("new piece has no pending work");
            // A certified piece takes the same path through the picker,
            // progress counters and HAVE journal as a freshly checked one.
            let restored = resume.is_some_and(|map| map[i]);
            let result = if restored {
                Ok(true)
            } else if let Some(done) = ahead.take() {
                done
            } else if len >= hash::LARGE
                && scratch.is_some()
                && i + 1 < count
                && !resume.is_some_and(|map| map[i + 1])
                && storage.selected(meta.piece_offset(index + 1), meta.piece_len(index + 1)?)? > 0
            {
                pipeline.check(index, storage, buffer, clock, |storage, buffer| {
                    // Only read the next selected non-certified piece. Return
                    // its result (including any error) in the original order.
                    ahead = Some(
                        clock
                            .check()
                            .and_then(|_| buffer.read_check(meta, index + 1, storage, clock)),
                    );
                })
            } else {
                buffer.read_check(meta, index, storage, clock)
            };
            let valid = match result {
                Ok(valid) => {
                    if let Target::Host { io, layout, .. } = storage {
                        let bytes = restored
                            .then(|| layout.file_bytes(meta.piece_offset(index), len))
                            .transpose()?;
                        io.scanned_piece(bytes);
                    }
                    if !valid && let Target::Host { io, layout, .. } = storage {
                        let mut first = None;
                        layout.selected(meta.piece_offset(index), len, |file, _| {
                            first.get_or_insert(file as u32);
                        })?;
                        io.scan_mismatch(first);
                    }
                    valid
                }
                Err(e) if e.kind() == ErrorKind::UnexpectedEof => false,
                Err(e) => return Err(e),
            };
            if original && !valid {
                return Err(invalid("original piece failed verification"));
            }
            piece.checked(check, valid);
            *present = piece.verified();
            check_scan(&mut ahead)?;
            storage.checked(meta, index, *present)?;
            stats.reused_bytes += u64::from(piece.progress());
            pieces.push(Some(piece));
        }
        Ok::<_, io::Error>(())
    })?;
    if stats.selected_bytes == 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "select at least one data file",
        ));
    }
    clock.check()?;
    storage.checked_all();
    clock.check()?;
    Ok((pieces, have))
}
