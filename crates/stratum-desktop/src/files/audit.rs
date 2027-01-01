//! Read-only piece checks. A v1 piece can cross selected files, padding and
//! private scratch space. Never read a skipped path in the download folder.
use std::{
    collections::BTreeSet,
    io::{Read, Seek, SeekFrom},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, ensure};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use sha2::{Digest, Sha256};
use shardis_engine::metainfo::Info;
use stratum_core::Torrent;

use super::{FileProof, inspect_file, output, read_stamp, selected};
use crate::metainfo::Meta;

#[derive(Default, Debug)]
pub struct Audit {
    pub missing: BTreeSet<u32>,
    pub mismatched: BTreeSet<u32>,
    pub verified: u64,
    pub bytes_read: u64,
    pub mismatched_pieces: u64,
    pub(crate) current_file: Option<u32>,
    pub(crate) resume: Option<([u8; 32], Vec<bool>, FileProof)>,
}

impl Audit {
    pub fn problem(&self) -> Option<String> {
        use crate::i18n::AuditProblem;
        if !self.missing.is_empty() {
            Some(AuditProblem::Missing(self.missing.len()).message())
        } else if !self.mismatched.is_empty() {
            Some(AuditProblem::Mismatch(self.mismatched.len()).message())
        } else {
            None
        }
    }
}

struct Piece {
    hasher: Sha1,
    readable: bool,
    selected: Vec<u32>,
    bytes: u64,
}

impl Piece {
    fn new() -> Self {
        Self {
            hasher: Sha1::new(),
            readable: true,
            selected: vec![],
            bytes: 0,
        }
    }
}

pub(crate) fn verify(t: &Torrent, cache: &Path, cancel: &AtomicBool) -> Result<Audit> {
    let mut result = Audit::default();
    let outcome = read_pieces(t, cache, cancel, &mut result);
    let reason = match &outcome {
        Err(_) if cancel.load(Ordering::Relaxed) => "cancelled",
        Err(_) => "read_error",
        Ok(()) if result.mismatched_pieces != 0 => "hash_mismatch",
        Ok(()) if !result.missing.is_empty() => "missing",
        Ok(()) if !result.mismatched.is_empty() => "size_or_short_read",
        Ok(()) => "verified",
    };
    let id = if outcome.is_err() {
        result.current_file
    } else {
        result
            .mismatched
            .first()
            .or_else(|| result.missing.first())
            .copied()
    };
    crate::recheck::event(
        &t.key,
        "audit_result",
        reason,
        id,
        result.bytes_read,
        Some(result.mismatched_pieces),
    );
    outcome?;
    Ok(result)
}

fn read_pieces(t: &Torrent, cache: &Path, cancel: &AtomicBool, result: &mut Audit) -> Result<()> {
    let check_cancel = || -> Result<()> {
        ensure!(
            !cancel.load(Ordering::Relaxed),
            crate::i18n::text("Проверка отменена")
        );
        Ok(())
    };
    check_cancel()?;
    super::check_source(t, cache)?;
    if let Some(error) = super::volumes::disconnected(t) {
        error.record(&t.key);
        return Err(error.into());
    }
    let (meta, bytes, v2) = Meta::load_checked(t)?;
    if let Some(info) = v2 {
        return verify_v2(t, &meta, &info, &bytes, result, check_cancel);
    }
    let info = librqbit::torrent_from_bytes(&bytes)?.info.data.validate()?;
    let size = u64::from(info.info().piece_length);
    let mut wanted = vec![false; info.info().pieces.as_ref().len() / 20];
    for (i, f) in info.iter_file_details_ext().enumerate() {
        check_cancel()?;
        if !f.details.attrs().padding && selected(&t.files, i as u32) && f.details.len > 0 {
            wanted
                .get_mut(f.pieces_usize())
                .context(crate::i18n::text("Неверные границы сегментов"))?
                .fill(true);
        }
    }
    let root = output(t)?;
    let scratch = Path::new(&t.source).with_extension("parts");
    let mut proof = FileProof::for_audit(t, &meta)?;
    let mut piece = Piece::new();
    let mut buf = vec![0u8; 128 * 1024];
    let mut files = meta.files.iter();
    for (i, f) in info.iter_file_details_ext().enumerate() {
        check_cancel()?;
        let id = i as u32;
        result.current_file = Some(id);
        let padding = f.details.attrs().padding;
        let chosen = !padding && selected(&t.files, id);
        let mut packed = None;
        let path = if padding {
            None
        } else {
            let item = files
                .next()
                .context(crate::i18n::text("Нет метаданных файла"))?;
            Some(if chosen {
                root.join(&item.name)
            } else {
                packed = super::scratch::Packed::new(&meta, item);
                scratch.join(i.to_string())
            })
        };
        let end = f.offset + f.details.len;
        let mut reader = None;
        if let Some(path) = &path {
            if !chosen
                && (f.details.len == 0
                    || !wanted
                        .get(f.pieces_usize())
                        .context(crate::i18n::text("Неверные границы сегментов"))?
                        .iter()
                        .any(|b| *b))
            {
                continue;
            }
            if let Some(stamp) = inspect_file(path)? {
                let (file, _) = super::open_released(path)?;
                ensure!(
                    stamp == read_stamp(path, &file.metadata()?, Some(&file))?,
                    crate::i18n::text("Файл изменился во время проверки")
                );
                if chosen && stamp.size != f.details.len {
                    result.mismatched.insert(id);
                }
                packed = packed.filter(|layout| layout.compatible(f.details.len, stamp.size));
                reader = Some((file, stamp));
            } else if chosen {
                result.missing.insert(id);
            }
        }
        let mut pos = f.offset;
        while pos < end {
            check_cancel()?;
            let n = (pos / size) as usize;
            let boundary = (n as u64 + 1) * size;
            let next = boundary.min(end);
            if *wanted
                .get(n)
                .context(crate::i18n::text("Не хватает хешей сегментов"))?
            {
                if chosen {
                    piece.selected.push(id);
                    piece.bytes += next - pos;
                }
                if padding {
                    buf.fill(0);
                } else if let Some((file, stamp)) = reader.as_mut() {
                    let len = next - pos;
                    let offset = pos - f.offset;
                    let position = if let Some(layout) = packed {
                        layout
                            .physical(offset, len)
                            .context(crate::i18n::text("Неверные границы сегментов"))?
                    } else {
                        offset
                    };
                    if stamp.size < position + len {
                        piece.readable = false;
                    }
                    if piece.readable {
                        file.seek(SeekFrom::Start(position))?;
                    }
                } else {
                    piece.readable = false;
                }
                while piece.readable && pos < next {
                    check_cancel()?;
                    let count = (next - pos).min(buf.len() as u64) as usize;
                    if let Some((file, _)) = &mut reader {
                        file.read_exact(&mut buf[..count])?;
                        result.bytes_read += count as u64;
                    }
                    piece.hasher.update(&buf[..count]);
                    pos += count as u64;
                }
                if next == boundary || next == info.lengths().total_length() {
                    if piece.readable
                        && info.info().compare_hash(n as u32, piece.hasher.finish()) == Some(true)
                    {
                        result.verified += piece.bytes;
                    } else {
                        result.mismatched_pieces += u64::from(piece.readable);
                        result.mismatched.extend(piece.selected);
                    }
                    piece = Piece::new();
                }
            }
            pos = next;
        }
        if let (Some((file, stamp)), Some(path)) = (reader, path) {
            ensure!(
                stamp == read_stamp(&path, &file.metadata()?, Some(&file))?
                    && inspect_file(&path)?.as_ref() == Some(&stamp),
                crate::i18n::text("Файл изменился во время проверки")
            );
            proof.audited(id, &file, stamp);
        }
    }
    ensure!(
        !result.missing.is_empty()
            || !result.mismatched.is_empty()
            || result.verified == meta.selected_size(&t.files),
        crate::i18n::text("Не удалось проверить все сегменты")
    );
    if result.problem().is_none() && proof.reusable() {
        result.resume = Some((Sha256::digest(&bytes).into(), wanted, proof));
    }
    Ok(())
}

// Each v2 file starts on a piece boundary. Supply only actual bytes to
// check_piece. For hybrids it also verifies the v1 proof with virtual zeroes.
fn verify_v2(
    t: &Torrent,
    meta: &Meta,
    info: &Info,
    bytes: &[u8],
    result: &mut Audit,
    check_cancel: impl Fn() -> Result<()>,
) -> Result<()> {
    let root = output(t)?;
    let size = u64::from(info.piece_size());
    let mut first = 0u32;
    let mut buf = Vec::new();
    let mut proof = FileProof::for_audit(t, meta)?;
    let mut wanted = Vec::new();
    for file in &meta.files {
        check_cancel()?;
        let pieces = u32::try_from(file.size.div_ceil(size))?;
        let start = first;
        first = first
            .checked_add(pieces)
            .context(crate::i18n::text("Слишком много сегментов"))?;
        let chosen = selected(&t.files, file.id);
        wanted.resize(first as usize, chosen);
        if !chosen {
            continue;
        }
        result.current_file = Some(file.id);
        let path = root.join(&file.name);
        let Some(expected) = inspect_file(&path)? else {
            result.missing.insert(file.id);
            continue;
        };
        let (mut reader, stamp) = super::open_released(&path)?;
        ensure!(
            stamp == expected,
            crate::i18n::text("Файл изменился во время проверки")
        );
        if stamp.size != file.size {
            result.mismatched.insert(file.id);
        }
        for n in 0..pieces {
            check_cancel()?;
            let offset = u64::from(n) * size;
            let count = size.min(file.size - offset);
            if stamp.size < offset + count {
                break;
            }
            buf.resize(count as usize, 0);
            for block in buf.chunks_mut(128 * 1024) {
                check_cancel()?;
                reader.read_exact(block)?;
                result.bytes_read += block.len() as u64;
            }
            if info.check_piece(start + n, &buf) {
                result.verified += count;
            } else {
                result.mismatched_pieces += 1;
                result.mismatched.insert(file.id);
            }
        }
        ensure!(
            stamp == read_stamp(&path, &reader.metadata()?, Some(&reader))?
                && inspect_file(&path)?.as_ref() == Some(&stamp),
            crate::i18n::text("Файл изменился во время проверки")
        );
        proof.audited(file.id, &reader, stamp);
    }
    ensure!(
        !result.missing.is_empty()
            || !result.mismatched.is_empty()
            || result.verified == meta.selected_size(&t.files),
        crate::i18n::text("Не удалось проверить все сегменты")
    );
    if result.problem().is_none() && proof.reusable() {
        result.resume = Some((Sha256::digest(bytes).into(), wanted, proof));
    }
    Ok(())
}
