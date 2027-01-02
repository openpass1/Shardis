//! A library entry never authorizes seeding. Compare only the previously
//! verified file's identity and attributes. Don't open the other payloads
//! in a multi-file torrent or start a hash check on the engine thread.
use std::{collections::HashMap, path::Path, sync::Arc};

use stratum_core::Torrent;

use super::{Meta, Ownership, inspect_file, original, output};

/// Scope this cache to one catalog scan. A missing manifest will be tried
/// again on the next scan even if the torrent has stayed stopped throughout.
#[derive(Default)]
pub struct OriginalChecks {
    manifests: HashMap<(String, String), Option<Ownership>>,
}

/// A reference to a file in a pinned original manifest, not a byte counter
/// or the foreign client's claims about completed pieces.
#[derive(Clone, PartialEq, Eq)]
pub struct OriginalStamp {
    torrent: Arc<Torrent>,
    index: usize,
    id: u32,
    size: u64,
    rechecked: bool,
}

impl std::fmt::Debug for OriginalStamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OriginalStamp")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

/// Use the same path mapping as the read-only backend. A single file may
/// have been renamed locally. Padded torrents can have gaps in file IDs.
pub fn original_stamps(t: &Torrent, meta: &Meta, rechecked: bool) -> Option<Vec<OriginalStamp>> {
    let original = t.original.as_ref()?;
    if t.key != meta.key
        || !t.files.is_empty()
        || original.files.len() != meta.files.len()
        || (!meta.multi && meta.files.len() != 1)
        || original.files.iter().zip(&meta.files).any(|(name, file)| {
            if meta.multi {
                name != &file.name
            } else {
                name.contains('/')
            }
        })
    {
        return None;
    }
    let torrent = Arc::new(t.clone());
    Some(
        meta.files
            .iter()
            .enumerate()
            .map(|(index, file)| OriginalStamp {
                torrent: torrent.clone(),
                index,
                id: file.id,
                size: file.size,
                rechecked,
            })
            .collect(),
    )
}

impl OriginalStamp {
    pub fn matches(&self, path: &Path, checks: &mut OriginalChecks) -> bool {
        let t = &self.torrent;
        let Some(source) = t.original.as_ref() else {
            return false;
        };
        let Ok(root) = output(t) else {
            return false;
        };
        let name = source.files[self.index].replace('/', std::path::MAIN_SEPARATOR_STR);
        if root.join(name) != path {
            return false;
        }
        let key = (t.source.clone(), source.manifest_digest.clone());
        let Some(manifest) = checks
            .manifests
            .entry(key)
            .or_insert_with(|| original::manifest(t, source.files.len()).ok())
        else {
            return false;
        };
        let Some(expected) = manifest.files.get(&self.id) else {
            return false;
        };
        if !manifest.reused.contains(&self.id) || expected.size != self.size {
            return false;
        }
        let Ok(Some(current)) = inspect_file(path) else {
            return false;
        };
        // A fast import allows the engine to verify a new timestamp on
        // the same file. Stopped jobs have no live proof of that recheck.
        current == *expected
            || (self.rechecked
                && manifest
                    .imported
                    .as_ref()
                    .is_some_and(|markers| markers.len() == source.files.len())
                && current.size == self.size
                && expected.same_file(&current))
    }
}
