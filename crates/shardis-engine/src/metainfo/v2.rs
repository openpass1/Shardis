//! BEP 52 file alignment, authenticated piece layers and 16 KiB Merkle leaves.
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, io,
    sync::Arc,
};

use ring::digest::{SHA256, digest};

use super::{
    Digests, FileSpec, Info, Scope, V1, Value, attributes, bencode, component, field, file_length,
    hybrid, invalid, padding_attribute, piece_size, private_scope,
};
use crate::{pieces::BLOCK_SIZE, wire::MAX_V2_PIECE_SIZE};

const BLOCK: usize = BLOCK_SIZE as usize;
const MAX_SLOTS: usize = 65_536;
const MAX_PIECES: usize = 65_536;
type Hash = [u8; 32];
type Dict<'a> = BTreeMap<&'a [u8], Value<'a>>;

/// One nonempty file. A single-piece file has just its root in `hashes`.
pub(crate) struct V2File {
    pub(crate) root: Hash,
    pub(crate) first_piece: u32,
    pub(crate) length: u64,
    pub(crate) hashes: Arc<[Hash]>,
}

#[derive(Default)]
pub(crate) struct V2Pieces {
    files: Vec<V2File>,
    by_root: BTreeMap<Hash, usize>,
    lengths: Arc<[u32]>,
    blocks_per_piece: usize,
    v1: Option<hybrid::V1Proof>,
}

impl fmt::Debug for V2Pieces {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("V2Pieces")
            .field("files", &self.files.len())
            .field("pieces", &self.len())
            .finish()
    }
}

impl V2Pieces {
    pub(crate) fn v1_hash(&self) -> Option<[u8; 20]> {
        self.v1.as_ref().map(|proof| proof.hash)
    }

    pub(crate) fn len(&self) -> usize {
        self.lengths.len()
    }

    pub(crate) fn lengths(&self) -> Arc<[u32]> {
        self.lengths.clone()
    }

    pub(crate) fn piece_len(&self, index: u32) -> u32 {
        self.lengths.get(index as usize).copied().unwrap_or(0)
    }

    pub(crate) fn files(&self) -> &[V2File] {
        &self.files
    }

    /// First occurrence. All occurrences share their authenticated hashes.
    pub(crate) fn file(&self, root: &Hash) -> Option<&V2File> {
        self.by_root.get(root).map(|&i| &self.files[i])
    }

    pub(crate) fn matches(&self, index: u32, data: &[u8]) -> bool {
        self.check(index, data).unwrap_or(false)
    }

    /// A disagreement between authenticated formats cannot be fixed by retrying a peer.
    pub(crate) fn check(&self, index: u32, data: &[u8]) -> io::Result<bool> {
        if data.is_empty() || data.len() != self.piece_len(index) as usize {
            return Ok(false);
        }
        let next = self
            .files()
            .partition_point(|file| file.first_piece <= index);
        let file = &self.files[next - 1];
        let expected = file.hashes[(index - file.first_piece) as usize];
        // A short standalone file has only the levels needed by its own
        // blocks. A short tail in a larger tree reaches the full piece layer.
        let width = if file.hashes.len() == 1 {
            data.len().div_ceil(BLOCK).next_power_of_two()
        } else {
            self.blocks_per_piece
        };
        let matches_v2 = merkle(0, width, &|i| {
            let start = i * BLOCK;
            if start >= data.len() {
                [0; 32]
            } else {
                sha256(&data[start..data.len().min(start + BLOCK)])
            }
        }) == expected;
        if let Some(proof) = &self.v1
            && proof.matches(index, data) != matches_v2
        {
            return Err(invalid("inconsistent hybrid piece hashes"));
        }
        Ok(matches_v2)
    }
}

fn sha256(bytes: &[u8]) -> Hash {
    digest(&SHA256, bytes).as_ref().try_into().unwrap()
}

// Width is a power of two, at most 2^16. No padded layer allocation.
fn merkle(start: usize, width: usize, leaf: &impl Fn(usize) -> Hash) -> Hash {
    if width == 1 {
        return leaf(start);
    }
    let half = width / 2;
    let left = merkle(start, half, leaf);
    let right = merkle(start + half, half, leaf);
    sha256([left, right].as_flattened())
}

fn dict<'a, 'b>(value: &'b Value<'a>) -> io::Result<&'b Dict<'a>> {
    match value {
        Value::Dict(fields) => Ok(fields),
        _ => Err(invalid("expected v2 dictionary")),
    }
}

pub(super) fn parse(
    info: &Value<'_>,
    raw: &[u8],
    layers: Option<&Value<'_>>,
    scope: Scope,
) -> io::Result<Info> {
    if info.get(b"piece layers").is_some() || attributes(info)? {
        return Err(invalid("misplaced v2 piece layers or padding"));
    }
    let private_scope = private_scope(info, Some(scope))?;
    let name = component(field(info, b"name", b"name.utf-8")?)?;
    let piece_size = piece_size(info)?;
    if !(BLOCK_SIZE..=MAX_V2_PIECE_SIZE).contains(&piece_size) || !piece_size.is_power_of_two() {
        return Err(invalid("invalid v2 piece length"));
    }
    let layers = dict(layers.ok_or_else(|| invalid("missing v2 piece layers"))?)?;
    let mut tree = Tree {
        layers,
        used_layers: 0,
        path_budget: bencode::MAX_BYTES,
        files: Vec::new(),
        lengths: Vec::new(),
        pieces: V2Pieces {
            blocks_per_piece: piece_size as usize / BLOCK,
            ..V2Pieces::default()
        },
        size: u64::from(piece_size),
        length: 0,
        payload: 0,
    };
    let root = info
        .get(b"file tree")
        .ok_or_else(|| invalid("missing v2 file tree"))?;
    tree.visit(root, &mut Vec::new())?;
    if tree.payload == 0 || tree.used_layers != layers.len() {
        return Err(invalid("empty torrent or unreferenced v2 piece layers"));
    }
    tree.pieces.lengths = tree.lengths.into();
    let has_files = info.get(b"files").is_some();
    let multi = if has_files || info.get(b"length").is_some() || info.get(b"pieces").is_some() {
        let (files, proof) =
            hybrid::parse(info, raw, &name, piece_size, &tree.files, tree.pieces.len())?;
        tree.files = files;
        tree.length = proof.length;
        tree.pieces.v1 = Some(proof);
        has_files
    } else {
        tree.files.len() != 1 || tree.files[0].path.len() != 1
    };
    let hash = sha256(raw);
    V1::from_v2(hash, tree.length, piece_size, &tree.pieces)?;
    Ok(Info {
        digests: Digests::V2 {
            hash,
            pieces: tree.pieces,
        },
        public_v1: None,
        private_scope,
        multi,
        name,
        files: tree.files,
        length: tree.length,
        payload_length: tree.payload,
        piece_size,
    })
}

struct Tree<'a, 'b> {
    layers: &'b Dict<'a>,
    used_layers: usize,
    path_budget: usize,
    files: Vec<FileSpec>,
    lengths: Vec<u32>,
    pieces: V2Pieces,
    size: u64,
    length: u64,
    payload: u64,
}

impl Tree<'_, '_> {
    fn visit(&mut self, node: &Value<'_>, path: &mut Vec<String>) -> io::Result<()> {
        let entries = dict(node)?;
        if let Some(properties) = node.get(b"") {
            if path.is_empty() || entries.len() != 1 {
                return Err(invalid("file at root or mixed file and directory"));
            }
            return self.add(properties, path);
        }
        if entries.is_empty() {
            return Err(invalid("empty v2 directory"));
        }
        // Sibling case collisions also cover files used as directories.
        let mut names = BTreeSet::new();
        for (&key, child) in entries {
            let part = component(&Value::Bytes(key))?;
            if !names.insert(part.to_uppercase()) {
                return Err(invalid("colliding v2 path components"));
            }
            path.push(part);
            self.visit(child, path)?;
            path.pop();
        }
        Ok(())
    }

    fn add(&mut self, props: &Value<'_>, path: &[String]) -> io::Result<()> {
        let len = file_length(props)?;
        // A v2 leaf gets its path exclusively from the enclosing tree.
        if props.get(b"path").is_some() || props.get(b"path.utf-8").is_some() {
            return Err(invalid("unexpected alternate v2 file path"));
        }
        if padding_attribute(props)? {
            return Err(invalid("explicit v2 padding file"));
        }
        // A small encoded tree can repeat a long directory prefix across
        // thousands of leaves. Bound the expanded paths before copying any.
        let cost = std::mem::size_of_val(path) + path.iter().map(String::len).sum::<usize>();
        self.path_budget = self
            .path_budget
            .checked_sub(cost)
            .ok_or_else(|| invalid("expanded v2 paths exceed budget"))?;
        let root = props.get(b"pieces root");
        if len == 0 {
            if root.is_some() {
                return Err(invalid("unexpected root on empty v2 file"));
            }
        } else {
            let root: Hash = root
                .and_then(Value::bytes)
                .and_then(|b| b.try_into().ok())
                .filter(|hash| *hash != [0; 32])
                .ok_or_else(|| invalid("missing or invalid v2 pieces root"))?;
            self.add_pieces(root, len)?;
            // Insert a gap only when another nonempty file follows.
            let aligned = self.length.next_multiple_of(self.size);
            if aligned != self.length {
                self.files.push(FileSpec {
                    len: aligned - self.length,
                    path: Vec::new(),
                    padding: true,
                });
            }
            // At most MAX_PIECES * 4 MiB, enforced before alignment.
            self.length = aligned + len;
            self.payload += len;
        }
        if self.files.len() >= MAX_SLOTS {
            return Err(invalid("too many v2 files"));
        }
        self.files.push(FileSpec {
            len,
            path: path.to_vec(),
            padding: false,
        });
        Ok(())
    }

    fn add_pieces(&mut self, root: Hash, length: u64) -> io::Result<()> {
        let count = length.div_ceil(self.size);
        if count > (MAX_PIECES - self.lengths.len()) as u64 {
            return Err(invalid("too many v2 pieces"));
        }
        let count = count as usize;
        let hashes = if let Some(original) = self.pieces.file(&root) {
            if original.length != length {
                return Err(invalid("inconsistent lengths for a repeated v2 root"));
            }
            original.hashes.clone()
        } else if count == 1 {
            Arc::from([root])
        } else {
            let raw = self
                .layers
                .get(root.as_slice())
                .and_then(Value::bytes)
                .filter(|b| b.len() == count * 32)
                .ok_or_else(|| invalid("missing or mis-sized v2 piece layer"))?;
            let (layer, _) = raw.as_chunks::<32>();
            if layer.contains(&[0; 32]) {
                return Err(invalid("missing v2 piece hash"));
            }
            // Beyond EOF the leaf hash is zero. At higher layers its
            // ancestors are hashes of pairs of zero subtrees, not zero.
            let mut pad = [0; 32];
            for _ in 0..self.pieces.blocks_per_piece.ilog2() {
                pad = sha256([pad, pad].as_flattened());
            }
            let actual = merkle(0, count.next_power_of_two(), &|i| {
                layer.get(i).copied().unwrap_or(pad)
            });
            if actual != root {
                return Err(invalid("v2 piece layer does not match file root"));
            }
            self.used_layers += 1;
            Arc::from(layer)
        };
        let file = V2File {
            first_piece: self.lengths.len() as u32,
            length,
            root,
            hashes,
        };
        self.pieces
            .by_root
            .entry(file.root)
            .or_insert(self.pieces.files.len());
        self.pieces.files.push(file);
        self.lengths
            .extend(std::iter::repeat_n(self.size as u32, count - 1));
        self.lengths.push(((length - 1) % self.size + 1) as u32);
        Ok(())
    }
}
