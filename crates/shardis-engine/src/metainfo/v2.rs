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
pub(crate) const MAX_PIECES: usize = 65_536;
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
        let actual = piece_root(data, self.blocks_per_piece, file.hashes.len() == 1);
        let matches_v2 = actual == expected;
        if let Some(proof) = &self.v1
            && proof.matches(index, data) != matches_v2
        {
            return Err(invalid("inconsistent hybrid piece hashes"));
        }
        Ok(matches_v2)
    }
}

// A short standalone file needs only the levels covering its own blocks.
// A short tail in a larger tree must reach the full piece layer.
pub(crate) fn piece_root(data: &[u8], blocks_per_piece: usize, single: bool) -> Hash {
    let width = if single {
        data.len().div_ceil(BLOCK).next_power_of_two()
    } else {
        blocks_per_piece
    };
    merkle(0, width, &|i| {
        let start = i * BLOCK;
        if start >= data.len() {
            [0; 32]
        } else {
            sha256(&data[start..data.len().min(start + BLOCK)])
        }
    })
}

pub(crate) fn file_root(hashes: &[Hash], pad: Hash) -> Hash {
    merkle(0, hashes.len().next_power_of_two(), &|i| {
        hashes.get(i).copied().unwrap_or(pad)
    })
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
    let layers = dict(layers.ok_or_else(|| invalid("missing v2 piece layers"))?)?;
    let plan = layout(info, raw, scope)?;
    plan.authenticate(layers.len(), |root| {
        layers.get(root.as_slice()).and_then(Value::bytes)
    })
}

/// The checked layout is deliberately opaque until the external piece layers
/// have been authenticated. A draft can never be opened as a torrent.
pub(crate) struct LayerPlan {
    hash: Hash,
    private_scope: Option<Scope>,
    multi: bool,
    name: String,
    piece_size: u32,
    tree: Tree,
}

fn layout(info: &Value<'_>, raw: &[u8], scope: Scope) -> io::Result<LayerPlan> {
    if info.get(b"piece layers").is_some() || attributes(info)? {
        return Err(invalid("misplaced v2 piece layers or padding"));
    }
    let private_scope = private_scope(info, Some(scope))?;
    let name = component(field(info, b"name", b"name.utf-8")?)?;
    let piece_size = piece_size(info)?;
    if !(BLOCK_SIZE..=MAX_V2_PIECE_SIZE).contains(&piece_size) || !piece_size.is_power_of_two() {
        return Err(invalid("invalid v2 piece length"));
    }
    let mut tree = Tree {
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
    if tree.payload == 0 {
        return Err(invalid("empty v2 torrent"));
    }
    tree.pieces.lengths = std::mem::take(&mut tree.lengths).into();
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
    Ok(LayerPlan {
        hash,
        private_scope,
        multi,
        name,
        piece_size,
        tree,
    })
}

impl LayerPlan {
    /// Hashes have already matched the requested topics. Admit public v2
    /// and hybrid layouts only, before sending any BEP 52 hash requests.
    pub(crate) fn for_magnet(
        raw: &[u8],
        scope: Scope,
        require_v1: bool,
        require_v2: bool,
    ) -> io::Result<Option<Self>> {
        let data = [b"d4:info".as_slice(), raw, b"e"].concat();
        let (fields, inner, sorted) = bencode::torrent(&data)?;
        if inner.len() != raw.len() {
            return Err(invalid("unexpected bytes after magnet info"));
        }
        let info = fields.get(b"info").unwrap();
        if !require_v2 && info.get(b"meta version").is_none() {
            return Ok(None);
        }
        if !sorted || !matches!(info.get(b"meta version"), Some(Value::Int(2))) {
            return Err(invalid("expected ordered v2 metadata"));
        }
        private_scope(info, None)?;
        super::check_new_paths(info)?;
        let plan = layout(info, raw, scope)?;
        if require_v1 && plan.tree.pieces.v1_hash().is_none() {
            return Err(invalid("btih requires v1 or hybrid metadata"));
        }
        // Account for the exact bencoded dictionary, including root keys,
        // before any remote layer data is requested or allocated.
        let mut size = data.len() + b"12:piece layersde".len();
        for (_, count) in plan.requests() {
            let bytes = count * 32;
            size += 35 + bytes.to_string().len() + 1 + bytes;
        }
        if size > bencode::MAX_BYTES {
            return Err(invalid("v2 metadata and layers exceed 2 MiB"));
        }
        Ok(Some(plan))
    }

    pub(crate) fn level(&self) -> u32 {
        self.tree.pieces.blocks_per_piece.ilog2()
    }

    pub(crate) fn requests(&self) -> impl Iterator<Item = (Hash, usize)> + '_ {
        let pieces = &self.tree.pieces;
        pieces.by_root.iter().filter_map(move |(&root, &index)| {
            let file = &pieces.files[index];
            let count = file.length.div_ceil(self.tree.size) as usize;
            (count > 1).then_some((root, count))
        })
    }

    /// Check the padded tail and the sibling path of one aligned BEP 52
    /// range. The complete unpadded layer is also checked by authenticate.
    pub(crate) fn check_range(
        &self,
        root: Hash,
        index: usize,
        real: usize,
        hashes: &[Hash],
        siblings: &[Hash],
    ) -> io::Result<()> {
        let pad = padding(self.level());
        if hashes[real..].iter().any(|&hash| hash != pad) {
            return Err(invalid("invalid v2 hash padding"));
        }
        let mut node = merkle(0, hashes.len(), &|i| hashes[i]);
        let mut position = index / hashes.len();
        for &sibling in siblings {
            let pair = if position & 1 == 0 {
                [node, sibling]
            } else {
                [sibling, node]
            };
            node = sha256(pair.as_flattened());
            position >>= 1;
        }
        if node != root {
            return Err(invalid("invalid v2 hash proof"));
        }
        Ok(())
    }

    pub(crate) fn finish(self, layers: &BTreeMap<Hash, Vec<u8>>) -> io::Result<Info> {
        self.authenticate(layers.len(), |root| layers.get(root).map(Vec::as_slice))
    }

    fn authenticate<'a>(
        mut self,
        supplied: usize,
        layer: impl Fn(&Hash) -> Option<&'a [u8]>,
    ) -> io::Result<Info> {
        let pad = padding(self.level());
        let pieces = &mut self.tree.pieces;
        let mut used = 0;
        for i in 0..pieces.files.len() {
            let file = &pieces.files[i];
            if !file.hashes.is_empty() {
                continue;
            }
            let first = pieces.by_root[&file.root];
            if first != i {
                pieces.files[i].hashes = pieces.files[first].hashes.clone();
                continue;
            }
            let count = file.length.div_ceil(self.tree.size) as usize;
            let raw = layer(&file.root)
                .filter(|b| b.len() == count * 32)
                .ok_or_else(|| invalid("missing or mis-sized v2 piece layer"))?;
            let (hashes, _) = raw.as_chunks::<32>();
            if hashes.contains(&[0; 32]) {
                return Err(invalid("missing v2 piece hash"));
            }
            if file_root(hashes, pad) != file.root {
                return Err(invalid("v2 piece layer does not match file root"));
            }
            pieces.files[i].hashes = Arc::from(hashes);
            used += 1;
        }
        if used != supplied {
            return Err(invalid("unreferenced v2 piece layers"));
        }
        Ok(Info {
            digests: Digests::V2 {
                hash: self.hash,
                pieces: self.tree.pieces,
            },
            public_v1: None,
            private_scope: self.private_scope,
            multi: self.multi,
            name: self.name,
            files: self.tree.files,
            length: self.tree.length,
            payload_length: self.tree.payload,
            piece_size: self.piece_size,
        })
    }
}

// Beyond EOF the leaf hash is zero. Higher layers hash pairs of pad subtrees.
pub(crate) fn padding(level: u32) -> Hash {
    let mut pad = [0; 32];
    for _ in 0..level {
        pad = sha256([pad, pad].as_flattened());
    }
    pad
}

impl V2Pieces {
    pub(super) fn write_layers(&self, out: &mut Vec<u8>) {
        let layers = self
            .by_root
            .iter()
            .map(|(root, &i)| (root, self.files[i].hashes.as_ref()));
        write_layers(out, layers);
    }
}

pub(crate) fn write_layers<'a>(
    out: &mut Vec<u8>,
    layers: impl IntoIterator<Item = (&'a Hash, &'a [Hash])>,
) {
    out.extend_from_slice(b"12:piece layersd");
    for (root, hashes) in layers {
        if hashes.len() > 1 {
            out.extend_from_slice(b"32:");
            out.extend_from_slice(root);
            out.extend(format!("{}:", hashes.len() * 32).bytes());
            out.extend_from_slice(hashes.as_flattened());
        }
    }
    out.push(b'e');
}

struct Tree {
    path_budget: usize,
    files: Vec<FileSpec>,
    lengths: Vec<u32>,
    pieces: V2Pieces,
    size: u64,
    length: u64,
    payload: u64,
}

impl Tree {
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
            // The piece layer lives outside the authenticated info dictionary.
            Arc::default()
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
