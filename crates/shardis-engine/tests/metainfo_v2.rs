//! BEP 52 metadata is fully checked before any discovery or file access.
use std::io::{self, ErrorKind};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA256, digest};
use shardis_engine::{
    metainfo::{Info, TorrentFile},
    network::Scope,
    storage::Layout,
};

const BLOCK: usize = 16 * 1024;
type Hash = [u8; 32];

fn sha(data: &[u8]) -> Hash {
    digest(&SHA256, data).as_ref().try_into().unwrap()
}

fn join(a: Hash, b: Hash) -> Hash {
    sha(&[a, b].concat())
}

fn string(s: &[u8]) -> Vec<u8> {
    [format!("{}:", s.len()).as_bytes(), s].concat()
}

fn integer(n: usize) -> Vec<u8> {
    format!("i{n}e").into_bytes()
}

// Keep explicit order to exercise canonical and malformed inputs.
fn dict(fields: &[(&[u8], Vec<u8>)]) -> Vec<u8> {
    let mut result = vec![b'd'];
    for (key, value) in fields {
        result.extend(string(key));
        result.extend(value);
    }
    result.push(b'e');
    result
}

fn file(len: usize, root: Hash) -> Vec<u8> {
    dict(&[(
        b"",
        dict(&[(b"length", integer(len)), (b"pieces root", string(&root))]),
    )])
}

fn info(tree: Vec<u8>, size: usize) -> Vec<u8> {
    dict(&[
        (b"file tree", tree),
        (b"meta version", integer(2)),
        (b"name", string(b"abc")),
        (b"piece length", integer(size)),
    ])
}

fn parse(raw: Vec<u8>, layers: Vec<u8>) -> io::Result<TorrentFile> {
    TorrentFile::parse_for_session(
        &dict(&[(b"info", raw), (b"piece layers", layers)]),
        Scope::Loopback,
    )
}

fn reject(result: io::Result<TorrentFile>) {
    assert!(matches!(result, Err(e) if e.kind() == ErrorKind::InvalidData));
}

#[test]
fn v2_identity_is_the_complete_original_sha256_and_only_session_parsing_opts_in() -> io::Result<()>
{
    let raw = info(dict(&[(b"abc", file(3, sha(b"abc")))]), BLOCK);
    let bytes = dict(&[(b"info", raw.clone()), (b"piece layers", dict(&[]))]);
    let torrent = TorrentFile::parse_for_session(&bytes, Scope::Public)?;
    let meta = &torrent.info;
    assert!(meta.is_v2() && !meta.is_multi() && !meta.is_private());
    assert!(!meta.is_hybrid());
    assert_eq!(meta.v1_hash(), None);
    assert_eq!(
        (meta.length(), meta.payload_length(), meta.piece_size()),
        (3, 3, BLOCK as u32)
    );
    assert_eq!(meta.full_hash(), sha(&raw));
    // Independent libtorrent 2.1.3 torrent_info(...).info_hashes().v2.
    assert_eq!(
        data_encoding::HEXLOWER.encode(meta.full_hash()),
        "12da356577ff1f2955be1ba699ea0dcc5a4603e6c1b4d69c419c4c66c5a355b8"
    );
    assert_eq!(torrent.hash, meta.full_hash()[..20]);
    // A wire prefix is not a durable queue identity.
    TorrentFile::parse_queued(&bytes, Scope::Public, meta.full_hash())?;
    reject(TorrentFile::parse_queued(
        &bytes,
        Scope::Public,
        &torrent.hash,
    ));
    let mut changed = sha(&raw);
    changed[31] ^= 1;
    reject(TorrentFile::parse_queued(&bytes, Scope::Public, &changed));
    assert!(meta.check_piece(0, b"abc"));
    assert!(!meta.check_piece(0, b"abd"));
    assert!(!meta.check_piece(0, b"ab"));
    assert!(!meta.check_piece(1, &[]));
    assert!(!meta.check_piece(u32::MAX, b"abc"));
    meta.torrent()?;
    reject(TorrentFile::parse(&bytes));
    let old = digest(&SHA1_FOR_LEGACY_USE_ONLY, &raw);
    assert!(Info::parse(old.as_ref().try_into().unwrap(), &raw).is_err());
    reject(TorrentFile::parse_for_session(
        &dict(&[(b"info", raw)]),
        Scope::Loopback,
    ));
    Ok(())
}

#[test]
fn real_file_tails_exclude_gaps_and_use_the_correct_merkle_depth() -> io::Result<()> {
    let size = 2 * BLOCK;
    let data = vec![0x31; size];
    let large = join(sha(&data[..BLOCK]), sha(&data[BLOCK..]));
    let short = sha(b"x");
    let tail = join(short, [0; 32]);
    let pad = join([0; 32], [0; 32]);
    let root = join(join(large, large), join(tail, pad));
    let length = 2 * size + 1;
    let tree = dict(&[
        (b"a", file(1, short)),
        (b"b", dict(&[(b"child", file(length, root))])),
        (b"c", file(length, root)),
        (b"empty", dict(&[(b"", dict(&[(b"length", integer(0))]))])),
    ]);
    let layers = dict(&[(&root, string(&[large, large, tail].concat()))]);
    let torrent = parse(info(tree, size), layers)?;
    let meta = &torrent.info;
    assert!(meta.is_multi());
    assert_eq!(meta.length(), (6 * size + 1) as u64);
    assert_eq!(meta.payload_length(), (2 * length + 1) as u64);
    assert_eq!(meta.files().len(), 6);
    assert_eq!(meta.files()[2].path, ["b", "child"]);
    for id in [1, 3] {
        assert!(meta.files()[id].padding);
        assert_eq!(meta.files()[id].len, (size - 1) as u64);
    }
    let layout = Layout::new(
        meta,
        &[(0, 1), (2, length as u64), (4, length as u64), (5, 0)],
        &[],
    )?;
    assert_eq!(layout.selected_bytes(), meta.payload_length());
    for index in [0, 3, 6] {
        assert!(meta.check_piece(index, b"x"));
        assert!(!meta.check_piece(index, b"x\0"));
    }
    for index in [1, 2, 4, 5] {
        assert!(meta.check_piece(index, &data));
        assert!(!meta.check_piece(index, b"x"));
    }
    Ok(())
}

#[test]
fn small_files_use_only_their_own_tree_height() -> io::Result<()> {
    let mut bytes = vec![3; 2 * BLOCK + 1];
    let h = sha(&bytes[..BLOCK]);
    let root = join(join(h, h), join(sha(&[3]), [0; 32]));
    let raw = info(dict(&[(b"abc", file(bytes.len(), root))]), 8 * BLOCK);
    let meta = parse(raw, dict(&[]))?.info;
    assert!(meta.check_piece(0, &bytes));
    bytes[2 * BLOCK] ^= 1;
    assert!(!meta.check_piece(0, &bytes));
    Ok(())
}

#[test]
fn reject_missing_forged_wrong_height_or_unreferenced_layers() {
    let a = sha(b"a");
    let b = sha(b"b");
    let root = join(a, b);
    let raw = info(dict(&[(b"abc", file(BLOCK + 1, root))]), BLOCK);
    let layer = [a, b].concat();
    for layers in [
        b"le".to_vec(),
        dict(&[]),
        dict(&[(&root, integer(1))]),
        dict(&[(&root, string(&a))]),
        dict(&[(&root, string(&layer[..63]))]),
        dict(&[(&root, string(&[a, b, b].concat()))]),
        dict(&[(&root, string(&[b, a].concat()))]),
        dict(&[(&root[..31], string(&layer))]),
        dict(&[(&root, string(&layer)), (&[255; 32], string(&layer))]),
    ] {
        reject(parse(raw.clone(), layers));
    }
    let layers = dict(&[(&root, string(&layer))]);
    reject(parse(
        info(dict(&[(b"x", file(BLOCK, root))]), BLOCK),
        layers.clone(),
    ));
    let conflict = dict(&[(b"x", file(BLOCK + 1, root)), (b"y", file(BLOCK + 2, root))]);
    reject(parse(info(conflict, BLOCK), layers));
}

#[test]
fn canonical_order_version_and_complete_v1_fields_are_required() {
    let data = file(3, sha(b"abc"));
    let tree = dict(&[(b"x", data.clone())]);
    let prefix = |field: &[u8], value| {
        let mut fields = [
            (b"file tree".as_slice(), tree.clone()),
            (b"meta version", integer(2)),
            (b"name", string(b"x")),
            (b"piece length", integer(BLOCK)),
            (field, value),
        ];
        fields.sort_by_key(|pair| pair.0);
        dict(&fields)
    };
    for raw in [
        prefix(b"length", integer(3)),
        prefix(b"files", b"le".to_vec()),
        prefix(b"pieces", string(&[1; 20])),
        prefix(b"piece layers", dict(&[])),
        prefix(b"meta version", integer(2)),
        info(dict(&[(b"z", data.clone()), (b"a", data.clone())]), BLOCK),
        dict(&[
            (b"meta version", integer(2)),
            (b"file tree", tree.clone()),
            (b"name", string(b"x")),
            (b"piece length", integer(BLOCK)),
        ]),
    ] {
        reject(parse(raw, dict(&[])));
    }
    for invalid in [0, BLOCK / 2, 3 * BLOCK, 8 * 1024 * 1024] {
        reject(parse(info(tree.clone(), invalid), dict(&[])));
    }
    for version in [integer(0), integer(1), integer(3), string(b"2")] {
        let raw = dict(&[
            (b"file tree", tree.clone()),
            (b"meta version", version),
            (b"name", string(b"x")),
            (b"piece length", integer(BLOCK)),
        ]);
        reject(parse(raw, dict(&[])));
    }
}

#[test]
fn nested_dictionaries_are_canonical_even_in_unknown_extensions() -> io::Result<()> {
    let make = |extra| {
        let props = dict(&[
            (b"extension", extra),
            (b"length", integer(3)),
            (b"pieces root", string(&sha(b"abc"))),
        ]);
        info(dict(&[(b"x", dict(&[(b"", props)]))]), BLOCK)
    };
    let sorted = make(dict(&[(b"a", integer(0)), (b"z", integer(1))]));
    let hash = sha(&sorted);
    assert_eq!(parse(sorted, dict(&[]))?.info.full_hash(), hash);
    let unsorted = make(dict(&[(b"z", integer(1)), (b"a", integer(0))]));
    reject(parse(unsorted, dict(&[])));
    let duplicate = make(dict(&[(b"a", integer(0)), (b"a", integer(1))]));
    reject(parse(duplicate, dict(&[])));
    for key in [b"path".as_slice(), b"path.utf-8"] {
        let props = dict(&[
            (b"length", integer(3)),
            (key, b"l2:..e".to_vec()),
            (b"pieces root", string(&sha(b"abc"))),
        ]);
        let tree = dict(&[(b"x", dict(&[(b"", props)]))]);
        reject(parse(info(tree, BLOCK), dict(&[])));
    }
    Ok(())
}

#[test]
fn malformed_leaves_symlinks_and_windows_collisions_are_rejected() {
    let valid = file(3, sha(b"abc"));
    let dir = dict(&[(b"a", valid.clone())]);
    for key in [
        "..", ".", "x/y", "x\\y", "ab:", "NUL.txt", "aux ", "x.", "LPT¹", "\0",
    ] {
        reject(parse(
            info(dict(&[(key.as_bytes(), valid.clone())]), BLOCK),
            dict(&[]),
        ));
    }
    let props = |attr| {
        dict(&[
            (b"attr", string(attr)),
            (b"length", integer(3)),
            (b"pieces root", string(&sha(b"abc"))),
        ])
    };
    for tree in [
        dict(&[]),
        valid.clone(), // a leaf cannot be the root of the tree
        dict(&[(b"\xff", valid.clone())]),
        dict(&[(b"A", valid.clone()), (b"a", dir.clone())]),
        dict(&[(b"A", dir.clone()), (b"a", dir.clone())]),
        dict(&[(b"a", file(0, sha(b"abc"))), (b"b", valid.clone())]),
        dict(&[(b"a", file(3, [0; 32]))]),
        dict(&[(b"a", dict(&[(b"", props(b"l"))]))]),
        dict(&[(b"a", dict(&[(b"", props(b"p"))]))]),
        dict(&[(b"a", dict(&[(b"", props(b"x")), (b"b", valid.clone())]))]),
        dict(&[(b"a", dict(&[(b"", dict(&[(b"length", integer(3))]))]))]),
        dict(&[(b"a", dict(&[(b"", dict(&[(b"length", integer(0))]))]))]),
        dict(&[(b"a", dict(&[])), (b"b", valid.clone())]),
    ] {
        reject(parse(info(tree, BLOCK), dict(&[])));
    }
}

#[test]
fn private_v2_uses_the_same_closed_tracker_policy_as_private_v1() -> io::Result<()> {
    let mut raw = info(dict(&[(b"x", file(3, sha(b"abc")))]), BLOCK);
    raw.pop();
    raw.extend_from_slice(b"7:privatei1ee");
    reject(parse(raw.clone(), dict(&[])));
    let tracker = string(b"http://127.0.0.1/secret");
    let content = dict(&[
        (b"announce", tracker.clone()),
        (b"info", raw.clone()),
        (b"piece layers", dict(&[])),
    ]);
    let torrent = TorrentFile::parse_for_session(&content, Scope::Loopback)?;
    assert!(torrent.info.is_private() && torrent.info.is_v2());
    assert_eq!(torrent.trackers.len(), 1);
    reject(TorrentFile::parse(&content));
    let error = TorrentFile::parse_for_session(&content, Scope::Public)
        .err()
        .unwrap();
    assert!(!format!("{error:?}").contains("secret"));
    let invalid_list = dict(&[
        (b"announce", tracker),
        (b"announce-list", b"le".to_vec()),
        (b"info", raw),
        (b"piece layers", dict(&[])),
    ]);
    reject(TorrentFile::parse_for_session(
        &invalid_list,
        Scope::Loopback,
    ));
    Ok(())
}

fn repeated(count: usize, entry: &[u8]) -> Vec<u8> {
    let mut tree = vec![b'd'];
    for i in 0..count {
        tree.extend(string(format!("{i:05}").as_bytes()));
        tree.extend(entry);
    }
    tree.push(b'e');
    tree
}

#[test]
fn shared_roots_cannot_multiply_the_piece_or_expanded_path_budget() -> io::Result<()> {
    let leaf = sha(&vec![1; BLOCK]);
    let mut root = leaf;
    for _ in 0..10 {
        root = join(root, root);
    }
    let layers = dict(&[(&root, string(&leaf.repeat(1024)))]);
    let big = file(1024 * BLOCK, root);
    let ok = parse(info(repeated(64, &big), BLOCK), layers.clone())?;
    assert_eq!(ok.info.length(), 65_536 * BLOCK as u64);
    assert!(ok.info.check_piece(65_535, &vec![1; BLOCK]));
    reject(parse(info(repeated(65, &big), BLOCK), layers));
    let mut deep = file(1, sha(b"x"));
    for _ in 0..40 {
        deep = dict(&[(b"a", deep)]);
    }
    reject(parse(info(deep, BLOCK), dict(&[])));
    let mut wide = repeated(4096, &file(1, sha(b"x")));
    for _ in 0..3 {
        wide = dict(&[(&[b'a'; 240], wide)]);
    }
    reject(parse(info(wide, BLOCK), dict(&[])));
    Ok(())
}

#[test]
fn unsorted_v1_still_accepts_raw_bytes_and_checks_exact_piece_length() -> io::Result<()> {
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, b"abc");
    let raw = dict(&[
        (b"name", string(b"abc")),
        (b"length", integer(3)),
        (b"piece length", integer(BLOCK)),
        (b"pieces", string(hash.as_ref())),
    ]);
    let torrent = TorrentFile::parse(&dict(&[(b"info", raw)]))?;
    assert!(!torrent.info.is_v2() && !torrent.info.is_multi());
    assert!(!torrent.info.is_hybrid());
    assert_eq!(torrent.info.v1_hash(), Some(torrent.hash));
    assert_eq!(torrent.info.full_hash(), torrent.hash);
    assert_eq!(torrent.info.length(), torrent.info.payload_length());
    assert!(torrent.info.check_piece(0, b"abc"));
    assert!(!torrent.info.check_piece(0, b"ab"));
    assert!(!torrent.info.check_piece(1, b"abc"));
    Ok(())
}

#[path = "metainfo_v2/hybrid.rs"]
mod hybrid;
#[path = "metainfo_v2/requests.rs"]
mod requests;
