use super::*;
use shardis_engine::{storage::FileIo, wire::SwarmOptions};

#[path = "hybrid/wire.rs"]
mod wire;

const SIZE: usize = 4 * BLOCK;

fn sha1(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

fn single(name: &[u8], length: usize, root: Hash, hashes: &[u8]) -> Vec<u8> {
    dict(&[
        (b"file tree", dict(&[(b"abc", file(3, root))])),
        (b"length", integer(length)),
        (b"meta version", integer(2)),
        (b"name", string(name)),
        (b"piece length", integer(BLOCK)),
        (b"pieces", string(hashes)),
    ])
}

fn list(items: &[Vec<u8>]) -> Vec<u8> {
    [b"l".as_slice(), &items.concat(), b"e"].concat()
}

fn entry(name: &[u8], len: usize) -> Vec<u8> {
    dict(&[(b"length", integer(len)), (b"path", list(&[string(name)]))])
}

fn pad(len: usize) -> Vec<u8> {
    dict(&[
        (b"attr", string(b"p")),
        (b"length", integer(len)),
        (
            b"path",
            list(&[string(b".pad"), string(len.to_string().as_bytes())]),
        ),
    ])
}

fn multi(tree: Vec<u8>, files: &[Vec<u8>], pieces: &[[u8; 20]]) -> Vec<u8> {
    dict(&[
        (b"file tree", tree),
        (b"files", list(files)),
        (b"meta version", integer(2)),
        (b"name", string(b"folder")),
        (b"piece length", integer(SIZE)),
        (b"pieces", string(pieces.as_flattened())),
    ])
}

#[test]
fn both_identities_use_original_info_and_only_session_parsing_opts_in() -> io::Result<()> {
    let raw = single(b"abc", 3, sha(b"abc"), &sha1(b"abc"));
    let torrent = parse(raw.clone(), dict(&[]))?;
    let info = &torrent.info;
    assert!(info.is_v2() && info.is_hybrid() && !info.is_multi());
    assert_eq!(info.full_hash(), sha(&raw));
    assert_eq!(info.v1_hash(), Some(sha1(&raw)));
    assert_eq!(torrent.hash, sha1(&raw));
    // Independent libtorrent 2.1.3 torrent_info(...).info_hashes().
    assert_eq!(
        data_encoding::HEXLOWER.encode(&torrent.hash),
        "5548ec2d8dbaae59867f9bfa2b014581c0322fa6"
    );
    assert_eq!(
        data_encoding::HEXLOWER.encode(info.full_hash()),
        "2461755eb46352b44bf28a0843dc95177126496904ee960fba146d02e9b2104d"
    );
    assert!(info.check_piece(0, b"abc"));
    assert!(!info.check_piece(1, b"abc"));
    assert!(!info.check_piece(0, b"ab"));
    info.torrent()?;
    assert!(Info::parse(torrent.hash, &raw).is_err());
    let bytes = dict(&[(b"info", raw), (b"piece layers", dict(&[]))]);
    reject(TorrentFile::parse(&bytes));
    TorrentFile::parse_queued(&bytes, Scope::Loopback, info.full_hash())?;
    reject(TorrentFile::parse_queued(
        &bytes,
        Scope::Loopback,
        &torrent.hash,
    ));
    Ok(())
}

#[test]
fn neither_piece_hash_can_authorize_data_alone() -> io::Result<()> {
    struct Disk(&'static [u8; 3]);
    impl FileIo for Disk {
        fn read(&self, id: u32, offset: u64, out: &mut [u8]) -> io::Result<()> {
            assert_eq!((id, offset), (0, 0));
            out.copy_from_slice(self.0);
            Ok(())
        }

        fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            panic!("unexpected write during check")
        }
    }
    let raw = single(b"abc", 3, sha(b"abc"), &sha1(b"xyz"));
    let info = parse(raw, dict(&[]))?.info;
    let layout = Layout::new(&info, &[(0, 3)], &[])?;
    let torrent = info.torrent()?;
    let check =
        |data| torrent.check_storage(&layout, &Disk(data), &SwarmOptions::default(), |_| {});
    for data in [b"abc", b"xyz"] {
        assert!(!info.check_piece(0, data));
        assert!(matches!(check(data), Err(e) if e.kind() == ErrorKind::InvalidData));
    }
    // Neither hash matches arbitrary corruption. A new copy can still help.
    assert!(!check(b"bad")?.verified.has_piece(0));
    Ok(())
}

#[test]
fn private_hybrids_require_a_matching_tracker_scope() -> io::Result<()> {
    let mut raw = single(b"abc", 3, sha(b"abc"), &sha1(b"abc"));
    raw.pop();
    raw.extend_from_slice(b"7:privatei1ee");
    reject(parse(raw.clone(), dict(&[])));
    let bytes = dict(&[
        (b"announce", string(b"http://127.0.0.1/secret")),
        (b"info", raw),
        (b"piece layers", dict(&[])),
    ]);
    reject(TorrentFile::parse_for_session(&bytes, Scope::Public));
    let meta = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?.info;
    assert!(meta.is_private() && meta.is_hybrid());
    Ok(())
}

#[test]
fn a_single_file_in_a_declared_folder_remains_multi() -> io::Result<()> {
    let tree = dict(&[(b"abc", file(3, sha(b"abc")))]);
    let raw = multi(tree, &[entry(b"abc", 3)], &[sha1(b"abc")]);
    let info = parse(raw, dict(&[]))?.info;
    assert!(info.is_hybrid() && info.is_multi());
    assert_eq!(info.name(), "folder");
    assert_eq!(info.files()[0].path, ["abc"]);
    assert_eq!(info.length(), 3);
    assert!(info.check_piece(0, b"abc"));
    Ok(())
}

#[test]
fn exact_v1_order_and_declared_padding_only_in_sha1() -> io::Result<()> {
    let empty = dict(&[(b"", dict(&[(b"length", integer(0))]))]);
    let tree = dict(&[
        (b"a", file(1, sha(b"a"))),
        (b"b", empty.clone()),
        (b"c", empty),
        (b"d", file(1, sha(b"d"))),
    ]);
    let mut files = vec![
        entry(b"a", 1),
        entry(b"b", 0),
        pad(SIZE - 1),
        entry(b"c", 0),
        entry(b"d", 1),
    ];
    let padded = |byte| {
        let mut data = vec![0; SIZE];
        data[0] = byte;
        data
    };
    let first = sha1(&padded(b'a'));
    for final_pad in [false, true] {
        if final_pad {
            files.push(pad(SIZE - 1));
        }
        let last = if final_pad {
            sha1(&padded(b'd'))
        } else {
            sha1(b"d")
        };
        let raw = multi(tree.clone(), &files, &[first, last]);
        let info = parse(raw, dict(&[]))?.info;
        assert_eq!(info.payload_length(), 2);
        assert_eq!(
            info.length(),
            (if final_pad { 2 * SIZE } else { SIZE + 1 }) as u64
        );
        assert_eq!(info.files().len(), files.len());
        assert!(info.files()[2].padding);
        assert_eq!(info.files()[2].path, [".pad", "65535"]);
        if final_pad {
            assert_eq!(info.files()[2], info.files()[5]);
        }
        assert_eq!(
            Layout::new(&info, &[(0, 1), (1, 0), (3, 0), (4, 1)], &[])?.selected_bytes(),
            2
        );
        assert!(info.check_piece(0, b"a") && info.check_piece(1, b"d"));
        assert!(!info.check_piece(0, &padded(b'a')));
        assert!(!info.check_piece(1, &padded(b'd')));
    }
    let raw = multi(tree, &files, &[sha1(b"a"), sha1(b"d")]);
    let info = parse(raw, dict(&[]))?.info;
    assert!(!info.check_piece(0, b"a") && !info.check_piece(1, b"d"));
    Ok(())
}

#[test]
fn short_tail_uses_authenticated_piece_layer_and_virtual_v1_pad() -> io::Result<()> {
    let data = vec![42; SIZE];
    let block = sha(&data[..BLOCK]);
    let first = join(join(block, block), join(block, block));
    let tail = join(join(sha(b"x"), [0; 32]), join([0; 32], [0; 32]));
    let root = join(first, tail);
    let tree = dict(&[(b"x", file(SIZE + 1, root))]);
    let mut padded = vec![0; SIZE];
    padded[0] = b'x';
    let raw = multi(
        tree,
        &[entry(b"x", SIZE + 1), pad(SIZE - 1)],
        &[sha1(&data), sha1(&padded)],
    );
    reject(parse(raw.clone(), dict(&[])));
    let layers = dict(&[(&root, string(&[first, tail].concat()))]);
    let info = parse(raw, layers)?.info;
    assert!(info.check_piece(0, &data));
    assert!(info.check_piece(1, b"x"));
    assert!(!info.check_piece(1, &padded));
    Ok(())
}

#[test]
fn inconsistent_single_file_names_lengths_and_piece_counts_are_rejected() {
    let root = sha(b"abc");
    let hash = sha1(b"abc");
    for raw in [
        single(b"ABC", 3, root, &hash),
        single(b"abc", 2, root, &hash),
        single(b"abc", 3, root, &[]),
        single(b"abc", 3, root, &hash[..19]),
        single(b"abc", 3, root, &[hash, hash].concat()),
    ] {
        reject(parse(raw, dict(&[])));
    }
}

#[test]
fn inconsistent_files_and_malformed_padding_are_rejected() {
    let tree = dict(&[(b"a", file(1, sha(b"a"))), (b"b", file(1, sha(b"b")))]);
    let a = || entry(b"a", 1);
    let b = || entry(b"b", 1);
    let gap = || pad(SIZE - 1);
    for files in [
        vec![a(), b()],
        vec![a(), gap()],
        vec![b(), gap(), a()],
        vec![a(), gap(), entry(b"B", 1)],
        vec![a(), gap(), entry(b"b", 2)],
        vec![a(), gap(), b(), entry(b"extra", 0)],
        vec![gap(), a(), gap(), b()],
        vec![a(), pad(0), gap(), b()],
        vec![a(), pad(SIZE - 2), b()],
        vec![a(), pad(SIZE), b()],
        vec![a(), pad(1), pad(SIZE - 2), b()],
        vec![a(), gap(), gap(), b()],
        vec![a(), entry(b".pad", SIZE - 1), b()],
        vec![a(), gap(), b(), pad(1)],
        vec![a(), gap(), b(), gap(), pad(SIZE)],
    ] {
        reject(parse(multi(tree.clone(), &files, &[[1; 20]; 2]), dict(&[])));
    }
}
