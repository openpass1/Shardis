use super::*;

fn file(path: &[&str], len: u64) -> FileSpec {
    FileSpec {
        len,
        path: path.iter().map(|s| (*s).to_owned()).collect(),
        padding: false,
    }
}

fn one(len: u64, size: Option<u32>) -> io::Result<Plan> {
    Plan::new("x", false, &[file(&["x"], len)], size, None, "")
}

fn hash(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

#[test]
fn public_fields_are_explicit_and_outside_the_exact_info_dictionary() {
    let url = "https://tracker.example.org/announce";
    let tracker = PublicTracker::parse(url).unwrap();
    let files = [file(&["я"], 1)];
    let plan = Plan::new("я", false, &files, None, Some(&tracker), "тест").unwrap();
    let bytes = plan.encode(&[*b"12345678901234567890"]).unwrap();
    let raw = "d6:lengthi1e4:name2:я12:piece lengthi16384e6:pieces20:12345678901234567890e";
    let expected = format!("d8:announce{}:{url}7:comment8:тест4:info{raw}e", url.len());
    assert_eq!(bytes, expected.as_bytes());
    let torrent = TorrentFile::parse(&bytes).unwrap();
    assert_eq!(torrent.hash, hash(raw.as_bytes()));
    assert_eq!(torrent.trackers[0].as_str(), url);
    let bare = Plan::new("я", false, &files, None, None, "").unwrap();
    let bytes = bare.encode(&[*b"12345678901234567890"]).unwrap();
    assert_eq!(bytes, format!("d4:info{raw}e").as_bytes());
    assert_eq!(TorrentFile::parse(&bytes).unwrap().hash, torrent.hash);
}

#[test]
fn directory_keeps_order_across_a_split_piece_and_a_trailing_empty_file() {
    let files = [
        file(&["я", "один"], u64::from(BLOCK_SIZE) - 1),
        file(&["a"], 2),
        file(&["пустой"], 0),
    ];
    let plan = Plan::new("набор", true, &files, None, None, "").unwrap();
    let mut first = vec![1; BLOCK_SIZE as usize];
    *first.last_mut().unwrap() = 2;
    let bytes = plan.encode(&[hash(&first), hash(&[3])]).unwrap();
    let (_, _, sorted) = bencode::torrent(&bytes).unwrap();
    assert!(sorted);
    let info = TorrentFile::parse(&bytes).unwrap().info;
    assert!(info.is_multi());
    assert_eq!(info.files(), &files);
    assert_eq!(info.name(), "набор");
    assert_eq!(plan.total(), u64::from(BLOCK_SIZE) + 1);
    assert!(info.check_piece(0, &first));
    assert!(info.check_piece(1, &[3]));
    assert!(!info.check_piece(2, &[]));
}

#[test]
fn exact_piece_count_and_no_missing_digests_even_on_an_exact_boundary() {
    let n = 2 * u64::from(BLOCK_SIZE);
    for (length, count) in [(n - 1, 2), (n, 2), (n + 1, 3)] {
        let plan = one(length, None).unwrap();
        assert_eq!(plan.piece_size(), BLOCK_SIZE);
        let mut pieces = vec![[1; 20]; count];
        assert!(plan.encode(&pieces).is_ok());
        assert!(plan.encode(&pieces[1..]).is_err());
        pieces.push(hash(&[]));
        assert!(plan.encode(&pieces).is_err());
        pieces.pop();
        pieces[1] = [0; 20];
        assert!(plan.encode(&pieces).is_err());
    }
}

#[test]
fn automatic_and_explicit_sizes_respect_the_wire_limits() {
    for size in [0, BLOCK_SIZE - 1, MAX_V1_PIECE_SIZE + 1] {
        assert!(one(1, Some(size)).is_err());
    }
    let small = u64::from(BLOCK_SIZE);
    assert_eq!(one(4096 * small, None).unwrap().piece_size(), BLOCK_SIZE);
    let next = one(4096 * small + 1, None).unwrap();
    assert_eq!(next.piece_size(), 2 * BLOCK_SIZE);
    assert!(one(small * 65_536 + 1, Some(BLOCK_SIZE)).is_err());
    let largest = u64::from(MAX_V1_PIECE_SIZE) * 65_536;
    let plan = one(largest, None).unwrap();
    assert_eq!(plan.piece_size(), MAX_V1_PIECE_SIZE);
    assert!(plan.encode(&vec![[1; 20]; 65_536]).is_ok());
    assert!(one(largest + 1, None).is_err());
    assert!(one(u64::MAX, None).is_err());
}

#[test]
fn reject_empty_padding_overflow_and_inconsistent_single_file_layouts() {
    let folder = |files: &[FileSpec]| Plan::new("root", true, files, None, None, "");
    assert!(folder(&[]).is_err());
    assert!(folder(&[file(&["a"], 0), file(&["b"], 0)]).is_err());
    assert!(folder(&[file(&["a"], u64::MAX), file(&["b"], 1)]).is_err());
    let mut pad = file(&["pad"], 1);
    pad.padding = true;
    assert!(folder(&[file(&["a"], 1), pad]).is_err());
    let single = |files: &[FileSpec]| Plan::new("a", false, files, None, None, "");
    assert!(single(&[file(&["b"], 1)]).is_err());
    assert!(single(&[file(&["a"], 1), file(&["b"], 2)]).is_err());
    assert!(single(&[file(&["dir", "a"], 1)]).is_err());
}

#[test]
fn ordinary_sources_must_not_turn_into_legacy_padding() {
    let marker = "x_____padding_file_a";
    let plan = |name: &str, path: &[&str]| Plan::new(name, true, &[file(path, 1)], None, None, "");
    assert!(plan(marker, &["a"]).is_err());
    assert!(plan("root", &[marker]).is_err());
    assert!(plan("root", &[marker, "file"]).is_err());
    assert!(plan("root", &["a"]).is_ok());
}

#[test]
fn reject_windows_aliases_absolute_paths_and_file_directory_conflicts() {
    let folder = |files: &[FileSpec]| Plan::new("root", true, files, None, None, "");
    for name in [
        "",
        ".",
        "..",
        "nul.txt",
        "LPT¹",
        "x.",
        "x ",
        "x:stream",
        r"C:\personal\file",
        r"\\server\share",
        "/secret",
        "folder/file",
    ] {
        assert!(check_name(name).is_err());
        assert!(folder(&[file(&[name], 1)]).is_err());
    }
    assert!(check_name(&"я".repeat(255)).is_ok());
    assert!(check_name(&"🗂".repeat(128)).is_err());
    assert!(folder(&[file(&["Я"], 1), file(&["я"], 1)]).is_err());
    assert!(folder(&[file(&["a"], 1), file(&["A", "b"], 1)]).is_err());
    assert!(folder(&[file(&[], 1)]).is_err());
    assert!(folder(&[file(&["x"; 100], 1)]).is_ok());
    assert!(folder(&[file(&["x"; 101], 1)]).is_err());
}

#[test]
fn keys_path_components_and_optional_fields_each_consume_the_value_budget() {
    let tracker = PublicTracker::parse("https://tracker.example.org/announce").unwrap();
    let mut files: Vec<_> = (0..11_000).map(|n| file(&[&n.to_string()], 1)).collect();
    // Even 11,000 entries at 40 bytes each fit the byte budget.
    assert!(Plan::new("root", true, &files, None, None, "").is_err());
    files.truncate(MAX_FILES);
    let plan = |files: &[FileSpec]| Plan::new("root", true, files, None, Some(&tracker), "x");
    // 11 fixed values + 4 optional + 10,920 * 6 + 1 extra path part.
    files[0].path.push("sub".into());
    let valid = plan(&files).unwrap();
    assert!(valid.encode(&[[1; 20]]).is_ok());
    files[1].path.push("sub".into());
    assert!(plan(&files).is_err());
    assert!(Plan::new("root", true, &files, None, None, "").is_ok());
}

#[test]
fn exact_byte_limit_counts_tracker_comment_and_every_hash_before_reading() {
    let tracker = PublicTracker::parse("https://tracker.example.org/announce").unwrap();
    let files = [file(&["x"], u64::from(BLOCK_SIZE) * 2)];
    let plan = |size, text: &str| Plan::new("x", false, &files, size, Some(&tracker), text);
    let fixed = Some(BLOCK_SIZE);
    let pieces = [[1; 20]; 2];
    // Keep the comment length prefix at seven decimal digits.
    let mut comment = "a".repeat(1_000_000);
    let probe = plan(fixed, &comment).unwrap().encode(&pieces).unwrap();
    comment.push_str(&"b".repeat(TorrentFile::MAX_BYTES - probe.len()));
    let exact = plan(fixed, &comment).unwrap().encode(&pieces).unwrap();
    assert_eq!(exact.len(), TorrentFile::MAX_BYTES);
    comment.push('c');
    assert!(plan(fixed, &comment).is_err());
    assert!(Plan::new("x", false, &files, fixed, None, &comment).is_ok());
    let automatic = plan(None, &comment).unwrap();
    assert_eq!(automatic.piece_size(), 2 * BLOCK_SIZE);
    assert!(automatic.encode(&pieces[..1]).is_ok());
    comment.push_str(&"d".repeat(20));
    assert!(plan(None, &comment).is_err());
}
