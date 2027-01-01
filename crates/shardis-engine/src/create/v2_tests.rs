use super::*;
use crate::{bencode::Value, wire::MAX_V2_PIECE_SIZE};

fn file(path: &[&str], len: u64) -> FileSpec {
    FileSpec {
        len,
        path: path.iter().map(|s| (*s).to_owned()).collect(),
        padding: false,
    }
}

fn one(len: u64, size: Option<u32>) -> io::Result<Plan> {
    Plan::new_v2("x", false, &[file(&["x"], len)], size, None, "")
}

fn stream(plan: &Plan, data: &[u8], chunk: usize) -> io::Result<Vec<u8>> {
    let mut hasher = plan.hasher();
    for bytes in data.chunks(chunk) {
        hasher.update(bytes)?;
    }
    hasher.finish()
}

#[test]
fn single_file_has_no_v1_fields_or_layer_and_hashes_only_info() -> io::Result<()> {
    let tracker = PublicTracker::parse("https://tracker.example.org/announce")?;
    let files = [file(&["x"], 3)];
    let size = Some(65_536);
    let plan = Plan::new_v2("x", false, &files, size, Some(&tracker), "тест")?;
    let bytes = stream(&plan, b"abc", 1)?;
    let mut raw = b"d9:file treed1:xd0:d6:lengthi3e11:pieces root32:".to_vec();
    raw.extend_from_slice(digest(&SHA256, b"abc").as_ref());
    raw.extend_from_slice(b"eee12:meta versioni2e4:name1:x12:piece lengthi65536ee");
    let bare = stream(&one(3, size)?, b"abc", 3)?;
    let expected = [b"d4:info".as_slice(), &raw, b"12:piece layersdee"].concat();
    assert_eq!(bare, expected);
    let (fields, info, sorted) = bencode::torrent(&bytes)?;
    assert!(sorted);
    assert_eq!(info, raw);
    let comment = fields.get(b"comment").and_then(Value::bytes);
    assert_eq!(comment, Some("тест".as_bytes()));
    let parsed = TorrentFile::parse_for_session(&bytes, Scope::Public)?;
    assert_eq!(parsed.trackers[0].as_str(), tracker.as_str());
    assert_eq!(parsed.info.full_hash(), digest(&SHA256, &raw).as_ref());
    assert!(parsed.info.is_v2());
    assert!(!parsed.info.is_hybrid());
    assert!(!parsed.info.is_private());
    assert!(!parsed.info.is_multi());
    assert!(parsed.info.check_piece(0, b"abc"));
    assert!(plan.encode(&[[1; 20]]).is_err());
    Ok(())
}

#[test]
fn empty_files_gaps_and_duplicate_layers_survive_arbitrary_read_boundaries() -> io::Result<()> {
    let size = 2 * BLOCK_SIZE;
    let n = size as usize;
    let payload: Vec<u8> = (0..2 * n + 7).map(|i| (i % 251) as u8).collect();
    let len = payload.len() as u64;
    let files = [
        file(&["a"], 0),
        file(&["dir", "a"], len),
        file(&["dir", "empty"], 0),
        file(&["dir", "я"], len),
        file(&["z"], 1),
    ];
    let plan = Plan::new_v2("root", true, &files, Some(size), None, "")?;
    let all = [payload.as_slice(), &payload, b"x"].concat();
    assert_eq!(plan.total(), all.len() as u64);
    let mut bytes = stream(&plan, &all, n - 5)?;
    assert_eq!(bytes, stream(&plan, &all, all.len())?);
    let (fields, _, sorted) = bencode::torrent(&bytes)?;
    assert!(sorted);
    let Some(Value::Dict(layers)) = fields.get(b"piece layers") else {
        panic!("missing piece layers");
    };
    assert_eq!(layers.len(), 1);
    assert_eq!(layers.values().next().unwrap().bytes().unwrap().len(), 96);
    let info = TorrentFile::parse_for_session(&bytes, Scope::Public)?.info;
    assert!(info.is_multi());
    assert_eq!(info.payload_length(), plan.total());
    assert_eq!(info.length(), u64::from(size) * 6 + 1);
    assert_eq!(info.files().iter().filter(|f| f.padding).count(), 2);
    assert!(info.files().iter().filter(|f| !f.padding).eq(&files));
    for (i, part) in payload.chunks(n).cycle().take(6).enumerate() {
        assert!(info.check_piece(i as u32, part));
    }
    assert!(info.check_piece(6, b"x"));
    let last = bytes.len() - 3;
    bytes[last] ^= 1;
    assert!(TorrentFile::parse_for_session(&bytes, Scope::Public).is_err());
    Ok(())
}

#[test]
fn streaming_v1_keeps_cross_file_pieces_and_both_formats_check_lengths() -> io::Result<()> {
    let data = vec![3; BLOCK_SIZE as usize + 1];
    let files = [file(&["a"], 1), file(&["b"], u64::from(BLOCK_SIZE))];
    let v1 = Plan::new("root", true, &files, None, None, "")?;
    let v2 = Plan::new_v2("root", true, &files, None, None, "")?;
    let hashes: Vec<[u8; 20]> = data
        .chunks(BLOCK_SIZE as usize)
        .map(|part| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, part)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect();
    assert_eq!(stream(&v1, &data, 97)?, v1.encode(&hashes)?);
    for plan in [v1, v2] {
        assert!(stream(&plan, &data[1..], 99).is_err());
        let mut hasher = plan.hasher();
        hasher.update(&data)?;
        hasher.update(&[])?;
        assert!(hasher.update(b"+").is_err());
        assert_eq!(hasher.finish()?, stream(&plan, &data, 1024)?);
    }
    Ok(())
}

#[test]
fn reject_ambiguous_names_padding_and_excessive_trees() {
    let folder = |files: &[FileSpec]| Plan::new_v2("root", true, files, None, None, "");
    assert!(folder(&[]).is_err());
    assert!(folder(&[file(&["x"], 1)]).is_err());
    assert!(folder(&[file(&["x", "a"], 0)]).is_err());
    assert!(folder(&[file(&["x", "a"], 1)]).is_ok());
    assert!(folder(&[file(&["x"], 1), file(&["X"], 2)]).is_err());
    assert!(folder(&[file(&["a"], 1), file(&["a", "b"], 2)]).is_err());
    assert!(folder(&[file(&["b"], 1), file(&["a"], 2)]).is_err());
    assert!(folder(&[file(&["A", "a"], 1), file(&["a", "b"], 2)]).is_err());
    assert!(folder(&[file(&["x"; 28], 1)]).is_ok());
    assert!(folder(&[file(&["x"; 29], 1)]).is_err());
    assert!(folder(&[file(&["a"], u64::MAX), file(&["b"], 1)]).is_err());
    assert!(folder(&[file(&["_____padding_file_a", "x"], 1)]).is_err());
    let mut pad = file(&["x", "a"], 1);
    pad.padding = true;
    assert!(folder(&[pad]).is_err());
    assert!(Plan::new_v2("x", false, &[file(&["y"], 1)], None, None, "").is_err());
}

#[test]
fn check_aligned_piece_count_and_metadata_budget_before_reading() -> io::Result<()> {
    for size in [0, BLOCK_SIZE - 1, BLOCK_SIZE + 1, 2 * MAX_V2_PIECE_SIZE] {
        assert!(one(1, Some(size)).is_err());
    }
    let small = u64::from(BLOCK_SIZE);
    assert_eq!(one(4096 * small, None)?.piece_size(), BLOCK_SIZE);
    assert_eq!(one(4096 * small + 1, None)?.piece_size(), 2 * BLOCK_SIZE);
    let max = MAX_V2_PIECE_SIZE;
    assert_eq!(one(1, Some(max))?.piece_size(), max);
    assert!(one(u64::MAX, None).is_err());
    let files = [file(&["a"], small * 65_535 + 1), file(&["b"], 1)];
    assert!(Plan::new_v2("root", true, &files, Some(BLOCK_SIZE), None, "").is_err());

    let files = [file(&["x"], small + 1)];
    let make = |size, text: &str| Plan::new_v2("x", false, &files, size, None, text);
    let data = vec![2; small as usize + 1];
    let fixed = Some(BLOCK_SIZE);
    let mut text = "a".repeat(1_000_000);
    let probe = stream(&make(fixed, &text)?, &data, 123)?;
    text.push_str(&"b".repeat(TorrentFile::MAX_BYTES - probe.len()));
    let exact = stream(&make(fixed, &text)?, &data, 123)?;
    assert_eq!(exact.len(), TorrentFile::MAX_BYTES);
    text.push('c');
    assert!(make(fixed, &text).is_err());
    assert_eq!(make(None, &text)?.piece_size(), 2 * BLOCK_SIZE);
    Ok(())
}
