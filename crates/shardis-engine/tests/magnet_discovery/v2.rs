//! Independent BEP 9/BEP 52 responder. No production encoder is used.

use super::*;
use ring::digest::SHA256;
use shardis_engine::network::Scope;

type Hash = [u8; 32];

fn sha256(data: &[u8]) -> Hash {
    digest(&SHA256, data).as_ref().try_into().unwrap()
}

fn info(root: Hash, size: usize, length: usize, hybrid: bool) -> Vec<u8> {
    let mut raw = format!("d9:file treed1:xd0:d6:lengthi{length}e11:pieces root32:").into_bytes();
    raw.extend(root);
    raw.extend(b"eee");
    if hybrid {
        raw.extend(format!("6:lengthi{length}e").bytes());
    }
    raw.extend(format!("12:meta versioni2e4:name1:x12:piece lengthi{size}e").bytes());
    if hybrid {
        assert_eq!(length, 3);
        raw.extend(b"6:pieces20:");
        raw.extend(digest(&SHA1_FOR_LEGACY_USE_ONLY, b"abc").as_ref());
    }
    raw.push(b'e');
    raw
}

fn btmh(raw: &[u8]) -> String {
    format!("urn:btmh:1220{}", HEXLOWER.encode(&sha256(raw)))
}

fn v2_uri(raw: &[u8]) -> String {
    format!("magnet:?xt={}", btmh(raw))
}

fn supply(stream: &mut TcpStream, link: &Magnet, raw: &[u8]) -> io::Result<()> {
    let mut hello = [0; 68];
    stream.read_exact(&mut hello)?;
    assert_eq!(hello[28..48], link.info_hash());
    if let (Some(_), Some(v2)) = (link.v1_hash(), link.v2_hash()) {
        assert_ne!(hello[27] & 0x10, 0);
        hello[27] &= !0x10;
        hello[28..48].copy_from_slice(&v2[..20]);
    }
    hello[48..].fill(42);
    stream.write_all(&hello)?;
    expect(stream, b"\x14\x00d1:md11:ut_metadatai1eee")?;
    send(stream, b"\x14\x00d1:md11:ut_metadatai9eee")?;
    expect(stream, b"\x14\x09d8:msg_typei0e5:piecei0ee")?;
    let size = raw.len();
    let mut body = format!("\x14\x01d8:msg_typei1e5:piecei0e10:total_sizei{size}ee").into_bytes();
    body.extend_from_slice(raw);
    send(stream, &body)
}

fn resolve(
    input: &str,
    raw: &[u8],
    script: impl FnOnce(&mut TcpStream) -> io::Result<()>,
) -> io::Result<Resolved> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let link = Magnet::parse(&format!("{input}&x.pe={}", listener.local_addr()?))?;
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve(6881, TIMEOUT));
        let mut stream = accept(&listener)?;
        supply(&mut stream, &link, raw)?;
        script(&mut stream)?;
        drop(stream);
        worker.join().unwrap()
    })
}

fn request(stream: &mut TcpStream, root: Hash, fields: [u32; 4]) -> io::Result<Vec<u8>> {
    let mut body = vec![21];
    body.extend(root);
    for field in fields {
        body.extend(field.to_be_bytes());
    }
    expect(stream, &body)?;
    body[0] = 22;
    Ok(body)
}

#[test]
fn accepts_full_sha256_multihashes_and_rejects_conflicting_or_malformed_topics() -> io::Result<()> {
    let raw = info(sha256(b"abc"), 16384, 3, false);
    let input = v2_uri(&raw);
    let link = Magnet::parse(&format!("{input}&xt={}", btmh(&raw).to_uppercase()))?;
    assert_eq!(link.v1_hash(), None);
    assert_eq!(link.v2_hash(), Some(sha256(&raw)));
    assert_eq!(link.info_hash(), sha256(&raw)[..20]);
    assert!(!link.has_sources());
    assert!(Magnet::parse(&format!("{input}&xt={}", btmh(b"other"))).is_err());
    for candidate in [
        input.replace("1220", "1120"),
        input.replace("1220", "121f"),
        input[..input.len() - 2].to_owned(),
        format!("{input}00"),
        format!("{}xx", &input[..input.len() - 2]),
    ] {
        assert!(Magnet::parse(&candidate).is_err());
    }
    Ok(())
}

#[test]
fn pure_and_hybrid_magnets_keep_full_identity_in_the_cache() -> io::Result<()> {
    for hybrid in [false, true] {
        let raw = info(sha256(b"abc"), 16384, 3, hybrid);
        let mut links = vec![v2_uri(&raw)];
        if hybrid {
            links.push(format!("{}&xt={}", uri(&raw), btmh(&raw)));
            links.push(uri(&raw));
        }
        for link in links {
            let result = resolve(&link, &raw, |_| Ok(()))?;
            assert_eq!(result.raw_info, raw);
            assert_eq!(result.info.full_hash(), sha256(&raw));
            assert_eq!(result.info.is_hybrid(), hybrid);
            assert!(result.info.check_piece(0, b"abc"));
            let cache = TorrentFile::from_magnet(&result)?;
            assert!(cache.ends_with(b"12:piece layersdee"));
            let parsed = TorrentFile::parse_for_session(&cache, Scope::Loopback)?;
            assert_eq!(parsed.info.full_hash(), result.info.full_hash());
            assert_eq!(parsed.info.v1_hash(), result.info.v1_hash());
            assert!(parsed.info.check_piece(0, b"abc"));
        }
    }
    Ok(())
}

#[test]
fn full_digest_both_hybrid_topics_and_public_layout_are_mandatory() {
    let raw = info(sha256(b"abc"), 16384, 3, true);
    let mut changed = sha256(&raw);
    changed[31] ^= 1;
    let wrong = format!("urn:btmh:1220{}", HEXLOWER.encode(&changed));
    let err = resolve(&format!("magnet:?xt={wrong}"), &raw, |_| Ok(())).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    for input in [
        format!("{}&xt={wrong}", uri(&raw)),
        format!("{}&xt={}", uri(b"other"), btmh(&raw)),
    ] {
        let err = resolve(&input, &raw, |_| Ok(())).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(!can_retry_public(&err));
    }

    let mut private = info([7; 32], 16384, 32768, false);
    private.pop();
    private.extend(b"7:privatei1ee");
    let trailing = [raw.as_slice(), b"1:xi1e"].concat();
    for invalid in [private.as_slice(), trailing.as_slice(), INFO] {
        let err = resolve(&v2_uri(invalid), invalid, |stream| {
            assert_eq!(stream.read(&mut [0])?, 0);
            Ok(())
        })
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(!can_retry_public(&err));
    }
}

// Bottom-up tree built independently from the engine's recursive verifier.
fn tree(mut leaves: Vec<Hash>, pad: Hash) -> Vec<Vec<Hash>> {
    leaves.resize(leaves.len().next_power_of_two(), pad);
    let mut rows = vec![leaves];
    while rows.last().unwrap().len() > 1 {
        let row = rows
            .last()
            .unwrap()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| sha256(pair.as_flattened()))
            .collect();
        rows.push(row);
    }
    rows
}

#[test]
fn padded_piece_layers_and_proofs_survive_portable_torrent_round_trip() -> io::Result<()> {
    for (count, level) in [(3usize, 1u32), (513, 0)] {
        let piece_size = 16384usize << level;
        let leaves = (0..count)
            .map(|i| sha256(&i.to_be_bytes()))
            .collect::<Vec<_>>();
        let pad = if level == 0 {
            [0; 32]
        } else {
            sha256(&[0; 64])
        };
        let rows = tree(leaves.clone(), pad);
        let root = rows.last().unwrap()[0];
        let raw = info(root, piece_size, count * piece_size, false);
        let result = resolve(&v2_uri(&raw), &raw, |stream| {
            let depth = rows.len() - 1;
            for index in (0..count).step_by(512) {
                let width = if count == 3 {
                    4
                } else if index == 0 {
                    512
                } else {
                    2
                };
                let fields = [level, index as u32, width as u32, depth as u32 - 1];
                let mut reply = request(stream, root, fields)?;
                reply.extend_from_slice(rows[0][index..index + width].as_flattened());
                let skip = width.ilog2() as usize;
                for (n, row) in rows.iter().enumerate().take(depth).skip(skip) {
                    reply.extend(row[(index >> n) ^ 1]);
                }
                send(stream, &reply)?;
            }
            Ok(())
        })?;
        let cache = TorrentFile::from_magnet(&result)?;
        let mut tail = b"12:piece layersd32:".to_vec();
        tail.extend(root);
        tail.extend(format!("{}:", leaves.len() * 32).bytes());
        tail.extend_from_slice(leaves.as_flattened());
        tail.extend(b"ee");
        assert!(cache.ends_with(&tail));
        let parsed = TorrentFile::parse_for_session(&cache, Scope::Loopback)?;
        assert_eq!(parsed.info.full_hash(), sha256(&raw));
    }
    Ok(())
}

#[test]
fn rejects_bad_hashes_wrong_ranges_extra_bytes_and_rejections() {
    let hashes = [[3; 32], [4; 32]];
    let root = sha256(hashes.as_flattened());
    let raw = info(root, 16384, 32768, false);
    for failure in 0..4 {
        let err = resolve(&v2_uri(&raw), &raw, |stream| {
            let mut reply = request(stream, root, [0, 0, 2, 0])?;
            if failure == 3 {
                reply[0] = 23;
            } else {
                reply.extend_from_slice(hashes.as_flattened());
                match failure {
                    0 => reply[49] ^= 1,
                    1 => reply[40] ^= 1,
                    _ => reply.push(0),
                }
            }
            send(stream, &reply)
        })
        .unwrap_err();
        let kind = if failure == 3 {
            ErrorKind::NotFound
        } else {
            ErrorKind::InvalidData
        };
        assert_eq!(err.kind(), kind);
    }
}

#[test]
fn dht_uses_only_the_v2_wire_prefix_and_revocation_interrupts_layer_reads() -> io::Result<()> {
    let raw = info([7; 32], 16384, 32768, false);
    let link = Magnet::parse(&v2_uri(&raw))?;
    let socket = router()?;
    let nodes = [socket.local_addr()?];
    let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let stop = AtomicBool::new(false);
    let enabled = AtomicBool::new(true);
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve_public(&nodes, TIMEOUT, &stop, &enabled));
        reply(&socket, link.info_hash(), &[seed.local_addr()?], || {})?;
        let mut stream = accept(&seed)?;
        supply(&mut stream, &link, &raw)?;
        request(&mut stream, [7; 32], [0, 0, 2, 0])?;
        enabled.store(false, Ordering::Release);
        stream.set_read_timeout(Some(Duration::from_secs(2)))?;
        assert_eq!(stream.read(&mut [0])?, 0);
        let err = worker.join().unwrap().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Interrupted);
        quiet(&socket)
    })
}
