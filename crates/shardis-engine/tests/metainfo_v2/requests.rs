//! Exercise BEP 52 proof frames over the actual upload socket.
use super::*;
use shardis_engine::{
    storage::FileIo,
    wire::{DiskVerified, SwarmOptions},
};
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    time::Duration,
};

struct Disk(Vec<u8>);

impl FileIo for Disk {
    fn read(&self, id: u32, offset: u64, out: &mut [u8]) -> io::Result<()> {
        assert_eq!(id, 0);
        out.copy_from_slice(&self.0[offset as usize..][..out.len()]);
        Ok(())
    }
    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("unexpected write")
    }
}

fn request(root: Hash, fields: [u32; 4]) -> Vec<u8> {
    let mut frame = vec![0, 0, 0, 49, 21];
    frame.extend(root);
    for n in fields {
        frame.extend(n.to_be_bytes());
    }
    frame
}

fn sockets(t: &TorrentFile) -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut socket = TcpStream::connect(listener.local_addr()?)?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
    hello[28..48].copy_from_slice(&t.hash);
    hello[48..].fill(19);
    socket.write_all(&hello)?;
    Ok((socket, listener.accept()?.0))
}

fn receive(s: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut n = [0; 4];
    s.read_exact(&mut n)?;
    let n = u32::from_be_bytes(n) as usize;
    assert!(n < 18000);
    let mut reply = vec![0; n];
    s.read_exact(&mut reply)?;
    Ok(reply)
}

#[test]
fn proofs_cover_short_leaves_and_padded_piece_layers_before_unchoke() -> io::Result<()> {
    let bytes = (0..9 * BLOCK + 47)
        .map(|i| (1 + i % 249) as u8)
        .collect::<Vec<_>>();
    let mut leaves: Vec<Hash> = bytes.chunks(BLOCK).map(sha).collect();
    leaves.resize(16, [0; 32]);
    let reduce = |seq: &[Hash]| {
        seq.as_chunks::<2>()
            .0
            .iter()
            .map(|p| join(p[0], p[1]))
            .collect::<Vec<_>>()
    };
    let l1 = reduce(&leaves);
    let layer = reduce(&l1);
    let l3 = reduce(&layer);
    let root = join(l3[0], l3[1]);
    let torrent = parse(
        info(dict(&[(b"x", file(bytes.len(), root))]), 4 * BLOCK),
        dict(&[(&root, string(&layer[..3].concat()))]),
    )?;
    let layout = Layout::new(&torrent.info, &[(0, bytes.len() as u64)], &[])?;
    let mut disk = Disk(bytes);
    let checked =
        torrent
            .info
            .torrent()?
            .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?;
    let (mut peer, stream) = sockets(&torrent)?;
    let wanted = [
        (
            request(root, [0, 8, 2, 3]),
            vec![leaves[8], leaves[9], l1[5], layer[3], l3[0]],
        ),
        (request(root, [2, 2, 2, 1]), vec![layer[2], layer[3], l3[0]]),
        (request(root, [0, 8, 4, 0]), leaves[8..12].to_vec()),
        (request(root, [0, u32::MAX - 1, 2, 3]), vec![]),
        (request(root, [0, 0, 4, u32::MAX]), vec![]),
        (request(root, [0, 0, 1024, 0]), vec![]),
        (request([41; 32], [0, 0, 4, 0]), vec![]),
        (request(root, [0, 1, 2, 3]), vec![]),
    ];
    for (ask, _) in &wanted {
        peer.write_all(ask)?;
    }
    // A choked request must receive a block reject.
    let mut block = [0, 0, 0, 13, 6, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 1];
    peer.write_all(&block)?;
    peer.write_all(&[0, 0, 0, 1, 2])?;
    peer.write_all(&block)?;
    // The ninth proof request must still be serviced, with pacing.
    peer.write_all(&wanted[0].0)?;
    peer.shutdown(Shutdown::Write)?;

    let mut charged = 0;
    let sent = checked
        .verified
        .serve_storage(stream, &layout, &disk, |n| {
            charged += n;
            Ok(())
        })?;
    assert_eq!(sent, 1);
    let mut hello = [0; 68];
    peer.read_exact(&mut hello)?;
    assert_eq!(hello[28..48], torrent.hash);
    assert_eq!(receive(&mut peer)?, [5, 0xe0]);
    let answer = |s: &mut TcpStream, ask: &[u8], hashes: &[Hash]| -> io::Result<u32> {
        let got = receive(s)?;
        assert_eq!(got[0], if hashes.is_empty() { 23 } else { 22 });
        assert_eq!(&got[1..49], &ask[5..]);
        assert_eq!(&got[49..], hashes.as_flattened());
        Ok(got.len() as u32 + 4)
    };
    let mut expected = 1;
    for (ask, hashes) in &wanted {
        expected += answer(&mut peer, ask, hashes)?;
    }
    block[4] = 16;
    assert_eq!(receive(&mut peer)?, &block[4..]);
    assert_eq!(receive(&mut peer)?, [1]);
    let piece = receive(&mut peer)?;
    assert_eq!(piece[0], 7);
    assert_eq!(piece[9..], [disk.0[8 * BLOCK]]);
    expected += answer(&mut peer, &wanted[0].0, &wanted[0].1)?;
    assert_eq!(charged, expected);

    // A new connection must check the disk before returning leaf hashes,
    // including for data that was previously served from a cache.
    disk.0[8 * BLOCK] ^= 1;
    let (mut peer, stream) = sockets(&torrent)?;
    peer.write_all(&wanted[0].0)?;
    peer.shutdown(Shutdown::Write)?;
    let err = checked
        .verified
        .serve_storage(stream, &layout, &disk, |_| panic!())
        .unwrap_err();
    assert!(DiskVerified::is_source_error(&err));
    Ok(())
}

#[test]
fn request_past_a_short_interior_piece_cannot_read_the_next_file() -> io::Result<()> {
    let torrent = parse(
        info(
            dict(&[(b"a", file(3, sha(b"abc"))), (b"b", file(5, sha(b"hello")))]),
            BLOCK,
        ),
        dict(&[]),
    )?;
    let disk = Disk(b"abc".to_vec());
    let layout = Layout::new(&torrent.info, &[(0, 3), (2, 5)], &[0])?;
    let verified = torrent
        .info
        .torrent()?
        .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?
        .verified;
    let (mut peer, stream) = sockets(&torrent)?;
    peer.write_all(&[0, 0, 0, 1, 2])?;
    peer.write_all(&[0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4])?;
    peer.shutdown(Shutdown::Write)?;
    let err = verified
        .serve_storage(stream, &layout, &disk, |_| panic!())
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(!DiskVerified::is_source_error(&err));
    Ok(())
}
