//! Exercise both protocol choices on one authenticated hybrid layout.
use super::*;
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::Mutex,
    thread,
    time::Duration,
};

const WAIT: Duration = Duration::from_secs(5);
const HEADER: &[u8] = b"\x13BitTorrent protocol";

fn fixture(conflict: bool) -> io::Result<TorrentFile> {
    let mut padded = vec![0; SIZE];
    padded[..3].copy_from_slice(if conflict { b"xyz" } else { b"abc" });
    parse(
        multi(
            dict(&[(b"x", file(3, sha(b"abc")))]),
            &[entry(b"x", 3), pad(SIZE - 3)],
            &[sha1(&padded)],
        ),
        dict(&[]),
    )
}

struct Disk(Mutex<[u8; 3]>);

impl FileIo for Disk {
    fn read(&self, id: u32, offset: u64, out: &mut [u8]) -> io::Result<()> {
        assert_eq!((id, offset, out.len()), (0, 0, 3));
        out.copy_from_slice(&*self.0.lock().unwrap());
        Ok(())
    }

    fn write(&self, id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        assert_eq!((id, offset, data.len()), (0, 0, 3));
        self.0.lock().unwrap().copy_from_slice(data);
        Ok(())
    }
}

fn hello(hash: &[u8], upgrade: bool) -> [u8; 68] {
    let mut out = [0; 68];
    out[..20].copy_from_slice(HEADER);
    out[27] = if upgrade { 0x10 } else { 0 };
    out[28..48].copy_from_slice(&hash[..20]);
    out[48..].fill(11);
    out
}

fn request(begin: u32, len: u32) -> [u8; 17] {
    let mut out = [0; 17];
    out[3] = 13;
    out[4] = 6;
    out[9..13].copy_from_slice(&begin.to_be_bytes());
    out[13..].copy_from_slice(&len.to_be_bytes());
    out
}

fn read<const N: usize>(peer: &mut TcpStream) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    peer.read_exact(&mut bytes)?;
    Ok(bytes)
}

#[test]
fn both_hashes_and_a_v1_upgrade_select_the_expected_wire_identity() -> io::Result<()> {
    let torrent = fixture(false)?;
    let v1 = torrent.hash.as_slice();
    let v2 = &torrent.info.full_hash()[..20];
    let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
    let disk = Disk(Mutex::new(*b"abc"));
    let checked =
        torrent
            .info
            .torrent()?
            .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    for (hash, upgrade, expected) in [(v1, false, v1), (v1, true, v2), (v2, false, v2)] {
        let mut peer = TcpStream::connect(listener.local_addr()?)?;
        peer.set_read_timeout(Some(WAIT))?;
        peer.write_all(&hello(hash, upgrade))?;
        peer.write_all(&[0, 0, 0, 1, 2])?;
        peer.write_all(&request(1, 5))?;
        peer.write_all(&request(16384, 4))?;
        peer.shutdown(Shutdown::Write)?;
        let mut charged = 0;
        let sent =
            checked
                .verified
                .serve_storage(listener.accept()?.0, &layout, &disk, |bytes| {
                    charged += bytes;
                    Ok(())
                })?;
        assert_eq!((sent, charged), (2, 9));
        assert_eq!(&read::<68>(&mut peer)?[28..48], expected);
        assert_eq!(read::<6>(&mut peer)?, [0, 0, 0, 2, 5, 128]);
        assert_eq!(read::<5>(&mut peer)?, [0, 0, 0, 1, 1]);
        assert_eq!(
            read::<18>(&mut peer)?,
            [0, 0, 0, 14, 7, 0, 0, 0, 0, 0, 0, 0, 1, b'b', b'c', 0, 0, 0]
        );
        assert_eq!(
            read::<17>(&mut peer)?,
            [0, 0, 0, 13, 7, 0, 0, 0, 0, 0, 0, 64, 0, 0, 0, 0, 0]
        );
    }
    // An upgrade flag is not permission to use an unrelated hash.
    let mut peer = TcpStream::connect(listener.local_addr()?)?;
    peer.set_read_timeout(Some(WAIT))?;
    peer.write_all(&hello(&[123; 20], true))?;
    let err = checked
        .verified
        .serve_storage(listener.accept()?.0, &layout, &disk, |_| panic!())
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert!(read::<1>(&mut peer).is_err());
    Ok(())
}

#[test]
fn pure_padding_requests_use_no_disk_or_payload_credit() -> io::Result<()> {
    let torrent = fixture(false)?;
    let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
    let disk = Disk(Mutex::new(*b"abc"));
    let checked =
        torrent
            .info
            .torrent()?
            .check_storage(&layout, &disk, &SwarmOptions::default(), |_| {})?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut peer = TcpStream::connect(listener.local_addr()?)?;
    peer.set_read_timeout(Some(WAIT))?;
    peer.write_all(&hello(&torrent.hash, false))?;
    peer.write_all(&[0, 0, 0, 1, 2])?;
    peer.write_all(&request(3, 1))?;
    peer.shutdown(Shutdown::Write)?;
    // Holding the host busy is unnecessary even for the first request.
    struct NoAccess;
    impl FileIo for NoAccess {
        fn read(&self, _: u32, _: u64, _: &mut [u8]) -> io::Result<()> {
            panic!("read")
        }
        fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            panic!("write")
        }
    }
    let mut charged = 0;
    let sent = checked
        .verified
        .serve_storage(listener.accept()?.0, &layout, &NoAccess, |n| {
            charged += n;
            Ok(())
        })?;
    assert_eq!((sent, charged), (0, 1));
    read::<79>(&mut peer)?;
    assert_eq!(
        read::<14>(&mut peer)?,
        [0, 0, 0, 10, 7, 0, 0, 0, 0, 0, 0, 0, 3, 0]
    );
    Ok(())
}

#[test]
fn downloads_use_real_lengths_and_abort_on_inconsistent_metadata() -> io::Result<()> {
    for (upgrade, conflict, bad_pad) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (true, true, false),
        (false, false, true),
    ] {
        let t = fixture(conflict)?;
        let layout = Layout::new(&t.info, &[(0, 3)], &[])?;
        let disk = Disk(Mutex::new([0; 3]));
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let endpoint = listener.local_addr()?;
        let reply = hello(if upgrade { t.info.full_hash() } else { &t.hash }, false);
        let wire = if upgrade { 3 } else { BLOCK as u32 };
        let mut credited = 0;
        let result = thread::scope(|scope| {
            let task = scope.spawn(|| -> io::Result<()> {
                let (mut peer, _) = listener.accept()?;
                peer.set_read_timeout(Some(WAIT))?;
                let request_hello = read::<68>(&mut peer)?;
                assert_eq!(request_hello[27] & 0x10, 0x10);
                assert_eq!(request_hello[28..48], t.hash);
                peer.write_all(&reply)?;
                assert_eq!(read::<5>(&mut peer)?, [0, 0, 0, 1, 2]);
                peer.write_all(&[0, 0, 0, 2, 5, 128, 0, 0, 0, 1, 1])?;
                // A strict v1 peer will not serve a request ending in
                // the middle of an explicitly padded block.
                assert_eq!(read::<17>(&mut peer)?, request(0, wire));
                let mut data = vec![0; wire as usize + 13];
                data[..4].copy_from_slice(&(wire + 9).to_be_bytes());
                data[4] = 7;
                data[13..16].copy_from_slice(b"abc");
                if bad_pad {
                    *data.last_mut().unwrap() = 1;
                }
                peer.write_all(&data)?;
                peer.shutdown(Shutdown::Write)?;
                Ok(())
            });
            let result = t.info.torrent()?.download_storage(
                &[endpoint],
                &layout,
                &disk,
                &SwarmOptions {
                    timeout: WAIT,
                    ..Default::default()
                },
                |p| credited = p.verified_piece_bytes,
            );
            task.join().unwrap()?;
            result
        });
        if bad_pad {
            assert!(result.is_err());
            assert_eq!(credited, 0);
            assert_eq!(*disk.0.lock().unwrap(), [0; 3]);
            continue;
        }
        assert_eq!(*disk.0.lock().unwrap(), *b"abc");
        if conflict {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
            assert_eq!(credited, 0);
        } else {
            let stats = result?.stats;
            assert_eq!(
                (credited, stats.network_bytes, stats.hash_failures),
                (3, u64::from(wire), 0)
            );
        }
    }
    Ok(())
}

#[test]
fn duplex_charges_hybrid_padding_but_only_credits_real_bytes() -> io::Result<()> {
    use shardis_engine::{
        network::{Monitor, Network},
        wire::LiveStorage,
    };
    use std::{
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicU32, Ordering},
        },
    };
    #[derive(Default)]
    struct Files {
        last: Mutex<[u8; 3]>,
        read_cost: AtomicU32,
        reserved: AtomicU32,
        sent: AtomicU32,
    }
    impl FileIo for Files {
        fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
            assert_eq!(at, 0);
            match id {
                0 => buf.copy_from_slice(b"abc"),
                2 => buf.copy_from_slice(&*self.last.lock().unwrap()),
                _ => panic!("read virtual padding"),
            }
            Ok(())
        }
        fn write(&self, id: u32, at: u64, data: &[u8]) -> io::Result<()> {
            assert_eq!((id, at), (2, 0));
            self.last.lock().unwrap().copy_from_slice(data);
            Ok(())
        }
    }
    impl Monitor for Files {
        fn duplex(&self) -> bool {
            true
        }
        fn before_upload_read(&self, n: u32, check: &dyn Fn() -> io::Result<()>) -> io::Result<()> {
            check()?;
            self.read_cost.fetch_add(n, Ordering::SeqCst);
            Ok(())
        }
        fn reserve_upload(&self, n: u32, _: &dyn Fn() -> bool) -> io::Result<()> {
            self.reserved.fetch_add(n, Ordering::SeqCst);
            Ok(())
        }
        fn uploaded(&self, _: SocketAddr, n: u32) {
            self.sent.fetch_add(n, Ordering::SeqCst);
        }
    }
    let mut pad_x = vec![0; SIZE];
    pad_x[..3].copy_from_slice(b"abc");
    let torrent = parse(
        multi(
            dict(&[(b"x", file(3, sha(b"abc"))), (b"y", file(3, sha(b"def")))]),
            &[entry(b"x", 3), pad(SIZE - 3), entry(b"y", 3)],
            &[sha1(&pad_x), sha1(b"def")],
        ),
        dict(&[]),
    )?;
    let layout = Layout::new(&torrent.info, &[(0, 3), (2, 3)], &[])?;
    let disk = Arc::<Files>::default();
    let options = SwarmOptions {
        timeout: WAIT,
        network: Network {
            monitor: Some(disk.clone()),
            pex: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &*disk, &options, WAIT)?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    thread::scope(|scope| {
        let task = scope.spawn(|| live.download(&[addr], |_| {}));
        let (mut peer, _) = listener.accept()?;
        peer.set_read_timeout(Some(WAIT))?;
        let initial = read::<68>(&mut peer)?;
        assert_eq!(initial[27] & 0x10, 0x10);
        let mut reply = hello(&torrent.hash, false);
        reply[25] = 0x10;
        peer.write_all(&reply)?;
        assert_eq!(read::<6>(&mut peer)?, [0, 0, 0, 2, 5, 128]);
        let v = concat!("Shardis ", env!("CARGO_PKG_VERSION"));
        let hello = format!("\x14\0d1:md6:ut_pexi3ee4:reqqi2048e1:v{}:{v}e", v.len());
        let length = u32::from_be_bytes(read::<4>(&mut peer)?) as usize;
        assert_eq!(length, hello.len());
        let mut received = vec![0; length];
        peer.read_exact(&mut received)?;
        assert_eq!(received, hello.as_bytes());
        assert_eq!(read::<5>(&mut peer)?, [0, 0, 0, 1, 2]);
        peer.write_all(&[0, 0, 0, 2, 5, 64, 0, 0, 0, 1, 2])?;
        assert_eq!(read::<5>(&mut peer)?, [0, 0, 0, 1, 1]);
        peer.write_all(&request(1, 5))?;
        assert_eq!(
            read::<18>(&mut peer)?,
            [0, 0, 0, 14, 7, 0, 0, 0, 0, 0, 0, 0, 1, b'b', b'c', 0, 0, 0]
        );
        peer.write_all(&[0, 0, 0, 1, 1])?;
        let mut want = request(0, 3);
        want[8] = 1;
        assert_eq!(read::<17>(&mut peer)?, want);
        peer.write_all(b"\0\0\0\x0c\x07\0\0\0\x01\0\0\0\0def")?;
        peer.shutdown(Shutdown::Write)?;
        let stats = task.join().unwrap()?;
        assert_eq!((stats.reused_bytes, stats.network_bytes), (3, 3));
        assert_eq!(disk.read_cost.load(Ordering::Acquire), SIZE as u32);
        assert_eq!(disk.reserved.load(Ordering::Acquire), 5);
        assert_eq!(disk.sent.load(Ordering::Acquire), 2);
        Ok(())
    })
}

#[test]
fn duplex_announces_a_verified_piece_only_to_the_peer_missing_it() -> io::Result<()> {
    use shardis_engine::{
        network::{Monitor, Network},
        wire::LiveStorage,
    };
    use std::{sync::Arc, time::Instant};

    #[derive(Default)]
    struct Files(Mutex<[[u8; 3]; 2]>);

    impl FileIo for Files {
        fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
            assert!(matches!(id, 0 | 2) && at == 0);
            buf.copy_from_slice(&self.0.lock().unwrap()[id as usize / 2]);
            Ok(())
        }

        fn write(&self, id: u32, at: u64, data: &[u8]) -> io::Result<()> {
            assert!(matches!(id, 0 | 2) && at == 0);
            self.0.lock().unwrap()[id as usize / 2].copy_from_slice(data);
            Ok(())
        }
    }

    impl Monitor for Files {
        fn duplex(&self) -> bool {
            true
        }
    }

    fn source(listener: &TcpListener, hash: &[u8], mask: u8) -> io::Result<TcpStream> {
        listener.set_nonblocking(true)?;
        let until = Instant::now() + WAIT;
        let mut peer = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < until => {
                    thread::sleep(Duration::from_millis(1));
                }
                Err(e) => return Err(e),
            }
        };
        peer.set_nonblocking(false)?;
        peer.set_read_timeout(Some(WAIT))?;
        peer.set_write_timeout(Some(WAIT))?;
        read::<68>(&mut peer)?;
        let mut reply = hello(hash, false);
        reply[67] = mask;
        peer.write_all(&reply)?;
        assert_eq!(read::<5>(&mut peer)?, [0, 0, 0, 1, 2]);
        peer.write_all(&[0, 0, 0, 2, 5, mask, 0, 0, 0, 1, 1])?;
        Ok(peer)
    }

    let tree = dict(&[(b"x", file(3, sha(b"abc"))), (b"y", file(3, sha(b"def")))]);
    let v2 = parse(info(tree.clone(), SIZE), dict(&[]))?;
    let mut pad_x = vec![0; SIZE];
    pad_x[..3].copy_from_slice(b"abc");
    let hybrid = parse(
        multi(
            tree,
            &[entry(b"x", 3), pad(SIZE - 3), entry(b"y", 3)],
            &[sha1(&pad_x), sha1(b"def")],
        ),
        dict(&[]),
    )?;
    for (torrent, hash, wire) in [
        (&hybrid, hybrid.hash.as_slice(), BLOCK as u32),
        (&hybrid, hybrid.info.full_hash(), 3),
        (&v2, v2.info.full_hash(), 3),
    ] {
        let layout = Layout::new(&torrent.info, &[(0, 3), (2, 3)], &[])?;
        let files = Arc::<Files>::default();
        let options = SwarmOptions {
            timeout: WAIT,
            network: Network {
                monitor: Some(files.clone()),
                ..Default::default()
            },
            ..Default::default()
        };
        let spec = torrent.info.torrent()?;
        let live = LiveStorage::new(spec, &layout, &*files, &options, WAIT)?;
        let a = TcpListener::bind("127.0.0.1:0")?;
        let b = TcpListener::bind("127.0.0.1:0")?;
        let peers = [a.local_addr()?, b.local_addr()?];
        thread::scope(|scope| -> io::Result<()> {
            let client = scope.spawn(|| live.download(&peers, |_| {}));
            let mut first = source(&a, hash, 0x80)?;
            let mut last = source(&b, hash, 0x40)?;
            // Both maps are known before verification. Hold the final piece
            // until each peer has received its own post-verification frame.
            assert_eq!(read::<17>(&mut first)?, request(0, wire));
            let mut tail = request(0, 3);
            tail[8] = 1;
            assert_eq!(read::<17>(&mut last)?, tail);
            let mut data = vec![0; wire as usize + 13];
            data[..4].copy_from_slice(&(wire + 9).to_be_bytes());
            data[4] = 7;
            data[13..16].copy_from_slice(b"abc");
            first.write_all(&data)?;
            assert_eq!(read::<5>(&mut first)?, [0, 0, 0, 1, 3]);
            assert_eq!(read::<9>(&mut last)?, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
            first.shutdown(Shutdown::Write)?;
            last.write_all(b"\0\0\0\x0c\x07\0\0\0\x01\0\0\0\0def")?;
            last.shutdown(Shutdown::Write)?;
            let stats = client.join().unwrap()?;
            assert_eq!(stats.network_bytes, u64::from(wire) + 3);
            assert_eq!(stats.hash_failures, 0);
            assert_eq!(*files.0.lock().unwrap(), [*b"abc", *b"def"]);
            Ok(())
        })?;
    }
    Ok(())
}
