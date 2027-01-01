use super::*;
use crate::{metainfo::TorrentFile, network::Monitor, pieces::Block};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use std::{
    io::{Read, Write},
    net::{Ipv4Addr, Shutdown, TcpListener},
    sync::{Barrier, atomic::AtomicUsize},
    thread,
};

const SIZE: usize = 256 * 1024;
const BLOCK: usize = 16 * 1024;
const TIMEOUT: Duration = Duration::from_secs(8);

struct File {
    reads: AtomicUsize,
    protected: AtomicBool,
    damaged: AtomicBool,
}

impl File {
    fn new(protected: bool) -> Self {
        Self {
            reads: AtomicUsize::new(0),
            protected: AtomicBool::new(protected),
            damaged: AtomicBool::new(false),
        }
    }
}

impl FileIo for File {
    fn can_reuse_upload(&self, id: u32) -> bool {
        assert_eq!(id, 0);
        self.protected.load(Ordering::Acquire)
    }

    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!((id, at, buf.len()), (0, 0, SIZE));
        self.reads.fetch_add(1, Ordering::Relaxed);
        buf.fill(42);
        if self.damaged.load(Ordering::Acquire) {
            buf[SIZE - 1] = 0;
        }
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        unreachable!()
    }
}

struct Meter {
    budget: MemoryBudget,
    charged: AtomicUsize,
}

impl Monitor for Meter {
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.budget)
    }

    fn before_upload_read(&self, n: u32, check: &dyn Fn() -> io::Result<()>) -> io::Result<()> {
        check()?;
        self.charged.fetch_add(n as usize, Ordering::Relaxed);
        Ok(())
    }
}

fn torrent() -> io::Result<TorrentFile> {
    let header = format!("d4:infod6:lengthi{SIZE}e4:name1:x12:piece lengthi{SIZE}e6:pieces20:");
    let mut raw = header.into_bytes();
    raw.extend(digest(&SHA1_FOR_LEGACY_USE_ONLY, &vec![42; SIZE]).as_ref());
    raw.extend(b"ee");
    TorrentFile::parse(&raw)
}

fn start<'a, 's>(
    meta: V1<'a>,
    layout: &'s Layout,
    file: &'s File,
    options: &'s SwarmOptions,
) -> io::Result<LiveStorage<'a, 's>> {
    let live = LiveStorage::new(meta, layout, file, options, TIMEOUT)?;
    let stats = live.download(&[], |_| {})?;
    assert_eq!(stats.reused_bytes, SIZE as u64);
    file.reads.store(0, Ordering::Relaxed);
    Ok(live)
}

fn request(live: &LiveStorage<'_, '_>, id: u8) -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, TIMEOUT)?;
    let (socket, _) = listener.accept()?;
    peer.set_read_timeout(Some(TIMEOUT))?;
    peer.set_write_timeout(Some(TIMEOUT))?;
    let meta = live.upload.meta;
    peer.write_all(&codec::Geometry::from(&meta).handshake(Some([id; 20]))?)?;
    peer.write_all(codec::INTERESTED)?;
    let block = Block {
        index: 0,
        begin: 0,
        len: BLOCK as u32,
    };
    peer.write_all(&codec::request(block))?;
    peer.shutdown(Shutdown::Write)?;
    let sent = live.serve(socket, |_| Ok(()), |_| {})?;
    assert_eq!(sent, BLOCK as u64);
    peer.read_exact(&mut [0; 68 + 6 + 5])?;
    let mut frame = vec![0; 13 + BLOCK];
    peer.read_exact(&mut frame)?;
    assert_eq!(frame, codec::padded_piece(block, &vec![42; BLOCK]));
    Ok(())
}

#[test]
fn four_peers_share_only_protected_reads() -> io::Result<()> {
    let torrent = torrent()?;
    let meta = torrent.info.torrent()?;
    let layout = Layout::new(&torrent.info, &[(0, SIZE as u64)], &[])?;
    for (protected, parallel) in [(false, false), (true, false), (false, true), (true, true)] {
        let meter = Arc::new(Meter {
            budget: MemoryBudget::for_test(SIZE, 1),
            charged: AtomicUsize::new(0),
        });
        let mut options = SwarmOptions::default();
        options.network.monitor = Some(meter.clone());
        let file = File::new(protected);
        let live = start(meta, &layout, &file, &options)?;
        if parallel {
            let ready = Barrier::new(4);
            let run = |id| {
                ready.wait();
                request(&live, id)
            };
            thread::scope(|scope| -> io::Result<()> {
                let peers = (1..=4)
                    .map(|id| scope.spawn(move || run(id)))
                    .collect::<Vec<_>>();
                for peer in peers {
                    peer.join().unwrap()?;
                }
                Ok(())
            })?;
        } else {
            for id in 1..=4 {
                request(&live, id)?;
            }
        }
        let reads = file.reads.load(Ordering::Relaxed);
        let bytes = meter.charged.load(Ordering::Relaxed);
        let sent = 4 * BLOCK;
        eprintln!(
            "protected={protected} parallel={parallel} reads={reads} bytes={bytes} sent={sent}"
        );
        assert_eq!(reads, if protected { 1 } else { 4 });
        assert_eq!(bytes, SIZE * reads);
    }
    Ok(())
}

#[test]
fn session_change_revocation_eviction_and_lost_protection_force_reads() -> io::Result<()> {
    let torrent = torrent()?;
    let meta = torrent.info.torrent()?;
    let layout = Layout::new(&torrent.info, &[(0, SIZE as u64)], &[])?;
    let meter = Arc::new(Meter {
        budget: MemoryBudget::for_test(2 * SIZE, 1),
        charged: AtomicUsize::new(0),
    });
    let mut options = SwarmOptions::default();
    options.network.monitor = Some(meter.clone());
    let first = File::new(true);
    let second = File::new(true);
    let a = start(meta, &layout, &first, &options)?;
    let b = start(meta, &layout, &second, &options)?;
    request(&a, 1)?;
    request(&b, 2)?;
    assert_eq!(first.reads.load(Ordering::Relaxed), 1);
    assert_eq!(second.reads.load(Ordering::Relaxed), 1);

    let mut disk = meter.budget.cache();
    disk.revoke_downloads(&a.pieces);
    request(&b, 3)?;
    request(&a, 4)?;
    assert_eq!(first.reads.load(Ordering::Relaxed), 2);
    assert_eq!(second.reads.load(Ordering::Relaxed), 1);
    drop(disk.acquire(2 * SIZE, || Ok(()))?);
    request(&a, 5)?;
    assert_eq!(first.reads.load(Ordering::Relaxed), 3);

    first.protected.store(false, Ordering::Release);
    first.damaged.store(true, Ordering::Release);
    let err = request(&a, 6).unwrap_err();
    assert!(DiskVerified::is_source_error(&err));
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(first.reads.load(Ordering::Relaxed), 4);
    Ok(())
}

#[test]
fn finishing_a_file_during_a_cache_hit_rechecks_once_without_disconnect() -> io::Result<()> {
    use std::cell::Cell;

    #[derive(Clone, Copy)]
    enum Change {
        Finish,
        Damage,
        Cancel,
        Stop,
        Revoke,
        RevokeDuringRead,
    }
    use Change::*;
    let torrent = torrent()?;
    let meta = torrent.info.torrent()?;
    let layout = Layout::new(&torrent.info, &[(0, SIZE as u64)], &[])?;
    for change in [Finish, Damage, Cancel, Stop, Revoke, RevokeDuringRead] {
        let meter = Arc::new(Meter {
            budget: MemoryBudget::for_test(SIZE, 1),
            charged: AtomicUsize::new(0),
        });
        let mut options = SwarmOptions::default();
        options.network.monitor = Some(meter.clone());
        let file = File::new(true);
        let live = start(meta, &layout, &file, &options)?;
        request(&live, 1)?;
        let built = Cell::new(0);
        let check = || {
            let cancelled = built.get() > 0 && matches!(change, Cancel);
            if options.stop.load(Ordering::Acquire) || cancelled {
                Err(io::ErrorKind::Interrupted.into())
            } else {
                Ok(())
            }
        };
        let revoke = || meter.budget.cache().revoke_downloads(&live.pieces);
        let mut load = |offset, buf: &mut [u8]| {
            file.read(0, offset, buf)?;
            if matches!(change, RevokeDuringRead) {
                revoke();
            }
            Ok(())
        };
        let frame = |bytes: &[u8]| {
            built.set(built.get() + 1);
            // Precisely between selecting the shared bytes and publishing
            // the result. Damage is outside the block requested by the peer.
            file.protected.store(false, Ordering::Release);
            match change {
                Damage => file.damaged.store(true, Ordering::Release),
                Stop => options.stop.store(true, Ordering::Release),
                Revoke => revoke(),
                _ => {}
            }
            (built.get(), bytes[0])
        };
        let mut cache = meter.budget.cache();
        let upload = &live.upload;
        let result = upload.verified_piece(&mut cache, Some(&live), &check, 0, &mut load, frame);
        match change {
            Finish => assert_eq!(result?, (2, 42)),
            Damage => assert!(DiskVerified::is_source_error(&result.unwrap_err())),
            _ => assert_eq!(result.unwrap_err().kind(), io::ErrorKind::Interrupted),
        }
        let reads = 1 + usize::from(matches!(change, Finish | Damage | RevokeDuringRead));
        assert_eq!(file.reads.load(Ordering::Relaxed), reads);
        assert_eq!(meter.charged.load(Ordering::Relaxed), reads * SIZE);
        assert!(!cache.take_download(&live.pieces, 0, SIZE, || true));
    }
    Ok(())
}

#[test]
fn second_socket_reads_while_first_is_waiting_for_credit() -> io::Result<()> {
    use std::time::Instant;

    #[derive(Default)]
    struct Gate {
        waiting: AtomicBool,
        release: AtomicBool,
    }

    impl Monitor for Gate {
        fn duplex(&self) -> bool {
            true
        }

        fn reserve_upload(&self, n: u32, cancelled: &dyn Fn() -> bool) -> io::Result<()> {
            assert_eq!(n, BLOCK as u32);
            self.waiting.store(true, Ordering::Release);
            let until = Instant::now() + TIMEOUT;
            while !self.release.load(Ordering::Acquire) {
                if cancelled() || Instant::now() >= until {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        }
    }

    let torrent = torrent()?;
    let meta = torrent.info.torrent()?;
    let layout = Layout::new(&torrent.info, &[(0, SIZE as u64)], &[])?;
    let gate = Arc::new(Gate::default());
    let mut options = SwarmOptions::default();
    options.network.monitor = Some(gate.clone());
    let file = File::new(false);
    let live = LiveStorage::new(meta, &layout, &file, &options, TIMEOUT)?;
    live.pieces.push(0);
    live.with_duplex(|source| {
        let source = source.unwrap();
        let submit = |port| {
            let (reply, result) = tokio::sync::oneshot::channel();
            let cancelled = Arc::new(AtomicBool::new(false));
            let work = net::Work {
                detached: None,
                addr: (Ipv4Addr::LOCALHOST, port).into(),
                query: net::Query::Piece(Block {
                    index: 0,
                    begin: 0,
                    len: BLOCK as u32,
                }),
                cache: MemoryBudget::default().cache(),
                cancelled: cancelled.clone(),
                reply,
            };
            assert!(source.work.blocking_send(work).is_ok());
            (cancelled, result)
        };
        let until = Instant::now() + TIMEOUT / 2;
        let (cancel, first) = submit(8000);
        while !gate.waiting.load(Ordering::Acquire) && Instant::now() < until {
            thread::sleep(Duration::from_millis(1));
        }
        let (_, second) = submit(8001);
        while file.reads.load(Ordering::Relaxed) < 2 && Instant::now() < until {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(file.reads.load(Ordering::Relaxed), 2);
        cancel.store(true, Ordering::Release);
        assert!(first.blocking_recv().unwrap()?.1.is_none());
        gate.release.store(true, Ordering::Release);
        let packet = second.blocking_recv().unwrap()?.1.unwrap();
        assert_eq!(packet.credit, BLOCK as u32);
        Ok(())
    })
}

#[test]
fn outgoing_seed_serves_exact_public_metadata_without_file_credit() -> io::Result<()> {
    use crate::network::Scope;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[derive(Default)]
    struct Account {
        reservations: AtomicUsize,
        leases: AtomicUsize,
    }

    impl Monitor for Account {
        fn duplex(&self) -> bool {
            true
        }

        fn try_upload(&self) -> Option<Box<dyn Send>> {
            self.leases.fetch_add(1, Ordering::Relaxed);
            Some(Box::new(()))
        }

        fn reserve_upload(&self, n: u32, _: &dyn Fn() -> bool) -> io::Result<()> {
            assert!(n > 0 && n <= BLOCK as u32);
            self.reservations.fetch_add(n as usize, Ordering::Relaxed);
            Ok(())
        }

        fn uploaded(&self, _: SocketAddr, _: u32) {
            panic!("metadata is not file payload");
        }
    }

    async fn frame(peer: &mut tokio::net::TcpStream) -> io::Result<Vec<u8>> {
        let len = peer.read_u32().await? as usize;
        assert!(len <= 2 * BLOCK);
        let mut bytes = vec![0; len];
        peer.read_exact(&mut bytes).await?;
        Ok(bytes)
    }

    let mut raw =
        format!("d6:lengthi{SIZE}e4:name1:x12:piece lengthi{SIZE}e6:pieces20:").into_bytes();
    raw.extend([42; 20]);
    raw.extend(format!("5:extra{BLOCK}:").bytes());
    raw.extend([7; BLOCK]);
    raw.push(b'e');
    let bytes = [b"d4:info", raw.as_slice(), b"e"].concat();
    let torrent = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
    let meta = torrent.info.torrent_with_metadata()?;
    let layout = Layout::new(&torrent.info, &[(0, SIZE as u64)], &[])?;
    let account = Arc::new(Account::default());
    let mut options = SwarmOptions::default();
    options.network.monitor = Some(account.clone());
    options.network.pex = true;
    let file = File::new(false);
    let live = LiveStorage::new(meta, &layout, &file, &options, TIMEOUT)?;
    let partial = PieceLog::default();
    partial.finish();
    assert!(meta.seed_info(&partial).is_none());
    live.pieces.push(0);
    assert!(meta.seed_info(&live.pieces).is_none());
    live.pieces.finish();
    assert!(meta.seed_info(&live.pieces).is_some());
    let mut private = meta;
    private.private_scope = Some(Scope::Loopback);
    assert!(private.seed_info(&live.pieces).is_none());

    live.with_duplex(|source| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            tokio::time::timeout(TIMEOUT, async {
                let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
                let (events, _rx) = tokio::sync::mpsc::channel(8);
                let (_commands, peer) = net::spawn_seed(
                    1,
                    listener.local_addr()?,
                    &meta,
                    events,
                    &options.network,
                    source.unwrap(),
                );
                let (mut client, _) = listener.accept().await?;
                let mut hello = [0; 68];
                client.read_exact(&mut hello).await?;
                hello[27] = 0;
                hello[48..].fill(42);
                client.write_all(&hello).await?;
                assert_eq!(frame(&mut client).await?, [5, 0x80]);
                let hello = frame(&mut client).await?;
                assert_eq!(&hello[..2], &[20, 0]);
                let fields = crate::bencode::parse(&hello[2..])?;
                let map = fields.get(b"m").unwrap();
                assert_eq!(map.get(b"ut_metadata").unwrap().int(), Some(1));
                assert_eq!(map.get(b"ut_pex").unwrap().int(), Some(3));
                assert_eq!(fields.get(b"reqq").unwrap().int(), Some(2048));
                let mapping = codec::extension(0, b"d1:md11:ut_metadatai42eee");
                client.write_all(&mapping).await?;
                let mut total = 0;
                for (i, chunk) in raw.chunks(BLOCK).enumerate() {
                    let request = format!("d8:msg_typei0e5:piecei{i}ee");
                    let frame_out = codec::extension(1, request.as_bytes());
                    client.write_all(&frame_out).await?;
                    let reply = frame(&mut client).await?;
                    total += 4 + reply.len();
                    assert_eq!(&reply[..2], &[20, 42]);
                    let (_, used) = crate::bencode::prefix(&reply[2..])?;
                    assert_eq!(&reply[2 + used..], chunk);
                }
                assert_eq!(account.reservations.load(Ordering::Relaxed), total);
                assert_eq!(account.leases.load(Ordering::Relaxed), 2);
                assert_eq!(file.reads.load(Ordering::Relaxed), 0);
                client.shutdown().await?;
                peer.await?;
                Ok(())
            })
            .await?
        })
    })
}

#[test]
fn public_super_seed_sends_one_have_and_withholds_other_pieces() -> io::Result<()> {
    struct Twin;

    impl Monitor for Twin {
        fn super_seed(&self) -> bool {
            true
        }
    }

    impl FileIo for Twin {
        fn read(&self, _: u32, _: u64, buf: &mut [u8]) -> io::Result<()> {
            buf.fill(42);
            Ok(())
        }
        fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            unreachable!()
        }
    }

    let mut raw = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{BLOCK}e6:pieces40:",
        2 * BLOCK
    )
    .into_bytes();
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &[42; BLOCK]);
    raw.extend(hash.as_ref().repeat(2));
    raw.extend(b"ee");
    let file = TorrentFile::parse(&raw)?;
    let meta = file.info.torrent()?;
    let layout = Layout::new(&file.info, &[(0, (2 * BLOCK) as u64)], &[])?;
    let mut options = SwarmOptions::default();
    options.network.monitor = Some(Arc::new(Twin));
    let live = LiveStorage::new(meta, &layout, &Twin, &options, TIMEOUT)?;
    live.download(&[], |_| {})?;

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, TIMEOUT)?;
    let (socket, _) = listener.accept()?;
    peer.set_read_timeout(Some(TIMEOUT))?;
    peer.set_write_timeout(Some(TIMEOUT))?;
    let mut hello = codec::Geometry::from(&meta).handshake(Some([42; 20]))?;
    hello[27] = 0;
    peer.write_all(&hello)?;
    peer.write_all(codec::INTERESTED)?;
    let request = |index| Block {
        index,
        begin: 0,
        len: 8,
    };
    peer.write_all(&codec::request(request(1)))?;
    peer.write_all(&codec::request(request(0)))?;
    peer.write_all(&codec::have(0))?;
    peer.shutdown(Shutdown::Write)?;
    assert_eq!(live.serve(socket, |_| Ok(()), |_| {})?, 8);
    peer.read_exact(&mut hello)?;
    let mut frames = Vec::new();
    peer.read_to_end(&mut frames)?;
    let expected = [
        codec::bitfield(&[0]),
        codec::have(0),
        vec![0, 0, 0, 1, 1],
        codec::padded_piece(request(0), &[42; 8]),
        codec::have(1),
    ]
    .concat();
    assert_eq!(frames, expected);
    Ok(())
}

#[test]
fn interleaved_small_pieces_share_one_read_and_recheck_private_hits() -> io::Result<()> {
    const COUNT: usize = 64;
    const LEN: usize = COUNT * BLOCK;

    struct Host {
        protected: AtomicBool,
        replaced: AtomicBool,
        reads: AtomicUsize,
    }

    impl FileIo for Host {
        fn can_reuse_upload(&self, _: u32) -> bool {
            self.protected.load(Ordering::Acquire)
        }
        fn validate_upload(&self, id: u32) -> io::Result<()> {
            assert_eq!(id, 0);
            if self.replaced.load(Ordering::Acquire) {
                return Err(io::ErrorKind::NotFound.into());
            }
            Ok(())
        }
        fn read(&self, _: u32, _: u64, buf: &mut [u8]) -> io::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            buf.fill(42);
            Ok(())
        }
        fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            unreachable!()
        }
    }

    let mut raw = format!(
        "d4:infod6:lengthi{LEN}e4:name1:x12:piece lengthi{BLOCK}e6:pieces{}:",
        COUNT * 20
    )
    .into_bytes();
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &[42; BLOCK]);
    raw.extend(hash.as_ref().repeat(COUNT));
    raw.extend(b"ee");
    let file = TorrentFile::parse(&raw)?;
    let meta = file.info.torrent()?;
    let layout = Layout::new(&file.info, &[(0, LEN as u64)], &[])?;
    let options = SwarmOptions::default();
    let host = Host {
        protected: true.into(),
        replaced: false.into(),
        reads: 0.into(),
    };
    let live = LiveStorage::new(meta, &layout, &host, &options, TIMEOUT)?;
    live.download(&[], |_| {})?;
    host.reads.store(0, Ordering::Relaxed);
    let load = |cache: &mut memory::PieceCache, index| {
        live.upload.verified_piece(
            cache,
            Some(&live),
            &|| Ok(()),
            index,
            &mut |at, buf| host.read(0, at, buf),
            |piece| piece[0],
        )
    };
    for _ in 0..2 {
        let mut cache = MemoryBudget::default().cache();
        for index in 0..COUNT as u32 {
            assert_eq!(load(&mut cache, index)?, 42);
        }
    }
    assert_eq!(host.reads.load(Ordering::Relaxed), COUNT);
    host.protected.store(false, Ordering::Release);
    let mut cache = MemoryBudget::default().cache();
    assert_eq!(load(&mut cache, 0)?, 42);
    host.replaced.store(true, Ordering::Release);
    let err = load(&mut cache, 0).unwrap_err();
    assert!(DiskVerified::is_source_error(&err));
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    assert_eq!(host.reads.load(Ordering::Relaxed), COUNT + 1);
    Ok(())
}
