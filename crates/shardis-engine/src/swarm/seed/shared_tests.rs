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
