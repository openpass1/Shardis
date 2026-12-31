use super::*;
use crate::{
    metainfo::TorrentFile,
    network::{Monitor, Network},
    storage::{FileIo, Layout},
    wire::{LiveStorage, MAX_V1_PIECE_SIZE, SwarmOptions},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, TcpListener},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Instant,
};

const LIMIT: Duration = Duration::from_secs(8);

fn wait_for_queue(memory: &MemoryBudget, len: usize) {
    let start = Instant::now();
    while memory.pieces.lock().unwrap().waiting.len() != len {
        assert!(start.elapsed() < LIMIT, "expected {len} waiters");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn write_scratch_never_steals_a_copy_or_skips_a_waiter() -> io::Result<()> {
    let memory = MemoryBudget::for_test(64, 1);
    let mut owner = memory.cache();
    let mut other = memory.cache();
    assert!(owner.try_reuse().is_none());
    owner.acquire(64, || Ok(()))?.mark_verified(5);
    assert!(other.try_reuse().is_none());
    {
        let mut pool = memory.pieces.lock().unwrap();
        assert!(owner.try_reuse().is_none());
        pool.waiting.push_back(other.owner.clone());
    }
    assert!(owner.try_reuse().is_none());
    memory.pieces.lock().unwrap().waiting.pop_front();
    {
        let mut scratch = owner.try_reuse().unwrap();
        assert_eq!(scratch.verified(), Some(5));
        scratch[0] = 1;
        assert!(scratch.verified().is_none());
    }
    assert_eq!(memory.pieces.lock().unwrap().bytes, 64);
    drop(other.acquire(64, || Ok(()))?);
    assert!(owner.try_reuse().is_none());
    Ok(())
}

#[test]
fn fresh_piece_moves_once_in_the_same_session_without_growing_the_pool() -> io::Result<()> {
    let budget = MemoryBudget::for_test(6, 1);
    let mut disk = budget.cache();
    let mut peer = budget.cache();
    let mut other = budget.cache();
    let live = PieceLog::default();
    let unrelated = PieceLog::default();
    live.push(2);
    unrelated.push(2);
    peer.acquire(2, || Ok(()))?.mark_verified(0);
    let original = {
        let mut bytes = disk.acquire(4, || Ok(()))?;
        bytes.copy_from_slice(b"data");
        bytes.mark_download(live.clone(), 2);
        bytes.as_ptr()
    };
    assert!(!peer.take_download(&unrelated, 2, 4, || unreachable!()));
    assert!(!peer.take_download(&live, 2, 3, || unreachable!()));
    assert!(!peer.take_download(&live, 1, 4, || unreachable!()));
    assert!(!peer.take_download(&live, 2, 4, || false));
    assert!(peer.is_cached(0));
    // A waiter arriving during source authorization wins.
    assert!(!peer.take_download(&live, 2, 4, || {
        let mut pool = budget.pieces.try_lock().expect("lock held during callback");
        pool.waiting.push_back(other.owner.clone());
        true
    }));
    assert!(!peer.take_download(&live, 2, 4, || unreachable!()));
    budget.pieces.lock().unwrap().waiting.pop_front();
    assert!(peer.take_download(&live, 2, 4, || true));
    assert!(!other.take_download(&live, 2, 4, || unreachable!()));
    assert!(!peer.is_cached(0));
    assert!(peer.is_cached(2));
    {
        let bytes = peer.acquire(4, || Ok(()))?;
        assert_eq!(bytes.as_ptr(), original);
        assert_eq!(&*bytes, b"data");
        let spare = disk.try_reuse().unwrap();
        assert_eq!(spare.len(), 2);
        assert!(spare.verified().is_none());
    }
    assert_eq!(budget.pieces.lock().unwrap().bytes, 6);
    drop((disk, peer));
    assert_eq!(budget.pieces.lock().unwrap().bytes, 0);
    Ok(())
}

#[test]
fn reused_or_revoked_read_back_cannot_be_taken_during_a_host_check() -> io::Result<()> {
    let budget = MemoryBudget::for_test(4, 1);
    let mut disk = budget.cache();
    let mut other = budget.cache();
    let mut peer = budget.cache();
    let live = PieceLog::default();
    live.push(0);
    for action in 0..3 {
        disk.acquire(4, || Ok(()))?.mark_download(live.clone(), 0);
        assert!(!peer.take_download(&live, 0, 4, || {
            match action {
                0 => disk.try_reuse().unwrap()[0] = 5, // joined write
                1 => disk.revoke_downloads(&live),     // reconnect
                _ => drop(other.acquire(4, || Ok(())).unwrap()), // eviction
            }
            true
        }));
        assert!(!peer.is_cached(0));
        assert_eq!(budget.pieces.lock().unwrap().bytes, 4);
    }
    drop((disk, other));
    assert_eq!(budget.pieces.lock().unwrap().bytes, 0);
    Ok(())
}

#[test]
fn a_cancelled_waiter_never_delays_another_piece_or_revives_old_data() -> io::Result<()> {
    let budget = MemoryBudget::for_test(8, 1);
    let shared = SharedReads::new(budget.clone());
    let live = PieceLog::default();
    live.push(0);
    live.push(1);
    let start = Instant::now();
    let check = || {
        if start.elapsed() < LIMIT {
            Ok(())
        } else {
            Err(io::ErrorKind::TimedOut.into())
        }
    };
    let wait = |n| {
        while budget.pieces.lock().unwrap().readers.len() != n {
            assert!(start.elapsed() < LIMIT);
            thread::sleep(Duration::from_millis(1));
        }
    };
    let stop = AtomicBool::new(false);
    thread::scope(|scope| -> io::Result<()> {
        let mut first = shared.begin(&live, 0, &check)?;
        let mut in_progress = first.cache.acquire(4, check)?;
        let cancelled = scope.spawn(|| {
            let poll = || {
                if stop.load(Ordering::Acquire) {
                    Err(ErrorKind::Interrupted.into())
                } else {
                    check()
                }
            };
            shared.begin(&live, 0, &poll).err().unwrap().kind()
        });
        wait(2);
        let next = scope.spawn(|| -> io::Result<()> {
            let mut reader = shared.begin(&live, 0, &check)?;
            assert!(!reader.cache.take_download(&live, 0, 4, || true));
            reader.cache.acquire(4, check)?.mark_verified(0);
            reader.publish()
        });
        wait(3);
        // A different piece must be able to finish before the first read.
        {
            let mut independent = shared.begin(&live, 1, &check)?;
            independent.cache.acquire(4, check)?.mark_verified(1);
            independent.publish()?;
        }
        stop.store(true, Ordering::Release);
        assert_eq!(cancelled.join().unwrap(), ErrorKind::Interrupted);
        wait(2);
        budget.cache().revoke_downloads(&live);
        in_progress.mark_verified(0);
        drop(in_progress);
        assert_eq!(first.publish().unwrap_err().kind(), ErrorKind::Interrupted);
        drop(first);
        next.join().unwrap()
    })?;
    wait(0);
    assert!(budget.cache().take_download(&live, 0, 4, || true));
    drop(shared);
    assert_eq!(budget.pieces.lock().unwrap().bytes, 0);
    Ok(())
}

#[test]
fn a_full_piece_cannot_pin_the_pool_or_borrow_speculative_scratch() -> io::Result<()> {
    let memory = MemoryBudget::default();
    let size = MAX_V1_PIECE_SIZE as usize;
    let mut upload = memory.cache();
    let mut scan = memory.cache();
    let scratch = scan.scratch();
    assert!(scratch.try_spare(size).is_none());
    // The full-size check must make progress even with all block permits
    // held by queued writes. A later scan can evict the idle upload copy.
    let _blocks = memory
        .blocks
        .try_acquire_many(memory.blocks.available_permits() as u32)
        .unwrap();
    thread::scope(|scope| -> io::Result<()> {
        let mut held = upload.acquire(size, || Ok(()))?;
        held.mark_verified(1);
        assert_eq!(memory.pieces.lock().unwrap().bytes, 16 * MIB);
        let next = scope.spawn(|| -> io::Result<()> {
            let start = Instant::now();
            let bytes = scan.acquire(size, || {
                if start.elapsed() < LIMIT {
                    Ok(())
                } else {
                    Err(ErrorKind::TimedOut.into())
                }
            })?;
            assert!(bytes.verified().is_none());
            Ok(())
        });
        wait_for_queue(&memory, 1);
        assert!(scratch.try_spare(1).is_none());
        drop(held);
        next.join().unwrap()
    })?;
    assert!(!upload.is_cached(1));
    drop(scan);
    assert_eq!(memory.pieces.lock().unwrap().bytes, 0);
    Ok(())
}

#[test]
fn full_budget_releases_cancelled_head_and_evicts_idle_copies() -> io::Result<()> {
    let memory = MemoryBudget::default();
    let max = 4 * MIB;
    assert_eq!(
        memory.blocks.available_permits() * BLOCK_SIZE as usize,
        4 * MIB
    );
    let mut caches = (0..4).map(|_| memory.cache()).collect::<Vec<_>>();
    let mut held = caches
        .iter_mut()
        .map(|c| c.acquire(max, || Ok(())))
        .collect::<io::Result<Vec<_>>>()?;
    assert_eq!(memory.pieces.lock().unwrap().bytes, 16 * MIB);
    thread::scope(|scope| {
        let stop = Arc::new(AtomicBool::new(false));
        let cancelled = stop.clone();
        let mut head = memory.cache();
        let first = scope.spawn(move || {
            let start = Instant::now();
            head.acquire(MAX_V1_PIECE_SIZE as usize, || {
                if cancelled.load(Ordering::Acquire) {
                    return Err(ErrorKind::Interrupted.into());
                }
                if start.elapsed() >= LIMIT {
                    return Err(ErrorKind::TimedOut.into());
                }
                Ok(())
            })
            .err()
            .unwrap()
            .kind()
        });
        wait_for_queue(&memory, 1);
        let mut tail = memory.cache();
        let second = scope.spawn(move || {
            let start = Instant::now();
            let check = || {
                if start.elapsed() < LIMIT {
                    Ok(())
                } else {
                    Err(ErrorKind::TimedOut.into())
                }
            };
            let mut short = tail.acquire(7, check).unwrap();
            assert!(short.verified().is_none());
            short.mark_verified(0);
            drop(short);
            let grown = tail.acquire(max, check).unwrap();
            assert!(grown.verified().is_none());
        });
        wait_for_queue(&memory, 2);
        stop.store(true, Ordering::Release);
        assert_eq!(first.join().unwrap(), ErrorKind::Interrupted);
        wait_for_queue(&memory, 1);
        held.pop().unwrap();
        second.join().unwrap();
    });
    drop(held);
    drop(caches);
    let pool = memory.pieces.lock().unwrap();
    assert_eq!(pool.bytes, 0);
    assert!(pool.waiting.is_empty() && pool.idle.is_empty());
    Ok(())
}

struct Shared(MemoryBudget);
impl Monitor for Shared {
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.0)
    }
}

struct File {
    id: usize,
    reads: mpsc::Sender<usize>,
    bytes: Mutex<Vec<u8>>,
}

impl FileIo for File {
    fn read(&self, _: u32, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.reads.send(self.id).unwrap();
        let at = offset as usize;
        out.copy_from_slice(&self.bytes.lock().unwrap()[at..at + out.len()]);
        Ok(())
    }
    fn write(&self, _: u32, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let at = offset as usize;
        self.bytes.lock().unwrap()[at..at + bytes.len()].copy_from_slice(bytes);
        Ok(())
    }
}

#[test]
fn five_live_downloads_share_one_piece_and_one_block_in_fifo_order() -> io::Result<()> {
    const JOBS: usize = 5;
    let size = 4 * BLOCK_SIZE as usize;
    let data: Vec<_> = (0..size * 3 + 37).map(|i| (i % 251) as u8).collect();
    let len = data.len() as u64;
    let mut bytes = format!("d4:infod6:lengthi{len}e4:name3:abc12:piece lengthi{size}e6:pieces80:")
        .into_bytes();
    for chunk in data.chunks(size) {
        bytes.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, chunk).as_ref());
    }
    bytes.extend_from_slice(b"ee");
    let torrent = TorrentFile::parse(&bytes)?;
    let meta = torrent.info.torrent()?;
    let layout = &Layout::new(&torrent.info, &[(0, len)], &[])?;
    let verified = &meta.complete(data.clone());
    let data = &data;
    let shared = Arc::new(Shared(MemoryBudget::for_test(size, 1)));
    let mut gate = shared.0.cache();
    let (reads, order) = mpsc::channel();
    let (done, checked) = mpsc::channel();
    thread::scope(|scope| -> io::Result<()> {
        let held = gate.acquire(size, || Ok(()))?;
        let mut clients = Vec::new();
        let mut servers = Vec::new();
        let mut resume = Vec::new();
        for id in 0..JOBS {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            listener.set_nonblocking(true)?;
            let addr = listener.local_addr()?;
            servers.push(scope.spawn(move || {
                let start = Instant::now();
                loop {
                    match listener.accept() {
                        Ok((socket, _)) => {
                            socket.set_nonblocking(false)?;
                            return verified.serve_one(socket);
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < LIMIT => {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(e) => return Err(e),
                    }
                }
            }));
            let options = SwarmOptions {
                network: Network {
                    monitor: Some(shared.clone()),
                    ..Default::default()
                },
                timeout: LIMIT,
                ..Default::default()
            };
            let file = File {
                id,
                reads: reads.clone(),
                bytes: Mutex::new(vec![0; data.len()]),
            };
            let done = done.clone();
            let (start, ready) = mpsc::channel();
            resume.push(start);
            clients.push(scope.spawn(move || -> io::Result<()> {
                let live = LiveStorage::new(meta, layout, &file, &options, LIMIT)?;
                let stats = live.download(&[addr], |progress| {
                    if !progress.checking && progress.verified_bytes == 0 {
                        done.send(()).unwrap();
                        ready.recv_timeout(LIMIT).unwrap();
                    }
                })?;
                assert_eq!(stats.network_bytes, len);
                assert_eq!(&file.bytes.into_inner().unwrap(), data);
                Ok(())
            }));
            wait_for_queue(&shared.0, id + 1);
        }
        drop(held);
        // No disk lease may survive the callback waiting for the desktop queue.
        for id in 0..JOBS {
            assert_eq!(order.recv_timeout(LIMIT).unwrap(), id);
            checked.recv_timeout(LIMIT).unwrap();
        }
        assert!(shared.0.pieces.lock().unwrap().bytes <= size);
        for start in resume {
            start.send(()).unwrap();
        }
        for client in clients {
            client.join().unwrap()?;
        }
        for server in servers {
            assert_eq!(server.join().unwrap()?, len);
        }
        Ok(())
    })?;
    assert_eq!(shared.0.blocks.available_permits(), 1);
    assert_eq!(shared.0.pieces.lock().unwrap().bytes, 0);
    Ok(())
}

#[test]
#[ignore = "release loopback comparison of receive-buffer allocations"]
fn measure_block_reuse() -> io::Result<()> {
    use crate::{storage::Part, wire::Verified};

    const PIECE: usize = 256 * 1024;

    fn serve(listener: TcpListener, seed: &Verified<'_>) -> io::Result<u64> {
        let start = Instant::now();
        while start.elapsed() < LIMIT {
            match listener.accept() {
                Ok((socket, peer)) => {
                    assert!(peer.ip().is_loopback());
                    socket.set_nonblocking(false)?;
                    return seed.serve_one(socket);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1));
                }
                Err(e) => return Err(e),
            }
        }
        Err(ErrorKind::TimedOut.into())
    }

    fn sample(seeds: &[Verified<'_>], trial: usize, reuse: bool) -> io::Result<()> {
        let budget = if reuse {
            MemoryBudget::default()
        } else {
            MemoryBudget::without_block_reuse()
        };
        let shared = Arc::new(Shared(budget));
        let jobs = seeds.len();
        let len = seeds[0].bytes.len();
        let files = (0..jobs)
            .map(|_| tempfile::tempfile())
            .collect::<io::Result<Vec<_>>>()?;
        let elapsed = thread::scope(|scope| -> io::Result<Duration> {
            let mut servers = Vec::new();
            let mut clients = Vec::new();
            let mut starts = Vec::new();
            for (seed, file) in seeds.iter().zip(&files) {
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
                let addr = listener.local_addr()?;
                listener.set_nonblocking(true)?;
                servers.push(scope.spawn(move || serve(listener, seed)));
                let options = SwarmOptions {
                    network: Network {
                        monitor: Some(shared.clone()),
                        ..Network::default()
                    },
                    ..SwarmOptions::default()
                };
                let part = Part {
                    file: file.try_clone()?,
                    len: len as u64,
                    selected: true,
                };
                let (start, go) = mpsc::channel();
                starts.push(start);
                clients.push(scope.spawn(move || -> io::Result<()> {
                    go.recv_timeout(LIMIT).unwrap();
                    let result = seed.meta.download_to_disk(&[addr], vec![part], &options)?;
                    assert_eq!(result.stats.selected_bytes, len as u64);
                    assert_eq!(result.stats.reused_bytes, 0);
                    assert_eq!(result.stats.network_bytes, len as u64);
                    assert_eq!(result.stats.hash_failures, 0);
                    assert!((0..len / PIECE).all(|i| result.verified.has_piece(i as u32)));
                    Ok(())
                }));
            }
            let begin = Instant::now();
            for start in starts {
                start.send(()).unwrap();
            }
            for client in clients {
                client.join().unwrap()?;
            }
            let elapsed = begin.elapsed();
            for server in servers {
                assert_eq!(server.join().unwrap()?, len as u64);
            }
            Ok(elapsed)
        })?;

        // Independently reread every file after the timed transfer.
        for (seed, mut file) in seeds.iter().zip(files) {
            assert!(seed.meta.verify(&mut file)?.bytes == seed.bytes);
        }
        let total = jobs * len;
        let blocks = total / BLOCK_SIZE as usize;
        let stats = shared.0.block_stats();
        assert_eq!(shared.0.blocks.available_permits(), 256);
        assert_eq!(shared.0.pieces.lock().unwrap().bytes, 0);
        assert!((1..=256).contains(&stats.peak));
        assert_eq!(stats.allocations + stats.reused, blocks);
        assert_eq!(stats.returned, blocks);
        assert_eq!(stats.copied_bytes, total);
        if reuse {
            assert!(stats.reused > 0);
            assert!(stats.idle <= 32);
        } else {
            assert_eq!(stats.reused, 0);
            assert_eq!(stats.idle, 0);
        }
        let mode = if reuse { "pool" } else { "baseline" };
        println!(
            "block_reuse trial={trial} jobs={jobs} mode={mode} bytes={total} blocks={blocks} \
             allocations={} reused={} copied_bytes={} returned={} idle={} peak={} elapsed_us={}",
            stats.allocations,
            stats.reused,
            stats.copied_bytes,
            stats.returned,
            stats.idle,
            stats.peak,
            elapsed.as_micros(),
        );
        Ok(())
    }

    // Give each job and block a distinct payload. Keep --include-ignored
    // cheap in debug builds and reuse the exact same sources in every trial.
    let mib = if cfg!(debug_assertions) { 1 } else { 32 };
    let len = mib * MIB;
    let mut torrents = Vec::new();
    let mut sources = Vec::new();
    for id in 1..=5 {
        let mut data = vec![id; len];
        let (blocks, tail) = data.as_chunks_mut::<{ BLOCK_SIZE as usize }>();
        assert!(tail.is_empty());
        for (index, block) in blocks.iter_mut().enumerate() {
            block[..4].copy_from_slice(&(index as u32).to_be_bytes());
        }
        let mut bytes = format!(
            "d4:infod6:lengthi{len}e4:name1:{id}12:piece lengthi{PIECE}e6:pieces{}:",
            len / PIECE * 20
        )
        .into_bytes();
        let (pieces, tail) = data.as_chunks::<PIECE>();
        assert!(tail.is_empty());
        for piece in pieces {
            bytes.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
        }
        bytes.extend_from_slice(b"ee");
        torrents.push(TorrentFile::parse(&bytes)?);
        sources.push(data);
    }
    let mut seeds = Vec::new();
    for (torrent, bytes) in torrents.iter().zip(sources) {
        seeds.push(torrent.info.torrent()?.complete(bytes));
    }
    for trial in 1..=4 {
        let pool_first = trial % 2 == 0;
        for jobs in [1, 5] {
            for reuse in [pool_first, !pool_first] {
                sample(&seeds[..jobs], trial, reuse)?;
            }
        }
    }
    Ok(())
}
