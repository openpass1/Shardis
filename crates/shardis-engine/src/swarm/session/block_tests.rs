//! A single block slot must suffice to download and verify a multi-block piece.
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, TcpListener},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    metainfo::TorrentFile,
    network::Monitor,
    pieces::BLOCK_SIZE,
    storage::{FileIo, Layout},
    wire::{LiveStorage, MemoryBudget, SwarmOptions},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

const PIECE: usize = 2 * BLOCK_SIZE as usize;
const LIMIT: Duration = Duration::from_secs(8);

struct Host {
    budget: MemoryBudget,
    bytes: Mutex<Vec<u8>>,
    stop: Arc<AtomicBool>,
    failure: Option<ErrorKind>,
}

impl Monitor for Host {
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.budget)
    }
}

impl FileIo for Host {
    fn read(&self, _: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        buf.copy_from_slice(&self.bytes.lock().unwrap()[at as usize..][..buf.len()]);
        Ok(())
    }

    fn write(&self, _: u32, at: u64, buf: &[u8]) -> io::Result<()> {
        assert_eq!(self.budget.blocks.available_permits(), 0);
        assert_eq!(self.budget.block_stats().idle, 0);
        match self.failure {
            Some(ErrorKind::Interrupted) => self.stop.store(true, Ordering::Release),
            Some(error) => return Err(error.into()),
            None => (),
        }
        self.bytes.lock().unwrap()[at as usize..][..buf.len()].copy_from_slice(buf);
        Ok(())
    }
}

#[test]
fn block_budget_follows_live_writes_and_returns_on_stop_or_disk_failure() -> io::Result<()> {
    let data = vec![47; PIECE + 37];
    let mut raw = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{PIECE}e6:pieces40:",
        data.len()
    )
    .into_bytes();
    for piece in data.chunks(PIECE) {
        raw.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
    }
    raw.extend_from_slice(b"ee");
    let torrent = TorrentFile::parse(&raw)?;
    let meta = torrent.info.torrent()?;
    let layout = Layout::new(&torrent.info, &[(0, data.len() as u64)], &[])?;
    let seed = meta.complete(data.clone());
    let budget = MemoryBudget::for_test(PIECE, 1);
    for failure in [
        Some(ErrorKind::StorageFull),
        Some(ErrorKind::Interrupted),
        None,
    ] {
        let before = budget.block_stats().returned;
        let mut options = SwarmOptions {
            timeout: LIMIT,
            ..SwarmOptions::default()
        };
        let host = Arc::new(Host {
            budget: budget.clone(),
            bytes: Mutex::new(vec![0; data.len()]),
            stop: options.stop.clone(),
            failure,
        });
        options.network.monitor = Some(host.clone());
        let live = LiveStorage::new(meta, &layout, &*host, &options, LIMIT)?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        thread::scope(|scope| -> io::Result<()> {
            let server = scope.spawn(|| {
                let start = Instant::now();
                loop {
                    match listener.accept() {
                        Ok((socket, _)) => {
                            socket.set_nonblocking(false)?;
                            return seed.serve_one(socket);
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < LIMIT => {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(e) => return Err(e),
                    }
                }
            });
            let result = live.download(&[listener.local_addr()?], |_| {});
            let sent = server.join().unwrap();
            if let Some(error) = failure {
                // A failed transfer can close the socket mid-frame.
                assert_eq!(result.unwrap_err().kind(), error);
            } else {
                assert_eq!(sent?, data.len() as u64);
                assert_eq!(result?.network_bytes, data.len() as u64);
                assert_eq!(*host.bytes.lock().unwrap(), data);
            }
            Ok(())
        })?;
        assert_eq!(budget.blocks.available_permits(), 1);
        let stats = budget.block_stats();
        assert!(stats.returned > before);
        assert_eq!(stats.allocations, 1);
        assert_eq!(stats.returned, stats.allocations + stats.reused);
        assert_eq!(stats.idle, 1);
    }
    Ok(())
}
