use shardis_engine::{
    metainfo::TorrentFile,
    network::Monitor,
    storage::{FileIo, Layout, Part},
    wire::{MemoryBudget, SwarmOptions},
};
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::{env, fs, path::Path, thread};

struct Lab(MemoryBudget);

impl Monitor for Lab {
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.0)
    }
}

// Count calls at the storage interface. Bytes reside in memory, so the count
// does not depend on the kernel's page cache or on physical disk throughput.
struct Counter {
    data: Vec<u8>,
    calls: AtomicUsize,
    bytes: AtomicUsize,
}

impl FileIo for Counter {
    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!(id, 0);
        let start = usize::try_from(offset).unwrap();
        buf.copy_from_slice(&self.data[start..start + buf.len()]);
        self.calls.fetch_add(1, Relaxed);
        self.bytes.fetch_add(buf.len(), Relaxed);
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("read-only seed");
    }
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().collect();
    if args[1] == "inspect" {
        use shardis_engine::network::Scope;
        match TorrentFile::parse_for_session(&fs::read(&args[2])?, Scope::Loopback) {
            Ok(meta) => {
                assert!(meta.info.check_piece(0, &fs::read(&args[3])?));
                println!("accepted");
            }
            Err(err) => println!("{err}"),
        }
        return Ok(());
    }
    let meta = TorrentFile::parse(&fs::read(&args[1])?)?;
    let addr: SocketAddr = args[3].parse().unwrap();
    assert!(addr.ip().is_loopback());
    let mut options = SwarmOptions::default();
    options.network.monitor = Some(Arc::new(Lab(MemoryBudget::default())));
    let torrent = meta.info.torrent()?;
    let path = Path::new(&args[2]).join("payload.bin");
    if let Some(peers) = args.get(4) {
        let peers: u32 = peers.parse().unwrap();
        assert!((1..=4).contains(&peers));
        let layout = Layout::new(&meta.info, &[(0, meta.info.length())], &[])?;
        let counter = Counter {
            data: fs::read(path)?,
            calls: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
        };
        let seed = torrent.check_storage(&layout, &counter, &options, |_| {})?.verified;
        assert!(seed.has_piece(2));
        counter.calls.store(0, Relaxed);
        counter.bytes.store(0, Relaxed);
        thread::scope(|scope| {
            for _ in 0..peers {
                scope.spawn(|| {
                    let stream = TcpStream::connect(addr).unwrap();
                    let sent = seed.serve_storage(stream, &layout, &counter, |_| Ok(())).unwrap();
                    assert!(sent > 0);
                });
            }
        });
        println!("{} {}", counter.calls.load(Relaxed), counter.bytes.load(Relaxed));
    } else {
        let part = Part {
            len: meta.info.length(),
            selected: true,
            file: fs::OpenOptions::new().read(true).write(true).create_new(true).open(path)?,
        };
        let stats = torrent.download_to_disk(&[addr], vec![part], &options)?.stats;
        assert_eq!(stats.selected_bytes, meta.info.length());
        assert_eq!(stats.reused_bytes, 0);
        assert_eq!(stats.hash_failures, 0);
        println!("peak_requests {}", stats.peak_requests);
    }
    Ok(())
}
