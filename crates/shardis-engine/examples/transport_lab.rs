//! Real Shardis uploader and downloader with one transport forced on both
//! endpoints. Only accepts a size and a protocol, never a network address.
//! For controlled RTT and loss see docs/engine-2b/lab/transport.
use std::{
    env, io,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::TorrentFile,
    network::{Monitor, Network, PeerTransport, Scope},
    pieces::{BLOCK_SIZE, Block},
    storage::{FileIo, Layout, Part},
    wire::{LiveStorage, MemoryBudget, SwarmOptions, UploadEvent, UtpListener, UtpPeer},
};
use tokio::{net::TcpListener, time::timeout};

const MIB: usize = 1 << 20;
const LIMIT: Duration = Duration::from_secs(120);

struct Source(Vec<u8>);

impl FileIo for Source {
    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!(id, 0);
        buf.copy_from_slice(&self.0[at as usize..][..buf.len()]);
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
}

fn data(mib: usize) -> io::Result<(Source, TorrentFile)> {
    let len = mib * MIB;
    let mut bytes = vec![0x5a; len];
    for (number, block) in bytes.chunks_mut(BLOCK_SIZE as usize).enumerate() {
        block[..8].copy_from_slice(&(number as u64).to_be_bytes());
    }
    let mut raw = format!(
        "d4:infod6:lengthi{len}e4:name1:x12:piece lengthi{MIB}e6:pieces{}:",
        mib * 20
    )
    .into_bytes();
    for piece in bytes.chunks(MIB) {
        raw.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
    }
    raw.extend_from_slice(b"ee");
    Ok((Source(bytes), TorrentFile::parse(&raw)?))
}

#[derive(Default)]
struct Sample {
    memory: MemoryBudget,
    bytes: usize,
    accepted: AtomicUsize,
    quarter: OnceLock<Instant>,
    three_quarters: OnceLock<Instant>,
}

impl Monitor for Sample {
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.memory)
    }

    fn downloaded(&self, block: Block) {
        let n = block.len as usize;
        let done = self.accepted.fetch_add(n, Relaxed) + n;
        if done == self.bytes / 4 {
            self.quarter.set(Instant::now()).unwrap();
        }
        if done == 3 * self.bytes / 4 {
            self.three_quarters.set(Instant::now()).unwrap();
        }
    }
}

fn options(transport: PeerTransport, monitor: Arc<Sample>) -> SwarmOptions {
    SwarmOptions {
        timeout: LIMIT,
        request_timeout: Duration::from_secs(25),
        network: Network {
            scope: Scope::Loopback,
            transport,
            monitor: Some(monitor),
            ..Default::default()
        },
        ..Default::default()
    }
}

enum Listener {
    Tcp(TcpListener),
    Utp(UtpListener),
}

enum Stream {
    Tcp(TcpStream),
    Utp(UtpPeer),
}

impl Listener {
    async fn bind(transport: PeerTransport) -> io::Result<(Self, SocketAddr)> {
        let local = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        match transport {
            PeerTransport::Tcp => {
                let tcp = TcpListener::bind(local).await?;
                let addr = tcp.local_addr()?;
                Ok((Self::Tcp(tcp), addr))
            }
            PeerTransport::Utp => {
                let utp = UtpListener::bind(local, Scope::Loopback, 1)?;
                let addr = utp.local_addr();
                Ok((Self::Utp(utp), addr))
            }
            PeerTransport::TcpThenUtp => unreachable!(),
        }
    }

    async fn accept(&mut self) -> io::Result<Stream> {
        match self {
            Self::Tcp(tcp) => {
                let stream = tcp.accept().await?.0.into_std()?;
                stream.set_nonblocking(false)?;
                Ok(Stream::Tcp(stream))
            }
            Self::Utp(utp) => Ok(Stream::Utp(utp.accept().await?)),
        }
    }
}

fn measure(transport: PeerTransport, mib: usize) -> io::Result<()> {
    let (source, torrent) = data(mib)?;
    let len = source.0.len() as u64;
    let layout = Layout::new(&torrent.info, &[(0, len)], &[])?;
    let meta = torrent.info.torrent()?;
    let seed_options = options(transport, Arc::default());
    let seed = LiveStorage::new(meta, &layout, &source, &seed_options, LIMIT)?;
    let seed_stats = seed.download(&[], |_| {})?;
    assert_eq!(seed_stats.reused_bytes, len);
    assert_eq!(seed_stats.network_bytes, 0);

    let sample = Arc::new(Sample {
        bytes: len as usize,
        ..Default::default()
    });
    let client = options(transport, sample.clone());
    let part = Part {
        file: tempfile::tempfile()?,
        selected: true,
        len,
    };
    let sent = AtomicUsize::default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (stats, total) = thread::scope(|scope| {
        runtime.block_on(async {
            let (mut listener, addr) = Listener::bind(transport).await?;
            let download = scope.spawn(move || {
                let start = Instant::now();
                let result = meta.download_to_disk(&[addr], vec![part], &client)?;
                assert!((0..mib as u32).all(|i| result.verified.has_piece(i)));
                Ok::<_, io::Error>((result.stats, start.elapsed()))
            });
            let peer = timeout(Duration::from_secs(10), listener.accept()).await??;
            let upload = scope.spawn(|| {
                let observe = |event| {
                    if let UploadEvent::Sent(n) = event {
                        sent.fetch_add(n as usize, Relaxed);
                    }
                };
                match peer {
                    Stream::Tcp(stream) => seed.serve(stream, |_| Ok(()), observe),
                    Stream::Utp(stream) => seed.serve_utp(stream, |_| Ok(()), observe),
                }
            });
            // Keep the µTP dispatcher alive until both blocking workers exit.
            // Their shutdown time is outside the download interval.
            while !download.is_finished() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            seed_options.stop.store(true, Relaxed);
            while !upload.is_finished() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let stats = download.join().unwrap()?;
            if let Err(e) = upload.join().unwrap()
                && !matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::UnexpectedEof
                )
            {
                return Err(e);
            }
            Ok::<_, io::Error>(stats)
        })
    })?;
    assert_eq!(sent.load(Relaxed) as u64, len);
    assert_eq!(sample.accepted.load(Relaxed) as u64, len);
    assert_eq!(stats.selected_bytes, len);
    assert_eq!(stats.reused_bytes, 0);
    assert_eq!(stats.network_bytes, len);
    assert_eq!(stats.hash_failures, 0);
    let mid = *sample.three_quarters.get().unwrap() - *sample.quarter.get().unwrap();
    let mbits = len as f64 * 8.0 / 1e6;
    println!(
        "{transport:?},{mib},{},{:.3},{:.3},{},{}",
        total.as_micros(),
        mbits / total.as_secs_f64(),
        0.5 * mbits / mid.as_secs_f64(),
        stats.peak_requests,
        stats.peak_disk_jobs
    );
    Ok(())
}

fn main() -> io::Result<()> {
    let mut args = env::args().skip(1);
    let invalid = || io::Error::other("usage: transport_lab <tcp|utp> <MiB 1..16>");
    let transport = match args.next().as_deref() {
        Some("tcp") => PeerTransport::Tcp,
        Some("utp") => PeerTransport::Utp,
        _ => return Err(invalid()),
    };
    let mib = args
        .next()
        .and_then(|v| v.parse().ok())
        .filter(|n| (1..=16).contains(n))
        .ok_or_else(invalid)?;
    if args.next().is_some() {
        return Err(invalid());
    }
    measure(transport, mib)
}

#[test]
fn verify_one_mib_on_both_real_transports() -> io::Result<()> {
    measure(PeerTransport::Tcp, 1)?;
    measure(PeerTransport::Utp, 1)
}
