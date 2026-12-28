//! A libtorrent 2.1.3 receiver connects directly to Shardis over IPv4 loopback.

use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{
    metainfo::TorrentFile,
    network::Scope,
    storage::{FileIo, Layout},
    wire::{LiveStorage, SwarmOptions, UploadEvent, UtpListener, UtpPeer},
};
use tokio::time::{sleep, timeout};

const PIECE: usize = 32768;
const TOTAL: usize = 6 * PIECE + 12345;
const LIMIT: Duration = Duration::from_secs(30);

struct Receiver(Child);

impl Drop for Receiver {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Receiver {
    fn start(root: &Path, port: u16) -> io::Result<Self> {
        let python = std::env::var_os("PYTHON")
            .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
        Ok(Self(
            Command::new(python)
                .arg("-B")
                .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_utp_upload.py"))
                .arg(port.to_string())
                .arg(PIECE.to_string())
                .arg(TOTAL.to_string())
                .current_dir(root)
                .spawn()?,
        ))
    }

    async fn wait(&mut self) -> io::Result<()> {
        loop {
            if let Some(status) = self.0.try_wait()? {
                if status.success() {
                    return Ok(());
                }
                return Err(io::Error::other(format!("libtorrent exited: {status}")));
            }
            sleep(Duration::from_millis(20)).await;
        }
    }
}

struct Source(Vec<u8>);

impl FileIo for Source {
    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!(id, 0);
        buf.copy_from_slice(&self.0[at as usize..][..buf.len()]);
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("unexpected write to complete source")
    }
}

fn upload(peer: UtpPeer, root: &Path, source: &Source) -> io::Result<()> {
    let torrent = TorrentFile::parse(&fs::read(root.join("fixture.torrent"))?)?;
    assert_eq!(torrent.info.length(), TOTAL as u64);
    let layout = Layout::new(&torrent.info, &[(0, TOTAL as u64)], &[])?;
    let options = SwarmOptions::default();
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, source, &options, LIMIT)?;
    let stats = live.download(&[], |_| {})?;
    assert_eq!(stats.reused_bytes, TOTAL as u64);
    assert_eq!(stats.network_bytes, 0);

    let mut reserved = Vec::new();
    let mut events = Vec::new();
    let sent = live
        .serve_utp(
            peer,
            |bytes| {
                // Hold the first block until libtorrent has inspected the live
                // peer. Otherwise a fast transfer could finish between polls.
                if reserved.is_empty() {
                    let start = Instant::now();
                    while !root.join("transport-ok").try_exists()? {
                        if start.elapsed() >= Duration::from_secs(5) {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "uTP not confirmed",
                            ));
                        }
                        thread::sleep(Duration::from_millis(10));
                    }
                }
                reserved.push(bytes);
                Ok(())
            },
            |event| events.push(event),
        )
        .inspect_err(|error| {
            eprintln!(
                "uTP upload failed after {} events, {} reserved bytes and {} sent bytes ({error})",
                events.len(),
                reserved.iter().sum::<u32>(),
                events
                    .iter()
                    .map(|e| match e {
                        UploadEvent::Connected => 0,
                        UploadEvent::Sent(n) => *n,
                    })
                    .sum::<u32>()
            );
        })?;
    assert_eq!(sent, TOTAL as u64);
    assert_eq!(reserved.iter().copied().map(u64::from).sum::<u64>(), sent);
    assert_eq!(events.first(), Some(&UploadEvent::Connected));
    assert!(
        events[1..]
            .iter()
            .copied()
            .eq(reserved.into_iter().map(UploadEvent::Sent))
    );
    Ok(())
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn libtorrent_downloads_over_one_incoming_utp_connection() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let source = Source((0..TOTAL).map(|i| (i % 251 + 1) as u8).collect());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    thread::scope(|scope| {
        runtime.block_on(async {
            let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
            let mut listener = UtpListener::bind(addr, Scope::Loopback, 1)?;
            let mut receiver = Receiver::start(root, listener.local_addr().port())?;
            let peer = tokio::select! {
                result = timeout(LIMIT, listener.accept()) => result??,
                status = receiver.wait() => {
                    status?;
                    return Err(io::Error::other("receiver exited without connecting"));
                }
            };
            assert_eq!(peer.remote_addr().ip(), Ipv4Addr::LOCALHOST);
            // Only the reactor runs on this thread. The synchronous upload
            // can wait for socket I/O while the listener continues polling.
            let worker = scope.spawn(|| upload(peer, root, &source));
            timeout(LIMIT + Duration::from_secs(5), async {
                while !worker.is_finished() {
                    sleep(Duration::from_millis(10)).await;
                }
                worker.join().unwrap()?;
                fs::write(root.join("upload-closed"), [])?;
                receiver.wait().await
            })
            .await?
        })
    })?;
    assert!(
        fs::read(root.join("target/fixture.bin"))? == source.0,
        "bytes differ"
    );
    Ok(())
}
