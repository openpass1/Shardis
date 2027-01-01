//! A complementary peer on a single socket. No other listener or seed can
//! supply the missing pieces. Synchronize on the actual pacing callback.
use librqbit_utp::{SocketOpts, UtpSocket};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA256, digest};
use shardis_engine::{
    metainfo::TorrentFile,
    network::{Monitor, Network, PeerTransport, Scope},
    storage::{FileIo, Layout},
    wire::{DiskVerified, LiveStorage, MemoryBudget, SwarmOptions, SwarmStats},
};
use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    sync::Notify,
    task::JoinHandle,
    time::timeout,
};

const LOCAL: (Ipv4Addr, u16) = (Ipv4Addr::LOCALHOST, 0);
const WAIT: Duration = Duration::from_secs(8);
const N: usize = 16384;

#[derive(Default)]
struct Host {
    disk: Mutex<Vec<u8>>,
    memory: MemoryBudget,
    stop: Arc<AtomicBool>,
    reads: AtomicU32,
    file_bytes: AtomicU32,
    protected: AtomicBool,
    sent: AtomicU32,
    waiting: Notify,
    checked: Notify,
    release: AtomicBool,
    cancelled: AtomicBool,
    failed: AtomicBool,
}

impl Monitor for Host {
    fn duplex(&self) -> bool {
        true
    }
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.memory)
    }
    fn before_upload_read(&self, n: u32, check: &dyn Fn() -> io::Result<()>) -> io::Result<()> {
        check()?;
        self.reads.fetch_add(n, Ordering::SeqCst);
        Ok(())
    }
    fn reserve_upload(&self, n: u32, cancelled: &dyn Fn() -> bool) -> io::Result<()> {
        if n == N as u32 {
            self.waiting.notify_one();
            while !self.release.load(Ordering::Acquire) {
                if cancelled() {
                    self.cancelled.store(true, Ordering::Release);
                    return Err(io::ErrorKind::Interrupted.into());
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Ok(())
    }
    fn uploaded(&self, _: SocketAddr, n: u32) {
        self.sent.fetch_add(n, Ordering::SeqCst);
    }
    fn upload_source_failed(&self, error: io::Error) {
        assert!(DiskVerified::is_source_error(&error));
        self.failed.store(true, Ordering::Release);
    }
}

impl FileIo for Host {
    fn can_reuse_upload(&self, _: u32) -> bool {
        self.protected.load(Ordering::Acquire)
    }

    fn read(&self, _: u32, pos: u64, buf: &mut [u8]) -> io::Result<()> {
        self.file_bytes
            .fetch_add(buf.len() as u32, Ordering::SeqCst);
        buf.copy_from_slice(&self.disk.lock().unwrap()[pos as usize..][..buf.len()]);
        Ok(())
    }
    fn write(&self, _: u32, pos: u64, buf: &[u8]) -> io::Result<()> {
        self.disk.lock().unwrap()[pos as usize..][..buf.len()].copy_from_slice(buf);
        Ok(())
    }
}

fn sha(bytes: &[u8]) -> [u8; 32] {
    digest(&SHA256, bytes).as_ref().try_into().unwrap()
}

fn v2() -> ([u8; 32], Vec<u8>) {
    let hashes = [sha(&[1; N]), sha(&[2; N]), sha(&[3; N])];
    let root = sha(&[
        sha(&hashes[..2].concat()),
        sha(&[hashes[2], [0; 32]].concat()),
    ]
    .concat());
    (root, hashes.concat())
}

fn torrent(use_v2: bool) -> io::Result<TorrentFile> {
    let raw = if use_v2 {
        let (root, layer) = v2();
        let mut raw = b"d4:infod9:file treed1:xd0:d6:lengthi49152e11:pieces root32:".to_vec();
        raw.extend(root);
        raw.extend(b"eee12:meta versioni2e4:name1:x12:piece lengthi16384ee12:piece layersd32:");
        raw.extend(root);
        raw.extend(b"96:");
        raw.extend(layer);
        raw.extend(b"ee");
        raw
    } else {
        let mut raw = b"d4:infod6:lengthi49152e4:name1:x12:piece lengthi16384e6:pieces60:".to_vec();
        for n in 1..=3 {
            raw.extend(digest(&SHA1_FOR_LEGACY_USE_ONLY, &[n; N]).as_ref());
        }
        raw.extend(b"ee");
        raw
    };
    TorrentFile::parse_for_session(&raw, Scope::Loopback)
}

fn start(
    addr: SocketAddr,
    transport: PeerTransport,
    use_v2: bool,
) -> (Arc<Host>, JoinHandle<io::Result<SwarmStats>>) {
    let host = Arc::<Host>::default();
    *host.disk.lock().unwrap() = [[1; N], [0; N], [0; N]].concat();
    let disk = host.clone();
    let task = tokio::task::spawn_blocking(move || {
        let torrent = torrent(use_v2)?;
        let layout = Layout::new(&torrent.info, &[(0, 3 * N as u64)], &[])?;
        let options = SwarmOptions {
            timeout: WAIT,
            stop: disk.stop.clone(),
            network: Network {
                monitor: Some(disk.clone()),
                transport,
                ..Default::default()
            },
            ..Default::default()
        };
        let live = LiveStorage::new(torrent.info.torrent()?, &layout, &*disk, &options, WAIT)?;
        live.download(&[addr], |_| {})
    });
    (host, task)
}

async fn frame(peer: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let len = peer.read_u32().await? as usize;
    assert!((1..=N + 9).contains(&len));
    let mut buf = vec![0; len];
    peer.read_exact(&mut buf).await?;
    Ok(buf)
}

async fn send(peer: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    peer.write_u32(bytes.len() as u32).await?;
    peer.write_all(bytes).await
}

fn block(id: u8, index: u8) -> Vec<u8> {
    let mut data = vec![id, 0, 0, 0, index, 0, 0, 0, 0];
    if id == 7 {
        data.extend([index + 1; N]);
    } else {
        data.extend((N as u32).to_be_bytes());
    }
    data
}

async fn open(peer: &mut (impl AsyncRead + AsyncWrite + Unpin), mask: u8) -> io::Result<()> {
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await?;
    assert_eq!(hello[25], 0x10);
    hello[27] = 0; // BEP 10 only
    hello[48..].fill(42);
    peer.write_all(&hello).await?;
    assert_eq!(frame(peer).await?, [5, 0x80]);
    assert_eq!(frame(peer).await?, versioned_handshake());
    assert_eq!(frame(peer).await?, [2]);
    send(peer, &[5, mask]).await?;
    Ok(())
}

async fn exchange(
    mut peer: impl AsyncRead + AsyncWrite + Unpin,
    host: Arc<Host>,
    task: JoinHandle<io::Result<SwarmStats>>,
) -> io::Result<()> {
    open(&mut peer, 0x40).await?;
    send(&mut peer, &[2]).await?;
    assert_eq!(frame(&mut peer).await?, [1]);
    send(&mut peer, &block(6, 0)).await?;
    host.waiting.notified().await;
    // The only offered piece must pass verification while our upload is
    // blocked. Expect NOT_INTERESTED directly, with no redundant HAVE(1).
    send(&mut peer, &[1]).await?;
    assert_eq!(frame(&mut peer).await?, block(6, 1));
    send(&mut peer, &block(7, 1)).await?;
    assert_eq!(frame(&mut peer).await?, [3]);
    // A later HAVE must restore interest and issue a new request on this
    // same socket before the upload can make progress.
    send(&mut peer, &[4, 0, 0, 0, 2]).await?;
    assert_eq!(frame(&mut peer).await?, [2]);
    assert_eq!(frame(&mut peer).await?, block(6, 2));
    assert_eq!(host.sent.load(Ordering::Acquire), 0);
    host.release.store(true, Ordering::Release);
    assert_eq!(frame(&mut peer).await?, block(7, 0));
    // The freshly checked piece is available before the last one arrives.
    send(&mut peer, &block(6, 1)).await?;
    assert_eq!(frame(&mut peer).await?, block(7, 1));
    send(&mut peer, &[3]).await?;
    assert_eq!(frame(&mut peer).await?, [0]);
    send(&mut peer, &block(7, 2)).await?;
    let stats = task.await??;
    assert_eq!(stats.network_bytes, 2 * N as u64);
    assert_eq!(stats.reused_bytes, N as u64);
    assert_eq!(host.sent.load(Ordering::Acquire), 2 * N as u32);
    let protected = host.protected.load(Ordering::Acquire);
    let cold = host.reads.load(Ordering::Acquire);
    let actual = host.file_bytes.load(Ordering::Acquire);
    eprintln!(
        "protected={protected} sent={} upload_reads={cold} file_reads={actual}",
        2 * N
    );
    // Initial scan reads three pieces, write verification reads two.
    // The existing first piece must still be reloaded for upload.
    assert_eq!(cold, (2 - u32::from(protected)) * N as u32);
    assert_eq!(actual, 5 * N as u32 + cold);
    assert_eq!(
        *host.disk.lock().unwrap(),
        [[1; N], [2; N], [3; N]].concat()
    );
    Ok(())
}

#[tokio::test]
async fn fresh_upload_reads_on_protected_and_unprotected_storage() -> io::Result<()> {
    for protected in [false, true] {
        timeout(WAIT, async {
            let listener = TcpListener::bind(LOCAL).await?;
            let (host, task) = start(listener.local_addr()?, PeerTransport::Tcp, false);
            host.protected.store(protected, Ordering::Release);
            let (peer, _) = listener.accept().await?;
            peer.set_nodelay(true)?;
            exchange(peer, host, task).await
        })
        .await??;
    }
    Ok(())
}

#[tokio::test]
async fn bidirectional_tcp_while_upload_is_throttled() -> io::Result<()> {
    timeout(WAIT, async {
        let listener = TcpListener::bind(LOCAL).await?;
        let (host, task) = start(listener.local_addr()?, PeerTransport::Tcp, true);
        host.protected.store(true, Ordering::Release);
        let (peer, _) = listener.accept().await?;
        peer.set_nodelay(true)?;
        exchange(peer, host, task).await
    })
    .await?
}

#[tokio::test]
async fn bidirectional_utp_while_upload_is_throttled() -> io::Result<()> {
    timeout(WAIT, async {
        let opts = SocketOpts {
            disable_nagle: true,
            ..Default::default()
        };
        let _shutdown = opts.cancellation_token.clone().drop_guard();
        let socket = UtpSocket::new_udp_with_opts(LOCAL.into(), opts, Default::default())
            .await
            .map_err(io::Error::other)?;
        let (host, task) = start(socket.bind_addr(), PeerTransport::Utp, false);
        host.protected.store(true, Ordering::Release);
        let peer = socket.accept().await.map_err(io::Error::other)?;
        exchange(peer, host, task).await
    })
    .await?
}

#[tokio::test]
async fn v2_proofs_cancel_reject_and_stop_release_the_worker() -> io::Result<()> {
    timeout(WAIT, async {
        let listener = TcpListener::bind(LOCAL).await?;
        let (host, task) = start(listener.local_addr()?, PeerTransport::Tcp, true);
        let (mut peer, _) = listener.accept().await?;
        peer.set_nodelay(true)?;
        open(&mut peer, 0x60).await?;
        // Choked and missing requests have exactly one response each.
        send(&mut peer, &block(6, 0)).await?;
        assert_eq!(frame(&mut peer).await?, block(16, 0));
        let (root, hashes) = v2();
        let mut proof = vec![21];
        proof.extend(root);
        for n in [0u32, 0, 4, 0] {
            proof.extend(n.to_be_bytes());
        }
        send(&mut peer, &proof).await?;
        proof[0] = 22;
        proof.extend(hashes);
        proof.extend([0; 32]);
        assert_eq!(frame(&mut peer).await?, proof);
        send(&mut peer, &[2]).await?;
        assert_eq!(frame(&mut peer).await?, [1]);
        send(&mut peer, &block(6, 2)).await?;
        assert_eq!(frame(&mut peer).await?, block(16, 2));
        send(&mut peer, &block(6, 0)).await?;
        host.waiting.notified().await;
        send(&mut peer, &block(8, 0)).await?;
        assert_eq!(frame(&mut peer).await?, block(16, 0));
        assert!(host.cancelled.swap(false, Ordering::AcqRel));
        // Re-request from the same verified copy. Stop during pacing.
        send(&mut peer, &block(6, 0)).await?;
        host.waiting.notified().await;
        host.stop.store(true, Ordering::Release);
        assert_eq!(task.await?.unwrap_err().kind(), io::ErrorKind::Interrupted);
        assert!(host.cancelled.load(Ordering::Acquire));
        assert_eq!(host.sent.load(Ordering::Acquire), 0);
        assert_eq!(host.reads.load(Ordering::Acquire), N as u32);
        assert!(!host.failed.load(Ordering::Acquire));
        Ok::<_, io::Error>(())
    })
    .await?
}

#[tokio::test]
async fn v2_full_return_window_keeps_receiving_and_settles_every_request() -> io::Result<()> {
    timeout(WAIT * 2, async {
        const WINDOW: usize = 2048;
        let listener = TcpListener::bind(LOCAL).await?;
        let (host, task) = start(listener.local_addr()?, PeerTransport::Tcp, true);
        let (mut peer, _) = listener.accept().await?;
        peer.set_nodelay(true)?;
        open(&mut peer, 0x40).await?;
        send(&mut peer, &[2]).await?;
        assert_eq!(frame(&mut peer).await?, [1]);
        // Fill a whole window while the first reply is being paced. Each
        // repeated request for the same coordinates needs its own receipt.
        let request = [13u32.to_be_bytes().to_vec(), block(6, 0)].concat();
        peer.write_all(&request.repeat(WINDOW)).await?;
        host.waiting.notified().await;
        send(&mut peer, &[1]).await?;
        assert_eq!(frame(&mut peer).await?, block(6, 1));
        send(&mut peer, &block(7, 1)).await?;
        assert_eq!(frame(&mut peer).await?, [3]);
        send(&mut peer, &block(8, 0)).await?;
        send(&mut peer, &[3]).await?;
        for _ in 0..WINDOW {
            assert_eq!(frame(&mut peer).await?, block(16, 0));
        }
        assert_eq!(frame(&mut peer).await?, [0]);
        assert!(host.cancelled.load(Ordering::Acquire));
        assert_eq!(host.sent.load(Ordering::Acquire), 0);
        host.stop.store(true, Ordering::Release);
        assert_eq!(task.await?.unwrap_err().kind(), io::ErrorKind::Interrupted);
        Ok::<_, io::Error>(())
    })
    .await?
}

#[tokio::test]
async fn changed_source_stops_both_directions_before_any_payload() -> io::Result<()> {
    timeout(WAIT, async {
        let listener = TcpListener::bind(LOCAL).await?;
        let (host, task) = start(listener.local_addr()?, PeerTransport::Tcp, false);
        let (mut peer, _) = listener.accept().await?;
        open(&mut peer, 0x60).await?;
        send(&mut peer, &[2]).await?;
        assert_eq!(frame(&mut peer).await?, [1]);
        host.disk.lock().unwrap()[0] ^= 0x80;
        host.release.store(true, Ordering::Release);
        send(&mut peer, &block(6, 0)).await?;
        assert!(task.await?.is_err());
        assert!(host.failed.load(Ordering::Acquire));
        assert!(host.stop.load(Ordering::Acquire));
        assert_eq!(host.sent.load(Ordering::Acquire), 0);
        assert!(frame(&mut peer).await.is_err());
        Ok::<_, io::Error>(())
    })
    .await?
}

enum Accepted {
    Tcp(std::net::TcpStream),
    Utp(shardis_engine::wire::UtpPeer),
}

// B never dials a peer. It must fetch its missing piece on the accepted
// connection, then keep the same socket across the transition to seeding.
fn accept_complement(peer: Accepted, use_v2: bool) -> io::Result<()> {
    let second = Arc::<Host>::default();
    second.release.store(true, Ordering::Release);
    *second.disk.lock().unwrap() = [[0; N], [2; N], [3; N]].concat();
    let torrent = torrent(use_v2)?;
    let layout = Layout::new(&torrent.info, &[(0, 3 * N as u64)], &[])?;
    let options = SwarmOptions {
        timeout: WAIT,
        network: Network {
            monitor: Some(second.clone()),
            ..Default::default()
        },
        ..Default::default()
    };
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &*second, &options, WAIT)?;
    let uploaded = AtomicU32::new(0);
    std::thread::scope(|scope| {
        let (ready, go) = std::sync::mpsc::channel::<()>();
        let server = &live;
        let observe = |event| {
            if let shardis_engine::wire::UploadEvent::Sent(n) = event {
                uploaded.fetch_add(n, Ordering::SeqCst);
            }
        };
        let serve = scope.spawn(move || {
            go.recv_timeout(WAIT).map_err(io::Error::other)?;
            match peer {
                Accepted::Tcp(stream) => server.exchange(stream, observe),
                Accepted::Utp(peer) => server.exchange_utp(peer, observe),
            }
        });
        let mut initial = true;
        let stats = live.download(&[], |progress| {
            if !progress.checking && initial {
                initial = false;
                ready.send(()).unwrap();
                let start = std::time::Instant::now();
                while !live.has_incoming_source()
                    && start.elapsed() < WAIT / 2
                    && !serve.is_finished()
                {
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
        });
        let upload = serve.join().unwrap();
        let stats = stats?;
        assert_eq!(stats.addresses.len(), 1);
        assert_eq!(stats.network_bytes, N as u64);
        assert_eq!(stats.reused_bytes, 2 * N as u64);
        if let Err(e) = upload {
            // The dialing side may tear down its dispatcher after completion.
            assert!(
                matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::TimedOut
                ),
                "{e}"
            );
        }
        assert_eq!(uploaded.load(Ordering::Acquire), 2 * N as u32);
        assert_eq!(
            *second.disk.lock().unwrap(),
            [[1; N], [2; N], [3; N]].concat()
        );
        Ok(())
    })
}

async fn complementary(utp: bool, use_v2: bool) -> io::Result<()> {
    use shardis_engine::wire::UtpListener;
    let mut listener;
    let (a, task, accepted) = if utp {
        listener = UtpListener::bind(LOCAL.into(), Scope::Loopback, 1)?;
        let (host, task) = start(listener.local_addr(), PeerTransport::Utp, use_v2);
        host.release.store(true, Ordering::Release);
        (host, task, Accepted::Utp(listener.accept().await?))
    } else {
        let tcp = TcpListener::bind(LOCAL).await?;
        let (host, task) = start(tcp.local_addr()?, PeerTransport::Tcp, use_v2);
        host.release.store(true, Ordering::Release);
        (host, task, Accepted::Tcp(tcp.accept().await?.0.into_std()?))
    };
    let server = tokio::task::spawn_blocking(move || accept_complement(accepted, use_v2));
    let stats = task.await??;
    assert_eq!(stats.network_bytes, 2 * N as u64);
    assert_eq!(a.sent.load(Ordering::Acquire), N as u32);
    assert_eq!(*a.disk.lock().unwrap(), [[1; N], [2; N], [3; N]].concat());
    server.await?
}

#[tokio::test]
async fn two_shardis_clients_finish_on_one_tcp_socket() -> io::Result<()> {
    timeout(WAIT * 2, complementary(false, false)).await?
}

#[tokio::test]
async fn two_shardis_clients_finish_on_one_v2_utp_socket() -> io::Result<()> {
    timeout(WAIT * 2, complementary(true, true)).await?
}

#[tokio::test]
async fn queued_proofs_do_not_block_verification_or_disinterest() -> io::Result<()> {
    timeout(WAIT, async {
        let listener = TcpListener::bind(LOCAL).await?;
        let (host, task) = start(listener.local_addr()?, PeerTransport::Tcp, true);
        let (mut peer, _) = listener.accept().await?;
        peer.set_nodelay(true)?;
        open(&mut peer, 0x40).await?;
        send(&mut peer, &[1]).await?;
        assert_eq!(frame(&mut peer).await?, block(6, 1));
        // 41 proofs need five rate windows. The following block must be
        // accepted and made available without waiting for the proof queue.
        let mut question = [0; 49];
        question[0] = 21;
        for _ in 0..41 {
            send(&mut peer, &question).await?;
        }
        send(&mut peer, &block(7, 1)).await?;
        timeout(Duration::from_secs(3), async {
            loop {
                let reply = frame(&mut peer).await?;
                if reply == [3] {
                    break;
                }
                assert_eq!(reply[0], 23);
            }
            Ok::<_, io::Error>(())
        })
        .await??;
        host.stop.store(true, Ordering::Release);
        assert_eq!(task.await?.unwrap_err().kind(), io::ErrorKind::Interrupted);
        Ok::<_, io::Error>(())
    })
    .await?
}

#[tokio::test]
async fn disconnect_during_pacing_releases_the_worker_without_stop() -> io::Result<()> {
    timeout(WAIT, async {
        let listener = TcpListener::bind(LOCAL).await?;
        let (host, task) = start(listener.local_addr()?, PeerTransport::Tcp, false);
        let (mut peer, _) = listener.accept().await?;
        open(&mut peer, 0x60).await?;
        send(&mut peer, &[2]).await?;
        assert_eq!(frame(&mut peer).await?, [1]);
        send(&mut peer, &block(6, 0)).await?;
        host.waiting.notified().await;
        drop(peer);
        assert!(task.await?.is_err());
        assert!(host.cancelled.load(Ordering::Acquire));
        assert_eq!(host.sent.load(Ordering::Acquire), 0);
        assert!(!host.failed.load(Ordering::Acquire));
        Ok::<_, io::Error>(())
    })
    .await?
}

#[tokio::test]
async fn accepted_socket_receives_blocks_during_return_pacing_and_retires_interest()
-> io::Result<()> {
    timeout(WAIT * 2, async {
        let listener = TcpListener::bind(LOCAL).await?;
        let mut peer = tokio::net::TcpStream::connect(listener.local_addr()?).await?;
        peer.set_nodelay(true)?;
        let socket = listener.accept().await?.0.into_std()?;
        let host = Arc::<Host>::default();
        *host.disk.lock().unwrap() = [[1; N], [0; N], [0; N]].concat();
        let data = host.clone();
        let task = tokio::task::spawn_blocking(move || {
            let t = torrent(false)?;
            let layout = Layout::new(&t.info, &[(0, 3 * N as u64)], &[])?;
            let options = SwarmOptions {
                timeout: WAIT,
                request_timeout: Duration::from_secs(2),
                network: Network {
                    monitor: Some(data.clone()),
                    ..Default::default()
                },
                ..Default::default()
            };
            let live = LiveStorage::new(t.info.torrent()?, &layout, &*data, &options, WAIT)?;
            std::thread::scope(|scope| {
                let (ready, go) = std::sync::mpsc::channel::<()>();
                let server = &live;
                let serve = scope.spawn(move || {
                    go.recv_timeout(WAIT).map_err(io::Error::other)?;
                    server.exchange(socket, |_| {})
                });
                let mut initial = true;
                let result = live.download(&[], |progress| {
                    if matches!(progress.change, Some((1, _))) {
                        data.checked.notify_one();
                    }
                    if !progress.checking && initial {
                        initial = false;
                        ready.send(()).unwrap();
                        let start = std::time::Instant::now();
                        while !live.has_incoming_source()
                            && start.elapsed() < WAIT / 2
                            && !serve.is_finished()
                        {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                    }
                });
                let stats = result?;
                assert_eq!(stats.network_bytes, 2 * N as u64);
                assert_eq!(serve.join().unwrap()?, 2 * N as u64);
                Ok::<_, io::Error>(())
            })
        });
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
        hello[25] = 0x10;
        hello[28..48].copy_from_slice(&torrent(false)?.hash);
        hello[48..].fill(42);
        peer.write_all(&hello).await?;
        peer.read_exact(&mut hello).await?;
        assert_eq!(hello[25], 0x10);
        assert_eq!(frame(&mut peer).await?, [5, 0x80]);
        assert_eq!(frame(&mut peer).await?, versioned_handshake());
        send(&mut peer, b"\x14\0d1:mde4:reqqi1ee").await?;
        send(&mut peer, &[5, 0x60]).await?;
        assert_eq!(frame(&mut peer).await?, [2]);
        send(&mut peer, &[1]).await?;
        let first = frame(&mut peer).await?;
        // While the single slot is occupied our interest must be served
        // without another request. A larger reqq then unlocks the second one.
        send(&mut peer, &[2]).await?;
        assert_eq!(frame(&mut peer).await?, [1]);
        send(&mut peer, b"\x14\0d4:reqqi4ee").await?;
        let mut requests = [first, frame(&mut peer).await?];
        requests.sort();
        assert_eq!(requests, [block(6, 1), block(6, 2)]);
        send(&mut peer, &block(6, 0)).await?;
        host.waiting.notified().await;
        send(&mut peer, &block(7, 1)).await?;
        // Verification must progress even with the upload blocked. The
        // remote already declared both pieces, so it gets no HAVE for them.
        host.checked.notified().await;
        host.release.store(true, Ordering::Release);
        assert_eq!(frame(&mut peer).await?, block(7, 0));
        send(&mut peer, &block(7, 2)).await?;
        assert_eq!(frame(&mut peer).await?, [3]);
        // Request immediately, even if the listener last scanned the log
        // just before sending NOT_INTERESTED. No extra frame is necessary.
        send(&mut peer, &block(6, 2)).await?;
        assert_eq!(frame(&mut peer).await?, block(7, 2));
        peer.shutdown().await?;
        task.await?
    })
    .await?
}

fn versioned_handshake() -> Vec<u8> {
    let v = concat!("Shardis ", env!("CARGO_PKG_VERSION"));
    format!("\x14\0d1:mde4:reqqi2048e1:v{}:{v}e", v.len()).into_bytes()
}
