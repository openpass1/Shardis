use super::super::{Event, Network, V1, spawn, transmit};
use super::*;
use crate::{network::PeerTransport, pieces::BLOCK_SIZE};
use librqbit_utp::{SocketOpts, UtpSocket};
use std::{
    net::{Ipv4Addr, SocketAddr},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
    time::timeout,
};

const LOCAL: (Ipv4Addr, u16) = (Ipv4Addr::LOCALHOST, 0);
const WAIT: Duration = Duration::from_secs(8);

fn torrent() -> V1<'static> {
    let total = 64 * u64::from(BLOCK_SIZE);
    V1::new([3; 20], total, BLOCK_SIZE, &[[1; 20]; 64]).unwrap()
}

fn block(index: u32) -> Block {
    Block {
        index,
        begin: 0,
        len: BLOCK_SIZE,
    }
}

#[derive(Default)]
struct Writer {
    writes: Vec<usize>,
    bytes: Vec<u8>,
    partial: bool,
    waiting: bool,
    limit: Option<usize>,
}

impl AsyncWrite for Writer {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if std::mem::take(&mut self.waiting) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let limit = if self.partial { 7 } else { usize::MAX };
        let n = bytes.len().min(limit).min(self.limit.unwrap_or(usize::MAX));
        self.waiting = self.partial;
        self.bytes.extend_from_slice(&bytes[..n]);
        self.writes.push(n);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

async fn capture(script: Vec<Command>, partial: bool) -> io::Result<Writer> {
    let policy = Policy::new(&Network::default(), LOCAL.into(), None);
    let geometry = Geometry::from(&torrent());
    let mut writer = Writer {
        partial,
        ..Writer::default()
    };
    let (send, commands) = mpsc::channel(64);
    for command in script {
        send.try_send(command).unwrap();
    }
    drop(send);
    let (_, replies) = mpsc::channel(1);
    transmit(&mut writer, geometry, commands, None, &policy, replies).await?;
    Ok(writer)
}

#[tokio::test]
async fn measure_ready_requests() -> io::Result<()> {
    for count in [1, 2, 15, 16, 17, 63, 64] {
        // An always-ready AsyncWrite accepts an entire slice per poll.
        // Count calls at this boundary, independently of TCP segmentation.
        let mut single = Writer::default();
        let mut script = Vec::new();
        for index in 0..count {
            let b = block(index);
            single.write_all(&codec::request(b)).await?;
            script.push(Command::Request(b));
        }
        let batch = capture(script, false).await?;
        assert_eq!(batch.bytes, single.bytes);
        assert_eq!(single.writes.len(), count as usize);
        assert_eq!(batch.writes.len(), (count as usize).div_ceil(REQUEST_BATCH));
        assert!(batch.writes.iter().all(|&n| n <= CAPACITY));
        println!(
            "request_writes ready={count} before={} after={} bytes={}",
            single.writes.len(),
            batch.writes.len(),
            batch.bytes.len()
        );
    }
    Ok(())
}

#[tokio::test]
async fn controls_split_batches_even_on_partial_writes_and_channel_eof() -> io::Result<()> {
    let script = vec![
        Command::Request(block(0)),
        Command::Request(block(1)),
        Command::Cancel(block(0)),
        Command::Have(1),
        Command::Request(block(2)),
        Command::Interest(false),
    ];
    let mut expected = vec![0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 64, 0];
    expected.extend(codec::request(block(1)));
    expected.extend(codec::cancel(block(0)));
    expected.extend(codec::have(1));
    expected.extend(codec::request(block(2)));
    expected.extend([0, 0, 0, 1, 3]);
    let complete = capture(script.clone(), false).await?;
    assert_eq!(complete.writes, [34, 17, 9, 17, 5]);
    assert_eq!(complete.bytes, expected);
    let partial = capture(script, true).await?;
    assert_eq!(partial.bytes, expected);
    assert!(partial.writes.iter().all(|&n| n <= 7));
    Ok(())
}

#[test]
fn invalid_ranges_never_enter_the_batch_or_its_receipts() -> io::Result<()> {
    let geometry = Geometry::from(&torrent());
    let mut pending = Receipts::default();
    let mut requests = RequestBatch::default();
    requests.push(block(1), &geometry, Some(&mut pending))?;
    let invalid = requests.push(block(64), &geometry, Some(&mut pending));
    assert!(invalid.is_err());
    assert_eq!(requests.take(), codec::request(block(1)));
    assert!(requests.take().is_empty());
    assert!(pending.remove(block(1)));
    assert_eq!(pending.outstanding, 0);
    Ok(())
}

#[tokio::test]
async fn revocation_after_a_partial_write_stops_the_remaining_requests() -> io::Result<()> {
    use crate::network::{Monitor, Scope};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    struct Permission(AtomicBool);
    impl Monitor for Permission {
        fn allows_private_session(&self) -> bool {
            true
        }

        fn allows_private_peer(&self, _: SocketAddr) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    timeout(WAIT, async {
        let allowed = Arc::new(Permission(AtomicBool::new(true)));
        let network = Network {
            monitor: Some(allowed.clone()),
            ..Network::default()
        };
        let addr = (Ipv4Addr::LOCALHOST, 4242).into();
        let policy = Policy::new(&network, addr, Some(Scope::Loopback));
        let (send, commands) = mpsc::channel(2);
        send.try_send(Command::Request(block(0))).unwrap();
        send.try_send(Command::Request(block(1))).unwrap();
        drop(send);
        let (mut writer, mut reader) = tokio::io::duplex(7);
        let geometry = Geometry::from(&torrent());
        let (_, replies) = mpsc::channel(1);
        let pump = transmit(&mut writer, geometry, commands, None, &policy, replies);
        let (result, read) = tokio::join!(pump, async {
            let mut prefix = [0; 7];
            reader.read_exact(&mut prefix).await?;
            allowed.0.store(false, Ordering::Release);
            assert_eq!(prefix, codec::request(block(0))[..7]);
            Ok::<_, io::Error>(())
        });
        read?;
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        drop(writer);
        assert_eq!(reader.read(&mut [0]).await?, 0);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn stop_interrupts_a_batch_blocked_after_one_byte() -> io::Result<()> {
    let policy = Policy::new(&Network::default(), LOCAL.into(), None);
    let geometry = Geometry::from(&torrent());
    let (send, commands) = mpsc::channel(2);
    send.try_send(Command::Request(block(0))).unwrap();
    send.try_send(Command::Request(block(1))).unwrap();
    let (writer, mut reader) = tokio::io::duplex(1);
    let (_, replies) = mpsc::channel(1);
    let (events, mut stop) = mpsc::channel(1);
    let pump = transmit(writer, geometry, commands, None, &policy, replies);
    let connection = super::super::until_closed(&events, pump);
    timeout(WAIT, async {
        let (result, stopped) = tokio::join!(connection, async {
            assert_eq!(reader.read_u8().await?, codec::request(block(0))[0]);
            // Do not drain the pipe. The remaining 33 bytes cannot fit.
            stop.close();
            Ok::<_, io::Error>(())
        });
        stopped?;
        result?;
        assert!(send.is_closed());
        let mut tail = Vec::new();
        reader.read_to_end(&mut tail).await?;
        assert!(tail.len() <= 1);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_second_immediately_ready_write_requires_fresh_permission() {
    use crate::network::{Monitor, Scope};
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    struct Once(AtomicBool);
    impl Monitor for Once {
        fn allows_private_session(&self) -> bool {
            true
        }

        fn allows_private_peer(&self, _: SocketAddr) -> bool {
            self.0.swap(false, Ordering::AcqRel)
        }
    }

    let network = Network {
        monitor: Some(Arc::new(Once(AtomicBool::new(true)))),
        ..Network::default()
    };
    let addr = (Ipv4Addr::LOCALHOST, 4242).into();
    let policy = Policy::new(&network, addr, Some(Scope::Loopback));
    let mut writer = Writer {
        limit: Some(codec::REQUEST_SIZE),
        ..Writer::default()
    };
    let both = [codec::request(block(0)), codec::request(block(1))].concat();
    let error = policy.write(&mut writer, &both).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(writer.bytes, codec::request(block(0)));
}

#[tokio::test]
async fn a_ready_upload_does_not_wait_for_the_entire_mailbox() -> io::Result<()> {
    use super::super::{Duplex, Packet};

    let mut policy = Policy::new(&Network::default(), LOCAL.into(), None);
    let (duplex, _work) = Duplex::channel(Default::default(), 64, Default::default());
    policy.duplex = Some(duplex);
    let (send, commands) = mpsc::channel(64);
    for i in 0..64 {
        send.try_send(Command::Request(block(i))).unwrap();
    }
    drop(send);
    let geometry = Geometry::from(&torrent());
    let (ready, replies) = mpsc::channel(1);
    let packet = Packet {
        bytes: codec::piece(block(0), &[9; BLOCK_SIZE as usize]),
        credit: 0,
    };
    let size = packet.bytes.len();
    assert!(ready.try_send(packet).is_ok());
    let mut writer = Writer::default();
    transmit(&mut writer, geometry, commands, None, &policy, replies).await?;
    let position = writer.writes.iter().position(|&n| n == size).unwrap();
    assert!(position <= 1);
    assert_eq!(writer.bytes.len(), 64 * codec::REQUEST_SIZE + size);
    Ok(())
}

#[test]
fn v2_duplicates_keep_two_receipts_across_a_cancel_boundary() -> io::Result<()> {
    use crate::{metainfo::TorrentFile, network::Scope};

    let raw = concat!(
        "d4:infod9:file treed1:xd0:d6:lengthi3e11:pieces root32:",
        "0123456789abcdef0123456789abcdefeee12:meta versioni2e",
        "4:name1:x12:piece lengthi16384ee12:piece layersdee"
    );
    let torrent = TorrentFile::parse_for_session(raw.as_bytes(), Scope::Loopback)?;
    let geometry = Geometry::from(&torrent.info.torrent()?);
    let policy = Policy::new(&Network::default(), LOCAL.into(), None);
    let b = Block { len: 3, ..block(0) };
    let (send, mut commands) = mpsc::channel(3);
    send.try_send(Command::Request(b)).unwrap();
    send.try_send(Command::Cancel(b)).unwrap();
    send.try_send(Command::Request(b)).unwrap();
    let mut batch = RequestBatch::default();
    let control = batch.ready(b, &geometry, &mut commands, &policy)?;
    assert!(matches!(control, Some(Command::Cancel(x)) if x == b));
    assert_eq!(commands.len(), 1);
    assert_eq!(batch.take().len(), 2 * codec::REQUEST_SIZE);
    policy.reply(b)?;
    policy.reply(b)?;
    assert!(policy.reply(b).is_err());
    let Ok(Command::Request(next)) = commands.try_recv() else {
        panic!("missing post-CANCEL request");
    };
    let control = batch.ready(next, &geometry, &mut commands, &policy)?;
    assert!(control.is_none());
    assert_eq!(batch.take(), codec::request(b));
    policy.reply(b)?;
    assert!(policy.reply(b).is_err());
    Ok(())
}

struct Client {
    commands: mpsc::Sender<Command>,
    events: mpsc::Receiver<(usize, Event)>,
    task: JoinHandle<()>,
}

fn start(addr: SocketAddr, transport: PeerTransport) -> Client {
    let network = Network {
        transport,
        ..Network::default()
    };
    let (send, events) = mpsc::channel(4);
    let (commands, task) = spawn(1, addr, &torrent(), send, &network);
    Client {
        commands,
        events,
        task,
    }
}

async fn exercise(mut peer: impl AsyncRead + AsyncWrite + Unpin, mut c: Client) -> io::Result<()> {
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await?;
    hello[20..28].fill(0);
    hello[48..].fill(7);
    peer.write_all(&hello).await?;
    let mut interested = [0; 5];
    peer.read_exact(&mut interested).await?;
    assert_eq!(&interested, codec::INTERESTED);
    let connected = c.events.recv().await;
    assert!(matches!(connected, Some((1, Event::Connected(_)))));
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    let ready = c.events.recv().await;
    assert!(matches!(ready, Some((1, Event::Unchoke))));

    // The peer waits for the very first request before doing anything else.
    c.commands.try_send(Command::Request(block(0))).unwrap();
    let mut first = [0; 17];
    peer.read_exact(&mut first).await?;
    assert_eq!(first, codec::request(block(0)));

    let mut expected = Vec::new();
    for i in 1..=19 {
        c.commands.try_send(Command::Request(block(i))).unwrap();
        expected.extend(codec::request(block(i)));
    }
    c.commands.try_send(Command::Cancel(block(3))).unwrap();
    expected.extend(codec::cancel(block(3)));
    c.commands.try_send(Command::Request(block(20))).unwrap();
    expected.extend(codec::request(block(20)));

    // Hold up the reader while the reverse direction delivers a CHOKE.
    let mut seen = vec![0; expected.len()];
    peer.read_exact(&mut seen[..1]).await?;
    peer.write_all(&[0, 0, 0, 1, 0]).await?;
    let blocked = c.events.recv().await;
    assert!(matches!(blocked, Some((1, Event::Choke))));
    peer.read_exact(&mut seen[1..]).await?;
    assert_eq!(seen, expected);

    // Keep both the command sender and the silent remote socket open.
    c.events.close();
    c.task.await?;
    assert!(c.commands.is_closed());
    Ok(())
}

#[tokio::test]
async fn slow_tcp_and_utp_readers_allow_choke_cancel_and_stop() -> io::Result<()> {
    timeout(WAIT, async {
        let listener = TcpListener::bind(LOCAL).await?;
        let client = start(listener.local_addr()?, PeerTransport::Tcp);
        let (peer, _) = listener.accept().await?;
        exercise(peer, client).await?;

        let opts = SocketOpts {
            disable_nagle: true,
            ..Default::default()
        };
        let _shutdown = opts.cancellation_token.clone().drop_guard();
        let socket = UtpSocket::new_udp_with_opts(LOCAL.into(), opts, Default::default())
            .await
            .map_err(io::Error::other)?;
        let client = start(socket.bind_addr(), PeerTransport::Utp);
        let peer = socket.accept().await.map_err(io::Error::other)?;
        exercise(peer, client).await
    })
    .await?
}

#[tokio::test]
async fn four_single_unchokes_survive_a_full_event_queue() -> io::Result<()> {
    use super::super::{duplex, receive};

    timeout(Duration::from_secs(5), async {
        let spec = V1::new([3; 20], 4 * 16384, 16384, &[[1; 20]; 4])?;
        let (sender, mut events) = mpsc::channel(32);
        let mut peers = Vec::new();
        let mut readers = tokio::task::JoinSet::new();
        for id in 0..4 {
            let (local, mut peer) = tokio::io::duplex(1);
            let geometry = Geometry::from(&spec);
            let sender = sender.clone();
            readers.spawn(async move {
                let address = SocketAddr::from((Ipv4Addr::LOCALHOST, id as u16 + 1));
                let policy = Policy::new(&Network::default(), address, None);
                let inbox = duplex::Inbox::new(false);
                receive(local, geometry, id, &sender, None, &policy, &inbox).await
            });
            peer.write_all(&[0, 0, 0, 2, 5, 0x80 >> id]).await?;
            let (from, event) = events.recv().await.unwrap();
            assert_eq!(from, id);
            let mut expected = [false; 4];
            expected[id] = true;
            assert!(matches!(event, Event::Bitfield(bits) if bits == expected));
            peers.push(peer);
        }

        // One busy connection fills the shared queue before any UNCHOKE.
        for _ in 0..events.max_capacity() {
            peers[0].write_all(&[0, 0, 0, 1, 0]).await?;
        }
        while events.len() < events.max_capacity() {
            tokio::task::yield_now().await;
        }
        for peer in &mut peers {
            // A one-byte pipe accepts the next prefix byte only once the
            // reader has consumed the only UNCHOKE sent by this peer.
            peer.write_all(&[0, 0, 0, 1, 1, 0]).await?;
        }
        assert_eq!(sender.capacity(), 0);
        for _ in 0..events.max_capacity() {
            assert!(matches!(events.recv().await, Some((0, Event::Choke))));
        }
        let mut seen = [false; 4];
        for _ in 0..4 {
            let (id, event) = events.recv().await.unwrap();
            assert!(matches!(event, Event::Unchoke));
            seen[id] = true;
        }
        assert_eq!(seen, [true; 4]);
        // Finish each prefix with CHOKE. A duplicate UNCHOKE would
        // precede this marker on its connection.
        for (id, peer) in peers.iter_mut().enumerate() {
            peer.write_all(&[0, 0, 1, 0]).await?;
            let (from, event) = events.recv().await.unwrap();
            assert_eq!(from, id);
            assert!(matches!(event, Event::Choke));
        }
        readers.shutdown().await;
        Ok(())
    })
    .await?
}
