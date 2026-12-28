//! One bounded, outbound BEP 3 connection per swarm peer.
//! Request ownership, per-block deadlines and retries live in the scheduler.

#[path = "net_peer.rs"]
mod peer;

use peer::Connection;
use std::{io, net::SocketAddr, sync::Arc};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc},
    task::JoinHandle,
    time::{Instant, timeout},
};

use super::{
    Block, V1,
    codec::{self, FRAME_CAPACITY, Geometry, IDLE},
    invalid,
};
use crate::{
    network::{Network, Scope},
    pex,
};

#[derive(Debug, Clone)]
pub(super) enum Command {
    Request(Block),
    Cancel(Block),
    Have(u32),
    /// Full snapshot of successfully handshaken peers, never raw hints.
    Peers(Vec<SocketAddr>),
}

#[derive(Debug)]
pub(super) enum Event {
    Connected,
    RequestLimit(usize),
    Peers(Vec<SocketAddr>),
    Bitfield(Vec<bool>),
    Have(u32),
    Choke,
    Unchoke,
    WaitingForBuffer(Block),
    Block(Block, Payload),
    Closed(io::Error),
}

type Events = mpsc::Sender<(usize, Event)>;
type Exchange = (pex::Receiver, pex::Publisher);

struct Policy {
    network: Network,
    addr: SocketAddr,
    private: Option<Scope>,
    blocks: Option<Arc<Semaphore>>,
}

impl Policy {
    fn new(network: &Network, addr: SocketAddr, private: Option<Scope>) -> Self {
        Self {
            network: network.clone(),
            addr,
            private,
            blocks: network
                .monitor
                .as_ref()
                .and_then(|m| m.memory_budget())
                .map(|budget| budget.blocks.clone()),
        }
    }

    async fn write(&self, writer: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
        if self.private.is_none() {
            return writer.write_all(bytes).await;
        }
        // Check after every wait, including a partial handshake or a full
        // socket buffer. Never hold a monitor lock across socket I/O.
        let mut write = std::pin::pin!(writer.write_all(bytes));
        std::future::poll_fn(|cx| {
            self.network.check_peer(self.private, self.addr)?;
            write.as_mut().poll(cx)
        })
        .await
    }
}

// Move the permit with the bytes through both queues and the disk write.
// Drop the allocation first, including on late replies and failed sends.
#[derive(Debug)]
pub(super) struct Payload {
    bytes: Vec<u8>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Payload {
    #[cfg(test)]
    pub(super) fn for_test(bytes: Vec<u8>, permit: OwnedSemaphorePermit) -> Self {
        Self {
            bytes,
            _permit: Some(permit),
        }
    }

    pub(super) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }
}

pub(super) fn spawn(
    id: usize,
    addr: SocketAddr,
    meta: &V1<'_>,
    events: Events,
    network: &Network,
) -> (mpsc::Sender<Command>, JoinHandle<()>) {
    let geometry = Geometry::from(meta);
    let policy = Policy::new(network, addr, meta.private_scope);
    let (sender, commands) = mpsc::channel(64);
    let task = tokio::spawn(async move {
        let result = tokio::select! {
            _ = events.closed() => return,
            result = async {
                let connect = connect(geometry, &policy);
                let (socket, exchange) = timeout(IDLE, connect).await??;
                if events.send((id, Event::Connected)).await.is_err() {
                    return Ok(());
                }
                match socket {
                    Connection::Tcp(mut stream) =>
                        session(id, stream.split(), geometry, &events, commands, exchange, policy).await,
                    Connection::Utp(stream, _guard) =>
                        session(id, stream.split(), geometry, &events, commands, exchange, policy).await,
                }
            } => result,
        };
        if let Err(error) = result {
            let _ = events.send((id, Event::Closed(error))).await;
        }
    });
    (sender, task)
}

async fn connect(
    geometry: Geometry,
    policy: &Policy,
) -> io::Result<(Connection, Option<Exchange>)> {
    let mut hello = geometry.handshake(policy.network.peer_id)?;
    if policy.network.pex && policy.private.is_none() {
        hello[25] = 0x10;
    }
    let (mut connection, local, first) = peer::start(policy, &hello).await?;
    let exchange = match &mut connection {
        Connection::Tcp(s) => handshake(s, &hello, first, policy, local).await?,
        Connection::Utp(s, _) => handshake(s, &hello, first, policy, local).await?,
    };
    Ok((connection, exchange))
}

async fn handshake(
    socket: &mut (impl AsyncRead + AsyncWrite + Unpin),
    hello: &[u8; 68],
    first: u8,
    policy: &Policy,
    local: SocketAddr,
) -> io::Result<Option<Exchange>> {
    let mut remote = [0; 68];
    remote[0] = first;
    socket.read_exact(&mut remote[1..]).await?;
    codec::check_handshake(hello, &remote)?;
    let exchange = if hello[25] & remote[25] & 0x10 != 0 {
        socket
            .write_all(&codec::extension(0, pex::HANDSHAKE))
            .await?;
        Some(pex::channel(policy.network.scope, local, policy.addr))
    } else {
        None
    };
    policy.write(socket, codec::INTERESTED).await?;
    Ok(exchange)
}

async fn session(
    id: usize,
    (reader, writer): (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
    geometry: Geometry,
    events: &Events,
    commands: mpsc::Receiver<Command>,
    exchange: Option<Exchange>,
    policy: Policy,
) -> io::Result<()> {
    let (receiver, publisher) = exchange.unzip();
    // Keep a single continuous reader. Selecting on each read_exact separately
    // would lose a partial prefix or payload when a command becomes ready.
    let incoming = receive(reader, geometry, id, events, receiver, &policy);
    tokio::pin!(incoming);
    tokio::select! {
        result = &mut incoming => result,
        result = transmit(writer, geometry, commands, publisher, &policy) => {
            // A seed may close right after its last block. A subsequent HAVE
            // can fail before that block gets through the bounded event queue.
            // Preserve read order up to EOF before reporting the write error.
            if let Err(error) = &result && !matches!(
                error.kind(), io::ErrorKind::InvalidData | io::ErrorKind::TimedOut
                    | io::ErrorKind::PermissionDenied
            ) {
                let _ = timeout(IDLE, incoming).await;
            }
            result
        },
    }
}

async fn receive(
    mut reader: impl AsyncRead + Unpin,
    geometry: Geometry,
    id: usize,
    events: &Events,
    mut pex: Option<pex::Receiver>,
    policy: &Policy,
) -> io::Result<()> {
    let mut buffer = vec![0; FRAME_CAPACITY];
    let mut first = true;
    loop {
        // A rate-limited public connection may wait for a keepalive. Once a
        // frame starts, a single short deadline covers its remaining bytes.
        let mut prefix = [0; 4];
        let offset = if policy.network.scope == Scope::Public {
            timeout(codec::PUBLIC_IDLE, reader.read_exact(&mut prefix[..1])).await??;
            1
        } else {
            0
        };
        let len = timeout(IDLE, async {
            reader.read_exact(&mut prefix[offset..]).await?;
            let len = u32::from_be_bytes(prefix) as usize;
            reader
                .read_exact(codec::frame_slice(&mut buffer, len)?)
                .await?;
            Ok::<_, io::Error>(len)
        })
        .await??;
        // An extended handshake may precede the initial bitfield. It must
        // not consume the optional first BEP 3 message slot.
        if let [20, data @ ..] = &buffer[..len]
            && let Some(receiver) = &mut pex
        {
            let peers = receiver.receive(data, Instant::now())?;
            if let Some(limit) = receiver.take_request_limit()
                && events.send((id, Event::RequestLimit(limit))).await.is_err()
            {
                return Ok(());
            }
            if !peers.is_empty() && events.send((id, Event::Peers(peers))).await.is_err() {
                return Ok(());
            }
            continue;
        }
        let event = match geometry.decode(&mut first, &buffer[..len])? {
            codec::Event::Bitfield(bits) => Event::Bitfield(bits),
            codec::Event::Have(index) => Event::Have(index),
            codec::Event::Choke => Event::Choke,
            codec::Event::Unchoke => Event::Unchoke,
            codec::Event::Block(b, data) => {
                // A slow peer cannot hold a slot with an incomplete frame.
                // Waiting here leaves the writer and the coordinator runnable.
                let permit = match &policy.blocks {
                    Some(slots) => Some(match slots.clone().try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(TryAcquireError::NoPermits) => {
                            // The frame is complete. Further replies on this
                            // socket can't be read until we hand it off.
                            if events.send((id, Event::WaitingForBuffer(b))).await.is_err() {
                                return Ok(());
                            }
                            slots
                                .clone()
                                .acquire_owned()
                                .await
                                .map_err(|_| io::Error::other("block budget closed"))?
                        }
                        Err(TryAcquireError::Closed) => {
                            return Err(io::Error::other("block budget closed"));
                        }
                    }),
                    None => None,
                };
                Event::Block(
                    b,
                    Payload {
                        bytes: data.to_vec(),
                        _permit: permit,
                    },
                )
            }
            // This outbound connection has never unchoked the remote peer.
            codec::Event::Request(_) => return Err(invalid("request from a choked peer")),
            _ => continue,
        };
        if events.send((id, event)).await.is_err() {
            return Ok(());
        }
    }
}

async fn transmit(
    mut writer: impl AsyncWrite + Unpin,
    geometry: Geometry,
    mut commands: mpsc::Receiver<Command>,
    mut pex: Option<pex::Publisher>,
    policy: &Policy,
) -> io::Result<()> {
    loop {
        let command = if let Some(publisher) = &mut pex {
            tokio::select! {
                command = commands.recv() => command,
                (id, body) = publisher.next() => {
                    timeout(IDLE, writer.write_all(&codec::extension(id, &body))).await??;
                    continue;
                }
            }
        } else {
            commands.recv().await
        };
        let Some(command) = command else {
            return Ok(());
        };
        let data = match command {
            Command::Request(b) => {
                geometry.validate_block(b)?;
                codec::request(b)
            }
            Command::Cancel(b) => {
                geometry.validate_block(b)?;
                codec::cancel(b)
            }
            Command::Have(index) => {
                geometry.validate_piece(index)?;
                codec::have(index)
            }
            Command::Peers(peers) => {
                if let Some(publisher) = &mut pex {
                    publisher.replace(peers);
                }
                continue;
            }
        };
        timeout(IDLE, policy.write(&mut writer, &data)).await??;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::ErrorKind, net::Ipv4Addr, time::Duration};
    use tokio::net::{TcpListener, TcpStream};

    struct Pair {
        peer: TcpStream,
        commands: mpsc::Sender<Command>,
        events: mpsc::Receiver<(usize, Event)>,
        task: JoinHandle<()>,
    }

    impl Pair {
        async fn open() -> io::Result<Self> {
            Self::with_network(&Network::default()).await
        }

        async fn with_network(network: &Network) -> io::Result<Self> {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let hashes = [[1; 20], [2; 20]];
            let spec = V1::new([3; 20], 16386, 16384, &hashes)?;
            let (sender, mut events) = mpsc::channel(1);
            let (commands, task) = spawn(7, listener.local_addr()?, &spec, sender, network);
            let (mut peer, _) = listener.accept().await?;
            let mut hello = [0; 68];
            peer.read_exact(&mut hello).await?;
            assert_eq!(hello[28..48], [3; 20]);
            assert_eq!(hello[20..28], [0; 8]);
            hello[48..].fill(4);
            peer.write_all(&hello[..7]).await?;
            peer.write_all(&hello[7..]).await?;
            let mut interested = [0; 5];
            peer.read_exact(&mut interested).await?;
            assert_eq!(interested, [0, 0, 0, 1, 2]);
            assert!(matches!(events.recv().await, Some((7, Event::Connected))));
            Ok(Self {
                peer,
                commands,
                events,
                task,
            })
        }

        async fn event(&mut self) -> Event {
            let (id, value) = self.events.recv().await.expect("event before task exit");
            assert_eq!(id, 7);
            value
        }
    }

    #[tokio::test]
    async fn commands_do_not_discard_partial_prefix_or_payload() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let mut pair = Pair::open().await?;
            // Fragments of a keepalive, bitfield, unchoke and a late HAVE.
            pair.peer.write_all(&[0, 0, 0, 0, 0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1, 0, 0]).await?;
            assert!(matches!(pair.event().await, Event::Bitfield(b) if b == [true, false]));
            assert!(matches!(pair.event().await, Event::Unchoke));
            pair.commands.send(Command::Have(0)).await.unwrap();
            let mut have = [0; 9];
            pair.peer.read_exact(&mut have).await?;
            assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
            pair.peer.write_all(&[0, 5, 4, 0, 0, 0, 1]).await?;
            assert!(matches!(pair.event().await, Event::Have(1)));
            let b = Block { index: 1, begin: 0, len: 2 };
            pair.commands.send(Command::Request(b)).await.unwrap();
            let mut request = [0; 17];
            pair.peer.read_exact(&mut request).await?;
            assert_eq!(request, [0,0,0,13,6,0,0,0,1,0,0,0,0,0,0,0,2]);
            pair.peer.write_all(&[0,0,0,11,7,0,0,0,1,0,0,0,0,42]).await?;
            tokio::task::yield_now().await;
            pair.commands.send(Command::Cancel(b)).await.unwrap();
            let mut cancel = [0; 17];
            pair.peer.read_exact(&mut cancel).await?;
            request[4] = 8;
            assert_eq!(cancel, request);
            pair.peer.write_all(&[24,0,0,0,1,0,0,0]).await?;
            assert!(matches!(pair.event().await, Event::Block(x, bytes) if b == x && bytes.as_slice() == [42,24]));
            assert!(matches!(pair.event().await, Event::Choke));
            pair.peer.shutdown().await?;
            assert!(matches!(pair.event().await, Event::Closed(e) if e.kind() == ErrorKind::UnexpectedEof));
            pair.task.await.unwrap();
            Ok(())
        }).await?
    }

    #[tokio::test]
    async fn invalid_frame_is_terminal_before_any_block_event() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            for frame in [
                &u32::MAX.to_be_bytes()[..],
                &[0,0,0,2,5,0x81],
                &[0,0,0,5,4,0,0,0,2],
                &[0,0,0,11,7,0,0,0,1,0,0,0,1,42,24],
            ] {
                let mut pair = Pair::open().await?;
                pair.peer.write_all(frame).await?;
                assert!(matches!(pair.event().await, Event::Closed(e) if e.kind() == ErrorKind::InvalidData));
                pair.task.await.unwrap();
                assert!(pair.events.recv().await.is_none());
            }
            Ok(())
        }).await?
    }

    #[tokio::test]
    async fn event_backpressure_does_not_block_writer_or_shutdown() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let mut pair = Pair::open().await?;
            pair.peer.write_all(&[0, 0, 0, 1, 1, 0, 0, 0, 1, 0]).await?;
            while pair.events.is_empty() {
                tokio::task::yield_now().await;
            }
            pair.commands.send(Command::Have(1)).await.unwrap();
            let mut have = [0; 9];
            pair.peer.read_exact(&mut have).await?;
            assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 1]);
            pair.events.close();
            pair.task.await.unwrap();
            assert!(pair.commands.is_closed());
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn shared_block_budget_keeps_control_messages_and_shutdown_live() -> io::Result<()> {
        use crate::{network::Monitor, wire::MemoryBudget};
        struct Shared(MemoryBudget);
        impl Monitor for Shared {
            fn memory_budget(&self) -> Option<&MemoryBudget> {
                Some(&self.0)
            }
        }

        timeout(Duration::from_secs(5), async {
            let budget = MemoryBudget::for_test(16384, 1);
            let network = Network {
                monitor: Some(Arc::new(Shared(budget.clone()))),
                ..Network::default()
            };
            let mut first = Pair::with_network(&network).await?;
            let mut second = Pair::with_network(&network).await?;
            let block = [0, 0, 0, 11, 7, 0, 0, 0, 1, 0, 0, 0, 0, 42, 24];
            first.peer.write_all(&block).await?;
            let Event::Block(expected, held) = first.event().await else {
                panic!("expected the first payload");
            };
            assert_eq!(budget.blocks.available_permits(), 0);

            second.peer.write_all(&[0, 0, 0, 1, 1]).await?;
            second.peer.write_all(&block).await?;
            assert!(matches!(second.event().await, Event::Unchoke));
            assert!(matches!(second.event().await, Event::WaitingForBuffer(b) if b == expected));
            second.commands.send(Command::Have(0)).await.unwrap();
            let mut have = [0; 9];
            second.peer.read_exact(&mut have).await?;
            assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
            assert!(second.events.is_empty());
            drop(held);
            let Event::Block(_, next) = second.event().await else {
                panic!("expected the waiting payload");
            };
            assert_eq!(next.as_slice(), [42, 24]);

            // Closing the event channel interrupts a wait even if another
            // task still owns the entire budget.
            first.peer.write_all(&block).await?;
            assert!(matches!(first.event().await, Event::WaitingForBuffer(b) if b == expected));
            first.events.close();
            first.task.await.unwrap();
            assert_eq!(budget.blocks.available_permits(), 0);
            drop(next);
            // Fill the mailbox with a control event. The pending send now
            // owns the only permit and must release it on cancellation.
            second.peer.write_all(&[0, 0, 0, 1, 0]).await?;
            second.peer.write_all(&block).await?;
            while budget.blocks.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
            second.events.close();
            second.task.await.unwrap();
            assert_eq!(budget.blocks.available_permits(), 1);
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn failed_have_cannot_discard_the_last_incoming_block() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let mut peer = TcpStream::connect(listener.local_addr()?).await?;
            let (mut local, address) = listener.accept().await?;
            // Force EPIPE even on platforms where the first write after a
            // remote FIN is successful. The inbound half remains readable.
            local.shutdown().await?;
            let hashes = [[1; 20], [2; 20]];
            let spec = V1::new([3; 20], 16386, 16384, &hashes)?;
            let geometry = Geometry::from(&spec);
            let (sender, mut events) = mpsc::channel(1);
            let (commands, receiver) = mpsc::channel(1);
            let task = tokio::spawn(async move {
                let policy = Policy::new(&Network::default(), address, None);
                session(7, local.split(), geometry, &sender, receiver, None, policy).await
            });
            peer.write_all(&[0, 0, 0, 1, 1]).await?;
            peer.write_all(&[0, 0, 0, 11, 7, 0, 0, 0, 1, 0, 0, 0, 0, 42, 24])
                .await?;
            peer.shutdown().await?;
            while events.is_empty() {
                tokio::task::yield_now().await;
            }
            commands.send(Command::Have(0)).await.unwrap();
            commands.closed().await;
            assert!(matches!(events.recv().await, Some((7, Event::Unchoke))));
            assert!(
                matches!(events.recv().await, Some((7, Event::Block(b, bytes)))
                if b.index == 1 && bytes.as_slice() == [42, 24])
            );
            assert!(task.await.unwrap().is_err());
            Ok(())
        })
        .await?
    }
}
