//! One bounded, outbound BEP 3 connection per swarm peer.
//! Request ownership, per-block deadlines and retries live in the scheduler.

#[path = "net_peer.rs"]
mod peer;

#[path = "net_requests.rs"]
mod requests;
use requests::{REQUEST_BATCH, RequestBatch};

#[path = "net_incoming.rs"]
mod incoming;
pub(super) use incoming::{Incoming, Offers, Output};

#[path = "net_duplex.rs"]
mod duplex;
pub(super) use duplex::{Duplex, Packet, Query, UploadIdle, Work};

pub(super) use super::memory::Payload;
use peer::Connection;
pub(crate) use peer::{Connection as MetadataSocket, dial_metadata};
use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
    io,
    net::SocketAddr,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{TryAcquireError, mpsc},
    task::JoinHandle,
    time::{Instant, timeout},
};

use super::{
    Block, MemoryBudget, V1,
    codec::{self, FRAME_CAPACITY, Geometry, IDLE, Protocol},
    invalid,
};
use crate::{
    metadata::Responder,
    network::{Network, Scope},
    pex,
};

#[derive(Debug, Clone)]
pub(super) enum Command {
    Interest(bool),
    Reject(Block),
    HashReject(super::hashes::Request),
    Request(Block),
    Cancel(Block),
    Have(u32),
    /// Full snapshot of successfully handshaken peers, never raw hints.
    Peers(Vec<SocketAddr>),
}

#[derive(Debug)]
pub(super) enum Event {
    Reject(Block),
    Decline(Block),
    HashRequest(super::hashes::Request),
    Connected(Protocol),
    Fast,
    AllowedFast(u32),
    Suggest(u32),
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
type Exchange = (pex::Receiver, Option<pex::Publisher>);

// Keep the old control/proof flood limit. The additional capacity is
// exclusively for requests on connections granted an upload slot.
const CONTROL_QUEUE: usize = 256;
const RETURN_QUEUE: usize = pex::UPLOAD_REQUESTS + 64;

// Do not double both 2,048-entry queues for one interleaved control frame.
// One additional slot lets an in-progress job return during detachment.
fn reserve_control<T>(queue: &mut VecDeque<T>) {
    if queue.len() == pex::UPLOAD_REQUESTS {
        queue.reserve_exact(RETURN_QUEUE + 1 - pex::UPLOAD_REQUESTS);
    }
}

// CANCEL may legitimately race PIECE or REJECT. Allow a full window of
// delayed cancellations plus slack, but never let unsolicited CANCELs
// trigger arbitrarily many scans of a large, paced queue.
struct CancelBudget(usize);

impl Default for CancelBudget {
    fn default() -> Self {
        Self(CONTROL_QUEUE)
    }
}

impl CancelBudget {
    fn request(&mut self) {
        self.0 = (self.0 + 1).min(pex::UPLOAD_REQUESTS + CONTROL_QUEUE);
    }

    fn cancel(&mut self) -> io::Result<()> {
        self.0 = self
            .0
            .checked_sub(1)
            .ok_or_else(|| invalid("excessive CANCEL messages"))?;
        Ok(())
    }
}

// Match replies by exact range, including out-of-order replies. One count
// per receipt, even when two identical ranges were sent. No payloads here.
#[derive(Default)]
struct Receipts {
    counts: HashMap<Block, u32>,
    outstanding: usize,
}

impl Receipts {
    fn sent(&mut self, b: Block) -> io::Result<()> {
        if self.outstanding >= 2 * crate::picker::MAX_REQUESTS {
            return Err(invalid("too many unanswered requests"));
        }
        *self.counts.entry(b).or_default() += 1;
        self.outstanding += 1;
        Ok(())
    }

    fn remove(&mut self, b: Block) -> bool {
        let Entry::Occupied(mut entry) = self.counts.entry(b) else {
            return false;
        };
        if *entry.get() == 1 {
            entry.remove();
        } else {
            *entry.get_mut() -= 1;
        }
        self.outstanding -= 1;
        true
    }

    fn drain(&mut self) -> impl Iterator<Item = Block> {
        self.outstanding = 0;
        self.counts
            .drain()
            .flat_map(|(b, n)| std::iter::repeat_n(b, n as usize))
    }
}

struct Policy {
    seeding: bool,
    metadata: Option<Responder>,
    selective: Option<std::sync::Mutex<super::super_seed::Peer>>,
    duplex: Option<Duplex>,
    upload_idle: Option<UploadIdle>,
    // BEP 6 and 52 require one PIECE or REJECT, even after CANCEL or
    // CHOKE. Keep these receipts independent of picker reservations.
    pending: std::sync::Mutex<Receipts>,
    network: Network,
    addr: SocketAddr,
    private: Option<Scope>,
    budget: Option<MemoryBudget>,
}

impl Policy {
    fn reply(&self, block: Block) -> io::Result<()> {
        self.pending
            .lock()
            .unwrap()
            .remove(block)
            .then_some(())
            .ok_or_else(|| invalid("unsolicited block or rejection"))
    }

    fn new(network: &Network, addr: SocketAddr, private: Option<Scope>) -> Self {
        Self {
            seeding: false,
            metadata: None,
            selective: None,
            duplex: None,
            upload_idle: None,
            pending: Default::default(),
            network: network.clone(),
            addr,
            private,
            budget: network
                .monitor
                .as_ref()
                .and_then(|m| m.memory_budget())
                .cloned(),
        }
    }

    async fn write(&self, writer: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
        if self.private.is_none() {
            return writer.write_all(bytes).await;
        }
        // write_all can issue several short writes in a single poll. Check
        // authorization before every attempt, even without a Pending in between.
        let mut rest = bytes;
        while !rest.is_empty() {
            let written = std::future::poll_fn(|cx| {
                self.network.check_peer(self.private, self.addr)?;
                std::pin::Pin::new(&mut *writer).poll_write(cx, rest)
            })
            .await;
            match written {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => rest = &rest[n..],
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    async fn reply_packet(
        &self,
        writer: &mut (impl AsyncWrite + Unpin),
        packet: Packet,
    ) -> io::Result<()> {
        timeout(IDLE, self.write(writer, &packet.bytes)).await??;
        if packet.credit > 0
            && let Some(monitor) = &self.network.monitor
        {
            monitor.uploaded(self.addr, packet.credit);
        }
        Ok(())
    }
}

async fn until_closed(
    events: &Events,
    operation: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    tokio::select! {
        _ = events.closed() => Ok(()),
        result = operation => result,
    }
}

#[cfg(test)]
pub(super) fn spawn(
    id: usize,
    addr: SocketAddr,
    meta: &V1<'_>,
    events: Events,
    network: &Network,
) -> (mpsc::Sender<Command>, JoinHandle<()>) {
    spawn_with(id, addr, meta, events, network, None)
}

pub(super) fn spawn_with(
    id: usize,
    addr: SocketAddr,
    meta: &V1<'_>,
    events: Events,
    network: &Network,
    duplex: Option<(Duplex, UploadIdle)>,
) -> (mpsc::Sender<Command>, JoinHandle<()>) {
    let mut policy = Policy::new(network, addr, meta.private_scope);
    if let Some((source, idle)) = duplex {
        policy.duplex = Some(source);
        policy.upload_idle = Some(idle);
    }
    spawn_peer(id, meta, events, policy)
}

// A dial by a seed announces verified pieces without asking for data.
pub(super) fn spawn_seed(
    id: usize,
    addr: SocketAddr,
    meta: &V1<'_>,
    events: Events,
    network: &Network,
    source: Duplex,
) -> (mpsc::Sender<Command>, JoinHandle<()>) {
    let mut policy = Policy::new(network, addr, meta.private_scope);
    // Only new dials after host admission negotiate an outgoing metadata
    // service. A retained downloading socket keeps its original extensions.
    policy.metadata = meta.seed_info(&source.pieces).map(Responder::new);
    if meta.private_scope.is_none() {
        policy.selective = source.pieces.receiver().map(std::sync::Mutex::new);
    }
    policy.duplex = Some(source);
    policy.seeding = true;
    spawn_peer(id, meta, events, policy)
}

fn spawn_peer(
    id: usize,
    meta: &V1<'_>,
    events: Events,
    policy: Policy,
) -> (mpsc::Sender<Command>, JoinHandle<()>) {
    let mut geometry = Geometry::from(meta);
    let (sender, commands) = mpsc::channel(64);
    let task = tokio::spawn(async move {
        let connection = async {
            let connect = connect(&mut geometry, &policy);
            let (socket, exchange) = timeout(IDLE, connect).await??;
            let event = Event::Connected(geometry.protocol());
            if events.send((id, event)).await.is_err() {
                return Ok(());
            }
            if geometry.fast && events.send((id, Event::Fast)).await.is_err() {
                return Ok(());
            }
            match socket {
                Connection::Tcp(mut stream) => {
                    let pair = stream.split();
                    session(id, pair, geometry, &events, commands, exchange, policy).await
                }
                Connection::Utp(stream, _guard) => {
                    let pair = stream.split();
                    session(id, pair, geometry, &events, commands, exchange, policy).await
                }
            }
        };
        if let Err(error) = until_closed(&events, connection).await {
            let _ = events.send((id, Event::Closed(error))).await;
        }
    });
    (sender, task)
}

async fn connect(
    geometry: &mut Geometry,
    policy: &Policy,
) -> io::Result<(Connection, Option<Exchange>)> {
    let mut hello = geometry.handshake(policy.network.peer_id)?;
    if policy.private.is_none() {
        hello[25] |= pex::EXTENDED;
        hello[27] |= codec::FAST;
    }
    let (mut connection, local, first) = peer::start(policy, &hello).await?;
    let exchange = match &mut connection {
        Connection::Tcp(s) => handshake(s, geometry, &hello, first, policy, local).await?,
        Connection::Utp(s, _) => handshake(s, geometry, &hello, first, policy, local).await?,
    };
    Ok((connection, exchange))
}

async fn handshake(
    socket: &mut (impl AsyncRead + AsyncWrite + Unpin),
    geometry: &mut Geometry,
    hello: &[u8; 68],
    first: u8,
    policy: &Policy,
    local: SocketAddr,
) -> io::Result<Option<Exchange>> {
    let mut remote = [0; 68];
    remote[0] = first;
    socket.read_exact(&mut remote[1..]).await?;
    geometry.negotiate(hello, &remote, true)?;
    let mut field = policy.duplex.as_ref().and_then(Duplex::bitfield);
    let selective = policy.selective.is_some();
    if selective && let Some(map) = &mut field {
        map[5..].fill(0);
    }
    let initial = geometry.initial_map(field, policy.addr.ip(), selective);
    if !initial.is_empty() {
        policy.write(socket, &initial).await?;
    }
    let exchange = if hello[25] & remote[25] & pex::EXTENDED != 0 {
        let hello = match &policy.metadata {
            Some(server) => server.handshake_with_pex(policy.network.pex, true),
            None => pex::handshake(policy.network.pex, policy.duplex.is_some()),
        };
        policy
            .write(socket, &codec::extension(0, hello.as_bytes()))
            .await?;
        Some(if policy.network.pex {
            let (rx, tx) = pex::channel(policy.network.scope, local, policy.addr);
            (rx, Some(tx))
        } else {
            (pex::Receiver::default(), None)
        })
    } else {
        None
    };
    if !policy.seeding {
        policy.write(socket, codec::INTERESTED).await?;
    }
    Ok(exchange)
}

async fn session(
    id: usize,
    (reader, writer): (impl AsyncRead + Unpin, impl AsyncWrite + Unpin),
    geometry: Geometry,
    events: &Events,
    commands: mpsc::Receiver<Command>,
    exchange: Option<Exchange>,
    mut policy: Policy,
) -> io::Result<()> {
    let (receiver, publisher) = exchange.unzip();
    let receiver = receiver.map(|receiver| (receiver, policy.metadata.take()));
    let publisher = publisher.flatten();
    let inbox = duplex::Inbox::for_peer(&geometry);
    let (ready, replies) = mpsc::channel(1);
    let upload = duplex::serve(&policy, &inbox, ready);
    // Keep a single continuous reader. Selecting on each read_exact separately
    // would lose a partial prefix or payload when a command becomes ready.
    let incoming = receive(
        reader,
        geometry.clone(),
        id,
        events,
        receiver,
        &policy,
        &inbox,
    );
    tokio::pin!(incoming);
    tokio::select! {
        result = &mut incoming => result,
        result = upload => result,
        result = transmit(writer, geometry, commands, publisher, &policy, replies) => {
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
    mut pex: Option<(pex::Receiver, Option<Responder>)>,
    policy: &Policy,
    inbox: &duplex::Inbox,
) -> io::Result<()> {
    let mut buffer = vec![0; FRAME_CAPACITY];
    let mut first = true;
    let mut hints = codec::Hints::default();
    let mut hash_budget = super::hashes::Budget::default();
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
            && let Some((receiver, metadata)) = &mut pex
        {
            let peers = receiver.receive(data, Instant::now())?;
            if let Some(server) = metadata
                && let Some(request) = server.prepare(data)?
            {
                inbox.metadata(request)?;
            }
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
        let frame = geometry.decode(&mut first, &buffer[..len])?;
        if !hints.accept(&frame)? {
            continue;
        }
        if let Some(receiver) = &policy.selective {
            receiver.lock().unwrap().observe(&frame);
        }
        if policy.duplex.is_some() {
            super::UploadObserver(policy.network.monitor.as_deref()).received(&frame);
        }
        if policy.duplex.is_some() && inbox.accept(&frame)? {
            if let Some(status) = &policy.upload_idle
                && status.drained()
            {
                status.reset();
            }
            continue;
        }
        if matches!(frame, codec::Event::HashRequest(_)) {
            while !hash_budget.allow() {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }
        let event = match frame {
            codec::Event::HashRequest(request) => Event::HashRequest(*request),
            codec::Event::Bitfield(bits) => Event::Bitfield(bits),
            codec::Event::Have(index) => Event::Have(index),
            codec::Event::AllowedFast(i) => Event::AllowedFast(i),
            codec::Event::Suggest(i) => Event::Suggest(i),
            codec::Event::Choke => Event::Choke,
            codec::Event::Unchoke => Event::Unchoke,
            codec::Event::Reject(b) => {
                policy.reply(b)?;
                Event::Reject(b)
            }
            codec::Event::Block(b, data) => {
                if geometry.requires_replies() {
                    policy.reply(b)?;
                }
                // A slow peer cannot hold a slot with an incomplete frame.
                // Waiting here leaves the writer and the coordinator runnable.
                let slot = if let Some(budget) = &policy.budget {
                    let slots = &budget.blocks;
                    let permit = match slots.clone().try_acquire_owned() {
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
                    };
                    Some((budget, permit))
                } else {
                    None
                };
                Event::Block(b, Payload::copy(data, slot))
            }
            // Download-only APIs have never unchoked the remote peer.
            codec::Event::Request(b) if geometry.requires_replies() => Event::Decline(b),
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
    mut geometry: Geometry,
    mut commands: mpsc::Receiver<Command>,
    mut pex: Option<pex::Publisher>,
    policy: &Policy,
    mut replies: mpsc::Receiver<Packet>,
) -> io::Result<()> {
    let mut keepalive = tokio::time::interval(std::time::Duration::from_secs(90));
    keepalive.reset();
    let mut requests = RequestBatch::default();
    let mut deferred = None;
    loop {
        let command = tokio::select! {
            command = async {
                match deferred.take() {
                    Some(control) => Some(control),
                    None => commands.recv().await,
                }
            } => command,
            Some(packet) = replies.recv(), if policy.duplex.is_some() => {
                policy.reply_packet(&mut writer, packet).await?;
                keepalive.reset();
                continue;
            }
            (id, body) = async { pex.as_mut().unwrap().next().await }, if pex.is_some() => {
                timeout(IDLE, policy.write(&mut writer, &codec::extension(id, &body))).await??;
                keepalive.reset();
                continue;
            }
            _ = keepalive.tick(), if policy.network.scope == Scope::Public => {
                timeout(IDLE, policy.write(&mut writer, &[0;4])).await??;
                continue;
            }
        };
        let Some(command) = command else {
            return Ok(());
        };
        let data = match command {
            Command::Interest(yes) => vec![0, 0, 0, 1, if yes { 2 } else { 3 }],
            Command::HashReject(request) => super::hashes::reject(&request),
            Command::Reject(b) => codec::reject(b),
            Command::Request(b) => {
                deferred = requests.ready(b, &geometry, &mut commands, policy)?;
                timeout(IDLE, policy.write(&mut writer, requests.take())).await??;
                // One ready upload may pass between request bursts. Never
                // wait for one or jump ahead of a buffered control command.
                if deferred.is_none()
                    && policy.duplex.is_some()
                    && let Ok(packet) = replies.try_recv()
                {
                    policy.reply_packet(&mut writer, packet).await?;
                }
                keepalive.reset();
                continue;
            }
            Command::Cancel(b) => {
                geometry.validate_block(b)?;
                codec::cancel(geometry.protocol().on_wire(b))
            }
            Command::Have(index) => {
                geometry.validate_piece(index)?;
                if geometry.requires_replies() && policy.duplex.is_none() {
                    continue;
                }
                let mut frame = codec::have(index);
                geometry.suggest_verified(index, &mut frame);
                frame
            }
            Command::Peers(peers) => {
                if let Some(publisher) = &mut pex {
                    publisher.replace(peers);
                }
                continue;
            }
        };
        timeout(IDLE, policy.write(&mut writer, &data)).await??;
        keepalive.reset();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{io::ErrorKind, net::Ipv4Addr, sync::Arc, time::Duration};
    use tokio::net::{TcpListener, TcpStream};

    #[test]
    fn late_cancellations_are_bounded_by_request_traffic() -> io::Result<()> {
        let mut budget = CancelBudget::default();
        for _ in 0..2 * pex::UPLOAD_REQUESTS {
            budget.request();
        }
        for _ in 0..pex::UPLOAD_REQUESTS + CONTROL_QUEUE {
            budget.cancel()?;
        }
        assert!(budget.cancel().is_err());
        budget.request();
        budget.cancel()?;
        assert!(budget.cancel().is_err());
        Ok(())
    }

    #[test]
    fn receipts_count_duplicates_and_match_shuffled_replies_exactly() -> io::Result<()> {
        let mut receipts = Receipts::default();
        assert_eq!(receipts.counts.capacity(), 0);
        let block = |index| Block {
            index,
            begin: 0,
            len: 16384,
        };
        for copy in 0..2 {
            for i in 0..crate::picker::MAX_REQUESTS as u32 {
                receipts.sent(block(i))?;
            }
            assert_eq!(
                receipts.outstanding,
                (copy + 1) * crate::picker::MAX_REQUESTS
            );
        }
        assert!(receipts.sent(block(0)).is_err());
        assert!(!receipts.remove(Block { len: 1, ..block(0) }));
        for i in (0..crate::picker::MAX_REQUESTS as u32).rev() {
            assert!(receipts.remove(block(i)));
            assert!(receipts.remove(block(i)));
            assert!(!receipts.remove(block(i)));
        }
        for i in [3, 5, 3] {
            receipts.sent(block(i))?;
        }
        let mut retired = receipts.drain().collect::<Vec<_>>();
        retired.sort();
        assert_eq!(retired, [block(3), block(3), block(5)]);
        assert!(!receipts.remove(block(3)));
        assert_eq!(receipts.outstanding, 0);
        Ok(())
    }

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
            let hashes = [[1; 20], [2; 20]];
            let spec = V1::new([3; 20], 16386, 16384, &hashes)?;
            Self::torrent(network, spec).await
        }

        async fn torrent(network: &Network, spec: V1<'_>) -> io::Result<Self> {
            Self::connect(network, spec, false).await
        }

        async fn connect(network: &Network, spec: V1<'_>, extended: bool) -> io::Result<Self> {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let (sender, mut events) = mpsc::channel(1);
            let (commands, task) = spawn(7, listener.local_addr()?, &spec, sender, network);
            let (mut peer, _) = listener.accept().await?;
            let mut hello = [0; 68];
            peer.read_exact(&mut hello).await?;
            assert_eq!(hello[28..48], spec.info_hash);
            assert_eq!(hello[20..28], [0, 0, 0, 0, 0, 0x10, 0, codec::FAST]);
            hello[27] = 0; // exercise the unnegotiated path
            if !extended {
                hello[25] = 0;
            }
            hello[48..].fill(4);
            peer.write_all(&hello[..7]).await?;
            peer.write_all(&hello[7..]).await?;
            if extended {
                // This socket does not upload and PEX is off.
                let expected = codec::extension(0, crate::pex::handshake(false, false).as_bytes());
                let mut reply = vec![0; expected.len()];
                peer.read_exact(&mut reply).await?;
                assert_eq!(reply, expected);
            }
            let mut interested = [0; 5];
            peer.read_exact(&mut interested).await?;
            assert_eq!(interested, [0, 0, 0, 1, 2]);
            let expected = Geometry::from(&spec).protocol();
            assert!(
                matches!(events.recv().await, Some((7, Event::Connected(id))) if id == expected)
            );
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
    async fn outgoing_revises_reqq_without_negotiating_pex() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let spec = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
            let mut pair = Pair::connect(&Network::default(), spec, true).await?;
            pair.peer
                .write_all(&codec::extension(0, b"d1:md6:ut_pexi7ee4:reqqi128ee"))
                .await?;
            assert!(matches!(pair.event().await, Event::RequestLimit(128)));
            // An unnegotiated PEX payload cannot supply addresses or
            // consume the optional initial bitfield.
            pair.peer
                .write_all(&codec::extension(3, b"d5:added6:\x7f\0\0\x01\x1a\xe1e"))
                .await?;
            pair.peer.write_all(&codec::bitfield(&[0x80])).await?;
            assert!(matches!(pair.event().await, Event::Bitfield(map) if map == [true]));
            pair.peer
                .write_all(&codec::extension(0, b"d4:reqqi4ee"))
                .await?;
            assert!(matches!(pair.event().await, Event::RequestLimit(4)));
            pair.peer.write_all(&codec::extension(0, b"de")).await?;
            pair.peer
                .write_all(&codec::extension(0, b"d4:reqqi128ee"))
                .await?;
            assert!(matches!(pair.event().await, Event::RequestLimit(128)));
            pair.peer.shutdown().await?;
            assert!(matches!(pair.event().await, Event::Closed(_)));
            pair.task.await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn v2_cancel_and_choke_keep_exactly_one_receipt_per_request() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let raw = concat!(
                "d4:infod9:file treed1:xd0:d6:lengthi3e11:pieces root32:",
                "0123456789abcdef0123456789abcdefeee12:meta versioni2e",
                "4:name1:x12:piece lengthi16384ee12:piece layersdee"
            );
            let t =
                crate::metainfo::TorrentFile::parse_for_session(raw.as_bytes(), Scope::Loopback)?;
            let mut pair = Pair::torrent(&Network::default(), t.info.torrent()?).await?;
            let block = Block {
                index: 0,
                begin: 0,
                len: 3,
            };
            pair.commands.send(Command::Have(0)).await.unwrap();
            for cancel in [false, true] {
                pair.commands.send(Command::Request(block)).await.unwrap();
                let mut req = [0; 17];
                pair.peer.read_exact(&mut req).await?;
                // No HAVE on download-only connections.
                assert_eq!(req.as_slice(), codec::request(block));
                if cancel {
                    pair.commands.send(Command::Cancel(block)).await.unwrap();
                    pair.peer.read_exact(&mut req).await?;
                    assert_eq!(req.as_slice(), codec::cancel(block));
                } else {
                    pair.peer.write_all(&[0, 0, 0, 1, 0]).await?;
                    assert!(matches!(pair.event().await, Event::Choke));
                }
                pair.peer.write_all(&codec::reject(block)).await?;
                assert!(matches!(pair.event().await,Event::Reject(b) if b == block));
            }
            pair.peer.write_all(&codec::piece(block, b"abc")).await?;
            assert!(
                matches!(pair.event().await,Event::Closed(e) if e.kind() == ErrorKind::InvalidData)
            );
            pair.task.await?;
            Ok(())
        })
        .await?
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

    fn network_with_one_block() -> (MemoryBudget, Network) {
        use crate::network::Monitor;
        struct Shared(MemoryBudget);
        impl Monitor for Shared {
            fn memory_budget(&self) -> Option<&MemoryBudget> {
                Some(&self.0)
            }
        }

        let budget = MemoryBudget::for_test(16384, 1);
        let network = Network {
            monitor: Some(Arc::new(Shared(budget.clone()))),
            ..Network::default()
        };
        (budget, network)
    }

    #[tokio::test]
    async fn incomplete_frame_leaves_the_only_buffer_for_another_peer() -> io::Result<()> {
        use crate::pieces::BLOCK_SIZE;

        timeout(Duration::from_secs(5), async {
            let (budget, network) = network_with_one_block();
            let mut fast = Pair::with_network(&network).await?;
            let spec = V1::new([3; 20], 16386, BLOCK_SIZE, &[[1; 20], [2; 20]])?;
            let geometry = Geometry::from(&spec);
            let (mut slow, stream) = tokio::io::duplex(1);
            let (sender, mut events) = mpsc::channel(1);
            let reader = tokio::spawn(async move {
                let policy = Policy::new(&network, ([127, 0, 0, 1], 4242).into(), None);
                let inbox = duplex::Inbox::new(false);
                receive(stream, geometry, 8, &sender, None, &policy, &inbox).await
            });

            // The one-byte pipe forces the reader to consume the complete
            // PIECE header while the last payload byte is still withheld.
            let tail = [0, 0, 0, 11, 7, 0, 0, 0, 1, 0, 0, 0, 0, 231, 173];
            slow.write_all(&tail[..14]).await?;
            assert_eq!(budget.blocks.available_permits(), 1);
            assert_eq!(budget.block_stats().allocations, 0);

            let block = Block {
                index: 0,
                begin: 0,
                len: BLOCK_SIZE,
            };
            let bytes = vec![149; BLOCK_SIZE as usize];
            fast.peer.write_all(&codec::piece(block, &bytes)).await?;
            let Event::Block(b, full) = fast.event().await else {
                panic!("expected a full block from the other peer");
            };
            assert_eq!(b, block);
            assert_eq!(full.as_slice(), bytes.as_slice());
            assert!(!format!("{full:?}").contains("149, 149"));
            slow.write_all(&tail[14..]).await?;
            assert!(matches!(
                events.recv().await,
                Some((8, Event::WaitingForBuffer(_)))
            ));
            drop(full);
            let Some((8, Event::Block(b, short))) = events.recv().await else {
                panic!("expected the completed tail");
            };
            assert_eq!(b.len, 2);
            assert_eq!(short.as_slice(), [231, 173]);
            assert!(!format!("{short:?}").contains("231, 173"));
            drop(short);

            slow.shutdown().await?;
            assert_eq!(reader.await?.unwrap_err().kind(), ErrorKind::UnexpectedEof);
            fast.events.close();
            fast.task.await?;
            let stats = budget.block_stats();
            assert_eq!(stats.allocations, 1);
            assert_eq!(stats.reused, 1);
            assert_eq!(stats.copied_bytes, bytes.len() + 2);
            assert_eq!(stats.returned, 2);
            assert_eq!(stats.idle, 1);
            assert_eq!(stats.peak, 1);
            assert_eq!(budget.blocks.available_permits(), 1);
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn shared_block_budget_keeps_control_messages_and_shutdown_live() -> io::Result<()> {
        timeout(Duration::from_secs(5), async {
            let (budget, network) = network_with_one_block();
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
            let stats = budget.block_stats();
            assert_eq!(stats.allocations, 1);
            assert_eq!(stats.returned, 3);
            assert_eq!(stats.idle, 1);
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
