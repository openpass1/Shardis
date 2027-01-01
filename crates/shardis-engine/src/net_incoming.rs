//! Borrow an already handshaken upload socket as an additional source.
//! No second socket, picker, disk queue or listener. Socket ownership stays
//! with the listener so a completed download can continue to serve a peer.

use std::{
    io::{self, Write},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{TryAcquireError, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use super::{Block, Command, Event, Events, Network, Packet, Payload, Query, Work, codec, invalid};
use crate::wire::{MemoryBudget, memory::PieceCache};
use codec::{Connection, Protocol};
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicBool, Ordering},
};

#[derive(Default, Debug, Clone)]
pub(in crate::wire) struct Offers(Arc<Mutex<Vec<Offer>>>);

#[derive(Debug)]
pub(in crate::wire) struct Offer {
    pub(in crate::wire) addr: SocketAddr,
    pub(in crate::wire) protocol: Protocol,
    attach: oneshot::Sender<Feed>,
}

impl Offers {
    pub(in crate::wire) fn pending(&self) -> bool {
        self.0.lock().unwrap().iter().any(|o| !o.attach.is_closed())
    }

    pub(in crate::wire) fn take(&self) -> Vec<Offer> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

impl Offer {
    pub(in crate::wire) fn accept(
        self,
        id: usize,
        events: &Events,
        work: mpsc::WeakSender<Work>,
    ) -> Option<(mpsc::Sender<Command>, JoinHandle<()>)> {
        let (commands, rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let guard = cancel.clone().drop_guard();
        self.attach
            .send(Feed {
                id,
                events: events.clone(),
                work,
                rx,
                cancel,
            })
            .ok()?;
        let watch = commands.clone();
        let events = events.clone();
        let task = tokio::spawn(async move {
            // Aborting a slot also wakes a socket waiting on a buffer.
            let _guard = guard;
            watch.closed().await;
            let _ = events
                .send((id, Event::Closed(io::ErrorKind::UnexpectedEof.into())))
                .await;
        });
        Some((commands, task))
    }
}

#[derive(Debug)]
struct Feed {
    id: usize,
    events: Events,
    work: mpsc::WeakSender<Work>,
    rx: mpsc::Receiver<Command>,
    cancel: CancellationToken,
}

impl Feed {
    fn active(&self) -> bool {
        !self.events.is_closed() && !self.cancel.is_cancelled()
    }

    // The listener may outlive the download. Register receipts only when
    // dispatching a ready run so a detached feed can discard staged requests.
    fn send_requests(
        &self,
        peer: &mut Connection,
        pending: &mut super::Receipts,
        requests: &[Option<Block>],
    ) -> io::Result<()> {
        if requests.is_empty() || !self.active() {
            return Ok(());
        }
        let mut batch = super::RequestBatch::default();
        let checked = requests
            .iter()
            .flatten()
            .try_for_each(|&b| batch.push(b, &peer.geometry, Some(pending)));
        // A bad command must not discard the valid prefix. Connection still
        // checks Stop and private authorization on partial writes.
        peer.write_all(batch.take())?;
        checked
    }

    fn post(&self, peer: &Connection, mut event: Event) -> io::Result<()> {
        while self.active() {
            peer.check()?;
            match self.events.try_send((self.id, event)) {
                Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => break,
                Err(mpsc::error::TrySendError::Full((_, returned))) => event = returned,
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    fn block(
        &self,
        peer: &Connection,
        b: Block,
        data: &[u8],
        budget: Option<&MemoryBudget>,
    ) -> io::Result<()> {
        let mut waiting = false;
        let slot = if let Some(budget) = budget {
            loop {
                if !self.active() {
                    return Ok(());
                }
                peer.check()?;
                match budget.blocks.clone().try_acquire_owned() {
                    Ok(permit) => break Some((budget, permit)),
                    Err(TryAcquireError::Closed) => return Err(io::ErrorKind::BrokenPipe.into()),
                    Err(TryAcquireError::NoPermits) => {
                        if !waiting {
                            self.post(peer, Event::WaitingForBuffer(b))?;
                            waiting = true;
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            }
        } else {
            None
        };
        self.post(peer, Event::Block(b, Payload::copy(data, slot)))
    }
}

pub(in crate::wire) enum Output {
    Packet(Packet),
    // The download group retired. Continue serving the same connection
    // through the listener, with the original host and file selection.
    Local(Query),
}

struct InFlight {
    submitted: std::time::Instant,
    query: Query,
    cancelled: Arc<AtomicBool>,
    response: oneshot::Receiver<super::duplex::Response>,
}

// A peer may have one window in flight while upload credit is pending.
// Store coordinates inline and only allocate proof bytes for actual proofs.
enum Queued {
    Piece(Block),
    Hashes(Box<crate::wire::hashes::Request>),
}

#[derive(Default)]
struct Returns {
    queue: VecDeque<Queued>,
    proofs: usize,
    cancels: super::CancelBudget,
    active: Option<InFlight>,
    cache: Option<PieceCache>,
}

impl Returns {
    fn disinterest_v1(&mut self) {
        // BEP 3 has no proofs or mandatory rejects. Free the slots before
        // the next INTERESTED, including while the active reply is paced.
        if let Some(active) = &self.active {
            active.cancelled.store(true, Ordering::Release);
        }
        self.queue.clear();
    }

    fn choke(&mut self, peer: &mut Connection) -> io::Result<()> {
        if let Some(active) = &self.active
            && !active.cancelled.swap(true, Ordering::AcqRel)
            && let Query::Hashes(req) = active.query
        {
            peer.write_all(&crate::wire::hashes::reject(&req))?;
        }
        // Never replay a pre-CHOKE request after a later UNCHOKE.
        self.proofs = 0;
        for queued in self.queue.drain(..) {
            match queued {
                Queued::Piece(block) if peer.geometry.requires_replies() => {
                    peer.write_all(&codec::reject(block))?
                }
                Queued::Piece(_) => {}
                Queued::Hashes(req) => peer.write_all(&crate::wire::hashes::reject(&req))?,
            }
        }
        Ok(())
    }

    fn enqueue(&mut self, q: Query, retry: bool) -> io::Result<()> {
        // A detached worker can return its active query to the front even
        // if the queue filled in the meantime. It already occupied a slot.
        if !retry && self.queue.len() >= super::RETURN_QUEUE {
            return Err(invalid("upload queue full"));
        }
        let item = match q {
            Query::Piece(b) => Queued::Piece(b),
            Query::Metadata(_) => return Err(invalid("metadata handled by the listener")),
            Query::Hashes(req) => {
                if !retry && self.proofs >= super::CONTROL_QUEUE {
                    return Err(invalid("upload proof queue full"));
                }
                self.proofs += 1;
                Queued::Hashes(Box::new(req))
            }
        };
        super::reserve_control(&mut self.queue);
        if retry {
            self.queue.push_front(item);
        } else {
            self.queue.push_back(item);
        }
        Ok(())
    }

    fn front(&self) -> Option<Query> {
        Some(match self.queue.front()? {
            Queued::Piece(b) => Query::Piece(*b),
            Queued::Hashes(req) => Query::Hashes(**req),
        })
    }

    fn pop(&mut self) {
        if let Some(Queued::Hashes(_)) = self.queue.pop_front() {
            self.proofs -= 1;
        }
    }

    fn cancel(&mut self, peer: &mut Connection, b: Block) -> io::Result<()> {
        if let Some(active) = &self.active
            && matches!(active.query, Query::Piece(p) if p == b)
            && !active.cancelled.swap(true, Ordering::AcqRel)
        {
            return Ok(());
        }
        if let Some(i) = self
            .queue
            .iter()
            .position(|q| matches!(q, Queued::Piece(p) if *p == b))
        {
            self.queue.remove(i);
            if peer.geometry.requires_replies() {
                peer.write_all(&codec::reject(b))?;
            }
        }
        Ok(())
    }

    fn result(&mut self, peer: &mut Connection) -> io::Result<Option<Output>> {
        let Some(active) = &mut self.active else {
            return Ok(None);
        };
        let response = match active.response.try_recv() {
            Ok(response) => response?,
            Err(oneshot::error::TryRecvError::Empty) => return Ok(None),
            Err(oneshot::error::TryRecvError::Closed) => {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
        };
        let done = self.active.take().unwrap();
        self.cache = Some(response.0);
        if done.cancelled.load(Ordering::Acquire) {
            if peer.geometry.requires_replies()
                && let Query::Piece(block) = done.query
            {
                peer.write_all(&codec::reject(block))?;
            }
            return Ok(None);
        }
        if let Some(packet) = response.1 {
            return Ok(Some(Output::Packet(packet)));
        }
        // Detachment interrupted a budget wait before the request was served.
        self.enqueue(done.query, true)?;
        Ok(None)
    }
}

pub(in crate::wire) struct Incoming<'a> {
    returns: Returns,
    ticket: Option<crate::network::Ticket>,
    slot: Option<Box<dyn Send>>,
    control: Option<Box<dyn Send>>,
    interested: bool,
    addr: SocketAddr,
    network: &'a Network,
    last_payload: std::time::Instant,
    offers: &'a Offers,
    budget: Option<&'a MemoryBudget>,
    join: Option<oneshot::Receiver<Feed>>,
    retry: Option<std::time::Instant>,
    feed: Option<Feed>,
    pending: super::Receipts,
    retired: VecDeque<Block>,
}

impl<'a> Incoming<'a> {
    pub(in crate::wire) fn new(offers: &'a Offers, addr: SocketAddr, network: &'a Network) -> Self {
        Self {
            returns: Returns::default(),
            ticket: None,
            slot: None,
            control: None,
            interested: false,
            addr,
            network,
            last_payload: std::time::Instant::now(),
            offers,
            budget: network.monitor.as_ref().and_then(|m| m.memory_budget()),
            join: None,
            retry: None,
            feed: None,
            pending: Default::default(),
            retired: Default::default(),
        }
    }

    pub(in crate::wire) fn observer(&self) -> crate::wire::UploadObserver<'a> {
        crate::wire::UploadObserver(self.network.monitor.as_deref())
    }

    pub(in crate::wire) fn managed(&self) -> bool {
        self.network
            .monitor
            .as_ref()
            .is_some_and(|m| m.upload_slots().is_some())
    }

    // Hashes, metadata and Fast replies can be requested while choked.
    // Keep an ephemeral permit until the queued response is settled.
    pub(in crate::wire) fn permit_response(&mut self) -> bool {
        if !self.managed() || self.slot.is_some() || self.control.is_some() {
            return true;
        }
        self.control = self.network.monitor.as_ref().unwrap().try_upload();
        self.control.is_some()
    }

    pub(in crate::wire) fn update_slot(
        &mut self,
        peer: &mut Connection,
        interested: bool,
        sent: u64,
    ) -> io::Result<bool> {
        let monitor = self.network.monitor.as_ref().unwrap();
        if self.returns.active.is_none() && self.returns.queue.is_empty() {
            self.control = None;
        }
        if !interested {
            self.ticket = None;
        } else if self.ticket.is_none() {
            self.ticket = crate::network::Ticket::new(monitor, sent);
        }
        let eligible = self
            .ticket
            .as_mut()
            .is_some_and(|turn| turn.eligible(self.slot.is_some(), || sent));
        if eligible && self.slot.is_none() {
            self.slot = self.control.take().or_else(|| monitor.try_upload());
            if self.slot.is_some() {
                self.last_payload = std::time::Instant::now();
                peer.unchoke()?;
            }
        } else if !eligible && self.slot.is_some() {
            self.returns.choke(peer)?;
            peer.write_all(&[0, 0, 0, 1, 0])?;
            self.slot = None;
        }
        Ok(self.slot.is_some())
    }

    pub(in crate::wire) fn needs_worker(&self) -> bool {
        self.join.is_some()
            || self.feed.as_ref().is_some_and(Feed::active)
            || self.returns.active.is_some()
            || !self.returns.queue.is_empty()
    }

    pub(in crate::wire) fn enqueue(&mut self, query: Query) -> io::Result<()> {
        self.returns.enqueue(query, false)
    }

    pub(in crate::wire) fn next(
        &mut self,
        peer: &mut Connection,
        budget: &mut crate::wire::hashes::Budget,
    ) -> io::Result<Option<Output>> {
        let ready = self.returns.result(peer)?;
        if self.returns.active.is_none()
            && let Some(query) = self.returns.front()
        {
            if matches!(query, Query::Hashes(_)) && !budget.allow() {
                peer.upload_poll = Some(Duration::from_millis(20));
                return Ok(ready);
            }
            if let Some(feed) = &self.feed
                && feed.active()
                && let Some(work) = feed.work.upgrade()
            {
                let (reply, response) = oneshot::channel();
                let cancelled = Arc::new(AtomicBool::new(false));
                let cache = self.returns.cache.take().unwrap_or_else(|| {
                    self.network
                        .monitor
                        .as_ref()
                        .and_then(|m| m.memory_budget())
                        .cloned()
                        .unwrap_or_default()
                        .cache()
                });
                let job = Work {
                    addr: self.addr,
                    query,
                    cache,
                    reply,
                    cancelled: cancelled.clone(),
                    detached: Some(feed.cancel.clone()),
                };
                match work.try_send(job) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(job)) => {
                        self.returns.cache = Some(job.cache);
                        peer.upload_poll = Some(Duration::from_millis(20));
                        return Ok(ready);
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        return Err(io::ErrorKind::BrokenPipe.into());
                    }
                }
                self.returns.pop();
                self.returns.active = Some(InFlight {
                    submitted: std::time::Instant::now(),
                    query,
                    cancelled,
                    response,
                });
            } else if ready.is_none() && self.join.is_none() {
                self.returns.pop();
                peer.upload_poll =
                    (!self.returns.queue.is_empty()).then_some(Duration::from_millis(1));
                return Ok(Some(Output::Local(query)));
            }
        }
        // Poll briefly for the usual cache hit. Back off during host
        // pacing. Incoming socket bytes always wake the reader immediately.
        peer.upload_poll = match &self.returns.active {
            Some(job) if job.submitted.elapsed() < Duration::from_millis(10) => {
                Some(Duration::from_millis(1))
            }
            Some(_) => Some(Duration::from_millis(20)),
            None if !self.returns.queue.is_empty() => Some(Duration::from_millis(10)),
            None => None,
        };
        Ok(ready)
    }

    pub(in crate::wire) fn progress(&mut self) {
        self.last_payload = std::time::Instant::now();
    }

    pub(in crate::wire) fn metadata_sent(&mut self, data: bool) {
        if data {
            self.progress();
        }
    }

    pub(in crate::wire) fn under_pressure(&self) -> io::Result<bool> {
        let full = self
            .network
            .monitor
            .as_ref()
            .is_some_and(|m| m.incoming_full());
        // Give a choked contender at least one full review period.
        let waiting = self.ticket.is_some() && self.slot.is_none();
        let limit = if waiting { 65 } else { 30 };
        if full && self.last_payload.elapsed() >= Duration::from_secs(limit) {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "idle incoming handler",
            ));
        }
        Ok(full || self.interested || self.ticket.is_some())
    }

    fn offer(&mut self, peer: &Connection) {
        let now = std::time::Instant::now();
        if self.retry.is_none_or(|when| now < when) || self.feed.is_some() {
            return;
        }
        // Never keep uploads waiting on a group that did not start or
        // has no spare slots. A fresh offer is bounded to twice per second.
        self.join = None;
        self.retry = Some(now + Duration::from_millis(500));
        let mut queue = self.offers.0.lock().unwrap();
        queue.retain(|o| !o.attach.is_closed());
        if queue.len() < 8 {
            let (attach, join) = oneshot::channel();
            queue.push(Offer {
                addr: self.addr,
                protocol: peer.geometry.protocol(),
                attach,
            });
            self.join = Some(join);
        }
    }

    pub(in crate::wire) fn pump(&mut self, peer: &mut Connection, live: bool) -> io::Result<()> {
        if let Some(rx) = &mut self.join
            && let Ok(feed) = rx.try_recv()
        {
            // Apply early BEP 10 hints before the scheduler can issue the
            // first request, including when the peer already unchoked us.
            if let Some(limit) = peer.take_request_limit() {
                feed.post(peer, Event::RequestLimit(limit))?;
            }
            if peer.geometry.fast {
                feed.post(peer, Event::Fast)?;
                for &index in &peer.hints.suggested {
                    feed.post(peer, Event::Suggest(index))?;
                }
                for &index in &peer.hints.allowed {
                    feed.post(peer, Event::AllowedFast(index))?;
                }
            }
            feed.post(peer, Event::Bitfield(peer.have.clone()))?;
            if !peer.choked {
                feed.post(peer, Event::Unchoke)?;
            }
            self.feed = Some(feed);
            self.join = None;
            self.retry = None;
        }
        if let Some(join) = &mut self.join
            && join.is_terminated()
        {
            self.join = None;
        }
        if !live {
            self.retry = None;
            self.join = None;
        } else if self.join.is_none() || self.returns.queue.is_empty() {
            self.offer(peer);
        } else if self
            .retry
            .is_some_and(|when| when <= std::time::Instant::now())
        {
            self.join = None;
        }
        let Some(feed) = &mut self.feed else {
            return Ok(());
        };
        if !feed.active() {
            if std::mem::take(&mut self.interested) {
                peer.write_all(&[0, 0, 0, 1, 3])?;
            }
            return Ok(());
        }
        let protocol = peer.geometry.protocol();
        let mut requests = [None; super::REQUEST_BATCH];
        let mut count = 0;
        for _ in 0..64 {
            if !feed.active() {
                return Ok(());
            }
            let Ok(command) = feed.rx.try_recv() else {
                break;
            };
            if let Command::Request(b) = command {
                requests[count] = Some(b);
                count += 1;
                if count < requests.len() {
                    continue;
                }
            }
            // Every other command is a barrier, including a listener-owned HAVE.
            feed.send_requests(peer, &mut self.pending, &requests[..count])?;
            count = 0;
            if !feed.active() {
                return Ok(());
            }
            let frame = match command {
                Command::Request(_) => continue,
                Command::Interest(yes) => {
                    self.interested = yes;
                    vec![0, 0, 0, 1, if yes { 2 } else { 3 }]
                }
                Command::Cancel(b) => {
                    // Only legacy BEP 3 permits silence after CANCEL.
                    if !peer.geometry.requires_replies() && self.pending.remove(b) {
                        self.retired.push_back(b);
                        Self::trim(&mut self.retired);
                    }
                    codec::cancel(protocol.on_wire(b))
                }
                // Availability is already sent from the listener's journal.
                _ => continue,
            };
            peer.write_all(&frame)?;
        }
        feed.send_requests(peer, &mut self.pending, &requests[..count])
    }

    fn trim(retired: &mut VecDeque<Block>) {
        while retired.len() > crate::picker::MAX_REQUESTS {
            retired.pop_front();
        }
    }

    pub(in crate::wire) fn receive(
        &mut self,
        peer: &mut Connection,
        frame: &codec::Event<'_>,
        have: &[bool],
        live: bool,
    ) -> io::Result<bool> {
        use codec::Event as Wire;
        if matches!(frame, Wire::NotInterested) && !peer.geometry.requires_replies() {
            self.returns.disinterest_v1();
        }
        if let Wire::Request(_) = frame {
            self.returns.cancels.request();
        }
        if let Wire::Cancel(b) = frame {
            self.returns.cancels.cancel()?;
            self.returns.cancel(peer, *b)?;
            return Ok(true);
        }
        if live
            && self.join.is_none()
            && self.feed.is_none()
            && match frame {
                Wire::Have(index) => !have[*index as usize],
                Wire::Bitfield(bits) => bits
                    .iter()
                    .zip(have)
                    .any(|(&remote, &local)| remote && !local),
                _ => false,
            }
        {
            self.retry.get_or_insert(std::time::Instant::now());
            self.offer(peer);
        }
        if matches!(frame, Wire::Choke) && !peer.geometry.requires_replies() {
            self.retired.extend(self.pending.drain());
            Self::trim(&mut self.retired);
        }
        let Some(feed) = &self.feed else {
            return Ok(false);
        };
        if let Some(limit) = peer.take_request_limit() {
            feed.post(peer, Event::RequestLimit(limit))?;
        }
        let event = match frame {
            Wire::Choke => Event::Choke,
            Wire::Unchoke => Event::Unchoke,
            Wire::Have(i) => Event::Have(*i),
            Wire::Suggest(i) => Event::Suggest(*i),
            Wire::AllowedFast(i) => Event::AllowedFast(*i),
            Wire::Block(b, _) | Wire::Reject(b) => {
                if !self.pending.remove(*b) {
                    let Some(i) = self.retired.iter().position(|p| p == b) else {
                        return Err(invalid("unsolicited reply on incoming socket"));
                    };
                    self.retired.remove(i);
                }
                if let Wire::Block(_, data) = frame {
                    feed.block(peer, *b, data, self.budget)?;
                    self.progress();
                    return Ok(true);
                }
                Event::Reject(*b)
            }
            _ => return Ok(false),
        };
        feed.post(peer, event)?;
        Ok(true)
    }
}

#[tokio::test]
async fn accepted_socket_preserves_early_reqq_and_forwards_changes_without_pex() -> io::Result<()> {
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
    };

    let network = Network::default();
    let spec = super::V1::new([3; 20], 1, 16384, &[[1; 20]])?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut client = TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(Duration::from_secs(3)))?;
    let (socket, addr) = listener.accept()?;
    let mut hello = codec::Geometry::from(&spec).handshake(Some([42; 20]))?;
    hello[25] = 0x10;
    client.write_all(&hello)?;
    let mut peer = Connection::accept(socket, &spec, codec::IDLE, &network, None)?;
    peer.advertise(&[false], true)?;
    client.read_exact(&mut hello)?;
    assert_eq!(hello[25], 0x10);
    let expected = [
        codec::bitfield(&[0]),
        codec::extension(0, crate::pex::handshake(false, true).as_bytes()),
    ]
    .concat();
    let mut response = vec![0; expected.len()];
    client.read_exact(&mut response)?;
    assert_eq!(response, expected);

    let offers = Offers::default();
    let mut link = Incoming::new(&offers, addr, &network);
    let mut send =
        |peer: &mut Connection, link: &mut Incoming<'_>, frame: &[u8]| -> io::Result<()> {
            client.write_all(frame)?;
            let mut buf = [0; 128];
            let event = peer.receive(&mut buf)?;
            link.receive(peer, &event, &[false], true)?;
            Ok(())
        };
    send(
        &mut peer,
        &mut link,
        &codec::extension(0, b"d1:md6:ut_pexi7ee4:reqqi128ee"),
    )?;
    // Neither a map update nor an unsolicited PEX packet can erase
    // the hint while we wait for a useful bitfield and a scheduler slot.
    send(&mut peer, &mut link, &codec::extension(0, b"d1:mdee"))?;
    send(&mut peer, &mut link, &codec::extension(3, b"ignored"))?;
    send(&mut peer, &mut link, &codec::bitfield(&[0x80]))?;
    send(&mut peer, &mut link, &[0, 0, 0, 1, 1])?;
    let (events, mut rx) = mpsc::channel(8);
    let offer = offers.take().pop().unwrap();
    let (work, _jobs) = mpsc::channel(1);
    let (_commands, task) = offer.accept(7, &events, work.downgrade()).unwrap();
    link.pump(&mut peer, true)?;
    assert!(matches!(rx.try_recv(), Ok((7, Event::RequestLimit(128)))));
    assert!(matches!(rx.try_recv(), Ok((7, Event::Bitfield(map))) if map == [true]));
    assert!(matches!(rx.try_recv(), Ok((7, Event::Unchoke))));
    for limit in [4, 128] {
        let update = format!("d4:reqqi{limit}ee");
        send(
            &mut peer,
            &mut link,
            &codec::extension(0, update.as_bytes()),
        )?;
        assert!(matches!(rx.try_recv(), Ok((7, Event::RequestLimit(n))) if n == limit));
    }
    assert!(rx.is_empty());
    task.abort();
    Ok(())
}

#[test]
fn accepted_requests_keep_cancel_order_and_detach_after_one_run() -> io::Result<()> {
    use crate::network::{Monitor, Scope};
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
    };

    fn set_choke(
        client: &mut TcpStream,
        peer: &mut Connection,
        link: &mut Incoming<'_>,
        choked: bool,
    ) -> io::Result<()> {
        client.write_all(&[0, 0, 0, 1, u8::from(!choked)])?;
        let mut buffer = [0];
        let event = peer.receive(&mut buffer)?;
        assert_eq!(peer.choked, choked);
        link.receive(peer, &event, &[false], true)?;
        Ok(())
    }

    // Detach the scheduler at the next authorized write, without revoking
    // the listener. This observes a batch boundary even if TCP segments it.
    struct Detach {
        armed: AtomicBool,
        token: CancellationToken,
    }
    impl Monitor for Detach {
        fn allows_private_session(&self) -> bool {
            true
        }
        fn allows_private_peer(&self, _: SocketAddr) -> bool {
            if self.armed.swap(false, Ordering::AcqRel) {
                self.token.cancel();
            }
            true
        }
    }

    let detach = Arc::new(Detach {
        armed: AtomicBool::new(false),
        token: CancellationToken::new(),
    });
    let network = Network {
        monitor: Some(detach.clone()),
        peer_id: Some([7; 20]),
        ..Network::default()
    };
    let mut spec = super::V1::new([3; 20], 64, 16384, &[[1; 20]])?;
    spec.private_scope = Some(Scope::Loopback);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut client = TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(Duration::from_secs(3)))?;
    let (socket, addr) = listener.accept()?;
    let mut hello = codec::Geometry::from(&spec).handshake(Some([42; 20]))?;
    client.write_all(&hello)?;
    let mut peer = Connection::accept(socket, &spec, codec::IDLE, &network, None)?;
    client.read_exact(&mut hello)?;
    let offers = Offers::default();
    let mut link = Incoming::new(&offers, addr, &network);
    let (commands, rx) = mpsc::channel(64);
    let (events, _receiver) = mpsc::channel(8);
    let (work, _jobs) = mpsc::channel(1);
    link.feed = Some(Feed {
        id: 7,
        events,
        work: work.downgrade(),
        rx,
        cancel: detach.token.clone(),
    });
    set_choke(&mut client, &mut peer, &mut link, false)?;
    let block = |begin| Block {
        index: 0,
        begin,
        len: 1,
    };
    let mut expected = codec::INTERESTED.to_vec();
    commands.try_send(Command::Interest(true)).unwrap();
    for i in 0..4 {
        commands.try_send(Command::Request(block(i))).unwrap();
        expected.extend(codec::request(block(i)));
        if i == 1 {
            commands.try_send(Command::Cancel(block(0))).unwrap();
            expected.extend(codec::cancel(block(0)));
        }
    }
    link.pump(&mut peer, true)?;
    let mut actual = vec![0; expected.len()];
    client.read_exact(&mut actual)?;
    assert_eq!(actual, expected);
    assert_eq!(link.pending.outstanding, 3);
    assert_eq!(link.retired.len(), 1);
    assert_eq!(link.retired[0], block(0));
    set_choke(&mut client, &mut peer, &mut link, true)?;
    assert_eq!(link.pending.outstanding, 0);
    assert_eq!(link.retired.len(), 4);
    set_choke(&mut client, &mut peer, &mut link, false)?;

    let limit = super::REQUEST_BATCH as u32;
    for i in 0..=limit {
        commands.try_send(Command::Request(block(i))).unwrap();
    }
    detach.armed.store(true, Ordering::Release);
    link.pump(&mut peer, true)?;
    link.pump(&mut peer, true)?;
    assert_eq!(link.pending.outstanding, super::REQUEST_BATCH);
    assert!(!link.pending.counts.contains_key(&block(limit)));
    for i in 0..limit {
        let mut request = [0; 17];
        client.read_exact(&mut request)?;
        assert_eq!(request.as_slice(), codec::request(block(i)));
    }
    let mut end = [0; 5];
    client.read_exact(&mut end)?;
    assert_eq!(end, [0, 0, 0, 1, 3]);
    Ok(())
}

#[test]
fn idle_handler_yields_under_pressure_but_recent_payload_survives() {
    struct Full;
    impl crate::network::Monitor for Full {
        fn uploads_full(&self) -> bool {
            true
        }
    }
    let network = Network {
        monitor: Some(Arc::new(Full)),
        ..Default::default()
    };
    let offers = Offers::default();
    let mut incoming = Incoming::new(&offers, "127.0.0.1:6001".parse().unwrap(), &network);
    incoming.last_payload -= Duration::from_secs(31);
    assert_eq!(
        incoming.under_pressure().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    incoming.metadata_sent(false);
    assert!(incoming.under_pressure().is_err());
    incoming.metadata_sent(true);
    assert!(incoming.under_pressure().unwrap());
    incoming.last_payload -= Duration::from_secs(31);
    incoming.progress();
    assert!(incoming.under_pressure().unwrap());
}

#[test]
fn renewed_v1_interest_gets_a_full_window_on_the_accepted_socket() -> io::Result<()> {
    let mut replies = Returns::default();
    let b = Query::Piece(Block {
        index: 0,
        begin: 0,
        len: 16384,
    });
    let cancelled = Arc::new(AtomicBool::new(false));
    let (_, response) = oneshot::channel();
    replies.active = Some(InFlight {
        submitted: std::time::Instant::now(),
        query: b,
        cancelled: cancelled.clone(),
        response,
    });
    for _ in 1..crate::pex::UPLOAD_REQUESTS {
        replies.enqueue(b, false)?;
    }
    replies.disinterest_v1();
    assert!(cancelled.load(Ordering::Acquire));
    for _ in 0..crate::pex::UPLOAD_REQUESTS {
        replies.enqueue(b, false)?;
    }
    assert_eq!(replies.queue.len(), crate::pex::UPLOAD_REQUESTS);
    Ok(())
}

#[test]
fn metadata_only_return_queue_bounds_pieces_and_proofs_during_pacing() -> io::Result<()> {
    assert_eq!(size_of::<Queued>(), 16);
    let mut replies = Returns::default();
    let b = Block {
        index: 0,
        begin: 0,
        len: 16384,
    };
    assert_eq!(replies.queue.capacity(), 0);
    for _ in 0..super::CONTROL_QUEUE {
        replies.enqueue(Query::Hashes([0; 48]), false)?;
    }
    assert!(replies.enqueue(Query::Hashes([0; 48]), false).is_err());
    for _ in 0..super::CONTROL_QUEUE {
        assert!(matches!(replies.front(), Some(Query::Hashes(_))));
        replies.pop();
    }
    assert_eq!(replies.proofs, 0);
    for _ in 0..super::RETURN_QUEUE {
        replies.enqueue(Query::Piece(b), false)?;
    }
    assert!(replies.enqueue(Query::Piece(b), false).is_err());
    replies.enqueue(Query::Hashes([1; 48]), true)?;
    assert!(matches!(replies.front(), Some(Query::Hashes(_))));
    replies.pop();
    assert!(matches!(replies.front(),Some(Query::Piece(p)) if p==b));
    Ok(())
}

#[test]
fn managed_incoming_waits_for_a_permit_and_releases_it_on_choke() -> io::Result<()> {
    use crate::network::{Monitor, UploadSlots};
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
    };
    use tokio::sync::Semaphore;

    struct Host(UploadSlots, Arc<Semaphore>);
    impl Monitor for Host {
        fn upload_slots(&self) -> Option<&UploadSlots> {
            Some(&self.0)
        }

        fn try_upload(&self) -> Option<Box<dyn Send>> {
            Some(Box::new(self.1.clone().try_acquire_owned().ok()?))
        }
    }

    let host = Arc::new(Host(UploadSlots::default(), Arc::new(Semaphore::new(1))));
    let network = Network {
        monitor: Some(host.clone()),
        ..Network::default()
    };
    let spec = super::V1::new([3; 20], 64, 16384, &[[1; 20]])?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut client = TcpStream::connect(listener.local_addr()?)?;
    client.set_read_timeout(Some(Duration::from_secs(3)))?;
    let (socket, addr) = listener.accept()?;
    let mut hello = codec::Geometry::from(&spec).handshake(Some([42; 20]))?;
    hello[27] = 0;
    client.write_all(&hello)?;
    let mut peer = Connection::accept(socket, &spec, codec::IDLE, &network, None)?;
    client.read_exact(&mut hello)?;
    let offers = Offers::default();
    let mut link = Incoming::new(&offers, addr, &network);
    let competitor = host.try_upload().unwrap();
    assert!(!link.update_slot(&mut peer, true, 0)?);
    assert!(!link.permit_response());
    drop(competitor);
    assert!(link.update_slot(&mut peer, true, 0)?);
    assert!(host.try_upload().is_none());
    assert!(!link.update_slot(&mut peer, false, 42)?);
    assert!(host.try_upload().is_some());
    let mut frames = [0; 10];
    client.read_exact(&mut frames)?;
    assert_eq!(frames, [0, 0, 0, 1, 1, 0, 0, 0, 1, 0]);
    Ok(())
}
