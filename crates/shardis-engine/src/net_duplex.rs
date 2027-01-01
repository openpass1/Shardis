//! Return traffic on a downloading connection. The socket reader and writer
//! must stay runnable even when the host throttles a disk read or an upload.
use super::{Block, Policy, codec, invalid};
use crate::metadata::MetadataRequest;
use crate::network::UploadActivity;
use crate::wire::{PieceLog, hashes, memory::PieceCache};
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, mpsc, oneshot};

// A hint for the final grace period only. It must never serve as a
// remote bitfield or a receipt for an individual block.
#[derive(Clone, Default)]
pub(in crate::wire) struct UploadIdle(Arc<AtomicBool>);

impl UploadIdle {
    pub(in crate::wire) fn drained(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    pub(super) fn reset(&self) {
        self.0.store(false, Ordering::Release);
    }

    async fn after_choke(&self, ready: &mpsc::Sender<Packet>, requests: &Inbox) -> io::Result<()> {
        // Capacity is one. Once the writer takes CHOKE, every preceding
        // PIECE or REJECT has finished writing, including strict cancellations.
        let slot = ready.reserve().await;
        let _slot = slot.map_err(|_| io::ErrorKind::BrokenPipe)?;
        if requests.waiting.lock().unwrap().queue.is_empty() {
            self.0.store(true, Ordering::Release);
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(in crate::wire) struct Duplex {
    pub(in crate::wire) offers: super::Offers,
    pub(super) pieces: PieceLog,
    count: usize,
    pub(in crate::wire) work: mpsc::Sender<Work>,
}

impl Duplex {
    pub(in crate::wire) fn channel(
        pieces: PieceLog,
        count: usize,
        offers: super::Offers,
    ) -> (Self, mpsc::Receiver<Work>) {
        let (work, rx) = mpsc::channel(32);
        (
            Self {
                pieces,
                count,
                offers,
                work,
            },
            rx,
        )
    }

    pub(in crate::wire) fn verified_at(&self, pos: usize) -> Option<u32> {
        self.pieces.verified_at(pos)
    }

    pub(super) fn bitfield(&self) -> Option<Vec<u8>> {
        self.pieces.bitfield(self.count)
    }
}

#[derive(Clone, Copy)]
pub(in crate::wire) enum Query {
    Piece(Block),
    Metadata(MetadataRequest),
    Hashes(hashes::Request),
}

pub(in crate::wire) struct Packet {
    pub(in crate::wire) bytes: Vec<u8>,
    pub(in crate::wire) credit: u32,
}

impl Packet {
    fn control(bytes: Vec<u8>) -> Self {
        Self { bytes, credit: 0 }
    }
}

pub(in crate::wire) type Response = io::Result<(PieceCache, Option<Packet>)>;

pub(in crate::wire) struct Work {
    pub(in crate::wire) detached: Option<tokio_util::sync::CancellationToken>,
    pub(in crate::wire) addr: SocketAddr,
    pub(in crate::wire) query: Query,
    pub(in crate::wire) cache: PieceCache,
    pub(in crate::wire) cancelled: Arc<AtomicBool>,
    pub(in crate::wire) reply: oneshot::Sender<Response>,
}

impl Work {
    pub(in crate::wire) fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
            || self.detached.as_ref().is_some_and(|t| t.is_cancelled())
    }

    // The disk callback needs an exclusive cache lease while observing the
    // socket, feed and cancellation flags without locking the connection.
    pub(in crate::wire) fn read_guard<'a>(
        &'a mut self,
        stop: &'a AtomicBool,
    ) -> (&'a mut PieceCache, impl Fn() -> io::Result<()> + 'a) {
        let check = || {
            if self.reply.is_closed()
                || self.detached.as_ref().is_some_and(|t| t.is_cancelled())
                || self.cancelled.load(Ordering::Acquire)
                || stop.load(Ordering::Acquire)
            {
                return Err(io::ErrorKind::Interrupted.into());
            }
            Ok(())
        };
        (&mut self.cache, check)
    }
}

// A full return queue contains only block coordinates. Keep the 48-byte
// proof requests out of line and allocate a cancellation flag only for
// the single query actually being served. No per-request payload or task.
enum Queued {
    Interest(bool),
    Piece(Block),
    Cancelled(Block),
    Hashes(Box<hashes::Request>),
    Metadata(Box<MetadataRequest>),
}

enum Input {
    Interest(bool),
    Query(Query, Arc<AtomicBool>),
}

#[derive(Default)]
struct Waiting {
    queue: VecDeque<Queued>,
    cancels: super::CancelBudget,
    controls: usize,
    unchoked: bool,
    active: Option<(Block, Weak<AtomicBool>)>,
}

impl Waiting {
    fn cancel(&mut self, b: Block, strict: bool) {
        if let Some((active, flag)) = &self.active
            && *active == b
            && let Some(flag) = flag.upgrade()
            && !flag.swap(true, Ordering::AcqRel)
        {
            return;
        }
        if let Some(i) = self
            .queue
            .iter()
            .position(|q| matches!(q, Queued::Piece(p) if *p == b))
        {
            if strict {
                // BEP 6 and BEP 52 require one terminal response.
                self.queue[i] = Queued::Cancelled(b);
            } else {
                // BEP 3 allows the sender to reuse the slot immediately.
                self.queue.remove(i);
            }
        }
    }

    fn disinterest(&mut self, strict: bool) {
        if let Some((_, flag)) = &self.active
            && let Some(flag) = flag.upgrade()
        {
            flag.store(true, Ordering::Release);
        }
        self.queue.retain_mut(|queued| {
            if let Queued::Piece(b) = *queued {
                if !strict {
                    return false;
                }
                *queued = Queued::Cancelled(b);
            }
            true
        });
    }

    fn pop(&mut self, strict: bool) -> Option<Input> {
        self.active = None;
        Some(match self.queue.pop_front()? {
            Queued::Interest(mut yes) => {
                self.controls -= 1;
                // If v1 interest returned before the paced operation ended,
                // avoid briefly choking a peer with a new window in flight.
                // Each frame still consumed a control slot on admission.
                while !strict && let Some(&Queued::Interest(current)) = self.queue.front() {
                    yes = current;
                    self.queue.pop_front();
                    self.controls -= 1;
                }
                Input::Interest(yes)
            }
            Queued::Metadata(request) => {
                self.controls -= 1;
                Input::Query(Query::Metadata(*request), Arc::new(AtomicBool::new(false)))
            }
            Queued::Hashes(request) => {
                self.controls -= 1;
                Input::Query(Query::Hashes(*request), Arc::new(AtomicBool::new(false)))
            }
            Queued::Piece(b) => {
                let flag = Arc::new(AtomicBool::new(false));
                self.active = Some((b, Arc::downgrade(&flag)));
                Input::Query(Query::Piece(b), flag)
            }
            Queued::Cancelled(b) => Input::Query(Query::Piece(b), Arc::new(AtomicBool::new(true))),
        })
    }
}

// Single producer and single consumer on the same socket task. No lock
// spans an await, a socket write, a policy callback or a disk operation.
pub(super) struct Inbox {
    strict: bool,
    granted: Vec<u32>,
    waiting: Mutex<Waiting>,
    ready: Notify,
}

impl Inbox {
    pub(super) fn for_peer(geometry: &codec::Geometry) -> Self {
        Self {
            granted: geometry.granted.clone(),
            ..Self::new(geometry.requires_replies())
        }
    }

    pub(super) fn new(strict: bool) -> Self {
        Self {
            strict,
            granted: Vec::new(),
            waiting: Mutex::default(),
            ready: Notify::new(),
        }
    }

    pub(super) fn accept(&self, event: &codec::Event<'_>) -> io::Result<bool> {
        let item = match event {
            codec::Event::Interested => Queued::Interest(true),
            codec::Event::NotInterested => Queued::Interest(false),
            codec::Event::Cancel(block) => {
                let mut waiting = self.waiting.lock().unwrap();
                waiting.cancels.cancel()?;
                waiting.cancel(*block, self.strict);
                return Ok(true);
            }
            codec::Event::Request(block) => Queued::Piece(*block),
            codec::Event::HashRequest(request) => Queued::Hashes(Box::new(**request)),
            _ => return Ok(false),
        };
        self.enqueue(item)?;
        Ok(true)
    }

    pub(super) fn metadata(&self, request: MetadataRequest) -> io::Result<()> {
        self.enqueue(Queued::Metadata(Box::new(request)))
    }

    fn enqueue(&self, item: Queued) -> io::Result<()> {
        let mut waiting = self.waiting.lock().unwrap();
        if matches!(item, Queued::Interest(false)) {
            waiting.disinterest(self.strict);
        }
        let limit = if waiting.unchoked {
            super::RETURN_QUEUE
        } else {
            super::CONTROL_QUEUE
        };
        if waiting.queue.len() >= limit {
            return Err(invalid("upload queue full"));
        }
        if matches!(
            item,
            Queued::Interest(_) | Queued::Hashes(_) | Queued::Metadata(_)
        ) {
            if waiting.controls >= super::CONTROL_QUEUE {
                return Err(invalid("upload control queue full"));
            }
            waiting.controls += 1;
        } else {
            waiting.cancels.request();
        }
        super::reserve_control(&mut waiting.queue);
        waiting.queue.push_back(item);
        drop(waiting);
        self.ready.notify_one();
        Ok(())
    }

    fn unchoked(&self, yes: bool) {
        self.waiting.lock().unwrap().unchoked = yes;
    }

    fn rotate(&self) {
        let mut waiting = self.waiting.lock().unwrap();
        waiting.unchoked = false;
        waiting.disinterest(self.strict);
    }

    async fn recv(&self) -> Input {
        loop {
            if let Some(input) = self.waiting.lock().unwrap().pop(self.strict) {
                return input;
            }
            self.ready.notified().await;
        }
    }
}

pub(super) async fn serve(
    policy: &Policy,
    requests: &Inbox,
    ready: mpsc::Sender<Packet>,
) -> io::Result<()> {
    let Some(source) = &policy.duplex else {
        return std::future::pending().await;
    };
    let strict = requests.strict;
    let monitor = policy
        .network
        .monitor
        .as_ref()
        .expect("duplex requires a host");
    let mut cache = monitor.memory_budget().cloned().unwrap_or_default().cache();
    let mut interested = false;
    let mut served = false;
    let mut slot = None;
    let mut ticket: Option<crate::network::Ticket> = None;
    let mut hash_budget = hashes::Budget::default();
    let mut idle = tokio::time::Instant::now();
    let mut retry = idle;
    loop {
        if let Some(receiver) = &policy.selective {
            let announce = receiver.lock().unwrap().next(std::time::Instant::now());
            if let Some(index) = announce {
                send(&ready, Packet::control(codec::have(index))).await?;
            }
        }
        let eligible = ticket.as_mut().is_none_or(|turn| {
            turn.eligible(slot.is_some(), || monitor.seed_uploaded(policy.addr))
        });
        if !eligible && slot.take().is_some() {
            requests.rotate();
            served = false;
            send(&ready, Packet::control(vec![0, 0, 0, 1, 0])).await?;
        }
        if interested && eligible && slot.is_none() && tokio::time::Instant::now() >= retry {
            slot = monitor.try_upload();
            if slot.is_some() {
                requests.unchoked(true);
                idle = tokio::time::Instant::now() + Duration::from_secs(15);
                send(&ready, Packet::control(vec![0, 0, 0, 1, 1])).await?;
            }
        }
        let input = tokio::select! {
            item = requests.recv() => item,
            _ = tokio::time::sleep_until(idle), if slot.is_some() => {
                // Yield an unused slot to a waiting peer even if the
                // current peer keeps repeating INTERESTED.
                drop(slot.take());
                served = false;
                requests.unchoked(false);
                retry = tokio::time::Instant::now() + Duration::from_secs(2);
                send(&ready, Packet::control(vec![0, 0, 0, 1, 0])).await?;
                continue;
            }
            _ = tokio::time::sleep(Duration::from_millis(250)),
                if ticket.is_some() || policy.selective.is_some() || (interested && slot.is_none()) => continue,
        };
        match input {
            Input::Interest(yes) => {
                if yes && !interested {
                    ticket =
                        crate::network::Ticket::new(monitor, monitor.seed_uploaded(policy.addr));
                } else if !yes {
                    ticket = None;
                }
                interested = yes;
                if !yes && slot.take().is_some() {
                    requests.unchoked(false);
                    send(&ready, Packet::control(vec![0, 0, 0, 1, 0])).await?;
                    if std::mem::take(&mut served)
                        && let Some(status) = &policy.upload_idle
                    {
                        status.after_choke(&ready, requests).await?;
                    }
                }
            }
            Input::Query(query, cancelled) => {
                // Proof pacing must never suspend the socket reader.
                if matches!(query, Query::Hashes(_)) {
                    while !hash_budget.allow() {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
                // A negotiated fast allowance cannot bypass selective HAVEs.
                if let Query::Piece(b) = query
                    && policy
                        .selective
                        .as_ref()
                        .is_some_and(|receiver| !receiver.lock().unwrap().allows(b.index))
                {
                    monitor.upload_activity(UploadActivity::Refused);
                    if strict {
                        send(&ready, Packet::control(codec::reject(b))).await?;
                    }
                    continue;
                }
                // BEP 52 hashes may be requested even before INTERESTED.
                let _temporary = match query {
                    Query::Piece(b)
                        if (slot.is_none() && !requests.granted.contains(&b.index))
                            || !source.pieces.contains(b.index)
                            || cancelled.load(Ordering::Acquire) =>
                    {
                        if !cancelled.load(Ordering::Acquire) {
                            monitor.upload_activity(UploadActivity::Refused);
                        }
                        if strict {
                            send(&ready, Packet::control(codec::reject(b))).await?;
                        }
                        continue;
                    }
                    // Allowed Fast is only an exception to CHOKE. It
                    // never bypasses host slot, memory or pacing limits.
                    Query::Piece(b) if slot.is_none() => {
                        let Some(lease) = monitor.try_upload() else {
                            monitor.upload_activity(UploadActivity::Refused);
                            send(&ready, Packet::control(codec::reject(b))).await?;
                            continue;
                        };
                        Some(lease)
                    }
                    Query::Metadata(_) if slot.is_none() => {
                        // Metadata requests are independent of file interest.
                        // A saturated seed must not create an extra sender.
                        let Some(lease) = monitor.try_upload() else {
                            continue;
                        };
                        Some(lease)
                    }
                    Query::Hashes(req) if slot.is_none() => {
                        let Some(lease) = monitor.try_upload() else {
                            send(&ready, Packet::control(hashes::reject(&req))).await?;
                            continue;
                        };
                        Some(lease)
                    }
                    _ => None,
                };
                // Exactly one outstanding job per socket. Dropping this
                // future cancels even a worker waiting for host credit.
                let (reply, mut result) = oneshot::channel();
                source
                    .work
                    .send(Work {
                        detached: None,
                        addr: policy.addr,
                        query,
                        cache,
                        cancelled: cancelled.clone(),
                        reply,
                    })
                    .await
                    .map_err(|_| io::ErrorKind::BrokenPipe)?;
                let (returned, response) = loop {
                    tokio::select! {
                        response = &mut result => {
                            break response.map_err(|_| io::ErrorKind::BrokenPipe)??;
                        }
                        _ = tokio::time::sleep(Duration::from_millis(250)),
                            if ticket.is_some() && slot.is_some() && matches!(query, Query::Piece(_)) => {
                            if !ticket.as_mut().unwrap().eligible(true, || monitor.seed_uploaded(policy.addr)) {
                                // A quota wait can outlast the entire review period.
                                // Revoke the active range and settle its receipt below.
                                requests.rotate();
                                drop(slot.take());
                                served = false;
                                send(&ready, Packet::control(vec![0, 0, 0, 1, 0])).await?;
                            }
                        }
                    }
                };
                cache = returned;
                if let Query::Piece(b) = query
                    && cancelled.load(Ordering::Acquire)
                {
                    if strict {
                        send(&ready, Packet::control(codec::reject(b))).await?;
                    }
                } else if let Some(packet) = response {
                    if packet.credit > 0 {
                        served = true;
                        idle = tokio::time::Instant::now() + Duration::from_secs(15);
                    }
                    send(&ready, packet).await?;
                }
            }
        }
    }
}

async fn send(tx: &mpsc::Sender<Packet>, packet: Packet) -> io::Result<()> {
    tx.send(packet)
        .await
        .map_err(|_| io::ErrorKind::BrokenPipe.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pex::UPLOAD_REQUESTS;

    #[tokio::test]
    async fn final_upload_waits_for_prior_writes_and_respects_renewed_interest() -> io::Result<()> {
        let idle = UploadIdle::default();
        let inbox = Inbox::new(true);
        let (ready, mut replies) = mpsc::channel(1);
        send(&ready, Packet::control(vec![0, 0, 0, 1, 0])).await?;
        let settle = idle.after_choke(&ready, &inbox);
        let (done, ()) = tokio::join!(settle, async {
            assert!(!idle.drained());
            assert!(replies.recv().await.is_some());
        });
        done?;
        assert!(idle.drained());
        idle.reset();
        inbox.accept(&codec::Event::Interested)?;
        idle.after_choke(&ready, &inbox).await?;
        assert!(!idle.drained());
        Ok(())
    }

    fn block(index: u32) -> Block {
        Block {
            index,
            begin: 0,
            len: 16384,
        }
    }

    #[tokio::test]
    async fn cancellation_matches_one_duplicate_and_keeps_v2_receipts() -> io::Result<()> {
        let inbox = Inbox::new(true);
        for _ in 0..4 {
            inbox.accept(&codec::Event::Request(block(0)))?;
        }
        // A completed copy no longer owns a flag.
        drop(inbox.recv().await);
        let Input::Query(_, active) = inbox.recv().await else {
            panic!()
        };
        for _ in 0..2 {
            inbox.accept(&codec::Event::Cancel(block(0)))?;
        }
        assert!(active.load(Ordering::Acquire));
        for cancelled in [true, false] {
            let Input::Query(Query::Piece(b), flag) = inbox.recv().await else {
                panic!()
            };
            assert_eq!(b, block(0));
            assert_eq!(flag.load(Ordering::Acquire), cancelled);
        }
        assert!(inbox.waiting.lock().unwrap().queue.is_empty());
        Ok(())
    }

    #[test]
    fn v1_freed_slots_can_be_reused_during_a_paced_upload() -> io::Result<()> {
        let inbox = Inbox::new(false);
        inbox.unchoked(true);
        let full = UPLOAD_REQUESTS as u32;
        for i in 0..full {
            inbox.accept(&codec::Event::Request(block(i)))?;
        }
        // Keep the first response blocked while cancelling and replacing
        // every other range. The active slot must survive.
        let Some(Input::Query(_, active)) = inbox.waiting.lock().unwrap().pop(false) else {
            panic!()
        };
        for i in 1..full {
            inbox.accept(&codec::Event::Cancel(block(i)))?;
            inbox.accept(&codec::Event::Request(block(i + full)))?;
        }
        assert!(!active.load(Ordering::Acquire));
        inbox.accept(&codec::Event::NotInterested)?;
        assert!(active.load(Ordering::Acquire));
        inbox.accept(&codec::Event::Interested)?;
        for i in 0..full {
            inbox.accept(&codec::Event::Request(block(i)))?;
        }
        let mut waiting = inbox.waiting.lock().unwrap();
        assert!(matches!(waiting.pop(false), Some(Input::Interest(true))));
        assert_eq!(waiting.controls, 0);
        for i in 0..full {
            let Some(Input::Query(Query::Piece(b), flag)) = waiting.pop(false) else {
                panic!()
            };
            assert_eq!(b, block(i));
            assert!(!flag.load(Ordering::Acquire));
        }
        assert!(waiting.queue.is_empty());
        Ok(())
    }

    #[test]
    fn full_window_is_lazy_and_cannot_be_filled_with_proofs_or_choked_requests() -> io::Result<()> {
        // A coordinate and a discriminant, no 16 KiB block or 48-byte proof.
        assert_eq!(size_of::<Queued>(), 16);
        let inbox = Inbox::new(true);
        assert_eq!(inbox.waiting.lock().unwrap().queue.capacity(), 0);
        inbox.unchoked(true);
        for index in 0..UPLOAD_REQUESTS {
            inbox.accept(&codec::Event::Request(block(index as u32)))?;
        }
        let proof = codec::Event::HashRequest(&[0; 48]);
        for _ in 0..64 {
            inbox.accept(&proof)?;
        }
        assert!(inbox.accept(&proof).is_err());
        let inbox = Inbox::new(true);
        inbox.unchoked(true);
        for _ in 0..super::super::CONTROL_QUEUE {
            inbox.accept(&proof)?;
        }
        assert!(inbox.accept(&codec::Event::Interested).is_err());
        inbox.accept(&codec::Event::Request(block(0)))?;
        inbox.unchoked(false);
        assert!(inbox.accept(&codec::Event::Request(block(1))).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn disinterest_cancels_the_active_and_all_earlier_queued_requests() -> io::Result<()> {
        let inbox = Inbox::new(true);
        for index in 0..2 {
            inbox.accept(&codec::Event::Request(block(index)))?;
        }
        let Input::Query(_, flag) = inbox.recv().await else {
            panic!()
        };
        inbox.accept(&codec::Event::NotInterested)?;
        assert!(flag.load(Ordering::Acquire));
        inbox.accept(&codec::Event::Request(block(2)))?;
        let Input::Query(_, flag) = inbox.recv().await else {
            panic!()
        };
        assert!(flag.load(Ordering::Acquire));
        assert!(matches!(inbox.recv().await, Input::Interest(false)));
        let Input::Query(_, flag) = inbox.recv().await else {
            panic!()
        };
        assert!(!flag.load(Ordering::Acquire));
        Ok(())
    }
}
