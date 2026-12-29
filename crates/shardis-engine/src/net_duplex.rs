//! Return traffic on a downloading connection. The socket reader and writer
//! must stay runnable even when the host throttles a disk read or an upload.
use super::{Block, Policy, codec, invalid};
use crate::wire::{PieceLog, hashes, memory::PieceCache};
use std::{
    io,
    net::SocketAddr,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone)]
pub(in crate::wire) struct Duplex {
    pub(in crate::wire) offers: super::Offers,
    pieces: PieceLog,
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

pub(super) enum Input {
    Interest(bool),
    Query(Query, Arc<AtomicBool>),
}

pub(super) struct Inbox {
    tx: mpsc::Sender<Input>,
    pending: Vec<(Block, Weak<AtomicBool>)>,
}

impl Inbox {
    pub(super) fn channel() -> (Self, mpsc::Receiver<Input>) {
        // An entire advertised request window may arrive while the
        // first response is paced. Leave room for proof and control frames.
        let (tx, rx) = mpsc::channel(crate::picker::MAX_REQUESTS + 64);
        (
            Self {
                tx,
                pending: Vec::new(),
            },
            rx,
        )
    }

    pub(super) fn accept(&mut self, event: &codec::Event<'_>) -> io::Result<bool> {
        let input = match event {
            codec::Event::Interested => Input::Interest(true),
            codec::Event::NotInterested => {
                for (_, pending) in self.pending.drain(..) {
                    if let Some(flag) = pending.upgrade() {
                        flag.store(true, Ordering::Release);
                    }
                }
                Input::Interest(false)
            }
            codec::Event::Cancel(block) => {
                if let Some((i, flag)) =
                    self.pending.iter().enumerate().find_map(|(i, (b, weak))| {
                        (b == block)
                            .then(|| weak.upgrade().map(|flag| (i, flag)))
                            .flatten()
                    })
                {
                    self.pending.remove(i);
                    flag.store(true, Ordering::Release);
                }
                return Ok(true);
            }
            codec::Event::Request(block) => {
                self.pending.retain(|(_, flag)| flag.strong_count() > 0);
                let flag = Arc::new(AtomicBool::new(false));
                self.pending.push((*block, Arc::downgrade(&flag)));
                Input::Query(Query::Piece(*block), flag)
            }
            codec::Event::HashRequest(request) => {
                Input::Query(Query::Hashes(**request), Arc::new(AtomicBool::new(false)))
            }
            _ => return Ok(false),
        };
        self.tx
            .try_send(input)
            .map_err(|_| invalid("upload queue full"))?;
        Ok(true)
    }
}

pub(super) async fn serve(
    policy: &Policy,
    v2: bool,
    mut requests: mpsc::Receiver<Input>,
    ready: mpsc::Sender<Packet>,
) -> io::Result<()> {
    let Some(source) = &policy.duplex else {
        return std::future::pending().await;
    };
    let monitor = policy
        .network
        .monitor
        .as_ref()
        .expect("duplex requires a host");
    let mut cache = monitor.memory_budget().cloned().unwrap_or_default().cache();
    let mut interested = false;
    let mut slot = None;
    let mut hash_budget = hashes::Budget::default();
    let mut idle = tokio::time::Instant::now();
    let mut retry = idle;
    loop {
        if interested && slot.is_none() && tokio::time::Instant::now() >= retry {
            slot = monitor.try_upload();
            if slot.is_some() {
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
                retry = tokio::time::Instant::now() + Duration::from_secs(2);
                send(&ready, Packet::control(vec![0, 0, 0, 1, 0])).await?;
                continue;
            }
            _ = tokio::time::sleep(Duration::from_millis(250)), if interested && slot.is_none() => continue,
        };
        match input {
            None => return Ok(()),
            Some(Input::Interest(yes)) => {
                interested = yes;
                if !yes && slot.take().is_some() {
                    send(&ready, Packet::control(vec![0, 0, 0, 1, 0])).await?;
                }
            }
            Some(Input::Query(query, cancelled)) => {
                // Proof pacing must never suspend the socket reader.
                if matches!(query, Query::Hashes(_)) {
                    while !hash_budget.allow() {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
                // BEP 52 hashes may be requested even before INTERESTED.
                let _temporary = match query {
                    Query::Piece(b)
                        if slot.is_none()
                            || !source.pieces.contains(b.index)
                            || cancelled.load(Ordering::Acquire) =>
                    {
                        if v2 {
                            send(&ready, Packet::control(codec::reject(b))).await?;
                        }
                        continue;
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
                let (reply, result) = oneshot::channel();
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
                let (returned, response) =
                    result.await.map_err(|_| io::ErrorKind::BrokenPipe)??;
                cache = returned;
                if let Query::Piece(b) = query
                    && cancelled.load(Ordering::Acquire)
                {
                    if v2 {
                        send(&ready, Packet::control(codec::reject(b))).await?;
                    }
                } else if let Some(packet) = response {
                    if packet.credit > 0 {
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

#[test]
fn cancel_finds_a_live_duplicate_after_the_first_reply() {
    let (mut inbox, mut rx) = Inbox::channel();
    let b = Block {
        index: 0,
        begin: 0,
        len: 16384,
    };
    for _ in 0..2 {
        assert!(inbox.accept(&codec::Event::Request(b)).unwrap());
    }
    drop(rx.try_recv().unwrap());
    assert!(inbox.accept(&codec::Event::Cancel(b)).unwrap());
    let Input::Query(_, flag) = rx.try_recv().unwrap() else {
        panic!()
    };
    assert!(flag.load(Ordering::Acquire));
}

#[test]
fn full_request_window_and_control_frames_fit_during_pacing() -> io::Result<()> {
    let (mut inbox, _rx) = Inbox::channel();
    inbox.accept(&codec::Event::Interested)?;
    for index in 0..crate::picker::MAX_REQUESTS as u32 {
        inbox.accept(&codec::Event::Request(Block {
            index,
            begin: 0,
            len: 16384,
        }))?;
    }
    for _ in 0..8 {
        inbox.accept(&codec::Event::HashRequest(&[0; 48]))?;
    }
    inbox.accept(&codec::Event::NotInterested)?;
    Ok(())
}
