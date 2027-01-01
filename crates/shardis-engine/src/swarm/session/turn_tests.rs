use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use super::{Command, Instant, Peer, Picker, Session, SwarmStats, mpsc};
use crate::{
    network::{Monitor, RequestQueue, Turn},
    pieces::{BLOCK_SIZE, Block, Piece},
};

// Each grant allows just one selection per pass.
#[derive(Default)]
struct Gate {
    queue: RequestQueue,
    available: AtomicBool,
}

impl Monitor for Gate {
    fn request_schedule(&self) -> Option<(&RequestQueue, Instant)> {
        let mut deadline = Instant::now();
        if !self.available.load(Ordering::Relaxed) {
            deadline += std::time::Duration::from_secs(60);
        }
        Some((&self.queue, deadline))
    }

    fn try_reserve_request(&self, bytes: u32) -> bool {
        assert_eq!(bytes, BLOCK_SIZE);
        self.available.swap(false, Ordering::Relaxed)
    }
}

struct Pair<'a> {
    session: Session<'a>,
    wires: [mpsc::Receiver<Command>; 2],
    gate: Arc<Gate>,
    turn: Turn,
}

impl<'a> Pair<'a> {
    fn new(have: &'a mut [bool; 1], stats: &'a mut SwarmStats) -> Self {
        Self::with_blocks(have, stats, 4)
    }

    fn with_blocks(have: &'a mut [bool], stats: &'a mut SwarmStats, blocks: u32) -> Self {
        let len = blocks * BLOCK_SIZE;
        let map = vec![true; have.len()];
        stats.selected_bytes = u64::from(len) * map.len() as u64;
        let picker = Picker::new(
            (0..map.len() as u32)
                .map(|i| Some(Piece::new(1, i, len, len).unwrap()))
                .collect(),
        );
        let mut session = Session::new(picker, have, stats);
        let gate = Arc::new(Gate::default());
        session.network.monitor = Some(gate.clone());
        let wires = std::array::from_fn(|id| {
            let (commands, rx) = mpsc::channel(super::BASE_REQUESTS);
            session.peers.push(Peer {
                incoming: false,
                useful: false,
                token: id,
                protocol: Default::default(),
                commands,
                task: tokio::spawn(async {}),
                have: map.clone(),
                wanted: map.len(),
                interested: true,
                missed_have: None,
                upload_idle: None,
                unchoked: true,
                refusals: 0,
                retry_after: 0,
                redial: None,
                closed: false,
                connected: true,
            });
            session.picker.update(id, &map);
            session.picker.unchoke(id);
            rx
        });
        Self {
            session,
            wires,
            gate,
            turn: Turn::default(),
        }
    }

    fn grant(&mut self, now: u64, expected_peer: usize) -> Block {
        self.gate.available.store(true, Ordering::Relaxed);
        self.session.assign(now, 1_000, &mut self.turn);
        let Ok(Command::Request(block)) = self.wires[expected_peer].try_recv() else {
            panic!("peer {expected_peer} lost its turn");
        };
        assert!(self.wires.iter().all(|rx| rx.is_empty()));
        block
    }

    fn choke(&mut self, id: usize) {
        self.session.choke(id);
    }
}

#[tokio::test]
async fn legacy_hybrid_reserves_the_full_wire_block_for_a_short_file() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 1);
    let mut picker = Picker::new(vec![Some(Piece::new(1, 0, 3, 3).unwrap())]);
    picker.update(0, &[true]);
    picker.unchoke(0);
    pair.session.picker = picker;
    pair.session.peers[0].protocol = super::Protocol::HybridV1 {
        last: 0,
        last_size: BLOCK_SIZE,
    };
    // Gate::try_reserve_request asserts a 16 KiB charge, but only three
    // bytes can reach the picker and the host.
    assert_eq!(pair.grant(0, 0).len, 3);
}

#[tokio::test]
async fn reject_returns_only_its_block_and_another_source_can_request_it_immediately() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 2);
    pair.choke(1);
    let first = pair.grant(0, 0);
    let neighbor = pair.grant(1, 0);
    pair.session.peers[1].unchoked = true;
    pair.session.picker.unchoke(1);
    pair.session.rejected(0, first, 2);
    pair.session.rejected(0, first, 3);
    assert_eq!(pair.session.peers[0].refusals, 1);
    assert_eq!(pair.grant(4, 1), first);
    assert!(pair.session.picker.accept(0, neighbor).is_some());
    assert!(pair.session.picker.accept(1, first).is_some());
}

#[tokio::test]
async fn repeated_rejects_do_not_spin_or_discard_other_reservations_in_a_burst() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    pair.choke(1);
    pair.session.network.monitor = None;
    for now in [0, 250, 500] {
        pair.session.assign(now, 1_000, &mut pair.turn);
        for remaining in (0..4).rev() {
            let Ok(Command::Request(block)) = pair.wires[0].try_recv() else {
                panic!("expected request");
            };
            pair.session.rejected(0, block, now);
            assert_eq!(pair.session.picker.in_flight(0), remaining);
            pair.session.assign(now + 1, 1_000, &mut pair.turn);
            assert_eq!(pair.wires[0].len(), remaining);
        }
    }
    assert!(pair.session.peers[0].closed);
    assert!(!pair.session.picker.has_requests());
}

#[tokio::test]
async fn v2_choke_then_reject_counts_once_and_cannot_trigger_a_retry_loop() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 1);
    pair.choke(1);
    pair.session.picker.require_replies(0);
    for now in [1, 2] {
        let block = pair.grant(now, 0);
        pair.choke(0);
        pair.session.peers[0].unchoked = true;
        pair.session.picker.unchoke(0);
        pair.session.rejected(0, block, now);
        assert_eq!(pair.session.peers[0].refusals, now as u8);
    }
    pair.gate.available.store(true, Ordering::Relaxed);
    pair.session.assign(3, 1_000, &mut pair.turn);
    assert!(pair.wires[0].is_empty());
    pair.grant(2 + super::REJECT_DELAY_MS, 0);
}

#[tokio::test]
async fn decline_sends_the_exact_range_or_closes_only_the_overloaded_peer() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let block = Block {
        index: 0,
        begin: BLOCK_SIZE,
        len: 7,
    };
    pair.session.decline(0, Command::Reject(block));
    assert!(matches!(pair.wires[0].try_recv(), Ok(Command::Reject(b)) if b == block));
    for _ in 0..super::BASE_REQUESTS {
        pair.session.decline(0, Command::Reject(block));
    }
    assert!(!pair.session.peers[0].closed);
    pair.session.decline(0, Command::Reject(block));
    assert!(pair.session.peers[0].closed);
    assert!(!pair.session.peers[1].closed);
}

#[tokio::test]
async fn full_command_queue_retries_interest_and_only_confirmed_log_entries() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let mut peer = pair.session.peers.remove(0);
    let (tx, mut rx) = mpsc::channel(1);
    peer.commands = tx;
    let pieces = crate::wire::PieceLog::default();
    for index in [2, 0, 1] {
        pieces.push(index);
    }
    let (log, _requests) = super::net::Duplex::channel(pieces, 3, Default::default());
    peer.commands.try_send(Command::Have(2)).unwrap();
    peer.missed_have = Some(1);
    peer.have = vec![false; 3];
    peer.wanted = 0;
    peer.unchoked = false;
    peer.sync_interest();
    peer.catch_up(&log, 2);
    assert!(peer.interested);
    assert_eq!(peer.missed_have, Some(1));
    assert!(matches!(rx.try_recv(), Ok(Command::Have(2))));
    peer.sync_interest();
    assert!(matches!(rx.try_recv(), Ok(Command::Interest(false))));
    peer.sync_interest();
    peer.catch_up(&log, 2);
    assert!(matches!(rx.try_recv(), Ok(Command::Have(0))));
    peer.catch_up(&log, 2);
    assert!(rx.is_empty(), "the disk log may be ahead of the scheduler");
    peer.wanted = 1;
    peer.sync_interest();
    assert!(matches!(rx.try_recv(), Ok(Command::Interest(true))));
}

#[tokio::test]
async fn only_confirmed_pieces_skip_have_and_interest_still_changes() {
    let mut have = [false; 2];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 1);
    let peers = &mut pair.session.peers;
    for p in peers.iter_mut() {
        p.upload_idle = Some(Default::default());
    }
    peers[1].have[1] = false;
    peers[1].wanted = 1;
    for p in peers.iter_mut() {
        p.verified(0, 0, true);
        p.verified(1, 1, true);
        assert_eq!(p.wanted, 0);
        assert!(!p.interested);
        assert_eq!(p.missed_have, None);
    }
    for rx in &mut pair.wires {
        assert!(matches!(rx.try_recv(), Ok(Command::Interest(false))));
    }
    assert!(peers[0].upload_idle.is_some());
    assert!(peers[1].upload_idle.is_none());
    assert!(pair.wires[0].is_empty());
    assert!(matches!(pair.wires[1].try_recv(), Ok(Command::Have(1))));
    assert!(pair.wires[1].is_empty());

    // Reusing a slot must not reuse a seed's old map or its catch-up cursor.
    let (send, mut rx) = mpsc::channel(2);
    peers[0] = Peer::new(super::super::MAX_PEERS, send, tokio::spawn(async {}), false);
    peers[0].verified(0, 0, true);
    peers[0].verified(1, 1, true);
    assert!(matches!(rx.try_recv(), Ok(Command::Have(0))));
    assert!(matches!(rx.try_recv(), Ok(Command::Have(1))));
}

#[tokio::test]
async fn catch_up_rechecks_remote_have_without_losing_the_tail() {
    let (send, mut rx) = mpsc::channel(1);
    let mut peer = Peer::new(0, send, tokio::spawn(async {}), false);
    let pieces = crate::wire::PieceLog::default();
    peer.commands.try_send(Command::Interest(true)).unwrap();
    for index in 0..6 {
        pieces.push(index);
        peer.verified(index, index as usize, true);
    }
    assert_eq!(peer.missed_have, Some(0));
    let (log, _requests) = super::net::Duplex::channel(pieces, 6, Default::default());
    peer.have = vec![true, true, true, true, false, false];
    peer.catch_up(&log, 6);
    assert_eq!(peer.missed_have, Some(4));
    peer.catch_up(&log, 6);
    assert_eq!(peer.missed_have, Some(4));
    assert!(matches!(rx.try_recv(), Ok(Command::Interest(true))));
    peer.catch_up(&log, 6);
    assert!(matches!(rx.try_recv(), Ok(Command::Have(4))));
    assert_eq!(peer.missed_have, Some(5));
    peer.have[5] = true;
    peer.catch_up(&log, 6);
    assert_eq!(peer.missed_have, None);
    assert!(rx.is_empty());
}

#[tokio::test]
async fn a_retired_connection_cannot_close_a_reused_slot_or_answer_its_requests() {
    struct Fault(std::net::SocketAddr);
    impl Monitor for Fault {
        fn corrupt(&self, addr: std::net::SocketAddr) {
            assert_eq!(addr, self.0);
        }
    }
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let old = "127.0.0.1:2000".parse().unwrap();
    let new = "127.0.0.1:3000".parse().unwrap();
    let s = &mut pair.session;
    s.network.monitor = Some(Arc::new(Fault(old)));
    s.stats.addresses = vec![old, "127.0.0.1:2001".parse().unwrap()];
    s.contributed(0, 0);
    s.peers[0].token += super::super::MAX_PEERS;
    s.stats.addresses[0] = new;
    let next = s.picker.next(0, 0, 1000).unwrap();
    assert_eq!(
        s.live_slot(0),
        None,
        "ignore even a queued PIECE for the same range"
    );
    let Some(super::Origin::Single(token, source)) = s.contributors.remove(&0) else {
        panic!("sole contributor lost");
    };
    s.corrupt(token, source);
    assert_eq!(s.live_slot(super::super::MAX_PEERS), Some(0));
    assert!(s.picker.accept(0, next).is_some());
}

#[tokio::test]
async fn late_pex_spares_cannot_reopen_retired_deferred_or_denied_addresses() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let meta = super::V1::new([1; 20], 1, BLOCK_SIZE, &[[1; 20]]).unwrap();
    let s = &mut pair.session;
    s.network.pex = true;
    let local = |port| std::net::SocketAddr::from(([127, 0, 0, 1], port));
    s.stats.addresses = vec![local(101)];
    s.deferred = Some(super::Deferred {
        started: Instant::now(),
        delay: std::time::Duration::from_secs(30),
        addresses: vec![local(102)],
    });
    s.recent.push_back((Instant::now(), local(103)));
    s.spare_pex = vec![
        local(101),
        local(102),
        local(103),
        local(0),
        local(104),
        local(104),
        local(105),
        local(106),
    ];
    assert_eq!(
        s.replacement_batch(&meta, 2),
        (vec![local(104), local(105)], 2, None)
    );
    assert!(s.spare_pex.is_empty());
}

fn answer(pair: &mut Pair<'_>, block: Block, now: u64) {
    let picker = &mut pair.session.picker;
    let (ticket, cancel) = picker.accept_at(0, block, Some(now)).unwrap();
    assert_eq!(cancel, None);
    let piece = picker.piece_mut(block.index);
    if let Some(check) = piece.written(ticket) {
        assert!(piece.checked(check, true));
    }
}

#[tokio::test]
async fn request_turnaround_includes_local_queues_on_both_sides_of_tcp() -> std::io::Result<()> {
    use super::{Event, Network, Queue, V1, net};
    use crate::wire::codec;
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        time::{sleep, timeout},
    };

    timeout(Duration::from_secs(10), async {
        for (out_ms, in_ms) in [(0, 0), (100, 0), (0, 150), (100, 150)] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let meta = V1::new([3; 20], u64::from(BLOCK_SIZE), BLOCK_SIZE, &[[1; 20]])?;
            let (events, mut incoming) = mpsc::channel(1);
            let (send, task) = net::spawn(0, addr, &meta, events, &Network::default());
            let (mut peer, _) = listener.accept().await?;
            peer.set_nodelay(true)?;
            let mut hello = [0; 68];
            peer.read_exact(&mut hello).await?;
            hello[20..28].fill(0);
            hello[48..].fill(7);
            peer.write_all(&hello).await?;
            let mut interest = [0; 5];
            peer.read_exact(&mut interest).await?;
            assert_eq!(&interest, codec::INTERESTED);
            let connected = incoming.recv().await;
            assert!(matches!(connected, Some((0, Event::Connected(_)))));
            peer.write_all(&[0, 0, 0, 2, 5, 128, 0, 0, 0, 1, 1]).await?;
            let map = incoming.recv().await;
            assert!(matches!(map, Some((0, Event::Bitfield(bits))) if bits == [true]));
            assert!(matches!(incoming.recv().await, Some((0, Event::Unchoke))));

            let mut have = [false];
            let mut stats = SwarmStats::default();
            let mut pair = Pair::with_blocks(&mut have, &mut stats, 1);
            pair.choke(1);
            pair.session.network.monitor = None;
            pair.session.stats.addresses = vec![addr];
            pair.session.stats.by_peer = vec![0];
            pair.session.picker.request_limit(0, 1);

            // Hold the real scheduler command, then pass it to the writer.
            // Independently hold the complete block in the network mailbox.
            let start = Instant::now();
            let elapsed = || start.elapsed().as_millis() as u64;
            pair.session.assign(0, 5_000, &mut pair.turn);
            assert_eq!(pair.wires[0].len(), 1);
            if out_ms != 0 {
                sleep(Duration::from_millis(out_ms)).await;
            }
            let Ok(Command::Request(block)) = pair.wires[0].try_recv() else {
                panic!("missing request");
            };
            send.try_send(Command::Request(block)).unwrap();
            let mut request = [0; codec::REQUEST_SIZE];
            peer.read_exact(&mut request).await?;
            let on_wire = elapsed();
            assert_eq!(request, codec::request(block));
            sleep(Duration::from_millis(20)).await;
            let data = vec![27; BLOCK_SIZE as usize];
            peer.write_all(&codec::piece(block, &data)).await?;
            while incoming.is_empty() {
                assert!(!incoming.is_closed());
                tokio::task::yield_now().await;
            }
            let arrived = elapsed();
            if in_ms != 0 {
                sleep(Duration::from_millis(in_ms)).await;
            }
            let (id, event) = incoming.try_recv().unwrap();
            let now = elapsed();
            assert!(matches!(&event, Event::Block(b, p) if *b == block && p.as_slice() == data));
            Queue::with_test_worker(|queue| {
                pair.session.receive(id, event, queue, now).unwrap();
                assert_eq!(queue.pending(), 1);
            });
            let sample = pair.session.picker.totals();
            assert_eq!(sample.full_replies, 1);
            assert_eq!(sample.reply_time_ms, now);
            assert_eq!(sample.buffer_waits, 0);
            println!(
                "turnaround hold_out={out_ms} hold_in={in_ms} before_ms={on_wire} peer_ms={} after_ms={} total_ms={now}",
                arrived - on_wire,
                now - arrived
            );
            incoming.close();
            task.await?;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn request_refills_respect_reqq_without_waiting_for_a_full_batch() {
    use crate::picker::WINDOW;

    // Model one sender at 1 Gbit/s (one bit per ns) and 100 ms RTT. Only
    // change when we call assign. Both runs use the real adaptive window.
    const MS: u64 = 1_000_000;
    const RTT: u64 = 100 * MS;
    for reqq in [1, 3, 7, 8, 15, 16, 17, 64] {
        for half in [false, true] {
            let mut have = [false];
            let mut stats = SwarmStats::default();
            let mut pair = Pair::with_blocks(&mut have, &mut stats, 256);
            pair.choke(1);
            pair.session.network.monitor = None;
            pair.session.picker.request_limit(0, reqq);
            let mut pending = std::collections::VecDeque::new();
            let (mut now, mut idle) = (0, 0);
            let (mut filled, mut calls, mut after_start) = (0, 0, 0);
            for received in 0..64 {
                // The comparison threshold follows the last filled
                // window as the peer earns more requests.
                if !half || pending.len() <= filled / 2 {
                    let before = pending.len();
                    pair.session.assign(now / MS, 25_000, &mut pair.turn);
                    calls += 1;
                    while let Ok(command) = pair.wires[0].try_recv() {
                        let Command::Request(block) = command else {
                            panic!("unexpected control frame");
                        };
                        pending.push_back((block, now + RTT));
                    }
                    filled = pending.len();
                    assert!(filled > before && filled <= reqq);
                    if received == 0 {
                        assert_eq!(filled, WINDOW.min(reqq));
                    }
                }
                assert_eq!(pair.session.picker.in_flight(0), pending.len());
                if received == WINDOW {
                    after_start = pending.len();
                }
                let (block, ready) = pending.pop_front().unwrap();
                // Only count gaps between replies, excluding startup.
                if received != 0 {
                    idle += ready.saturating_sub(now);
                }
                now = now.max(ready) + u64::from(block.len) * 8;
                answer(&mut pair, block, now / MS);
            }
            assert_eq!(pair.session.picker.totals().full_replies, 64);
            let peak = pair.session.stats.peak_requests;
            assert!(peak >= reqq.min(WINDOW + 1) && peak <= reqq);
            eprintln!(
                "reqq={reqq} half={half} calls={calls} at8={after_start} peak={peak} idle_us={}",
                idle / 1_000
            );
        }
    }
}

#[tokio::test]
async fn choke_prevents_a_blocked_refill_until_unchoke_and_the_last_v2_reply() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 16);
    pair.choke(1);
    pair.session.network.monitor = None;
    pair.session.peers[0].protocol = super::Protocol::V2;
    pair.session.picker.require_replies(0);
    pair.session.picker.request_limit(0, 3);
    let (commands, mut wire) = mpsc::channel(1);
    pair.session.peers[0].commands = commands.clone();
    let mut issued = Vec::new();
    for count in 1..=3 {
        pair.session.assign(0, 1_000, &mut pair.turn);
        assert_eq!(pair.session.picker.in_flight(0), count);
        let Ok(Command::Request(block)) = wire.try_recv() else {
            panic!("a single open command slot must suffice");
        };
        issued.push(block);
    }

    // The first reply drains to the reduced limit. The second frees room
    // in the window, but the writer still has no space for a new command.
    pair.session.picker.request_limit(0, 2);
    answer(&mut pair, issued[0], 100);
    pair.session.assign(100, 1_000, &mut pair.turn);
    assert!(wire.is_empty());
    let held = commands.try_reserve().unwrap();
    answer(&mut pair, issued[1], 100);
    pair.session.assign(100, 1_000, &mut pair.turn);
    assert_eq!(pair.session.picker.in_flight(0), 1);
    pair.choke(0);
    drop(held);

    let s = &mut pair.session;
    s.assign(101, 1_000, &mut pair.turn);
    assert!(wire.is_empty() && !s.picker.has_requests());
    s.peers[0].unchoked = true;
    s.picker.unchoke(0);
    s.assign(102, 1_000, &mut pair.turn);
    assert!(wire.is_empty());
    s.rejected(0, issued[2], 103);
    s.assign(103, 1_000, &mut pair.turn);
    assert!(matches!(wire.try_recv(), Ok(Command::Request(b)) if b == issued[2]));
    s.assign(103, 1_000, &mut pair.turn);
    assert!(matches!(wire.try_recv(), Ok(Command::Request(b)) if !issued.contains(&b)));
    s.assign(103, 1_000, &mut pair.turn);
    assert!(wire.is_empty());
    assert_eq!(s.picker.in_flight(0), 2);
}

#[tokio::test]
async fn two_fast_peers_share_the_same_bounded_request_budget() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 256);
    pair.session.network.monitor = None;
    for (round, total) in [16, 32, 64, 128].into_iter().enumerate() {
        let now = round as u64 * 60;
        pair.session.assign(now, 1_000, &mut pair.turn);
        assert_eq!(
            pair.wires.iter().map(mpsc::Receiver::len).sum::<usize>(),
            total
        );
        for (id, wire) in pair.wires.iter_mut().enumerate() {
            assert_eq!(wire.len(), total / 2);
            while let Ok(Command::Request(block)) = wire.try_recv() {
                let (ticket, cancel) = pair
                    .session
                    .picker
                    .accept_at(id, block, Some(now + 60))
                    .unwrap();
                assert!(cancel.is_none());
                assert!(pair.session.picker.piece_mut(0).written(ticket).is_none());
            }
        }
    }
}

#[tokio::test]
async fn denied_request_keeps_the_next_peer_in_rotation() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    for (i, peer) in [0, 1, 0, 1].into_iter().enumerate() {
        let block = pair.grant(i as u64, peer);
        assert_eq!(block.begin, i as u32 * BLOCK_SIZE);
    }
    assert_eq!(pair.session.picker.in_flight(0), 2);
    assert_eq!(pair.session.picker.in_flight(1), 2);
    assert!(!pair.turn.waiting());
}

#[tokio::test]
async fn choke_moves_work_without_revoking_the_other_peers_flight() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let first = pair.grant(0, 0);
    let neighbor = pair.grant(1, 1);
    assert!(pair.turn.waiting());
    pair.choke(0);
    assert_eq!(pair.grant(2, 1), first);
    assert!(pair.session.picker.accept(0, first).is_none());
    let (ticket, cancel) = pair.session.picker.accept(1, neighbor).unwrap();
    assert_eq!(ticket.block, neighbor);
    assert!(cancel.is_none());
    assert!(pair.turn.waiting());

    pair.choke(1);
    pair.session.assign(3, 1_000, &mut pair.turn);
    assert!(!pair.turn.waiting());
    assert!(pair.session.picker.expired(u64::MAX).is_empty());
}

#[tokio::test]
async fn late_peer_gets_a_turn_as_individual_slots_reopen() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 256);
    pair.session.network.monitor = None;
    pair.choke(1);
    pair.session.picker.request_limit(0, super::BASE_REQUESTS);
    for now in [0, 60, 120] {
        pair.session.assign(now, 1_000, &mut pair.turn);
        while let Ok(Command::Request(block)) = pair.wires[0].try_recv() {
            let (ticket, _) = pair
                .session
                .picker
                .accept_at(0, block, Some(now + 60))
                .unwrap();
            assert!(pair.session.picker.piece_mut(0).written(ticket).is_none());
        }
    }
    pair.session.assign(180, 1_000, &mut pair.turn);
    assert_eq!(pair.wires[0].len(), super::BASE_REQUESTS);
    pair.session.peers[1].unchoked = true;
    pair.session.picker.unchoke(1);
    for now in [240, 241] {
        let Command::Request(block) = pair.wires[0].try_recv().unwrap() else {
            panic!("expected request")
        };
        let (ticket, _) = pair.session.picker.accept_at(0, block, Some(now)).unwrap();
        assert!(pair.session.picker.piece_mut(0).written(ticket).is_none());
        pair.session.assign(now, 1_000, &mut pair.turn);
        assert_eq!(
            pair.wires.iter().map(mpsc::Receiver::len).sum::<usize>(),
            super::BASE_REQUESTS
        );
    }
    assert_eq!(pair.wires[1].len(), 1);
}

#[tokio::test]
async fn repeated_refusals_only_cancel_wait_credit_for_the_refusing_peer() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    pair.choke(1);
    for refusal in 1..=2 {
        pair.grant(refusal, 0);
        pair.choke(0);
        pair.choke(0); // a redundant CHOKE cancels no additional work
        assert_eq!(pair.session.peers[0].refusals, refusal as u8);
        pair.session.picker.unchoke(0);
        pair.session.peers[0].unchoked = true;
        pair.session.assign(refusal, 1_000, &mut pair.turn);
        assert!(pair.turn.waiting());
        assert_eq!(pair.session.discount_wait(&pair.turn), refusal == 1);
    }
    // A is still unchoked. B must have a useful piece before its
    // presence can protect the slot, then B must get the next grant.
    pair.session.picker.unchoke(1);
    pair.session.peers[1].unchoked = true;
    pair.session.picker.update(1, &[false]);
    pair.session.assign(3, 1_000, &mut pair.turn);
    assert!(!pair.session.discount_wait(&pair.turn));
    pair.session.picker.update(1, &[true]);
    pair.session.assign(4, 1_000, &mut pair.turn);
    assert!(pair.session.discount_wait(&pair.turn));
    pair.grant(5, 1);
}

#[tokio::test]
async fn full_silent_window_can_borrow_one_probe_only_with_a_rate_grant() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 256);
    let s = &mut pair.session;
    s.picker.request_limit(0, 128);
    // Warm up in trains separated by a 20 ms round trip.
    for (i, count) in [8, 16, 32, 64, 8].into_iter().enumerate() {
        let now = i as u64 * 20;
        let batch: Vec<_> = (0..count)
            .map(|_| s.picker.next(0, now, 25_000).unwrap())
            .collect();
        for b in batch {
            let (ticket, _) = s.picker.accept_at(0, b, Some(now + 20)).unwrap();
            assert!(s.picker.piece_mut(0).written(ticket).is_none());
        }
    }
    let window = s.picker.request_budget();
    assert_eq!(window, 128);
    let pending = (0..window)
        .map(|i| s.picker.next(0, 128 + i as u64, 25_000).unwrap())
        .collect::<Vec<_>>();
    s.picker.update(1, &[true]);
    s.assign(1_100, 25_000, &mut pair.turn);
    assert!(pair.turn.waiting());
    assert_eq!(s.picker.in_flight(1), 0);
    assert!(pair.wires.iter().all(|rx| rx.is_empty()));
    pair.gate.available.store(true, Ordering::Relaxed);
    s.assign(1_101, 25_000, &mut pair.turn);
    let Ok(Command::Request(probe)) = pair.wires[1].try_recv() else {
        panic!("no probe on the idle backup connection");
    };
    assert_eq!(probe, pending[0]);
    assert_eq!(s.stats.peak_requests, window + 1);
    assert_eq!(s.picker.expired(25_128), [0]);
}

#[tokio::test]
async fn denied_endgame_request_never_reaches_the_wire_or_extends_the_original() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let first = pair.grant(0, 0);
    pair.grant(1, 1);
    pair.grant(2, 0);
    pair.grant(3, 1);
    assert!(!pair.turn.waiting());

    // Only the first request is old enough. The gate has no credit left.
    let now = crate::picker::ENDGAME_DELAY_MS;
    pair.session.assign(now, 10, &mut pair.turn);
    assert!(pair.turn.waiting());
    assert!(pair.wires.iter().all(|rx| rx.is_empty()));
    let picker = &mut pair.session.picker;
    assert_eq!(picker.in_flight(1), 2);
    assert!(picker.accept(1, first).is_none());
    assert!(picker.expired(999).is_empty());
    assert_eq!(picker.expired(1_000), [0]);
    assert_eq!(picker.accept(0, first).unwrap().1, None);
}

#[tokio::test]
async fn isolated_replacement_only_releases_undelivered_blocks_on_disconnect() {
    for delivered_tail in [false, true] {
        let mut have = [false];
        let mut stats = SwarmStats::default();
        let mut pair = Pair::with_blocks(&mut have, &mut stats, 2);
        // A mixed failure selected peer 0. CHOKE transfers the retry to
        // peer 1, which must keep it through peer 0's subsequent UNCHOKE.
        pair.session.isolated.entry(0).or_default();
        pair.session.refresh_isolated();
        assert_eq!(pair.session.isolated[&0].selected, Some(0));
        pair.choke(0);
        pair.session.refresh_isolated();
        assert_eq!(pair.session.isolated[&0].selected, Some(1));
        pair.session.peers[0].unchoked = true;
        pair.session.picker.unchoke(0);
        pair.session.refresh_isolated();
        let first = pair.grant(0, 1);
        let tail = pair.grant(1, 1);
        pair.session.picker.accept(1, first).unwrap();
        if delivered_tail {
            pair.session.picker.accept(1, tail).unwrap();
        }

        // Even after the endgame delay the original peer must stay idle.
        pair.session.network.monitor = None;
        let now = crate::picker::ENDGAME_DELAY_MS + 1;
        pair.session.assign(now, 1_000, &mut pair.turn);
        assert!(pair.wires.iter().all(mpsc::Receiver::is_empty));
        pair.session
            .disconnect(1, std::io::ErrorKind::ConnectionReset.into());
        pair.session.assign(now, 1_000, &mut pair.turn);
        if !delivered_tail {
            assert!(matches!(pair.wires[0].try_recv(), Ok(Command::Request(b)) if b == tail));
        }
        assert!(pair.wires.iter().all(mpsc::Receiver::is_empty));
    }
}

#[tokio::test]
async fn a_full_group_waits_for_maps_flights_and_choked_isolated_sources() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::new(&mut have, &mut stats);
    let s = &mut pair.session;
    s.last_block -= std::time::Duration::from_secs(2);
    for _ in s.peers.len()..super::super::MAX_PEERS {
        let (commands, _) = mpsc::channel(1);
        s.peers.push(Peer {
            incoming: false,
            useful: false,
            token: s.peers.len(),
            protocol: Default::default(),
            commands,
            task: tokio::spawn(async {}),
            have: Vec::new(),
            wanted: 0,
            interested: true,
            missed_have: None,
            upload_idle: None,
            unchoked: false,
            refusals: 0,
            retry_after: 0,
            redial: None,
            closed: true,
            connected: false,
        });
    }
    assert!(!s.can_replace_group());
    s.picker.next(0, 0, 1000).unwrap();
    s.choke(1);
    for _ in 1..4 {
        s.picker.next(0, 0, 1000).unwrap();
    }
    assert!(!s.can_replace_group(), "outstanding requests");
    s.choke(0);
    assert!(!s.can_replace_group(), "temporary CHOKE");
    s.isolated.insert(0, super::Isolation::default());
    s.refresh_isolated();
    assert!(!s.can_replace_group(), "isolation hides a choked source");
    s.peers[0].have[0] = false;
    s.peers[1].have[0] = false;
    s.refresh_isolated();
    // An UNCHOKE can precede the first HAVE while another peer's piece
    // is isolated. The empty map must not be indexed or treated as final.
    s.peers[1].have.clear();
    s.peers[1].unchoked = true;
    s.picker.unchoke(1);
    s.refresh_isolated();
    assert!(!s.can_replace_group(), "still waiting for the map");
    s.peers[1].have = vec![false];
    s.refresh_isolated();
    assert!(s.can_replace_group());
}

#[tokio::test]
async fn full_torrent_window_does_not_reserve_or_overrun_the_shared_receive_pool() {
    use crate::{picker::MAX_REQUESTS, wire::MemoryBudget};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Observed {
        memory: MemoryBudget,
        last: Mutex<(usize, usize)>,
    }
    impl Monitor for Observed {
        fn memory_budget(&self) -> Option<&MemoryBudget> {
            Some(&self.memory)
        }
        fn request_window(&self, limit: usize, active: usize) {
            assert!(limit <= MAX_REQUESTS && active <= MAX_REQUESTS);
            *self.last.lock().unwrap() = (limit, active);
        }
    }

    fn deliver(picker: &mut Picker, id: usize, block: Block, now: u64) {
        let (ticket, cancel) = picker.accept_at(id, block, Some(now)).unwrap();
        assert_eq!(cancel, None);
        let piece = picker.piece_mut(block.index);
        if let Some(check) = piece.written(ticket) {
            assert!(piece.checked(check, true));
        }
    }

    let mut have = [false; 64];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 256);
    let host = Arc::<Observed>::default();
    pair.session.network.monitor = Some(host.clone());
    let mut now = 0;
    let mut pending = Vec::new();
    for _ in 0..18 {
        // Drain the bounded socket command queues as a real writer would.
        loop {
            pair.session.assign(now, 25_000, &mut pair.turn);
            if pair.wires.iter().all(mpsc::Receiver::is_empty) {
                break;
            }
            for (id, wire) in pair.wires.iter_mut().enumerate() {
                while let Ok(Command::Request(block)) = wire.try_recv() {
                    pending.push((id, block));
                }
            }
        }
        assert_eq!(host.last.lock().unwrap().1, pending.len());
        assert_eq!(host.memory.blocks.available_permits(), 256);
        now += 200;
        if pending.len() == MAX_REQUESTS - 1 {
            break;
        }
        for (id, block) in pending.drain(..) {
            deliver(&mut pair.session.picker, id, block, now);
        }
    }
    assert_eq!(pair.session.stats.peak_requests, MAX_REQUESTS - 1);
    assert_eq!((pending.len() + 1) * BLOCK_SIZE as usize, 32 * 1024 * 1024);
    for id in 0..2 {
        assert!(pair.session.picker.in_flight(id).abs_diff(MAX_REQUESTS / 2) <= 1);
    }

    // Other transfers filled the receive pool. No fresh requests until
    // pressure clears, and late responses retain their original tickets.
    let held = host.memory.blocks.try_acquire_many(193).unwrap();
    for (id, block) in pending.drain(..16) {
        deliver(&mut pair.session.picker, id, block, now);
    }
    pair.session.assign(now, 25_000, &mut pair.turn);
    assert_eq!(*host.last.lock().unwrap(), (super::BASE_REQUESTS, 2031));
    assert!(pair.wires.iter().all(mpsc::Receiver::is_empty));
    drop(held);
    pair.session.assign(now, 25_000, &mut pair.turn);
    assert_eq!(*host.last.lock().unwrap(), (2047, 2047));
    for (id, block) in pending.into_iter().rev() {
        deliver(&mut pair.session.picker, id, block, now);
    }
    pair.session.picker.stop();
    assert!(!pair.session.picker.has_requests());
    assert_eq!(host.memory.blocks.available_permits(), 256);
}

#[tokio::test]
async fn five_full_windows_share_each_new_grant_after_a_rate_cut() {
    use crate::picker::MAX_REQUESTS;

    // Poll each lock acquisition to register its FIFO position. No timer
    // or scheduling race determines when the next block may be charged.
    async fn poll_once(turn: &mut Turn) -> bool {
        tokio::task::yield_now().await;
        tokio::select! {
            biased;
            _ = turn.ready() => true,
            _ = std::future::ready(()) => false,
        }
    }

    let mut inputs = [(); 5].map(|_| ([false; 64], SwarmStats::default()));
    let mut jobs: Vec<_> = inputs
        .iter_mut()
        .map(|(have, stats)| {
            let mut pair = Pair::with_blocks(have, stats, 256);
            pair.choke(1);
            pair.session.network.monitor = None;
            (pair, std::collections::VecDeque::new())
        })
        .collect();

    const REGULAR: usize = MAX_REQUESTS - 1;
    // One fast seed per torrent. Refill after every reply at 100 ms RTT.
    let mut now = 0;
    for _ in 0..8192 {
        for (pair, pending) in &mut jobs {
            pair.session.assign(now, 25_000, &mut pair.turn);
            while let Ok(Command::Request(block)) = pair.wires[0].try_recv() {
                pending.push_back((block, now + 100));
            }
        }
        if jobs.iter().all(|(_, q)| q.len() == REGULAR) {
            break;
        }
        now = jobs[0].1.front().unwrap().1;
        for (pair, pending) in &mut jobs {
            let (block, due) = pending.pop_front().unwrap();
            assert_eq!(due, now);
            answer(pair, block, now);
        }
    }

    // Switch all five to the same closed gate. Two previously granted
    // responses still count, but neither vacancy can be filled for free.
    let gate = Arc::<Gate>::default();
    for (i, (pair, pending)) in jobs.iter_mut().enumerate() {
        assert_eq!(pending.len(), REGULAR);
        pair.gate = gate.clone();
        pair.session.network.monitor = Some(gate.clone());
        for (block, due) in pending.drain(..2) {
            now = due;
            answer(pair, block, now);
        }
        pair.session.assign(now, 25_000, &mut pair.turn);
        assert!(pair.turn.waiting() && pair.wires[0].is_empty());
        assert_eq!(pair.session.picker.in_flight(0), REGULAR - 2);
        if i != 0 {
            assert!(!poll_once(&mut pair.turn).await);
        }
    }

    // Each winner immediately retries, behind all four older waiters.
    for round in 0..2 {
        for (i, (pair, pending)) in jobs.iter_mut().enumerate() {
            if round + i != 0 {
                assert!(poll_once(&mut pair.turn).await);
            }
            pending.push_back((pair.grant(now, 0), now + 100));
            assert!(!gate.available.load(Ordering::Relaxed));
            assert_eq!(pair.session.picker.in_flight(0), REGULAR - 1 + round);
            assert_eq!(pair.turn.waiting(), round == 0);
            if round == 0 {
                assert!(!poll_once(&mut pair.turn).await);
            }
        }
    }
    for (mut pair, pending) in jobs {
        for (block, due) in pending {
            answer(&mut pair, block, due);
        }
        assert!(!pair.session.picker.has_requests());
        assert_eq!(pair.session.stats.peak_requests, REGULAR);
    }
}
#[tokio::test]
async fn saturated_peer_leaves_exactly_one_probe_inside_the_hard_limit() {
    use crate::picker::MAX_REQUESTS;

    let mut have = vec![false; 16_384];
    let mut stats = SwarmStats::default();
    let mut pair = Pair::with_blocks(&mut have, &mut stats, 1);
    pair.choke(1);
    pair.session.network.monitor = None;
    let mut now = 0;
    let pending = loop {
        let mut pending = Vec::new();
        loop {
            pair.session.assign(now, 25_000, &mut pair.turn);
            if pair.wires[0].is_empty() {
                break;
            }
            while let Ok(Command::Request(block)) = pair.wires[0].try_recv() {
                pending.push(block);
            }
        }
        assert!(!pending.is_empty());
        if pending.len() == MAX_REQUESTS - 1 {
            break pending;
        }
        now += 100;
        for block in pending {
            answer(&mut pair, block, now);
        }
    };
    // Both peers now offer exactly the remaining window of work.
    let mut offered = vec![false; 16_384];
    for block in &pending {
        offered[block.index as usize] = true;
    }
    for id in 0..2 {
        pair.session.picker.update(id, &offered);
    }
    pair.session.picker.unchoke(1);
    pair.session.peers[1].unchoked = true;
    pair.session.assign(now + 749, 25_000, &mut pair.turn);
    assert!(pair.wires[1].is_empty());
    pair.session.assign(now + 750, 25_000, &mut pair.turn);
    assert_eq!(pair.wires[1].len(), 1);
    let Ok(Command::Request(block)) = pair.wires[1].try_recv() else {
        panic!("probe not delivered");
    };
    assert!(pending.contains(&block));
    pair.session.assign(now + 751, 25_000, &mut pair.turn);
    assert!(pair.wires[1].is_empty());
    assert_eq!(pair.session.stats.peak_requests, MAX_REQUESTS);
}
