//! Advance only the redial deadlines. Keep a live reservation and exercise
//! an actual loopback handshake on the replacement socket.
use std::{io::ErrorKind, sync::Arc};

use super::super::{Command, Picker, SwarmStats};
use super::*;
use crate::{
    network::{Monitor, PeerTransport, Scope},
    pieces::{BLOCK_SIZE, Piece},
    wire::{SwarmOptions, codec},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, UdpSocket},
};

#[derive(Default)]
struct Pool {
    addresses: Vec<SocketAddr>,
    denied: bool,
    private: bool,
}

impl Monitor for Pool {
    fn additional_candidates(&self, attempted: &[SocketAddr], limit: usize) -> Vec<SocketAddr> {
        self.addresses
            .iter()
            .copied()
            .filter(|a| !attempted.contains(a))
            .take(limit)
            .collect()
    }

    fn allows_candidate(&self, _: SocketAddr) -> bool {
        !self.denied
    }

    fn allows_private_session(&self) -> bool {
        true
    }

    fn allows_private_peer(&self, _: SocketAddr) -> bool {
        self.private
    }
}

async fn group<'a>(
    have: &'a mut [bool; 1],
    stats: &'a mut SwarmStats,
    n: usize,
    addr: SocketAddr,
    prefix_blocks: usize,
) -> Session<'a> {
    let len = 2 * BLOCK_SIZE;
    stats.selected_bytes = len.into();
    let piece = Piece::new(1, 0, len, len).unwrap();
    let mut s = Session::new(Picker::new(vec![Some(piece)]), have, stats);
    s.network.monitor = Some(Arc::new(Pool {
        addresses: vec![addr],
        ..Default::default()
    }));
    for id in 0..n {
        let (commands, _) = mpsc::channel(1);
        let mut task = tokio::spawn(async {});
        (&mut task).await.unwrap();
        let mut p = Peer::new(id, commands, task, false);
        p.connected = id == 0;
        p.closed = id != 0;
        s.peers.push(p);
        s.stats.by_peer.push(0);
        s.stats
            .addresses
            .push(([127, 0, 0, 1], 1000 + id as u16).into());
    }
    s.picker.update(0, &[true]);
    s.picker.unchoke(0);
    let id = n - 1;
    s.stats.addresses[id] = addr;
    s.peers[id].closed = false;
    if prefix_blocks > 0 {
        s.peers[id].connected = true;
        s.picker.update(id, &[true]);
        s.picker.unchoke(id);
        for i in 0..prefix_blocks {
            let block = s.picker.next(id, 0, 25_000).unwrap();
            let (ticket, _) = s.picker.accept(id, block).unwrap();
            s.contributed(id, block.index);
            let check = s.picker.piece_mut(block.index).written(ticket);
            assert_eq!(check.is_some(), i == 1);
        }
        s.disconnect(id, ErrorKind::ConnectionReset.into());
    } else {
        s.disconnect(id, ErrorKind::ConnectionRefused.into());
    }
    s
}

#[tokio::test]
async fn desktop_tcp_then_utp_can_retry_unreachable_ports() -> io::Result<()> {
    // Reserve a local TCP port without listening. Close UDP before dialing:
    // an ICMP error can stop the per-peer dispatcher before its SYN timeout.
    let mut attempts = 0;
    let tcp = loop {
        let tcp = TcpSocket::new_v4()?;
        tcp.bind(([127, 0, 0, 1], 0).into())?;
        attempts += 1;
        match UdpSocket::bind(tcp.local_addr()?).await {
            Ok(_) => break tcp,
            Err(e) if e.kind() == ErrorKind::AddrInUse && attempts < 16 => continue,
            Err(e) => return Err(e),
        }
    };
    let addr = tcp.local_addr()?;
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut s = group(&mut have, &mut stats, 2, addr, 0).await;
    s.network.transport = PeerTransport::TcpThenUtp;
    let meta = V1::new([1; 20], 1, BLOCK_SIZE, &[[1; 20]])?;
    let (tx, mut rx) = mpsc::channel(4);
    s.attach(1 + MAX_PEERS, &meta, &tx);
    let (token, Event::Closed(error)) = tokio::time::timeout(Duration::from_secs(12), rx.recv())
        .await?
        .unwrap()
    else {
        panic!("expected failed dial")
    };
    assert_eq!(s.live_slot(token), Some(1));
    s.disconnect(1, error);
    assert!(s.peers[1].redial.is_some(), "{:?}", s.last_error);
    Ok(())
}

#[tokio::test]
async fn transient_failure_can_rejoin_a_small_or_full_group_without_losing_live_work() {
    for n in [28, MAX_PEERS] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut have = [false];
        let mut stats = SwarmStats::default();
        let mut s = group(&mut have, &mut stats, n, addr, 0).await;
        let live = s.picker.next(0, 0, 25_000).unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        let options = SwarmOptions::default();
        let clock = Clock {
            start: Instant::now(),
            options: &options,
        };
        let meta = V1::new(
            [1; 20],
            2 * u64::from(BLOCK_SIZE),
            2 * BLOCK_SIZE,
            &[[1; 20]],
        )
        .unwrap();
        let id = n - 1;
        assert!(!s.refill_slots(&clock, &meta, &tx).unwrap());
        s.peers[id].redial.as_mut().unwrap().due = Instant::now();
        assert!(s.refill_slots(&clock, &meta, &tx).unwrap());
        assert_eq!(s.peers.len(), n);
        assert_eq!(s.stats.addresses[id], addr);
        assert_eq!(s.live_slot(id), None);
        assert_eq!(s.live_slot(id + MAX_PEERS), Some(id));
        tokio::time::timeout(Duration::from_secs(5), async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut hello = [0; 68];
            socket.read_exact(&mut hello).await.unwrap();
            hello[20..28].fill(0); // BEP 3 only
            hello[48..].fill(42);
            socket.write_all(&hello).await.unwrap();
            let (token, event) = rx.recv().await.unwrap();
            assert_eq!(token, id + MAX_PEERS);
            assert!(matches!(event, Event::Connected(_)));
            socket.write_all(&codec::bitfield(&[0x80])).await.unwrap();
            socket.write_all(&[0, 0, 0, 1, 1]).await.unwrap();
            let (source, Event::Bitfield(map)) = rx.recv().await.unwrap() else {
                panic!("missing replacement bitfield")
            };
            assert_eq!(source, token);
            s.picker.update(id, &map);
            assert!(matches!(rx.recv().await, Some((t, Event::Unchoke)) if t == token));
            s.picker.unchoke(id);
            let request = s.picker.next(id, 1, 25_000).unwrap();
            assert_ne!(request, live);
            s.peers[id]
                .commands
                .try_send(Command::Request(request))
                .unwrap();
            let mut frame = [0; 22];
            socket.read_exact(&mut frame).await.unwrap();
            assert_eq!(&frame[..5], codec::INTERESTED);
            assert_eq!(&frame[5..], codec::request(request));
            let bytes = [42; BLOCK_SIZE as usize];
            socket
                .write_all(&codec::piece(request, &bytes))
                .await
                .unwrap();
            let (source, Event::Block(block, payload)) = rx.recv().await.unwrap() else {
                panic!("missing replacement data")
            };
            assert_eq!(source, token);
            assert_eq!(payload.as_slice(), bytes);
            assert!(s.picker.accept(id, block).is_some());
            assert_eq!(s.live_slot(0), Some(0));
            assert!(s.picker.accept(0, live).is_some());
            assert_eq!(s.stats.reconnections, 0);
        })
        .await
        .unwrap();
        s.peers[id].task.abort();
    }
}

#[tokio::test]
async fn fresh_candidates_win_even_when_a_retry_is_due() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let old = ([127, 0, 0, 1], 2000).into();
    let fresh = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = fresh.local_addr().unwrap();
    let mut s = group(&mut have, &mut stats, MAX_PEERS - 1, old, 0).await;
    s.peers.last_mut().unwrap().redial.as_mut().unwrap().due = Instant::now();
    s.network.monitor = Some(Arc::new(Pool {
        addresses: vec![old, addr],
        ..Default::default()
    }));
    let meta = V1::new([1; 20], 1, BLOCK_SIZE, &[[1; 20]]).unwrap();
    let options = SwarmOptions::default();
    let clock = Clock {
        start: Instant::now(),
        options: &options,
    };
    let (tx, _rx) = mpsc::channel(4);
    assert!(s.refill_slots(&clock, &meta, &tx).unwrap());
    assert!(s.peers[MAX_PEERS - 2].closed);
    assert_eq!(s.stats.addresses[MAX_PEERS - 1], addr);
    s.peers[MAX_PEERS - 1].task.abort();
}

#[tokio::test]
async fn retries_back_off_and_rotate_past_other_failed_slots() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut s = group(&mut have, &mut stats, 3, ([127, 0, 0, 1], 2000).into(), 0).await;
    let now = Instant::now();
    let due = s.peers[2].redial.unwrap().due;
    assert!(s.redial_slot(now).is_none());
    s.peers[1].schedule_redial(&ErrorKind::TimedOut.into(), now);
    let at = now + COOLDOWN;
    assert!(due <= at);
    assert_eq!(s.redial_slot(at), Some(1));
    assert_eq!(s.redial_slot(at + REDIAL_INTERVAL / 2), None);
    assert_eq!(s.redial_slot(at + REDIAL_INTERVAL), Some(2));
    let p = &mut s.peers[2];
    for seconds in [20, 40, 80, 160, 300, 300] {
        p.schedule_redial(&ErrorKind::ConnectionReset.into(), now);
        assert_eq!(p.redial.unwrap().due - now, Duration::from_secs(seconds));
    }
    for kind in [
        ErrorKind::InvalidData,
        ErrorKind::PermissionDenied,
        ErrorKind::Other,
    ] {
        p.schedule_redial(&ErrorKind::TimedOut.into(), now);
        p.schedule_redial(&kind.into(), now);
        assert!(p.redial.is_none());
    }
    p.incoming = true;
    p.schedule_redial(&ErrorKind::UnexpectedEof.into(), now);
    assert!(p.redial.is_none());
    s.peers[0].connected = false;
    assert_eq!(s.redial_slot(at + COOLDOWN), None);
}

#[tokio::test]
async fn a_retired_public_slot_can_switch_ports_during_endpoint_backoff() {
    // Exercise selection only. No public socket is opened.
    let old = SocketAddr::from(([1, 1, 1, 1], 2000));
    let new = SocketAddr::new(old.ip(), 2001);
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let mut s = group(&mut have, &mut stats, 2, old, 0).await;
    s.network.scope = Scope::Public;
    let mut meta = V1::new([1; 20], 1, BLOCK_SIZE, &[[1; 20]]).unwrap();
    s.network.monitor = Some(Arc::new(Pool {
        addresses: vec![new],
        ..Default::default()
    }));
    assert_eq!(s.replacement_batch(&meta, 8), (vec![], 0, None));

    // Expire only the IP cooldown. The previous port remains in backoff.
    s.peers[1].redial.as_mut().unwrap().refresh = Instant::now();
    for (addr, denied, private, retry) in [
        (old, false, false, None),
        (new, true, false, None),
        (new, false, true, None),
        (new, false, false, Some((1 + MAX_PEERS, new))),
    ] {
        meta.private_scope = private.then_some(Scope::Public);
        s.network.monitor = Some(Arc::new(Pool {
            addresses: vec![addr],
            denied,
            private,
        }));
        s.last_redial_poll = None;
        assert_eq!(s.replacement_batch(&meta, 8), (vec![], 0, retry));
    }
}

#[tokio::test]
async fn reoffer_must_still_pass_quarantine_and_private_policy() {
    let mut have = [false];
    let mut stats = SwarmStats::default();
    let addr = ([127, 0, 0, 1], 2000).into();
    let mut s = group(&mut have, &mut stats, 2, addr, 0).await;
    s.peers[1].redial.as_mut().unwrap().due = Instant::now();
    let mut meta = V1::new([1; 20], 1, BLOCK_SIZE, &[[1; 20]]).unwrap();
    meta.private_scope = Some(Scope::Loopback);
    for (addresses, denied, private, retry) in [
        (vec![], false, true, None),
        (vec![addr], true, true, None),
        (vec![addr], false, false, None),
        (vec![addr], false, true, Some((1 + MAX_PEERS, addr))),
    ] {
        s.network.monitor = Some(Arc::new(Pool {
            addresses,
            denied,
            private,
        }));
        s.last_redial_poll = None;
        assert_eq!(s.replacement_batch(&meta, 8), (vec![], 0, retry));
    }
}

#[tokio::test]
async fn sole_source_of_a_partial_piece_can_return_but_a_pending_checksum_takes_priority() {
    let addr = ([127, 0, 0, 1], 2000).into();
    for prefix in [1, 2] {
        let mut have = [false];
        let mut stats = SwarmStats::default();
        let mut s = group(&mut have, &mut stats, 2, addr, prefix).await;
        s.picker.update(0, &[false]);
        let now = s.peers[1].redial.unwrap().due;
        if prefix == 2 {
            assert_eq!(s.redial_slot(now), None);
            s.contributors.remove(&0);
            s.corrupt(1, addr);
            assert!(s.peers[1].redial.is_none());
            continue;
        }
        assert_eq!(s.redial_slot(now), Some(1));
        s.peers[1].token += MAX_PEERS;
        s.peers[1].closed = false;
        s.peers[1].connected = true;
        s.picker.update(1, &[true]);
        s.picker.unchoke(1);
        let block = s.picker.next(1, 1, 25_000).unwrap();
        assert_eq!(block.begin, BLOCK_SIZE);
        assert!(s.picker.accept(1, block).is_some());
        s.contributed(1, 0);
        assert!(matches!(s.contributors.get(&0), Some(Origin::Mixed)));
    }
}
