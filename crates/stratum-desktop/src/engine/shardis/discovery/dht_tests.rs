//! Exercise the desktop discovery worker against one loopback KRPC node.

use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
    sync::Arc,
};

use super::*;

const REFRESH: Duration = Duration::from_millis(300);
const LOOKUP: &[u8] = b"4:wantl2:n42:n6ee1:q9:get_peers";
const SEED: &[u8] = b"4:wantl2:n4ee1:q9:get_peers";

fn request(node: &UdpSocket, hash: &[u8; 20], expected: &[u8]) -> (SocketAddr, [u8; 4]) {
    node.set_read_timeout(Some(REQUEST_TIMEOUT)).unwrap();
    let mut buffer = [0; 512];
    let (n, from) = node.recv_from(&mut buffer).unwrap();
    let (_, packet) = buffer[..n]
        .strip_prefix(b"d1:ad2:id20:")
        .unwrap()
        .split_first_chunk::<20>()
        .unwrap();
    let (body, tx) = packet
        .strip_prefix(b"9:info_hash20:")
        .unwrap()
        .strip_prefix(hash)
        .unwrap()
        .strip_suffix(b"1:y1:qe")
        .unwrap()
        .split_last_chunk()
        .unwrap();
    assert_eq!(body.strip_suffix(b"2:roi1e1:t4:").unwrap(), expected);
    (from, *tx)
}

fn grant(node: &UdpSocket, (from, tx): (SocketAddr, [u8; 4]), token: &str) {
    let reply = [
        b"d1:rd2:id20:".as_slice(),
        &[7; 20],
        b"5:nodes0:5:token1:",
        token.as_bytes(),
        b"e1:t4:",
        &tx,
        b"1:y1:re",
    ]
    .concat();
    node.send_to(&reply, from).unwrap();
}

fn expect_idle(node: &UdpSocket, phase: &str) {
    node.set_read_timeout(Some(REFRESH + POLL * 3)).unwrap();
    match node.recv_from(&mut [0; 512]) {
        Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => (),
        result => panic!("unexpected DHT activity while {phase}: {result:?}"),
    }
}

#[test]
fn ready_seed_announces_the_listener_after_reenabling_dht_and_refreshes_until_stop() {
    let node = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let bootstrap = [node.local_addr().unwrap()];
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let torrent = TorrentFile::parse(
        b"d4:infod4:name1:x6:lengthi8e12:piece lengthi16384e6:pieces20:12345678901234567890ee",
    )
    .unwrap();
    let announce = Announce::new(torrent.hash, port, 8).unwrap();
    let limits = Arc::new(super::super::Limits::default());
    limits.set_dht(true);
    let state = State::new(Scope::Loopback, limits.clone(), 8);
    thread::scope(|threads| {
        let mut stop = super::super::Cancel::new(&state.stop);
        let worker = threads.spawn(|| {
            discover_with(
                Scope::Loopback,
                &torrent,
                announce,
                &state,
                &bootstrap,
                REFRESH,
            );
        });
        stop.discovery = Some(worker.thread().clone());

        // The download gets a valid token too. Wait for the worker to finish
        // processing it before changing the counters or accepting an announce.
        grant(&node, request(&node, &torrent.hash, LOOKUP), "d");
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        while state.snapshot().unwrap().sources.unwrap().dht != Some(0) {
            assert!(Instant::now() < deadline, "download lookup not processed");
            thread::sleep(Duration::from_millis(5));
        }
        state.downloaded.store(8, Ordering::Release);
        state.left.store(0, Ordering::Release);
        worker.thread().unpark();
        expect_idle(&node, "waiting for seed permission");

        limits.set_dht(false);
        state.seed_ready.store(true, Ordering::Release);
        worker.thread().unpark();
        expect_idle(&node, "DHT is disabled");

        // No restart and no wait for the previous download lookup's timer.
        limits.set_dht(true);
        worker.thread().unpark();
        for token in ["a", "b"] {
            grant(&node, request(&node, &torrent.hash, SEED), token);
            let body = format!("4:porti{port}e5:token1:{token}e1:q13:announce_peer");
            request(&node, &torrent.hash, body.as_bytes());
        }

        // Stop during the next refresh, before the node grants a new token.
        request(&node, &torrent.hash, SEED);
        drop(stop);
        worker.join().unwrap();
    });
    node.set_nonblocking(true).unwrap();
    assert_eq!(
        node.recv_from(&mut [0; 512]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
}

#[test]
fn partial_seed_looks_for_receivers_without_publishing_a_full_copy() {
    let node = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let bootstrap = [node.local_addr().unwrap()];
    let torrent = TorrentFile::parse(
        b"d4:infod4:name1:x6:lengthi8e12:piece lengthi16384e6:pieces20:12345678901234567890ee",
    )
    .unwrap();
    let announce = Announce::new(torrent.hash, 48888, 8).unwrap();
    let limits = Arc::new(super::super::Limits::default());
    limits.set_dht(true);
    let state = State::new(Scope::Loopback, limits, 8);
    state.left.store(4, Ordering::Release);
    state.seed_ready.store(true, Ordering::Release);
    thread::scope(|threads| {
        let mut stop = super::super::Cancel::new(&state.stop);
        let worker = threads.spawn(|| {
            discover_with(
                Scope::Loopback,
                &torrent,
                announce,
                &state,
                &bootstrap,
                REFRESH,
            );
        });
        stop.discovery = Some(worker.thread().clone());
        grant(&node, request(&node, &torrent.hash, LOOKUP), "p");
        expect_idle(&node, "partial seed must not announce");
        drop(stop);
        worker.join().unwrap();
    });
}
