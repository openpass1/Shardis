//! Opt-in magnet lookup. All sockets and peers are local.

#[path = "magnet_discovery/v2.rs"]
mod v2;

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use data_encoding::HEXLOWER;
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    magnet::{DiscoveryProgress, Magnet, Resolved, can_retry_public},
    metadata,
    metainfo::TorrentFile,
};

const LIMIT: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_secs(12);
const INFO: &[u8] = b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890e";

fn uri(raw: &[u8]) -> String {
    let digest = digest(&SHA1_FOR_LEGACY_USE_ONLY, raw);
    format!("magnet:?xt=urn:btih:{}", HEXLOWER.encode(digest.as_ref()))
}

fn router() -> io::Result<UdpSocket> {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    socket.set_read_timeout(Some(LIMIT))?;
    Ok(socket)
}

fn quiet(socket: &UdpSocket) -> io::Result<()> {
    socket.set_nonblocking(true)?;
    let error = socket.recv_from(&mut [0; 512]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::WouldBlock);
    Ok(())
}

#[test]
fn explicit_sources_and_missing_permissions_cannot_start_dht() -> io::Result<()> {
    let socket = router()?;
    let nodes = [socket.local_addr()?];
    let yes = AtomicBool::new(true);
    let no = AtomicBool::new(false);
    let uri = uri(INFO);
    let bare = Magnet::parse(&uri)?;
    let failure = bare.resolve(6881, TIMEOUT).unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::NotFound);
    for (stop, enabled) in [(&yes, &yes), (&no, &no)] {
        let error = bare
            .resolve_public(&nodes, TIMEOUT, stop, enabled)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Interrupted);
    }
    for hint in ["x.pe=127.0.0.1:6881", "tr=http://127.0.0.1/announce"] {
        let link = Magnet::parse(&format!("{uri}&{hint}"))?;
        let error = link.resolve_public(&nodes, TIMEOUT, &no, &yes).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }
    let missing = bare.resolve_public(&[], TIMEOUT, &no, &yes).unwrap_err();
    assert_eq!(missing.kind(), ErrorKind::InvalidInput);
    let outside = ["192.0.2.1:6881".parse().unwrap()];
    let denied = bare
        .resolve_public(&outside, TIMEOUT, &no, &yes)
        .unwrap_err();
    assert_eq!(denied.kind(), ErrorKind::PermissionDenied);
    quiet(&socket)
}

fn reply(
    socket: &UdpSocket,
    hash: [u8; 20],
    peers: &[SocketAddr],
    before_send: impl FnOnce(),
) -> io::Result<()> {
    let mut buffer = [0; 512];
    let (n, from) = socket.recv_from(&mut buffer)?;
    let query = buffer[..n].strip_prefix(b"d1:ad2:id20:").unwrap();
    let target = query[20..].strip_prefix(b"9:info_hash20:").unwrap();
    assert_eq!(target[..20], hash);
    let tx = target[20..]
        .strip_prefix(b"4:wantl2:n42:n6ee1:q9:get_peers2:roi1e1:t4:")
        .unwrap()
        .strip_suffix(b"1:y1:qe")
        .unwrap();
    assert_eq!(tx.len(), 4);
    // Offer a token even though this import must never announce a port.
    let mut response = b"d1:rd2:id20:123456789012345678905:token1:x6:valuesl".to_vec();
    for peer in peers {
        let SocketAddr::V4(peer) = peer else {
            unreachable!();
        };
        response.extend_from_slice(b"6:");
        response.extend_from_slice(&peer.ip().octets());
        response.extend_from_slice(&peer.port().to_be_bytes());
    }
    response.extend_from_slice(b"ee1:t4:");
    response.extend_from_slice(tx);
    response.extend_from_slice(b"1:y1:re");
    before_send();
    socket.send_to(&response, from)?;
    Ok(())
}

#[test]
fn no_eligible_peers_returns_not_found_without_announcing() -> io::Result<()> {
    let link = Magnet::parse(&uri(INFO))?;
    let socket = router()?;
    let nodes = [socket.local_addr()?];
    let stop = AtomicBool::new(false);
    let enabled = AtomicBool::new(true);
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve_public(&nodes, TIMEOUT, &stop, &enabled));
        reply(&socket, link.info_hash(), &[], || {})?;
        let error = worker.join().unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        quiet(&socket)
    })
}

#[test]
fn revoked_dht_reply_cannot_start_a_peer_handshake() -> io::Result<()> {
    let link = Magnet::parse(&uri(INFO))?;
    let socket = router()?;
    let nodes = [socket.local_addr()?];
    let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    seed.set_nonblocking(true)?;
    let peers = [seed.local_addr()?];
    let stop = AtomicBool::new(false);
    let enabled = AtomicBool::new(true);
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve_public(&nodes, TIMEOUT, &stop, &enabled));
        reply(&socket, link.info_hash(), &peers, || {
            enabled.store(false, Ordering::Release);
        })?;
        let error = worker.join().unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Interrupted);
        assert_eq!(seed.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        quiet(&socket)
    })
}

fn accept(listener: &TcpListener) -> io::Result<TcpStream> {
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + LIMIT;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false)?;
                stream.set_read_timeout(Some(LIMIT))?;
                stream.set_write_timeout(Some(LIMIT))?;
                stream.set_nodelay(true)?;
                return Ok(stream);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
}

fn send(stream: &mut TcpStream, body: &[u8]) -> io::Result<()> {
    stream.write_all(&(body.len() as u32).to_be_bytes())?;
    stream.write_all(body)
}

fn expect(stream: &mut TcpStream, expected: &[u8]) -> io::Result<()> {
    let mut frame = vec![0; expected.len() + 4];
    stream.read_exact(&mut frame)?;
    assert_eq!(frame[..4], (expected.len() as u32).to_be_bytes());
    assert_eq!(&frame[4..], expected);
    Ok(())
}

fn exchange(
    raw: &[u8],
    script: impl FnOnce(&mut TcpStream, &AtomicBool, &AtomicBool) -> io::Result<()>,
) -> io::Result<Resolved> {
    let link = Magnet::parse(&format!("{}&dn=untrusted", uri(raw)))?;
    let socket = router()?;
    let nodes = [socket.local_addr()?];
    let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let peer = seed.local_addr()?;
    let stop = AtomicBool::new(false);
    let enabled = AtomicBool::new(true);
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve_public(&nodes, TIMEOUT, &stop, &enabled));
        reply(&socket, link.info_hash(), &[peer, peer], || {})?;
        let mut stream = accept(&seed)?;
        let mut hello = [0; 68];
        stream.read_exact(&mut hello)?;
        assert_eq!(hello[28..48], link.info_hash());
        hello[48..].fill(42);
        stream.write_all(&hello)?;
        expect(&mut stream, b"\x14\x00d1:md11:ut_metadatai1eee")?;
        send(&mut stream, b"\x14\x00d1:md11:ut_metadatai9eee")?;
        expect(&mut stream, b"\x14\x09d8:msg_typei0e5:piecei0ee")?;
        script(&mut stream, &stop, &enabled)?;
        let result = worker.join().unwrap();
        quiet(&socket)?;
        assert!(!link.has_sources());
        if let Ok(resolved) = &result {
            assert_eq!(resolved.peers, [peer]);
        }
        result
    })
}

fn deliver(target: &[u8], data: &[u8]) -> io::Result<Resolved> {
    exchange(target, |stream, _, _| {
        let size = data.len();
        let mut body =
            format!("\x14\x01d8:msg_typei1e5:piecei0e10:total_sizei{size}ee").into_bytes();
        body.extend_from_slice(data);
        send(stream, &body)
    })
}

#[test]
fn only_authenticated_public_info_is_cached_without_dht_endpoints() -> io::Result<()> {
    let resolved = deliver(INFO, INFO)?;
    assert_eq!(resolved.info.name(), "x");
    assert_eq!(resolved.raw_info, INFO);
    assert!(resolved.trackers.is_empty());
    let cache = TorrentFile::from_magnet(&resolved)?;
    assert_eq!(cache, [b"d4:info".as_slice(), INFO, b"e"].concat());

    let private = [&INFO[..INFO.len() - 1], b"7:privatei1ee"].concat();
    for (hash_input, data) in [
        (private.as_slice(), private.as_slice()),
        (b"de".as_slice(), b"de".as_slice()),
        (b"de".as_slice(), INFO),
    ] {
        let error = deliver(hash_input, data).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
    Ok(())
}

#[test]
fn cancellation_interrupts_a_stalled_metadata_request() {
    for revoke in [true, false] {
        let error = exchange(INFO, |stream, stop, enabled| {
            if revoke {
                enabled.store(false, Ordering::Release);
            } else {
                stop.store(true, Ordering::Release);
            }
            // No data reply. Require the fetcher to close before its deadline.
            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
            assert_eq!(stream.read(&mut [0])?, 0);
            Ok(())
        })
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Interrupted);
    }
}

fn tracker_request(listener: &TcpListener, event: &str) -> io::Result<TcpStream> {
    use std::io::{BufRead, BufReader};
    let mut stream = accept(listener)?;
    let mut lines = BufReader::new(&mut stream).lines();
    let first = lines.next().unwrap()?;
    assert!(first.contains(&format!("&event={event} ")));
    for line in lines {
        if line?.is_empty() {
            break;
        }
    }
    Ok(stream)
}

fn tracker_reply(mut stream: TcpStream, peers: &[SocketAddr]) -> io::Result<()> {
    let mut body = format!("d8:intervali120e5:peers{}:", peers.len() * 6).into_bytes();
    for peer in peers {
        let SocketAddr::V4(peer) = peer else {
            unreachable!()
        };
        body.extend_from_slice(&peer.ip().octets());
        body.extend_from_slice(&peer.port().to_be_bytes());
    }
    body.push(b'e');
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    stream.write_all(&body)
}

#[test]
fn first_tracker_cannot_fill_all_slots_or_hide_a_later_seed() -> io::Result<()> {
    let local = (Ipv4Addr::LOCALHOST, 0);
    let first = TcpListener::bind(local)?;
    let second = TcpListener::bind(local)?;
    let silent = TcpListener::bind(local)?;
    let stalled: Vec<_> = (0..32)
        .map(|_| TcpListener::bind(local))
        .collect::<io::Result<_>>()?;
    let addresses: Vec<_> = stalled
        .iter()
        .map(TcpListener::local_addr)
        .collect::<io::Result<_>>()?;
    let seed = TcpListener::bind(local)?;
    let winner = seed.local_addr()?;
    let link = Magnet::parse(&format!(
        "{}&tr=http://{}/a&tr.1=http://{}/b&tr=http://{}/c",
        uri(INFO),
        first.local_addr()?,
        second.local_addr()?,
        silent.local_addr()?
    ))?;
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let mut last = DiscoveryProgress::default();
            let result = link.resolve_with_progress(6881, TIMEOUT, &AtomicBool::new(false), |p| {
                assert!(p.peers_active <= 6);
                last = p;
            });
            result.map(|value| (value, last))
        });
        // Neither the first tracker nor the silent one may block the other.
        let a = tracker_request(&first, "started")?;
        let b = tracker_request(&second, "started")?;
        let _quiet = tracker_request(&silent, "started")?;
        tracker_reply(a, &addresses)?;
        tracker_reply(tracker_request(&first, "stopped")?, &[])?;
        let _stalled = accept(&stalled[0])?;
        tracker_reply(b, &[winner])?;
        tracker_reply(tracker_request(&second, "stopped")?, &[])?;
        metadata::serve_one(accept(&seed)?, link.info_hash(), INFO, LIMIT)?;
        let (result, last) = worker.join().unwrap()?;
        assert_eq!(result.raw_info, INFO);
        assert!(result.peers.contains(&winner));
        assert_eq!(result.peers.len(), 32);
        assert_eq!(last.trackers_total, 3);
        assert_eq!(last.trackers_ok, 2);
        assert_eq!(last.peers_found, 33);
        assert!(last.peers_tried < 32);
        assert_eq!(last.metadata_size, INFO.len());
        assert_eq!(last.metadata_bytes, INFO.len());
        assert_eq!(last.peers_active, 0);
        Ok(())
    })
}

#[test]
fn explicit_failure_needs_fresh_consent_and_dht_peers_race() -> io::Result<()> {
    let socket = router()?;
    let nodes = [socket.local_addr()?];
    let local = (Ipv4Addr::LOCALHOST, 0);
    let tracker = TcpListener::bind(local)?;
    let link = Magnet::parse(&format!(
        "{}&tr.1=http://{}/a",
        uri(INFO),
        tracker.local_addr()?
    ))?;
    let failure = thread::scope(|scope| -> io::Result<_> {
        let worker = scope.spawn(|| link.resolve(6881, TIMEOUT));
        tracker_reply(tracker_request(&tracker, "started")?, &[])?;
        tracker_reply(tracker_request(&tracker, "stopped")?, &[])?;
        Ok(worker.join().unwrap().unwrap_err())
    })?;
    assert!(can_retry_public(&failure));
    let stop = AtomicBool::new(false);
    let enabled = AtomicBool::new(false);
    let revoked = link
        .resolve_after_consent(&nodes, TIMEOUT, &stop, &enabled, |_| {})
        .unwrap_err();
    assert_eq!(revoked.kind(), ErrorKind::Interrupted);
    assert!(!can_retry_public(&revoked));
    quiet(&socket)?;
    socket.set_nonblocking(false)?;
    enabled.store(true, Ordering::Release);
    let seed = TcpListener::bind(local)?;
    let silent = TcpListener::bind(local)?;
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            link.resolve_after_consent(&nodes, TIMEOUT, &stop, &enabled, |p| {
                assert!(p.dht);
                assert_eq!(p.trackers_total, 0);
            })
        });
        reply(
            &socket,
            link.info_hash(),
            &[silent.local_addr()?, seed.local_addr()?],
            || {},
        )?;
        let mut stalled = accept(&silent)?;
        let good = accept(&seed)?;
        stalled.read_exact(&mut [0; 68])?;
        metadata::serve_one(good, link.info_hash(), INFO, LIMIT)?;
        let result = worker.join().unwrap()?;
        assert_eq!(result.raw_info, INFO);
        assert_eq!(result.trackers.len(), 1);
        assert_eq!(tracker.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        quiet(&socket)
    })
}

#[test]
fn authenticated_private_dictionary_cannot_prompt_for_dht() -> io::Result<()> {
    let private = [&INFO[..INFO.len() - 1], b"7:privatei1ee"].concat();
    let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let link = Magnet::parse(&format!("{}&x.pe={}", uri(&private), seed.local_addr()?))?;
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve(6881, TIMEOUT));
        let mut stream = accept(&seed)?;
        let mut hello = [0; 68];
        stream.read_exact(&mut hello)?;
        hello[48..].fill(42);
        stream.write_all(&hello)?;
        expect(&mut stream, b"\x14\x00d1:md11:ut_metadatai1eee")?;
        send(&mut stream, b"\x14\x00d1:md11:ut_metadatai9eee")?;
        expect(&mut stream, b"\x14\x09d8:msg_typei0e5:piecei0ee")?;
        let mut body = format!(
            "\x14\x01d8:msg_typei1e5:piecei0e10:total_sizei{}ee",
            private.len()
        )
        .into_bytes();
        body.extend_from_slice(&private);
        send(&mut stream, &body)?;
        let error = worker.join().unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(!can_retry_public(&error));
        Ok(())
    })
}

#[test]
fn first_dht_batch_can_win_while_another_router_is_silent() -> io::Result<()> {
    let link = Magnet::parse(&uri(INFO))?;
    let fast = router()?;
    let silent = router()?;
    let nodes = [fast.local_addr()?, silent.local_addr()?];
    let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let stop = AtomicBool::new(false);
    let enabled = AtomicBool::new(true);
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve_public(&nodes, TIMEOUT, &stop, &enabled));
        silent.recv_from(&mut [0; 512])?;
        let start = Instant::now();
        reply(&fast, link.info_hash(), &[seed.local_addr()?], || {})?;
        metadata::serve_one(accept(&seed)?, link.info_hash(), INFO, LIMIT)?;
        assert_eq!(worker.join().unwrap()?.raw_info, INFO);
        // No need to wait for the other router's 1200 ms request timeout.
        assert!(start.elapsed() < Duration::from_secs(1));
        quiet(&fast)
    })
}

#[test]
fn tracker_peers_are_tried_while_stopped_reply_is_outstanding() -> io::Result<()> {
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let seed = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let link = Magnet::parse(&format!(
        "{}&tr=http://{}/a",
        uri(INFO),
        tracker.local_addr()?
    ))?;
    thread::scope(|scope| {
        let worker = scope.spawn(|| link.resolve(6881, TIMEOUT));
        tracker_reply(tracker_request(&tracker, "started")?, &[seed.local_addr()?])?;
        let stopped = tracker_request(&tracker, "stopped")?;
        let stream = accept(&seed)?;
        stopped.set_nonblocking(true)?;
        assert_eq!(
            stopped.peek(&mut [0]).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        stopped.set_nonblocking(false)?;
        tracker_reply(stopped, &[])?;
        metadata::serve_one(stream, link.info_hash(), INFO, LIMIT)?;
        assert_eq!(worker.join().unwrap()?.raw_info, INFO);
        Ok(())
    })
}

#[test]
fn a_tracker_winner_does_not_replace_the_original_direct_hints() -> io::Result<()> {
    let local = (Ipv4Addr::LOCALHOST, 0);
    let tracker = TcpListener::bind(local)?;
    let silent = TcpListener::bind(local)?;
    let seed = TcpListener::bind(local)?;
    let direct = silent.local_addr()?;
    let winner = seed.local_addr()?;
    let link = Magnet::parse(&format!(
        "{}&x.pe={direct}&tr=http://{}/a",
        uri(INFO),
        tracker.local_addr()?
    ))?;
    thread::scope(|scope| {
        let stop = AtomicBool::new(false);
        let worker = scope.spawn(|| link.resolve_with_hints(6881, TIMEOUT, &stop, |_| {}));
        let _silent = accept(&silent)?;
        tracker_reply(tracker_request(&tracker, "started")?, &[winner])?;
        tracker_reply(tracker_request(&tracker, "stopped")?, &[])?;
        metadata::serve_one(accept(&seed)?, link.info_hash(), INFO, LIMIT)?;
        let (resolved, hints) = worker.join().unwrap()?;
        assert_eq!(resolved.peers, [winner, direct]);
        assert_eq!(hints, [direct]);
        Ok(())
    })
}
