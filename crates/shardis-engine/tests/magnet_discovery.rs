//! Opt-in bare-BTIH lookup. All sockets and peers are local.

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
    magnet::{Magnet, Resolved},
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
