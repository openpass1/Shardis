//! BEP 9 on the ordinary, verified TCP seed. No tracker or discovery service.
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA256, digest};
use shardis_engine::{
    metadata,
    metainfo::TorrentFile,
    network::{Monitor, Network, Scope},
    storage::{FileIo, Layout},
    wire::{LiveStorage, SwarmOptions, UploadEvent, V1},
};
use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const BLOCK: usize = 16 * 1024;
const WAIT: Duration = Duration::from_secs(8);
const DATA: &[u8; 3] = b"abc";

fn sha1(data: &[u8]) -> [u8; 20] {
    digest(&SHA1_FOR_LEGACY_USE_ONLY, data)
        .as_ref()
        .try_into()
        .unwrap()
}

fn fixture(private: bool) -> (Vec<u8>, Vec<u8>) {
    let mut info = b"d6:lengthi3e4:name1:x12:piece lengthi16384e6:pieces20:".to_vec();
    info.extend(sha1(DATA));
    if private {
        info.extend(b"7:privatei1e");
    }
    // Preserve an unknown field across a 16 KiB boundary. Neither outer
    // field may be included in the hash or served to a magnet client.
    info.extend(b"7:unknown16384:");
    info.extend([b'Z'; BLOCK]);
    info.push(b'e');
    let mut file = b"d8:announce17:http://127.0.0.1/7:comment12:not-for-peer4:info".to_vec();
    file.extend_from_slice(&info);
    file.push(b'e');
    (file, info)
}

struct Host {
    authorized: Option<SocketAddr>,
    reserved: AtomicUsize,
}

impl Monitor for Host {
    fn duplex(&self) -> bool {
        true
    }
    fn allows_private_session(&self) -> bool {
        self.authorized.is_some()
    }
    fn allows_private_peer(&self, addr: SocketAddr) -> bool {
        self.authorized == Some(addr)
    }
    fn reserve_upload(&self, bytes: u32, _: &dyn Fn() -> bool) -> io::Result<()> {
        assert!((1..=BLOCK).contains(&(bytes as usize)));
        self.reserved.fetch_add(bytes as usize, Ordering::Relaxed);
        Ok(())
    }
}

impl FileIo for Host {
    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_eq!((id, at), (0, 0));
        match buf.len() {
            3 => buf.copy_from_slice(DATA),
            BLOCK => buf.fill(7),
            _ => panic!("unexpected read"),
        }
        Ok(())
    }
    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("no writes on a seed")
    }
}

fn accept(listener: TcpListener) -> io::Result<TcpStream> {
    listener.set_nonblocking(true)?;
    let until = Instant::now() + WAIT;
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                return Ok(socket);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
}

fn exchange(
    file: &TorrentFile,
    wire: V1<'_>,
    verify: bool,
    client: impl FnOnce(SocketAddr) -> io::Result<()>,
) -> io::Result<(u64, usize)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let files: Vec<_> = file
        .info
        .files()
        .iter()
        .enumerate()
        .map(|(i, f)| (i as u32, f.len))
        .collect();
    let layout = Layout::new(&file.info, &files, &[0])?;
    thread::scope(|scope| {
        let server = scope.spawn(|| -> io::Result<_> {
            let socket = accept(listener)?;
            let host = Arc::new(Host {
                authorized: file.info.is_private().then_some(socket.peer_addr()?),
                reserved: AtomicUsize::new(0),
            });
            let options = SwarmOptions {
                timeout: WAIT,
                network: Network {
                    monitor: Some(host.clone()),
                    ..Default::default()
                },
                ..Default::default()
            };
            let live = LiveStorage::new(wire, &layout, &*host, &options, WAIT)?;
            if verify {
                let stats = live.download(&[], |_| {})?;
                assert_eq!(stats.reused_bytes, files[0].1);
            }
            let mut payload = 0;
            let sent = live.exchange(socket, |event| {
                if let UploadEvent::Sent(n) = event {
                    payload += u64::from(n);
                }
            })?;
            assert_eq!(sent, payload);
            Ok((sent, host.reserved.load(Ordering::Relaxed)))
        });
        let result = client(addr);
        let counts = server.join().unwrap();
        result?;
        counts
    })
}

#[test]
fn fetch_exact_info_from_new_and_reopened_seeds() -> io::Result<()> {
    let (bytes, info) = fixture(false);
    let parsed = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
    assert_eq!(parsed.hash, sha1(&info));
    let queued = TorrentFile::parse_queued(&bytes, Scope::Loopback, &parsed.hash)?;
    for file in [&parsed, &queued] {
        let wire = file.info.torrent_with_metadata()?;
        let (sent, reserved) = exchange(file, wire, true, |addr| {
            let fetched = metadata::fetch(addr, file.hash, [42; 20], WAIT)?;
            assert!(fetched == info, "original info bytes changed");
            Ok(())
        })?;
        assert_eq!(sent, 0);
        assert!(reserved >= info.len());
    }
    Ok(())
}

fn frame(peer: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut size = [0; 4];
    peer.read_exact(&mut size)?;
    let len = u32::from_be_bytes(size) as usize;
    assert!((1..=BLOCK + 256).contains(&len));
    let mut bytes = vec![0; len];
    peer.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn send(peer: &mut TcpStream, body: &[u8]) -> io::Result<()> {
    peer.write_all(&(body.len() as u32).to_be_bytes())?;
    peer.write_all(body)
}

fn connect(
    addr: SocketAddr,
    file: &TorrentFile,
    mask: u8,
    extensions: bool,
) -> io::Result<TcpStream> {
    let mut peer = TcpStream::connect_timeout(&addr, WAIT)?;
    peer.set_read_timeout(Some(WAIT))?;
    peer.set_write_timeout(Some(WAIT))?;
    peer.set_nodelay(true)?;
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
    if extensions {
        hello[25] = 0x10;
    }
    hello[28..48].copy_from_slice(&file.hash);
    hello[48..].fill(42);
    peer.write_all(&hello)?;
    peer.read_exact(&mut hello)?;
    assert_eq!(hello[28..48], file.hash);
    let negotiated = extensions && !file.info.is_private();
    assert_eq!(hello[25] & 0x10 != 0, negotiated);
    assert_eq!(frame(&mut peer)?, [5, mask]);
    Ok(peer)
}

fn download_piece(peer: &mut TcpStream) -> io::Result<()> {
    send(peer, &[2])?;
    assert_eq!(frame(peer)?, [1]);
    send(peer, &[6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3])?;
    assert_eq!(frame(peer)?.as_slice(), b"\x07\0\0\0\0\0\0\0\0abc");
    peer.shutdown(Shutdown::Write)
}

#[test]
fn plain_peer_skips_extensions_and_can_download() -> io::Result<()> {
    let (bytes, _) = fixture(false);
    let file = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
    let wire = file.info.torrent_with_metadata()?;
    let counts = exchange(&file, wire, true, |addr| {
        let mut peer = connect(addr, &file, 0x80, false)?;
        download_piece(&mut peer)
    })?;
    assert_eq!(counts, (DATA.len() as u64, DATA.len()));
    Ok(())
}

#[test]
fn duplex_serves_metadata_before_interest_then_data_on_the_same_socket() -> io::Result<()> {
    let (bytes, info) = fixture(false);
    let file = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
    let wire = file.info.torrent_with_metadata()?;
    let (sent, reserved) = exchange(&file, wire, true, |addr| {
        let mut peer = connect(addr, &file, 0x80, true)?;
        let hello = frame(&mut peer)?;
        assert_eq!(hello[..2], [20, 0]);
        let hello = std::str::from_utf8(&hello[2..]).unwrap();
        assert!(hello.contains("4:reqqi2048e"));
        assert!(hello.contains(&format!("13:metadata_sizei{}e", info.len())));
        let (_, id) = hello.split_once("11:ut_metadatai").unwrap();
        let id: u8 = id.split_once('e').unwrap().0.parse().unwrap();
        assert_ne!(id, 0);
        // Request the short tail first and choose our own extension ID.
        send(&mut peer, b"\x14\0d1:md11:ut_metadatai42eee")?;
        for (index, part) in info.chunks(BLOCK).enumerate().rev() {
            let mut request = vec![20, id];
            request.extend(format!("d8:msg_typei0e5:piecei{index}ee").bytes());
            send(&mut peer, &request)?;
            let response = frame(&mut peer)?;
            let size = info.len();
            let header = format!("d8:msg_typei1e5:piecei{index}e10:total_sizei{size}ee");
            assert_eq!(response[..2], [20, 42]);
            let body = response[2..].strip_prefix(header.as_bytes()).unwrap();
            assert!(body == part);
        }
        download_piece(&mut peer)
    })?;
    assert_eq!(sent, DATA.len() as u64);
    assert!(reserved >= info.len() + DATA.len());
    Ok(())
}

fn no_metadata(file: &TorrentFile, wire: V1<'_>, verify: bool, mask: u8) -> io::Result<()> {
    let counts = exchange(file, wire, verify, |addr| {
        let mut peer = connect(addr, file, mask, true)?;
        if !file.info.is_private() {
            let hello = frame(&mut peer)?;
            let v = concat!("Shardis ", env!("CARGO_PKG_VERSION"));
            let expected = format!("\x14\0d1:mde4:reqqi2048e1:v{}:{v}e", v.len());
            assert_eq!(hello, expected.as_bytes());
        }
        peer.shutdown(Shutdown::Write)?;
        assert_eq!(peer.read(&mut [0])?, 0);
        Ok(())
    })?;
    assert_eq!(counts, (0, 0));
    Ok(())
}

#[test]
fn even_authorized_private_peers_get_no_extensions_after_reopen() -> io::Result<()> {
    let (bytes, _) = fixture(true);
    let parsed = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
    let queued = TorrentFile::parse_queued(&bytes, Scope::Loopback, &parsed.hash)?;
    for file in [&parsed, &queued] {
        assert!(file.info.is_private());
        no_metadata(file, file.info.torrent_with_metadata()?, true, 0x80)?;
    }
    Ok(())
}

#[test]
fn ordinary_wire_and_unchecked_or_partial_seeds_do_not_offer_metadata() -> io::Result<()> {
    let (bytes, _) = fixture(false);
    let file = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
    no_metadata(&file, file.info.torrent()?, true, 0x80)?;
    let hashes = [sha1(DATA)];
    no_metadata(&file, V1::new(file.hash, 3, 16384, &hashes)?, true, 0x80)?;
    no_metadata(&file, file.info.torrent_with_metadata()?, false, 0)?;

    // Only the first file is selected. Its successful verification does
    // not imply that the other piece is present.
    let mut raw = b"d4:infod5:filesld6:lengthi16384e4:pathl1:aee".to_vec();
    raw.extend(b"d6:lengthi3e4:pathl1:beee4:name1:x12:piece lengthi16384e6:pieces40:");
    raw.extend(sha1(&[7; BLOCK]));
    raw.extend(sha1(DATA));
    raw.extend(b"ee");
    let file = TorrentFile::parse_for_session(&raw, Scope::Loopback)?;
    no_metadata(&file, file.info.torrent_with_metadata()?, true, 0x80)
}

#[test]
fn v2_and_hybrid_seeds_never_advertise_v1_metadata() -> io::Result<()> {
    for hybrid in [false, true] {
        let mut raw = b"d4:infod9:file treed1:xd0:d6:lengthi3e11:pieces root32:".to_vec();
        raw.extend(digest(&SHA256, DATA).as_ref());
        raw.extend(b"eee");
        if hybrid {
            raw.extend(b"6:lengthi3e");
        }
        raw.extend(b"12:meta versioni2e4:name1:x12:piece lengthi16384e");
        if hybrid {
            raw.extend(b"6:pieces20:");
            raw.extend(sha1(DATA));
        }
        raw.extend(b"e12:piece layersdee");
        let file = TorrentFile::parse_for_session(&raw, Scope::Loopback)?;
        assert_eq!(file.info.is_hybrid(), hybrid);
        no_metadata(&file, file.info.torrent_with_metadata()?, true, 0x80)?;
    }
    Ok(())
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn libtorrent_fetches_info_and_file_on_one_loopback_connection() -> io::Result<()> {
    use std::{fs, path::Path, process::Command};

    let (bytes, info) = fixture(false);
    let file = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
    let wire = file.info.torrent_with_metadata()?;
    let dir = tempfile::tempdir()?;
    let (sent, reserved) = exchange(&file, wire, true, |addr| {
        let python = std::env::var_os("PYTHON")
            .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let script = root.join("tests/metadata_upload/receiver.py");
        let mut child = Command::new(python)
            .arg("-B")
            .arg(script)
            .arg(data_encoding::HEXLOWER.encode(&file.hash))
            .arg(addr.port().to_string())
            .current_dir(dir.path())
            .spawn()?;
        let until = Instant::now() + Duration::from_secs(25);
        loop {
            if let Some(status) = child.try_wait()? {
                assert!(status.success(), "libtorrent exited with {status}");
                return Ok(());
            }
            if Instant::now() >= until {
                let _ = child.kill();
                child.wait()?;
                return Err(ErrorKind::TimedOut.into());
            }
            thread::sleep(Duration::from_millis(20));
        }
    })?;
    assert_eq!(sent, DATA.len() as u64);
    assert!(reserved >= info.len() + DATA.len());
    assert!(fs::read(dir.path().join("received.info"))? == info);
    assert_eq!(fs::read(dir.path().join("x"))?.as_slice(), DATA);
    Ok(())
}
