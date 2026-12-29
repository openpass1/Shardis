//! Private v1 metadata and authorization boundaries, with loopback peers only.
use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::Arc,
    time::Duration,
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::{Info, TorrentFile},
    network::{Monitor, Scope},
    storage::{FileIo, Layout, Part},
    wire::{LiveStorage, SwarmOptions, UploadEvent, UtpListener},
};

const LIMIT: Duration = Duration::from_secs(5);

fn text(value: &str) -> String {
    format!("{}:{value}", value.len())
}

fn file(flag: &str, fields: &str) -> Vec<u8> {
    let mut raw = format!(
        "d{fields}4:infod7:private{flag}6:lengthi3e4:name1:x12:piece lengthi16384e6:pieces20:"
    )
    .into_bytes();
    raw.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, b"abc").as_ref());
    raw.extend_from_slice(b"ee");
    raw
}

fn private() -> io::Result<TorrentFile> {
    TorrentFile::parse_for_session(
        &file("i1e", "8:announce17:http://127.0.0.1/"),
        Scope::Loopback,
    )
}

#[test]
fn private_files_require_a_session_and_keep_the_original_info_hash() -> io::Result<()> {
    let urls = [
        "https://a.example.org/announce?token=secret",
        "udp://b.example.org:6969/announce",
        "http://c.example.org/",
    ];
    let [a, b, c] = urls.map(text);
    let fields = format!("8:announce17:http://127.0.0.1/13:announce-listll{a}{b}el{c}ee");
    let raw = file("i1e", &fields);
    let torrent = TorrentFile::parse_for_session(&raw, Scope::Public)?;
    assert!(torrent.info.is_private());
    assert_eq!(
        torrent
            .trackers
            .iter()
            .map(|u| u.as_str())
            .collect::<Vec<_>>(),
        urls
    );
    let info = &raw[1 + fields.len() + b"4:info".len()..raw.len() - 1];
    assert_eq!(
        torrent.hash,
        digest(&SHA1_FOR_LEGACY_USE_ONLY, info).as_ref()
    );
    assert!(Info::parse(torrent.hash, info).is_err());
    assert!(TorrentFile::parse(&raw).is_err());
    assert!(TorrentFile::parse_for_session(&raw, Scope::Loopback).is_err());
    assert!(
        !TorrentFile::parse_for_session(&file("i0e", ""), Scope::Public)?
            .info
            .is_private()
    );
    for flag in ["i2e", "i-1e", "1:1", "1:0", "le"] {
        assert!(TorrentFile::parse_for_session(&file(flag, &fields), Scope::Public).is_err());
    }
    Ok(())
}

#[test]
fn private_lists_never_fall_back_skip_invalid_entries_or_leak_tokens() {
    let valid = text("http://127.0.0.1/secret");
    let parse =
        |fields: &str| TorrentFile::parse_for_session(&file("i1e", fields), Scope::Loopback);
    assert!(parse("").is_err());
    let list = |value: &str| parse(&format!("8:announce{valid}13:announce-list{value}"));
    for malformed in ["le", "llee", "i1e", "lli0eee", &format!("l{valid}e")] {
        assert!(list(malformed).is_err());
    }
    for bad in [
        "http://127.0.0.1/?%69nfo_hash=secret",
        "https://user:secret@127.0.0.1/",
        "https://127.0.0.1/\nsecret",
        "http:/127.0.0.1/secret",
        "http:/127.0.0.1/secret?next=http://example.org",
        "ftp://127.0.0.1/secret",
        "udp://127.0.0.1/secret",
        "https://a.example.org/secret",
        "https://127.0.0.1/secret%xx",
    ] {
        let error = list(&format!("ll{valid}{}ee", text(bad))).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(!format!("{error:?}").contains("secret"));
    }
    assert!(list(&format!("ll{}ee", valid.repeat(32))).is_ok());
    assert!(list(&format!("ll{}ee", valid.repeat(33))).is_err());
}

struct Disk;

impl FileIo for Disk {
    fn read(&self, _: u32, _: u64, buf: &mut [u8]) -> io::Result<()> {
        buf.copy_from_slice(b"abc");
        Ok(())
    }
    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("unexpected write")
    }
}

struct Tracker(SocketAddr);

impl Monitor for Tracker {
    fn allows_private_session(&self) -> bool {
        true
    }
    fn allows_private_peer(&self, address: SocketAddr) -> bool {
        self.0 == address
    }
}

fn denied<T>(result: io::Result<T>) {
    assert!(matches!(result, Err(e) if e.kind() == ErrorKind::PermissionDenied));
}

fn pair(listener: &TcpListener) -> io::Result<(TcpStream, TcpStream)> {
    let client = TcpStream::connect_timeout(&listener.local_addr()?, LIMIT)?;
    client.set_write_timeout(Some(LIMIT))?;
    client.set_read_timeout(Some(LIMIT))?;
    Ok((client, listener.accept()?.0))
}

#[test]
fn offline_checks_do_not_grant_private_download_or_upload_rights() -> io::Result<()> {
    let torrent = private()?;
    let meta = torrent.info.torrent()?;
    let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let mut options = SwarmOptions::default();
    denied(LiveStorage::new(meta, &layout, &Disk, &options, LIMIT));
    options.network.monitor = Some(Arc::new(Tracker(addr)));
    options.network.pex = true;
    denied(LiveStorage::new(meta, &layout, &Disk, &options, LIMIT));
    options.network.pex = false;
    options.network.scope = Scope::Public;
    denied(LiveStorage::new(meta, &layout, &Disk, &options, LIMIT));
    options.network.scope = Scope::Loopback;

    let mut local = tempfile::tempfile()?;
    denied(meta.download(addr, &mut local));
    local.write_all(b"abc")?;
    let parts = || -> io::Result<_> {
        Ok(vec![Part {
            file: local.try_clone()?,
            len: 3,
            selected: true,
        }])
    };
    denied(meta.download_to_disk(&[addr], parts()?, &options));
    denied(meta.download_swarm(&[addr], parts()?, &options));
    denied(meta.download_storage(&[], &layout, &Disk, &options, |_| {}));
    assert_eq!(local.metadata()?.len(), 3);
    let snapshot = meta.verify(&mut local)?;
    let (_client, stream) = pair(&listener)?;
    denied(snapshot.serve_one(stream));
    let disk = meta.check_storage(&layout, &Disk, &options, |_| {})?;
    assert!(disk.verified.has_piece(0));
    let (_client, stream) = pair(&listener)?;
    denied(
        disk.verified
            .serve_storage(stream, &layout, &Disk, |_| Ok(())),
    );
    let live = LiveStorage::new(meta, &layout, &Disk, &options, LIMIT)?;
    denied(live.download(&[addr], |_| {}));
    Ok(())
}

fn hello(hash: [u8; 20]) -> [u8; 68] {
    let mut bytes = [0; 68];
    bytes[..20].copy_from_slice(b"\x13BitTorrent protocol");
    bytes[28..48].copy_from_slice(&hash);
    bytes[48..].fill(42);
    bytes
}

#[test]
fn private_live_tcp_replies_only_to_the_authorized_address() -> io::Result<()> {
    let torrent = private()?;
    let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let (mut client, stream) = pair(&listener)?;
    let mut options = SwarmOptions::default();
    options.network.monitor = Some(Arc::new(Tracker(client.local_addr()?)));
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &Disk, &options, LIMIT)?;
    assert_eq!(live.download(&[], |_| {})?.reused_bytes, 3);

    let (mut stranger, unknown) = pair(&listener)?;
    stranger.write_all(&hello(torrent.hash))?;
    denied(live.serve(unknown, |_| panic!(), |_| panic!()));
    match stranger.read(&mut [0]) {
        Ok(0) => {}
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) => {}
        other => panic!("unexpected handshake response: {other:?}"),
    }
    let mut extended = hello(torrent.hash);
    extended[25] = 0x10; // even an authorized peer cannot opt into extensions
    client.write_all(&extended)?;
    client.shutdown(Shutdown::Write)?;
    let mut events = Vec::new();
    assert_eq!(
        live.serve(stream, |_| panic!(), |event| events.push(event))?,
        0
    );
    assert_eq!(events, [UploadEvent::Connected]);
    let mut reply = [0; 68];
    client.read_exact(&mut reply)?;
    assert_eq!(reply[20..28], [0; 8]);
    assert_eq!(reply[28..48], torrent.hash);
    Ok(())
}

#[test]
fn private_upload_rechecks_after_pacing_before_sending_a_piece() -> io::Result<()> {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Permit(SocketAddr, AtomicBool);
    impl Monitor for Permit {
        fn allows_private_session(&self) -> bool {
            true
        }
        fn allows_private_peer(&self, address: SocketAddr) -> bool {
            address == self.0 && self.1.load(Ordering::Acquire)
        }
    }
    let torrent = private()?;
    let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let (mut client, stream) = pair(&listener)?;
    let mut options = SwarmOptions::default();
    let permit = Arc::new(Permit(client.local_addr()?, AtomicBool::new(true)));
    options.network.monitor = Some(permit.clone());
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &Disk, &options, LIMIT)?;
    assert_eq!(live.download(&[], |_| {})?.reused_bytes, 3);
    client.write_all(&hello(torrent.hash))?;
    client.write_all(&[0, 0, 0, 1, 2])?;
    client.write_all(&[0, 0, 0, 13, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3])?;
    client.shutdown(Shutdown::Write)?;
    let mut events = Vec::new();
    denied(live.serve(
        stream,
        |n| {
            assert_eq!(n, 3);
            permit.1.store(false, Ordering::Release);
            Ok(())
        },
        |event| events.push(event),
    ));
    assert!(!permit.1.load(Ordering::Acquire));
    assert_eq!(events, [UploadEvent::Connected]);
    let mut bytes = Vec::new();
    client.read_to_end(&mut bytes)?;
    assert_eq!(&bytes[68..], &[0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1]);
    Ok(())
}

#[tokio::test]
async fn utp_admission_does_not_authorize_a_different_private_session() -> io::Result<()> {
    use librqbit_utp::{SocketOpts, UtpSocketUdp};
    use tokio::{io::AsyncWriteExt, time::timeout};

    timeout(LIMIT, async {
        let address: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let opts = SocketOpts::default();
        let _guard = opts.cancellation_token.clone().drop_guard();
        let socket = UtpSocketUdp::new_udp_with_opts(address, opts, Default::default())
            .await
            .map_err(io::Error::other)?;
        let mut listener = UtpListener::bind_private(
            address,
            Scope::Loopback,
            1,
            Arc::new(Tracker(socket.bind_addr())),
        )?;
        let torrent = private()?;
        let remote = listener.local_addr();
        let (peer, client) = tokio::join!(listener.accept(), async {
            let mut client = socket.connect(remote).await.map_err(io::Error::other)?;
            client.write_all(&hello(torrent.hash)).await?;
            io::Result::Ok(client)
        });
        let _client = client?;
        let peer = peer?;
        assert_eq!(peer.remote_addr(), socket.bind_addr());
        tokio::task::spawn_blocking(move || {
            // The admitting listener's tracker permission is not portable.
            let mut options = SwarmOptions::default();
            options.network.monitor = Some(Arc::new(Tracker(remote)));
            let layout = Layout::new(&torrent.info, &[(0, 3)], &[])?;
            let live = LiveStorage::new(torrent.info.torrent()?, &layout, &Disk, &options, LIMIT)?;
            live.download(&[], |_| {})?;
            denied(live.serve_utp(peer, |_| panic!(), |_| panic!()));
            io::Result::Ok(())
        })
        .await?
    })
    .await?
}
