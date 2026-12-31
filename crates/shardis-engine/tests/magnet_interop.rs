//! Both clients have to learn the other end's TCP port from the same
//! isolated BEP 5 node. No tracker, direct peer hint or saved DHT state.
use std::{
    fs,
    io::{self, ErrorKind, Read, Seek, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::atomic::AtomicBool,
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{dht, magnet::Magnet, metainfo::TorrentFile, network::Scope};

const LOOKUP: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(20);

struct Partner {
    child: Child,
    dir: PathBuf,
    deadline: Instant,
}

impl Drop for Partner {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Partner {
    fn start(dir: &Path, args: &[&str]) -> io::Result<Self> {
        let python = std::env::var_os("PYTHON")
            .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let child = Command::new(python)
            .arg("-B")
            .arg(root.join("tests/magnet_interop/peer.py"))
            .args(args)
            .current_dir(dir)
            .spawn()?;
        Ok(Self {
            child,
            dir: dir.to_owned(),
            deadline: Instant::now() + Duration::from_secs(40),
        })
    }

    fn poll(&mut self) -> io::Result<()> {
        if let Some(status) = self.child.try_wait()? {
            panic!("test partner exited early with {status}");
        }
        assert!(Instant::now() < self.deadline, "test partner timed out");
        thread::sleep(POLL);
        Ok(())
    }

    fn wait_for(&mut self, marker: &str) -> io::Result<()> {
        while !self.dir.join(marker).exists() {
            self.poll()?;
        }
        Ok(())
    }

    fn accept(&mut self, listener: &TcpListener) -> io::Result<TcpStream> {
        listener.set_nonblocking(true)?;
        loop {
            match listener.accept() {
                Ok((socket, from)) => {
                    assert_eq!(from.ip(), Ipv4Addr::LOCALHOST);
                    socket.set_nonblocking(false)?;
                    return Ok(socket);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => self.poll()?,
                Err(e) => return Err(e),
            }
        }
    }

    fn finish(self) -> io::Result<()> {
        fs::write(self.dir.join("done"), [])?;
        self.wait_success()
    }

    fn wait_success(mut self) -> io::Result<()> {
        loop {
            if let Some(status) = self.child.try_wait()? {
                assert!(status.success(), "test partner failed with {status}");
                return Ok(());
            }
            assert!(Instant::now() < self.deadline, "test partner did not exit");
            thread::sleep(POLL);
        }
    }
}

fn router(root: &Path, uri: &str) -> io::Result<(Partner, SocketAddr)> {
    let mut node = Partner::start(root, &["router", uri])?;
    node.wait_for("port")?;
    let port = fs::read_to_string(root.join("port"))?;
    let port = port.parse::<u16>().unwrap();
    assert_ne!(port, 0);
    Ok((node, (Ipv4Addr::LOCALHOST, port).into()))
}

struct Fixture {
    data: Vec<u8>,
    info: Vec<u8>,
    torrent: Vec<u8>,
    uri: String,
}

fn fixture() -> Fixture {
    const PIECE: usize = 32768;
    let data: Vec<u8> = (0..5 * PIECE + 719).map(|i| (i % 251) as u8).collect();
    let mut info = format!(
        "d6:lengthi{}e4:name11:payload.bin12:piece lengthi{PIECE}e6:pieces{}:",
        data.len(),
        data.len().div_ceil(PIECE) * 20
    )
    .into_bytes();
    for piece in data.chunks(PIECE) {
        info.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
    }
    // Require two BEP 9 blocks and exact preservation of an opaque field.
    info.extend(b"7:unknown16384:");
    info.extend([42; 16384]);
    info.push(b'e');
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &info);
    let btih = data_encoding::HEXLOWER.encode(hash.as_ref());
    Fixture {
        data,
        torrent: [b"d4:info".as_slice(), &info, b"e"].concat(),
        info,
        uri: format!("magnet:?xt=urn:btih:{btih}"),
    }
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn libtorrent_finds_a_shardis_seed_from_btih_alone() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let case = fixture();
    let mut input = tempfile::tempfile()?;
    input.write_all(&case.data)?;
    let source = TorrentFile::parse_for_session(&case.torrent, Scope::Loopback)?;
    let seed = source.info.torrent_with_metadata()?.verify(&mut input)?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let (mut node, address) = router(root.path(), &case.uri)?;
    dht::discover(
        Scope::Loopback,
        &source,
        &[address],
        Some(listener.local_addr()?.port()),
        LOOKUP,
        &AtomicBool::new(false),
        &AtomicBool::new(true),
    )?;
    node.wait_for("announced")?;

    let target = tempfile::tempdir()?;
    let port = address.port().to_string();
    let mut peer = Partner::start(target.path(), &["receive", &case.uri, &port])?;
    let sent = seed.serve_one(peer.accept(&listener)?)?;
    assert!(sent >= case.data.len() as u64);
    peer.wait_success()?;
    node.finish()?;
    assert!(fs::read(target.path().join("received.info"))? == case.info);
    assert!(fs::read(target.path().join("payload.bin"))? == case.data);
    Ok(())
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn shardis_finds_a_libtorrent_seed_from_btih_alone() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let case = fixture();
    let (mut node, address) = router(root.path(), &case.uri)?;
    let seed = tempfile::tempdir()?;
    fs::write(seed.path().join("payload.bin"), &case.data)?;
    fs::write(seed.path().join("source.torrent"), &case.torrent)?;
    let port = address.port().to_string();
    let peer = Partner::start(seed.path(), &["seed", &case.uri, &port])?;
    node.wait_for("announced")?;

    let link = Magnet::parse_in(Scope::Loopback, &case.uri)?;
    assert!(!link.has_sources());
    let resolved = link.resolve_public(
        &[address],
        LOOKUP,
        &AtomicBool::new(false),
        &AtomicBool::new(true),
    )?;
    assert!(resolved.trackers.is_empty());
    assert!(resolved.raw_info == case.info);
    assert!(TorrentFile::from_magnet(&resolved)? == case.torrent);
    assert_eq!(resolved.peers.len(), 1);
    let remote = resolved.peers[0];
    assert_eq!(remote.ip(), Ipv4Addr::LOCALHOST);
    let mut output = tempfile::tempfile()?;
    resolved.info.torrent()?.download(remote, &mut output)?;
    peer.finish()?;
    node.finish()?;
    output.rewind()?;
    let mut received = Vec::new();
    output.read_to_end(&mut received)?;
    assert!(received == case.data);
    Ok(())
}
