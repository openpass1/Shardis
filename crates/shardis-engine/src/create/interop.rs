//! Publish a verified seed to an initially empty tracker. The other process
//! receives just the newly encoded torrent and a test case name.
use std::{
    fs,
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, TcpListener, TcpStream},
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};

use percent_encoding::percent_decode_str;
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use tokio::net::TcpSocket;

use super::{FileSpec, Plan, PublicTracker, Scope, TorrentFile};
use crate::tracker::{Announce, announce};

const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
const IO_LIMIT: Duration = Duration::from_secs(5);

struct Receiver(Child);

impl Drop for Receiver {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Receiver {
    fn start(dir: &Path, case: &str) -> io::Result<Self> {
        let python = std::env::var_os("PYTHON")
            .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let child = Command::new(python)
            .args(["-I", "-B"])
            .arg(root.join("src/create/receiver.py"))
            .arg(case)
            .current_dir(dir)
            .spawn()?;
        Ok(Self(child))
    }

    fn finish(mut self, deadline: Instant) -> io::Result<()> {
        loop {
            if let Some(status) = self.0.try_wait()? {
                assert!(status.success(), "libtorrent receiver failed with {status}");
                return Ok(());
            }
            tick(deadline)?;
        }
    }
}

fn tick(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(ErrorKind::TimedOut.into());
    }
    thread::sleep(Duration::from_millis(10));
    Ok(())
}

fn accept(listener: &TcpListener, deadline: Instant) -> io::Result<TcpStream> {
    listener.set_nonblocking(true)?;
    loop {
        match listener.accept() {
            Ok((socket, from)) => {
                assert_eq!(from.ip(), LOCAL);
                socket.set_nonblocking(false)?;
                return Ok(socket);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => tick(deadline)?,
            Err(e) => return Err(e),
        }
    }
}

struct Publisher {
    id: Vec<u8>,
    port: u16,
}

// The first Started must come from a complete seed. Only a different
// peer with the same info hash and data left may learn the recorded port.
fn registration(
    mut socket: TcpStream,
    hash: [u8; 20],
    publisher: Option<&Publisher>,
) -> io::Result<Publisher> {
    socket.set_read_timeout(Some(IO_LIMIT))?;
    socket.set_write_timeout(Some(IO_LIMIT))?;
    let mut buffer = [0; 8192];
    let mut len = 0;
    while !buffer[..len].ends_with(b"\r\n\r\n") {
        let n = socket.read(&mut buffer[len..])?;
        assert!(n > 0, "missing or oversized tracker request");
        len += n;
    }
    let query = std::str::from_utf8(&buffer[..len])
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .strip_prefix("GET /announce?")
        .unwrap()
        .strip_suffix(" HTTP/1.1")
        .unwrap();
    let field = |key: &str| {
        let mut values = query
            .split('&')
            .filter_map(|s| s.split_once('='))
            .filter(|(k, _)| *k == key)
            .map(|(_, v)| v);
        let value = values.next().expect("missing announce field");
        assert!(values.next().is_none());
        value
    };
    assert_eq!(field("event"), "started");
    assert!(percent_decode_str(field("info_hash")).eq(hash));
    let id: Vec<_> = percent_decode_str(field("peer_id")).collect();
    assert_eq!(id.len(), 20);
    let port = field("port").parse::<u16>().unwrap();
    assert_ne!(port, 0);
    let left = field("left").parse::<u64>().unwrap();
    let mut body = b"d8:intervali600e5:peers".to_vec();
    if let Some(seed) = publisher {
        assert!(id != seed.id && left > 0);
        body.extend_from_slice(b"6:");
        body.extend(LOCAL.octets());
        body.extend(seed.port.to_be_bytes());
    } else {
        assert_eq!(left, 0);
        body.extend_from_slice(b"0:");
    }
    body.push(b'e');
    write!(
        socket,
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    socket.write_all(&body)?;
    Ok(Publisher { id, port })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Download,
    TrackerDown,
    PortClosed,
}

fn exercise(case: Case) -> io::Result<()> {
    let tracker = TcpListener::bind((LOCAL, 0))?;
    let listener = TcpListener::bind((LOCAL, 0))?;
    // Reserve a TCP port without listening. Dropping a listener instead
    // would let another parallel test acquire the port during the probe.
    let closed = TcpSocket::new_v4()?;
    closed.bind((LOCAL, 0).into())?;
    let address = if case == Case::TrackerDown {
        closed.local_addr()?
    } else {
        tracker.local_addr()?
    };
    let url = format!("http://{address}/announce");
    assert!(PublicTracker::parse(&url).is_err());
    let data: Vec<u8> = (0..98_511).map(|i| (i % 251) as u8).collect();
    let split = 16_379;
    let files = [
        FileSpec {
            path: vec!["a.bin".into()],
            len: split as u64,
            padding: false,
        },
        FileSpec {
            path: vec!["dir".into(), "хвост.bin".into()],
            len: (data.len() - split) as u64,
            padding: false,
        },
    ];
    let plan = Plan::build(
        "bundle",
        true,
        &files,
        None,
        Some((Scope::Loopback, &url)),
        "loopback",
    )?;
    let hashes: Vec<[u8; 20]> = data
        .chunks(plan.piece_size() as usize)
        .map(|part| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, part)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect();
    let raw = plan.encode(&hashes)?;
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("created.torrent"), &raw)?;
    let source = TorrentFile::parse_for_session(&raw, Scope::Loopback)?;
    assert_eq!(source.trackers.len(), 1);
    let mut input = tempfile::tempfile()?;
    input.write_all(&data)?;
    let seed = source.info.torrent()?.verify(&mut input)?;
    let port = if case == Case::PortClosed {
        closed.local_addr()?.port()
    } else {
        listener.local_addr()?.port()
    };
    let request = Announce::new(source.hash, port, 0)?;
    let publish = || announce(&source.trackers[0], &request, IO_LIMIT);
    let publisher = if case == Case::TrackerDown {
        assert!(publish().is_err());
        None
    } else {
        let record = thread::scope(|scope| {
            let response = scope.spawn(publish);
            let socket = accept(&tracker, Instant::now() + IO_LIMIT)?;
            let record = registration(socket, source.hash, None)?;
            assert!(response.join().unwrap()?.peers.is_empty());
            Ok::<_, io::Error>(record)
        })?;
        assert_eq!(record.port, port);
        Some(record)
    };

    let scenario = match case {
        Case::Download => "download",
        Case::PortClosed => "port-closed",
        Case::TrackerDown => "tracker-down",
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let child = Receiver::start(dir.path(), scenario)?;
    if let Some(record) = publisher {
        registration(accept(&tracker, deadline)?, source.hash, Some(&record))?;
    }
    drop(tracker);
    if case == Case::Download {
        let sent = seed.serve_one(accept(&listener, deadline)?)?;
        assert!(sent >= data.len() as u64);
    }
    child.finish(deadline)?;
    if case == Case::Download {
        let folder = dir.path().join("bundle");
        assert!(fs::read(folder.join("a.bin"))? == data[..split]);
        assert!(fs::read(folder.join("dir/хвост.bin"))? == data[split..]);
    }
    Ok(())
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn libtorrent_downloads_the_created_directory_by_tracker_only() -> io::Result<()> {
    exercise(Case::Download)
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn libtorrent_reports_an_unavailable_tracker() -> io::Result<()> {
    exercise(Case::TrackerDown)
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn libtorrent_reports_the_closed_seed_port_after_discovery() -> io::Result<()> {
    exercise(Case::PortClosed)
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn libtorrent_and_hashlib_check_the_created_v2_tree_and_layers() -> io::Result<()> {
    let files = [
        FileSpec {
            path: vec!["a".into()],
            len: 3,
            padding: false,
        },
        FileSpec {
            path: vec!["dir".into(), "tail".into()],
            len: 4 * 16_384 + 3,
            padding: false,
        },
    ];
    let plan = Plan::new_v2("bundle", true, &files, Some(32_768), None, "")?;
    let mut hasher = plan.hasher();
    hasher.update(b"abc")?;
    for value in 0..4 {
        hasher.update(&[value; 16_384])?;
    }
    hasher.update(b"end")?;
    let dir = tempfile::tempdir()?;
    fs::write(dir.path().join("created.torrent"), hasher.finish()?)?;
    let child = Receiver::start(dir.path(), "verify-v2")?;
    child.finish(Instant::now() + IO_LIMIT)
}
