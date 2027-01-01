//! Pure and hybrid BEP 52 over TCP in each direction. No public discovery.
use std::{
    fs,
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::Path,
    process::{Child, Command},
    sync::Mutex,
    thread::sleep,
    time::{Duration, Instant},
};

use shardis_engine::{
    magnet::Magnet,
    metainfo::TorrentFile,
    network::Scope,
    storage::{FileIo, Layout},
    wire::SwarmOptions,
};

struct Client(Child);

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn until<T>(mut f: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "peer timed out");
        sleep(Duration::from_millis(20));
    }
}

struct Files {
    bytes: Mutex<Vec<Option<Vec<u8>>>>,
    key: String,
}

impl FileIo for Files {
    fn check_torrent(&self, hash: &str) -> io::Result<()> {
        assert_eq!(hash, self.key);
        Ok(())
    }
    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let data = self.bytes.lock().unwrap();
        let file = data[id as usize].as_ref().expect("read from a padding gap");
        buf.copy_from_slice(&file[offset as usize..][..buf.len()]);
        Ok(())
    }
    fn write(&self, id: u32, offset: u64, buf: &[u8]) -> io::Result<()> {
        let mut data = self.bytes.lock().unwrap();
        let file = data[id as usize]
            .as_mut()
            .expect("write into a padding gap");
        file[offset as usize..][..buf.len()].copy_from_slice(buf);
        Ok(())
    }
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn pure_v2_exchange_skips_every_alignment_gap() -> Result<(), Box<dyn std::error::Error>> {
    exchange(false)
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn hybrid_exchange_checks_both_hashes_and_excludes_padding()
-> Result<(), Box<dyn std::error::Error>> {
    exchange(true)
}

fn exchange(hybrid: bool) -> Result<(), Box<dyn std::error::Error>> {
    let home = tempfile::tempdir()?;
    let root = home.path();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let python = std::env::var_os("PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
    let mut peer = Client(
        Command::new(python)
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_v2.py"))
            .arg(listener.local_addr()?.port().to_string())
            .arg(if hybrid { "hybrid" } else { "v2" })
            .current_dir(root)
            .spawn()?,
    );
    let ready = until(|| {
        assert!(
            peer.0.try_wait().unwrap().is_none(),
            "fixture creation failed"
        );
        fs::read(root.join("ready.bin")).ok()
    });
    let addr = SocketAddr::from((
        Ipv4Addr::LOCALHOST,
        u16::from_be_bytes(ready[..2].try_into()?),
    ));
    let start = if hybrid { 54 } else { 34 };
    // Resolve from only the advertised identifiers and the peer endpoint.
    // The independently created .torrent is a reference, never a layer source.
    let v2 = data_encoding::HEXLOWER.encode(&ready[2..34]);
    let mut link = format!("magnet:?xt=urn:btmh:1220{v2}&x.pe={addr}");
    if hybrid {
        let v1 = data_encoding::HEXLOWER.encode(&ready[34..54]);
        link.push_str(&format!("&xt=urn:btih:{v1}"));
    }
    let port = listener.local_addr()?.port();
    let resolved = Magnet::parse(&link)?.resolve(port, Duration::from_secs(8))?;
    assert_eq!(resolved.peers, [addr]);
    let cache = TorrentFile::from_magnet(&resolved)?;
    let torrent = TorrentFile::parse_for_session(&cache, Scope::Loopback)?;
    let reference = TorrentFile::parse_for_session(&ready[start..], Scope::Loopback)?;
    let info = &torrent.info;
    assert_eq!(info.full_hash(), reference.info.full_hash());
    assert_eq!(info.files(), reference.info.files());
    assert!(info.is_v2() && info.is_multi());
    assert_eq!(info.full_hash(), &ready[2..34]);
    assert_eq!(info.is_hybrid(), hybrid);
    if hybrid {
        assert_eq!(torrent.hash, ready[34..54]);
        assert_eq!(info.v1_hash(), Some(torrent.hash));
        assert_eq!(info.length(), 5 * 65536);
    } else {
        assert_eq!(torrent.hash, ready[2..22]);
        assert_eq!(info.v1_hash(), None);
    }
    let mut files = Vec::new();
    let bytes = info
        .files()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if f.padding {
                None
            } else {
                files.push((i as u32, f.len));
                Some(vec![0; f.len as usize])
            }
        })
        .collect();
    assert_eq!(
        files.iter().map(|p| p.1).collect::<Vec<_>>(),
        [32769, 154831, 0, 17]
    );
    let disk = Files {
        bytes: Mutex::new(bytes),
        key: data_encoding::HEXLOWER.encode(info.full_hash()),
    };
    let layout = Layout::new(info, &files, &[])?;
    let wire = info.torrent()?;
    let options = SwarmOptions {
        timeout: Duration::from_secs(25),
        ..Default::default()
    };
    let mut done = 0;
    let download = wire.download_storage(&[addr], &layout, &disk, &options, |p| {
        done = p.verified_piece_bytes
    })?;
    assert_eq!(done, 187617);
    assert_eq!(download.stats.network_bytes, done);
    assert_eq!(download.stats.hash_failures, 0);
    assert_eq!(done, info.payload_length());
    let expected = ["first.bin", "second.bin", "sub/empty", "sub/tail.bin"];
    for ((i, _), path) in files.iter().zip(expected) {
        let file = &info.files()[*i as usize];
        assert_eq!(file.path.join("/"), path);
        assert_eq!(
            *disk.bytes.lock().unwrap()[*i as usize].as_ref().unwrap(),
            fs::read(root.join("seed/set").join(path))?
        );
    }
    fs::write(root.join("downloaded"), [])?;
    listener.set_nonblocking(true)?;
    let stream = until(|| {
        assert!(peer.0.try_wait().unwrap().is_none(), "receiver quit early");
        match listener.accept() {
            Ok((socket, _)) => Some(socket),
            Err(e) if e.kind() == ErrorKind::WouldBlock => None,
            Err(e) => panic!("accept failed {e}"),
        }
    });
    stream.set_nonblocking(false)?;
    let sent = download
        .verified
        .serve_storage(stream, &layout, &disk, |_| Ok(()))?;
    assert_eq!(sent, done);
    assert!(until(|| peer.0.try_wait().unwrap()).success());
    Ok(())
}
