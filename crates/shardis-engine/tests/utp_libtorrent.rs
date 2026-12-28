//! One download requires both libtorrent sources. Run with the libtorrent
//! 2.1.3 Python wheel and --test utp_libtorrent -- --ignored.

use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{
    metainfo::TorrentFile,
    network::{Network, PeerTransport},
    storage::Part,
    wire::SwarmOptions,
};

const PIECE: usize = 32768;
const TOTAL: usize = 9 * PIECE + 12345;
const LIMIT: Duration = Duration::from_secs(40);

struct Sources(Child);

impl Drop for Sources {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Sources {
    fn wait(&mut self, ready: Option<&Path>) -> io::Result<()> {
        let start = Instant::now();
        while start.elapsed() < LIMIT {
            if let Some(status) = self.0.try_wait()? {
                if ready.is_none() && status.success() {
                    return Ok(());
                }
                return Err(io::Error::other(format!("libtorrent exited: {status}")));
            }
            if let Some(path) = ready
                && path.try_exists()?
            {
                return Ok(());
            }
            thread::sleep(Duration::from_millis(25));
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "libtorrent timed out",
        ))
    }
}

#[test]
#[ignore = "requires Python with libtorrent 2.1.3"]
fn disjoint_tcp_and_utp_sources_complete_one_swarm() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let python = std::env::var_os("PYTHON")
        .unwrap_or_else(|| if cfg!(windows) { "python" } else { "python3" }.into());
    let mut sources = Sources(
        Command::new(python)
            .arg("-B")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lt_utp.py"))
            .arg(PIECE.to_string())
            .arg(TOTAL.to_string())
            .current_dir(root)
            .spawn()?,
    );
    let ready = root.join("ready.bin");
    sources.wait(Some(&ready))?;
    let record = fs::read(ready)?;
    assert!(record.len() > 4);
    let peers = [[record[0], record[1]], [record[2], record[3]]]
        .map(|bytes| SocketAddr::from((Ipv4Addr::LOCALHOST, u16::from_be_bytes(bytes))));
    assert_ne!(peers[0], peers[1]);
    let torrent = TorrentFile::parse(&record[4..])?;
    assert_eq!(torrent.info.length(), TOTAL as u64);
    let options = SwarmOptions {
        network: Network {
            transport: PeerTransport::TcpThenUtp,
            ..Network::default()
        },
        timeout: LIMIT,
        request_timeout: Duration::from_secs(15),
        ..SwarmOptions::default()
    };
    let path = root.join("received.bin");
    let part = Part {
        file: fs::File::options()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?,
        len: TOTAL as u64,
        selected: true,
    };
    let result = torrent
        .info
        .torrent()?
        .download_swarm(&peers, vec![part], &options)?;
    assert_eq!(result.stats.addresses, peers);
    assert_eq!(result.stats.reused_bytes, 0);
    assert_eq!(result.stats.network_bytes, TOTAL as u64);
    assert_eq!(result.stats.hash_failures, 0);
    let expected: Vec<_> = (0..TOTAL).map(|i| (i % 251 + 1) as u8).collect();
    let mut by_peer = [0; 2];
    for (index, piece) in expected.chunks(PIECE).enumerate() {
        assert!(result.verified.has_piece(index as u32));
        by_peer[index % 2] += piece.len() as u64;
    }
    assert_eq!(result.stats.by_peer, by_peer);
    assert!(fs::read(path)? == expected, "downloaded bytes differ");
    fs::write(root.join("received"), [])?;
    sources.wait(None)
}
