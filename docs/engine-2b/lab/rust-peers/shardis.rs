use shardis_engine::{metainfo::TorrentFile, storage::Part, wire::SwarmOptions};
use std::{env, fs, net::SocketAddr, path::Path};

fn main() -> std::io::Result<()> {
    let args: Vec<_> = env::args().collect();
    let meta = TorrentFile::parse(&fs::read(&args[1])?)?;
    let addr: SocketAddr = args[3].parse().unwrap();
    assert!(addr.ip().is_loopback());
    let part = Part {
        len: meta.info.length(),
        selected: true,
        file: fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(Path::new(&args[2]).join("payload.bin"))?,
    };
    meta.info.torrent()?.download_to_disk(
        &[addr],
        vec![part],
        &SwarmOptions::default(),
    )?;
    Ok(())
}
