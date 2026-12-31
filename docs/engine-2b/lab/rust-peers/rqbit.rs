use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, Session, SessionOptions,
    create_torrent, spawn_utils::BlockingSpawner,
};
use std::{env, fs, net::SocketAddr, path::Path};

#[tokio::main(worker_threads = 2)]
async fn main() {
    let args: Vec<_> = env::args().collect();
    if args[1] == "create" {
        let options = CreateTorrentOptions {
            piece_length: Some(args.get(4).map_or(32768, |n| n.parse().unwrap())),
            #[cfg(bolt)]
            format: match args.get(5).map(String::as_str) {
                Some("v2") => librqbit::TorrentFormat::V2,
                Some("hybrid") => librqbit::TorrentFormat::Hybrid,
                _ => librqbit::TorrentFormat::V1,
            },
            ..Default::default()
        };
        #[cfg(bolt)]
        let options = if let (Some(site), Some(label)) = (args.get(6), args.get(7)) {
            CreateTorrentOptions {
                private: true,
                source: Some(site.clone()),
                trackers: vec![format!("http://127.0.0.1:8081/announce?demo={label}")],
                ..options
            }
        } else {
            options
        };
        let result = create_torrent(Path::new(&args[2]), options, &BlockingSpawner::new(1))
            .await
            .unwrap();
        fs::write(&args[3], result.as_bytes().unwrap()).unwrap();
        return;
    }
    let addr: SocketAddr = args[3].parse().unwrap();
    assert!(addr.ip().is_loopback());
    let session = Session::new_with_opts(
        args[2].clone().into(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ipv4_only: true,
            listen: None,
            #[cfg(bolt)]
            encryption: librqbit::EncryptionMode::Off,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(fs::read(&args[1]).unwrap()),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![addr]),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_completed().await.unwrap();
    session.stop().await;
}
