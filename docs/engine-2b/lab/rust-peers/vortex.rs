use heapless::spsc;
use std::{env, net::TcpListener, thread, time::Duration};
use vortex_bittorrent::{Command, Config, PeerId, State, Torrent, TorrentEvent, TorrentMetadata};

fn main() {
    let args: Vec<_> = env::args().collect();
    let metadata = TorrentMetadata::read_from_file(&args[1]).unwrap();
    let mut torrent = Torrent::new(
        State::from_metadata_and_root(
            PeerId::generate(),
            metadata,
            args[2].clone().into(),
            Config::default(),
        )
        .unwrap(),
    );
    assert!(!torrent.is_complete());
    let (tx, rx) = std::sync::mpsc::sync_channel(64);
    let mut events = spsc::Queue::<TorrentEvent, 512>::new();
    let (writer, mut reader) = events.split();
    assert!(args[3].starts_with("127.0.0.1:"));
    tx.send(Command::ConnectToPeers(vec![args[3].parse().unwrap()])).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    thread::scope(move |scope| {
        let worker = scope.spawn(move || {
            torrent.start(writer, rx, listener).unwrap();
        });
        loop {
            while let Some(event) = reader.dequeue() {
                if matches!(event, TorrentEvent::TorrentComplete) {
                    tx.send(Command::Stop).unwrap();
                    return;
                }
            }
            assert!(!worker.is_finished(), "event loop stopped before completion");
            thread::sleep(Duration::from_millis(1));
        }
    });
}
