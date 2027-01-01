use stratum_core::{Error, Input, Queue, Report, Settings, Status, Torrent};

#[test]
fn reconnect_is_explicit_idle_and_durable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut queue = Queue::open(&path).unwrap();
    let settings = Settings {
        auto_start: true,
        ..Settings::default()
    };
    queue.apply(0, Input::Configure(settings)).unwrap();
    let key = "a".to_owned();
    let mut torrent = Torrent::new(&key, "fixture.torrent");
    torrent.directory = Some(r"F:\data".into());
    torrent.files = vec![2];
    queue.apply(0, Input::Add(torrent)).unwrap();
    let run = queue.entries()[0].run_id().unwrap();
    let reconnect = |path: &str| Input::Reconnect {
        key: key.clone(),
        directory: path.to_owned(),
        clear_volume_error: true,
    };
    assert!(matches!(
        queue.apply(0, reconnect(r"G:\data")),
        Err(Error::Busy)
    ));
    queue
        .apply(1, Input::Report(run, Report::Progress { downloaded: 123 }))
        .unwrap();
    queue
        .apply(2, Input::Report(run, Report::Failed("offline".into())))
        .unwrap();
    assert!(queue.apply(3, reconnect("")).is_err());
    assert_eq!(
        queue.entries()[0].torrent().directory.as_deref(),
        Some(r"F:\data")
    );
    assert!(queue.apply(4, reconnect(r"G:\data")).unwrap().is_empty());
    drop(queue);
    let queue = Queue::open(&path).unwrap();
    let entry = &queue.entries()[0];
    assert_eq!(entry.status(), Status::Stopped);
    assert_eq!(entry.downloaded(), 123);
    assert_eq!(entry.torrent().directory.as_deref(), Some(r"G:\data"));
    assert_eq!(entry.torrent().files, vec![2]);
}
