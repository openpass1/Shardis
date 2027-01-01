use std::{collections::HashMap, path::Path, process::Command};

use rusqlite::Connection;
use stratum_core::{EngineKind, Error, Input, Queue, Settings, Torrent};

fn queue(path: &Path, keys: &[&str]) -> Queue {
    let mut q = Queue::open(path).unwrap();
    let settings = Settings {
        engine: EngineKind::Shardis,
        auto_start: false,
        ..Settings::default()
    };
    q.apply(0, Input::Configure(settings)).unwrap();
    for &key in keys {
        q.apply(0, Input::Add(Torrent::new(key, "fixture.torrent")))
            .unwrap();
    }
    q
}

fn saved_count(path: &Path) -> i64 {
    Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM shardis_checkpoints", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn checkpoints_are_consumed_once_for_known_keys_from_the_previous_session() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = queue(&path, &["a", "b", "stale"]);
    let mut data = HashMap::from([
        ("a".into(), vec![0, 0xff, 0, 42]),
        ("b".into(), vec![]),
        ("stale".into(), vec![3]),
        ("foreign".into(), vec![4]),
    ]);
    q.save_shardis_checkpoints(&data).unwrap();
    drop(q);
    assert_eq!(saved_count(&path), 3);
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "UPDATE shardis_checkpoints SET session = session - 1 WHERE key = 'stale';
         INSERT INTO shardis_checkpoints SELECT 'foreign', session, X'04' FROM profile;",
    )
    .unwrap();
    drop(db);

    data.remove("foreign");
    data.remove("stale");
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.take_shardis_checkpoints(), data);
    assert!(q.take_shardis_checkpoints().is_empty());
    drop(q);
    assert_eq!(saved_count(&path), 0);
    assert!(
        Queue::open(path)
            .unwrap()
            .take_shardis_checkpoints()
            .is_empty()
    );
}

#[test]
fn crash_before_shutdown_cannot_replay_checkpoints() {
    const CHILD: &str = "STRATUM_CORE_CHECKPOINT_CHILD_DB";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut q = Queue::open(path).unwrap();
        assert_eq!(q.take_shardis_checkpoints()["a"], [42]);
        // Skip all destructors, including SQLite connection cleanup.
        std::process::exit(42);
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = queue(&path, &["a"]);
    q.save_shardis_checkpoints(&HashMap::from([("a".into(), vec![42])]))
        .unwrap();
    drop(q);
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_before_shutdown_cannot_replay_checkpoints"])
        .env(CHILD, &path)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(42));
    assert_eq!(saved_count(&path), 0);
    let mut q = Queue::open(path).unwrap();
    assert!(q.take_shardis_checkpoints().is_empty());
    assert_eq!(q.entries()[0].torrent().key, "a");
}

#[test]
fn a_new_download_cannot_replay_a_previous_seed_proof_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = queue(&path, &["a"]);
    q.apply(0, Input::Resume("a".into())).unwrap();
    let run = q.entries()[0].run_id().unwrap();
    let done = stratum_core::Report::Completed { downloaded: 42 };
    q.apply(1, Input::Report(run, done)).unwrap();
    assert!(q.save_seed_proof(run, &[1, 2, 3]).unwrap());
    q.apply(
        2,
        Input::ChangeFiles {
            key: "a".into(),
            files: vec![1, 2],
            released: Some(run),
            resume: true,
        },
    )
    .unwrap();
    drop(q);
    assert_eq!(saved_count(&path), 1);
    let mut q = Queue::open(path).unwrap();
    assert!(!q.entries()[0].complete());
    assert!(q.take_shardis_checkpoints().is_empty());
}

#[test]
fn switching_engines_discards_checkpoints_on_both_read_and_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let data = HashMap::from([("a".into(), vec![1])]);
    let mut q = queue(&path, &["a"]);
    q.save_shardis_checkpoints(&data).unwrap();
    drop(q);
    // Simulate a profile edited by a version that predates checkpoints.
    Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE profile SET settings = json_set(settings, '$.engine', 'Rqbit')",
            [],
        )
        .unwrap();
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.settings().engine, EngineKind::Rqbit);
    assert!(q.take_shardis_checkpoints().is_empty());
    q.save_shardis_checkpoints(&data).unwrap();
    drop(q);
    assert_eq!(saved_count(&path), 0);
}

#[test]
fn failed_second_insert_rolls_back_the_whole_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    drop(queue(&path, &["a", "b"]));
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER reject_second BEFORE INSERT ON shardis_checkpoints
             WHEN NEW.key = 'b' BEGIN SELECT RAISE(ABORT, 'write failed'); END;",
        )
        .unwrap();
    let mut q = Queue::open(&path).unwrap();
    let data = HashMap::from([("a".into(), vec![1]), ("b".into(), vec![2])]);
    assert!(matches!(
        q.save_shardis_checkpoints(&data),
        Err(Error::Storage(_))
    ));
    drop(q);
    assert_eq!(saved_count(&path), 0);
    let mut q = Queue::open(path).unwrap();
    assert_eq!(q.entries().len(), 2);
    assert!(q.take_shardis_checkpoints().is_empty());
}

#[test]
fn per_job_and_total_limits_apply_to_saved_and_injected_blobs() {
    const LIMIT: usize = 4 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let keys = ["big", "a", "b", "c", "d", "e", "f", "g", "h", "extra"];
    let mut q = queue(&path, &keys);
    let mut data = HashMap::new();
    data.insert("big".into(), vec![0; LIMIT + 1]);
    for &key in &keys[1..9] {
        data.insert(key.into(), vec![1; LIMIT]);
    }
    data.insert("extra".into(), vec![2]);
    q.save_shardis_checkpoints(&data).unwrap();
    drop(data);
    drop(q);
    assert_eq!(saved_count(&path), 8);
    let db = Connection::open(&path).unwrap();
    db.execute(
        "INSERT INTO shardis_checkpoints SELECT 'big', session, zeroblob(?1) FROM profile",
        [(LIMIT + 1) as i64],
    )
    .unwrap();
    db.execute(
        "INSERT INTO shardis_checkpoints SELECT 'extra', session, X'02' FROM profile",
        [],
    )
    .unwrap();
    drop(db);
    let restored = Queue::open(path).unwrap().take_shardis_checkpoints();
    assert_eq!(restored.len(), 8);
    for &key in &keys[1..9] {
        assert_eq!(restored[key].len(), LIMIT);
    }
}
