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
            retained_bytes: 0,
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

#[test]
fn final_commit_preserves_intent_and_only_independent_seeds_survive_a_writer_crash() {
    use stratum_core::{Report, SessionOutcome, Status};
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("queue.sqlite");
    let keys = ["active", "first", "second", "paused"];
    let mut q = queue(&path, &keys);
    for key in ["first", "second"] {
        q.apply(0, Input::Resume(key.into())).unwrap();
        let seed = q.entries().iter().find(|e| e.torrent().key == key).unwrap();
        let done = Report::Completed { downloaded: 200 };
        q.apply(1, Input::Report(seed.run_id().unwrap(), done))
            .unwrap();
    }
    q.apply(2, Input::Resume("active".into())).unwrap();
    let active = q
        .entries()
        .iter()
        .find(|e| e.torrent().key == "active")
        .unwrap();
    let run = active.run_id().unwrap();
    q.note_uploaded(run, 501);
    let pending = [Input::Report(run, Report::Progress { downloaded: 29 })];
    let maps = HashMap::from([
        ("active".into(), vec![1]),
        ("first".into(), vec![2]),
        ("second".into(), vec![3]),
    ]);
    assert_eq!(q.finish_session(3, pending, &maps, true).unwrap().len(), 3);
    assert!(q.apply(4, Input::Tick).is_err());
    drop(q);
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.previous_session(), SessionOutcome::Clean);
    assert_eq!(q.take_shardis_checkpoints(), maps);
    let active = q
        .entries()
        .iter()
        .find(|e| e.torrent().key == "active")
        .unwrap();
    assert_eq!((active.downloaded(), active.uploaded()), (29, 501));
    assert_eq!(active.status(), Status::Queued);
    assert_eq!(q.apply(5, Input::Tick).unwrap().len(), 3);
    let paused = q
        .entries()
        .iter()
        .find(|e| e.torrent().key == "paused")
        .unwrap();
    assert_eq!(paused.status(), Status::Stopped);
    // Drop before any new per-file proof or final queue commit.
    drop(q);
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.previous_session(), SessionOutcome::Interrupted);
    for key in keys {
        assert_eq!(q.interrupted_writer(key), key == "active");
    }
    let restored = q.take_shardis_checkpoints();
    assert_eq!(restored.len(), 2);
    assert_eq!(restored["first"], [2]);
    assert_eq!(restored["second"], [3]);
}

#[test]
fn writer_admission_requires_a_durable_marker_even_for_an_unchanged_tick() {
    use stratum_core::Status;
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("queue.sqlite");
    let mut q = queue(&path, &["a"]);
    q.apply(0, Input::Resume("a".into())).unwrap();
    q.finish_session(1, [], &HashMap::new(), true).unwrap();
    drop(q);

    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER no_space BEFORE UPDATE OF writing ON queue_task_state
         WHEN NEW.writing = 1 BEGIN SELECT RAISE(ABORT, 'out of disk space'); END;",
        )
        .unwrap();
    let mut q = Queue::open(&path).unwrap();
    assert!(matches!(q.apply(2, Input::Tick), Err(Error::Storage(_))));
    assert_eq!(q.entries()[0].status(), Status::Queued);
    assert!(q.entries()[0].run_id().is_none());
}

#[test]
fn rejected_final_marker_rolls_back_progress_uploads_maps_and_outcome() {
    use stratum_core::{Report, SessionOutcome};
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("queue.sqlite");
    drop(queue(&path, &["a"]));
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER no_space BEFORE UPDATE OF outcome ON queue_session
         WHEN NEW.outcome = 'clean' BEGIN SELECT RAISE(ABORT, 'out of disk space'); END;",
        )
        .unwrap();
    let mut q = Queue::open(&path).unwrap();
    q.apply(0, Input::Resume("a".into())).unwrap();
    let run = q.entries()[0].run_id().unwrap();
    q.note_uploaded(run, 100);
    let maps = HashMap::from([("a".into(), vec![42])]);
    let progress = Input::Report(run, Report::Progress { downloaded: 23 });
    assert!(matches!(
        q.finish_session(1, [progress], &maps, true),
        Err(Error::Storage(_))
    ));
    assert_eq!(q.entries()[0].downloaded(), 0);
    drop(q);
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.previous_session(), SessionOutcome::Interrupted);
    assert!(q.interrupted_writer("a"));
    assert!(q.take_shardis_checkpoints().is_empty());
    assert_eq!(q.entries()[0].downloaded(), 0);
    assert_eq!(q.entries()[0].uploaded(), 0);
}

#[test]
fn failed_flush_does_not_publish_provisional_maps_or_a_clean_session() {
    use stratum_core::SessionOutcome;
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("queue.sqlite");
    let mut q = queue(&path, &["a"]);
    q.apply(0, Input::Resume("a".into())).unwrap();
    let maps = HashMap::from([("a".into(), vec![42])]);
    assert!(q.finish_session(1, [], &maps, false).unwrap().is_empty());
    drop(q);
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.previous_session(), SessionOutcome::Failed);
    assert!(q.interrupted_writer("a"));
    assert!(q.take_shardis_checkpoints().is_empty());
}

#[test]
fn valid_legacy_profile_keeps_its_one_use_map_without_claiming_clean_shutdown() {
    use stratum_core::SessionOutcome;
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("queue.sqlite");
    let mut q = queue(&path, &["a"]);
    let maps = HashMap::from([("a".into(), vec![42])]);
    q.save_shardis_checkpoints(&maps).unwrap();
    drop(q);
    Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE queue_session; DROP TABLE queue_task_state;")
        .unwrap();
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.previous_session(), SessionOutcome::Untracked);
    assert_eq!(q.take_shardis_checkpoints(), maps);
}
