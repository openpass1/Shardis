use std::{collections::HashMap, path::Path};

use rusqlite::Connection;
use stratum_core::{
    Effect, EngineKind, Error, Input, OriginalSource, Queue, Report, RunId, Settings, Status,
    Torrent, Transfer,
};

fn original(ch: char) -> Torrent {
    let key = ch.to_string().repeat(40);
    let digest = "f".repeat(64);
    let source = format!(r"C:\cache\{key}.{digest}.original.torrent");
    let mut torrent = Torrent::new(key, source);
    torrent.directory = Some(r"D:\originals".into());
    torrent.original = Some(OriginalSource {
        files: vec!["я.bin".into(), "dir/part.bin".into()],
        digest,
        manifest_digest: "a".repeat(64),
    });
    torrent
}

fn start(effects: &[Effect]) -> RunId {
    let [
        Effect::Start {
            run,
            torrent,
            transfer: Transfer::Seed,
        },
    ] = effects
    else {
        panic!("expected exactly one seed start");
    };
    assert!(torrent.original.is_some() && torrent.files.is_empty());
    *run
}

fn version(path: &Path) -> i64 {
    Connection::open(path)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap()
}

#[test]
fn explicit_original_bypasses_auto_start_and_download_slots_but_not_verification() {
    let mut q = Queue::open(":memory:").unwrap();
    let settings = Settings {
        auto_start: false,
        default_directory: Some("downloads".into()),
        ..Settings::default()
    };
    q.apply(0, Input::Configure(settings.clone())).unwrap();
    let ordinary = Torrent::new("other", "other.torrent");
    q.apply(0, Input::Add(ordinary)).unwrap();
    q.apply(0, Input::Resume("other".into())).unwrap();
    let first = q.entries()[0].run_id();
    assert!(first.is_some());
    let run = start(&q.apply(1, Input::Add(original('a'))).unwrap());
    assert_eq!(q.settings(), &settings);
    assert_eq!(q.entries()[1].status(), Status::Seeding);
    let update = |report| Input::Report(run, report);
    let progress = update(Report::Progress { downloaded: 99 });
    q.apply(2, progress).unwrap();
    assert!(q.apply(400, Input::Tick).unwrap().is_empty());
    assert_eq!(q.entries()[0].run_id(), first);
    assert!(!q.entries()[1].complete());
    assert_eq!(q.entries()[1].downloaded(), 0);
    let completed = update(Report::Completed { downloaded: 99 });
    q.apply(401, completed).unwrap();
    assert!(q.entries()[1].complete());
    assert_eq!(q.entries()[1].downloaded(), 99);
    q.apply(402, update(Report::Checking)).unwrap();
    assert!(!q.entries()[1].complete());
    assert_eq!(q.entries()[1].downloaded(), 0);
}

#[test]
fn an_incomplete_or_failed_original_never_schedules_a_download() {
    let mut q = Queue::open(":memory:").unwrap();
    let t = original('a');
    let key = t.key.clone();
    let mut run = start(&q.apply(0, Input::Add(t)).unwrap());
    for report in [
        Report::VerifiedIncomplete { downloaded: 5 },
        Report::Completed { downloaded: 0 },
        Report::Invalidated("replaced".into()),
        Report::Failed("missing".into()),
        Report::Interrupted {
            downloaded: 7,
            failure: Some("lost".into()),
        },
    ] {
        let completed = Input::Report(run, Report::Completed { downloaded: 10 });
        q.apply(1, completed.clone()).unwrap();
        let effects = q.apply(2, Input::Report(run, report)).unwrap();
        if !effects.is_empty() {
            assert_eq!(effects, [Effect::Stop { run }]);
            assert_eq!(q.entries()[0].status(), Status::Stopping);
            assert!(q.apply(2, completed.clone()).unwrap().is_empty());
            let stopped = Input::Report(run, Report::Stopped);
            assert!(q.apply(3, stopped).unwrap().is_empty());
        }
        assert!(q.apply(500, Input::Tick).unwrap().is_empty());
        let entry = &q.entries()[0];
        assert!(!entry.complete() && !entry.forced());
        assert_eq!(entry.downloaded(), 0);
        assert!(matches!(entry.status(), Status::Failed(_)));
        run = start(&q.apply(501, Input::Resume(key.clone())).unwrap());
        assert!(q.apply(502, completed).unwrap().is_empty());
        assert!(!q.entries()[0].complete());
    }
}

#[test]
fn download_and_repair_commands_cannot_change_the_original() {
    let t = original('a');
    let key = t.key.clone();
    let mut q = Queue::open(":memory:").unwrap();
    let add = Input::AddAt {
        torrent: t.clone(),
        parent: "changed".into(),
        subfolder: true,
    };
    assert!(q.apply(0, add).is_err());
    assert_eq!(q.settings(), &Settings::default());
    let run = start(&q.apply(1, Input::Add(t.clone())).unwrap());
    for released in [Some(run), None] {
        for command in [
            Input::ChangeFiles {
                key: key.clone(),
                files: vec![1],
                released,
                retained_bytes: 0,
                resume: true,
            },
            Input::SetForced {
                key: key.clone(),
                enabled: true,
            },
            Input::Repair {
                key: key.clone(),
                file: Some(0),
            },
            Input::Repair {
                key: key.clone(),
                file: None,
            },
            Input::Checked {
                key: key.clone(),
                downloaded: 12,
                problem: None,
                seed: true,
            },
            Input::CheckFailed {
                key: key.clone(),
                reason: "external check".into(),
            },
        ] {
            assert!(q.apply(2, command).is_err());
            let entry = &q.entries()[0];
            assert_eq!(entry.torrent(), &t);
            assert_eq!(entry.run_id(), released);
            assert!(!entry.complete() && !entry.forced());
            assert_eq!(entry.repair_file(), None);
        }
        if released.is_some() {
            q.apply(3, Input::Stop(key.clone())).unwrap();
            q.apply(4, Input::Report(run, Report::Stopped)).unwrap();
        }
    }
}

#[test]
fn disabling_seeding_or_changing_engine_revokes_consent_across_restart() {
    for settings in [
        Settings {
            seed_after_completion: false,
            ..Settings::default()
        },
        Settings {
            engine: EngineKind::Rqbit,
            ..Settings::default()
        },
        Settings {
            engine: EngineKind::Libtorrent,
            ..Settings::default()
        },
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queue.sqlite");
        let mut q = Queue::open(&path).unwrap();
        let t = original('a');
        let resume = Input::Resume(t.key.clone());
        let run = start(&q.apply(0, Input::Add(t)).unwrap());
        let done = Input::Report(run, Report::Completed { downloaded: 10 });
        q.apply(0, done.clone()).unwrap();
        let effects = q.apply(1, Input::Configure(settings)).unwrap();
        assert_eq!(effects, [Effect::Stop { run }]);
        assert!(!q.entries()[0].complete());
        assert!(q.apply(2, done).unwrap().is_empty());
        assert!(q.apply(2, Input::Add(original('b'))).is_err());
        assert!(q.apply(2, resume.clone()).is_err());
        drop(q); // Exit while the old worker is draining.
        let mut q = Queue::open(&path).unwrap();
        assert!(q.apply(3, Input::Tick).unwrap().is_empty());
        assert!(q.apply(3, resume.clone()).is_err());
        let enable = Input::Configure(Settings::default());
        assert!(q.apply(4, enable).unwrap().is_empty());
        assert_eq!(q.entries()[0].status(), Status::Stopped);
        start(&q.apply(5, resume).unwrap());
        assert!(!q.entries()[0].complete());
    }
}

#[test]
fn restart_never_restores_readiness_or_a_fast_resume_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let t = original('a');
    let mut q = Queue::open(&path).unwrap();
    let run = start(&q.apply(0, Input::Add(t.clone())).unwrap());
    let done = Input::Report(run, Report::Completed { downloaded: 123 });
    q.apply(1, done.clone()).unwrap();
    let snapshots = HashMap::from([(t.key.clone(), vec![1, 2, 3])]);
    q.save_shardis_checkpoints(&snapshots).unwrap();
    drop(q);
    let db = Connection::open(&path).unwrap();
    let sql = "SELECT count(*) FROM shardis_checkpoints";
    assert_eq!(db.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    db.execute(
        "INSERT INTO shardis_checkpoints SELECT ?1, session, x'01' FROM profile",
        [&t.key],
    )
    .unwrap();
    drop(db);

    let mut q = Queue::open(&path).unwrap();
    assert!(q.take_shardis_checkpoints().is_empty());
    assert_eq!(q.entries()[0].torrent(), &t);
    assert!(!q.entries()[0].complete());
    assert_eq!(q.entries()[0].downloaded(), 0);
    let new = start(&q.apply(2, Input::Tick).unwrap());
    assert_ne!(new, run);
    assert!(q.apply(3, done).unwrap().is_empty());
    assert!(!q.entries()[0].complete());
}

#[test]
fn original_sources_require_a_matching_document_and_relative_windows_paths() {
    let mut q = Queue::open(":memory:").unwrap();
    let valid = original('a');
    let reject = |q: &mut Queue, t| {
        let result = q.apply(0, Input::Add(t));
        assert!(matches!(result, Err(Error::Invalid(_))));
    };
    for source in [
        "wrong.original.torrent".into(),
        format!("{}.torrent", valid.key),
        valid.source.replace(".original.", ".0.original."),
        valid.source.replace(".original.", ".01.original."),
        valid.source.replace(".original.", ".65536.original."),
    ] {
        let mut t = valid.clone();
        t.source = source;
        reject(&mut q, t);
    }
    for paths in [
        vec![],
        vec![""],
        vec!["a/../b"],
        vec!["/tmp/file"],
        vec![r"C:\secret"],
        vec!["x:stream"],
        vec!["dir/NUL.txt"],
        vec!["a//b"],
        vec!["Я", "я"],
        vec!["A/b", "a"],
    ] {
        let mut t = valid.clone();
        t.original.as_mut().unwrap().files = paths.into_iter().map(String::from).collect();
        reject(&mut q, t);
    }
    let mut t = valid.clone();
    t.original = None;
    reject(&mut q, t);
    let mut t = valid.clone();
    t.original.as_mut().unwrap().digest = "e".repeat(64);
    reject(&mut q, t);
    let mut t = valid.clone();
    t.directory = None;
    reject(&mut q, t);
    let mut t = valid.clone();
    t.files = vec![0];
    reject(&mut q, t);
    assert!(q.entries().is_empty());
    let mut t = valid;
    t.source = t.source.replace(".original.", ".65535.original.");
    start(&q.apply(1, Input::Add(t)).unwrap());
}

#[test]
fn schema_guard_is_atomic_and_only_needed_while_originals_exist() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    drop(Queue::open(&path).unwrap());
    assert_eq!(version(&path), 1);
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_add BEFORE INSERT ON queue
         BEGIN SELECT RAISE(ABORT, 'no'); END;",
    )
    .unwrap();
    drop(db);
    let mut q = Queue::open(&path).unwrap();
    assert!(q.apply(0, Input::Add(original('a'))).is_err());
    assert!(q.entries().is_empty());
    drop(q);
    assert_eq!(version(&path), 1);
    let db = Connection::open(&path).unwrap();
    db.execute("DROP TRIGGER reject_add", []).unwrap();
    drop(db);

    let mut q = Queue::open(&path).unwrap();
    for letter in ['a', 'b'] {
        let t = original(letter);
        let key = t.key.clone();
        let run = start(&q.apply(1, Input::Add(t)).unwrap());
        q.apply(2, Input::Stop(key)).unwrap();
        q.apply(3, Input::Report(run, Report::Stopped)).unwrap();
    }
    drop(q);
    for letter in ['a', 'b'] {
        assert_eq!(version(&path), 2);
        let mut q = Queue::open(&path).unwrap();
        q.apply(4, Input::Forget(original(letter).key)).unwrap();
    }
    assert_eq!(version(&path), 1);
    assert!(Queue::open(path).unwrap().entries().is_empty());
}

#[test]
fn disabling_an_enabled_profile_offline_cannot_revive_an_original() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = Queue::open(&path).unwrap();
    start(&q.apply(0, Input::Add(original('a'))).unwrap());
    drop(q);
    let db = Connection::open(&path).unwrap();
    db.execute(
        "UPDATE profile SET settings = ?1",
        [r#"{"engine":"Rqbit"}"#],
    )
    .unwrap();
    drop(db);
    let mut q = Queue::open(&path).unwrap();
    assert_eq!(q.entries()[0].status(), Status::Stopped);
    let restore = Input::Configure(Settings::default());
    assert!(q.apply(1, restore).unwrap().is_empty());
    drop(q);
    let mut q = Queue::open(&path).unwrap();
    assert!(q.apply(2, Input::Tick).unwrap().is_empty());
    assert_eq!(q.entries()[0].status(), Status::Stopped);
}

#[test]
fn reject_tampered_original_intent_and_schema_instead_of_downgrading() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let mut q = Queue::open(&path).unwrap();
    start(&q.apply(0, Input::Add(original('a'))).unwrap());
    drop(q);
    let db = Connection::open(&path).unwrap();
    db.pragma_update(None, "user_version", 1).unwrap();
    drop(db);
    assert!(matches!(Queue::open(&path), Err(Error::Invalid(_))));
    let db = Connection::open(&path).unwrap();
    db.pragma_update(None, "user_version", 2).unwrap();
    let sql = "SELECT job FROM queue";
    let raw: String = db.query_row(sql, [], |row| row.get(0)).unwrap();
    drop(db);
    for (field, value) in [
        ("repair_file", serde_json::json!(0)),
        ("repair_downloaded", serde_json::json!(1)),
        ("intent", serde_json::json!({"RetryAt": 5})),
    ] {
        let mut job: serde_json::Value = serde_json::from_str(&raw).unwrap();
        job[field] = value;
        let db = Connection::open(&path).unwrap();
        let sql = "UPDATE queue SET job = ?1";
        db.execute(sql, [job.to_string()]).unwrap();
        drop(db);
        assert!(matches!(Queue::open(&path), Err(Error::Invalid(_))));
    }
}

#[test]
fn reusing_a_download_key_cannot_supply_a_stale_resume_map() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queue.sqlite");
    let original = original('a');
    let t = Torrent::new(&original.key, "other.torrent");
    let old = serde_json::to_string(&t).unwrap();
    assert!(!old.contains("original"));
    assert_eq!(serde_json::from_str::<Torrent>(&old).unwrap(), t);
    let mut q = Queue::open(&path).unwrap();
    q.apply(0, Input::Add(t)).unwrap();
    let snapshots = HashMap::from([(original.key.clone(), vec![1])]);
    q.save_shardis_checkpoints(&snapshots).unwrap();
    drop(q);
    let mut q = Queue::open(&path).unwrap();
    q.apply(1, Input::Forget(original.key.clone())).unwrap();
    start(&q.apply(2, Input::Add(original)).unwrap());
    assert!(q.take_shardis_checkpoints().is_empty());
}
