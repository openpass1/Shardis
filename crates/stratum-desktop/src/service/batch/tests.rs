use std::{fs, path::Path, sync::atomic::AtomicBool};

use shardis::{files::creator::Source, metainfo::Preview};
use stratum_core::{EngineKind, Queue, Torrent};

use super::*;

async fn open(home: &Path) -> Result<Engine> {
    let profile = home.join("profile");
    fs::create_dir(&profile)?;
    fs::create_dir(home.join("downloads"))?;
    let mut queue = Queue::open(profile.join("queue.db"))?;
    let mut settings = queue.settings().clone();
    settings.engine = EngineKind::Shardis;
    settings.shardis_dht = false;
    settings.shardis_port_mapping = false;
    settings.auto_start = false;
    settings.seed_after_completion = true;
    settings.max_downloads = std::num::NonZeroU32::new(1);
    queue.apply(0, Input::Configure(settings))?;
    Engine::open(queue, &profile).await
}

fn preview(home: &Path, name: &str) -> Result<Preview> {
    let stop = AtomicBool::new(false);
    let path = home.join(name);
    fs::write(&path, b"data")?;
    Source::scan(&path, &stop)?
        .prepare(&[0], &Default::default())?
        .save(&home.join(format!("{name}.torrent")), &stop, |_| {})
}

async fn add(engine: &mut Engine, home: &Path, name: &str, reused: bool) -> Result<String> {
    let preview = preview(home, name)?;
    let target = home.join("downloads");
    if reused {
        fs::write(target.join(name), b"data")?;
    }
    let plan = engine.plan(&preview, &target, vec![0], false)?;
    engine.commit(&preview, plan).await?;
    if !reused {
        fs::write(target.join(name), b"data")?;
    }
    Ok(preview.meta.key.clone())
}

fn has(engine: &Engine, key: &str) -> bool {
    engine
        .queue
        .entries()
        .iter()
        .any(|e| e.torrent().key == key)
}

#[tokio::test]
async fn removal_accepts_only_the_frozen_visible_incarnations_once() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = open(home.path()).await?;
    for id in 1..=8 {
        engine
            .queue
            .apply(0, Input::Add(Torrent::new(id.to_string(), "source")))?;
    }
    // The Shift/Ctrl example from #57, plus a duplicated key.
    let keys: Vec<String> = [2, 4, 5, 8, 2].into_iter().map(|n| n.to_string()).collect();
    let mut pending = Some(Group::select(
        &mut engine,
        1,
        Action::Remove,
        4,
        keys.clone(),
    ));
    assert_eq!(pending.as_ref().unwrap().targets.len(), 4);
    assert!(take_approval(&mut pending, 0, false).is_none());
    assert!(take_approval(&mut pending, 1, true).is_none());
    let cancelled = pending.take().unwrap();
    assert!(take_approval(&mut pending, 1, false).is_none());
    // Changing the active filter invalidates the entire prompt.
    let report = cancelled.execute(&mut engine, 0).await;
    assert_eq!((report.accepted, report.skipped), (0, 4));

    pending = Some(Group::select(&mut engine, 2, Action::Remove, 4, keys));
    engine.remove("4".into(), false).await?;
    engine
        .queue
        .apply(0, Input::Add(Torrent::new("4", "source")))?;
    engine
        .queue
        .apply(0, Input::Add(Torrent::new("9", "source")))?;
    engine.queue.apply(
        0,
        Input::CheckFailed {
            key: "8".into(),
            reason: "changed".into(),
        },
    )?;
    let group = take_approval(&mut pending, 2, false).unwrap();
    let report = group.execute(&mut engine, 4).await;
    assert_eq!((report.accepted, report.skipped, report.failed), (2, 2, 0));
    assert!(take_approval(&mut pending, 2, false).is_none());
    for id in 1..=9 {
        assert_eq!(has(&engine, &id.to_string()), !matches!(id, 2 | 5));
    }
    engine.shutdown().await
}

#[tokio::test]
async fn purge_counts_only_owned_data_and_preserves_imports_reused_and_changed_files() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let mut engine = open(home).await?;
    let owned = add(&mut engine, home, "owned", false).await?;
    let changed = add(&mut engine, home, "changed", false).await?;
    let reused = add(&mut engine, home, "reused", true).await?;
    let source = preview(home, "original")?;
    let original = source.meta.key.clone();
    let approved = engine.original_context()?.check(
        source,
        &home.join("original"),
        &AtomicBool::new(false),
        |_| {},
    )?;
    engine.import_original(approved, false, false).await?;

    let keys = vec![
        owned.clone(),
        changed.clone(),
        reused.clone(),
        original.clone(),
    ];
    let group = Group::select(&mut engine, 1, Action::Purge, 0, keys);
    assert_eq!(group.report.skipped, 1);
    assert_eq!(group.targets.len(), 3);
    assert!(group.prompt(&engine).1.contains(&view::bytes(8)));
    fs::write(home.join("downloads/changed"), b"keep this new content")?;
    let mut pending = Some(group);
    let report = take_approval(&mut pending, 1, true)
        .unwrap()
        .execute(&mut engine, 0)
        .await;
    assert_eq!((report.accepted, report.skipped, report.failed), (2, 1, 1));
    assert!(!report.publish(&mut engine).is_empty());
    assert!(take_approval(&mut pending, 1, true).is_none());
    assert!(!has(&engine, &owned) && !has(&engine, &reused));
    assert!(has(&engine, &changed) && has(&engine, &original));
    assert!(!home.join("downloads/owned").exists());
    assert_eq!(
        fs::read(home.join("downloads/changed"))?,
        b"keep this new content"
    );
    assert_eq!(fs::read(home.join("downloads/reused"))?, b"data");
    assert_eq!(fs::read(home.join("original"))?, b"data");

    let group = Group::select(&mut engine, 2, Action::Remove, 0, vec![original, changed]);
    assert!(group.prompt(&engine).1.contains(&view::bytes(8)));
    assert_eq!(group.execute(&mut engine, 0).await.accepted, 2);
    assert_eq!(fs::read(home.join("original"))?, b"data");
    assert_eq!(
        fs::read(home.join("downloads/changed"))?,
        b"keep this new content"
    );
    engine.shutdown().await
}

#[tokio::test]
async fn newly_shared_path_is_rechecked_before_group_delete() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let mut engine = open(home).await?;
    let key = add(&mut engine, home, "shared", false).await?;
    let other = add(&mut engine, home, "independent", false).await?;
    let group = Group::select(
        &mut engine,
        1,
        Action::Purge,
        0,
        vec![key.clone(), other.clone()],
    );
    assert_eq!(group.targets.len(), 2);

    // Simulate overlapping paths restored from an older profile.
    let mut alias = engine
        .queue
        .entries()
        .iter()
        .find(|e| e.torrent().key == key)
        .unwrap()
        .torrent()
        .clone();
    alias.key = "a".repeat(40);
    engine
        .meta
        .insert(alias.key.clone(), engine.meta[&key].clone());
    engine.queue.apply(0, Input::Add(alias))?;
    let report = group.execute(&mut engine, 0).await;
    assert_eq!((report.accepted, report.failed), (1, 1));
    assert!(has(&engine, &key) && !has(&engine, &other));
    assert_eq!(fs::read(home.join("downloads/shared"))?, b"data");
    engine.shutdown().await
}

#[tokio::test]
async fn a_pause_revokes_permission_for_writes_while_confirming_removal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let mut engine = open(home).await?;
    let key = add(&mut engine, home, "paused", false).await?;
    let other = add(&mut engine, home, "other", false).await?;

    // Drive the real scheduler without starting a network worker.
    engine.queue.apply(0, Input::Resume(key.clone()))?;
    let run = engine
        .queue
        .entries()
        .iter()
        .find(|e| e.torrent().key == key)
        .unwrap()
        .run_id()
        .unwrap();
    let group = Group::select(
        &mut engine,
        1,
        Action::Purge,
        0,
        vec![key.clone(), other.clone()],
    );
    engine.queue.apply(0, Input::Stop(key.clone()))?;
    engine
        .queue
        .apply(0, Input::Report(run, stratum_core::Report::Stopped))?;
    let path = home.join("downloads/paused");
    let modified = path.metadata()?.modified()? + std::time::Duration::from_secs(60);
    fs::write(&path, b"edit")?;
    fs::File::options()
        .write(true)
        .open(&path)?
        .set_modified(modified)?;
    let report = group.execute(&mut engine, 0).await;
    assert_eq!((report.accepted, report.failed), (1, 1));
    assert!(has(&engine, &key) && !has(&engine, &other));
    assert_eq!(fs::read(path)?, b"edit");
    engine.shutdown().await
}

#[tokio::test]
async fn missing_metadata_cannot_bypass_protection_via_a_directory_alias() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let mut engine = open(home).await?;
    let key = add(&mut engine, home, "shared", false).await?;
    let mut alias = Torrent::new("other", "missing");
    // Canonicalization uses verbatim paths on Windows. The extra path
    // component exercises the alias on platforms without that syntax.
    alias.directory = Some(
        home.join("downloads/../downloads")
            .to_string_lossy()
            .into_owned(),
    );
    engine.queue.apply(0, Input::Add(alias))?;
    let group = Group::select(
        &mut engine,
        1,
        Action::Purge,
        0,
        vec![key.clone(), "other".into()],
    );
    assert!(group.targets.is_empty());
    assert_eq!(group.report.failed, 2);
    assert!(has(&engine, &key));
    assert_eq!(fs::read(home.join("downloads/shared"))?, b"data");
    engine.shutdown().await
}

#[tokio::test]
async fn resume_obeys_the_download_limit_and_only_two_checks_take_jobs_off_the_queue() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let mut engine = open(home).await?;
    let busy = add(&mut engine, home, "busy", false).await?;
    let mut keys = Vec::new();
    for name in ["one", "two", "three", "four"] {
        keys.push(add(&mut engine, home, name, false).await?);
    }
    // Reserve the only download slot without opening network connections.
    engine
        .queue
        .apply(shardis::engine::now(), Input::Resume(busy.clone()))?;
    let run = engine
        .queue
        .entries()
        .iter()
        .find(|e| e.torrent().key == busy)
        .unwrap()
        .run_id()
        .unwrap();
    let mut all = keys.clone();
    all.push(busy.clone());
    let report = Group::select(&mut engine, 1, Action::Resume, 0, all)
        .execute(&mut engine, 0)
        .await;
    assert_eq!((report.accepted, report.skipped), (4, 1));
    let queued = |engine: &Engine| {
        engine
            .queue
            .entries()
            .iter()
            .filter(|e| e.status() == Status::Queued)
            .count()
    };
    assert_eq!(queued(&engine), 4);
    let report = Group::select(&mut engine, 2, Action::Verify, 2, keys.clone())
        .execute(&mut engine, 2)
        .await;
    assert_eq!(report.accepted, 4);
    assert_eq!(queued(&engine), 2);
    assert!(keys.iter().all(|key| engine.checking(key)));
    let report = Group::select(&mut engine, 3, Action::Stop, 0, keys)
        .execute(&mut engine, 0)
        .await;
    assert_eq!(report.accepted, 4);
    assert_eq!(queued(&engine), 0);
    engine.queue.apply(0, Input::Stop(busy))?;
    engine
        .queue
        .apply(0, Input::Report(run, stratum_core::Report::Stopped))?;
    engine.shutdown().await
}

#[tokio::test]
async fn verifying_and_stopping_mixed_jobs_does_not_restart_cancelled_checks() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let home = dir.path();
    let mut engine = open(home).await?;
    let mut keys = Vec::new();
    for name in ["one", "two", "three", "four"] {
        keys.push(add(&mut engine, home, name, false).await?);
    }
    let report = Group::select(&mut engine, 1, Action::Stop, 0, keys.clone())
        .execute(&mut engine, 0)
        .await;
    assert_eq!((report.accepted, report.skipped), (0, 4));
    let report = Group::select(&mut engine, 2, Action::Verify, 0, keys.clone())
        .execute(&mut engine, 0)
        .await;
    assert_eq!(report.accepted, 4);
    assert!(keys.iter().all(|key| engine.checking(key)));
    let report = Group::select(&mut engine, 3, Action::Resume, 0, keys.clone())
        .execute(&mut engine, 0)
        .await;
    assert_eq!((report.accepted, report.skipped), (0, 4));

    let old = engine.queue.entries().last().unwrap().torrent().clone();
    engine.remove(old.key.clone(), false).await?;
    engine.queue.apply(0, Input::Add(old.clone()))?;
    assert!(!engine.checking(&old.key));
    let report = Group::select(&mut engine, 4, Action::Stop, 0, keys.clone())
        .execute(&mut engine, 0)
        .await;
    assert_eq!((report.accepted, report.skipped), (3, 1));
    engine.tick().await?;
    assert!(keys.iter().all(|key| !engine.checking(key)));
    assert!(
        engine
            .queue
            .entries()
            .iter()
            .all(|e| e.status() == Status::Stopped)
    );
    engine.shutdown().await
}
