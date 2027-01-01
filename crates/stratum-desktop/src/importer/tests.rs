mod recording;

use super::*;
use crate::ui_tests::{capture, click};
use slint::Model;
use std::fs;

pub(super) fn wait_for_scan(app: &App) {
    assert_eq!(app.get_import_work(), 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while app.get_import_work() != 0 {
        i_slint_backend_testing::testing_backend::mock_elapsed_time(120);
        slint::platform::update_timers_and_animations();
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(5));
    }
}

// A missing payload can still be selected for an offline check. The UI
// harness has no queue worker, so discovery must not request a context.
pub(crate) fn exercise(app: &App, service: Sender) -> Result<()> {
    let home = tempfile::tempdir()?;
    let qb = home.path().join("qBittorrent");
    let ut = home.path().join("uTorrent");
    let bt = home.path().join("BitTorrent");
    fs::create_dir(&qb)?; // Empty leftover folder, no qBittorrent profile.
    fs::create_dir(&ut)?;
    fs::create_dir(&bt)?;
    let torrent =
        b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890ee";
    let payload = home.path().join("x");
    let path = payload.to_str().unwrap();
    let mut resume = b"d9:x.torrentd4:info20:".to_vec();
    resume.extend_from_slice(&shardis_engine::metainfo::TorrentFile::parse(torrent)?.hash);
    resume.extend(format!("4:path{}:{path}ee", path.len()).bytes());
    fs::write(ut.join("x.torrent"), torrent)?;
    fs::write(ut.join("resume.dat"), &resume)?;
    let other = home.path().join("Другая папка").join("Фильм.bin");
    let path_bt = other.to_str().unwrap();
    let mut classic = b"d9:x.torrentd4:info20:".to_vec();
    classic.extend_from_slice(&shardis_engine::metainfo::TorrentFile::parse(torrent)?.hash);
    classic.extend(format!("4:path{}:{path_bt}7:startedi1eee", path_bt.len()).bytes());
    fs::write(bt.join("x.torrent"), torrent)?;
    fs::write(bt.join("resume.dat"), &classic)?;
    bind_profiles(app, service, [qb.clone(), ut.clone(), bt.clone()].map(Some));

    app.set_modal(1);
    app.set_magnet("magnet:?tr=private-marker".into());
    click(app, 780., 290.);
    assert_eq!(app.get_modal(), MODAL);
    assert_eq!(app.get_import_client(), 1);
    assert!(!app.get_import_start());
    wait_for_scan(app);
    assert_eq!(app.get_import_rows().row_count(), 1);
    let row = app.get_import_rows().row_data(0).unwrap();
    assert_eq!(row.name.as_str(), "x");
    assert!(row.available && !row.selected && !row.verified);
    assert_eq!(row.path.as_str(), path);
    app.invoke_import_command("all".into(), 0);
    assert_eq!(app.get_import_count(), 1);
    assert_eq!(app.get_import_ready(), 0);
    app.invoke_import_command("commit".into(), 0);
    assert_eq!(app.get_import_work(), 0);
    assert!(!payload.exists());
    capture(app, "import-client-1")?;

    // Clicking an active tab does not repeat the scan. Switching clients
    // invalidates old rows immediately and only publishes the last result.
    click(app, 780., 62.);
    app.invoke_import_command("client".into(), 1);
    assert_eq!(app.get_import_work(), 0);
    fs::create_dir_all(qb.join("BT_backup"))?;
    app.set_import_start(true);
    app.invoke_import_command("client".into(), 2);
    assert_eq!(app.get_import_rows().row_count(), 0);
    wait_for_scan(app);
    assert_eq!(app.get_import_client(), 2);
    assert_eq!(app.get_import_count(), 0);
    assert!(!app.get_import_start());
    let row = app.get_import_rows().row_data(0).unwrap();
    assert!(row.available && !row.selected && !row.verified);
    assert_eq!(row.path.as_str(), path_bt);
    capture(app, "import-client-2")?;
    click(app, 960., 110.);
    capture(app, "import-client-manual")?;
    click(app, 960., 110.);
    for client in [1, 2, 0] {
        app.invoke_import_command("client".into(), client);
        assert_eq!(app.get_import_client(), client);
        assert_eq!(app.get_import_rows().row_count(), 0);
    }
    wait_for_scan(app);
    assert_eq!(app.get_import_rows().row_count(), 0);
    assert_eq!(
        app.get_import_status().as_str(),
        crate::i18n::text("Раздач в этой папке нет.")
    );
    capture(app, "import-client-0")?;

    // Leave and reenter while the old worker is still awaiting its timer.
    app.invoke_import_command("client".into(), 1);
    click(app, 370., 62.);
    assert_eq!(app.get_modal(), 1);
    assert_eq!(app.get_magnet().as_str(), "magnet:?tr=private-marker");
    click(app, 780., 290.);
    wait_for_scan(app);
    assert_eq!(app.get_import_client(), 0);
    assert_eq!(app.get_import_rows().row_count(), 0);
    app.invoke_cancel();
    assert_eq!(app.get_modal(), 0);
    assert!(app.get_magnet().is_empty());
    assert_eq!(fs::read(ut.join("resume.dat"))?, resume);
    assert_eq!(fs::read(bt.join("resume.dat"))?, classic);
    assert!(!payload.exists() && !other.exists());
    Ok(())
}

#[test]
fn classic_skips_unusable_row_without_losing_the_saved_path() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let payload = dir.path().join("Видео.mkv");
    let path = payload.to_str().unwrap();
    let resume = format!("d9:x.torrentd4:path{}:{path}ee", path.len());
    fs::write(dir.path().join("resume.dat"), &resume)?;
    let mut batch = Batch::default();
    batch.scan(Client::Utorrent, dir.path(), None, &Progress::default())?;
    assert_eq!(batch.rows.len(), 1);
    assert!(!batch.select("all", 0));
    let row = batch.rows[0].display();
    assert_eq!(row.path.as_str(), path);
    assert!(!row.available && !row.verified && !row.selected && row.has_message);
    assert!(row.detail.contains("resume.dat"));
    assert_eq!(fs::read_to_string(dir.path().join("resume.dat"))?, resume);
    assert!(!payload.exists());
    Ok(())
}

fn classic_profile(dir: &Path, n: usize) -> Result<PathBuf> {
    use librqbit_sha1_wrapper::{ISha1, Sha1};
    let profile = dir.join("Classic");
    fs::create_dir(&profile)?;
    let mut resume = vec![b'd'];
    let mut sha = Sha1::new();
    sha.update(b"x");
    let hash = sha.finish();
    for index in 0..n {
        let name = format!("file-{index:04}");
        let mut bytes = format!(
            "d4:infod6:lengthi1e4:name{}:{name}12:piece lengthi16384e6:pieces20:",
            name.len()
        )
        .into_bytes();
        bytes.extend(hash);
        bytes.extend(b"ee");
        let file = format!("{name}.torrent");
        fs::write(profile.join(&file), &bytes)?;
        let payload = dir.join(name);
        let path = payload.to_str().unwrap();
        fs::write(&payload, b"x")?;
        resume.extend(format!("{}:{file}d4:info20:", file.len()).bytes());
        resume.extend(shardis_engine::metainfo::TorrentFile::parse(&bytes)?.hash);
        resume.extend(format!("4:path{}:{path}7:startedi0ee", path.len()).bytes());
    }
    resume.push(b'e');
    fs::write(profile.join("resume.dat"), resume)?;
    Ok(profile)
}

async fn engine(dir: &Path) -> Result<shardis::engine::Engine> {
    let mut queue = stratum_core::Queue::open(dir.join("queue.db"))?;
    let mut settings = queue.settings().clone();
    settings.shardis_dht = false;
    queue.apply(0, stratum_core::Input::Configure(settings))?;
    shardis::engine::Engine::open(queue, &dir.join("Shardis")).await
}

// Use the actual command boundary. Offline checks must issue no network
// requests, start commands or writes to the original profile.
async fn run_step(
    batch: &mut Batch,
    profile: &Path,
    engine: &mut shardis::engine::Engine,
    phase: Operation,
) -> Result<(Progress, String)> {
    let mut work = std::mem::take(batch);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let profile = profile.to_owned();
    let job = tokio::task::spawn_blocking(move || {
        let progress = Progress::default();
        let result = work.process(phase, &profile, &tx, &progress, true, true);
        (work, progress, result)
    });
    while let Some(command) = rx.recv().await {
        match command {
            Command::OriginalContext(reply) => {
                reply.send(engine.original_context()).unwrap();
            }
            Command::ImportOriginal(checked, active, fast, reply) => {
                assert!(phase == Operation::Commit);
                assert!(!active && fast);
                reply
                    .send(engine.import_original(*checked, active, fast).await)
                    .unwrap();
            }
            _ => panic!("unexpected command"),
        }
    }
    let (result, progress, status) = job.await?;
    *batch = result;
    Ok((progress, status?))
}

#[tokio::test]
async fn batch_retries_corrected_rows_and_rechecks_queue_and_file_identity() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let profile = classic_profile(dir, 28)?;
    let original = fs::read(profile.join("resume.dat"))?;
    let mut engine = engine(dir).await?;
    let mut batch = Batch::default();
    batch.scan(Client::Utorrent, &profile, None, &Progress::default())?;
    assert!(batch.select("all", 0));
    assert_eq!(batch.rows.iter().filter(|row| row.selected).count(), 28);

    // One absent, one has bad contents. All 28 are processed but only
    // 27 payload bytes can have been read.
    fs::remove_file(dir.join("file-0000"))?;
    fs::write(dir.join("file-0001"), b"y")?;
    let (p, status) = run_step(&mut batch, &profile, &mut engine, Operation::Verify).await?;
    assert_eq!(p.processed.load(Ordering::Acquire), 28);
    assert_eq!(p.done.load(Ordering::Acquire), 27);
    assert!(status.contains("26") && status.contains("2"));
    assert!(
        batch.rows[..2]
            .iter()
            .all(|r| !r.selected && r.checked.is_none() && !r.message.is_empty())
    );
    assert!(
        batch.rows[2..]
            .iter()
            .all(|r| r.selected && r.checked.is_some())
    );
    assert!(engine.queue.entries().is_empty());
    let reusable = batch.rows[2].checked.as_ref().unwrap().reusable();
    assert!(batch.select("toggle", 4));
    assert_eq!(batch.rows[2].checked.is_some(), reusable);
    assert!(!batch.rows[4].selected);

    fs::write(dir.join("file-0000"), b"x")?;
    fs::write(dir.join("file-0001"), b"x")?;
    assert!(batch.select("all", 0));
    // Reselecting a failed row cannot import it before a successful check.
    assert!(
        run_step(&mut batch, &profile, &mut engine, Operation::Commit)
            .await
            .is_err()
    );
    let (p, _) = run_step(&mut batch, &profile, &mut engine, Operation::Verify).await?;
    assert_eq!(p.done.load(Ordering::Acquire), 28);
    assert!(
        batch
            .rows
            .iter()
            .all(|row| row.selected && row.checked.is_some())
    );

    // Simulate another requester adding the same torrent while a reviewed
    // result still belongs to this user. Commit must consult the new queue.
    let first = &batch.rows[0];
    let duplicate = engine.original_context()?.check(
        first.preview.clone().unwrap(),
        &first.path,
        &AtomicBool::new(false),
        |_| {},
    )?;
    engine.import_original(duplicate, false, false).await?;
    let old = dir.join("file-0001");
    fs::rename(&old, dir.join("old"))?;
    fs::write(&old, b"x")?;
    run_step(&mut batch, &profile, &mut engine, Operation::Commit).await?;
    assert_eq!(engine.queue.entries().len(), 27);
    assert!(batch.rows[0].preview.is_none() && batch.rows[1].preview.is_some());
    assert!(batch.rows[1].checked.is_none() && !batch.rows[1].selected);
    assert!(
        batch.rows[2..]
            .iter()
            .all(|r| r.preview.is_none() && !r.selected)
    );
    assert!(batch.select("all", 0));
    assert_eq!(batch.rows.iter().filter(|r| r.selected).count(), 1);
    run_step(&mut batch, &profile, &mut engine, Operation::Verify).await?;
    run_step(&mut batch, &profile, &mut engine, Operation::Commit).await?;
    assert_eq!(engine.queue.entries().len(), 28);
    assert!(
        engine
            .queue
            .entries()
            .iter()
            .all(|e| e.status() == stratum_core::Status::Stopped)
    );
    assert!(!batch.select("all", 0));
    assert_eq!(fs::read(profile.join("resume.dat"))?, original);
    engine.shutdown().await
}

#[tokio::test]
async fn thousand_rows_verify_and_reject_a_changed_pause_before_commit() -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let profile = classic_profile(dir, 1_000)?;
    let mut batch = Batch::default();
    let mut engine = engine(dir).await?;
    batch.scan(Client::Utorrent, &profile, None, &Progress::default())?;
    assert!(batch.select("all", 0));
    let (p, _) = run_step(&mut batch, &profile, &mut engine, Operation::Verify).await?;
    assert_eq!(p.processed.load(Ordering::Acquire), 1_000);
    assert_eq!(p.done.load(Ordering::Acquire), 1_000);
    assert!(batch.rows.iter().all(|r| r.checked.is_some()));
    let file = profile.join("resume.dat");
    let mut changed = fs::read(&file)?;
    let index = changed
        .windows(10)
        .position(|w| w == b"7:startedi")
        .unwrap()
        + 10;
    changed[index] = b'1';
    fs::write(&file, &changed)?;
    assert!(
        run_step(&mut batch, &profile, &mut engine, Operation::Commit)
            .await
            .is_err()
    );
    assert!(
        batch
            .rows
            .iter()
            .all(|r| !r.selected && r.preview.is_none() && r.checked.is_none())
    );
    assert_eq!(fs::read(&file)?, changed);
    assert!(engine.queue.entries().is_empty());
    engine.shutdown().await
}

#[test]
fn cancelled_pause_cannot_authorize_import() {
    let p = Progress::default();
    p.paused.store(true, Ordering::Release);
    thread::scope(|scope| {
        let job = scope.spawn(|| p.wait());
        thread::sleep(Duration::from_millis(20));
        assert!(!job.is_finished());
        p.cancel.store(true, Ordering::Release);
        assert!(!job.join().unwrap());
    });
}

#[test]
fn database_error_reports_the_selected_store_without_falling_back() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::create_dir(dir.path().join("BT_backup"))?;
    let db = dir.path().join("torrents.db");
    fs::write(&db, b"not a database")?;
    let mut batch = Batch::default();
    for _ in 0..2 {
        let failure = batch.scan(Client::Qbittorrent, dir.path(), None, &Progress::default());
        assert!(failure.is_err());
        assert_eq!(batch.source, "torrents.db");
        assert!(batch.rows.is_empty());
        if db.is_file() {
            assert_eq!(fs::read(&db)?, b"not a database");
            fs::remove_file(&db)?;
            fs::create_dir(&db)?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn addition_while_paused_and_stop_during_queue_transaction_keep_only_saved_rows() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let profile = classic_profile(dir.path(), 3)?;
    let mut batch = Batch::default();
    let mut engine = engine(dir.path()).await?;
    batch.scan(Client::Utorrent, &profile, None, &Progress::default())?;
    batch.select("all", 0);
    let first = &batch.rows[0];
    let mut other = Some(engine.original_context()?.check(
        first.preview.clone().unwrap(),
        &first.path,
        &AtomicBool::new(false),
        |_| {},
    )?);
    for phase in [Operation::Verify, Operation::Commit] {
        let p = Arc::new(Progress::default());
        p.paused
            .store(phase == Operation::Verify, Ordering::Release);
        let progress = p.clone();
        let source = profile.clone();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let job = tokio::task::spawn_blocking(move || -> Result<Batch> {
            batch.process(phase, &source, &tx, &progress, false, false)?;
            Ok(batch)
        });
        while let Some(command) = rx.recv().await {
            match command {
                Command::OriginalContext(reply) => {
                    let before = engine.original_context();
                    reply.send(before).unwrap();
                    if let Some(checked) = other.take() {
                        engine.import_original(checked, false, false).await?;
                        assert_eq!(p.done.load(Ordering::Acquire), 0);
                        p.paused.store(false, Ordering::Release);
                    }
                }
                Command::ImportOriginal(checked, active, fast, reply) => {
                    assert!(phase == Operation::Commit);
                    p.cancel.store(true, Ordering::Release);
                    reply
                        .send(engine.import_original(*checked, active, fast).await)
                        .unwrap();
                }
                _ => panic!("unexpected command"),
            }
        }
        batch = job.await??;
        assert!(batch.rows[0].preview.is_none());
        if phase == Operation::Verify {
            assert!(
                batch.rows[1..]
                    .iter()
                    .all(|r| r.selected && r.checked.is_some())
            );
        }
    }
    assert_eq!(engine.queue.entries().len(), 2);
    assert!(batch.rows[1].preview.is_none());
    assert!(batch.rows[2].preview.is_some() && batch.rows[2].checked.is_none());
    assert!(batch.rows[2].selected);
    engine.shutdown().await
}

#[tokio::test]
async fn same_target_in_two_torrents_can_be_reselected_but_never_added_twice() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let profile = classic_profile(dir.path(), 2)?;
    let resume = profile.join("resume.dat");
    let mut bytes = fs::read(&resume)?;
    let target = bytes
        .windows(9)
        .rposition(|name| name == b"file-0001")
        .unwrap();
    bytes[target + 8] = b'0';
    fs::write(&resume, &bytes)?;
    let mut engine = engine(dir.path()).await?;
    let mut batch = Batch::default();
    batch.scan(Client::Utorrent, &profile, None, &Progress::default())?;
    batch.select("all", 0);
    let (progress, _) = run_step(&mut batch, &profile, &mut engine, Operation::Verify).await?;
    assert_eq!(progress.done.load(Ordering::Acquire), 1);
    assert!(batch.rows[0].checked.is_some());
    assert!(!batch.rows[1].selected && !batch.rows[1].message.is_empty());
    assert!(batch.select("toggle", 0));
    assert!(batch.select("toggle", 1));
    run_step(&mut batch, &profile, &mut engine, Operation::Verify).await?;
    run_step(&mut batch, &profile, &mut engine, Operation::Commit).await?;
    assert!(batch.select("all", 0));
    let (progress, _) = run_step(&mut batch, &profile, &mut engine, Operation::Verify).await?;
    assert_eq!(progress.done.load(Ordering::Acquire), 0);
    assert!(
        batch
            .rows
            .iter()
            .all(|r| !r.selected && r.checked.is_none())
    );
    assert_eq!(engine.queue.entries().len(), 1);
    assert_eq!(fs::read(&resume)?, bytes);
    engine.shutdown().await
}
