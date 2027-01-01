use super::*;
use librqbit_sha1_wrapper::{ISha1, Sha1};
use std::{fs, time::Duration};

async fn wait_for(engine: &mut Engine, target: fn(Status<'_>) -> bool) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            engine.tick().await?;
            let status = engine.queue.entries()[0].status();
            if target(status) {
                return Ok(());
            }
            if let Status::Failed(message) = status {
                anyhow::bail!("unexpected error: {message}");
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await?
}

const PAYLOAD: &[u8] = &[1u8; 16383];

fn open(home: &Path) -> Result<Engine> {
    let mut queue = Queue::open(home.join("queue.db"))?;
    if queue.entries().is_empty() {
        let mut settings = queue.settings().clone();
        settings.engine = EngineKind::Shardis;
        settings.seed_after_completion = true;
        settings.auto_start = true;
        queue.apply(now(), Input::Configure(settings))?;
    }
    Engine::with_backend(
        queue,
        Backend::Shardis(shardis::Session::new(true)),
        home.join("profile/torrents"),
    )
}

async fn seed(engine: &mut Engine, home: &Path, old: &Path) -> Result<String> {
    fs::create_dir(old)?;
    fs::write(old.join("data"), PAYLOAD)?;
    let mut sha = Sha1::new();
    sha.update(PAYLOAD);
    let mut raw = b"d4:infod6:lengthi16383e4:name4:data12:piece lengthi16384e6:pieces20:".to_vec();
    raw.extend(sha.finish());
    raw.extend_from_slice(b"ee");
    let source = home.join("sample.torrent");
    fs::write(&source, &raw)?;
    let preview = crate::metainfo::inspect_shardis_file(&source)?;
    let key = preview.meta.key.clone();
    let plan = engine.plan(&preview, old, vec![0], false)?;
    engine.commit(&preview, plan).await?;
    wait_for(engine, |status| status == Status::Seeding).await?;
    Ok(key)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_drive_during_seeding_stops_without_losing_queue_progress() -> Result<()> {
    let home = tempfile::tempdir()?;
    let old = home.path().join("old");
    let mut engine = open(home.path())?;
    let key = seed(&mut engine, home.path(), &old).await?;
    let run = engine.queue.entries()[0].run_id().unwrap();
    // Simulate a different serial at the same path while all file names
    // are still present. A missing-file-only probe would never notice it.
    engine
        .active
        .get_mut(&run)
        .unwrap()
        .volume
        .simulate_changed_medium();
    wait_for(&mut engine, |status| matches!(status, Status::Failed(_))).await?;
    let entry = &engine.queue.entries()[0];
    assert_eq!(entry.downloaded(), PAYLOAD.len() as u64);
    assert_eq!(
        entry.status(),
        Status::Failed(&Disconnected::Changed.to_string())
    );
    assert!(engine.active.is_empty());

    let new = home.path().join("returned");
    fs::rename(&old, &new)?;
    fs::create_dir(&old)?;
    fs::write(old.join("data"), PAYLOAD)?;
    assert!(engine.reconnect(key.clone(), old.clone()).await.is_err());
    engine.reconnect(key.clone(), new.clone()).await?;
    assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
    assert!(engine.active.is_empty());
    assert_eq!(files::output(engine.queue.entries()[0].torrent())?, new);
    engine.apply(Input::Resume(key)).await?;
    wait_for(&mut engine, |status| status == Status::Seeding).await?;
    assert_eq!(fs::read(old.join("data"))?, PAYLOAD);
    assert_eq!(fs::read(new.join("data"))?, PAYLOAD);
    engine.shutdown().await
}

// test-exfat.ps1 closes the first process before it changes the letter of
// its disposable VHDX. This test never changes the disk configuration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires two controlled invocations by test-exfat.ps1"]
async fn vhdx_rebind() -> Result<()> {
    let Some(control) = std::env::var_os("SHARDIS_REBIND_CONTROL") else {
        return Ok(());
    };
    assert_eq!(std::env::var("RUNNER_ENVIRONMENT")?, "github-hosted");
    let home = PathBuf::from(control);
    let data = PathBuf::from(std::env::var("SHARDIS_TEST_EXFAT")?).join("rebind");
    let mut engine = open(&home)?;
    match std::env::var("SHARDIS_REBIND_STAGE")?.as_str() {
        "prepare" => {
            assert!(engine.queue.entries().is_empty());
            let key = seed(&mut engine, &home, &data).await?;
            engine.apply(Input::Stop(key)).await?;
            assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
        }
        "return" => {
            assert_eq!(engine.queue.entries().len(), 1);
            let entry = &engine.queue.entries()[0];
            let key = entry.torrent().key.clone();
            let old = files::output(entry.torrent())?.to_owned();
            assert_ne!(old, data);
            assert!(!old.exists());
            assert_eq!(entry.status(), Status::Stopped);
            engine.apply(Input::Resume(key.clone())).await?;
            let entry = &engine.queue.entries()[0];
            assert_eq!(
                entry.status(),
                Status::Failed(&Disconnected::Absent.to_string())
            );
            assert_eq!(entry.downloaded(), PAYLOAD.len() as u64);
            assert!(!old.exists());
            engine.reconnect(key.clone(), data.clone()).await?;
            assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
            assert_eq!(files::output(engine.queue.entries()[0].torrent())?, data);
            engine.apply(Input::Resume(key)).await?;
            wait_for(&mut engine, |status| status == Status::Seeding).await?;
            assert!(!old.exists());
            assert_eq!(fs::read(data.join("data"))?, PAYLOAD);
        }
        stage => anyhow::bail!("unexpected VHDX test stage {stage}"),
    }
    engine.shutdown().await
}
