//! Included only in the two disposable test builds by test-upgrade.ps1.
//! Keep the same loopback peer, scheduling and storage as the inbound tests.
use super::*;
use crate::engine::Phase;
use rusqlite::{Connection, OpenFlags};
use std::io::{Seek, SeekFrom, Write};

async fn save(home: &Path) -> Result<()> {
    fs::create_dir(home)?;
    let mut engine = open(home)?;
    let mut settings = engine.queue.settings().clone();
    settings.max_downloads = NonZeroU32::new(3);
    settings.shardis_dht = false;
    settings.shardis_port = 0;
    settings.check_updates = false;
    engine.apply(Input::Configure(settings)).await?;

    let writer = add(&mut engine, home, 0).await?;
    let one = add(&mut engine, home, 1).await?;
    let two = add(&mut engine, home, 2).await?;
    let _paused = add(&mut engine, home, 3).await?;
    let key = engine.queue.entries()[3].torrent().key.clone();
    engine.apply(Input::Stop(key)).await?;
    let start = Arc::new(Barrier::new(2));
    let (_one, _two, ()) = tokio::try_join!(
        serve(one, start.clone()),
        serve(two, start),
        wait_for_seeds(&mut engine, 2)
    )?;
    assert_eq!(engine.queue.entries()[3].status(), Status::Stopped);
    // The disk worker has verified two pieces but the queue still reports
    // zero bytes when the old engine's normal shutdown starts.
    interrupt(&mut engine, &writer, End::Exit).await
}

async fn resume(home: &Path, edited: bool) -> Result<()> {
    let path = home.join("inbound-0.bin");
    if edited {
        // Change just the last confirmed piece while the client is closed.
        // Keeping the length and mtime makes a timestamp-only check fail.
        let modified = fs::metadata(&path)?.modified()?;
        let mut file = fs::OpenOptions::new().write(true).open(&path)?;
        file.seek(SeekFrom::Start(VERIFIED - 1))?;
        file.write_all(&[0xff])?;
        file.set_modified(modified)?;
        file.sync_all()?;
    }

    let mut engine = open(home)?;
    let entries = engine.queue.entries();
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[0].status(), Status::Queued);
    assert_eq!(entries[0].downloaded(), VERIFIED);
    assert!(!entries[0].complete());
    assert_eq!(entries[3].status(), Status::Stopped);
    let job = Job {
        id: 0,
        hash: TorrentFile::parse(&fs::read(&entries[0].torrent().source)?)?.hash,
        path,
        data: payload(&mut Vec::new(), 1),
        listener: TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?,
    };
    let key = entries[0].torrent().key.clone();
    engine.peers.insert(key, vec![job.listener.local_addr()?]);
    // Queued seeds can show Seeding before the initial disk check ends.
    // Drive the normal scheduler until all three workers can use the network.
    let mut ticks = interval(Duration::from_millis(10));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let entries = engine.queue.entries();
        assert_eq!(entries[3].status(), Status::Stopped);
        for entry in &entries[..3] {
            if let Status::Failed(reason) = entry.status() {
                bail!("upgrade failed: {reason}");
            }
        }
        if entries[..3].iter().all(|entry| {
            entry
                .run_id()
                .and_then(|run| engine.snapshot(run))
                .is_some_and(|s| s.phase == Phase::Live)
        }) {
            break;
        }
    }
    let prefix = PREFIX - usize::from(edited);
    let mut peer = offer_after_prefix(&job, prefix).await?;
    let mut reused = Vec::new();
    for entry in &engine.queue.entries()[..3] {
        let run = entry
            .run_id()
            .context("missing active transfer after upgrade")?;
        let Running::Shardis(task) = &engine.active[&run].handle else {
            bail!("engine changed during upgrade");
        };
        reused.push(task.restored);
    }
    if edited {
        assert_eq!(reused[0], 0, "an edited file retained its checkpoint");
    }
    if std::env::var_os("SHARDIS_TEST_JOURNAL").is_some() {
        assert_eq!(reused, [if edited { 0 } else { PREFIX }, PIECES, PIECES]);
    }

    // The new peer advertises *all* pieces. The handshake must declare the
    // verified prefix and requests must cover exactly the complement.
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    let mut requests = Vec::new();
    answer(
        &mut peer,
        &job.data,
        prefix..PIECES,
        &mut requests,
        Duration::ZERO,
    )
    .await?;
    wait_for_seeds(&mut engine, 3).await?;
    assert_eq!(engine.queue.entries()[3].status(), Status::Stopped);
    engine.shutdown().await?;
    drop(engine);
    // Inspect the persisted session without opening a new Queue or consuming a map.
    let db =
        Connection::open_with_flags(home.join("queue.sqlite"), OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let saved: i64 = db.query_row(
        "SELECT count(*) FROM queue_session s JOIN profile p USING (session)
         JOIN queue_task_state t USING (session) WHERE s.outcome = 'clean' AND t.writing = 0",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(saved, 4);
    for id in 0..3 {
        let file = home.join(format!("inbound-{id}.bin"));
        assert_available(&file)?;
        ensure!(
            fs::read(file)? == payload(&mut Vec::new(), id + 1),
            "job {id} changed"
        );
    }
    println!(
        "upgrade 1.0.1 -> {} edited={edited} restored={reused:?} requests={} seeds=3 paused=1",
        env!("CARGO_PKG_VERSION"),
        requests.len()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires two versioned test processes and a fresh shared temporary directory"]
async fn active_download_upgrade() -> Result<()> {
    let root = PathBuf::from(std::env::var_os("SHARDIS_UPGRADE_ROOT").context("missing root")?);
    let phase = std::env::var("SHARDIS_UPGRADE_PHASE")?;
    let version = semver::Version::parse(env!("CARGO_PKG_VERSION"))?;
    let baseline = semver::Version::new(1, 0, 1);
    for (name, edited) in [("unchanged", false), ("edited", true)] {
        let home = root.join(name);
        timeout(Duration::from_secs(40), async {
            match phase.as_str() {
                "write" if version == baseline => save(&home).await,
                "resume" if version > baseline => resume(&home, edited).await,
                _ => bail!("unexpected {phase} driver version {version}"),
            }
        })
        .await
        .with_context(|| format!("{phase} {name} timed out"))??;
    }
    Ok(())
}
