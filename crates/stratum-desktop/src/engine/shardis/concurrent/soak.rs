//! One process, one long-lived queue, synthetic files and local TCP only.
//! The external controller samples the process until the final handshake.
use super::*;
use crate::engine::now;
use std::{
    env,
    io::Write,
    path::{Path, PathBuf},
};
use stratum_core::EngineKind;

const BETWEEN_RESTARTS: u64 = 10;
const STEP: Duration = Duration::from_secs(30);
const STOP: Duration = Duration::from_secs(10);

fn open(home: &Path, fresh: bool) -> Result<Engine> {
    let mut queue = Queue::open(home.join("queue.sqlite"))?;
    if fresh {
        ensure!(queue.entries().is_empty());
        let mut settings = queue.settings().clone();
        settings.engine = EngineKind::Shardis;
        queue.apply(now(), Input::Configure(settings))?;
    }
    ensure!(queue.settings().engine == EngineKind::Shardis);
    Engine::with_backend(
        queue,
        Backend::Shardis(super::super::Session::new(true)),
        home.join("profile/torrents"),
    )
}

async fn close(mut engine: Engine) -> Result<()> {
    timeout(STOP, engine.shutdown())
        .await
        .context("shutdown stalled")??;
    ensure!(engine.active.is_empty(), "workers left after shutdown");
    Ok(())
}

// Keep the existing two-fault, five-job test independent of the durable
// queue. Every reported rejection was checked against the corresponding
// source, the other jobs and a reader asking for the unverified tail.
async fn faulty_sources(root: &Path) -> Result<()> {
    let batch = tempfile::tempdir_in(root)?;
    let files = batch.path().join("files");
    fs::create_dir(&files)?;
    let mut engine = open(batch.path(), true)?;
    let result = timeout(
        Duration::from_secs(40),
        corruption::exercise_corruption(&mut engine, &files),
    )
    .await;
    close(engine).await?;
    result.context("faulty peers stalled")??;
    batch.close()?;
    Ok(())
}

async fn exercise_queue(root: &Path, duration: Duration) -> Result<()> {
    let mut progress = fs::File::create_new(root.join("progress.csv"))?;
    writeln!(
        progress,
        "cycle,elapsed_ms,repairs,verified_uploads,restarts,corrupt_rejections"
    )?;
    let main = tempfile::tempdir_in(root)?;
    let files = main.path().join("files");
    fs::create_dir(&files)?;
    let mut running = Some(open(main.path(), true)?);
    let result = async {
        let soak = timeout(STEP, soak_cycle::start(running.as_mut().unwrap(), &files))
            .await
            .context("initial five transfers stalled")??;
        let start = Instant::now();
        let mut restarts = 0;
        for cycle in 1.. {
            timeout(STEP, soak.cycle(running.as_mut().unwrap(), cycle))
                .await
                .with_context(|| format!("stalled at cycle {cycle}"))?
                .with_context(|| format!("cycle {cycle}"))?;
            if cycle % BETWEEN_RESTARTS == 0 {
                close(running.take().unwrap()).await?;
                faulty_sources(root).await?;
                running = Some(open(main.path(), false)?);
                timeout(STEP, soak.resumed(running.as_mut().unwrap()))
                    .await
                    .context("reopening the persistent queue stalled")??;
                restarts += 1;
            }
            let elapsed = start.elapsed();
            writeln!(
                progress,
                "{cycle},{},{cycle},{},{restarts},{}",
                elapsed.as_millis(),
                cycle * JOBS as u64,
                restarts * 2 * JOBS as u64
            )?;
            progress.flush()?;
            if restarts > 0 && elapsed >= duration {
                break;
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Some(engine) = running {
        close(engine).await?;
    }
    result?;
    main.close()?;
    progress.sync_all()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the external soak.py controller"]
async fn long_running_integrity() -> Result<()> {
    let root = PathBuf::from(env::var_os("SHARDIS_SOAK_HOME").context("use soak.py")?);
    let seconds: u64 = env::var("SHARDIS_SOAK_SECONDS")?.parse()?;
    ensure!((60..=86_400).contains(&seconds));
    ensure!(root.is_absolute() && root.is_dir() && fs::read_dir(&root)?.next().is_none());
    exercise_queue(&root, Duration::from_secs(seconds)).await?;
    fs::File::create_new(root.join("done"))?;
    timeout(Duration::from_secs(15), async {
        while !root.join("ack").try_exists()? {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("soak controller failed to acknowledge completion")?
}
