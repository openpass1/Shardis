//! Every source disappears with a tail request outstanding. The five
//! incoming peers must still get checked data on the original sockets.
use super::super::{State, state::Discovery};
use super::*;
use std::{net::Ipv4Addr, path::Path, sync::Arc};
use tokio::{net::TcpListener, sync::Barrier};

async fn waiting(state: &State, sent: u64) -> Result<u32> {
    let mut ticks = interval(Duration::from_millis(10));
    loop {
        ticks.tick().await;
        let stats = state.snapshot()?;
        let sources = stats.sources.context("missing source counters")?;
        // The listeners have closed. Even if the runner missed the first
        // backoff, the next failed group will schedule another retry.
        if sources.retry_in.is_none() || stats.uploaded_bytes < sent {
            continue;
        }
        assert_eq!(stats.uploaded_bytes, sent);
        assert_eq!((stats.peers, stats.seeds, sources.connecting), (1, 0, 0));
        assert_eq!(stats.progress_bytes, BLOCK as u64);
        assert_eq!(stats.file_progress, [BLOCK as u64]);
        assert_eq!(state.pieces(), [true, false]);
        assert_eq!(state.downloaded.load(Ordering::Acquire), BLOCK as u64);
        assert_eq!(state.left.load(Ordering::Acquire), TAIL as u64);
        ensure!(sources.groups >= 1);
        return Ok(sources.groups);
    }
}

async fn exercise_churn(engine: &mut Engine, folder: &Path) -> Result<()> {
    let limits = configure(engine, JOBS).await?;
    let ready = Arc::new(Barrier::new(JOBS));
    let mut runs = Vec::new();
    let mut interrupted = JoinSet::new();
    for id in 0..JOBS {
        let name = format!("job-{id}.bin");
        let job = add_fixture(engine, folder, &name, 20 + 2 * id as u8).await?;
        let entry = &engine.queue.entries()[id];
        assert_eq!(entry.torrent().key, job.key);
        let run = entry.run_id().context("missing download slot")?;
        runs.push(run);
        let client = task(engine, run);
        let (addr, state) = (client.address, client.state.clone());
        let ready = ready.clone();
        interrupted.spawn(async move {
            // Bind all replacement ports while all original ports are held.
            let next = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let (source, mut receiver) = prepare(&job, addr).await?;
            ready.wait().await;
            drop((job.listener, source));
            ready.wait().await;
            waiting(&state, 0).await?;
            ask(&mut receiver, 0, BLOCK).await?;
            expect_piece(&mut receiver, 0, &job.data[..BLOCK]).await?;
            waiting(&state, BLOCK as u64).await?;
            Ok::<_, anyhow::Error>((id, job.path, job.hash, job.data, receiver, next))
        });
    }
    let mut ticks = interval(Duration::from_millis(20));
    let mut offline = Vec::new();
    while !interrupted.is_empty() {
        tokio::select! {
            Some(result) = interrupted.join_next() => offline.push(result??),
            _ = ticks.tick() => {
                engine.tick().await?;
                check_queue(engine, &runs, 0)?;
            }
        }
    }

    // No replacement was announced until every peer received piece zero.
    engine.tick().await?;
    check_queue(engine, &runs, 0)?;
    for (i, &run) in runs.iter().enumerate() {
        assert_eq!(engine.queue.entries()[i].downloaded(), BLOCK as u64);
        assert_eq!(engine.snapshot(run).unwrap().uploaded_bytes, BLOCK as u64);
        assert_eq!(engine.pieces(run)?, [true, false]);
    }

    let mut repairs = JoinSet::new();
    for (id, path, hash, data, mut receiver, next) in offline {
        let state = task(engine, runs[id]).state.clone();
        repairs.spawn(async move {
            let group = waiting(&state, BLOCK as u64).await?;
            let tracker = id.is_multiple_of(2);
            let origin = if tracker {
                Discovery::Tracker
            } else {
                Discovery::Dht
            };
            state.discovery(origin, Some(&[next.local_addr()?]));
            // Both pieces available, but the replacement must only receive
            // REQUEST(1, 0, TAIL). Keep the socket open through verification.
            let _source = offer_repair(&next, hash, &data).await?;
            ask_tail(&mut receiver).await?;
            receive_tail(receiver, &data, &state).await?;
            let stats = state.snapshot()?;
            let sources = stats.sources.context("missing restored sources")?;
            ensure!(sources.groups > group);
            assert_eq!((sources.retry_in, sources.quarantined), (None, 0));
            // The queue may already have granted seeding during receive_tail.
            // A new outbound dial to the first, now offline, peer is legal
            // only after that grant. The replacement is still connected.
            if sources.connecting > 0 {
                assert!(sources.seed_ready && sources.seed_dials > 0);
                assert_eq!(sources.connecting, 1);
            }
            assert_eq!(stats.discovered, 2);
            let counts = if tracker {
                (Some(1), None)
            } else {
                (None, Some(1))
            };
            assert_eq!((sources.tracker, sources.dht), counts);
            assert_eq!(state.downloaded.load(Ordering::Acquire), data.len() as u64);
            assert_eq!(state.left.load(Ordering::Acquire), 0);
            assert_available(&path)?;
            ensure!(fs::read(path)? == data, "job {id} data mismatch");
            Ok::<_, anyhow::Error>(())
        });
    }
    finish_repairs(engine, &runs, repairs, BLOCK + TAIL).await?;
    let [down, up] = limits.take_reservations();
    // Each of the five lost requests consumes its own download reservation.
    check_intervals(
        "churn download",
        JOBS,
        &down,
        DOWN_KIB as usize * 1024,
        (JOBS, 2 * JOBS),
    )?;
    check_intervals("churn upload", JOBS, &up, UP_BPS, (JOBS, JOBS))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_replacements_keep_the_same_upload_sockets_and_budgets() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let transfer = timeout(
        Duration::from_secs(35),
        exercise_churn(&mut engine, &folder),
    )
    .await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    transfer.context("five-source replacement stalled")?
}
