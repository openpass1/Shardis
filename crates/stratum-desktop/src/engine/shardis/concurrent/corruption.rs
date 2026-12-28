//! Two independent sources fail verification of the same piece in every job.
//! The existing upload must survive both source changes, with no early HAVE.
use super::super::{
    State,
    live_upload::{Fixture, await_tail_request},
    state::Discovery,
};
use super::*;
use shardis_engine::network::Monitor;
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    sync::Arc,
};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::Barrier,
};

async fn rejected(state: &State, job: &Fixture, bad: &[SocketAddr]) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(10));
    let failures = bad.len() as u32;
    loop {
        ticks.tick().await;
        let stats = state.snapshot()?;
        let sources = stats.sources.context("missing source counters")?;
        if sources.retry_in.is_none() || sources.hash_failures < failures {
            continue;
        }
        assert_eq!(sources.hash_failures, failures);
        assert_eq!(sources.unrecovered_pieces, 1);
        assert_eq!(sources.quarantined, failures);
        let blocked = state.quarantine();
        assert_eq!(blocked.len(), bad.len());
        assert!(bad.iter().all(|addr| blocked.contains_key(addr)));
        assert!(!stats.finished);
        assert_eq!(stats.progress_bytes, BLOCK as u64);
        assert_eq!(stats.file_progress, [BLOCK as u64]);
        assert_eq!(state.pieces(), [true, false]);
        assert_eq!(state.left.load(Ordering::Acquire), TAIL as u64);
        assert_eq!(
            state.downloaded.load(Ordering::Acquire),
            (BLOCK + bad.len() * TAIL) as u64
        );
        // A failed tail may have reached disk, but must never become readable
        // through the protocol. Check the prefix independently of the peer cache.
        let bytes = fs::read(&job.path)?;
        ensure!(
            bytes.starts_with(&job.data[..BLOCK]),
            "verified prefix changed"
        );
        return Ok(());
    }
}

async fn refuse_bad_tail(client: SocketAddr, hash: [u8; 20]) -> Result<()> {
    let mut probe = receiver(client, hash, 0x80).await?;
    ask(&mut probe, 1, TAIL).await?;
    // Require a disconnect. A timeout alone cannot prove refusal.
    match probe.read(&mut [0]).await {
        Ok(0) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) =>
        {
            Ok(())
        }
        other => bail!("expected disconnect for unverified tail, got {other:?}"),
    }
}

// Request a verified piece on the original connection after each failure.
// Until the replacement gets the tail request, no other message may arrive.
async fn next_source(
    job: &Fixture,
    client: SocketAddr,
    sink: &mut TcpStream,
    ready: &Barrier,
    connect: impl Future<Output = Result<TcpStream>>,
) -> Result<TcpStream> {
    ask(sink, 0, BLOCK).await?;
    expect_piece(sink, 0, &job.data[..BLOCK]).await?;
    tokio::select! {
        biased;
        result = sink.read_u8() => bail!("unexpected data or disconnect before repair: {result:?}"),
        result = async {
            refuse_bad_tail(client, job.hash).await?;
            ready.wait().await;
            ready.wait().await; // let the coordinator check all five queue entries
            connect.await
        } => result,
    }
}

async fn repair(
    job: Fixture,
    client: SocketAddr,
    state: Arc<State>,
    ready: Arc<Barrier>,
) -> Result<()> {
    let second = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let healthy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let a = job.listener.local_addr()?;
    let b = second.local_addr()?;
    let c = healthy.local_addr()?;
    let (mut source, mut sink) = prepare(&job, client).await?;
    ask(&mut sink, 0, BLOCK).await?;
    expect_piece(&mut sink, 0, &job.data[..BLOCK]).await?;
    ready.wait().await;

    let mut broken = job.data.clone();
    broken[BLOCK] ^= 1;
    send_piece(&mut source, 1, &broken[BLOCK..]).await?;
    rejected(&state, &job, &[a]).await?;
    let until = state.quarantine()[&a];
    let replace = async {
        let mut peer = next_source(&job, client, &mut sink, &ready, async {
            state.discovery(Discovery::Tracker, Some(&[a, b]));
            assert!(!state.allows_candidate(a));
            await_tail_request(&second, job.hash).await
        })
        .await?;
        broken[BLOCK + 1] ^= 1;
        send_piece(&mut peer, 1, &broken[BLOCK..]).await?;
        rejected(&state, &job, &[a, b]).await?;
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        biased;
        _ = job.listener.accept() => bail!("reconnected to first bad source"),
        result = replace => result?,
    }

    let blocked = state.quarantine();
    assert_eq!(blocked[&a], until);
    let restore = async {
        let mut peer = next_source(&job, client, &mut sink, &ready, async {
            state.discovery(Discovery::Dht, Some(&[a, b, c]));
            assert!(!state.allows_candidate(a) && !state.allows_candidate(b));
            await_tail_request(&healthy, job.hash).await
        })
        .await?;
        send_piece(&mut peer, 1, &job.data[BLOCK..]).await?;
        ask_tail(&mut sink).await?;
        assert_eq!(state.pieces(), [true, true]);
        expect_piece(&mut sink, 1, &job.data[BLOCK..]).await?;
        drop(sink);
        while !state.connected().is_empty() {
            state.snapshot()?;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::select! {
        biased;
        _ = job.listener.accept() => bail!("reconnected to first bad source"),
        _ = second.accept() => bail!("reconnected to second bad source"),
        result = restore => result?,
    }
    assert_eq!(state.quarantine(), blocked);
    let stats = state.snapshot()?;
    let sources = stats.sources.context("missing final counters")?;
    assert_eq!(
        (stats.discovered, sources.tracker, sources.dht),
        (3, Some(2), Some(3))
    );
    assert_eq!((sources.hash_failures, sources.unrecovered_pieces), (2, 0));
    assert_eq!(sources.quarantined, 2);
    assert_eq!(state.left.load(Ordering::Acquire), 0);
    assert_eq!(
        state.downloaded.load(Ordering::Acquire),
        (BLOCK + 3 * TAIL) as u64
    );
    assert_available(&job.path)?;
    ensure!(fs::read(job.path)? == job.data, "repaired file mismatch");
    Ok(())
}

pub(super) async fn exercise_corruption(engine: &mut Engine, folder: &Path) -> Result<()> {
    let limits = configure(engine, JOBS).await?;
    let ready = Arc::new(Barrier::new(JOBS + 1));
    let mut runs = Vec::new();
    let mut repairs = JoinSet::new();
    for id in 0..JOBS {
        let name = format!("corrupt-{id}.bin");
        let job = add_fixture(engine, folder, &name, 40 + 2 * id as u8).await?;
        let entry = &engine.queue.entries()[id];
        assert_eq!(entry.torrent().key, job.key);
        let run = entry.run_id().context("missing download slot")?;
        runs.push(run);
        let client = task(engine, run);
        repairs.spawn(repair(
            job,
            client.address,
            client.state.clone(),
            ready.clone(),
        ));
    }
    // Stop all peers before each rediscovery so even a short-lived false
    // completion is visible in the queue, independently of polling frequency.
    let mut ticks = interval(Duration::from_millis(20));
    for failures in 0..=2 {
        let checkpoint = ready.wait();
        tokio::pin!(checkpoint);
        loop {
            tokio::select! {
                _ = &mut checkpoint => break,
                Some(result) = repairs.join_next() => {
                    result??;
                    bail!("repair ended before checkpoint {failures}");
                }
                _ = ticks.tick() => engine.tick().await?,
            }
        }
        if failures == 0 {
            continue; // all five peers received the prefix
        }
        engine.tick().await?;
        check_queue(engine, &runs, 0)?;
        for (i, &run) in runs.iter().enumerate() {
            let entry = &engine.queue.entries()[i];
            assert!(!entry.complete());
            assert_eq!(entry.downloaded(), BLOCK as u64);
            let bad = task(engine, run).state.quarantine();
            assert_eq!(bad.len(), failures);
            for &other in &runs {
                if other != run {
                    let neighbor = &task(engine, other).state;
                    assert!(bad.keys().all(|&addr| neighbor.allows_candidate(addr)));
                }
            }
        }
        ready.wait().await;
    }
    finish_repairs(engine, &runs, repairs, 3 * BLOCK + TAIL).await?;
    let [down, up] = limits.take_reservations();
    check_intervals(
        "corrupt download",
        JOBS,
        &down,
        DOWN_KIB as usize * 1024,
        (JOBS, 3 * JOBS),
    )?;
    check_intervals("corrupt upload", JOBS, &up, UP_BPS, (3 * JOBS, JOBS))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_downloads_survive_two_corrupt_sources_each() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().join("files");
    fs::create_dir(&folder)?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(super::super::Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let transfer = timeout(
        Duration::from_secs(40),
        exercise_corruption(&mut engine, &folder),
    )
    .await;
    timeout(Duration::from_secs(5), engine.shutdown())
        .await
        .context("shutdown stalled")??;
    transfer.context("repeated corruption stalled")?
}
