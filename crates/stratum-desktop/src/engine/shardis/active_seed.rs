//! Both transfers below use only sockets initiated by Shardis. The remote
//! client never opens a connection to our listener.
use std::{
    fs,
    io::ErrorKind,
    net::SocketAddr,
    num::NonZeroU32,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use shardis_engine::network::{Monitor, Scope};
use stratum_core::{Input, Queue, Status, UploadLimit};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};

use super::{
    Limits, Session, State,
    live_upload::{
        BLOCK, Fixture, TAIL, add_fixture, ask, expect_interest, expect_piece, frame, handshake,
        request, send_piece,
    },
    state::Discovery,
};
use crate::engine::{Backend, Engine, Running};

async fn seed(engine: &mut Engine) -> Result<()> {
    loop {
        engine.tick().await?;
        match engine.queue.entries()[0].status() {
            Status::Seeding => return Ok(()),
            Status::Failed(error) => bail!("{error}"),
            _ => sleep(Duration::from_millis(10)).await,
        }
    }
}

async fn supply_tail(job: &Fixture) -> Result<TcpStream> {
    let (mut peer, _) = job.listener.accept().await?;
    handshake(&mut peer, job.hash, 44).await?;
    expect_interest(&mut peer, 2, 1).await?;
    peer.write_all(&[0, 0, 0, 2, 5, 0x40, 0, 0, 0, 1, 1])
        .await?;
    assert_eq!(frame(&mut peer).await?, request(1, TAIL));
    send_piece(&mut peer, 1, &job.data[BLOCK..]).await?;
    Ok(peer)
}

async fn exercise(ready: bool) -> Result<()> {
    let home = tempfile::tempdir()?;
    let session = Session::new(true);
    let limits = session.limits.clone();
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(session),
        home.path().join("profile/torrents"),
    )?;
    let mut settings = engine.queue.settings().clone();
    settings.auto_start = false;
    settings.seed_after_completion = true;
    settings.upload = UploadLimit::Mbps(NonZeroU32::new(1).unwrap());
    engine.apply(Input::Configure(settings)).await?;
    let job = add_fixture(&mut engine, home.path(), "seed.bin", 73).await?;
    let mut local = job.data.clone();
    if !ready {
        local[BLOCK..].fill(0);
    }
    fs::write(&job.path, local)?;
    limits.record_reservations();
    engine.apply(Input::Resume(job.key.clone())).await?;
    let run = engine.queue.entries()[0].run_id().context("missing run")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let state = task.state.clone();
    let mut peer = if ready {
        seed(&mut engine).await?;
        let (mut peer, _) = job.listener.accept().await?;
        handshake(&mut peer, job.hash, 45).await?;
        assert_eq!(frame(&mut peer).await?, [5, 0xc0]);
        peer
    } else {
        let (mut peer, ()) = tokio::try_join!(supply_tail(&job), seed(&mut engine))?;
        // Crossed endgame replies after cancellation must neither change
        // the verified tail on disk nor close this useful connection.
        for _ in 0..8 {
            send_piece(&mut peer, 1, &[0; TAIL]).await?;
        }
        // Past the old two-second deadline. Only this very same connection
        // can deliver the first piece to the complementary peer.
        sleep(Duration::from_millis(2300)).await;
        peer
    };
    peer.write_all(&[0, 0, 0, 1, 2]).await?;
    loop {
        match frame(&mut peer).await?.as_slice() {
            [1] => break,
            [3] if !ready => (),
            msg => bail!("unexpected control message {msg:?}"),
        }
    }
    // Both complete blocks must pass through the same 1 Mbit/s budget.
    for _ in 0..2 {
        ask(&mut peer, 0, BLOCK).await?;
        expect_piece(&mut peer, 0, &job.data[..BLOCK]).await?;
    }
    loop {
        let stats = state.snapshot()?;
        let sources = stats.sources.unwrap();
        assert_eq!(sources.incoming, 0);
        assert_eq!(sources.accepted_bytes, if ready { 0 } else { TAIL as u64 });
        assert_eq!(sources.seed_dials, u64::from(ready));
        if sources.seed_outgoing == 1 && stats.uploaded_bytes == (2 * BLOCK) as u64 {
            assert_eq!(sources.seed_uploaded_bytes, stats.uploaded_bytes);
            assert_eq!(sources.upload_interested, 1);
            assert_eq!(sources.upload_requests, 2);
            assert_eq!(sources.seed_requests, 2);
            assert_eq!(sources.upload_refused, 0);
            assert_eq!(sources.upload_cancels, 0);
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    let [_, grants] = limits.take_reservations();
    assert_eq!(grants.len(), 2);
    assert!(grants[1].0 - grants[0].0 >= Duration::from_millis(130));
    timeout(
        Duration::from_secs(3),
        engine.apply(Input::Stop(job.key.clone())),
    )
    .await??;
    assert_eq!(engine.queue.entries()[0].status(), Status::Stopped);
    match peer.read(&mut [0]).await {
        Ok(0) => {}
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) => {}
        result => bail!("peer still open after Stop: {result:?}"),
    }
    assert_eq!(fs::read(job.path)?, job.data);
    engine.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_seed_finds_a_receiver_without_inbound_connections() -> Result<()> {
    timeout(Duration::from_secs(15), exercise(true)).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outgoing_partial_peer_can_request_after_download_finishes() -> Result<()> {
    timeout(Duration::from_secs(15), exercise(false)).await?
}

#[test]
fn active_seed_requires_host_approval_and_private_tracker_permission() {
    let limits = Arc::new(Limits::default());
    let state = State::for_torrent(Scope::Loopback, limits.clone(), 32, true);
    let address = SocketAddr::from(([127, 0, 0, 1], 4567));
    state.resume();
    state.extend(&[address]);
    state.discovery(Discovery::Dht, Some(&[address]));
    assert!(state.try_seed_socket(address, false).is_none());
    state.discovery(Discovery::Tracker, Some(&[address]));
    assert!(state.try_seed_socket(address, true).is_none());
    state.seed_ready.store(true, Ordering::Release);
    assert!(state.try_seed_socket(address, true).is_some());
    let other = State::new(Scope::Loopback, limits, 32);
    other.resume();
    other.seed_ready.store(true, Ordering::Release);
    assert!(other.try_seed_socket(address, true).is_none());
    state.corrupt(address);
    assert!(state.try_seed_socket(address, false).is_none());
    state.stop.store(true, Ordering::Release);
    assert!(state.try_seed_socket(address, true).is_none());
}

async fn extension(peer: &mut TcpStream, id: u8, data: &[u8]) -> Result<()> {
    peer.write_u32(2 + data.len() as u32).await?;
    peer.write_all(&[20, id]).await?;
    peer.write_all(data).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seed_uses_pex_and_publishes_only_after_the_second_handshake() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = Engine::with_backend(
        Queue::open(home.path().join("queue.sqlite"))?,
        Backend::Shardis(Session::new(true)),
        home.path().join("profile/torrents"),
    )?;
    let mut settings = engine.queue.settings().clone();
    settings.auto_start = false;
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let job = add_fixture(&mut engine, home.path(), "pex.bin", 73).await?;
    fs::write(&job.path, &job.data)?;
    engine.apply(Input::Resume(job.key.clone())).await?;
    let result = timeout(Duration::from_secs(15), async {
        seed(&mut engine).await?;
        let (mut first, _) = job.listener.accept().await?;
        let mut hello = [0; 68];
        hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
        hello[25] = 0x10;
        hello[28..48].copy_from_slice(&job.hash);
        hello[48..].fill(46);
        first.write_all(&hello).await?;
        first.read_exact(&mut hello).await?;
        assert_eq!(hello[25] & 0x10, 0x10);
        assert_eq!(frame(&mut first).await?, [5, 0xc0]);
        assert!(
            frame(&mut first)
                .await?
                .starts_with(b"\x14\0d1:md11:ut_metadatai1e6:ut_pexi3e")
        );
        extension(&mut first, 0, b"d1:md6:ut_pexi7eee").await?;

        // The only source for the second address is the first peer's PEX.
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await?;
        let port = listener.local_addr()?.port().to_be_bytes();
        let mut hint = b"d5:added6:\x7f\0\0\x01".to_vec();
        hint.extend_from_slice(&port);
        hint.push(b'e');
        extension(&mut first, 3, &hint).await?;
        let (mut second, _) = listener.accept().await?;
        assert!(
            timeout(Duration::from_millis(250), first.peek(&mut [0]))
                .await
                .is_err()
        );
        handshake(&mut second, job.hash, 47).await?;
        assert_eq!(frame(&mut second).await?, [5, 0xc0]);
        let mut expected = b"\x14\x07d5:added6:\x7f\0\0\x01".to_vec();
        expected.extend_from_slice(&port);
        expected.extend_from_slice(b"7:added.f1:\x10e");
        assert_eq!(frame(&mut first).await?, expected);
        second.write_all(&[0, 0, 0, 1, 2]).await?;
        assert_eq!(frame(&mut second).await?, [1]);
        ask(&mut second, 0, BLOCK).await?;
        expect_piece(&mut second, 0, &job.data[..BLOCK]).await?;
        let run = engine.queue.entries()[0].run_id().context("missing run")?;
        let Running::Shardis(task) = &engine.active[&run].handle else {
            unreachable!()
        };
        let sources = task.state.snapshot()?.sources.unwrap();
        assert_eq!(sources.pex, 1);
        assert_eq!(sources.seed_dials, 2);
        Ok::<_, anyhow::Error>(())
    })
    .await;
    engine.shutdown().await?;
    result.context("active seed PEX timed out")?
}
