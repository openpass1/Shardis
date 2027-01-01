//! Exercise the desktop listener with an unmodified registry µTP client.
use super::super::live_upload::{frame, handshake};
use super::*;
use librqbit_utp::{SocketOpts, UtpSocket, UtpStream};
use std::{io::ErrorKind, net::Ipv4Addr, num::NonZeroUsize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, UdpSocket},
    time::sleep,
};

fn options() -> SocketOpts {
    SocketOpts {
        max_live_vsocks: NonZeroUsize::new(1),
        vsock_rx_bufsize_bytes: NonZeroUsize::new(128 * 1024),
        disable_nagle: true,
        ..Default::default()
    }
}

async fn open(seed: &Ready, opts: &SocketOpts) -> Result<UtpStream> {
    let snapshot = seed.state.snapshot()?;
    let sources = snapshot.sources.context("missing listener status")?;
    ensure!(
        sources.utp_listening && sources.listen_port == seed.address.port(),
        "no µTP listener on the confirmed TCP endpoint {}",
        seed.address
    );
    let socket = UtpSocket::new_udp_with_opts(
        (Ipv4Addr::LOCALHOST, 0).into(),
        opts.clone(),
        Default::default(),
    )
    .await?;
    let peer = socket.connect(seed.address).await?;
    assert_eq!(peer.remote_addr(), seed.address);
    Ok(peer)
}

async fn mixed(engine: &mut Engine, folder: &Path) -> Result<()> {
    let opts = options();
    let _cancel = opts.cancellation_token.clone().drop_guard();
    let (limits, seeds) = prepare(engine, folder, MBPS).await?;
    let mut pairs = Vec::new();
    let mut states = Vec::new();
    for seed in &seeds {
        // TCP handshake also establishes that the queue released this
        // job's listener. Both transports must use the advertised port.
        let tcp = receiver(seed.address, seed.hash, 0xff).await?;
        let mut utp = open(seed, &opts).await?;
        handshake(&mut utp, seed.hash, 54).await?;
        assert_eq!(frame(&mut utp).await?, [5, 0xff]);
        utp.write_all(&[0, 0, 0, 1, 2]).await?;
        assert_eq!(frame(&mut utp).await?, [1]);
        pairs.push((tcp, utp));
        states.push(seed.state.clone());
    }
    for i in 0..PIECES {
        for (tcp, utp) in &mut pairs {
            if i % 2 == 0 {
                ask(tcp, i as u32, BLOCK).await?;
            } else {
                ask(utp, i as u32, BLOCK).await?;
            }
        }
    }
    let read = async {
        for ((tcp, utp), seed) in pairs.iter_mut().zip(&seeds) {
            for (index, piece) in seed.data.chunks(BLOCK).enumerate() {
                if index % 2 == 0 {
                    expect_piece(tcp, index as u32, piece).await?;
                } else {
                    expect_piece(utp, index as u32, piece).await?;
                }
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(read, observe(&states))?;
    let [down, up] = limits.take_reservations();
    assert!(down.is_empty());
    check_rate(&up)?;
    for seed in &seeds {
        assert_eq!(seed.state.snapshot()?.uploaded_bytes, FILE_BYTES as u64);
        let connected = seed.state.connected();
        assert_eq!(connected.len(), 2);
        assert!(
            connected
                .iter()
                .all(|p| p.uploaded == FILE_BYTES as u64 / 2)
        );
    }

    // Seven partial µTP handshakes fill the remaining dispatcher
    // capacity. None can claim a worker needed by a confirmed TCP peer.
    let first = &seeds[0];
    let mut partial = Vec::new();
    for _ in 0..7 {
        let mut peer = open(first, &opts).await?;
        peer.write_all(b"\x13Bit").await?;
        partial.push(peer);
    }
    let mut extra = Vec::new();
    for _ in 0..6 {
        extra.push(receiver(first.address, first.hash, 0xff).await?);
    }
    assert_eq!(first.state.connected().len(), 8);
    // The ninth connection can wait for rotation, without a ninth unchoke.
    let mut standby = TcpStream::connect(first.address).await?;
    handshake(&mut standby, first.hash, 55).await?;
    assert_eq!(frame(&mut standby).await?, [5, 0xff]);
    standby.write_all(&[0, 0, 0, 1, 2]).await?;
    let wait = timeout(Duration::from_millis(150), standby.read_u8()).await;
    assert!(wait.is_err());
    // A prompt close can be reported on connect itself by Winsock.
    // Idle TCP would otherwise wait for a full handshake (10 seconds).
    let tenth = async { TcpStream::connect(first.address).await?.read_u8().await };
    match timeout(Duration::from_secs(2), tenth).await? {
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::UnexpectedEof
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
            ) => {}
        other => bail!("unexpected tenth peer outcome {other:?}"),
    }
    let key = engine.queue.entries()[0].torrent().key.clone();
    timeout(Duration::from_secs(3), engine.apply(Input::Stop(key))).await??;
    assert!(first.state.stopped() && first.state.connected().is_empty());
    assert_eq!(first.state.snapshot()?.uploaded_bytes, FILE_BYTES as u64);
    let _rebound = UdpSocket::bind(first.address)
        .await
        .with_context(|| format!("UDP rebind after Stop at {}", first.address))?;
    // All remaining peers must still be usable on their original ports.
    for ((tcp, utp), seed) in pairs.iter_mut().zip(&seeds).skip(1) {
        ask(tcp, 1, BLOCK).await?;
        ask(utp, 0, BLOCK).await?;
        expect_piece(tcp, 1, &seed.data[BLOCK..2 * BLOCK]).await?;
        expect_piece(utp, 0, &seed.data[..BLOCK]).await?;
    }
    drop((extra, partial, standby));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn five_mixed_uploads_share_the_budget_and_stop_with_a_partial_handshake() -> Result<()> {
    run(mixed).await
}

async fn stalled(engine: &mut Engine, folder: &Path) -> Result<()> {
    let opts = options();
    let _cancel = opts.cancellation_token.clone().drop_guard();
    let (limits, seeds) = prepare(engine, folder, 1000).await?;
    let seed = &seeds[0];
    let _ready = receiver(seed.address, seed.hash, 0xff).await?;
    let mut peer = open(seed, &opts).await?;
    handshake(&mut peer, seed.hash, 66).await?;
    assert_eq!(frame(&mut peer).await?, [5, 0xff]);
    peer.write_all(&[0, 0, 0, 1, 2]).await?;
    assert_eq!(frame(&mut peer).await?, [1]);
    // Exhaust the sender's window without reading. Require a charged
    // but unwritten payload before Stop, as in the separate TCP test.
    for _ in 0..1024 {
        ask(&mut peer, 0, BLOCK).await?;
    }
    let before = timeout(Duration::from_secs(5), async {
        loop {
            let sent = seed.state.uploaded.load(Ordering::Acquire);
            if let Some((at, count)) = limits.last_upload_reservation()
                && at.elapsed() > Duration::from_millis(300)
                && sent > 0
                && sent + BLOCK as u64 == (count * BLOCK) as u64
            {
                break sent;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("µTP write did not stall")?;
    let mut uploads: Vec<_> = seed
        .state
        .connected()
        .iter()
        .map(|peer| peer.uploaded)
        .collect();
    uploads.sort_unstable();
    assert_eq!(uploads, [0, before]);
    let key = engine.queue.entries()[0].torrent().key.clone();
    timeout(Duration::from_secs(3), engine.apply(Input::Stop(key))).await??;
    assert!(seed.state.connected().is_empty() && seed.state.stopped());
    assert_eq!(seed.state.snapshot()?.uploaded_bytes, before);
    assert_available(&folder.join("seed-0.bin"))?;
    drop(peer);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn utp_stop_interrupts_a_pending_write_without_crediting_it() -> Result<()> {
    run(stalled).await
}

async fn busy_udp(engine: &mut Engine, folder: &Path) -> Result<()> {
    let mut settings = engine.queue.settings().clone();
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let (hash, data) = seed(engine, folder, 0).await?;
    let run = engine.queue.entries()[0]
        .run_id()
        .context("missing check")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let address = task.address;
    let state = task.state.clone();
    // The TCP port is reserved during the local check. UDP must not be
    // opened before the queue grants permission to seed.
    let occupied = UdpSocket::bind(address)
        .await
        .with_context(|| format!("UDP bind during local check at {address}"))?;
    let mut ticks = interval(Duration::from_millis(20));
    loop {
        ticks.tick().await;
        engine.tick().await?;
        match engine.queue.entries()[0].status() {
            Status::Seeding => break,
            Status::Failed(reason) => bail!("{reason}"),
            _ => {}
        }
    }
    let mut tcp = receiver(address, hash, 0xff).await?;
    ask(&mut tcp, 0, BLOCK).await?;
    expect_piece(&mut tcp, 0, &data[..BLOCK]).await?;
    assert_eq!(occupied.local_addr()?, address);
    let sources = state.snapshot()?.sources.context("no listener state")?;
    assert!(!sources.utp_listening);
    assert!(matches!(
        sources.utp_error,
        Some("in_use" | "denied" | "bind")
    ));
    assert_eq!(sources.upload_interested, 1);
    assert_eq!(sources.upload_requests, 1);
    assert_eq!(sources.upload_refused, 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn occupied_udp_port_keeps_tcp_seeding() -> Result<()> {
    run(busy_udp).await
}

// No UDP traffic at all. After each successful TCP accept the backlog is
// empty again. A blocking second accept would prevent Stop from
// reaching the worker join even with a deadline on the test future.
async fn idle_listeners(engine: &mut Engine, folder: &Path) -> Result<()> {
    let (_, seeds) = prepare(engine, folder, MBPS).await?;
    let mut receivers = JoinSet::new();
    for seed in &seeds {
        let (address, hash) = (seed.address, seed.hash);
        receivers.spawn(async move {
            let tcp = receiver(address, hash, 0xff).await?;
            let mut partial = TcpStream::connect(address).await?;
            partial.write_all(b"\x13Bit").await?;
            // A later full hello proves that the partial one was admitted
            // and the listener is still accepting new peers.
            let next = receiver(address, hash, 0xff).await?;
            Ok::<_, anyhow::Error>((tcp, partial, next))
        });
    }
    let mut held = Vec::new();
    while let Some(done) = receivers.join_next().await {
        held.push(done??);
    }
    for seed in &seeds {
        assert_eq!(seed.state.connected().len(), 2);
    }
    for (_, partial, _) in &mut held {
        assert!(
            timeout(Duration::from_millis(30), partial.read_u8())
                .await
                .is_err()
        );
    }
    timeout(Duration::from_secs(3), engine.shutdown()).await??;
    for (_, partial, _) in &mut held {
        let closed = timeout(Duration::from_secs(1), partial.read_u8())
            .await?
            .unwrap_err();
        assert!(matches!(
            closed.kind(),
            ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
        ));
    }
    for seed in &seeds {
        assert!(seed.state.stopped() && seed.state.connected().is_empty());
        assert_eq!(seed.state.uploaded.load(Ordering::Acquire), 0);
        let _rebound = UdpSocket::bind(seed.address)
            .await
            .with_context(|| format!("UDP rebind after shutdown at {}", seed.address))?;
    }
    drop(held);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_udp_and_partial_tcp_do_not_prevent_five_listener_joins() -> Result<()> {
    run(idle_listeners).await
}
