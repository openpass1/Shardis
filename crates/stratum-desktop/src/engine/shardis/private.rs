//! A private run receives candidates only from one tracker. The policy
//! tests use literal public endpoints without ever opening a socket.
use super::*;
use shardis_engine::network::Monitor;
use state::Discovery;

#[test]
fn private_discovery_is_tracker_only_even_on_public_interfaces() {
    let a = SocketAddr::from(([1, 1, 1, 1], 4141));
    let b = SocketAddr::new(a.ip(), 4142);
    let state = State::for_torrent(Scope::Public, Arc::default(), 32, true);
    let next = State::for_torrent(Scope::Public, Arc::default(), 32, true);
    state.resume();
    state.extend(&[a]);
    state.discovery(Discovery::Dht, Some(&[a]));
    state.pex_added(1);
    state.peer_connected(a);
    assert!(!state.allows_private_peer(a) && state.candidates().is_empty());
    let sources = state.snapshot().unwrap().sources.unwrap();
    assert_eq!((sources.dht, sources.pex), (None, 0));
    state.discovery(Discovery::Tracker, Some(&[a]));
    assert_eq!(state.candidates(), [a]);
    assert!(state.allows_private_peer(a) && !state.allows_private_peer(b));
    state.discovery(Discovery::Tracker, Some(&[b]));
    state.peer_connected(a);
    assert!(state.allows_private_peer(b) && !state.allows_private_peer(a));
    next.resume();
    assert!(!next.allows_private_peer(b));
    next.discovery(Discovery::Tracker, Some(&[a]));
    assert!(!state.allows_private_peer(a));
    state.corrupt(b);
    assert!(!state.allows_private_peer(b));
    next.stop.store(true, Ordering::Release);
    assert!(!next.allows_private_peer(a));
}

use std::{fs, io::ErrorKind, path::Path};

use crate::engine::{Backend, Engine, Running};
use librqbit_sha1_wrapper::{ISha1, Sha1};
use librqbit_utp::{SocketOpts, UtpSocket};
use live_upload::{ask, expect_piece, frame, request, send_piece};
use stratum_core::{Input, Queue, Status};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener as Server, TcpSocket, TcpStream, UdpSocket},
    time::{interval, sleep, timeout},
};

const DATA: &[u8] = b"private test data";
const LOCAL: (Ipv4Addr, u16) = (Ipv4Addr::LOCALHOST, 0);

fn metadata(tracker: SocketAddr, trap: SocketAddr) -> Vec<u8> {
    let stale = format!("http://{trap}/retired");
    let mut raw = format!("d8:announce{}:{stale}13:announce-listl", stale.len()).into_bytes();
    for path in ["primary", "secondary", "unused"] {
        let url = format!("http://{tracker}/{path}/path-token?passkey=query-token");
        raw.extend_from_slice(format!("l{}:{url}e", url.len()).as_bytes());
    }
    raw.extend_from_slice(
        format!(
            "e4:infod6:lengthi{}e4:name5:a.bin12:piece lengthi16384e6:pieces20:",
            DATA.len()
        )
        .as_bytes(),
    );
    let mut sha = Sha1::new();
    sha.update(DATA);
    raw.extend_from_slice(&sha.finish());
    raw.extend_from_slice(b"7:privatei1eee");
    raw
}

async fn announce(server: &Server, path: &str, event: &str, left: usize) -> Result<TcpStream> {
    let (stream, _, remaining) = announced(server, path, event).await?;
    ensure!(remaining == left);
    Ok(stream)
}

async fn announced(
    server: &Server,
    path: &str,
    event: &str,
) -> Result<(TcpStream, SocketAddr, usize)> {
    announced_hash(server, path, event, None).await
}

async fn announced_hash(
    server: &Server,
    path: &str,
    event: &str,
    hash: Option<&str>,
) -> Result<(TcpStream, SocketAddr, usize)> {
    let (mut stream, addr) = timeout(Duration::from_secs(5), server.accept())
        .await
        .with_context(|| format!("missing {event} on {path}"))??;
    ensure!(addr.ip().is_loopback());
    let mut header = [0; 8192];
    let mut len = 0;
    while !header[..len].ends_with(b"\r\n\r\n") {
        let n = stream.read(&mut header[len..]).await?;
        ensure!(n > 0);
        len += n;
    }
    let line = std::str::from_utf8(&header[..len])?.lines().next().unwrap();
    ensure!(
        line.starts_with(&format!("GET /{path}/path-token?passkey=query-token&")),
        "unexpected tracker for {path}"
    );
    let target = line.split_whitespace().nth(1).unwrap();
    let field = |key| target.split('&').find_map(|v| v.strip_prefix(key));
    if let Some(hash) = hash {
        assert_eq!(field("info_hash="), Some(hash));
    }
    ensure!(
        field("event=").unwrap_or_default() == event,
        "expected {event} on {path}"
    );
    let left = field("left=").context("missing left")?.parse()?;
    let port = field("port=").context("missing port")?.parse()?;
    ensure!(port != 0);
    if event == "stopped" {
        assert_eq!(field("numwant="), Some("0"));
    }
    Ok((stream, SocketAddr::new(addr.ip(), port), left))
}

async fn reply(mut stream: TcpStream, peers: &[SocketAddr], seconds: u32) -> Result<()> {
    let mut body = format!("d8:intervali{seconds}e5:peers{}:", peers.len() * 6).into_bytes();
    for peer in peers {
        assert_eq!(peer.ip(), Ipv4Addr::LOCALHOST);
        body.extend(Ipv4Addr::LOCALHOST.octets());
        body.extend(peer.port().to_be_bytes());
    }
    body.push(b'e');
    let header = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(&body).await?;
    Ok(())
}

// Advertise BEP 10 and DHT in both directions. A private peer must
// receive neither bit nor an extended handshake, even on an empty swarm.
fn hello(hash: [u8; 20]) -> [u8; 68] {
    let mut buf = [0; 68];
    buf[..20].copy_from_slice(b"\x13BitTorrent protocol");
    buf[25] = 0x10;
    buf[27] = 1;
    buf[28..48].copy_from_slice(&hash);
    buf[48..].fill(42);
    buf
}

async fn read_hello(stream: &mut (impl AsyncRead + Unpin), hash: [u8; 20]) -> Result<()> {
    let mut buf = [0; 68];
    stream.read_exact(&mut buf).await?;
    ensure!(buf[..20] == hello(hash)[..20] && buf[28..48] == hash);
    assert_eq!(buf[20..28], [0; 8]);
    Ok(())
}

async fn receive(mut peer: impl AsyncRead + AsyncWrite + Unpin, hash: [u8; 20]) -> Result<()> {
    peer.write_all(&hello(hash)).await?;
    read_hello(&mut peer, hash).await?;
    assert_eq!(frame(&mut peer).await?, [5, 0x80]);
    peer.write_all(&[0, 0, 0, 1, 2]).await?;
    assert_eq!(frame(&mut peer).await?, [1]);
    ask(&mut peer, 0, DATA.len()).await?;
    expect_piece(&mut peer, 0, DATA).await
}

fn tcp_except(excluded: &[SocketAddr]) -> Result<TcpSocket> {
    // TCP and UDP draw ports independently on Windows. Keep any collisions
    // reserved while choosing a distinct port for this peer.
    let mut occupied = Vec::new();
    loop {
        let socket = TcpSocket::new_v4()?;
        socket.bind(LOCAL.into())?;
        if !excluded.contains(&socket.local_addr()?) {
            return Ok(socket);
        }
        occupied.push(socket);
        ensure!(occupied.len() <= excluded.len());
    }
}

async fn denied_tcp(address: SocketAddr, hash: [u8; 20], allowed: &[SocketAddr]) -> Result<()> {
    let socket = tcp_except(allowed)?;
    let result = async {
        let mut tcp = socket.connect(address).await?;
        tcp.write_all(&hello(hash)).await?;
        tcp.read_u8().await
    }
    .await;
    assert!(
        matches!(result, Err(e) if matches!(e.kind(), ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted | ErrorKind::BrokenPipe))
    );
    Ok(())
}

async fn denied_syn(address: SocketAddr, allowed: &[SocketAddr]) -> Result<()> {
    let mut occupied = Vec::new();
    let socket = loop {
        let socket = UdpSocket::bind(LOCAL).await?;
        if !allowed.contains(&socket.local_addr()?) {
            break socket;
        }
        occupied.push(socket);
        ensure!(occupied.len() <= allowed.len());
    };
    let mut syn = [0; 20];
    syn[0] = 0x41;
    syn[2..4].copy_from_slice(&42u16.to_be_bytes());
    syn[16..18].copy_from_slice(&17u16.to_be_bytes());
    for _ in 0..3 {
        socket.send_to(&syn, address).await?;
        assert!(
            timeout(Duration::from_millis(80), socket.recv_from(&mut [0; 128]))
                .await
                .is_err()
        );
    }
    Ok(())
}

async fn exchange(
    server: &Server,
    trap: &Server,
    address: SocketAddr,
    hash: [u8; 20],
    state: &State,
) -> Result<()> {
    let mut primary = announce(server, "primary", "started", DATA.len()).await?;
    assert_eq!(state.snapshot()?.discovered, 0);
    // A tracker-supplied redirect and an initial candidate both point
    // at the trap. Only the endpoints from the original tiers may be used.
    let redirect = format!(
        "HTTP/1.1 302 Found\r\nLocation: http://{}/secret\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
        trap.local_addr()?
    );
    primary.write_all(redirect.as_bytes()).await?;
    drop(primary);
    reply(
        announce(server, "primary", "stopped", DATA.len()).await?,
        &[],
        60,
    )
    .await?;
    let next = announce(server, "secondary", "started", DATA.len()).await?;
    denied_tcp(address, hash, &[]).await?;
    assert_eq!(state.snapshot()?.discovered, 0);
    let seed = Server::bind(LOCAL).await?;
    reply(next, &[seed.local_addr()?], 300).await?;
    let (mut source, _) = timeout(Duration::from_secs(4), seed.accept())
        .await
        .context("no private TCP request")??;
    read_hello(&mut source, hash).await?;
    source.write_all(&hello(hash)).await?;
    assert_eq!(frame(&mut source).await?, [2]);
    source
        .write_all(&[0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1])
        .await?;
    assert_eq!(frame(&mut source).await?, request(0, DATA.len()));
    send_piece(&mut source, 0, DATA).await?;
    let complete = announce(server, "secondary", "completed", 0).await?;
    let opts = SocketOpts::default();
    let _guard = opts.cancellation_token.clone().drop_guard();
    let udp = UtpSocket::new_udp_with_opts(LOCAL.into(), opts, Default::default()).await?;
    let tcp = tcp_except(&[udp.bind_addr()])?;
    let peers = [tcp.local_addr()?, udp.bind_addr()];
    reply(complete, &peers, 1).await?;
    while !peers.iter().all(|&peer| state.allows_private_peer(peer)) {
        state.snapshot()?;
        sleep(Duration::from_millis(10)).await;
    }
    let approved = [seed.local_addr()?, peers[0], peers[1]];
    tokio::try_join!(
        receive(tcp.connect(address).await?, hash),
        receive(udp.connect(address).await?, hash),
        denied_tcp(address, hash, &approved),
        denied_syn(address, &approved),
    )?;
    // Losing the current tracker after it granted peers must not make
    // the client query the next tracker with the existing pool.
    let mut refresh = announce(server, "secondary", "", 0).await?;
    refresh
        .write_all(b"HTTP/1.1 503 Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
        .await?;
    drop(refresh);
    while !state.snapshot()?.sources.unwrap().tracker_failed {
        sleep(Duration::from_millis(10)).await;
    }
    let snapshot = state.snapshot()?;
    let sources = snapshot.sources.unwrap();
    assert!(sources.private);
    assert_eq!(
        (sources.tracker, sources.dht, sources.pex),
        (Some(2), None, 0)
    );
    assert_eq!(snapshot.progress_bytes, DATA.len() as u64);
    assert_eq!(snapshot.uploaded_bytes, 2 * DATA.len() as u64);
    assert!(
        timeout(Duration::from_millis(350), server.accept())
            .await
            .is_err()
    );
    Ok(())
}

async fn exercise(engine: &mut Engine, directory: &Path) -> Result<()> {
    let server = Server::bind(LOCAL).await?;
    let trap = Server::bind(LOCAL).await?;
    let raw = metadata(server.local_addr()?, trap.local_addr()?);
    let hash = TorrentFile::parse_for_session(&raw, Scope::Loopback)?.hash;
    let input = directory.join("private.torrent");
    fs::write(&input, &raw)?;
    let mut preview = engine.preview(Source::File(input)).await?;
    preview.peers.push(trap.local_addr()?);
    let key = preview.meta.key.clone();
    let mut settings = engine.queue.settings().clone();
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    engine.add(&preview, directory, vec![0]).await?;
    let run = engine.queue.entries()[0]
        .run_id()
        .context("missing private job")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let address = task.address;
    let state = task.state.clone();
    let mut ticks = interval(Duration::from_millis(15));
    let network = exchange(&server, &trap, address, hash, &state);
    tokio::pin!(network);
    loop {
        tokio::select! {
            result = &mut network => break result?,
            _ = ticks.tick() => {
                engine.tick().await?;
                if let Status::Failed(reason) = engine.queue.entries()[0].status() {
                    anyhow::bail!("private transfer failed {reason}");
                }
            }
        }
    }
    assert_eq!(engine.queue.entries()[0].status(), Status::Seeding);
    assert_eq!(fs::read(directory.join("a.bin"))?, DATA);
    tokio::try_join!(engine.apply(Input::Stop(key.clone())), async {
        reply(announce(&server, "secondary", "stopped", 0).await?, &[], 60).await
    })?;
    assert!(state.stopped());
    // A fresh run must not re-use addresses returned before Stop.
    engine.apply(Input::Resume(key)).await?;
    loop {
        ticks.tick().await;
        engine.tick().await?;
        let entry = &engine.queue.entries()[0];
        if entry.status() == Status::Seeding
            && entry
                .run_id()
                .and_then(|r| engine.snapshot(r))
                .is_some_and(|s| s.phase == Phase::Live)
        {
            break;
        }
    }
    let run = engine.queue.entries()[0].run_id().unwrap();
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    let state = task.state.clone();
    reply(announce(&server, "primary", "started", 0).await?, &[], 1).await?;
    while state.snapshot()?.sources.unwrap().tracker != Some(0) {
        sleep(Duration::from_millis(10)).await;
    }
    assert!(state.candidates().is_empty());
    denied_tcp(task.address, hash, &[]).await?;
    let mut refresh = announce(&server, "primary", "", 0).await?;
    refresh
        .write_all(b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: 5\r\n\r\ntoken")
        .await?;
    drop(refresh);
    loop {
        ticks.tick().await;
        engine.tick().await?;
        if let Status::Failed(reason) = engine.queue.entries()[0].status() {
            ensure!(reason.contains("отклонил") && !reason.contains("token"));
            break;
        }
    }
    assert!(state.stopped());
    engine.shutdown().await?;
    assert!(
        timeout(Duration::from_millis(100), server.accept())
            .await
            .is_err()
    );
    assert!(
        timeout(Duration::from_millis(100), trap.accept())
            .await
            .is_err()
    );
    assert!(
        engine
            .log
            .iter()
            .all(|msg| !msg.contains("token") && !msg.contains("passkey"))
    );
    Ok(())
}

fn client(home: &Path) -> Result<Engine> {
    Engine::with_backend(
        Queue::open(home.join("queue.sqlite"))?,
        Backend::Shardis(Session::new(true)),
        home.join("profile/torrents"),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_tracker_only_download_upload_failure_and_resume() -> Result<()> {
    let home = tempfile::tempdir()?;
    let mut engine = client(home.path())?;
    let result = timeout(Duration::from_secs(20), exercise(&mut engine, home.path())).await;
    timeout(Duration::from_secs(5), engine.shutdown()).await??;
    result.context("private exchange stalled")?
}

async fn start_client(engine: &mut Engine, home: &Path, raw: &[u8]) -> Result<Arc<State>> {
    let input = home.join("private.torrent");
    fs::write(&input, raw)?;
    let mut settings = engine.queue.settings().clone();
    settings.seed_after_completion = true;
    engine.apply(Input::Configure(settings)).await?;
    let preview = engine.preview(Source::File(input)).await?;
    let ids = preview.meta.files.iter().map(|f| f.id).collect();
    let plan = engine.plan(&preview, home, ids, false)?;
    engine.commit(&preview, plan).await?;
    let run = engine.queue.entries()[0]
        .run_id()
        .context("missing private client")?;
    let Running::Shardis(task) = &engine.active[&run].handle else {
        unreachable!()
    };
    Ok(task.state.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_clients_exchange_using_only_announced_endpoints() -> Result<()> {
    exchange_clients(Format::V1).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_v2_clients_skip_gaps_in_tracker_and_transfer_counters() -> Result<()> {
    exchange_clients(Format::V2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_hybrid_uses_one_tracker_identity_and_excludes_padding() -> Result<()> {
    exchange_clients(Format::Hybrid).await
}

#[derive(PartialEq)]
enum Format {
    V1,
    V2,
    Hybrid,
}

const TAIL: &[u8] = b"short tail";

fn private_v2(server: SocketAddr, hybrid: bool) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let url = format!("http://{server}/primary/path-token?passkey=query-token");
    let mut raw = format!("d8:announce{}:{url}4:infod9:file treed", url.len()).into_bytes();
    for (name, bytes) in [("a.bin", DATA), ("b.bin", TAIL)] {
        raw.extend(format!("5:{name}d0:d6:lengthi{}e11:pieces root32:", bytes.len()).bytes());
        raw.extend(Sha256::digest(bytes));
        raw.extend(b"ee");
    }
    raw.push(b'e');
    if hybrid {
        raw.extend(b"5:filesl");
        for (name, data) in [("a.bin", DATA), ("b.bin", TAIL)] {
            let pad = 16384 - data.len();
            raw.extend(format!("d6:lengthi{}e4:pathl5:{name}ee", data.len()).bytes());
            raw.extend(format!("d4:attr1:p6:lengthi{pad}e4:pathl4:.pad5:{pad}ee").bytes());
        }
        raw.push(b'e');
    }
    raw.extend(b"12:meta versioni2e4:name4:demo12:piece lengthi16384e");
    if hybrid {
        raw.extend(b"6:pieces40:");
        for data in [DATA, TAIL] {
            let mut piece = data.to_vec();
            piece.resize(16384, 0);
            let mut sha = Sha1::new();
            sha.update(&piece);
            raw.extend(sha.finish());
        }
    }
    raw.extend(b"7:privatei1ee12:piece layersdee");
    raw
}

async fn exchange_clients(format: Format) -> Result<()> {
    let server = Server::bind(LOCAL).await?;
    let trap = Server::bind(LOCAL).await?;
    let from = tempfile::tempdir()?;
    let to = tempfile::tempdir()?;
    fs::write(from.path().join("a.bin"), DATA)?;
    let v2 = format != Format::V1;
    let (raw, total) = if v2 {
        fs::write(from.path().join("b.bin"), TAIL)?;
        (
            private_v2(server.local_addr()?, format == Format::Hybrid),
            DATA.len() + TAIL.len(),
        )
    } else {
        (
            metadata(server.local_addr()?, trap.local_addr()?),
            DATA.len(),
        )
    };
    let torrent = TorrentFile::parse_for_session(&raw, Scope::Loopback)?;
    let id = torrent
        .info
        .v1_hash()
        .unwrap_or_else(|| torrent.info.full_hash()[..20].try_into().unwrap());
    let mut encoded = String::new();
    for b in id {
        use std::fmt::Write;
        if b.is_ascii_alphanumeric() {
            encoded.push(b as char);
        } else {
            write!(encoded, "%{b:02X}")?;
        }
    }
    let mut seed = client(from.path())?;
    let mut leech = client(to.path())?;
    let source = start_client(&mut seed, from.path(), &raw).await?;
    let sink = start_client(&mut leech, to.path(), &raw).await?;
    let key = &leech.queue.entries()[0].torrent().key;
    assert_eq!(key.len(), if v2 { 64 } else { 40 });
    assert_eq!(key, &seed.queue.entries()[0].torrent().key);
    assert!(source.private && sink.private);
    let tracker = async {
        let a = announced_hash(&server, "primary", "started", Some(&encoded)).await?;
        let b = announced_hash(&server, "primary", "started", Some(&encoded)).await?;
        let (s, l) = if a.2 == 0 { (a, b) } else { (b, a) };
        ensure!(s.2 == 0 && l.2 == total && s.1 != l.1);
        ensure!(source.private_connector().is_some() && sink.private_connector().is_some());
        reply(s.0, &[l.1], 300).await?;
        while !source.allows_private_peer(l.1) {
            source.snapshot()?;
            sleep(Duration::from_millis(10)).await;
        }
        // Neither tracker nor test knows the ephemeral TCP source port.
        // The downloader must use the listener's own UDP port on fallback.
        reply(l.0, &[s.1], 300).await?;
        let (stream, peer, left) =
            announced_hash(&server, "primary", "completed", Some(&encoded)).await?;
        ensure!(peer == l.1 && left == 0 && sink.allows_private_peer(s.1));
        reply(stream, &[], 300).await?;
        while sink.snapshot()?.phase != Phase::Live
            || source.snapshot()?.uploaded_bytes < total as u64
        {
            sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    };
    timeout(Duration::from_secs(20), async {
        tokio::pin!(tracker);
        let mut ticks = interval(Duration::from_millis(15));
        loop {
            tokio::select! {
                result = &mut tracker => break result,
                _ = ticks.tick() => {
                    seed.tick().await?;
                    leech.tick().await?;
                    source.snapshot()?;
                    sink.snapshot()?;
                }
            }
        }
    })
    .await
    .context("private client exchange stalled")??;
    assert_eq!(fs::read(to.path().join("a.bin"))?, DATA);
    if v2 {
        assert_eq!(fs::read(to.path().join("b.bin"))?, TAIL);
        assert!(!to.path().join(".pad").exists());
    }
    assert_eq!(source.snapshot()?.uploaded_bytes, total as u64);
    assert_eq!(sink.snapshot()?.progress_bytes, total as u64);
    tokio::try_join!(seed.shutdown(), leech.shutdown(), async {
        for _ in 0..2 {
            let (stream, _, left) =
                announced_hash(&server, "primary", "stopped", Some(&encoded)).await?;
            ensure!(left == 0);
            reply(stream, &[], 60).await?;
        }
        Ok::<_, anyhow::Error>(())
    })?;
    Ok(())
}
