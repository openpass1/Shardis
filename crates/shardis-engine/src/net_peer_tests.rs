use super::super::{Block, Command, Event, Network, V1, codec, spawn};
use super::{PeerTransport, Policy, Scope, start};
use std::{
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UdpSocket},
    sync::mpsc,
    time::{Duration, sleep, timeout},
};

#[tokio::test]
async fn checks_scope_before_either_transport() {
    for policy in [PeerTransport::TcpThenUtp, PeerTransport::Utp] {
        for (scope, address, kind) in [
            (Scope::Public, "127.0.0.1:6881", ErrorKind::PermissionDenied),
            (Scope::Public, "[::1]:6881", ErrorKind::PermissionDenied),
            (
                Scope::Loopback,
                "192.0.2.1:6881",
                ErrorKind::PermissionDenied,
            ),
            (Scope::Loopback, "127.0.0.1:0", ErrorKind::InvalidInput),
        ] {
            let network = Network {
                scope,
                transport: policy,
                ..Default::default()
            };
            let policy = Policy::new(&network, address.parse().unwrap(), None);
            let result = start(&policy, &[0; 68]).await;
            assert!(matches!(result, Err(e) if e.kind() == kind));
        }
    }
}

async fn paired_ports() -> io::Result<(TcpListener, UdpSocket)> {
    for _ in 0..16 {
        let tcp = TcpListener::bind("127.0.0.1:0").await?;
        match UdpSocket::bind(tcp.local_addr()?).await {
            Ok(udp) => return Ok((tcp, udp)),
            Err(e) if e.kind() == ErrorKind::AddrInUse => continue,
            Err(e) => return Err(e),
        }
    }
    Err(ErrorKind::AddrInUse.into())
}

struct Authorized(AtomicBool);

impl crate::network::Monitor for Authorized {
    fn allows_private_session(&self) -> bool {
        true
    }
    fn allows_private_peer(&self, _: std::net::SocketAddr) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[tokio::test]
async fn private_peer_is_checked_before_tcp_and_again_before_utp_fallback() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        for allowed in [false, true] {
            let (tcp, udp) = paired_ports().await?;
            let address = tcp.local_addr()?;
            let authorized = Arc::new(Authorized(AtomicBool::new(allowed)));
            let network = Network {
                transport: PeerTransport::TcpThenUtp,
                monitor: Some(authorized.clone()),
                ..Default::default()
            };
            let mut meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
            meta.private_scope = Some(Scope::Loopback);
            let (sender, mut events) = mpsc::channel(1);
            let (_commands, task) = spawn(1, address, &meta, sender, &network);
            if allowed {
                let (mut peer, _) = tcp.accept().await?;
                let mut hello = [0; 68];
                peer.read_exact(&mut hello).await?;
                assert_eq!(hello[20..28], [0; 8]); // no extension or DHT negotiation
                assert_eq!(hello[28..48], [3; 20]);
                authorized.0.store(false, Ordering::Release);
                peer.shutdown().await?;
            }
            assert!(matches!(events.recv().await, Some((1, Event::Closed(e)))
                if e.kind() == ErrorKind::PermissionDenied));
            task.await?;
            assert_eq!(
                tcp.into_std()?.accept().unwrap_err().kind(),
                ErrorKind::WouldBlock
            );
            assert_eq!(
                udp.into_std()?.recv_from(&mut [0; 128]).unwrap_err().kind(),
                ErrorKind::WouldBlock
            );
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn private_revocation_during_handshake_or_before_a_command_stops_writes() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let block = Block {
            index: 0,
            begin: 0,
            len: 1,
        };
        for command in [
            None,
            Some(Command::Request(block)),
            Some(Command::Cancel(block)),
            Some(Command::Have(0)),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let allowed = Arc::new(Authorized(AtomicBool::new(true)));
            let network = Network {
                monitor: Some(allowed.clone()),
                peer_id: Some([5; 20]),
                ..Default::default()
            };
            let mut meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
            meta.private_scope = Some(Scope::Loopback);
            let (sender, mut events) = mpsc::channel(1);
            let (commands, task) = spawn(1, listener.local_addr()?, &meta, sender, &network);
            let (mut peer, _) = listener.accept().await?;
            let mut hello = [0; 68];
            peer.read_exact(&mut hello).await?;
            assert_eq!(hello[20..28], [0; 8]);
            hello[25] = 0x10; // peer support must not enable private extensions
            hello[48..].fill(42);
            peer.write_all(&hello[..1]).await?;
            if command.is_none() {
                allowed.0.store(false, Ordering::Release);
            }
            peer.write_all(&hello[1..]).await?;
            if let Some(command) = command {
                let mut interested = [0; 5];
                peer.read_exact(&mut interested).await?;
                assert_eq!(&interested, codec::INTERESTED);
                assert!(matches!(
                    events.recv().await,
                    Some((1, Event::Connected(crate::wire::codec::Protocol::V1)))
                ));
                allowed.0.store(false, Ordering::Release);
                commands.send(command).await.unwrap();
            }
            assert!(matches!(events.recv().await, Some((1, Event::Closed(e)))
                if e.kind() == ErrorKind::PermissionDenied));
            task.await?;
            assert_eq!(peer.read(&mut [0]).await?, 0);
        }
        Ok(())
    })
    .await?
}

async fn tcp_handshake(valid_bytes: usize, wrong_hash: bool) -> io::Result<()> {
    let (tcp, udp) = paired_ports().await?;
    let address = tcp.local_addr()?;
    let network = Network {
        transport: PeerTransport::TcpThenUtp,
        ..Default::default()
    };
    let meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
    let (sender, mut events) = mpsc::channel(1);
    let (_commands, task) = spawn(1, address, &meta, sender, &network);
    let (mut peer, _) = tcp.accept().await?;
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await?;
    hello[48..].fill(4);
    if wrong_hash {
        hello[28] ^= 1;
    }
    peer.write_all(&hello[..valid_bytes]).await?;
    if valid_bytes < hello.len() {
        peer.shutdown().await?;
    }
    match events.recv().await.unwrap().1 {
        Event::Connected(crate::wire::codec::Protocol::V1)
            if !wrong_hash && valid_bytes == hello.len() => {}
        Event::Closed(e) if wrong_hash => assert_eq!(e.kind(), ErrorKind::InvalidData),
        Event::Closed(e) if valid_bytes < hello.len() => {
            assert_eq!(e.kind(), ErrorKind::UnexpectedEof)
        }
        other => panic!("unexpected transport outcome {other:?}"),
    }
    drop(events);
    task.await?;
    assert_eq!(
        udp.into_std()?.recv_from(&mut [0; 128]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    Ok(())
}

#[tokio::test]
async fn tcp_reply_commits_to_tcp_even_on_truncation_or_wrong_hash() -> io::Result<()> {
    timeout(Duration::from_secs(4), async {
        tcp_handshake(68, false).await?;
        tcp_handshake(68, true).await?;
        tcp_handshake(1, false).await
    })
    .await?
}

async fn cancel_syn(transport: PeerTransport, close_early: bool) -> io::Result<()> {
    let (tcp, udp) = paired_ports().await?;
    let address = tcp.local_addr()?;
    let network = Network {
        transport,
        ..Default::default()
    };
    let meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
    let (sender, events) = mpsc::channel(1);
    let (_commands, task) = spawn(1, address, &meta, sender, &network);
    if transport == PeerTransport::TcpThenUtp {
        let (mut peer, _) = tcp.accept().await?;
        if close_early {
            drop(peer);
        } else {
            let mut hello = [0; 68];
            peer.read_exact(&mut hello).await?;
            assert_eq!(hello[28..48], [3; 20]);
            peer.shutdown().await?;
        }
    }
    let mut packet = [0; 128];
    let (_, local) = timeout(Duration::from_secs(3), udp.recv_from(&mut packet)).await??;
    assert_eq!(packet[0], 0x41); // µTP v1 SYN, no BitTorrent data yet.
    drop(events);
    timeout(Duration::from_secs(2), async {
        task.await?;
        loop {
            match UdpSocket::bind(local).await {
                Ok(_) => return Ok(()),
                Err(e) if e.kind() == ErrorKind::AddrInUse => sleep(Duration::from_millis(5)).await,
                Err(e) => return Err(e),
            }
        }
    })
    .await?
}

#[tokio::test]
async fn closing_swarm_during_syn_releases_udp_socket() -> io::Result<()> {
    timeout(Duration::from_secs(6), async {
        cancel_syn(PeerTransport::Utp, false).await?;
        cancel_syn(PeerTransport::TcpThenUtp, true).await?;
        cancel_syn(PeerTransport::TcpThenUtp, false).await
    })
    .await?
}

#[tokio::test]
async fn private_peers_without_a_listener_can_still_dial_an_isolated_socket() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let network = Network {
            transport: PeerTransport::Utp,
            monitor: Some(Arc::new(Authorized(AtomicBool::new(true)))),
            ..Default::default()
        };
        let mut meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
        meta.private_scope = Some(Scope::Loopback);
        for bind in ["127.0.0.1:0", "[::1]:0"] {
            let sink = UdpSocket::bind(bind).await?;
            let (sender, events) = mpsc::channel(1);
            let (_commands, task) = spawn(1, sink.local_addr()?, &meta, sender, &network);
            let mut syn = [0; 128];
            let (_, local) = sink.recv_from(&mut syn).await?;
            assert_eq!(syn[0], 0x41);
            assert_eq!(local.ip(), sink.local_addr()?.ip());
            drop(events);
            task.await?;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn refused_tcp_requires_the_correct_utp_syn_reply() -> io::Result<()> {
    use librqbit_utp::raw::{Type, UtpHeader};

    let (tcp, udp) = paired_ports().await?;
    let address = tcp.local_addr()?;
    drop(tcp);
    let network = Network {
        transport: PeerTransport::TcpThenUtp,
        ..Default::default()
    };
    let meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
    let (sender, events) = mpsc::channel(1);
    let (_commands, task) = spawn(1, address, &meta, sender, &network);
    timeout(Duration::from_secs(8), async {
        let mut packet = [0; 256];
        let (size, client) = udp.recv_from(&mut packet).await?;
        let (syn, _) = UtpHeader::deserialize(&packet[..size]).unwrap();
        assert_eq!(syn.htype, Type::ST_SYN);
        // First send a STATE acknowledging the right sequence, but
        // belonging to a different connection at the very same address.
        for delta in [5u16, 0] {
            let response = UtpHeader {
                htype: Type::ST_STATE,
                connection_id: syn.connection_id + delta,
                seq_nr: 11.into(),
                ack_nr: syn.seq_nr,
                wnd_size: 65_536,
                ..Default::default()
            };
            let n = response.serialize(&mut packet).unwrap();
            udp.send_to(&packet[..n], client).await?;
        }
        let (size, source) = udp.recv_from(&mut packet).await?;
        assert_eq!(source, client);
        let (reply, offset) = UtpHeader::deserialize(&packet[..size]).unwrap();
        assert_eq!(reply.htype, Type::ST_DATA);
        assert_eq!(reply.connection_id, syn.connection_id + 1);
        assert_eq!(reply.seq_nr, syn.seq_nr + 1);
        assert_eq!(size - offset, 68);
        assert_eq!(&packet[offset + 28..offset + 48], &[3; 20]);
        drop(events);
        task.await?;
        io::Result::Ok(())
    })
    .await?
}

#[tokio::test]
async fn silent_tcp_after_connect_leaves_time_for_utp() -> io::Result<()> {
    let (tcp, udp) = paired_ports().await?;
    let network = Network {
        transport: PeerTransport::TcpThenUtp,
        ..Default::default()
    };
    let meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
    let (sender, events) = mpsc::channel(1);
    let (_commands, task) = spawn(1, tcp.local_addr()?, &meta, sender, &network);
    timeout(Duration::from_secs(8), async {
        let (mut stalled, _) = tcp.accept().await?;
        stalled.read_exact(&mut [0; 68]).await?;
        let mut syn = [0; 128];
        udp.recv_from(&mut syn).await?;
        assert_eq!(syn[0], 0x41);
        assert_eq!(stalled.read(&mut [0; 1]).await?, 0);
        drop(events);
        task.await?;
        Ok::<_, io::Error>(())
    })
    .await?
}
