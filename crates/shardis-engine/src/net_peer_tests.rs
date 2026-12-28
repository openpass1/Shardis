use super::super::{Event, Network, V1, spawn};
use super::{PeerTransport, Scope, start};
use std::io::{self, ErrorKind};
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
            let result = start(scope, policy, address.parse().unwrap(), &[0; 68]).await;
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
        Event::Connected if !wrong_hash && valid_bytes == hello.len() => {}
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
