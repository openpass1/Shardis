use super::*;
use crate::{
    metainfo::TorrentFile,
    pieces::Block,
    storage::{FileIo, Layout},
    wire::{DiskVerified, LiveStorage, SwarmOptions, UploadEvent},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

#[derive(Default)]
struct Private(std::sync::OnceLock<PrivateConnector>);

impl Monitor for Private {
    fn allows_private_session(&self) -> bool {
        true
    }

    fn allows_private_peer(&self, address: SocketAddr) -> bool {
        Scope::Loopback.allows(address)
    }

    fn private_connector(&self) -> Option<PrivateConnector> {
        self.0.get().cloned()
    }
}

fn private_listener() -> io::Result<(UtpListener, Network)> {
    let monitor = Arc::new(Private::default());
    let listener = UtpListener::bind_private(
        (Ipv4Addr::LOCALHOST, 0).into(),
        Scope::Loopback,
        1,
        monitor.clone(),
    )?;
    assert!(monitor.0.set(listener.private_connector().unwrap()).is_ok());
    Ok((
        listener,
        Network {
            monitor: Some(monitor),
            transport: crate::network::PeerTransport::Utp,
            ..Network::default()
        },
    ))
}

#[tokio::test]
async fn private_connector_is_bound_to_its_monitor_scope_and_listener_lifetime() -> io::Result<()> {
    let public = UtpListener::bind((Ipv4Addr::LOCALHOST, 0).into(), Scope::Loopback, 1)?;
    assert!(public.private_connector().is_none());
    let (listener, network) = private_listener()?;
    let connector = listener.private_connector().unwrap();
    let (_, other) = private_listener()?;
    let sink = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = sink.local_addr()?;
    let mut wrong_scope = network.clone();
    wrong_scope.scope = Scope::Public;
    timeout(Duration::from_secs(5), async {
        for invalid in [other, wrong_scope] {
            assert!(matches!(connector.connect(&invalid, address).await,
                Err(e) if e.kind() == ErrorKind::PermissionDenied));
        }
        let pending = connector.connect(&network, address);
        tokio::pin!(pending);
        let mut syn = [0; 128];
        tokio::select! {
            result = sink.recv_from(&mut syn) => {
                assert_eq!(result?.1, listener.local_addr());
                assert_eq!(syn[0], 0x41);
            }
            _ = &mut pending => panic!("a SYN cannot connect without a reply"),
        }
        assert!(!connector.is_closed());
        drop(listener);
        assert!(connector.is_closed());
        assert!(matches!(pending.await, Err(e) if e.kind() == ErrorKind::ConnectionAborted));
        assert!(matches!(connector.connect(&network, address).await,
            Err(e) if e.kind() == ErrorKind::ConnectionAborted));
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn private_outbound_and_inbound_streams_share_one_port_and_close_independently()
-> io::Result<()> {
    use super::super::{
        V1,
        net::{self, Event},
    };
    let (mut client, network) = private_listener()?;
    let (mut seed, _) = private_listener()?;
    let (third, other) = private_listener()?;
    let mut meta = V1::new([3; 20], 1, 16384, &[[1; 20]])?;
    meta.private_scope = Some(Scope::Loopback);
    let mut hello = codec::Geometry::from(&meta).handshake(Some([42; 20]))?;
    let (sender, mut events) = tokio::sync::mpsc::channel(1);
    let (_commands, task) = net::spawn(1, seed.local_addr(), &meta, sender, &network);
    timeout(Duration::from_secs(6), async {
        let mut outgoing = seed.accept().await?;
        assert_eq!(outgoing.remote_addr(), client.local_addr());
        hello[48..].fill(43);
        outgoing.stream.write_all(&hello).await?;
        assert!(matches!(
            events.recv().await,
            Some((1, Event::Connected(crate::wire::codec::Protocol::V1)))
        ));

        let extra = client.private_connector().unwrap();
        let refused = extra.connect(&network, third.local_addr()).await;
        assert!(matches!(refused, Err(e) if e.kind() == ErrorKind::Other));

        // Even with a capacity of one, the outbound connection must not
        // prevent an incoming peer from connecting to the announced port.
        let end = client.local_addr();
        let connector = third.private_connector().unwrap();
        let (incoming, stream) = tokio::join!(client.accept(), async {
            let (mut stream, _) = connector.connect(&other, end).await?;
            stream.write_all(&hello).await?;
            io::Result::Ok(stream)
        });
        let mut incoming = incoming?;
        let mut stream = stream?;
        assert_eq!(incoming.remote_addr(), third.local_addr());
        drop(events);
        task.await?;
        stream.write_all(b"survived").await?;
        let mut body = [0; 8];
        incoming.stream.read_exact(&mut body).await?;
        assert_eq!(&body, b"survived");
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn listener_rejects_mismatched_scope_and_invalid_capacity_before_binding() {
    for (address, scope, n, kind) in [
        ("127.0.0.1:0", Scope::Public, 8, ErrorKind::PermissionDenied),
        ("0.0.0.0:0", Scope::Loopback, 8, ErrorKind::PermissionDenied),
        ("[::1]:0", Scope::Loopback, 8, ErrorKind::PermissionDenied),
        ("127.0.0.1:0", Scope::Loopback, 9, ErrorKind::InvalidInput),
        ("127.0.0.1:0", Scope::Loopback, 0, ErrorKind::InvalidInput),
    ] {
        let result = UtpListener::bind(address.parse().unwrap(), scope, n);
        assert!(matches!(result, Err(e) if e.kind() == kind));
    }
}

struct Changing(AtomicBool);

impl FileIo for Changing {
    fn read(&self, _: u32, _: u64, dst: &mut [u8]) -> io::Result<()> {
        dst.copy_from_slice(if self.0.load(Ordering::Acquire) {
            b"ab!"
        } else {
            b"abc"
        });
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("unexpected disk write");
    }
}

#[tokio::test]
async fn cancelled_accept_survives_and_changed_piece_never_reaches_the_writer() -> io::Result<()> {
    let mut info = b"d4:infod6:lengthi3e4:name3:abc12:piece lengthi16384e6:pieces20:".to_vec();
    info.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, b"abc").as_ref());
    info.extend_from_slice(b"ee");
    let file = TorrentFile::parse(&info)?;
    let meta = file.info.torrent()?;
    let hello = codec::Geometry::from(&meta).handshake(Some([42; 20]))?;
    let local = (Ipv4Addr::LOCALHOST, 0).into();
    let mut listener = UtpListener::bind(local, Scope::Loopback, 1)?;
    // More cancellations than the transport's accept queue could hold.
    for _ in 0..40 {
        tokio::select! {
            biased;
            _ = listener.accept() => panic!("no clients yet"),
            _ = std::future::ready(()) => {}
        }
    }
    let opts = options(1);
    let _guard = opts.cancellation_token.clone().drop_guard();
    let socket = UtpSocketUdp::new_udp_with_opts(local, opts, Default::default())
        .await
        .map_err(io::Error::other)?;
    let address = listener.local_addr();
    timeout(Duration::from_secs(6), async {
        let (peer, client) = tokio::join!(listener.accept(), async {
            let mut client = socket.connect(address).await.map_err(io::Error::other)?;
            client.write_all(&hello).await?;
            io::Result::Ok(client)
        });
        let mut peer = peer?;
        assert_eq!(peer.remote_addr(), socket.bind_addr());
        assert_eq!(
            peer.prepare(Scope::Public, None).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
        let mut client = client?;
        let (done, result) = tokio::sync::oneshot::channel();
        let worker = std::thread::spawn(move || -> io::Result<()> {
            let layout = Layout::new(&file.info, &[(0, 3)], &[])?;
            let disk = Changing(AtomicBool::new(false));
            let options = SwarmOptions::default();
            let live = LiveStorage::new(
                file.info.torrent()?,
                &layout,
                &disk,
                &options,
                Duration::from_secs(4),
            )?;
            assert_eq!(live.download(&[], |_| {})?.reused_bytes, 3);
            disk.0.store(true, Ordering::Release);
            let mut events = Vec::new();
            let e = live
                .serve_utp(
                    peer,
                    |_| panic!("charged an unverified block"),
                    |event| events.push(event),
                )
                .unwrap_err();
            assert!(DiskVerified::is_source_error(&e));
            assert_eq!(events, [UploadEvent::Connected]);
            let _ = done.send(());
            Ok(())
        });
        client.write_all(codec::INTERESTED).await?;
        let mut response = [0; 68 + 6 + 5];
        client.read_exact(&mut response).await?;
        assert_eq!(&response[68..], &[0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1]);
        client
            .write_all(&codec::request(Block {
                index: 0,
                begin: 0,
                len: 1,
            }))
            .await?;
        let _ = result.await;
        worker.join().unwrap()?;
        Ok(())
    })
    .await?
}
