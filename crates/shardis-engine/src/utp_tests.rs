use super::*;
use crate::{
    metainfo::TorrentFile,
    pieces::Block,
    storage::{FileIo, Layout},
    wire::{DiskVerified, LiveStorage, SwarmOptions, UploadEvent},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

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
