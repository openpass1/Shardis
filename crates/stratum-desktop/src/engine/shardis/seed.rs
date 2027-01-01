//! Bounded incoming uploads. The controller owns a shutdown handle for
//! every worker, including peers that have not completed their handshake.
use std::{
    io::{self, ErrorKind},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::{Arc, atomic::Ordering},
    thread::{self, ScopedJoinHandle},
    time::Duration,
};

use shardis_engine::{
    network::{Monitor, Scope},
    wire::{DiskVerified, LiveStorage, UploadEvent, UtpListener, UtpPeer},
};

use super::{State, portmap};

pub(super) const MAX_UPLOADS: usize = 8;
// One additional receiver can wait while choked. The active sender
// semaphores (8 per torrent, 40 per client) still gate every payload.
pub(super) const MAX_HANDLERS: usize = MAX_UPLOADS + 1;
const POLL: Duration = Duration::from_millis(20);

struct Upload<'scope> {
    addr: SocketAddr,
    socket: Option<TcpStream>,
    worker: ScopedJoinHandle<'scope, bool>,
}

impl Upload<'_> {
    fn finish(self, state: &State) -> io::Result<()> {
        let connected = self
            .worker
            .join()
            .map_err(|_| io::Error::other(crate::i18n::text("Ошибка потока раздачи")))?;
        if connected {
            state.disconnect(self.addr);
        }
        Ok(())
    }
}

enum Peer {
    Tcp(TcpStream),
    Utp(UtpPeer),
}

async fn next_utp(listener: &mut Option<UtpListener>, state: &State) -> io::Result<UtpPeer> {
    match listener {
        Some(listener) => listener.accept_limited(|| state.try_handshake()).await,
        None => std::future::pending().await,
    }
}

fn upload(
    peer: Peer,
    addr: SocketAddr,
    transfer: &LiveStorage<'_, '_>,
    state: &State,
    mut hello: Option<Box<dyn Send>>,
) -> bool {
    let mut connected = false;
    let observe = |event| match event {
        UploadEvent::Connected => {
            drop(hello.take());
            state.connect(addr);
            connected = true;
        }
        UploadEvent::Sent(bytes) => state.sent(addr, bytes),
    };
    let result = match peer {
        Peer::Tcp(stream) => transfer.exchange(stream, observe),
        Peer::Utp(stream) => transfer.exchange_utp(stream, observe),
    };
    // Never let a malformed request or a network failure stop other uploads.
    if let Err(error) = result
        && DiskVerified::is_source_error(&error)
    {
        source_failed(state, error);
    }
    connected
}

// The UDP adapter may wrap a platform error inside io::Error::other.
// Keep only a fixed category. Error text may contain the bind address.
fn bind_failure(error: &io::Error) -> &'static str {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(err) = cause {
        if let Some(io) = err.downcast_ref::<io::Error>() {
            match io.kind() {
                ErrorKind::AddrInUse => return "in_use",
                ErrorKind::PermissionDenied => return "denied",
                ErrorKind::AddrNotAvailable => return "unavailable",
                ErrorKind::InvalidInput => return "invalid",
                _ => {}
            }
            if let Some(inner) = io.get_ref() {
                cause = Some(inner);
                continue;
            }
        }
        cause = err.source();
    }
    "bind"
}

pub(super) fn serve(
    listener: &TcpListener,
    scope: Scope,
    transfer: &LiveStorage<'_, '_>,
    state: &Arc<State>,
) -> io::Result<()> {
    // The existing listener thread drives both protocols. Disk I/O,
    // hashing and waiting for the shared upload budget stay on workers.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    thread::scope(|workers| {
        let mut active: Vec<Upload<'_>> = Vec::with_capacity(MAX_HANDLERS);
        let mut result = runtime.block_on(async {
            // UDP may be unavailable on the TCP port. Keep TCP serving
            // on the exact port already announced to the trackers.
            let local = listener.local_addr()?;
            // The µTP dispatcher has its own eight-socket ceiling. The
            // standby handler is shared with TCP, not a ninth UDP socket.
            let bound = if state.private {
                UtpListener::bind_private(local, scope, MAX_UPLOADS, state.clone())
            } else {
                UtpListener::bind(local, scope, MAX_UPLOADS)
            };
            let mut utp_error = bound.as_ref().err().map(bind_failure);
            let mut utp = bound.ok();
            if state.private {
                let _ = state
                    .connector
                    .set(utp.as_ref().and_then(UtpListener::private_connector));
            }
            let mut mapping = None;
            let mut published = None;
            let mut tcp_first = false;
            while !state.stop.load(Ordering::Acquire) {
                let udp = utp.is_some();
                if state.mapping_enabled() {
                    mapping.get_or_insert_with(|| portmap::start(local.port(), udp));
                } else {
                    mapping = None;
                }
                let status = mapping.as_ref().map(portmap::Lease::status_code);
                if published != Some((udp, status)) {
                    state.listening(local.port(), udp, utp_error, status);
                    published = Some((udp, status));
                }
                // Drive UDP even when all slots are occupied. Reap workers
                // after waiting so both protocols see newly freed slots.
                let mut ready = match tokio::time::timeout(POLL, next_utp(&mut utp, state)).await {
                    Ok(Ok(stream)) => Some(stream),
                    Ok(Err(_)) => {
                        utp = None;
                        utp_error = Some("accept");
                        mapping = None;
                        continue;
                    }
                    Err(_) => None,
                };
                for i in (0..active.len()).rev() {
                    if active[i].worker.is_finished() {
                        active.swap_remove(i).finish(state)?;
                    }
                }
                let mut admit = |peer: Peer, addr: SocketAddr| -> io::Result<()> {
                    // Per-peer statistics are keyed by endpoint across both
                    // protocols. Do not let a duplicate replace a live entry.
                    if active.len() == MAX_HANDLERS
                        || state.stopped()
                        || !scope.allows(addr)
                        || (state.private && !state.allows_private_peer(addr))
                        || active.iter().any(|u| u.addr == addr)
                    {
                        return Ok(());
                    }
                    let Some(slot) = state.try_handler() else {
                        return Ok(());
                    };
                    let (socket, hello) = match &peer {
                        Peer::Tcp(stream) => {
                            let Some(hello) = state.try_handshake() else {
                                return Ok(());
                            };
                            (Some(stream.try_clone()?), Some(hello))
                        }
                        // The µTP listener already read the complete hello.
                        Peer::Utp(_) => (None, None),
                    };
                    let worker = thread::Builder::new()
                        .name("shardis-upload".into())
                        .spawn_scoped(workers, move || {
                            let _slot = slot;
                            upload(peer, addr, transfer, state, hello)
                        })?;
                    active.push(Upload {
                        addr,
                        socket,
                        worker,
                    });
                    Ok(())
                };

                // Alternate priority when a ready µTP stream competes
                // with TCP for the last worker.
                if ready.is_some() {
                    tcp_first = !tcp_first;
                    if !tcp_first && let Some(stream) = ready.take() {
                        let addr = stream.remote_addr();
                        admit(Peer::Utp(stream), addr)?;
                    }
                }
                // Accept directly on the original nonblocking listener.
                // The upload worker's interruptible mio poller is the only
                // reactor ever to register the accepted Winsock socket.
                // Bound the batch even if the TCP backlog never empties.
                for _ in 0..MAX_UPLOADS {
                    match listener.accept() {
                        Ok((stream, addr)) => admit(Peer::Tcp(stream), addr)?,
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(e)
                            if matches!(
                                e.kind(),
                                ErrorKind::ConnectionAborted
                                    | ErrorKind::ConnectionReset
                                    | ErrorKind::Interrupted
                            ) =>
                        {
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                }
                if let Some(stream) = ready {
                    let addr = stream.remote_addr();
                    admit(Peer::Utp(stream), addr)?;
                }
            }
            Ok(())
        });

        state.stop.store(true, Ordering::Release);
        // Dropping the µTP listener above cancels all its streams. Wake
        // every TCP worker too before joining the first worker.
        for upload in &active {
            if let Some(socket) = &upload.socket {
                let _ = socket.shutdown(Shutdown::Both);
            }
        }
        for upload in active {
            if let Err(e) = upload.finish(state)
                && result.is_ok()
            {
                result = Err(e);
            }
        }
        result
    })
}

// A concurrent Stop interrupts the disk adapter between reads. It must
// neither manufacture a source failure nor mask an actual checksum error.
pub(super) fn source_failed(state: &State, error: io::Error) {
    if error.kind() == ErrorKind::Interrupted && state.stop.load(Ordering::Acquire) {
        return;
    }
    state.invalidate_source(crate::tr_format!(
        "Shardis · Не удалось проверить файлы раздачи. {error}",
        "Shardis · Could not verify the torrent files. {error}"
    ));
    state.stop.store(true, Ordering::Release);
}

#[test]
fn bind_failures_keep_only_a_category() {
    for (kind, expected) in [
        (ErrorKind::AddrInUse, "in_use"),
        (ErrorKind::PermissionDenied, "denied"),
        (ErrorKind::AddrNotAvailable, "unavailable"),
        (ErrorKind::InvalidInput, "invalid"),
    ] {
        let wrapped = io::Error::other(io::Error::new(kind, "sensitive endpoint"));
        assert_eq!(bind_failure(&wrapped), expected);
    }
    assert_eq!(
        bind_failure(&io::Error::other("sensitive endpoint")),
        "bind"
    );
}

#[test]
fn a_concurrent_stop_masks_only_interrupted_reads() {
    let state = State::new(Scope::Loopback, Default::default(), 1);
    state.stop.store(true, Ordering::Release);
    source_failed(&state, ErrorKind::Interrupted.into());
    assert!(state.failure().is_none());
    source_failed(&state, ErrorKind::InvalidData.into());
    state.fail("cancelled".into());
    assert!(matches!(
        state.failure(),
        Some(crate::engine::Failure::Invalidated(_))
    ));
}

#[tokio::test]
async fn utp_hello_keeps_the_shared_slot_across_cancelled_accepts() -> anyhow::Result<()> {
    use librqbit_utp::{SocketOpts, UtpSocket};
    use std::net::Ipv4Addr;
    use tokio::{io::AsyncWriteExt, sync::Notify, time::timeout};

    let limits = Arc::default();
    let state = State::new(Scope::Loopback, Arc::clone(&limits), 1);
    let other = State::new(Scope::Loopback, limits, 1);
    let _busy: Vec<_> = (0..7).map(|_| state.try_handshake().unwrap()).collect();
    let _other: Vec<_> = (0..8).map(|_| other.try_handshake().unwrap()).collect();
    let local = (Ipv4Addr::LOCALHOST, 0).into();
    let mut listener = UtpListener::bind(local, Scope::Loopback, 1)?;
    let address = listener.local_addr();
    let opts = SocketOpts::default();
    let _cancel = opts.cancellation_token.clone().drop_guard();
    let socket = UtpSocket::new_udp_with_opts(local, opts, Default::default()).await?;
    let admitted = Notify::new();
    let send = Notify::new();
    timeout(Duration::from_secs(8), async {
        let accept = async {
            tokio::select! {
                _ = listener.accept_limited(|| {
                    let slot = state.try_handshake().unwrap();
                    admitted.notify_one();
                    Some(slot)
                }) => panic!("a partial hello must not reach an upload worker"),
                _ = admitted.notified() => {}
            }
            assert!(state.try_handshake().is_none());
            send.notify_one();
            let peer = listener
                .accept_limited(|| panic!("duplicate admission"))
                .await?;
            assert!(state.try_handshake().is_some());
            anyhow::Ok(peer)
        };
        let dial = async {
            let mut client = socket.connect(address).await?;
            send.notified().await;
            let mut hello = [0; 68];
            hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
            client.write_all(&hello).await?;
            anyhow::Ok(client)
        };
        let (_peer, _client) = tokio::try_join!(accept, dial)?;
        anyhow::Ok(())
    })
    .await?
}
