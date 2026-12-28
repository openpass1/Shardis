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

use super::State;

const MAX_UPLOADS: usize = 8;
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
            .map_err(|_| io::Error::other("Ошибка потока раздачи"))?;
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

async fn next_utp(listener: &mut Option<UtpListener>) -> io::Result<UtpPeer> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

fn upload(peer: Peer, addr: SocketAddr, transfer: &LiveStorage<'_, '_>, state: &State) -> bool {
    let mut connected = false;
    let reserve = |bytes| state.reserve(bytes);
    let observe = |event| match event {
        UploadEvent::Connected => {
            state.connect(addr);
            connected = true;
        }
        UploadEvent::Sent(bytes) => state.sent(addr, bytes),
    };
    let result = match peer {
        Peer::Tcp(stream) => transfer.serve(stream, reserve, observe),
        Peer::Utp(stream) => transfer.serve_utp(stream, reserve, observe),
    };
    // Never let a malformed request or a network failure stop other uploads.
    if let Err(error) = result
        && DiskVerified::is_source_error(&error)
    {
        source_failed(state, error);
    }
    connected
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
        let mut active: Vec<Upload<'_>> = Vec::with_capacity(MAX_UPLOADS);
        let mut result = runtime.block_on(async {
            // UDP may be unavailable on the TCP port. Keep TCP serving
            // on the exact port already announced to the trackers.
            let local = listener.local_addr()?;
            let mut utp = if state.private {
                UtpListener::bind_private(local, scope, MAX_UPLOADS, state.clone())
            } else {
                UtpListener::bind(local, scope, MAX_UPLOADS)
            }
            .ok();
            if state.private {
                let _ = state
                    .connector
                    .set(utp.as_ref().and_then(UtpListener::private_connector));
            }
            let mut tcp_first = false;
            while !state.stop.load(Ordering::Acquire) {
                // Drive UDP even when all slots are occupied. Reap workers
                // after waiting so both protocols see newly freed slots.
                let mut ready = match tokio::time::timeout(POLL, next_utp(&mut utp)).await {
                    Ok(Ok(stream)) => Some(stream),
                    Ok(Err(_)) => {
                        utp = None;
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
                    if active.len() == MAX_UPLOADS
                        || state.stopped()
                        || !scope.allows(addr)
                        || (state.private && !state.allows_private_peer(addr))
                        || active.iter().any(|u| u.addr == addr)
                    {
                        return Ok(());
                    }
                    let socket = match &peer {
                        Peer::Tcp(stream) => Some(stream.try_clone()?),
                        Peer::Utp(_) => None,
                    };
                    let worker = thread::Builder::new()
                        .name("shardis-upload".into())
                        .spawn_scoped(workers, move || upload(peer, addr, transfer, state))?;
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
fn source_failed(state: &State, error: io::Error) {
    if error.kind() == ErrorKind::Interrupted && state.stop.load(Ordering::Acquire) {
        return;
    }
    state.invalidate_source(format!(
        "Shardis · Не удалось проверить файлы раздачи. {error}"
    ));
    state.stop.store(true, Ordering::Release);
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
