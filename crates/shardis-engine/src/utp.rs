//! IPv4 µTP uploads and private connections on the announced UDP port.
//! The listener drives the UDP dispatcher on Tokio.
//! Only the existing per-peer upload worker may block on a stream.
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use librqbit_dualstack_sockets::{BindOpts, UdpSocket};
use librqbit_utp::{AddressFilter, SocketOpts, UtpSocketUdp, UtpStream};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    runtime::Handle,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

use super::codec;
use crate::network::{Monitor, Network, Scope};

pub(super) fn options(capacity: usize) -> SocketOpts {
    SocketOpts {
        max_live_vsocks: NonZeroUsize::new(capacity),
        vsock_rx_bufsize_bytes: NonZeroUsize::new(128 * 1024),
        vsock_tx_bufsize_bytes_initial: NonZeroUsize::new(8 * 1024),
        vsock_tx_bufsize_bytes_max: NonZeroUsize::new(32 * 1024),
        remote_inactivity_timeout: Some(codec::PUBLIC_IDLE),
        disable_nagle: true,
        ..Default::default()
    }
}

type Accept = Pin<Box<dyn Future<Output = librqbit_utp::Result<UtpStream>> + Send>>;

/// Outbound access to one private listener. Safe to keep in its monitor.
/// Neither the monitor nor the UDP dispatcher is kept alive by this handle.
#[derive(Clone)]
pub struct PrivateConnector {
    socket: Weak<UtpSocketUdp>,
    owner: Weak<dyn Monitor>,
    scope: Scope,
    cancel: CancellationToken,
}

impl PrivateConnector {
    /// A stopped listener cannot service future dials on the shared port.
    pub fn is_closed(&self) -> bool {
        self.cancel.is_cancelled() || self.socket.strong_count() == 0
    }

    pub(super) async fn connect(
        &self,
        network: &Network,
        remote: SocketAddr,
    ) -> io::Result<(UtpStream, SocketAddr)> {
        if !remote.is_ipv4()
            || self.scope != network.scope
            || !network
                .monitor
                .as_ref()
                .is_some_and(|m| Weak::ptr_eq(&self.owner, &Arc::downgrade(m)))
        {
            return Err(ErrorKind::PermissionDenied.into());
        }
        network.check_peer(Some(self.scope), remote)?;
        let socket = self.socket.upgrade().ok_or(ErrorKind::ConnectionAborted)?;
        // The listener's public bind is intentionally wildcard. Never call
        // connect() on the OS socket: the dispatcher must retain all peers.
        let local = socket.bind_addr();
        if remote == local {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let stream = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return Err(ErrorKind::ConnectionAborted.into()),
            result = socket.connect(remote) => result.map_err(io::Error::other)?,
        };
        Ok((stream, local))
    }
}

/// Bind in an active Tokio runtime with I/O and timers enabled. Keep the
/// runtime running until all peer workers finish. Dropping the listener
/// cancels its dispatcher and interrupts every peer waiting for I/O.
pub struct UtpListener {
    socket: Arc<UtpSocketUdp>,
    private: Option<PrivateConnector>,
    pending: Option<Accept>,
    handshakes: JoinSet<io::Result<(UtpStream, [u8; 68])>>,
    capacity: usize,
    scope: Scope,
    cancel: CancellationToken,
    handle: Handle,
}

impl UtpListener {
    /// The desktop binds to the port of the existing IPv4 TCP listener.
    /// Check both the bind and the source of every incoming datagram.
    pub fn bind(address: SocketAddr, scope: Scope, capacity: usize) -> io::Result<Self> {
        Self::listen(address, scope, capacity, None)
    }

    /// Require permission even for SYN-ACK. An empty address set is normal
    /// until the first successful announce to the private tracker.
    pub fn bind_private(
        address: SocketAddr,
        scope: Scope,
        capacity: usize,
        peers: Arc<dyn Monitor>,
    ) -> io::Result<Self> {
        if !peers.allows_private_session() {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Self::listen(address, scope, capacity, Some(peers))
    }

    fn listen(
        address: SocketAddr,
        scope: Scope,
        capacity: usize,
        peers: Option<Arc<dyn Monitor>>,
    ) -> io::Result<Self> {
        let ip = match scope {
            Scope::Loopback => Ipv4Addr::LOCALHOST,
            Scope::Public => Ipv4Addr::UNSPECIFIED,
        };
        if address.ip() != ip {
            return Err(ErrorKind::PermissionDenied.into());
        }
        if !(1..=8).contains(&capacity) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let handle = Handle::try_current().map_err(io::Error::other)?;
        let udp = UdpSocket::bind_udp(
            address,
            BindOpts {
                request_dualstack: false,
                ..Default::default()
            },
        )
        .map_err(io::Error::other)?;
        let actual = udp.socket().local_addr()?;
        if actual.ip() != ip || (address.port() != 0 && actual != address) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        let owner = peers.as_ref().map(Arc::downgrade);
        let opts = SocketOpts {
            accept_from: Some(AddressFilter::new(move |a| {
                scope.allows(a)
                    && peers
                        .as_ref()
                        .is_none_or(|p| p.allows_private_session() && p.allows_private_peer(a))
            })),
            // Neither direction can consume the other's slots.
            outgoing_slots: owner.as_ref().and_then(|_| NonZeroUsize::new(capacity)),
            ..options(if owner.is_some() {
                capacity * 2
            } else {
                capacity
            })
        };
        let cancel = opts.cancellation_token.clone();
        let socket =
            UtpSocketUdp::new_with_opts(udp, Default::default(), opts).map_err(io::Error::other)?;
        Ok(Self {
            private: owner.map(|owner| PrivateConnector {
                socket: Arc::downgrade(&socket),
                owner,
                scope,
                cancel: cancel.clone(),
            }),
            socket,
            pending: None,
            handshakes: JoinSet::new(),
            capacity,
            scope,
            cancel,
            handle,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket.bind_addr()
    }

    /// Only private listeners may supply a connector to their own monitor.
    pub fn private_connector(&self) -> Option<PrivateConnector> {
        self.private.clone()
    }

    /// Cancellation safe. TCP accepts and housekeeping ticks must not
    /// enqueue additional µTP acceptors or lose an already matched SYN.
    /// A SYN alone cannot occupy a blocking upload worker. Read the
    /// complete BitTorrent hello asynchronously before admitting a peer.
    /// The shared codec still validates the hash and peer ID before replying.
    pub async fn accept(&mut self) -> io::Result<UtpPeer> {
        self.accept_limited(|| Some(Box::new(()))).await
    }

    /// Also apply a shared limit across listeners. Acquire only after a
    /// stream exists. A refused stream is closed without spawning a task.
    /// The guard stays with the read even if the caller polls with a timeout.
    pub async fn accept_limited(
        &mut self,
        try_hello: impl Fn() -> Option<Box<dyn Send>>,
    ) -> io::Result<UtpPeer> {
        loop {
            let pending = self.pending.get_or_insert_with(|| {
                let socket = self.socket.clone();
                Box::pin(async move { socket.accept().await })
            });
            tokio::select! {
                result = pending, if self.handshakes.len() < self.capacity => {
                    self.pending = None;
                    let mut stream = result.map_err(io::Error::other)?;
                    self.scope.check(stream.remote_addr())?;
                    let Some(permit) = try_hello() else {
                        continue;
                    };
                    self.handshakes.spawn(async move {
                        let _permit = permit;
                        let mut hello = [0; 68];
                        timeout(codec::IDLE, stream.read_exact(&mut hello)).await??;
                        Ok((stream, hello))
                    });
                },
                Some(result) = self.handshakes.join_next() => {
                    let Ok((stream, hello)) = result? else {
                        // EOF, timeout or bad peer. The listener remains live.
                        continue;
                    };
                    if &hello[..20] != codec::HEADER {
                        continue;
                    }
                    return Ok(UtpPeer {
                        stream,
                        hello,
                        scope: self.scope,
                        waits: Waits {
                            cancel: self.cancel.clone(),
                            stop: None,
                            handle: self.handle.clone(),
                        },
                    });
                }
            }
        }
    }
}

impl Drop for UtpListener {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// A single stream from a scope-checked listener. No public constructor.
pub struct UtpPeer {
    pub(super) hello: [u8; 68],
    stream: UtpStream,
    scope: Scope,
    waits: Waits,
}

impl UtpPeer {
    pub fn remote_addr(&self) -> SocketAddr {
        self.stream.remote_addr()
    }

    pub(super) fn prepare(
        &mut self,
        scope: Scope,
        stop: Option<Arc<AtomicBool>>,
    ) -> io::Result<()> {
        if self.scope != scope {
            return Err(ErrorKind::PermissionDenied.into());
        }
        scope.check(self.remote_addr())?;
        self.waits.stop = stop;
        self.check()
    }

    pub(super) fn check(&self) -> io::Result<()> {
        self.waits.check()
    }

    pub(super) fn read(&mut self, buf: &mut [u8], limit: Duration) -> io::Result<usize> {
        self.waits.perform(limit, self.stream.read(buf))
    }

    pub(super) fn write(&mut self, buf: &[u8], limit: Duration) -> io::Result<usize> {
        self.waits.perform(limit, self.stream.write(buf))
    }

    pub(super) fn flush(&mut self, limit: Duration) -> io::Result<()> {
        self.waits.perform(limit, self.stream.flush())
    }
}

struct Waits {
    handle: Handle,
    cancel: CancellationToken,
    stop: Option<Arc<AtomicBool>>,
}

impl Waits {
    fn check(&self) -> io::Result<()> {
        if self.cancel.is_cancelled()
            || self
                .stop
                .as_ref()
                .is_some_and(|s| s.load(Ordering::Acquire))
        {
            return Err(ErrorKind::ConnectionAborted.into());
        }
        Ok(())
    }

    fn perform<T>(
        &self,
        limit: Duration,
        op: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        self.check()?;
        self.handle.block_on(async {
            let stopped = async {
                while self.check().is_ok() {
                    sleep(Duration::from_millis(50)).await;
                }
            };
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => Err(ErrorKind::ConnectionAborted.into()),
                _ = stopped => Err(ErrorKind::ConnectionAborted.into()),
                result = timeout(limit, op) => result?,
            }
        })
    }
}

#[cfg(test)]
#[path = "utp_tests.rs"]
mod tests;
