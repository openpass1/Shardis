//! Outbound peer sockets only. Keep the transport attempt inside the
//! original connection deadline and the peer's single scheduler slot.
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    num::NonZeroUsize,
    time::Duration,
};

use librqbit_dualstack_sockets::{BindOpts, UdpSocket};
use librqbit_utp::{SocketOpts, UtpSocketUdp, UtpStream};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_util::sync::DropGuard;

use super::{PeerTransport, Scope, codec, invalid};

const TCP_HEAD_START: Duration = Duration::from_secs(4);

pub(super) enum Connection {
    Tcp(TcpStream),
    // The dispatcher retains an Arc to its socket even if connect() is
    // interrupted. Cancel both its tasks when this peer is dropped.
    Utp(UtpStream, DropGuard),
}

async fn first_byte(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    hello: &[u8; 68],
) -> io::Result<u8> {
    stream.write_all(hello).await?;
    stream.read_u8().await
}

pub(super) async fn start(
    scope: Scope,
    policy: PeerTransport,
    remote: SocketAddr,
    hello: &[u8; 68],
) -> io::Result<(Connection, SocketAddr, u8)> {
    scope.check(remote)?;
    if policy != PeerTransport::Utp {
        let fallback = policy == PeerTransport::TcpThenUtp;
        match tcp(scope, remote, fallback, hello).await {
            Ok(connected) => return Ok(connected),
            Err(e) if fallback && unavailable(e.kind()) => {}
            Err(e) => return Err(e),
        }
    }
    let (mut stream, guard, local) = dial_utp(scope, remote).await?;
    let first = first_byte(&mut stream, hello).await?;
    Ok((Connection::Utp(stream, guard), local, first))
}

// libtorrent with incoming TCP disabled may accept, then immediately
// close. The reset can occur anywhere from connect to the first read.
// No retry on address validation or after a single reply byte.
fn unavailable(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::ConnectionRefused
            | ErrorKind::TimedOut
            | ErrorKind::UnexpectedEof
            | ErrorKind::ConnectionReset
            | ErrorKind::BrokenPipe
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
    )
}

async fn tcp(
    scope: Scope,
    remote: SocketAddr,
    fallback: bool,
    hello: &[u8; 68],
) -> io::Result<(Connection, SocketAddr, u8)> {
    let mut tcp = if fallback {
        timeout(TCP_HEAD_START, TcpStream::connect(remote)).await??
    } else {
        TcpStream::connect(remote).await?
    };
    let local = tcp.local_addr()?;
    let actual = tcp.peer_addr()?;
    codec::endpoints(scope, local, actual)?;
    if actual != remote {
        return Err(invalid("unexpected TCP endpoint"));
    }
    tcp.set_nodelay(true)?;
    let first = first_byte(&mut tcp, hello).await?;
    Ok((Connection::Tcp(tcp), local, first))
}

async fn dial_utp(
    scope: Scope,
    remote: SocketAddr,
) -> io::Result<(UtpStream, DropGuard, SocketAddr)> {
    let bind = match (scope, remote) {
        (Scope::Loopback, SocketAddr::V4(_)) => SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        (Scope::Loopback, SocketAddr::V6(_)) => SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
        (Scope::Public, SocketAddr::V4(_)) => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
        (Scope::Public, SocketAddr::V6(_)) => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
    };
    let udp = UdpSocket::bind_udp(
        bind,
        BindOpts {
            request_dualstack: false,
            ..Default::default()
        },
    )
    .map_err(io::Error::other)?;
    // Ask the OS to restrict reception to this peer *before* dispatching
    // any datagrams. No incoming acceptor or shared tracker/DHT socket.
    udp.socket().connect(remote).await?;
    let local = udp.socket().local_addr()?;
    let actual = udp.socket().peer_addr()?;
    codec::endpoints(scope, local, actual)?;
    if actual != remote {
        return Err(invalid("unexpected UDP endpoint"));
    }

    let options = SocketOpts {
        max_live_vsocks: NonZeroUsize::new(1),
        vsock_rx_bufsize_bytes: NonZeroUsize::new(128 * 1024),
        vsock_tx_bufsize_bytes_initial: NonZeroUsize::new(8 * 1024),
        vsock_tx_bufsize_bytes_max: NonZeroUsize::new(32 * 1024),
        remote_inactivity_timeout: Some(codec::PUBLIC_IDLE),
        disable_nagle: true,
        ..Default::default()
    };
    let guard = options.cancellation_token.clone().drop_guard();
    let socket =
        UtpSocketUdp::new_with_opts(udp, Default::default(), options).map_err(io::Error::other)?;
    let stream = timeout(Duration::from_secs(3), socket.connect(remote))
        .await?
        .map_err(io::Error::other)?;
    if stream.remote_addr() != remote {
        return Err(invalid("unexpected uTP endpoint"));
    }
    Ok((stream, guard, local))
}

#[cfg(test)]
#[path = "net_peer_tests.rs"]
mod tests;
