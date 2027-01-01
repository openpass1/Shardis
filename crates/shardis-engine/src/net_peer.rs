//! Outbound peer sockets only. Keep the transport attempt inside the
//! original connection deadline and the peer's single scheduler slot.
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use librqbit_dualstack_sockets::{BindOpts, UdpSocket};
use librqbit_utp::{AddressFilter, UtpSocketUdp, UtpStream};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    net::TcpStream,
    time::timeout,
};
use tokio_util::sync::DropGuard;

use super::{Policy, Scope, codec, invalid};
use crate::network::PeerTransport;

const TCP_HEAD_START: Duration = Duration::from_secs(4);
const UTP_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) enum Connection {
    Tcp(TcpStream),
    // Cancel only an isolated dispatcher on drop. A shared private
    // dispatcher belongs to the listener and may serve other streams.
    Utp(UtpStream, Option<DropGuard>),
}

async fn first_byte(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    hello: &[u8; 68],
    policy: &Policy,
) -> io::Result<u8> {
    policy.write(stream, hello).await?;
    stream.read_u8().await
}

pub(super) async fn start(
    policy: &Policy,
    hello: &[u8; 68],
) -> io::Result<(Connection, SocketAddr, u8)> {
    start_with_budget(policy, hello, TCP_HEAD_START, || {}).await
}

/// A magnet uses only a pre-approved numeric endpoint. Reuse the same
/// isolated µTP socket and first-byte rule as payload connections, without
/// any upload, peer exchange or private-session listener.
pub(crate) async fn dial_metadata(
    scope: Scope,
    remote: SocketAddr,
    hello: &[u8; 68],
    fallback: Option<Duration>,
    attempted_utp: impl FnOnce(),
) -> io::Result<(Connection, u8)> {
    let network = crate::network::Network {
        scope,
        transport: if fallback.is_some() {
            PeerTransport::TcpThenUtp
        } else {
            PeerTransport::Tcp
        },
        ..Default::default()
    };
    let policy = Policy::new(&network, remote, None);
    let (socket, _, first) =
        start_with_budget(&policy, hello, fallback.unwrap_or_default(), attempted_utp).await?;
    Ok((socket, first))
}

async fn start_with_budget(
    policy: &Policy,
    hello: &[u8; 68],
    head_start: Duration,
    attempted_utp: impl FnOnce(),
) -> io::Result<(Connection, SocketAddr, u8)> {
    let (network, private, remote) = (&policy.network, policy.private, policy.addr);
    if network.transport != PeerTransport::Utp {
        network.check_peer(private, remote)?;
        let fallback = network.transport == PeerTransport::TcpThenUtp;
        // An open TCP port that never replies to the BitTorrent hello
        // must not consume the entire deadline reserved for both transports.
        let attempt = tcp(policy, hello);
        let result = if fallback {
            timeout(head_start, attempt)
                .await
                .unwrap_or_else(|_| Err(ErrorKind::TimedOut.into()))
        } else {
            attempt.await
        };
        match result {
            Ok(connected) => return Ok(connected),
            Err(e) if fallback && unavailable(e.kind()) => {}
            Err(e) => return Err(e),
        }
    }
    // The tracker can withdraw an address while TCP or µTP is connecting.
    network.check_peer(private, remote)?;
    attempted_utp();
    let (mut stream, guard, local) = if let Some(scope) = private
        && remote.is_ipv4()
        && let Some(connector) = network.private_session(scope)?.private_connector()
    {
        let (stream, local) = timeout(UTP_TIMEOUT, connector.connect(network, remote)).await??;
        (stream, None, local)
    } else {
        let (stream, guard, local) = dial_utp(policy).await?;
        (stream, Some(guard), local)
    };
    if stream.remote_addr() != remote {
        return Err(invalid("unexpected uTP endpoint"));
    }
    let first = first_byte(&mut stream, hello, policy).await?;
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

async fn tcp(policy: &Policy, hello: &[u8; 68]) -> io::Result<(Connection, SocketAddr, u8)> {
    let remote = policy.addr;
    let mut tcp = TcpStream::connect(remote).await?;
    let local = tcp.local_addr()?;
    let actual = tcp.peer_addr()?;
    codec::endpoints(policy.network.scope, local, actual)?;
    if actual != remote {
        return Err(invalid("unexpected TCP endpoint"));
    }
    tcp.set_nodelay(true)?;
    let first = first_byte(&mut tcp, hello, policy).await?;
    Ok((Connection::Tcp(tcp), local, first))
}

async fn dial_utp(policy: &Policy) -> io::Result<(UtpStream, DropGuard, SocketAddr)> {
    let (scope, remote) = (policy.network.scope, policy.addr);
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

    let mut options = super::super::utp::options(1);
    if let Some(private) = policy.private {
        // Even a connected socket can have retransmissions outstanding
        // when this endpoint disappears from the private tracker reply.
        let network = policy.network.clone();
        options.accept_from = Some(AddressFilter::new(move |addr| {
            addr == remote && network.check_peer(Some(private), addr).is_ok()
        }));
    }
    let guard = options.cancellation_token.clone().drop_guard();
    let socket =
        UtpSocketUdp::new_with_opts(udp, Default::default(), options).map_err(io::Error::other)?;
    let stream = timeout(UTP_TIMEOUT, socket.connect(remote))
        .await?
        .map_err(io::Error::other)?;
    Ok((stream, guard, local))
}

#[cfg(test)]
#[path = "net_peer_tests.rs"]
mod tests;
