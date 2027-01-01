//! BEP 10 / BEP 9 metadata exchange. The caller authenticates and authorizes
//! public v1 metadata before attaching it to a seeding connection.

mod layers;
mod responder;
mod seed;
pub(crate) use responder::{MetadataRequest, PublicInfo, Responder};
pub use seed::serve_one;

use std::{
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, SHA256, digest};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{
    bencode::{MAX_BYTES, Value, parse, prefix},
    magnet::Topics,
    metainfo::{Info, LayerPlan},
    network::{Scope, cancel},
    wire::{MetadataSocket, dial_metadata},
};

const BLOCK: usize = 16 * 1024;
const WINDOW: usize = 2;
const MAX_FRAME: usize = 64 * 1024;
const MAX_MESSAGES: usize = 2048;
const EXTENDED: u8 = 20;
const LOCAL_ID: u8 = 1;
const HEADER: &[u8] = b"\x13BitTorrent protocol";

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| ErrorKind::TimedOut.into())
}

fn hello(hash: [u8; 20], peer_id: [u8; 20]) -> [u8; 68] {
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(HEADER);
    hello[25] = 0x10; // BEP 10 extension protocol
    hello[28..48].copy_from_slice(&hash);
    hello[48..].copy_from_slice(&peer_id);
    hello
}

// TCP and µTP share one parser, including all size and request limits.
// The enclosing operation enforces one absolute deadline for every frame.
struct Peer<S>(S);

impl<S: AsyncRead + AsyncWrite + Unpin> Peer<S> {
    async fn handshake(
        &mut self,
        hello: &[u8; 68],
        first: u8,
        serving: Option<usize>,
    ) -> io::Result<()> {
        self.handshake_with_upgrade(hello, first, serving, None)
            .await
    }

    async fn handshake_with_upgrade(
        &mut self,
        hello: &[u8; 68],
        first: u8,
        serving: Option<usize>,
        upgrade: Option<[u8; 20]>,
    ) -> io::Result<()> {
        let mut reply = [0; 68];
        reply[0] = first;
        self.0.read_exact(&mut reply[1..]).await?;
        let same_swarm =
            reply[28..48] == hello[28..48] || upgrade.is_some_and(|prefix| prefix == reply[28..48]);
        if &reply[..20] != HEADER || !same_swarm || reply[48..] == hello[48..] {
            return Err(invalid("unexpected metadata peer handshake"));
        }
        if reply[25] & 0x10 == 0 {
            return Err(ErrorKind::Unsupported.into());
        }
        let size = if let Some(size) = serving {
            self.0.write_all(hello).await?;
            format!("13:metadata_sizei{size}e")
        } else {
            String::new()
        };
        self.send(0, format!("d1:md11:ut_metadatai{LOCAL_ID}ee{size}e"))
            .await
    }

    async fn send(&mut self, id: u8, message: String) -> io::Result<()> {
        self.send_data(id, &message, &[]).await
    }

    async fn send_data(&mut self, id: u8, message: &str, data: &[u8]) -> io::Result<()> {
        let size = 2 + message.len() + data.len();
        let mut frame = Vec::with_capacity(4 + size);
        frame.extend_from_slice(&(size as u32).to_be_bytes());
        frame.extend_from_slice(&[EXTENDED, id]);
        frame.extend_from_slice(message.as_bytes());
        frame.extend_from_slice(data);
        self.0.write_all(&frame).await
    }

    // EOF is clean only at a frame boundary. Never size a buffer from a peer.
    async fn frame<'b>(&mut self, buffer: &'b mut [u8]) -> io::Result<Option<&'b [u8]>> {
        let mut prefix = [0; 4];
        match self.0.read_exact(&mut prefix[..1]).await {
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
            result => result?,
        };
        self.0.read_exact(&mut prefix[1..]).await?;
        let frame = buffer
            .get_mut(..u32::from_be_bytes(prefix) as usize)
            .ok_or_else(|| invalid("oversized extension frame"))?;
        self.0.read_exact(frame).await?;
        if frame == [EXTENDED] {
            return Err(invalid("missing extension id"));
        }
        Ok(Some(frame))
    }
}

// BEP 10 updates are additive. A zero ID disables the extension.
fn remote_id(hello: &Value<'_>, previous: Option<u8>) -> io::Result<u8> {
    if !matches!(hello, Value::Dict(_)) {
        return Err(invalid("expected extension dictionary"));
    }
    let Some(value) = hello.get(b"m").and_then(|m| m.get(b"ut_metadata")) else {
        return previous.ok_or_else(|| ErrorKind::Unsupported.into());
    };
    match value.int().and_then(|n| u8::try_from(n).ok()) {
        Some(0) => Err(ErrorKind::Unsupported.into()),
        Some(id) => Ok(id),
        None => Err(invalid("invalid ut_metadata id")),
    }
}

fn integer(value: &Value<'_>, key: &[u8]) -> io::Result<i64> {
    value
        .get(key)
        .and_then(Value::int)
        .ok_or_else(|| invalid("invalid metadata integer"))
}

#[derive(Default)]
struct Transfer {
    remote_id: Option<u8>,
    size: Option<usize>,
    requested: usize,
    pending: Vec<usize>,
    received: usize,
    info: Vec<u8>,
}

impl Transfer {
    fn set_size(&mut self, value: i64) -> io::Result<usize> {
        let size = usize::try_from(value).map_err(|_| invalid("negative metadata size"))?;
        if !(1..=MAX_BYTES).contains(&size) || self.size.is_some_and(|old| old != size) {
            return Err(invalid("invalid or inconsistent metadata size"));
        }
        self.size = Some(size);
        self.info.resize(size, 0);
        Ok(size)
    }

    async fn request_more<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        peer: &mut Peer<S>,
        id: u8,
    ) -> io::Result<()> {
        // Until the first size declaration, only block zero is in range.
        let count = self.size.map_or(1, |size| size.div_ceil(BLOCK));
        while self.pending.len() < WINDOW && self.requested < count {
            let index = self.requested;
            peer.send(id, format!("d8:msg_typei0e5:piecei{index}ee"))
                .await?;
            self.pending.push(index);
            self.requested += 1;
        }
        Ok(())
    }

    async fn negotiate<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        peer: &mut Peer<S>,
        body: &[u8],
    ) -> io::Result<()> {
        let hello = parse(body)?;
        let id = remote_id(&hello, self.remote_id)?;
        if hello.get(b"metadata_size").is_some() {
            self.set_size(integer(&hello, b"metadata_size")?)?;
        }
        self.remote_id = Some(id);
        self.request_more(peer, id).await
    }

    async fn message<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        peer: &mut Peer<S>,
        body: &[u8],
    ) -> io::Result<bool> {
        let id = self
            .remote_id
            .ok_or_else(|| invalid("metadata before extension handshake"))?;
        let (header, used) = prefix(body)?;
        let kind = integer(&header, b"msg_type")?;
        if !(0..=2).contains(&kind) {
            return Ok(false); // BEP 9 reserves other types for future use.
        }
        let index = usize::try_from(integer(&header, b"piece")?)
            .map_err(|_| invalid("negative metadata piece"))?;
        if kind != 1 && used != body.len() {
            return Err(invalid("unexpected metadata payload"));
        }
        if kind == 0 {
            // We cannot serve unverified metadata in this fetch-only session.
            peer.send(id, format!("d8:msg_typei2e5:piecei{index}ee"))
                .await?;
            return Ok(false);
        }
        // A pending index is in range and can be consumed only once.
        let slot = self
            .pending
            .iter()
            .position(|&i| i == index)
            .ok_or_else(|| invalid("unrequested metadata piece"))?;
        if kind == 2 {
            return Err(io::Error::new(
                ErrorKind::NotFound,
                "metadata request rejected",
            ));
        }
        let size = self.set_size(integer(&header, b"total_size")?)?;
        let block = &body[used..];
        let start = index * BLOCK;
        if block.len() != BLOCK.min(size - start) {
            return Err(invalid("incorrect metadata block length"));
        }
        self.info[start..start + block.len()].copy_from_slice(block);
        self.pending.swap_remove(slot);
        self.received += block.len();
        if self.received == size {
            return Ok(true);
        }
        self.request_more(peer, id).await?;
        Ok(false)
    }
}

/// Retrieve the original v1 info bytes from one loopback peer. The timeout
/// covers the connection and every message. The dictionary may be at most
/// 2 MiB. Keep up to two 16 KiB requests in flight after learning its size.
pub fn fetch(
    peer: SocketAddr,
    hash: [u8; 20],
    peer_id: [u8; 20],
    timeout: Duration,
) -> io::Result<Vec<u8>> {
    fetch_in(Scope::Loopback, peer, hash, peer_id, timeout)
}

/// Fetch metadata from a pre-resolved numeric endpoint in the chosen scope.
/// A public client can have a private local address behind NAT.
pub fn fetch_in(
    scope: Scope,
    peer: SocketAddr,
    hash: [u8; 20],
    peer_id: [u8; 20],
    timeout: Duration,
) -> io::Result<Vec<u8>> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or(ErrorKind::InvalidInput)?;
    cancel::run(&AtomicBool::new(false), async {
        fetch_until(scope, peer, Topics::V1(hash), peer_id, deadline, None)
            .await
            .map(|result| result.raw_info)
    })
}

/// Per-peer counters. Only the discovery coordinator publishes snapshots.
#[derive(Default)]
pub(crate) struct Status {
    pub utp: AtomicBool,
    pub connected: AtomicBool,
    pub matched: AtomicBool,
    pub rejected: AtomicBool,
    pub size: AtomicUsize,
    pub bytes: AtomicUsize,
}

pub(crate) struct Fetched {
    pub raw_info: Vec<u8>,
    pub v2: Option<Info>,
}

pub(crate) async fn fetch_until(
    scope: Scope,
    peer: SocketAddr,
    topics: Topics,
    peer_id: [u8; 20],
    deadline: Instant,
    status: Option<&Status>,
) -> io::Result<Fetched> {
    scope.check(peer)?;
    let left = remaining(deadline)?;
    let mut hello = hello(topics.primary(), peer_id);
    if matches!(topics, Topics::Hybrid(..)) {
        hello[27] |= 0x10; // BEP 52 upgrade from the v1 swarm.
    }
    // Keep the legacy standalone fetch TCP-only. A magnet may fall back
    // to µTP only before receiving any TCP reply, within this peer's budget.
    let fallback = status.map(|_| (left / 2).min(Duration::from_secs(1)));
    let exchange = async {
        let (socket, first) = dial_metadata(scope, peer, &hello, fallback, || {
            if let Some(status) = status {
                status.utp.store(true, Ordering::Relaxed);
            }
        })
        .await?;
        match socket {
            MetadataSocket::Tcp(stream) => {
                receive(Peer(stream), &hello, first, scope, topics, status).await
            }
            MetadataSocket::Utp(stream, _guard) => {
                receive(Peer(stream), &hello, first, scope, topics, status).await
            }
        }
    };
    tokio::time::timeout(left, exchange).await?
}

async fn receive<S: AsyncRead + AsyncWrite + Unpin>(
    mut peer: Peer<S>,
    hello: &[u8; 68],
    first: u8,
    scope: Scope,
    topics: Topics,
    status: Option<&Status>,
) -> io::Result<Fetched> {
    let upgrade = match topics {
        Topics::Hybrid(_, hash) => Some(hash[..20].try_into().unwrap()),
        _ => None,
    };
    peer.handshake_with_upgrade(hello, first, None, upgrade)
        .await?;
    if let Some(status) = status {
        status.connected.store(true, Ordering::Relaxed);
    }
    let mut transfer = Transfer::default();
    let mut buffer = vec![0; MAX_FRAME];
    // At most 128 DATA blocks. Allow unrelated messages, but also cap work
    // when an endpoint sends a stream of keepalives or unknown extensions.
    for index in 0..MAX_MESSAGES {
        let frame = peer
            .frame(&mut buffer)
            .await?
            .ok_or(ErrorKind::UnexpectedEof)?;
        match frame {
            [EXTENDED, 0, body @ ..] => transfer.negotiate(&mut peer, body).await?,
            [EXTENDED, LOCAL_ID, body @ ..] => {
                if transfer.message(&mut peer, body).await? {
                    let raw_info = transfer.info;
                    let plan = authenticate(scope, topics, &raw_info, status)?;
                    let v2 = match plan {
                        Some(plan) => {
                            let budget = MAX_MESSAGES - index - 1;
                            Some(layers::fetch(&mut peer, plan, &mut buffer, budget).await?)
                        }
                        None => None,
                    };
                    return Ok(Fetched { raw_info, v2 });
                }
            }
            _ => continue, // keepalive, bitfield, non-metadata or unknown extension
        }
        if let (Some(status), Some(size)) = (status, transfer.size) {
            status.size.store(size, Ordering::Relaxed);
            status.bytes.store(transfer.received, Ordering::Relaxed);
        }
    }
    Err(invalid("too many messages during metadata exchange"))
}

// Verify every supplied topic against exactly the bytes received. A conflicting
// hybrid topic or a matched but invalid dictionary is terminal. A bad layer is
// replaceable, because only its root is authenticated by the info dictionary.
fn authenticate(
    scope: Scope,
    topics: Topics,
    raw: &[u8],
    status: Option<&Status>,
) -> io::Result<Option<LayerPlan>> {
    let v1 = topics
        .v1()
        .map(|hash| digest(&SHA1_FOR_LEGACY_USE_ONLY, raw).as_ref() == hash);
    let v2 = topics
        .v2()
        .map(|hash| digest(&SHA256, raw).as_ref() == hash);
    let matched = v1 == Some(true) || v2 == Some(true);
    if let Some(status) = status {
        status.matched.store(matched, Ordering::Release);
    }
    let result = if v1 == Some(false) || v2 == Some(false) {
        Err(invalid("metadata info hash mismatch"))
    } else if status.is_some() {
        LayerPlan::for_magnet(raw, scope, v1.is_some(), v2.is_some())
    } else {
        Ok(None) // The standalone v1 API returns authenticated bytes.
    };
    if matched
        && result.is_err()
        && let Some(status) = status
    {
        status.rejected.store(true, Ordering::Release);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::magnet::{DiscoveryProgress, Magnet};
    use data_encoding::HEXLOWER;
    use librqbit_utp::{SocketOpts, UtpSocket};
    use std::net::{Ipv4Addr, TcpListener};

    #[tokio::test]
    async fn magnet_falls_back_to_utp_if_tcp_never_replies() -> io::Result<()> {
        let local = (Ipv4Addr::LOCALHOST, 0);
        let opts = SocketOpts {
            disable_nagle: true,
            ..Default::default()
        };
        let _shutdown = opts.cancellation_token.clone().drop_guard();
        let socket = UtpSocket::new_udp_with_opts(local.into(), opts, Default::default())
            .await
            .map_err(io::Error::other)?;
        let addr = socket.bind_addr();
        let _silent_tcp = TcpListener::bind(addr)?;
        let raw = b"d6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890e";
        let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, raw);
        let link = Magnet::parse(&format!(
            "magnet:?xt=urn:btih:{}&x.pe={addr}",
            HEXLOWER.encode(hash.as_ref())
        ))?;
        let info_hash = link.info_hash();
        let worker = tokio::task::spawn_blocking(move || {
            let mut last = DiscoveryProgress::default();
            let result = link.resolve_with_progress(
                6881,
                Duration::from_secs(8),
                &AtomicBool::new(false),
                |p| last = p,
            );
            result.map(|value| (value, last))
        });
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut stream = socket.accept().await.map_err(io::Error::other)?;
            seed::serve(Peer(&mut stream), info_hash, [7; 20], raw).await?;
            let (resolved, stats) = worker.await.map_err(io::Error::other)??;
            assert_eq!(resolved.raw_info, raw);
            assert_eq!(stats.utp_attempts, 1);
            assert_eq!(stats.peers_connected, 1);
            Ok(())
        })
        .await?
    }
}
