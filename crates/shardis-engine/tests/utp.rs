//! Exercise the real outgoing µTP path. A one-connection loopback relay
//! perturbs seed datagrams only, never the BitTorrent stream itself.
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use librqbit_utp::{
    SocketOpts, UtpSocket, UtpSocketUdp, UtpStream,
    raw::{Type, UtpHeader},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    network::{Monitor, Network, PeerTransport},
    pieces::{BLOCK_SIZE, Block},
    storage::Part,
    wire::{SwarmOptions, V1},
};
use tempfile::NamedTempFile;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UdpSocket,
    sync::Notify,
    time::{sleep, timeout},
};

const LOCAL: (Ipv4Addr, u16) = (Ipv4Addr::LOCALHOST, 0);
const HASH: [u8; 20] = [41; 20];
const BLOCK: usize = BLOCK_SIZE as usize;
const SIZE: usize = 2 * BLOCK;
// Pin the seed to the library's IPv4 minimum MTU. No changing probe sizes.
const MTU: usize = 576;
const SEGMENT: usize = MTU - 20 - 8 - 20;
const LOST: u16 = 15;

async fn seed(
    socket: &Arc<UtpSocketUdp>,
    address: SocketAddr,
    data: &[u8],
    cancel: bool,
) -> io::Result<UtpStream> {
    let mut peer = socket.accept().await.map_err(io::Error::other)?;
    assert_eq!(peer.remote_addr(), address);
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await?;
    assert_eq!(&hello[..20], b"\x13BitTorrent protocol");
    assert_eq!(hello[28..48], HASH);
    hello[20..28].fill(0);
    hello[48..].fill(17);
    peer.write_all(&hello).await?;
    let mut interested = [0; 5];
    peer.read_exact(&mut interested).await?;
    assert_eq!(interested, [0, 0, 0, 1, 2]);
    // One two-block piece, BITFIELD followed by UNCHOKE.
    peer.write_all(&[0, 0, 0, 2, 5, 0x80, 0, 0, 0, 1, 1])
        .await?;
    let mut sent = [false; 2];
    for _ in 0..if cancel { 1 } else { 2 } {
        let mut request = [0; 17];
        peer.read_exact(&mut request).await?;
        assert_eq!(request[..9], [0, 0, 0, 13, 6, 0, 0, 0, 0]);
        assert_eq!(request[13..], BLOCK_SIZE.to_be_bytes());
        let offset = u32::from_be_bytes(request[9..13].try_into().unwrap()) as usize;
        assert!(matches!(offset, 0 | BLOCK));
        assert!(!sent[offset / BLOCK], "repeated BT request");
        sent[offset / BLOCK] = true;
        let mut piece = (BLOCK_SIZE + 9).to_be_bytes().to_vec();
        piece.push(7);
        piece.extend_from_slice(&request[5..13]);
        piece.extend_from_slice(&data[offset..offset + BLOCK]);
        peer.write_all(&piece).await?;
    }
    // Hold the stream through client completion, including retransmissions.
    // In the cancellation case the second block is intentionally withheld.
    Ok(peer)
}

#[derive(Default)]
struct Faults {
    first: Option<(u16, usize)>,
    held: Option<Vec<u8>>,
    reordered: bool,
    dropped: Option<Vec<u8>>,
    retransmissions: usize,
}

impl Faults {
    async fn deliver(
        &mut self,
        relay: &UdpSocket,
        client: SocketAddr,
        packet: &[u8],
        header: UtpHeader,
        prefix: usize,
    ) -> io::Result<()> {
        let payload = &packet[prefix..];
        if header.htype == Type::ST_DATA && payload.len() == SEGMENT {
            // Handshake, BITFIELD and UNCHOKE are all much smaller than
            // one segment. Start numbering at the first full PIECE segment.
            let (first, _) = *self.first.get_or_insert_with(|| {
                assert_eq!(payload[..4], (BLOCK_SIZE + 9).to_be_bytes());
                assert_eq!(payload[4..9], [7, 0, 0, 0, 0]);
                let offset = u32::from_be_bytes(payload[9..13].try_into().unwrap());
                (header.seq_nr.0, offset as usize)
            });
            match header.seq_nr.wrapping_sub(first) {
                4 if !self.reordered => {
                    self.held.get_or_insert_with(|| packet.to_vec());
                    return Ok(());
                }
                5 if !self.reordered => {
                    let held = self.held.take().expect("expected the preceding segment");
                    relay.send_to(packet, client).await?;
                    sleep(Duration::from_millis(10)).await;
                    relay.send_to(&held, client).await?;
                    self.reordered = true;
                    return Ok(());
                }
                LOST => {
                    if let Some(lost) = &self.dropped {
                        // Timestamps and acknowledgements may have changed.
                        assert_eq!(payload, lost);
                        self.retransmissions += 1;
                    } else {
                        self.dropped = Some(payload.to_vec());
                        return Ok(());
                    }
                }
                _ => {}
            }
        }
        relay.send_to(packet, client).await?;
        Ok(())
    }
}

async fn relay(socket: &UdpSocket, seed: SocketAddr, faults: &mut Faults) -> io::Result<()> {
    // No configurable destinations. Pin the client's port and the pair of
    // BEP 29 connection IDs on the first SYN. Cap both packet size and count.
    assert_eq!(seed.ip(), Ipv4Addr::LOCALHOST);
    let mut buffer = [0; 2048];
    let (n, client) = socket.recv_from(&mut buffer).await?;
    assert_eq!(client.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(client, seed);
    let (syn, prefix) = UtpHeader::deserialize(&buffer[..n]).expect("invalid µTP SYN");
    assert_eq!(syn.htype, Type::ST_SYN);
    assert_eq!(n, prefix);
    socket.send_to(&buffer[..n], seed).await?;
    for _ in 0..2048 {
        let (n, from) = socket.recv_from(&mut buffer).await?;
        let packet = &buffer[..n];
        let (header, prefix) = UtpHeader::deserialize(packet).expect("invalid µTP datagram");
        if from == seed {
            assert_eq!(header.connection_id, syn.connection_id);
            faults
                .deliver(socket, client, packet, header, prefix)
                .await?;
        } else {
            assert_eq!(from, client);
            let extra = u16::from(header.htype != Type::ST_SYN);
            assert_eq!(header.connection_id, syn.connection_id + extra);
            socket.send_to(packet, seed).await?;
        }
    }
    Err(io::Error::other("µTP relay packet limit exceeded"))
}

struct Progress {
    blocks: AtomicUsize,
    cancel: Option<Arc<AtomicBool>>,
    delivered: Notify,
    relay_stopped: Mutex<mpsc::Receiver<()>>,
}

impl Monitor for Progress {
    fn downloaded(&self, block: Block) {
        assert_eq!(block.index, 0);
        assert_eq!(block.len, BLOCK_SIZE);
        let received = self.blocks.fetch_add(1, Ordering::Relaxed) + 1;
        let expected = if self.cancel.is_some() { 1 } else { 2 };
        assert!(received <= expected);
        if received != expected {
            return;
        }
        // The test client runs on its own thread. Retire the relay before
        // letting it close its UDP port. A late datagram to a closed port
        // can otherwise fail the relay's next recv_from on Winsock (10054).
        self.delivered.notify_one();
        let result = self
            .relay_stopped
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(3));
        // A relay failure also drops the sender. The main task reports it.
        assert_ne!(result, Err(mpsc::RecvTimeoutError::Timeout));
        if let Some(stop) = &self.cancel {
            stop.store(true, Ordering::Release);
        }
    }
}

async fn transfer(cancel: bool) -> io::Result<()> {
    let opts = SocketOpts {
        link_mtu: NonZeroUsize::new(MTU),
        max_live_vsocks: NonZeroUsize::new(1),
        disable_nagle: true,
        ..Default::default()
    };
    let _shutdown = opts.cancellation_token.clone().drop_guard();
    let socket = UtpSocket::new_udp_with_opts(LOCAL.into(), opts, Default::default())
        .await
        .map_err(io::Error::other)?;
    let proxy = UdpSocket::bind(LOCAL).await?;
    let address = proxy.local_addr()?;
    let data: Vec<_> = (0..SIZE).map(|i| (i ^ (i >> 8)) as u8).collect();
    let target = NamedTempFile::new()?;
    let part = Part {
        file: target.reopen()?,
        selected: true,
        len: SIZE as u64,
    };
    let stop = Arc::new(AtomicBool::new(false));
    let (retire, relay_stopped) = mpsc::channel();
    let progress = Arc::new(Progress {
        delivered: Notify::new(),
        relay_stopped: Mutex::new(relay_stopped),
        blocks: AtomicUsize::new(0),
        cancel: cancel.then(|| stop.clone()),
    });
    let options = SwarmOptions {
        timeout: Duration::from_secs(20),
        request_timeout: Duration::from_secs(10),
        stop: stop.clone(),
        network: Network {
            transport: PeerTransport::Utp,
            monitor: Some(progress.clone()),
            ..Default::default()
        },
    };
    let hash: [u8; 20] = digest(&SHA1_FOR_LEGACY_USE_ONLY, &data)
        .as_ref()
        .try_into()
        .unwrap();
    let mut client = tokio::task::spawn_blocking(move || {
        let hashes = [hash];
        let torrent = V1::new(HASH, SIZE as u64, SIZE as u32, &hashes)?;
        let result = torrent.download_to_disk(&[address], vec![part], &options);
        if cancel {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Interrupted);
        } else {
            let result = result?;
            assert!(result.verified.has_piece(0));
            assert_eq!(result.stats.by_peer, [SIZE as u64]);
            assert_eq!(result.stats.network_bytes, SIZE as u64);
            assert_eq!(result.stats.reused_bytes, 0);
            assert_eq!(result.stats.hash_failures, 0);
        }
        Ok::<_, io::Error>(())
    });
    let mut faults = Faults::default();
    let outcome = {
        let session = async {
            let (_stream, ()) = tokio::try_join!(seed(&socket, address, &data, cancel), async {
                (&mut client).await?
            },)?;
            Ok::<_, io::Error>(())
        };
        let delivery = async {
            tokio::select! {
                result = relay(&proxy, socket.bind_addr(), &mut faults) => result,
                _ = progress.delivered.notified() => {
                    retire.send(()).map_err(io::Error::other)?;
                    Ok(())
                }
            }
        };
        timeout(Duration::from_secs(25), async {
            tokio::try_join!(session, delivery)?;
            io::Result::Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(e.into()))
    };
    drop(retire);
    if !client.is_finished() {
        stop.store(true, Ordering::Release);
        // A stopped client may also return Interrupted. Preserve the seed
        // or relay failure that caused this teardown.
        let _ = client.await?;
    }
    outcome?;
    assert!(faults.reordered && faults.held.is_none());
    let lost = faults.dropped.expect("no data segment dropped");
    // The first PIECE segment starts with a 13-byte BT message header.
    let (_, block) = faults.first.unwrap();
    let offset = block + usize::from(LOST) * SEGMENT - 13;
    assert_eq!(lost, data[offset..offset + SEGMENT]);
    assert!(faults.retransmissions > 0, "missing retransmission");
    assert_eq!(
        progress.blocks.load(Ordering::Relaxed),
        if cancel { 1 } else { 2 }
    );
    if !cancel {
        assert!(std::fs::read(target.path())? == data);
    }
    Ok(())
}

#[tokio::test]
async fn utp_recovers_lost_and_reordered_piece_segments() -> io::Result<()> {
    // Repeat with fresh UDP ports and random connection/sequence IDs.
    for _ in 0..8 {
        transfer(false).await?;
    }
    Ok(())
}

#[tokio::test]
async fn utp_stop_after_first_block_interrupts_an_incomplete_piece() -> io::Result<()> {
    for _ in 0..8 {
        transfer(true).await?;
    }
    Ok(())
}
