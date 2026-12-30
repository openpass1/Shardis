//! Keep the useful connection and an unfinished piece across slot reuse.
use super::{
    ErrorKind, Ipv4Addr, LIMIT, NamedTempFile, Peer, Read, SIZE, Script, SocketAddr, TcpListener,
    UNCHOKE, Write, download, download_with_piece_size, io, mpsc, options, run, thread,
};
use shardis_engine::network::{self, Monitor};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[test]
fn interest_tracks_an_empty_bitfield_and_an_incremental_have() -> io::Result<()> {
    let output = NamedTempFile::new()?;
    run(
        vec![Box::new(|mut peer| {
            peer.advertise(0)?;
            let mut frame = [0; 5];
            peer.socket.read_exact(&mut frame)?;
            assert_eq!(frame, [0, 0, 0, 1, 3]);
            peer.socket.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 0])?;
            peer.socket.read_exact(&mut frame)?;
            assert_eq!(frame, [0, 0, 0, 1, 2]);
            peer.request(0, 1)?;
            peer.block(0, &[1])?;
            peer.wait_closed_excluding(&[0])
        })],
        |peers| download(peers, &[1], &output, &options()),
    )?;
    Ok(())
}

struct Spare {
    addr: SocketAddr,
    previous_bytes: u64,
    alone: AtomicBool,
    offered: AtomicBool,
}

impl Monitor for Spare {
    fn peers(&self, peers: &[network::Peer]) {
        if peers.len() == 32
            && peers[0].connected
            && peers[1].received == self.previous_bytes
            && peers[1..].iter().all(|p| !p.connected && !p.connecting)
        {
            self.alone.store(true, Ordering::Relaxed);
        }
    }

    fn additional_candidates(&self, attempted: &[SocketAddr], limit: usize) -> Vec<SocketAddr> {
        if !self.alone.load(Ordering::Relaxed) || self.offered.swap(true, Ordering::Relaxed) {
            return vec![];
        }
        assert_eq!(attempted.len(), 32);
        assert!((1..=8).contains(&limit));
        vec![attempted[1], self.addr]
    }

    fn corrupt(&self, _: SocketAddr) {
        panic!("different sockets in one slot cannot establish a single source");
    }
}

#[test]
fn peer_33_can_join_while_the_only_survivor_has_no_bitfield() -> io::Result<()> {
    let output = NamedTempFile::new()?;
    let data = vec![3; SIZE + 1];
    let spare = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = spare.local_addr()?;
    let mut config = options();
    config.network.monitor = Some(Arc::new(Spare {
        addr,
        previous_bytes: 0,
        alone: false.into(),
        offered: false.into(),
    }));
    let mut scripts: Vec<Script<'_>> = vec![Box::new(|mut peer| {
        // A valid handshake with no available pieces may omit BITFIELD.
        // Stay on the same socket, waiting for proof the spare supplied #0.
        peer.socket.write_all(&peer.hello)?;
        let mut interested = [0; 5];
        peer.socket.read_exact(&mut interested)?;
        assert_eq!(interested, [0, 0, 0, 1, 2]);
        let mut have = [0; 9];
        peer.socket.read_exact(&mut have)?;
        assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
        peer.socket.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1])?;
        peer.request(1, 1)?;
        peer.block(1, &[3])?;
        peer.wait_closed_excluding(&[1])
    })];
    for _ in 1..32 {
        scripts.push(Box::new(|_| Ok(())));
    }
    let stats = thread::scope(|scope| {
        let server = scope.spawn(move || -> io::Result<()> {
            let mut new = Peer::accept(spare, 33)?;
            new.advertise(0x80)?;
            new.request(0, SIZE)?;
            new.block(0, &[3; SIZE])?;
            new.wait_closed_excluding(&[0])
        });
        let result = run(scripts, |peers| download(peers, &data, &output, &config));
        server.join().unwrap()?;
        result
    })?;
    assert_eq!(stats.reconnections, 0);
    assert_eq!(stats.by_peer[0], 1);
    let slot = stats.addresses.iter().position(|&a| a == addr).unwrap();
    assert_eq!(stats.by_peer[slot], SIZE as u64);
    assert_eq!(stats.network_bytes, data.len() as u64);
    Ok(())
}

#[test]
fn peer_33_reuses_a_closed_slot_without_losing_a_request_or_its_old_contributor() -> io::Result<()>
{
    let output = NamedTempFile::new()?;
    let data = vec![3; 2 * SIZE + 1];
    let spare = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut config = options();
    config.network.monitor = Some(Arc::new(Spare {
        addr: spare.local_addr()?,
        previous_bytes: SIZE as u64,
        alone: false.into(),
        offered: false.into(),
    }));
    let (ready, verified) = mpsc::channel();
    let (waiting, requested) = mpsc::channel();
    let mut scripts: Vec<Script<'_>> = vec![
        Box::new(move |mut slow| {
            slow.advertise(0x40)?;
            slow.request(1, 1)?;
            waiting.send(()).map_err(|_| ErrorKind::BrokenPipe)?;
            // Hold the only outstanding request past the next discovery
            // poll. No reconnect, timeout or repeated request is allowed.
            verified.recv_timeout(LIMIT).map_err(io::Error::other)?;
            let mut have = [0; 9];
            slow.socket.read_exact(&mut have)?;
            assert_eq!(have, [0, 0, 0, 5, 4, 0, 0, 0, 0]);
            slow.block(1, &[3])?;
            slow.wait_closed_excluding(&[1])
        }),
        Box::new(|mut old| {
            old.advertise(0x80)?;
            old.request(0, SIZE)?;
            old.expect_range(6, 0, SIZE, SIZE)?;
            old.block(0, &[9; SIZE])?;
            old.socket.shutdown(std::net::Shutdown::Write)?;
            old.wait_closed()
        }),
    ];
    for _ in 2..32 {
        scripts.push(Box::new(|_| Ok(())));
    }
    let stats = thread::scope(|scope| {
        let server = scope.spawn(move || -> io::Result<()> {
            let mut new = Peer::accept(spare, 33)?;
            new.advertise(0x80)?;
            new.socket.write_all(UNCHOKE)?;
            // First keep the stored prefix. After its checksum fails, the
            // replacement must remain eligible to redownload both blocks.
            new.expect_range(6, 0, SIZE, SIZE)?;
            new.block_at(0, SIZE, &[3; SIZE])?;
            new.expect_range(6, 0, 0, SIZE)?;
            new.expect_range(6, 0, SIZE, SIZE)?;
            // The slow peer must already be waiting before we publish #0.
            requested.recv_timeout(LIMIT).map_err(io::Error::other)?;
            new.block(0, &[3; SIZE])?;
            new.block_at(0, SIZE, &[3; SIZE])?;
            // Only the slow peer lacks #0. The replacement gets no echo.
            let mut frame = [0; 5];
            new.socket.read_exact(&mut frame)?;
            assert_eq!(frame, [0, 0, 0, 1, 3]);
            ready.send(()).map_err(|_| ErrorKind::BrokenPipe)?;
            new.wait_closed_excluding(&[0])
        });
        let result = run(scripts, |peers| {
            download_with_piece_size(peers, &data, &output, &config, 2 * SIZE)
        });
        server.join().unwrap()?;
        result
    })?;
    assert_eq!(stats.reconnections, 0);
    assert_eq!(stats.hash_failures, 1);
    assert_eq!(stats.by_peer[0], 1);
    assert_eq!(stats.by_peer[1], 3 * SIZE as u64);
    assert_eq!(stats.network_bytes, 4 * SIZE as u64 + 1);
    Ok(())
}
